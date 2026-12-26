package plugin

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"time"

	pb "code.forgejo.org/forgejo/runner/v13/act/plugin/proto/v1alpha"
	"github.com/vdccc/forgejo-krunner/internal/job"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

// The Pod is the environment record. A restarted plugin can still remove it.
type Options struct {
	Namespace, Image, BuildkitSecret, BuildkitHost, BuilderID string
	Owner                                                     kube.JobOwner
	Profile                                                   profile.Launch
}

type backend struct {
	pb.UnimplementedBackendPluginServer
	pods   core.PodInterface
	rest   rest.Interface
	config *rest.Config
	opts   Options
}

var (
	errBuilder = errors.New("invalid or incomplete BuildKit host, builder ID and client secret")
	errOptions = errors.New("invalid job namespace, image, profile or runner identity")
)

func (opts *Options) validate() error {
	builderFields := 0
	for _, value := range []string{opts.BuildkitHost, opts.BuilderID, opts.BuildkitSecret} {
		if value != "" {
			builderFields++
		}
	}
	if builderFields != 0 && builderFields != 3 {
		return errBuilder
	}
	if builderFields != 0 {
		prefix := "tcp://buildkit-" + opts.BuilderID + "."
		host, ok := strings.CutPrefix(opts.BuildkitHost, prefix)
		ns, suffix := strings.CutSuffix(host, ".svc:1234")
		if !ok || !suffix || len(content.IsDNS1123Label(ns)) != 0 ||
			len(content.IsDNS1123Label(opts.BuilderID)) != 0 || opts.BuildkitSecret != profile.BuildKitClientSecret {
			return errBuilder
		}
	}
	p := &opts.Profile
	if !opts.Owner.Valid() || len(content.IsDNS1123Label(opts.Namespace)) != 0 ||
		!profile.ValidImageDigest(opts.Image) || profile.ValidateTimeout(p.TimeoutSeconds) != nil ||
		p.Job.NodeSelector[v1.LabelArchStable] != runtime.GOARCH || p.Job.Validate() != nil {
		return errOptions
	}
	if p.TrustBundle != "" && len(content.IsDNS1123Subdomain(p.TrustBundle)) != 0 {
		return errOptions
	}
	return nil
}

func New(config *rest.Config, opts Options) (*grpc.Server, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	client, err := core.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	b := &backend{
		pods: client.Pods(opts.Namespace), rest: client.RESTClient(), config: config,
		opts: opts,
	}
	s := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime: 30 * time.Second,
	}))
	grpc_health_v1.RegisterHealthServer(s, health.NewServer())
	pb.RegisterBackendPluginServer(s, b)
	return s, nil
}

func (*backend) Capabilities(context.Context, *pb.CapabilitiesRequest) (*pb.CapabilitiesResponse, error) {
	return &pb.CapabilitiesResponse{Name: kube.OwnerValue}, nil
}

func (b *backend) Create(ctx context.Context, req *pb.CreateRequest) (*pb.CreateResponse, error) {
	if req.LabelArg != "ubuntu" || req.Image != "" || len(req.Services) != 0 || len(req.CapAdd) != 0 {
		return nil, status.Error(codes.InvalidArgument, "expected k8s://ubuntu without container, services or added capabilities")
	}
	ttl := req.EnvironmentTimeout.AsDuration()
	if ttl < 0 || req.EnvironmentTimeout != nil && !req.EnvironmentTimeout.IsValid() {
		return nil, status.Error(codes.InvalidArgument, "invalid environment timeout")
	}
	maxLifetime := time.Duration(b.opts.Profile.TimeoutSeconds) * time.Second
	if ttl == 0 || ttl > maxLifetime {
		ttl = maxLifetime
	}

	p := b.opts.pod(ttl)
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := b.pods.Create(ctx, p, metav1.CreateOptions{}); err != nil {
		// A lost response need not mean creation failed. Never retry under a new name.
		if !apierrors.IsAlreadyExists(err) {
			b.cleanup(p.Name)
		}
		return nil, status.Error(codes.Unavailable, "create job pod failed")
	}
	slog.Info("created job", "pod", p.Name)
	arch := strings.ToUpper(runtime.GOARCH)
	if arch == "AMD64" {
		arch = "X64"
	}
	return &pb.CreateResponse{
		EnvironmentId: p.Name, RootPath: job.Root, ActPath: job.Root + "/act",
		ToolCachePath: job.Root + "/toolcache", TempPath: job.Root + "/tmp", Os: "Linux", Arch: arch,
	}, nil
}

func (b *backend) lookup(ctx context.Context, id string) (*v1.Pod, error) {
	missing := status.Error(codes.NotFound, "unknown job pod")
	if !strings.HasPrefix(id, "ci-") || strings.ContainsAny(id, "/%") {
		return nil, missing
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	p, err := b.pods.Get(ctx, id, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, missing
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "get job pod failed")
	}
	if p.Name != id || p.Namespace != b.opts.Namespace || !b.opts.Owner.Matches(p) {
		return nil, missing
	}
	return p, nil
}

func terminated(p *v1.Pod) bool {
	return p.Status.Phase == v1.PodFailed || p.Status.Phase == v1.PodSucceeded
}

// An empty reason denotes readiness. Only known reason codes, never a
// registry URL or message from Kubernetes, are safe to send to Runner.
func ready(p *v1.Pod) (string, error) {
	if terminated(p) || p.DeletionTimestamp != nil {
		return "", status.Error(codes.FailedPrecondition, "job pod stopped")
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.Name != containerName {
			continue
		}
		if c.State.Terminated != nil {
			return "", status.Error(codes.FailedPrecondition, "job container terminated")
		}
		if w := c.State.Waiting; w != nil {
			return waitingReason(w.Reason)
		}
		if c.Ready {
			return "", nil
		}
		return "ContainerStarting", nil
	}
	for _, condition := range p.Status.Conditions {
		if condition.Type == v1.PodScheduled && condition.Status == v1.ConditionFalse {
			return "Unschedulable", nil
		}
	}
	return "Pending", nil
}

func waitingReason(reason string) (string, error) {
	switch reason {
	case "InvalidImageName", "ErrInvalidImageName", "ErrImageNeverPull":
		return "", status.Errorf(codes.FailedPrecondition, "job image unavailable: %s", reason)
	case "ErrImagePull", "ImagePullBackOff", "ContainerCreating", "CreateContainerConfigError", "PodInitializing":
		return reason, nil
	default:
		return "ContainerWaiting", nil
	}
}

func (b *backend) Start(req *pb.StartRequest, out grpc.ServerStreamingServer[pb.StartOutput]) error {
	ctx, cancel := context.WithTimeout(out.Context(), 90*time.Second)
	defer cancel()
	var observed *v1.Pod
	last := ""
	progress := 0
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		p, err := b.lookup(ctx, req.EnvironmentId)
		if err != nil {
			return false, err
		}
		if observed != nil && observed.UID != p.UID {
			return false, status.Error(codes.FailedPrecondition, "job pod replaced")
		}
		observed = p
		reason, err := ready(p)
		if err != nil || reason == "" {
			return err == nil, err
		}
		changed := last != reason
		last = reason
		if !changed || progress >= 10 {
			return false, nil
		}
		progress++
		chunk := &pb.DataChunk{Stream: pb.DataChunk_STDOUT, Data: []byte("Waiting for job pod: " + reason + "\n")}
		return false, out.Send(&pb.StartOutput{Output: &pb.StartOutput_Data{Data: chunk}})
	})
	if ctx.Err() == context.DeadlineExceeded {
		if last == "" {
			last = "Pending"
		}
		err = status.Errorf(codes.DeadlineExceeded, "job pod startup timed out: %s", last)
	}
	if err == nil {
		complete := &pb.StartComplete{ImageEnv: map[string]string{"HOME": home, "PATH": searchPath}}
		err = out.Send(&pb.StartOutput{Output: &pb.StartOutput_StartComplete{StartComplete: complete}})
	}
	if err == nil {
		return nil
	}
	if observed != nil {
		b.discard(observed)
	} else if status.Code(err) != codes.NotFound {
		b.cleanup(req.EnvironmentId)
	}
	return err
}
