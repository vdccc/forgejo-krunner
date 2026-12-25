package plugin

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"time"

	pb "code.forgejo.org/forgejo/runner/v13/act/plugin/proto/v1alpha"
	"github.com/vdccc/forgejo-krunner/internal/job"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

// The Pod is the environment record. A restarted plugin can still remove it.
type Options struct {
	Namespace, Image, BuildkitSecret, BuildkitHost, BuilderID, RunnerID string
}

type backend struct {
	pb.UnimplementedBackendPluginServer
	pods             core.PodInterface
	rest             rest.Interface
	config           *rest.Config
	namespace, image string
	buildkitSecret   string
	buildkitHost     string
	builderID        string
	runnerID         string
}

func New(ctx context.Context, config *rest.Config, opts Options) (*grpc.Server, error) {
	builderFields := 0
	for _, value := range []string{opts.BuildkitHost, opts.BuilderID, opts.BuildkitSecret} {
		if value != "" {
			builderFields++
		}
	}
	if builderFields != 0 && builderFields != 3 {
		return nil, fmt.Errorf("buildkit host, builder ID and client secret must be set together")
	}
	client, err := core.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	b := &backend{
		pods: client.Pods(opts.Namespace), rest: client.RESTClient(), config: config,
		namespace: opts.Namespace, image: opts.Image, buildkitSecret: opts.BuildkitSecret,
		buildkitHost: opts.BuildkitHost, builderID: opts.BuilderID, runnerID: opts.RunnerID,
	}
	s := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime: 30 * time.Second,
	}))
	grpc_health_v1.RegisterHealthServer(s, health.NewServer())
	pb.RegisterBackendPluginServer(s, b)
	go wait.UntilWithContext(ctx, b.sweep, time.Minute)
	return s, nil
}

func (*backend) Capabilities(context.Context, *pb.CapabilitiesRequest) (*pb.CapabilitiesResponse, error) {
	return &pb.CapabilitiesResponse{Name: owner}, nil
}

func (b *backend) Create(ctx context.Context, req *pb.CreateRequest) (*pb.CreateResponse, error) {
	if req.LabelArg != "ubuntu" || req.Image != "" || len(req.Services) != 0 || len(req.CapAdd) != 0 {
		return nil, status.Error(codes.InvalidArgument, "expected k8s://ubuntu without container, services or added capabilities")
	}
	ttl := req.EnvironmentTimeout.AsDuration()
	if ttl < 0 || req.EnvironmentTimeout != nil && !req.EnvironmentTimeout.IsValid() {
		return nil, status.Error(codes.InvalidArgument, "invalid environment timeout")
	}
	if ttl == 0 || ttl > maxLifetime {
		ttl = maxLifetime
	}

	p := pod(b.image, ttl, b.buildkitHost, b.builderID, b.runnerID)
	if b.buildkitSecret != "" {
		mountBuildKitClient(&p.Spec, b.buildkitSecret)
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := b.pods.Create(ctx, p, metav1.CreateOptions{}); err != nil {
		// A lost response need not mean creation failed. Never retry under a new name.
		if !apierrors.IsAlreadyExists(err) {
			b.cleanup(p.Name)
		}
		return nil, status.Errorf(codes.Unavailable, "create job pod: %v", err)
	}
	slog.Info("created job", "pod", p.Name)
	arch := strings.ToUpper(runtime.GOARCH)
	if arch == "AMD64" {
		arch = "X64"
	}
	return &pb.CreateResponse{
		EnvironmentId: p.Name, RootPath: job.Root, ActPath: job.Root + "/act",
		ToolCachePath: job.Root + "/toolcache", TempPath: "/tmp", Os: "Linux", Arch: arch,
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
		return nil, status.Errorf(codes.Unavailable, "get job pod: %v", err)
	}
	if p.Labels[ownerLabel] != owner {
		return nil, missing
	}
	return p, nil
}

func terminated(p *v1.Pod) bool {
	return p.Status.Phase == v1.PodFailed || p.Status.Phase == v1.PodSucceeded
}

func (b *backend) ready(ctx context.Context, id string) (bool, error) {
	p, err := b.lookup(ctx, id)
	if err != nil {
		return false, err
	}
	if terminated(p) || p.DeletionTimestamp != nil {
		return false, status.Errorf(codes.FailedPrecondition, "job pod stopped: %s", p.Status.Reason)
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.Name != containerName {
			continue
		}
		if w := c.State.Waiting; w != nil && w.Reason != "ContainerCreating" {
			return false, status.Errorf(codes.FailedPrecondition, "job container waiting: %s", w.Reason)
		}
		return c.Ready, nil
	}
	return false, nil
}

func (b *backend) Start(req *pb.StartRequest, out grpc.ServerStreamingServer[pb.StartOutput]) error {
	ctx, cancel := context.WithTimeout(out.Context(), 90*time.Second)
	defer cancel()
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		return b.ready(ctx, req.EnvironmentId)
	})
	if err == nil {
		complete := &pb.StartComplete{ImageEnv: map[string]string{"HOME": home, "PATH": searchPath}}
		err = out.Send(&pb.StartOutput{Output: &pb.StartOutput_StartComplete{StartComplete: complete}})
	}
	if err != nil {
		b.cleanup(req.EnvironmentId)
	}
	return err
}
