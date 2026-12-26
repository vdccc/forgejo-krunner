package plugin

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "code.forgejo.org/forgejo/runner/v13/act/plugin/proto/v1alpha"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRejectSiblingEnvironment(t *testing.T) {
	for _, key := range []string{kube.InstallationLabel, kube.RoleLabel, kube.PoolUIDLabel,
		kube.RunnerLabel, kube.RunnerUIDLabel, kube.ReservationUIDAnnotation, kube.PoolLabel} {
		t.Run(key, func(t *testing.T) {
			p := waiting("")
			p.Labels[key] = "sibling"
			pods := &startupPods{states: []*v1.Pod{p}}
			b := backend{pods: pods, opts: testOptions()}
			if _, err := b.lookup(t.Context(), p.Name); status.Code(err) != codes.NotFound {
				t.Fatalf("sibling visible: %v", err)
			}
			if _, err := b.Remove(t.Context(), &pb.RemoveRequest{EnvironmentId: p.Name}); err != nil {
				t.Fatal(err)
			}
			if err := b.delete(t.Context(), p); status.Code(err) != codes.FailedPrecondition || pods.deleted {
				t.Fatal("accepted sibling deletion")
			}
		})
	}
}

func TestIncompleteLaunchRejected(t *testing.T) {
	for name, mutate := range map[string]func(*Options){
		"missing runner":      func(o *Options) { o.Owner.RunnerUID = "" },
		"missing installation": func(o *Options) { o.Owner.Installation = "" },
		"missing reservation":  func(o *Options) { o.Owner.ReservationUID = "" },
		"missing workspace":    func(o *Options) { o.Profile.Job.WorkspaceSize = nil },
		"incompatible CPU":     func(o *Options) { o.Profile.Job.NodeSelector[v1.LabelArchStable] = "other" },
		"unbounded job":        func(o *Options) { o.Profile.TimeoutSeconds = 0 },
		"mutable image":        func(o *Options) { o.Image = "example/job:latest" },
	} {
		t.Run(name, func(t *testing.T) {
			opts := testOptions()
			mutate(&opts)
			if _, err := New(nil, opts); !errors.Is(err, errOptions) {
				t.Fatalf("incomplete launch: %v", err)
			}
		})
	}
}

type captureJob struct {
	startupPods
	created *v1.Pod
}

func (c *captureJob) Create(_ context.Context, p *v1.Pod, _ metav1.CreateOptions) (*v1.Pod, error) {
	c.created = p
	return p, nil
}

func TestJobRuntime(t *testing.T) {
	opts := testOptions()
	job := &opts.Profile.Job
	job.NodeSelector["class"] = "ci"
	job.Tolerations = []v1.Toleration{{Key: "ci", Operator: v1.TolerationOpExists}}
	job.Resources.Requests[v1.ResourceCPU] = resource.MustParse("600m")
	job.TmpSize = new(resource.MustParse("512Mi"))
	opts.Profile.TrustBundle = "public-trust"
	if err := opts.validate(); err != nil {
		t.Fatal(err)
	}
	pods := &captureJob{}
	b := backend{pods: pods, opts: opts}
	for lifetime, want := range map[time.Duration]int64{0: 180, time.Minute: 60, time.Hour: 180} {
		start := time.Now()
		req := &pb.CreateRequest{LabelArg: "ubuntu", EnvironmentTimeout: durationpb.New(lifetime)}
		if _, err := b.Create(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		p := pods.created
		deadline, err := time.Parse(time.RFC3339Nano, p.Annotations[kube.DeadlineAnnotation])
		if err != nil || deadline.Before(start.Add(time.Duration(want)*time.Second)) || *p.Spec.ActiveDeadlineSeconds != want {
			t.Fatalf("incorrect job deadline for %v", lifetime)
		}
	}
	spec := &pods.created.Spec
	if spec.NodeSelector["class"] != "ci" || len(spec.Tolerations) != 1 ||
		spec.Containers[0].Resources.Requests.Cpu().MilliValue() != 600 ||
		spec.Volumes[1].EmptyDir.SizeLimit.Cmp(*job.TmpSize) != 0 {
		t.Fatal("job ignored scheduling, resources or storage profile")
	}
	if *spec.AutomountServiceAccountToken || spec.ServiceAccountName != "krunner-job" {
		t.Fatal("incorrect job account")
	}
	for _, volume := range spec.Volumes {
		if volume.Projected != nil || volume.Secret != nil || volume.HostPath != nil {
			t.Fatalf("unexpected sensitive job volume %s", volume.Name)
		}
	}
}
