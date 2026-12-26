package plugin

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	pb "code.forgejo.org/forgejo/runner/v13/act/plugin/proto/v1alpha"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
)

// Only the two live pod operations used during Start and its cleanup.
type startupPods struct {
	core.PodInterface
	states  []*v1.Pod
	deleted bool
}

func (s *startupPods) Get(_ context.Context, id string, _ metav1.GetOptions) (*v1.Pod, error) {
	if s.deleted {
		return nil, apierrors.NewNotFound(v1.Resource("pods"), id)
	}
	p := s.states[0]
	if len(s.states) > 1 {
		s.states = s.states[1:]
	}
	return p, nil
}

func (s *startupPods) Delete(_ context.Context, id string, opts metav1.DeleteOptions) error {
	p := s.states[0]
	if p.Name != id || opts.Preconditions == nil || opts.Preconditions.UID == nil || *opts.Preconditions.UID != p.UID {
		return apierrors.NewConflict(v1.Resource("pods"), id, nil)
	}
	s.deleted = true
	return nil
}

func testOptions() Options {
	opts := Options{
		Namespace: "jobs", Image: "example/job@sha256:" + strings.Repeat("a", 64),
		Owner: kube.JobOwner{
			Installation: "install", Pool: "ubuntu", PoolUID: "pool-1",
			RunnerID: "runner-" + strings.Repeat("a", 24), RunnerUID: "runner-1", ReservationUID: "reservation-1",
		},
		Profile: profile.Launch{TimeoutSeconds: 180},
	}
	opts.Profile.Job.ApplyDefaults()
	return opts
}

func waiting(reason string) *v1.Pod {
	opts := testOptions()
	p := opts.pod(time.Minute)
	p.Name, p.UID = "ci-test", "original"
	state := v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: reason, Message: "private detail"}}
	p.Status.ContainerStatuses = []v1.ContainerStatus{{Name: containerName, State: state}}
	return p
}

type startupStream struct {
	grpc.ServerStream
	t        *testing.T
	progress []string
	complete bool
	fail     bool
}

func (s *startupStream) Context() context.Context { return s.t.Context() }

func (s *startupStream) Send(out *pb.StartOutput) error {
	if s.fail {
		return io.ErrClosedPipe
	}
	if chunk := out.GetData(); chunk != nil {
		s.progress = append(s.progress, string(chunk.Data))
	} else if out.GetStartComplete() != nil {
		s.complete = true
	}
	return nil
}

func TestStartRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pending := waiting("")
		pending.Status = v1.PodStatus{Conditions: []v1.PodCondition{{Type: v1.PodScheduled, Status: v1.ConditionFalse}}}
		running := waiting("")
		running.Status.ContainerStatuses = []v1.ContainerStatus{{Name: containerName, Ready: true}}
		pods := &startupPods{states: []*v1.Pod{
			pending, waiting("ErrImagePull"), waiting("ErrImagePull"), waiting("ImagePullBackOff"),
			waiting("ContainerCreating"), running,
		}}
		stream := &startupStream{t: t}
		b := backend{pods: pods, opts: testOptions()}
		if err := b.Start(&pb.StartRequest{EnvironmentId: running.Name}, stream); err != nil {
			t.Fatal(err)
		}
		want := []string{
			"Waiting for job pod: Unschedulable\n", "Waiting for job pod: ErrImagePull\n",
			"Waiting for job pod: ImagePullBackOff\n", "Waiting for job pod: ContainerCreating\n",
		}
		if !stream.complete || pods.deleted || !slices.Equal(stream.progress, want) {
			t.Fatalf("complete %t, removed %t, progress %q", stream.complete, pods.deleted, stream.progress)
		}
	})
}

func TestStartTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pods := &startupPods{}
		for range 12 {
			pods.states = append(pods.states, waiting("private detail"), waiting("ImagePullBackOff"))
		}
		stream := &startupStream{t: t}
		b := backend{pods: pods, opts: testOptions()}
		start := time.Now()
		err := b.Start(&pb.StartRequest{EnvironmentId: "ci-test"}, stream)
		if status.Code(err) != codes.DeadlineExceeded || !strings.Contains(err.Error(), "ImagePullBackOff") {
			t.Fatalf("wanted reasoned deadline, got %v", err)
		}
		if !pods.deleted || stream.complete || time.Since(start) != 90*time.Second {
			t.Fatalf("timeout after %v, removed %t, complete %t", time.Since(start), pods.deleted, stream.complete)
		}
		if len(stream.progress) > 10 || strings.Contains(strings.Join(stream.progress, "")+err.Error(), "private") {
			t.Fatalf("unsafe or unbounded startup output: %q, %v", stream.progress, err)
		}
	})
}

func TestStartRejectsStoppedPod(t *testing.T) {
	gone := waiting("ContainerCreating")
	gone.DeletionTimestamp = new(metav1.Now())
	exited := waiting("")
	exited.Status.ContainerStatuses[0].State = v1.ContainerState{Terminated: &v1.ContainerStateTerminated{}}
	failed := waiting("")
	failed.Status.Phase = v1.PodFailed
	for _, p := range []*v1.Pod{gone, exited, failed, waiting("InvalidImageName")} {
		pods := &startupPods{states: []*v1.Pod{p}}
		b := backend{pods: pods, opts: testOptions()}
		stream := &startupStream{t: t}
		err := b.Start(&pb.StartRequest{EnvironmentId: p.Name}, stream)
		if status.Code(err) != codes.FailedPrecondition || !pods.deleted || len(stream.progress) != 0 {
			t.Fatalf("start stopped pod: %v, removed %t, progress %q", err, pods.deleted, stream.progress)
		}
	}
}

func TestStartSendFailure(t *testing.T) {
	pods := &startupPods{states: []*v1.Pod{waiting("ErrImagePull")}}
	b := backend{pods: pods, opts: testOptions()}
	stream := &startupStream{t: t, fail: true}
	err := b.Start(&pb.StartRequest{EnvironmentId: "ci-test"}, stream)
	if !errors.Is(err, io.ErrClosedPipe) || !pods.deleted {
		t.Fatalf("send failure: %v, removed %t", err, pods.deleted)
	}
}

func TestStartKeepsReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replacement := waiting("ContainerCreating")
		replacement.UID = "replacement"
		pods := &startupPods{states: []*v1.Pod{waiting("ErrImagePull"), replacement}}
		b := backend{pods: pods, opts: testOptions()}
		err := b.Start(&pb.StartRequest{EnvironmentId: "ci-test"}, &startupStream{t: t})
		if status.Code(err) != codes.FailedPrecondition || pods.deleted {
			t.Fatalf("replaced pod: %v, removed %t", err, pods.deleted)
		}
	})
}

func TestPartialBuilder(t *testing.T) {
	for _, opts := range []Options{
		{BuildkitHost: "host"}, {BuilderID: "id"}, {BuildkitSecret: "tls"},
		{BuildkitHost: "host", BuilderID: "id"}, {BuildkitHost: "host", BuildkitSecret: "tls"},
		{BuilderID: "id", BuildkitSecret: "tls"},
	} {
		if _, err := New(nil, opts); !errors.Is(err, errBuilder) {
			t.Fatalf("wanted incomplete builder rejection, got %v", err)
		}
	}
}
