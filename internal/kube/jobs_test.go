package kube

import (
	"errors"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
)

func (f *reservationFixture) jobPod(t *testing.T, name string, owner JobOwner) *v1.Pod {
	t.Helper()
	p := &v1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "jobs", UID: types.UID(name), ResourceVersion: "1", Labels: owner.Labels(),
		Annotations: map[string]string{DeadlineAnnotation: f.store.now().Add(time.Minute).Format(time.RFC3339Nano)},
	}}
	if _, err := f.client.CoreV1().Pods("jobs").Create(t.Context(), p, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return p
}

func jobOwner(runner *v1.Pod, e core.Execution) JobOwner {
	return JobOwner{
		Installation: runner.Labels[InstallationLabel], PoolUID: e.PoolUID, Pool: e.Pool,
		RunnerID: runner.Name, RunnerUID: string(runner.UID), ReservationUID: e.UID,
	}
}

func TestRetireInOrder(t *testing.T) {
	f := newReservationFixture(t)
	runner, e := f.start(t)
	ctx := t.Context()
	job := f.jobPod(t, "ci-test", jobOwner(runner, e))
	var deletes []string
	f.client.PrependReactor("delete", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		action := a.(ktesting.DeleteAction)
		opts := action.GetDeleteOptions()
		if opts.GracePeriodSeconds != nil || opts.Preconditions == nil || opts.Preconditions.UID == nil {
			t.Fatal("unguarded or forced pod deletion")
		}
		deletes = append(deletes, string(*opts.Preconditions.UID))
		return false, nil, nil
	})
	if err := f.store.Stop(ctx, e); !errors.Is(err, core.ErrPending) || len(deletes) != 1 || deletes[0] != string(runner.UID) {
		t.Fatalf("runner must retire first: %v", err)
	}
	e = f.observed(t, core.Stopping)
	if err := f.store.Stop(ctx, e); !errors.Is(err, core.ErrPending) || len(deletes) != 2 || deletes[1] != string(job.UID) {
		t.Fatalf("job must retire after runner disappears: %v", err)
	}
	f.observed(t, core.Stopping)
	if err := f.store.Stop(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Release(ctx, e); err != nil {
		t.Fatal(err)
	}
	if list, err := f.store.List(ctx); err != nil || len(list) != 0 {
		t.Fatalf("retired attempt still occupies capacity: %v", err)
	}
}

func TestRecoverJobs(t *testing.T) {
	f := newReservationFixture(t)
	now := time.Unix(1000, 0)
	f.store.now = func() time.Time { return now }
	runner, e := f.start(t)
	owner := jobOwner(runner, e)
	job := f.jobPod(t, "ci-live", owner)
	other := owner
	other.Installation = "neighbor"
	foreign := f.jobPod(t, "ci-foreign", other)
	other = owner
	other.RunnerUID = ""
	unknown := f.jobPod(t, "ci-unknown", other)
	allowed := map[string]string{"jobs": e.PoolUID}
	ctx := t.Context()
	f.client.ClearActions()
	now = now.Add(179 * time.Second)
	if err := f.store.RecoverJobs(ctx, allowed); err != nil {
		t.Fatal(err)
	}
	for _, action := range f.client.Actions() {
		if action.Matches("list", "pods") && action.GetNamespace() != "jobs" || action.GetVerb() == "delete" {
			t.Fatal("recovery escaped grant or expired a live job too early")
		}
	}
	now = now.Add(time.Second)
	if err := f.store.RecoverJobs(ctx, allowed); !errors.Is(err, core.ErrPending) {
		t.Fatalf("expected expiry confirmation delay: %v", err)
	}
	pods := f.client.CoreV1().Pods("jobs")
	if _, err := pods.Get(ctx, job.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("pending job retained after absolute expiry")
	}
	for _, p := range []*v1.Pod{foreign, unknown} {
		if _, err := pods.Get(ctx, p.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("recovery touched foreign or incomplete identity: %v", err)
		}
	}
}

func TestRecoverJobsRequiresLiveAbsence(t *testing.T) {
	f := newReservationFixture(t)
	runner, e := f.start(t)
	f.jobPod(t, "ci-test", jobOwner(runner, e))
	allowed := map[string]string{"jobs": e.PoolUID}
	f.client.ClearActions()
	f.client.PrependReactor("get", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewTimeoutError("owner read lost", 0)
	})
	if err := f.store.RecoverJobs(t.Context(), allowed); !apierrors.IsTimeout(err) {
		t.Fatalf("failed owner read was not surfaced: %v", err)
	}
	for _, action := range f.client.Actions() {
		if action.GetVerb() == "delete" {
			t.Fatal("lost read interpreted as orphan")
		}
	}
}

func TestSwappedRunnerUID(t *testing.T) {
	f := newReservationFixture(t)
	runner, e := f.start(t)
	runner.UID = "replacement"
	pods := f.client.CoreV1().Pods("control")
	if _, err := pods.Update(t.Context(), runner, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Stop(t.Context(), e); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("matched replacement: %v", err)
	}
	if live, err := pods.Get(t.Context(), runner.Name, metav1.GetOptions{}); err != nil || live.UID != runner.UID {
		t.Fatal("replacement pod was deleted")
	}
}
