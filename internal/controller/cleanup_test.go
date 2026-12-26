package controller

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func waitingJob(id int64) fixtureJob {
	return fixtureJob{ID: id, Attempt: 1, Handle: testHandle(id, 1), RepoID: 2, RunsOn: []string{testRunnerLabel}, Status: "waiting"}
}

func (f *controllerFixture) setJobs(jobs ...fixtureJob) {
	f.forgejo.mu.Lock()
	defer f.forgejo.mu.Unlock()
	f.forgejo.jobs = jobs
}

func (f *controllerFixture) setRunnerStatus(pod *v1.Pod) {
	f.t.Helper()
	pods := f.client.CoreV1().Pods(testNamespace)
	if _, err := pods.UpdateStatus(f.t.Context(), pod, metav1.UpdateOptions{}); err != nil {
		f.t.Fatal(err)
	}
}

func TestReconcileCleanup(t *testing.T) {
	ctx := t.Context()
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 3, "")
	name, marker := testIdentity.Registration("eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee", strings.Repeat("d", 24))
	foreign := strings.Replace(marker, testIdentity.Installation, "ffffffff-ffff-4fff-8fff-ffffffffffff", 1)
	f := newControllerFixture(t, nil, []runtime.Object{pool}, []fixtureJob{waitingJob(10), waitingJob(12), waitingJob(14)},
		[]fixtureRunner{{ID: 99, Name: name, Description: marker, Ephemeral: true},
			{ID: 50, Name: "manual-runner"}, {ID: 98, Name: name, Description: foreign, Ephemeral: true}})
	if err := f.ctrl.ReconcileOnce(ctx); err != nil && !errors.Is(err, core.ErrPending) {
		t.Fatal(err)
	}
	if len(f.runnerPods()) != 3 {
		t.Fatal("expected three live runners")
	}
	for _, pod := range f.runnerPods() {
		pod.Status.Phase = v1.PodRunning
		if pod.Annotations[kube.JobIDAnnotation] == "10" {
			pod.Status.Phase = v1.PodSucceeded
		}
		f.setRunnerStatus(&pod)
		f.seedJob(&pod)
	}

	live := waitingJob(12)
	live.Status = "running"
	f.setJobs(live)
	canceled := testIdentity.ReservationKey(testHandle(14, 1))
	f.reconcile()
	pods := f.client.CoreV1().Pods(testNamespace)
	if _, err := pods.Get(ctx, canceled, metav1.GetOptions{}); err != nil {
		t.Fatalf("one omission canceled work: %v", err)
	}

	f.reconcile()
	f.reconcile()
	for _, key := range []string{testIdentity.ReservationKey(testHandle(10, 1)), canceled} {
		_, err := pods.Get(ctx, key, metav1.GetOptions{})
		requireNotFound(t, "runner Pod", err)
		_, err = f.client.CoreV1().Secrets(testNamespace).Get(ctx, key, metav1.GetOptions{})
		requireNotFound(t, "reservation", err)
	}

	jobs := f.client.CoreV1().Pods(testJobNamespace)
	for _, id := range []string{"10", "14"} {
		_, err := jobs.Get(ctx, "ci-"+id, metav1.GetOptions{})
		requireNotFound(t, "retired job Pod", err)
	}
	if _, err := jobs.Get(ctx, "ci-12", metav1.GetOptions{}); err != nil {
		t.Fatalf("lost active job: %v", err)
	}

	deleted := f.forgejo.deletedIDsSnapshot()
	slices.Sort(deleted)
	if !slices.Equal(deleted, []int64{99, 1001, 1003}) {
		t.Fatalf("unexpected registration deletions: %v", deleted)
	}
	if len(f.runnerPods()) != 1 || len(f.forgejo.runnerNames()) != 3 {
		t.Fatal("lost live or foreign work")
	}
	status := f.runnerPool(testRunnerPoolName).Status
	if status.ActiveRunners != 1 || status.WaitingJobs != 0 {
		t.Fatal("incorrect post-retirement occupancy")
	}
}

func (f *controllerFixture) seedJob(runner *v1.Pod) {
	f.t.Helper()
	owner := kube.JobOwner{
		Installation: testIdentity.Installation, Pool: testRunnerPoolName,
		PoolUID: runner.Labels[kube.PoolUIDLabel], RunnerID: runner.Name,
		RunnerUID: string(runner.UID), ReservationUID: runner.Annotations[kube.ReservationUIDAnnotation],
	}
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "ci-" + runner.Annotations[kube.JobIDAnnotation], Namespace: testJobNamespace,
		Labels: owner.Labels(),
	}, Status: v1.PodStatus{Phase: runner.Status.Phase}}
	jobs := f.client.CoreV1().Pods(testJobNamespace)
	if _, err := jobs.Create(f.t.Context(), pod, metav1.CreateOptions{}); err != nil {
		f.t.Fatal(err)
	}
}
