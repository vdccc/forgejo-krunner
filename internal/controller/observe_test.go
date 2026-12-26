package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

func observeFixture(t testing.TB, f *controllerFixture) (*observer, <-chan poolKey) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	events := make(chan poolKey, 64)
	o, err := newObserver(f.ctrl, func(k poolKey) {
		select {
		case events <- k:
		case <-ctx.Done():
		}
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		o.Wait()
	})
	if o.Synced() {
		t.Fatal("empty caches should not authorize work")
	}
	if err := o.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for len(events) > 0 {
		<-events
	}
	return o, events
}

func requireObservation(t *testing.T, events <-chan poolKey, want poolKey) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case got := <-events:
		if got != want {
			t.Fatalf("notified %+v, want %+v", got, want)
		}
	case <-ctx.Done():
		t.Fatalf("missing observation for %+v", want)
	}
}

func TestObserverJoinsReservationsWithoutCredentials(t *testing.T) {
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	foreign := &v1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: testNamespace,
		Labels: testIdentity.Labels(kube.RoleRunner, testRunnerPoolName, "other")}}
	foreign.Labels[kube.InstallationLabel] = "other"
	f := newInstallation(t, "restricted", []runtime.Object{foreign}, []runtime.Object{pool},
		[]fixtureJob{waitingJob(1)}, nil)
	f.reconcile()
	pods := f.runnerPods()
	if len(pods) != 1 {
		t.Fatal("expected a running reservation")
	}
	secrets := f.client.CoreV1().Secrets(testNamespace)
	secret, err := secrets.Get(t.Context(), pods[0].Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const lastApplied = "kubectl.kubernetes.io/last-applied-configuration"
	secret.Annotations[lastApplied] = string(secret.Data[kube.KeyToken])
	if _, err := secrets.Update(t.Context(), secret, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	o, _ := observeFixture(t, f)
	cached, err := o.secrets.List(labels.Everything())
	if err != nil || len(cached) != 1 {
		t.Fatalf("installation-scoped inventory: %d Secrets, error %v", len(cached), err)
	}
	if cached[0].Data != nil || cached[0].StringData != nil || cached[0].Annotations[lastApplied] != "" {
		t.Fatal("credential material reached the shared informer cache")
	}
	f.client.ClearActions()
	f.dyn.ClearActions()
	live, err := o.Executions()
	if err != nil || len(live) != 1 || live[0].UID != string(secret.UID) || live[0].Phase != core.Running {
		t.Fatalf("cached execution did not preserve the live reservation: %v", err)
	}
	if len(f.client.Actions())+len(f.dyn.Actions()) != 0 {
		t.Fatal("execution observation performed a live request")
	}
}

func TestObserverScopesAndInvalidatesPools(t *testing.T) {
	one := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	two := testRunnerPoolCR(t, "another", "another", testImage("job"), 1, "")
	foreign := testRunnerPoolCR(t, "foreign", testRunnerLabel, testImage("job"), 1, "")
	foreign.SetLabels(map[string]string{kube.ReleaseLabel: "not-this-release"})
	f := newControllerFixture(t, nil, []runtime.Object{one, two, foreign}, nil, nil)
	o, events := observeFixture(t, f)
	state, err := o.Pools()
	if err != nil || len(state.runners) != 2 || state.runners[testRunnerPoolName].reason != "" {
		t.Fatalf("foreign pool affected eligibility: %v", err)
	}
	state.runners[testRunnerPoolName].pool.Spec.Label = "local-edit"
	managed, err := o.Managed()
	if err != nil || !slices.Equal(managed.RunnerPools, []string{testRunnerPoolName}) {
		t.Fatalf("managed pool inventory: %+v, %v", managed, err)
	}

	// A second update on the same watch is a delivery barrier for the status
	// event. Only the desired-state change should invalidate a plan.
	client := f.dyn.Resource(poolapi.RunnerPoolGVR).Namespace(testNamespace)
	one.Object["status"] = map[string]any{"activeRunners": int64(1)}
	if _, err := client.UpdateStatus(t.Context(), one, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	two.SetGeneration(2)
	if _, err := client.Update(t.Context(), two, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	requireObservation(t, events, poolKey{"RunnerPool", two.GetName()})
	state, err = o.Pools()
	if err != nil {
		t.Fatal(err)
	}
	p := state.runners[testRunnerPoolName].pool
	if p.Spec.Label != testRunnerLabel || p.Status.ActiveRunners != 1 || state.runners[two.GetName()].pool.Generation != 2 {
		t.Fatal("cache aliased a caller edit or dropped a status/desired update")
	}
}

func TestObserverRejectsChangedBootstrapIdentity(t *testing.T) {
	for _, suffix := range []string{"-identity", "-grants"} {
		t.Run(suffix, func(t *testing.T) {
			f := newControllerFixture(t, nil, nil, nil, nil)
			o, events := observeFixture(t, f)
			cms := f.client.CoreV1().ConfigMaps(testNamespace)
			cm, err := cms.Get(t.Context(), testRelease+suffix, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if suffix == "-identity" {
				cm.UID = types.UID("new-installation")
			} else {
				cm.Annotations["meta.helm.sh/release-name"] = "foreign"
			}
			if _, err := cms.Update(t.Context(), cm, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			requireObservation(t, events, poolKey{"ConfigMap", cm.Name})
			if _, err := o.Pools(); !errors.Is(err, core.ErrConflict) || o.Synced() {
				t.Fatalf("changed bootstrap accepted: %v", err)
			}
		})
	}
}

func TestObserverRevokesJobInventory(t *testing.T) {
	ctx := t.Context()
	f := newInstallation(t, "restricted", nil, nil, nil, nil)
	stream := watch.NewRaceFreeFake()
	f.client.PrependWatchReactor("pods", func(a ktesting.Action) (bool, watch.Interface, error) {
		if a.GetNamespace() != testJobNamespace {
			return false, nil, nil
		}
		return true, stream, nil
	})
	o, events := observeFixture(t, f)
	if err := o.WatchJobs(ctx, map[string]string{testJobNamespace: "pool-uid"}); err != nil {
		t.Fatal(err)
	}
	owner := kube.JobOwner{Installation: testIdentity.Installation, PoolUID: "pool-uid", Pool: testRunnerPoolName,
		RunnerID: "runner-test", RunnerUID: "runner-uid", ReservationUID: "reservation-uid"}
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testJobNamespace, Name: "ci-work", Labels: owner.Labels()}}
	stale := pod.DeepCopy()
	stale.Name = "ci-stale"
	stale.Labels[kube.PoolUIDLabel] = "revoked"
	stale.Labels[kube.PoolLabel] = "previous"
	stream.Add(stale)
	stream.Add(pod)
	requireObservation(t, events, poolKey{"Execution", testRunnerPoolName})
	o.notify(cache.DeletedFinalStateUnknown{Key: testJobNamespace + "/ci-work", Obj: pod})
	requireObservation(t, events, poolKey{"Execution", testRunnerPoolName})

	stream.Error(&metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonForbidden, Code: 403})
	requireObservation(t, events, poolKey{})
	if o.Synced() {
		t.Fatal("a failed watch was interpreted as proof of job disappearance")
	}
	if err := o.WatchJobs(ctx, nil); err != nil || !o.Synced() {
		t.Fatalf("revoked grant blocked control inventory recovery: %v", err)
	}
	if !stream.IsStopped() {
		t.Fatal("job watch outlived its grant")
	}
}

func TestObserverReportsOnlyRelevantBuilderChanges(t *testing.T) {
	labels := testIdentity.Labels(kube.RoleBuildKit, "builder", "builder-uid")
	labels[kube.ShardLabel] = "0"
	worker := &v1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "buildkit-builder-0-worker", Namespace: testNamespace, Labels: labels,
	}}
	f := newControllerFixture(t, []runtime.Object{worker}, nil, nil, nil)
	o, events := observeFixture(t, f)
	pods := f.client.CoreV1().Pods(testNamespace)
	worker.ResourceVersion = "100"
	worker.Status.Message = "new diagnostic detail"
	if _, err := pods.UpdateStatus(t.Context(), worker, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	// A second Pod on this watch distinguishes a readiness transition from
	// the irrelevant message-only update on the first builder.
	other := worker.DeepCopy()
	other.Name, other.UID = "buildkit-other-0-worker", ""
	other.Labels[kube.BuildKitPoolLabel] = "other"
	other.Labels[kube.PoolUIDLabel] = "other-uid"
	if _, err := pods.Create(t.Context(), other, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	requireObservation(t, events, poolKey{"BuildKitPool", "other"})
	worker.Status.Conditions = []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}}
	worker.ResourceVersion = "101"
	if _, err := pods.UpdateStatus(t.Context(), worker, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	requireObservation(t, events, poolKey{"BuildKitPool", "builder"})
	if live, err := o.Executions(); err != nil || len(live) != 0 {
		t.Fatalf("builder Pod counted as a runner: %v", err)
	}
}

func TestObserverWaitsForInitialWatchRecovery(t *testing.T) {
	f := newControllerFixture(t, nil, nil, nil, nil)
	var failed bool
	f.client.PrependWatchReactor("secrets", func(ktesting.Action) (bool, watch.Interface, error) {
		if failed {
			return false, nil, nil
		}
		failed = true
		return true, nil, apierrors.NewServiceUnavailable("watch temporarily unavailable")
	})
	o, _ := observeFixture(t, f)
	if !failed || !o.Synced() {
		t.Fatal("startup did not wait for a healthy replacement watch")
	}
}

func TestObserverRejectsIncompleteInventory(t *testing.T) {
	f := newControllerFixture(t, nil, nil, nil, nil)
	f.api.denied["list secrets"] = true
	o, err := newObserver(f.ctrl, func(poolKey) {})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer o.Wait()
	defer cancel()
	if err := o.Start(ctx); !errors.Is(err, core.ErrForbidden) || o.Synced() {
		t.Fatalf("forbidden initial inventory: %v", err)
	}
	if _, err := o.Executions(); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("incomplete inventory treated as empty: %v", err)
	}
}

func TestObserverRejectsDeniedJobWatch(t *testing.T) {
	f := newControllerFixture(t, nil, nil, nil, nil)
	f.client.PrependWatchReactor("pods", func(a ktesting.Action) (bool, watch.Interface, error) {
		if a.GetNamespace() != testJobNamespace {
			return false, nil, nil
		}
		return true, nil, apierrors.NewForbidden(a.GetResource().GroupResource(), "", errDenied)
	})
	o, _ := observeFixture(t, f)
	err := o.WatchJobs(t.Context(), map[string]string{testJobNamespace: "pool-uid"})
	if !errors.Is(err, core.ErrForbidden) || o.Synced() {
		t.Fatalf("empty LIST masked forbidden WATCH: %v", err)
	}
}

func BenchmarkIdleObservation(b *testing.B) {
	pool := testRunnerPoolCR(b, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newInstallation(b, "restricted", nil, []runtime.Object{pool}, nil, nil)
	f.reconcile()
	o, _ := observeFixture(b, f)
	state, err := o.Pools()
	if err != nil {
		b.Fatal(err)
	}
	uid := state.runners[testRunnerPoolName].pool.UID
	if err := o.WatchJobs(b.Context(), map[string]string{testJobNamespace: string(uid)}); err != nil {
		b.Fatal(err)
	}
	f.client.ClearActions()
	f.dyn.ClearActions()
	b.ReportAllocs()
	for b.Loop() {
		if !o.Synced() {
			b.Fatal("lost inventory")
		}
		if executions, err := o.Executions(); err != nil || len(executions) != 0 {
			b.Fatalf("unexpected execution inventory: %v", err)
		}
	}
	if len(f.client.Actions())+len(f.dyn.Actions()) != 0 {
		b.Fatal("idle observation issued a Kubernetes request")
	}
}
