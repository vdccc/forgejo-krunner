package controller

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func statusFixture(t *testing.T) (*controllerFixture, *infrastructure) {
	t.Helper()
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 2, "")
	f := newControllerFixture(t, nil, []runtime.Object{pool}, nil, nil)
	f.reconcile()
	s, err := f.ctrl.readPools(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return f, s
}

func TestQueueConditionsAndEvents(t *testing.T) {
	f, s := statusFixture(t)
	ctx := t.Context()
	if err := f.ctrl.publish(ctx, s, nil, map[string]int32{testRunnerPoolName: 3}, nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		err    error
		status metav1.ConditionStatus
		reason string
	}{
		{core.ErrUnauthorized, metav1.ConditionFalse, poolapi.ReasonForgejoAuthenticationFailed},
		{core.ErrForbidden, metav1.ConditionFalse, poolapi.ReasonInsufficientPermissions},
		{core.ErrUnavailable, metav1.ConditionUnknown, poolapi.ReasonForgejoUnavailable},
		{nil, metav1.ConditionTrue, poolapi.ReasonReconciled},
	} {
		err := tc.err
		if err != nil {
			err = fmt.Errorf("private-material: %w", err)
		}
		if err := f.ctrl.publish(ctx, s, nil, nil, err); err != nil {
			t.Fatal(err)
		}
		p := f.runnerPool(testRunnerPoolName)
		checkQueueConditions(t, p, tc.status, tc.reason)
		f.api.writes = nil
		if err := f.ctrl.publish(ctx, s, nil, nil, err); err != nil {
			t.Fatal(err)
		}
		if len(f.api.writes) != 0 {
			t.Fatalf("unchanged queue status produced writes: %v", f.api.writes)
		}
	}
	checkTransitionEvents(t, f)
}

func checkQueueConditions(t *testing.T, p *poolapi.RunnerPool, want metav1.ConditionStatus, reason string) {
	t.Helper()
	status := p.Status
	requireReadyCondition(t, status.Conditions, want, reason)
	provider := findCondition(t, status.Conditions, poolapi.ConditionForgejoReady)
	if provider.Status != want || provider.Reason != reason {
		t.Errorf("unexpected provider condition %s/%s", provider.Status, provider.Reason)
	}
	if findCondition(t, status.Conditions, poolapi.ConditionInfrastructureReady).Status != metav1.ConditionTrue {
		t.Error("queue discovery affected infrastructure health")
	}
	for _, cond := range status.Conditions {
		if cond.ObservedGeneration != p.Generation || strings.Contains(cond.Message, "private-material") {
			t.Errorf("stale or sensitive %s condition", cond.Type)
		}
	}
	if want == metav1.ConditionTrue {
		if !status.QueueKnown || status.WaitingJobs != 0 || status.AvailableSlots != 2 {
			t.Error("empty queue did not clear the last valid backlog")
		}
	} else if status.QueueKnown || status.WaitingJobs != 3 || status.AvailableSlots != 0 {
		t.Error("failed poll reported known, dispatchable or lost the last valid backlog")
	}
}

func checkTransitionEvents(t *testing.T, f *controllerFixture) {
	t.Helper()
	pool := f.runnerPool(testRunnerPoolName)
	want := []string{poolapi.ReasonForgejoAuthenticationFailed, poolapi.ReasonInsufficientPermissions,
		poolapi.ReasonForgejoUnavailable, poolapi.ReasonReconciled}
	var n int
	for _, action := range f.client.Actions() {
		if !action.Matches("create", "events") {
			continue
		}
		e := action.(ktesting.CreateAction).GetObject().(*v1.Event)
		if n >= len(want) || e.Reason != want[n] {
			t.Fatalf("unexpected transition at event %d", n)
		}
		if e.Namespace != testNamespace || e.InvolvedObject.UID != pool.UID ||
			e.InvolvedObject.Kind != "RunnerPool" || strings.Contains(e.Message, "private-material") {
			t.Fatalf("misdirected or sensitive event %d", n)
		}
		kind := v1.EventTypeWarning
		if n == len(want)-1 {
			kind = v1.EventTypeNormal
		}
		if e.Type != kind {
			t.Fatalf("event %d: type %q, want %q", n, e.Type, kind)
		}
		n++
	}
	if n != len(want) {
		t.Fatalf("got %d transitions, want %d", n, len(want))
	}
}

func TestRunnerConditionPriority(t *testing.T) {
	r := &runnerState{pool: &poolapi.RunnerPool{}}
	for _, tc := range []struct {
		infra, provider, want string
	}{
		{poolapi.ReasonDraining, poolapi.ReasonRegistrationFailed, poolapi.ReasonDraining},
		{poolapi.ReasonInvalidSpec, poolapi.ReasonForgejoUnavailable, poolapi.ReasonInvalidSpec},
		{poolapi.ReasonDuplicateLabel, poolapi.ReasonInsufficientPermissions, poolapi.ReasonDuplicateLabel},
		{poolapi.ReasonNamespaceConflict, poolapi.ReasonForgejoUnavailable, poolapi.ReasonNamespaceConflict},
		{poolapi.ReasonProvisioningFailed, poolapi.ReasonRegistrationFailed, poolapi.ReasonProvisioningFailed},
		{poolapi.ReasonBuilderUnavailable, poolapi.ReasonRegistrationFailed, poolapi.ReasonRegistrationFailed},
		{poolapi.ReasonBuilderUnavailable, "", poolapi.ReasonBuilderUnavailable},
	} {
		r.reason = tc.infra
		status := runnerStatus(r, tc.provider, kube.Issue{}, 0, nil)
		requireReadyCondition(t, status.Conditions, metav1.ConditionFalse, tc.want)
		infra := findCondition(t, status.Conditions, poolapi.ConditionInfrastructureReady)
		if infra.Reason != tc.infra || infra.Status != metav1.ConditionFalse {
			t.Fatalf("lost infrastructure cause %s", tc.infra)
		}
	}
}

func TestRegistrationInventoryIndependentOfQueue(t *testing.T) {
	f, s := statusFixture(t)
	f.ctrl.health.Inventory(core.ErrUnauthorized)
	if err := f.ctrl.publish(t.Context(), s, nil, map[string]int32{testRunnerPoolName: 4}, nil); err != nil {
		t.Fatal(err)
	}
	status := f.runnerPool(testRunnerPoolName).Status
	if !status.QueueKnown || status.WaitingJobs != 4 {
		t.Fatal("registration inventory failure obscured a successful queue poll")
	}
	requireReadyCondition(t, status.Conditions, metav1.ConditionFalse, poolapi.ReasonForgejoAuthenticationFailed)
}

func TestRegistrationRecoveryAfterBackoff(t *testing.T) {
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, nil, []runtime.Object{pool}, []fixtureJob{waitingJob(2)}, nil)
	now := time.Now()
	f.ctrl.lifecycle.Now = func() time.Time { return now }
	f.forgejo.mu.Lock()
	f.forgejo.denied[http.MethodPost] = true
	f.forgejo.mu.Unlock()
	if err := f.ctrl.ReconcileOnce(t.Context()); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("expected rejected registration, got %v", err)
	}
	f.ctrl.health.SetSynced(true)
	checkProbe(t, &f.ctrl.health, "GET", "/readyz", 503)
	status := f.runnerPool(testRunnerPoolName).Status
	requireReadyCondition(t, status.Conditions, metav1.ConditionFalse, poolapi.ReasonInsufficientPermissions)

	f.forgejo.mu.Lock()
	delete(f.forgejo.denied, http.MethodPost)
	f.forgejo.mu.Unlock()
	f.reconcile()
	if f.forgejo.registrationCount() != 0 {
		t.Fatal("registration retried before backoff expired")
	}
	now = now.Add(time.Minute)
	f.reconcile()
	if f.forgejo.registrationCount() != 1 || len(f.runnerPods()) != 1 {
		t.Fatal("registration failure prevented later dispatch")
	}
	recovered := f.runnerPool(testRunnerPoolName).Status
	requireReadyCondition(t, recovered.Conditions, metav1.ConditionTrue, poolapi.ReasonReconciled)
	checkProbe(t, &f.ctrl.health, "GET", "/readyz", 200)
}

func TestStatusConflictRequiresFreshObservation(t *testing.T) {
	f, s := statusFixture(t)
	ctx := t.Context()
	resource := f.dyn.Resource(poolapi.RunnerPoolGVR).Namespace(testNamespace)
	obj, err := resource.Get(ctx, testRunnerPoolName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	obj.SetGeneration(obj.GetGeneration() + 1)
	if _, err := resource.Update(ctx, obj, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	conflict := true
	f.dyn.PrependReactor("update", "runnerpools", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "status" || !conflict {
			return false, nil, nil
		}
		conflict = false
		return true, nil, apierrors.NewConflict(poolapi.RunnerPoolGVR.GroupResource(), testRunnerPoolName, errDenied)
	})
	if err := f.ctrl.publish(ctx, s, nil, nil, core.ErrUnauthorized); !apierrors.IsConflict(err) {
		t.Fatal("expected status conflict to trigger a fresh observation")
	}
	if p := f.runnerPool(testRunnerPoolName); p.Status.ObservedGeneration == p.Generation {
		t.Fatal("acknowledged a generation not yet reconciled")
	}
	f.reconcile()
	p := f.runnerPool(testRunnerPoolName)
	if p.Status.ObservedGeneration != p.Generation {
		t.Fatal("fresh generation not acknowledged")
	}
	for _, cond := range p.Status.Conditions {
		if cond.ObservedGeneration != p.Generation {
			t.Fatalf("stale generation on %s", cond.Type)
		}
	}
	events, err := f.client.CoreV1().Events(testNamespace).List(ctx, metav1.ListOptions{})
	if err != nil || len(events.Items) != 0 {
		t.Fatal("uncommitted failure emitted an event")
	}
}

func TestSharedBuilderSlotsAfterCapacityReduction(t *testing.T) {
	crs := []runtime.Object{
		testBuildKitPoolCR(t, "cache", 3, 2, "16Gi"),
		testRunnerPoolCR(t, "linux", "linux", testImage("job"), 6, "cache"),
		testRunnerPoolCR(t, "arm", "arm", testImage("job"), 2, "cache"),
	}
	f := newControllerFixture(t, nil, crs, nil, nil)
	s, err := f.ctrl.readPools(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	b := s.builders["cache"]
	b.result.Reason = poolapi.ReasonProvisioning
	b.result.Ready = map[int32]bool{0: true, 2: true}
	f.ctrl.health.Inventory(nil)
	work := func(pool string, shard int32, phase string) core.Execution {
		a := core.Assignment{Pool: pool, Builder: &core.BuilderAssignment{Pool: "cache", Shard: shard}}
		return core.Execution{Assignment: a, Phase: phase}
	}
	live := []core.Execution{
		work("linux", 0, core.Running), work("linux", 0, core.Running),
		work("linux", 0, core.Stopping), work("arm", 2, core.Reserved),
		work("arm", 1, core.Bound),
	}
	if err := f.ctrl.publish(t.Context(), s, live, nil, nil); err != nil {
		t.Fatal(err)
	}
	status := f.buildkitPool("cache").Status
	if status.ReadyShards != 2 || status.AvailableSlots != 1 {
		t.Fatal("overfull or unavailable shard reduced capacity of a healthy sibling")
	}
	requireReadyCondition(t, status.Conditions, metav1.ConditionFalse, poolapi.ReasonProvisioning)
	for pool, want := range map[string]int32{"linux": 1, "arm": 0} {
		runner := f.runnerPool(pool).Status
		requireReadyCondition(t, runner.Conditions, metav1.ConditionTrue, poolapi.ReasonReconciled)
		if runner.AvailableSlots != want {
			t.Errorf("%s: got %d slots, want %d", pool, runner.AvailableSlots, want)
		}
	}
}

func TestLostRegistrationKeepsQueueKnown(t *testing.T) {
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, nil, []runtime.Object{pool}, []fixtureJob{waitingJob(2)}, nil)
	f.forgejo.mu.Lock()
	f.forgejo.loseRegistration = true
	f.forgejo.mu.Unlock()
	if err := f.ctrl.ReconcileOnce(t.Context()); !errors.Is(err, core.ErrAmbiguous) {
		t.Fatal("expected an uncertain registration outcome")
	}
	status := f.runnerPool(testRunnerPoolName).Status
	if !status.QueueKnown || status.WaitingJobs != 1 || status.AvailableSlots != 0 {
		t.Fatal("a lost registration reply must hold capacity without obscuring the waiting queue")
	}
	requireReadyCondition(t, status.Conditions, metav1.ConditionFalse, poolapi.ReasonRegistrationFailed)
	f.ctrl.health.SetSynced(true)
	checkProbe(t, &f.ctrl.health, "GET", "/readyz", 503)
}
