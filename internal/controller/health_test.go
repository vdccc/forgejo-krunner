package controller

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"k8s.io/apimachinery/pkg/runtime"
)

func checkProbe(t *testing.T, h *healthState, method, path string, want int) {
	t.Helper()
	w := httptest.NewRecorder()
	h.Handler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, nil))
	if w.Code != want {
		t.Fatalf("%s %s: got HTTP %d, want %d", method, path, w.Code, want)
	}
	if !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") || w.Body.Len() > 96 ||
		strings.Contains(w.Body.String(), "private-material") {
		t.Fatal("probe returned non-plain, unbounded or sensitive output")
	}
}

func TestProbeFreshness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var h healthState
		h.Configure(2*time.Second, 20*time.Second)
		checkProbe(t, &h, "GET", "/livez", 200)
		checkProbe(t, &h, "GET", "/readyz", 503)
		checkProbe(t, &h, "GET", "/debug/pprof/", 404)
		checkProbe(t, &h, "HEAD", "/livez", 405)
		checkProbe(t, &h, "POST", "/readyz", 405)

		h.Pools(&infrastructure{}, managedPools{}, nil)
		h.Queue(nil)
		h.Inventory(nil)
		checkProbe(t, &h, "GET", "/readyz", 503)
		h.SetSynced(true)
		checkProbe(t, &h, "GET", "/readyz", 200)
		time.Sleep(15 * time.Second)
		checkProbe(t, &h, "GET", "/readyz", 503)
		h.Queue(nil)
		checkProbe(t, &h, "GET", "/readyz", 200)

		time.Sleep(36 * time.Second)
		h.Queue(nil)
		checkProbe(t, &h, "GET", "/readyz", 503)
		h.Inventory(nil)
		checkProbe(t, &h, "GET", "/readyz", 200)
		time.Sleep(10 * time.Second)
		checkProbe(t, &h, "GET", "/livez", 503)
		checkProbe(t, &h, "GET", "/readyz", 503)
		h.Heartbeat()
		checkProbe(t, &h, "GET", "/readyz", 200)
	})
}

func TestProbeProviderFailure(t *testing.T) {
	var h healthState
	h.Configure(time.Second, time.Minute)
	h.Pools(&infrastructure{}, managedPools{}, nil)
	h.SetSynced(true)
	h.Queue(nil)
	checkProbe(t, &h, "GET", "/readyz", 503)
	h.Inventory(nil)
	for _, observe := range []func(error){h.Queue, h.Inventory} {
		for _, err := range []error{core.ErrUnauthorized, core.ErrForbidden, core.ErrUnavailable} {
			observe(fmt.Errorf("private-material: %w", err))
			checkProbe(t, &h, "GET", "/readyz", 503)
			checkProbe(t, &h, "GET", "/livez", 200)
			observe(nil)
			checkProbe(t, &h, "GET", "/readyz", 200)
		}
	}
}

func TestManagedPoolReadiness(t *testing.T) {
	var h healthState
	h.Configure(time.Second, time.Minute)
	h.SetSynced(true)
	h.Queue(nil)
	h.Inventory(nil)
	managed := managedPools{RunnerPools: []string{"linux"}, BuildKitPools: []string{"cache"}}
	s := &infrastructure{runners: make(map[string]*runnerState), builders: make(map[string]*builderState)}
	check := func(want int) {
		t.Helper()
		h.Pools(s, managed, nil)
		checkProbe(t, &h, "GET", "/readyz", want)
	}
	check(503)
	r := &runnerState{pool: &poolapi.RunnerPool{}, namespace: testJobNamespace}
	b := &builderState{pool: &poolapi.BuildKitPool{}}
	s.runners["linux"], s.builders["cache"] = r, b
	r.pool.Spec.BuildKitPool = "cache"
	r.pool.Spec.Paused, b.pool.Spec.Paused = true, true
	check(200)
	r.pool.Spec.Paused = false
	check(503)
	b.pool.Spec.Paused = false
	check(503)

	b.pool.Spec.Shards = 2
	b.result.Ready = map[int32]bool{0: true}
	b.result.Reason = poolapi.ReasonProvisioning
	check(200)
	r.reason = poolapi.ReasonInvalidSpec
	check(503)
	r.reason = ""
	r.pool.Generation++
	check(503)
	r.pool.Status.ObservedGeneration = r.pool.Generation
	check(200)
	h.Pools(s, managed, map[string]error{"linux": core.ErrForbidden})
	checkProbe(t, &h, "GET", "/readyz", 503)
	check(200)
}

func TestSaturationAndPendingRunnerDoNotBlockReadiness(t *testing.T) {
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, nil, []runtime.Object{pool}, []fixtureJob{waitingJob(1)}, nil)
	f.reconcile()
	pods := f.runnerPods()
	if len(pods) != 1 {
		t.Fatal("expected an assigned runner")
	}
	pods[0].Status.Phase = "Pending"
	f.setRunnerStatus(&pods[0])
	f.reconcile()
	status := f.runnerPool(testRunnerPoolName).Status
	if status.AvailableSlots != 0 || status.ActiveRunners != 1 {
		t.Fatal("pending runner did not occupy the last slot")
	}
	if findCondition(t, status.Conditions, poolapi.ConditionRunnerReady).Reason != poolapi.ReasonRunnerPending {
		t.Fatal("pending diagnostic missing")
	}
	f.ctrl.health.SetSynced(true)
	checkProbe(t, &f.ctrl.health, "GET", "/readyz", 200)
}
