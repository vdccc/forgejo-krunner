package controller

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/forgejo"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	ktesting "k8s.io/client-go/testing"
	clocktesting "k8s.io/utils/clock/testing"
)

func TestPollBackoffAndCredentialRecovery(t *testing.T) {
	const interval = 2 * time.Second
	var backoff time.Duration
	middle := func() float64 { return 0.5 }
	delay := func(err error) time.Duration { return pollDelay(interval, &backoff, err, middle) }
	for _, seconds := range []time.Duration{2, 4, 8, 16, 32, 60, 60} {
		if got := delay(core.ErrUnavailable); got != seconds*time.Second {
			t.Fatalf("retry delay %v, want %vs", got, int(seconds))
		}
	}
	low := func() float64 { return 0 }
	if delay(nil) != interval || pollDelay(interval, &backoff, core.ErrForbidden, low) != 1600*time.Millisecond {
		t.Fatal("success did not restore initial jittered backoff")
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "45")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	token := filepath.Join(t.TempDir(), "token")
	provider, err := forgejo.New(server.URL, testForgejoScope, token, "")
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.ListJobs(t.Context())
	if !errors.Is(err, core.ErrUnauthorized) || delay(err) != interval {
		t.Fatal("missing projected token stayed in HTTP backoff")
	}
	if err := os.WriteFile(token, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = provider.ListJobs(t.Context())
	if got := delay(err); got != 45*time.Second {
		t.Fatalf("server retry delay ignored after restoring the token: %v", got)
	}
}

type countedDiscovery struct {
	core.JobSource
	core.RunnerRegistry
	polls, inventories atomic.Int32
}

func (d *countedDiscovery) ListJobs(ctx context.Context) ([]core.Job, error) {
	d.polls.Add(1)
	return d.JobSource.ListJobs(ctx)
}

func (d *countedDiscovery) ListRunners(ctx context.Context) ([]core.RemoteRunner, error) {
	d.inventories.Add(1)
	return d.RunnerRegistry.ListRunners(ctx)
}

func syncedWorker(t *testing.T, holdEvents bool) (*controllerFixture, *worker, *clocktesting.FakeClock) {
	t.Helper()
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, nil, []runtime.Object{pool}, nil, nil)
	f.reconcile()
	if holdEvents {
		// Simulate a connected watch lagging behind acknowledged creates. Live
		// GETs and LISTs still go through the ordinary fixture object tracker.
		for _, resource := range []string{"pods", "secrets"} {
			f.client.PrependWatchReactor(resource, func(ktesting.Action) (bool, watch.Interface, error) {
				return true, watch.NewRaceFreeFake(), nil
			})
		}
	}
	clk := clocktesting.NewFakeClock(time.Now())
	w, err := newWorker(f.ctrl, clk)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		cancel()
		w.events.ShutDown()
		w.obs.Wait()
	})
	if err := w.obs.Start(ctx); err != nil {
		t.Fatal(err)
	}
	f.ctrl.guard = w.guard
	w.changed(poolKey{})
	if !w.process(ctx) || w.state == nil {
		t.Fatal("controller did not prepare a converged installation")
	}
	return f, w, clk
}

func TestIdlePollReadsOnlyQueue(t *testing.T) {
	f, w, clk := syncedWorker(t, false)
	provider := &countedDiscovery{JobSource: f.ctrl.jobs, RunnerRegistry: f.ctrl.lifecycle.Registry}
	f.ctrl.jobs, f.ctrl.lifecycle.Registry = provider, provider
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	wg.Go(func() {
		w.poll(ctx, func() float64 { return 0.5 })
		w.events.ShutDown()
	})
	if !w.process(ctx) || provider.inventories.Load() != 1 {
		t.Fatal("initial registration inventory missing")
	}
	f.client.ClearActions()
	f.dyn.ClearActions()
	clk.Step(f.ctrl.config.PollInterval)
	if !w.process(ctx) || provider.polls.Load() != 2 || provider.inventories.Load() != 1 {
		t.Fatalf("two polls: queue reads=%d registration reads=%d", provider.polls.Load(), provider.inventories.Load())
	}
	if n := len(f.client.Actions()) + len(f.dyn.Actions()); n != 0 {
		t.Fatalf("converged idle poll made %d Kubernetes requests", n)
	}
}

func waitingView(w *worker, generation uint64, id int64) *queueView {
	job := core.Job{Handle: testHandle(id, 1), ID: id, Attempt: 1, RepoID: 1,
		Labels: []string{testRunnerLabel}, State: "waiting"}
	return &queueView{generation: generation, at: w.clock.Now(), jobs: []core.Job{job}}
}

func processView(t *testing.T, w *worker, view *queueView) {
	t.Helper()
	w.latest.Store(view)
	w.events.Add(poolKey{kind: pollEvent})
	if !w.process(t.Context()) || w.current != view {
		t.Fatal("worker did not consume the queue observation")
	}
}

func TestStaleQueueAndLaggingReservationWatch(t *testing.T) {
	f, w, clk := syncedWorker(t, true)
	view := waitingView(w, 2, 31)
	clk.Step(2*f.ctrl.config.PollInterval + pollTimeout + time.Second)
	processView(t, w, view)
	if f.forgejo.registrationCount() != 0 || f.runnerPool(testRunnerPoolName).Status.QueueKnown {
		t.Fatal("expired waiting job treated as a fresh poll")
	}
	processView(t, w, waitingView(w, 3, 31))
	if len(f.runnerPods()) != 1 {
		t.Fatal("fresh poll did not launch the waiting job")
	}
	processView(t, w, waitingView(w, 4, 32))
	if f.forgejo.registrationCount() != 1 || len(f.runnerPods()) != 1 {
		t.Fatal("lagging watches freed an occupied runner slot")
	}
}

func TestDirtyGenerationDuringBindBlocksStart(t *testing.T) {
	f, w, _ := syncedWorker(t, true)
	f.client.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		w.changed(poolKey{"RunnerPool", testRunnerPoolName})
		return false, nil, nil
	})
	processView(t, w, waitingView(w, 2, 41))
	if f.forgejo.registrationCount() != 1 || len(f.runnerPods()) != 0 {
		t.Fatal("launch passed a desired-state change between registration and start")
	}
	processView(t, w, waitingView(w, 3, 41))
	if f.forgejo.registrationCount() != 1 || len(f.runnerPods()) != 1 {
		t.Fatal("reconciliation did not resume the existing bound reservation")
	}
}

func TestPollDuringRegistration(t *testing.T) {
	for _, changed := range []bool{false, true} {
		f, w, _ := syncedWorker(t, true)
		f.client.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
			latest := waitingView(w, 3, 41)
			if changed {
				latest.jobs[0].State = "cancelled"
			}
			w.latest.Store(latest)
			return false, nil, nil
		})
		processView(t, w, waitingView(w, 2, 41))
		if f.forgejo.registrationCount() != 1 || (len(f.runnerPods()) == 1) == changed {
			t.Fatalf("incorrect launch across poll, changed=%v", changed)
		}
	}
}

func TestFailedSweepWaitsForRetry(t *testing.T) {
	f, w, _ := syncedWorker(t, true)
	provider := &countedDiscovery{RunnerRegistry: f.ctrl.lifecycle.Registry}
	f.ctrl.lifecycle.Registry = provider
	f.forgejo.mu.Lock()
	f.forgejo.denied[http.MethodGet] = true
	f.forgejo.mu.Unlock()

	processView(t, w, waitingView(w, 2, 42))
	processView(t, w, waitingView(w, 3, 42))
	if provider.inventories.Load() != 1 || f.forgejo.registrationCount() != 0 {
		t.Fatal("ordinary queue wake retried a failed sweep or allowed a start")
	}
	f.forgejo.mu.Lock()
	delete(f.forgejo.denied, http.MethodGet)
	f.forgejo.mu.Unlock()
	w.events.Add(poolKey{kind: sweepEvent})
	processView(t, w, waitingView(w, 4, 42))
	if provider.inventories.Load() != 2 || f.forgejo.registrationCount() != 1 {
		t.Fatal("successful sweep did not unblock dispatch")
	}
}

type blockedDiscovery struct{ entered chan struct{} }

func (d blockedDiscovery) ListJobs(ctx context.Context) ([]core.Job, error) {
	close(d.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestBlockedDiscoveryDoesNotBlockPoolCreation(t *testing.T) {
	f := newControllerFixture(t, nil, nil, nil, nil)
	discovery := blockedDiscovery{entered: make(chan struct{})}
	f.ctrl.jobs = discovery
	created := make(chan struct{}, 1)
	f.client.PrependReactor("create", "resourcequotas", func(ktesting.Action) (bool, runtime.Object, error) {
		created <- struct{}{}
		return false, nil, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	clk := clocktesting.NewFakeClock(time.Now())
	done := make(chan error, 1)
	go func() { done <- f.ctrl.runWorker(ctx, clk, func() float64 { return 0.5 }) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("controller shutdown: %v", err)
		}
	}()

	select {
	case <-discovery.entered:
	case <-ctx.Done():
		t.Fatal("discovery did not start")
	}
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	client := f.dyn.Resource(poolapi.RunnerPoolGVR).Namespace(testNamespace)
	if _, err := client.Create(ctx, pool, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-created:
	case <-ctx.Done():
		t.Fatal("blocked queue request stalled infrastructure reconciliation")
	}
}
