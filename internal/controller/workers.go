package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/forgejo"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
)

const (
	pollEvent       = "Queue"
	sweepEvent      = "Sweep"
	retrySweepEvent = "RetrySweep"
	heartbeatEvent  = "Heartbeat"
	pollTimeout     = 10 * time.Second
)

var errIntervals = errors.New("poll interval must be at least one second; sweep and resync intervals must be positive")

type poolKey struct{ kind, name string }

type queueView struct {
	generation uint64
	at         time.Time
	jobs       []core.Job
	err        error
}

// The poller publishes immutable views; only the event loop owns infrastructure,
// the executor and the lifecycle. No provider request runs under the event lock.
type worker struct {
	c      *Controller
	obs    *observer
	clock  clock.WithTicker
	events workqueue.TypedRateLimitingInterface[poolKey]
	latest atomic.Pointer[queueView]

	mu    sync.Mutex // pairs desired invalidation with enqueue and batch collection
	epoch uint64

	state     *infrastructure
	prepared  uint64
	current   *queueView
	sweep     bool
	uncertain bool
}

// Run owns the probe server and all watches until cancellation. Do not call
// ReconcileOnce concurrently. Shutdown never retires an active reservation.
func (c *Controller) Run(ctx context.Context) error {
	if c.config.PollInterval < time.Second || c.config.ResyncInterval <= 0 || c.config.SweepInterval <= 0 {
		return errIntervals
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", ":8080")
	if err != nil {
		return fmt.Errorf("listen for controller probes: %w", err)
	}
	server := &http.Server{
		Handler: c.health.Handler(), ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second,
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var serveErr error
	wg.Go(func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			serveErr = fmt.Errorf("serve controller probes: %w", err)
			cancel()
		}
	})

	err = c.runWorker(ctx, clock.RealClock{}, rand.Float64)
	cancel()
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	shutdownErr := server.Shutdown(cleanup)
	if shutdownErr != nil {
		_ = server.Close()
	}
	wg.Wait()
	return errors.Join(err, serveErr, shutdownErr)
}

func newWorker(c *Controller, clk clock.WithTicker) (*worker, error) {
	limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[poolKey](time.Second, time.Minute)
	cfg := workqueue.TypedRateLimitingQueueConfig[poolKey]{Clock: clk}
	w := &worker{c: c, clock: clk, sweep: true,
		events: workqueue.NewTypedRateLimitingQueueWithConfig(limiter, cfg)}
	obs, err := newObserver(c, w.changed)
	if err != nil {
		w.events.ShutDown()
		return nil, err
	}
	w.obs = obs
	return w, nil
}

func (c *Controller) runWorker(ctx context.Context, clk clock.WithTicker, random func() float64) error {
	w, err := newWorker(c, clk)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var started atomic.Bool
	defer func() {
		cancel()
		wg.Wait()
		w.obs.Wait()
		c.guard = nil
		c.health.SetSynced(false)
		if last := w.latest.Load(); last != nil {
			c.generation = last.generation
		}
	}()

	c.health.Heartbeat()
	wg.Go(func() { w.periodic(ctx, &started) })
	if err := w.obs.Start(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("synchronize controller inventory: %w", err)
	}
	started.Store(true)
	c.guard = w.guard
	w.changed(poolKey{})
	wg.Go(func() { w.poll(ctx, random) })
	for ctx.Err() == nil && w.process(ctx) {
	}
	return nil
}

func (w *worker) periodic(ctx context.Context, started *atomic.Bool) {
	defer w.events.ShutDown()
	heartbeat := w.clock.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	resync := w.clock.NewTicker(min(w.c.config.ResyncInterval, 24*time.Hour))
	defer resync.Stop()
	sweep := w.clock.NewTicker(w.c.config.SweepInterval)
	defer sweep.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-heartbeat.C():
			if !started.Load() {
				w.c.health.Heartbeat()
				continue
			}
			w.events.Add(poolKey{kind: heartbeatEvent})
		case <-resync.C():
			w.changed(poolKey{})
		case <-sweep.C():
			w.events.Add(poolKey{kind: sweepEvent})
		}
	}
}

func (w *worker) poll(ctx context.Context, random func() float64) {
	interval := w.c.config.PollInterval
	var backoff time.Duration
	for generation := w.c.generation + 1; ctx.Err() == nil; generation++ {
		request, cancel := context.WithTimeout(ctx, pollTimeout)
		jobs, err := w.c.jobs.ListJobs(request)
		if err == nil {
			err = request.Err()
		}
		cancel()
		if ctx.Err() != nil {
			return
		}

		delay := pollDelay(interval, &backoff, err, random)
		if err != nil {
			slog.WarnContext(ctx, "Forgejo queue unavailable", "retryAfter", delay)
			jobs = nil
		}
		timer := w.clock.NewTimer(delay)
		w.latest.Store(&queueView{generation: generation, at: w.clock.Now(), jobs: jobs, err: err})
		w.events.Add(poolKey{kind: pollEvent})
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
	}
}

func pollDelay(interval time.Duration, backoff *time.Duration, err error, random func() float64) time.Duration {
	// Missing projected credentials fail locally, so recheck the mount at
	// normal cadence even if an earlier HTTP failure accumulated backoff.
	if err == nil || forgejo.IsMissingToken(err) {
		*backoff = 0
		return interval
	}
	previous := *backoff
	*backoff = min(time.Minute, max(interval, 2*previous))
	jittered := time.Duration(float64(*backoff) * (0.8 + 0.4*random()))
	return min(time.Minute, max(jittered, forgejo.RetryAfter(err)))
}

func (w *worker) changed(key poolKey) {
	// Our own per-attempt writes must not invalidate the next start in the
	// same capacity-accounted plan. Refresh their inventory on the next pass.
	if key.kind == "Execution" {
		w.events.Add(key)
		return
	}
	w.c.health.SetSynced(false)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.epoch++
	w.events.Add(key)
}

// Collect a bounded burst. Events received while processing an existing key
// remain dirty in client-go until Done, so no change is lost during I/O.
func (w *worker) collect(first poolKey) (map[poolKey]bool, uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := w.events.Len()
	keys := make(map[poolKey]bool, n+1)
	keys[first] = true
	for range n {
		key, _ := w.events.Get()
		keys[key] = true
	}
	return keys, w.epoch
}
