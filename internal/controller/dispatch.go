package controller

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/core"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

func (w *worker) process(ctx context.Context) bool {
	first, shutdown := w.events.Get()
	if shutdown || ctx.Err() != nil {
		return false
	}
	keys, epoch := w.collect(first)
	w.c.health.Heartbeat()
	if len(keys) == 1 && first.kind == heartbeatEvent {
		w.events.Done(first)
		return true
	}

	dirty := make(map[poolKey]bool, len(keys))
	for key := range keys {
		switch key.kind {
		case sweepEvent:
			w.sweep = true
		case retrySweepEvent:
			w.sweep = w.sweep || w.c.inventoryFailed
		case pollEvent:
			w.draining(dirty)
		case heartbeatEvent:
		default:
			dirty[key] = true
		}
	}
	setupErr, applyErr := w.reconcile(ctx, dirty, epoch)
	for key := range keys {
		if key.kind != retrySweepEvent && (setupErr == nil || !dirty[key]) && applyErr == nil {
			w.events.Forget(key)
		}
		w.events.Done(key)
	}
	if ctx.Err() == nil {
		w.retry(ctx, dirty, setupErr, applyErr)
	}
	return true
}

// A finalizer can be waiting on an external registration or an object not
// watched by this installation. A successful poll is another chance to finish.
func (w *worker) draining(dirty map[poolKey]bool) {
	if w.state == nil || !w.state.deleting {
		return
	}
	for name, r := range w.state.runners {
		if r.pool.DeletionTimestamp != nil {
			dirty[poolKey{"RunnerPool", name}] = true
		}
	}
	for name, b := range w.state.builders {
		if b.pool.DeletionTimestamp != nil {
			dirty[poolKey{"BuildKitPool", name}] = true
		}
	}
}

func (w *worker) retry(ctx context.Context, dirty map[poolKey]bool, setupErr, applyErr error) {
	if setupErr != nil {
		slog.WarnContext(ctx, "pool reconciliation incomplete", "keys", len(dirty))
		for key := range dirty {
			w.events.AddRateLimited(key)
		}
	}
	if applyErr == nil {
		return
	}
	// Lifecycle retains per-attempt backoff. Only a status/identity conflict
	// requires fresh desired state as well as a fresh execution inventory.
	slog.WarnContext(ctx, "controller apply incomplete")
	if errors.Is(applyErr, core.ErrConflict) || apierrors.IsConflict(applyErr) {
		w.events.AddRateLimited(poolKey{})
	}
}

func (w *worker) reconcile(ctx context.Context, dirty map[poolKey]bool, epoch uint64) (error, error) {
	var setupErr error
	if len(dirty) != 0 {
		setupErr = w.refresh(ctx, dirty, epoch)
	}
	if w.state == nil {
		w.c.health.SetSynced(false)
		return setupErr, nil
	}
	if w.latest.Load() == nil {
		return setupErr, nil
	}

	observed := w.c.lastObserved
	if len(dirty) == 0 {
		var err error
		observed, err = w.inventory(ctx)
		if err != nil {
			w.c.health.SetSynced(false)
			w.uncertain = true
			return setupErr, err
		}
	}
	if !w.valid() {
		w.c.health.SetSynced(false)
		return setupErr, nil
	}
	view := w.latest.Load()
	if w.c.inventoryFailed && w.current != nil && w.current.err != nil && view.err == nil {
		w.sweep = true
	}
	w.current = view
	w.c.health.SetSynced(true)
	err := w.dispatch(ctx, observed)
	w.uncertain = err != nil
	if w.sweep || errors.Is(err, core.ErrAmbiguous) {
		w.sweep = false
		key := poolKey{kind: retrySweepEvent}
		if w.c.inventoryFailed {
			w.events.AddRateLimited(key)
		} else {
			w.events.Forget(key)
		}
	}
	return setupErr, err
}

// Start each provisioning pass from authoritative occupancy. In particular a
// just-created reservation can still be absent from both local informer stores.
func (w *worker) refresh(ctx context.Context, dirty map[poolKey]bool, epoch uint64) error {
	previous := w.state
	w.state = nil
	s, err := w.obs.Pools()
	if err != nil {
		return err
	}
	live, err := w.c.store.List(ctx)
	if err != nil {
		return err
	}
	setupErr := w.c.prepareChanged(ctx, s, previous, live, dirty)
	if !s.prepared {
		return setupErr
	}
	if err := w.obs.WatchJobs(ctx, s.namespaces); err != nil {
		return err
	}
	if !w.obs.Synced() {
		return core.ErrUnavailable
	}
	w.prepared = epoch
	if !w.valid() {
		// The next pass must include changes that arrived during preparation
		// as well as the abandoned batch. A nil previous state forces that.
		w.events.Add(poolKey{})
		return setupErr
	}
	w.state = s
	w.c.lastObserved = live
	w.uncertain = false
	if delay := w.c.renewAt.Sub(w.clock.Now()); delay > 0 {
		w.events.AddAfter(poolKey{}, delay)
	}
	return setupErr
}

func (w *worker) inventory(ctx context.Context) ([]core.Execution, error) {
	if !w.uncertain {
		observed, err := w.obs.Executions()
		if err != nil {
			return nil, err
		}
		if sameReservations(w.c.lastObserved, observed) {
			return observed, nil
		}
	}
	live, err := w.c.store.List(ctx)
	if err == nil {
		w.c.lastObserved = live
	}
	return live, err
}

// Ignore lister order, but never let a stale phase replay a start or a missing
// reservation free a slot. The launch snapshot is immutable for a given UID.
func sameReservations(live, cached []core.Execution) bool {
	if len(live) != len(cached) {
		return false
	}
	if len(live) == 0 {
		return true
	}
	byUID := make(map[string]*core.Execution, len(live))
	for i := range live {
		byUID[live[i].UID] = &live[i]
	}
	for i := range cached {
		e := &cached[i]
		l := byUID[e.UID]
		if l == nil || l.Phase != e.Phase || l.RegistrationID != e.RegistrationID || l.Key != e.Key {
			return false
		}
		delete(byUID, e.UID)
	}
	return true
}

func (w *worker) dispatch(ctx context.Context, observed []core.Execution) error {
	view := w.current
	queueErr := view.err
	if queueErr == nil && !w.fresh() {
		queueErr = core.ErrUnavailable
	}
	snapshot := core.Snapshot{QueueGeneration: view.generation, QueueKnown: queueErr == nil}
	if snapshot.QueueKnown {
		snapshot.Jobs = view.jobs
	}
	return w.c.apply(ctx, w.state, observed, snapshot, queueErr, w.sweep)
}

func (w *worker) valid() bool {
	w.mu.Lock()
	current := w.epoch == w.prepared
	w.mu.Unlock()
	return current && w.obs.Synced()
}

func (w *worker) fresh() bool {
	interval := w.c.config.PollInterval
	deadline := w.current.at.Add(pollTimeout).Add(interval).Add(interval)
	return !w.clock.Now().After(deadline)
}

// Called just before both reservation and launch; a new observation can arrive
// even while the preceding assignment's registration request is in flight.
func (w *worker) guard(ctx context.Context, a core.Assignment) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !w.fresh() || !w.valid() {
		return core.ErrPending
	}
	// A slow registration can straddle a poll. A repeated observation of
	// exactly the same waiting attempt must not starve that launch.
	latest := w.latest.Load()
	if latest == w.current {
		return nil
	}
	if latest.err != nil {
		return core.ErrPending
	}
	job := core.IndexJobs(latest.jobs).ByHandle[a.Job.Handle]
	if job == nil || job.State != "waiting" || job.ID != a.Job.ID || job.Attempt != a.Job.Attempt ||
		job.RepoID != a.Job.RepoID || !slices.Equal(job.Labels, a.Job.Labels) {
		return core.ErrPending
	}
	return nil
}
