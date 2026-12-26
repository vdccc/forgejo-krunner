package core_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

func TestDispatchRequiresCurrentWaitingSnapshot(t *testing.T) {
	w := newWorld()
	w.s.QueueKnown = false
	w.apply(t, nil, w.a)
	w.s.QueueKnown = true
	w.s.Jobs[0].State = "running"
	w.apply(t, nil, w.a)
	w.s.Jobs[0].State = "waiting"
	w.s.Pools[0].Eligible = false
	w.apply(t, nil, w.a)
	w.s.Pools[0].Eligible = true
	w.s.Pools[0].Generation++
	w.apply(t, nil, w.a)
	w.expect(t)

	w.a.Generation++
	w.apply(t, nil, w.a, w.a)
	w.expect(t, "reserve", "register", "bind", "start")
	w.apply(t, nil, w.a)
	w.expect(t)
	if len(w.local) != 1 || w.local[0].Phase != core.Running || len(w.remote) != 1 {
		t.Fatal("expected exactly one running reservation and registration")
	}
}

func TestExistingReservationRecoveredEvenWithStalePlan(t *testing.T) {
	w := newWorld()
	w.seed(w.a, core.Bound)
	// The plan predates an acknowledged bind. Reserve returns the durable
	// assignment and must not grant permission to create a second registration.
	err := w.Apply(t.Context(), w.s, core.Plan{Start: []core.Assignment{w.a}})
	if err != nil {
		t.Fatal(err)
	}
	w.expect(t, "reserve", "start")
}

func TestCancelledPassStopsProvisioning(t *testing.T) {
	w := newWorld()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	w.cancel = cancel
	err := w.Apply(ctx, w.s, core.Plan{Start: []core.Assignment{w.a}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation returned %v", err)
	}
	w.expect(t, "reserve", "register")
	w.restart()
	w.apply(t, core.ErrPending)
	w.expect(t, "inventory", "stop", "unregister")
}

func TestRestartAcrossStartBoundary(t *testing.T) {
	for _, tc := range []struct {
		fault, phase string
		want         []string
	}{
		{"bind-ack", core.Bound, []string{"start"}},
		{"start", core.Bound, []string{"start"}},
		{"intent-ack", core.Starting, []string{"stop", "unregister", "release"}},
		{"start-ack", core.Running, nil},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			w := newWorld()
			w.faults[tc.fault] = core.ErrAmbiguous
			w.apply(t, core.ErrAmbiguous, w.a)
			if len(w.local) != 1 || w.local[0].Phase != tc.phase || len(w.remote) != 1 {
				t.Fatal("lost acknowledgement prematurely discarded a reservation or credential")
			}
			w.calls = nil
			w.restart()
			w.apply(t, nil)
			w.expect(t, tc.want...)
			if tc.phase == core.Starting {
				w.apply(t, core.ErrPending, w.a)
				w.expect(t)
				w.s.QueueGeneration++
				w.apply(t, nil, w.a)
				w.expect(t, "reserve", "register", "bind", "start")
			}
		})
	}
}

func TestBoundHoldsForTransientFailures(t *testing.T) {
	w := newWorld()
	w.a.Builder = &core.BuilderAssignment{Pool: "shared", Shard: 1}
	w.s.Pools[0].Builder = "shared"
	w.seed(w.a, core.Bound)
	w.s.QueueKnown = false
	w.apply(t, nil)
	w.s.QueueKnown = true
	w.apply(t, core.ErrPending)
	ready := map[int32]bool{0: true}
	w.s.Builders = map[string]core.Capacity{"shared": {Shards: 2, Slots: 1, Ready: ready}}
	w.apply(t, core.ErrPending)
	ready[1] = true
	w.s.Pools[0].Eligible = false
	w.apply(t, core.ErrPending)
	w.expect(t)
	w.s.Pools[0].Eligible = true
	w.apply(t, nil)
	w.expect(t, "start")
}

func TestOnlyUnlaunchedAssignmentsRetireOnSpecChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*core.Snapshot)
	}{
		{"generation", func(s *core.Snapshot) { s.Pools[0].Generation++ }},
		{"replacement", func(s *core.Snapshot) { s.Pools[0].UID = "uid-b" }},
		{"removed", func(s *core.Snapshot) { s.Pools = nil }},
		{"label", func(s *core.Snapshot) { s.Jobs[0].Labels = []string{"other"} }},
		{"drain", func(s *core.Snapshot) { s.Pools[0].Draining = true }},
		{"builder", func(s *core.Snapshot) { s.Pools[0].Builder = "shared" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld()
			w.seed(w.a, core.Bound)
			tc.change(&w.s)
			w.apply(t, nil)
			w.expect(t, "stop", "unregister", "release")
			w.seed(w.a, core.Running)
			w.apply(t, nil)
			w.s.QueueGeneration++
			w.s.Jobs[0].State = "running"
			w.apply(t, nil)
			w.expect(t)
		})
	}
}

func TestAbsenceRequiresTwoDistinctCompletePolls(t *testing.T) {
	w := newWorld()
	w.seed(w.a, core.Running)
	w.s.Jobs = nil
	w.apply(t, nil)
	w.apply(t, nil)
	w.expect(t)

	w.s.QueueGeneration++
	w.s.QueueKnown = false
	w.apply(t, nil)
	w.s.QueueKnown = true
	w.s.QueueGeneration++
	w.apply(t, nil)

	j := w.a.Job
	j.Handle, j.State, j.Labels = "", "other", nil
	w.s.Jobs = []core.Job{j}
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.s.Jobs = nil
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.expect(t)

	w.restart()
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.expect(t)
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.expect(t, "stop", "unregister", "release")
}

func TestConflictingRowsProvePresenceButNotCancellation(t *testing.T) {
	w := newWorld()
	w.seed(w.a, core.Running)
	cancelled := w.a.Job
	cancelled.State = "cancelled"
	w.s.Jobs = append(w.s.Jobs, cancelled)
	w.apply(t, nil)
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.expect(t)
	w.s.Jobs = []core.Job{cancelled}
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.expect(t, "stop", "unregister", "release")
}

func TestRetirementOrderSurvivesFailedWrites(t *testing.T) {
	for _, tc := range []struct {
		fault string
		err   error
		calls []string
	}{
		{"stop", core.ErrConflict, []string{"stop"}},
		{"stop-ack", core.ErrPending, []string{"stop"}},
		{"stop-ack", core.ErrAmbiguous, []string{"stop"}},
		{"unregister", core.ErrForbidden, []string{"stop", "unregister"}},
		{"unregister-ack", core.ErrAmbiguous, []string{"stop", "unregister"}},
		{"release", core.ErrUnavailable, []string{"stop", "unregister", "release"}},
		{"release-ack", core.ErrAmbiguous, []string{"stop", "unregister", "release"}},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			w := newWorld()
			w.s.QueueKnown = false
			w.seed(w.a, core.Terminal)
			w.faults[tc.fault] = tc.err
			w.apply(t, tc.err)
			w.expect(t, tc.calls...)
			w.restart()
			w.apply(t, nil)
			if len(w.local)+len(w.remote) != 0 {
				t.Fatal("terminal cleanup leaked work during a queue outage")
			}
		})
	}
}

func TestBackoffIsPerAttemptAndErrorsAreSafe(t *testing.T) {
	w := newWorld()
	other := w.a
	other.Job.Handle, other.Job.ID = "second", 500
	w.s.Jobs = append(w.s.Jobs, other.Job)
	w.faults["register"] = fmt.Errorf("sensitive response: %w", core.ErrForbidden)
	plan := core.Plan{Start: []core.Assignment{w.a, other}}
	err := w.Apply(t.Context(), w.s, plan)
	failure, ok := errors.AsType[*core.AttemptError](err)
	if !ok || failure.Pool != w.a.Pool || !errors.Is(err, core.ErrForbidden) || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("attempt failure must identify pool and unwrap cause without leaking provider text")
	}
	if len(w.local) != 1 || w.local[0].Job.ID != other.Job.ID || w.local[0].Phase != core.Running {
		t.Fatal("registration failure blocked an independent start")
	}
	w.calls = nil
	for _, delay := range []time.Duration{1, 2, 4, 8, 16, 32, 60, 60} {
		w.s.QueueGeneration++
		w.now = w.now.Add(delay*time.Second - time.Millisecond)
		w.apply(t, core.ErrPending, w.a)
		w.expect(t)
		if !errors.Is(w.RegistrationFailures()[w.a.Pool], core.ErrForbidden) {
			t.Fatal("registration failure was forgotten during backoff")
		}
		w.now = w.now.Add(time.Millisecond)
		w.faults["register"] = core.ErrForbidden
		w.apply(t, core.ErrForbidden, w.a)
		w.expect(t, "reserve", "register", "stop", "release")
	}
	w.s.QueueGeneration++
	w.now = w.now.Add(time.Minute)
	w.apply(t, nil, w.a)
	if len(w.RegistrationFailures()) != 0 || len(w.remote) != 2 {
		t.Fatal("registration did not recover after permission repair")
	}
}
