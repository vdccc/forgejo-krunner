package core_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

// world outlives the lifecycle, like the two external stores. Faults ending in
// "-ack" happen after the state change; all others happen before it.
type world struct {
	*core.Lifecycle
	now    time.Time
	s      core.Snapshot
	a      core.Assignment
	serial int
	local  []core.Execution
	remote []core.RemoteRunner
	owned  map[core.RemoteRunner]bool
	calls  []string
	faults map[string]error
	cancel context.CancelFunc
}

func newWorld() *world {
	p := core.Pool{Name: "linux", UID: "uid-a", Generation: 3, Label: "ubuntu", Limit: 2, Eligible: true}
	j := core.Job{
		Handle: "private-attempt", ID: 412, Attempt: 2, RepoID: 8,
		Labels: []string{p.Label}, State: "waiting",
	}
	w := &world{
		now: time.Unix(1_700_000_000, 0),
		s: core.Snapshot{
			QueueKnown: true, QueueGeneration: 1, Jobs: []core.Job{j}, Pools: []core.Pool{p},
		},
		a:      core.Assignment{Pool: p.Name, PoolUID: p.UID, Generation: p.Generation, Job: j},
		faults: make(map[string]error), owned: make(map[core.RemoteRunner]bool),
	}
	w.restart()
	return w
}

func (w *world) restart() {
	w.Lifecycle = &core.Lifecycle{Executor: w, Registry: w, Now: func() time.Time { return w.now }}
}

func (w *world) apply(t *testing.T, want error, start ...core.Assignment) {
	t.Helper()
	w.s.Executions, _ = w.List(t.Context())
	err := w.Apply(t.Context(), w.s, core.Plan{Start: start})
	if !errors.Is(err, want) {
		t.Fatalf("apply returned %v, want %v; calls %v", err, want, w.calls)
	}
}

func (w *world) expect(t *testing.T, calls ...string) {
	t.Helper()
	if !slices.Equal(w.calls, calls) {
		t.Fatalf("calls %v, want %v", w.calls, calls)
	}
	w.calls = nil
}

func (w *world) fault(op string) error {
	err := w.faults[op]
	delete(w.faults, op)
	return err
}

func (w *world) call(op string) error {
	w.calls = append(w.calls, op)
	return w.fault(op)
}

func (w *world) seed(a core.Assignment, phase string) core.Execution {
	w.serial++
	uid := strconv.Itoa(w.serial)
	e := core.Execution{Assignment: a, Phase: phase, UID: uid, Key: "res-" + uid,
		Name: "runner-" + uid, Marker: "installation:reservation:" + uid, Since: w.now}
	if phase != core.Reserved {
		e.RegistrationID = "remote-" + uid
		w.remote = append(w.remote, core.RemoteRunner{
			Name: e.Name, Marker: e.Marker, ID: e.RegistrationID, Ephemeral: true,
		})
	}
	w.local = append(w.local, e)
	return e
}

func (w *world) List(context.Context) ([]core.Execution, error) {
	return slices.Clone(w.local), nil
}

func (w *world) Reserve(_ context.Context, a core.Assignment) (core.Reservation, bool, error) {
	if err := w.call("reserve"); err != nil {
		return core.Reservation{}, false, err
	}
	for _, e := range w.local {
		if e.Job.Handle == a.Job.Handle {
			return core.Reservation{Execution: e}, false, nil
		}
	}
	e := w.seed(a, core.Reserved)
	return core.Reservation{Execution: e}, true, w.fault("reserve-ack")
}

func (w *world) record(uid string) *core.Execution {
	for i := range w.local {
		if w.local[i].UID == uid {
			return &w.local[i]
		}
	}
	return nil
}

func (w *world) Bind(_ context.Context, r core.Reservation, reg core.Registration) error {
	if err := w.call("bind"); err != nil {
		return err
	}
	e := w.record(r.UID)
	if e == nil || e.Phase != core.Reserved || reg.Token != "one-use" {
		return core.ErrConflict
	}
	e.Phase, e.RegistrationID = core.Bound, reg.ID
	return w.fault("bind-ack")
}

func (w *world) Start(_ context.Context, r core.Reservation) error {
	if err := w.call("start"); err != nil {
		return err
	}
	e := w.record(r.UID)
	if e == nil || e.Phase != core.Bound || e.RegistrationID != r.RegistrationID {
		return core.ErrConflict
	}
	e.Phase = core.Starting
	if err := w.fault("intent-ack"); err != nil {
		return err
	}
	e.Phase = core.Running
	return w.fault("start-ack")
}

func (w *world) Stop(_ context.Context, e core.Execution) error {
	if err := w.call("stop"); err != nil {
		return err
	}
	live := w.record(e.UID)
	if live == nil || live.RegistrationID != e.RegistrationID {
		return core.ErrConflict
	}
	live.Phase = core.Stopping
	return w.fault("stop-ack")
}

func (w *world) Release(_ context.Context, e core.Execution) error {
	if err := w.call("release"); err != nil {
		return err
	}
	w.local = slices.DeleteFunc(w.local, func(live core.Execution) bool { return live.UID == e.UID })
	return w.fault("release-ack")
}

func (w *world) Register(_ context.Context, name, marker string) (core.Registration, error) {
	if err := w.call("register"); err != nil {
		return core.Registration{}, err
	}
	id := "external-" + strconv.Itoa(w.serial)
	w.remote = append(w.remote, core.RemoteRunner{ID: id, Name: name, Marker: marker, Ephemeral: true})
	if w.cancel != nil {
		w.cancel()
	}
	if err := w.fault("register-ack"); err != nil {
		return core.Registration{}, err
	}
	return core.Registration{ID: id, UUID: "remote-uuid", Token: "one-use"}, nil
}

func (w *world) Unregister(_ context.Context, id string) error {
	if err := w.call("unregister"); err != nil {
		return err
	}
	w.remote = slices.DeleteFunc(w.remote, func(r core.RemoteRunner) bool { return r.ID == id })
	return w.fault("unregister-ack")
}

func (w *world) ListRunners(context.Context) ([]core.RemoteRunner, error) {
	return slices.Clone(w.remote), w.call("inventory")
}

func (w *world) CanReap(_ context.Context, r core.RemoteRunner) (bool, error) {
	return w.owned[r], w.call("verify")
}
