package core_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

func TestUnboundRecoveryExactOwnershipAndConfirmation(t *testing.T) {
	for _, fault := range []string{"register-ack", "bind"} {
		t.Run(fault, func(t *testing.T) {
			w := newWorld()
			w.faults[fault] = core.ErrAmbiguous
			w.apply(t, core.ErrAmbiguous, w.a)
			if len(w.local) != 1 || w.local[0].Phase != core.Reserved || len(w.remote) != 1 {
				t.Fatal("an uncertain operation lost its durable reservation")
			}
			w.restart()
			r := w.remote[0]
			foreign := []core.RemoteRunner{
				{ID: "1", Name: r.Name, Marker: r.Marker},
				{ID: "2", Name: "other", Marker: r.Marker, Ephemeral: true},
				{ID: "3", Name: r.Name, Marker: "other-installation", Ephemeral: true},
			}
			w.remote = append(w.remote, foreign...)
			w.calls = nil
			w.faults["inventory"] = core.ErrUnavailable
			w.apply(t, core.ErrUnavailable)
			w.expect(t, "inventory")
			w.now = w.now.Add(time.Second)
			w.faults["stop"] = core.ErrConflict
			w.apply(t, core.ErrConflict)
			w.expect(t, "inventory", "stop")
			w.now = w.now.Add(2 * time.Second)
			w.apply(t, core.ErrPending)
			w.expect(t, "inventory", "stop", "unregister")
			if !slices.Equal(w.remote, foreign) || len(w.local) != 1 {
				t.Fatal("deleted foreign registration or released before confirming removal")
			}
			w.apply(t, nil)
			w.expect(t, "inventory", "stop", "release")
		})
	}
}

func TestReservationAgeAndIndependentInventoryDelay(t *testing.T) {
	w := newWorld()
	w.faults["reserve-ack"] = core.ErrAmbiguous
	w.apply(t, core.ErrAmbiguous, w.a)
	w.expect(t, "reserve")
	w.restart()
	w.apply(t, core.ErrPending)
	w.now = w.now.Add(29 * time.Second)
	w.apply(t, core.ErrPending)
	w.expect(t, "inventory", "inventory")
	w.now = w.now.Add(time.Second)
	w.apply(t, nil)
	w.expect(t, "inventory", "stop", "release")
}

func TestInterruptedInventoriesResetRecoveryDelay(t *testing.T) {
	w := newWorld()
	w.faults["register"] = core.ErrAmbiguous
	w.s.QueueGeneration++
	w.apply(t, core.ErrAmbiguous, w.a)
	w.expect(t, "reserve", "register")
	w.now = w.now.Add(time.Minute)
	w.apply(t, core.ErrPending)

	w.restart()
	w.now = w.now.Add(time.Minute)
	w.apply(t, core.ErrPending)
	w.now = w.now.Add(10 * time.Second)
	w.faults["inventory"] = core.ErrUnavailable
	w.apply(t, core.ErrUnavailable)

	w.now = w.now.Add(time.Second)
	w.apply(t, core.ErrPending)
	w.now = w.now.Add(9 * time.Second)
	w.apply(t, core.ErrPending)
	w.expect(t, "inventory", "inventory", "inventory", "inventory")
	w.now = w.now.Add(time.Second)
	w.apply(t, nil)
	w.expect(t, "inventory", "stop", "release")
}

func TestUncertainAttemptsShareOneInventory(t *testing.T) {
	w := newWorld()
	w.seed(w.a, core.Reserved)
	second := w.a
	second.Job.Handle = "independent"
	w.seed(second, core.Reserved)
	w.apply(t, core.ErrPending)
	w.expect(t, "inventory")
	w.now = w.now.Add(time.Minute)
	w.apply(t, nil)
	w.expect(t, "inventory", "stop", "release", "stop", "release")
}

func TestHardFailureNotMaskedBySafetyDelay(t *testing.T) {
	w := newWorld()
	w.seed(w.a, core.Reserved)
	second := w.a
	second.Job.Handle = "independent"
	w.seed(second, core.Terminal)
	w.faults["unregister"] = core.ErrForbidden
	w.s.Executions = w.local
	err := w.Apply(t.Context(), w.s, core.Plan{})
	if !errors.Is(err, core.ErrForbidden) || errors.Is(err, core.ErrPending) {
		t.Fatal("hard failure must take precedence over a delayed attempt")
	}
}

func TestSweepGuardsLiveAndForeignRegistrations(t *testing.T) {
	w := newWorld()
	bound := w.seed(w.a, core.Bound)
	pending := w.seed(w.a, core.Reserved)
	// An ID or a pending marker independently protects a registration.
	w.remote[0].Marker = "changed-marker"
	w.remote = append(w.remote,
		core.RemoteRunner{ID: "pending", Name: pending.Name, Marker: pending.Marker, Ephemeral: true},
		core.RemoteRunner{ID: "manual", Name: bound.Name, Marker: "manual"},
		core.RemoteRunner{ID: "foreign", Name: bound.Name, Marker: "other-installation", Ephemeral: true},
	)
	w.owned[w.remote[0]], w.owned[w.remote[1]], w.owned[w.remote[2]] = true, true, true
	protected := slices.Clone(w.remote)
	orphan := core.RemoteRunner{ID: "orphan", Name: "runner", Marker: "exact", Ephemeral: true}
	w.remote = append(w.remote, orphan)
	w.owned[orphan] = true
	sweep := func(want error) {
		t.Helper()
		if err := w.Sweep(t.Context(), w.local); !errors.Is(err, want) {
			t.Fatalf("sweep returned %v, want %v", err, want)
		}
	}
	sweep(core.ErrPending)
	w.restart()
	sweep(core.ErrPending)
	w.faults["inventory"] = core.ErrUnavailable
	sweep(core.ErrUnavailable)
	sweep(core.ErrPending)
	w.owned[orphan] = false
	sweep(nil)
	w.owned[orphan] = true
	sweep(core.ErrPending)
	if len(w.remote) != len(protected)+1 {
		t.Fatal("deleted a registration before two complete, verified sweeps")
	}
	w.faults["unregister"] = core.ErrForbidden
	sweep(core.ErrForbidden)
	sweep(nil)
	if !slices.Equal(w.remote, protected) {
		t.Fatal("sweep failed to remove exactly the proven remote-only orphan")
	}
}

func TestUnboundRecoveryProtectsLiveRegistrationID(t *testing.T) {
	w := newWorld()
	reserved := w.seed(w.a, core.Reserved)
	other := w.a
	other.Job.Handle = "different"
	w.seed(other, core.Running)
	w.remote[0].Name, w.remote[0].Marker = reserved.Name, reserved.Marker
	w.apply(t, core.ErrConflict)
	w.expect(t, "inventory")
}

func TestReplacementCannotInheritAbsenceEvidence(t *testing.T) {
	w := newWorld()
	w.seed(w.a, core.Reserved)
	w.apply(t, core.ErrPending)
	w.now = w.now.Add(time.Minute)
	w.local = nil
	w.seed(w.a, core.Reserved)
	w.now = w.now.Add(time.Minute)
	w.apply(t, core.ErrPending)
	w.expect(t, "inventory", "inventory")
	w.now = w.now.Add(10 * time.Second)
	w.apply(t, nil)
	w.expect(t, "inventory", "stop", "release")
}
