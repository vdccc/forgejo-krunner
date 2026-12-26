package core_test

import (
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

func TestUnclaimedRunnerDrainRequiresFreshQueue(t *testing.T) {
	w := newWorld()
	w.seed(w.a, core.Running)
	w.s.Pools[0].Draining = true
	w.apply(t, nil)
	w.apply(t, nil)
	w.s.QueueKnown = false
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.s.QueueKnown = true
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.expect(t)

	w.s.QueueGeneration++
	w.apply(t, nil)
	w.expect(t, "stop", "unregister", "release")
}

func TestDrainPreservesClaimDespiteStaleWaitingRows(t *testing.T) {
	w := newWorld()
	w.seed(w.a, core.Running)
	w.s.Jobs[0].State = "running"
	w.apply(t, nil)
	w.s.Pools[0].Draining = true
	w.s.Jobs[0].State = "waiting"
	for range 3 {
		w.s.QueueGeneration++
		w.apply(t, nil)
	}
	w.expect(t)
	w.s.Jobs[0].State = "completed"
	w.s.QueueGeneration++
	w.apply(t, nil)
	w.expect(t, "stop", "unregister", "release")
}

func TestSkippedPollBreaksRetirementEvidence(t *testing.T) {
	for _, draining := range []bool{false, true} {
		w := newWorld()
		w.seed(w.a, core.Running)
		w.s.Pools[0].Draining = draining
		if !draining {
			w.s.Jobs = nil
		}
		w.apply(t, nil)
		w.s.QueueGeneration += 2
		w.apply(t, nil)
		w.apply(t, nil)
		w.expect(t)
		w.s.QueueGeneration++
		w.apply(t, nil)
		w.expect(t, "stop", "unregister", "release")
	}
}
