package scheduler_test

import (
	"maps"
	"math"
	"strconv"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/scheduler"
)

func pool(name string, limit int32, builder string) core.Pool {
	return core.Pool{
		Name: name, UID: name + "-uid", Label: name, Builder: builder, Limit: limit, Eligible: true,
	}
}

func waiting(id int64, labels ...string) core.Job {
	return core.Job{
		ID: id, Attempt: 1, Handle: strconv.FormatInt(id, 10), Labels: labels, State: "waiting",
	}
}

func builders(slots int32) map[string]core.Capacity {
	return map[string]core.Capacity{
		"shared": {
			Pool: "shared", Shards: 2, Slots: slots, Ready: map[int32]bool{0: true, 1: true},
		},
	}
}

func TestPendingReservationsAndReruns(t *testing.T) {
	s := core.Snapshot{
		QueueKnown: true,
		Pools:      []core.Pool{pool("linux", 2, "shared")},
		Builders:   builders(1),
		Jobs:       []core.Job{waiting(3, "linux"), waiting(1, "linux"), waiting(2, "linux")},
	}
	s.Pools[0].Generation = 7
	plan := scheduler.Schedule(s, scheduler.Affinity{})
	if len(plan.Start) != 2 || plan.Waiting["linux"] != 3 || plan.Active["linux"] != 2 {
		t.Fatal("expected two starts and three waiting jobs")
	}
	for i, a := range plan.Start {
		if a.Job.ID != int64(i+1) || a.PoolUID != s.Pools[0].UID || a.Builder.Shard != int32(i) {
			t.Fatalf("incorrect job order, pool identity or shard at index %d", i)
		}
		if a.Generation != s.Pools[0].Generation {
			t.Fatal("assignment lost its pool generation")
		}
		s.Executions = append(s.Executions, core.Execution{Assignment: a, Phase: core.Reserved})
	}
	plan = scheduler.Schedule(s, scheduler.Affinity{})
	if len(plan.Start) != 0 || plan.Waiting["linux"] != 3 || plan.Active["linux"] != 2 {
		t.Fatal("pending reservations must remain both occupied and waiting")
	}

	s.Executions = s.Executions[:1]
	s.Executions = append(s.Executions, s.Executions[0])
	rerun := waiting(1, "linux")
	rerun.Attempt, rerun.Handle = 2, "rerun"
	s.Jobs = append(s.Jobs, rerun, rerun)
	plan = scheduler.Schedule(s, scheduler.Affinity{})
	if len(plan.Start) != 1 || plan.Start[0].Job.Handle != rerun.Handle || plan.Start[0].Builder.Shard != 1 {
		t.Fatal("rerun should occupy the second slot independently of the first attempt")
	}
	if plan.Waiting["linux"] != 4 || plan.Active["linux"] != 2 {
		t.Fatal("duplicate records inflated occupancy or waiting count")
	}
}

func TestSharedCapacityAndGlobalOrder(t *testing.T) {
	first := waiting(10, "z")
	first.Handle = "a"
	second := waiting(10, "a")
	second.Handle = "b"
	third := waiting(10, "a")
	third.Attempt = 2
	s := core.Snapshot{
		QueueKnown: true,
		Pools:      []core.Pool{pool("a", 3, "shared"), pool("z", 1, "shared"), pool("cpu", 1, "")},
		Builders:   builders(1),
		Jobs:       []core.Job{third, waiting(11, "cpu"), second, first, waiting(12, "z")},
	}
	for range 2 {
		plan := scheduler.Schedule(s, scheduler.Affinity{})
		if len(plan.Start) != 3 || plan.Start[0].Job.Handle != first.Handle || plan.Start[1].Job.Handle != second.Handle {
			t.Fatal("shared capacity should go to oldest attempts, with ties broken by handle")
		}
		if a := plan.Start[2]; a.Pool != "cpu" || a.Builder != nil {
			t.Fatal("saturated builder blocked unrelated work")
		}
		if s.Jobs[0].Attempt != 2 || s.Builders["shared"].Used != nil {
			t.Fatal("planning mutated snapshot")
		}
	}
}

func TestMatchEligibility(t *testing.T) {
	duplicate := pool("duplicate", 2, "")
	duplicate.Label, duplicate.Eligible = "ambiguous", false
	paused := pool("paused", 1, "")
	paused.Eligible = false
	draining := pool("draining", 1, "")
	draining.Draining = true
	missing := waiting(1, "ok")
	missing.Handle = ""
	running := waiting(2, "ok")
	running.State = "running"
	s := core.Snapshot{
		QueueKnown: true,
		Pools: []core.Pool{
			pool("ambiguous", 1, ""), duplicate, paused, draining, pool("", 1, ""),
			pool("ok", 8, ""), pool("other", 1, ""), pool("zero", 0, ""),
		},
		Jobs: []core.Job{
			missing, running, waiting(3), waiting(4, "ok", "other"), waiting(5, ""),
			waiting(6, "unknown"), waiting(7, "ambiguous"), waiting(8, "paused"),
			waiting(9, "ok"), waiting(9, "other"), waiting(10, "zero"), waiting(11, "ok"),
			waiting(12, "draining"),
		},
	}
	plan := scheduler.Schedule(s, nil)
	if len(plan.Start) != 1 || plan.Start[0].Job.ID != 11 {
		t.Fatal("only unambiguous single-label waiting work may start in an eligible pool")
	}
	waitingCounts := map[string]int32{"ok": 1, "paused": 1, "draining": 1, "zero": 1}
	if !maps.Equal(plan.Waiting, waitingCounts) {
		t.Fatalf("unexpected waiting counts: %v", plan.Waiting)
	}
}

func TestExistingWorkSurvivesCapacityChanges(t *testing.T) {
	s := core.Snapshot{
		QueueKnown: true,
		Pools:      []core.Pool{pool("small", 1, ""), pool("other", 2, "shared")},
		Jobs:       []core.Job{waiting(3, "small"), waiting(4, "other"), waiting(1, "other")},
		Builders:   builders(1),
	}
	phases := []string{core.Reserved, core.Bound, core.Starting, core.Running, core.Stopping, core.Terminal}
	for i, phase := range phases {
		a := core.Assignment{Pool: "small", Job: waiting(int64(i+1), "small")}
		s.Executions = append(s.Executions, core.Execution{Assignment: a, Phase: phase})
	}
	// The deleted pool still owns a slot, and its handle now has a different label.
	s.Executions[0].Pool = "deleted"
	s.Executions[0].Builder = &core.BuilderAssignment{Pool: "shared", Shard: 0}
	s.Jobs = append(s.Jobs, waiting(7, "small"), waiting(8, "other"), waiting(9, "other"))
	plan := scheduler.Schedule(s, scheduler.Affinity{})
	if len(plan.Start) != 1 || plan.Start[0].Job.ID != 8 || plan.Start[0].Builder.Shard != 1 {
		t.Fatal("expected only the free slot to be assigned to new work")
	}
	s.QueueKnown = false
	plan = scheduler.Schedule(s, scheduler.Affinity{})
	if len(plan.Start) != 0 || plan.Active["small"] != 5 || plan.Active["deleted"] != 1 {
		t.Fatal("failed inventory should suspend starts without losing occupancy")
	}
}

func TestShardPreferenceAndFallback(t *testing.T) {
	c := core.Capacity{
		Pool: "shared", Shards: 3, Slots: 2, Ready: map[int32]bool{0: true, 1: true, 2: true},
		Used: map[int32]int32{0: 2, 1: 2},
	}
	s := core.Snapshot{
		QueueKnown: true,
		Pools:      []core.Pool{pool("linux", 4, "shared")},
		Builders:   map[string]core.Capacity{"shared": c},
		Jobs:       []core.Job{waiting(1, "linux"), waiting(2, "linux"), waiting(3, "linux"), waiting(4, "linux")},
	}
	for i, repo := range []int64{7, 7, 7, math.MinInt64} {
		s.Jobs[i].RepoID = repo
	}
	plan := scheduler.Schedule(s, scheduler.Affinity{})
	want := []int32{1, 1, 0, 2}
	if len(plan.Start) != len(want) || !maps.Equal(c.Used, map[int32]int32{0: 2, 1: 2}) {
		t.Fatal("stale capacity was reused or mutated")
	}
	for i, shard := range want {
		if got := plan.Start[i].Builder.Shard; got != shard {
			t.Fatalf("assignment %d: shard %d, want %d", i, got, shard)
		}
	}
	c.Ready[1] = false
	plan = scheduler.Schedule(s, scheduler.Affinity{})
	if len(plan.Start) != 4 || plan.Start[0].Builder.Shard != 0 || plan.Start[1].Builder.Shard != 2 {
		t.Fatal("unready preferred shard should fall back to least-loaded ready shards")
	}
}

func TestMissingCapacity(t *testing.T) {
	s := core.Snapshot{
		QueueKnown: true,
		Pools:      []core.Pool{pool("linux", 1, "shared")},
		Jobs:       []core.Job{waiting(1, "linux")},
	}
	if len(scheduler.Schedule(s, scheduler.Affinity{}).Start) != 0 {
		t.Fatal("assigned a missing builder")
	}
	s.Builders = builders(1)
	for _, limits := range [][2]int32{{0, 1}, {-1, 1}, {1, 0}, {1, -1}, {1, 1}} {
		c := s.Builders["shared"]
		c.Shards, c.Slots = limits[0], limits[1]
		c.Ready[0] = c.Shards != 1 || c.Slots != 1
		s.Builders["shared"] = c
		if len(scheduler.Schedule(s, scheduler.Affinity{}).Start) != 0 {
			t.Fatalf("assigned unavailable builder with bounds %v", limits)
		}
	}
}

func BenchmarkSchedule(b *testing.B) {
	s := core.Snapshot{QueueKnown: true, Builders: builders(16)}
	for _, name := range []string{"a", "b", "c", "d"} {
		s.Pools = append(s.Pools, pool(name, 16, "shared"))
	}
	for i := range 80 {
		p := s.Pools[i%4]
		j := waiting(int64(80-i), p.Label)
		j.RepoID = int64(i)
		if i >= 16 {
			s.Jobs = append(s.Jobs, j)
			continue
		}
		a := core.Assignment{Job: j, Pool: p.Name, PoolUID: p.UID}
		a.Builder = &core.BuilderAssignment{Pool: "shared", Shard: int32(i % 2)}
		s.Executions = append(s.Executions, core.Execution{Assignment: a, Phase: core.Running})
	}
	b.ReportAllocs()
	for b.Loop() {
		scheduler.Schedule(s, scheduler.Affinity{})
	}
}
