// Package scheduler plans starts from a single immutable observation.
package scheduler

import (
	"cmp"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

// Affinity favors a repository's cache shard over a less busy alternative.
type Affinity struct{}

var _ core.BuilderAllocator = Affinity{}

func (Affinity) Allocate(job core.Job, c core.Capacity) (core.BuilderAssignment, bool) {
	if c.Shards <= 0 || c.Slots <= 0 {
		return core.BuilderAssignment{}, false
	}
	preferred := int32(-1)
	if job.RepoID >= 0 {
		preferred = int32(job.RepoID % int64(c.Shards))
	}
	best, load := int32(-1), c.Slots
	for shard := range c.Shards {
		used := c.Used[shard]
		if !c.Ready[shard] || used >= c.Slots {
			continue
		}
		if shard == preferred {
			best = shard
			break
		}
		if used < load {
			best, load = shard, used
		}
	}
	if best < 0 {
		return core.BuilderAssignment{}, false
	}
	return core.BuilderAssignment{Pool: c.Pool, Shard: best}, true
}

type candidate struct {
	job  *core.Job
	pool *core.Pool
}

// Schedule counts all live reservations plus planned starts as active. Waiting
// reflects the provider queue, including attempts reserved but not yet claimed.
// A nil allocator permits only pools without builders. Job labels remain shared
// with the immutable snapshot.
func Schedule(s core.Snapshot, allocator core.BuilderAllocator) core.Plan {
	var plan core.Plan
	if len(s.Executions) == 0 && (!s.QueueKnown || len(s.Jobs) == 0) {
		return plan
	}
	plan.Active = make(map[string]int32, len(s.Pools))
	occupied := make(map[string]bool, len(s.Executions))
	usage := make(builderUsage, len(s.Builders))
	for i := range s.Executions {
		e := &s.Executions[i]
		if e.Job.Handle != "" && occupied[e.Job.Handle] {
			continue
		}
		occupied[e.Job.Handle] = true
		plan.Active[e.Pool]++
		if b := e.Builder; b != nil {
			usage.shards(b.Pool)[b.Shard]++
		}
	}
	if !s.QueueKnown || len(s.Jobs) == 0 {
		return plan
	}

	plan.Waiting = make(map[string]int32, len(s.Pools))
	queue := candidates(s, plan, occupied)
	for _, next := range queue {
		p := next.pool
		if plan.Active[p.Name] >= p.Limit {
			continue
		}
		a := core.Assignment{Job: *next.job, Pool: p.Name, PoolUID: p.UID, Generation: p.Generation}
		if p.Builder != "" {
			b, ok := usage.allocate(a.Job, p.Builder, s.Builders[p.Builder], allocator)
			if !ok {
				continue
			}
			a.Builder = new(b)
		}
		plan.Start = append(plan.Start, a)
		plan.Active[p.Name]++
	}
	return plan
}

// Occupancy comes only from executions and this plan, never a previous
// Capacity.Used observation which could already include those executions.
type builderUsage map[string]map[int32]int32

func (u builderUsage) shards(name string) map[int32]int32 {
	if u[name] == nil {
		u[name] = make(map[int32]int32)
	}
	return u[name]
}

func (u builderUsage) allocate(
	job core.Job, name string, c core.Capacity, allocator core.BuilderAllocator,
) (core.BuilderAssignment, bool) {
	if allocator == nil || c.Shards <= 0 || c.Slots <= 0 {
		return core.BuilderAssignment{}, false
	}
	c.Pool, c.Used = name, u[name]
	b, ok := allocator.Allocate(job, c)
	if !ok || b.Pool != name || b.Shard < 0 || b.Shard >= c.Shards ||
		!c.Ready[b.Shard] || c.Used[b.Shard] >= c.Slots {
		return core.BuilderAssignment{}, false
	}
	u.shards(name)[b.Shard]++
	return b, true
}

func candidates(s core.Snapshot, plan core.Plan, occupied map[string]bool) []candidate {
	owners := make(map[string]*core.Pool, len(s.Pools))
	for i := range s.Pools {
		p := &s.Pools[i]
		if _, duplicate := owners[p.Label]; duplicate {
			owners[p.Label] = nil
			continue
		}
		owners[p.Label] = p
	}

	var queue []candidate
	jobs := core.IndexJobs(s.Jobs).ByHandle
	for handle, j := range jobs {
		if j == nil || j.State != "waiting" || len(j.Labels) != 1 || j.Labels[0] == "" {
			continue
		}
		p := owners[j.Labels[0]]
		if p == nil {
			continue
		}
		plan.Waiting[p.Name]++
		if !p.Eligible || p.Draining || occupied[handle] || plan.Active[p.Name] >= p.Limit {
			continue
		}
		if queue == nil {
			queue = make([]candidate, 0, len(jobs))
		}
		queue = append(queue, candidate{j, p})
	}
	slices.SortFunc(queue, func(a, b candidate) int {
		return cmp.Or(cmp.Compare(a.job.ID, b.job.ID), cmp.Compare(a.job.Attempt, b.job.Attempt),
			cmp.Compare(a.job.Handle, b.job.Handle))
	})
	return queue
}
