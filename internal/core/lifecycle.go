package core

import (
	"context"
	"errors"
	"slices"
	"time"
)

// Lifecycle is owned by a single writer. Apply, Sweep and RegistrationFailures
// must not overlap. Now defaults to time.Now. Only observations and backoff are
// in memory; losing them delays recovery rather than authorizing a new start.
type Lifecycle struct {
	Registry RunnerRegistry
	Executor Executor
	Now      func() time.Time

	attempts map[string]*attempt
	orphans  map[RemoteRunner]bool
}

// AttemptError retains the cause for classification without rendering provider
// errors (which may contain credentials). Pool is empty for scope-wide failures.
type AttemptError struct {
	Pool string
	Err  error
}

func (e *AttemptError) Error() string {
	if e.Pool == "" {
		return "runner inventory or orphan cleanup failed"
	}
	return "runner attempt failed for pool " + e.Pool
}

func (e *AttemptError) Unwrap() error { return e.Err }

// RegistrationFailures reports failed creations, including attempts in backoff.
// A nil map means no failures. The map belongs to the caller.
func (l *Lifecycle) RegistrationFailures() map[string]error {
	var failures map[string]error
	for _, a := range l.attempts {
		if failure := a.registrationFailure; failure != nil {
			if failures == nil {
				failures = make(map[string]error)
			}
			failures[failure.Pool] = failure
		}
	}
	return failures
}

func (l *Lifecycle) now() time.Time {
	if l.Now != nil {
		return l.Now()
	}
	return time.Now()
}

type attempt struct {
	uid                 string
	seen                bool
	missing, unclaimed  confirmation
	claimed             bool
	fenced              bool
	fencedGeneration    uint64
	retryAt             time.Time
	delay               time.Duration
	registrationFailure *AttemptError
	checkAfter          time.Time
	removedMatch        bool
}

type pass struct {
	*Lifecycle
	Snapshot
	jobs      JobIndex
	pools     map[string]*Pool
	inventory *runnerInventory
	result    outcome
}

// Apply reconciles durable records before new starts. The caller supplies a
// complete local snapshot and a plan computed from it, in queue generation order.
// ErrPending alone indicates more evidence is needed, not a failed operation.
func (l *Lifecycle) Apply(ctx context.Context, s Snapshot, plan Plan) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(l.attempts)+len(s.Executions)+len(plan.Start) == 0 {
		return nil
	}
	if l.attempts == nil {
		l.attempts = make(map[string]*attempt, len(s.Executions)+len(plan.Start))
	}
	p := pass{Lifecycle: l, Snapshot: s}
	if s.QueueKnown {
		p.jobs = IndexJobs(s.Jobs)
	}
	defer p.forgetFinished()

	for i := range s.Executions {
		if ctx.Err() != nil {
			break
		}
		p.observe(ctx, s.Executions[i])
	}
	for i := range plan.Start {
		if !s.QueueKnown || ctx.Err() != nil {
			break
		}
		p.dispatch(ctx, plan.Start[i])
	}
	return p.result.err(ctx)
}

func (p *pass) forgetFinished() {
	for handle, a := range p.attempts {
		if a.seen {
			a.seen = false
			continue
		}
		// A second infrastructure wake can carry the same waiting queue
		// even after a release. Only a fresh poll can justify another try.
		if a.fenced && p.QueueGeneration <= a.fencedGeneration {
			continue
		}
		if !a.retryAt.IsZero() && p.now().Before(a.retryAt) &&
			(!p.QueueKnown || p.jobs.ByHandle[handle] != nil) {
			continue
		}
		delete(p.attempts, handle)
	}
}

func (p *pass) track(handle string) *attempt {
	a := p.attempts[handle]
	if a == nil {
		a = new(attempt)
		p.attempts[handle] = a
	}
	return a
}

func (p *pass) observe(ctx context.Context, e Execution) {
	a := p.track(e.Job.Handle)
	if a.seen {
		return
	}
	if a.uid != "" && a.uid != e.UID {
		*a = attempt{}
	}
	a.seen, a.uid = true, e.UID
	// Observe even during backoff: a failed poll or reappearance must break
	// the absence sequence before the next cleanup attempt.
	absent := a.missing.observe(p.QueueKnown && !p.jobs.present(e.Job), p.QueueGeneration)
	unclaimed := p.unclaimed(a, e)
	if !a.retryAt.IsZero() && p.now().Before(a.retryAt) {
		p.result.pending = true
		return
	}
	p.finish(a, e.Pool, p.reconcile(ctx, a, e, absent || unclaimed))
}

type confirmation struct {
	last      uint64
	seen      bool
	confirmed bool
}

func (c *confirmation) observe(match bool, generation uint64) bool {
	if !match || !c.seen || generation < c.last || generation-c.last > 1 {
		*c = confirmation{last: generation, seen: match}
	} else if generation > c.last {
		c.last, c.confirmed = generation, true
	}
	return c.confirmed
}

// A launched runner may still be waiting for its image or its first claim.
// Never cancel on the queue snapshot that preceded the drain, a stale wake,
// or a waiting row that contradicts a previously observed claim.
func (p *pass) unclaimed(a *attempt, e Execution) bool {
	job := p.jobs.ByHandle[e.Job.Handle]
	if job != nil && job.State == "running" {
		a.claimed = true
	}
	waiting := !a.claimed && e.Phase == Running && job != nil && job.State == "waiting" &&
		job.ID == e.Job.ID && job.Attempt == e.Job.Attempt && job.RepoID == e.Job.RepoID &&
		!p.jobs.anonymous[attemptID{job.ID, job.Attempt}]
	if waiting {
		pool := p.pool(e.Pool)
		waiting = pool != nil && pool.UID == e.PoolUID && pool.Draining
	}
	return a.unclaimed.observe(waiting, p.QueueGeneration)
}

func (p *pass) finish(a *attempt, pool string, err error) {
	p.result.add(pool, err)
	switch {
	case err == nil:
		a.retryAt, a.delay = time.Time{}, 0
	case !errors.Is(err, ErrPending):
		a.delay = min(time.Minute, max(time.Second, 2*a.delay))
		a.retryAt = p.now().Add(a.delay)
	}
}

func (p *pass) reconcile(ctx context.Context, a *attempt, e Execution, retire bool) error {
	if e.Phase == Reserved || (e.Phase == Stopping && e.RegistrationID == "") {
		return p.recoverUnbound(ctx, a, e)
	}
	switch e.Phase {
	case Starting, Stopping, Terminal:
		// Starting is a persisted create intent with no observed workload.
		// Stop must verify absence live; never replay a possibly started job.
		return p.retire(ctx, a, e)
	case Running, Bound:
		job := p.jobs.ByHandle[e.Job.Handle]
		if retire || completed(job) {
			return p.retire(ctx, a, e)
		}
		if e.Phase == Running || job == nil || job.State != "waiting" {
			return nil
		}
		ready, obsolete := p.launchable(e.Assignment, job)
		if obsolete {
			return p.retire(ctx, a, e)
		}
		if ready {
			return p.Executor.Start(ctx, Reservation{Execution: e})
		}
		return ErrPending
	default:
		return ErrConflict
	}
}

func completed(job *Job) bool {
	if job != nil {
		switch job.State {
		case "completed", "cancelled", "canceled", "success", "failure", "skipped":
			return true
		}
	}
	return false
}

func (p *pass) pool(name string) *Pool {
	if p.pools == nil {
		p.pools = make(map[string]*Pool, len(p.Pools))
		for i := range p.Pools {
			p.pools[p.Pools[i].Name] = &p.Pools[i]
		}
	}
	return p.pools[name]
}

// launchable distinguishes an obsolete assignment from transiently missing
// prerequisites. Both prohibit starts, but only the former requires retirement.
func (p *pass) launchable(a Assignment, job *Job) (ready, obsolete bool) {
	pool := p.pool(a.Pool)
	if pool == nil || pool.Draining || pool.UID != a.PoolUID || pool.Generation != a.Generation ||
		len(job.Labels) != 1 || job.Labels[0] != pool.Label || !slices.Equal(job.Labels, a.Job.Labels) ||
		job.ID != a.Job.ID || job.Attempt != a.Job.Attempt || job.RepoID != a.Job.RepoID {
		return false, true
	}
	if b := a.Builder; b != nil {
		c := p.Builders[b.Pool]
		if b.Pool != pool.Builder || b.Shard < 0 || c.Shards > 0 && b.Shard >= c.Shards {
			return false, true
		}
		return pool.Eligible && c.Shards > 0 && c.Slots > 0 && c.Ready[b.Shard], false
	}
	return pool.Eligible && pool.Builder == "", pool.Builder != ""
}

func (p *pass) dispatch(ctx context.Context, next Assignment) {
	job := p.jobs.ByHandle[next.Job.Handle]
	if job == nil || job.State != "waiting" {
		return
	}
	if ready, _ := p.launchable(next, job); !ready {
		return
	}
	a := p.track(next.Job.Handle)
	if a.seen {
		return
	}
	a.seen = true
	if a.fenced && p.QueueGeneration <= a.fencedGeneration ||
		!a.retryAt.IsZero() && p.now().Before(a.retryAt) {
		p.result.pending = true
		return
	}
	p.finish(a, next.Pool, p.reserve(ctx, a, next))
}

func (p *pass) reserve(ctx context.Context, a *attempt, next Assignment) error {
	r, created, err := p.Executor.Reserve(ctx, next)
	if err != nil {
		return err
	}
	if a.uid != r.UID {
		*a = attempt{uid: r.UID, seen: true, delay: a.delay}
	}
	a.fenced, a.fencedGeneration = true, p.QueueGeneration
	if !created {
		return p.reconcile(ctx, a, r.Execution, false)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	reg, err := p.Registry.Register(ctx, r.Name, r.Marker)
	if err != nil {
		a.registrationFailure = &AttemptError{Pool: r.Pool, Err: err}
		if !errors.Is(err, ErrAmbiguous) && ctx.Err() == nil {
			// A definite rejection created no remote credential.
			p.result.add(r.Pool, p.retire(ctx, a, r.Execution))
		}
		return err
	}
	a.registrationFailure = nil
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.Executor.Bind(ctx, r, reg); err != nil {
		// An unacknowledged bind may already hold the only credential.
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.Phase, r.RegistrationID = Bound, reg.ID
	return p.Executor.Start(ctx, r)
}

func (p *pass) retire(ctx context.Context, a *attempt, e Execution) error {
	if err := p.Executor.Stop(ctx, e); err != nil {
		return err
	}
	if e.RegistrationID != "" {
		if err := p.Registry.Unregister(ctx, e.RegistrationID); err != nil {
			return err
		}
	}
	// Fence even an unacknowledged release: the durable record may be gone.
	a.fenced, a.fencedGeneration = true, p.QueueGeneration
	return p.Executor.Release(ctx, e)
}

// A safety delay should never hide a concurrent hard failure behind Is(Pending).
type outcome struct {
	pending bool
	failed  []error
}

func (o *outcome) add(pool string, err error) {
	if errors.Is(err, ErrPending) {
		o.pending = true
	} else if err != nil {
		o.failed = append(o.failed, &AttemptError{Pool: pool, Err: err})
	}
}

func (o *outcome) err(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		o.failed = append(o.failed, err)
	}
	if len(o.failed) > 0 {
		return errors.Join(o.failed...)
	}
	if o.pending {
		return ErrPending
	}
	return nil
}
