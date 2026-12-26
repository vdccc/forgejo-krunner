package core

import (
	"context"
	"time"
)

// One full, lazily acquired inventory serves every uncertain registration in
// this pass. A partial response can prove neither a match nor an absence.
type runnerInventory struct {
	byMarker map[string][]RemoteRunner
	live     map[string]bool
	observed time.Time
	err      error
}

func (p *pass) runners(ctx context.Context) *runnerInventory {
	if p.inventory != nil {
		return p.inventory
	}
	list, err := p.Registry.ListRunners(ctx)
	inv := &runnerInventory{err: err, observed: p.now()}
	p.inventory = inv
	if err != nil {
		return inv
	}
	inv.live = make(map[string]bool, len(p.Executions))
	for i := range p.Executions {
		inv.live[p.Executions[i].RegistrationID] = true
	}
	inv.byMarker = make(map[string][]RemoteRunner)
	for _, r := range list {
		if r.Ephemeral && r.Marker != "" {
			inv.byMarker[r.Marker] = append(inv.byMarker[r.Marker], r)
		}
	}
	return inv
}

func (p *pass) recoverUnbound(ctx context.Context, a *attempt, e Execution) error {
	if p.inventory == nil && !a.checkAfter.IsZero() && p.now().Before(a.checkAfter) {
		return ErrPending
	}
	inv := p.runners(ctx)
	if inv.err != nil {
		a.checkAfter = time.Time{}
		return inv.err
	}

	var matched bool
	for _, r := range inv.byMarker[e.Marker] {
		if r.Name != e.Name {
			continue
		}
		if inv.live[r.ID] {
			return ErrConflict
		}
		if !matched {
			a.checkAfter = time.Time{}
			if err := p.Executor.Stop(ctx, e); err != nil {
				return err
			}
			matched = true
		}
		if err := p.Registry.Unregister(ctx, r.ID); err != nil {
			return err
		}
	}
	if matched {
		// Confirm disappearance in a subsequent complete inventory, not this
		// pre-delete view. On restart we conservatively take the longer path.
		a.removedMatch = true
		return ErrPending
	}
	if !a.removedMatch {
		if a.checkAfter.IsZero() {
			a.checkAfter = inv.observed.Add(10 * time.Second)
		}
		if inv.observed.Before(a.checkAfter) || inv.observed.Sub(e.Since) < 30*time.Second {
			return ErrPending
		}
	}
	return p.retire(ctx, a, e)
}

// Sweep removes only remote-only registrations observed in two consecutive
// complete sweeps. CanReap validates the exact installation, marker and name,
// and rechecks the live anchor and local work immediately before deletion.
func (l *Lifecycle) Sweep(ctx context.Context, executions []Execution) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	list, err := l.Registry.ListRunners(ctx)
	if err != nil {
		l.orphans = nil
		return &AttemptError{Err: err}
	}
	live := make(map[string]bool, len(executions))
	markers := make(map[string]bool, len(executions))
	for i := range executions {
		live[executions[i].RegistrationID] = true
		markers[executions[i].Marker] = true
	}

	var next map[RemoteRunner]bool
	var result outcome
	for _, r := range list {
		if ctx.Err() != nil {
			break
		}
		if !r.Ephemeral || r.Marker == "" || live[r.ID] || markers[r.Marker] {
			continue
		}
		ok, err := l.Executor.CanReap(ctx, r)
		if err != nil || !ok {
			result.add("", err)
			continue
		}
		if l.orphans[r] {
			err := l.Registry.Unregister(ctx, r.ID)
			if err == nil {
				continue
			}
			result.add("", err)
		}
		if next == nil {
			next = make(map[RemoteRunner]bool)
		}
		next[r] = true
		result.pending = true
	}
	l.orphans = next
	return result.err(ctx)
}
