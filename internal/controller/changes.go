package controller

import (
	"maps"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
)

// A builder and all of its current and draining consumers form a single
// reconciliation unit: changing just one side can strand a running job.
func (s *infrastructure) affected(prev *infrastructure, dirty map[poolKey]bool, live []core.Execution) *infrastructure {
	if prev == nil || !prev.prepared || len(dirty) == 0 || s.deleting || prev.deleting ||
		s.trust != prev.trust || !maps.Equal(s.manager.Grants, prev.manager.Grants) ||
		len(prev.runners) != len(s.runners) || len(prev.builders) != len(s.builders) {
		return s
	}
	work := &infrastructure{manager: s.manager, trust: s.trust, namespaces: s.namespaces,
		runners: make(map[string]*runnerState), builders: make(map[string]*builderState)}
	for key := range dirty {
		switch key.kind {
		case "Execution", "RunnerPool":
			if s.runners[key.name] == nil {
				return s
			}
			work.runners[key.name] = s.runners[key.name]
		case "BuildKitPool":
			if s.builders[key.name] == nil {
				return s
			}
			work.builders[key.name] = s.builders[key.name]
		default:
			return s
		}
	}
	for name, b := range s.builders {
		old := prev.builders[name]
		if old == nil || b.pool.UID != old.pool.UID || b.pool.Generation != old.pool.Generation {
			work.builders[name] = b
		}
	}
	for name, r := range s.runners {
		old := prev.runners[name]
		if old == nil || r.pool.UID != old.pool.UID || old.pool.Spec.Label != r.pool.Spec.Label ||
			old.pool.Spec.BuildKitPool != r.pool.Spec.BuildKitPool {
			return s
		}
		if old.pool.Generation != r.pool.Generation || old.reason == poolapi.ReasonDraining {
			work.runners[name] = r
		}
	}
	if !s.expand(work, live) {
		return s
	}
	s.reuseUnchanged(prev, work)
	return work
}

func (s *infrastructure) expand(work *infrastructure, live []core.Execution) bool {
	for _, e := range live {
		if e.Builder == nil {
			continue
		}
		r := s.runners[e.Pool]
		if r == nil || r.pool.Spec.BuildKitPool != e.Builder.Pool {
			return false // old binding: rebuild both sides from the complete inventory
		}
	}
	for _, r := range work.runners {
		name := r.pool.Spec.BuildKitPool
		if b := s.builders[name]; b != nil {
			work.builders[name] = b
		}
	}
	for name, r := range s.runners {
		if work.builders[r.pool.Spec.BuildKitPool] != nil {
			work.runners[name] = r
		}
	}
	return true
}

func (s *infrastructure) reuseUnchanged(prev, work *infrastructure) {
	for name, r := range s.runners {
		if work.runners[name] != nil {
			continue
		}
		old := prev.runners[name]
		r.namespace, r.reason = old.namespace, old.reason
		if r.namespace != "" {
			s.namespaces[r.namespace] = string(r.pool.UID)
		}
	}
	for name, b := range s.builders {
		if work.builders[name] == nil {
			b.result = prev.builders[name].result
		}
	}
}
