package core

import "slices"

type attemptID struct{ id, attempt int64 }

// JobIndex references immutable jobs. A nil entry in ByHandle proves presence
// but not a consistent assignment or state. Handleless rows only prove presence.
type JobIndex struct {
	ByHandle  map[string]*Job
	anonymous map[attemptID]bool
}

// IndexJobs collapses identical rows, never selecting between conflicting rows.
func IndexJobs(jobs []Job) JobIndex {
	index := JobIndex{ByHandle: make(map[string]*Job, len(jobs))}
	for i := range jobs {
		j := &jobs[i]
		if j.Handle == "" {
			if index.anonymous == nil {
				index.anonymous = make(map[attemptID]bool)
			}
			index.anonymous[attemptID{j.ID, j.Attempt}] = true
			continue
		}
		prev, seen := index.ByHandle[j.Handle]
		if !seen {
			index.ByHandle[j.Handle] = j
			continue
		}
		if prev != nil && (prev.ID != j.ID || prev.Attempt != j.Attempt || prev.RepoID != j.RepoID ||
			prev.State != j.State || !slices.Equal(prev.Labels, j.Labels)) {
			index.ByHandle[j.Handle] = nil
		}
	}
	return index
}

func (index JobIndex) present(j Job) bool {
	_, ok := index.ByHandle[j.Handle]
	return ok || index.anonymous[attemptID{j.ID, j.Attempt}]
}
