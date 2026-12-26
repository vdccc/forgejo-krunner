package kube

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/vdccc/forgejo-krunner/internal/core"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// JobOwner binds an environment to exactly one sidecar, even when runner
// names are reused. Pool is the RunnerPool name, not the builder name.
type JobOwner struct {
	Installation, Pool, PoolUID, RunnerID, RunnerUID, ReservationUID string
}

func (o JobOwner) Valid() bool {
	digest, ok := strings.CutPrefix(o.RunnerID, RunnerPodPrefix)
	if !ok || !validDigest(digest) || len(content.IsDNS1123Label(o.Pool)) != 0 {
		return false
	}
	for _, value := range [...]string{o.Installation, o.PoolUID, o.RunnerUID, o.ReservationUID} {
		if value == "" || len(content.IsLabelValue(value)) != 0 {
			return false
		}
	}
	return true
}

func (o JobOwner) Labels() map[string]string {
	id := Identity{Installation: o.Installation}
	l := id.Labels(RoleJob, o.Pool, o.PoolUID)
	l[RunnerLabel], l[RunnerUIDLabel], l[ReservationUIDAnnotation] = o.RunnerID, o.RunnerUID, o.ReservationUID
	return l
}

func (o JobOwner) Matches(p *v1.Pod) bool {
	l := p.Labels
	return p.UID != "" && strings.HasPrefix(p.Name, "ci-") && l[OwnerLabel] == OwnerValue && l[RoleLabel] == RoleJob &&
		l[InstallationLabel] == o.Installation && l[PoolLabel] == o.Pool && l[PoolUIDLabel] == o.PoolUID &&
		l[RunnerLabel] == o.RunnerID && l[RunnerUIDLabel] == o.RunnerUID && l[ReservationUIDAnnotation] == o.ReservationUID
}

func (s *Store) stopJobs(ctx context.Context, e core.Execution, namespace, runnerUID string) error {
	if namespace == "" || namespace == s.id.Namespace {
		return core.ErrConflict
	}
	grant, err := s.client.CoreV1().ConfigMaps(namespace).Get(ctx, s.id.Release+"-grant", metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("verify job namespace grant: %w", err)
	}
	if grant.DeletionTimestamp != nil || grant.Data["pool"] != e.Pool || grant.Data["release"] != s.id.ReleaseHash() {
		return core.ErrConflict
	}
	selector := s.id.Labels(RoleJob, e.Pool, e.PoolUID)
	selector[RunnerLabel] = e.Key
	selector[ReservationUIDAnnotation] = e.UID
	return s.recoverNamespace(ctx, namespace, selector, runnerUID)
}

// RecoverJobs accepts only a complete map of authorized job namespaces to
// RunnerPool UIDs. It never lists outside those namespaces or assumes that a
// missing informer entry proves that the owner has disappeared.
func (s *Store) RecoverJobs(ctx context.Context, namespaces map[string]string) error {
	if err := s.id.Check(ctx, s.client); err != nil {
		return err
	}
	var result recovery
	for namespace, uid := range namespaces {
		if namespace == "" || namespace == s.id.Namespace || uid == "" {
			result.add(core.ErrConflict)
			continue
		}
		result.add(s.recoverNamespace(ctx, namespace, s.id.Labels(RoleJob, "", uid), ""))
	}
	return result.err()
}

// Pending is not a failure and must not mask a concurrent authorization error.
type recovery struct {
	pending  bool
	failures []error
}

func (r *recovery) add(err error) {
	if errors.Is(err, core.ErrPending) {
		r.pending = true
	} else if err != nil {
		r.failures = append(r.failures, err)
	}
}

func (r *recovery) err() error {
	if r.pending && len(r.failures) == 0 {
		return core.ErrPending
	}
	return errors.Join(r.failures...)
}

func (s *Store) recoverNamespace(ctx context.Context, ns string, selector map[string]string, runnerUID string) error {
	opts := metav1.ListOptions{LabelSelector: labels.SelectorFromSet(selector).String()}
	pods, err := s.client.CoreV1().Pods(ns).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("list job pods in %s: %w", ns, err)
	}
	var result recovery
	for i := range pods.Items {
		pod := &pods.Items[i]
		l := pod.Labels
		owner := JobOwner{
			Installation: s.id.Installation, Pool: l[PoolLabel], PoolUID: selector[PoolUIDLabel],
			RunnerID: l[RunnerLabel], RunnerUID: l[RunnerUIDLabel], ReservationUID: l[ReservationUIDAnnotation],
		}
		if pod.Namespace != ns || !owner.Valid() || !owner.Matches(pod) || (runnerUID != "" && owner.RunnerUID != runnerUID) {
			// Uncertain identity is never authority to delete or retire an attempt.
			if selector[RunnerLabel] != "" {
				result.add(core.ErrConflict)
			}
			continue
		}
		err := s.recoverJob(ctx, pod, owner)
		if err == nil && selector[RunnerLabel] != "" {
			// A live owner reappeared between Stop's GET and the job list.
			err = core.ErrPending
		}
		result.add(err)
	}
	return result.err()
}

func (s *Store) recoverJob(ctx context.Context, p *v1.Pod, owner JobOwner) error {
	if p.DeletionTimestamp != nil {
		return core.ErrPending
	}
	runner, err := s.client.CoreV1().Pods(s.id.Namespace).Get(ctx, owner.RunnerID, metav1.GetOptions{})
	if err == nil {
		l := runner.Labels
		if string(runner.UID) != owner.RunnerUID || l[OwnerLabel] != OwnerValue || l[RoleLabel] != RoleRunner ||
			l[InstallationLabel] != owner.Installation || l[PoolLabel] != owner.Pool || l[PoolUIDLabel] != owner.PoolUID ||
			runner.Annotations[ReservationUIDAnnotation] != owner.ReservationUID {
			return core.ErrConflict
		}
		if !finished(p, s.now()) {
			return nil
		}
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("verify job owner: %w", err)
	}
	pods := s.client.CoreV1().Pods(p.Namespace)
	if err := DeleteOwned(ctx, s.id, p, p.Namespace, p.Name, p.UID, owner.Labels(), pods.Delete); err != nil {
		return fmt.Errorf("delete job pod: %w", err)
	}
	return core.ErrPending
}
