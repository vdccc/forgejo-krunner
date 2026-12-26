package buildkit

import (
	"context"
	"errors"
	"fmt"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Retire requires confirmed absence of consumers. Return ErrPending until all
// disposable objects have disappeared. An unconfirmed deletion is not success.
func (m *Manager) Retire(ctx context.Context, p *poolapi.BuildKitPool) error {
	shards, err := m.inventory(ctx, p, 0)
	if err != nil {
		return err
	}
	var failures []error
	var pending error
	for _, s := range shards {
		err := s.retire(ctx)
		if errors.Is(err, core.ErrPending) {
			pending = core.ErrPending
		} else if err != nil {
			failures = append(failures, fmt.Errorf("retire worker %s: %w", s.name, err))
		}
	}
	if len(failures) != 0 {
		return errors.Join(failures...)
	}
	return pending
}

// Foreground removal fences a stale ReplicaSet from creating another worker
// after the Deployment disappears but before its cache has been detached.
func (s *shard) removeDeployment(ctx context.Context) error {
	d := s.deployment
	if d.DeletionTimestamp != nil {
		return core.ErrPending
	}
	ns := s.Identity.Namespace
	deployments := s.Client.AppsV1().Deployments(ns)
	err := kube.DeleteOwned(ctx, s.Identity, d, ns, s.name, d.UID, s.labels,
		func(ctx context.Context, name string, opts metav1.DeleteOptions) error {
			opts.PropagationPolicy = new(metav1.DeletePropagationForeground)
			return deployments.Delete(ctx, name, opts)
		})
	if err != nil {
		return err
	}
	return core.ErrPending
}

func (s *shard) retire(ctx context.Context) error {
	if s.deployment != nil {
		return s.removeDeployment(ctx)
	}
	if s.podCount != 0 {
		return core.ErrPending
	}
	ns := s.Identity.Namespace
	if s.service != nil || s.server != nil || s.policy != nil {
		var failures []error
		if svc := s.service; svc != nil && svc.DeletionTimestamp == nil {
			remove := s.Client.CoreV1().Services(ns).Delete
			failures = append(failures, kube.DeleteOwned(ctx, s.Identity, svc, ns, s.name, svc.UID, s.labels, remove))
		}
		if cert := s.server; cert != nil && cert.DeletionTimestamp == nil {
			remove := s.Client.CoreV1().Secrets(ns).Delete
			failures = append(failures, kube.DeleteOwned(ctx, s.Identity, cert, ns, s.name+"-server", cert.UID, s.labels, remove))
		}
		if policy := s.policy; policy != nil && policy.DeletionTimestamp == nil {
			remove := s.Client.NetworkingV1().NetworkPolicies(ns).Delete
			failures = append(failures, kube.DeleteOwned(ctx, s.Identity, policy, ns, s.policyName(), policy.UID, s.labels, remove))
		}
		if err := errors.Join(failures...); err != nil {
			return err
		}
		return core.ErrPending
	}
	return s.retireClaim(ctx)
}

func (s *shard) retireClaim(ctx context.Context) error {
	c := s.claim
	if c == nil {
		return nil
	}
	// Never let a newly created, smaller pool delete an unused retained cache
	// from the previous pool of the same name.
	if c.Annotations[cacheConsumer] != string(s.pool.UID) {
		return nil
	}
	if c.DeletionTimestamp != nil {
		return core.ErrPending
	}
	ns := s.Identity.Namespace
	labels := s.claimLabels(c.Labels[kube.PoolUIDLabel] == "")
	if s.pool.Spec.CacheRetention != "Delete" {
		if labels[kube.PoolUIDLabel] == "" {
			return nil
		}
		// Retention can change with a scale-down or immediately before
		// deletion. Release the claim from the old pool's lifecycle.
		if err := s.Identity.CheckObject(c, ns, s.name, c.UID, labels); err != nil {
			return err
		}
		next := c.DeepCopy()
		delete(next.Labels, kube.PoolUIDLabel)
		_, err := s.Client.CoreV1().PersistentVolumeClaims(ns).Update(ctx, next, metav1.UpdateOptions{})
		return err
	}
	remove := s.Client.CoreV1().PersistentVolumeClaims(ns).Delete
	if err := kube.DeleteOwned(ctx, s.Identity, c, ns, s.name, c.UID, labels, remove); err != nil {
		return err
	}
	return core.ErrPending
}
