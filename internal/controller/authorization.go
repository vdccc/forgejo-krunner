package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func (c *Controller) maintenance(ctx context.Context) (bool, error) {
	cm, err := c.client.CoreV1().ConfigMaps(c.id.Namespace).Get(ctx, c.id.Release+"-maintenance", metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("get maintenance state: %w", err)
	}
	return c.maintenanceRequested(cm)
}

func (c *Controller) verifyGrants(ctx context.Context, s *infrastructure) (managedPools, error) {
	var managed managedPools
	cm, err := c.client.CoreV1().ConfigMaps(c.id.Namespace).Get(ctx, c.id.Release+"-grants", metav1.GetOptions{})
	if err != nil {
		return managed, fmt.Errorf("read installation grants: %w", err)
	}
	var grants map[string]string
	if !c.id.HelmOwned(cm) || cm.DeletionTimestamp != nil || json.Unmarshal([]byte(cm.Data["grants.json"]), &grants) != nil ||
		grants == nil || !maps.Equal(grants, s.manager.Grants) || json.Unmarshal([]byte(cm.Data["managed.json"]), &managed) != nil {
		return managed, fmt.Errorf("installation grants: %w", core.ErrConflict)
	}
	return managed, nil
}

// A fresh watch snapshot can become obsolete while a registration POST is in
// flight. Check live generations and authorization again before the create CAS.
func (c *Controller) checkLaunch(ctx context.Context, a core.Assignment) error {
	s := c.current
	if s == nil || !s.prepared || c.quiesced || c.inventoryFailed {
		return core.ErrPending
	}
	r := s.runners[a.Pool]
	if r == nil || r.reason != "" || string(r.pool.UID) != a.PoolUID || r.pool.Generation != a.Generation {
		return core.ErrConflict
	}
	if c.guard != nil {
		if err := c.guard(ctx, a); err != nil {
			return err
		}
	}
	if err := c.checkGeneration(ctx, poolapi.RunnerPoolGVR, r.pool); err != nil {
		return err
	}
	if a.Builder != nil {
		b := s.builders[a.Builder.Pool]
		if b == nil || !b.result.Ready[a.Builder.Shard] {
			return core.ErrPending
		}
		if err := c.checkGeneration(ctx, poolapi.BuildKitPoolGVR, b.pool); err != nil {
			return err
		}
	}
	if _, err := c.verifyGrants(ctx, s); err != nil {
		return err
	}
	ns, err := s.manager.Authorize(ctx, r.pool)
	if err != nil {
		return err
	}
	if ns != r.namespace {
		return core.ErrConflict
	}
	stop, err := c.maintenance(ctx)
	if err != nil {
		return err
	}
	if stop {
		return core.ErrPending
	}
	if c.guard != nil {
		return c.guard(ctx, a)
	}
	return ctx.Err()
}

func (c *Controller) checkGeneration(ctx context.Context, gvr schema.GroupVersionResource, p metav1.Object) error {
	live, err := c.dyn.Resource(gvr).Namespace(c.id.Namespace).Get(ctx, p.GetName(), metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("revalidate %s: %w", gvr.Resource, err)
	}
	if live.GetUID() != p.GetUID() || live.GetGeneration() != p.GetGeneration() || live.GetDeletionTimestamp() != nil ||
		live.GetLabels()[kube.ReleaseLabel] != c.id.ReleaseHash() {
		return core.ErrConflict
	}
	return nil
}
