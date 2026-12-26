package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

type handoff struct {
	target
	Installation         string         `json:"installation"`
	PreviousInstallation string         `json:"previousInstallation"`
	Claims               []handoffClaim `json:"claims"`
	Namespaces           []retainedUID  `json:"namespaces"`
}

type retainedUID struct {
	Name            string    `json:"name"`
	UID             types.UID `json:"uid"`
	Pool            string    `json:"pool"`
	PoolUID         types.UID `json:"poolUID"`
	PreviousPoolUID types.UID `json:"previousPoolUID"`
}

type handoffClaim struct {
	retainedUID
	cache
	Shard *int32 `json:"shard"`
}

func (m *migration) handoff(ctx context.Context, h handoff) error {
	if h.Installation == "" || h.PreviousInstallation == "" || len(h.Claims)+len(h.Namespaces) == 0 {
		return fmt.Errorf("specify previous and current installation UIDs and retained objects: %w", errInput)
	}
	m.id.Installation = h.Installation
	if len(h.Namespaces) > 0 {
		config, err := m.client.CoreV1().ConfigMaps(m.id.Namespace).Get(ctx, m.id.Release+"-grants", metav1.GetOptions{})
		var desired struct{ Mode string }
		if err != nil || !m.id.HelmOwned(config) || json.Unmarshal([]byte(config.Data["desired.json"]), &desired) != nil || desired.Mode != pools.Dynamic {
			return fmt.Errorf("namespace handoff requires dynamic provisioning: %w", core.ErrConflict)
		}
	}
	// Verify the entire request before the first write. Each write repeats
	// the checks; interrupted transfers may be resumed with the same file.
	for _, write := range []bool{false, true} {
		if err := m.suspended(ctx); err != nil {
			return err
		}
		for _, r := range h.Claims {
			if err := m.adoptClaim(ctx, h.PreviousInstallation, r, write); err != nil {
				return fmt.Errorf("retained claim %s: %w", r.Name, err)
			}
		}
		for _, r := range h.Namespaces {
			if err := m.adoptNamespace(ctx, h.PreviousInstallation, r, write); err != nil {
				return fmt.Errorf("retained namespace %s: %w", r.Name, err)
			}
		}
	}
	return nil
}

func (m *migration) newPool(ctx context.Context, gvr schema.GroupVersionResource,
	r retainedUID,
) (*unstructured.Unstructured, error) {
	if r.Name == "" || r.UID == "" || r.Pool == "" || r.PoolUID == "" || r.PreviousPoolUID == "" || r.PoolUID == r.PreviousPoolUID {
		return nil, errInput
	}
	u, err := m.dyn.Resource(gvr).Namespace(m.id.Namespace).Get(ctx, r.Pool, metav1.GetOptions{})
	if err != nil || u.GetUID() != r.PoolUID || u.GetDeletionTimestamp() != nil || u.GetLabels()[kube.ReleaseLabel] != m.id.ReleaseHash() {
		return nil, core.ErrConflict
	}
	return u, nil
}

func (m *migration) adoptClaim(ctx context.Context, old string, r handoffClaim, write bool) error {
	u, err := m.newPool(ctx, poolapi.BuildKitPoolGVR, r.retainedUID)
	if err != nil {
		return err
	}
	b, err := poolapi.BuildKitPoolFromUnstructured(u)
	if err != nil || b.Validate() != nil || b.Spec.CacheRetention != "Retain" || r.Shard == nil || *r.Shard < 0 || *r.Shard >= b.Spec.Shards {
		return errInput
	}
	c, err := m.client.CoreV1().PersistentVolumeClaims(m.id.Namespace).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil || c.UID != r.UID || !sameShard(c, r.Pool, *r.Shard) || !r.matches(c, b.Spec.StorageClassName) {
		return core.ErrConflict
	}
	requested, known := c.Annotations[requestedClass]
	size, err := resource.ParseQuantity(b.Spec.StorageSize)
	if err != nil || !known || requested != b.Spec.StorageClassName || c.Spec.Resources.Requests.Storage().Cmp(size) != 0 {
		return core.ErrConflict
	}
	owner, consumer := c.Labels[kube.InstallationLabel], c.Annotations[cacheConsumer]
	if owner == m.id.Installation && consumer == string(r.PoolUID) {
		return m.detached(ctx, c)
	}
	if owner != old || consumer != string(r.PreviousPoolUID) {
		return core.ErrConflict
	}
	if !write {
		return m.detached(ctx, c)
	}
	return m.setClaim(ctx, c, r.PoolUID, requested)
}

func (m *migration) adoptNamespace(ctx context.Context, old string, r retainedUID, write bool) error {
	u, err := m.newPool(ctx, poolapi.RunnerPoolGVR, r)
	if err != nil {
		return err
	}
	p, err := poolapi.RunnerPoolFromUnstructured(u)
	if err != nil || p.Validate() != nil || r.Name != pools.JobNamespace(m.id, r.Pool) ||
		p.Status.JobNamespaceUID != "" && p.Status.JobNamespaceUID != string(r.UID) {
		return errInput
	}
	client := m.client.CoreV1().Namespaces()
	ns, err := client.Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil || ns.DeletionTimestamp != nil || ns.ResourceVersion == "" || !externalPool(ns) ||
		ns.Labels["pod-security.kubernetes.io/enforce"] != "restricted" || ns.Labels[kube.ReleaseLabel] != "" {
		return core.ErrConflict
	}
	if err := m.emptyNamespace(ctx, r.Name); err != nil {
		return err
	}
	current := m.id.Labels(kube.RoleJob, r.Pool, string(r.PoolUID))
	if m.id.CheckObject(ns, "", r.Name, r.UID, current) == nil {
		return nil
	}
	previous := m.id
	previous.Installation = old
	labels := previous.Labels(kube.RoleJob, r.Pool, string(r.PreviousPoolUID))
	if err := previous.CheckObject(ns, "", r.Name, r.UID, labels); err != nil || !write {
		return err
	}
	if err := m.id.Check(ctx, m.client); err != nil {
		return err
	}
	ns.Labels = kube.MergeLabels(ns.Labels, current)
	updated, err := client.Update(ctx, ns, metav1.UpdateOptions{})
	if err != nil || updated.UID != r.UID {
		return core.ErrConflict
	}
	return nil
}
