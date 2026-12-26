package main

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

const (
	requestedClass = poolapi.Group + "/requested-storage-class"
	cacheConsumer  = poolapi.Group + "/cache-consumer"
)

type cache struct {
	Size   string `json:"storageSize"`
	Class  string `json:"storageClassName"`
	Volume string `json:"volume,omitempty"`
}

func (p inventory) recordClaim(r *object, u *unstructured.Unstructured) error {
	var c v1.PersistentVolumeClaim
	if runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &c) != nil {
		return failed("invalid", *r)
	}
	b := p.Builders[r.Labels[kube.BuildKitPoolLabel]]
	r.Cache = &cache{Size: b.StorageSize, Class: class(&c), Volume: c.Spec.VolumeName}
	if !r.Cache.matches(&c, b.StorageClassName) || c.Annotations[requestedClass] != "" || c.Annotations[cacheConsumer] != "" {
		return failed("incompatible or unbound", *r)
	}
	return nil
}

func class(c *v1.PersistentVolumeClaim) string {
	if c.Spec.StorageClassName == nil {
		return ""
	}
	return *c.Spec.StorageClassName
}

func (expected cache) matches(c *v1.PersistentVolumeClaim, requested string) bool {
	size, err := resource.ParseQuantity(expected.Size)
	return err == nil && size.Sign() > 0 && c.DeletionTimestamp == nil && c.ResourceVersion != "" &&
		c.Status.Phase == v1.ClaimBound && c.Spec.VolumeName != "" && (expected.Volume == "" || expected.Volume == c.Spec.VolumeName) &&
		len(c.OwnerReferences) == 0 && slices.Equal(c.Spec.AccessModes, []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce}) &&
		(c.Spec.VolumeMode == nil || *c.Spec.VolumeMode == v1.PersistentVolumeFilesystem) &&
		c.Spec.Resources.Requests.Storage().Cmp(size) == 0 && c.Status.Capacity.Storage().Cmp(size) >= 0 &&
		class(c) == expected.Class && (requested == "" || requested == expected.Class)
}

// A zero replica count is not evidence that a cache has been released. Check
// every Pod in the claim namespace (including terminating and foreign Pods),
// the PV claimRef and CSI attachment objects, even for local storage classes.
func (m *migration) detached(ctx context.Context, c *v1.PersistentVolumeClaim) error {
	pods, err := m.client.CoreV1().Pods(c.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("cannot check cache users: %w", core.ErrUnavailable)
	}
	for i := range pods.Items {
		for _, v := range pods.Items[i].Spec.Volumes {
			if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == c.Name {
				return errBusy
			}
		}
	}
	volume, err := m.client.CoreV1().PersistentVolumes().Get(ctx, c.Spec.VolumeName, metav1.GetOptions{})
	if err != nil || volume.DeletionTimestamp != nil || volume.Spec.ClaimRef == nil {
		return fmt.Errorf("cannot verify PV binding: %w", core.ErrConflict)
	}
	ref := volume.Spec.ClaimRef
	if ref.UID != c.UID || ref.Name != c.Name || ref.Namespace != c.Namespace {
		return fmt.Errorf("changed PV binding: %w", core.ErrConflict)
	}
	attachments, err := m.client.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("cannot check CSI attachments: %w", core.ErrUnavailable)
	}
	for i := range attachments.Items {
		pv := attachments.Items[i].Spec.Source.PersistentVolumeName
		if pv != nil && *pv == c.Spec.VolumeName {
			return errBusy
		}
	}
	return nil
}

func (p inventory) poolUID(kind, name string) types.UID {
	for _, r := range p.Objects {
		if r.Resource == kind && r.Name == name {
			return r.UID
		}
	}
	return ""
}

func sameShard(c *v1.PersistentVolumeClaim, pool string, index int32) bool {
	if c.Name != kube.ShardName(pool, index) || c.Labels[kube.PoolUIDLabel] != "" ||
		c.Labels[kube.PoolLabel] != "" || c.Labels[kube.ReleaseLabel] != "" || !externalPool(c) {
		return false
	}
	for key, value := range shardLabels(pool, index) {
		if c.Labels[key] != value {
			return false
		}
	}
	return true
}

// A retained claim deliberately carries no pool-uid label or ownerReference.
// The two annotations track the requested (not defaulted) storage class and
// last consumer, matching the builder manager's retention contract.
func (m *migration) setClaim(ctx context.Context, c *v1.PersistentVolumeClaim, uid types.UID, requested string) error {
	if err := m.detached(ctx, c); err != nil {
		return err
	}
	if err := m.id.Check(ctx, m.client); err != nil {
		return err
	}
	if uid == "" {
		delete(c.Labels, kube.InstallationLabel)
		delete(c.Annotations, cacheConsumer)
		delete(c.Annotations, requestedClass)
	} else {
		c.Labels[kube.InstallationLabel] = m.id.Installation
		if c.Annotations == nil {
			c.Annotations = make(map[string]string, 2)
		}
		c.Annotations[cacheConsumer], c.Annotations[requestedClass] = string(uid), requested
	}
	// Update carries the live UID and resourceVersion; it cannot re-create a
	// disappeared claim or patch a same-name replacement.
	saved, err := m.client.CoreV1().PersistentVolumeClaims(c.Namespace).Update(ctx, c, metav1.UpdateOptions{})
	if err != nil || saved.UID != c.UID {
		return fmt.Errorf("claim %s changed during handoff: %w", c.Name, core.ErrConflict)
	}
	return nil
}

type claimAction int

const (
	checkLegacy claimAction = iota
	transfer
	restore
	checkNew
)

func (m *migration) claims(ctx context.Context, action claimAction, write bool) error {
	for _, r := range m.plan.Objects {
		if r.Use != claim {
			continue
		}
		if err := m.migrateClaim(ctx, r, action, write); err != nil {
			return fmt.Errorf("cache %s: %w", r.Name, err)
		}
	}
	return nil
}

func (m *migration) migrateClaim(ctx context.Context, r object, action claimAction, write bool) error {
	pool := r.Labels[kube.BuildKitPoolLabel]
	index, err := strconv.ParseInt(r.Labels[kube.ShardLabel], 10, 32)
	b := m.plan.Builders[pool]
	uid := m.plan.poolUID("buildkitpools", pool)
	if err != nil || index < 0 || index >= int64(b.Shards) || uid == "" || r.Cache == nil || r.Namespace != m.id.Namespace {
		return errInput
	}
	c, err := m.client.CoreV1().PersistentVolumeClaims(r.Namespace).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil || c.UID != r.UID || !sameShard(c, pool, int32(index)) || !r.Cache.matches(c, b.StorageClassName) {
		return core.ErrConflict
	}
	owner := c.Labels[kube.InstallationLabel]
	legacy := owner == "" && c.Annotations[cacheConsumer] == "" && c.Annotations[requestedClass] == ""
	current := m.id.Installation != "" && owner == m.id.Installation &&
		c.Annotations[cacheConsumer] == string(uid) && c.Annotations[requestedClass] == b.StorageClassName
	if !legacy && !current || action == checkNew && !current || action == checkLegacy && !legacy {
		return core.ErrConflict
	}
	if action == checkNew {
		return nil
	}
	if !write || action == checkLegacy || action == transfer && current || action == restore && legacy {
		return m.detached(ctx, c)
	}
	if action == restore {
		uid = ""
	}
	return m.setClaim(ctx, c, uid, b.StorageClassName)
}
