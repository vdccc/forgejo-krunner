package buildkit

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	requestedClass = poolapi.Group + "/requested-storage-class"
	cacheConsumer  = poolapi.Group + "/cache-consumer"
)

type storageError struct {
	reason, message string
	err             error
}

func (e *storageError) Error() string { return e.message }
func (e *storageError) Unwrap() error { return e.err }

func (s *shard) claimLabels(retain bool) map[string]string {
	if !retain {
		return s.labels
	}
	labels := maps.Clone(s.labels)
	delete(labels, kube.PoolUIDLabel)
	return labels
}

// Keep the requested class separately: the API server can fill in a default
// class for an omitted field. That must not look like a subsequent class edit.
func (s *shard) claimMetadata() metav1.ObjectMeta {
	meta := s.metadata(s.name)
	meta.Labels = s.claimLabels(s.pool.Spec.CacheRetention != "Delete")
	meta.Annotations = map[string]string{
		requestedClass: s.pool.Spec.StorageClassName,
		cacheConsumer:  string(s.pool.UID),
	}
	return meta
}

func (s *shard) ensureClaim(ctx context.Context, storage resource.Quantity, busy bool) error {
	claims := s.Client.CoreV1().PersistentVolumeClaims(s.Identity.Namespace)
	meta := s.claimMetadata()
	if s.claim == nil {
		if busy {
			return core.ErrPending
		}
		claim := &v1.PersistentVolumeClaim{ObjectMeta: meta}
		claim.Spec.AccessModes = []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce}
		claim.Spec.Resources.Requests = v1.ResourceList{v1.ResourceStorage: storage}
		if class := s.pool.Spec.StorageClassName; class != "" {
			claim.Spec.StorageClassName = &class
		}
		if _, err := claims.Create(ctx, claim, metav1.CreateOptions{}); err != nil {
			if apierrors.IsAlreadyExists(err) {
				err = core.ErrConflict
			}
			return &storageError{poolapi.ReasonStorageProvisioningFailed, "Cannot create cache volume", err}
		}
		return nil
	}
	if err := s.validateClaim(storage); err != nil {
		return err
	}
	claim := s.claim
	grow := claim.Spec.Resources.Requests.Storage().Cmp(storage) < 0
	if !grow && claim.Labels[kube.PoolUIDLabel] == meta.Labels[kube.PoolUIDLabel] &&
		claim.Annotations[cacheConsumer] == string(s.pool.UID) {
		return nil
	}
	if busy {
		return core.ErrPending
	}
	// Retention changes and retained-cache handoff use the same resourceVersion
	// guard as expansion. No controller ownerReference can cascade onto a cache.
	next := claim.DeepCopy()
	next.Annotations = kube.MergeLabels(next.Annotations, meta.Annotations)
	delete(next.Labels, kube.PoolUIDLabel)
	maps.Copy(next.Labels, meta.Labels)
	next.Spec.Resources.Requests[v1.ResourceStorage] = storage
	if _, err := claims.Update(ctx, next, metav1.UpdateOptions{}); err != nil {
		return &storageError{poolapi.ReasonStorageUpdateFailed, "Cannot update cache volume", err}
	}
	return nil
}

func (s *shard) validateClaim(want resource.Quantity) error {
	c := s.claim
	labels := s.claimLabels(c.Labels[kube.PoolUIDLabel] == "")
	if err := s.Identity.CheckObject(c, s.Identity.Namespace, s.name, c.UID, labels); err != nil {
		return &storageError{poolapi.ReasonStorageProvisioningFailed, "Cache ownership conflict", err}
	}
	if c.DeletionTimestamp != nil {
		return core.ErrPending
	}
	rwo := slices.Equal(c.Spec.AccessModes, []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce})
	filesystem := c.Spec.VolumeMode == nil || *c.Spec.VolumeMode == v1.PersistentVolumeFilesystem
	if c.ResourceVersion == "" || len(c.OwnerReferences) != 0 || !rwo || !filesystem ||
		c.Spec.Resources.Requests.Storage().Sign() <= 0 {
		return &storageError{poolapi.ReasonStorageProvisioningFailed, "Incompatible cache volume", core.ErrConflict}
	}
	class := s.pool.Spec.StorageClassName
	requested, known := c.Annotations[requestedClass]
	if (known && class != requested) || (class != "" && (c.Spec.StorageClassName == nil || *c.Spec.StorageClassName != class)) {
		return &storageError{poolapi.ReasonStorageUpdateFailed, "Storage class cannot change", core.ErrConflict}
	}
	if c.Spec.Resources.Requests.Storage().Cmp(want) > 0 {
		return &storageError{poolapi.ReasonStorageUpdateFailed, "Cache volume cannot shrink", core.ErrConflict}
	}
	if resizeFailed(c.Status) {
		return &storageError{poolapi.ReasonStorageUpdateFailed, "Cache expansion failed", core.ErrUnavailable}
	}
	if c.Status.Phase == v1.ClaimLost {
		return &storageError{poolapi.ReasonStorageProvisioningFailed, "Cache volume unavailable", core.ErrUnavailable}
	}
	return nil
}

func (s *shard) unschedulable() bool {
	if s.pod == nil {
		return false
	}
	for _, c := range s.pod.Status.Conditions {
		if c.Type == v1.PodScheduled && c.Status == v1.ConditionFalse && c.Reason == v1.PodReasonUnschedulable {
			return true
		}
	}
	return false
}

func resizeFailed(status v1.PersistentVolumeClaimStatus) bool {
	state := status.AllocatedResourceStatuses[v1.ResourceStorage]
	if state == v1.PersistentVolumeClaimControllerResizeInfeasible || state == v1.PersistentVolumeClaimNodeResizeInfeasible {
		return true
	}
	for _, c := range status.Conditions {
		if c.Status == v1.ConditionTrue && (c.Type == v1.PersistentVolumeClaimControllerResizeError || c.Type == v1.PersistentVolumeClaimNodeResizeError) {
			return true
		}
	}
	return false
}

// A first Pod must exist to bind WaitForFirstConsumer storage. Once a volume
// exists never increase its GC cap on the strength of a requested expansion.
func (s *shard) gcCapacity(want resource.Quantity) resource.Quantity {
	if s.claim == nil {
		return want
	}
	actual := s.claim.Status.Capacity.Storage()
	if actual.Sign() > 0 && actual.Cmp(want) < 0 {
		return *actual
	}
	return want
}

// BuildKit expects reserved/free/maximum in decimal MB. Leave 30% for active
// build layers. Divide before multiplying so large claims cannot overflow.
func gcKeepStorage(storage resource.Quantity) string {
	bytes := storage.Value()
	const tenth = 10_000_000
	reserved := max(int64(1), bytes/tenth)
	maximum := max(int64(1), bytes/tenth*7+(bytes%tenth)*7/tenth)
	return fmt.Sprintf("%d,%d,%d", reserved, reserved, maximum)
}
