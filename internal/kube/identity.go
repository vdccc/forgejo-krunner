// Package kube implements execution and ownership checks on Kubernetes.
package kube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"

	"github.com/vdccc/forgejo-krunner/internal/core"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const (
	prefix            = "krunner.forgejo.org/"
	OwnerLabel        = "app.kubernetes.io/managed-by"
	OwnerValue        = "forgejo-krunner"
	ReleaseLabel      = prefix + "release"
	InstallationLabel = prefix + "installation"
	RoleLabel         = prefix + "role"
	PoolLabel         = prefix + "pool"
	PoolUIDLabel      = prefix + "pool-uid"
	BuildKitPoolLabel = prefix + "buildkit-pool"
	ShardLabel        = prefix + "shard"
	BuilderLabel      = prefix + "builder"
	RunnerLabel       = prefix + "runner"
	RunnerUIDLabel    = prefix + "runner-uid"

	RoleController = "controller"
	RoleRunner     = "runner"
	RoleJob        = "job"
	RoleBuildKit   = "buildkit"
)

// Identity pins the installation to the lifetime of its immutable Helm anchor.
type Identity struct {
	Namespace, Release, Installation string
}

func LoadIdentity(ctx context.Context, client kubernetes.Interface, namespace, release string) (Identity, error) {
	id := Identity{Namespace: namespace, Release: release}
	if namespace == "" || release == "" {
		return Identity{}, core.ErrConflict
	}
	name := release + "-identity"
	anchor, err := client.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return Identity{}, fmt.Errorf("get installation anchor: %w", err)
	}
	if anchor.Namespace != namespace || anchor.Name != name || anchor.UID == "" ||
		anchor.DeletionTimestamp != nil || !id.HelmOwned(anchor) ||
		anchor.Immutable == nil || !*anchor.Immutable || len(anchor.Data)+len(anchor.BinaryData) != 0 {
		return Identity{}, fmt.Errorf("invalid installation anchor: %w", core.ErrConflict)
	}
	id.Installation = string(anchor.UID)
	return id, nil
}

// Check reads the live anchor. A recreated release must not continue an old pass.
func (id Identity) Check(ctx context.Context, client kubernetes.Interface) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	live, err := LoadIdentity(ctx, client, id.Namespace, id.Release)
	if err != nil {
		return err
	}
	if live != id {
		return fmt.Errorf("installation anchor replaced: %w", core.ErrConflict)
	}
	return nil
}

// ReleaseHash identifies the Helm release, not a particular installation of it.
func (id Identity) ReleaseHash() string {
	sum := sha256.Sum256([]byte(id.Namespace + "/" + id.Release))
	return hex.EncodeToString(sum[:6])
}

// HelmOwned checks release metadata only. Bootstrap resources may be in a job
// namespace; the caller must separately verify their expected namespace and name.
func (id Identity) HelmOwned(obj metav1.Object) bool {
	labels, annotations := obj.GetLabels(), obj.GetAnnotations()
	return labels[OwnerLabel] == "Helm" && labels[ReleaseLabel] == id.ReleaseHash() &&
		annotations["meta.helm.sh/release-name"] == id.Release &&
		annotations["meta.helm.sh/release-namespace"] == id.Namespace
}

// Labels returns a new map. Leave poolUID empty for retained claims and omit
// both pool fields for installation-wide resources.
func (id Identity) Labels(role, pool, poolUID string) map[string]string {
	labels := map[string]string{OwnerLabel: OwnerValue, RoleLabel: role, InstallationLabel: id.Installation}
	if pool != "" {
		key := PoolLabel
		if role == RoleBuildKit {
			key = BuildKitPoolLabel
		}
		labels[key] = pool
	}
	if poolUID != "" {
		labels[PoolUIDLabel] = poolUID
	}
	return labels
}

// CheckObject requires identity labels derived from trusted inputs, not copied
// from the object under test. Other labels may be added by admission controllers.
func (id Identity) CheckObject(obj metav1.Object, namespace, name string, uid types.UID, expected map[string]string) error {
	if uid == "" || name == "" || obj.GetUID() != uid || obj.GetName() != name || obj.GetNamespace() != namespace {
		return core.ErrConflict
	}
	if id.Installation == "" || expected[InstallationLabel] != id.Installation ||
		expected[OwnerLabel] != OwnerValue || expected[RoleLabel] == "" {
		return core.ErrConflict
	}
	labels := obj.GetLabels()
	for _, key := range [...]string{PoolLabel, PoolUIDLabel, BuildKitPoolLabel, ShardLabel} {
		if labels[key] != expected[key] {
			return core.ErrConflict
		}
	}
	for key, value := range expected {
		if got, ok := labels[key]; !ok || got != value {
			return core.ErrConflict
		}
	}
	return nil
}

// MergeLabels preserves unrelated labels and returns existing unchanged (not a
// writable copy) when there is no difference. Check ownership before merging.
func MergeLabels(existing, desired map[string]string) map[string]string {
	for key, value := range desired {
		if got, ok := existing[key]; ok && got == value {
			continue
		}
		merged := make(map[string]string, len(existing)+len(desired))
		maps.Copy(merged, existing)
		maps.Copy(merged, desired)
		return merged
	}
	return existing
}

// DeleteOwned uses the bound Delete method of the resource's namespaced client.
// A concurrent replacement or ownership change invalidates the deletion.
func DeleteOwned(ctx context.Context, id Identity, obj metav1.Object, namespace, name string,
	uid types.UID, expected map[string]string, remove func(context.Context, string, metav1.DeleteOptions) error,
) error {
	if err := id.CheckObject(obj, namespace, name, uid, expected); err != nil {
		return err
	}
	version := obj.GetResourceVersion()
	if version == "" {
		return core.ErrConflict
	}
	opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version}}
	err := remove(ctx, name, opts)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case apierrors.IsConflict(err):
		return fmt.Errorf("delete owned object: %w: %w", core.ErrConflict, err)
	default:
		return err
	}
}
