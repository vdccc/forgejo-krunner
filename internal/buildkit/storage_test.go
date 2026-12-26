package buildkit

import (
	"errors"
	"slices"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func TestBuildKitGCKeepStorage(t *testing.T) {
	cases := []struct {
		size string
		want string
	}{
		{"16Gi", "1717,1717,12025"},
		{"20Gi", "2147,2147,15032"},
		{"32Gi", "3435,3435,24051"},
	}
	for _, tc := range cases {
		if got := gcKeepStorage(resource.MustParse(tc.size)); got != tc.want {
			t.Fatalf("gcKeepStorage(%s) = %q, want %q", tc.size, got, tc.want)
		}
	}
}

func TestStorageUpdates(t *testing.T) {
	f := newFixture(t, 1)
	f.reconcile(t)
	f.bind(t, first)
	f.rollout(t, first)
	f.client.ClearActions()
	f.pool.Spec.StorageSize = "8Gi"
	f.expectStorageError(t, core.ErrConflict)
	f.pool.Spec.StorageSize, f.pool.Spec.StorageClassName = "16Gi", "replacement"
	f.expectStorageError(t, core.ErrConflict)
	f.noWrites(t)

	f.pool.Spec.StorageSize, f.pool.Spec.StorageClassName = "32Gi", ""
	deny := true
	f.client.PrependReactor("update", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
		return deny, nil, core.ErrForbidden
	})
	f.expectStorageError(t, core.ErrForbidden)
	deny = false
	f.used[0] = 1
	f.client.ClearActions()
	if r := f.reconcile(t); r.Ready[0] || r.Draining != 1 {
		t.Fatalf("busy volume was not drained: %+v", r)
	}
	f.noWrites(t)
	delete(f.used, 0)
	if r := f.reconcile(t); r.Ready[0] {
		t.Fatal("pending expansion was considered ready")
	}
	f.requireGC(t, "1717,1717,12025")
	f.bind(t, first)
	f.reconcile(t)
	f.requireGC(t, "3435,3435,24051")
}

func (f *fixture) expectStorageError(t *testing.T, want error) {
	t.Helper()
	r, err := f.Reconcile(t.Context(), f.pool, f.ca, nil, nil)
	if !errors.Is(err, want) || r.Reason != poolapi.ReasonStorageUpdateFailed || r.Ready[0] {
		t.Fatalf("storage update: %+v, %v; want StorageUpdateFailed and %v", r, err, want)
	}
}

func (f *fixture) requireGC(t *testing.T, want string) {
	t.Helper()
	c := f.deployment(t, first).Spec.Template.Spec.Containers[0]
	if !slices.Contains(c.Args, "--oci-worker-gc-keepstorage="+want) {
		t.Fatalf("expected GC cap %s based on observed capacity", want)
	}
}

func TestActiveShrinkRetainsCacheAndWaitsForPods(t *testing.T) {
	f := newFixture(t, 2)
	f.reconcile(t)
	f.bind(t, first)
	f.rollout(t, first)
	pod := f.rollout(t, second)
	claim := f.claim(t, second)
	f.pool.Spec.Shards, f.used[1] = 1, 1
	f.client.ClearActions()
	if r := f.reconcile(t); !r.Ready[0] || r.Ready[1] || r.Draining != 1 {
		t.Fatalf("expected one ready and one draining shard: %+v", r)
	}
	f.noWrites(t)
	delete(f.used, 1)
	f.reconcile(t)
	_, err := f.client.AppsV1().Deployments(control).Get(t.Context(), second, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("removed worker still exists: %v", err)
	}
	f.client.ClearActions()
	f.reconcile(t)
	f.noWrites(t)
	_, err = f.client.CoreV1().Services(control).Get(t.Context(), second, metav1.GetOptions{})
	requireOK(t, err)
	requireOK(t, f.client.CoreV1().Pods(control).Delete(t.Context(), pod.Name, metav1.DeleteOptions{}))
	f.reconcile(t)
	if r := f.reconcile(t); r.Draining != 0 || !r.Ready[0] {
		t.Fatalf("removed worker did not retire: %+v", r)
	}
	_, err = f.client.CoreV1().Secrets(control).Get(t.Context(), second+"-server", metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("retired worker retained its server Secret: %v", err)
	}
	f.pool.Spec.Shards = 2
	f.reconcile(t)
	if f.claim(t, second).UID != claim.UID || len(claim.OwnerReferences) != 0 {
		t.Fatal("scale-down did not retain the cache")
	}
}

func TestRetireRetention(t *testing.T) {
	for _, policy := range []string{"Retain", "Delete"} {
		t.Run(policy, func(t *testing.T) {
			f := newFixture(t, 1)
			f.pool.Spec.CacheRetention = policy
			f.reconcile(t)
			c := f.claim(t, first)
			f.client.ClearActions()
			f.retire(t)
			f.checkDeletes(t, policy == "Delete")
			if policy == "Delete" {
				_, err := f.client.CoreV1().PersistentVolumeClaims(control).Get(t.Context(), first, metav1.GetOptions{})
				if !apierrors.IsNotFound(err) {
					t.Fatalf("cache should be absent: %v", err)
				}
				return
			}
			f.pool.UID = "re-enabled"
			f.reconcile(t)
			if f.claim(t, first).UID != c.UID {
				t.Fatal("retained claim replaced on re-enable")
			}
		})
	}
}

func (f *fixture) retire(t *testing.T) {
	t.Helper()
	for range 5 {
		err := f.Retire(t.Context(), f.pool)
		if !errors.Is(err, core.ErrPending) {
			requireOK(t, err)
			return
		}
	}
	t.Fatal("retirement did not converge")
}

func (f *fixture) checkDeletes(t *testing.T, deleteCache bool) {
	t.Helper()
	var deletes []string
	for _, a := range f.client.Actions() {
		if a.GetNamespace() != control {
			t.Fatalf("retire escaped the control namespace: %s %s", a.GetVerb(), a.GetNamespace())
		}
		if a.GetVerb() != "delete" {
			continue
		}
		opts := a.(ktesting.DeleteAction).GetDeleteOptions()
		if p := opts.Preconditions; p == nil || p.UID == nil || *p.UID == "" || p.ResourceVersion == nil || *p.ResourceVersion == "" {
			t.Fatal("retirement without UID and version preconditions")
		}
		deletes = append(deletes, a.GetResource().Resource)
	}
	if len(deletes) < 4 || deletes[0] != "deployments" || slices.Contains(deletes, "persistentvolumeclaims") != deleteCache {
		t.Fatalf("unexpected retirement: %v", deletes)
	}
}

func TestForeignCacheRefused(t *testing.T) {
	f := newFixture(t, 1)
	f.pool.Spec.CacheRetention = "Delete"
	f.reconcile(t)
	c := f.claim(t, first)
	c.Labels[kube.InstallationLabel] = "other"
	_, err := f.client.CoreV1().PersistentVolumeClaims(control).Update(t.Context(), c, metav1.UpdateOptions{})
	requireOK(t, err)
	r, err := f.Reconcile(t.Context(), f.pool, f.ca, nil, nil)
	if !errors.Is(err, core.ErrConflict) || r.Ready[0] {
		t.Fatalf("foreign claim not rejected: %+v, %v", r, err)
	}
	f.retire(t)
	if got := f.claim(t, first); got.UID != c.UID || got.Labels[kube.InstallationLabel] != "other" {
		t.Fatal("foreign cache adopted or deleted")
	}
}

func TestStorageDriverRefusedExpansion(t *testing.T) {
	f := newFixture(t, 1)
	f.reconcile(t)
	f.bind(t, first)
	f.rollout(t, first)
	f.pool.Spec.StorageSize = "20Gi"
	f.reconcile(t)
	c := f.claim(t, first)
	c.Status.AllocatedResourceStatuses = map[v1.ResourceName]v1.ClaimResourceStatus{
		v1.ResourceStorage: v1.PersistentVolumeClaimNodeResizeInfeasible,
	}
	_, err := f.client.CoreV1().PersistentVolumeClaims(control).UpdateStatus(t.Context(), c, metav1.UpdateOptions{})
	requireOK(t, err)
	f.expectStorageError(t, core.ErrUnavailable)
	f.requireGC(t, "1717,1717,12025")
}

func TestRetentionChangedAtDeletion(t *testing.T) {
	f := newFixture(t, 1)
	f.pool.Spec.CacheRetention = "Delete"
	f.reconcile(t)
	original := f.claim(t, first).UID
	f.pool.Spec.CacheRetention = "Retain"
	f.retire(t)
	f.pool.UID = "replacement"
	f.reconcile(t)
	if c := f.claim(t, first); c.UID != original || c.Labels[kube.PoolUIDLabel] != "" {
		t.Fatal("retained cache still tied to the previous pool")
	}
}
