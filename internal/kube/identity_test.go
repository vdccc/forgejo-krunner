package kube

import (
	"errors"
	"maps"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func testAnchor() *v1.ConfigMap {
	return &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "control", Name: "demo-identity", UID: "install-1", ResourceVersion: "1",
			Labels: map[string]string{OwnerLabel: "Helm", ReleaseLabel: "57d1a2bf7a51"},
			Annotations: map[string]string{
				"meta.helm.sh/release-name":      "demo",
				"meta.helm.sh/release-namespace": "control",
			},
		},
		Immutable: new(true),
	}
}

func TestLoadIdentity(t *testing.T) {
	ctx := t.Context()
	client := fake.NewClientset()
	if _, err := LoadIdentity(ctx, client, "control", "demo"); err == nil {
		t.Fatal("accepted missing installation anchor")
	}
	for name, mutate := range map[string]func(*v1.ConfigMap){
		"mutable":     func(a *v1.ConfigMap) { a.Immutable = new(false) },
		"nonempty":    func(a *v1.ConfigMap) { a.Data = map[string]string{"k": "v"} },
		"foreign":     func(a *v1.ConfigMap) { a.Annotations["meta.helm.sh/release-namespace"] = "other" },
		"bad hash":    func(a *v1.ConfigMap) { delete(a.Labels, ReleaseLabel) },
		"generic":     func(a *v1.ConfigMap) { a.Labels[OwnerLabel] = OwnerValue },
		"terminating": func(a *v1.ConfigMap) { a.DeletionTimestamp = new(metav1.Now()) },
	} {
		t.Run(name, func(t *testing.T) {
			anchor := testAnchor()
			mutate(anchor)
			_, err := LoadIdentity(t.Context(), fake.NewClientset(anchor), "control", "demo")
			if !errors.Is(err, core.ErrConflict) {
				t.Errorf("invalid anchor: got %v, want conflict", err)
			}
		})
	}
}

func TestOwnershipBoundary(t *testing.T) {
	id := Identity{Namespace: "control", Release: "demo", Installation: "install-1"}
	labels := id.Labels(RoleBuildKit, "shared", "pool-1")
	labels[ShardLabel] = "2"
	obj := metav1.ObjectMeta{Name: "worker", Namespace: "control", UID: "pod-1", Labels: maps.Clone(labels)}
	obj.Labels["unrelated"] = "keep"
	check := func(m *metav1.ObjectMeta) error {
		return id.CheckObject(m, "control", "worker", "pod-1", labels)
	}
	if err := check(&obj); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{OwnerLabel, RoleLabel, InstallationLabel, BuildKitPoolLabel, PoolUIDLabel, ShardLabel} {
		other := obj.DeepCopy()
		other.Labels[key] = "foreign"
		if !errors.Is(check(other), core.ErrConflict) {
			t.Errorf("accepted mismatched %s", key)
		}
	}
	merged := MergeLabels(obj.Labels, map[string]string{"revision": "2"})
	if merged["unrelated"] != "keep" || merged["revision"] != "2" || obj.Labels["revision"] != "" {
		t.Fatal("label merge lost unrelated labels or changed observed object")
	}
}
