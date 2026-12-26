package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	metadatafake "k8s.io/client-go/metadata/fake"
)

func TestApprovalBindsRollbackAndUpgradeInputs(t *testing.T) {
	o := options{dir: t.TempDir(), op: "cutover"}
	files := []string{"inventory.json", "values.json", "previous.tgz", "chart.tgz", "previous.json"}
	for _, name := range files {
		if err := o.save(name, name); err != nil {
			t.Fatal(err)
		}
	}
	before, err := o.digest()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		if err := os.WriteFile(filepath.Join(o.dir, name), []byte("changed"), 0o600); err != nil {
			t.Fatal(err)
		}
		after, err := o.digest()
		if err != nil || after == before {
			t.Fatalf("changed %s did not invalidate approval", name)
		}
		before = after
	}
}

func TestMappedRunnerMovesToFreshGrantAndBack(t *testing.T) {
	p := oldInventory()
	oldImage := "example.test/ci@sha256:" + strings.Repeat("1", 64)
	newImage := "example.test/ci@sha256:" + strings.Repeat("2", 64)
	p.External.Runners = map[string]string{"custom": newImage}
	p.Runners["custom"] = oldRunner{runnerSpec{"linux-ci", 4, ""}, oldImage}
	pool := &poolapi.RunnerPool{
		ObjectMeta: metav1.ObjectMeta{Name: "custom", Namespace: "krunner", UID: "external", ResourceVersion: "1"},
		Spec:       poolapi.RunnerPoolSpec{Label: "linux-ci", MaxConcurrent: 4, Image: oldImage},
		Status:     poolapi.RunnerPoolStatus{JobNamespace: "krunner-jobs-custom"},
	}
	u, err := poolapi.RunnerPoolToUnstructured(pool)
	if err != nil {
		t.Fatal(err)
	}
	m := migration{plan: p, id: kube.Identity{Namespace: "krunner", Release: "ci"},
		dyn: dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), u)}
	r := object{Resource: "runnerpools", Namespace: pool.Namespace, Name: pool.Name, UID: pool.UID, Use: poolCR}
	for _, step := range []struct {
		action claimAction
		image  string
		owner  string
	}{{transfer, newImage, m.id.ReleaseHash()}, {restore, oldImage, ""}} {
		if err := m.migratePool(t.Context(), r, step.action, true); err != nil {
			t.Fatal(err)
		}
		live, err := m.resource(r).Get(t.Context(), r.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		image, _, _ := unstructured.NestedString(live.Object, "spec", "image")
		ns, _, _ := unstructured.NestedString(live.Object, "status", "jobNamespace")
		if image != step.image || live.GetLabels()[kube.ReleaseLabel] != step.owner || ns != "" || !externalPool(live) {
			t.Fatal("wrong launcher, stale grant or adopted external pool")
		}
	}
}

func TestDynamicHandoffRequiresOldPoolAndNamespaceUID(t *testing.T) {
	m, _, _ := fixture(t)
	r := retainedUID{pools.JobNamespace(m.id, "ubuntu"), "retained", "ubuntu", "next-pool", "old-pool"}
	p := &poolapi.RunnerPool{ObjectMeta: metav1.ObjectMeta{Name: r.Pool, Namespace: m.id.Namespace, UID: r.PoolUID,
		Labels: map[string]string{kube.ReleaseLabel: m.id.ReleaseHash()}},
		Spec: poolapi.RunnerPoolSpec{Label: "linux", MaxConcurrent: 1, Image: "example.test/job@sha256:" + strings.Repeat("1", 64)}}
	u, err := poolapi.RunnerPoolToUnstructured(p)
	if err != nil {
		t.Fatal(err)
	}
	m.dyn = dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), u)
	m.metadata = metadatafake.NewSimpleMetadataClient(runtime.NewScheme())
	old := m.id
	old.Installation = "old"
	labels := old.Labels(kube.RoleJob, r.Pool, string(r.PreviousPoolUID))
	labels["pod-security.kubernetes.io/enforce"] = "restricted"
	ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: r.Name, UID: r.UID, ResourceVersion: "1", Labels: labels}}
	client := m.client.CoreV1().Namespaces()
	if _, err := client.Create(t.Context(), ns, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	bad := r
	bad.PreviousPoolUID = "wrong"
	if err := m.adoptNamespace(t.Context(), old.Installation, bad, true); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("wrong prior pool: %v", err)
	}
	bad = r
	bad.UID = "wrong"
	if err := m.adoptNamespace(t.Context(), old.Installation, bad, true); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("wrong namespace UID: %v", err)
	}
	if err := m.adoptNamespace(t.Context(), old.Installation, r, true); err != nil {
		t.Fatal(err)
	}
	live, err := client.Get(t.Context(), ns.Name, metav1.GetOptions{})
	if err != nil || live.UID != ns.UID || live.Labels[kube.InstallationLabel] != m.id.Installation ||
		live.Labels[kube.PoolUIDLabel] != string(r.PoolUID) || live.Labels["pod-security.kubernetes.io/enforce"] != "restricted" {
		t.Fatal("unsafe namespace transfer")
	}
}
