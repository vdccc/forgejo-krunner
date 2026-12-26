package pools

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktesting "k8s.io/client-go/testing"
)

func (f *fixture) bind(t *testing.T, name string, shards int32, active []core.Execution) {
	t.Helper()
	ctx := t.Context()
	signer := certificates.New(f.client, f.Identity, func() time.Time { return time.Unix(1800000000, 0) })
	ca, err := signer.EnsureCA(ctx, len(active) != 0)
	if err != nil {
		t.Fatal(err)
	}
	f.pool.Spec.BuildKitPool = name
	builder := &poolapi.BuildKitPool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Identity.Namespace},
		Spec:       poolapi.BuildKitPoolSpec{Shards: shards},
	}
	if err := f.Reconcile(ctx, f.pool, f.ns, builder, ca, active); err != nil {
		t.Fatal(err)
	}
}

func TestChangedBuilderDrainsPreviousBinding(t *testing.T) {
	f := setup(t, Restricted)
	f.bootstrap(t)
	f.bind(t, "old", 2, nil)
	ctx := t.Context()
	client := f.client.CoreV1().Secrets(f.ns)
	leaf, err := client.Get(ctx, profile.BuildKitClientSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.ActiveProfiles = map[string]profile.Job{"reservation": f.pool.Spec.Job}
	active := f.active(&core.BuilderAssignment{Pool: "old", Shard: 1})
	f.bind(t, "new", 1, active)
	f.expectEgress(t, "old-0", false)
	f.expectEgress(t, "old-1", true)
	f.expectEgress(t, "new-0", true)
	f.client.ClearActions()
	f.bind(t, "new", 1, active)
	f.assertReadOnly(t)

	// The requested builder disappears while a previous job is still running.
	if err := f.Reconcile(ctx, f.pool, f.ns, nil, nil, active); err != nil {
		t.Fatal(err)
	}
	f.expectEgress(t, "new-0", false)
	f.expectEgress(t, "old-1", true)
	live, err := client.Get(ctx, profile.BuildKitClientSecret, metav1.GetOptions{})
	if err != nil || live.UID != leaf.UID {
		t.Fatalf("previous client identity changed before drain: %v", err)
	}
	f.pool.Spec.BuildKitPool = ""
	f.idle(t)
	f.expectEgress(t, "old-1", false)
	if _, err := client.Get(ctx, profile.BuildKitClientSecret, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("drained client was not removed: %v", err)
	}
}

func (f *fixture) expectEgress(t *testing.T, shard string, present bool) {
	t.Helper()
	policies := f.client.NetworkingV1().NetworkPolicies(f.ns)
	policy, err := policies.Get(t.Context(), "builder-"+shard, metav1.GetOptions{})
	if !present && apierrors.IsNotFound(err) {
		return
	}
	if !present || err != nil {
		t.Fatalf("unexpected policy presence for %s: %v", shard, err)
	}
	rule := policy.Spec.Egress[0]
	if policy.Spec.PodSelector.MatchLabels[kube.BuilderLabel] != shard ||
		rule.To[0].NamespaceSelector.MatchLabels[v1.LabelMetadataName] != f.Identity.Namespace ||
		rule.To[0].PodSelector.MatchLabels[kube.InstallationLabel] != f.Identity.Installation ||
		rule.Ports[0].Port.IntVal != 1234 {
		t.Fatalf("incorrect egress for %s", shard)
	}
}

func TestForeignClientBlocksCleanup(t *testing.T) {
	f := setup(t, Restricted)
	f.bootstrap(t)
	f.idle(t)
	ctx := t.Context()
	client := f.client.CoreV1().Secrets(f.ns)
	secret := &v1.Secret{ObjectMeta: f.jobMeta(f.pool, f.ns, profile.BuildKitClientSecret)}
	secret.Labels[kube.PoolUIDLabel] = "prior-owner"
	if _, err := client.Create(ctx, secret, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.ClearActions()
	if err := f.Retire(ctx, f.pool); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("expected foreign client conflict: %v", err)
	}
	f.assertReadOnly(t)
}

func TestRetireIsScopedAndRetryable(t *testing.T) {
	for _, mode := range []string{Restricted, Dynamic} {
		t.Run(mode, func(t *testing.T) {
			f := setup(t, mode)
			f.TrustBundle = []byte("public trust")
			f.bootstrap(t)
			f.bootstrap(t)
			f.bind(t, "default", 1, nil)
			f.client.ClearActions()
			if err := f.Retire(t.Context(), f.pool); err != nil {
				t.Fatal(err)
			}
			f.checkDeletes(t)
			f.client.ClearActions()
			if err := f.Retire(t.Context(), f.pool); err != nil {
				t.Fatal(err)
			}
			f.assertReadOnly(t)
		})
	}
}

func (f *fixture) checkDeletes(t *testing.T) {
	t.Helper()
	var last string
	for _, a := range f.client.Actions() {
		if a.GetVerb() != "delete" {
			continue
		}
		del := a.(ktesting.DeleteAction)
		pre := del.GetDeleteOptions().Preconditions
		if pre == nil || pre.UID == nil || *pre.UID == "" || pre.ResourceVersion == nil || *pre.ResourceVersion == "" {
			t.Fatalf("unguarded deletion: %s", del.GetName())
		}
		last = del.GetName()
		if a.GetResource().Resource == "namespaces" || (f.Mode == Restricted && (last == "ci-grant" || a.GetResource().Resource == "rolebindings")) {
			t.Fatalf("retirement touched bootstrap resource %s", last)
		}
	}
	if f.Mode == Dynamic && !strings.HasSuffix(last, "-manager") {
		t.Fatalf("manager not revoked last: %s", last)
	}
}
