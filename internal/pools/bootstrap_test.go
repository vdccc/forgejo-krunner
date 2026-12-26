package pools

import (
	"errors"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func TestRestrictedAuthorization(t *testing.T) {
	cases := []string{"unmapped", "shared", "control", "system", "default", "marker absent", "marker mismatch"}
	for _, problem := range cases {
		t.Run(problem, func(t *testing.T) {
			f := setup(t, Restricted)
			want := f.breakGrant(t, problem)
			f.client.ClearActions()
			if _, _, err := f.Bootstrap(t.Context(), f.pool); !errors.Is(err, want) {
				t.Fatalf("want %v, got %v", want, err)
			}
			f.assertReadOnly(t)
		})
	}
}

func (f *fixture) breakGrant(t *testing.T, problem string) error {
	t.Helper()
	ctx := t.Context()
	markers := f.client.CoreV1().ConfigMaps(f.ns)
	switch problem {
	case "unmapped":
		f.Grants = nil
		return core.ErrForbidden
	case "shared":
		f.Grants["another"] = f.ns
	case "control", "default":
		f.Grants[f.pool.Name] = problem
	case "system":
		f.Grants[f.pool.Name] = "kube-system"
	case "marker absent":
		if err := markers.Delete(ctx, "ci-grant", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		return core.ErrForbidden
	case "marker mismatch":
		marker, err := markers.Get(ctx, "ci-grant", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		marker.Data["pool"] = "foreign"
		if _, err := markers.Update(ctx, marker, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	return core.ErrConflict
}

func TestRestrictedEffectivePermissions(t *testing.T) {
	for _, drift := range []string{"missing verb", "overgrant", "wrong subject", "wrong reference"} {
		t.Run(drift, func(t *testing.T) {
			checkPermissionDrift(t, "manager", drift)
			checkPermissionDrift(t, "plugin", drift)
		})
	}
}

func checkPermissionDrift(t *testing.T, purpose, drift string) {
	t.Helper()
	f := setup(t, Restricted)
	f.bootstrap(t)
	f.driftRBAC(t, roleName(f.Identity, purpose), drift)
	f.client.ClearActions()
	err := f.Reconcile(t.Context(), f.pool, f.ns, nil, nil, nil)
	if !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("%s: expected insufficient permissions, got %v", purpose, err)
	}
	f.assertReadOnly(t)
}

func (f *fixture) driftRBAC(t *testing.T, name, drift string) {
	t.Helper()
	ctx := t.Context()
	rbac := f.client.RbacV1()
	if strings.HasPrefix(drift, "wrong") {
		bindings := rbac.RoleBindings(f.ns)
		binding, err := bindings.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if drift == "wrong reference" {
			binding.RoleRef.Kind = "ClusterRole"
		} else {
			binding.Subjects[0].Namespace = "elsewhere"
		}
		if _, err := bindings.Update(ctx, binding, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		return
	}
	roles := rbac.Roles(f.ns)
	role, err := roles.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if drift == "overgrant" {
		role.Rules[0].Verbs = append(role.Rules[0].Verbs, "*")
	} else {
		role.Rules[0].Verbs = role.Rules[0].Verbs[1:]
	}
	if _, err := roles.Update(ctx, role, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestDynamicPersistenceBarrier(t *testing.T) {
	f := setup(t, Dynamic)
	if len(JobNamespace(f.Identity, strings.Repeat("a", 40))) != 62 {
		t.Fatal("maximum name does not fit the job namespace budget")
	}
	ctx := t.Context()
	_, firstUID, err := f.Bootstrap(ctx, f.pool)
	if err != nil {
		t.Fatal(err)
	}
	f.bootstrap(t) // previous response lost before storing the UID
	if firstUID != f.pool.Status.JobNamespaceUID {
		t.Fatal("namespace identity changed during recovery")
	}
	for _, a := range f.client.Actions() {
		if a.GetVerb() != "get" && a.GetResource().Resource != "namespaces" {
			t.Fatalf("write before persistence: %s %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
	denied := true
	f.client.PrependReactor("create", "rolebindings", func(a ktesting.Action) (bool, runtime.Object, error) {
		obj := a.(ktesting.CreateAction).GetObject().(metav1.Object)
		if denied && strings.HasSuffix(obj.GetName(), "-plugin") {
			return forbid(a)
		}
		return false, nil, nil
	})
	if _, _, err := f.Bootstrap(ctx, f.pool); !apierrors.IsForbidden(err) {
		t.Fatalf("expected binding denial, got %v", err)
	}
	if _, err := f.Authorize(ctx, f.pool); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("partial grant usable: %v", err)
	}
	denied = false
	f.bootstrap(t)
	f.idle(t)
	f.client.ClearActions()
	f.pool.Status.JobNamespaceUID = "other"
	if _, _, err := f.Bootstrap(ctx, f.pool); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("replaced namespace accepted: %v", err)
	}
	f.assertReadOnly(t)
}

func TestDynamicNamespaceConflict(t *testing.T) {
	f := setup(t, Dynamic)
	ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: f.ns, Labels: map[string]string{kube.OwnerLabel: kube.OwnerValue},
	}}
	ctx := t.Context()
	if _, err := f.client.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.ClearActions()
	if _, _, err := f.Bootstrap(ctx, f.pool); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("expected conflict on existing namespace, got %v", err)
	}
	f.assertReadOnly(t)
}
