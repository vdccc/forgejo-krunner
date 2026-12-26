package pools

import (
	"fmt"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

type fixture struct {
	Manager
	pool   *poolapi.RunnerPool
	client *fake.Clientset
	ns     string
}

func setup(t *testing.T, mode string) *fixture {
	t.Helper()
	id := kube.Identity{Namespace: "control", Release: "ci", Installation: "install-uid"}
	anchor := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: id.Namespace, Name: "ci-identity", UID: types.UID(id.Installation),
			Labels: map[string]string{kube.OwnerLabel: "Helm", kube.ReleaseLabel: id.ReleaseHash()},
			Annotations: map[string]string{
				"meta.helm.sh/release-name": id.Release, "meta.helm.sh/release-namespace": id.Namespace,
			},
		},
		Immutable: new(true),
	}
	p := &poolapi.RunnerPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: id.Namespace, Name: "ubuntu", UID: "runner-uid"},
		Spec: poolapi.RunnerPoolSpec{
			Label: "linux", MaxConcurrent: 2, Image: "example.org/job@sha256:" + strings.Repeat("1", 64),
		},
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	f := &fixture{pool: p, ns: "approved-jobs"}
	f.Manager = Manager{
		Identity: id, Mode: mode, ControllerServiceAccount: "external-controller",
		ImagePullSecrets: []string{"private-registry"},
	}
	f.client = fake.NewClientset(f.grants(anchor)...)
	f.Client = f.client
	counter := 0
	f.client.PrependReactor("create", "*", func(a ktesting.Action) (bool, runtime.Object, error) {
		obj := a.(ktesting.CreateAction).GetObject().(metav1.Object)
		counter++
		obj.SetUID(types.UID(fmt.Sprintf("uid-%d", counter)))
		obj.SetResourceVersion("1")
		return false, nil, nil
	})
	return f
}

func (f *fixture) grants(anchor *v1.ConfigMap) []runtime.Object {
	objects := []runtime.Object{anchor}
	if f.Mode == Dynamic {
		f.ns = JobNamespace(f.Identity, f.pool.Name)
	} else {
		f.Grants = map[string]string{f.pool.Name: f.ns}
		objects = append(objects, &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: f.ns, Name: "ci-grant"},
			Data:       map[string]string{"release": f.Identity.ReleaseHash(), "pool": f.pool.Name},
		})
	}
	for _, purpose := range []string{"manager", "plugin"} {
		rules, subject := ManagerRules(f.Identity), "external-controller"
		if purpose == "plugin" {
			rules, subject = PluginRules(), "krunner-runner-ubuntu"
		}
		name := "krunner-" + f.Identity.ReleaseHash() + "-" + purpose
		meta := metav1.ObjectMeta{Name: name}
		if f.Mode == Dynamic {
			objects = append(objects, &rbacv1.ClusterRole{ObjectMeta: meta, Rules: rules})
			continue
		}
		meta.Namespace = f.ns
		objects = append(objects, &rbacv1.Role{ObjectMeta: meta, Rules: rules}, &rbacv1.RoleBinding{
			ObjectMeta: meta,
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: "control", Name: subject}},
		})
	}
	return objects
}

func (f *fixture) bootstrap(t *testing.T) {
	t.Helper()
	ns, uid, err := f.Bootstrap(t.Context(), f.pool)
	if err != nil || ns != f.ns || (uid != "") != (f.Mode == Dynamic) {
		t.Fatalf("bootstrap returned namespace=%q uid=%q err=%v", ns, uid, err)
	}
	f.pool.Status.JobNamespace, f.pool.Status.JobNamespaceUID = ns, uid
}

func (f *fixture) idle(t *testing.T) {
	t.Helper()
	if err := f.Reconcile(t.Context(), f.pool, f.ns, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) assertReadOnly(t *testing.T) {
	t.Helper()
	for _, action := range f.client.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" {
			t.Fatalf("unexpected %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
}

func forbid(a ktesting.Action) (bool, runtime.Object, error) {
	return true, nil, apierrors.NewForbidden(a.GetResource().GroupResource(), "", nil)
}
