package controller

import (
	"fmt"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	v1 "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

func helmMetadata(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: testNamespace, Generation: 1,
		Labels: map[string]string{kube.ReleaseLabel: testIdentity.ReleaseHash(), kube.OwnerLabel: "Helm"},
		Annotations: map[string]string{"meta.helm.sh/release-name": testRelease,
			"meta.helm.sh/release-namespace": testNamespace}}
}

func bootstrapObjects(mode string) []runtime.Object {
	anchor := &v1.ConfigMap{ObjectMeta: helmMetadata(testRelease + "-identity"), Immutable: new(true)}
	anchor.UID = types.UID(testIdentity.Installation)
	grants := &v1.ConfigMap{ObjectMeta: helmMetadata(testRelease + "-grants"),
		Data: map[string]string{"grants.json": "{}", "managed.json": `{"runnerPools":["ubuntu"],"buildkitPools":[]}`}}
	base := &v1.ConfigMap{ObjectMeta: helmMetadata(testRelease + "-runner-config"), Data: map[string]string{
		"config.yml": `cache:
  enabled: false
container:
  workdir_parent: shared/workdir
plugins:
  k8s:
    address: unix:///run/krunner/backend.sock
`}}
	objects := []runtime.Object{anchor, grants, base, &v1.ConfigMap{ObjectMeta: helmMetadata(testRelease + "-maintenance")}}
	if mode == "restricted" {
		grants.Data["grants.json"] = fmt.Sprintf(`{"ubuntu":%q}`, testJobNamespace)
		grant := &v1.ConfigMap{ObjectMeta: helmMetadata(testRelease + "-grant"),
			Data: map[string]string{"release": testIdentity.ReleaseHash(), "pool": testRunnerPoolName}}
		grant.Namespace = testJobNamespace
		objects = append(objects, grant)
	}
	for _, role := range []struct {
		kind, account string
		rules         []rbac.PolicyRule
	}{
		{"manager", testRelease + "-controller", pools.ManagerRules(testIdentity)},
		{"plugin", "krunner-runner-ubuntu", pools.PluginRules()},
	} {
		meta := helmMetadata("krunner-" + testIdentity.ReleaseHash() + "-" + role.kind)
		if mode == "dynamic" {
			meta.Namespace = ""
			objects = append(objects, &rbac.ClusterRole{ObjectMeta: meta, Rules: role.rules})
			continue
		}
		meta.Namespace = testJobNamespace
		objects = append(objects, &rbac.Role{ObjectMeta: meta, Rules: role.rules}, &rbac.RoleBinding{
			ObjectMeta: *meta.DeepCopy(), RoleRef: rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: meta.Name},
			Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: role.account, Namespace: testNamespace}},
		})
	}
	return objects
}

func (f *controllerFixture) readyShard(name string) {
	t := f.t
	t.Helper()
	ctx := t.Context()
	claims := f.client.CoreV1().PersistentVolumeClaims(testNamespace)
	pvc, err := claims.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pvc.Status.Phase, pvc.Status.Capacity = v1.ClaimBound, pvc.Spec.Resources.Requests
	if _, err := claims.UpdateStatus(ctx, pvc, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	deployments := f.client.AppsV1().Deployments(testNamespace)
	d, err := deployments.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	d.Status.ObservedGeneration = d.Generation
	d.Status.Replicas, d.Status.UpdatedReplicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas = 1, 1, 1, 1
	if _, err := deployments.UpdateStatus(ctx, d, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	pod := &v1.Pod{ObjectMeta: d.Spec.Template.ObjectMeta, Spec: d.Spec.Template.Spec,
		Status: v1.PodStatus{Phase: v1.PodRunning, Conditions: []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}}}}
	pod.Namespace, pod.Name = testNamespace, name+"-worker"
	if _, err := f.client.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestRestrictedBootstrap(t *testing.T) {
	for _, denied := range []bool{false, true} {
		t.Run(fmt.Sprintf("denied=%v", denied), func(t *testing.T) {
			pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
			f := newInstallation(t, "restricted", nil, []runtime.Object{pool}, []fixtureJob{waitingJob(1)}, nil)
			f.api.denied["create networkpolicies"] = denied
			err := f.ctrl.ReconcileOnce(t.Context())
			if (err != nil) != denied {
				t.Fatalf("policy setup: %v", err)
			}
			if denied {
				requireNoDispatch(t, f)
				requireReadyCondition(t, f.runnerPool(testRunnerPoolName).Status.Conditions, metav1.ConditionFalse, "InsufficientPermissions")
			} else if len(f.runnerPods()) != 1 {
				t.Fatal("authorized job not dispatched")
			}
			for _, action := range f.client.Actions() {
				resource := action.GetResource().Resource
				if resource == "namespaces" || strings.HasPrefix(resource, "clusterrole") ||
					(strings.HasPrefix(resource, "role") && action.GetVerb() != "get") {
					t.Fatalf("restricted controller attempted %s %s", action.GetVerb(), resource)
				}
			}
		})
	}
}
