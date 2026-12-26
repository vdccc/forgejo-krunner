package pools

import (
	"errors"
	"slices"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestRestrictedConvergence(t *testing.T) {
	f := setup(t, Restricted)
	f.ExtraEgress = []networkingv1.NetworkPolicyEgressRule{{
		Ports: []networkingv1.NetworkPolicyPort{{Port: new(intstr.FromInt32(8443))}},
	}}
	ctx := t.Context()
	f.bootstrap(t)
	f.idle(t)
	for ns, name := range map[string]string{f.ns: profile.JobServiceAccount, "control": "krunner-runner-ubuntu"} {
		account, err := f.client.CoreV1().ServiceAccounts(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if account.AutomountServiceAccountToken == nil || *account.AutomountServiceAccountToken ||
			!slices.Equal(account.ImagePullSecrets, []v1.LocalObjectReference{{Name: "private-registry"}}) {
			t.Fatalf("unsafe service account: %s", name)
		}
	}
	policy, err := f.client.NetworkingV1().NetworkPolicies(f.ns).Get(ctx, JobNetworkPolicyName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rules := policy.Spec.Egress
	if len(rules) != 3 || len(rules[0].Ports) != 2 || len(rules[1].To[0].IPBlock.Except) != 4 ||
		*rules[2].Ports[0].Protocol != v1.ProtocolTCP || f.ExtraEgress[0].Ports[0].Protocol != nil {
		t.Fatal("baseline or extra egress was lost or shared configuration changed")
	}
	for _, a := range f.client.Actions() {
		if a.GetResource().Resource == "namespaces" || (a.GetResource().Group != "" && a.GetResource().Group != "networking.k8s.io" && a.GetVerb() != "get") {
			t.Fatalf("restricted controller exceeded permissions: %s %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
	f.client.ClearActions()
	f.bootstrap(t)
	f.idle(t)
	f.assertReadOnly(t)
}

func TestPrerequisiteFailures(t *testing.T) {
	for _, target := range []string{"networkpolicies", "resourcequotas", "serviceaccounts"} {
		t.Run(target, func(t *testing.T) {
			f := setup(t, Restricted)
			f.bootstrap(t)
			f.client.PrependReactor("create", target, forbid)
			err := f.Reconcile(t.Context(), f.pool, f.ns, nil, nil, nil)
			if !apierrors.IsForbidden(err) {
				t.Fatalf("expected denied prerequisite, got %v", err)
			}
		})
	}
}

func TestManagedPolicyDrift(t *testing.T) {
	f := setup(t, Restricted)
	f.bootstrap(t)
	f.idle(t)
	ctx := t.Context()
	client := f.client.NetworkingV1().NetworkPolicies(f.ns)
	policy, err := client.Get(ctx, JobNetworkPolicyName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	policy.Spec.Egress = nil
	policy.Labels["custom"] = "preserve"
	if _, err := client.Update(ctx, policy, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.idle(t)
	policy, err = client.Get(ctx, JobNetworkPolicyName, metav1.GetOptions{})
	if err != nil || len(policy.Spec.Egress) != 2 || policy.Labels["custom"] != "preserve" {
		t.Fatalf("policy drift repair failed: %v", err)
	}
	policy.Labels[kube.InstallationLabel] = "other"
	if _, err := client.Update(ctx, policy, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.ClearActions()
	if err := f.Reconcile(ctx, f.pool, f.ns, nil, nil, nil); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("foreign policy was not rejected: %v", err)
	}
	f.assertReadOnly(t)
}

func (f *fixture) active(builder *core.BuilderAssignment) []core.Execution {
	return []core.Execution{{
		UID: "reservation", Assignment: core.Assignment{Pool: f.pool.Name, PoolUID: string(f.pool.UID), Builder: builder},
	}}
}

func TestQuotaHoldsPinnedProfiles(t *testing.T) {
	f := setup(t, Restricted)
	f.bootstrap(t)
	old := f.pool.Spec.Job
	old.Resources = *old.Resources.DeepCopy()
	old.Resources.Requests[v1.ResourceCPU] = resource.MustParse("375m")
	old.Resources.Limits[v1.ResourceEphemeralStorage] = resource.MustParse("4Gi")
	f.ActiveProfiles = map[string]profile.Job{"reservation": old}
	ctx := t.Context()
	active := f.active(nil)
	if err := f.Reconcile(ctx, f.pool, f.ns, nil, nil, active); err != nil {
		t.Fatal(err)
	}
	f.expectQuota(t, map[v1.ResourceName]string{
		"count/pods": "2", "requests.cpu": "625m", "limits.cpu": "2",
		"requests.memory": "512Mi", "limits.memory": "2Gi",
		"requests.ephemeral-storage": "2Gi", "limits.ephemeral-storage": "6Gi",
	})
	f.pool.Spec.MaxConcurrent = 1
	f.ActiveProfiles = nil
	f.client.ClearActions()
	if err := f.Reconcile(ctx, f.pool, f.ns, nil, nil, active); !errors.Is(err, core.ErrPending) {
		t.Fatalf("unobserved profile did not hold quota: %v", err)
	}
	f.assertReadOnly(t)
	f.idle(t)
	f.expectQuota(t, map[v1.ResourceName]string{"count/pods": "1", "requests.cpu": "250m", "limits.ephemeral-storage": "2Gi"})
}

func (f *fixture) expectQuota(t *testing.T, want map[v1.ResourceName]string) {
	t.Helper()
	quota, err := f.client.CoreV1().ResourceQuotas(f.ns).Get(t.Context(), JobQuotaName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range want {
		got := quota.Spec.Hard[key]
		if got.Cmp(resource.MustParse(value)) != 0 {
			t.Errorf("quota %s: got %s, want %s", key, got.String(), value)
		}
	}
}

func TestQuotaDoesNotShrinkBelowReplacementBudget(t *testing.T) {
	f := setup(t, Restricted)
	f.bootstrap(t)
	f.ActiveProfiles = map[string]profile.Job{"reservation": f.pool.Spec.Job}
	grown := f.pool.Spec.Job.Resources.DeepCopy()
	grown.Requests[v1.ResourceCPU] = resource.MustParse("750m")
	f.pool.Spec.Job.Resources = *grown
	if err := f.Reconcile(t.Context(), f.pool, f.ns, nil, nil, f.active(nil)); err != nil {
		t.Fatal(err)
	}
	f.expectQuota(t, map[v1.ResourceName]string{"requests.cpu": "1500m"})
}
