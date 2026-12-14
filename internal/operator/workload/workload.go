// Package workload renders the existing runner/plugin contract. The operator
// provisions a dedicated environment, but never executes or retries a job.
package workload

import (
	"crypto/sha256"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	OwnerLabel     = "krunner.vdccc.github.io/owner-uid"
	JobManagerRole = "krunner-job-manager"
	componentLabel = "app.kubernetes.io/component"
)

type Names struct{ Runner, Jobs, Builder string }

// NamesFor avoids reuse of an old namespace (and its jobs or cache) after
// deleting and recreating a runner. Keep room for suffixes on derived objects.
func NamesFor(namespace, name string, uid types.UID) Names {
	hash := sha256.Sum256([]byte(namespace + "/" + name + "/" + string(uid)))
	short := strings.ReplaceAll(name[:min(28, len(name))], ".", "-")
	base := fmt.Sprintf("kr-%s-%x", strings.TrimRight(short, "-"), hash[:8])
	return Names{Runner: base, Jobs: base + "-jobs", Builder: base + "-build"}
}

// Config contains validated inputs only. Tokens are projected, never rendered.
type Config struct {
	Names                                                  Names
	RunnerNamespace                                        string
	OwnerUID                                               types.UID
	ForgejoURL, RunnerUUID, TokenSecret, Label             string
	PluginImage, JobImage, JobPullSecret, RunnerPullSecret string
	CAConfigMap, BuildKitClientSecret, Revision            string
	JobEgress                                              []networkingv1.NetworkPolicyEgressRule
	BuildKitOn                                             bool
	Replicas                                               int32
}

func Labels(uid types.UID) map[string]string {
	return map[string]string{OwnerLabel: string(uid), "app.kubernetes.io/managed-by": "forgejo-krunner-operator"}
}

func (c Config) meta(ns, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: ns, Name: name, Labels: Labels(c.OwnerUID)}
}

func JobNamespace(c Config) *corev1.Namespace {
	ns := &corev1.Namespace{ObjectMeta: c.meta("", c.Names.Jobs)}
	ns.Labels["pod-security.kubernetes.io/enforce"] = "restricted"
	return ns
}

func account(meta metav1.ObjectMeta, pullSecret string) *corev1.ServiceAccount {
	sa := &corev1.ServiceAccount{ObjectMeta: meta, AutomountServiceAccountToken: new(false)}
	if pullSecret != "" {
		sa.ImagePullSecrets = []corev1.LocalObjectReference{{Name: pullSecret}}
	}
	return sa
}

// JobResources grants the plugin access last, after isolation and quota.
// The plugin already uses these exact limits and the fixed krunner-job SA.
func JobResources(c Config) []client.Object {
	ns := c.Names.Jobs
	quota := &corev1.ResourceQuota{ObjectMeta: c.meta(ns, "single-job"), Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{
		"count/pods":                          resource.MustParse("1"),
		corev1.ResourceLimitsCPU:              resource.MustParse("1"),
		corev1.ResourceLimitsMemory:           resource.MustParse("1Gi"),
		corev1.ResourceLimitsEphemeralStorage: resource.MustParse("2Gi"),
	}}}
	binding := &rbacv1.RoleBinding{ObjectMeta: c.meta(ns, "job-manager"),
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: JobManagerRole},
		Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: c.RunnerNamespace, Name: c.Names.Runner}},
	}
	return []client.Object{jobPolicy(c), quota, account(c.meta(ns, "krunner-job"), c.JobPullSecret), binding}
}

func jobPolicy(c Config) *networkingv1.NetworkPolicy {
	// Both selectors belong to one peer (AND). A separate peer would allow
	// traffic to arbitrary Pods in the namespace or matching Pods elsewhere.
	peer := func(ns string, labels map[string]string) networkingv1.NetworkPolicyPeer {
		return networkingv1.NetworkPolicyPeer{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: ns}},
			PodSelector:       &metav1.LabelSelector{MatchLabels: labels},
		}
	}
	egress := []networkingv1.NetworkPolicyEgressRule{{
		To: []networkingv1.NetworkPolicyPeer{peer("kube-system", map[string]string{"k8s-app": "kube-dns"})},
		Ports: []networkingv1.NetworkPolicyPort{
			{Protocol: new(corev1.ProtocolUDP), Port: new(intstr.FromInt32(53))},
			{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(53))},
		},
	}}
	// No implicit HTTPS internet access. Only the administrator provides these.
	for i := range c.JobEgress {
		egress = append(egress, *c.JobEgress[i].DeepCopy())
	}
	if c.BuildKitOn {
		egress = append(egress, networkingv1.NetworkPolicyEgressRule{
			To:    []networkingv1.NetworkPolicyPeer{peer(c.Names.Builder, map[string]string{OwnerLabel: string(c.OwnerUID), componentLabel: "buildkit"})},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(1234))}},
		})
	}
	return &networkingv1.NetworkPolicy{ObjectMeta: c.meta(c.Names.Jobs, "jobs"), Spec: networkingv1.NetworkPolicySpec{
		PodSelector: metav1.LabelSelector{}, PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}, Egress: egress,
	}}
}
