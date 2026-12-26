package pools

import (
	"strconv"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const JobNetworkPolicyName = "jobs"

func namedNamespace(name string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: map[string]string{v1.LabelMetadataName: name}}
}

func port(number int32, protocol v1.Protocol) networkingv1.NetworkPolicyPort {
	return networkingv1.NetworkPolicyPort{Port: new(intstr.FromInt32(number)), Protocol: &protocol}
}

func (m *Manager) jobPolicy(p *poolapi.RunnerPool, ns string) *networkingv1.NetworkPolicy {
	egress := make([]networkingv1.NetworkPolicyEgressRule, 2+len(m.ExtraEgress))
	egress[0] = networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: namedNamespace("kube-system"),
			PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}},
		}},
		Ports: []networkingv1.NetworkPolicyPort{port(53, v1.ProtocolUDP), port(53, v1.ProtocolTCP)},
	}
	egress[1] = networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{
			CIDR:   "0.0.0.0/0",
			Except: []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16"},
		}}},
		Ports: []networkingv1.NetworkPolicyPort{port(443, v1.ProtocolTCP)},
	}
	for i := range m.ExtraEgress {
		egress[i+2] = defaultProtocols(m.ExtraEgress[i])
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: m.jobMeta(p, ns, JobNetworkPolicyName),
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Egress:      egress,
		},
	}
}

// Match API defaulting without modifying the shared installation configuration.
func defaultProtocols(rule networkingv1.NetworkPolicyEgressRule) networkingv1.NetworkPolicyEgressRule {
	copied := false
	for i := range rule.Ports {
		if rule.Ports[i].Protocol != nil {
			continue
		}
		if !copied {
			rule.Ports = append([]networkingv1.NetworkPolicyPort(nil), rule.Ports...)
			copied = true
		}
		rule.Ports[i].Protocol = new(v1.ProtocolTCP)
	}
	return rule
}

func (m *Manager) egressMeta(p *poolapi.RunnerPool, ns string, b core.BuilderAssignment) metav1.ObjectMeta {
	meta := m.jobMeta(p, ns, "builder-"+kube.ShardID(b.Pool, b.Shard))
	meta.Labels[kube.BuildKitPoolLabel] = b.Pool
	meta.Labels[kube.ShardLabel] = strconv.FormatInt(int64(b.Shard), 10)
	return meta
}

func (m *Manager) builderEgressPolicy(p *poolapi.RunnerPool, ns string, b core.BuilderAssignment) *networkingv1.NetworkPolicy {
	meta := m.egressMeta(p, ns, b)
	job := m.Identity.Labels(kube.RoleJob, p.Name, string(p.UID))
	job[kube.BuilderLabel] = kube.ShardID(b.Pool, b.Shard)
	worker := m.Identity.Labels(kube.RoleBuildKit, b.Pool, "")
	worker[kube.ShardLabel] = meta.Labels[kube.ShardLabel]
	return &networkingv1.NetworkPolicy{
		ObjectMeta: meta,
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: job},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: namedNamespace(m.Identity.Namespace),
					PodSelector:       &metav1.LabelSelector{MatchLabels: worker},
				}},
				Ports: []networkingv1.NetworkPolicyPort{port(1234, v1.ProtocolTCP)},
			}},
		},
	}
}
