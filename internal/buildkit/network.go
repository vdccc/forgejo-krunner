package buildkit

import (
	"context"
	"maps"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func (s *shard) policyName() string {
	return "builder-" + kube.ShardID(s.pool.Name, s.index)
}

func (s *shard) ingress(bindings map[string]string) *networkingv1.NetworkPolicy {
	policy := &networkingv1.NetworkPolicy{
		ObjectMeta: s.metadata(s.policyName()),
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: s.labels},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		},
	}
	if len(bindings) == 0 {
		// A rule with an empty From would allow *all* sources.
		return policy
	}
	peers := make([]networkingv1.NetworkPolicyPeer, 0, len(bindings))
	for _, pool := range slices.Sorted(maps.Keys(bindings)) {
		job := s.Identity.Labels(kube.RoleJob, pool, "")
		job[kube.BuilderLabel] = kube.ShardID(s.pool.Name, s.index)
		peers = append(peers, networkingv1.NetworkPolicyPeer{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
				v1.LabelMetadataName: bindings[pool],
			}},
			PodSelector: &metav1.LabelSelector{MatchLabels: job},
		})
	}
	policy.Spec.Ingress = []networkingv1.NetworkPolicyIngressRule{{
		From: peers,
		Ports: []networkingv1.NetworkPolicyPort{{
			Port: new(intstr.FromInt32(1234)), Protocol: new(v1.ProtocolTCP),
		}},
	}}
	return policy
}

func (s *shard) ensureService(ctx context.Context, busy bool) error {
	services := s.Client.CoreV1().Services(s.Identity.Namespace)
	ports := []v1.ServicePort{{
		Name: "grpc", Port: 1234, Protocol: v1.ProtocolTCP, TargetPort: intstr.FromInt32(1234),
	}}
	svc := s.service
	if svc == nil {
		_, err := services.Create(ctx, &v1.Service{
			ObjectMeta: s.metadata(s.name),
			Spec: v1.ServiceSpec{Type: v1.ServiceTypeClusterIP, Selector: s.labels, Ports: ports},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return core.ErrConflict
		}
		return err
	}
	if err := s.Identity.CheckObject(svc, s.Identity.Namespace, s.name, svc.UID, s.labels); err != nil {
		return err
	}
	if svc.DeletionTimestamp != nil {
		return core.ErrPending
	}
	if svc.Spec.Type == v1.ServiceTypeClusterIP && maps.Equal(svc.Spec.Selector, s.labels) &&
		equality.Semantic.DeepEqual(svc.Spec.Ports, ports) {
		return nil
	}
	if busy {
		return core.ErrPending
	}
	next := svc.DeepCopy()
	next.Spec.Type, next.Spec.Selector, next.Spec.Ports = v1.ServiceTypeClusterIP, s.labels, ports
	_, err := services.Update(ctx, next, metav1.UpdateOptions{})
	s.service = nil // wait for observation of the repaired selector
	return err
}
