package pools

import (
	"context"
	"strconv"

	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
)

func (m *Manager) ensureBuilder(ctx context.Context, p *poolapi.RunnerPool, ns string,
	builder *poolapi.BuildKitPool, ca *certificates.Authority, active []core.Execution,
) error {
	keep := make(map[core.BuilderAssignment]bool)
	for _, execution := range active {
		if execution.Builder != nil {
			keep[*execution.Builder] = true
		}
	}
	if builder != nil {
		if ca == nil {
			return core.ErrUnavailable
		}
		if err := ca.EnsureClient(ctx, ns, p.Name, string(p.UID), len(keep) > 0); err != nil {
			return err
		}
		for index := range builder.Spec.Shards {
			keep[core.BuilderAssignment{Pool: builder.Name, Shard: index}] = true
		}
	}
	if len(keep) == 0 {
		if err := m.removeClient(ctx, p, ns); err != nil {
			return err
		}
	}
	for assignment := range keep {
		policy := m.builderEgressPolicy(p, ns, assignment)
		if err := kube.EnsurePolicy(ctx, m.Client, m.Identity, policy); err != nil {
			return err
		}
	}
	return m.removeEgress(ctx, p, ns, keep)
}

func (m *Manager) removeClient(ctx context.Context, p *poolapi.RunnerPool, ns string) error {
	secrets := m.Client.CoreV1().Secrets(ns)
	meta := m.jobMeta(p, ns, profile.BuildKitClientSecret)
	leaf, err := secrets.Get(ctx, meta.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return m.remove(ctx, leaf, meta, secrets.Delete)
}

func (m *Manager) removeEgress(ctx context.Context, p *poolapi.RunnerPool, ns string,
	keep map[core.BuilderAssignment]bool,
) error {
	policies := m.Client.NetworkingV1().NetworkPolicies(ns)
	owned := m.Identity.Labels(kube.RoleJob, p.Name, string(p.UID))
	selector := labels.Set(owned).String() + "," + kube.BuildKitPoolLabel
	list, err := policies.List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return err
	}
	for i := range list.Items {
		policy := &list.Items[i]
		pool := policy.Labels[kube.BuildKitPoolLabel]
		index, err := strconv.ParseInt(policy.Labels[kube.ShardLabel], 10, 32)
		if err != nil || index < 0 || index >= 16 || len(pool) > 40 || len(validation.IsDNS1123Label(pool)) != 0 {
			return core.ErrConflict
		}
		assignment := core.BuilderAssignment{Pool: pool, Shard: int32(index)}
		if keep[assignment] {
			continue
		}
		meta := m.egressMeta(p, ns, assignment)
		if err := m.remove(ctx, policy, meta, policies.Delete); err != nil {
			return err
		}
	}
	return nil
}
