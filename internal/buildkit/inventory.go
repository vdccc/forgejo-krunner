package buildkit

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

type observed struct {
	deployment *appsv1.Deployment
	service    *v1.Service
	claim      *v1.PersistentVolumeClaim
	pod        *v1.Pod
	podCount   int
	// Only retired indexes need a sweep for orphaned policies and leaves.
	policy *networkingv1.NetworkPolicy
	server *metav1.ObjectMeta
}

// Read Deployments before Pods: retirement first requires confirmed controller
// disappearance, then absence of any Pods, including terminating replicas.
func (m *Manager) inventory(ctx context.Context, p *poolapi.BuildKitPool, keep int32) (map[int32]*shard, error) {
	if p.UID == "" || p.Namespace != m.Identity.Namespace || p.Labels[kube.ReleaseLabel] != m.Identity.ReleaseHash() {
		return nil, core.ErrConflict
	}
	if err := m.Identity.Check(ctx, m.Client); err != nil {
		return nil, err
	}
	shards := make(map[int32]*shard, keep)
	lookup := func(obj metav1.Object) (*shard, error) {
		label := obj.GetLabels()[kube.ShardLabel]
		i, err := strconv.ParseInt(label, 10, 32)
		if err != nil || i < 0 || strconv.FormatInt(i, 10) != label || obj.GetUID() == "" {
			return nil, core.ErrConflict
		}
		index := int32(i)
		if shards[index] == nil {
			shards[index] = m.shard(p, index)
		}
		return shards[index], nil
	}
	base := m.Identity.Labels(kube.RoleBuildKit, p.Name, "")
	if err := m.claims(ctx, labels.FormatLabels(base), lookup); err != nil {
		return nil, fmt.Errorf("list caches: %w", err)
	}
	base[kube.PoolUIDLabel] = string(p.UID)
	opts := metav1.ListOptions{LabelSelector: labels.FormatLabels(base)}
	if err := m.workers(ctx, opts, lookup); err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	if keep > 0 {
		indexes := make([]string, keep)
		for i := range keep {
			indexes[i] = strconv.FormatInt(int64(i), 10)
		}
		opts.LabelSelector += "," + kube.ShardLabel + " notin (" + strings.Join(indexes, ",") + ")"
	}
	if err := m.leftovers(ctx, opts, lookup); err != nil {
		return nil, fmt.Errorf("list retired resources: %w", err)
	}
	return shards, nil
}

type shardLookup func(metav1.Object) (*shard, error)

func (m *Manager) claims(ctx context.Context, selector string, lookup shardLookup) error {
	claims := m.Client.CoreV1().PersistentVolumeClaims(m.Identity.Namespace)
	list, err := claims.List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return err
	}
	for i := range list.Items {
		claim := &list.Items[i]
		s, err := lookup(claim)
		if err != nil || claim.Name != s.name {
			return core.ErrConflict
		}
		s.claim = claim
	}
	return nil
}

func (m *Manager) workers(ctx context.Context, opts metav1.ListOptions, lookup shardLookup) error {
	ns := m.Identity.Namespace
	deployments, err := m.Client.AppsV1().Deployments(ns).List(ctx, opts)
	if err != nil {
		return err
	}
	for i := range deployments.Items {
		d := &deployments.Items[i]
		s, err := lookup(d)
		if err != nil || d.Name != s.name {
			return core.ErrConflict
		}
		s.deployment = d
	}

	pods, err := m.Client.CoreV1().Pods(ns).List(ctx, opts)
	if err != nil {
		return err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		s, err := lookup(pod)
		if err != nil {
			return err
		}
		s.pod, s.podCount = pod, s.podCount+1
	}

	services, err := m.Client.CoreV1().Services(ns).List(ctx, opts)
	if err != nil {
		return err
	}
	for i := range services.Items {
		svc := &services.Items[i]
		s, err := lookup(svc)
		if err != nil || svc.Name != s.name {
			return core.ErrConflict
		}
		s.service = svc
	}
	return nil
}

func (m *Manager) leftovers(ctx context.Context, opts metav1.ListOptions, lookup shardLookup) error {
	ns := m.Identity.Namespace
	policies, err := m.Client.NetworkingV1().NetworkPolicies(ns).List(ctx, opts)
	if err != nil {
		return err
	}
	for i := range policies.Items {
		policy := &policies.Items[i]
		s, err := lookup(policy)
		if err != nil || policy.Name != s.policyName() {
			return core.ErrConflict
		}
		s.policy = policy
	}

	secrets, err := m.Client.CoreV1().Secrets(ns).List(ctx, opts)
	if err != nil {
		return err
	}
	for i := range secrets.Items {
		meta := &secrets.Items[i].ObjectMeta
		s, err := lookup(meta)
		if err != nil || meta.Name != s.name+"-server" {
			return core.ErrConflict
		}
		s.server = meta
	}
	return nil
}
