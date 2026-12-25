package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func (c *Controller) reconcileRunnerPools(ctx context.Context, pools []*RunnerPool, buildkitResults map[string]buildkitResult) (namespaceConflicts map[string]bool, err error) {
	slog.Debug("reconcile runner pools started", "count", len(pools))
	namespaceConflicts = make(map[string]bool)
	sorted := append([]*RunnerPool(nil), pools...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	var errs []error
	for _, pool := range sorted {
		conflict, poolErr := c.poolReconcile(ctx, pool, buildkitResults)
		if conflict {
			namespaceConflicts[pool.Name] = true
		}
		if poolErr != nil {
			slog.Error("runnerpool reconcile failed", "pool", pool.Name, "error", poolErr)
			errs = append(errs, fmt.Errorf("RunnerPool %s: %w", pool.Name, poolErr))
		}
	}
	joined := errors.Join(errs...)
	slog.Debug("reconcile runner pools finished", "error", joined)
	return namespaceConflicts, joined
}

func (c *Controller) poolReconcile(ctx context.Context, pool *RunnerPool, buildkitResults map[string]buildkitResult) (bool, error) {
	poolName := pool.Name
	poolNs := jobNamespace(poolName)
	slog.Debug("reconciling runnerpool resources", "pool", poolName, "namespace", poolNs, "buildkitPool", pool.Spec.BuildKitPool)

	conflict, err := c.poolEnsureNamespace(ctx, pool)
	if conflict || err != nil {
		if err != nil {
			slog.Error("ensure job namespace failed", "pool", poolName, "namespace", poolNs, "error", err)
		}
		return conflict, err
	}

	var errs []error
	if err := c.poolEnsureJobServiceAccount(ctx, poolName, poolNs); err != nil {
		errs = append(errs, err)
	}
	if err := c.poolEnsureJobQuota(ctx, pool, poolNs); err != nil {
		errs = append(errs, err)
	}
	if err := c.poolEnsureJobNetworkPolicy(ctx, pool, poolNs); err != nil {
		errs = append(errs, err)
	}
	if err := c.poolEnsureRunnerServiceAccount(ctx, poolName); err != nil {
		errs = append(errs, err)
	}
	if err := c.poolEnsureRunnerRBAC(ctx, poolName, poolNs); err != nil {
		errs = append(errs, err)
	}
	if err := c.poolEnsureBuilderBinding(ctx, pool, poolNs, buildkitResults); err != nil {
		errs = append(errs, err)
	}
	joined := errors.Join(errs...)
	slog.Debug("reconciled runnerpool resources", "pool", poolName, "error", joined)
	return false, joined
}

func (c *Controller) poolEnsureNamespace(ctx context.Context, pool *RunnerPool) (bool, error) {
	name := jobNamespace(pool.Name)
	desired := map[string]string{
		OwnerLabel:                           OwnerValue,
		PoolLabel:                            pool.Name,
		"pod-security.kubernetes.io/enforce": "restricted",
	}
	if pool.Spec.BuildKitPool != "" {
		desired[BuildKitPoolLabel] = pool.Spec.BuildKitPool
	}

	ns, err := c.client.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.client.CoreV1().Namespaces().Create(ctx, &v1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: desired},
		}, metav1.CreateOptions{})
		if err == nil {
			slog.Info("created job namespace", "namespace", name, "pool", pool.Name)
		}
		return false, err
	}
	if err != nil {
		return false, err
	}
	if ns.Labels[OwnerLabel] != OwnerValue {
		slog.Warn("job namespace is not managed by controller", "namespace", name, "pool", pool.Name)
		return true, nil
	}

	merged := poolMergeLabels(ns.Labels, desired)
	if pool.Spec.BuildKitPool == "" {
		delete(merged, BuildKitPoolLabel)
	}
	if !equality.Semantic.DeepEqual(merged, ns.Labels) {
		ns.Labels = merged
		if _, err := c.client.CoreV1().Namespaces().Update(ctx, ns, metav1.UpdateOptions{}); err != nil {
			return false, err
		}
		slog.Info("updated job namespace", "namespace", name, "pool", pool.Name)
	} else {
		slog.Debug("job namespace unchanged", "namespace", name, "pool", pool.Name)
	}
	return false, nil
}

func (c *Controller) poolEnsureJobServiceAccount(ctx context.Context, poolName, poolNs string) error {
	desired := &v1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      JobServiceAccount,
			Namespace: poolNs,
			Labels:    poolResourceLabels(poolName),
		},
		ImagePullSecrets: poolImagePullSecrets(c.config.ImagePullSecrets),
	}
	automount := false
	desired.AutomountServiceAccountToken = &automount

	existing, err := c.client.CoreV1().ServiceAccounts(poolNs).Get(ctx, JobServiceAccount, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.client.CoreV1().ServiceAccounts(poolNs).Create(ctx, desired, metav1.CreateOptions{})
		if err == nil {
			slog.Info("created job service account", "namespace", poolNs, "name", JobServiceAccount, "pool", poolName)
		}
		return err
	}
	if err != nil {
		return err
	}
	labels := poolMergeLabels(existing.Labels, desired.Labels)
	changed := !equality.Semantic.DeepEqual(labels, existing.Labels) ||
		existing.AutomountServiceAccountToken == nil || *existing.AutomountServiceAccountToken ||
		!equality.Semantic.DeepEqual(existing.ImagePullSecrets, desired.ImagePullSecrets)
	if !changed {
		slog.Debug("job service account unchanged", "namespace", poolNs, "name", JobServiceAccount, "pool", poolName)
		return nil
	}
	existing.Labels = labels
	existing.AutomountServiceAccountToken = &automount
	existing.ImagePullSecrets = desired.ImagePullSecrets
	_, err = c.client.CoreV1().ServiceAccounts(poolNs).Update(ctx, existing, metav1.UpdateOptions{})
	if err == nil {
		slog.Info("updated job service account", "namespace", poolNs, "name", JobServiceAccount, "pool", poolName)
	}
	return err
}

func (c *Controller) poolEnsureJobQuota(ctx context.Context, pool *RunnerPool, poolNs string) error {
	max := pool.Spec.MaxConcurrent
	desired := &v1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{
			Name:      JobQuotaName,
			Namespace: poolNs,
			Labels:    poolResourceLabels(pool.Name),
		},
		Spec: v1.ResourceQuotaSpec{
			Hard: v1.ResourceList{
				v1.ResourceName("count/pods"): resource.MustParse(strconv.FormatInt(int64(max), 10)),
				v1.ResourceCPU:                resource.MustParse(strconv.FormatInt(int64(max), 10)),
				v1.ResourceMemory:             resource.MustParse(fmt.Sprintf("%dGi", max)),
				v1.ResourceEphemeralStorage:   resource.MustParse(fmt.Sprintf("%dGi", 2*max)),
			},
		},
	}

	existing, err := c.client.CoreV1().ResourceQuotas(poolNs).Get(ctx, JobQuotaName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.client.CoreV1().ResourceQuotas(poolNs).Create(ctx, desired, metav1.CreateOptions{})
		if err == nil {
			slog.Info("created job resource quota", "namespace", poolNs, "name", JobQuotaName, "pool", pool.Name, "maxConcurrent", max)
		}
		return err
	}
	if err != nil {
		return err
	}
	labels := poolMergeLabels(existing.Labels, desired.Labels)
	changed := !equality.Semantic.DeepEqual(labels, existing.Labels) ||
		!equality.Semantic.DeepEqual(existing.Spec.Hard, desired.Spec.Hard)
	if !changed {
		slog.Debug("job resource quota unchanged", "namespace", poolNs, "name", JobQuotaName, "pool", pool.Name)
		return nil
	}
	existing.Labels = labels
	existing.Spec.Hard = desired.Spec.Hard
	_, err = c.client.CoreV1().ResourceQuotas(poolNs).Update(ctx, existing, metav1.UpdateOptions{})
	if err == nil {
		slog.Info("updated job resource quota", "namespace", poolNs, "name", JobQuotaName, "pool", pool.Name, "maxConcurrent", max)
	}
	return err
}

func (c *Controller) poolEnsureJobNetworkPolicy(ctx context.Context, pool *RunnerPool, poolNs string) error {
	desired := poolJobNetworkPolicy(pool.Name, c.config.ExtraEgress)
	desired.Namespace = poolNs

	existing, err := c.client.NetworkingV1().NetworkPolicies(poolNs).Get(ctx, JobNetworkPolicyName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.client.NetworkingV1().NetworkPolicies(poolNs).Create(ctx, desired, metav1.CreateOptions{})
		if err == nil {
			slog.Info("created job network policy", "namespace", poolNs, "name", JobNetworkPolicyName, "pool", pool.Name)
		}
		return err
	}
	if err != nil {
		return err
	}
	labels := poolMergeLabels(existing.Labels, desired.Labels)
	changed := !equality.Semantic.DeepEqual(labels, existing.Labels) ||
		!equality.Semantic.DeepEqual(existing.Spec, desired.Spec)
	if !changed {
		slog.Debug("job network policy unchanged", "namespace", poolNs, "name", JobNetworkPolicyName, "pool", pool.Name)
		return nil
	}
	existing.Labels = labels
	existing.Spec = desired.Spec
	_, err = c.client.NetworkingV1().NetworkPolicies(poolNs).Update(ctx, existing, metav1.UpdateOptions{})
	if err == nil {
		slog.Info("updated job network policy", "namespace", poolNs, "name", JobNetworkPolicyName, "pool", pool.Name)
	}
	return err
}

func poolJobNetworkPolicy(poolName string, extra []networkingv1.NetworkPolicyEgressRule) *networkingv1.NetworkPolicy {
	udp := v1.ProtocolUDP
	tcp := v1.ProtocolTCP
	port53 := intstr.FromInt32(53)
	port443 := intstr.FromInt32(443)

	egress := []networkingv1.NetworkPolicyEgressRule{
		{
			To: []networkingv1.NetworkPolicyPeer{{
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					"kubernetes.io/metadata.name": "kube-system",
				}},
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					"k8s-app": "kube-dns",
				}},
			}},
			Ports: []networkingv1.NetworkPolicyPort{
				{Port: &port53, Protocol: &udp},
				{Port: &port53, Protocol: &tcp},
			},
		},
		{
			To: []networkingv1.NetworkPolicyPeer{{
				IPBlock: &networkingv1.IPBlock{
					CIDR:   "0.0.0.0/0",
					Except: []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16"},
				},
			}},
			Ports: []networkingv1.NetworkPolicyPort{{Port: &port443, Protocol: &tcp}},
		},
	}
	for _, rule := range extra {
		egress = append(egress, *rule.DeepCopy())
	}

	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:   JobNetworkPolicyName,
			Labels: poolResourceLabels(poolName),
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Egress:      egress,
		},
	}
}

func (c *Controller) poolEnsureRunnerServiceAccount(ctx context.Context, poolName string) error {
	ns := c.config.Namespace
	name := runnerServiceAccount(poolName)
	desiredLabels := map[string]string{
		OwnerLabel: OwnerValue,
		PoolLabel:  poolName,
		RoleLabel:  RoleRunner,
	}
	desired := &v1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    desiredLabels,
		},
		ImagePullSecrets: poolImagePullSecrets(c.config.ImagePullSecrets),
	}

	existing, err := c.client.CoreV1().ServiceAccounts(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.client.CoreV1().ServiceAccounts(ns).Create(ctx, desired, metav1.CreateOptions{})
		if err == nil {
			slog.Info("created runner service account", "namespace", ns, "name", name, "pool", poolName)
		}
		return err
	}
	if err != nil {
		return err
	}
	labels := poolMergeLabels(existing.Labels, desiredLabels)
	changed := !equality.Semantic.DeepEqual(labels, existing.Labels) ||
		!equality.Semantic.DeepEqual(existing.ImagePullSecrets, desired.ImagePullSecrets)
	if !changed {
		slog.Debug("runner service account unchanged", "namespace", ns, "name", name, "pool", poolName)
		return nil
	}
	existing.Labels = labels
	existing.ImagePullSecrets = desired.ImagePullSecrets
	_, err = c.client.CoreV1().ServiceAccounts(ns).Update(ctx, existing, metav1.UpdateOptions{})
	if err == nil {
		slog.Info("updated runner service account", "namespace", ns, "name", name, "pool", poolName)
	}
	return err
}

func (c *Controller) poolEnsureRunnerRBAC(ctx context.Context, poolName, poolNs string) error {
	name := runnerServiceAccount(poolName)
	labels := poolResourceLabels(poolName)
	rules := []rbacv1.PolicyRule{
		{
			APIGroups: []string{""},
			Resources: []string{"pods"},
			Verbs:     []string{"create", "get", "list", "delete"},
		},
		{
			APIGroups: []string{""},
			Resources: []string{"pods/exec"},
			Verbs:     []string{"create"},
		},
	}
	roleRef := rbacv1.RoleRef{
		APIGroup: rbacv1.GroupName,
		Kind:     "Role",
		Name:     name,
	}
	subjects := []rbacv1.Subject{{
		Kind:      rbacv1.ServiceAccountKind,
		Name:      name,
		Namespace: c.config.Namespace,
	}}

	var errs []error
	if err := poolEnsureRole(ctx, c, poolNs, name, labels, rules); err != nil {
		errs = append(errs, err)
	}
	if err := poolEnsureRoleBinding(ctx, c, poolNs, name, labels, roleRef, subjects); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (c *Controller) poolEnsureBuilderBinding(ctx context.Context, pool *RunnerPool, poolNs string, buildkitResults map[string]buildkitResult) error {
	if pool.Spec.BuildKitPool == "" {
		slog.Debug("runnerpool has no buildkit pool; removing builder binding", "pool", pool.Name, "namespace", poolNs)
		return c.poolRemoveBuilderBinding(ctx, poolNs)
	}

	br, ok := buildkitResults[pool.Spec.BuildKitPool]
	if !ok {
		slog.Debug("buildkit pool result missing; removing builder binding", "pool", pool.Name, "buildkitPool", pool.Spec.BuildKitPool)
		return c.poolRemoveBuilderBinding(ctx, poolNs)
	}
	if !br.Valid {
		slog.Debug("buildkit pool invalid; keeping builder binding unchanged", "pool", pool.Name, "buildkitPool", pool.Spec.BuildKitPool)
		return nil
	}
	slog.Debug("ensuring builder binding", "pool", pool.Name, "namespace", poolNs, "buildkitPool", pool.Spec.BuildKitPool, "shards", br.Shards)

	var errs []error
	if err := c.ensureClientCertSecret(ctx, pool.Name, poolNs); err != nil {
		errs = append(errs, err)
	}
	desiredNames := make(map[string]bool, br.Shards)
	for index := int32(0); index < br.Shards; index++ {
		policy := builderEgressPolicy(c.config.Namespace, poolNs, pool.Spec.BuildKitPool, index)
		desiredNames[policy.Name] = true
		if err := c.poolEnsureNetworkPolicy(ctx, policy); err != nil {
			errs = append(errs, err)
		}
	}
	if err := c.poolDeleteStaleBuilderPolicies(ctx, poolNs, desiredNames); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (c *Controller) poolRemoveBuilderBinding(ctx context.Context, poolNs string) error {
	var errs []error
	if err := c.client.CoreV1().Secrets(poolNs).Delete(ctx, BuildKitClientSecret, metav1.DeleteOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			slog.Error("delete buildkit client secret failed", "namespace", poolNs, "name", BuildKitClientSecret, "error", err)
			errs = append(errs, err)
		} else {
			slog.Debug("buildkit client secret already absent", "namespace", poolNs, "name", BuildKitClientSecret)
		}
	} else {
		slog.Info("deleted buildkit client secret", "namespace", poolNs, "name", BuildKitClientSecret)
	}
	if err := c.poolDeleteStaleBuilderPolicies(ctx, poolNs, nil); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (c *Controller) poolEnsureNetworkPolicy(ctx context.Context, desired *networkingv1.NetworkPolicy) error {
	ns := desired.Namespace
	existing, err := c.client.NetworkingV1().NetworkPolicies(ns).Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.client.NetworkingV1().NetworkPolicies(ns).Create(ctx, desired, metav1.CreateOptions{})
		if err == nil {
			slog.Info("created network policy", "namespace", ns, "name", desired.Name)
		}
		return err
	}
	if err != nil {
		return err
	}
	labels := poolMergeLabels(existing.Labels, desired.Labels)
	changed := !equality.Semantic.DeepEqual(labels, existing.Labels) ||
		!equality.Semantic.DeepEqual(existing.Spec, desired.Spec)
	if !changed {
		slog.Debug("network policy unchanged", "namespace", ns, "name", desired.Name)
		return nil
	}
	existing.Labels = labels
	existing.Spec = desired.Spec
	_, err = c.client.NetworkingV1().NetworkPolicies(ns).Update(ctx, existing, metav1.UpdateOptions{})
	if err == nil {
		slog.Info("updated network policy", "namespace", ns, "name", desired.Name)
	}
	return err
}

func (c *Controller) poolDeleteStaleBuilderPolicies(ctx context.Context, poolNs string, desired map[string]bool) error {
	list, err := c.client.NetworkingV1().NetworkPolicies(poolNs).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s,%s=%s", OwnerLabel, OwnerValue, RoleLabel, RoleBuildKit),
	})
	if err != nil {
		return err
	}
	slog.Debug("checking stale builder policies", "namespace", poolNs, "found", len(list.Items), "desired", len(desired))
	var errs []error
	for i := range list.Items {
		np := &list.Items[i]
		if desired[np.Name] {
			slog.Debug("builder policy current; keeping", "namespace", poolNs, "name", np.Name)
			continue
		}
		if err := c.client.NetworkingV1().NetworkPolicies(poolNs).Delete(ctx, np.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			slog.Error("delete stale builder policy failed", "namespace", poolNs, "name", np.Name, "error", err)
			errs = append(errs, err)
		} else {
			slog.Info("deleted stale builder policy", "namespace", poolNs, "name", np.Name)
		}
	}
	return errors.Join(errs...)
}

func poolEnsureRole(ctx context.Context, c *Controller, ns, name string, labels map[string]string, rules []rbacv1.PolicyRule) error {
	desired := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Rules:      rules,
	}
	existing, err := c.client.RbacV1().Roles(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.client.RbacV1().Roles(ns).Create(ctx, desired, metav1.CreateOptions{})
		if err == nil {
			slog.Info("created role", "namespace", ns, "name", name)
		}
		return err
	}
	if err != nil {
		return err
	}
	merged := poolMergeLabels(existing.Labels, labels)
	changed := !equality.Semantic.DeepEqual(merged, existing.Labels) ||
		!equality.Semantic.DeepEqual(existing.Rules, rules)
	if !changed {
		slog.Debug("role unchanged", "namespace", ns, "name", name)
		return nil
	}
	existing.Labels = merged
	existing.Rules = rules
	_, err = c.client.RbacV1().Roles(ns).Update(ctx, existing, metav1.UpdateOptions{})
	if err == nil {
		slog.Info("updated role", "namespace", ns, "name", name)
	}
	return err
}

func poolEnsureRoleBinding(ctx context.Context, c *Controller, ns, name string, labels map[string]string, roleRef rbacv1.RoleRef, subjects []rbacv1.Subject) error {
	desired := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		RoleRef:    roleRef,
		Subjects:   subjects,
	}
	existing, err := c.client.RbacV1().RoleBindings(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.client.RbacV1().RoleBindings(ns).Create(ctx, desired, metav1.CreateOptions{})
		if err == nil {
			slog.Info("created role binding", "namespace", ns, "name", name)
		}
		return err
	}
	if err != nil {
		return err
	}
	merged := poolMergeLabels(existing.Labels, labels)
	changed := !equality.Semantic.DeepEqual(merged, existing.Labels) ||
		!equality.Semantic.DeepEqual(existing.RoleRef, roleRef) ||
		!equality.Semantic.DeepEqual(existing.Subjects, subjects)
	if !changed {
		slog.Debug("role binding unchanged", "namespace", ns, "name", name)
		return nil
	}
	existing.Labels = merged
	existing.RoleRef = roleRef
	existing.Subjects = subjects
	_, err = c.client.RbacV1().RoleBindings(ns).Update(ctx, existing, metav1.UpdateOptions{})
	if err == nil {
		slog.Info("updated role binding", "namespace", ns, "name", name)
	}
	return err
}

func (c *Controller) cleanupRemovedPools(ctx context.Context, pools []*RunnerPool) error {
	slog.Debug("cleanup removed pools started", "current", len(pools))
	current := make(map[string]bool, len(pools))
	for _, p := range pools {
		current[p.Name] = true
	}

	var errs []error
	namespaces, err := c.client.CoreV1().Namespaces().List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s,%s", OwnerLabel, OwnerValue, PoolLabel),
	})
	if err != nil {
		errs = append(errs, err)
	} else {
		for i := range namespaces.Items {
			ns := &namespaces.Items[i]
			poolName := ns.Labels[PoolLabel]
			if poolName == "" || current[poolName] {
				continue
			}
			if err := c.client.CoreV1().Namespaces().Delete(ctx, ns.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				slog.Error("delete removed pool namespace failed", "namespace", ns.Name, "pool", poolName, "error", err)
				errs = append(errs, err)
			} else {
				slog.Info("deleted removed pool namespace", "namespace", ns.Name, "pool", poolName)
			}
		}
	}

	serviceAccounts, err := c.client.CoreV1().ServiceAccounts(c.config.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s", OwnerLabel, OwnerValue),
	})
	if err != nil {
		errs = append(errs, err)
	} else {
		for i := range serviceAccounts.Items {
			sa := &serviceAccounts.Items[i]
			if !strings.HasPrefix(sa.Name, RunnerServiceAccountPrefix) {
				continue
			}
			poolName := strings.TrimPrefix(sa.Name, RunnerServiceAccountPrefix)
			if current[poolName] {
				slog.Debug("runner service account current; keeping", "serviceAccount", sa.Name, "pool", poolName)
				continue
			}
			if err := c.client.CoreV1().ServiceAccounts(c.config.Namespace).Delete(ctx, sa.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				slog.Error("delete removed pool service account failed", "serviceAccount", sa.Name, "pool", poolName, "error", err)
				errs = append(errs, err)
			} else {
				slog.Info("deleted removed pool service account", "serviceAccount", sa.Name, "pool", poolName)
			}
		}
	}
	joined := errors.Join(errs...)
	slog.Debug("cleanup removed pools finished", "error", joined)
	return joined
}

func poolResourceLabels(poolName string) map[string]string {
	return map[string]string{
		OwnerLabel: OwnerValue,
		PoolLabel:  poolName,
	}
}

func poolMergeLabels(existing, desired map[string]string) map[string]string {
	merged := make(map[string]string, len(existing)+len(desired))
	for k, v := range existing {
		merged[k] = v
	}
	for k, v := range desired {
		merged[k] = v
	}
	return merged
}

func poolImagePullSecrets(names []string) []v1.LocalObjectReference {
	if len(names) == 0 {
		return nil
	}
	out := make([]v1.LocalObjectReference, 0, len(names))
	for _, name := range names {
		out = append(out, v1.LocalObjectReference{Name: name})
	}
	return out
}
