package pools

import (
	"context"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// Retire requires a drained pool. Keep the namespace and all external objects;
// remove the dynamic manager binding only after its last privileged operation.
func (m *Manager) Retire(ctx context.Context, p *poolapi.RunnerPool) error {
	if m.Mode != Dynamic {
		ns, err := m.Authorize(ctx, p)
		if err != nil {
			return err
		}
		return m.retireRuntime(ctx, p, ns)
	}
	ns, err := m.namespace(p)
	if err != nil {
		return err
	}
	if err := m.Identity.Check(ctx, m.Client); err != nil {
		return err
	}
	if p.Status.JobNamespaceUID == "" {
		// Bootstrap has not passed the persistence barrier.
		return nil
	}
	if _, err := m.dynamicNamespace(ctx, p, ns, false); err != nil {
		return err
	}
	return m.retireDynamic(ctx, p, ns)
}

func (m *Manager) retireDynamic(ctx context.Context, p *poolapi.RunnerPool, ns string) error {
	manager, err := m.liveBinding(ctx, m.binding(p, ns, "manager"))
	if err != nil {
		return err
	}
	plugin, err := m.liveBinding(ctx, m.binding(p, ns, "plugin"))
	if err != nil {
		return err
	}
	if manager == nil {
		if plugin != nil {
			return core.ErrForbidden
		}
		return m.confirmNoRunner(ctx, p)
	}
	if err := m.retireGrant(ctx, p, ns); err != nil {
		return err
	}
	bindings := m.Client.RbacV1().RoleBindings(ns)
	if plugin != nil {
		if err := m.remove(ctx, plugin, m.binding(p, ns, "plugin").ObjectMeta, bindings.Delete); err != nil {
			return err
		}
	}
	return m.remove(ctx, manager, m.binding(p, ns, "manager").ObjectMeta, bindings.Delete)
}

func (m *Manager) liveBinding(ctx context.Context, desired *rbacv1.RoleBinding) (*rbacv1.RoleBinding, error) {
	bindings := m.Client.RbacV1().RoleBindings(desired.Namespace)
	live, err := bindings.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if live.RoleRef != desired.RoleRef || !slices.Equal(live.Subjects, desired.Subjects) {
		return nil, core.ErrConflict
	}
	return live, m.checkCurrent(live, desired.ObjectMeta)
}

func (m *Manager) confirmNoRunner(ctx context.Context, p *poolapi.RunnerPool) error {
	accounts := m.Client.CoreV1().ServiceAccounts(m.Identity.Namespace)
	_, err := accounts.Get(ctx, kube.RunnerServiceAccount(p.Name), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return core.ErrForbidden
}

func (m *Manager) retireGrant(ctx context.Context, p *poolapi.RunnerPool, ns string) error {
	client := m.Client.CoreV1().ConfigMaps(ns)
	desired := m.grant(p, ns)
	grant, err := client.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// Interrupted before grant creation or after its confirmed removal.
		return m.confirmNoRunner(ctx, p)
	}
	if err != nil {
		return err
	}
	if grant.Data["pool"] != p.Name || grant.Data["release"] != m.Identity.ReleaseHash() {
		return core.ErrConflict
	}
	if err := m.checkCurrent(grant, desired.ObjectMeta); err != nil {
		return err
	}
	if err := m.retireRuntime(ctx, p, ns); err != nil {
		return err
	}
	return m.remove(ctx, grant, desired.ObjectMeta, client.Delete)
}

func (m *Manager) retireRuntime(ctx context.Context, p *poolapi.RunnerPool, ns string) error {
	// A lost reservation or runner does not prove its jobs are gone. Check
	// under the live grant, before revoking any of their dependencies.
	opts := metav1.ListOptions{
		LabelSelector: labels.FormatLabels(m.Identity.Labels(kube.RoleJob, p.Name, string(p.UID))),
		Limit:         1,
	}
	jobs, err := m.Client.CoreV1().Pods(ns).List(ctx, opts)
	if err != nil {
		return err
	}
	if len(jobs.Items) != 0 || jobs.Continue != "" {
		return core.ErrPending
	}
	if err := m.removeClient(ctx, p, ns); err != nil {
		return err
	}
	if err := m.removeConfig(ctx, m.jobMeta(p, ns, m.Identity.Release+"-trust")); err != nil {
		return err
	}
	if err := m.removeEgress(ctx, p, ns, nil); err != nil {
		return err
	}
	if err := m.removeBaseline(ctx, p, ns); err != nil {
		return err
	}
	if err := m.removeAccount(ctx, m.jobMeta(p, ns, profile.JobServiceAccount)); err != nil {
		return err
	}
	return m.removeAccount(ctx, m.runnerAccount(p))
}

func (m *Manager) removeBaseline(ctx context.Context, p *poolapi.RunnerPool, ns string) error {
	policies := m.Client.NetworkingV1().NetworkPolicies(ns)
	policy, err := policies.Get(ctx, JobNetworkPolicyName, metav1.GetOptions{})
	if err == nil {
		err = m.remove(ctx, policy, m.jobMeta(p, ns, JobNetworkPolicyName), policies.Delete)
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	quotas := m.Client.CoreV1().ResourceQuotas(ns)
	quota, err := quotas.Get(ctx, JobQuotaName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return m.remove(ctx, quota, m.jobMeta(p, ns, JobQuotaName), quotas.Delete)
}

func (m *Manager) removeAccount(ctx context.Context, meta metav1.ObjectMeta) error {
	client := m.Client.CoreV1().ServiceAccounts(meta.Namespace)
	account, err := client.Get(ctx, meta.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return m.remove(ctx, account, meta, client.Delete)
}

func (m *Manager) removeConfig(ctx context.Context, meta metav1.ObjectMeta) error {
	client := m.Client.CoreV1().ConfigMaps(meta.Namespace)
	config, err := client.Get(ctx, meta.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return m.remove(ctx, config, meta, client.Delete)
}

// Never revoke the manager's access while Kubernetes is still finalizing a
// subordinate object. All supported types here are non-graceful resources.
func (m *Manager) remove(ctx context.Context, obj metav1.Object, meta metav1.ObjectMeta,
	remove func(context.Context, string, metav1.DeleteOptions) error,
) error {
	if obj.GetDeletionTimestamp() != nil {
		return core.ErrPending
	}
	err := kube.DeleteOwned(ctx, m.Identity, obj, meta.Namespace, meta.Name, obj.GetUID(), meta.Labels, remove)
	if err != nil {
		return err
	}
	if len(obj.GetFinalizers()) != 0 {
		return core.ErrPending
	}
	return nil
}
