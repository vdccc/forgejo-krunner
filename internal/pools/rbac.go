package pools

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func roleName(id kube.Identity, purpose string) string {
	return "krunner-" + id.ReleaseHash() + "-" + purpose
}

// ManagerRules describes the exact runtime job manager grant in either mode.
func ManagerRules(id kube.Identity) []rbacv1.PolicyRule {
	read := []string{"get"}
	manage := []string{"get", "create", "update", "delete"}
	roles := []string{roleName(id, "manager"), roleName(id, "plugin")}
	return []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get", "list", "watch", "delete"}},
		{APIGroups: []string{""}, Resources: []string{"serviceaccounts", "resourcequotas", "configmaps"}, Verbs: manage},
		{APIGroups: []string{"networking.k8s.io"}, Resources: []string{"networkpolicies"}, Verbs: append(manage, "list")},
		{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"create"}},
		{
			APIGroups: []string{""}, Resources: []string{"secrets"},
			ResourceNames: []string{profile.BuildKitClientSecret}, Verbs: []string{"get", "update", "delete"},
		},
		{
			APIGroups: []string{rbacv1.GroupName}, Resources: []string{"roles", "rolebindings"},
			ResourceNames: roles, Verbs: read,
		},
	}
}

// PluginRules deliberately excludes listing sibling jobs and reading Secrets.
func PluginRules() []rbacv1.PolicyRule {
	return []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"create", "get", "delete"}},
		{APIGroups: []string{""}, Resources: []string{"pods/exec"}, Verbs: []string{"create"}},
	}
}

// Kubernetes permits splitting or coalescing PolicyRules. Compare permissions,
// including resourceNames restrictions, without depending on list ordering.
type permission struct {
	group, resource, name, verb string
}

func permissions(rules []rbacv1.PolicyRule) map[permission]bool {
	out := make(map[permission]bool)
	for _, rule := range rules {
		if len(rule.NonResourceURLs) != 0 || len(rule.APIGroups) != 1 || slices.Contains(rule.ResourceNames, "") {
			return nil
		}
		names := rule.ResourceNames
		if len(names) == 0 {
			names = []string{""}
		}
		for _, resource := range rule.Resources {
			addPermissions(out, rule.APIGroups[0], resource, names, rule.Verbs)
		}
	}
	return out
}

func addPermissions(out map[permission]bool, group, resource string, names, verbs []string) {
	for _, name := range names {
		for _, verb := range verbs {
			out[permission{group, resource, name, verb}] = true
		}
	}
}

func (m *Manager) binding(p *poolapi.RunnerPool, ns, purpose string) *rbacv1.RoleBinding {
	name := roleName(m.Identity, purpose)
	kind := "Role"
	if m.Mode == Dynamic {
		kind = "ClusterRole"
	}
	sa := m.ControllerServiceAccount
	if sa == "" {
		sa = m.Identity.Release + "-controller"
	}
	if purpose == "plugin" {
		sa = kube.RunnerServiceAccount(p.Name)
	}
	return &rbacv1.RoleBinding{
		ObjectMeta: m.jobMeta(p, ns, name),
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: kind, Name: name},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: m.Identity.Namespace, Name: sa}},
	}
}

func (m *Manager) authorize(ctx context.Context, p *poolapi.RunnerPool, ns string, create bool) error {
	grant := m.grant(p, ns)
	if !create {
		if err := m.checkGrant(ctx, grant, false); err != nil {
			return err
		}
	}
	manager, plugin := m.binding(p, ns, "manager"), m.binding(p, ns, "plugin")
	if err := m.checkRole(ctx, manager, ManagerRules(m.Identity)); err != nil {
		return err
	}
	if err := m.checkRole(ctx, plugin, PluginRules()); err != nil {
		return err
	}
	for _, binding := range []*rbacv1.RoleBinding{manager, plugin} {
		if err := m.checkBinding(ctx, binding, create); err != nil {
			return err
		}
	}
	if create {
		// The manager must have a binding before it can read or create a grant.
		return m.checkGrant(ctx, grant, true)
	}
	return nil
}

func (m *Manager) checkRole(ctx context.Context, binding *rbacv1.RoleBinding, expected []rbacv1.PolicyRule) error {
	rbac := m.Client.RbacV1()
	var rules []rbacv1.PolicyRule
	if m.Mode == Dynamic {
		role, err := rbac.ClusterRoles().Get(ctx, binding.Name, metav1.GetOptions{})
		if err != nil {
			return grantError(err)
		}
		if role.DeletionTimestamp != nil || role.AggregationRule != nil {
			return core.ErrForbidden
		}
		rules = role.Rules
	} else {
		role, err := rbac.Roles(binding.Namespace).Get(ctx, binding.Name, metav1.GetOptions{})
		if err != nil {
			return grantError(err)
		}
		if role.DeletionTimestamp != nil {
			return core.ErrForbidden
		}
		rules = role.Rules
	}
	if !maps.Equal(permissions(rules), permissions(expected)) {
		return fmt.Errorf("unexpected rules for %s: %w", binding.Name, core.ErrForbidden)
	}
	return nil
}

func grantError(err error) error {
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("incomplete namespace RBAC: %w", core.ErrForbidden)
	}
	return err
}

func (m *Manager) checkBinding(ctx context.Context, desired *rbacv1.RoleBinding, create bool) error {
	client := m.Client.RbacV1().RoleBindings(desired.Namespace)
	binding, err := client.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) && create {
		binding, err = client.Create(ctx, desired, metav1.CreateOptions{})
	}
	if err != nil {
		return grantError(err)
	}
	if binding.DeletionTimestamp != nil || binding.RoleRef != desired.RoleRef ||
		!slices.Equal(binding.Subjects, desired.Subjects) {
		return fmt.Errorf("incorrect binding for %s: %w", desired.Name, core.ErrForbidden)
	}
	if m.Mode == Dynamic {
		return m.Identity.CheckObject(binding, desired.Namespace, desired.Name, binding.UID, desired.Labels)
	}
	return nil
}
