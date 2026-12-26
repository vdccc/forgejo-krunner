package charttest

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	v1 "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
)

func checkRBAC(t *testing.T, m manifests, s scenario) {
	if s.name == "external-rbac" {
		return // Any RBAC, SA or job namespace would remain in the inventory.
	}
	for _, name := range []string{s.account, maintainer} {
		sa := take[v1.ServiceAccount](t, m, "ServiceAccount", ns, name)
		if sa.AutomountServiceAccountToken == nil || *sa.AutomountServiceAccountToken {
			t.Errorf("%s must disable automount", name)
		}
	}
	checkRole(t, m, ns, controller, s.account, controllerRules())
	checkRole(t, m, ns, maintainer, maintainer, maintenanceRules())
	prefix := "krunner-" + id.ReleaseHash()
	manager, plugin := prefix+"-manager", prefix+"-plugin"
	if s.mode == "dynamic" {
		checkRole(t, m, "", manager, "", pools.ManagerRules(id))
		checkRole(t, m, "", plugin, "", pools.PluginRules())
		checkRole(t, m, "", prefix+"-bootstrap", s.account, []rbac.PolicyRule{
			rule("", "namespaces", "get create"),
			rule(rbac.GroupName, "rolebindings", "create"),
			rule(rbac.GroupName, "rolebindings", "get delete", manager, plugin),
			rule(rbac.GroupName, "clusterroles", "get bind", manager, plugin),
		})
		return
	}
	for pool, jobs := range s.grants {
		if s.name != "private" && s.name != "external" {
			n := take[v1.Namespace](t, m, "Namespace", "", jobs)
			if n.Labels["pod-security.kubernetes.io/enforce"] != "restricted" {
				t.Errorf("job namespace %s lacks restricted PSA", jobs)
			}
		}
		grant := take[v1.ConfigMap](t, m, "ConfigMap", jobs, "fleet-grant")
		if !maps.Equal(grant.Data, map[string]string{"release": id.ReleaseHash(), "pool": pool}) {
			t.Errorf("incorrect grant in %s: %v", jobs, grant.Data)
		}
		checkRole(t, m, jobs, manager, s.account, pools.ManagerRules(id))
		checkRole(t, m, jobs, plugin, "krunner-runner-"+pool, pools.PluginRules())
	}
}

func rule(group, resources, verbs string, names ...string) rbac.PolicyRule {
	return rbac.PolicyRule{
		APIGroups: []string{group}, Resources: strings.Fields(resources),
		Verbs: strings.Fields(verbs), ResourceNames: names,
	}
}

func controllerRules() []rbac.PolicyRule {
	const manage = "get list watch create update patch delete"
	return []rbac.PolicyRule{
		rule(poolapi.Group, "runnerpools buildkitpools", "get list watch patch"),
		rule(poolapi.Group, "runnerpools/status buildkitpools/status", "get update patch"),
		rule("", "pods", "get list watch create delete"),
		rule("", "secrets services persistentvolumeclaims configmaps", manage),
		rule("apps", "deployments", manage),
		rule("networking.k8s.io", "networkpolicies", manage),
		rule("", "serviceaccounts", "get create update delete"),
		rule("", "events", "create patch"),
	}
}

func maintenanceRules() []rbac.PolicyRule {
	return []rbac.PolicyRule{
		rule(poolapi.Group, "runnerpools buildkitpools", "get list watch delete"),
		rule("", "configmaps", "get", "fleet-identity", "fleet-grants", maintainer),
		rule("", "configmaps", "patch update", maintainer),
		rule("", "pods secrets", "list"),
		rule("apps", "deployments", "list"),
	}
}

func checkRole(t *testing.T, m manifests, namespace, name, account string, want []rbac.PolicyRule) {
	t.Helper()
	kind := "Role"
	if namespace == "" {
		kind = "ClusterRole"
	}
	// Both scopes use the same fields. Decode as ClusterRole to catch aggregation too.
	role := take[rbac.ClusterRole](t, m, kind, namespace, name)
	if role.AggregationRule != nil || !maps.Equal(permissions(t, role.Rules), permissions(t, want)) {
		t.Errorf("unexpected rules for %s/%s: %+v", namespace, name, role.Rules)
	}
	if account == "" {
		return
	}
	binding := take[rbac.RoleBinding](t, m, kind+"Binding", namespace, name)
	ref := rbac.RoleRef{APIGroup: rbac.GroupName, Kind: kind, Name: name}
	subject := rbac.Subject{Kind: "ServiceAccount", Namespace: ns, Name: account}
	if binding.RoleRef != ref || !slices.Equal(binding.Subjects, []rbac.Subject{subject}) {
		t.Errorf("unexpected binding for %s/%s: %+v %+v", namespace, name, binding.RoleRef, binding.Subjects)
	}
}

type permission struct{ group, resource, name, verb string }

func permissions(t *testing.T, rules []rbac.PolicyRule) map[permission]bool {
	t.Helper()
	out := map[permission]bool{}
	for _, r := range rules {
		if len(r.APIGroups) != 1 || len(r.NonResourceURLs) > 0 || slices.Contains(r.ResourceNames, "") {
			t.Fatalf("unexpected permission: %+v", r)
		}
		names := r.ResourceNames
		if len(names) == 0 {
			names = []string{""}
		}
		for _, resource := range r.Resources {
			addVerbs(out, r.APIGroups[0], resource, names, r.Verbs)
		}
	}
	return out
}

func addVerbs(out map[permission]bool, group, resource string, names, verbs []string) {
	for _, name := range names {
		for _, verb := range verbs {
			out[permission{group, resource, name, verb}] = true
		}
	}
}
