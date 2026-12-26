package charttest

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/kube"
	apps "k8s.io/api/apps/v1"
	batch "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

type configuration struct{ egress, runner, desired string }

func checkConfiguration(t *testing.T, m manifests, s scenario) configuration {
	anchor := take[v1.ConfigMap](t, m, "ConfigMap", ns, "fleet-identity")
	if anchor.Immutable == nil || !*anchor.Immutable || len(anchor.Data)+len(anchor.BinaryData) != 0 {
		t.Error("installation anchor must be immutable and empty")
	}
	if control := take[v1.ConfigMap](t, m, "ConfigMap", ns, maintainer); control.Data != nil {
		t.Error("Helm must not overwrite the maintenance handshake")
	}
	grants := take[v1.ConfigMap](t, m, "ConfigMap", ns, "fleet-grants").Data
	managed := s.managed()
	desired := map[string]any{
		"runnerPools": managed["runnerPools"], "buildkitPools": managed["buildkitPools"],
		"mode": s.mode, "grants": s.grants, "forgejoURL": forgeURL, "scope": scope,
	}
	checkJSON(t, grants["grants.json"], s.grants)
	checkJSON(t, grants["managed.json"], managed)
	checkJSON(t, grants["desired.json"], desired)
	egress := take[v1.ConfigMap](t, m, "ConfigMap", ns, "fleet-extra-egress").Data["egress.json"]
	rules := []any{}
	if s.name == "private" {
		rules = append(rules, map[string]any{"ports": []any{map[string]any{"port": 8443, "protocol": "TCP"}}})
	}
	checkJSON(t, egress, rules)
	runner := take[v1.ConfigMap](t, m, "ConfigMap", ns, "fleet-runner-config").Data["config.yml"]
	var cfg struct {
		Cache     struct{ Enabled *bool }
		Container struct{ Workdir string `json:"workdir_parent"` }
		Plugins   struct{ K8s struct{ Address string } }
	}
	if err := yaml.Unmarshal([]byte(runner), &cfg); err != nil || cfg.Cache.Enabled == nil || *cfg.Cache.Enabled ||
		cfg.Container.Workdir != "shared/workdir" || cfg.Plugins.K8s.Address != "unix:///run/krunner/backend.sock" {
		t.Errorf("unexpected Runner configuration: %v", err)
	}
	return configuration{egress, runner, grants["desired.json"]}
}

func checkJSON(t *testing.T, data string, want any) {
	t.Helper()
	var got any
	if err := json.Unmarshal([]byte(data), &got); err != nil {
		t.Fatal(err)
	}
	a, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(want)
	if err != nil || string(a) != string(b) {
		t.Errorf("configuration mismatch: got %s, want %s (%v)", a, b, err)
	}
}

func checkWorkloads(t *testing.T, m manifests, s scenario, refs images, cfg configuration) {
	d := take[apps.Deployment](t, m, "Deployment", ns, controller)
	checkDeployment(t, d, s, cfg)
	checkPod(t, &d.Spec.Template.Spec, s, refs, "controller")
	for name, events := range map[string]string{"upgrade": "pre-upgrade,pre-rollback", "delete": "pre-delete"} {
		job := take[batch.Job](t, m, "Job", ns, "fleet-"+name)
		if job.Annotations["helm.sh/hook"] != events ||
			job.Annotations["helm.sh/hook-delete-policy"] != "before-hook-creation,hook-succeeded" ||
			job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 ||
			job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 630 ||
			job.Spec.TTLSecondsAfterFinished == nil || *job.Spec.TTLSecondsAfterFinished <= 0 {
			t.Errorf("missing blocking hook safeguards for %s", name)
		}
		if job.Spec.Template.Annotations["krunner.forgejo.org/desired"] != cfg.desired {
			t.Errorf("%s hook desired configuration differs from installed configuration", name)
		}
		checkPod(t, &job.Spec.Template.Spec, s, refs, "pre-"+name)
	}
	pod := take[v1.Pod](t, m, "Pod", ns, "fleet-test")
	if pod.Annotations["helm.sh/hook"] != "test" || pod.Annotations["helm.sh/hook-delete-policy"] != "before-hook-creation" ||
		pod.Annotations["krunner.forgejo.org/desired"] != cfg.desired ||
		pod.Spec.ActiveDeadlineSeconds == nil || *pod.Spec.ActiveDeadlineSeconds != 630 {
		t.Error("test must be a bounded hook with logs available after completion")
	}
	checkPod(t, &pod.Spec, s, refs, "test")
}

func checkDeployment(t *testing.T, d *apps.Deployment, s scenario, cfg configuration) {
	replicas := int32(1)
	if s.name == "suspended" {
		replicas = 0
	}
	if d.Spec.Replicas == nil || *d.Spec.Replicas != replicas || d.Spec.Strategy.Type != apps.RecreateDeploymentStrategyType {
		t.Errorf("controller must use Recreate with %d replicas", replicas)
	}
	selector := d.Spec.Selector
	if selector == nil || selector.MatchLabels[kube.ReleaseLabel] != id.ReleaseHash() || len(selector.MatchExpressions) != 0 {
		t.Fatal("missing release-scoped controller selector")
	}
	for k, v := range selector.MatchLabels {
		if d.Spec.Template.Labels[k] != v || k == "helm.sh/chart" || k == "app.kubernetes.io/version" {
			t.Errorf("unstable or unmatched selector %s=%s", k, v)
		}
	}
	for key, data := range map[string]string{"extra-egress": cfg.egress, "runner-config": cfg.runner, "grants": cfg.desired} {
		if d.Spec.Template.Annotations["checksum/"+key] != fmt.Sprintf("%x", sha256.Sum256([]byte(data))) {
			t.Errorf("incorrect rollout checksum for %s", key)
		}
	}
}

func checkPod(t *testing.T, pod *v1.PodSpec, s scenario, refs images, op string) {
	t.Helper()
	account := maintainer
	if op == "controller" {
		account = s.account
	} else if pod.RestartPolicy != v1.RestartPolicyNever {
		t.Errorf("%s must not restart", op)
	}
	if len(pod.Containers) != 1 || len(pod.InitContainers) != 0 || pod.ServiceAccountName != account ||
		pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Fatalf("unexpected %s workload or service account", op)
	}
	var pulls []v1.LocalObjectReference
	if s.name == "private" {
		pulls = []v1.LocalObjectReference{{Name: "pull-one"}, {Name: "pull-two"}}
	}
	c := &pod.Containers[0]
	if !slices.Equal(pod.ImagePullSecrets, pulls) || c.Image != refs.Plugin ||
		!slices.Equal(c.Command, []string{"/usr/local/bin/forgejo-krunner-controller"}) {
		t.Errorf("unexpected %s image, command or pull references", op)
	}
	checkSecurity(t, pod, c, op)
	checkVolumes(t, pod, c, op, s.name == "private")
	checkArgs(t, c.Args, op, s, refs)
	if op == "controller" {
		checkProbe(t, c.StartupProbe, "/livez")
		checkProbe(t, c.LivenessProbe, "/livez")
		checkProbe(t, c.ReadinessProbe, "/readyz")
	}
}

func checkProbe(t *testing.T, probe *v1.Probe, path string) {
	t.Helper()
	if probe == nil || probe.HTTPGet == nil || probe.HTTPGet.Path != path || probe.HTTPGet.Port.IntVal != 8080 {
		t.Errorf("missing HTTP probe on :8080%s", path)
	}
}

func checkSecurity(t *testing.T, pod *v1.PodSpec, c *v1.Container, op string) {
	p, sc := pod.SecurityContext, c.SecurityContext
	if p == nil || p.RunAsNonRoot == nil || !*p.RunAsNonRoot || p.SeccompProfile == nil ||
		p.SeccompProfile.Type != v1.SeccompProfileTypeRuntimeDefault || sc == nil ||
		sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation || sc.Capabilities == nil ||
		!slices.Contains(sc.Capabilities.Drop, "ALL") || len(sc.Capabilities.Add) != 0 {
		t.Errorf("%s missing restricted security context", op)
	}
	if len(c.EnvFrom) > 0 || (op != "test" && len(c.Env) > 0) {
		t.Errorf("unexpected environment in %s", op)
	}
	if op == "test" && (len(c.Env) != 1 || c.Env[0].Name != "KRUNNER_TEST_UID" || c.Env[0].ValueFrom == nil ||
		c.Env[0].ValueFrom.FieldRef == nil || c.Env[0].ValueFrom.FieldRef.FieldPath != "metadata.uid") {
		t.Error("test registration must be bound to the hook Pod UID")
	}
}

func checkArgs(t *testing.T, args []string, op string, s scenario, refs images) {
	want := map[string]string{"--namespace": ns, "--release": release}
	if op == "controller" {
		maps.Copy(want, map[string]string{
			"--provisioning-mode": s.mode, "--service-account": s.account, "--log-level": "info",
			"--poll-interval": "2s", "--resync-interval": "10m", "--sweep-interval": "5m",
			"--plugin-image": refs.Plugin, "--runner-image": refs.Runner, "--buildkit-image": refs.BuildKit,
			"--extra-egress-file": "/etc/krunner/egress.json",
		})
		if s.name == "private" {
			want["--forgejo-ca-configmap"] = "trust"
			want["--image-pull-secret"] = "pull-one,pull-two"
		}
	} else {
		if len(args) == 0 || args[0] != "maintenance" {
			t.Fatalf("%s must use the maintenance subcommand", op)
		}
		args = args[1:]
		want["--operation"] = op
		want["--desired-file"] = "/etc/krunner/desired.json"
		want["--timeout"] = "10m"
	}
	if op == "controller" || op == "test" {
		want["--forgejo-url"], want["--forgejo-scope"] = forgeURL, scope
		want["--forgejo-token-file"] = "/etc/krunner/forgejo-token"
		if s.name == "private" {
			want["--forgejo-ca-file"] = "/etc/krunner/ca.crt"
		}
	}
	got := map[string]string{}
	for pair := range slices.Chunk(args, 2) {
		if len(pair) != 2 {
			t.Fatalf("%s has unpaired flag", op)
		}
		if old, ok := got[pair[0]]; ok {
			got[pair[0]] = old + "," + pair[1]
		} else {
			got[pair[0]] = pair[1]
		}
	}
	if !maps.Equal(got, want) {
		t.Errorf("%s arguments differ from expected %v", op, want)
	}
}
