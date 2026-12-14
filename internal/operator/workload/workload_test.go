package workload

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"
)

func fixture() Config {
	return Config{
		Names: NamesFor("custom", "release.bot", "abc"), OwnerUID: "abc", RunnerNamespace: "custom",
		ForgejoURL: "https://ci.example.org/prefix/", RunnerUUID: "runner-id", TokenSecret: "supplied",
		PluginImage: "reg/plugin@sha256:" + strings.Repeat("a", 64), JobImage: "reg/job@sha256:" + strings.Repeat("b", 64),
		RunnerPullSecret: "runner-pull", JobPullSecret: "job-pull", Replicas: 1,
	}
}

func TestIndependentRunners(t *testing.T) {
	name := strings.Repeat("version.", 20) + "runner"
	n := NamesFor("team-a", name, "abc")
	if n != NamesFor("team-a", name, "abc") ||
		n == NamesFor("team-b", name, "abc") ||
		n == NamesFor("team-a", name, "def") ||
		n == NamesFor("team-a", name+"2", "abc") {
		t.Fatal("name must be stable but unique per namespace, full name and UID")
	}
	for _, s := range []string{n.Runner, n.Jobs, n.Builder} {
		if err := validation.IsDNS1123Label(s); len(err) > 0 {
			t.Fatal(s, err)
		}
	}
	c := fixture()
	if !reflect.DeepEqual(RunnerResources(c), RunnerResources(c)) ||
		!reflect.DeepEqual(JobResources(c), JobResources(c)) {
		t.Fatal("rendering changed on no-op reconcile")
	}
	for _, obj := range append(RunnerResources(c), JobResources(c)...) {
		if obj.GetLabels()[OwnerLabel] != string(c.OwnerUID) {
			t.Errorf("%T is missing ownership UID", obj)
		}
	}
}

func TestJobIsolation(t *testing.T) {
	c := fixture()
	ns := JobNamespace(c)
	if ns.Name != c.Names.Jobs ||
		ns.Labels["pod-security.kubernetes.io/enforce"] != "restricted" ||
		ns.Labels[OwnerLabel] != "abc" {
		t.Fatal("job isolation labels absent")
	}
	objects := JobResources(c)
	for _, obj := range objects {
		if obj.GetNamespace() != ns.Name {
			t.Fatalf("%T has wrong namespace", obj)
		}
	}
	p := objects[0].(*networkingv1.NetworkPolicy).Spec
	if !reflect.DeepEqual(p.PodSelector, metav1.LabelSelector{}) ||
		len(p.Ingress) > 0 ||
		!slices.Equal(p.PolicyTypes, []networkingv1.PolicyType{"Ingress", "Egress"}) ||
		len(p.Egress) != 1 {
		t.Fatal("must isolate all jobs and only permit DNS by default")
	}
	dns := p.Egress[0]
	if len(dns.To) != 1 ||
		dns.To[0].NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != "kube-system" ||
		dns.To[0].PodSelector.MatchLabels["k8s-app"] != "kube-dns" ||
		len(dns.Ports) != 2 ||
		*dns.Ports[0].Protocol != "UDP" ||
		*dns.Ports[1].Protocol != "TCP" ||
		dns.Ports[0].Port.IntVal != 53 ||
		dns.Ports[1].Port.IntVal != 53 {
		t.Fatal("unexpected DNS allow-list")
	}
	q := objects[1].(*corev1.ResourceQuota).Spec.Hard
	for k, v := range map[corev1.ResourceName]string{"count/pods": "1", "limits.cpu": "1", "limits.memory": "1Gi", "limits.ephemeral-storage": "2Gi"} {
		qty := q[k]
		if qty.String() != v {
			t.Errorf("%s got %s want %s", k, qty.String(), v)
		}
	}
	sa := objects[2].(*corev1.ServiceAccount)
	if sa.Name != "krunner-job" ||
		*sa.AutomountServiceAccountToken ||
		!slices.Equal(sa.ImagePullSecrets, []corev1.LocalObjectReference{{Name: "job-pull"}}) {
		t.Fatal("incorrect job identity")
	}
	b := objects[3].(*rbacv1.RoleBinding)
	if b.RoleRef.Kind != "ClusterRole" ||
		b.RoleRef.Name != "krunner-job-manager" ||
		!slices.Equal(b.Subjects, []rbacv1.Subject{{Kind: "ServiceAccount", Name: c.Names.Runner, Namespace: "custom"}}) {
		t.Fatal("incorrect grant")
	}
}

func TestBuildKitAndExplicitEgress(t *testing.T) {
	c := fixture()
	c.JobEgress = []networkingv1.NetworkPolicyEgressRule{{
		To:    []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "traefik"}}}},
		Ports: []networkingv1.NetworkPolicyPort{{Port: new(intstr.FromInt32(8443))}},
	}}
	c.BuildKitOn = true
	c.BuildKitClientSecret = "buildkit-client"
	rules := jobPolicy(c).Spec.Egress
	if len(rules) != 3 || !reflect.DeepEqual(rules[1], c.JobEgress[0]) {
		t.Fatal("missing explicit egress")
	}
	bk := rules[2]
	if len(bk.Ports) != 1 ||
		bk.Ports[0].Port.IntVal != 1234 ||
		*bk.Ports[0].Protocol != "TCP" ||
		len(bk.To) != 1 ||
		bk.To[0].NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != c.Names.Builder ||
		bk.To[0].PodSelector.MatchLabels[OwnerLabel] != "abc" ||
		bk.To[0].PodSelector.MatchLabels[componentLabel] != "buildkit" {
		t.Fatal("must allow only this builder")
	}
	if !slices.Contains(runnerPod(c).InitContainers[0].Args, "--buildkit-client-secret=buildkit-client") {
		t.Fatal("client mount not enabled")
	}
	c.BuildKitOn = false
	if len(jobPolicy(c).Spec.Egress) != 2 ||
		len(runnerPod(c).InitContainers[0].Args) != 4 {
		t.Fatal("disabled builder left access enabled")
	}
}

func TestRunnerContract(t *testing.T) {
	c := fixture()
	objs := RunnerResources(c)
	sa := objs[0].(*corev1.ServiceAccount)
	if sa.Name != c.Names.Runner ||
		*sa.AutomountServiceAccountToken ||
		!slices.Equal(sa.ImagePullSecrets, []corev1.LocalObjectReference{{Name: "runner-pull"}}) {
		t.Fatal("incorrect runner identity")
	}
	config := objs[1].(*corev1.ConfigMap).Data["config.yml"]
	var doc struct {
		Runner struct {
			Capacity int
			Timeout  string
			Shutdown string `json:"shutdown_timeout"`
		}
		Plugins map[string]struct{ Address string }
		Server  struct {
			Connections map[string]struct {
				URL, UUID string
				TokenURL  string `json:"token_url"`
				Labels    []string
			}
		}
	}
	if err := yaml.Unmarshal([]byte(config), &doc); err != nil {
		t.Fatal(err)
	}
	conn := doc.Server.Connections["forgejo"]
	if doc.Runner.Capacity != 1 ||
		doc.Runner.Timeout != "45m" ||
		doc.Runner.Shutdown != "45m" ||
		doc.Plugins["k8s"].Address != "unix:///run/krunner/backend.sock" ||
		conn.URL != c.ForgejoURL ||
		conn.UUID != c.RunnerUUID ||
		conn.TokenURL != "file:/etc/runner/token" ||
		!slices.Equal(conn.Labels, []string{"ubuntu-latest:k8s://ubuntu"}) {
		t.Fatal(config)
	}
	dep := objs[len(objs)-1].(*appsv1.Deployment)
	pod := dep.Spec.Template.Spec
	if dep.Spec.Strategy.Type != "Recreate" ||
		*dep.Spec.Replicas != 1 ||
		*pod.TerminationGracePeriodSeconds <= 2700 ||
		*pod.AutomountServiceAccountToken ||
		pod.ServiceAccountName != sa.Name {
		t.Fatal("unsafe rollout or pod identity")
	}
	plugin, daemon := pod.InitContainers[0], pod.Containers[0]
	if pod.NodeSelector[corev1.LabelArchStable] != "amd64" || *plugin.RestartPolicy != "Always" ||
		plugin.Image != c.PluginImage ||
		!slices.Equal(plugin.Args, []string{"--namespace", c.Names.Jobs, "--image", c.JobImage}) ||
		!strings.Contains(daemon.Image, "13.3.0@sha256:") ||
		daemon.StartupProbe == nil {
		t.Fatal("broken workload contract")
	}
	if len(plugin.VolumeMounts) != 2 ||
		plugin.VolumeMounts[0].Name != "socket" ||
		plugin.VolumeMounts[1].Name != "api" ||
		len(daemon.VolumeMounts) != 2 ||
		daemon.VolumeMounts[0].Name != "socket" ||
		daemon.VolumeMounts[1].Name != "config" {
		t.Fatal("privileged API and Forgejo credentials must be isolated")
	}
	sec := pod.Volumes[1].Projected.Sources[1].Secret
	if sec.Name != c.TokenSecret ||
		!slices.Equal(sec.Items, []corev1.KeyToPath{{Key: "token", Path: "token"}}) ||
		*pod.Volumes[2].Projected.Sources[0].ServiceAccountToken.ExpirationSeconds != 3600 {
		t.Fatal("invalid credential projection")
	}
	c.CAConfigMap = "organization-ca"
	c.Revision = "rotated"
	c.Replicas = 0
	next := RunnerResources(c)[3].(*appsv1.Deployment)
	updated := next.Spec.Template.Spec
	if *next.Spec.Replicas != 0 ||
		reflect.DeepEqual(dep.Spec.Template.Annotations, next.Spec.Template.Annotations) ||
		len(updated.InitContainers[0].VolumeMounts) != 2 ||
		updated.Containers[0].Env[0].Name != "SSL_CERT_DIR" ||
		updated.Volumes[3].Projected.Sources[0].ConfigMap.Name != c.CAConfigMap {
		t.Fatal("failed to drain or update runner trust")
	}
}

func TestCredentialRevision(t *testing.T) {
	c := fixture()
	c.RunnerPullSecret = ""
	c.JobPullSecret = ""
	objs := RunnerResources(c)
	runner := objs[3].(*appsv1.Deployment)
	if len(objs[0].(*corev1.ServiceAccount).ImagePullSecrets) != 0 ||
		len(JobResources(c)[2].(*corev1.ServiceAccount).ImagePullSecrets) != 0 ||
		runner.Spec.Template.Spec.Volumes[1].Projected.Sources[1].Secret.Items[0].Key != "token" {
		t.Fatal("default token key or public images need no additional configuration")
	}
	c.Revision = "new-version"
	obj2 := RunnerResources(c)
	if !reflect.DeepEqual(objs[1], obj2[1]) || reflect.DeepEqual(runner.Spec.Template.Annotations, obj2[3].(*appsv1.Deployment).Spec.Template.Annotations) {
		t.Fatal("credential revision must roll the daemon without changing its config")
	}
	c.Label = "release"
	obj3 := RunnerResources(c)
	if !strings.Contains(obj3[1].(*corev1.ConfigMap).Data["config.yml"], "release:k8s://ubuntu") ||
		reflect.DeepEqual(obj2[3].(*appsv1.Deployment).Spec.Template.Annotations, obj3[3].(*appsv1.Deployment).Spec.Template.Annotations) {
		t.Fatal("changed daemon config must change its deployment revision")
	}
}
