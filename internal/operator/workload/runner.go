package workload

import (
	"crypto/sha256"
	"fmt"
	"maps"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// RevisionAnnotation identifies the current runner Pod template.
const RevisionAnnotation = "krunner.vdccc.github.io/revision"

// Upgrade the pinned daemon together with the plugin contract tests.
const runnerImage = "data.forgejo.org/forgejo/runner:13.3.0@sha256:99467ac759767c1e47088d766dc452d70a64cd737b077e9a374cf97927c2f015"

const configTemplate = `runner:
  capacity: 1
  timeout: 45m
  shutdown_timeout: 45m
cache:
  enabled: false
container:
  workdir_parent: shared/workdir
plugins:
  k8s:
    address: unix:///run/krunner/backend.sock
server:
  connections:
    forgejo:
      url: %q
      uuid: %q
      token_url: file:/etc/runner/token
      labels: [%q]
`

// RunnerResources returns the Deployment last. The caller must provision
// the jobs namespace and any client credentials before enabling the daemon.
func RunnerResources(c Config) []client.Object {
	ns, name := c.RunnerNamespace, c.Names.Runner
	label := c.Label
	if label == "" {
		label = "ubuntu-latest"
	}
	text := fmt.Sprintf(configTemplate, c.ForgejoURL, c.RunnerUUID, label+":k8s://ubuntu")
	config := &corev1.ConfigMap{ObjectMeta: c.meta(ns, name), Data: map[string]string{"config.yml": text}}
	selector := map[string]string{OwnerLabel: string(c.OwnerUID), componentLabel: "runner"}
	policy := &networkingv1.NetworkPolicy{ObjectMeta: c.meta(ns, name), Spec: networkingv1.NetworkPolicySpec{
		PodSelector: metav1.LabelSelector{MatchLabels: maps.Clone(selector)}, PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
	}}
	// The runner reads connection settings at startup. Revision identifies
	// additional inputs such as a changed token or a trust-bundle revision.
	revision := fmt.Sprintf("%x", sha256.Sum256([]byte(text+"\x00"+c.Revision)))
	dep := &appsv1.Deployment{ObjectMeta: c.meta(ns, name), Spec: appsv1.DeploymentSpec{
		Replicas: &c.Replicas, Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
		MinReadySeconds: 10, ProgressDeadlineSeconds: new(int32(3000)),
		Selector: &metav1.LabelSelector{MatchLabels: selector},
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{
			Labels: maps.Clone(selector), Annotations: map[string]string{RevisionAnnotation: revision},
		}, Spec: runnerPod(c)},
	}}
	return []client.Object{account(c.meta(ns, name), c.RunnerPullSecret), config, policy, dep}
}

func runnerPod(c Config) corev1.PodSpec {
	security := func() *corev1.SecurityContext {
		return &corev1.SecurityContext{AllowPrivilegeEscalation: new(false), Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}
	}
	socket := corev1.VolumeMount{Name: "socket", MountPath: "/run/krunner"}
	plugin := corev1.Container{
		Name: "plugin", Image: c.PluginImage, RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Args: []string{"--namespace", c.Names.Jobs, "--image", c.JobImage}, SecurityContext: security(),
		VolumeMounts: []corev1.VolumeMount{socket, {Name: "api", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true}},
	}
	plugin.SecurityContext.ReadOnlyRootFilesystem = new(true)
	if c.BuildKitOn {
		plugin.Args = append(plugin.Args, "--buildkit-client-secret="+c.BuildKitClientSecret)
	}
	runner := corev1.Container{
		Name: "runner", Image: runnerImage, WorkingDir: "/tmp", SecurityContext: security(),
		Command: []string{"/bin/sh", "-ec"}, Args: []string{`until test -S /run/krunner/backend.sock; do sleep 1; done
exec forgejo-runner -c /etc/runner/config.yml daemon`},
		VolumeMounts: []corev1.VolumeMount{socket, {Name: "config", MountPath: "/etc/runner", ReadOnly: true}},
		// Startup means the wrapper has exec'd the daemon, not that Forgejo
		// has observed a heartbeat. Avoid a continuous subprocess probe.
		StartupProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
			Exec: &corev1.ExecAction{Command: []string{"/bin/sh", "-ec", `read -r name < /proc/1/comm; test "$name" = forgejo-runner && test -S /run/krunner/backend.sock`}},
		}, PeriodSeconds: 2, FailureThreshold: 45},
	}
	volumes := []corev1.Volume{
		{Name: "socket", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		projection("config",
			configFile(c.Names.Runner, "config.yml"),
			corev1.VolumeProjection{Secret: &corev1.SecretProjection{
				LocalObjectReference: corev1.LocalObjectReference{Name: c.TokenSecret},
				Items:                []corev1.KeyToPath{{Key: "token", Path: "token"}},
			}}),
		projection("api",
			corev1.VolumeProjection{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token", ExpirationSeconds: new(int64(3600))}},
			configFile("kube-root-ca.crt", "ca.crt")),
	}
	if c.CAConfigMap != "" {
		// Go loads the default system CA file in addition to SSL_CERT_DIR.
		// Mount only the public CA and only inside the Forgejo daemon.
		volumes = append(volumes, projection("forgejo-ca", configFile(c.CAConfigMap, "ca.crt")))
		runner.VolumeMounts = append(runner.VolumeMounts, corev1.VolumeMount{Name: "forgejo-ca", MountPath: "/etc/forgejo-ca", ReadOnly: true})
		runner.Env = append(runner.Env, corev1.EnvVar{Name: "SSL_CERT_DIR", Value: "/etc/ssl/certs:/etc/forgejo-ca"})
	}
	return corev1.PodSpec{
		ServiceAccountName: c.Names.Runner, AutomountServiceAccountToken: new(false), EnableServiceLinks: new(false),
		NodeSelector: map[string]string{corev1.LabelOSStable: "linux", corev1.LabelArchStable: "amd64"},
		// A native sidecar stays alive for the daemon's shutdown timeout plus cleanup.
		TerminationGracePeriodSeconds: new(int64(2760)),
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot: new(true), RunAsUser: new(int64(1000)),
			RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		InitContainers: []corev1.Container{plugin}, Containers: []corev1.Container{runner}, Volumes: volumes,
	}
}

func configFile(name, key string) corev1.VolumeProjection {
	return corev1.VolumeProjection{ConfigMap: &corev1.ConfigMapProjection{
		LocalObjectReference: corev1.LocalObjectReference{Name: name}, Items: []corev1.KeyToPath{{Key: key, Path: key}},
	}}
}

func projection(name string, sources ...corev1.VolumeProjection) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{DefaultMode: new(int32(0440)), Sources: sources}}}
}
