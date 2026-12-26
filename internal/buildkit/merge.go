package buildkit

import (
	"slices"
	"strings"

	"github.com/vdccc/forgejo-krunner/internal/kube"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
)

// Overlay the owned fields onto the live spec. Keep API defaults, sidecars and
// unrelated extensions. A matching annotation is not proof of an intact spec.
func mergeSpec(live, want appsv1.DeploymentSpec) appsv1.DeploymentSpec {
	live.Replicas = want.Replicas
	live.Strategy = want.Strategy
	live.Selector = want.Selector
	live.Template.Labels = kube.MergeLabels(live.Template.Labels, want.Template.Labels)
	live.Template.Annotations = kube.MergeLabels(live.Template.Annotations, want.Template.Annotations)
	pod, desired := &live.Template.Spec, &want.Template.Spec
	pod.AutomountServiceAccountToken = desired.AutomountServiceAccountToken
	pod.SecurityContext = desired.SecurityContext
	pod.NodeSelector = desired.NodeSelector
	pod.Tolerations = desired.Tolerations
	pod.ImagePullSecrets = desired.ImagePullSecrets
	for _, v := range pod.Volumes {
		if !workerVolume(v.Name) {
			desired.Volumes = append(desired.Volumes, v)
		}
	}
	pod.Volumes = desired.Volumes
	worker := desired.Containers[0]
	pod.Containers = slices.Clone(pod.Containers)
	for i := range pod.Containers {
		if pod.Containers[i].Name == worker.Name {
			pod.Containers[i] = mergeWorker(pod.Containers[i], worker)
			return live
		}
	}
	pod.Containers = append(pod.Containers, worker)
	return live
}

func workerVolume(name string) bool {
	return name == "cache" || name == "tls" || name == "trust"
}

func mergeWorker(live, want v1.Container) v1.Container {
	live.Image = want.Image
	live.Command = want.Command
	live.Args = mergeArgs(live.Args, want.Args)
	live.Resources = want.Resources
	live.SecurityContext = want.SecurityContext
	live.ReadinessProbe = want.ReadinessProbe
	live.LivenessProbe = want.LivenessProbe
	for _, mount := range live.VolumeMounts {
		if !workerVolume(mount.Name) {
			want.VolumeMounts = append(want.VolumeMounts, mount)
		}
	}
	live.VolumeMounts = want.VolumeMounts
	for _, env := range live.Env {
		switch env.Name {
		case "SSL_CERT_FILE", "GIT_SSL_CAINFO", "NODE_EXTRA_CA_CERTS":
			continue
		}
		want.Env = append(want.Env, env)
	}
	live.Env = want.Env
	return live
}

func mergeArgs(live, want []string) []string {
	for i := 0; i < len(live); i++ {
		key, _, inline := strings.Cut(live[i], "=")
		switch key {
		case "--oci-worker-no-process-sandbox", "--oci-worker-gc":
			continue
		case "--addr", "--tlscacert", "--tlscert", "--tlskey", "--oci-worker-gc-keepstorage":
			if !inline && i+1 < len(live) && !strings.HasPrefix(live[i+1], "-") {
				i++ // also consume the value of an externally edited two-token flag
			}
		default:
			want = append(want, live[i])
		}
	}
	return want
}
