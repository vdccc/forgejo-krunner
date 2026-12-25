package plugin

import (
	"crypto/rand"
	"runtime"
	"strings"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/job"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	ownerLabel    = "app.kubernetes.io/managed-by"
	owner         = "forgejo-krunner"
	containerName = "main"
	maxLifetime   = 45 * time.Minute
	home          = job.Root + "/home"
	searchPath    = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
)

func resources(cpu, memory, disk string) v1.ResourceList {
	return v1.ResourceList{
		v1.ResourceCPU:              resource.MustParse(cpu),
		v1.ResourceMemory:           resource.MustParse(memory),
		v1.ResourceEphemeralStorage: resource.MustParse(disk),
	}
}

func ubuntu(image, buildkitHost string) v1.Container {
	env := []v1.EnvVar{{Name: "HOME", Value: home}, {Name: "PATH", Value: searchPath}}
	if buildkitHost != "" {
		env = append(env, v1.EnvVar{Name: "BUILDKIT_HOST", Value: buildkitHost})
	}
	return v1.Container{
		Name: containerName, Image: image,
		Command: []string{"/bin/sh", "-ec", `mkdir -p /shared/home /shared/toolcache /shared/workdir /shared/act; exec sleep infinity`},
		Env:     env,
		SecurityContext: &v1.SecurityContext{
			AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true),
			Capabilities: &v1.Capabilities{Drop: []v1.Capability{"ALL"}},
		},
		VolumeMounts: []v1.VolumeMount{
			{Name: "shared", MountPath: job.Root},
			{Name: "tmp", MountPath: "/tmp"},
		},
		Resources: v1.ResourceRequirements{
			Requests: resources("250m", "256Mi", "1Gi"),
			Limits:   resources("1", "1Gi", "2Gi"),
		},
	}
}

func volume(name, size string) v1.Volume {
	return v1.Volume{
		Name: name,
		VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{
			SizeLimit: new(resource.MustParse(size)),
		}},
	}
}

func pod(image string, lifetime time.Duration, buildkitHost, builderID, runnerID string) *v1.Pod {
	labels := map[string]string{
		ownerLabel:                 owner,
		"krunner.forgejo.org/role": "job",
	}
	if builderID != "" {
		labels["krunner.forgejo.org/builder"] = builderID
	}
	if runnerID != "" {
		labels["krunner.forgejo.org/runner"] = runnerID
	}
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ci-" + strings.ToLower(rand.Text()),
			Labels: labels,
		},
		Spec: v1.PodSpec{
			RestartPolicy:                v1.RestartPolicyNever,
			ServiceAccountName:           "krunner-job",
			AutomountServiceAccountToken: new(false), EnableServiceLinks: new(false),
			TerminationGracePeriodSeconds: new(int64(2)),
			ActiveDeadlineSeconds:         new(int64((lifetime + time.Second - 1) / time.Second)),
			NodeSelector:                  map[string]string{"kubernetes.io/os": "linux", "kubernetes.io/arch": runtime.GOARCH},
			SecurityContext: &v1.PodSecurityContext{
				RunAsNonRoot: new(true), RunAsUser: new(int64(1000)),
				RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)),
				SeccompProfile: &v1.SeccompProfile{Type: v1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []v1.Container{ubuntu(image, buildkitHost)},
			Volumes:    []v1.Volume{volume("shared", "1Gi"), volume("tmp", "256Mi")},
		},
	}
}

func mountBuildKitClient(spec *v1.PodSpec, secret string) {
	const name = "buildkit-client"
	spec.Volumes = append(spec.Volumes, v1.Volume{
		Name: name,
		VolumeSource: v1.VolumeSource{Secret: &v1.SecretVolumeSource{
			SecretName:  secret,
			DefaultMode: new(int32(0o440)),
			Items: []v1.KeyToPath{
				{Key: "ca.crt", Path: "ca.pem"},
				{Key: "tls.crt", Path: "cert.pem"},
				{Key: "tls.key", Path: "key.pem"},
			},
		}},
	})
	main := &spec.Containers[0]
	main.VolumeMounts = append(main.VolumeMounts, v1.VolumeMount{
		Name: name, MountPath: "/etc/buildkit", ReadOnly: true,
	})
}
