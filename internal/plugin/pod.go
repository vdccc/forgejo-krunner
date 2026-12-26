package plugin

import (
	"crypto/rand"
	"strings"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/job"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	containerName = "main"
	home          = job.Root + "/home"
	searchPath    = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
)

func (opts *Options) ubuntu() v1.Container {
	const initDirs = `mkdir -p /shared/home /shared/toolcache /shared/workdir /shared/act /shared/tmp`
	env := []v1.EnvVar{{Name: "HOME", Value: home}, {Name: "PATH", Value: searchPath}}
	if opts.BuildkitHost != "" {
		env = append(env, v1.EnvVar{Name: "BUILDKIT_HOST", Value: opts.BuildkitHost})
	}
	return v1.Container{
		Name: containerName, Image: opts.Image,
		Command: []string{"/bin/sh", "-ec", initDirs + `; exec sleep infinity`},
		Env:     env,
		SecurityContext: &v1.SecurityContext{
			AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true),
			Capabilities: &v1.Capabilities{Drop: []v1.Capability{"ALL"}},
		},
		VolumeMounts: []v1.VolumeMount{
			{Name: "shared", MountPath: job.Root},
			{Name: "tmp", MountPath: "/tmp"},
		},
		Resources: opts.Profile.Job.Resources,
	}
}

func volume(name string, size *resource.Quantity) v1.Volume {
	return v1.Volume{
		Name: name,
		VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{
			SizeLimit: size,
		}},
	}
}

func (opts *Options) pod(lifetime time.Duration) *v1.Pod {
	labels := opts.Owner.Labels()
	if opts.BuilderID != "" {
		labels[kube.BuilderLabel] = opts.BuilderID
	}
	settings := &opts.Profile.Job
	deadline := time.Now().UTC().Add(lifetime).Format(time.RFC3339Nano)
	p := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ci-" + strings.ToLower(rand.Text()), Namespace: opts.Namespace,
			Labels: labels, Annotations: map[string]string{kube.DeadlineAnnotation: deadline},
		},
		Spec: v1.PodSpec{
			RestartPolicy:                v1.RestartPolicyNever,
			ServiceAccountName:           profile.JobServiceAccount,
			AutomountServiceAccountToken: new(false), EnableServiceLinks: new(false),
			TerminationGracePeriodSeconds: new(int64(2)),
			ActiveDeadlineSeconds:         new(int64((lifetime + time.Second - 1) / time.Second)),
			NodeSelector:                  settings.NodeSelector,
			Tolerations:                   settings.Tolerations,
			SecurityContext: &v1.PodSecurityContext{
				RunAsNonRoot: new(true), RunAsUser: new(int64(1000)),
				RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)),
				SeccompProfile: &v1.SeccompProfile{Type: v1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []v1.Container{opts.ubuntu()},
			Volumes:    []v1.Volume{volume("shared", settings.WorkspaceSize), volume("tmp", settings.TmpSize)},
		},
	}
	if opts.BuildkitSecret != "" {
		mountBuildKitClient(&p.Spec, opts.BuildkitSecret)
	}
	profile.MountTrust(&p.Spec, &p.Spec.Containers[0], opts.Profile.TrustBundle)
	return p
}

func mountBuildKitClient(spec *v1.PodSpec, secret string) {
	const name = profile.BuildKitClientSecret
	spec.Volumes = append(spec.Volumes, v1.Volume{
		Name: name,
		VolumeSource: v1.VolumeSource{Secret: &v1.SecretVolumeSource{
			SecretName:  secret,
			DefaultMode: new(int32(0o440)),
			Items: []v1.KeyToPath{
				{Key: profile.KeyCA, Path: "ca.pem"},
				{Key: profile.KeyCert, Path: "cert.pem"},
				{Key: profile.KeyKey, Path: "key.pem"},
			},
		}},
	})
	main := &spec.Containers[0]
	main.VolumeMounts = append(main.VolumeMounts, v1.VolumeMount{
		Name: name, MountPath: "/etc/buildkit", ReadOnly: true,
	})
}
