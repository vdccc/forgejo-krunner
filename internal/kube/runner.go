package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

const runnerOneJobScript = `until test -S /run/krunner/backend.sock; do sleep 1; done
exec forgejo-runner -c /etc/runner/config.yml one-job --url "$1" --uuid "$2" --token-url file:///etc/runner/token --label "$3" --wait --handle "$4"
`

func (p *LaunchInputs) valid(id Identity) bool {
	u, err := url.Parse(p.ForgejoURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	return p.Namespace != id.Namespace && len(content.IsDNS1123Label(p.Namespace)) == 0 &&
		p.Image == p.Spec.Image && p.Label == p.Spec.Label && p.Builder == p.Spec.BuildKitPool &&
		profile.ValidImageDigest(p.Image) && profile.ValidImageDigest(p.PluginImage) &&
		profile.ValidImageDigest(p.RunnerImage) && profile.ValidateTimeout(p.Spec.TimeoutSeconds) == nil &&
		p.Spec.Job.Validate() == nil
}

func launchInputs(m *metav1.ObjectMeta, e core.Execution) (LaunchInputs, error) {
	var p LaunchInputs
	if json.Unmarshal([]byte(m.Annotations[LaunchAnnotation]), &p) != nil || p.PoolUID != e.PoolUID ||
		p.Generation != e.Generation || p.Image != m.Annotations[ImageAnnotation] || p.Label != e.Job.Labels[0] ||
		p.Builder != m.Labels[BuildKitPoolLabel] {
		return LaunchInputs{}, core.ErrConflict
	}
	return p, nil
}

// Pin the complete config before registration, not a live projection of a
// shared ConfigMap that could change while a job is running.
func (s *Store) runnerConfig(ctx context.Context, name string, seconds int64) ([]byte, error) {
	cm, err := s.client.CoreV1().ConfigMaps(s.id.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get runner configuration: %w", err)
	}
	if !s.id.HelmOwned(cm) || cm.DeletionTimestamp != nil {
		return nil, core.ErrConflict
	}
	var base struct {
		Runner struct {
			Timeout string `json:"timeout"`
		} `json:"runner"`
		Cache struct {
			Enabled bool `json:"enabled"`
		} `json:"cache"`
		Container struct {
			Workdir string `json:"workdir_parent"`
		} `json:"container"`
		Plugins struct {
			K8s struct {
				Address string `json:"address"`
			} `json:"k8s"`
		} `json:"plugins"`
	}
	if yaml.UnmarshalStrict([]byte(cm.Data[KeyConfig]), &base) != nil || base.Cache.Enabled ||
		base.Plugins.K8s.Address != "unix:///run/krunner/backend.sock" || base.Container.Workdir != "shared/workdir" {
		return nil, fmt.Errorf("invalid runner configuration: %w", core.ErrConflict)
	}
	base.Runner.Timeout = (time.Duration(seconds) * time.Second).String()
	return yaml.Marshal(base)
}

func (s *Store) runnerPod(secret *v1.Secret, p *LaunchInputs, e core.Execution) (*v1.Pod, error) {
	launch, err := json.Marshal(profile.Launch{
		Job: p.Spec.Job, TimeoutSeconds: p.Spec.TimeoutSeconds, TrustBundle: p.TrustBundle,
	})
	if err != nil {
		return nil, fmt.Errorf("encode job profile: %w", err)
	}
	args := []string{"--namespace", p.Namespace, "--image", p.Image, "--job-profile", string(launch)}
	if b := e.Builder; b != nil {
		host := fmt.Sprintf("tcp://%s.%s.svc:1234", ShardName(b.Pool, b.Shard), s.id.Namespace)
		args = append(args, "--buildkit-host", host, "--buildkit-client-secret", profile.BuildKitClientSecret,
			"--builder-id", ShardID(b.Pool, b.Shard))
	}
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: e.Key, Namespace: s.id.Namespace, Labels: s.runnerLabels(e),
			Annotations: maps.Clone(secret.Annotations),
		},
		Spec: v1.PodSpec{
			RestartPolicy:                 v1.RestartPolicyNever,
			TerminationGracePeriodSeconds: new(int64(2)),
			ActiveDeadlineSeconds:         new(p.Spec.TimeoutSeconds + 60),
			ServiceAccountName:            RunnerServiceAccount(e.Pool),
			AutomountServiceAccountToken:  new(false),
			ImagePullSecrets:              PullSecrets(p.ImagePullSecrets),
			NodeSelector:                  p.Spec.Runner.NodeSelector,
			Tolerations:                   p.Spec.Runner.Tolerations,
			SecurityContext: &v1.PodSecurityContext{
				RunAsNonRoot: new(true), RunAsUser: new(int64(1000)),
				RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)),
				SeccompProfile: &v1.SeccompProfile{Type: v1.SeccompProfileTypeRuntimeDefault},
			},
			InitContainers: []v1.Container{s.sidecar(p, args, e)},
			Containers:     []v1.Container{p.runner(secret.Annotations[RunnerUUIDAnnotation], e.Job.Handle)},
			Volumes:        runnerVolumes(e.Key),
		},
	}
	pod.Annotations[ReservationUIDAnnotation] = e.UID
	pod.Annotations[JobNamespaceAnnotation] = p.Namespace
	profile.MountTrust(&pod.Spec, &pod.Spec.Containers[0], p.TrustBundle)
	return pod, nil
}

func (s *Store) sidecar(p *LaunchInputs, args []string, e core.Execution) v1.Container {
	field := func(path string) *v1.EnvVarSource {
		return &v1.EnvVarSource{FieldRef: &v1.ObjectFieldSelector{FieldPath: path}}
	}
	return v1.Container{
		Name: "plugin", Image: p.PluginImage, Args: args,
		RestartPolicy: new(v1.ContainerRestartPolicyAlways),
		Resources:     p.Spec.Plugin.Resources,
		Env: []v1.EnvVar{
			{Name: "KRUNNER_RUNNER_ID", ValueFrom: field("metadata.name")},
			{Name: "KRUNNER_RUNNER_UID", ValueFrom: field("metadata.uid")},
			{Name: "KRUNNER_INSTALLATION", Value: s.id.Installation},
			{Name: "KRUNNER_POOL", Value: e.Pool},
			{Name: "KRUNNER_POOL_UID", Value: e.PoolUID},
			{Name: "KRUNNER_RESERVATION_UID", Value: e.UID},
		},
		SecurityContext: &v1.SecurityContext{
			AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true),
			Capabilities: &v1.Capabilities{Drop: []v1.Capability{"ALL"}},
		},
		VolumeMounts: []v1.VolumeMount{
			{Name: "socket", MountPath: "/run/krunner"},
			{Name: "api", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true},
		},
	}
}

func (p *LaunchInputs) runner(uuid, handle string) v1.Container {
	return v1.Container{
		Name: "runner", Image: p.RunnerImage,
		Command:   []string{"/bin/sh", "-ec"},
		Args:      []string{runnerOneJobScript, "sh", p.ForgejoURL, uuid, p.Label + ":k8s://ubuntu", handle},
		Resources: p.Spec.Runner.Resources,
		SecurityContext: &v1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &v1.Capabilities{Drop: []v1.Capability{"ALL"}},
		},
		VolumeMounts: []v1.VolumeMount{
			{Name: "socket", MountPath: "/run/krunner"},
			{Name: "config", MountPath: "/etc/runner", ReadOnly: true},
		},
	}
}

func runnerVolumes(key string) []v1.Volume {
	api := []v1.VolumeProjection{
		{ServiceAccountToken: &v1.ServiceAccountTokenProjection{
			Path: "token", ExpirationSeconds: new(int64(3600)),
		}},
		{ConfigMap: &v1.ConfigMapProjection{
			LocalObjectReference: v1.LocalObjectReference{Name: "kube-root-ca.crt"},
			Items:                []v1.KeyToPath{{Key: profile.KeyCA, Path: profile.KeyCA}},
		}},
	}
	return []v1.Volume{
		{Name: "socket", VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}},
		{Name: "config", VolumeSource: v1.VolumeSource{Secret: &v1.SecretVolumeSource{
			SecretName: key, DefaultMode: new(int32(0o440)),
			Items: []v1.KeyToPath{{Key: KeyConfig, Path: KeyConfig}, {Key: KeyToken, Path: KeyToken}},
		}}},
		{Name: "api", VolumeSource: v1.VolumeSource{Projected: &v1.ProjectedVolumeSource{Sources: api}}},
	}
}
