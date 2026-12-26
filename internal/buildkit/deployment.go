package buildkit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	ConfigHashAnnotation = "krunner.forgejo.org/config-hash"
	workerSocket         = "unix:///tmp/krunner/krunner.sock"
	launch               = `mkdir -m 700 /tmp/krunner
sha256sum /tls/` + profile.KeyCA + ` /tls/` + profile.KeyCert + ` /tls/` + profile.KeyKey + ` > /tmp/buildkit-tls.sha256
exec rootlesskit buildkitd "$@"`
	probe = `workers=$(buildctl --addr ` + workerSocket + ` debug workers --format "{{len .}}") && test "$workers" -gt 0`
)

func (s *shard) ensureDeployment(ctx context.Context, hash string, storage resource.Quantity, busy bool) error {
	want, err := s.desiredDeployment(hash, storage)
	if err != nil {
		return err
	}
	deployments := s.Client.AppsV1().Deployments(s.Identity.Namespace)
	d := s.deployment
	if d == nil {
		if busy || s.podCount != 0 {
			return core.ErrPending
		}
		_, err := deployments.Create(ctx, want, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return core.ErrConflict
		}
		return err
	}
	if err := s.Identity.CheckObject(d, s.Identity.Namespace, s.name, d.UID, s.labels); err != nil {
		return err
	}
	if d.DeletionTimestamp != nil {
		return core.ErrPending
	}
	next := *d
	next.Spec = mergeSpec(d.Spec, want.Spec)
	if equality.Semantic.DeepEqual(next.Spec, d.Spec) {
		return nil
	}
	if busy {
		return core.ErrPending
	}
	if !equality.Semantic.DeepEqual(d.Spec.Selector, want.Spec.Selector) {
		// Deployment selectors are immutable. Wait for the old worker to leave.
		return s.removeDeployment(ctx)
	}
	_, err = deployments.Update(ctx, &next, metav1.UpdateOptions{})
	s.deployment = nil // a new observation, not an update reply, proves rollout
	return err
}

func (s *shard) desiredDeployment(hash string, storage resource.Quantity) (*appsv1.Deployment, error) {
	spec := appsv1.DeploymentSpec{
		Replicas: new(int32(1)),
		Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
		Selector: &metav1.LabelSelector{MatchLabels: s.labels},
		Template: v1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      s.labels,
				Annotations: map[string]string{certificates.TLSHashAnnotation: hash},
			},
			Spec: s.workerPod(storage),
		},
	}
	data, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	spec.Template.Annotations[ConfigHashAnnotation] = hex.EncodeToString(sum[:])
	return &appsv1.Deployment{ObjectMeta: s.metadata(s.name), Spec: spec}, nil
}

func (s *shard) workerPod(storage resource.Quantity) v1.PodSpec {
	pod := v1.PodSpec{
		AutomountServiceAccountToken: new(false),
		SecurityContext: &v1.PodSecurityContext{
			RunAsUser:  new(int64(1000)),
			RunAsGroup: new(int64(1000)),
			FSGroup:    new(int64(1000)),
		},
		NodeSelector:     s.pool.Spec.NodeSelector,
		Tolerations:      s.pool.Spec.Tolerations,
		ImagePullSecrets: kube.PullSecrets(s.ImagePullSecrets),
		Containers:       []v1.Container{s.worker(storage)},
		Volumes: []v1.Volume{
			{Name: "cache", VolumeSource: v1.VolumeSource{
				PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: s.name},
			}},
			{Name: "tls", VolumeSource: v1.VolumeSource{
				Secret: &v1.SecretVolumeSource{SecretName: s.name + "-server", DefaultMode: new(int32(0440))},
			}},
		},
	}
	profile.MountTrust(&pod, &pod.Containers[0], s.TrustBundle)
	if s.TrustBundle != "" {
		pod.Volumes[len(pod.Volumes)-1].ConfigMap.DefaultMode = new(int32(v1.ConfigMapVolumeSourceDefaultMode))
	}
	return pod
}

func (s *shard) worker(storage resource.Quantity) v1.Container {
	return v1.Container{
		Name:    "buildkit",
		Image:   s.Image,
		Command: []string{"/bin/sh", "-ec", launch, "buildkit"},
		Args: []string{
			"--addr=tcp://0.0.0.0:1234",
			"--addr=" + workerSocket,
			"--tlscacert=/tls/" + profile.KeyCA,
			"--tlscert=/tls/" + profile.KeyCert,
			"--tlskey=/tls/" + profile.KeyKey,
			"--oci-worker-no-process-sandbox",
			"--oci-worker-gc=true",
			"--oci-worker-gc-keepstorage=" + gcKeepStorage(storage),
		},
		// RootlessKit needs unprivileged user namespaces. NoProcessSandbox is
		// only suitable for a single trusted build domain.
		SecurityContext: &v1.SecurityContext{
			SeccompProfile:  &v1.SeccompProfile{Type: v1.SeccompProfileTypeUnconfined},
			AppArmorProfile: &v1.AppArmorProfile{Type: v1.AppArmorProfileTypeUnconfined},
		},
		Resources: s.pool.Spec.Resources,
		ReadinessProbe: execProbe(10, 3, "/bin/sh", "-ec", probe),
		LivenessProbe: execProbe(60, 2, "sha256sum", "-c", "-s", "/tmp/buildkit-tls.sha256"),
		VolumeMounts: []v1.VolumeMount{
			{Name: "cache", MountPath: "/home/user/.local/share/buildkit"},
			{Name: "tls", MountPath: "/tls", ReadOnly: true},
		},
	}
}

func execProbe(period, failures int32, argv ...string) *v1.Probe {
	return &v1.Probe{
		ProbeHandler: v1.ProbeHandler{Exec: &v1.ExecAction{Command: argv}},
		PeriodSeconds: period, TimeoutSeconds: 5, SuccessThreshold: 1, FailureThreshold: failures,
	}
}
