package profile

import v1 "k8s.io/api/core/v1"

const (
	JobServiceAccount    = "krunner-job"
	BuildKitClientSecret = "buildkit-client"
	KeyCA                = "ca.crt"
	KeyCert              = "tls.crt"
	KeyKey               = "tls.key"
)

// Launch is the narrow controller-to-plugin payload. The job image and
// namespace remain explicit flags, not fields under workflow control.
type Launch struct {
	Job            Job    `json:"job"`
	TimeoutSeconds int64  `json:"timeoutSeconds"`
	TrustBundle    string `json:"trustBundle,omitempty"`
}

// MountTrust adds a read-only public bundle to one container in a newly
// constructed Pod. Leave system trust alone when no custom CA was configured.
func MountTrust(spec *v1.PodSpec, container *v1.Container, bundle string) {
	if bundle == "" {
		return
	}
	const dir = "/etc/krunner/trust"
	spec.Volumes = append(spec.Volumes, v1.Volume{
		Name: "trust",
		VolumeSource: v1.VolumeSource{ConfigMap: &v1.ConfigMapVolumeSource{
			LocalObjectReference: v1.LocalObjectReference{Name: bundle},
			Items:                []v1.KeyToPath{{Key: KeyCA, Path: KeyCA}},
		}},
	})
	container.VolumeMounts = append(container.VolumeMounts, v1.VolumeMount{
		Name: "trust", MountPath: dir, ReadOnly: true,
	})
	for _, key := range [...]string{"SSL_CERT_FILE", "GIT_SSL_CAINFO", "NODE_EXTRA_CA_CERTS"} {
		container.Env = append(container.Env, v1.EnvVar{Name: key, Value: dir + "/" + KeyCA})
	}
}
