package buildkit

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Namespace is only for the opted-in, isolated builder. The rootless worker
// needs unconfined seccomp and AppArmor, which are forbidden by Baseline.
func Namespace(cfg Config) *corev1.Namespace {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cfg.Namespace, Labels: labels(cfg)}}
	ns.Labels["pod-security.kubernetes.io/enforce"] = "privileged"
	return ns
}

func Infrastructure(cfg Config) []client.Object {
	if cfg.CacheSize == "" {
		cfg.CacheSize = "6Gi"
	}
	// The controller validates the size before calling this constructor.
	size, _ := resource.ParseQuantity(cfg.CacheSize)
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metadata(cfg, "buildkit"),
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: cfg.StorageClassName,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: size}},
		},
	}
	if cfg.RetainCache {
		claim.Annotations = map[string]string{"krunner.vdccc.github.io/retain-cache": "true"}
	}
	service := &corev1.Service{
		ObjectMeta: metadata(cfg, ServiceName(cfg)),
		Spec: corev1.ServiceSpec{
			Selector: labels(cfg),
			Ports:    []corev1.ServicePort{{Name: "grpc", Port: 1234, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(1234)}},
		},
	}
	return []client.Object{networkPolicy(cfg), claim, service}
}

func networkPolicy(cfg Config) *networkingv1.NetworkPolicy {
	peer := func(ns string, labels map[string]string) networkingv1.NetworkPolicyPeer {
		return networkingv1.NetworkPolicyPeer{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: ns}},
			PodSelector:       &metav1.LabelSelector{MatchLabels: labels},
		}
	}
	egress := []networkingv1.NetworkPolicyEgressRule{{
		To: []networkingv1.NetworkPolicyPeer{peer("kube-system", map[string]string{"k8s-app": "kube-dns"})},
		Ports: []networkingv1.NetworkPolicyPort{
			{Protocol: new(corev1.ProtocolUDP), Port: new(intstr.FromInt32(53))},
			{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(53))},
		},
	}}
	for i := range cfg.Egress {
		egress = append(egress, *cfg.Egress[i].DeepCopy())
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metadata(cfg, "buildkit"),
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From:  []networkingv1.NetworkPolicyPeer{peer(cfg.JobsNamespace, map[string]string{"app.kubernetes.io/managed-by": "forgejo-krunner"})},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(1234))}},
			}},
			Egress: egress,
		},
	}
}

// Let BuildKit size GC thresholds from the filesystem backing the PVC.
const cacheRoot = "/home/user/.local/share/buildkit"

// Deployment uses the existing rootless image and Recreate for the RWO cache.
// buildkitd reads TLS at startup. The controller changes revision after drain,
// rather than restarting an in-progress build via a Secret checksum probe.
func Deployment(cfg Config, revision string, replicas int32) *appsv1.Deployment {
	pod := corev1.PodSpec{
		AutomountServiceAccountToken: new(false),
		EnableServiceLinks:           new(false),
		NodeSelector:                 map[string]string{corev1.LabelOSStable: "linux", corev1.LabelArchStable: "amd64"},
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot: new(true), RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)),
		},
		Containers: []corev1.Container{{
			Name: "buildkit", Image: cfg.Image,
			Command: []string{"rootlesskit", "buildkitd"},
			Args: []string{
				"--addr=tcp://0.0.0.0:1234", "--tlscacert=/tls/ca.crt",
				"--tlscert=/tls/tls.crt", "--tlskey=/tls/tls.key",
				"--oci-worker-no-process-sandbox", "--oci-worker-gc=true",
				"--root=" + cacheRoot,
			},
			SecurityContext: &corev1.SecurityContext{
				SeccompProfile:  &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined},
				AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined},
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("512Mi")},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("3Gi")},
			},
			ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(1234)},
			}},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "cache", MountPath: cacheRoot},
				{Name: "tls", MountPath: "/tls", ReadOnly: true},
			},
		}},
		Volumes: []corev1.Volume{
			{Name: "cache", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "buildkit"},
			}},
			{Name: "tls", VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: ServerDestinationName(cfg), DefaultMode: new(int32(0440))},
			}},
		},
	}
	return &appsv1.Deployment{
		ObjectMeta: metadata(cfg, "buildkit"),
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Selector: &metav1.LabelSelector{MatchLabels: labels(cfg)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels(cfg), Annotations: map[string]string{"krunner.vdccc.github.io/revision": revision}},
				Spec:       pod,
			},
		},
	}
}
