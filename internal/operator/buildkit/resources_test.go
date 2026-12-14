package buildkit

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func testConfig() Config {
	return Config{Image: "example.invalid/buildkit-rootless@sha256:" + strings.Repeat("a", 64), Namespace: "demo-build", JobsNamespace: "demo-jobs", PKINamespace: "trust", OwnerUID: "001"}
}

func TestPKI(t *testing.T) {
	cfg := testConfig()
	cfg.ClusterDomain = "custom.test"
	objects := PKI(cfg)
	if len(objects) != 5 || !reflect.DeepEqual(objects, PKI(cfg)) {
		t.Fatal("expected stable namespaced issuer chain and leaf resources")
	}
	next := cfg
	next.OwnerUID = "002"
	other := PKI(next)
	for i, kind := range []string{"Issuer", "Certificate", "Issuer", "Certificate", "Certificate"} {
		obj := objects[i].DeepCopyObject().(*unstructured.Unstructured)
		if obj.GetKind() != kind || obj.GetNamespace() != cfg.PKINamespace || obj.GetName() == other[i].GetName() || obj.GetLabels()[ownerLabel] != cfg.OwnerUID {
			t.Fatalf("wrong issuer isolation at %d", i)
		}
		spec := obj.Object["spec"].(map[string]any)
		if kind == "Issuer" {
			if i == 0 && spec["selfSigned"] == nil || i == 2 && spec["ca"].(map[string]any)["secretName"] != CASecretName(cfg) {
				t.Fatal("incorrect signer configuration")
			}
			continue
		}
		uid, ok, _ := unstructured.NestedString(spec, "secretTemplate", "labels", ownerLabel)
		if !ok || uid != cfg.OwnerUID || spec["secretName"] != obj.GetName() {
			t.Fatal("missing tracked secret")
		}
		issuer := spec["issuerRef"].(map[string]any)
		rotation := spec["privateKey"].(map[string]any)["rotationPolicy"]
		if i == 1 {
			if spec["isCA"] != true || rotation != "Never" || issuer["name"] != objects[0].GetName() || obj.GetName() != CASecretName(cfg) {
				t.Fatal("unexpected root rotation or issuer")
			}
		} else if issuer["name"] != CASecretName(cfg) || issuer["kind"] != "Issuer" || rotation != "Always" || spec["isCA"] == true {
			t.Fatal("leaf must use dedicated CA with key rotation")
		}
	}
	dns, _, _ := unstructured.NestedStringSlice(objects[3].(*unstructured.Unstructured).Object, "spec", "dnsNames")
	if !slices.Equal(dns, []string{"buildkit.demo-build.svc", "buildkit.demo-build.svc.custom.test"}) {
		t.Fatalf("server SAN mismatch: %v", dns)
	}
}

func TestInfrastructure(t *testing.T) {
	cfg := testConfig()
	cfg.RetainCache = true
	cfg.StorageClassName = new("fast")
	cfg.Egress = []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "192.0.2.0/24"}}}}}
	ns := Namespace(cfg)
	if ns.Name != cfg.Namespace || ns.Namespace != "" || ns.Labels["pod-security.kubernetes.io/enforce"] != "privileged" || ns.Labels[ownerLabel] != cfg.OwnerUID {
		t.Fatal("builder requires separate, owned namespace")
	}
	objs := Infrastructure(cfg)
	if len(objs) != 3 || !reflect.DeepEqual(objs, Infrastructure(cfg)) {
		t.Fatal("builder resources not deterministic")
	}
	for _, o := range objs {
		if o.GetNamespace() != cfg.Namespace || o.GetLabels()[ownerLabel] != cfg.OwnerUID {
			t.Fatal("wrong namespace or missing UID")
		}
	}
	policy := objs[0].(*networkingv1.NetworkPolicy).Spec
	if len(policy.Ingress) != 1 || len(policy.Ingress[0].From) != 1 || len(policy.Ingress[0].Ports) != 1 || policy.Ingress[0].Ports[0].Port.IntVal != 1234 {
		t.Fatal("wrong builder ingress")
	}
	from := policy.Ingress[0].From[0]
	if from.NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != cfg.JobsNamespace || from.PodSelector.MatchLabels["app.kubernetes.io/managed-by"] != "forgejo-krunner" {
		t.Fatal("ingress must match only this runner's job pods")
	}
	if len(policy.Egress) != 2 || !reflect.DeepEqual(policy.Egress[1:], cfg.Egress) || policy.Egress[0].To[0].PodSelector.MatchLabels["k8s-app"] != "kube-dns" {
		t.Fatal("unexpected builder egress")
	}
	claim := objs[1].(*corev1.PersistentVolumeClaim)
	if claim.Spec.Resources.Requests.Storage().String() != "6Gi" || *claim.Spec.StorageClassName != "fast" || !slices.Equal(claim.Spec.AccessModes, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}) || claim.Annotations["krunner.vdccc.github.io/retain-cache"] != "true" {
		t.Fatal("wrong cache settings")
	}
	service := objs[2].(*corev1.Service)
	deploy := Deployment(cfg, "rev1", 1)
	tmpl := deploy.Spec.Template
	if *deploy.Spec.Replicas != 1 || deploy.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || !reflect.DeepEqual(service.Spec.Selector, tmpl.Labels) || service.Spec.Ports[0].Port != 1234 {
		t.Fatal("incorrect service/deployment contract")
	}
	pod := tmpl.Spec
	c := pod.Containers[0]
	if pod.NodeSelector[corev1.LabelArchStable] != "amd64" || pod.NodeSelector[corev1.LabelOSStable] != "linux" {
		t.Fatal("builder platform must match the packaged runner and job platform")
	}
	if *pod.AutomountServiceAccountToken || !*pod.SecurityContext.RunAsNonRoot || *pod.SecurityContext.RunAsUser != 1000 || c.SecurityContext.Privileged != nil || c.LivenessProbe != nil || c.Image != cfg.Image || !slices.Contains(c.Args, "--tlscacert=/tls/ca.crt") {
		t.Fatal("rootless daemon must run without API credentials or forced restarts")
	}
	if !slices.Contains(c.Args, "--root="+c.VolumeMounts[0].MountPath) || !slices.Contains(c.Args, "--oci-worker-gc=true") || strings.Contains(strings.Join(c.Args, " "), "gc-keepstorage") {
		t.Fatal("GC must use the cache filesystem, not a hardcoded size")
	}
	if pod.Volumes[0].PersistentVolumeClaim.ClaimName != claim.Name || pod.Volumes[1].Secret.SecretName != ServerDestinationName(cfg) || !c.VolumeMounts[1].ReadOnly {
		t.Fatal("wrong builder volume projections")
	}
	updated := Deployment(cfg, "rev2", 0)
	if *updated.Spec.Replicas != 0 || reflect.DeepEqual(tmpl, updated.Spec.Template) {
		t.Fatal("missing TLS rollout or suspension")
	}
}
