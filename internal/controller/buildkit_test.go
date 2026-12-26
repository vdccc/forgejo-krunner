package controller

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/buildkit"
	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestBuildKitShards(t *testing.T) {
	t.Run("shards and client certificate", testShardsAndCertificates)
	t.Run("scale down removes extra shard", testScaleDown)
	t.Run("invalid storage size creates nothing", testInvalidStorage)
	t.Run("deployment config hash preserves extra pod settings", testDeploymentConfigHash)
}

func testShardsAndCertificates(t *testing.T) {
	ctx := t.Context()
	f := newControllerFixture(t,
		nil,
		[]runtime.Object{
			testBuildKitPoolCR(t, "default", 2, 1, "16Gi"),
			testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "default"),
		},
		nil, nil,
	)
	f.reconcile()

	caSecret, err := f.client.CoreV1().Secrets(testNamespace).Get(ctx, certificates.BuildKitCASecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get CA Secret: %v", err)
	}
	requireSecretKeys(t, caSecret, profile.KeyCert, profile.KeyKey)
	caCert := parsePEMCertificate(t, caSecret.Data[profile.KeyCert])
	if !caCert.IsCA {
		t.Fatalf("CA certificate IsCA = false")
	}
	caPub, ok := caCert.PublicKey.(*ecdsa.PublicKey)
	if !ok || caPub.Curve != elliptic.P256() {
		t.Fatalf("CA public key = %T, want ECDSA P-256", caCert.PublicKey)
	}
	requireBuilderCounts(t, f, 2)
	for i := int32(0); i < 2; i++ {
		name := fmt.Sprintf("buildkit-default-%d", i)
		requireServerCertificate(t, f, name, caCert)
		requireBuilderDeployment(t, f, name)
		requireShardResources(t, f, name, i)
	}

	clientSecret, err := f.client.CoreV1().Secrets(testJobNamespace).Get(ctx, profile.BuildKitClientSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get client Secret: %v", err)
	}
	requireSecretKeys(t, clientSecret, profile.KeyCA, profile.KeyCert, profile.KeyKey)
	clientCert := parsePEMCertificate(t, clientSecret.Data[profile.KeyCert])
	if clientCert.Subject.CommonName != "krunner-ubuntu" {
		t.Fatalf("client certificate CN = %q, want krunner-ubuntu", clientCert.Subject.CommonName)
	}
	if !slices.Contains(clientCert.ExtKeyUsage, x509.ExtKeyUsageClientAuth) {
		t.Fatalf("client certificate ExtKeyUsage = %v, want ClientAuth", clientCert.ExtKeyUsage)
	}
	if err := clientCert.CheckSignatureFrom(caCert); err != nil {
		t.Fatalf("client certificate not signed by CA: %v", err)
	}

	buildkitPool := f.buildkitPool("default")
	if buildkitPool.Status.Shards != 2 || buildkitPool.Status.ReadyShards != 0 {
		t.Fatalf("BuildKitPool status shards=%d readyShards=%d, want 2/0", buildkitPool.Status.Shards, buildkitPool.Status.ReadyShards)
	}
	requireReadyCondition(t, buildkitPool.Status.Conditions, metav1.ConditionFalse, poolapi.ReasonProvisioning)
}

func requireBuilderCounts(t *testing.T, f *controllerFixture, want int) {
	t.Helper()
	ctx := t.Context()
	options := metav1.ListOptions{LabelSelector: kube.BuildKitPoolLabel + "=default"}

	if list, err := f.client.AppsV1().Deployments(testNamespace).List(ctx, options); err != nil {
		t.Fatalf("list Deployments: %v", err)
	} else if len(list.Items) != want {
		t.Fatalf("Deployment count = %d, want %d", len(list.Items), want)
	}
	if list, err := f.client.CoreV1().Services(testNamespace).List(ctx, options); err != nil {
		t.Fatalf("list Services: %v", err)
	} else if len(list.Items) != want {
		t.Fatalf("Service count = %d, want %d", len(list.Items), want)
	}
	if list, err := f.client.CoreV1().PersistentVolumeClaims(testNamespace).List(ctx, options); err != nil {
		t.Fatalf("list PVCs: %v", err)
	} else if len(list.Items) != want {
		t.Fatalf("PVC count = %d, want %d", len(list.Items), want)
	}
	if list, err := f.client.CoreV1().Secrets(testNamespace).List(ctx, options); err != nil {
		t.Fatalf("list server Secrets: %v", err)
	} else if len(list.Items) != want {
		t.Fatalf("server Secret count = %d, want %d", len(list.Items), want)
	}
	if list, err := f.client.NetworkingV1().NetworkPolicies(testNamespace).List(ctx, options); err != nil {
		t.Fatalf("list ingress NetworkPolicies: %v", err)
	} else if len(list.Items) != want {
		t.Fatalf("ingress NetworkPolicy count = %d, want %d", len(list.Items), want)
	}
	if list, err := f.client.NetworkingV1().NetworkPolicies(testJobNamespace).List(ctx, options); err != nil {
		t.Fatalf("list egress NetworkPolicies: %v", err)
	} else if len(list.Items) != want {
		t.Fatalf("egress NetworkPolicy count = %d, want %d", len(list.Items), want)
	}
}

func requireServerCertificate(t *testing.T, f *controllerFixture, name string, caCert *x509.Certificate) {
	t.Helper()
	serverSecret, err := f.client.CoreV1().Secrets(testNamespace).Get(t.Context(), name+"-server", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get server Secret %s-server: %v", name, err)
	}
	requireSecretKeys(t, serverSecret, profile.KeyCA, profile.KeyCert, profile.KeyKey)
	serverCert := parsePEMCertificate(t, serverSecret.Data[profile.KeyCert])
	wantDNS := []string{
		fmt.Sprintf("%s.%s.svc", name, testNamespace),
		fmt.Sprintf("%s.%s.svc.cluster.local", name, testNamespace),
	}
	if !stringSetEqual(serverCert.DNSNames, wantDNS) {
		t.Fatalf("server certificate %s DNSNames = %v, want %v", name, serverCert.DNSNames, wantDNS)
	}
	if !slices.Contains(serverCert.ExtKeyUsage, x509.ExtKeyUsageServerAuth) {
		t.Fatalf("server certificate %s ExtKeyUsage = %v, want ServerAuth", name, serverCert.ExtKeyUsage)
	}
	if err := serverCert.CheckSignatureFrom(caCert); err != nil {
		t.Fatalf("server certificate %s not signed by CA: %v", name, err)
	}
}

func requireBuilderDeployment(t *testing.T, f *controllerFixture, name string) {
	t.Helper()
	dep, err := f.client.AppsV1().Deployments(testNamespace).Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Deployment %s: %v", name, err)
	}
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 {
		t.Fatalf("Deployment %s replicas = %v, want 1", name, dep.Spec.Replicas)
	}
	if dep.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
		t.Fatalf("Deployment %s strategy = %s, want Recreate", name, dep.Spec.Strategy.Type)
	}
	if len(dep.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("Deployment %s container count = %d, want 1", name, len(dep.Spec.Template.Spec.Containers))
	}
	container := dep.Spec.Template.Spec.Containers[0]
	if container.Name != "buildkit" {
		t.Fatalf("Deployment %s container name = %q, want buildkit", name, container.Name)
	}
	if container.Image != f.config.BuildKitImage {
		t.Fatalf("Deployment %s container image = %q, want %q", name, container.Image, f.config.BuildKitImage)
	}
	requireArgToken(t, "Deployment "+name, container.Args, "--addr=tcp://0.0.0.0:1234")
	requireArgToken(t, "Deployment "+name, container.Args, "--tlscacert=/tls/ca.crt")
	requireArgToken(t, "Deployment "+name, container.Args, "--oci-worker-gc-keepstorage=1717,1717,12025")
	if container.SecurityContext == nil ||
		container.SecurityContext.SeccompProfile == nil || container.SecurityContext.SeccompProfile.Type != v1.SeccompProfileTypeUnconfined ||
		container.SecurityContext.AppArmorProfile == nil || container.SecurityContext.AppArmorProfile.Type != v1.AppArmorProfileTypeUnconfined {
		t.Fatalf("Deployment %s container securityContext = %+v, want unconfined seccomp and AppArmor", name, container.SecurityContext)
	}
	if container.LivenessProbe == nil || container.LivenessProbe.Exec == nil ||
		len(container.LivenessProbe.Exec.Command) == 0 || container.LivenessProbe.Exec.Command[0] != "sha256sum" {
		t.Fatalf("Deployment %s liveness probe = %+v, want exec sha256sum", name, container.LivenessProbe)
	}
	cacheFound, tlsFound := false, false
	for _, vol := range dep.Spec.Template.Spec.Volumes {
		if vol.Name == "cache" && vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName == name {
			cacheFound = true
		}
		if vol.Name == "tls" && vol.Secret != nil && vol.Secret.SecretName == name+"-server" {
			tlsFound = true
		}
	}
	if !cacheFound || !tlsFound {
		t.Fatalf("Deployment %s volumes = %+v, want PVC %s and Secret %s-server", name, dep.Spec.Template.Spec.Volumes, name, name)
	}
	tlsHash := dep.Spec.Template.Annotations[certificates.TLSHashAnnotation]
	if !isLowerHex64(tlsHash) {
		t.Fatalf("Deployment %s invalid TLS fingerprint", name)
	}
}

func requireShardResources(t *testing.T, f *controllerFixture, name string, i int32) {
	t.Helper()
	ctx := t.Context()
	if _, err := f.client.CoreV1().Services(testNamespace).Get(ctx, name, metav1.GetOptions{}); err != nil {
		t.Fatalf("get Service %s: %v", name, err)
	}
	pvc, err := f.client.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get PVC %s: %v", name, err)
	}
	if len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != v1.ReadWriteOnce {
		t.Fatalf("PVC %s accessModes = %v, want [ReadWriteOnce]", name, pvc.Spec.AccessModes)
	}
	storage := pvc.Spec.Resources.Requests[v1.ResourceStorage]
	if storage.Cmp(resource.MustParse("16Gi")) != 0 {
		t.Fatalf("PVC %s storage request = %s, want 16Gi", name, storage.String())
	}
	policy := "builder-default-" + strconv.FormatInt(int64(i), 10)
	network := f.client.NetworkingV1()
	if _, err := network.NetworkPolicies(testNamespace).Get(ctx, policy, metav1.GetOptions{}); err != nil {
		t.Fatalf("get ingress NetworkPolicy builder-default-%d: %v", i, err)
	}
	if _, err := network.NetworkPolicies(testJobNamespace).Get(ctx, policy, metav1.GetOptions{}); err != nil {
		t.Fatalf("get egress NetworkPolicy builder-default-%d: %v", i, err)
	}
}

func testScaleDown(t *testing.T) {
	ctx := t.Context()
	f := newControllerFixture(t,
		nil,
		[]runtime.Object{
			testBuildKitPoolCR(t, "default", 2, 1, "16Gi"),
			testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "default"),
		},
		nil, nil,
	)
	f.reconcile()

	builders := f.dyn.Resource(poolapi.BuildKitPoolGVR).Namespace(testNamespace)
	u, err := builders.Get(ctx, "default", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get BuildKitPool unstructured: %v", err)
	}
	if err := unstructured.SetNestedField(u.Object, int64(1), "spec", "shards"); err != nil {
		t.Fatalf("set spec.shards: %v", err)
	}
	if _, err := builders.Update(ctx, u, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update BuildKitPool: %v", err)
	}
	f.reconcile()
	f.reconcile()

	_, err = f.client.AppsV1().Deployments(testNamespace).Get(ctx, "buildkit-default-1", metav1.GetOptions{})
	requireNotFound(t, "Deployment buildkit-default-1", err)
	_, err = f.client.CoreV1().Services(testNamespace).Get(ctx, "buildkit-default-1", metav1.GetOptions{})
	requireNotFound(t, "Service buildkit-default-1", err)
	claims := f.client.CoreV1().PersistentVolumeClaims(testNamespace)
	if _, err := claims.Get(ctx, "buildkit-default-1", metav1.GetOptions{}); err != nil {
		t.Fatalf("retained PVC: %v", err)
	}
	_, err = f.client.CoreV1().Secrets(testNamespace).Get(ctx, "buildkit-default-1-server", metav1.GetOptions{})
	requireNotFound(t, "Secret buildkit-default-1-server", err)
	_, err = f.client.NetworkingV1().NetworkPolicies(testNamespace).Get(ctx, "builder-default-1", metav1.GetOptions{})
	requireNotFound(t, "ingress NetworkPolicy builder-default-1", err)
	_, err = f.client.NetworkingV1().NetworkPolicies(testJobNamespace).Get(ctx, "builder-default-1", metav1.GetOptions{})
	requireNotFound(t, "egress NetworkPolicy builder-default-1", err)

	requireShardResources(t, f, "buildkit-default-0", 0)
	requireBuilderDeployment(t, f, "buildkit-default-0")

	buildkitPool := f.buildkitPool("default")
	if buildkitPool.Status.Shards != 1 {
		t.Fatalf("BuildKitPool status shards = %d, want 1", buildkitPool.Status.Shards)
	}
}

func testInvalidStorage(t *testing.T) {
	ctx := t.Context()
	f := newControllerFixture(t,
		nil,
		[]runtime.Object{
			testBuildKitPoolCR(t, "default", 1, 1, "not-a-quantity"),
			testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "default"),
		},
		nil, nil,
	)
	f.reconcile()

	buildkitPool := f.buildkitPool("default")
	requireReadyCondition(t, buildkitPool.Status.Conditions, metav1.ConditionFalse, poolapi.ReasonInvalidSpec)

	requireBuilderCounts(t, f, 0)
	_, err := f.client.CoreV1().Secrets(testJobNamespace).Get(ctx, profile.BuildKitClientSecret, metav1.GetOptions{})
	requireNotFound(t, "client Secret buildkit-client", err)
}

func testDeploymentConfigHash(t *testing.T) {
	ctx := t.Context()
	f := newControllerFixture(t, nil, []runtime.Object{
		testBuildKitPoolCR(t, "default", 1, 1, "16Gi"),
	}, nil, nil)
	f.reconcile()

	deployments := f.client.AppsV1().Deployments(testNamespace)
	deployment, err := deployments.Get(ctx, "buildkit-default-0", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get BuildKit Deployment: %v", err)
	}
	if deployment.Spec.Template.Annotations[buildkit.ConfigHashAnnotation] == "" {
		t.Fatal("BuildKit Deployment is missing its configuration hash")
	}
	container := &deployment.Spec.Template.Spec.Containers[0]
	container.Args = append(container.Args, "--config=/tmp/buildkit.toml")
	container.VolumeMounts = append(container.VolumeMounts, v1.VolumeMount{
		Name: "extra-config", MountPath: "/etc/buildkit-extra", ReadOnly: true,
	})
	deployment.Spec.Template.Spec.Volumes = append(deployment.Spec.Template.Spec.Volumes, v1.Volume{
		Name: "extra-config",
		VolumeSource: v1.VolumeSource{ConfigMap: &v1.ConfigMapVolumeSource{
			LocalObjectReference: v1.LocalObjectReference{Name: "buildkit-extra"},
		}},
	})
	if _, err := deployments.Update(ctx, deployment, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("add extra Deployment settings: %v", err)
	}

	f.reconcile()
	got, err := deployments.Get(ctx, "buildkit-default-0", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get BuildKit Deployment after reconcile: %v", err)
	}
	gotContainer := got.Spec.Template.Spec.Containers[0]
	if gotContainer.Args[len(gotContainer.Args)-1] != "--config=/tmp/buildkit.toml" {
		t.Fatalf("reconcile removed extra Deployment arg: %v", gotContainer.Args)
	}
	if len(gotContainer.VolumeMounts) != 3 || gotContainer.VolumeMounts[2].Name != "extra-config" {
		t.Fatalf("reconcile removed extra Deployment mount: %+v", gotContainer.VolumeMounts)
	}
	if len(got.Spec.Template.Spec.Volumes) != 3 || got.Spec.Template.Spec.Volumes[2].Name != "extra-config" {
		t.Fatalf("reconcile removed extra Deployment volume: %+v", got.Spec.Template.Spec.Volumes)
	}
}
