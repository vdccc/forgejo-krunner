package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	api "github.com/vdccc/forgejo-krunner/api/v1alpha1"
	"github.com/vdccc/forgejo-krunner/internal/operator/buildkit"
	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// Controller names are registered process-wide. Other manager tests use the
// same production names, but independent disposable API servers.
type builderTestManager struct{ ctrl.Manager }

func (m builderTestManager) GetControllerOptions() config.Controller {
	opts := m.Manager.GetControllerOptions()
	opts.SkipNameValidation = new(true)
	return opts
}

// KRUNNER_CERT_MANAGER_CRDS points at a directory containing the Certificate
// and Issuer CRDs from cert-manager's v1.21.3 release (cert-manager.crds.yaml).
// This tests schemas, watches and reconciliation, not the webhook or signer.
func TestManagerBuildKit(t *testing.T) {
	dir := os.Getenv("KRUNNER_CERT_MANAGER_CRDS")
	if dir == "" || os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS and KRUNNER_CERT_MANAGER_CRDS to run BuildKit envtest")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{
		filepath.Join("..", "..", "charts", "forgejo-krunner-operator", "crds"), dir,
	}, ErrorIfCRDPathMissing: true, UseExistingCluster: new(false)}
	env.ControlPlane.GetAPIServer().Configure().Set("advertise-address", "127.0.0.1")
	cfg, err := env.Start()
	must(t, err)
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	scheme := runtime.NewScheme()
	must(t, clientgoscheme.AddToScheme(scheme))
	must(t, api.AddToScheme(scheme))
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	must(t, err)
	for _, ns := range []string{"blue", "green", "operator"} {
		must(t, cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	}
	o := testOptions()
	o.buildKit, o.builderImage = true, o.pluginImage
	ns, err := o.namespaces()
	must(t, err)
	if helm := os.Getenv("KRUNNER_HELM"); helm != "" {
		cfg = installRoles(t, ctx, cl, cfg, helm, o.pluginImage, "--set", "buildkit.enabled=true")
	}
	mgr, err := newManager(cfg, o, ns, scheme)
	must(t, err)
	must(t, wire(ctx, builderTestManager{mgr}, o, ns))
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("manager did not shut down")
		}
	})

	const uuid = "00000000-0000-4000-8000-000000000003"
	inst := &api.ForgejoInstance{ObjectMeta: metav1.ObjectMeta{Name: "fixture"},
		Spec: api.ForgejoInstanceSpec{BaseURL: "https://forgejo.example.invalid", Grants: []api.RepositoryGrant{{
			Repository: "example/project", Namespaces: []string{"blue"},
			ExistingRunners: []api.ExistingRunnerGrant{{Namespace: "blue", SecretName: "legacy", UUID: uuid}},
		}}}}
	must(t, cl.Create(ctx, inst))
	must(t, cl.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "legacy", Namespace: "blue"}, Data: map[string][]byte{"token": []byte("disposable-token")}}))
	f := &api.ForgejoRunner{ObjectMeta: metav1.ObjectMeta{Name: "builder", Namespace: "blue"},
		Spec: api.ForgejoRunnerSpec{InstanceRef: inst.Name, Repository: "example/project", BuildKit: &api.BuildKitSpec{StorageClassName: new("fast")},
			Registration: api.RegistrationSpec{ExistingSecret: &api.ExistingSecretRef{Name: "legacy"}}}}
	must(t, cl.Create(ctx, f))
	names := workload.NamesFor(f.Namespace, f.Name, f.UID)
	b := buildkit.Config{OwnerUID: string(f.UID), Namespace: names.Builder, JobsNamespace: names.Jobs, PKINamespace: o.credentialNamespace}
	runner := client.ObjectKey{Namespace: f.Namespace, Name: names.Runner}
	builder := client.ObjectKey{Namespace: names.Builder, Name: "buildkit"}
	waitReason := func(reason string) {
		t.Helper()
		waitFor(t, ctx, reason, func() error {
			if err := cl.Get(ctx, client.ObjectKeyFromObject(f), f); err != nil {
				return err
			}
			if c := meta.FindStatusCondition(f.Status.Conditions, "Ready"); c == nil || c.Reason != reason {
				return fmt.Errorf("runner conditions: %v", f.Status.Conditions)
			}
			return nil
		})
	}
	absent := func(key client.ObjectKey, obj client.Object) {
		t.Helper()
		if err := cl.Get(ctx, key, obj); !apierrors.IsNotFound(err) {
			t.Fatalf("expected %s absent, got %v", key, err)
		}
	}
	waitReason("ScopeDenied")
	absent(client.ObjectKey{Name: names.Builder}, &corev1.Namespace{})
	must(t, cl.Get(ctx, client.ObjectKeyFromObject(inst), inst))
	inst.Spec.Grants[0].AllowBuildKit = true
	must(t, cl.Update(ctx, inst))
	waitReason("IssuingCertificates")
	absent(runner, &appsv1.Deployment{})
	absent(builder, &appsv1.Deployment{})
	for _, obj := range buildkit.PKI(b) {
		must(t, cl.Get(ctx, client.ObjectKeyFromObject(obj), certObject(obj.GetObjectKind().GroupVersionKind().Kind)))
	}
	issue := testSigner(t, ctx, cl, b)
	server := issue(buildkit.ServerSourceName(b), x509.ExtKeyUsageServerAuth)
	cli := issue(buildkit.ClientSourceName(b), x509.ExtKeyUsageClientAuth)
	must(t, cl.Create(ctx, server))
	must(t, cl.Create(ctx, cli))
	var d appsv1.Deployment
	waitFor(t, ctx, "builder deployment", func() error { return cl.Get(ctx, builder, &d) })
	if d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
		t.Fatal("expected a Recreate strategy for the RWO cache")
	}
	absent(runner, &appsv1.Deployment{})
	checkLeaf := func(ns, name string, src *corev1.Secret) error {
		var dst corev1.Secret
		if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &dst); err != nil {
			return err
		}
		if !reflect.DeepEqual(dst.Data, src.Data) {
			return fmt.Errorf("incorrect material in %s/%s", ns, name)
		}
		return nil
	}
	must(t, checkLeaf(names.Builder, buildkit.ServerDestinationName(b), server))
	must(t, checkLeaf(names.Jobs, buildkit.ClientDestinationName(b), cli))
	absent(client.ObjectKey{Namespace: names.Jobs, Name: buildkit.ServerDestinationName(b)}, &corev1.Secret{})
	absent(client.ObjectKey{Namespace: names.Builder, Name: buildkit.ClientDestinationName(b)}, &corev1.Secret{})
	// envtest has no Deployment controller. Simulate its rollout status only.
	available := func(key client.ObjectKey) int64 {
		t.Helper()
		var current appsv1.Deployment
		waitFor(t, ctx, "simulate rollout of "+key.String(), func() error {
			if err := cl.Get(ctx, key, &current); err != nil {
				return err
			}
			if current.Spec.Replicas == nil || *current.Spec.Replicas != 1 {
				return fmt.Errorf("expected a single active replica")
			}
			current.Status = appsv1.DeploymentStatus{ObservedGeneration: current.Generation, UpdatedReplicas: 1, AvailableReplicas: 1, Replicas: 1, ReadyReplicas: 1}
			return cl.Status().Update(ctx, &current)
		})
		return current.Generation
	}
	// A consumer is created even before the claim binds (needed for
	// WaitForFirstConsumer), but the daemon must not start yet.
	waitReason("CachePending")
	var cache corev1.PersistentVolumeClaim
	must(t, cl.Get(ctx, builder, &cache))
	uid := cache.UID
	setCachePhase := func(phase corev1.PersistentVolumeClaimPhase) {
		t.Helper()
		must(t, cl.Get(ctx, builder, &cache))
		cache.Status.Phase = phase
		must(t, cl.Status().Update(ctx, &cache))
	}
	setCachePhase(corev1.ClaimBound)
	builderGen := available(builder)
	runnerGen := available(runner)
	waitReason("Available")
	if !meta.IsStatusConditionTrue(f.Status.Conditions, "BuildKitReady") || f.Status.BuildKitEndpoint != "tcp://buildkit."+names.Builder+".svc:1234" {
		t.Fatal("missing builder endpoint or ready condition")
	}
	setCachePhase(corev1.ClaimLost)
	waitReason("CacheVolumeLost")
	if c := meta.FindStatusCondition(f.Status.Conditions, "BuildKitReady"); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "CacheVolumeLost" || f.Status.BuildKitEndpoint != "" {
		t.Fatalf("advertised unhealthy builder: %+v", f.Status)
	}
	setCachePhase(corev1.ClaimBound)
	waitReason("Available")
	if cache.UID != uid {
		t.Fatal("lost cache diagnosis replaced its claim")
	}
	cli.Data = issue(cli.Name, x509.ExtKeyUsageClientAuth).Data
	must(t, cl.Update(ctx, cli))
	waitFor(t, ctx, "client certificate renewal", func() error { return checkLeaf(names.Jobs, buildkit.ClientDestinationName(b), cli) })
	for key, gen := range map[client.ObjectKey]int64{builder: builderGen, runner: runnerGen} {
		var deployed appsv1.Deployment
		must(t, cl.Get(ctx, key, &deployed))
		if deployed.Generation != gen {
			t.Fatalf("client renewal restarted %s", key)
		}
	}

	edit := func(change func(*api.ForgejoRunnerSpec)) {
		t.Helper()
		waitFor(t, ctx, "update runner spec", func() error {
			var current api.ForgejoRunner
			if err := cl.Get(ctx, client.ObjectKeyFromObject(f), &current); err != nil {
				return err
			}
			change(&current.Spec)
			return cl.Update(ctx, &current)
		})
	}
	// Invalid edits must not replace the cache or stop a working builder.
	edit(func(spec *api.ForgejoRunnerSpec) { spec.BuildKit.StorageClassName = new("slow") })
	waitReason("CacheConfigurationRejected")
	if c := meta.FindStatusCondition(f.Status.Conditions, "BuildKitReady"); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "CacheConfigurationRejected" || f.Status.BuildKitEndpoint != "" {
		t.Fatalf("advertised unreconciled builder configuration: %+v", f.Status)
	}
	must(t, cl.Get(ctx, builder, &d))
	if d.Generation != builderGen || *d.Spec.Replicas != 1 {
		t.Fatal("invalid cache edit changed the running builder")
	}
	must(t, cl.Get(ctx, builder, &cache))
	if cache.UID != uid || cache.Spec.StorageClassName == nil || *cache.Spec.StorageClassName != "fast" {
		t.Fatal("invalid class edit replaced the cache")
	}
	edit(func(spec *api.ForgejoRunnerSpec) { spec.BuildKit.StorageClassName = new("fast") })
	waitReason("Available")

	// Suspend and change retention in one write.
	edit(func(spec *api.ForgejoRunnerSpec) {
		spec.Suspend = true
		spec.BuildKit.RetainCache = true
	})
	for _, key := range []client.ObjectKey{runner, builder} {
		waitFor(t, ctx, "scale down "+key.String(), func() error {
			var dep appsv1.Deployment
			if err := cl.Get(ctx, key, &dep); err != nil {
				return err
			}
			if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 0 {
				return fmt.Errorf("waiting for scale down")
			}
			dep.Status = appsv1.DeploymentStatus{ObservedGeneration: dep.Generation}
			return cl.Status().Update(ctx, &dep)
		})
	}
	waitReason("Suspended")
	if f.Status.BuildKit == nil || !f.Status.BuildKit.RetainCache || f.Status.BuildKitEndpoint != "" {
		t.Fatal("suspension failed to checkpoint retention or clear the endpoint")
	}
	absent(client.ObjectKey{Namespace: names.Jobs, Name: buildkit.ClientDestinationName(b)}, &corev1.Secret{})
	edit(func(spec *api.ForgejoRunnerSpec) { spec.BuildKit = nil })
	waitFor(t, ctx, "remove builder while suspended", func() error {
		if err := cl.Get(ctx, client.ObjectKeyFromObject(f), f); err != nil {
			return err
		}
		if f.Status.BuildKit != nil || f.Status.ObservedGeneration != f.Generation {
			return fmt.Errorf("still cleaning up suspended builder")
		}
		return nil
	})
	absent(builder, &appsv1.Deployment{})
	absent(builder, &corev1.Service{})
	absent(client.ObjectKeyFromObject(server), &corev1.Secret{})
	absent(client.ObjectKeyFromObject(cli), &corev1.Secret{})
	must(t, cl.Get(ctx, builder, &corev1.PersistentVolumeClaim{}))
	edit(func(spec *api.ForgejoRunnerSpec) { spec.Suspend = false })
	available(runner)
	waitReason("Available")
	absent(builder, &appsv1.Deployment{})
	must(t, cl.Get(ctx, builder, &corev1.PersistentVolumeClaim{}))
}

// Sign only test leaves, using the names, identities and event labels actually
// admitted by the API server. The ephemeral CA key never leaves this process.
func testSigner(t *testing.T, ctx context.Context, cl client.Client, b buildkit.Config) func(string, x509.ExtKeyUsage) *corev1.Secret {
	t.Helper()
	get := func(name string) *unstructured.Unstructured {
		cert := certObject("Certificate")
		must(t, cl.Get(ctx, client.ObjectKey{Namespace: b.PKINamespace, Name: name}, cert))
		return cert
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true}
	ca.Subject.CommonName, _, err = unstructured.NestedString(get(buildkit.CASecretName(b)).Object, "spec", "commonName")
	must(t, err)
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	must(t, err)
	ca, err = x509.ParseCertificate(der)
	must(t, err)
	serial := int64(1)
	return func(name string, usage x509.ExtKeyUsage) *corev1.Secret {
		t.Helper()
		serial++
		obj := get(name)
		labels, _, err := unstructured.NestedStringMap(obj.Object, "spec", "secretTemplate", "labels")
		must(t, err)
		secretName, _, err := unstructured.NestedString(obj.Object, "spec", "secretName")
		must(t, err)
		leaf := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
		leaf.DNSNames, _, err = unstructured.NestedStringSlice(obj.Object, "spec", "dnsNames")
		must(t, err)
		leaf.Subject.CommonName, _, err = unstructured.NestedString(obj.Object, "spec", "commonName")
		must(t, err)
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		must(t, err)
		cert, err := x509.CreateCertificate(rand.Reader, leaf, ca, &k.PublicKey, key)
		must(t, err)
		priv, err := x509.MarshalECPrivateKey(k)
		must(t, err)
		return &corev1.Secret{Type: corev1.SecretTypeTLS, ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: obj.GetNamespace(), Labels: labels},
			Data: map[string][]byte{
				"ca.crt":  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw}),
				"tls.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}),
				"tls.key": pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: priv}),
			}}
	}
}
