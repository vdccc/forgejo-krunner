package v1alpha1

import (
	"os"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// Set KUBEBUILDER_ASSETS to the directory containing the envtest binaries.
// Exercise the chart's actual CRDs, not only Go struct validation.
func TestCRDAdmission(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS for isolated Kubernetes admission tests")
	}
	isolated := false
	env := &envtest.Environment{UseExistingCluster: &isolated, CRDDirectoryPaths: []string{"../../charts/forgejo-krunner-operator/crds"}, ErrorIfCRDPathMissing: true}
	env.ControlPlane.GetAPIServer().Configure().Set("advertise-address", "127.0.0.1")
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	instance := &ForgejoInstance{ObjectMeta: metav1.ObjectMeta{Name: "demo"}, Spec: ForgejoInstanceSpec{
		BaseURL: "https://git.example.com",
		Grants:  []RepositoryGrant{{Repository: "team/project", Namespaces: []string{"default"}, APITokenSecretName: "access"}},
	}}
	if err := c.Create(ctx, instance); err != nil {
		t.Fatal(err)
	}
	badInstance := instance.DeepCopy()
	badInstance.Spec.BaseURL = "https://another.example.com"
	if err := c.Update(ctx, badInstance); !apierrors.IsInvalid(err) {
		t.Fatalf("expected immutable URL error, got %v", err)
	}
	badInstance = instance.DeepCopy()
	badInstance.Spec.Grants = append(badInstance.Spec.Grants, badInstance.Spec.Grants[0])
	if err := c.Update(ctx, badInstance); !apierrors.IsInvalid(err) {
		t.Fatalf("accepted duplicate grants: %v", err)
	}
	run := &ForgejoRunner{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"}, Spec: ForgejoRunnerSpec{
		InstanceRef: instance.Name, Repository: "team/project", Registration: RegistrationSpec{Managed: true}, BuildKit: &BuildKitSpec{},
	}}
	for _, reg := range []RegistrationSpec{{}, {Managed: true, ExistingSecret: &ExistingSecretRef{Name: "secret"}}} {
		invalid := run.DeepCopy()
		invalid.Spec.Registration = reg
		if err := c.Create(ctx, invalid); !apierrors.IsInvalid(err) {
			t.Fatalf("expected mutually exclusive registration error, got %v", err)
		}
	}
	existing := run.DeepCopy()
	existing.Name = "supplied"
	existing.Spec.Registration = RegistrationSpec{ExistingSecret: &ExistingSecretRef{Name: "secret"}}
	if err := c.Create(ctx, existing); err != nil {
		t.Fatal(err)
	}
	if existing.Spec.Registration.ExistingSecret.TokenKey != "token" {
		t.Fatal("missing token key default")
	}
	if err := c.Create(ctx, run); err != nil {
		t.Fatal(err)
	}
	if run.Spec.Label != "ubuntu-latest" || run.Spec.BuildKit.CacheSize != "6Gi" {
		t.Fatal("missing runner defaults")
	}
	for _, change := range []func(*ForgejoRunnerSpec){
		func(s *ForgejoRunnerSpec) { s.InstanceRef = "other" },
		func(s *ForgejoRunnerSpec) { s.Repository = "another/project" },
		func(s *ForgejoRunnerSpec) { s.Registration = existing.Spec.Registration },
	} {
		invalid := run.DeepCopy()
		change(&invalid.Spec)
		if err := c.Update(ctx, invalid); !apierrors.IsInvalid(err) {
			t.Fatalf("accepted identity change: %v", err)
		}
	}
	run.Spec.Suspend = true
	run.Spec.CredentialRevision++
	run.Spec.Label = "canary"
	if err := c.Update(ctx, run); err != nil {
		t.Fatal(err)
	}
	run.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, LastTransitionTime: metav1.Now(), Reason: "Suspended", Message: "Runner suspended"}}
	if err := c.Status().Update(ctx, run); err != nil {
		t.Fatal(err)
	}
}
