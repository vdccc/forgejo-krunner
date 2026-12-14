package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	api "github.com/vdccc/forgejo-krunner/api/v1alpha1"
	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func testOptions() options {
	image := "example.invalid/fixture@sha256:" + strings.Repeat("a", 64)
	return options{runners: "blue,green", credentialNamespace: "operator",
		podNamespace: "operator", pluginImage: image, jobImage: image,
		clusterDomain: "cluster.local", probeAddress: "0"}
}

func TestRuntimeNamespacesAndImmutableImages(t *testing.T) {
	o := testOptions()
	o.runners = "green, blue,green"
	ns, err := o.namespaces()
	if err != nil || strings.Join(ns, ",") != "blue,green" {
		t.Fatalf("namespaces = %v, %v", ns, err)
	}
	for _, ns := range []string{"", "*", "operator,blue", "blue,"} {
		t.Run(ns, func(t *testing.T) {
			bad := testOptions()
			bad.runners = ns
			if _, err := bad.namespaces(); err == nil {
				t.Fatal("invalid namespace selection accepted")
			}
		})
	}
	o.pluginImage = "example.invalid/fixture:latest"
	if _, err := o.namespaces(); err == nil {
		t.Fatal("accepted a mutable plugin image")
	}
}

func TestManagerExistingSecretIsolation(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run against a disposable Kubernetes API server")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{
		filepath.Join("..", "..", "charts", "forgejo-krunner-operator", "crds"),
	}, ErrorIfCRDPathMissing: true, UseExistingCluster: new(false)}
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

	options := testOptions()
	ns, err := options.namespaces()
	must(t, err)
	managerConfig := cfg
	if helm := os.Getenv("KRUNNER_HELM"); helm != "" {
		managerConfig = installRoles(t, ctx, cl, cfg, helm, options.pluginImage)
		auth, err := client.New(managerConfig, client.Options{Scheme: scheme})
		must(t, err)
		if err = auth.List(ctx, &corev1.SecretList{}); !apierrors.IsForbidden(err) {
			t.Fatalf("operator must not list cluster Secrets: %v", err)
		}
	}
	manager, err := newManager(managerConfig, options, ns, scheme)
	must(t, err)
	must(t, wire(ctx, manager, options, ns))
	done := make(chan error, 1)
	go func() { done <- manager.Start(ctx) }()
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
	waitFor(t, ctx, "manager cache", func() error {
		if !manager.GetCache().WaitForCacheSync(ctx) {
			return fmt.Errorf("cache not synchronized")
		}
		return nil
	})

	inst := &api.ForgejoInstance{ObjectMeta: metav1.ObjectMeta{Name: "fixture"},
		Spec: api.ForgejoInstanceSpec{BaseURL: "https://forgejo.example.invalid",
			Grants: []api.RepositoryGrant{{
				Repository: "example/project", Namespaces: []string{"blue", "green"},
				ExistingRunners: []api.ExistingRunnerGrant{
					{Namespace: "blue", SecretName: "legacy", UUID: "00000000-0000-4000-8000-000000000001"},
					{Namespace: "blue", SecretName: "legacy-duplicate", UUID: "00000000-0000-4000-8000-000000000001"},
					{Namespace: "green", SecretName: "legacy", UUID: "00000000-0000-4000-8000-000000000002"},
				},
				JobEgress: []netv1.NetworkPolicyEgressRule{{To: []netv1.NetworkPolicyPeer{
					{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "traefik"}}},
				}}},
			}}},
	}
	must(t, cl.Create(ctx, inst))
	makeRunner := func(ns, name, secret, repo, uuid string) *api.ForgejoRunner {
		s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: secret}, Data: map[string][]byte{"token": []byte("disposable-token")}}
		ref := &api.ExistingSecretRef{Name: secret}
		if ns == "blue" {
			s.Data["uuid"] = []byte(uuid)
		}
		must(t, cl.Create(ctx, s))
		f := &api.ForgejoRunner{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: api.ForgejoRunnerSpec{InstanceRef: "fixture", Repository: repo,
				Registration: api.RegistrationSpec{ExistingSecret: ref}}}
		must(t, cl.Create(ctx, f))
		return f
	}
	blue := makeRunner("blue", "runner", "legacy", "example/project", "00000000-0000-4000-8000-000000000001")
	green := makeRunner("green", "runner", "legacy", "example/project", "00000000-0000-4000-8000-000000000002")
	denied := makeRunner("green", "unapproved", "not-granted", "example/foreign", "00000000-0000-4000-8000-000000000003")
	deployment := func(f *api.ForgejoRunner) (*appsv1.Deployment, error) {
		names := workload.NamesFor(f.Namespace, f.Name, f.UID)
		var d appsv1.Deployment
		err := cl.Get(ctx, client.ObjectKey{Namespace: f.Namespace, Name: names.Runner}, &d)
		return &d, err
	}

	var before string
	for _, f := range []*api.ForgejoRunner{blue, green} {
		waitFor(t, ctx, "isolated runner deployment "+f.Namespace, func() error {
			d, e := deployment(f)
			if e != nil {
				return e
			}
			if d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || len(d.Spec.Template.Spec.InitContainers) != 1 ||
				d.Spec.Template.Spec.InitContainers[0].RestartPolicy == nil ||
				*d.Spec.Template.Spec.InitContainers[0].RestartPolicy != corev1.ContainerRestartPolicyAlways {
				return fmt.Errorf("lost reopen-safe native plugin sidecar")
			}
			if f == blue {
				before = d.Spec.Template.Annotations["krunner.vdccc.github.io/revision"]
			}
			return nil
		})
		jobs := workload.NamesFor(f.Namespace, f.Name, f.UID).Jobs
		var ns corev1.Namespace
		must(t, cl.Get(ctx, client.ObjectKey{Name: jobs}, &ns))
		if ns.Labels[workload.OwnerLabel] != string(f.UID) || ns.Labels["pod-security.kubernetes.io/enforce"] != "restricted" {
			t.Fatalf("unexpected jobs namespace policy: %s", jobs)
		}
		var network netv1.NetworkPolicy
		must(t, cl.Get(ctx, client.ObjectKey{Namespace: jobs, Name: "jobs"}, &network))
		if len(network.Spec.Egress) != 2 || len(network.Spec.Ingress) != 0 {
			t.Fatalf("missing deny-by-default/DNS/custom egress in %s", jobs)
		}
	}
	// envtest provides a real API and real chart permissions, but not a
	// scheduler or kubelet. Supply their status to exercise the controller.
	d, err := deployment(blue)
	must(t, err)
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: d.Name + "-test", Namespace: d.Namespace, Labels: d.Spec.Template.Labels, Annotations: d.Spec.Template.Annotations,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: d.Name + "-example", UID: "test-rs", Controller: new(true)}},
		},
		Spec: *d.Spec.Template.Spec.DeepCopy(),
	}
	must(t, cl.Create(ctx, p))
	p.Status.Phase = corev1.PodPending
	p.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: "plugin", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "raw-error-must-not-leak"}},
	}}
	must(t, cl.Status().Update(ctx, p))
	checkBlue := func(want string) {
		t.Helper()
		waitFor(t, ctx, want, func() error {
			var f api.ForgejoRunner
			if err := cl.Get(ctx, client.ObjectKeyFromObject(blue), &f); err != nil {
				return err
			}
			c := meta.FindStatusCondition(f.Status.Conditions, "Ready")
			if c == nil || c.Reason != want {
				return fmt.Errorf("runner not reporting %s: %v", want, c)
			}
			if strings.Contains(c.Message, "raw-error-must-not-leak") {
				t.Fatal("runner status copied a raw container error")
			}
			return nil
		})
	}
	checkBlue("ImagePullBlocked")
	d, err = deployment(blue)
	must(t, err)
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	p.Status.Phase = corev1.PodRunning
	p.Status.InitContainerStatuses = nil
	must(t, cl.Status().Update(ctx, p))
	must(t, cl.Status().Update(ctx, d))
	checkBlue("Available")

	waitFor(t, ctx, "repository outside the administrator grant", func() error {
		var f api.ForgejoRunner
		if err := cl.Get(ctx, client.ObjectKeyFromObject(denied), &f); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(f.Status.Conditions, "Authorized"); c == nil || c.Reason != "ScopeDenied" {
			return fmt.Errorf("not rejected: %v", f.Status.Conditions)
		}
		if f.Status.JobNamespace != "" {
			return fmt.Errorf("unapproved runner provisioned a namespace")
		}
		return nil
	})
	dup := makeRunner("blue", "duplicate", "legacy-duplicate", "example/project", "00000000-0000-4000-8000-000000000001")
	waitFor(t, ctx, "duplicate existing runner identity", func() error {
		var f api.ForgejoRunner
		if err := cl.Get(ctx, client.ObjectKeyFromObject(dup), &f); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(f.Status.Conditions, "CredentialsReady"); c == nil || c.Status != metav1.ConditionFalse {
			return fmt.Errorf("duplicate identity has no blocked credentials condition")
		}
		if d, e := deployment(dup); e == nil && d.Spec.Replicas != nil && *d.Spec.Replicas > 0 {
			return fmt.Errorf("duplicate Deployment started")
		}
		return nil
	})
	var secret corev1.Secret
	must(t, cl.Get(ctx, client.ObjectKey{Namespace: "blue", Name: "legacy"}, &secret))
	secret.Data["token"] = []byte("rotated-disposable-token")
	must(t, cl.Update(ctx, &secret))
	waitFor(t, ctx, "Secret metadata event rolling only the matching runner", func() error {
		d, e := deployment(blue)
		if e != nil {
			return e
		}
		rev := d.Spec.Template.Annotations["krunner.vdccc.github.io/revision"]
		if rev == "" || rev == before {
			return fmt.Errorf("template revision did not change")
		}
		return nil
	})
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, ctx context.Context, step string, check func() error) {
	t.Helper()
	var err error
	for ctx.Err() == nil {
		if err = check(); err == nil {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}
	t.Fatalf("%s: %v (%v)", step, err, ctx.Err())
}

// The optional Helm check exercises the actual packaged roles, not the
// envtest superuser. The admission test itself still requires no Helm binary.
func installRoles(t *testing.T, ctx context.Context, cl client.Client, cfg *rest.Config, helm, image string, extra ...string) *rest.Config {
	t.Helper()
	chart := filepath.Join("..", "..", "charts", "forgejo-krunner-operator")
	args := []string{"template", "krunner", chart, "--namespace", "operator", "--kube-version", "1.33.0",
		"--set-string", "runnerNamespaces[0]=blue", "--set-string", "runnerNamespaces[1]=green",
		"--set-string", "operatorImage=" + image, "--set-string", "pluginImage=" + image, "--set-string", "jobImage=" + image}
	args = append(args, extra...)
	output, err := exec.CommandContext(ctx, helm, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v: %s", err, output)
	}
	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(output), 4096)
	var operatorSA string
	for {
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(obj); err == io.EOF {
			break
		} else {
			must(t, err)
		}
		switch obj.GetKind() {
		case "ServiceAccount":
			operatorSA = obj.GetName()
			must(t, cl.Create(ctx, obj))
		case "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding":
			must(t, cl.Create(ctx, obj))
		}
	}
	if operatorSA == "" {
		t.Fatal("operator ServiceAccount not rendered")
	}
	restricted := rest.CopyConfig(cfg)
	restricted.Impersonate = rest.ImpersonationConfig{
		UserName: "system:serviceaccount:operator:" + operatorSA,
		Groups:   []string{"system:authenticated", "system:serviceaccounts", "system:serviceaccounts:operator"},
	}
	return restricted
}
