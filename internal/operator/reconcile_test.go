package operator

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	api "github.com/vdccc/forgejo-krunner/api/v1alpha1"
	"github.com/vdccc/forgejo-krunner/internal/operator/buildkit"
	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type assigning struct{ client.Client }

func (a assigning) Create(ctx context.Context, o client.Object, opts ...client.CreateOption) error {
	o.SetUID(types.UID("uid-" + o.GetName()))
	return a.Client.Create(ctx, o, opts...)
}

const uuid = "ecab599a-963f-4dc8-8cf0-17d43405de0d"

type fixture struct {
	*Reconciler
	t     *testing.T
	ctx   context.Context
	req   ctrl.Request
	names workload.Names
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	i := &api.ForgejoInstance{ObjectMeta: metav1.ObjectMeta{Name: "forge", UID: "instance-uid"},
		Spec: api.ForgejoInstanceSpec{BaseURL: "https://forgejo.example", Grants: []api.RepositoryGrant{{Repository: "team/project", Namespaces: []string{"team"}, ExistingRunners: []api.ExistingRunnerGrant{{Namespace: "team", SecretName: "old", UUID: uuid}}, APITokenSecretName: "api"}}}}
	f := &api.ForgejoRunner{ObjectMeta: metav1.ObjectMeta{Name: "ci", Namespace: "team", UID: "runner-uid", Generation: 1}, Spec: api.ForgejoRunnerSpec{InstanceRef: i.Name, Repository: "team/project", Registration: api.RegistrationSpec{ExistingSecret: &api.ExistingSecretRef{Name: "old"}}}}
	token := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "old", Namespace: "team", UID: "user"}, Data: map[string][]byte{"uuid": []byte(uuid), "token": []byte("private-runner-token")}}
	c := assigning{fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(f).WithObjects(i, f, token).Build()}
	return &fixture{Reconciler: &Reconciler{Client: c, Reader: c, RunnerNamespaces: []string{"team"}, CredentialNamespace: "operator", PluginImage: "pinned-plugin", JobImage: "pinned-job"}, t: t, ctx: t.Context(), req: ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f)}, names: workload.NamesFor(f.Namespace, f.Name, f.UID)}
}

func (x *fixture) must(err error) {
	x.t.Helper()
	if err != nil {
		x.t.Fatal(err)
	}
}
func (x *fixture) run() *api.ForgejoRunner {
	x.t.Helper()
	_, err := x.Reconcile(x.ctx, x.req)
	x.must(err)
	f := new(api.ForgejoRunner)
	x.must(x.Get(x.ctx, x.req.NamespacedName, f))
	return f
}
func (x *fixture) instance() *api.ForgejoInstance {
	i := new(api.ForgejoInstance)
	x.must(x.Get(x.ctx, client.ObjectKey{Name: "forge"}, i))
	return i
}
func (x *fixture) deployment() *appsv1.Deployment {
	d := new(appsv1.Deployment)
	x.must(x.Get(x.ctx, client.ObjectKey{Name: x.names.Runner, Namespace: "team"}, d))
	return d
}

func TestExistingRollAndRevoke(t *testing.T) {
	x := newFixture(t)
	x.run()
	f := x.run()
	if f.Status.Registration == nil || f.Status.Registration.UUID != uuid || f.Status.JobNamespaceUID == "" {
		t.Fatalf("missing identity or namespace: %+v", f.Status)
	}
	d := x.deployment()
	d.Status.AvailableReplicas = 1
	d.Status.UpdatedReplicas = 1
	d.Status.ObservedGeneration = d.Generation
	x.must(x.Status().Update(x.ctx, d))
	if f = x.run(); !meta.IsStatusConditionTrue(f.Status.Conditions, "Ready") {
		t.Fatal(f.Status)
	}
	before := x.deployment().Spec.Template.Annotations
	var sec corev1.Secret
	x.must(x.Get(x.ctx, client.ObjectKey{Namespace: "team", Name: "old"}, &sec))
	sec.Data["token"] = []byte("updated")
	x.must(x.Update(x.ctx, &sec))
	x.run()
	if fmt.Sprint(before) == fmt.Sprint(x.deployment().Spec.Template.Annotations) {
		t.Fatal("changed external token did not roll daemon")
	}
	i := x.instance()
	i.Spec.Grants = nil
	x.must(x.Update(x.ctx, i))
	x.run()
	if *x.deployment().Spec.Replicas != 0 {
		t.Fatal("revocation left daemon running")
	}
	f = x.run()
	if meta.FindStatusCondition(f.Status.Conditions, "Ready").Reason != "ScopeDenied" {
		t.Fatal(f.Status)
	}
	if !apierrors.IsNotFound(x.Get(x.ctx, client.ObjectKey{Namespace: x.names.Jobs, Name: "job-manager"}, &rbacv1.RoleBinding{})) {
		t.Fatal("revocation retained job manager")
	}
	x.must(x.Delete(x.ctx, f))
	for range 4 {
		_, err := x.Reconcile(x.ctx, x.req)
		x.must(err)
	}
	if !apierrors.IsNotFound(x.Get(x.ctx, x.req.NamespacedName, &api.ForgejoRunner{})) {
		t.Fatal("finalizer not removed")
	}
	x.must(x.Get(x.ctx, client.ObjectKey{Namespace: "team", Name: "old"}, &sec))
	if string(sec.Data["token"]) != "updated" {
		t.Fatal("operator changed existing Secret")
	}
}

func TestDenyBeforeProvisioning(t *testing.T) {
	x := newFixture(t)
	f := x.run()
	f.Spec.Repository = "other/project"
	x.must(x.Update(x.ctx, f))
	if reason := meta.FindStatusCondition(x.run().Status.Conditions, "Ready").Reason; reason != "ScopeDenied" {
		t.Fatal(reason)
	}
	if !apierrors.IsNotFound(x.Get(x.ctx, client.ObjectKey{Name: x.names.Jobs}, &corev1.Namespace{})) {
		t.Fatal("created namespace for unauthorized repository")
	}
}

func TestCannotTakeOverNamespace(t *testing.T) {
	x := newFixture(t)
	x.must(x.Create(x.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: x.names.Jobs}}))
	x.run()
	if reason := meta.FindStatusCondition(x.run().Status.Conditions, "Ready").Reason; reason != "OwnershipConflict" {
		t.Fatal(reason)
	}
}

func TestManagedIdentity(t *testing.T) {
	for _, mode := range []string{"normal", "lost-response", "rejected", "delete", "instance-first", "offline"} {
		t.Run(mode, func(t *testing.T) {
			x := newFixture(t)
			var creates, deletes, calls atomic.Int32
			var offline atomic.Bool
			var marker atomic.Value
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if offline.Load() {
					http.Error(w, "do-not-echo", http.StatusServiceUnavailable)
					return
				}
				if r.Header.Get("Authorization") != "token api-only" {
					t.Error("wrong credential")
					w.WriteHeader(401)
					return
				}
				switch {
				case r.Method == "POST":
					var body struct{ Description string }
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					creates.Add(1)
					marker.Store(body.Description)
					var current api.ForgejoRunner
					if err := x.Get(r.Context(), x.req.NamespacedName, &current); err != nil || current.Status.Registration == nil || current.Status.Registration.Attempt != body.Description {
						t.Error("POST without durable intent")
					}
					if mode == "rejected" {
						w.WriteHeader(403)
						return
					}
					if mode == "lost-response" {
						w.WriteHeader(503)
						return
					}
					w.WriteHeader(201)
					fmt.Fprintf(w, `{"id":42,"uuid":%q,"token":"private-runner-token"}`, uuid)
				case r.Method == "DELETE":
					deletes.Add(1)
					w.WriteHeader(204)
				case strings.HasSuffix(r.URL.Path, "/runners/42"):
					fmt.Fprintf(w, `{"id":42,"uuid":%q,"repo_id":12,"description":%q}`, uuid, marker.Load())
				case strings.HasSuffix(r.URL.Path, "/runners"):
					if mode == "lost-response" && creates.Load() > deletes.Load() {
						w.Header().Set("X-Total-Count", "1")
						fmt.Fprintf(w, `[{"id":42,"uuid":%q,"repo_id":12,"description":%q}]`, uuid, marker.Load())
						return
					}
					fmt.Fprint(w, "[]")
				default:
					fmt.Fprint(w, `{"id":12}`)
				}
			}))
			defer server.Close()
			i := x.instance()
			i.Spec.BaseURL = server.URL
			i.Spec.CAConfigMapName = "ca"
			x.must(x.Update(x.ctx, i))
			x.must(x.Create(x.ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "operator", Name: "ca"}, Data: map[string]string{"ca.crt": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))}}))
			x.must(x.Create(x.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "operator", Name: "api"}, Data: map[string][]byte{"token": []byte("api-only")}}))
			f := x.run()
			f.Spec.Registration = api.RegistrationSpec{Managed: true}
			x.must(x.Update(x.ctx, f))
			for range 4 {
				f = x.run()
			}
			if creates.Load() != 1 || deletes.Load() != 0 {
				t.Fatalf("unexpected API calls: %d / %d", creates.Load(), deletes.Load())
			}
			b, _ := json.Marshal(f.Status)
			if strings.Contains(string(b), "private-runner-token") || strings.Contains(string(b), "api-only") {
				t.Fatal("credentials in status")
			}
			if mode == "rejected" {
				if f.Status.Registration != nil || meta.FindStatusCondition(f.Status.Conditions, "Ready").Reason != "RegistrationRejected" {
					t.Fatal(f.Status)
				}
				return
			}
			if mode == "lost-response" {
				if meta.FindStatusCondition(f.Status.Conditions, "Ready").Reason != "RegistrationUncertain" {
					t.Fatal(f.Status)
				}
				f.Spec.CredentialRevision++
				x.must(x.Update(x.ctx, f))
				x.run()
				if deletes.Load() != 1 || creates.Load() != 1 {
					t.Fatal("ambiguous registration must be verified and retired first")
				}
				x.run()
				if creates.Load() != 2 {
					t.Fatal("missing replacement attempt")
				}
				return
			}
			if f.Status.Registration.RunnerID != 42 {
				t.Fatal(f.Status)
			}
			deleting := mode == "delete" || mode == "instance-first" || mode == "offline"
			before := calls.Load()
			if deleting {
				if mode == "instance-first" {
					x.must(x.Delete(x.ctx, i))
				}
				offline.Store(mode == "offline")
				x.must(x.Delete(x.ctx, f))
			} else {
				f.Spec.CredentialRevision++
				x.must(x.Update(x.ctx, f))
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "draining", Labels: workload.Labels(f.UID)}}
			pod.Finalizers = []string{"example.org/fake-termination"}
			x.must(x.Create(x.ctx, pod))
			x.must(x.Delete(x.ctx, pod))
			x.run()
			x.run()
			if deletes.Load() != 0 || *x.deployment().Spec.Replicas != 0 {
				t.Fatal("must drain before revoking")
			}
			x.must(x.Get(x.ctx, client.ObjectKeyFromObject(pod), pod))
			pod.Finalizers = nil
			x.must(x.Update(x.ctx, pod))
			f = x.run()
			if deleting {
				if calls.Load() != before || f.Status.Registration == nil || f.Status.Registration.RunnerID != 42 {
					t.Fatal("lost the journal or contacted Forgejo before local cleanup")
				}
				for _, obj := range []client.Object{
					&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: x.names.Jobs}},
					&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: f.Namespace, Name: f.Status.Registration.CredentialSecretName}},
					&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: f.Namespace, Name: x.names.Runner}},
					&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: x.names.Jobs, Name: "job-manager"}},
				} {
					if !apierrors.IsNotFound(x.Get(x.ctx, client.ObjectKeyFromObject(obj), obj)) {
						t.Fatalf("local resource still present: %T", obj)
					}
				}
				if mode != "delete" {
					f = x.run()
					ready := meta.FindStatusCondition(f.Status.Conditions, "Ready")
					if ready.Reason != "CleanupBlocked" || strings.Contains(ready.Message, "do-not-echo") || f.Status.Registration == nil {
						t.Fatal("need actionable redacted cleanup status and durable journal")
					}
					offline.Store(false)
				}
				if mode == "instance-first" {
					i = &api.ForgejoInstance{ObjectMeta: metav1.ObjectMeta{Name: "forge"}, Spec: i.Spec}
					x.must(x.Create(x.ctx, i))
					x.run()
					i.Annotations = map[string]string{orphanAnnotation: "other-runner-uid"}
					x.must(x.Update(x.ctx, i))
					x.run()
					i.Annotations[orphanAnnotation] = string(f.UID)
					i.Spec.BaseURL = "https://different.invalid"
					x.must(x.Update(x.ctx, i))
					x.run()
					i.Spec.BaseURL = f.Status.BaseURL
					x.must(x.Update(x.ctx, i))
					_, err := x.Reconcile(x.ctx, x.req)
					x.must(err)
					if calls.Load() != before || !apierrors.IsNotFound(x.Get(x.ctx, x.req.NamespacedName, &api.ForgejoRunner{})) {
						t.Fatal("replacement instance may only acknowledge manual cleanup")
					}
					return
				}
				for range 4 {
					_, err := x.Reconcile(x.ctx, x.req)
					x.must(err)
				}
				if !apierrors.IsNotFound(x.Get(x.ctx, x.req.NamespacedName, &api.ForgejoRunner{})) || creates.Load() != 1 || deletes.Load() != 1 {
					t.Fatal("failed managed cleanup")
				}
				return
			}
			if deletes.Load() != 1 {
				t.Fatal("did not deregister after drain")
			}
			x.run()
			if creates.Load() != 2 {
				t.Fatal("no replacement identity")
			}
		})
	}
}

func TestRetainBuilderClaim(t *testing.T) {
	x := newFixture(t)
	f := x.run()
	s := state{Reconciler: x.Reconciler, reader: x.Client, ctx: x.ctx, runner: f, builder: buildkit.Config{Namespace: x.names.Builder, JobsNamespace: x.names.Jobs, PKINamespace: "operator", OwnerUID: string(f.UID)}}
	s.EnableBuildKit = true
	f.Status.BuildKit = &api.BuildKitSpec{RetainCache: true}
	ns := buildkit.Namespace(s.builder)
	x.must(x.Create(x.ctx, ns))
	f.Status.BuilderNamespaceUID = ns.UID
	x.must(s.applyAll(buildkit.Infrastructure(s.builder)))
	x.must(s.apply(buildkit.Deployment(s.builder, "rev", 1)))
	x.must(s.apply(&corev1.Secret{ObjectMeta: s.ownedMeta(ns.Name, buildkit.ServerDestinationName(s.builder))}))
	if err := s.quarantine(s.builder, false); err == nil {
		t.Fatal("expected wait while scaling revoked builder")
	}
	x.must(s.quarantine(s.builder, false))
	var d appsv1.Deployment
	x.must(x.Get(x.ctx, client.ObjectKey{Namespace: ns.Name, Name: "buildkit"}, &d))
	if *d.Spec.Replicas != 0 {
		t.Fatal("revoked builder still running")
	}
	f.Status.BuilderNamespaceUID = "replaced"
	if s.removeBuilder() == nil {
		t.Fatal("cleanup failed to reject a replaced namespace")
	}
	f.Status.BuilderNamespaceUID = ns.UID
	x.must(s.removeBuilder())
	key := client.ObjectKey{Namespace: ns.Name, Name: "buildkit"}
	x.must(x.Get(x.ctx, key, &corev1.PersistentVolumeClaim{}))
	var policy netv1.NetworkPolicy
	x.must(x.Get(x.ctx, key, &policy))
	if len(policy.Spec.Ingress)+len(policy.Spec.Egress) != 0 || len(policy.Spec.PolicyTypes) != 2 {
		t.Fatal("retained namespace not quarantined")
	}
	x.must(x.Get(x.ctx, client.ObjectKey{Name: ns.Name}, &corev1.Namespace{}))
	if !apierrors.IsNotFound(x.Get(x.ctx, key, &appsv1.Deployment{})) {
		t.Fatal("builder retained")
	}
}

func TestCrashBeforeNamespaceCheckpoint(t *testing.T) {
	x := newFixture(t)
	f := x.run()
	ns := workload.JobNamespace(workload.Config{Names: x.names, OwnerUID: f.UID})
	x.must(x.Create(x.ctx, ns))
	x.must(x.Delete(x.ctx, f))
	for range 4 {
		_, err := x.Reconcile(x.ctx, x.req)
		x.must(err)
	}
	if !apierrors.IsNotFound(x.Get(x.ctx, client.ObjectKeyFromObject(ns), &corev1.Namespace{})) {
		t.Fatal("namespace leaked after interrupted creation")
	}
}

func TestDuplicateExistingIdentity(t *testing.T) {
	x := newFixture(t)
	x.run()
	f := x.run()
	duplicate := &api.ForgejoRunner{ObjectMeta: metav1.ObjectMeta{Name: "duplicate", Namespace: "team"}, Spec: f.Spec}
	x.must(x.Create(x.ctx, duplicate))
	x.req.NamespacedName = client.ObjectKeyFromObject(duplicate)
	x.run()
	if reason := meta.FindStatusCondition(x.run().Status.Conditions, "Ready").Reason; reason != "IdentityInUse" {
		t.Fatal(reason)
	}
	other := workload.NamesFor(duplicate.Namespace, duplicate.Name, duplicate.UID)
	if !apierrors.IsNotFound(x.Get(x.ctx, client.ObjectKey{Name: other.Jobs}, &corev1.Namespace{})) {
		t.Fatal("allocated job resources before claiming the identity")
	}
	if *x.deployment().Spec.Replicas != 1 {
		t.Fatal("conflict stopped original runner")
	}
	x.must(x.Delete(x.ctx, duplicate))
	for range 4 {
		_, err := x.Reconcile(x.ctx, x.req)
		x.must(err)
	}
	var claim corev1.ConfigMap
	x.must(x.Get(x.ctx, client.ObjectKey{Namespace: "operator", Name: f.Status.Registration.ClaimName}, &claim))
	if claim.Labels[workload.OwnerLabel] != string(f.UID) {
		t.Fatal("competing CR modified original claim")
	}
}

func TestRepairDrift(t *testing.T) {
	x := newFixture(t)
	x.run()
	x.run()
	d := x.deployment()
	d.Spec.Template.Spec.Containers[0].Image = "unexpected"
	x.must(x.Update(x.ctx, d))
	var policy netv1.NetworkPolicy
	key := client.ObjectKey{Namespace: x.names.Jobs, Name: "jobs"}
	x.must(x.Get(x.ctx, key, &policy))
	policy.Spec.Egress = []netv1.NetworkPolicyEgressRule{{}}
	x.must(x.Update(x.ctx, &policy))
	x.run()
	if x.deployment().Spec.Template.Spec.Containers[0].Image == "unexpected" {
		t.Fatal("image drift not repaired")
	}
	x.must(x.Get(x.ctx, key, &policy))
	if len(policy.Spec.Egress) == 0 || len(policy.Spec.Egress[0].To) == 0 {
		t.Fatal("egress drift not repaired")
	}
}

func TestImportPreflight(t *testing.T) {
	x := newFixture(t)
	x.EnableBuildKit = true
	i := x.instance()
	i.Spec.Grants[0].AllowBuildKit = true
	x.must(x.Update(x.ctx, i))
	f := x.run()
	f.Spec.BuildKit = &api.BuildKitSpec{}
	x.must(x.Update(x.ctx, f))
	key := client.ObjectKey{Namespace: f.Namespace, Name: "old"}
	var secret corev1.Secret
	x.must(x.Get(x.ctx, key, &secret))
	for _, data := range []map[string][]byte{
		{"token": []byte(" ")},
		{"token": []byte("valid"), "uuid": []byte("wrong")},
		{"token": []byte("valid"), "uuid": {}},
	} {
		secret.Data = data
		x.must(x.Update(x.ctx, &secret))
		f = x.run()
		if meta.FindStatusCondition(f.Status.Conditions, "Ready").Reason != "InvalidCredentials" || f.Status.Registration != nil {
			t.Fatal("invalid import accepted")
		}
		for _, ns := range []string{x.names.Jobs, x.names.Builder} {
			if !apierrors.IsNotFound(x.Get(x.ctx, client.ObjectKey{Name: ns}, &corev1.Namespace{})) {
				t.Fatalf("allocated %s before verifying identity", ns)
			}
		}
	}
	secret.Data = map[string][]byte{"token": []byte("valid")}
	x.must(x.Update(x.ctx, &secret))
	f.Spec.BuildKit = nil
	x.must(x.Update(x.ctx, f))
	if f = x.run(); f.Status.Registration == nil || f.Status.Registration.UUID != uuid {
		t.Fatal("token-only import did not use the administrator-approved UUID")
	}
}

func TestRetentionAtDelete(t *testing.T) {
	x := newFixture(t)
	x.EnableBuildKit = true
	f := x.run()
	cfg := buildkit.Config{Namespace: x.names.Builder, PKINamespace: "operator", OwnerUID: string(f.UID), JobsNamespace: x.names.Jobs}
	ns := buildkit.Namespace(cfg)
	x.must(x.Create(x.ctx, ns))
	for _, obj := range buildkit.Infrastructure(cfg) {
		x.must(x.Create(x.ctx, obj))
	}
	f.Status.BuilderNamespace, f.Status.BuilderNamespaceUID = ns.Name, ns.UID
	f.Status.BuildKit = &api.BuildKitSpec{}
	x.must(x.Status().Update(x.ctx, f))
	// No reconciliation between enabling retention, suspending, and deleting.
	f.Spec.BuildKit = &api.BuildKitSpec{RetainCache: true}
	f.Spec.Suspend = true
	x.must(x.Update(x.ctx, f))
	x.must(x.Delete(x.ctx, f))
	for range 3 {
		_, err := x.Reconcile(x.ctx, x.req)
		x.must(err)
	}
	if !apierrors.IsNotFound(x.Get(x.ctx, x.req.NamespacedName, &api.ForgejoRunner{})) {
		t.Fatal("failed to finish retained deletion")
	}
	x.must(x.Get(x.ctx, client.ObjectKey{Name: ns.Name}, ns))
	x.must(x.Get(x.ctx, client.ObjectKey{Namespace: ns.Name, Name: "buildkit"}, &corev1.PersistentVolumeClaim{}))
}

func TestManagedBuilderPreflight(t *testing.T) {
	x := newFixture(t)
	x.EnableBuildKit = true
	i := x.instance()
	i.Spec.Grants[0].AllowBuildKit = true
	x.must(x.Update(x.ctx, i))
	f := x.run()
	f.Spec.Registration = api.RegistrationSpec{Managed: true}
	f.Spec.BuildKit = &api.BuildKitSpec{}
	x.must(x.Update(x.ctx, f))
	f = x.run()
	if meta.FindStatusCondition(f.Status.Conditions, "Ready").Reason != "InvalidAPICredential" || f.Status.Registration != nil || f.Status.JobNamespaceUID != "" || f.Status.BuilderNamespaceUID != "" {
		t.Fatal("allocated resources before checking the administrator API Secret")
	}
}

func TestTerminatingJobsNeverRecreatePolicy(t *testing.T) {
	x := newFixture(t)
	x.run()
	f := x.run()
	var ns corev1.Namespace
	x.must(x.Get(x.ctx, client.ObjectKey{Name: x.names.Jobs}, &ns))
	ns.Finalizers = []string{"example.org/simulate-gc"}
	x.must(x.Update(x.ctx, &ns))
	x.must(x.Delete(x.ctx, f))
	x.run() // drain
	x.run() // request namespace deletion
	key := client.ObjectKey{Namespace: ns.Name, Name: "jobs"}
	var policy netv1.NetworkPolicy
	x.must(x.Get(x.ctx, key, &policy))
	if len(policy.Spec.Egress)+len(policy.Spec.Ingress) != 0 || len(policy.Spec.PolicyTypes) != 2 {
		t.Fatal("live job network not quarantined")
	}
	x.must(x.Delete(x.ctx, &policy))
	f = x.run()
	if meta.FindStatusCondition(f.Status.Conditions, "Ready").Reason != "DeletingNamespace" || !apierrors.IsNotFound(x.Get(x.ctx, key, &policy)) {
		t.Fatal("must not recreate a policy while the job namespace is terminating")
	}
}
