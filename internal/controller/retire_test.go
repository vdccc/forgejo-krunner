package controller

import (
	"errors"
	"slices"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func (f *controllerFixture) terminatePool(gvr schema.GroupVersionResource, name string) {
	f.t.Helper()
	client := f.dyn.Resource(gvr).Namespace(testNamespace)
	ctx := f.t.Context()
	u, err := client.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	u.SetDeletionTimestamp(new(metav1.Now()))
	if _, err := client.Update(ctx, u, metav1.UpdateOptions{}); err != nil {
		f.t.Fatal(err)
	}
}

func TestFinalizerBeforeProvisioning(t *testing.T) {
	for _, resource := range []string{"runnerpools", "buildkitpools"} {
		t.Run(resource, func(t *testing.T) {
			runner := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "cache")
			builder := testBuildKitPoolCR(t, "cache", 1, 1, "8Gi")
			f := newControllerFixture(t, nil, []runtime.Object{runner, builder}, []fixtureJob{waitingJob(2)}, nil)
			f.api.denied["patch "+resource] = true
			if err := f.ctrl.ReconcileOnce(t.Context()); err == nil {
				t.Fatal("denied finalizer should block provisioning")
			}
			for _, action := range f.client.Actions() {
				if action.GetVerb() == "create" {
					t.Fatalf("created %s before establishing cleanup", action.GetResource().Resource)
				}
			}
			requireNoDispatch(t, f)
		})
	}
}

func TestFinalizerNeverAppliedAfterDeletion(t *testing.T) {
	p := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	p.SetDeletionTimestamp(new(metav1.Now()))
	f := newControllerFixture(t, nil, []runtime.Object{p}, []fixtureJob{waitingJob(2)}, nil)
	f.reconcile()
	if len(f.runnerPool(testRunnerPoolName).Finalizers) != 0 {
		t.Fatal("unfinalized deleting pool was adopted")
	}
	requireNoDispatch(t, f)
}

func TestRunnerRetirementWaitsForClaimAndPreservesOtherFinalizers(t *testing.T) {
	p := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	p.SetFinalizers([]string{"example.org/other"})
	job := waitingJob(10)
	f := newControllerFixture(t, nil, []runtime.Object{p}, []fixtureJob{job}, nil)
	f.reconcile()
	runner := f.runnerPods()[0]
	f.seedJob(&runner)
	job.Status = "running"
	f.setJobs(job)
	f.terminatePool(poolapi.RunnerPoolGVR, testRunnerPoolName)
	f.reconcile()
	f.reconcile()
	if len(f.runnerPods()) != 1 || !retiring(f.runnerPool(testRunnerPoolName)) || len(f.forgejo.runnerNames()) != 1 {
		t.Fatal("claimed work or finalizer lost during drain")
	}
	job.Status = "completed"
	f.setJobs(job)
	for range 4 {
		f.reconcile()
	}
	if len(f.runnerPods()) != 0 || len(f.forgejo.runnerNames()) != 0 ||
		!slices.Equal(f.runnerPool(testRunnerPoolName).Finalizers, []string{"example.org/other"}) {
		t.Fatal("runner drain did not complete independently of the unrelated finalizer")
	}
	if _, err := f.client.CoreV1().Namespaces().Get(t.Context(), testJobNamespace, metav1.GetOptions{}); err != nil {
		t.Fatalf("job namespace was not retained: %v", err)
	}
	_, err := f.client.CoreV1().ServiceAccounts(testNamespace).Get(t.Context(), kube.RunnerServiceAccount(testRunnerPoolName), metav1.GetOptions{})
	requireNotFound(t, "runner service account", err)
}

func TestRunnerRetirementRetriesAfterGrantCleanupFailure(t *testing.T) {
	p := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, nil, []runtime.Object{p}, nil, nil)
	f.reconcile()
	f.terminatePool(poolapi.RunnerPoolGVR, testRunnerPoolName)
	f.api.denied["delete rolebindings"] = true
	if err := f.ctrl.ReconcileOnce(t.Context()); err == nil || !retiring(f.runnerPool(testRunnerPoolName)) {
		t.Fatal("failed grant cleanup released finalizer")
	}
	f.api.denied["delete rolebindings"] = false
	f.reconcile()
	if retiring(f.runnerPool(testRunnerPoolName)) {
		t.Fatal("drain did not resume after interruption")
	}
}

func TestBuilderRetirementPreservesClaimsUntilWorkerDisappears(t *testing.T) {
	ctx := t.Context()
	p := testBuildKitPoolCR(t, "cache", 1, 1, "8Gi")
	f := newControllerFixture(t, nil, []runtime.Object{p}, nil, nil)
	f.reconcile()
	name := kube.ShardName("cache", 0)
	f.readyShard(name)
	f.terminatePool(poolapi.BuildKitPoolGVR, "cache")
	f.reconcile()
	f.reconcile()
	if !retiring(f.buildkitPool("cache")) {
		t.Fatal("removed finalizer while worker Pod remained")
	}
	client := f.client.CoreV1()
	if _, err := client.Services(testNamespace).Get(ctx, name, metav1.GetOptions{}); err != nil {
		t.Fatalf("removed Service before worker: %v", err)
	}
	if err := client.Pods(testNamespace).Delete(ctx, name+"-worker", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	f.reconcile()
	f.reconcile()
	if retiring(f.buildkitPool("cache")) {
		t.Fatal("drained builder still holds finalizer")
	}
	if _, err := client.PersistentVolumeClaims(testNamespace).Get(ctx, name, metav1.GetOptions{}); err != nil {
		t.Fatalf("retained cache lost: %v", err)
	}
	if _, err := client.Secrets(testNamespace).Get(ctx, certificates.BuildKitCASecret, metav1.GetOptions{}); err != nil {
		t.Fatalf("shared CA lost on ordinary pool deletion: %v", err)
	}
}

func (f *controllerFixture) maintenanceCM(data map[string]string) *v1.ConfigMap {
	f.t.Helper()
	client := f.client.CoreV1().ConfigMaps(testNamespace)
	cm, err := client.Get(f.t.Context(), testRelease+"-maintenance", metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	if data != nil {
		cm.Data = data
		if _, err := client.Update(f.t.Context(), cm, metav1.UpdateOptions{}); err != nil {
			f.t.Fatal(err)
		}
	}
	return cm
}

func TestAcknowledgeRequiresCompleteInventoryAndOwnedTrust(t *testing.T) {
	ctx := t.Context()
	trust := &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: testRelease + "-trust", Namespace: testNamespace}}
	f := newControllerFixture(t, []runtime.Object{trust}, nil, nil, nil)
	f.maintenanceCM(map[string]string{"operation": "pre-delete", "request": "first"})
	if _, err := f.ctrl.certs.EnsureCA(ctx, false); err != nil {
		t.Fatal(err)
	}
	f.api.denied["list deployments"] = true
	if err := f.ctrl.ReconcileOnce(ctx); err == nil || f.maintenanceCM(nil).Data["ack"] != "" {
		t.Fatal("incomplete inventory produced an ack")
	}
	if _, err := f.client.CoreV1().Secrets(testNamespace).Get(ctx, certificates.BuildKitCASecret, metav1.GetOptions{}); err != nil {
		t.Fatalf("CA removed without inventory: %v", err)
	}
	f.api.denied["list deployments"] = false
	if err := f.ctrl.ReconcileOnce(ctx); !errors.Is(err, core.ErrConflict) || f.maintenanceCM(nil).Data["ack"] != "" {
		t.Fatal("foreign trust bundle was accepted or removed")
	}
	client := f.client.CoreV1().ConfigMaps(testNamespace)
	live, err := client.Get(ctx, trust.Name, metav1.GetOptions{})
	if err != nil || live.UID != trust.UID {
		t.Fatalf("foreign trust bundle changed: %v", err)
	}
	live.Labels = testIdentity.Labels(kube.RoleController, "", "")
	if _, err := client.Update(ctx, live, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.reconcile()
	if f.maintenanceCM(nil).Data["ack"] != "first" {
		t.Fatal("missing cleanup acknowledgement")
	}
	_, err = client.Get(ctx, trust.Name, metav1.GetOptions{})
	requireNotFound(t, "control trust", err)
	_, err = f.client.CoreV1().Secrets(testNamespace).Get(ctx, certificates.BuildKitCASecret, metav1.GetOptions{})
	requireNotFound(t, "installation CA", err)
}

func TestQuiescedControllerNeverProvisionsNewExternalPool(t *testing.T) {
	p := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	p.SetAnnotations(nil)
	f := newControllerFixture(t, nil, []runtime.Object{p}, []fixtureJob{waitingJob(1)}, nil)
	f.maintenanceCM(map[string]string{"operation": "pre-delete", "request": "first"})
	f.reconcile()
	if len(f.runnerPool(testRunnerPoolName).Finalizers) != 0 || f.maintenanceCM(nil).Data["ack"] != "" {
		t.Fatal("external pool was adopted during teardown or omitted from cleanup gate")
	}
	_, err := f.client.CoreV1().Namespaces().Get(t.Context(), testJobNamespace, metav1.GetOptions{})
	requireNotFound(t, "job namespace", err)
	requireNoDispatch(t, f)
}

func TestBuilderRetirementRejectsStaleEmptyConsumerCache(t *testing.T) {
	ctx := t.Context()
	p := testBuildKitPoolCR(t, "cache", 1, 1, "8Gi")
	f := newControllerFixture(t, nil, []runtime.Object{p}, nil, nil)
	f.reconcile()
	f.terminatePool(poolapi.BuildKitPoolGVR, "cache")
	state, err := f.ctrl.readPools(ctx)
	if err != nil {
		t.Fatal(err)
	}
	labels := testIdentity.Labels(kube.RoleRunner, "old", "runner-uid")
	labels[kube.BuildKitPoolLabel] = "cache"
	consumer := &v1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "runner-secret", Namespace: testNamespace, Labels: labels}}
	if _, err := f.client.CoreV1().Secrets(testNamespace).Create(ctx, consumer, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := f.ctrl.retire(ctx, state, nil); !errors.Is(err, core.ErrPending) {
		t.Fatalf("missed live cache consumer: %v", err)
	}
	deployments := f.client.AppsV1().Deployments(testNamespace)
	if _, err := deployments.Get(ctx, kube.ShardName("cache", 0), metav1.GetOptions{}); err != nil {
		t.Fatalf("retired a builder with an outstanding reservation: %v", err)
	}
}
