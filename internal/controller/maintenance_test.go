package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func hookSpec() releaseSpec {
	return releaseSpec{
		managedPools: managedPools{RunnerPools: []string{}, BuildKitPools: []string{}},
		Mode:         "dynamic", Grants: map[string]string{},
		ForgejoURL: "https://example.invalid/git", Scope: testForgejoScope,
	}
}

func (f *controllerFixture) hookConfig(operation string, installed, desired releaseSpec) MaintenanceConfig {
	f.t.Helper()
	client := f.client.CoreV1().ConfigMaps(testNamespace)
	ctx := f.t.Context()
	cm, err := client.Get(ctx, testRelease+"-grants", metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	data, err := json.Marshal(installed)
	if err != nil {
		f.t.Fatal(err)
	}
	cm.Data["desired.json"] = string(data)
	if _, err := client.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		f.t.Fatal(err)
	}
	file := filepath.Join(f.t.TempDir(), "desired.json")
	data, err = json.Marshal(desired)
	if err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		f.t.Fatal(err)
	}
	f.api.writes = nil
	return MaintenanceConfig{
		Operation: operation, Namespace: testNamespace, Release: testRelease,
		DesiredFile: file, Timeout: time.Minute,
	}
}

func (f *controllerFixture) runHook(ctx context.Context, config MaintenanceConfig) error {
	return Maintenance(ctx, f.client, f.dyn, f.ctrl.jobs, f.ctrl.lifecycle.Registry, config)
}

func TestUpgradeDrainsOnlyRemovedManagedPoolsInOrder(t *testing.T) {
	old := hookSpec()
	old.RunnerPools, old.BuildKitPools = []string{"obsolete", "keep"}, []string{"old"}
	next := hookSpec()
	next.RunnerPools, next.BuildKitPools = []string{"keep"}, []string{"new"}
	external := testRunnerPoolCR(t, "external", "external", testImage("job"), 1, "")
	external.SetAnnotations(nil)
	keep := testRunnerPoolCR(t, "keep", "keep", testImage("job"), 1, "old")
	remove := testRunnerPoolCR(t, "obsolete", "old", testImage("job"), 1, "old")
	builder := testBuildKitPoolCR(t, "old", 1, 1, "8Gi")
	f := newControllerFixture(t, nil, []runtime.Object{external, keep, remove, builder}, nil, nil)
	config := f.hookConfig("pre-upgrade", old, next)
	for range 2 {
		if err := f.runHook(t.Context(), config); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(f.api.writes, []string{"delete runnerpools", "delete buildkitpools"}) {
		t.Fatalf("unexpected upgrade mutations: %v", f.api.writes)
	}
	if f.runnerPool("external").UID != external.GetUID() || f.runnerPool("keep").UID != keep.GetUID() {
		t.Fatal("surviving or external pool replaced during ordinary upgrade")
	}
	if f.maintenanceCM(nil).Data["request"] != "" {
		t.Fatal("upgrade requested a global drain")
	}
}

func TestMaintenanceRejectsExternalDependenciesBeforeMutations(t *testing.T) {
	for _, operation := range []string{"pre-delete", "pre-upgrade"} {
		t.Run(operation, func(t *testing.T) {
			external := testRunnerPoolCR(t, "external", "external", testImage("job"), 1, "")
			external.SetAnnotations(nil)
			owned := testBuildKitPoolCR(t, "old", 1, 1, "8Gi")
			f := newControllerFixture(t, nil, []runtime.Object{owned, external}, nil, nil)
			old := hookSpec()
			old.Mode, old.Grants["external"] = "restricted", "external-jobs"
			old.BuildKitPools = []string{"old"}
			next := old
			if operation == "pre-upgrade" {
				next.Grants, next.BuildKitPools = map[string]string{}, []string{}
			}
			config := f.hookConfig(operation, old, next)
			err := f.runHook(t.Context(), config)
			if !errors.Is(err, core.ErrConflict) || !strings.Contains(err.Error(), "external") || len(f.api.writes) != 0 {
				t.Fatalf("unsafe external dependency handling: error=%v writes=%v", err, f.api.writes)
			}
		})
	}
}

func TestUpgradeRejectsTrustAndGrantChanges(t *testing.T) {
	for reason, change := range map[string]func(*releaseSpec){
		"mode":  func(d *releaseSpec) { d.Mode, d.Grants = "dynamic", map[string]string{} },
		"URL":   func(d *releaseSpec) { d.ForgejoURL += "/changed" },
		"scope": func(d *releaseSpec) { d.Scope = "admin" },
		"grant": func(d *releaseSpec) { d.Grants = map[string]string{"external": "different"} },
	} {
		t.Run(reason, func(t *testing.T) {
			f := newControllerFixture(t, nil, nil, nil, nil)
			old := hookSpec()
			old.Mode, old.Grants["external"] = "restricted", "job-ns"
			next := old
			change(&next)
			config := f.hookConfig("pre-upgrade", old, next)
			if err := f.runHook(t.Context(), config); !errors.Is(err, core.ErrConflict) || len(f.api.writes) != 0 {
				t.Fatalf("configuration accepted: error=%v writes=%v", err, f.api.writes)
			}
		})
	}
}

func TestUnfinalizedPoolWithRuntimeEvidenceBlocksRemoval(t *testing.T) {
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	pool.SetUID("old-pool")
	secret := &v1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: "reservation", Namespace: testNamespace,
		Labels: testIdentity.Labels(kube.RoleRunner, testRunnerPoolName, string(pool.GetUID())),
	}}
	f := newControllerFixture(t, []runtime.Object{secret}, []runtime.Object{pool}, nil, nil)
	old := hookSpec()
	old.RunnerPools = []string{testRunnerPoolName}
	config := f.hookConfig("pre-delete", old, old)
	if err := f.runHook(t.Context(), config); !errors.Is(err, core.ErrPending) || len(f.api.writes) != 0 {
		t.Fatalf("unprotected resources ignored: error=%v writes=%v", err, f.api.writes)
	}
}

func TestHookRetryWaitsForOriginalAcknowledgement(t *testing.T) {
	f := newControllerFixture(t, nil, nil, nil, nil)
	config := f.hookConfig("pre-delete", hookSpec(), hookSpec())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.client.PrependReactor("update", "configmaps", func(a ktesting.Action) (bool, runtime.Object, error) {
		cm := a.(ktesting.UpdateAction).GetObject().(*v1.ConfigMap)
		if cm.Name == testRelease+"-maintenance" && cm.Data["request"] != "" {
			cancel()
		}
		return false, nil, nil
	})
	if err := f.runHook(ctx, config); err == nil {
		t.Fatal("hook succeeded before acknowledgement")
	}
	request := f.maintenanceCM(nil).Data["request"]
	if request == "" {
		t.Fatal("aborted hook did not leave installation quiesced")
	}
	f.reconcile()
	if err := f.runHook(t.Context(), config); err != nil {
		t.Fatal(err)
	}
	if f.maintenanceCM(nil).Data["ack"] != request {
		t.Fatal("retry replaced the outstanding request")
	}
}

func TestConnectivityHookChecksCurrentGenerationAndRemovesRegistration(t *testing.T) {
	const uid = "55555555-5555-4444-8444-888888888888"
	t.Setenv("KRUNNER_TEST_UID", uid)
	p := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, nil, []runtime.Object{p}, nil, nil)
	desired := hookSpec()
	desired.RunnerPools = []string{testRunnerPoolName}
	config := f.hookConfig("test", desired, desired)
	probe := config
	probe.Timeout = 100 * time.Millisecond
	if err := f.runHook(t.Context(), probe); !errors.Is(err, core.ErrPending) || f.forgejo.registrationCount() != 0 {
		t.Fatalf("unreconciled generation reached registration probe: %v", err)
	}

	f.reconcile()
	f.api.writes = nil
	if err := f.runHook(t.Context(), config); err != nil {
		t.Fatal(err)
	}
	if len(f.api.writes) != 0 || f.forgejo.registrationCount() != 1 || len(f.forgejo.runnerNames()) != 0 ||
		!slices.Equal(f.forgejo.deletedIDsSnapshot(), []int64{1001}) {
		t.Fatal("expected exactly one ephemeral round trip and no Kubernetes mutations")
	}

	name := f.forgejo.registrationNames()[0]
	digest := strings.TrimPrefix(name, kube.RunnerRegistrationPrefix)
	want, marker := testIdentity.Registration(uid, digest)
	if name != want || len(digest) != 24 || f.forgejo.descriptionSnapshot()[0] != marker {
		t.Fatal("test registration is not recoverable by installation and test UID")
	}
}

func connectivityFixture(t *testing.T) (*controllerFixture, MaintenanceConfig) {
	t.Helper()
	t.Setenv("KRUNNER_TEST_UID", "55555555-5555-4444-8444-888888888888")
	f := newControllerFixture(t, nil, nil, nil, nil)
	config := f.hookConfig("test", hookSpec(), hookSpec())
	return f, config
}

func TestLostConnectivityResponseRecoveredBySweep(t *testing.T) {
	f, config := connectivityFixture(t)
	f.forgejo.loseRegistration = true
	if err := f.runHook(t.Context(), config); err == nil || f.forgejo.registrationCount() != 1 {
		t.Fatal("lost registration was retried or treated as successful")
	}
	f.reconcile()
	if len(f.forgejo.runnerNames()) != 1 {
		t.Fatal("one inventory cannot prove orphan status")
	}
	f.reconcile()
	if len(f.forgejo.runnerNames()) != 0 || !slices.Equal(f.forgejo.deletedIDsSnapshot(), []int64{1001}) {
		t.Fatal("test registration leaked after two full sweeps")
	}
}

func TestConnectivityHookRejectsReadOnlyToken(t *testing.T) {
	f, config := connectivityFixture(t)
	f.forgejo.denied[http.MethodPost] = true
	if err := f.runHook(t.Context(), config); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("read-only token was not rejected: %v", err)
	}
}

func TestMaintenanceRejectsReplacedPoolBeforeDelete(t *testing.T) {
	p := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, nil, []runtime.Object{p}, nil, nil)
	old := hookSpec()
	old.RunnerPools = []string{testRunnerPoolName}
	config := f.hookConfig("pre-upgrade", old, hookSpec())
	replacement := p.DeepCopy()
	replacement.SetUID("replacement")
	f.dyn.PrependReactor("get", poolapi.RunnerPoolGVR.Resource, func(ktesting.Action) (bool, runtime.Object, error) {
		return true, replacement, nil
	})
	if err := f.runHook(t.Context(), config); !errors.Is(err, core.ErrConflict) || len(f.api.writes) != 0 {
		t.Fatalf("replacement was eligible for deletion: %v", err)
	}
}
