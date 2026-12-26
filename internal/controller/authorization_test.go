package controller

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestTrustPropagation(t *testing.T) {
	srv := httptest.NewTLSServer(nil)
	t.Cleanup(srv.Close)
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	cm := &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "private-ca", Namespace: testNamespace},
		Data: map[string]string{profile.KeyCA: string(cert), "other": "do-not-project"}}
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, []runtime.Object{cm}, []runtime.Object{pool}, []fixtureJob{waitingJob(1)}, nil)
	path := filepath.Join(t.TempDir(), profile.KeyCA)
	f.ctrl.config.ForgejoCAFile, f.ctrl.config.ForgejoCAConfigMap = path, cm.Name
	if err := f.ctrl.ReconcileOnce(t.Context()); !errors.Is(err, core.ErrUnavailable) {
		t.Fatalf("missing CA projection: %v", err)
	}
	requireNoDispatch(t, f)
	if err := os.WriteFile(path, cert, 0600); err != nil {
		t.Fatal(err)
	}
	f.reconcile()
	for _, ns := range []string{testNamespace, testJobNamespace} {
		configs := f.client.CoreV1().ConfigMaps(ns)
		bundle, err := configs.Get(t.Context(), testRelease+"-trust", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		data := bundle.Data[profile.KeyCA]
		if len(bundle.Data) != 1 || len(data) <= len(cert) || !strings.HasSuffix(data, string(cert)) {
			t.Fatalf("incorrect trust bundle in %s", ns)
		}
	}
	pods := f.runnerPods()
	if len(pods) != 1 {
		t.Fatal("trusted installation did not dispatch")
	}
	container := pods[0].Spec.Containers[0]
	requireMountPath(t, "runner", container.VolumeMounts, "/etc/krunner/trust", true)
}

type pausedDuringRegistration struct {
	core.RunnerRegistry
	f *controllerFixture
}

func (r pausedDuringRegistration) Register(ctx context.Context, name, marker string) (core.Registration, error) {
	reg, err := r.RunnerRegistry.Register(ctx, name, marker)
	if err != nil {
		return reg, err
	}
	p := r.f.runnerPool(testRunnerPoolName)
	p.Generation++
	p.Spec.Paused = true
	u, err := poolapi.RunnerPoolToUnstructured(p)
	if err != nil {
		return reg, err
	}
	_, err = r.f.dyn.Resource(poolapi.RunnerPoolGVR).Namespace(testNamespace).Update(ctx, u, metav1.UpdateOptions{})
	return reg, err
}

func TestGenerationFenceAfterRegistration(t *testing.T) {
	pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
	f := newControllerFixture(t, nil, []runtime.Object{pool}, []fixtureJob{waitingJob(1)}, nil)
	life := &f.ctrl.lifecycle
	life.Registry = pausedDuringRegistration{life.Registry, f}
	err := f.ctrl.ReconcileOnce(t.Context())
	if !errors.Is(err, core.ErrConflict) || len(f.runnerPods()) != 0 || f.forgejo.registrationCount() != 1 {
		t.Fatalf("stale pool was not fenced: %v", err)
	}
}
