package kube

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

type reservationFixture struct {
	client *fake.Clientset
	store  *Store
	pool   LaunchInputs
	job    core.Assignment
	reg    core.Registration
}

func newReservationFixture(t *testing.T) *reservationFixture {
	t.Helper()
	const pin = "@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	config := &v1.ConfigMap{
		ObjectMeta: testAnchor().ObjectMeta,
		Data: map[string]string{KeyConfig: `runner:
  timeout: 45m
plugins:
  k8s:
    address: unix:///run/krunner/backend.sock
cache:
  enabled: false
container:
  workdir_parent: shared/workdir
`},
	}
	config.Name, config.UID = "demo-runner-config", "base-config"
	grant := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-grant", Namespace: "jobs"},
		Data:       map[string]string{"pool": "linux", "release": "57d1a2bf7a51"},
	}
	p := poolapi.RunnerPool{
		ObjectMeta: metav1.ObjectMeta{Name: "linux", Namespace: "control"},
		Spec: poolapi.RunnerPoolSpec{
			Image: "registry.example/job" + pin, Label: "ubuntu", BuildKitPool: "shared",
			MaxConcurrent: 2, TimeoutSeconds: 180,
		},
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	f := &reservationFixture{
		client: fake.NewClientset(testAnchor(), config, grant),
		pool: LaunchInputs{
			PoolUID: "pool-1", Generation: 7, Label: "ubuntu", Builder: "shared",
			Image: p.Spec.Image, Spec: p.Spec, Namespace: "jobs", ForgejoURL: "https://forgejo.example",
			RunnerImage: "runner" + pin, PluginImage: "plugin" + pin,
		},
		job: core.Assignment{
			Job: core.Job{Handle: "opaque-attempt", ID: 11, Attempt: 2, RepoID: -1,
				Labels: []string{"ubuntu"}, State: "waiting"},
			Pool: "linux", PoolUID: "pool-1", Generation: 7,
			Builder: &core.BuilderAssignment{Pool: "shared", Shard: 2},
		},
		reg: core.Registration{ID: "42", UUID: "remote-1", Token: "one-use-credential"},
	}
	id, err := LoadIdentity(t.Context(), f.client, "control", "demo")
	if err != nil {
		t.Fatal(err)
	}
	f.store = NewStore(f.client, id, func(name string) (LaunchInputs, bool) {
		return f.pool, name == f.job.Pool
	})
	f.client.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		obj := action.(ktesting.CreateAction).GetObject().(*v1.Secret)
		obj.UID, obj.ResourceVersion = "reservation-1", "3"
		obj.CreationTimestamp = metav1.NewTime(time.Unix(1000, 0))
		return false, nil, nil
	})
	return f
}

func (f *reservationFixture) reserve(t *testing.T) core.Reservation {
	t.Helper()
	r, created, err := f.store.Reserve(t.Context(), f.job)
	if err != nil || !created {
		t.Fatalf("reserve: created=%t err=%v", created, err)
	}
	return r
}

func (f *reservationFixture) secret(t *testing.T, key string) *v1.Secret {
	t.Helper()
	s, err := f.client.CoreV1().Secrets("control").Get(t.Context(), key, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestReserveSnapshot(t *testing.T) {
	f := newReservationFixture(t)
	r := f.reserve(t)
	const digest = "fc4a271f449122529cf2ad79"
	if r.Key != "runner-"+digest || r.Name != "krunner-e-"+digest ||
		r.Marker != "forgejo-krunner:install-1:reservation-1:"+digest {
		t.Fatal("unexpected reservation, registration or marker identity")
	}
	if r.Phase != core.Reserved || r.UID != "reservation-1" || !r.Since.Equal(time.Unix(1000, 0)) {
		t.Fatal("reservation missing durable creation evidence")
	}
	before := f.secret(t, r.Key)
	if !unbound(before) || before.Annotations[ImageAnnotation] != f.pool.Image ||
		before.Annotations[PoolGenerationAnnotation] != "7" || before.Labels[PoolUIDLabel] != f.pool.PoolUID {
		t.Fatal("reservation not pinned before registration")
	}

	f.pool.Generation++
	f.pool.Image = "registry.example/job@sha256:" + strings.Repeat("b", 64)
	f.pool.Spec.Image, f.job.Generation = f.pool.Image, f.pool.Generation
	f.job.Builder.Shard = 0
	dup, created, err := f.store.Reserve(t.Context(), f.job)
	if err != nil || created || dup.UID != r.UID || dup.Builder == nil || dup.Builder.Shard != 2 {
		t.Fatalf("duplicate reserve changed assignment: created=%t err=%v", created, err)
	}
	if dup.Job.ID != 11 || dup.Job.Attempt != 2 || dup.Job.RepoID != -1 || dup.Job.Handle != f.job.Job.Handle ||
		len(dup.Job.Labels) != 1 || dup.Job.Labels[0] != f.pool.Label {
		t.Fatal("attempt identity did not round trip")
	}
	after := f.secret(t, r.Key)
	if after.Annotations[ImageAnnotation] != before.Annotations[ImageAnnotation] ||
		after.Annotations[PoolGenerationAnnotation] != "7" {
		t.Fatal("pool update changed an existing launch snapshot")
	}
}

func TestForeignReservation(t *testing.T) {
	for _, field := range []string{JobHandleAnnotation, InstallationLabel, PoolUIDLabel, RoleLabel} {
		t.Run(field, func(t *testing.T) {
			f := newReservationFixture(t)
			r := f.reserve(t)
			secret := f.secret(t, r.Key)
			if field == JobHandleAnnotation {
				secret.Annotations[field] = "different-attempt"
			} else {
				secret.Labels[field] = "foreign"
			}
			secrets := f.client.CoreV1().Secrets("control")
			if _, err := secrets.Update(t.Context(), secret, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			f.client.ClearActions()
			_, created, err := f.store.Reserve(t.Context(), f.job)
			if created || !errors.Is(err, core.ErrConflict) {
				t.Fatalf("foreign create: created=%t err=%v", created, err)
			}
			if !errors.Is(f.store.Bind(t.Context(), r, f.reg), core.ErrConflict) ||
				!errors.Is(f.store.Release(t.Context(), r.Execution), core.ErrConflict) {
				t.Fatal("accepted foreign reservation")
			}
			for _, action := range f.client.Actions() {
				if action.GetVerb() != "get" && action.GetVerb() != "create" {
					t.Errorf("unexpected %s on foreign Secret", action.GetVerb())
				}
			}
		})
	}
}

func TestReserveLostAcknowledgement(t *testing.T) {
	f := newReservationFixture(t)
	f.client.PrependReactor("create", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		obj := a.(ktesting.CreateAction).GetObject().(*v1.Secret)
		obj.UID, obj.ResourceVersion = "lost", "4"
		if err := f.client.Tracker().Create(a.GetResource(), obj, "control"); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewTimeoutError("response lost", 0)
	})
	r, created, err := f.store.Reserve(t.Context(), f.job)
	if err != nil || created || r.UID != "lost" || r.Phase != core.Reserved {
		t.Fatalf("lost create must recover without registering: created=%t err=%v", created, err)
	}
}

func TestBindOnce(t *testing.T) {
	f := newReservationFixture(t)
	f.job.Builder, f.pool.Builder = nil, ""
	f.pool.Spec.BuildKitPool = ""
	r := f.reserve(t)
	if r.Builder != nil {
		t.Fatal("invented builder for unbound pool")
	}
	writes := 0
	f.client.PrependReactor("update", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		writes++
		obj := a.(ktesting.UpdateAction).GetObject().(*v1.Secret)
		if obj.ResourceVersion != "3" || obj.UID != "reservation-1" {
			t.Fatal("unguarded bind")
		}
		if err := f.client.Tracker().Update(a.GetResource(), obj, "control"); err != nil {
			t.Fatal(err)
		}
		return true, nil, io.ErrUnexpectedEOF
	})
	if err := f.store.Bind(t.Context(), r, f.reg); err != nil {
		t.Fatal(err)
	}
	another := core.Registration{ID: "2", UUID: "another", Token: "replacement"}
	if err := f.store.Bind(t.Context(), r, another); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("repeat bind: %v", err)
	}
	s := f.secret(t, r.Key)
	if writes != 1 || string(s.Data[KeyToken]) != f.reg.Token || s.Annotations[PhaseAnnotation] != core.Bound ||
		s.Annotations[RegistrationIDAnnotation] != f.reg.ID || s.Annotations[RunnerUUIDAnnotation] != f.reg.UUID {
		t.Fatal("lost or replaced a bound credential")
	}
	if !errors.Is(f.store.Release(t.Context(), r.Execution), core.ErrConflict) {
		t.Fatal("released using stale pre-registration observation")
	}
}

func TestBindFailureRedaction(t *testing.T) {
	f := newReservationFixture(t)
	r := f.reserve(t)
	f.client.PrependReactor("update", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		cause := errors.New(f.job.Job.Handle + ":" + f.reg.Token)
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), r.Key, cause)
	})
	err := f.store.Bind(t.Context(), r, f.reg)
	if !errors.Is(err, core.ErrConflict) || !apierrors.IsConflict(err) {
		t.Fatal("missing bind conflict classification")
	}
	if strings.Contains(err.Error(), f.reg.Token) || strings.Contains(err.Error(), f.job.Job.Handle) {
		t.Fatal("bind exposed sensitive fields")
	}
}

func TestReleaseWaitsForRunner(t *testing.T) {
	f := newReservationFixture(t)
	r := f.reserve(t)
	ctx := t.Context()
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "control", Name: r.Key, Annotations: map[string]string{ReservationUIDAnnotation: r.UID},
		DeletionTimestamp: new(metav1.Now()), Finalizers: []string{"test/hold"},
	}}
	pods := f.client.CoreV1().Pods("control")
	if _, err := pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Release(ctx, r.Execution); !errors.Is(err, core.ErrPending) {
		t.Fatalf("expected occupied slot while deleting Pod, got %v", err)
	}
	if err := pods.Delete(ctx, r.Key, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.store.Release(ctx, r.Execution); err != nil {
			t.Fatalf("release after Pod disappearance: %v", err)
		}
	}
	_, err := f.client.CoreV1().Secrets("control").Get(ctx, r.Key, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatal("reservation still exists")
	}
}

func TestReleaseLostAcknowledgement(t *testing.T) {
	f := newReservationFixture(t)
	r := f.reserve(t)
	f.client.PrependReactor("delete", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		if err := f.client.Tracker().Delete(a.GetResource(), a.GetNamespace(), r.Key); err != nil {
			t.Fatal(err)
		}
		return true, nil, io.ErrUnexpectedEOF
	})
	if err := f.store.Release(t.Context(), r.Execution); err != nil {
		t.Fatalf("release after committed delete: %v", err)
	}
}

func TestUIDReplacedDuringRelease(t *testing.T) {
	f := newReservationFixture(t)
	r := f.reserve(t)
	other := f.secret(t, r.Key)
	other.UID = "replacement"
	f.client.PrependReactor("delete", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		pre := a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
		if pre == nil || pre.UID == nil || string(*pre.UID) != r.UID ||
			pre.ResourceVersion == nil || *pre.ResourceVersion != "3" {
			t.Fatal("unguarded delete")
		}
		if err := f.client.Tracker().Update(a.GetResource(), other, "control"); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), r.Key, core.ErrConflict)
	})
	for range 2 {
		if err := f.store.Release(t.Context(), r.Execution); !errors.Is(err, core.ErrConflict) {
			t.Fatalf("replaced reservation release: %v", err)
		}
	}
	if f.secret(t, r.Key).UID != other.UID {
		t.Fatal("replacement was deleted")
	}
}

func TestAnchorReplacementFreezesStore(t *testing.T) {
	f := newReservationFixture(t)
	r := f.reserve(t)
	anchor := testAnchor()
	anchor.UID = "install-2"
	if _, err := f.client.CoreV1().ConfigMaps("control").Update(t.Context(), anchor, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.ClearActions()
	ctx := t.Context()
	_, _, err := f.store.Reserve(ctx, f.job)
	if !errors.Is(err, core.ErrConflict) || !errors.Is(f.store.Bind(ctx, r, f.reg), core.ErrConflict) ||
		!errors.Is(f.store.Release(ctx, r.Execution), core.ErrConflict) {
		t.Fatal("replaced installation accepted")
	}
	for _, action := range f.client.Actions() {
		if !action.Matches("get", "configmaps") {
			t.Fatal("accessed runtime resources under replaced anchor")
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := f.store.Reserve(ctx, f.job); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled reservation: %v", err)
	}
}
