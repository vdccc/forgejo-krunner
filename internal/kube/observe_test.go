package kube

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func TestMetadataObservation(t *testing.T) {
	f := newReservationFixture(t)
	pod, e := f.start(t)
	secret := f.secret(t, e.Key)
	secret.Data = nil
	pod.Status.Phase = v1.PodPending
	pod.Status.InitContainerStatuses = []v1.ContainerStatus{{
		Name: "plugin", State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{
			Reason: "ImagePullBackOff", Message: "private detail",
		}},
	}}
	f.client.ClearActions()
	list, err := f.store.Observe([]*v1.Secret{secret}, []*v1.Pod{pod})
	if err != nil || len(list) != 1 || list[0].RegistrationID != e.RegistrationID || list[0].UID != e.UID {
		t.Fatalf("metadata-only recovery failed: %v", err)
	}
	issue := f.store.Issues()[e.Pool]
	if issue.Reason != poolapi.ReasonImagePullBlocked || strings.Contains(issue.Message, "private detail") {
		t.Fatal("missing or unsanitized image diagnostics")
	}
	old := f.store.Issues()
	pod.Status = v1.PodStatus{Phase: v1.PodRunning}
	if _, err := f.store.Observe([]*v1.Secret{secret}, []*v1.Pod{pod}); err != nil {
		t.Fatal(err)
	}
	if len(f.store.Issues()) != 0 || old[e.Pool] != issue || len(f.client.Actions()) != 0 {
		t.Fatal("observation mutated a published snapshot, kept stale diagnostics or accessed live clients")
	}
}

func TestLostIntentNeverReplays(t *testing.T) {
	f := newReservationFixture(t)
	r := f.bind(t)
	f.client.PrependReactor("update", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		secret := a.(ktesting.UpdateAction).GetObject().(*v1.Secret)
		if secret.Annotations[PhaseAnnotation] != core.Starting {
			return false, nil, nil
		}
		if err := f.client.Tracker().Update(a.GetResource(), secret, a.GetNamespace()); err != nil {
			t.Fatal(err)
		}
		return true, nil, io.ErrUnexpectedEOF
	})
	f.client.ClearActions()
	for range 2 {
		if err := f.store.Start(t.Context(), r); !errors.Is(err, core.ErrAmbiguous) {
			t.Fatalf("create intent lost: %v", err)
		}
	}
	e := f.observed(t, core.Starting)
	if err := f.store.Stop(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	for _, action := range f.client.Actions() {
		if action.Matches("create", "pods") {
			t.Fatal("replayed uncertain execution")
		}
	}
}

func TestReserveSkipsForeignPod(t *testing.T) {
	f := newReservationFixture(t)
	key := f.store.id.ReservationKey(f.job.Job.Handle)
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: key, Namespace: "control", UID: "foreign"}}
	if _, err := f.client.CoreV1().Pods("control").Create(t.Context(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.ClearActions()
	if _, created, err := f.store.Reserve(t.Context(), f.job); created || !errors.Is(err, core.ErrConflict) {
		t.Fatalf("foreign pod was not fenced: %v", err)
	}
	for _, action := range f.client.Actions() {
		if action.Matches("create", "secrets") {
			t.Fatal("created a credential source for a pre-existing pod")
		}
	}
}
