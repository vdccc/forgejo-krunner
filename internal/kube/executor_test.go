package kube

import (
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

func (f *reservationFixture) bind(t *testing.T) core.Reservation {
	t.Helper()
	r := f.reserve(t)
	if err := f.store.Bind(t.Context(), r, f.reg); err != nil {
		t.Fatal(err)
	}
	r.Phase, r.RegistrationID = core.Bound, f.reg.ID
	f.client.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		pod := a.(ktesting.CreateAction).GetObject().(*v1.Pod)
		if pod.UID == "" {
			pod.UID, pod.ResourceVersion = "runner-uid", "10"
		}
		return false, nil, nil
	})
	return r
}

func (f *reservationFixture) start(t *testing.T) (*v1.Pod, core.Execution) {
	t.Helper()
	r := f.bind(t)
	if err := f.store.Start(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	pod, err := f.client.CoreV1().Pods("control").Get(t.Context(), r.Key, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return pod, f.observed(t, core.Running)
}

func (f *reservationFixture) observed(t *testing.T, phase string) core.Execution {
	t.Helper()
	executions, err := f.store.List(t.Context())
	if err != nil || len(executions) != 1 || executions[0].Phase != phase {
		t.Fatalf("expected one %s execution: %v", phase, err)
	}
	return executions[0]
}

func TestRunnerLaunch(t *testing.T) {
	f := newReservationFixture(t)
	f.pool.Spec.Runner.NodeSelector["class"] = "ci"
	f.pool.Spec.Runner.Resources.Requests[v1.ResourceCPU] = resource.MustParse("750m")
	f.pool.Spec.Plugin.Resources.Requests[v1.ResourceCPU] = resource.MustParse("125m")
	f.pool.ImagePullSecrets = []string{"private"}
	pod, e := f.start(t)
	secret := f.secret(t, e.Key)
	if string(secret.Data[KeyToken]) != f.reg.Token || !*secret.Immutable {
		t.Fatal("missing immutable runner credential")
	}
	var cfg struct{ Runner struct{ Timeout string } }
	if yaml.Unmarshal(secret.Data[KeyConfig], &cfg) != nil || cfg.Runner.Timeout != "3m0s" {
		t.Fatal("runner timeout was not rendered from pool profile")
	}
	spec := &pod.Spec
	if spec.NodeSelector["class"] != "ci" || spec.ServiceAccountName != "krunner-runner-linux" ||
		*spec.AutomountServiceAccountToken || *spec.ActiveDeadlineSeconds != 240 || spec.ImagePullSecrets[0].Name != "private" {
		t.Fatal("runner pod did not honor placement, identity, lifetime or registry configuration")
	}
	runner, plugin := spec.Containers[0], spec.InitContainers[0]
	if *plugin.RestartPolicy != v1.ContainerRestartPolicyAlways || !slices.Contains(runner.Args, e.Job.Handle) ||
		!slices.Contains(runner.Args, "ubuntu:k8s://ubuntu") || !slices.Contains(plugin.Args, "tcp://buildkit-shared-2.control.svc:1234") {
		t.Fatal("incorrect attempt or builder targeting")
	}
	var payload profile.Launch
	i := slices.Index(plugin.Args, "--job-profile")
	if i < 0 || i+1 == len(plugin.Args) || json.Unmarshal([]byte(plugin.Args[i+1]), &payload) != nil ||
		payload.TimeoutSeconds != 180 || payload.Job.Validate() != nil {
		t.Fatal("sidecar did not receive complete effective job settings")
	}
	if runner.Resources.Requests.Cpu().MilliValue() != 750 || plugin.Resources.Requests.Cpu().MilliValue() != 125 {
		t.Fatal("custom runtime resources ignored")
	}
	assertProjection(t, spec, e.Key)
	data, err := json.Marshal(pod)
	if err != nil || strings.Contains(string(data), f.reg.Token) {
		t.Fatal("exposed runner credential")
	}
}

func assertProjection(t *testing.T, spec *v1.PodSpec, key string) {
	t.Helper()
	for _, mount := range spec.Containers[0].VolumeMounts {
		if mount.Name == "api" {
			t.Fatal("Runner received Kubernetes credentials")
		}
	}
	for _, mount := range spec.InitContainers[0].VolumeMounts {
		if mount.Name == "config" {
			t.Fatal("plugin received registration token")
		}
	}
	for _, volume := range spec.Volumes {
		if source := volume.Secret; source != nil && source.SecretName == key && len(source.Items) == 2 {
			if source.Items[0].Key == KeyConfig && source.Items[1].Key == KeyToken {
				return
			}
		}
	}
	t.Fatal("Runner must use one reservation for config and token")
}

func TestRunnerJobNamespacePinnedAtLaunch(t *testing.T) {
	f := newReservationFixture(t)
	reservedNamespace := f.pool.Namespace
	r := f.bind(t)
	f.pool.Namespace = "new-jobs"
	if err := f.store.Start(t.Context(), r); !errors.Is(err, core.ErrConflict) {
		t.Fatal("namespace change before launch must invalidate the reservation")
	}
	f.pool.Namespace = reservedNamespace
	if err := f.store.Start(t.Context(), r); err != nil {
		t.Fatal(err)
	}

	f.pool.Namespace = "new-jobs"
	pods := f.client.CoreV1().Pods("control")
	pod, err := pods.Get(t.Context(), r.Key, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if pod.Annotations[JobNamespaceAnnotation] != reservedNamespace ||
		pod.Annotations[ReservationUIDAnnotation] != r.UID {
		t.Fatal("runner did not retain the reserved job namespace and reservation UID")
	}
	if _, ok := f.secret(t, r.Key).Annotations[JobNamespaceAnnotation]; ok {
		t.Fatal("runner display metadata leaked onto the reservation")
	}

	delete(pod.Annotations, JobNamespaceAnnotation)
	if _, err := pods.Update(t.Context(), pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.observed(t, core.Running)
}

func TestLaunchSnapshotPreserved(t *testing.T) {
	f := newReservationFixture(t)
	pod, e := f.start(t)
	f.pool.Spec.Job.Resources.Requests[v1.ResourceCPU] = resource.MustParse("750m")
	f.pool.Generation++
	f.pool.PluginImage = "new@sha256:" + strings.Repeat("d", 64)
	f.observed(t, core.Running)
	active := f.store.ActiveProfiles()[e.UID]
	if active.Resources.Requests.Cpu().MilliValue() != 250 || e.Generation != 7 {
		t.Fatal("active quota or generation followed edited pool")
	}
	if err := f.store.Start(t.Context(), core.Reservation{Execution: e}); err != nil {
		t.Fatal(err)
	}
	live, err := f.client.CoreV1().Pods("control").Get(t.Context(), e.Key, metav1.GetOptions{})
	if err != nil || live.UID != pod.UID || live.Spec.InitContainers[0].Image == f.pool.PluginImage {
		t.Fatal("pool edit rolled a running pod")
	}
	f.job.Generation, f.job.Job.Handle = f.pool.Generation, "second-attempt"
	r := f.bind(t)
	if err := f.store.Start(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	next, err := f.client.CoreV1().Pods("control").Get(t.Context(), r.Key, metav1.GetOptions{})
	if err != nil || next.Spec.InitContainers[0].Image != f.pool.PluginImage {
		t.Fatal("new execution did not pick up changed image")
	}
}

func TestLostPodAcknowledgement(t *testing.T) {
	f := newReservationFixture(t)
	r := f.bind(t)
	creates := 0
	f.client.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		creates++
		pod := a.(ktesting.CreateAction).GetObject().(*v1.Pod)
		pod.UID, pod.ResourceVersion = "pod-uid", "2"
		if err := f.client.Tracker().Create(a.GetResource(), pod, "control"); err != nil {
			t.Fatal(err)
		}
		return true, nil, io.ErrUnexpectedEOF
	})
	for range 2 {
		if err := f.store.Start(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	}
	e := f.observed(t, core.Running)
	e.Phase = core.Starting
	if err := f.store.Stop(t.Context(), e); !errors.Is(err, core.ErrPending) {
		t.Fatal("stale missing Pod observation stopped recovered runner")
	}
	f.observed(t, core.Running)
	if err := f.client.CoreV1().Pods("control").Delete(t.Context(), e.Key, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	f.observed(t, core.Starting)
	if err := f.store.Start(t.Context(), r); !errors.Is(err, core.ErrAmbiguous) || creates != 1 {
		t.Fatal("replayed an uncertain launch")
	}
}

func TestForeignRunnerAfterBind(t *testing.T) {
	f := newReservationFixture(t)
	r := f.bind(t)
	other := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: r.Key, Namespace: "control", UID: "foreign"}}
	if _, err := f.client.CoreV1().Pods("control").Create(t.Context(), other, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.ClearActions()
	if !errors.Is(f.store.Start(t.Context(), r), core.ErrConflict) ||
		!errors.Is(f.store.Stop(t.Context(), r.Execution), core.ErrConflict) {
		t.Fatal("accepted foreign pod")
	}
	for _, a := range f.client.Actions() {
		if a.GetVerb() != "get" {
			t.Fatalf("unexpected %s after identity conflict", a.GetVerb())
		}
	}
}

func TestRunnerDeadlineAndMissingSecret(t *testing.T) {
	f := newReservationFixture(t)
	now := time.Unix(1000, 0)
	f.store.now = func() time.Time { return now }
	_, e := f.start(t)
	if err := f.client.CoreV1().Secrets("control").Delete(t.Context(), e.Key, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(359 * time.Second)
	if f.observed(t, core.Running).UID != e.UID {
		t.Fatal("lost untracked pod reservation identity")
	}
	now = now.Add(time.Second)
	expired := f.observed(t, core.Terminal)
	if err := f.store.Stop(t.Context(), expired); !errors.Is(err, core.ErrPending) {
		t.Fatalf("untracked pod termination: %v", err)
	}
	_, err := f.client.CoreV1().Pods("control").Get(t.Context(), e.Key, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatal("expired runner was not deleted")
	}
}

func TestRemoteOwnership(t *testing.T) {
	f := newReservationFixture(t)
	r := f.reserve(t)
	owned := core.RemoteRunner{Name: r.Name, Marker: r.Marker, ID: "89", Ephemeral: true}
	if ok, err := f.store.CanReap(t.Context(), owned); ok || err != nil {
		t.Fatal("live reservation did not protect remote runner")
	}
	if err := f.store.Release(t.Context(), r.Execution); err != nil {
		t.Fatal(err)
	}
	if ok, err := f.store.CanReap(t.Context(), owned); !ok || err != nil {
		t.Fatal("verified orphan not recognized")
	}
	for _, mutate := range []func(*core.RemoteRunner){
		func(r *core.RemoteRunner) { r.Ephemeral = false },
		func(r *core.RemoteRunner) { r.Marker = strings.Replace(r.Marker, "install-1", "other", 1) },
		func(r *core.RemoteRunner) { r.Marker += ":suffix" },
		func(r *core.RemoteRunner) { r.Name += "x" },
	} {
		other := owned
		mutate(&other)
		if ok, err := f.store.CanReap(t.Context(), other); ok || err != nil {
			t.Fatal("foreign registration considered eligible for deletion")
		}
	}
}
