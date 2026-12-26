package buildkit

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

const (
	control = "builders"
	first   = "buildkit-cache-0"
	second  = "buildkit-cache-1"
)

type fixture struct {
	*Manager
	client   *fake.Clientset
	pool     *poolapi.BuildKitPool
	ca       *certificates.Authority
	bindings map[string]string
	used     map[int32]int32
}

func newFixture(t *testing.T, shards int32) *fixture {
	t.Helper()
	id := kube.Identity{Namespace: control, Release: "test", Installation: "test-anchor"}
	anchor := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: control, Name: id.Release + "-identity", UID: types.UID(id.Installation),
			Labels: map[string]string{kube.OwnerLabel: "Helm", kube.ReleaseLabel: id.ReleaseHash()},
			Annotations: map[string]string{
				"meta.helm.sh/release-name": id.Release, "meta.helm.sh/release-namespace": control,
			},
		},
		Immutable: new(true),
	}
	client := fake.NewClientset(anchor)
	uid := 0
	client.PrependReactor("create", "*", func(a ktesting.Action) (bool, runtime.Object, error) {
		meta := a.(ktesting.CreateAction).GetObject().(metav1.Object)
		uid++
		meta.SetUID(types.UID(fmt.Sprintf("uid-%d", uid)))
		meta.SetResourceVersion("1")
		meta.SetGeneration(1)
		return false, nil, nil
	})
	clock := func() time.Time { return time.Unix(1_800_000_000, 0) }
	ca, err := certificates.New(client, id, clock).EnsureCA(t.Context(), false)
	requireOK(t, err)
	pool := &poolapi.BuildKitPool{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cache", Namespace: control, UID: "cache-uid",
			Labels: map[string]string{kube.ReleaseLabel: id.ReleaseHash()},
		},
		Spec: poolapi.BuildKitPoolSpec{Shards: shards, SlotsPerShard: 2, StorageSize: "16Gi"},
	}
	manager := &Manager{Identity: id, Client: client, Image: "moby/buildkit@sha256:" + strings.Repeat("a", 64)}
	return &fixture{Manager: manager, client: client, pool: pool, ca: ca, used: map[int32]int32{}}
}

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) reconcile(t *testing.T) Result {
	t.Helper()
	r, err := f.Reconcile(t.Context(), f.pool, f.ca, f.bindings, f.used)
	requireOK(t, err)
	return r
}

func (f *fixture) deployment(t *testing.T, name string) *appsv1.Deployment {
	t.Helper()
	d, err := f.client.AppsV1().Deployments(control).Get(t.Context(), name, metav1.GetOptions{})
	requireOK(t, err)
	return d
}

func (f *fixture) claim(t *testing.T, name string) *v1.PersistentVolumeClaim {
	t.Helper()
	claim, err := f.client.CoreV1().PersistentVolumeClaims(control).Get(t.Context(), name, metav1.GetOptions{})
	requireOK(t, err)
	return claim
}

func (f *fixture) bind(t *testing.T, name string) {
	t.Helper()
	c := f.claim(t, name)
	c.Status.Phase, c.Status.Capacity = v1.ClaimBound, c.Spec.Resources.Requests
	_, err := f.client.CoreV1().PersistentVolumeClaims(control).UpdateStatus(t.Context(), c, metav1.UpdateOptions{})
	requireOK(t, err)
}

// Model the Deployment controller's acknowledgement separately from the Pod
// and PVC events. A rollout is not ready merely because the previous Pod was.
func (f *fixture) rollout(t *testing.T, name string) *v1.Pod {
	t.Helper()
	d := f.deployment(t, name)
	d.Status = appsv1.DeploymentStatus{
		ObservedGeneration: d.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1,
	}
	_, err := f.client.AppsV1().Deployments(control).UpdateStatus(t.Context(), d, metav1.UpdateOptions{})
	requireOK(t, err)
	pod := &v1.Pod{ObjectMeta: d.Spec.Template.ObjectMeta, Spec: d.Spec.Template.Spec}
	pod.Name, pod.Namespace = name+"-pod", control
	pod.Status.Phase = v1.PodRunning
	pod.Status.Conditions = []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}}
	pod, err = f.client.CoreV1().Pods(control).Create(t.Context(), pod, metav1.CreateOptions{})
	requireOK(t, err)
	return pod
}

func (f *fixture) noWrites(t *testing.T) {
	t.Helper()
	for _, a := range f.client.Actions() {
		if a.GetNamespace() != control {
			t.Fatalf("out-of-scope %s %s", a.GetVerb(), a.GetResource().Resource)
		}
		if a.GetVerb() != "get" && a.GetVerb() != "list" {
			t.Fatalf("unexpected %s %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
}
