package buildkit

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func TestShardReadiness(t *testing.T) {
	f := newFixture(t, 2)
	f.reconcile(t)
	pod := f.rollout(t, first)
	f.rollout(t, second)
	f.bind(t, second)
	want := map[int32]bool{1: true}
	if r := f.reconcile(t); !maps.Equal(r.Ready, want) || r.Reason != poolapi.ReasonProvisioning {
		t.Fatalf("unbound cache affected wrong shards: %+v", r)
	}
	f.bind(t, first)
	f.client.ClearActions()
	if r := f.reconcile(t); len(r.Ready) != 2 || r.Reason != poolapi.ReasonReconciled {
		t.Fatalf("converged workers unavailable: %+v", r)
	}
	f.noWrites(t)

	for _, key := range []string{ConfigHashAnnotation, certificates.TLSHashAnnotation} {
		changed := pod.DeepCopy()
		changed.Annotations[key] = "old"
		f.requirePartial(t, changed)
	}
	pod.DeletionTimestamp = new(metav1.Now())
	f.requirePartial(t, pod)
}

func (f *fixture) requirePartial(t *testing.T, pod *v1.Pod) {
	t.Helper()
	_, err := f.client.CoreV1().Pods(control).Update(t.Context(), pod, metav1.UpdateOptions{})
	requireOK(t, err)
	if r := f.reconcile(t); !maps.Equal(r.Ready, map[int32]bool{1: true}) {
		t.Fatalf("stale or terminating worker was schedulable: %+v", r)
	}
}

func TestPolicyFailureDoesNotMaskHealthyShard(t *testing.T) {
	f := newFixture(t, 2)
	f.reconcile(t)
	for _, name := range []string{first, second} {
		f.bind(t, name)
		f.rollout(t, name)
	}
	f.client.PrependReactor("update", "networkpolicies", func(a ktesting.Action) (bool, runtime.Object, error) {
		meta := a.(ktesting.UpdateAction).GetObject().(metav1.Object)
		return meta.GetName() == "builder-cache-0", nil, core.ErrForbidden
	})
	bindings := map[string]string{"ubuntu": "authorized"}
	r, err := f.Reconcile(t.Context(), f.pool, f.ca, bindings, nil)
	if !errors.Is(err, core.ErrForbidden) || !maps.Equal(r.Ready, map[int32]bool{1: true}) {
		t.Fatalf("policy error affected wrong shards: %+v, %v", r, err)
	}
}

func TestIngressBoundToExactJobAndNamespace(t *testing.T) {
	f := newFixture(t, 1)
	policies := f.client.NetworkingV1().NetworkPolicies(control)
	f.reconcile(t)
	p, err := policies.Get(t.Context(), "builder-cache-0", metav1.GetOptions{})
	requireOK(t, err)
	if len(p.Spec.Ingress) != 0 || p.Spec.PodSelector.MatchLabels[kube.PoolUIDLabel] != string(f.pool.UID) {
		t.Fatal("an unbound shard must deny every source")
	}
	f.bindings = map[string]string{"ubuntu": "jobs-ubuntu", "other": "jobs-other"}
	f.reconcile(t)
	p, err = policies.Get(t.Context(), p.Name, metav1.GetOptions{})
	requireOK(t, err)
	if len(p.Spec.Ingress) != 1 || len(p.Spec.Ingress[0].From) != 2 {
		t.Fatal("missing or additional ingress sources")
	}
	rule := p.Spec.Ingress[0]
	if len(rule.Ports) != 1 || *rule.Ports[0].Protocol != v1.ProtocolTCP || rule.Ports[0].Port.IntVal != 1234 {
		t.Fatal("worker access not restricted to TCP 1234")
	}
	for i, pool := range []string{"other", "ubuntu"} {
		peer := rule.From[i]
		job := f.Identity.Labels(kube.RoleJob, pool, "")
		job[kube.BuilderLabel] = "cache-0"
		ns := map[string]string{v1.LabelMetadataName: f.bindings[pool]}
		if !maps.Equal(peer.NamespaceSelector.MatchLabels, ns) || !maps.Equal(peer.PodSelector.MatchLabels, job) {
			t.Fatalf("ingress peer does not require the authorized job and namespace: %+v", peer)
		}
	}
}

func TestWorkerProfileAndLocalProbe(t *testing.T) {
	f := newFixture(t, 1)
	f.ImagePullSecrets = []string{"mirror"}
	f.TrustBundle = "test-trust"
	f.pool.Spec.Resources.Limits = v1.ResourceList{v1.ResourceMemory: resource.MustParse("4Gi")}
	f.pool.Spec.NodeSelector = map[string]string{"workers": "buildkit"}
	f.pool.Spec.Tolerations = []v1.Toleration{{Key: "workers", Operator: v1.TolerationOpExists}}
	f.reconcile(t)
	d := f.deployment(t, first)
	pod := d.Spec.Template.Spec
	if *d.Spec.Replicas != 1 || d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType ||
		*pod.SecurityContext.RunAsUser != 1000 || *pod.AutomountServiceAccountToken {
		t.Fatal("worker is not a single non-root Recreate replica without API token")
	}
	worker := pod.Containers[0]
	if worker.Resources.Limits.Memory().Cmp(resource.MustParse("4Gi")) != 0 || pod.NodeSelector["workers"] != "buildkit" ||
		len(pod.Tolerations) != 1 || pod.ImagePullSecrets[0].Name != "mirror" || pod.Volumes[2].ConfigMap.Name != f.TrustBundle {
		t.Fatal("worker profile, trust or registry configuration not applied")
	}
	command := strings.Join(worker.ReadinessProbe.Exec.Command, " ")
	if !strings.Contains(command, "buildctl --addr "+workerSocket+" debug workers") ||
		!strings.Contains(command, "-gt 0") || worker.ReadinessProbe.TimeoutSeconds < 1 ||
		!slices.Contains(worker.Args, "--addr="+workerSocket) || !slices.Contains(worker.Args, "--addr=tcp://0.0.0.0:1234") {
		t.Fatal("probe must require a worker via a private socket alongside the TLS listener")
	}
	f.client.ClearActions()
	f.reconcile(t)
	f.noWrites(t)
}

func TestOwnedDriftAndExternalFields(t *testing.T) {
	f := newFixture(t, 1)
	f.reconcile(t)
	f.bind(t, first)
	f.rollout(t, first)
	deployments := f.client.AppsV1().Deployments(control)
	d := f.deployment(t, first)
	pod := &d.Spec.Template.Spec
	worker := &pod.Containers[0]
	const extra = "--config=/tmp/buildkit.toml"
	worker.Args = append(worker.Args, extra)
	worker.VolumeMounts = append(worker.VolumeMounts, v1.VolumeMount{Name: "extra", MountPath: "/etc/extras"})
	pod.Volumes = append(pod.Volumes, v1.Volume{Name: "extra", VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}})
	_, err := deployments.Update(t.Context(), d, metav1.UpdateOptions{})
	requireOK(t, err)
	f.client.ClearActions()
	f.reconcile(t)
	f.noWrites(t)

	worker.Image = "other"
	worker.Command = []string{"false"}
	worker.Resources = v1.ResourceRequirements{}
	worker.Args[2] = "--tlscacert=/wrong"
	worker.VolumeMounts[1].ReadOnly = false
	pod.Volumes[1].Secret.SecretName = "wrong"
	d.Spec.Template.Labels[kube.ShardLabel] = "5"
	_, err = deployments.Update(t.Context(), d, metav1.UpdateOptions{})
	requireOK(t, err)
	f.used[0] = 1
	f.client.ClearActions()
	if r := f.reconcile(t); r.Draining != 1 || r.Ready[0] {
		t.Fatalf("busy drift did not drain: %+v", r)
	}
	f.noWrites(t)
	delete(f.used, 0)
	if r := f.reconcile(t); r.Ready[0] {
		t.Fatal("deployment update was mistaken for a ready rollout")
	}
	repaired := f.deployment(t, first).Spec.Template
	c := repaired.Spec.Containers[0]
	if c.Image != f.Image || c.Command[0] != "/bin/sh" || c.Resources.Limits.Cpu().IsZero() ||
		!slices.Contains(c.Args, "--tlscacert=/tls/ca.crt") || slices.Contains(c.Args, "--tlscacert=/wrong") ||
		repaired.Labels[kube.ShardLabel] != "0" || repaired.Spec.Volumes[1].Secret.SecretName != first+"-server" || !c.VolumeMounts[1].ReadOnly {
		t.Fatal("stale hash concealed owned worker drift")
	}
	if !slices.Contains(c.Args, extra) || c.VolumeMounts[2].Name != "extra" || repaired.Spec.Volumes[2].Name != "extra" {
		t.Fatal("reconciliation dropped an externally supplied flag, mount or volume")
	}
}

func TestServerRenewalRequiresIdleAndCurrentWorker(t *testing.T) {
	f := newFixture(t, 1)
	f.reconcile(t)
	f.bind(t, first)
	pod := f.rollout(t, first)
	secrets := f.client.CoreV1().Secrets(control)
	secret, err := secrets.Get(t.Context(), first+"-server", metav1.GetOptions{})
	requireOK(t, err)
	secret.Data = nil
	_, err = secrets.Update(t.Context(), secret, metav1.UpdateOptions{})
	requireOK(t, err)

	f.used[0] = 1
	f.client.ClearActions()
	if r := f.reconcile(t); r.Ready[0] || r.Draining != 1 {
		t.Fatalf("busy worker not drained before renewal: %+v", r)
	}
	f.noWrites(t)
	delete(f.used, 0)
	f.reconcile(t)
	if r := f.reconcile(t); r.Ready[0] {
		t.Fatal("old worker still schedulable after TLS replacement")
	}
	requireOK(t, f.client.CoreV1().Pods(control).Delete(t.Context(), pod.Name, metav1.DeleteOptions{}))
	f.rollout(t, first)
	if r := f.reconcile(t); !r.Ready[0] {
		t.Fatalf("replacement worker did not converge: %+v", r)
	}
}

func TestPausedAndInvalidPoolsCannotDispatch(t *testing.T) {
	f := newFixture(t, 1)
	f.pool.Spec.NodeSelector = map[string]string{"pool": "reserved"}
	f.pool.Spec.Tolerations = []v1.Toleration{{Key: "pool", Value: "reserved"}}
	f.reconcile(t)
	if len(f.pool.Spec.NodeSelector) != 1 || f.pool.Spec.Tolerations[0].Operator != "" {
		t.Fatal("reconciliation mutated the caller's placement profile")
	}
	f.bind(t, first)
	f.rollout(t, first)
	f.client.ClearActions()
	f.pool.Spec.Paused = true
	if r := f.reconcile(t); r.Ready[0] || r.Reason != poolapi.ReasonDraining {
		t.Fatalf("paused pool was available: %+v", r)
	}
	f.pool.Spec.Paused = false
	f.pool.Spec.Shards = 0
	if r := f.reconcile(t); r.Ready[0] || r.Reason != poolapi.ReasonInvalidSpec {
		t.Fatalf("invalid pool was available: %+v", r)
	}
	f.noWrites(t)
}
