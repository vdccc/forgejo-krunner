package poolapi

import (
	"encoding/json"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

var jobImage = "registry.invalid:5000/team/job:ubuntu@sha256:" + strings.Repeat("d", 64)

func readObject(t *testing.T, data string) *unstructured.Unstructured {
	t.Helper()
	var u unstructured.Unstructured
	if err := json.Unmarshal([]byte(data), &u); err != nil {
		t.Fatal(err)
	}
	return &u
}

func roundTrip[T RunnerPool | BuildKitPool](t *testing.T, p *T, kind string,
	encode func(*T) (*unstructured.Unstructured, error), decode func(*unstructured.Unstructured) (*T, error),
) {
	t.Helper()
	u, err := encode(p)
	if err != nil {
		t.Fatal(err)
	}
	if u.GetAPIVersion() != "krunner.forgejo.org/v1alpha1" || u.GetKind() != kind {
		t.Fatalf("unexpected GVK %s", u.GroupVersionKind())
	}
	data, err := json.Marshal(u)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decode(readObject(t, string(data)))
	if err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(p, got) {
		t.Fatalf("%s changed over the wire: got %+v, want %+v", kind, got, p)
	}
}

func TestRunnerPoolJSON(t *testing.T) {
	u := readObject(t, `{
		"kind":"RunnerPool", "metadata":{"name":"ubuntu", "namespace":"ci", "uid":"pool-id", "generation":3},
		"spec":{"label":"ubuntu-latest", "image":"`+jobImage+`", "maxConcurrent":4, "buildkitPool":"cache",
			"timeoutSeconds":3600, "paused":true, "job":{"workspaceSize":"1.5Gi", "tmpSize":"512Mi",
			"resources":{"requests":{"cpu":"0.5"}}, "nodeSelector":{"example.org/disk":"ssd"},
			"tolerations":[{"key":"batch", "effect":"NoExecute", "tolerationSeconds":60}]}},
		"status":{"observedGeneration":3,"jobNamespace":"jobs","jobNamespaceUID":"job-id", "queueKnown":true,
			"activeRunners":1, "waitingJobs":5, "availableSlots":3,
			"conditions":[{"type":"Ready","status":"False","reason":"Draining", "observedGeneration":3,
			"message":"paused", "lastTransitionTime":"2026-01-03T00:00:00Z"}]}
	}`)
	original := u.DeepCopy()
	p, err := RunnerPoolFromUnstructured(u)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(original, u) {
		t.Fatal("validation mutated the source inventory")
	}
	if p.Status.JobNamespaceUID != "job-id" || !p.Status.QueueKnown || p.Status.AvailableSlots != 3 ||
		len(p.Status.Conditions) != 1 || p.Status.Conditions[0].Status != metav1.ConditionFalse {
		t.Fatalf("lost runner status: %+v", p.Status)
	}
	if p.Spec.Job.Resources.Requests.Cpu().Cmp(resource.MustParse("500m")) != 0 ||
		p.Spec.Job.NodeSelector["example.org/disk"] != "ssd" || p.Spec.Job.NodeSelector["kubernetes.io/arch"] != "amd64" {
		t.Fatal("partial job profile was overwritten")
	}
	roundTrip(t, p, "RunnerPool", RunnerPoolToUnstructured, RunnerPoolFromUnstructured)
}

func TestBuildKitPoolJSON(t *testing.T) {
	u := readObject(t, `{
		"kind":"BuildKitPool", "metadata":{"name":"cache", "namespace":"ci", "uid":"pool-id", "generation":8},
		"spec":{"shards":3, "slotsPerShard":2, "storageSize":"32Gi", "storageClassName":"fast.ssd",
			"cacheRetention":"Delete", "resources":{"limits":{"ephemeral-storage":"1Gi"}},
			"tolerations":[{"operator":"Exists"}]},
		"status":{"observedGeneration":8,"shards":3,"readyShards":2,"drainingShards":1,"availableSlots":4}
	}`)
	p, err := BuildKitPoolFromUnstructured(u)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	if p.Spec.CacheRetention != "Delete" || p.Status.DrainingShards != 1 || p.Status.AvailableSlots != 4 {
		t.Fatalf("lost retention or capacity: %+v", p)
	}
	roundTrip(t, p, "BuildKitPool", BuildKitPoolToUnstructured, BuildKitPoolFromUnstructured)
}

func TestMalformedQuantity(t *testing.T) {
	u := readObject(t, `{"kind":"RunnerPool", "spec":{"job":{"resources":{"limits":{"cpu":"oops"}}}}}`)
	if _, err := RunnerPoolFromUnstructured(u); err == nil {
		t.Fatal("malformed quantity decoded as a default")
	}
}
