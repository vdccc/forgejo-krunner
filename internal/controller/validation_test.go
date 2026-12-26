package controller

import (
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestValidation(t *testing.T) {
	jobImage := testImage("job")
	matchingJobs := []fixtureJob{
		{ID: 7, Attempt: 1, Handle: testHandle(7, 1), RepoID: 1, RunsOn: []string{testRunnerLabel}, Status: "waiting"},
	}

	for _, tc := range []struct {
		name, image string
		limit       int32
	}{
		{"invalid image", "nginx:latest", 1},
		{"invalid maxConcurrent", jobImage, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, tc.image, tc.limit, "")
			f := newControllerFixture(t, nil, []runtime.Object{pool}, matchingJobs, nil)
			f.reconcile()

			status := f.runnerPool(testRunnerPoolName).Status
			requireReadyCondition(t, status.Conditions, metav1.ConditionFalse, poolapi.ReasonInvalidSpec)
			_, err := f.client.CoreV1().Namespaces().Get(t.Context(), testJobNamespace, metav1.GetOptions{})
			requireNotFound(t, "namespace "+testJobNamespace, err)
			requireNoDispatch(t, f)
		})
	}

	t.Run("duplicate labels", func(t *testing.T) {
		ctx := t.Context()
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testRunnerPoolCR(t, "a", testRunnerLabel, jobImage, 1, ""),
				testRunnerPoolCR(t, "b", testRunnerLabel, jobImage, 1, ""),
			},
			matchingJobs, nil,
		)
		f.reconcile()

		for _, name := range []string{"a", "b"} {
			runnerPool := f.runnerPool(name)
			requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionFalse, poolapi.ReasonDuplicateLabel)
			nsName := pools.JobNamespace(testIdentity, name)
			_, err := f.client.CoreV1().Namespaces().Get(ctx, nsName, metav1.GetOptions{})
			requireNotFound(t, "namespace "+nsName, err)
		}
		requireNoDispatch(t, f)
	})

	t.Run("missing buildkit pool", func(t *testing.T) {
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, jobImage, 1, "missing"),
			},
			matchingJobs, nil,
		)
		f.reconcile()

		runnerPool := f.runnerPool(testRunnerPoolName)
		requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionFalse, poolapi.ReasonBuilderUnavailable)
		requireNoDispatch(t, f)
	})
}

func requireNoDispatch(t *testing.T, f *controllerFixture) {
	t.Helper()
	if pods := f.runnerPods(); len(pods) != 0 {
		t.Fatalf("runner Pod count = %d, want 0", len(pods))
	}
	if got := f.forgejo.registrationCount(); got != 0 {
		t.Fatalf("Forgejo registration count = %d, want 0", got)
	}
}
