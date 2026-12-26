package controller

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/logging"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestRunnerDiagnostics(t *testing.T) {
	cases := []struct {
		name       string
		mutate     func(*v1.Pod)
		wantStatus metav1.ConditionStatus
		wantReason string
	}{
		{
			name: "unschedulable",
			mutate: func(pod *v1.Pod) {
				pod.Status.Conditions = []v1.PodCondition{{
					Type:   v1.PodScheduled,
					Status: v1.ConditionFalse,
					Reason: v1.PodReasonUnschedulable,
				}}
			},
			wantStatus: metav1.ConditionFalse,
			wantReason: poolapi.ReasonRunnerUnschedulable,
		},
		{
			name: "image pull blocked",
			mutate: func(pod *v1.Pod) {
				pod.Status.InitContainerStatuses = []v1.ContainerStatus{{
					Name:  "plugin",
					Ready: false,
					State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "ErrImagePull"}},
				}}
			},
			wantStatus: metav1.ConditionFalse,
			wantReason: poolapi.ReasonImagePullBlocked,
		},
		{
			name: "container startup failed",
			mutate: func(pod *v1.Pod) {
				pod.Status.ContainerStatuses = []v1.ContainerStatus{{
					Name:  "runner",
					Ready: false,
					State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "CreateContainerConfigError"}},
				}}
			},
			wantStatus: metav1.ConditionFalse,
			wantReason: poolapi.ReasonContainerStartupFailed,
		},
		{
			name: "container restarting",
			mutate: func(pod *v1.Pod) {
				pod.Status.ContainerStatuses = []v1.ContainerStatus{{
					Name:  "runner",
					Ready: false,
					State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				}}
			},
			wantStatus: metav1.ConditionFalse,
			wantReason: poolapi.ReasonContainerRestarting,
		},
		{
			name:       "pending without failures",
			wantStatus: metav1.ConditionFalse,
			wantReason: poolapi.ReasonRunnerPending,
		},
		{
			name: "running and ready",
			mutate: func(pod *v1.Pod) {
				pod.Status.Phase = v1.PodRunning
				pod.Status.InitContainerStatuses = []v1.ContainerStatus{{Name: "plugin", Ready: true}}
				pod.Status.ContainerStatuses = []v1.ContainerStatus{{Name: "runner", Ready: true}}
			},
			wantStatus: metav1.ConditionTrue,
			wantReason: poolapi.ReasonReconciled,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 2, "")
			f := newControllerFixture(t, nil, []runtime.Object{pool}, []fixtureJob{waitingJob(12)}, nil)
			f.reconcile()
			if len(f.runnerPods()) != 1 {
				t.Fatal("expected an assigned runner")
			}
			pod := f.runnerPods()[0]
			pod.Status.Phase = v1.PodPending
			if tc.mutate != nil {
				tc.mutate(&pod)
			}
			f.setRunnerStatus(&pod)
			f.reconcile()

			runnerPool := f.runnerPool(testRunnerPoolName)
			requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionTrue, poolapi.ReasonReconciled)
			cond := findCondition(t, runnerPool.Status.Conditions, poolapi.ConditionRunnerReady)
			if cond.Status != tc.wantStatus || cond.Reason != tc.wantReason || cond.Message == "" {
				t.Fatalf("RunnerReady = %+v, want %s/%s with diagnostic", cond, tc.wantStatus, tc.wantReason)
			}
			if got := len(f.runnerPods()); got != 1 {
				t.Fatalf("runner Pod count = %d, want 1", got)
			}
			if got := f.forgejo.registrationCount(); got != 1 {
				t.Fatalf("diagnostic caused a second registration: %d", got)
			}
		})
	}
}

func TestReconcileDebugLogging(t *testing.T) {
	var out bytes.Buffer
	if err := logging.Configure(&out, "debug"); err != nil {
		t.Fatalf("configure debug logging: %v", err)
	}
	t.Cleanup(func() { _ = logging.Configure(io.Discard, "info") })

	f := newControllerFixture(t,
		nil,
		[]runtime.Object{
			testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, ""),
		},
		[]fixtureJob{
			{ID: 7, Attempt: 1, Handle: testHandle(7, 1), RepoID: 1, RunsOn: []string{testRunnerLabel}, Status: "waiting"},
		},
		nil,
	)
	f.reconcile()
	logged := out.String()
	for _, want := range []string{"queue planned", "starts=1", "pool=ubuntu"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("debug log output missing %q", want)
		}
	}
	if strings.Contains(logged, "token-1001") || strings.Contains(logged, testHandle(7, 1)) {
		t.Fatal("debug log output leaked runner token or handle")
	}
}
