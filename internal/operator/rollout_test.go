package operator

import (
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRolloutReportsActionableStatus(t *testing.T) {
	create := appsv1.DeploymentCondition{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue, Reason: "FailedCreate", Message: "raw-details"}
	deadline := appsv1.DeploymentCondition{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded", Message: "raw-details"}
	for _, tc := range []struct {
		name, waitReason, want, hint string
		dep                          *appsv1.DeploymentCondition
		plugin, unschedulable        bool
		stalePod, staleDeployment    bool
	}{
		{name: "admission", dep: &create, want: "ReplicaCreationFailed", hint: "quota"},
		{name: "deadline", dep: &deadline, want: "RolloutStalled", hint: "events"},
		{name: "scheduler", unschedulable: true, want: "RunnerUnschedulable", hint: "amd64"},
		{name: "plugin image", plugin: true, waitReason: "ErrImagePull", want: "ImagePullBlocked", hint: "plugin container"},
		{name: "runner crash", waitReason: "CrashLoopBackOff", want: "ContainerRestarting", hint: "previous logs"},
		{name: "runner config", waitReason: "CreateContainerConfigError", want: "ContainerStartupFailed", hint: "projections"},
		{name: "last revision", waitReason: "ImagePullBackOff", stalePod: true, want: "RollingOut", hint: "Deployment"},
		{name: "last generation", dep: &create, staleDeployment: true, want: "RollingOut", hint: "Deployment"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newFixture(t)
			x.run()
			x.run()
			d := x.deployment()
			d.Generation = 2
			x.must(x.Update(x.ctx, d))
			d.Status.ObservedGeneration = d.Generation
			if tc.staleDeployment {
				d.Status.ObservedGeneration--
			}
			if tc.dep != nil {
				d.Status.Conditions = []appsv1.DeploymentCondition{*tc.dep}
			}
			x.must(x.Status().Update(x.ctx, d))
			if tc.waitReason != "" || tc.unschedulable {
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Name: d.Name + "-test", Namespace: d.Namespace, Labels: d.Spec.Template.Labels,
					Annotations:     map[string]string{workload.RevisionAnnotation: d.Spec.Template.Annotations[workload.RevisionAnnotation]},
					OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: d.Name + "-example", UID: "test-rs", Controller: new(true)}},
				}, Status: corev1.PodStatus{Phase: corev1.PodPending}}
				if tc.stalePod {
					pod.Annotations[workload.RevisionAnnotation] = "previous"
				}
				if tc.unschedulable {
					pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "raw-details"}}
				} else {
					status := corev1.ContainerStatus{Name: "runner", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: tc.waitReason, Message: "raw-details"}}}
					if tc.plugin {
						status.Name = "plugin"
						pod.Status.InitContainerStatuses = []corev1.ContainerStatus{status}
					} else {
						pod.Status.ContainerStatuses = []corev1.ContainerStatus{status}
					}
				}
				x.must(x.Create(x.ctx, pod))
			}
			st := x.run().Status
			c := meta.FindStatusCondition(st.Conditions, "Ready")
			if c == nil || c.Status != metav1.ConditionFalse || c.Reason != tc.want ||
				!strings.Contains(c.Message, tc.hint) || strings.Contains(c.Message, "raw-details") {
				t.Fatalf("wanted %s and hint %q without raw error, got %+v", tc.want, tc.hint, c)
			}
		})
	}
}
