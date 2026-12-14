package operator

import (
	"errors"
	"strings"

	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (s *state) builderUnavailable(err error) {
	s.runner.Status.BuildKitEndpoint = ""
	var p *pending
	if errors.As(err, &p) {
		s.condition("BuildKitReady", false, p.reason, p.message)
	} else {
		s.condition("BuildKitReady", false, "Pending", "See Ready for builder recovery steps")
	}
}

func (s *state) available(dep *appsv1.Deployment) error {
	var d appsv1.Deployment
	key := client.ObjectKeyFromObject(dep)
	if err := s.reader.Get(s.ctx, key, &d); err != nil {
		return err
	}
	if err := s.check(&d); err != nil {
		return err
	}
	observed := d.Generation == d.Status.ObservedGeneration
	if observed && d.DeletionTimestamp == nil && d.Status.AvailableReplicas == 1 && d.Status.UpdatedReplicas == 1 {
		return nil
	}
	if observed {
		for _, c := range d.Status.Conditions {
			if c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue && c.Reason == "FailedCreate" ||
				c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse && c.Reason == "ReplicaSetCreateError" {
				return wait("ReplicaCreationFailed", "Kubernetes could not create replicas for "+key.String()+"; check Deployment events, quota and admission policies")
			}
		}
	}
	// The operator can already list Pods in runner control namespaces for
	// drain. Do not expand that permission to job or builder namespaces.
	if d.Namespace == s.runner.Namespace {
		if failure := s.runnerPodFailure(dep); failure != nil {
			return failure
		}
	}
	if observed {
		for _, c := range d.Status.Conditions {
			if c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse && c.Reason == "ProgressDeadlineExceeded" {
				return wait("RolloutStalled", "Deployment "+key.String()+" exceeded its progress deadline; inspect Deployment and Pod events")
			}
		}
	}
	return wait("RollingOut", "Waiting for Deployment "+key.String()+"; check Pod scheduling, image pulls and events")
}

func (s *state) runnerPodFailure(dep *appsv1.Deployment) error {
	revision := dep.Spec.Template.Annotations[workload.RevisionAnnotation]
	if revision == "" {
		return nil
	}
	var pods corev1.PodList
	if err := s.reader.List(s.ctx, &pods, client.InNamespace(dep.Namespace), client.MatchingLabels(dep.Spec.Selector.MatchLabels)); err != nil {
		// Best effort; a diagnostics read must not change rollout behavior.
		return nil
	}
	var latest *corev1.Pod
	for i := range pods.Items {
		p := &pods.Items[i]
		rs := metav1.GetControllerOfNoCopy(p)
		// Recreate can briefly show the old Pod, or a terminal Pod might
		// remain after eviction. Neither explains the current rollout.
		if p.Annotations[workload.RevisionAnnotation] != revision || p.DeletionTimestamp != nil ||
			p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded ||
			rs == nil || rs.APIVersion != "apps/v1" || rs.Kind != "ReplicaSet" || !strings.HasPrefix(rs.Name, dep.Name+"-") {
			continue
		}
		if latest == nil || latest.CreationTimestamp.Before(&p.CreationTimestamp) ||
			(latest.CreationTimestamp.Equal(&p.CreationTimestamp) && latest.Name < p.Name) {
			latest = p
		}
	}
	if latest == nil {
		return nil
	}
	where := latest.Namespace + "/" + latest.Name
	for _, c := range latest.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
			return wait("RunnerUnschedulable", "Pod "+where+" cannot schedule; check Linux amd64 capacity, taints and resource limits")
		}
	}
	// These are fixed messages. Never copy raw Pod or Deployment condition
	// messages, which may contain paths, registry details or credentials.
	for _, statuses := range [][]corev1.ContainerStatus{latest.Status.InitContainerStatuses, latest.Status.ContainerStatuses} {
		for _, c := range statuses {
			if (c.Name != "plugin" && c.Name != "runner") || c.Ready || c.State.Waiting == nil {
				continue
			}
			target := c.Name + " container in Pod " + where
			switch c.State.Waiting.Reason {
			case "ErrImagePull", "ImagePullBackOff", "InvalidImageName":
				return wait("ImagePullBlocked", "Cannot pull the image for the "+target+"; check the published digest, registry and pull Secret")
			case "CreateContainerConfigError", "CreateContainerError", "RunContainerError":
				return wait("ContainerStartupFailed", "Cannot start the "+target+"; check Pod events, Secret and ConfigMap projections")
			case "CrashLoopBackOff":
				return wait("ContainerRestarting", "The "+target+" is restarting; check its previous logs and termination reason")
			}
		}
	}
	return nil
}
