package kube

import (
	"fmt"

	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
)

// Issue never includes the Kubernetes API message, command or environment.
type Issue struct {
	Reason, Message string
}

func (o *observation) diagnose(pool string, pod *v1.Pod) {
	issue := runnerPodIssue(pod)
	if issue.Reason == "" {
		return
	}
	if o.latest == nil {
		o.latest = make(map[string]*v1.Pod)
		o.issues = make(map[string]Issue)
	}
	prev := o.latest[pool]
	if prev == nil || pod.CreationTimestamp.After(prev.CreationTimestamp.Time) ||
		(pod.CreationTimestamp.Equal(&prev.CreationTimestamp) && pod.Name < prev.Name) {
		o.latest[pool], o.issues[pool] = pod, issue
	}
}

func runnerPodIssue(pod *v1.Pod) Issue {
	for _, c := range pod.Status.Conditions {
		if c.Type == v1.PodScheduled && c.Status == v1.ConditionFalse && c.Reason == v1.PodReasonUnschedulable {
			return Issue{poolapi.ReasonRunnerUnschedulable, fmt.Sprintf(
				"Pod %s/%s cannot schedule; check Linux amd64 capacity, taints and resource limits", pod.Namespace, pod.Name)}
		}
	}
	for _, statuses := range [][]v1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for i := range statuses {
			if issue := containerIssue(pod, &statuses[i]); issue.Reason != "" {
				return issue
			}
		}
	}
	if pod.Status.Phase == v1.PodPending {
		return Issue{poolapi.ReasonRunnerPending, fmt.Sprintf(
			"Runner Pod %s/%s is pending; check scheduling, image pulls and events", pod.Namespace, pod.Name)}
	}
	return Issue{}
}

func containerIssue(p *v1.Pod, c *v1.ContainerStatus) Issue {
	if c.Ready || c.State.Waiting == nil || (c.Name != "plugin" && c.Name != "runner") {
		return Issue{}
	}
	var reason, message string
	switch c.State.Waiting.Reason {
	case "ErrImagePull", "ImagePullBackOff", "InvalidImageName":
		reason = poolapi.ReasonImagePullBlocked
		message = "Cannot pull the image for the %s container in Pod %s/%s; check the published digest, registry and pull Secret"
	case "CreateContainerConfigError", "CreateContainerError", "RunContainerError":
		reason = poolapi.ReasonContainerStartupFailed
		message = "Cannot start the %s container in Pod %s/%s; check Pod events, Secret and ConfigMap projections"
	case "CrashLoopBackOff":
		reason = poolapi.ReasonContainerRestarting
		message = "The %s container in Pod %s/%s is restarting; check its previous logs and termination reason"
	default:
		return Issue{}
	}
	return Issue{reason, fmt.Sprintf(message, c.Name, p.Namespace, p.Name)}
}
