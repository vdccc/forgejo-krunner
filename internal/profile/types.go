// Package profile defines the nonsecret workload settings shared by the pool API
// and the execution plugin. Workloads receive validated, fully defaulted values.
package profile

import (
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

type Job struct {
	Resources     v1.ResourceRequirements `json:"resources,omitempty"`
	WorkspaceSize *resource.Quantity      `json:"workspaceSize,omitempty"`
	TmpSize       *resource.Quantity      `json:"tmpSize,omitempty"`
	NodeSelector  map[string]string       `json:"nodeSelector,omitempty"`
	Tolerations   []v1.Toleration         `json:"tolerations,omitempty"`
}

type Runner struct {
	Resources    v1.ResourceRequirements `json:"resources,omitempty"`
	NodeSelector map[string]string       `json:"nodeSelector,omitempty"`
	Tolerations  []v1.Toleration         `json:"tolerations,omitempty"`
}

type Plugin struct {
	Resources v1.ResourceRequirements `json:"resources,omitempty"`
}
