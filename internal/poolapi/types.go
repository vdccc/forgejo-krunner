// Package poolapi defines the namespaced pool CRs and their dynamic client boundary.
package poolapi

import (
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	Group   = "krunner.forgejo.org"
	Version = "v1alpha1"
)

var (
	RunnerPoolGVR   = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "runnerpools"}
	BuildKitPoolGVR = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "buildkitpools"}
)

type RunnerPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              RunnerPoolSpec   `json:"spec"`
	Status            RunnerPoolStatus `json:"status,omitempty"`
}

type RunnerPoolSpec struct {
	Label          string         `json:"label"`
	Image          string         `json:"image"`
	MaxConcurrent  int32          `json:"maxConcurrent"`
	BuildKitPool   string         `json:"buildkitPool,omitempty"`
	Paused         bool           `json:"paused,omitempty"`
	TimeoutSeconds int64          `json:"timeoutSeconds,omitempty"`
	Job            profile.Job    `json:"job,omitempty"`
	Runner         profile.Runner `json:"runner,omitempty"`
	Plugin         profile.Plugin `json:"plugin,omitempty"`
}

type RunnerPoolStatus struct {
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	JobNamespace       string             `json:"jobNamespace,omitempty"`
	JobNamespaceUID    string             `json:"jobNamespaceUID,omitempty"`
	ActiveRunners      int32              `json:"activeRunners"`
	WaitingJobs        int32              `json:"waitingJobs"`
	QueueKnown         bool               `json:"queueKnown"`
	AvailableSlots     int32              `json:"availableSlots"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}

type BuildKitPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BuildKitPoolSpec   `json:"spec"`
	Status            BuildKitPoolStatus `json:"status,omitempty"`
}

type BuildKitPoolSpec struct {
	Shards           int32                   `json:"shards"`
	SlotsPerShard    int32                   `json:"slotsPerShard"`
	StorageSize      string                  `json:"storageSize"`
	StorageClassName string                  `json:"storageClassName,omitempty"`
	Paused           bool                    `json:"paused,omitempty"`
	CacheRetention   string                  `json:"cacheRetention,omitempty"`
	Resources        v1.ResourceRequirements `json:"resources,omitempty"`
	NodeSelector     map[string]string       `json:"nodeSelector,omitempty"`
	Tolerations      []v1.Toleration         `json:"tolerations,omitempty"`
}

type BuildKitPoolStatus struct {
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	Shards             int32              `json:"shards"`
	ReadyShards        int32              `json:"readyShards"`
	DrainingShards     int32              `json:"drainingShards"`
	AvailableSlots     int32              `json:"availableSlots"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}
