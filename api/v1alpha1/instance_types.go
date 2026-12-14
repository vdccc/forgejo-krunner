package v1alpha1

import (
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=".spec.baseURL"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// ForgejoInstance is an administrator-owned trust boundary. Only platform
// administrators should have write access to this resource.
type ForgejoInstance struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ForgejoInstanceSpec   `json:"spec"`
	Status            ForgejoInstanceStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

type ForgejoInstanceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ForgejoInstance `json:"items"`
}

type ForgejoInstanceSpec struct {
	// Trusted HTTPS base URL for this instance. Never supplied by a runner.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="baseURL is immutable"
	// +kubebuilder:validation:Pattern="^https://[^/?#@[:space:]]+(/[^?#[:space:]]*)?$"
	BaseURL string `json:"baseURL"`
	// ConfigMap containing ca.crt in the operator's credential namespace.
	CAConfigMapName string `json:"caConfigMapName,omitempty"`
	// Omitted grants deny all runner requests.
	// +listType=map
	// +listMapKey=repository
	Grants []RepositoryGrant `json:"grants,omitempty"`
}

// RepositoryGrant authorizes a set of control namespaces for one repository.
type RepositoryGrant struct {
	// Exact owner/repository. Wildcards are not supported.
	// +kubebuilder:validation:Pattern="^[a-zA-Z0-9_][a-zA-Z0-9_.-]*/[a-zA-Z0-9_.-]+$"
	Repository string `json:"repository"`
	// +kubebuilder:validation:MinItems=1
	// +listType=set
	Namespaces []string `json:"namespaces"`
	// Secret in the operator's credential namespace. Omit to disable managed registration.
	APITokenSecretName string `json:"apiTokenSecretName,omitempty"`
	// Approval for existing identities does not grant remote management rights.
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=secretName
	ExistingRunners []ExistingRunnerGrant                  `json:"existingRunners,omitempty"`
	JobEgress       []networkingv1.NetworkPolicyEgressRule `json:"jobEgress,omitempty"`
	BuildKitEgress  []networkingv1.NetworkPolicyEgressRule `json:"buildKitEgress,omitempty"`
	AllowBuildKit   bool                                   `json:"allowBuildKit,omitempty"`
	JobPullSecret   string                                 `json:"jobPullSecret,omitempty"`
}

// ExistingRunnerGrant binds an administrator-approved identity to a specific Secret.
type ExistingRunnerGrant struct {
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:validation:MinLength=1
	SecretName string `json:"secretName"`
	// +kubebuilder:validation:Format=uuid
	UUID string `json:"uuid"`
}

type ForgejoInstanceStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
