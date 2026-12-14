package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=".spec.instanceRef"
// +kubebuilder:printcolumn:name="Repository",type=string,JSONPath=".spec.repository"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Jobs",type=string,JSONPath=".status.jobNamespace"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// ForgejoRunner provisions one repository runner and its own isolated jobs namespace.
type ForgejoRunner struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ForgejoRunnerSpec   `json:"spec"`
	Status            ForgejoRunnerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

type ForgejoRunnerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ForgejoRunner `json:"items"`
}

type ForgejoRunnerSpec struct {
	// Name of the administrator-managed ForgejoInstance.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="instanceRef is immutable"
	// +kubebuilder:validation:MinLength=1
	InstanceRef string `json:"instanceRef"`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="repository is immutable"
	// +kubebuilder:validation:Pattern="^[a-zA-Z0-9_][a-zA-Z0-9_.-]*/[a-zA-Z0-9_.-]+$"
	Repository string `json:"repository"`
	// Bare runs-on label. The plugin routing suffix is supplied by the operator.
	// +kubebuilder:default="ubuntu-latest"
	// +kubebuilder:validation:Pattern="^[A-Za-z0-9][A-Za-z0-9_.-]*$"
	// +kubebuilder:validation:MaxLength=63
	Label string `json:"label,omitempty"`
	// Increment to request replacement of a managed runner identity.
	// +kubebuilder:validation:Minimum=0
	CredentialRevision int64 `json:"credentialRevision,omitempty"`
	Suspend            bool  `json:"suspend,omitempty"`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="registration is immutable; rotate the referenced Secret instead"
	Registration RegistrationSpec `json:"registration"`
	// Omit to disable the builder. Enabling grants every job a client certificate.
	BuildKit *BuildKitSpec `json:"buildKit,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="(has(self.managed) && self.managed) != has(self.existingSecret)",message="choose exactly one of managed: true or existingSecret"
type RegistrationSpec struct {
	Managed        bool               `json:"managed,omitempty"`
	ExistingSecret *ExistingSecretRef `json:"existingSecret,omitempty"`
}

// ExistingSecretRef is a local reference to a runner token, not an API credential.
type ExistingSecretRef struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:default="token"
	// +kubebuilder:validation:Pattern="^[A-Za-z0-9._-]+$"
	TokenKey string `json:"tokenKey,omitempty"`
	// Required only for a token-only Secret. Otherwise read the uuid key from the Secret.
	// +kubebuilder:validation:Format=uuid
	UUID string `json:"uuid,omitempty"`
}

type BuildKitSpec struct {
	// +kubebuilder:default="6Gi"
	// +kubebuilder:validation:MinLength=1
	CacheSize        string  `json:"cacheSize,omitempty"`
	StorageClassName *string `json:"storageClassName,omitempty"`
	// Retain the cache claim and its namespace for manual recovery.
	RetainCache bool `json:"retainCache,omitempty"`
}

// ForgejoRunnerStatus holds non-sensitive identifiers for reconciliation and cleanup.
type ForgejoRunnerStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions          []metav1.Condition  `json:"conditions,omitempty"`
	InstanceUID         types.UID           `json:"instanceUID,omitempty"`
	BaseURL             string              `json:"baseURL,omitempty"`
	JobNamespace        string              `json:"jobNamespace,omitempty"`
	BuilderNamespace    string              `json:"builderNamespace,omitempty"`
	BuildKitEndpoint    string              `json:"buildKitEndpoint,omitempty"`
	JobNamespaceUID     types.UID           `json:"jobNamespaceUID,omitempty"`
	BuilderNamespaceUID types.UID           `json:"builderNamespaceUID,omitempty"`
	Registration        *RegistrationStatus `json:"registration,omitempty"`
	BuildKit            *BuildKitSpec       `json:"buildKit,omitempty"`
}

// RegistrationStatus records ownership evidence, never token data.
type RegistrationStatus struct {
	Attempt                      string `json:"attempt,omitempty"`
	RepoID                       int64  `json:"repoID,omitempty"`
	RunnerID                     int64  `json:"runnerID,omitempty"`
	UUID                         string `json:"uuid,omitempty"`
	Revision                     int64  `json:"revision,omitempty"`
	CredentialSecretName         string `json:"credentialSecretName,omitempty"`
	InstanceCredentialSecretName string `json:"instanceCredentialSecretName,omitempty"`
	CAConfigMapName              string `json:"caConfigMapName,omitempty"`
	ClaimName                    string `json:"claimName,omitempty"`
}
