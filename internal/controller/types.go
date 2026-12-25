package controller

import (
	"regexp"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

type RunnerPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              RunnerPoolSpec   `json:"spec"`
	Status            RunnerPoolStatus `json:"status,omitempty"`
}

type RunnerPoolSpec struct {
	Label         string `json:"label"`
	Image         string `json:"image"`
	MaxConcurrent int32  `json:"maxConcurrent"`
	BuildKitPool  string `json:"buildkitPool,omitempty"`
}

type RunnerPoolStatus struct {
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	JobNamespace       string             `json:"jobNamespace,omitempty"`
	ActiveRunners      int32              `json:"activeRunners"`
	WaitingJobs        int32              `json:"waitingJobs"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}

type BuildKitPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BuildKitPoolSpec   `json:"spec"`
	Status            BuildKitPoolStatus `json:"status,omitempty"`
}

type BuildKitPoolSpec struct {
	Shards           int32  `json:"shards"`
	SlotsPerShard    int32  `json:"slotsPerShard"`
	StorageSize      string `json:"storageSize"`
	StorageClassName string `json:"storageClassName,omitempty"`
}

type BuildKitPoolStatus struct {
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	Shards             int32              `json:"shards"`
	ReadyShards        int32              `json:"readyShards"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}

// buildkitResult is the per-BuildKitPool outcome consumed by the reconcile loop.
type buildkitResult struct {
	Valid       bool
	Reason      string
	Message     string
	Shards      int32
	ReadyShards int32
}

func RunnerPoolFromUnstructured(u *unstructured.Unstructured) (*RunnerPool, error) {
	var p RunnerPool
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &p); err != nil {
		return nil, err
	}
	if p.Name == "" {
		p.Name = u.GetName()
	}
	if p.Namespace == "" {
		p.Namespace = u.GetNamespace()
	}
	p.APIVersion = Group + "/" + Version
	p.Kind = "RunnerPool"
	return &p, nil
}

func RunnerPoolToUnstructured(p *RunnerPool) (*unstructured.Unstructured, error) {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(p)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{Object: m}
	u.SetAPIVersion(Group + "/" + Version)
	u.SetKind("RunnerPool")
	return u, nil
}

func BuildKitPoolFromUnstructured(u *unstructured.Unstructured) (*BuildKitPool, error) {
	var p BuildKitPool
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &p); err != nil {
		return nil, err
	}
	if p.Name == "" {
		p.Name = u.GetName()
	}
	if p.Namespace == "" {
		p.Namespace = u.GetNamespace()
	}
	p.APIVersion = Group + "/" + Version
	p.Kind = "BuildKitPool"
	return &p, nil
}

func BuildKitPoolToUnstructured(p *BuildKitPool) (*unstructured.Unstructured, error) {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(p)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{Object: m}
	u.SetAPIVersion(Group + "/" + Version)
	u.SetKind("BuildKitPool")
	return u, nil
}

var (
	dnsLabelRE    = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$`)
	runnerLabelRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)
	imageDigestRE = regexp.MustCompile(`^\S+@sha256:[0-9a-f]{64}$`)
)

func validDNSLabel(s string) bool {
	return dnsLabelRE.MatchString(s)
}

func validRunnerLabel(s string) bool {
	return runnerLabelRE.MatchString(s)
}

func validImageDigest(s string) bool {
	return imageDigestRE.MatchString(s)
}
