package poolapi

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// Decode separately from Validate: an invalid or terminating pool is still part
// of the controller's inventory and can require a status update or cleanup.
func decodePool[T RunnerPool | BuildKitPool](u *unstructured.Unstructured) (*T, error) {
	p := new(T)
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, p); err != nil {
		return nil, fmt.Errorf("decode pool: %w", err)
	}
	return p, nil
}

func encodePool[T RunnerPool | BuildKitPool](p *T, kind string) (*unstructured.Unstructured, error) {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(p)
	if err != nil {
		return nil, fmt.Errorf("encode %s: %w", kind, err)
	}
	u := &unstructured.Unstructured{Object: m}
	u.SetAPIVersion(Group + "/" + Version)
	u.SetKind(kind)
	return u, nil
}

func RunnerPoolFromUnstructured(u *unstructured.Unstructured) (*RunnerPool, error) {
	p, err := decodePool[RunnerPool](u)
	if err != nil {
		return nil, err
	}
	p.SetGroupVersionKind(RunnerPoolGVR.GroupVersion().WithKind("RunnerPool"))
	return p, nil
}

func RunnerPoolToUnstructured(p *RunnerPool) (*unstructured.Unstructured, error) {
	return encodePool[RunnerPool](p, "RunnerPool")
}

func BuildKitPoolFromUnstructured(u *unstructured.Unstructured) (*BuildKitPool, error) {
	p, err := decodePool[BuildKitPool](u)
	if err != nil {
		return nil, err
	}
	p.SetGroupVersionKind(BuildKitPoolGVR.GroupVersion().WithKind("BuildKitPool"))
	return p, nil
}

func BuildKitPoolToUnstructured(p *BuildKitPool) (*unstructured.Unstructured, error) {
	return encodePool[BuildKitPool](p, "BuildKitPool")
}
