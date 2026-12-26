package kube

import (
	"context"

	"github.com/vdccc/forgejo-krunner/internal/core"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// EnsurePolicy owns the spec, not third-party metadata. The caller supplies the
// authorized namespace and the full set of immutable identity labels.
func EnsurePolicy(ctx context.Context, client kubernetes.Interface, id Identity, desired *networkingv1.NetworkPolicy) error {
	policies := client.NetworkingV1().NetworkPolicies(desired.Namespace)
	current, err := policies.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = policies.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if err := id.CheckObject(current, desired.Namespace, desired.Name, current.UID, desired.Labels); err != nil {
		return err
	}
	if current.DeletionTimestamp != nil {
		return core.ErrPending
	}
	if equality.Semantic.DeepEqual(current.Spec, desired.Spec) {
		return nil
	}
	current.Spec = desired.Spec
	_, err = policies.Update(ctx, current, metav1.UpdateOptions{})
	return err
}
