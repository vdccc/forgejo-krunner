package certificates

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Admission failures may include the submitted Secret. Keep the error chain
// available to callers, but never render a server response body.
type secretError struct{ cause error }

func (e secretError) Error() string {
	return "certificate Secret request failed: " + string(apierrors.ReasonForError(e.cause))
}

func (e secretError) Unwrap() error { return e.cause }

// observe returns a private, mutable object. Only NotFound yields an empty
// UID, which requires a create rather than an unconditional update.
func (m *Manager) observe(ctx context.Context, namespace, name string, labels map[string]string) (*v1.Secret, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, err := m.client.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return &v1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels},
			Type:       v1.SecretTypeOpaque,
		}, nil
	}
	if err != nil {
		return nil, secretError{err}
	}
	if err := m.id.CheckObject(s, namespace, name, s.UID, labels); err != nil {
		return nil, err
	}
	if s.ResourceVersion == "" {
		return nil, core.ErrConflict
	}
	if s.DeletionTimestamp != nil {
		return nil, core.ErrPending
	}
	return s, nil
}

func (m *Manager) persist(ctx context.Context, s *v1.Secret, caHash, leafHash string, renewed bool) error {
	if !renewed && s.Annotations[CAHashAnnotation] == caHash && s.Annotations[TLSHashAnnotation] == leafHash {
		return nil
	}
	if err := m.id.Check(ctx, m.client); err != nil {
		return err
	}
	if s.Annotations == nil {
		s.Annotations = make(map[string]string, 2)
	}
	s.Annotations[CAHashAnnotation] = caHash
	if leafHash != "" {
		s.Annotations[TLSHashAnnotation] = leafHash
	} else {
		delete(s.Annotations, TLSHashAnnotation)
	}

	live, err := m.write(ctx, s)
	if err != nil {
		return err
	}
	uid := s.UID
	if uid == "" {
		uid = live.UID
	}
	if err := m.id.CheckObject(live, s.Namespace, s.Name, uid, s.Labels); err != nil {
		return err
	}
	if live.ResourceVersion == "" || live.DeletionTimestamp != nil ||
		live.Annotations[CAHashAnnotation] != caHash || live.Annotations[TLSHashAnnotation] != leafHash ||
		!maps.EqualFunc(live.Data, s.Data, bytes.Equal) {
		return core.ErrConflict
	}
	return nil
}

// Resolve a lost response by reading back the exact proposed generation. Do
// not generate a second key or retry a mutation after an uncertain result.
func (m *Manager) write(ctx context.Context, s *v1.Secret) (*v1.Secret, error) {
	secrets := m.client.CoreV1().Secrets(s.Namespace)
	var live *v1.Secret
	var err error
	if s.UID == "" {
		live, err = secrets.Create(ctx, s, metav1.CreateOptions{})
	} else {
		live, err = secrets.Update(ctx, s, metav1.UpdateOptions{})
	}
	if err == nil {
		return live, nil
	}
	if apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err) {
		return nil, fmt.Errorf("%w: %w", core.ErrConflict, secretError{err})
	}
	status, known := errors.AsType[*apierrors.StatusError](err)
	if known && status.Status().Code < 500 && !apierrors.IsTimeout(err) {
		return nil, secretError{err}
	}
	if ctx.Err() != nil {
		return nil, fmt.Errorf("%w: %w", core.ErrAmbiguous, ctx.Err())
	}
	live, err = secrets.Get(ctx, s.Name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", core.ErrAmbiguous, secretError{err})
	}
	return live, nil
}

// Retire removes only the installation signer. The caller must retire all
// builders and clients first and wait for confirmation before teardown.
func (m *Manager) Retire(ctx context.Context) error {
	if err := m.id.Check(ctx, m.client); err != nil {
		return err
	}
	ns := m.id.Namespace
	labels := m.id.Labels(kube.RoleController, "", "")
	s, err := m.observe(ctx, ns, BuildKitCASecret, labels)
	if err != nil || s.UID == "" {
		return err
	}
	remove := m.client.CoreV1().Secrets(ns).Delete
	if err := kube.DeleteOwned(ctx, m.id, s, ns, BuildKitCASecret, s.UID, labels, remove); err != nil {
		return secretError{err}
	}
	live, err := m.observe(ctx, ns, BuildKitCASecret, labels)
	if err != nil {
		return err
	}
	if live.UID != "" {
		return core.ErrPending
	}
	return nil
}
