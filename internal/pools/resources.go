package pools

import (
	"context"
	"maps"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Reconcile uses a validated, defaulted pool and its complete consumer snapshot.
// A nil builder means unbound or unavailable; the controller separately gates
// dispatch on the availability of the requested builder.
func (m *Manager) Reconcile(ctx context.Context, p *poolapi.RunnerPool, namespace string,
	builder *poolapi.BuildKitPool, ca *certificates.Authority, active []core.Execution,
) error {
	ns, err := m.Authorize(ctx, p)
	if err != nil {
		return err
	}
	if ns != namespace || (builder != nil && builder.Name != p.Spec.BuildKitPool) {
		return core.ErrConflict
	}
	if err := m.ensureQuota(ctx, p, ns, active); err != nil {
		return err
	}
	if err := kube.EnsurePolicy(ctx, m.Client, m.Identity, m.jobPolicy(p, ns)); err != nil {
		return err
	}
	pull := kube.PullSecrets(m.ImagePullSecrets)
	if err := m.ensureAccount(ctx, m.jobMeta(p, ns, profile.JobServiceAccount), pull); err != nil {
		return err
	}
	if err := m.ensureAccount(ctx, m.runnerAccount(p), pull); err != nil {
		return err
	}
	if err := m.ensureTrust(ctx, p, ns, len(active) != 0); err != nil {
		return err
	}
	return m.ensureBuilder(ctx, p, ns, builder, ca, active)
}

func (m *Manager) runnerAccount(p *poolapi.RunnerPool) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:      kube.RunnerServiceAccount(p.Name),
		Namespace: m.Identity.Namespace,
		Labels:    m.Identity.Labels(kube.RoleRunner, p.Name, string(p.UID)),
	}
}

func (m *Manager) ensureAccount(ctx context.Context, meta metav1.ObjectMeta, pull []v1.LocalObjectReference) error {
	accounts := m.Client.CoreV1().ServiceAccounts(meta.Namespace)
	sa, err := accounts.Get(ctx, meta.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = accounts.Create(ctx, &v1.ServiceAccount{
			ObjectMeta: meta, ImagePullSecrets: pull, AutomountServiceAccountToken: new(false),
		}, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if err := m.checkCurrent(sa, meta); err != nil {
		return err
	}
	if sa.AutomountServiceAccountToken != nil && !*sa.AutomountServiceAccountToken && slices.Equal(sa.ImagePullSecrets, pull) {
		return nil
	}
	sa.AutomountServiceAccountToken = new(false)
	sa.ImagePullSecrets = pull
	_, err = accounts.Update(ctx, sa, metav1.UpdateOptions{})
	return err
}

func (m *Manager) checkCurrent(obj metav1.Object, meta metav1.ObjectMeta) error {
	if err := m.Identity.CheckObject(obj, meta.Namespace, meta.Name, obj.GetUID(), meta.Labels); err != nil {
		return err
	}
	if obj.GetDeletionTimestamp() != nil {
		return core.ErrPending
	}
	return nil
}

func (m *Manager) ensureTrust(ctx context.Context, p *poolapi.RunnerPool, ns string, busy bool) error {
	meta := m.jobMeta(p, ns, m.Identity.Release+"-trust")
	if len(m.TrustBundle) == 0 {
		if busy {
			return nil
		}
		return m.removeConfig(ctx, meta)
	}
	client := m.Client.CoreV1().ConfigMaps(ns)
	data := map[string]string{profile.KeyCA: string(m.TrustBundle)}
	current, err := client.Get(ctx, meta.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = client.Create(ctx, &v1.ConfigMap{ObjectMeta: meta, Data: data}, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if err := m.checkCurrent(current, meta); err != nil {
		return err
	}
	if maps.Equal(current.Data, data) {
		return nil
	}
	current.Data = data
	_, err = client.Update(ctx, current, metav1.UpdateOptions{})
	return err
}
