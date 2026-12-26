// Package pools provisions authorized job namespaces and their execution resources.
package pools

import (
	"context"
	"fmt"
	"strings"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
)

const (
	Restricted = "restricted"
	Dynamic    = "dynamic"
)

// Manager reads immutable installation configuration and a per-pass snapshot of
// grants and active job profiles. The controller serializes resource mutations.
type Manager struct {
	Client                   kubernetes.Interface
	Identity                 kube.Identity
	Mode                     string
	ControllerServiceAccount string
	Grants                   map[string]string // pool name -> job namespace
	ActiveProfiles           map[string]profile.Job // reservation UID -> launch profile
	ExtraEgress              []networkingv1.NetworkPolicyEgressRule
	ImagePullSecrets         []string
	TrustBundle              []byte
}

// JobNamespace derives the default namespace, never authorization to use it.
func JobNamespace(id kube.Identity, pool string) string {
	return "krunner-jobs-" + id.ReleaseHash()[:8] + "-" + pool
}

func (m *Manager) namespace(p *poolapi.RunnerPool) (string, error) {
	if p.UID == "" || p.Namespace != m.Identity.Namespace || p.Name == "" {
		return "", core.ErrConflict
	}
	var ns string
	switch m.Mode {
	case Restricted:
		ns = m.Grants[p.Name]
		if ns == "" {
			return "", fmt.Errorf("no job namespace grant: %w", core.ErrForbidden)
		}
		for other, granted := range m.Grants {
			if other != p.Name && granted == ns {
				return "", fmt.Errorf("reused job namespace: %w", core.ErrConflict)
			}
		}
	case Dynamic:
		ns = JobNamespace(m.Identity, p.Name)
	default:
		return "", core.ErrForbidden
	}
	if len(validation.IsDNS1123Label(ns)) != 0 || ns == m.Identity.Namespace ||
		ns == "default" || strings.HasPrefix(ns, "kube-") ||
		(p.Status.JobNamespace != "" && p.Status.JobNamespace != ns) {
		return "", fmt.Errorf("invalid job namespace: %w", core.ErrConflict)
	}
	return ns, nil
}

// Bootstrap returns a dynamic namespace UID before writing anything beneath it.
// Persist the UID in pool status and repeat Bootstrap before using the grant.
func (m *Manager) Bootstrap(ctx context.Context, p *poolapi.RunnerPool) (string, string, error) {
	ns, err := m.namespace(p)
	if err != nil {
		return "", "", err
	}
	if err := m.Identity.Check(ctx, m.Client); err != nil {
		return "", "", err
	}
	var uid string
	if m.Mode == Dynamic {
		uid, err = m.dynamicNamespace(ctx, p, ns, true)
		if err != nil {
			return "", "", err
		}
		if p.Status.JobNamespaceUID == "" {
			return ns, uid, nil
		}
	}
	if err := m.authorize(ctx, p, ns, m.Mode == Dynamic); err != nil {
		return "", "", err
	}
	return ns, uid, nil
}

func (m *Manager) dynamicNamespace(ctx context.Context, p *poolapi.RunnerPool, name string, create bool) (string, error) {
	labels := m.Identity.Labels(kube.RoleJob, p.Name, string(p.UID))
	labels["pod-security.kubernetes.io/enforce"] = "restricted"
	prior := p.Status.JobNamespaceUID
	client := m.Client.CoreV1().Namespaces()
	ns, err := client.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) && create && prior == "" {
		desired := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
		ns, err = client.Create(ctx, desired, metav1.CreateOptions{})
	}
	if apierrors.IsNotFound(err) {
		return "", fmt.Errorf("job namespace disappeared: %w", core.ErrConflict)
	}
	if err != nil {
		return "", err
	}
	if ns.DeletionTimestamp != nil || (prior != "" && prior != string(ns.UID)) {
		return "", core.ErrConflict
	}
	if err := m.Identity.CheckObject(ns, "", name, ns.UID, labels); err != nil {
		return "", err
	}
	return string(ns.UID), nil
}

func (m *Manager) grant(p *poolapi.RunnerPool, ns string) *v1.ConfigMap {
	return &v1.ConfigMap{
		ObjectMeta: m.jobMeta(p, ns, m.Identity.Release+"-grant"),
		Data:       map[string]string{"release": m.Identity.ReleaseHash(), "pool": p.Name},
	}
}

func (m *Manager) checkGrant(ctx context.Context, desired *v1.ConfigMap, create bool) error {
	client := m.Client.CoreV1().ConfigMaps(desired.Namespace)
	grant, err := client.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) && create {
		grant, err = client.Create(ctx, desired, metav1.CreateOptions{})
	}
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("job namespace grant absent: %w", core.ErrForbidden)
	}
	if err != nil {
		return err
	}
	if grant.DeletionTimestamp != nil || grant.Data["release"] != desired.Data["release"] ||
		grant.Data["pool"] != desired.Data["pool"] {
		return fmt.Errorf("mismatched job namespace grant: %w", core.ErrConflict)
	}
	if m.Mode == Dynamic {
		return m.Identity.CheckObject(grant, desired.Namespace, desired.Name, grant.UID, desired.Labels)
	}
	return nil
}

// Authorize verifies an existing grant without provisioning anything. A stale
// status alone must not authorize recovery or cleanup in another namespace.
func (m *Manager) Authorize(ctx context.Context, p *poolapi.RunnerPool) (string, error) {
	ns, err := m.namespace(p)
	if err != nil {
		return "", err
	}
	if err := m.Identity.Check(ctx, m.Client); err != nil {
		return "", err
	}
	if m.Mode == Dynamic {
		if p.Status.JobNamespaceUID == "" {
			return "", core.ErrForbidden
		}
		if _, err := m.dynamicNamespace(ctx, p, ns, false); err != nil {
			return "", err
		}
	}
	if err := m.authorize(ctx, p, ns, false); err != nil {
		return "", err
	}
	return ns, nil
}

func (m *Manager) jobMeta(p *poolapi.RunnerPool, ns, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name: name, Namespace: ns,
		Labels: m.Identity.Labels(kube.RoleJob, p.Name, string(p.UID)),
	}
}
