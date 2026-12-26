// Package certificates manages installation-scoped BuildKit mutual TLS.
package certificates

import (
	"bytes"
	"context"
	"crypto/x509"
	"strconv"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	"k8s.io/client-go/kubernetes"
)

const (
	BuildKitCASecret  = "buildkit-ca"
	CAHashAnnotation  = "krunner.forgejo.org/ca-sha256"
	TLSHashAnnotation = "krunner.forgejo.org/tls-sha256"
)

// Manager reconciles certificates in serialized infrastructure passes. It
// retains no signer or Secret between passes.
type Manager struct {
	client kubernetes.Interface
	id     kube.Identity
	now    func() time.Time
}

// New uses the wall clock when now is nil.
func New(client kubernetes.Interface, id kube.Identity, now func() time.Time) *Manager {
	if now == nil {
		now = time.Now
	}
	return &Manager{client: client, id: id, now: now}
}

// Authority is the verified signer for one pass. Discard it before the next
// EnsureCA, so all shard and client checks observe the same CA generation.
type Authority struct {
	manager    *Manager
	signer     pair
	roots      *x509.CertPool
	publicPEM  []byte
	generation string
	renewAt    time.Time
}

// RenewAt returns the earliest renewal boundary seen in this pass.
func (a *Authority) RenewAt() time.Time { return a.renewAt }

// EnsureCA returns ErrPending when a missing, invalid or expiring signer
// requires all builder consumers to drain before proceeding.
func (m *Manager) EnsureCA(ctx context.Context, busy bool) (*Authority, error) {
	if err := m.id.Check(ctx, m.client); err != nil {
		return nil, err
	}
	labels := m.id.Labels(kube.RoleController, "", "")
	s, err := m.observe(ctx, m.id.Namespace, BuildKitCASecret, labels)
	if err != nil {
		return nil, err
	}
	now := m.now()
	signer := parsePair(s.Data)
	renew := !signer.validSigner(now)
	if renew {
		if busy {
			return nil, core.ErrPending
		}
		signer, s.Data, err = issue(signerTemplate(now), nil)
		if err != nil {
			return nil, err
		}
	}

	generation := signer.fingerprint()
	if err := m.persist(ctx, s, generation, "", renew); err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(signer.cert)
	return &Authority{
		manager: m, signer: signer, roots: roots,
		renewAt:   signer.cert.NotAfter.Add(-rolloverBefore),
		publicPEM: s.Data[profile.KeyCert], generation: generation,
	}, nil
}

// EnsureServer returns the public leaf fingerprint for the Deployment template.
// A shard is not ready until the current Pod revision carries the same hash.
func (a *Authority) EnsureServer(ctx context.Context, pool, poolUID string, index int32, busy bool) (string, error) {
	if pool == "" || poolUID == "" || index < 0 {
		return "", core.ErrConflict
	}
	id := a.manager.id
	labels := id.Labels(kube.RoleBuildKit, pool, poolUID)
	labels[kube.ShardLabel] = strconv.FormatInt(int64(index), 10)
	service := kube.ShardName(pool, index)
	dns := service + "." + id.Namespace + ".svc"
	want := leaf{name: dns, dns: []string{dns, dns + ".cluster.local"}, usage: x509.ExtKeyUsageServerAuth}
	return a.ensureLeaf(ctx, id.Namespace, service+"-server", labels, want, busy)
}

// EnsureClient must only be called after verifying the pool's namespace grant.
// A client is shared by the pool, so busy includes all its old builder bindings.
func (a *Authority) EnsureClient(ctx context.Context, namespace, pool, poolUID string, busy bool) error {
	if namespace == "" || namespace == a.manager.id.Namespace || pool == "" || poolUID == "" {
		return core.ErrConflict
	}
	labels := a.manager.id.Labels(kube.RoleJob, pool, poolUID)
	want := leaf{name: "krunner-" + pool, usage: x509.ExtKeyUsageClientAuth}
	_, err := a.ensureLeaf(ctx, namespace, profile.BuildKitClientSecret, labels, want, busy)
	return err
}

func (a *Authority) ensureLeaf(ctx context.Context, namespace, name string, labels map[string]string,
	want leaf, busy bool,
) (string, error) {
	m := a.manager
	s, err := m.observe(ctx, namespace, name, labels)
	if err != nil {
		return "", err
	}
	now := m.now()
	if !a.signer.cert.NotAfter.After(now.Add(rolloverBefore)) {
		return "", core.ErrPending
	}
	p := parsePair(s.Data)
	renew := !bytes.Equal(s.Data[profile.KeyCA], a.publicPEM) || !a.validLeaf(p, want, now)
	if renew {
		if busy {
			return "", core.ErrPending
		}
		p, s.Data, err = issue(want.template(now, a.signer.cert), a)
		if err != nil {
			return "", err
		}
	}

	hash := p.fingerprint()
	if err := m.persist(ctx, s, a.generation, hash, renew); err != nil {
		return "", err
	}
	if at := p.cert.NotAfter.Add(-renewBefore); at.Before(a.renewAt) {
		a.renewAt = at
	}
	return hash, nil
}
