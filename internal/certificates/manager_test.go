package certificates

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

const (
	control    = "control"
	jobs       = "jobs-ubuntu"
	serverName = "buildkit-shared-0-server"
	clientName = profile.BuildKitClientSecret
)

type fixture struct {
	client *fake.Clientset
	id     kube.Identity
	now    time.Time
}

func setup() *fixture {
	id := kube.Identity{Namespace: control, Release: "test", Installation: "install-uid"}
	anchor := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: control, Name: "test-identity", UID: types.UID(id.Installation),
			Labels: map[string]string{kube.OwnerLabel: "Helm", kube.ReleaseLabel: id.ReleaseHash()},
			Annotations: map[string]string{
				"meta.helm.sh/release-name": id.Release, "meta.helm.sh/release-namespace": control,
			},
		},
		Immutable: new(true),
	}
	f := &fixture{
		client: fake.NewClientset(anchor), id: id,
		now: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
	}
	f.client.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		s := action.(ktesting.CreateAction).GetObject().(*v1.Secret)
		s.UID, s.ResourceVersion = types.UID("uid-"+s.Name), "1"
		return false, nil, nil
	})
	return f
}

func (f *fixture) manager() *Manager {
	return New(f.client, f.id, func() time.Time { return f.now })
}

func (f *fixture) signer(t *testing.T) *Authority {
	t.Helper()
	ca, err := f.manager().EnsureCA(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

func (f *fixture) reconcile(t *testing.T) string {
	t.Helper()
	ca := f.signer(t)
	hash, err := ca.EnsureServer(t.Context(), "shared", "builder-uid", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := ca.EnsureClient(t.Context(), jobs, "ubuntu", "runner-uid", false); err != nil {
		t.Fatal(err)
	}
	return hash
}

func (f *fixture) get(t *testing.T, name string) *v1.Secret {
	t.Helper()
	ns := control
	if name == clientName {
		ns = jobs
	}
	s, err := f.client.CoreV1().Secrets(ns).Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (f *fixture) put(t *testing.T, s *v1.Secret) {
	t.Helper()
	if _, err := f.client.CoreV1().Secrets(s.Namespace).Update(t.Context(), s, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) noWrites(t *testing.T) {
	t.Helper()
	for _, action := range f.client.Actions() {
		if action.GetVerb() != "get" {
			t.Fatalf("unexpected %s on %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
}

func certificate(t *testing.T, s *v1.Secret) *x509.Certificate {
	t.Helper()
	pair, err := tls.X509KeyPair(s.Data[profile.KeyCert], s.Data[profile.KeyKey])
	if err != nil {
		t.Fatal(err)
	}
	pub, ok := pair.Leaf.PublicKey.(*ecdsa.PublicKey)
	if !ok || pub.Curve != elliptic.P256() {
		t.Fatalf("%s: expected P-256", s.Name)
	}
	return pair.Leaf
}

func TestCurrentGeneration(t *testing.T) {
	f := setup()
	hash := f.reconcile(t)
	ca := f.get(t, BuildKitCASecret)
	root := certificate(t, ca)
	if !root.IsCA || !root.NotAfter.Equal(f.now.AddDate(10, 0, 0)) || root.CheckSignatureFrom(root) != nil {
		t.Fatal("expected self-signed ten-year authority")
	}
	generation := fmt.Sprintf("%x", sha256.Sum256(root.Raw))
	if ca.Annotations[CAHashAnnotation] != generation {
		t.Fatal("signer fingerprint does not match public certificate")
	}
	for _, name := range []string{serverName, clientName} {
		s := f.get(t, name)
		if len(s.Data) != 3 || !bytes.Equal(s.Data[profile.KeyCA], ca.Data[profile.KeyCert]) ||
			bytes.Equal(s.Data[profile.KeyKey], ca.Data[profile.KeyKey]) || s.Annotations[CAHashAnnotation] != generation {
			t.Fatalf("%s does not contain only leaf credentials and public trust", name)
		}
		c := certificate(t, s)
		if !c.NotAfter.Equal(f.now.Add(365*24*time.Hour)) || c.CheckSignatureFrom(root) != nil {
			t.Fatalf("%s: expected annual leaf signed by current CA", name)
		}
	}
	server := certificate(t, f.get(t, serverName))
	if server.VerifyHostname("buildkit-shared-0.control.svc") != nil ||
		server.VerifyHostname("buildkit-shared-0.control.svc.cluster.local") != nil ||
		hash != fmt.Sprintf("%x", sha256.Sum256(server.Raw)) || server.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth {
		t.Fatal("unexpected server identity or Deployment fingerprint")
	}
	client := certificate(t, f.get(t, clientName))
	if client.Subject.CommonName != "krunner-ubuntu" || client.ExtKeyUsage[0] != x509.ExtKeyUsageClientAuth {
		t.Fatal("unexpected client identity")
	}
}

func TestConvergence(t *testing.T) {
	f := setup()
	hash := f.reconcile(t)
	f.client.ClearActions()
	if hash != f.reconcile(t) {
		t.Fatal("restarted with different server generation")
	}
	f.noWrites(t)
	reads := make(map[string]int)
	for _, action := range f.client.Actions() {
		if action.GetResource().Resource == "secrets" {
			reads[action.(ktesting.GetAction).GetName()]++
		}
	}
	if len(reads) != 3 || reads[BuildKitCASecret] != 1 || reads[serverName] != 1 || reads[clientName] != 1 {
		t.Fatalf("Secret reads per infrastructure pass: %v", reads)
	}

	s := f.get(t, serverName)
	s.Labels["unrelated"] = "preserved"
	s.Annotations[CAHashAnnotation] = "stale"
	f.put(t, s)
	if hash != f.reconcile(t) {
		t.Fatal("annotation drift rotated a valid certificate")
	}
	live := f.get(t, serverName)
	if live.Labels["unrelated"] != "preserved" || live.Annotations[CAHashAnnotation] == "stale" ||
		!bytes.Equal(s.Data[profile.KeyKey], live.Data[profile.KeyKey]) {
		t.Fatal("failed to repair only managed metadata")
	}
}

func TestRenewalDrainsOnlyConsumers(t *testing.T) {
	f := setup()
	first := f.reconcile(t)
	client := f.get(t, clientName)
	f.now = certificate(t, client).NotAfter.Add(-30 * 24 * time.Hour)
	ca := f.signer(t)
	f.client.ClearActions()
	if hash, err := ca.EnsureServer(t.Context(), "shared", "builder-uid", 0, true); !errors.Is(err, core.ErrPending) || hash != "" {
		t.Fatalf("busy shard renewal: %v", err)
	}
	if err := ca.EnsureClient(t.Context(), jobs, "ubuntu", "runner-uid", true); !errors.Is(err, core.ErrPending) {
		t.Fatalf("busy pool renewal: %v", err)
	}
	f.noWrites(t)

	second, err := ca.EnsureServer(t.Context(), "shared", "builder-uid", 0, false)
	if err != nil || second == first {
		t.Fatalf("idle shard did not renew: %v", err)
	}
	if !bytes.Equal(client.Data[profile.KeyKey], f.get(t, clientName).Data[profile.KeyKey]) {
		t.Fatal("shard renewal affected an active client")
	}
	f.now = f.now.Add(31 * 24 * time.Hour)
	if f.reconcile(t) != second || bytes.Equal(client.Data[profile.KeyKey], f.get(t, clientName).Data[profile.KeyKey]) {
		t.Fatal("expired client was not renewed independently")
	}
}

func TestSignerRolloverRecovery(t *testing.T) {
	f := setup()
	f.reconcile(t)
	root := certificate(t, f.get(t, BuildKitCASecret))
	f.now = root.NotAfter.Add(-100 * 24 * time.Hour)
	old := f.reconcile(t)
	if !certificate(t, f.get(t, serverName)).NotAfter.Equal(root.NotAfter) {
		t.Fatal("uncapped leaf expiry")
	}
	f.now = root.NotAfter.Add(-60 * 24 * time.Hour)
	f.client.ClearActions()
	if ca, err := f.manager().EnsureCA(t.Context(), true); ca != nil || !errors.Is(err, core.ErrPending) {
		t.Fatalf("CA rollover must block new assignments before renewal window: %v", err)
	}
	f.noWrites(t)

	ca := f.signer(t)
	current := f.get(t, BuildKitCASecret)
	if root.Equal(certificate(t, current)) {
		t.Fatal("idle signer failed to roll over")
	}
	second, err := ca.EnsureServer(t.Context(), "shared", "builder-uid", 0, false)
	if err != nil || second == old {
		t.Fatalf("new CA reused previous Deployment generation: %v", err)
	}
	// Simulate interrupted rollout, with metadata and trust already advanced
	// but the actual client certificate still signed by the old root.
	client := f.get(t, clientName)
	client.Data[profile.KeyCA] = current.Data[profile.KeyCert]
	client.Annotations[CAHashAnnotation] = current.Annotations[CAHashAnnotation]
	f.put(t, client)
	ca = f.signer(t)
	if err := ca.EnsureClient(t.Context(), jobs, "ubuntu", "runner-uid", true); !errors.Is(err, core.ErrPending) {
		t.Fatalf("accepted unverified stale client generation: %v", err)
	}
	if f.reconcile(t) != second || certificate(t, f.get(t, clientName)).CheckSignatureFrom(certificate(t, current)) != nil {
		t.Fatal("restart failed to finish partial generation without rolling current shard")
	}
}
