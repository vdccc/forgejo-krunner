package certificates

import (
	"bytes"
	"crypto/x509"
	"errors"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/profile"
)

func TestInvalidLeaf(t *testing.T) {
	cases := map[string]func(*x509.Certificate){
		"other pool":     func(c *x509.Certificate) { c.Subject.CommonName = "krunner-other" },
		"unexpected SAN": func(c *x509.Certificate) { c.DNSNames = []string{"other.svc"} },
		"wrong EKU":      func(c *x509.Certificate) { c.ExtKeyUsage[0] = x509.ExtKeyUsageServerAuth },
		"future":         func(c *x509.Certificate) { c.NotBefore = c.NotBefore.Add(24 * time.Hour) },
	}
	for name, invalidate := range cases {
		t.Run(name, func(t *testing.T) {
			f := setup()
			f.reconcile(t)
			ca := f.signer(t)
			want := leaf{name: "krunner-ubuntu", usage: x509.ExtKeyUsageClientAuth}
			template := want.template(f.now, ca.signer.cert)
			invalidate(template)
			bad, data, err := issue(template, ca)
			if err != nil {
				t.Fatal(err)
			}
			client := f.get(t, clientName)
			client.Data = data
			client.Annotations[TLSHashAnnotation] = bad.fingerprint()
			f.put(t, client)
			f.reconcile(t)
			if certificate(t, f.get(t, clientName)).Equal(bad.cert) {
				t.Fatal("invalid leaf still in use")
			}
		})
	}
}

func TestMismatchedSignerAndLeafKeys(t *testing.T) {
	f := setup()
	hash := f.reconcile(t)
	server := f.get(t, serverName)
	server.Data[profile.KeyKey] = f.get(t, clientName).Data[profile.KeyKey]
	f.put(t, server)
	if hash == f.reconcile(t) {
		t.Fatal("incorrect server private key accepted")
	}

	ca := f.get(t, BuildKitCASecret)
	ca.Data[profile.KeyKey] = f.get(t, clientName).Data[profile.KeyKey]
	f.put(t, ca)
	f.client.ClearActions()
	if _, err := f.manager().EnsureCA(t.Context(), true); !errors.Is(err, core.ErrPending) {
		t.Fatalf("expected drain on invalid signer: %v", err)
	}
	f.noWrites(t)
	f.reconcile(t)
	if bytes.Equal(f.get(t, BuildKitCASecret).Data[profile.KeyCert], ca.Data[profile.KeyCert]) {
		t.Fatal("mismatched signer retained after drain")
	}
}

func TestServerAlternativeNames(t *testing.T) {
	f := setup()
	f.reconcile(t)
	ca := f.signer(t)
	s := f.get(t, serverName)
	dns := "buildkit-shared-0.control.svc"
	want := leaf{
		name: dns, usage: x509.ExtKeyUsageServerAuth,
		dns: []string{dns + ".cluster.local", dns},
	}
	for _, duplicate := range []bool{false, true} {
		if duplicate {
			want.dns[0] = dns
		}
		p, data, err := issue(want.template(f.now, ca.signer.cert), ca)
		if err != nil {
			t.Fatal(err)
		}
		s.Data = data
		s.Annotations[TLSHashAnnotation] = p.fingerprint()
		f.put(t, s)
		if changed := f.reconcile(t) != p.fingerprint(); changed != duplicate {
			t.Fatalf("reissued=%t for duplicate names=%t", changed, duplicate)
		}
	}
}
