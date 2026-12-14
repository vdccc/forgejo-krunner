package buildkit

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
)

func testKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func makeCA(t *testing.T, cfg Config) testCA {
	t.Helper()
	return issueCA(t, cfg, testKey(t), 1)
}

func issueCA(t *testing.T, cfg Config, key *ecdsa.PrivateKey, serial int64) testCA {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: CASecretName(cfg)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{cert, key}
}

func (ca testCA) issue(t *testing.T, cfg Config, server bool, alter func(*x509.Certificate)) *corev1.Secret {
	t.Helper()
	k := testKey(t)
	name := ClientSourceName(cfg)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		Subject: pkix.Name{CommonName: name}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if server {
		name = ServerSourceName(cfg)
		leaf.Subject = pkix.Name{}
		leaf.DNSNames = []string{serviceDNS(cfg)}
		leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	if alter != nil {
		alter(leaf)
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca.cert, &k.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalECPrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	meta := metadata(cfg, name)
	meta.Namespace = cfg.PKINamespace
	meta.Annotations = map[string]string{"not-for-jobs": "private"}
	return &corev1.Secret{ObjectMeta: meta, Type: corev1.SecretTypeTLS, Data: map[string][]byte{
		"ca.crt":  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}),
		"tls.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		"tls.key": pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: key}),
		"extra":   []byte("unrelated"),
	}}
}

func TestTLSDelivery(t *testing.T) {
	cfg := testConfig()
	ca := makeCA(t, cfg)
	client, server := ca.issue(t, cfg, false, nil), ca.issue(t, cfg, true, nil)
	if err := ValidatePair(cfg, client, server); err != nil {
		t.Fatal(err)
	}
	if err := ValidatePair(cfg, ca.issue(t, cfg, false, nil), server); err != nil {
		t.Fatal("ordinary client renewal blocked", err)
	}
	renewed := issueCA(t, cfg, ca.key, 3)
	if err := ValidatePair(cfg, renewed.issue(t, cfg, false, nil), server); err != nil {
		t.Fatal("same-key CA renewal blocked asynchronous leaf renewal", err)
	}
	other := makeCA(t, cfg)
	if err := ValidatePair(cfg, client, other.issue(t, cfg, true, nil)); err == nil {
		t.Fatal("accepted partial CA rotation")
	}
	if err := ValidatePair(cfg, other.issue(t, cfg, false, nil), other.issue(t, cfg, true, nil)); err != nil {
		t.Fatal("completed CA rotation blocked", err)
	}
	for _, test := range []struct {
		src      *corev1.Secret
		server   bool
		ns, name string
	}{{client, false, cfg.JobsNamespace, "buildkit-client"}, {server, true, cfg.Namespace, "buildkit-server"}} {
		dst, err := CopySecret(cfg, test.src, test.server)
		if err != nil {
			t.Fatal(err)
		}
		if dst.Name != test.name || dst.Namespace != test.ns || dst.Labels[ownerLabel] != cfg.OwnerUID || len(dst.Annotations) != 0 || len(dst.Data) != 3 {
			t.Fatal("wrong TLS destination or extraneous data")
		}
		for _, k := range []string{"ca.crt", "tls.key", "tls.crt"} {
			if !bytes.Equal(dst.Data[k], test.src.Data[k]) {
				t.Fatal("wrong TLS projection")
			}
			dst.Data[k][0]++
			if bytes.Equal(dst.Data[k], test.src.Data[k]) {
				t.Fatal("aliased source bytes")
			}
		}
	}
}

func TestRejectInvalidTLS(t *testing.T) {
	cfg := testConfig()
	ca := makeCA(t, cfg)
	client := ca.issue(t, cfg, false, nil)
	server := ca.issue(t, cfg, true, nil)
	for name, mutate := range map[string]func(*corev1.Secret){
		"incomplete":      func(s *corev1.Secret) { delete(s.Data, "ca.crt") },
		"wrong key":       func(s *corev1.Secret) { s.Data["tls.key"] = server.Data["tls.key"] },
		"extra PEM":       func(s *corev1.Secret) { s.Data["ca.crt"] = append(s.Data["ca.crt"], server.Data["tls.key"]...) },
		"wrong owner":     func(s *corev1.Secret) { s.Labels[ownerLabel] = "another" },
		"wrong namespace": func(s *corev1.Secret) { s.Namespace = cfg.JobsNamespace },
		"signing secret":  func(s *corev1.Secret) { s.Name = CASecretName(cfg) },
	} {
		s := client.DeepCopy()
		mutate(s)
		if dst, err := CopySecret(cfg, s, false); dst != nil || err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	for name, alter := range map[string]func(*x509.Certificate){
		"expired":          func(l *x509.Certificate) { l.NotAfter = time.Now().Add(-time.Minute) },
		"wrong DNS":        func(l *x509.Certificate) { l.DNSNames = []string{"buildkit.other.svc"} },
		"client as server": func(l *x509.Certificate) { l.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth} },
		"no explicit EKU":  func(l *x509.Certificate) { l.ExtKeyUsage = nil },
		"CA as leaf": func(l *x509.Certificate) {
			l.BasicConstraintsValid = true
			l.IsCA = true
			l.KeyUsage = x509.KeyUsageCertSign
		},
	} {
		if err := Validate(cfg, ca.issue(t, cfg, true, alter), true); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}
