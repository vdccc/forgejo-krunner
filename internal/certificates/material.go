package certificates

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"slices"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/profile"
)

const (
	caName      = "Forgejo KRunner BuildKit CA"
	leafTTL     = 365 * 24 * time.Hour
	renewBefore = 30 * 24 * time.Hour
	// Start draining while even a newly capped leaf still has a renewal window.
	rolloverBefore = 2 * renewBefore
)

type pair struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func (p pair) fingerprint() string {
	sum := sha256.Sum256(p.cert.Raw)
	return hex.EncodeToString(sum[:])
}

func signerTemplate(now time.Time) *x509.Certificate {
	return &x509.Certificate{
		Subject:               pkix.Name{CommonName: caName},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
}

type leaf struct {
	name  string
	dns   []string
	usage x509.ExtKeyUsage
}

func (l leaf) template(now time.Time, signer *x509.Certificate) *x509.Certificate {
	t := &x509.Certificate{
		Subject:     pkix.Name{CommonName: l.name},
		NotBefore:   now.Add(-5 * time.Minute),
		NotAfter:    now.Add(leafTTL),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{l.usage},
		DNSNames:    l.dns,
	}
	if t.NotBefore.Before(signer.NotBefore) {
		t.NotBefore = signer.NotBefore
	}
	if t.NotAfter.After(signer.NotAfter) {
		t.NotAfter = signer.NotAfter
	}
	return t
}

// issue generates a new key even on renewal. Only the public CA certificate
// accompanies a signed leaf; a self-signed CA uses its own new key.
func issue(t *x509.Certificate, ca *Authority) (pair, map[string][]byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return pair{}, nil, fmt.Errorf("generate certificate key: %w", err)
	}
	parent, signer := t, key
	if ca != nil {
		parent, signer = ca.signer.cert, ca.signer.key
	}
	der, err := x509.CreateCertificate(rand.Reader, t, parent, &key.PublicKey, signer)
	if err != nil {
		return pair{}, nil, fmt.Errorf("sign certificate: %w", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return pair{}, nil, fmt.Errorf("parse issued certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return pair{}, nil, fmt.Errorf("encode certificate key: %w", err)
	}

	data := map[string][]byte{
		profile.KeyCert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		profile.KeyKey:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	}
	if ca != nil {
		data[profile.KeyCA] = ca.publicPEM
	}
	return pair{cert, key}, data, nil
}

// A projected file must contain only the expected PEM block. In particular,
// never copy a CA bundle with additional trust roots or key material to a leaf.
func singlePEM(data []byte) *pem.Block {
	data = bytes.TrimSpace(data)
	const begin = "-----BEGIN "
	if !bytes.HasPrefix(data, []byte(begin)) || bytes.Count(data, []byte(begin)) != 1 {
		return nil
	}
	block, rest := pem.Decode(data)
	if block == nil || len(rest) != 0 || len(block.Headers) != 0 {
		return nil
	}
	return block
}

func parsePair(data map[string][]byte) pair {
	block := singlePEM(data[profile.KeyCert])
	if block == nil || block.Type != "CERTIFICATE" {
		return pair{}
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil || len(cert.UnhandledCriticalExtensions) != 0 {
		return pair{}
	}
	block = singlePEM(data[profile.KeyKey])
	if block == nil {
		return pair{}
	}
	var key *ecdsa.PrivateKey
	switch block.Type {
	case "PRIVATE KEY":
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return pair{}
		}
		key, _ = parsed.(*ecdsa.PrivateKey)
	case "EC PRIVATE KEY":
		key, err = x509.ParseECPrivateKey(block.Bytes)
		if err != nil {
			return pair{}
		}
	}
	if key == nil || key.Curve != elliptic.P256() || !key.PublicKey.Equal(cert.PublicKey) {
		return pair{}
	}
	return pair{cert, key}
}

func (p pair) validSigner(now time.Time) bool {
	c := p.cert
	return c != nil && c.IsCA && c.BasicConstraintsValid && c.KeyUsage&x509.KeyUsageCertSign != 0 &&
		c.Subject.CommonName == caName && bytes.Equal(c.RawIssuer, c.RawSubject) &&
		len(c.ExtKeyUsage)+len(c.UnknownExtKeyUsage) == 0 && !now.Before(c.NotBefore) &&
		c.NotAfter.After(now.Add(rolloverBefore)) && c.CheckSignatureFrom(c) == nil
}

func (l leaf) matches(c *x509.Certificate) bool {
	if c.Subject.CommonName != l.name || len(c.DNSNames) != len(l.dns) ||
		len(c.EmailAddresses)+len(c.IPAddresses)+len(c.URIs) != 0 {
		return false
	}
	// Server identities contain two distinct names in either order. Clients
	// should have none, including non-DNS alternative names.
	for _, name := range l.dns {
		if !slices.Contains(c.DNSNames, name) {
			return false
		}
	}
	return true
}

func (a *Authority) validLeaf(p pair, want leaf, now time.Time) bool {
	c := p.cert
	if c == nil || c.IsCA || !want.matches(c) || c.KeyUsage&x509.KeyUsageDigitalSignature == 0 ||
		len(c.UnknownExtKeyUsage) != 0 || len(c.ExtKeyUsage) != 1 || c.ExtKeyUsage[0] != want.usage {
		return false
	}
	if !c.NotAfter.After(now.Add(renewBefore)) || c.NotAfter.After(a.signer.cert.NotAfter) ||
		a.signer.key.PublicKey.Equal(c.PublicKey) {
		return false
	}
	_, err := c.Verify(x509.VerifyOptions{
		Roots: a.roots, CurrentTime: now, KeyUsages: c.ExtKeyUsage,
	})
	return err == nil
}
