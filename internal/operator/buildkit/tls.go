package buildkit

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"slices"

	corev1 "k8s.io/api/core/v1"
)

const caKey = "ca.crt"

// Validate checks a single cert-manager leaf Secret from the operator's trusted
// namespace. Restrict each field to one PEM block: this is a direct CA, not an
// arbitrary chain. Never carry unrelated bytes or a signing key into job pods.
func Validate(cfg Config, src *corev1.Secret, server bool) error {
	_, err := validateLeaf(cfg, src, server)
	return err
}

func validateLeaf(cfg Config, src *corev1.Secret, server bool) (*x509.Certificate, error) {
	name, usage := ClientSourceName(cfg), x509.ExtKeyUsageClientAuth
	if server {
		name, usage = ServerSourceName(cfg), x509.ExtKeyUsageServerAuth
	}
	if src == nil || cfg.OwnerUID == "" || src.Name != name || src.Namespace != cfg.PKINamespace ||
		src.Labels[ownerLabel] != cfg.OwnerUID || src.DeletionTimestamp != nil {
		return nil, errors.New("unexpected BuildKit certificate source")
	}
	caBlock := singleBlock(src.Data[caKey], "CERTIFICATE")
	cert := src.Data[corev1.TLSCertKey]
	key := src.Data[corev1.TLSPrivateKeyKey]
	if caBlock == nil || singleBlock(cert, "CERTIFICATE") == nil || singleBlock(key, "PRIVATE KEY", "EC PRIVATE KEY") == nil {
		return nil, errors.New("incomplete or malformed BuildKit TLS material")
	}
	ca, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil || !ca.IsCA || ca.KeyUsage&x509.KeyUsageCertSign == 0 || ca.Subject.CommonName != CASecretName(cfg) {
		return nil, errors.New("invalid BuildKit certificate authority")
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return nil, errors.New("invalid BuildKit certificate/key pair")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.IsCA || leaf.KeyUsage&x509.KeyUsageCertSign != 0 ||
		!slices.Equal(leaf.ExtKeyUsage, []x509.ExtKeyUsage{usage}) {
		return nil, errors.New("incorrect BuildKit certificate usage")
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	opts := x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{usage}}
	if server {
		opts.DNSName = serviceDNS(cfg)
		if !slices.Contains(leaf.DNSNames, opts.DNSName) {
			return nil, errors.New("incorrect BuildKit server name")
		}
	} else if leaf.Subject.CommonName != name {
		return nil, errors.New("incorrect BuildKit client identity")
	}
	if _, err := leaf.Verify(opts); err != nil {
		return nil, errors.New("untrusted or expired BuildKit certificate")
	}
	return ca, nil
}

func singleBlock(data []byte, types ...string) *pem.Block {
	data = bytes.TrimSpace(data)
	block, rest := pem.Decode(data)
	if block == nil || len(block.Headers) != 0 || len(rest) != 0 || !slices.Contains(types, block.Type) ||
		!bytes.HasPrefix(data, []byte("-----BEGIN "+block.Type+"-----")) || bytes.Count(data, []byte("-----BEGIN ")) != 1 {
		return nil
	}
	return block
}

// ValidatePair prevents switching to a new CA while only one side has renewed.
func ValidatePair(cfg Config, client, server *corev1.Secret) error {
	clientCA, err := validateLeaf(cfg, client, false)
	if err != nil {
		return err
	}
	serverCA, err := validateLeaf(cfg, server, true)
	if err != nil {
		return err
	}
	// With rotationPolicy Never, the root certificate can renew around the
	// same key. Leaves are renewed independently, not all on the same day.
	if !bytes.Equal(clientCA.RawSubject, serverCA.RawSubject) ||
		!bytes.Equal(clientCA.RawSubjectPublicKeyInfo, serverCA.RawSubjectPublicKeyInfo) {
		return errors.New("BuildKit client and server certificate authorities differ")
	}
	return nil
}

// CopySecret builds a fresh destination from a validated source snapshot.
// Neither cert-manager metadata nor any additional Secret keys are propagated.
func CopySecret(cfg Config, src *corev1.Secret, server bool) (*corev1.Secret, error) {
	if err := Validate(cfg, src, server); err != nil {
		return nil, err
	}
	meta := metadata(cfg, ClientDestinationName(cfg))
	meta.Namespace = cfg.JobsNamespace
	if server {
		meta = metadata(cfg, ServerDestinationName(cfg))
	}
	dst := &corev1.Secret{ObjectMeta: meta, Type: corev1.SecretTypeTLS, Data: make(map[string][]byte, 3)}
	for _, k := range []string{caKey, corev1.TLSCertKey, corev1.TLSPrivateKeyKey} {
		dst.Data[k] = bytes.Clone(src.Data[k])
	}
	return dst, nil
}
