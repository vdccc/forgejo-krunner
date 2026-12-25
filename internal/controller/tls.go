package controller

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	tlsCACommonName     = "Forgejo KRunner BuildKit CA"
	tlsRenewBefore      = 30 * 24 * time.Hour
	tlsCertificateTTL   = 365 * 24 * time.Hour
	tlsClientCertPrefix = "krunner-"
)

type tlsCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
	keyPEM  []byte
}

func (c *Controller) ensureBuildKitCA(ctx context.Context) (*tlsCA, error) {
	secrets := c.client.CoreV1().Secrets(c.config.Namespace)
	labels := map[string]string{OwnerLabel: OwnerValue, RoleLabel: RoleController}

	existing, err := secrets.Get(ctx, BuildKitCASecret, metav1.GetOptions{})
	if err == nil {
		if ca, ok := tlsParseCA(existing.Data[KeyCert], existing.Data[KeyKey], time.Now()); ok {
			if !tlsLabelsContain(existing.Labels, labels) {
				updated := existing.DeepCopy()
				updated.Labels = tlsMergeLabels(updated.Labels, labels)
				if _, uerr := secrets.Update(ctx, updated, metav1.UpdateOptions{}); uerr != nil {
					slog.Error("update buildkit CA labels failed", "namespace", c.config.Namespace, "name", BuildKitCASecret, "error", uerr)
					return nil, fmt.Errorf("update Secret %s/%s: %w", c.config.Namespace, BuildKitCASecret, uerr)
				}
				slog.Info("updated buildkit CA labels", "namespace", c.config.Namespace, "name", BuildKitCASecret)
			}
			slog.Debug("buildkit CA reused", "namespace", c.config.Namespace, "name", BuildKitCASecret)
			return ca, nil
		}
		slog.Debug("buildkit CA invalid or expiring; regenerating", "namespace", c.config.Namespace, "name", BuildKitCASecret)
	} else if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("get Secret %s/%s: %w", c.config.Namespace, BuildKitCASecret, err)
	}

	ca, err := tlsGenerateCA(time.Now())
	if err != nil {
		return nil, err
	}
	data := map[string][]byte{KeyCert: ca.certPEM, KeyKey: ca.keyPEM}
	if _, err := c.tlsUpsertSecret(ctx, BuildKitCASecret, c.config.Namespace, labels, data); err != nil {
		return nil, fmt.Errorf("ensure Secret %s/%s: %w", c.config.Namespace, BuildKitCASecret, err)
	}
	slog.Info("generated buildkit CA", "namespace", c.config.Namespace, "name", BuildKitCASecret)
	return ca, nil
}

func (c *Controller) ensureServerCertSecret(ctx context.Context, buildkitPool string, index int32) (string, error) {
	ca, err := c.ensureBuildKitCA(ctx)
	if err != nil {
		return "", err
	}
	svc := buildkitShardName(buildkitPool, index)
	dnsNames := []string{
		fmt.Sprintf("%s.%s.svc", svc, c.config.Namespace),
		fmt.Sprintf("%s.%s.svc.cluster.local", svc, c.config.Namespace),
	}
	secretName := svc + "-server"
	labels := shardLabels(buildkitPool, index)
	now := time.Now()
	slog.Debug("ensuring buildkit server certificate", "pool", buildkitPool, "shard", index, "secret", secretName)

	certPEM, keyPEM, caPEM := tlsReadLeafMaterial(ctx, c.client, c.config.Namespace, secretName, ca, dnsNames[0], dnsNames, now, false)
	if certPEM == nil {
		slog.Info("issuing buildkit server certificate", "pool", buildkitPool, "shard", index, "secret", secretName, "dnsNames", dnsNames)
		certPEM, keyPEM, err = tlsIssueLeaf(ca, dnsNames[0], dnsNames, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, now)
		if err != nil {
			return "", fmt.Errorf("sign server certificate for %s: %w", svc, err)
		}
		caPEM = ca.certPEM
	} else {
		slog.Debug("buildkit server certificate reused", "pool", buildkitPool, "shard", index, "secret", secretName)
	}
	data := map[string][]byte{KeyCA: caPEM, KeyCert: certPEM, KeyKey: keyPEM}
	if _, err := c.tlsUpsertSecret(ctx, secretName, c.config.Namespace, labels, data); err != nil {
		return "", fmt.Errorf("ensure Secret %s/%s: %w", c.config.Namespace, secretName, err)
	}
	return tlsServerCertHash(certPEM, keyPEM, caPEM), nil
}

func (c *Controller) ensureClientCertSecret(ctx context.Context, runnerPoolName, namespace string) error {
	ca, err := c.ensureBuildKitCA(ctx)
	if err != nil {
		return err
	}
	commonName := tlsClientCertPrefix + runnerPoolName
	labels := map[string]string{OwnerLabel: OwnerValue, PoolLabel: runnerPoolName}
	now := time.Now()
	slog.Debug("ensuring buildkit client certificate", "pool", runnerPoolName, "namespace", namespace, "secret", BuildKitClientSecret)

	certPEM, keyPEM, caPEM := tlsReadLeafMaterial(ctx, c.client, namespace, BuildKitClientSecret, ca, commonName, nil, now, true)
	if certPEM == nil {
		slog.Info("issuing buildkit client certificate", "pool", runnerPoolName, "namespace", namespace, "commonName", commonName)
		certPEM, keyPEM, err = tlsIssueLeaf(ca, commonName, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, now)
		if err != nil {
			return fmt.Errorf("sign client certificate for %s: %w", runnerPoolName, err)
		}
		caPEM = ca.certPEM
	} else {
		slog.Debug("buildkit client certificate reused", "pool", runnerPoolName, "namespace", namespace)
	}
	data := map[string][]byte{KeyCA: caPEM, KeyCert: certPEM, KeyKey: keyPEM}
	if _, err := c.tlsUpsertSecret(ctx, BuildKitClientSecret, namespace, labels, data); err != nil {
		return fmt.Errorf("ensure Secret %s/%s: %w", namespace, BuildKitClientSecret, err)
	}
	return nil
}

func (c *Controller) tlsUpsertSecret(ctx context.Context, name, namespace string, labels map[string]string, data map[string][]byte) (bool, error) {
	secrets := c.client.CoreV1().Secrets(namespace)
	existing, err := secrets.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		secret := &v1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: labels},
			Data:       data,
		}
		if _, err := secrets.Create(ctx, secret, metav1.CreateOptions{}); err != nil {
			slog.Error("create tls secret failed", "namespace", namespace, "name", name, "error", err)
			return false, err
		}
		slog.Info("created tls secret", "namespace", namespace, "name", name)
		return true, nil
	}
	if err != nil {
		return false, err
	}
	dataEqual := len(existing.Data) == len(data)
	if dataEqual {
		for k, v := range data {
			if !bytes.Equal(existing.Data[k], v) {
				dataEqual = false
				break
			}
		}
	}
	if dataEqual && tlsLabelsContain(existing.Labels, labels) {
		slog.Debug("tls secret unchanged", "namespace", namespace, "name", name)
		return false, nil
	}
	updated := existing.DeepCopy()
	updated.Labels = tlsMergeLabels(updated.Labels, labels)
	updated.Data = data
	if _, err := secrets.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		slog.Error("update tls secret failed", "namespace", namespace, "name", name, "error", err)
		return false, err
	}
	slog.Info("updated tls secret", "namespace", namespace, "name", name)
	return true, nil
}

// tlsReadLeafMaterial returns the existing leaf material if it is valid for the
// current CA and expected identity; otherwise it returns nil bytes.
func tlsReadLeafMaterial(ctx context.Context, client kubernetes.Interface, namespace, name string, ca *tlsCA, commonName string, dnsNames []string, now time.Time, clientCert bool) (certPEM, keyPEM, caPEM []byte) {
	secret, err := client.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, nil, nil
	}
	certPEM = secret.Data[KeyCert]
	keyPEM = secret.Data[KeyKey]
	caPEM = secret.Data[KeyCA]
	if len(certPEM) == 0 || len(keyPEM) == 0 || len(caPEM) == 0 {
		return nil, nil, nil
	}
	cert, _, err := tlsParseLeaf(certPEM, keyPEM, caPEM, ca, now)
	if err != nil {
		return nil, nil, nil
	}
	if cert.Subject.CommonName != commonName {
		return nil, nil, nil
	}
	if clientCert {
		if len(dnsNames) != 0 {
			return nil, nil, nil
		}
		if !tlsHasExtKeyUsage(cert, x509.ExtKeyUsageClientAuth) {
			return nil, nil, nil
		}
		return certPEM, keyPEM, caPEM
	}
	if !tlsDNSNamesMatch(cert.DNSNames, dnsNames) {
		return nil, nil, nil
	}
	if !tlsHasExtKeyUsage(cert, x509.ExtKeyUsageServerAuth) {
		return nil, nil, nil
	}
	return certPEM, keyPEM, caPEM
}

func tlsDNSNamesMatch(actual, expected []string) bool {
	if len(actual) != len(expected) {
		return false
	}
	seen := make(map[string]bool, len(actual))
	for _, n := range actual {
		seen[n] = true
	}
	if len(seen) != len(expected) {
		return false
	}
	for _, n := range expected {
		if !seen[n] {
			return false
		}
	}
	return true
}

func tlsHasExtKeyUsage(cert *x509.Certificate, usage x509.ExtKeyUsage) bool {
	for _, u := range cert.ExtKeyUsage {
		if u == usage {
			return true
		}
	}
	return false
}

func tlsParseLeaf(certPEM, keyPEM, caPEM []byte, ca *tlsCA, now time.Time) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	cert, err := tlsParseCert(certPEM)
	if err != nil {
		return nil, nil, err
	}
	key, err := tlsParseKey(keyPEM)
	if err != nil {
		return nil, nil, err
	}
	if !tlsKeyMatchesCert(cert, key) {
		return nil, nil, fmt.Errorf("private key does not match certificate")
	}
	if !cert.NotAfter.After(now.Add(tlsRenewBefore)) {
		return nil, nil, fmt.Errorf("certificate expires too soon")
	}
	if !bytes.Equal(caPEM, ca.certPEM) {
		return nil, nil, fmt.Errorf("certificate authority changed")
	}
	if err := cert.CheckSignatureFrom(ca.cert); err != nil {
		return nil, nil, fmt.Errorf("certificate not signed by current CA: %w", err)
	}
	return cert, key, nil
}

func tlsParseCA(certPEM, keyPEM []byte, now time.Time) (*tlsCA, bool) {
	cert, err := tlsParseCert(certPEM)
	if err != nil {
		return nil, false
	}
	key, err := tlsParseKey(keyPEM)
	if err != nil {
		return nil, false
	}
	if !cert.IsCA || !cert.NotAfter.After(now) || !tlsKeyMatchesCert(cert, key) {
		return nil, false
	}
	return &tlsCA{cert: cert, key: key, certPEM: certPEM, keyPEM: keyPEM}, true
}

func tlsParseCert(pemBytes []byte) (*x509.Certificate, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, fmt.Errorf("no PEM certificate block")
	}
	return x509.ParseCertificate(block.Bytes)
}

func tlsParseKey(pemBytes []byte) (*ecdsa.PrivateKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, fmt.Errorf("no PEM private key block")
	}
	if parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		key, ok := parsed.(*ecdsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("private key is not ECDSA")
		}
		if key.Curve != elliptic.P256() {
			return nil, fmt.Errorf("private key curve is not P-256")
		}
		return key, nil
	}
	key, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	if key.Curve != elliptic.P256() {
		return nil, fmt.Errorf("private key curve is not P-256")
	}
	return key, nil
}

func tlsKeyMatchesCert(cert *x509.Certificate, key *ecdsa.PrivateKey) bool {
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok {
		return false
	}
	if pub.Curve != elliptic.P256() || key.Curve != elliptic.P256() {
		return false
	}
	return pub.Equal(&key.PublicKey)
}

func tlsGenerateCA(now time.Time) (*tlsCA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := tlsRandomSerial()
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: tlsCACommonName},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	return &tlsCA{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	}, nil
}

func tlsIssueLeaf(ca *tlsCA, commonName string, dnsNames []string, extKeyUsage []x509.ExtKeyUsage, now time.Time) (certPEM, keyPEM []byte, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := tlsRandomSerial()
	if err != nil {
		return nil, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    now.Add(-5 * time.Minute),
		NotAfter:     now.Add(tlsCertificateTTL),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  extKeyUsage,
		DNSNames:     dnsNames,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), nil
}

func tlsRandomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, limit)
}

func tlsServerCertHash(certPEM, keyPEM, caPEM []byte) string {
	h := sha256.New()
	h.Write(certPEM)
	h.Write(keyPEM)
	h.Write(caPEM)
	return fmt.Sprintf("%x", h.Sum(nil))
}

func tlsLabelsContain(existing, desired map[string]string) bool {
	for k, v := range desired {
		if existing[k] != v {
			return false
		}
	}
	return true
}

func tlsMergeLabels(existing, desired map[string]string) map[string]string {
	out := make(map[string]string, len(existing)+len(desired))
	for k, v := range existing {
		out[k] = v
	}
	for k, v := range desired {
		out[k] = v
	}
	return out
}
