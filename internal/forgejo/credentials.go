package forgejo

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

const requestTimeout = 10 * time.Second

var (
	errToken = fmt.Errorf("missing or invalid Forgejo token: %w", core.ErrUnauthorized)
	errCA    = fmt.Errorf("missing or invalid Forgejo trust bundle: %w", core.ErrUnavailable)
)

// IsMissingToken distinguishes local projection failures from remote rejections.
func IsMissingToken(err error) bool { return errors.Is(err, errToken) }

type credentials struct {
	tokenFile, caFile string

	mu     sync.Mutex
	bundle []byte
	client *http.Client
}

// Reopen projected files by name: a Secret update swaps the symlink, not
// necessarily the file size or mtime. Never fall back to a cached token.
func (c *credentials) authorize(req *http.Request) (*http.Client, error) {
	data, err := os.ReadFile(c.tokenFile)
	token := bytes.TrimSpace(data)
	if err != nil || len(token) == 0 {
		return nil, errToken
	}
	for _, b := range token {
		if b <= ' ' || b >= 127 {
			return nil, errToken
		}
	}
	req.Header.Set("Authorization", "token "+string(token))
	return c.httpClient()
}

// Keep the transport (and its connection pool) until the CA changes. In-flight
// requests finish using their original transport without holding the lock.
func (c *credentials) httpClient() (*http.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var data []byte
	if c.caFile != "" {
		var err error
		data, err = os.ReadFile(c.caFile)
		if err != nil || len(data) == 0 {
			return nil, errCA
		}
	}
	if c.client != nil && bytes.Equal(c.bundle, data) {
		return c.client, nil
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if data != nil {
		roots, err := TrustRoots(data)
		if err != nil {
			return nil, err
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: roots}
	}
	if c.client != nil {
		c.client.CloseIdleConnections()
	}
	c.bundle = data
	c.client = &http.Client{
		Transport: transport,
		Timeout:   requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return c.client, nil
}

// TrustRoots adds only complete certificate PEM blocks to the system roots.
// AppendCertsFromPEM also reports success for a partially malformed bundle.
func TrustRoots(data []byte) (*x509.CertPool, error) {
	roots, err := x509.SystemCertPool()
	if err != nil {
		return nil, errCA
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, errCA
	}
	const begin = "-----BEGIN CERTIFICATE-----"
	for len(data) > 0 {
		if !bytes.HasPrefix(data, []byte(begin)) {
			return nil, errCA
		}
		block, rest := pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, errCA
		}
		// pem.Decode may skip a corrupt block before the first valid one.
		if bytes.Contains(data[len(begin):len(data)-len(rest)], []byte("-----BEGIN")) {
			return nil, errCA
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, errCA
		}
		roots.AddCert(cert)
		data = bytes.TrimSpace(rest)
	}
	return roots, nil
}
