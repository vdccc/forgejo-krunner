package forgejo_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/forgejo"
)

func replace(t *testing.T, path string, body []byte) {
	t.Helper()
	if err := os.WriteFile(path+".next", body, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".next", path); err != nil {
		t.Fatal(err)
	}
}

func TestTokenRotation(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := "token first"
		if calls.Add(1) > 1 {
			want = "token other"
		}
		if r.Header.Get("Authorization") != want {
			t.Error("wrong projected token used")
		}
		_, _ = io.WriteString(w, `[]`)
	}))
	t.Cleanup(s.Close)
	token := filepath.Join(t.TempDir(), "token")
	c, err := forgejo.New(s.URL, "admin", token, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListJobs(t.Context()); !errors.Is(err, core.ErrUnauthorized) {
		t.Fatal("missing token not classified as an authentication failure")
	}

	replace(t, token, []byte("first\n"))
	if _, err := c.ListJobs(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"", " \n", "bad\ntoken"} {
		replace(t, token, []byte(invalid))
		_, err := c.Register(t.Context(), "runner", "marker")
		if !errors.Is(err, core.ErrUnauthorized) || errors.Is(err, core.ErrAmbiguous) {
			t.Error("registration not blocked before sending with invalid credentials")
		}
	}
	replace(t, token, []byte("other\n"))
	if _, err := c.ListRunners(t.Context()); err != nil || calls.Load() != 2 {
		t.Fatalf("rotated credentials: %d calls, error %v", calls.Load(), err)
	}
}

func otherRoot(t *testing.T) []byte {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(2), IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Unix(0, 0), NotAfter: time.Unix(4102444800, 0),
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestTrustRotation(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, `[]`)
	}))
	t.Cleanup(s.Close)
	dir := t.TempDir()
	token, ca := filepath.Join(dir, "token"), filepath.Join(dir, "ca.crt")
	replace(t, token, []byte("test-pat"))
	replace(t, ca, []byte("broken"))
	if _, err := forgejo.New(s.URL, "user", token, ca); !errors.Is(err, core.ErrUnavailable) {
		t.Fatal("accepted broken initial trust bundle")
	}

	trusted := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
	replace(t, ca, trusted)
	c, err := forgejo.New(s.URL, "user", token, ca)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListJobs(t.Context()); err != nil {
		t.Fatalf("private root not trusted: %v", err)
	}
	other := otherRoot(t)
	for _, invalid := range [][]byte{nil, append(trusted, "broken"...), other} {
		replace(t, ca, invalid)
		if _, err := c.ListJobs(t.Context()); !errors.Is(err, core.ErrUnavailable) {
			t.Fatal("stale transport accepted after invalid or unrelated trust bundle")
		}
	}
	replace(t, ca, append(other, trusted...))
	if _, err := c.ListJobs(t.Context()); err != nil || calls.Load() != 2 {
		t.Fatalf("restored trust: %d calls, error %v", calls.Load(), err)
	}
}
