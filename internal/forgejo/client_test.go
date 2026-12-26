package forgejo_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/forgejo"
)

func clientFor(t *testing.T, handler http.HandlerFunc) *forgejo.Client {
	t.Helper()
	s := httptest.NewServer(handler)
	t.Cleanup(s.Close)
	token := filepath.Join(t.TempDir(), "token")
	replace(t, token, []byte("test-pat"))
	c, err := forgejo.New(s.URL, "user", token, "")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestScopes(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	replace(t, token, []byte("test-pat"))
	for scope, want := range map[string]string{
		"admin":              "admin",
		"user":               "user",
		"org:org-1":          "orgs/org-1",
		"repo:Example/a.b_c": "repos/Example/a.b_c",
	} {
		t.Run(scope, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/git/api/v1/"+want+"/actions/runners/jobs" {
					t.Error("queue request did not retain the configured base path or scope")
				}
				_, _ = io.WriteString(w, "null")
			}))
			t.Cleanup(s.Close)
			c, err := forgejo.New(s.URL+"/git/", scope, token, "")
			if err != nil {
				t.Fatal(err)
			}
			if jobs, err := c.ListJobs(t.Context()); err != nil || len(jobs) != 0 {
				t.Fatalf("empty queue: %d jobs, error %v", len(jobs), err)
			}
		})
	}
}

func TestRejectInvalidEndpoint(t *testing.T) {
	for _, scope := range []string{"", "repo:a", "repo:/b", "org:.", "repo:../b", "repo:a/..", "org:a/b", "org:a%20"} {
		if _, err := forgejo.New("https://example.org", scope, "token", ""); err == nil {
			t.Errorf("accepted scope %q", scope)
		}
	}
	for _, endpoint := range []string{
		"", "//host", "/git", "https:///git", "https://:443", "ftp://host", "https://user:private@host",
		"https://host/git?private", "https://host/#private", "http://example.org", "http://8.8.8.8",
	} {
		_, err := forgejo.New(endpoint, "admin", "token", "")
		if err == nil || strings.Contains(err.Error(), "private@") {
			t.Error("unsafe endpoint was accepted or exposed in an error")
		}
	}
}

func TestRegisterAndUnregister(t *testing.T) {
	const path = "/api/v1/user/actions/runners"
	var deletes atomic.Int32
	c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST" && r.URL.Path == path:
			var body struct {
				Name, Description string
				Ephemeral         bool
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil ||
				body.Name != "runner" || body.Description != "marker" || !body.Ephemeral {
				t.Error("incorrect registration identity or lifetime")
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":91,"uuid":"u1","token":"once"}`)
		case r.Method == "DELETE" && r.URL.Path == path+"/91":
			deletes.Add(1)
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Error("unexpected runner request")
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	reg, err := c.Register(t.Context(), "runner", "marker")
	if err != nil || reg.ID != "91" || reg.UUID != "u1" || reg.Token != "once" {
		t.Fatalf("incorrect registration result: %v", err)
	}
	for _, id := range []string{"", "0", "-1", "+91", "091", "1/91", "999999999999999999999"} {
		if c.Unregister(t.Context(), id) == nil {
			t.Errorf("accepted invalid runner ID %q", id)
		}
	}
	if err := c.Unregister(t.Context(), reg.ID); err != nil || deletes.Load() != 1 {
		t.Fatalf("already retired: %d deletes, error %v", deletes.Load(), err)
	}
}

func TestRegistrationOutcomeUnknown(t *testing.T) {
	for name, response := range map[string]string{
		"lost response": "", "truncated": `{"id":1,`, "empty": `null`,
		"invalid ID": `{"id":0,"uuid":"a","token":"private"}`,
		"no UUID":    `{"id":1,"token":"private"}`,
		"no token":   `{"id":1,"uuid":"a"}`,
		"extra data": `{"id":1,"uuid":"a","token":"private"}true`,
	} {
		t.Run(name, func(t *testing.T) {
			var posts atomic.Int32
			c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				if response == "" {
					panic(http.ErrAbortHandler)
				}
				_, _ = io.WriteString(w, response)
			})
			reg, err := c.Register(t.Context(), "runner", "marker")
			if reg != (core.Registration{}) || !errors.Is(err, core.ErrAmbiguous) || posts.Load() != 1 {
				t.Fatalf("ambiguous registration: posts=%d, error=%v", posts.Load(), err)
			}
			if strings.Contains(err.Error(), "private") {
				t.Error("registration error exposed credentials")
			}
		})
	}
}

func TestStatusClassification(t *testing.T) {
	for _, tc := range []struct {
		status    int
		hint      string
		want      error
		delay     time.Duration
		ambiguous bool
	}{
		{401, "", core.ErrUnauthorized, 0, false},
		{403, "", core.ErrForbidden, 0, false},
		{404, "", core.ErrUnavailable, 0, false},
		{429, "23", core.ErrUnavailable, 23 * time.Second, false},
		{503, "9999999999", core.ErrUnavailable, time.Minute, true},
		{500, "bad", core.ErrUnavailable, 0, true},
		{502, "Thu, 01 Jan 2099 00:00:00 GMT", core.ErrUnavailable, time.Minute, true},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", tc.hint)
				http.Error(w, "private "+r.Header.Get("Authorization"), tc.status)
			})
			_, getErr := c.ListJobs(t.Context())
			_, postErr := c.Register(t.Context(), "name", "marker")
			for _, err := range []error{getErr, postErr} {
				if !errors.Is(err, tc.want) || forgejo.RetryAfter(err) != tc.delay {
					t.Errorf("incorrect status or retry delay for %d", tc.status)
				}
				if err != nil && strings.Contains(err.Error(), "private") {
					t.Error("server text leaked in error")
				}
			}
			if errors.Is(getErr, core.ErrAmbiguous) || errors.Is(postErr, core.ErrAmbiguous) != tc.ambiguous {
				t.Error("wrong uncertainty classification")
			}
		})
	}
}

func TestRedirectAndCancellation(t *testing.T) {
	var calls atomic.Int32
	c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Redirect(w, r, "/other?private", http.StatusTemporaryRedirect)
	})
	if _, err := c.ListJobs(t.Context()); err == nil || strings.Contains(err.Error(), "private") {
		t.Error("redirect not rejected safely")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Register(ctx, "name", "marker"); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled registration did not return context cancellation")
	}
	if calls.Load() != 1 {
		t.Error("followed redirect or provisioned after cancellation")
	}
}
