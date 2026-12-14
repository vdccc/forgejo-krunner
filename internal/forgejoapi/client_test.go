package forgejoapi

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const (
	repository = "owner/repo"
	prefix     = "/forge/api/v1/repos/" + repository
	marker     = "operator/uid/attempt-1"
	pat        = "fake-private-pat"
)

func fixture(t *testing.T, handler http.HandlerFunc) (*Client, *httptest.Server) {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "token "+pat {
			t.Error("wrong authorization")
		}
		if !strings.HasPrefix(r.URL.Path, prefix) {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	bundle := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	client, err := New(server.URL+"/forge/", pat+"\n", bundle)
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

func TestTrustAndScope(t *testing.T) {
	for _, u := range []string{"http://forge", "//forge", "https://", "https://:443", "https://forge:0", "https://forge:65536", "https://user:pw@forge", "https://forge/?x", "https://forge#x", "https://forge/..", "https://forge//x", "https://forge/a%2fb", "https://forge/\\bad"} {
		if ValidateBaseURL(u) == nil {
			t.Errorf("allowed %q", u)
		}
	}
	for _, u := range []string{"https://forge", "https://forge.local:3000/git/forge/", "https://[::1]:443/"} {
		if err := ValidateBaseURL(u); err != nil {
			t.Errorf("%q: %v", u, err)
		}
	}
	if _, err := New("https://forge", "bad\nheader", nil); err == nil {
		t.Error("allowed newline")
	}
	if _, err := New("https://forge", pat, []byte("not a certificate")); err == nil {
		t.Error("accepted invalid CA")
	}
	client, server := fixture(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected request") })
	for _, s := range []string{"owner", "/repo", "owner/", "owner/..", "owner/%2f", "./repo", "*/repo", "a/b/c", "owner/repo?x", "owner/repo#frag", "evil.com:9000/repo"} {
		if _, err := client.RepositoryID(t.Context(), s); err == nil {
			t.Errorf("allowed %q", s)
		}
	}
	untrusted, err := New(server.URL, pat, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := untrusted.RepositoryID(t.Context(), repository); err == nil {
		t.Fatal("untrusted CA accepted")
	}
}

func TestPersistentRegistration(t *testing.T) {
	c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != prefix+runners || r.Header.Get("Content-Type") != "application/json" {
			t.Error("invalid registration request")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body) != 3 || body["description"] != marker || body["name"] != "my-runner" || body["ephemeral"] != false {
			t.Error("invalid registration body")
		}
		w.WriteHeader(201)
		io.WriteString(w, `{"id":11,"uuid":"abc","token":"runner-token"}`)
	})
	r, err := c.Create(t.Context(), repository, "my-runner", marker)
	if err != nil || r.ID != 11 || r.UUID != "abc" || r.Token != "runner-token" || r.Description != marker {
		t.Fatalf("invalid create result, error %v", err)
	}
	data, _ := json.Marshal(r)
	if strings.Contains(string(data), "runner-token") {
		t.Fatal("serialized runner token")
	}
}

func TestCreateFailures(t *testing.T) {
	for _, tt := range []struct {
		status   int
		rejected bool
	}{{400, true}, {401, true}, {403, true}, {404, true}, {408, false}, {409, false}, {429, false}, {500, false}, {307, false}, {200, false}, {201, false}, {0, false}} {
		t.Run(fmt.Sprint(tt.status), func(t *testing.T) {
			var called atomic.Int32
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if called.Add(1) != 1 {
					t.Error("request replayed")
				}
				if tt.status == 0 {
					// The server can accept the POST and lose its response.
					panic(http.ErrAbortHandler)
				}
				if tt.status == 307 {
					w.Header().Set("Location", prefix+"/other?leak="+pat)
				}
				w.WriteHeader(tt.status)
				fmt.Fprintf(w, `{"id":1,"token":%q}`, pat)
			})
			_, err := c.Create(t.Context(), repository, "mine", marker)
			if err == nil || strings.Contains(err.Error(), pat) || errors.Is(err, ErrCreateRejected) != tt.rejected || called.Load() != 1 {
				t.Errorf("wrong error class, secret leak, or replay for HTTP %d", tt.status)
			}
		})
	}
	c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected request") })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Create(ctx, repository, "mine", marker); !errors.Is(err, context.Canceled) {
		t.Error("did not preserve cancellation")
	}
}

func TestFindAttempt(t *testing.T) {
	for _, countHeader := range []bool{false, true} {
		c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if r.Method != "GET" || r.URL.Path != prefix+runners || q.Get("visible") != "false" || q.Get("limit") != "50" {
				t.Error("invalid list request")
			}
			if countHeader {
				w.Header().Set("X-Total-Count", "3")
			}
			w.Header().Set("Link", `<https://untrusted.invalid/>; rel="next"`)
			switch q.Get("page") {
			case "1":
				io.WriteString(w, `[{"id":1,"repo_id":2,"uuid":"a","name":"same","description":"operator/uid/attempt-10"}]`)
			case "2", "3":
				fmt.Fprintf(w, `[{"id":%s,"repo_id":2,"uuid":%q,"name":"same","description":%q,"token":"ignore-me"}]`, q.Get("page"), q.Get("page"), marker)
			case "4":
				io.WriteString(w, "[]")
			default:
				t.Error("unexpected page")
			}
		})
		rows, err := c.FindAttempt(t.Context(), repository, marker)
		if err != nil || len(rows) != 2 || rows[0].ID != 2 || rows[1].ID != 3 || rows[0].Token != "" {
			t.Errorf("missing or false match: %v", err)
		}
	}
}

func TestIncompleteListsCannotProveAbsence(t *testing.T) {
	for _, s := range []string{"null", "oops", "[]", `[{"id":1,"repo_id":2,"uuid":"abc"}]`, `[{"id":2}]`, strings.Repeat(" ", 1<<20) + "[]"} {
		c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Total-Count", "2")
			io.WriteString(w, s)
		})
		if _, err := c.FindAttempt(t.Context(), repository, marker); err == nil {
			t.Error("incomplete list accepted")
		}
	}
}

func TestDeleteOwned(t *testing.T) {
	for _, tt := range []struct {
		name        string
		deleteCount int32
		success     bool
	}{{"verified", 1, true}, {"already-gone", 0, true}, {"forbidden-list", 0, false}, {"changed-repo", 0, false}, {"wrong-id", 0, false}, {"wrong-uuid", 0, false}, {"wrong-scope", 0, false}, {"wrong-marker", 0, false}, {"failed-delete", 1, false}, {"still-present", 1, false}, {"lost-race", 1, true}} {
		t.Run(tt.name, func(t *testing.T) {
			var deleted atomic.Int32
			runner := Runner{ID: 11, UUID: "abc", RepoID: 9, Description: marker}
			switch tt.name {
			case "wrong-id":
				runner.ID++
			case "wrong-uuid":
				runner.UUID = "other"
			case "wrong-scope":
				runner.RepoID++
			case "wrong-marker":
				runner.Description += "x"
			}
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET " + prefix:
					if tt.name == "changed-repo" {
						io.WriteString(w, `{"id":999}`)
						return
					}
					io.WriteString(w, `{"id":9}`)
				case "GET " + prefix + runners + "/11":
					if tt.name == "already-gone" || tt.name == "forbidden-list" {
						w.WriteHeader(404)
						return
					}
					json.NewEncoder(w).Encode(runner)
				case "DELETE " + prefix + runners + "/11":
					deleted.Add(1)
					switch tt.name {
					case "failed-delete":
						w.WriteHeader(403)
					case "lost-race":
						w.WriteHeader(404)
					default:
						w.WriteHeader(204)
					}
				case "GET " + prefix + runners:
					switch tt.name {
					case "forbidden-list":
						w.WriteHeader(404)
					case "still-present":
						json.NewEncoder(w).Encode([]Runner{runner})
					default:
						io.WriteString(w, "[]")
					}
				default:
					t.Errorf("unexpected request %q", r.URL.Path)
				}
			})
			err := c.DeleteOwned(t.Context(), repository, 9, 11, "abc", marker)
			if (err == nil) != tt.success || deleted.Load() != tt.deleteCount {
				t.Errorf("DELETE calls %d, error %v", deleted.Load(), err)
			}
			if strings.HasPrefix(tt.name, "wrong-") && !errors.Is(err, ErrOwnership) {
				t.Error("missing ownership signal")
			}
		})
	}
}
