package forgejoapi

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestForgejo17 runs the client against a disposable SQLite server, never an
// existing instance. As a non-root user with git and a local Forgejo 17 binary:
// KRUNNER_TEST_FORGEJO=/path/to/forgejo go test -count=1 -run TestForgejo17 ./internal/forgejoapi
func TestForgejo17(t *testing.T) {
	binary := os.Getenv("KRUNNER_TEST_FORGEJO")
	if binary == "" {
		t.Skip("set KRUNNER_TEST_FORGEJO to a local Forgejo 17 binary")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("expected absolute Forgejo binary path")
	}
	dir := t.TempDir()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	base := fmt.Sprintf("https://127.0.0.1:%d", port)
	config := filepath.Join(dir, "app.ini")
	ini := fmt.Sprintf(`RUN_MODE = prod
WORK_PATH = %[1]s
[database]
DB_TYPE = sqlite3
PATH = %[1]s/forgejo.db
[server]
PROTOCOL = https
HTTP_ADDR = 127.0.0.1
HTTP_PORT = %[2]d
DOMAIN = localhost
ROOT_URL = %[3]s/
CERT_FILE = %[1]s/cert.pem
KEY_FILE = %[1]s/key.pem
APP_DATA_PATH = %[1]s/data
DISABLE_SSH = true
[security]
INSTALL_LOCK = true
[service]
DISABLE_REGISTRATION = true
[actions]
ENABLED = true
[webhook]
ALLOWED_HOST_LIST = none
[update_checker]
ENABLED = false
`, dir, port, base)
	if err := os.WriteFile(config, []byte(ini), 0600); err != nil {
		t.Fatal(err)
	}
	command := func(args ...string) *exec.Cmd {
		cmd := exec.Command(binary, append([]string{"-w", dir, "-c", config}, args...)...)
		cmd.Dir = dir
		cmd.Env = []string{"HOME=" + dir, "PATH=" + os.Getenv("PATH"), "USER=krunner-fixture", "LANG=C"}
		return cmd
	}
	const owner = "krunner-fixture"
	const repo = owner + "/repo"
	password := "T4!" + rand.Text()
	for _, args := range [][]string{
		{"cert", "--host", "127.0.0.1", "--ca", "--ecdsa-curve", "P256"},
		{"migrate"},
		{"admin", "user", "create", "--username", owner, "--email", "krunner-fixture@example.org", "--password", password, "--must-change-password=false"},
	} {
		if err := command(args...).Run(); err != nil {
			t.Fatalf("fixture %s: %v", args[0], err)
		}
	}
	ca, err := os.ReadFile(filepath.Join(dir, "cert.pem"))
	if err != nil {
		t.Fatal(err)
	}
	admin, err := New(base, "fixture", ca)
	if err != nil {
		t.Fatal(err)
	}
	server := command("web")
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Process.Kill(); _ = server.Wait() })
	ctx := t.Context()
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		res, err := admin.http.Get(base + "/api/v1/version")
		if err == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("fixture did not start")
		}
	}
	// Basic auth is used only for disposable fixture setup. Actual client
	// operations below use the non-site-admin owner's PAT.
	setup := func(t *testing.T, method, path, body string, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, base+"/api/v1/"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.SetBasicAuth(owner, password)
		req.Header.Set("Content-Type", "application/json")
		res, err := admin.http.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("fixture %s %s: HTTP %d", method, path, res.StatusCode)
		}
		var result struct {
			Token string `json:"sha1"`
		}
		if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
			t.Fatal("fixture returned invalid JSON")
		}
		return result.Token
	}
	for _, name := range []string{"repo", "other", "redirect"} {
		setup(t, "POST", "user/repos", fmt.Sprintf(`{"name":%q,"private":true}`, name), 201)
	}
	setup(t, "PATCH", "repos/"+owner+"/redirect", `{"name":"renamed"}`, 200)
	for _, scope := range []string{"owner", "specific"} {
		t.Run(scope, func(t *testing.T) {
			target := ""
			if scope == "specific" {
				target = `,"repositories":[{"owner":"krunner-fixture","name":"repo"}]`
			}
			token := setup(t, "POST", "users/"+owner+"/tokens", fmt.Sprintf(`{"name":%q,"scopes":["write:repository"]%s}`, scope, target), 201)
			c, err := New(base, token, ca)
			if err != nil {
				t.Fatal(err)
			}
			repoID, err := c.RepositoryID(ctx, repo)
			if err != nil {
				t.Fatal(err)
			}
			if scope == "specific" {
				if _, err := c.RepositoryID(ctx, owner+"/other"); err == nil {
					t.Fatal("token not scoped")
				}
				if _, err := c.Create(ctx, owner+"/other", "unexpected", "out-of-scope"); !errors.Is(err, ErrCreateRejected) {
					t.Fatalf("out-of-scope POST: %v", err)
				}
			} else if _, err := c.RepositoryID(ctx, owner+"/redirect"); err == nil {
				t.Fatal("followed a repository rename")
			}
			description := "krunner:" + rand.Text()
			created, err := c.Create(ctx, repo, "integration", description)
			if err != nil {
				t.Fatal(err)
			}
			if created.Token == "" || created.ID <= 0 || created.UUID == "" {
				t.Fatal("incomplete registration")
			}
			matches, err := c.FindAttempt(ctx, repo, description)
			if err != nil {
				t.Fatal(err)
			}
			if len(matches) != 1 || matches[0].ID != created.ID || matches[0].UUID != created.UUID || matches[0].RepoID != repoID || matches[0].Token != "" {
				t.Fatal("unexpected recovery match")
			}
			if err := c.DeleteOwned(ctx, repo, repoID, created.ID, created.UUID, description+"x"); !errors.Is(err, ErrOwnership) {
				t.Fatalf("incorrect ownership result: %v", err)
			}
			for range 2 {
				if err := c.DeleteOwned(ctx, repo, repoID, created.ID, created.UUID, description); err != nil {
					t.Fatal(err)
				}
			}
			if rows, err := c.FindAttempt(ctx, repo, description); err != nil || len(rows) != 0 {
				t.Errorf("unexpected remaining runners: %d, err=%v", len(rows), err)
			}
		})
	}
}
