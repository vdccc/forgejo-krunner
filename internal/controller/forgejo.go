package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"
)

type Forgejo struct {
	baseURL string
	token   string
	client  *http.Client
}

type Job struct {
	ID      int64    `json:"id"`
	Attempt int64    `json:"attempt"`
	Handle  string   `json:"handle"`
	RepoID  int64    `json:"repo_id"`
	RunsOn  []string `json:"runs_on"`
	Status  string   `json:"status"`
}

type Registration struct {
	ID    int64  `json:"id"`
	UUID  string `json:"uuid"`
	Token string `json:"token"`
}

type Runner struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	UUID        string `json:"uuid,omitempty"`
	Token       string `json:"token,omitempty"`
	Ephemeral   bool   `json:"ephemeral,omitempty"`
	Description string `json:"description,omitempty"`
	RepoID      int64  `json:"repo_id,omitempty"`
}

var scopeSegmentRE = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

func NewForgejo(baseURL, scope, token string) (*Forgejo, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("forgejo URL is required")
	}
	path, err := runnerEndpointPath(scope)
	if err != nil {
		return nil, err
	}
	return &Forgejo{
		baseURL: baseURL + path,
		token:   token,
		client:  &http.Client{Timeout: 10 * time.Second},
	}, nil
}

func runnerEndpointPath(scope string) (string, error) {
	switch {
	case scope == "admin":
		return "/api/v1/admin/actions/runners", nil
	case scope == "user":
		return "/api/v1/user/actions/runners", nil
	case strings.HasPrefix(scope, "org:"):
		org := strings.TrimPrefix(scope, "org:")
		if !scopeSegmentRE.MatchString(org) {
			return "", fmt.Errorf("invalid forgejo scope %q", scope)
		}
		return "/api/v1/orgs/" + org + "/actions/runners", nil
	case strings.HasPrefix(scope, "repo:"):
		parts := strings.Split(strings.TrimPrefix(scope, "repo:"), "/")
		if len(parts) != 2 || !scopeSegmentRE.MatchString(parts[0]) || !scopeSegmentRE.MatchString(parts[1]) {
			return "", fmt.Errorf("invalid forgejo scope %q", scope)
		}
		return "/api/v1/repos/" + parts[0] + "/" + parts[1] + "/actions/runners", nil
	default:
		return "", fmt.Errorf("unsupported forgejo scope %q", scope)
	}
}

func (f *Forgejo) ListJobs(ctx context.Context) ([]Job, error) {
	var jobs []Job
	if err := f.do(ctx, http.MethodGet, f.baseURL+"/jobs", nil, &jobs); err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	return jobs, nil
}

func (f *Forgejo) CreateEphemeralRunner(ctx context.Context, name, description string) (*Registration, error) {
	slog.Debug("forgejo create ephemeral runner", "name", name, "description", description)
	payload, err := json.Marshal(struct {
		Name        string `json:"name"`
		Ephemeral   bool   `json:"ephemeral"`
		Description string `json:"description,omitempty"`
	}{Name: name, Ephemeral: true, Description: description})
	if err != nil {
		return nil, fmt.Errorf("encode runner registration: %w", err)
	}
	var reg Registration
	if err := f.do(ctx, http.MethodPost, f.baseURL, payload, &reg); err != nil {
		return nil, fmt.Errorf("create ephemeral runner %s: %w", name, err)
	}
	slog.Debug("forgejo created ephemeral runner", "name", name, "id", reg.ID)
	return &reg, nil
}

func (f *Forgejo) DeleteRunner(ctx context.Context, id int64) error {
	slog.Debug("forgejo delete runner", "id", id)
	url := fmt.Sprintf("%s/%d", f.baseURL, id)
	req, err := f.newRequest(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	resp, err := f.client.Do(req)
	if err != nil {
		slog.Debug("forgejo delete runner failed", "id", id, "error", err)
		return fmt.Errorf("delete runner %d: %w", id, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		slog.Debug("forgejo runner not found; treating as deleted", "id", id)
		return nil
	}
	if resp.StatusCode/100 == 2 {
		slog.Debug("forgejo deleted runner", "id", id, "status", resp.StatusCode)
		return nil
	}
	slog.Debug("forgejo delete runner non-success", "id", id, "status", resp.StatusCode)
	return statusError(resp)
}

func (f *Forgejo) ListRunners(ctx context.Context) ([]Runner, error) {
	var out []Runner
	for page := 1; ; page++ {
		url := fmt.Sprintf("%s?page=%d&limit=50", f.baseURL, page)
		var batch []Runner
		if err := f.do(ctx, http.MethodGet, url, nil, &batch); err != nil {
			return nil, fmt.Errorf("list runners page %d: %w", page, err)
		}
		out = append(out, batch...)
		if len(batch) < 50 {
			slog.Debug("forgejo listed runners", "pages", page, "count", len(out))
			return out, nil
		}
	}
}

func (f *Forgejo) do(ctx context.Context, method, url string, body []byte, out any) error {
	req, err := f.newRequest(ctx, method, url, body)
	if err != nil {
		return err
	}
	started := time.Now()
	resp, err := f.client.Do(req)
	if err != nil {
		slog.Debug("forgejo request failed", "method", method, "path", req.URL.Path, "duration", time.Since(started), "error", err)
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		slog.Debug("forgejo request non-success", "method", method, "path", req.URL.Path, "status", resp.StatusCode, "duration", time.Since(started))
		return statusError(resp)
	}
	slog.Debug("forgejo request", "method", method, "path", req.URL.Path, "status", resp.StatusCode, "duration", time.Since(started))
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		slog.Debug("forgejo decode failed", "method", method, "path", req.URL.Path, "error", err)
		return fmt.Errorf("decode %s %s response: %w", method, req.URL.Path, err)
	}
	return nil
}

func (f *Forgejo) newRequest(ctx context.Context, method, url string, body []byte) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "token "+f.token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func statusError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	msg := strings.TrimSpace(string(body))
	method, path := "", ""
	if resp.Request != nil {
		method = resp.Request.Method
		if resp.Request.URL != nil {
			path = resp.Request.URL.Path
		}
	}
	if msg != "" {
		return fmt.Errorf("forgejo API %s %s: %s: %s", method, path, resp.Status, msg)
	}
	return fmt.Errorf("forgejo API %s %s: %s", method, path, resp.Status)
}
