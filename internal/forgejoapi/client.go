// Package forgejoapi implements only the repository runner endpoints used by
// the operator. Errors omit URLs, response bodies and underlying server text.
package forgejoapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrCreateRejected means no registration was made. Every other Create
	// failure requires looking up the previously persisted attempt first.
	ErrCreateRejected  = errors.New("Forgejo runner registration rejected")
	ErrOwnership       = errors.New("Forgejo runner ownership mismatch")
	errInvalidResponse = errors.New("invalid Forgejo API response")
	segment            = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)
)

type Client struct {
	base  string
	token string
	http  *http.Client
}

type Runner struct {
	ID          int64  `json:"id"`
	RepoID      int64  `json:"repo_id"`
	UUID        string `json:"uuid"`
	Description string `json:"description"`
	Token       string `json:"-"` // only exposed by POST, never by list/get
}

func validSegment(s string) bool {
	return s != "." && s != ".." && segment.MatchString(s)
}

// ValidateBaseURL accepts HTTPS, including a subpath installation. No
// credentials, query strings, escapes or path normalization are required.
func ValidateBaseURL(baseURL string) error {
	invalid := errors.New("expected an absolute HTTPS Forgejo URL with a clean path")
	u, err := url.Parse(baseURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(baseURL, "?#%\\") || strings.HasSuffix(u.Host, ":") {
		return invalid
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.ParseUint(p, 10, 16); err != nil || n == 0 {
			return invalid
		}
	}
	path := strings.TrimSuffix(u.Path, "/")
	if path != "" {
		for _, s := range strings.Split(strings.TrimPrefix(path, "/"), "/") {
			if !validSegment(s) {
				return invalid
			}
		}
	}
	return nil
}

// ValidateRepository accepts a literal owner/name pair, not a URL or glob.
func ValidateRepository(repo string) error {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || !validSegment(owner) || !validSegment(name) {
		return errors.New("expected a literal Forgejo owner/repository")
	}
	return nil
}

func New(baseURL, token string, caPEM []byte) (*Client, error) {
	if err := ValidateBaseURL(baseURL); err != nil {
		return nil, err
	}
	token = strings.TrimSpace(token)
	if token == "" || strings.IndexFunc(token, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		return nil, errors.New("invalid Forgejo API token")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if len(caPEM) != 0 {
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("invalid Forgejo CA bundle")
		}
	}
	// A client is short-lived, per reconcile. Never inherit a proxy or allow a
	// redirect to forward a credential, even to another path on the same host.
	client := &http.Client{
		Timeout:       15 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Client{base: strings.TrimSuffix(baseURL, "/") + "/api/v1/repos/", token: token, http: client}, nil
}

const runners = "/actions/runners"

// request accepts only fixed internal suffixes. The returned status is zero
// when we have no authoritative response from the server.
func (c *Client) request(ctx context.Context, method, repo, suffix string, body []byte, want int, out any) (int, http.Header, error) {
	if err := ValidateRepository(repo); err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+repo+suffix, bytes.NewReader(body))
	if err != nil {
		return 0, nil, errors.New("invalid Forgejo request")
	}
	req.Header.Set("Authorization", "token "+c.token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		return 0, nil, errors.New("Forgejo request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		return res.StatusCode, nil, fmt.Errorf("Forgejo %s returned HTTP %d", method, res.StatusCode)
	}
	if out != nil {
		const limit = 1 << 20
		data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
		if err != nil || len(data) > limit || json.Unmarshal(data, out) != nil {
			return res.StatusCode, nil, errInvalidResponse
		}
	}
	return res.StatusCode, res.Header, nil
}

func (c *Client) RepositoryID(ctx context.Context, repo string) (int64, error) {
	var result struct {
		ID int64 `json:"id"`
	}
	_, _, err := c.request(ctx, http.MethodGet, repo, "", nil, http.StatusOK, &result)
	if err != nil {
		return 0, err
	}
	if result.ID <= 0 {
		return 0, errInvalidResponse
	}
	return result.ID, nil
}

// Create never retries the POST. The token is returned just once; persist it
// before taking any other action. Runner names are not unique in Forgejo.
func (c *Client) Create(ctx context.Context, repo, name, marker string) (Runner, error) {
	if ValidateRepository(repo) != nil || strings.TrimSpace(name) == "" || strings.TrimSpace(marker) == "" {
		return Runner{}, ErrCreateRejected
	}
	body, _ := json.Marshal(struct {
		Name        string `json:"name"`
		Description string `json:"description"`
		Ephemeral   bool   `json:"ephemeral"`
	}{name, marker, false})
	var result struct {
		ID    int64  `json:"id"`
		UUID  string `json:"uuid"`
		Token string `json:"token"`
	}
	status, _, err := c.request(ctx, http.MethodPost, repo, runners, body, http.StatusCreated, &result)
	if err != nil {
		switch status {
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
			return Runner{}, fmt.Errorf("%w: %w", ErrCreateRejected, err)
		}
		return Runner{}, err
	}
	if result.ID <= 0 || strings.TrimSpace(result.UUID) == "" || strings.TrimSpace(result.Token) == "" {
		return Runner{}, errInvalidResponse
	}
	return Runner{ID: result.ID, UUID: result.UUID, Token: result.Token, Description: marker}, nil
}

// list walks the repository's own runners only. Honor smaller server-side page
// caps without following server-provided Link URLs. A truncated, inconsistent,
// or repeating list must never count as proof that a registration is absent.
func (c *Client) list(ctx context.Context, repo string, match func(Runner) bool) ([]Runner, error) {
	const maxPages = 100
	var matches []Runner
	seen := make(map[int64]bool)
	total := -1
	for page := 1; page <= maxPages; page++ {
		var rows []Runner
		suffix := runners + "?visible=false&limit=50&page=" + strconv.Itoa(page)
		_, headers, err := c.request(ctx, http.MethodGet, repo, suffix, nil, http.StatusOK, &rows)
		if err != nil {
			return nil, err
		}
		if rows == nil || len(rows) > 50 {
			return nil, errInvalidResponse
		}
		if v := headers.Get("X-Total-Count"); v != "" {
			count, err := strconv.Atoi(v)
			if err != nil || count < 0 || (total >= 0 && count != total) {
				return nil, errInvalidResponse
			}
			total = count
		}
		for _, row := range rows {
			if row.ID <= 0 || seen[row.ID] || row.UUID == "" || row.RepoID <= 0 {
				return nil, errInvalidResponse
			}
			seen[row.ID] = true
			if match(row) {
				matches = append(matches, row)
			}
		}
		if total >= 0 && (len(seen) > total || (len(rows) == 0 && len(seen) != total)) {
			return nil, errInvalidResponse
		}
		if len(rows) == 0 || len(seen) == total {
			return matches, nil
		}
	}
	return nil, errors.New("Forgejo runner list exceeded page limit")
}

func (c *Client) FindAttempt(ctx context.Context, repo, marker string) ([]Runner, error) {
	if strings.TrimSpace(marker) == "" {
		return nil, ErrOwnership
	}
	return c.list(ctx, repo, func(r Runner) bool { return r.Description == marker })
}

// DeleteOwned is safe to retry after an interrupted DELETE. A 404 alone may
// indicate lost permissions, disabled Actions, or an inaccessible repository.
func (c *Client) DeleteOwned(ctx context.Context, repo string, repoID, id int64, uuid, marker string) error {
	if repoID <= 0 || id <= 0 || strings.TrimSpace(uuid) == "" || strings.TrimSpace(marker) == "" {
		return ErrOwnership
	}
	actual, err := c.RepositoryID(ctx, repo)
	if err != nil {
		return err
	}
	if actual != repoID {
		return ErrOwnership
	}
	byID := runners + "/" + strconv.FormatInt(id, 10)
	var r Runner
	status, _, err := c.request(ctx, http.MethodGet, repo, byID, nil, http.StatusOK, &r)
	if err == nil {
		if r.ID != id || r.UUID != uuid || r.RepoID != repoID || r.Description != marker {
			return ErrOwnership
		}
		status, _, err = c.request(ctx, http.MethodDelete, repo, byID, nil, http.StatusNoContent, nil)
	}
	if err != nil && status != http.StatusNotFound {
		return err
	}
	remaining, err := c.list(ctx, repo, func(row Runner) bool { return row.ID == id || row.UUID == uuid || row.Description == marker })
	if err != nil {
		return err
	}
	if len(remaining) != 0 {
		return errors.New("Forgejo runner deletion not confirmed")
	}
	return nil
}
