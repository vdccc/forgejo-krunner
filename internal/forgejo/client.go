// Package forgejo discovers queued work and manages ephemeral runners in one scope.
package forgejo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

var (
	_ core.JobSource      = (*Client)(nil)
	_ core.RunnerRegistry = (*Client)(nil)

	errRunnerID = errors.New("invalid Forgejo runner ID")
	errResponse = fmt.Errorf("invalid or incomplete Forgejo response: %w", core.ErrUnavailable)
)

// Client is safe for concurrent calls. Use New to bind it to a scope.
type Client struct {
	endpoint string
	auth     credentials
}

// New validates configuration and optional additional trust roots. The mounted
// token is read at request time so a missing Secret can recover in place.
func New(baseURL, scope, tokenFile, caFile string) (*Client, error) {
	endpoint, err := runnerEndpoint(baseURL, scope)
	if err != nil {
		return nil, err
	}
	if tokenFile == "" {
		return nil, errToken
	}
	c := &Client{endpoint: endpoint, auth: credentials{tokenFile: tokenFile, caFile: caFile}}
	if _, err := c.auth.httpClient(); err != nil {
		return nil, err
	}
	return c, nil
}

type registration struct {
	ID    int64  `json:"id"`
	UUID  string `json:"uuid"`
	Token string `json:"token"`
}

// Register does not retry. ErrAmbiguous requires recovery by inventory, even
// when the server acknowledged creation but returned an unusable credential.
func (c *Client) Register(ctx context.Context, name, marker string) (core.Registration, error) {
	payload, err := json.Marshal(struct {
		Name        string `json:"name"`
		Description string `json:"description"`
		Ephemeral   bool   `json:"ephemeral"`
	}{Name: name, Description: marker, Ephemeral: true})
	if err != nil {
		return core.Registration{}, fmt.Errorf("encode registration: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return core.Registration{}, errURL
	}
	req.GetBody = nil // Never replay a non-idempotent create.
	req.Header.Set("Content-Type", "application/json")
	var reg registration
	if _, err := c.decode(req, &reg); err != nil {
		return core.Registration{}, fmt.Errorf("register runner: %w", err)
	}
	if reg.ID <= 0 || strings.TrimSpace(reg.UUID) == "" || strings.TrimSpace(reg.Token) == "" {
		return core.Registration{}, outcome(req, errResponse)
	}
	return core.Registration{ID: strconv.FormatInt(reg.ID, 10), UUID: reg.UUID, Token: reg.Token}, nil
}

// Unregister is idempotent: a runner may already have retired after its job.
func (c *Client) Unregister(ctx context.Context, id string) error {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != id {
		return errRunnerID
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.endpoint+"/"+id, nil)
	if err != nil {
		return errURL
	}
	resp, err := c.do(req)
	if err != nil {
		return fmt.Errorf("unregister runner: %w", err)
	}
	_ = resp.Body.Close()
	return nil
}

func (c *Client) decode[T any](req *http.Request, dst *T) (http.Header, error) {
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	// Require EOF, not just a JSON prefix: truncated HTTP bodies and trailing
	// values must never look like a complete inventory.
	body := &io.LimitedReader{R: resp.Body, N: (16 << 20) + 1}
	dec := json.NewDecoder(body)
	if dec.Decode(dst) != nil || dec.Decode(new(struct{})) != io.EOF || body.N == 0 {
		return nil, outcome(req, errResponse)
	}
	return resp.Header, nil
}

func (c *Client) do(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	client, err := c.auth.authorize(req)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		// Transport errors may contain URLs, query strings or server text.
		cause := core.ErrUnavailable
		if ctxErr := req.Context().Err(); ctxErr != nil {
			cause = fmt.Errorf("%w: %w", cause, ctxErr)
		}
		return nil, outcome(req, cause)
	}
	if req.Method == http.MethodDelete && resp.StatusCode == http.StatusNotFound {
		return resp, nil
	}
	if resp.StatusCode/100 == 2 && resp.StatusCode != http.StatusPartialContent {
		return resp, nil
	}
	_ = resp.Body.Close()
	return nil, statusError(req, resp)
}

func outcome(req *http.Request, cause error) error {
	if req.Method == http.MethodPost {
		return fmt.Errorf("%w: %w", core.ErrAmbiguous, cause)
	}
	return cause
}

func statusError(req *http.Request, resp *http.Response) error {
	cause := core.ErrUnavailable
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		cause = core.ErrUnauthorized
	case http.StatusForbidden:
		cause = core.ErrForbidden
	case http.StatusConflict:
		cause = core.ErrConflict
	case http.StatusRequestTimeout, http.StatusPartialContent:
		cause = outcome(req, cause)
	default:
		if resp.StatusCode >= 500 {
			cause = outcome(req, cause)
		}
	}
	err := fmt.Errorf("unexpected Forgejo HTTP %d: %w", resp.StatusCode, cause)
	if d := retryDelay(resp.Header.Get("Retry-After")); d > 0 {
		return &retryError{error: err, delay: d}
	}
	return err
}

type retryError struct {
	error
	delay time.Duration
}

func (e *retryError) Unwrap() error { return e.error }

// RetryAfter returns the server's suggested backoff capped at one minute, or
// zero if no valid hint was provided.
func RetryAfter(err error) time.Duration {
	if e, ok := errors.AsType[*retryError](err); ok {
		return e.delay
	}
	return 0
}

func retryDelay(value string) time.Duration {
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		return time.Duration(min(seconds, 60)) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil {
		return min(time.Until(date), time.Minute)
	}
	return 0
}
