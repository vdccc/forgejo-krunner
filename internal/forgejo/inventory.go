package forgejo

import (
	"context"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

type job struct {
	ID      int64    `json:"id"`
	Attempt int64    `json:"attempt"`
	Handle  string   `json:"handle"`
	RepoID  int64    `json:"repo_id"`
	RunsOn  []string `json:"runs_on"`
	Status  string   `json:"status"`
}

type runner struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Ephemeral   bool   `json:"ephemeral"`
}

// ListJobs preserves all states and label sets, including unsupported ones:
// they still prove the attempt is present. Forgejo returns null for no jobs.
func (c *Client) ListJobs(ctx context.Context) ([]core.Job, error) {
	p := pages{next: c.endpoint + "/jobs", total: -1}
	var jobs []core.Job
	var seen map[string]bool
	for p.next != "" {
		var batch []job
		if err := c.readPage(ctx, &p, &batch); err != nil {
			return nil, fmt.Errorf("list jobs: %w", err)
		}
		if p.next != "" && seen == nil {
			seen = make(map[string]bool, len(batch))
		}
		jobs = slices.Grow(jobs, len(batch))
		for _, j := range batch {
			if j.ID <= 0 && j.Handle == "" {
				return nil, errResponse
			}
			if seen != nil && !j.record(seen) {
				return nil, errResponse
			}
			jobs = append(jobs, core.Job{
				ID: j.ID, Attempt: j.Attempt, Handle: j.Handle,
				RepoID: j.RepoID, Labels: j.RunsOn, State: j.Status,
			})
		}
	}
	return jobs, nil
}

func (j job) record(seen map[string]bool) bool {
	key := j.Handle
	if key == "" {
		key = fmt.Sprintf("%d/%d", j.ID, j.Attempt)
	}
	if seen[key] {
		return false
	}
	seen[key] = true
	return true
}

// ListRunners excludes inherited registrations and rejects repeated IDs: an
// overlapping page can hide a live runner from orphan recovery.
func (c *Client) ListRunners(ctx context.Context) ([]core.RemoteRunner, error) {
	p := pages{next: c.endpoint + "?visible=false&page=1&limit=50", runners: true, total: -1}
	var runners []core.RemoteRunner
	seen := make(map[int64]bool)
	for p.next != "" {
		var batch []runner
		if err := c.readPage(ctx, &p, &batch); err != nil {
			return nil, fmt.Errorf("list runners: %w", err)
		}
		runners = slices.Grow(runners, len(batch))
		for _, r := range batch {
			if r.ID <= 0 || seen[r.ID] || r.Name == "" {
				return nil, errResponse
			}
			seen[r.ID] = true
			runners = append(runners, core.RemoteRunner{
				ID: strconv.FormatInt(r.ID, 10), Name: r.Name,
				Marker: r.Description, Ephemeral: r.Ephemeral,
			})
		}
	}
	return runners, nil
}

type pages struct {
	next    string
	runners bool
	linked  bool
	page    int
	last    int // nonzero when a Link advertises the final page
	count   int
	total   int // -1 until the server supplies X-Total-Count
}

func (c *Client) readPage[T job | runner](ctx context.Context, p *pages, dst *[]T) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.next, nil)
	if err != nil {
		return errURL
	}
	h, err := c.decode(req, dst)
	if err != nil {
		return err
	}
	if p.runners && *dst == nil {
		return errResponse
	}
	return p.advance(req.URL, h, len(*dst))
}

func (p *pages) advance(current *url.URL, h http.Header, n int) error {
	p.page++
	p.count += n
	p.next = ""
	if p.count > 100_000 || p.page > 10_000 || (p.linked && n == 0) {
		return errResponse
	}
	if counts := h.Values("X-Total-Count"); len(counts) != 0 {
		total, err := strconv.Atoi(counts[0])
		if len(counts) != 1 || err != nil || total < p.count || p.total >= 0 && total != p.total {
			return errResponse
		}
		p.total = total
	}

	links := h.Values("Link")
	next, err := p.nextLink(links)
	if err != nil {
		return err
	}
	p.linked = next != ""
	if p.last > 0 && (p.page < p.last) != p.linked {
		return errResponse
	}
	if p.linked {
		if n == 0 || p.total >= 0 && p.count >= p.total {
			return errResponse
		}
		return p.follow(current, next)
	}
	if p.count == p.total {
		return nil
	}
	if p.total >= 0 && (p.count > p.total || n == 0 || !p.runners) {
		return errResponse
	}
	if !p.runners || n == 0 || len(links) != 0 && p.total < 0 {
		return nil
	}

	// A Forgejo instance may silently cap the requested page size. Without
	// pagination metadata only an empty page proves we've reached the end.
	q := current.Query()
	q.Set("page", strconv.Itoa(p.page+1))
	current.RawQuery = q.Encode()
	p.next = current.String()
	return nil
}

func (p *pages) follow(current *url.URL, target string) error {
	u, err := current.Parse(target)
	if err != nil || u.User != nil || u.Fragment != "" || u.Scheme != current.Scheme ||
		!strings.EqualFold(u.Host, current.Host) || u.EscapedPath() != current.EscapedPath() {
		return errResponse
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil || len(q) == 0 || q.Encode() == current.Query().Encode() {
		return errResponse
	}
	if p.runners || q.Has("page") {
		if len(q["page"]) != 1 || q.Get("page") != strconv.Itoa(p.page+1) {
			return errResponse
		}
	}
	if p.runners {
		if q.Has("visible") && (len(q["visible"]) != 1 || q.Get("visible") != "false") {
			return errResponse
		}
		q.Set("visible", "false")
		if !q.Has("limit") {
			q.Set("limit", current.Query().Get("limit"))
		}
		u.RawQuery = q.Encode()
	}
	p.next = u.String()
	return nil
}

// Forgejo emits angle-bracketed URLs with rel parameters. A malformed or
// conflicting link must not silently turn a partial result into a final page.
func (p *pages) nextLink(headers []string) (string, error) {
	var next string
	for _, header := range headers {
		for header != "" {
			link, rest, ok := strings.Cut(strings.TrimSpace(header), ">")
			if !ok || !strings.HasPrefix(link, "<") || len(link) < 2 {
				return "", errResponse
			}
			var params string
			params, header, _ = strings.Cut(rest, ",")
			_, values, err := mime.ParseMediaType("link" + params)
			if err != nil || values["rel"] == "" {
				return "", errResponse
			}
			rels := strings.Fields(strings.ToLower(values["rel"]))
			if slices.Contains(rels, "last") && !p.acceptLast(link[1:]) {
				return "", errResponse
			}
			if !slices.Contains(rels, "next") {
				continue
			}
			if next != "" {
				return "", errResponse
			}
			next = link[1:]
		}
	}
	return next, nil
}

func (p *pages) acceptLast(target string) bool {
	u, err := url.Parse(target)
	if err != nil {
		return false
	}
	last, err := strconv.Atoi(u.Query().Get("page"))
	if err != nil || last < p.page || p.last != 0 && last != p.last {
		return false
	}
	p.last = last
	return true
}
