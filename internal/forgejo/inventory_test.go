package forgejo_test

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
)

func TestActiveJobs(t *testing.T) {
	c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Total-Count", "3")
		switch r.URL.RawQuery {
		case "":
			w.Header().Set("Link", `<http://`+r.Host+r.URL.Path+`?cursor=more>; rel="next"`)
			_, _ = io.WriteString(w, `[{"id":9,"attempt":2,"handle":"a","repo_id":7,
				"runs_on":["linux","gpu"],"status":"waiting"}]`)
		case "cursor=more":
			_, _ = io.WriteString(w, `[{"id":10,"handle":"b","status":"running"},
				{"id":11,"attempt":1,"status":"other"}]`)
		default:
			t.Error("unexpected job cursor")
		}
	})
	jobs, err := c.ListJobs(t.Context())
	if err != nil || len(jobs) != 3 {
		t.Fatalf("complete queue: %d jobs, error %v", len(jobs), err)
	}
	first := jobs[0]
	if first.ID != 9 || first.Attempt != 2 || first.Handle != "a" || first.RepoID != 7 ||
		first.State != "waiting" || !slices.Equal(first.Labels, []string{"linux", "gpu"}) {
		t.Error("lost waiting job fields")
	}
	if jobs[1].State != "running" || jobs[2].State != "other" || jobs[2].Handle != "" {
		t.Error("lost a non-dispatchable record")
	}
}

func TestIncompleteJobs(t *testing.T) {
	var calls atomic.Int32
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, `[{"id":2}]`)
	}))
	t.Cleanup(foreign.Close)
	link := `<` + foreign.URL + `/api/v1/user/actions/runners/jobs?private>; rel=next`
	for _, tc := range []struct {
		name, link, count, body string
	}{
		{"different origin", link, "", `[{"id":1}]`},
		{"missing next", `<?page=3>; rel=last`, "", `[{"id":1}]`},
		{"different scope", `</api/v1/admin/actions/runners/jobs?page=2>; rel=next`, "", `[{"id":1}]`},
		{"repeated page", `<?page=2>; rel=next`, "", `[{"id":1}]`},
		{"skipped page", `<?page=3>; rel=next`, "", `[{"id":1}]`},
		{"partial count", "", "3", `[{"id":1}]`},
		{"truncated", "", "", `[{"id":1},`},
		{"second value", "", "", `[]null`},
		{"invalid item", "", "", `[null]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.link != "" {
					w.Header().Set("Link", tc.link)
				}
				if tc.count != "" {
					w.Header().Set("X-Total-Count", tc.count)
				}
				_, _ = io.WriteString(w, tc.body)
			})
			jobs, err := c.ListJobs(t.Context())
			if jobs != nil || !errors.Is(err, core.ErrUnavailable) || strings.Contains(err.Error(), "private") {
				t.Error("incomplete queue not rejected safely")
			}
		})
	}
	if calls.Load() != 0 {
		t.Error("cross-origin request sent")
	}
}

func TestRunnerPagination(t *testing.T) {
	for mode, wantCalls := range map[string]int32{"capped": 3, "count": 2, "links": 2} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				page := int(calls.Add(1))
				if q.Get("visible") != "false" || q.Get("page") != strconv.Itoa(page) || q.Get("limit") != "50" {
					t.Error("runner request lost scope or pagination")
				}
				if mode == "count" {
					w.Header().Set("X-Total-Count", "2")
				}
				if mode == "links" && page == 1 {
					w.Header().Set("Link", `<?page=2>; rel="next", <?page=2>; rel="last"`)
				}
				if mode == "links" && page == 2 {
					w.Header().Set("Link", `<?page=1>; rel="prev"`)
				}
				if page > 2 {
					_, _ = io.WriteString(w, "[]")
					return
				}
				_, _ = fmt.Fprintf(w, `[{"id":%d,"name":"r","ephemeral":true,"description":"m"}]`, page)
			})
			got, err := c.ListRunners(t.Context())
			if err != nil || calls.Load() != wantCalls || len(got) != 2 {
				t.Fatalf("inventory: %d runners, %d calls, error %v", len(got), calls.Load(), err)
			}
			want := core.RemoteRunner{ID: "2", Name: "r", Marker: "m", Ephemeral: true}
			if got[1] != want {
				t.Error("lost scoped runner identity")
			}
		})
	}
}

func TestIncompleteRunnerInventory(t *testing.T) {
	const item = `[{"id":1,"name":"r"}]`
	for _, tc := range []struct {
		name, count, link, second string
	}{
		{"null", "", "", `null`},
		{"repeated ID", "", "", item},
		{"missing ID", "", "", `[{"name":"x"}]`},
		{"missing runner", "2", "", `[]`},
		{"malformed count", "invalid", "", `[]`},
		{"wrong count", "0", "", `[]`},
		{"broken link", "", `bad; rel=next`, `[]`},
		{"inherited", "", `<?visible=true&page=2>; rel=next`, `[]`},
		{"backward", "", `<?page=1>; rel=next`, `[]`},
		{"empty continuation", "", `<?page=2>; rel=next`, `[]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("page") != "1" {
					_, _ = io.WriteString(w, tc.second)
					return
				}
				if tc.count != "" {
					w.Header().Set("X-Total-Count", tc.count)
				}
				if tc.link != "" {
					w.Header().Set("Link", tc.link)
				}
				_, _ = io.WriteString(w, item)
			})
			got, err := c.ListRunners(t.Context())
			if got != nil || !errors.Is(err, core.ErrUnavailable) {
				t.Error("incomplete runner inventory not rejected")
			}
		})
	}
}
