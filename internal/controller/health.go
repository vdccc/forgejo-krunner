package controller

import (
	"net/http"
	"sync"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/poolapi"
)

type managedPools struct {
	RunnerPools   []string `json:"runnerPools"`
	BuildKitPools []string `json:"buildkitPools"`
}

// Probe readers see only timestamps, fixed reason codes and the result of the
// last prerequisites check. Never retain a worker's mutable pool observations.
type healthState struct {
	mu        sync.RWMutex
	heartbeat time.Time
	synced    bool
	poolsOK   bool
	queue     observationHealth
	inventory observationHealth
}

type observationHealth struct {
	interval time.Duration
	last     time.Time
	reason   string
}

func (o observationHealth) failure(now time.Time) string {
	if o.reason != "" {
		return o.reason
	}
	// Allow two normal intervals and the provider's HTTP request timeout.
	if o.last.IsZero() || now.Sub(o.last) > 2*o.interval+10*time.Second {
		return poolapi.ReasonForgejoUnavailable
	}
	return ""
}

func (h *healthState) Configure(poll, sweep time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.heartbeat = time.Now()
	h.queue.interval, h.inventory.interval = poll, sweep
}

func (h *healthState) SetSynced(synced bool) {
	h.mu.Lock()
	h.synced = synced
	h.mu.Unlock()
}

func (h *healthState) Heartbeat() {
	h.mu.Lock()
	h.heartbeat = time.Now()
	h.mu.Unlock()
}

func (h *healthState) Queue(err error) {
	reason := discoveryReason(err)
	h.mu.Lock()
	h.queue.reason, h.queue.last = reason, time.Now()
	h.mu.Unlock()
}

func (h *healthState) Inventory(err error) {
	reason := discoveryReason(err)
	h.mu.Lock()
	h.inventory.reason, h.inventory.last = reason, time.Now()
	h.mu.Unlock()
}

func (h *healthState) inventoryFailure() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.inventory.failure(time.Now())
}

func (h *healthState) Pools(s *infrastructure, managed managedPools, failures map[string]error) {
	ok := prerequisitesReady(s, managed, failures)
	h.mu.Lock()
	h.poolsOK = ok
	h.mu.Unlock()
}

func prerequisitesReady(s *infrastructure, managed managedPools, failures map[string]error) bool {
	// All pools use the same registration credential. A denied registration
	// from an external pool matters even on a controller-only installation.
	for name, err := range failures {
		if r := s.runners[name]; err != nil && r != nil && !r.pool.Spec.Paused {
			return false
		}
	}
	for _, name := range managed.RunnerPools {
		r := s.runners[name]
		if r == nil {
			return false
		}
		p := r.pool
		if p.Spec.Paused {
			continue
		}
		if p.DeletionTimestamp != nil || r.reason != "" ||
			p.Generation != p.Status.ObservedGeneration || r.namespace == "" {
			return false
		}
		if ref := p.Spec.BuildKitPool; ref != "" && !builderAvailable(s.builders[ref]) {
			return false
		}
	}
	for _, name := range managed.BuildKitPools {
		b := s.builders[name]
		if b == nil || !b.pool.Spec.Paused && !builderAvailable(b) {
			return false
		}
	}
	return true
}

// A partially available or saturated builder can still serve the installation.
func builderAvailable(b *builderState) bool {
	return b != nil && b.pool.DeletionTimestamp == nil && !b.pool.Spec.Paused &&
		b.pool.Generation == b.pool.Status.ObservedGeneration && len(b.result.Ready) > 0
}

func (h *healthState) failure(readiness bool) string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	now := time.Now()
	if h.heartbeat.IsZero() || now.Sub(h.heartbeat) > time.Minute {
		return "controller heartbeat expired"
	}
	if !readiness {
		return ""
	}
	if !h.synced {
		return "inventory not synchronized"
	}
	if reason := h.queue.failure(now); reason != "" {
		return "queue: " + reason
	}
	if reason := h.inventory.failure(now); reason != "" {
		return "registrations: " + reason
	}
	if !h.poolsOK {
		return "pool prerequisites unavailable"
	}
	return ""
}

func (h *healthState) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/livez" && r.URL.Path != "/readyz" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if reason := h.failure(r.URL.Path == "/readyz"); reason != "" {
			http.Error(w, reason, http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	})
}
