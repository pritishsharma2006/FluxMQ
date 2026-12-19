// Package admin exposes read-only local broker observations.
package admin

import (
	"encoding/json"
	"net/http"
	"sync"

	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
)

type Handler struct {
	id, mode string
	mu       sync.RWMutex
	manager  *broker.TopicManager
	node     *replication.Node
	stopping bool
}

func New(c config.Config) *Handler { return &Handler{id: c.BrokerID, mode: c.Mode} }

func (h *Handler) Standalone(m *broker.TopicManager) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.manager = m
}

func (h *Handler) Replicated(n *replication.Node) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.node = n
}

func (h *Handler) Stop() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stopping = true
}

type Report struct {
	ID      string                   `json:"broker_id"`
	Mode    string                   `json:"mode"`
	State   string                   `json:"state"`
	Ready   bool                     `json:"ready"`
	Raft    *replication.Observation `json:"raft,omitempty"`
	Metrics *broker.Metrics          `json:"metrics,omitempty"`
}

func (h *Handler) report(detail bool) Report {
	h.mu.RLock()
	m, n, stop := h.manager, h.node, h.stopping
	h.mu.RUnlock()
	out := Report{ID: h.id, Mode: h.mode, State: "recovering"}
	if stop {
		out.State = "stopping"
		return out
	}
	if n != nil {
		o := n.Observe()
		out.Raft = &o
		switch {
		case o.Failed:
			out.State = "failed"
		case o.Stopping:
			out.State = "stopping"
		case o.Recovering:
			out.State = "recovering"
		case o.Leader == "" || (o.Role != "Leader" && o.Role != "Follower"):
			out.State = "unavailable"
		default:
			out.State = "active"
			out.Ready = o.Fenced && o.Leader == h.id
		}
		if detail {
			stats := n.Metrics()
			out.Metrics = &stats
		}
	} else if m != nil {
		if m.Failure() != nil {
			out.State = "failed"
		} else {
			out.State = "active"
			out.Ready = true
		}
		if detail {
			stats := m.Metrics()
			out.Metrics = &stats
		}
	}
	return out
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if path != "/health" && path != "/ready" && path != "/metrics" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	out := h.report(path == "/metrics")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if path == "/ready" && !out.Ready || path == "/health" && (out.State == "failed" || out.State == "stopping") {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	json.NewEncoder(w).Encode(out)
}
