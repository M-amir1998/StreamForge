// Package lifecycle provides process lifecycle primitives: an admin listener
// with liveness/readiness, structured logging setup and ordered shutdown.
package lifecycle

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Check is a readiness dependency check; it must respect ctx.
type Check func(ctx context.Context) error

// Health tracks liveness and readiness.
//
// Liveness (/healthz) means the process is running and its main loop is not
// wedged; it does not depend on external systems, so a brief broker outage
// never triggers restart loops. Readiness (/readyz) means the service can do
// useful work now: it is false during startup, draining and while a
// dependency check fails.
type Health struct {
	ready  atomic.Bool
	mu     sync.Mutex
	checks map[string]Check
}

// NewHealth returns a not-ready Health.
func NewHealth() *Health { return &Health{checks: map[string]Check{}} }

// SetReady flips readiness.
func (h *Health) SetReady(v bool) { h.ready.Store(v) }

// Ready reports the readiness flag (not including checks).
func (h *Health) Ready() bool { return h.ready.Load() }

// AddCheck registers a named readiness check.
func (h *Health) AddCheck(name string, c Check) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.checks[name] = c
}

type readyBody struct {
	Ready  bool              `json:"ready"`
	Checks map[string]string `json:"checks,omitempty"`
}

// AdminMux serves /healthz, /readyz, optional /metrics and optional pprof.
// It must be bound to a loopback or internal-only address.
func AdminMux(h *Health, metrics http.Handler, enablePprof bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		body := readyBody{Ready: h.ready.Load(), Checks: map[string]string{}}
		h.mu.Lock()
		checks := make(map[string]Check, len(h.checks))
		for k, v := range h.checks {
			checks[k] = v
		}
		h.mu.Unlock()
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		for name, c := range checks {
			if err := c(ctx); err != nil {
				body.Ready = false
				body.Checks[name] = "fail: " + truncate(err.Error(), 200)
			} else {
				body.Checks[name] = "ok"
			}
		}
		status := http.StatusOK
		if !body.Ready {
			status = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(body)
	})
	if metrics != nil {
		mux.Handle("GET /metrics", metrics)
	}
	if enablePprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// NewLogger returns a JSON slog logger at the given level with service metadata.
func NewLogger(service, version, level string) *slog.Logger {
	var lv slog.Level
	_ = lv.UnmarshalText([]byte(level))
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lv})).With("service", service, "version", version)
}
