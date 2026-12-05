// Package query is the read-only analytics API (serve query).
//
// Every request is authenticated with a bearer token. The tenant comes from
// the token, never from the request, and every read is scoped to it. Request
// parameters are checked against a per-endpoint allowlist (unknown or
// repeated parameters are rejected), metric names against the schema
// registry, and every value reaches the database as a bound parameter: no
// identifier or SQL fragment is ever built from a request.
//
// Every request is bounded: the time range, rows per page, timeseries points,
// windows read per request (scan), distinct aggregation keys merged, the
// response size, the duration (the server's deadline answers 504) and the
// number of concurrent requests (429 beyond it).
//
// Backends:
//   - projection (default): the analytics projection (sf_analytics), latest
//     revision per window. It trails the state by the relay and sink lag;
//     responses carry last_projected_at, the tenant's most recent projection
//     insert (a write time, not a lag measurement: an idle, caught-up
//     pipeline also has an old one);
//   - state: the authoritative window state, read directly (newest values,
//     at the cost of load on the aggregator's database).
package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/state"
)

// Config bounds the service.
type Config struct {
	Stage            string          // the aggregation stage served
	Metrics          []string        // metric allowlist (schema registry)
	Resolutions      []time.Duration // timeseries resolution allowlist
	MaxRows          int             // rows per page
	DefaultRows      int             // rows per page when limit is absent
	MaxRange         time.Duration   // to - from
	MaxPoints        int             // timeseries buckets
	MaxScan          int             // windows (or events) read per request
	MaxKeys          int             // distinct aggregation keys merged into a timeseries or summary
	MaxResponseBytes int
	Timeout          time.Duration // per request
	MaxConcurrent    int
}

// DefaultResolutions is the default timeseries resolution allowlist.
var DefaultResolutions = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour, 6 * time.Hour, 24 * time.Hour}

// Validate checks the bounds.
func (c Config) Validate() error {
	switch {
	case c.Stage == "":
		return errors.New("query: stage is required")
	case len(c.Metrics) == 0 || len(c.Resolutions) == 0:
		return errors.New("query: metric and resolution allowlists must not be empty")
	case c.MaxRows < 1 || c.DefaultRows < 1 || c.DefaultRows > c.MaxRows || c.MaxRows > 10000:
		return errors.New("query: need 1 <= default_rows <= max_rows <= 10000")
	case c.MaxRange <= 0 || c.MaxPoints < 1 || c.MaxScan < c.MaxRows || c.MaxKeys < 1:
		return errors.New("query: max_range, max_points, max_keys must be positive and max_scan >= max_rows")
	case c.MaxResponseBytes < 64<<10 || c.Timeout <= 0 || c.MaxConcurrent < 1:
		return errors.New("query: max_response_bytes >= 64KiB, positive timeout and max_concurrent required")
	}
	for _, r := range c.Resolutions {
		if r <= 0 || r%time.Millisecond != 0 {
			return fmt.Errorf("query: invalid resolution %v", r)
		}
	}
	return nil
}

// StateReader is what the service reads from the state store.
type StateReader interface {
	StageDef(ctx context.Context, stage string) (state.StageDef, error)
	WindowsAfter(ctx context.Context, stage, tenantID string, after *state.WindowKey, limit int) ([]state.Window, error)
	Events(ctx context.Context, stage, tenantID, after string, limit int) ([]state.InboxEntry, error)
	OutboxStats(ctx context.Context) (state.OutboxStats, error)
}

// Stats are cumulative counters.
type Stats struct {
	Requests, OK, ClientErrors, Unauthorized, Overloaded, Timeouts, BackendErrors, TooLarge atomic.Int64
}

// Service serves the API.
type Service struct {
	cfg   Config
	proj  analytics.Projection
	st    StateReader
	authn auth.Authenticator
	log   *slog.Logger
	sem   chan struct{}
	now   func() time.Time

	defMu sync.Mutex
	def   *state.StageDef // loaded once: stage definitions are immutable

	Stats Stats
}

// New returns a service. now may be nil (time.Now).
func New(cfg Config, proj analytics.Projection, st StateReader, authn auth.Authenticator, log *slog.Logger, now func() time.Time) (*Service, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if proj == nil || st == nil || authn == nil {
		return nil, errors.New("query: projection, state reader and authenticator are required")
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if now == nil {
		now = time.Now
	}
	return &Service{cfg: cfg, proj: proj, st: st, authn: authn, log: log, sem: make(chan struct{}, cfg.MaxConcurrent), now: now}, nil
}

// apiError is a request failure with its HTTP status.
type apiError struct {
	status     int
	Code       string `json:"code"`
	Message    string `json:"message"`
	Field      string `json:"field,omitempty"`
	Retryable  bool   `json:"retryable"`
	retryAfter int
}

func (e *apiError) Error() string { return e.Code + ": " + e.Message }

func badParam(field, format string, a ...any) *apiError {
	return &apiError{status: http.StatusBadRequest, Code: "invalid_parameter", Field: field, Message: fmt.Sprintf(format, a...)}
}

func unprocessable(code, format string, a ...any) *apiError {
	return &apiError{status: http.StatusUnprocessableEntity, Code: code, Message: fmt.Sprintf(format, a...)}
}

// Meta describes how a response was produced.
type Meta struct {
	Backend  string    `json:"backend"`
	Stage    string    `json:"stage"`
	TenantID string    `json:"tenant_id"`
	AsOf     time.Time `json:"as_of"` // when the read started (server clock, UTC)
	// LastProjectedAt is the tenant's most recent projection insert
	// (projection backend only; absent if nothing was projected).
	LastProjectedAt *time.Time `json:"last_projected_at,omitempty"`
	Rows            int        `json:"rows"`
	// ScanTruncated: the request read max_scan windows (or events) before
	// filling the page; next_cursor continues after the last one read.
	ScanTruncated bool   `json:"scan_truncated,omitempty"`
	Resolution    string `json:"resolution,omitempty"`
	Keys          int    `json:"keys,omitempty"` // distinct aggregation keys merged
	Windows       int    `json:"windows,omitempty"`
}

// Response is the body of every successful response.
type Response struct {
	Data       any    `json:"data"`
	NextCursor string `json:"next_cursor,omitempty"`
	Meta       Meta   `json:"meta"`
}

// Parameters is each endpoint's parameter allowlist (also checked against
// api/openapi/query.v1.yaml by a test).
var Parameters = map[string][]string{
	"/v1/analytics/windows":         {"metric", "key", "from", "to", "final", "limit", "cursor", "backend"},
	"/v1/analytics/timeseries":      {"metric", "key", "from", "to", "resolution", "backend"},
	"/v1/analytics/summary":         {"key", "from", "to", "backend"},
	"/v1/analytics/events":          {"from", "to", "limit", "cursor"},
	"/v1/analytics/pipeline-status": nil,
}

type endpoint struct {
	scope   auth.Scope
	allowed []string
	fn      func(ctx context.Context, p auth.Principal, q params) (*Response, error)
}

// Handler returns the API's HTTP handler.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	for path, e := range map[string]endpoint{
		"/v1/analytics/windows":         {auth.ScopeQuery, Parameters["/v1/analytics/windows"], s.windows},
		"/v1/analytics/timeseries":      {auth.ScopeQuery, Parameters["/v1/analytics/timeseries"], s.timeseries},
		"/v1/analytics/summary":         {auth.ScopeQuery, Parameters["/v1/analytics/summary"], s.summary},
		"/v1/analytics/events":          {auth.ScopeQuery, Parameters["/v1/analytics/events"], s.events},
		"/v1/analytics/pipeline-status": {auth.ScopeAdmin, Parameters["/v1/analytics/pipeline-status"], s.pipelineStatus},
	} {
		mux.Handle("GET "+path, s.wrap(path, e))
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		s.Stats.Requests.Add(1)
		s.Stats.ClientErrors.Add(1)
		writeError(w, &apiError{status: http.StatusNotFound, Code: "not_found", Message: "unknown endpoint or method"})
	})
	return mux
}

func (s *Service) wrap(path string, e endpoint) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.Stats.Requests.Add(1)
		tok, ok := auth.BearerToken(r.Header.Get("Authorization"))
		var p auth.Principal
		var err error
		if ok {
			p, err = s.authn.Authenticate(r.Context(), tok)
		}
		if !ok || err != nil {
			s.Stats.Unauthorized.Add(1)
			w.Header().Set("WWW-Authenticate", `Bearer realm="streamforge"`)
			writeError(w, &apiError{status: http.StatusUnauthorized, Code: "unauthenticated", Message: "missing or invalid bearer token"})
			return
		}
		if !p.Has(e.scope) {
			s.Stats.Unauthorized.Add(1)
			writeError(w, &apiError{status: http.StatusForbidden, Code: "forbidden", Message: "token lacks the " + string(e.scope) + " scope"})
			return
		}
		q, perr := parseParams(r.URL.RawQuery, e.allowed)
		if perr != nil {
			s.Stats.ClientErrors.Add(1)
			writeError(w, perr)
			return
		}
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		default:
			s.Stats.Overloaded.Add(1)
			writeError(w, &apiError{status: http.StatusTooManyRequests, Code: "overloaded", Message: "too many concurrent queries", Retryable: true, retryAfter: 1})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.cfg.Timeout)
		defer cancel()
		resp, err := e.fn(ctx, p, q)
		if err != nil {
			var ae *apiError
			switch {
			case errors.As(err, &ae):
				s.Stats.ClientErrors.Add(1)
			case r.Context().Err() != nil:
				return // the client went away; nobody reads a response
			case errors.Is(ctx.Err(), context.DeadlineExceeded):
				s.Stats.Timeouts.Add(1)
				ae = &apiError{status: http.StatusGatewayTimeout, Code: "timeout", Retryable: true,
					Message: fmt.Sprintf("query exceeded %v; narrow the range or the filters", s.cfg.Timeout)}
			default:
				s.Stats.BackendErrors.Add(1)
				s.log.WarnContext(r.Context(), "query backend error", "path", path, "err", err)
				ae = &apiError{status: http.StatusServiceUnavailable, Code: "backend_unavailable", Retryable: true, retryAfter: 1,
					Message: "the analytics backend is unavailable"}
			}
			writeError(w, ae)
			return
		}
		resp.Meta.Stage, resp.Meta.TenantID = s.cfg.Stage, p.TenantID
		var buf bytes.Buffer
		if err := json.NewEncoder(&buf).Encode(resp); err != nil {
			s.Stats.BackendErrors.Add(1)
			writeError(w, &apiError{status: http.StatusInternalServerError, Code: "internal", Message: "response encoding failed"})
			return
		}
		if buf.Len() > s.cfg.MaxResponseBytes {
			// Checked before any header is written: never a 200 with a
			// truncated body.
			s.Stats.TooLarge.Add(1)
			writeError(w, unprocessable("result_too_large", "response would exceed %d bytes; lower limit or narrow the query", s.cfg.MaxResponseBytes))
			return
		}
		s.Stats.OK.Add(1)
		h := w.Header()
		h.Set("Content-Type", "application/json")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
	})
}

func writeError(w http.ResponseWriter, e *apiError) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Cache-Control", "no-store")
	if e.retryAfter > 0 {
		h.Set("Retry-After", strconv.Itoa(e.retryAfter))
	}
	w.WriteHeader(e.status)
	_ = json.NewEncoder(w).Encode(struct {
		Error *apiError `json:"error"`
	}{e})
}

// params are a request's query parameters, each present at most once.
type params map[string]string

// maxQueryLen bounds the raw query string.
const maxQueryLen = 4096

func parseParams(raw string, allowed []string) (params, *apiError) {
	if len(raw) > maxQueryLen {
		return nil, &apiError{status: http.StatusBadRequest, Code: "invalid_parameter", Message: "query string too long"}
	}
	v, err := url.ParseQuery(raw)
	if err != nil {
		return nil, &apiError{status: http.StatusBadRequest, Code: "invalid_parameter", Message: "malformed query string"}
	}
	out := params{}
	for k, vs := range v {
		if !slices.Contains(allowed, k) {
			return nil, &apiError{status: http.StatusBadRequest, Code: "unknown_parameter", Field: truncate(k, 64),
				Message: "unknown parameter; allowed: " + fmt.Sprint(allowed)}
		}
		if len(vs) != 1 {
			return nil, &apiError{status: http.StatusBadRequest, Code: "repeated_parameter", Field: k, Message: "parameter given more than once"}
		}
		out[k] = vs[0]
	}
	return out, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
