package ingress

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/event"
)

// HTTPConfig bounds the HTTP transport.
type HTTPConfig struct {
	MaxBatchBytes int64 // default 4 MiB
}

// ErrorBody is the structured error response.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail describes a request failure.
type ErrorDetail struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Field     string `json:"field,omitempty"`
	EventID   string `json:"event_id,omitempty"`
	Retryable bool   `json:"retryable"`
}

// SingleResponse is returned by POST /v1/events.
type SingleResponse struct {
	Result Result `json:"result"`
}

// BatchRequest is the body of POST /v1/events/batch.
type BatchRequest struct {
	Events []json.RawMessage `json:"events"`
}

// BatchResponse is returned by POST /v1/events/batch.
type BatchResponse struct {
	Results  []Result `json:"results"`
	Accepted int      `json:"accepted"`
	Rejected int      `json:"rejected"`
	Unknown  int      `json:"unknown"`
}

var traceparentRe = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)

// HTTPHandler returns the public API handler.
func HTTPHandler(s *Service, authn auth.Authenticator, cfg HTTPConfig, log *slog.Logger) http.Handler {
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = 4 << 20
	}
	h := &httpAPI{s: s, authn: authn, cfg: cfg, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events", h.single)
	mux.HandleFunc("POST /v1/events/batch", h.batch)
	return mux
}

type httpAPI struct {
	s     *Service
	authn auth.Authenticator
	cfg   HTTPConfig
	log   *slog.Logger
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, d ErrorDetail, retryAfter time.Duration) {
	if retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int(max(1, retryAfter.Round(time.Second)/time.Second))))
	}
	writeJSON(w, status, ErrorBody{Error: d})
}

// preflight authenticates and checks transport-level constraints. It returns
// the principal and trace context or writes an error response.
func (h *httpAPI) preflight(w http.ResponseWriter, r *http.Request) (auth.Principal, string, bool) {
	tok, ok := auth.BearerToken(r.Header.Get("Authorization"))
	if !ok {
		w.Header().Set("WWW-Authenticate", `Bearer realm="streamforge"`)
		writeErr(w, http.StatusUnauthorized, ErrorDetail{Code: CodeUnauthenticated, Message: "bearer token required"}, 0)
		return auth.Principal{}, "", false
	}
	p, err := h.authn.Authenticate(r.Context(), tok)
	if err != nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="streamforge", error="invalid_token"`)
		writeErr(w, http.StatusUnauthorized, ErrorDetail{Code: CodeUnauthenticated, Message: "invalid token"}, 0)
		return auth.Principal{}, "", false
	}
	if !p.Has(auth.ScopeIngest) {
		writeErr(w, http.StatusForbidden, ErrorDetail{Code: CodeForbidden, Message: "token lacks the ingest scope"}, 0)
		return auth.Principal{}, "", false
	}
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mt != "application/json" {
		writeErr(w, http.StatusUnsupportedMediaType, ErrorDetail{Code: CodeUnsupportedMedia, Message: "Content-Type must be application/json"}, 0)
		return auth.Principal{}, "", false
	}
	// Compressed bodies are refused: no unbounded decompression path exists.
	if ce := r.Header.Get("Content-Encoding"); ce != "" && ce != "identity" {
		writeErr(w, http.StatusUnsupportedMediaType, ErrorDetail{Code: CodeUnsupportedMedia, Message: "Content-Encoding is not supported"}, 0)
		return auth.Principal{}, "", false
	}
	tp := r.Header.Get("traceparent")
	if !traceparentRe.MatchString(tp) {
		tp = "" // ignore malformed/untrusted trace context rather than propagating it
	}
	return p, tp, true
}

// readBody reads at most limit bytes; larger bodies yield 413 without
// buffering beyond the limit.
func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	if r.ContentLength > limit {
		writeErr(w, http.StatusRequestEntityTooLarge, ErrorDetail{Code: CodeBodyTooLarge, Message: "request body too large"}, 0)
		return nil, false
	}
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeErr(w, http.StatusRequestEntityTooLarge, ErrorDetail{Code: CodeBodyTooLarge, Message: "request body too large"}, 0)
		} else {
			writeErr(w, http.StatusBadRequest, ErrorDetail{Code: string(event.CodeMalformed), Message: "could not read body"}, 0)
		}
		return nil, false
	}
	return b, true
}

func requestErrStatus(e *RequestError) int {
	switch e.Code {
	case CodeForbidden:
		return http.StatusForbidden
	case CodeRateLimited, CodeOverloaded:
		return http.StatusTooManyRequests
	case CodeShuttingDown:
		return http.StatusServiceUnavailable
	case CodeBatchTooLarge:
		return http.StatusRequestEntityTooLarge
	default:
		return http.StatusBadRequest
	}
}

func (h *httpAPI) submit(w http.ResponseWriter, r *http.Request, p auth.Principal, tp string, subs []*event.Submission) ([]Result, bool) {
	res, err := h.s.Submit(r.Context(), p, subs, tp)
	if err != nil {
		var re *RequestError
		if errors.As(err, &re) {
			writeErr(w, requestErrStatus(re), ErrorDetail{Code: re.Code, Message: re.Detail, Retryable: re.RetryAfter > 0}, re.RetryAfter)
		} else {
			h.log.ErrorContext(r.Context(), "ingest submit failed", "err", err)
			writeErr(w, http.StatusInternalServerError, ErrorDetail{Code: "internal", Message: "internal error"}, 0)
		}
		return nil, false
	}
	return res, true
}

func (h *httpAPI) single(w http.ResponseWriter, r *http.Request) {
	p, tp, ok := h.preflight(w, r)
	if !ok {
		return
	}
	body, ok := readBody(w, r, event.MaxEnvelopeBytes)
	if !ok {
		return
	}
	var sub event.Submission
	if err := event.DecodeStrict(body, &sub); err != nil {
		var ve *event.ValidationError
		errors.As(err, &ve)
		writeErr(w, http.StatusBadRequest, ErrorDetail{Code: string(ve.Code), Message: ve.Detail, Field: ve.Field}, 0)
		return
	}
	res, ok := h.submit(w, r, p, tp, []*event.Submission{&sub})
	if !ok {
		return
	}
	rr := res[0]
	switch rr.Outcome {
	case OutcomeAccepted:
		writeJSON(w, http.StatusAccepted, SingleResponse{Result: rr})
	case OutcomeUnknown:
		writeErr(w, http.StatusGatewayTimeout, ErrorDetail{Code: rr.Code, Message: rr.Detail, EventID: rr.EventID, Retryable: true}, time.Second)
	default:
		status := http.StatusUnprocessableEntity
		var retry time.Duration
		switch rr.Code {
		case CodeBrokerUnavailable:
			status, retry = http.StatusServiceUnavailable, time.Second
		case string(event.CodePayloadTooLarge):
			status = http.StatusRequestEntityTooLarge
		case string(event.CodeMalformed):
			status = http.StatusBadRequest
		}
		writeErr(w, status, ErrorDetail{Code: rr.Code, Message: rr.Detail, Field: rr.Field, EventID: rr.EventID, Retryable: rr.Retryable}, retry)
	}
}

func (h *httpAPI) batch(w http.ResponseWriter, r *http.Request) {
	p, tp, ok := h.preflight(w, r)
	if !ok {
		return
	}
	body, ok := readBody(w, r, h.cfg.MaxBatchBytes)
	if !ok {
		return
	}
	var req BatchRequest
	if err := event.DecodeStrict(body, &req); err != nil {
		var ve *event.ValidationError
		errors.As(err, &ve)
		writeErr(w, http.StatusBadRequest, ErrorDetail{Code: string(ve.Code), Message: ve.Detail, Field: ve.Field}, 0)
		return
	}
	if len(req.Events) == 0 || len(req.Events) > h.s.MaxBatchEvents() {
		writeErr(w, http.StatusRequestEntityTooLarge, ErrorDetail{Code: CodeBatchTooLarge, Message: "batch must contain 1.." + strconv.Itoa(h.s.MaxBatchEvents()) + " events"}, 0)
		return
	}
	// Per-event decode: a malformed element rejects only that element.
	subs := make([]*event.Submission, 0, len(req.Events))
	pos := make([]int, 0, len(req.Events))
	out := BatchResponse{Results: make([]Result, len(req.Events))}
	for i, raw := range req.Events {
		var sub event.Submission
		if err := event.DecodeStrict(raw, &sub); err != nil {
			var ve *event.ValidationError
			errors.As(err, &ve)
			out.Results[i] = Result{Outcome: OutcomeRejected, Code: string(ve.Code), Detail: ve.Detail, Field: ve.Field}
			continue
		}
		subs = append(subs, &sub)
		pos = append(pos, i)
	}
	if len(subs) > 0 {
		res, ok := h.submit(w, r, p, tp, subs)
		if !ok {
			return
		}
		for j, rr := range res {
			out.Results[pos[j]] = rr
		}
	}
	for _, rr := range out.Results {
		switch rr.Outcome {
		case OutcomeAccepted:
			out.Accepted++
		case OutcomeUnknown:
			out.Unknown++
		default:
			out.Rejected++
		}
	}
	status := http.StatusOK // mixed or failed: inspect per-event results
	if out.Accepted == len(out.Results) {
		status = http.StatusAccepted
	}
	writeJSON(w, status, out)
}

// NewServer returns an http.Server with conservative timeouts.
func NewServer(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
}
