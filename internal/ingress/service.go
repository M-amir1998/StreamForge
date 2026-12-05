// Package ingress implements the event gateway: admission (auth, rate limits,
// bounded in-flight work, validation, canonicalization) and publication to the
// raw topic. Transport adapters (HTTP, gRPC) are thin layers over Service.
//
// Acknowledgement semantics: an event is ACCEPTED only after the broker
// acknowledged the record under the producer's durability policy (acks=all for
// Kafka). That means "durably in the raw log", not "processed". If publishing
// fails in a way that leaves the write outcome unknown (timeout after send),
// the result is UNKNOWN and the client must retry with the same event_id;
// downstream deduplication makes the retry safe. Batches are not atomic.
package ingress

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ratelimit"
	"github.com/M-amir1998/StreamForge/internal/schema"
)

// Outcome of one submitted event.
type Outcome string

// Outcomes.
const (
	OutcomeAccepted Outcome = "accepted"
	OutcomeRejected Outcome = "rejected"
	OutcomeUnknown  Outcome = "unknown"
)

// Result for one event.
type Result struct {
	EventID   string  `json:"event_id"`
	Outcome   Outcome `json:"outcome"`
	Code      string  `json:"code,omitempty"`
	Detail    string  `json:"detail,omitempty"`
	Field     string  `json:"field,omitempty"`
	Retryable bool    `json:"retryable,omitempty"`
	Partition int32   `json:"partition,omitempty"`
	Offset    int64   `json:"offset,omitempty"`
}

// Request-level error codes (in addition to event validation codes).
const (
	CodeUnauthenticated   = "unauthenticated"
	CodeForbidden         = "forbidden"
	CodeRateLimited       = "rate_limited"
	CodeOverloaded        = "overloaded"
	CodeBrokerUnavailable = "broker_unavailable"
	CodeOutcomeUnknown    = "outcome_unknown"
	CodeBatchTooLarge     = "batch_too_large"
	CodeUnsupportedMedia  = "unsupported_media_type"
	CodeBodyTooLarge      = "body_too_large"
	CodeShuttingDown      = "shutting_down"
)

// RequestError is a whole-request failure.
type RequestError struct {
	Code       string
	Detail     string
	RetryAfter time.Duration
}

func (e *RequestError) Error() string { return e.Code + ": " + e.Detail }

// Config bounds the gateway.
type Config struct {
	RawTopic       string
	MaxBatchEvents int           // default 500
	MaxInFlight    int           // concurrent requests being admitted/published; default 256
	PublishTimeout time.Duration // per request; default 5s
	TimePolicy     event.TimePolicy
	Now            func() time.Time
}

// Stats are cumulative counters, by outcome.
type Stats struct {
	// Per event: accepted; rejected (the event is invalid or too large:
	// retrying it unchanged cannot succeed); unavailable (the broker refused
	// the write before it happened: retryable); unknown (ambiguous).
	Accepted, Rejected, Unavailable, Unknown atomic.Int64
	// Per request: refused before admission.
	RateLimited, Overloaded, Backpressured atomic.Int64
}

// InFlight returns the number of admitted requests not yet answered.
func (s *Service) InFlight() int { return len(s.sem) }

// InFlightCapacity returns the bound on admitted requests.
func (s *Service) InFlightCapacity() int { return cap(s.sem) }

// Service is safe for concurrent use.
type Service struct {
	cfg      Config
	reg      *schema.Registry
	producer broker.Producer
	limiter  *ratelimit.Limiter
	sem      chan struct{}
	draining atomic.Bool
	Stats    Stats
}

// New builds a Service. limiter may be nil (no rate limiting).
func New(cfg Config, reg *schema.Registry, producer broker.Producer, limiter *ratelimit.Limiter) (*Service, error) {
	if cfg.RawTopic == "" {
		return nil, errors.New("ingress: raw topic required")
	}
	if cfg.MaxBatchEvents <= 0 {
		cfg.MaxBatchEvents = 500
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 256
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = 5 * time.Second
	}
	if cfg.TimePolicy == (event.TimePolicy{}) {
		cfg.TimePolicy = event.DefaultTimePolicy
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Service{cfg: cfg, reg: reg, producer: producer, limiter: limiter, sem: make(chan struct{}, cfg.MaxInFlight)}, nil
}

// MaxBatchEvents returns the configured batch bound.
func (s *Service) MaxBatchEvents() int { return s.cfg.MaxBatchEvents }

// StartDrain makes the service reject new work (readiness turns false first).
func (s *Service) StartDrain() { s.draining.Store(true) }

// Draining reports whether StartDrain was called.
func (s *Service) Draining() bool { return s.draining.Load() }

// Submit admits and publishes submissions for an authenticated principal.
// It returns a request-level *RequestError, or one Result per submission.
func (s *Service) Submit(ctx context.Context, p auth.Principal, subs []*event.Submission, traceParent string) ([]Result, error) {
	if !p.Has(auth.ScopeIngest) {
		return nil, &RequestError{Code: CodeForbidden, Detail: "token lacks the ingest scope"}
	}
	if s.draining.Load() {
		return nil, &RequestError{Code: CodeShuttingDown, Detail: "gateway is shutting down", RetryAfter: time.Second}
	}
	if len(subs) == 0 || len(subs) > s.cfg.MaxBatchEvents {
		return nil, &RequestError{Code: CodeBatchTooLarge, Detail: fmt.Sprintf("batch must contain 1..%d events", s.cfg.MaxBatchEvents)}
	}
	// Bounded in-flight work: never queue unboundedly; reject immediately.
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	default:
		s.Stats.Overloaded.Add(1)
		return nil, &RequestError{Code: CodeOverloaded, Detail: "too many requests in flight", RetryAfter: 200 * time.Millisecond}
	}
	// Producer backpressure: when the client buffer is nearly full the broker
	// is slower than admission; reject now (429 + Retry-After) rather than
	// letting the request wait out its publish deadline.
	if br, ok := s.producer.(broker.BufferReporter); ok {
		if c := br.BufferCapacity(); c > 0 && br.Buffered()+int64(len(subs)) > c*9/10 {
			s.Stats.Backpressured.Add(1)
			return nil, &RequestError{Code: CodeOverloaded, Detail: "producer buffer near capacity; broker is slower than admission", RetryAfter: 500 * time.Millisecond}
		}
	}
	if s.limiter != nil {
		if wait, err := s.limiter.Allow(p.TenantID, float64(len(subs))); err != nil {
			s.Stats.RateLimited.Add(1)
			return nil, &RequestError{Code: CodeRateLimited, Detail: err.Error(), RetryAfter: max(wait, 100*time.Millisecond)}
		}
	}
	now := s.cfg.Now().UTC()
	results := make([]Result, len(subs))
	recs := make([]*broker.Record, 0, len(subs))
	idx := make([]int, 0, len(subs))
	for i, sub := range subs {
		results[i].EventID = sub.EventID
		a, err := s.reg.Admit(sub, p.TenantID, traceParent, now, s.cfg.TimePolicy)
		if err != nil {
			results[i].Outcome = OutcomeRejected
			var ve *event.ValidationError
			if errors.As(err, &ve) {
				results[i].Code, results[i].Detail, results[i].Field = string(ve.Code), ve.Detail, ve.Field
			} else {
				results[i].Code, results[i].Detail = string(event.CodeMalformed), err.Error()
			}
			continue
		}
		v, err := event.EncodeEnvelope(a.Envelope)
		if err != nil {
			results[i].Outcome, results[i].Code, results[i].Detail = OutcomeRejected, string(event.CodeMalformed), err.Error()
			continue
		}
		hdrs := []broker.Header{{Key: "sf-tenant", Value: []byte(p.TenantID)}}
		if traceParent != "" {
			hdrs = append(hdrs, broker.Header{Key: "traceparent", Value: []byte(traceParent)})
		}
		recs = append(recs, &broker.Record{Topic: s.cfg.RawTopic, Key: []byte(a.Envelope.PartitionKey), Value: v, Headers: hdrs})
		idx = append(idx, i)
	}
	if len(recs) > 0 {
		// Once publishing starts it is not tied to the client connection: a
		// client disconnect must not turn into a half-cancelled produce. The
		// publish deadline still bounds the work.
		pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.PublishTimeout)
		res := s.producer.Produce(pctx, recs...)
		cancel()
		for j, r := range res {
			i := idx[j]
			switch {
			case r.Err == nil:
				results[i].Outcome, results[i].Partition, results[i].Offset = OutcomeAccepted, r.Partition, r.Offset
			case broker.IsAmbiguous(r.Err):
				results[i].Outcome, results[i].Code, results[i].Retryable = OutcomeUnknown, CodeOutcomeUnknown, true
				results[i].Detail = "publish outcome unknown; retry with the same event_id"
			case errors.Is(r.Err, broker.ErrRecordTooLarge):
				results[i].Outcome, results[i].Code, results[i].Detail = OutcomeRejected, string(event.CodePayloadTooLarge), "record exceeds broker limit"
			default:
				// Definite failure before the write (e.g. broker unavailable): retryable, not ambiguous.
				results[i].Outcome, results[i].Code, results[i].Retryable = OutcomeRejected, CodeBrokerUnavailable, true
				results[i].Detail = "broker unavailable; retry later"
			}
		}
	}
	for _, r := range results {
		switch r.Outcome {
		case OutcomeAccepted:
			s.Stats.Accepted.Add(1)
		case OutcomeUnknown:
			s.Stats.Unknown.Add(1)
		default:
			if r.Code == CodeBrokerUnavailable {
				s.Stats.Unavailable.Add(1)
			} else {
				s.Stats.Rejected.Add(1)
			}
		}
	}
	return results, nil
}
