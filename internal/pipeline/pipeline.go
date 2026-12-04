// Package pipeline implements StreamForge's pure, versioned processing stages:
// decode → validate → normalize → filter → enrich → redact → route.
//
// Process is deterministic: the same input bytes and configuration always
// produce the same Outcome (including derived IDs). Stages never mutate their
// input; they build a new Normalized value. Side effects (publishing outputs,
// DLQ, commits) belong to the caller (internal/processor).
package pipeline

import (
	"encoding/json"
	"fmt"
	"maps"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Disposition is the explicit result class of processing one record.
type Disposition string

// Dispositions.
const (
	// Accepted: emit the normalized event.
	Accepted Disposition = "ACCEPTED"
	// Filtered: deliberately dropped by a configured rule; auditable, not data loss.
	Filtered Disposition = "FILTERED"
	// Rejected: permanent contract violation with a trustworthy tenant → DLQ.
	Rejected Disposition = "REJECTED"
	// RetryableError: transient failure; retry in place with backoff.
	RetryableError Disposition = "RETRYABLE_ERROR"
	// TerminalError: permanent non-contract failure (e.g. corrupt record) → DLQ/quarantine.
	TerminalError Disposition = "TERMINAL_ERROR"
)

// Reason codes specific to the pipeline (contract codes come from package event).
const (
	ReasonFilterPrefix = "filter:"
	ReasonCorrupt      = "corrupt_record"
)

// Lineage records where an input came from.
type Lineage struct {
	SourceTopic     string `json:"source_topic"`
	SourcePartition int32  `json:"source_partition"`
	SourceOffset    int64  `json:"source_offset"`
	ReplayID        string `json:"replay_id,omitempty"`
}

// Metric is a named numeric observation.
type Metric struct {
	Name  string  `json:"name"`
	Value float64 `json:"value"`
}

// Normalized is the output of the pipeline and the record format of the
// normalized topic. NormalizedID is derived deterministically from
// (transform version, tenant, event_id); lineage is metadata and is excluded
// from identity so a replayed input produces the same NormalizedID.
type Normalized struct {
	NormalizedID     string            `json:"normalized_id"`
	TenantID         string            `json:"tenant_id"`
	EventID          string            `json:"event_id"`
	SourceID         string            `json:"source_id"`
	EventType        string            `json:"event_type"`
	SchemaVersion    int               `json:"schema_version"`
	EventTime        time.Time         `json:"event_time"`
	ReceivedAt       time.Time         `json:"received_at"`
	Entity           string            `json:"entity"`
	AggregationKey   string            `json:"aggregation_key"`
	Metrics          []Metric          `json:"metrics"`
	Attributes       map[string]string `json:"attributes,omitempty"`
	Payload          json.RawMessage   `json:"payload"`
	SemanticHash     string            `json:"semantic_hash"`
	TransformVersion string            `json:"transform_version"`
	CorrelationID    string            `json:"correlation_id,omitempty"`
	TraceParent      string            `json:"traceparent,omitempty"`
	Lineage          Lineage           `json:"lineage"`
}

// PartitionKey keys the normalized topic by (tenant, aggregation key). This
// is the repartitioning step: every window for a given (tenant, event type,
// entity) is owned by exactly one normalized-topic partition.
func (n *Normalized) PartitionKey() []byte { return []byte(n.TenantID + "|" + n.AggregationKey) }

// Encode serializes a normalized event.
func (n *Normalized) Encode() ([]byte, error) { return json.Marshal(n) }

// DecodeNormalized parses a normalized event strictly.
func DecodeNormalized(b []byte) (*Normalized, error) {
	var n Normalized
	if err := event.DecodeStrict(b, &n); err != nil {
		return nil, err
	}
	if err := event.CheckTenantID(n.TenantID); err != nil {
		return nil, err
	}
	if err := event.CheckIdentifier("event_id", n.EventID, event.MaxEventIDLen); err != nil {
		return nil, err
	}
	n.EventTime, n.ReceivedAt = n.EventTime.UTC(), n.ReceivedAt.UTC()
	return &n, nil
}

// Outcome is the full result of processing one input record.
type Outcome struct {
	Disposition Disposition
	Reason      string // stable reason code
	Detail      string
	Envelope    *event.Envelope // nil if the record could not be decoded
	Output      *Normalized     // set when Accepted
	Topic       string          // output topic when Accepted
}

// Pipeline is immutable after construction and safe for concurrent use.
type Pipeline struct {
	cfg       Config
	version   string
	reg       *schema.Registry
	policy    event.TimePolicy
	redact    []string
	normTopic string
}

// New validates cfg and builds a pipeline.
func New(cfg Config, reg *schema.Registry, policy event.TimePolicy) (*Pipeline, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// Deep-copy maps so later caller mutation cannot change behaviour.
	cp := cfg
	cp.Filters = append([]FilterRule(nil), cfg.Filters...)
	cp.Routes = maps.Clone(cfg.Routes)
	if cfg.Enrichment != nil {
		e := Enrichment{Field: cfg.Enrichment.Field, Table: map[string]map[string]string{}}
		for k, v := range cfg.Enrichment.Table {
			e.Table[k] = maps.Clone(v)
		}
		cp.Enrichment = &e
	}
	return &Pipeline{cfg: cp, version: cp.TransformVersion(), reg: reg, policy: policy, redact: cp.sortedRedact(), normTopic: topics.Normalized}, nil
}

// TransformVersion returns the pipeline's transformation version.
func (p *Pipeline) TransformVersion() string { return p.version }

// Process runs all stages on one raw-topic record value.
func (p *Pipeline) Process(value []byte, lin Lineage) Outcome {
	// Stage: decode.
	env, err := event.DecodeEnvelope(value)
	if err != nil {
		return Outcome{Disposition: TerminalError, Reason: ReasonCorrupt, Detail: err.Error()}
	}
	// Without a structurally valid tenant the record cannot be attributed.
	if err := event.CheckTenantID(env.TenantID); err != nil {
		return Outcome{Disposition: TerminalError, Reason: ReasonCorrupt, Detail: err.Error()}
	}
	// Stage: validate (structure, schema, canonical payload, time policy).
	payload, err := p.reg.ValidateEnvelope(env)
	if err == nil {
		err = event.ValidateTimes(env, p.policy)
	}
	if err != nil {
		return Outcome{Disposition: Rejected, Reason: string(codeOr(err, event.CodeInvalidPayload)), Detail: err.Error(), Envelope: env}
	}
	// Stage: normalize.
	if nz, ok := payload.(schema.Normalizer); ok {
		payload = nz.Normalize()
	}
	n := &Normalized{
		NormalizedID:     event.DeriveID("sf.normalized", p.version, env.TenantID, env.EventID),
		TenantID:         env.TenantID,
		EventID:          env.EventID,
		SourceID:         env.SourceID,
		EventType:        env.EventType,
		SchemaVersion:    env.SchemaVersion,
		EventTime:        env.EventTime.UTC(),
		ReceivedAt:       env.ReceivedAt.UTC(),
		Entity:           payload.Entity(),
		AggregationKey:   env.EventType + "|" + payload.Entity(),
		SemanticHash:     event.SemanticHash(env),
		TransformVersion: p.version,
		CorrelationID:    env.CorrelationID,
		TraceParent:      env.TraceParent,
		Lineage:          lin,
	}
	for _, m := range payload.Metrics() {
		n.Metrics = append(n.Metrics, Metric{Name: m.Name, Value: m.Value})
	}
	// Stage: filter.
	for _, f := range p.cfg.Filters {
		if f.matches(n) {
			return Outcome{Disposition: Filtered, Reason: ReasonFilterPrefix + f.Name, Envelope: env}
		}
	}
	// Stage: enrich.
	if e := p.cfg.Enrichment; e != nil {
		key := n.SourceID
		if e.Field == FieldEntity {
			key = n.Entity
		}
		if row, ok := e.Table[key]; ok {
			n.Attributes = maps.Clone(row)
		}
	}
	// Stage: redact (on a generic copy of the normalized payload).
	raw, err := json.Marshal(payload)
	if err != nil {
		return Outcome{Disposition: TerminalError, Reason: "encode_failed", Detail: err.Error(), Envelope: env}
	}
	if len(p.redact) > 0 {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			return Outcome{Disposition: TerminalError, Reason: "encode_failed", Detail: err.Error(), Envelope: env}
		}
		for _, f := range p.redact {
			delete(obj, f)
		}
		if raw, err = json.Marshal(obj); err != nil { // map keys are sorted: deterministic
			return Outcome{Disposition: TerminalError, Reason: "encode_failed", Detail: err.Error(), Envelope: env}
		}
	}
	n.Payload = raw
	// Stage: route.
	topic := p.normTopic
	if t, ok := p.cfg.Routes[n.EventType]; ok {
		topic = t
	}
	return Outcome{Disposition: Accepted, Envelope: env, Output: n, Topic: topic}
}

func codeOr(err error, def event.Code) event.Code {
	if c := event.CodeOf(err); c != "" {
		return c
	}
	return def
}

func (f FilterRule) matches(n *Normalized) bool {
	var s string
	switch f.Field {
	case FieldEventType:
		s = n.EventType
	case FieldSourceID:
		s = n.SourceID
	case FieldEntity:
		s = n.Entity
	default:
		name := f.Field[len(MetricPrefix):]
		for _, m := range n.Metrics {
			if m.Name == name {
				return compare(f.Op, m.Value, *f.Number)
			}
		}
		return false // absent metric never matches
	}
	switch f.Op {
	case OpEq:
		return s == f.Value
	case OpNeq:
		return s != f.Value
	case OpIn, OpNotIn:
		in := false
		for _, v := range f.Values {
			if v == s {
				in = true
				break
			}
		}
		return in == (f.Op == OpIn)
	}
	return false
}

func compare(op string, a, b float64) bool {
	switch op {
	case OpEq:
		return a == b
	case OpNeq:
		return a != b
	case OpGt:
		return a > b
	case OpGte:
		return a >= b
	case OpLt:
		return a < b
	case OpLte:
		return a <= b
	}
	return false
}

// String renders an outcome compactly for logs.
func (o Outcome) String() string {
	if o.Reason == "" {
		return string(o.Disposition)
	}
	return fmt.Sprintf("%s(%s)", o.Disposition, o.Reason)
}
