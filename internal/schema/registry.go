// Package schema holds the local, immutable, versioned registry of event
// payload schemas. Each (event_type, schema_version) maps to a typed Go payload
// that is decoded strictly, validated and re-encoded canonically.
//
// Evolution rules:
//   - Additive optional fields may be added to an existing version (old
//     producers stay valid; the field is a pointer/omitempty).
//   - Any breaking change (removed/renamed field, changed type, tightened
//     range) requires a new schema_version registered alongside the old one.
//   - Versions are never removed while events of that version may be replayed.
package schema

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/M-amir1998/StreamForge/internal/event"
)

// Ref identifies a schema.
type Ref struct {
	Type    string `json:"event_type"`
	Version int    `json:"schema_version"`
}

func (r Ref) String() string { return fmt.Sprintf("%s/v%d", r.Type, r.Version) }

// Schema describes one registered (type, version).
type Schema struct {
	Ref         Ref
	Description string
	// Metrics names every metric the type can produce, including
	// conditional ones (a payload may produce a subset). It is the query
	// API's metric allowlist.
	Metrics []string
	decode  func([]byte) (Payload, error)
}

// Registry is immutable after construction and safe for concurrent use.
type Registry struct {
	schemas map[Ref]Schema
	types   map[string]bool
}

func decoder[T Payload]() func([]byte) (Payload, error) {
	return func(b []byte) (Payload, error) {
		var p T
		if err := event.DecodeStrict(b, &p); err != nil {
			ve := err.(*event.ValidationError)
			ve.Code = event.CodeInvalidPayload
			ve.Field = "payload"
			return nil, ve
		}
		return p, nil
	}
}

// NewRegistry builds a registry from schemas; duplicate refs are an error.
func NewRegistry(schemas ...Schema) (*Registry, error) {
	r := &Registry{schemas: make(map[Ref]Schema, len(schemas)), types: map[string]bool{}}
	for _, s := range schemas {
		if err := event.CheckEventType(s.Ref.Type); err != nil {
			return nil, fmt.Errorf("schema %s: %w", s.Ref, err)
		}
		if s.Ref.Version < 1 {
			return nil, fmt.Errorf("schema %s: version must be >= 1", s.Ref)
		}
		if _, dup := r.schemas[s.Ref]; dup {
			return nil, fmt.Errorf("schema %s registered twice", s.Ref)
		}
		r.schemas[s.Ref] = s
		r.types[s.Ref.Type] = true
	}
	return r, nil
}

// Builtin returns the registry of StreamForge's synthetic event types.
func Builtin() *Registry {
	r, err := NewRegistry(
		Schema{Ref: Ref{"device.temperature", 1}, Description: "device temperature telemetry (C/F/K)",
			Metrics: []string{"temperature_c", "battery_pct"}, decode: decoder[TemperatureV1]()},
		Schema{Ref: Ref{"http.request", 1}, Description: "HTTP request latency and status",
			Metrics: []string{"latency_ms", "server_error"}, decode: decoder[HTTPRequestV1]()},
		Schema{Ref: Ref{"inventory.level", 1}, Description: "non-transactional inventory level telemetry",
			Metrics: []string{"quantity"}, decode: decoder[InventoryLevelV1]()},
		Schema{Ref: Ref{"infra.health", 1}, Description: "infrastructure host health sample",
			Metrics: []string{"cpu_pct", "mem_pct", "unhealthy"}, decode: decoder[InfraHealthV1]()},
	)
	if err != nil {
		panic(err) // static configuration; covered by tests
	}
	return r
}

// MetricNames returns every metric name of every registered schema,
// sorted and unique.
func (r *Registry) MetricNames() []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range r.schemas {
		for _, m := range s.Metrics {
			if !seen[m] {
				seen[m] = true
				out = append(out, m)
			}
		}
	}
	sort.Strings(out)
	return out
}

// List returns registered schemas sorted by type then version.
func (r *Registry) List() []Schema {
	out := make([]Schema, 0, len(r.schemas))
	for _, s := range r.schemas {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Ref.Type != out[j].Ref.Type {
			return out[i].Ref.Type < out[j].Ref.Type
		}
		return out[i].Ref.Version < out[j].Ref.Version
	})
	return out
}

// Lookup resolves a schema, distinguishing unknown types from unknown versions.
func (r *Registry) Lookup(eventType string, version int) (Schema, error) {
	s, ok := r.schemas[Ref{eventType, version}]
	if ok {
		return s, nil
	}
	if r.types[eventType] {
		return Schema{}, event.Invalid(event.CodeUnknownSchemaVersion, "schema_version", "%s has no version %d", eventType, version)
	}
	return Schema{}, event.Invalid(event.CodeUnknownEventType, "event_type", "unknown event type %q", eventType)
}

// Decode strictly decodes and validates a payload for (type, version).
func (r *Registry) Decode(eventType string, version int, payload []byte) (Payload, error) {
	s, err := r.Lookup(eventType, version)
	if err != nil {
		return nil, err
	}
	if len(payload) > event.MaxPayloadBytes {
		return nil, event.Invalid(event.CodePayloadTooLarge, "payload", "%d bytes exceeds limit %d", len(payload), event.MaxPayloadBytes)
	}
	p, err := s.decode(payload)
	if err != nil {
		return nil, err
	}
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return p, nil
}

// Canonicalize decodes, validates and re-encodes a payload. The canonical form
// is the Go struct encoding: fixed field order, no insignificant whitespace,
// optional fields omitted when absent, numbers in Go's shortest round-trip form.
func (r *Registry) Canonicalize(eventType string, version int, payload []byte) (Payload, []byte, error) {
	p, err := r.Decode(eventType, version, payload)
	if err != nil {
		return nil, nil, err
	}
	b, err := json.Marshal(p)
	if err != nil {
		return nil, nil, fmt.Errorf("schema: canonical encode: %w", err)
	}
	return p, b, nil
}

// ValidateEnvelope runs structural validation then payload validation and
// verifies the stored payload is already canonical.
func (r *Registry) ValidateEnvelope(e *event.Envelope) (Payload, error) {
	if err := event.ValidateStructure(e); err != nil {
		return nil, err
	}
	p, canon, err := r.Canonicalize(e.EventType, e.SchemaVersion, e.Payload)
	if err != nil {
		return nil, err
	}
	if string(canon) != string(e.Payload) {
		return nil, event.Invalid(event.CodeInvalidPayload, "payload", "payload is not in canonical form")
	}
	return p, nil
}
