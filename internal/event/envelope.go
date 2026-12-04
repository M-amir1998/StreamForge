// Package event defines StreamForge's canonical, immutable, versioned event
// envelope, its validation rules, canonical hashing and deterministic derived IDs.
//
// Identity: an event is identified by (tenant_id, event_id). event_id is chosen
// by the producer and must be persisted by the producer before the first send
// attempt so that retries reuse it. The semantic hash covers the fields that
// define what the event *means*; transport metadata (received_at, correlation
// and trace context) is excluded so that retries of the same logical event hash
// identically. Reusing an identity with a different semantic hash is a conflict.
package event

import (
	"encoding/json"
	"time"
)

// Limits are the contract-level bounds enforced on every envelope.
const (
	MaxEventIDLen      = 128
	MaxTenantIDLen     = 64
	MaxSourceIDLen     = 128
	MaxEventTypeLen    = 64
	MaxPartitionKeyLen = 256
	MaxCorrelationLen  = 128
	MaxTraceParentLen  = 55 // W3C traceparent version 00 is exactly 55 bytes
	MaxPayloadBytes    = 64 << 10
	MaxSchemaVersion   = 1000
)

// MinEventTime is the earliest accepted event_time. Earlier timestamps are
// almost always unit or epoch errors.
var MinEventTime = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// Submission is what a client sends. It deliberately has no tenant_id or
// received_at: tenant identity is derived from the authenticated principal and
// received_at is assigned by trusted ingress. A client-supplied tenant_id, if
// present, must equal the authenticated tenant (checked by ingress).
type Submission struct {
	EventID        string          `json:"event_id"`
	TenantID       string          `json:"tenant_id,omitempty"`
	SourceID       string          `json:"source_id"`
	EventType      string          `json:"event_type"`
	SchemaVersion  int             `json:"schema_version"`
	EventTime      time.Time       `json:"event_time"`
	PartitionKey   string          `json:"partition_key,omitempty"`
	Payload        json.RawMessage `json:"payload"`
	CorrelationID  string          `json:"correlation_id,omitempty"`
	SourceSequence *uint64         `json:"source_sequence,omitempty"`
}

// Envelope is the canonical event as stored on the raw topic. Values are
// treated as immutable after construction: stages produce new envelopes rather
// than mutating received ones. Payload is canonical JSON for (EventType, SchemaVersion).
type Envelope struct {
	EventID        string          `json:"event_id"`
	TenantID       string          `json:"tenant_id"`
	SourceID       string          `json:"source_id"`
	EventType      string          `json:"event_type"`
	SchemaVersion  int             `json:"schema_version"`
	EventTime      time.Time       `json:"event_time"`
	ReceivedAt     time.Time       `json:"received_at"`
	PartitionKey   string          `json:"partition_key"`
	Payload        json.RawMessage `json:"payload"`
	CorrelationID  string          `json:"correlation_id,omitempty"`
	TraceParent    string          `json:"traceparent,omitempty"`
	SourceSequence *uint64         `json:"source_sequence,omitempty"`
}

// Key identifies an event within the whole system.
type Key struct {
	TenantID string `json:"tenant_id"`
	EventID  string `json:"event_id"`
}

// Key returns the (tenant, event_id) identity.
func (e *Envelope) Key() Key { return Key{TenantID: e.TenantID, EventID: e.EventID} }

// DefaultPartitionKey is used when the producer does not supply one: ordering
// is then guaranteed per (tenant, source).
func DefaultPartitionKey(tenantID, sourceID string) string { return tenantID + "/" + sourceID }
