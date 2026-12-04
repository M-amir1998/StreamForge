package event

import (
	"time"
	"unicode/utf8"
)

// identifier character classes. Identifiers are opaque ASCII tokens so they can
// be used safely in Kafka keys, SQL parameters, file names and logs.
func isIDChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
		c == '-' || c == '_' || c == '.' || c == ':'
}

func isTenantChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-'
}

func isTypeChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '.' || c == '_'
}

// CheckIdentifier validates an opaque identifier (event_id, source_id, correlation_id).
func CheckIdentifier(field, v string, maxLen int) error {
	if v == "" {
		return Invalid(CodeInvalidField, field, "required")
	}
	if len(v) > maxLen {
		return Invalid(CodeInvalidField, field, "longer than %d bytes", maxLen)
	}
	for i := 0; i < len(v); i++ {
		if !isIDChar(v[i]) {
			return Invalid(CodeInvalidField, field, "invalid character at byte %d (allowed: A-Z a-z 0-9 - _ . :)", i)
		}
	}
	return nil
}

// CheckTenantID validates a tenant identifier: lowercase DNS-label-like token.
func CheckTenantID(v string) error {
	if v == "" {
		return Invalid(CodeInvalidField, "tenant_id", "required")
	}
	if len(v) > MaxTenantIDLen {
		return Invalid(CodeInvalidField, "tenant_id", "longer than %d bytes", MaxTenantIDLen)
	}
	for i := 0; i < len(v); i++ {
		if !isTenantChar(v[i]) {
			return Invalid(CodeInvalidField, "tenant_id", "invalid character at byte %d (allowed: a-z 0-9 -)", i)
		}
	}
	if v[0] == '-' || v[len(v)-1] == '-' {
		return Invalid(CodeInvalidField, "tenant_id", "must not start or end with '-'")
	}
	return nil
}

// CheckEventType validates the syntax of an event type name such as "device.temperature".
func CheckEventType(v string) error {
	if v == "" {
		return Invalid(CodeInvalidField, "event_type", "required")
	}
	if len(v) > MaxEventTypeLen {
		return Invalid(CodeInvalidField, "event_type", "longer than %d bytes", MaxEventTypeLen)
	}
	for i := 0; i < len(v); i++ {
		if !isTypeChar(v[i]) {
			return Invalid(CodeInvalidField, "event_type", "invalid character at byte %d", i)
		}
	}
	return nil
}

// TimePolicy bounds event_time relative to the trusted ingress clock.
type TimePolicy struct {
	MaxFutureSkew time.Duration // event_time may be at most this far after received_at
	MaxPastAge    time.Duration // event_time may be at most this far before received_at; 0 = only MinEventTime
}

// DefaultTimePolicy accepts events up to 5 minutes in the future (clock skew)
// and up to 30 days in the past.
var DefaultTimePolicy = TimePolicy{MaxFutureSkew: 5 * time.Minute, MaxPastAge: 30 * 24 * time.Hour}

// ValidateStructure checks every envelope field except payload semantics,
// which belong to the schema registry. It is pure and allocation-light.
func ValidateStructure(e *Envelope) error {
	if err := CheckIdentifier("event_id", e.EventID, MaxEventIDLen); err != nil {
		return err
	}
	if err := CheckTenantID(e.TenantID); err != nil {
		return err
	}
	if err := CheckIdentifier("source_id", e.SourceID, MaxSourceIDLen); err != nil {
		return err
	}
	if err := CheckEventType(e.EventType); err != nil {
		return err
	}
	if e.SchemaVersion < 1 || e.SchemaVersion > MaxSchemaVersion {
		return Invalid(CodeInvalidField, "schema_version", "must be in [1,%d]", MaxSchemaVersion)
	}
	if e.PartitionKey == "" || len(e.PartitionKey) > MaxPartitionKeyLen || !utf8.ValidString(e.PartitionKey) {
		return Invalid(CodeInvalidField, "partition_key", "must be 1..%d bytes of valid UTF-8", MaxPartitionKeyLen)
	}
	if e.CorrelationID != "" {
		if err := CheckIdentifier("correlation_id", e.CorrelationID, MaxCorrelationLen); err != nil {
			return err
		}
	}
	if len(e.TraceParent) > MaxTraceParentLen {
		return Invalid(CodeInvalidField, "traceparent", "longer than %d bytes", MaxTraceParentLen)
	}
	if len(e.Payload) == 0 {
		return Invalid(CodeInvalidPayload, "payload", "required")
	}
	if len(e.Payload) > MaxPayloadBytes {
		return Invalid(CodePayloadTooLarge, "payload", "%d bytes exceeds limit %d", len(e.Payload), MaxPayloadBytes)
	}
	if e.ReceivedAt.IsZero() {
		return Invalid(CodeInvalidField, "received_at", "required (assigned by ingress)")
	}
	if e.EventTime.Location() != time.UTC || e.ReceivedAt.Location() != time.UTC {
		return Invalid(CodeInvalidField, "event_time", "timestamps must be normalized to UTC")
	}
	if e.EventTime.Before(MinEventTime) {
		return Invalid(CodeTimestampOutOfRange, "event_time", "before %s", MinEventTime.Format(time.RFC3339))
	}
	return nil
}

// ValidateTimes applies the time policy using the trusted received_at.
// Future timestamps beyond the skew budget are rejected so that a single bad
// event cannot advance a watermark and prematurely close windows.
func ValidateTimes(e *Envelope, p TimePolicy) error {
	if p.MaxFutureSkew >= 0 && e.EventTime.After(e.ReceivedAt.Add(p.MaxFutureSkew)) {
		return Invalid(CodeFutureTimestamp, "event_time", "more than %s after received_at", p.MaxFutureSkew)
	}
	if p.MaxPastAge > 0 && e.EventTime.Before(e.ReceivedAt.Add(-p.MaxPastAge)) {
		return Invalid(CodeTimestampOutOfRange, "event_time", "more than %s before received_at", p.MaxPastAge)
	}
	return nil
}
