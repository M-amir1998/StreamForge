package schema

import (
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
)

// Admitted is the result of admitting a submission: a canonical, validated
// envelope plus its decoded payload and semantic hash.
type Admitted struct {
	Envelope     *event.Envelope
	Payload      Payload
	SemanticHash string
}

// Admit turns an untrusted client submission into a canonical envelope.
//
// tenantID must come from the authenticated principal. If the submission
// carries a tenant_id it must match; it is never trusted on its own.
// receivedAt is the trusted ingress clock reading.
func (r *Registry) Admit(sub *event.Submission, tenantID, traceParent string, receivedAt time.Time, policy event.TimePolicy) (*Admitted, error) {
	if sub.TenantID != "" && sub.TenantID != tenantID {
		return nil, event.Invalid(event.CodeTenantMismatch, "tenant_id", "does not match authenticated tenant")
	}
	if len(sub.Payload) > event.MaxPayloadBytes {
		return nil, event.Invalid(event.CodePayloadTooLarge, "payload", "%d bytes exceeds limit %d", len(sub.Payload), event.MaxPayloadBytes)
	}
	if sub.EventTime.IsZero() {
		return nil, event.Invalid(event.CodeInvalidField, "event_time", "required")
	}
	pk := sub.PartitionKey
	if pk == "" {
		pk = event.DefaultPartitionKey(tenantID, sub.SourceID)
	}
	env := &event.Envelope{
		EventID:        sub.EventID,
		TenantID:       tenantID,
		SourceID:       sub.SourceID,
		EventType:      sub.EventType,
		SchemaVersion:  sub.SchemaVersion,
		EventTime:      sub.EventTime.UTC(),
		ReceivedAt:     receivedAt.UTC(),
		PartitionKey:   pk,
		Payload:        sub.Payload,
		CorrelationID:  sub.CorrelationID,
		TraceParent:    traceParent,
		SourceSequence: sub.SourceSequence,
	}
	if len(env.Payload) == 0 {
		return nil, event.Invalid(event.CodeInvalidPayload, "payload", "required")
	}
	// Structural checks need a canonical payload only for the hash; validate
	// structure first with the raw payload to produce field-level errors early.
	if err := event.ValidateStructure(env); err != nil {
		return nil, err
	}
	if err := event.ValidateTimes(env, policy); err != nil {
		return nil, err
	}
	p, canon, err := r.Canonicalize(env.EventType, env.SchemaVersion, env.Payload)
	if err != nil {
		return nil, err
	}
	env.Payload = canon
	return &Admitted{Envelope: env, Payload: p, SemanticHash: event.SemanticHash(env)}, nil
}
