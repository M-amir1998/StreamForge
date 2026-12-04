// Package wire maps between the internal event model and the protobuf API
// types. The mapping is explicit and field-by-field; round-trip compatibility
// is covered by tests.
package wire

import (
	"math"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	sfv1 "github.com/M-amir1998/StreamForge/api/proto/streamforge/v1"
	"github.com/M-amir1998/StreamForge/internal/event"
)

func ts(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func fromTS(field string, p *timestamppb.Timestamp) (time.Time, error) {
	if p == nil {
		return time.Time{}, nil
	}
	if err := p.CheckValid(); err != nil {
		return time.Time{}, event.Invalid(event.CodeInvalidField, field, "invalid timestamp")
	}
	return p.AsTime().UTC(), nil
}

func version(v uint32) (int, error) {
	if v > math.MaxInt32 {
		return 0, event.Invalid(event.CodeInvalidField, "schema_version", "out of range")
	}
	return int(v), nil
}

// EnvelopeToProto converts an envelope to its protobuf form.
func EnvelopeToProto(e *event.Envelope) *sfv1.EventEnvelope {
	return &sfv1.EventEnvelope{
		EventId:        e.EventID,
		TenantId:       e.TenantID,
		SourceId:       e.SourceID,
		EventType:      e.EventType,
		SchemaVersion:  uint32(e.SchemaVersion), //nolint:gosec // validated to [1,1000]
		EventTime:      ts(e.EventTime),
		ReceivedAt:     ts(e.ReceivedAt),
		PartitionKey:   e.PartitionKey,
		PayloadJson:    append([]byte(nil), e.Payload...),
		CorrelationId:  e.CorrelationID,
		Traceparent:    e.TraceParent,
		SourceSequence: e.SourceSequence,
	}
}

// EnvelopeFromProto converts a protobuf envelope. It does not validate semantics.
func EnvelopeFromProto(p *sfv1.EventEnvelope) (*event.Envelope, error) {
	et, err := fromTS("event_time", p.GetEventTime())
	if err != nil {
		return nil, err
	}
	rt, err := fromTS("received_at", p.GetReceivedAt())
	if err != nil {
		return nil, err
	}
	v, err := version(p.GetSchemaVersion())
	if err != nil {
		return nil, err
	}
	e := &event.Envelope{
		EventID:       p.GetEventId(),
		TenantID:      p.GetTenantId(),
		SourceID:      p.GetSourceId(),
		EventType:     p.GetEventType(),
		SchemaVersion: v,
		EventTime:     et,
		ReceivedAt:    rt,
		PartitionKey:  p.GetPartitionKey(),
		Payload:       append([]byte(nil), p.GetPayloadJson()...),
		CorrelationID: p.GetCorrelationId(),
		TraceParent:   p.GetTraceparent(),
	}
	if p.SourceSequence != nil {
		s := p.GetSourceSequence()
		e.SourceSequence = &s
	}
	return e, nil
}

// SubmissionToProto converts a client submission to protobuf.
func SubmissionToProto(s *event.Submission) *sfv1.EventSubmission {
	return &sfv1.EventSubmission{
		EventId:        s.EventID,
		TenantId:       s.TenantID,
		SourceId:       s.SourceID,
		EventType:      s.EventType,
		SchemaVersion:  uint32(max(s.SchemaVersion, 0)), //nolint:gosec // clamped non-negative
		EventTime:      ts(s.EventTime),
		PartitionKey:   s.PartitionKey,
		PayloadJson:    append([]byte(nil), s.Payload...),
		CorrelationId:  s.CorrelationID,
		SourceSequence: s.SourceSequence,
	}
}

// SubmissionFromProto converts a protobuf submission.
func SubmissionFromProto(p *sfv1.EventSubmission) (*event.Submission, error) {
	et, err := fromTS("event_time", p.GetEventTime())
	if err != nil {
		return nil, err
	}
	v, err := version(p.GetSchemaVersion())
	if err != nil {
		return nil, err
	}
	s := &event.Submission{
		EventID:       p.GetEventId(),
		TenantID:      p.GetTenantId(),
		SourceID:      p.GetSourceId(),
		EventType:     p.GetEventType(),
		SchemaVersion: v,
		EventTime:     et,
		PartitionKey:  p.GetPartitionKey(),
		Payload:       append([]byte(nil), p.GetPayloadJson()...),
		CorrelationID: p.GetCorrelationId(),
	}
	if p.SourceSequence != nil {
		q := p.GetSourceSequence()
		s.SourceSequence = &q
	}
	return s, nil
}
