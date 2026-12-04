package wire

import (
	"encoding/json"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	sfv1 "github.com/M-amir1998/StreamForge/api/proto/streamforge/v1"
	"github.com/M-amir1998/StreamForge/internal/event"
)

func sample() *event.Envelope {
	seq := uint64(42)
	return &event.Envelope{
		EventID: "evt-9", TenantID: "tenant-a", SourceID: "s", EventType: "infra.health", SchemaVersion: 1,
		EventTime:    time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC),
		ReceivedAt:   time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC),
		PartitionKey: "tenant-a/s", Payload: json.RawMessage(`{"host":"h","cpu_pct":1,"mem_pct":2,"healthy":true}`),
		CorrelationID: "c-1", TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", SourceSequence: &seq,
	}
}

func TestEnvelopeProtoRoundTrip(t *testing.T) {
	in := sample()
	b, err := proto.Marshal(EnvelopeToProto(in))
	if err != nil {
		t.Fatal(err)
	}
	var p sfv1.EventEnvelope
	if err := proto.Unmarshal(b, &p); err != nil {
		t.Fatal(err)
	}
	out, err := EnvelopeFromProto(&p)
	if err != nil {
		t.Fatal(err)
	}
	if event.SemanticHash(in) != event.SemanticHash(out) || !in.ReceivedAt.Equal(out.ReceivedAt) ||
		in.CorrelationID != out.CorrelationID || in.TraceParent != out.TraceParent || *out.SourceSequence != 42 {
		t.Fatalf("round trip mismatch: %+v", out)
	}
	// JSON and protobuf forms of the same envelope are interchangeable.
	jb, _ := event.EncodeEnvelope(out)
	j2, err := event.DecodeEnvelope(jb)
	if err != nil || event.SemanticHash(j2) != event.SemanticHash(in) {
		t.Fatalf("json<->proto mismatch: %v", err)
	}
}

func TestOptionalSequenceAbsent(t *testing.T) {
	in := sample()
	in.SourceSequence = nil
	out, err := EnvelopeFromProto(EnvelopeToProto(in))
	if err != nil || out.SourceSequence != nil {
		t.Fatalf("absent optional field not preserved: %v %v", out.SourceSequence, err)
	}
}

func TestSubmissionRoundTrip(t *testing.T) {
	s := &event.Submission{EventID: "e", SourceID: "s", EventType: "infra.health", SchemaVersion: 1,
		EventTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Payload: json.RawMessage(`{}`)}
	out, err := SubmissionFromProto(SubmissionToProto(s))
	if err != nil || out.EventID != "e" || !out.EventTime.Equal(s.EventTime) || out.SchemaVersion != 1 {
		t.Fatalf("mismatch %+v %v", out, err)
	}
}

func TestInvalidTimestampRejected(t *testing.T) {
	p := EnvelopeToProto(sample())
	p.EventTime.Nanos = -1
	if _, err := EnvelopeFromProto(p); event.CodeOf(err) != event.CodeInvalidField {
		t.Fatalf("invalid timestamp accepted: %v", err)
	}
}
