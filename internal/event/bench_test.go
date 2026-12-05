package event

import (
	"encoding/json"
	"testing"
	"time"
)

func benchEnvelope() *Envelope {
	t0 := time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC)
	return &Envelope{EventID: "20261205T101500Z-3fa2c1.e-00001234", TenantID: "tenant-a", SourceID: "src-3", EventType: "http.request",
		SchemaVersion: 1, EventTime: t0, ReceivedAt: t0.Add(time.Second), PartitionKey: "tenant-a/src-3",
		Payload: json.RawMessage(`{"bytes":512,"latency_ms":12.5,"method":"GET","route":"/api/r3","service":"svc","status":200}`)}
}

func BenchmarkEncodeEnvelope(b *testing.B) {
	e := benchEnvelope()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := EncodeEnvelope(e); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeEnvelope(b *testing.B) {
	data, err := EncodeEnvelope(benchEnvelope())
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		if _, err := DecodeEnvelope(data); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSemanticHash(b *testing.B) {
	e := benchEnvelope()
	b.ReportAllocs()
	for b.Loop() {
		_ = SemanticHash(e)
	}
}
