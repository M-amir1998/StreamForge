package schema

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
)

// Admission: strict payload decoding, validation, canonical JSON and hashing.
func BenchmarkAdmit(b *testing.B) {
	reg := Builtin()
	t0 := time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC)
	for _, c := range []struct{ typ, payload string }{
		{"http.request", `{"service":"svc","route":"/api/r3","method":"GET","status":200,"latency_ms":12.5,"bytes":512}`},
		{"device.temperature", `{"device_id":"dev-1","value":21.5,"unit":"C"}`},
	} {
		sub := &event.Submission{EventID: "e-1", SourceID: "src-3", EventType: c.typ, SchemaVersion: 1, EventTime: t0, Payload: json.RawMessage(c.payload)}
		b.Run(c.typ, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := reg.Admit(sub, "tenant-a", "", t0, event.DefaultTimePolicy); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
