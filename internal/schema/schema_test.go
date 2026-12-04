package schema

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
)

var received = time.Date(2026, 1, 15, 10, 2, 0, 0, time.UTC)

func loadExamples(t *testing.T) map[string]*event.Submission {
	t.Helper()
	files, err := filepath.Glob("testdata/examples/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	out := map[string]*event.Submission{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var s event.Submission
		if err := event.DecodeStrict(b, &s); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		out[filepath.Base(f)] = &s
	}
	return out
}

func TestBuiltinRegistry(t *testing.T) {
	r := Builtin()
	if n := len(r.List()); n != 4 {
		t.Fatalf("schemas=%d", n)
	}
	if _, err := NewRegistry(r.List()[0], r.List()[0]); err == nil {
		t.Fatal("duplicate accepted")
	}
	if _, err := r.Lookup("device.temperature", 2); event.CodeOf(err) != event.CodeUnknownSchemaVersion {
		t.Fatalf("unknown version: %v", err)
	}
	if _, err := r.Lookup("nope", 1); event.CodeOf(err) != event.CodeUnknownEventType {
		t.Fatalf("unknown type: %v", err)
	}
}

func TestExamplesAdmit(t *testing.T) {
	r := Builtin()
	for name, sub := range loadExamples(t) {
		t.Run(name, func(t *testing.T) {
			a, err := r.Admit(sub, "tenant-a", "", received, event.DefaultTimePolicy)
			if err != nil {
				t.Fatal(err)
			}
			if a.Envelope.EventTime.Location() != time.UTC {
				t.Fatal("event_time not normalized to UTC")
			}
			if _, err := r.ValidateEnvelope(a.Envelope); err != nil {
				t.Fatalf("admitted envelope fails validation: %v", err)
			}
			// Wire round trip preserves the semantic hash.
			b, _ := event.EncodeEnvelope(a.Envelope)
			e2, err := event.DecodeEnvelope(b)
			if err != nil {
				t.Fatal(err)
			}
			if event.SemanticHash(e2) != a.SemanticHash {
				t.Fatal("hash changed across wire round trip")
			}
		})
	}
}

func TestAdmitDefaultsAndTenant(t *testing.T) {
	r := Builtin()
	sub := loadExamples(t)["inventory.level.v1.json"]
	a, err := r.Admit(sub, "tenant-a", "", received, event.DefaultTimePolicy)
	if err != nil {
		t.Fatal(err)
	}
	if a.Envelope.PartitionKey != "tenant-a/wms-sync" {
		t.Fatalf("default partition key %q", a.Envelope.PartitionKey)
	}
	if !a.Envelope.EventTime.Equal(time.Date(2026, 1, 15, 9, 1, 0, 0, time.UTC)) {
		t.Fatalf("offset conversion wrong: %v", a.Envelope.EventTime)
	}
	sub2 := *sub
	sub2.TenantID = "tenant-b"
	if _, err := r.Admit(&sub2, "tenant-a", "", received, event.DefaultTimePolicy); event.CodeOf(err) != event.CodeTenantMismatch {
		t.Fatalf("tenant spoofing not rejected: %v", err)
	}
	sub2.TenantID = "tenant-a" // explicit matching tenant is fine
	if _, err := r.Admit(&sub2, "tenant-a", "", received, event.DefaultTimePolicy); err != nil {
		t.Fatal(err)
	}
	// Same submission, two tenants: same event_id is a different identity and hash.
	b, err := r.Admit(sub, "tenant-b", "", received, event.DefaultTimePolicy)
	if err != nil {
		t.Fatal(err)
	}
	if a.Envelope.Key() == b.Envelope.Key() || a.SemanticHash == b.SemanticHash {
		t.Fatal("tenants share identity")
	}
}

func TestCanonicalization(t *testing.T) {
	r := Builtin()
	in := []string{
		`{"unit":"C","value":20.50,"device_id":"d1"}`,
		"{ \"device_id\" : \"d1\",\n \"value\": 2.05e1, \"unit\": \"C\" }",
	}
	var first string
	for _, s := range in {
		_, c, err := r.Canonicalize("device.temperature", 1, []byte(s))
		if err != nil {
			t.Fatal(err)
		}
		if first == "" {
			first = string(c)
		} else if string(c) != first {
			t.Fatalf("canonical forms differ: %s vs %s", c, first)
		}
	}
	if first != `{"device_id":"d1","value":20.5,"unit":"C"}` {
		t.Fatalf("canonical = %s", first)
	}
}

func TestPayloadValidation(t *testing.T) {
	r := Builtin()
	cases := []struct {
		typ, payload string
		code         event.Code
	}{
		{"device.temperature", `{"device_id":"d1","value":20,"unit":"C"}`, ""},
		{"device.temperature", `{"device_id":"d1","value":200,"unit":"C"}`, event.CodeInvalidPayload},
		{"device.temperature", `{"device_id":"d1","value":0,"unit":"K"}`, event.CodeInvalidPayload},
		{"device.temperature", `{"device_id":"d1","value":20,"unit":"X"}`, event.CodeInvalidPayload},
		{"device.temperature", `{"device_id":"","value":20,"unit":"C"}`, event.CodeInvalidPayload},
		{"device.temperature", `{"device_id":"d1","value":20,"unit":"C","extra":1}`, event.CodeInvalidPayload},
		{"device.temperature", `{"device_id":"d1","value":20,"unit":"C","battery_pct":101}`, event.CodeInvalidPayload},
		{"device.temperature", `{"device_id":"d1","value":"20","unit":"C"}`, event.CodeInvalidPayload},
		{"http.request", `{"service":"s","route":"/a","method":"GET","status":200,"latency_ms":1,"bytes":0}`, ""},
		{"http.request", `{"service":"s","route":"a","method":"GET","status":200,"latency_ms":1,"bytes":0}`, event.CodeInvalidPayload},
		{"http.request", `{"service":"s","route":"/a b","method":"GET","status":200,"latency_ms":1,"bytes":0}`, event.CodeInvalidPayload},
		{"http.request", `{"service":"s","route":"/a","method":"BREW","status":200,"latency_ms":1,"bytes":0}`, event.CodeInvalidPayload},
		{"http.request", `{"service":"s","route":"/a","method":"GET","status":600,"latency_ms":1,"bytes":0}`, event.CodeInvalidPayload},
		{"http.request", `{"service":"s","route":"/a","method":"GET","status":200,"latency_ms":-1,"bytes":0}`, event.CodeInvalidPayload},
		{"inventory.level", `{"sku":"a","warehouse":"w","quantity":-1}`, event.CodeInvalidPayload},
		{"inventory.level", `{"sku":"a","warehouse":"w","quantity":1.5}`, event.CodeInvalidPayload},
		{"inventory.level", `{"sku":"a","warehouse":"w","quantity":99999999999999999999}`, event.CodeInvalidPayload},
		{"infra.health", `{"host":"h","cpu_pct":50,"mem_pct":50,"healthy":true}`, ""},
		{"infra.health", `{"host":"h","cpu_pct":150,"mem_pct":50,"healthy":true}`, event.CodeInvalidPayload},
		{"infra.health", `[]`, event.CodeInvalidPayload},
		{"infra.health", `null`, event.CodeInvalidPayload},
	}
	for _, tc := range cases {
		_, err := r.Decode(tc.typ, 1, []byte(tc.payload))
		if got := event.CodeOf(err); got != tc.code {
			t.Errorf("%s %s: code=%q want %q (%v)", tc.typ, tc.payload, got, tc.code, err)
		}
	}
	if _, err := r.Decode("infra.health", 1, []byte(`{"host":"`+strings.Repeat("a", event.MaxPayloadBytes)+`"}`)); event.CodeOf(err) != event.CodePayloadTooLarge {
		t.Error("oversize payload accepted")
	}
}

// Additive optional fields: a v1 payload produced before battery_pct existed
// still decodes, and canonical form omits the absent field.
func TestAdditiveOptionalFieldCompatibility(t *testing.T) {
	r := Builtin()
	p, c, err := r.Canonicalize("device.temperature", 1, []byte(`{"device_id":"d1","value":1,"unit":"C"}`))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(c), "battery") {
		t.Fatalf("absent optional field encoded: %s", c)
	}
	if len(p.Metrics()) != 1 {
		t.Fatal("unexpected metrics for absent optional field")
	}
}

func TestMetrics(t *testing.T) {
	p := TemperatureV1{DeviceID: "d", Value: 212, Unit: "F"}
	if got := p.Metrics()[0].Value; got != 100 {
		t.Fatalf("F->C = %v", got)
	}
	k := TemperatureV1{DeviceID: "d", Value: 273.15, Unit: "K"}
	if got := k.Celsius(); got != 0 {
		t.Fatalf("K->C = %v", got)
	}
}

// Every metric a payload produces is declared in its schema's allowlist,
// including conditional ones (battery_pct only when present).
func TestMetricAllowlistCoversPayloads(t *testing.T) {
	r := Builtin()
	bat := 50.0
	payloads := map[string]Payload{
		"device.temperature": TemperatureV1{DeviceID: "d", Value: 20, Unit: "C", BatteryPct: &bat},
		"http.request":       HTTPRequestV1{Service: "s", Route: "/", Method: "GET", Status: 503, LatencyMS: 3},
		"inventory.level":    InventoryLevelV1{SKU: "a", Warehouse: "w", Quantity: 1},
		"infra.health":       InfraHealthV1{Host: "h", CPUPct: 1, MemPct: 2},
	}
	if len(payloads) != len(r.List()) {
		t.Fatalf("test covers %d of %d schemas", len(payloads), len(r.List()))
	}
	for _, s := range r.List() {
		p := payloads[s.Ref.Type]
		if p == nil {
			t.Fatalf("no payload for %s", s.Ref)
		}
		got := map[string]bool{}
		for _, m := range p.Metrics() {
			got[m.Name] = true
			if !slices.Contains(s.Metrics, m.Name) {
				t.Fatalf("%s produces undeclared metric %q", s.Ref, m.Name)
			}
		}
		if len(got) != len(s.Metrics) {
			t.Fatalf("%s declares %v, a full payload produces %v", s.Ref, s.Metrics, got)
		}
	}
	if n := len(r.MetricNames()); n != 8 {
		t.Fatalf("metric names %v", r.MetricNames())
	}
}

func FuzzCanonicalize(f *testing.F) {
	f.Add("device.temperature", []byte(`{"device_id":"d1","value":20,"unit":"C"}`))
	f.Add("http.request", []byte(`{"service":"s","route":"/a","method":"GET","status":200,"latency_ms":1,"bytes":0}`))
	f.Add("inventory.level", []byte(`{"sku":"a","warehouse":"w","quantity":3}`))
	f.Add("infra.health", []byte(`{"host":"h","cpu_pct":1e1,"mem_pct":0,"healthy":true}`))
	r := Builtin()
	f.Fuzz(func(t *testing.T, typ string, payload []byte) {
		_, c, err := r.Canonicalize(typ, 1, payload)
		if err != nil {
			if event.CodeOf(err) == "" {
				t.Fatalf("untyped error %v", err)
			}
			return
		}
		// Canonicalization is idempotent.
		_, c2, err := r.Canonicalize(typ, 1, c)
		if err != nil {
			t.Fatalf("canonical form rejected: %v", err)
		}
		if string(c) != string(c2) {
			t.Fatalf("not idempotent: %s vs %s", c, c2)
		}
		if !json.Valid(c) {
			t.Fatal("invalid JSON produced")
		}
	})
}
