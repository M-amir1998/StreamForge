package pipeline

import (
	"encoding/json"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

var t0 = time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC)

func raw(t *testing.T, tenant, id, typ string, payload string) []byte {
	t.Helper()
	a, err := schema.Builtin().Admit(&event.Submission{
		EventID: id, SourceID: "src-1", EventType: typ, SchemaVersion: 1, EventTime: t0, Payload: json.RawMessage(payload),
	}, tenant, "", t0.Add(time.Second), event.DefaultTimePolicy)
	if err != nil {
		t.Fatal(err)
	}
	b, err := event.EncodeEnvelope(a.Envelope)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newPipe(t *testing.T, cfg Config) *Pipeline {
	t.Helper()
	p, err := New(cfg, schema.Builtin(), event.DefaultTimePolicy)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

const tempF = `{"device_id":"dev-1","value":71.6,"unit":"F","battery_pct":50}`

func TestAcceptedNormalization(t *testing.T) {
	p := newPipe(t, Config{Version: "v1"})
	lin := Lineage{SourceTopic: topics.Raw, SourcePartition: 2, SourceOffset: 7}
	o := p.Process(raw(t, "tenant-a", "e1", "device.temperature", tempF), lin)
	if o.Disposition != Accepted || o.Topic != topics.Normalized {
		t.Fatalf("outcome %v", o)
	}
	n := o.Output
	if n.Entity != "dev-1" || n.AggregationKey != "device.temperature|dev-1" || string(n.PartitionKey()) != "tenant-a|device.temperature|dev-1" {
		t.Fatalf("keys: %+v", n)
	}
	if len(n.Metrics) != 2 || n.Metrics[0].Name != "temperature_c" || n.Metrics[0].Value != 22 {
		t.Fatalf("metrics %+v", n.Metrics)
	}
	if string(n.Payload) != `{"device_id":"dev-1","value":22,"unit":"C","battery_pct":50}` {
		t.Fatalf("payload %s", n.Payload)
	}
	if n.Lineage != lin {
		t.Fatal("lineage lost")
	}
	// Encode/decode round trip.
	b, _ := n.Encode()
	n2, err := DecodeNormalized(b)
	if err != nil || n2.NormalizedID != n.NormalizedID {
		t.Fatalf("round trip: %v", err)
	}
}

func TestDeterministicIdentity(t *testing.T) {
	p := newPipe(t, Config{Version: "v1"})
	in := raw(t, "tenant-a", "e1", "device.temperature", tempF)
	a := p.Process(in, Lineage{SourceOffset: 1})
	b := p.Process(in, Lineage{SourceOffset: 99, ReplayID: "replay-1"})
	if a.Output.NormalizedID != b.Output.NormalizedID {
		t.Fatal("replay changed the normalized id")
	}
	// Same event_id under another tenant is a different identity.
	c := p.Process(raw(t, "tenant-b", "e1", "device.temperature", tempF), Lineage{})
	if c.Output.NormalizedID == a.Output.NormalizedID {
		t.Fatal("tenants collide")
	}
	// A configuration change is a new transformation version → new derived ids.
	p2 := newPipe(t, Config{Version: "v1", Redact: []string{"battery_pct"}})
	d := p2.Process(in, Lineage{})
	if d.Output.NormalizedID == a.Output.NormalizedID || d.Output.TransformVersion == a.Output.TransformVersion {
		t.Fatal("config change did not change lineage/identity")
	}
	if strings.Contains(string(d.Output.Payload), "battery") {
		t.Fatalf("redaction failed: %s", d.Output.Payload)
	}
}

func TestDispositions(t *testing.T) {
	p := newPipe(t, Config{Version: "v1"})
	// Corrupt record: no trustworthy tenant → terminal, no envelope (quarantine).
	o := p.Process([]byte("{not json"), Lineage{})
	if o.Disposition != TerminalError || o.Envelope != nil || o.Reason != ReasonCorrupt {
		t.Fatalf("corrupt: %v", o)
	}
	// Envelope with bad tenant id: cannot be attributed → terminal.
	env := &event.Envelope{EventID: "e", TenantID: "BAD TENANT", SourceID: "s", EventType: "infra.health", SchemaVersion: 1,
		EventTime: t0, ReceivedAt: t0, PartitionKey: "k", Payload: json.RawMessage(`{}`)}
	b, _ := event.EncodeEnvelope(env)
	if o := p.Process(b, Lineage{}); o.Disposition != TerminalError || o.Envelope != nil && o.Reason != ReasonCorrupt {
		t.Fatalf("bad tenant: %v", o)
	}
	// Valid tenant, unknown schema version → rejected with code, envelope kept.
	env.TenantID, env.SchemaVersion = "tenant-a", 7
	b, _ = event.EncodeEnvelope(env)
	o = p.Process(b, Lineage{})
	if o.Disposition != Rejected || o.Reason != string(event.CodeUnknownSchemaVersion) || o.Envelope == nil {
		t.Fatalf("unknown version: %v", o)
	}
	// Non-canonical payload on the raw topic is rejected (ingress always canonicalizes).
	env.SchemaVersion = 1
	env.Payload = json.RawMessage(`{"cpu_pct":1,"host":"h","mem_pct":1,"healthy":true}`)
	b, _ = event.EncodeEnvelope(env)
	if o := p.Process(b, Lineage{}); o.Disposition != Rejected || o.Reason != string(event.CodeInvalidPayload) {
		t.Fatalf("non-canonical: %v", o)
	}
	// Future timestamp relative to received_at → rejected.
	env.Payload = json.RawMessage(`{"host":"h","cpu_pct":1,"mem_pct":1,"healthy":true}`)
	env.EventTime = t0.Add(time.Hour)
	b, _ = event.EncodeEnvelope(env)
	if o := p.Process(b, Lineage{}); o.Disposition != Rejected || o.Reason != string(event.CodeFutureTimestamp) {
		t.Fatalf("future: %v", o)
	}
}

func TestFiltersEnrichRoute(t *testing.T) {
	ten := 10.0
	cfg := Config{
		Version: "v2",
		Filters: []FilterRule{
			{Name: "drop-healthy-noise", Field: "metric:cpu_pct", Op: OpLt, Number: &ten},
			{Name: "drop-src-9", Field: FieldSourceID, Op: OpIn, Values: []string{"src-9"}},
		},
		Enrichment: &Enrichment{Field: FieldEntity, Table: map[string]map[string]string{"db-1": {"region": "eu-west", "tier": "gold"}}},
		Routes:     map[string]string{"infra.health": "sf.normalized.infra.v1"},
	}
	p := newPipe(t, cfg)
	o := p.Process(raw(t, "tenant-a", "e1", "infra.health", `{"host":"db-1","cpu_pct":5,"mem_pct":1,"healthy":true}`), Lineage{})
	if o.Disposition != Filtered || o.Reason != "filter:drop-healthy-noise" {
		t.Fatalf("filter: %v", o)
	}
	o = p.Process(raw(t, "tenant-a", "e2", "infra.health", `{"host":"db-1","cpu_pct":50,"mem_pct":1,"healthy":true}`), Lineage{})
	if o.Disposition != Accepted || o.Topic != "sf.normalized.infra.v1" || o.Output.Attributes["region"] != "eu-west" {
		t.Fatalf("enrich/route: %v %+v", o, o.Output)
	}
	// Absent metric never matches a metric filter.
	o = p.Process(raw(t, "tenant-a", "e3", "inventory.level", `{"sku":"s","warehouse":"w","quantity":1}`), Lineage{})
	if o.Disposition != Accepted || o.Output.Attributes != nil {
		t.Fatalf("absent metric: %v", o)
	}
	// Caller mutation after construction has no effect (pipeline is immutable).
	cfg.Enrichment.Table["db-1"]["region"] = "mutated"
	o = p.Process(raw(t, "tenant-a", "e2", "infra.health", `{"host":"db-1","cpu_pct":50,"mem_pct":1,"healthy":true}`), Lineage{})
	if o.Output.Attributes["region"] != "eu-west" {
		t.Fatal("pipeline config is not isolated from caller")
	}
}

func TestConfigValidation(t *testing.T) {
	one := 1.0
	bad := []Config{
		{Version: "1"},
		{Version: "v1", Filters: []FilterRule{{Name: "x", Field: "payload.secret", Op: OpEq, Value: "a"}}},
		{Version: "v1", Filters: []FilterRule{{Name: "x", Field: FieldEventType, Op: OpGt, Value: "a"}}},
		{Version: "v1", Filters: []FilterRule{{Name: "x", Field: "metric:cpu_pct", Op: OpEq, Value: "1"}}},
		{Version: "v1", Filters: []FilterRule{{Name: "x", Field: FieldEventType, Op: OpEq, Value: "a"}, {Name: "x", Field: FieldEventType, Op: OpEq, Value: "b"}}},
		{Version: "v1", Filters: []FilterRule{{Name: "x", Field: FieldEventType, Op: "regex", Value: ".*"}}},
		{Version: "v1", Enrichment: &Enrichment{Field: "payload"}},
		{Version: "v1", Redact: []string{"Bad Field"}},
		{Version: "v1", Routes: map[string]string{"infra.health": "bad topic"}},
	}
	for i, c := range bad {
		if err := c.Validate(); err == nil {
			t.Errorf("config %d accepted", i)
		}
	}
	good := Config{Version: "v1.2", Filters: []FilterRule{{Name: "ok", Field: "metric:x", Op: OpGte, Number: &one}}}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
}

// Property: processing is a pure function of (record, config): permuting the
// order in which records are processed does not change any record's outcome.
func TestOrderIndependenceProperty(t *testing.T) {
	p := newPipe(t, Config{Version: "v1"})
	var inputs [][]byte
	for i := 0; i < 50; i++ {
		inputs = append(inputs, raw(t, "tenant-a", "e"+string(rune('a'+i%26))+string(rune('a'+i/26)), "infra.health",
			`{"host":"h","cpu_pct":`+string(rune('1'+i%9))+`,"mem_pct":1,"healthy":true}`))
	}
	want := map[string]string{}
	for _, in := range inputs {
		o := p.Process(in, Lineage{})
		b, _ := o.Output.Encode()
		want[string(in)] = string(b)
	}
	r := rand.New(rand.NewPCG(1, 2))
	for trial := 0; trial < 20; trial++ {
		r.Shuffle(len(inputs), func(i, j int) { inputs[i], inputs[j] = inputs[j], inputs[i] })
		for _, in := range inputs {
			o := p.Process(in, Lineage{})
			b, _ := o.Output.Encode()
			if want[string(in)] != string(b) {
				t.Fatal("outcome depends on processing order")
			}
		}
	}
}

func BenchmarkProcess(b *testing.B) {
	p, _ := New(Config{Version: "v1"}, schema.Builtin(), event.DefaultTimePolicy)
	a, _ := schema.Builtin().Admit(&event.Submission{EventID: "e1", SourceID: "s", EventType: "http.request", SchemaVersion: 1, EventTime: t0,
		Payload: json.RawMessage(`{"service":"svc","route":"/api/x","method":"GET","status":200,"latency_ms":12.5,"bytes":512}`)}, "tenant-a", "", t0, event.DefaultTimePolicy)
	in, _ := event.EncodeEnvelope(a.Envelope)
	b.ReportAllocs()
	b.SetBytes(int64(len(in)))
	for b.Loop() {
		if o := p.Process(in, Lineage{}); o.Disposition != Accepted {
			b.Fatal(o)
		}
	}
}
