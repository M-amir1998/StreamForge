package event

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"time"
)

func validEnvelope() *Envelope {
	seq := uint64(7)
	return &Envelope{
		EventID:        "evt-1",
		TenantID:       "tenant-a",
		SourceID:       "src-1",
		EventType:      "device.temperature",
		SchemaVersion:  1,
		EventTime:      time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC),
		ReceivedAt:     time.Date(2026, 1, 15, 10, 0, 1, 0, time.UTC),
		PartitionKey:   "tenant-a/src-1",
		Payload:        json.RawMessage(`{"device_id":"d1","value":20,"unit":"C"}`),
		SourceSequence: &seq,
	}
}

func TestValidateStructure(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*Envelope)
		code Code
	}{
		{"ok", func(*Envelope) {}, ""},
		{"empty id", func(e *Envelope) { e.EventID = "" }, CodeInvalidField},
		{"id bad char", func(e *Envelope) { e.EventID = "a b" }, CodeInvalidField},
		{"id too long", func(e *Envelope) { e.EventID = strings.Repeat("a", MaxEventIDLen+1) }, CodeInvalidField},
		{"id max len", func(e *Envelope) { e.EventID = strings.Repeat("a", MaxEventIDLen) }, ""},
		{"tenant upper", func(e *Envelope) { e.TenantID = "Tenant" }, CodeInvalidField},
		{"tenant dash edge", func(e *Envelope) { e.TenantID = "-t" }, CodeInvalidField},
		{"type bad", func(e *Envelope) { e.EventType = "Device Temp" }, CodeInvalidField},
		{"version zero", func(e *Envelope) { e.SchemaVersion = 0 }, CodeInvalidField},
		{"version huge", func(e *Envelope) { e.SchemaVersion = MaxSchemaVersion + 1 }, CodeInvalidField},
		{"pk empty", func(e *Envelope) { e.PartitionKey = "" }, CodeInvalidField},
		{"pk invalid utf8", func(e *Envelope) { e.PartitionKey = "\xff" }, CodeInvalidField},
		{"payload empty", func(e *Envelope) { e.Payload = nil }, CodeInvalidPayload},
		{"payload large", func(e *Envelope) { e.Payload = make([]byte, MaxPayloadBytes+1) }, CodePayloadTooLarge},
		{"no received_at", func(e *Envelope) { e.ReceivedAt = time.Time{} }, CodeInvalidField},
		{"non-utc", func(e *Envelope) { e.EventTime = e.EventTime.In(time.FixedZone("x", 3600)) }, CodeInvalidField},
		{"ancient", func(e *Envelope) { e.EventTime = time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC) }, CodeTimestampOutOfRange},
		{"traceparent long", func(e *Envelope) { e.TraceParent = strings.Repeat("0", 56) }, CodeInvalidField},
		{"correlation bad", func(e *Envelope) { e.CorrelationID = "has space" }, CodeInvalidField},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := validEnvelope()
			tc.mut(e)
			if got := CodeOf(ValidateStructure(e)); got != tc.code {
				t.Fatalf("code=%q want %q", got, tc.code)
			}
		})
	}
}

func TestValidateTimes(t *testing.T) {
	p := TimePolicy{MaxFutureSkew: time.Minute, MaxPastAge: time.Hour}
	e := validEnvelope()
	e.EventTime = e.ReceivedAt.Add(time.Minute) // exactly at the bound: accepted
	if err := ValidateTimes(e, p); err != nil {
		t.Fatal(err)
	}
	e.EventTime = e.ReceivedAt.Add(time.Minute + time.Nanosecond)
	if CodeOf(ValidateTimes(e, p)) != CodeFutureTimestamp {
		t.Fatal("future timestamp accepted")
	}
	e.EventTime = e.ReceivedAt.Add(-time.Hour - time.Nanosecond)
	if CodeOf(ValidateTimes(e, p)) != CodeTimestampOutOfRange {
		t.Fatal("too-old timestamp accepted")
	}
}

// The semantic hash is a persisted contract (inbox rows compare it); this
// golden value must only change together with HashVersion.
func TestSemanticHashGolden(t *testing.T) {
	// Independently reproduced from the documented serialization (see docs/architecture/data-contracts.md).
	const want = "00da453f0a7db63ca183bf25c0c8810397c6e277562cd8a48c84aa86f64ffdc4"
	got := SemanticHash(validEnvelope())
	if len(got) != 64 {
		t.Fatalf("hash length %d", len(got))
	}
	if got != want {
		t.Logf("golden hash = %s", got)
		t.Fatalf("semantic hash changed; bump HashVersion if intentional")
	}
}

func TestSemanticHashExcludesTransportFields(t *testing.T) {
	a := validEnvelope()
	b := validEnvelope()
	b.ReceivedAt = b.ReceivedAt.Add(time.Hour)
	b.CorrelationID = "retry-2"
	b.TraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	b.EventID = "evt-other" // identity is not content
	if SemanticHash(a) != SemanticHash(b) {
		t.Fatal("transport metadata changed the semantic hash")
	}
	for name, mut := range map[string]func(*Envelope){
		"tenant":   func(e *Envelope) { e.TenantID = "tenant-b" },
		"type":     func(e *Envelope) { e.EventType = "x.y" },
		"version":  func(e *Envelope) { e.SchemaVersion = 2 },
		"source":   func(e *Envelope) { e.SourceID = "src-2" },
		"time":     func(e *Envelope) { e.EventTime = e.EventTime.Add(time.Nanosecond) },
		"pk":       func(e *Envelope) { e.PartitionKey = "other" },
		"seq":      func(e *Envelope) { e.SourceSequence = nil },
		"payload":  func(e *Envelope) { e.Payload = json.RawMessage(`{"device_id":"d1","value":21,"unit":"C"}`) },
		"boundary": func(e *Envelope) { e.TenantID, e.EventType = "tenant-ad", "evice.temperature" },
	} {
		c := validEnvelope()
		mut(c)
		if SemanticHash(c) == SemanticHash(a) {
			t.Errorf("%s change did not change hash", name)
		}
	}
}

var uuidRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestDeriveID(t *testing.T) {
	a := DeriveID("sf.normalized", "v1", "tenant-a", "evt-1")
	if a != DeriveID("sf.normalized", "v1", "tenant-a", "evt-1") {
		t.Fatal("not deterministic")
	}
	if !uuidRe.MatchString(a) {
		t.Fatalf("bad format %q", a)
	}
	if a == DeriveID("sf.normalized", "v1", "tenant-ae", "vt-1") {
		t.Fatal("ambiguous part boundaries")
	}
	if a == DeriveID("sf.normalized", "v2", "tenant-a", "evt-1") {
		t.Fatal("version not part of identity")
	}
}

func TestDecodeEnvelopeStrict(t *testing.T) {
	good, err := EncodeEnvelope(validEnvelope())
	if err != nil {
		t.Fatal(err)
	}
	e, err := DecodeEnvelope(good)
	if err != nil {
		t.Fatal(err)
	}
	if SemanticHash(e) != SemanticHash(validEnvelope()) {
		t.Fatal("round trip changed semantic hash")
	}
	bad := map[string]string{
		"unknown field": strings.Replace(string(good), `"event_id"`, `"evil":1,"event_id"`, 1),
		"trailing":      string(good) + `{}`,
		"truncated":     string(good[:len(good)-3]),
		"wrong type":    strings.Replace(string(good), `"schema_version":1`, `"schema_version":"1"`, 1),
	}
	for name, in := range bad {
		if _, err := DecodeEnvelope([]byte(in)); CodeOf(err) != CodeMalformed {
			t.Errorf("%s: err=%v", name, err)
		}
	}
	if _, err := DecodeEnvelope(make([]byte, MaxEnvelopeBytes+1)); CodeOf(err) != CodePayloadTooLarge {
		t.Error("oversized envelope accepted")
	}
}

func FuzzDecodeEnvelope(f *testing.F) {
	good, _ := EncodeEnvelope(validEnvelope())
	f.Add(good)
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"event_time":"0000-01-01T00:00:00Z"}`))
	f.Add([]byte(`[`))
	f.Fuzz(func(t *testing.T, data []byte) {
		e, err := DecodeEnvelope(data)
		if err != nil {
			if CodeOf(err) == "" {
				t.Fatalf("untyped error: %v", err)
			}
			return
		}
		if ValidateStructure(e) != nil {
			return
		}
		// Encoding normalizes a payload at most once (whitespace compaction);
		// after that, encode/decode is a fixed point and the hash is stable.
		e2 := reencode(t, e)
		e3 := reencode(t, e2)
		if SemanticHash(e2) != SemanticHash(e3) || string(e2.Payload) != string(e3.Payload) {
			t.Fatal("encode/decode is not idempotent")
		}
	})
}

func reencode(t *testing.T, e *Envelope) *Envelope {
	t.Helper()
	b, err := EncodeEnvelope(e)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeEnvelope(b)
	if err != nil {
		t.Fatalf("re-decode: %v", err)
	}
	return out
}

func TestDecodeStrictKeys(t *testing.T) {
	type T struct {
		A int `json:"a"`
		B struct {
			C int `json:"c"`
		} `json:"b"`
	}
	cases := map[string]bool{
		`{"a":1,"b":{"c":2}}`:         true,
		`{"A":1}`:                     false, // case-insensitive match refused
		`{"a":1,"a":2}`:               false, // duplicate
		`{"a":1,"b":{"c":1,"C":2}}`:   false, // nested case-insensitive duplicate
		`{"a":1} {"a":2}`:             false, // trailing value
		`{"a":1,"b":{"c":[[[[1]]]]}}`: false, // type error, not a panic
	}
	for in, ok := range cases {
		var v T
		err := DecodeStrict([]byte(in), &v)
		if (err == nil) != ok {
			t.Errorf("%s: err=%v want ok=%v", in, err, ok)
		}
	}
	deep := strings.Repeat("[", MaxJSONDepth+1) + strings.Repeat("]", MaxJSONDepth+1)
	var anyV any
	if err := DecodeStrict([]byte(deep), &anyV); CodeOf(err) != CodeMalformed {
		t.Errorf("deep nesting accepted: %v", err)
	}
}

func TestEncodePreservesCanonicalPayload(t *testing.T) {
	e := validEnvelope()
	e.Payload = json.RawMessage(`{"device_id":"a&b<c>","value":20,"unit":"C"}`)
	b, err := EncodeEnvelope(e)
	if err != nil {
		t.Fatal(err)
	}
	e2, err := DecodeEnvelope(b)
	if err != nil {
		t.Fatal(err)
	}
	if string(e2.Payload) != string(e.Payload) {
		t.Fatalf("payload bytes changed: %s", e2.Payload)
	}
}
