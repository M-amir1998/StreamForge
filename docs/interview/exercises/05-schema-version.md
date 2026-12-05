# Exercise 5: add an event schema version

**Goal.** Register `device.temperature` version 2 beside version 1, with a breaking change, and reason about
what it does to identity, aggregation and replay.

**Where.** A branch of the real code: [`internal/schema/payloads.go`](../../../internal/schema/payloads.go),
[`internal/schema/registry.go`](../../../internal/schema/registry.go) and
[`internal/schema/schema_test.go`](../../../internal/schema/schema_test.go).

## Background

- The registry maps `(event_type, schema_version)` to a typed Go payload, decoded strictly (unknown fields are
  rejected) and re-encoded canonically (`Registry.Canonicalize`).
- The evolution rules are in the package comment of `registry.go`: additive optional fields may be added to an
  existing version (`TemperatureV1.BatteryPct` was); any breaking change needs a new version registered
  alongside the old one; versions are never removed while their events may be replayed.
- A payload implements `schema.Payload`: `Validate`, `Entity`, `Metrics`. `Normalizer` is optional.

## The change

Version 2 reports Celsius only, in a field renamed from `value` to `celsius`, with no `unit`:

```json
{"device_id": "d1", "celsius": 21.5, "battery_pct": 80}
```

## Steps

1. Create a branch. Run `go test ./internal/schema/` to have a green baseline.
2. Add `TemperatureV2` with `Validate`, `Entity` and `Metrics`. Keep the metric names of v1.
3. Register it in `Builtin()`.
4. Run the schema tests. Two existing tests fail. Read why before you change them: they pin the registry on
   purpose, so that adding a schema is a deliberate act.
5. Update those tests, and add a test that a v1-shaped payload sent as v2 is rejected.
6. Answer the questions below.

## Verify

```bash
source scripts/env.sh
go test -count=1 ./internal/schema/ ./internal/pipeline/ ./internal/ingress/ ./internal/query/ ./cmd/streamforge/
go run ./cmd/streamforge schema list
```

<details>
<summary>Hint: the two failing tests</summary>

`TestBuiltinRegistry` expects exactly 4 schemas and expects `device.temperature` v2 to be unknown.
`TestMetricAllowlistCoversPayloads` keys its sample payloads by event type, which cannot hold two versions of
one type. Key it by `Ref`.

</details>

<details>
<summary>Solution (verified on a copy of the repository: schema, pipeline, ingress, workload, query and CLI tests pass)</summary>

`internal/schema/payloads.go`:

```go
// TemperatureV2 is "device.temperature" v2: the reading is always in
// Celsius, in a field with a new name. Renaming a field is a breaking
// change, so it is a new version registered beside v1, not an edit of v1.
type TemperatureV2 struct {
	DeviceID   string   `json:"device_id"`
	Celsius    float64  `json:"celsius"`
	BatteryPct *float64 `json:"battery_pct,omitempty"`
}

// Validate implements Payload.
func (p TemperatureV2) Validate() error {
	if err := ident("device_id", p.DeviceID, 64); err != nil {
		return err
	}
	if err := finite("celsius", p.Celsius, -90, 150); err != nil {
		return err
	}
	if p.BatteryPct != nil {
		return finite("battery_pct", *p.BatteryPct, 0, 100)
	}
	return nil
}

// Entity implements Payload. Same entity as v1, so v1 and v2 readings of a
// device aggregate into the same windows.
func (p TemperatureV2) Entity() string { return p.DeviceID }

// Metrics implements Payload. Same metric names as v1.
func (p TemperatureV2) Metrics() []Metric {
	m := []Metric{{Name: "temperature_c", Value: p.Celsius}}
	if p.BatteryPct != nil {
		m = append(m, Metric{Name: "battery_pct", Value: *p.BatteryPct})
	}
	return m
}
```

`internal/schema/registry.go`, in `Builtin()` after the v1 entry:

```go
		Schema{Ref: Ref{"device.temperature", 2}, Description: "device temperature telemetry in Celsius",
			Metrics: []string{"temperature_c", "battery_pct"}, decode: decoder[TemperatureV2]()},
```

`internal/schema/schema_test.go`: in `TestBuiltinRegistry` expect 5 schemas and use version 3 as the unknown
version; in `TestMetricAllowlistCoversPayloads` use `map[Ref]Payload` with one entry per registered version
and look up `payloads[s.Ref]`; then add:

```go
func TestTemperatureV2(t *testing.T) {
	r := Builtin()
	if _, _, err := r.Canonicalize("device.temperature", 2, []byte(`{"device_id":"d1","celsius":21.5}`)); err != nil {
		t.Fatal(err)
	}
	// v1's field names are not valid in v2: strict decoding rejects them.
	_, _, err := r.Canonicalize("device.temperature", 2, []byte(`{"device_id":"d1","value":21.5,"unit":"C"}`))
	if event.CodeOf(err) != event.CodeInvalidPayload {
		t.Fatalf("v1 payload under v2: %v", err)
	}
}
```

</details>

<details>
<summary>Questions and expected reasoning</summary>

- **Why not just edit `TemperatureV1`?** Events of v1 are on the raw topic and in dead letters. A replay must
  decode them with the rules they were accepted under. Editing v1 would make old events invalid or change
  what they mean.
- **Do v1 and v2 readings of one device land in the same windows?** Yes: the aggregation key is
  `event_type|entity` (`Pipeline.Process`) and both versions return `DeviceID` as the entity and the same
  metric names. If v2 had changed the meaning of a metric (say Fahrenheit), it would need a new metric name,
  or the windows would mix units.
- **Does the version change the identity?** The inbox key is `(tenant_id, event_id)`, and the schema version
  is part of the semantic hash (`event.SemanticHash`). A producer that resends an event under v2 with the same
  `event_id` therefore produces an `identity_conflict`, not a duplicate. That is correct: the content changed.
- **What does the query API see?** Its metric allowlist is `Registry.MetricNames()`; no new name, no change.
- **How do clients migrate?** Both versions stay registered; producers switch when ready; v1 is removed only
  when no v1 event can be replayed any more (raw topic retention and DLQ retention have passed).

</details>
