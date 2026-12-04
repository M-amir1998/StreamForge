# Data contracts

Source of truth: [`internal/event`](../../internal/event), [`internal/schema`](../../internal/schema),
[`api/proto/streamforge/v1`](../../api/proto/streamforge/v1).

## Envelope

| Field | Type | Rules | Set by |
|-------|------|-------|--------|
| `event_id` | string | 1–128 bytes, `[A-Za-z0-9._:-]` | producer; **must be persisted before the first send and reused on every retry** |
| `tenant_id` | string | 1–64 bytes, `[a-z0-9-]`, no leading/trailing `-` | ingress, from the authenticated principal (a client value must match or the request is rejected with `tenant_mismatch`) |
| `source_id` | string | 1–128 bytes, identifier charset | producer |
| `event_type` | string | registered type, `[a-z0-9._]` | producer |
| `schema_version` | int | 1–1000, registered for the type | producer |
| `event_time` | RFC 3339 timestamp | normalized to UTC; ≥ 2000-01-01; ≤ `received_at` + 5 min; ≥ `received_at` − 30 days | producer |
| `received_at` | RFC 3339 timestamp | UTC | ingress (trusted clock) |
| `partition_key` | string | 1–256 bytes UTF-8; default `tenant/source_id` | producer or ingress default |
| `payload` | JSON object | ≤ 64 KiB, strict schema, stored in canonical form | producer, canonicalized by ingress |
| `correlation_id` | string | optional, identifier charset, ≤ 128 | producer |
| `traceparent` | string | optional, ≤ 55 bytes (W3C) | ingress |
| `source_sequence` | uint64 | optional; producer-side ordering for tests | producer |

Identity is `(tenant_id, event_id)`; the same `event_id` under two tenants is two different events.

## Strict JSON

All decoding goes through `event.DecodeStrict`:
unknown fields, duplicate keys (compared case-insensitively), case-variant field names, nesting deeper than 16
and trailing data are rejected with `malformed_envelope` / `invalid_payload`. Duplicate-key rejection matters
because Go's `encoding/json` would otherwise silently keep the last value and match keys case-insensitively, so two
components could disagree on what a document says. This was found by fuzzing (regression fixture in
`internal/event/testdata/fuzz`).

## Canonical payload and semantic hash

The canonical payload is the Go struct encoding of the typed payload (fixed field order, compact, absent optional
fields omitted, shortest round-trip number formatting). `Canonicalize` is idempotent (fuzz-tested).

`SemanticHash` (v1) = SHA-256 over length-prefixed fields:

```
field(x) = uvarint(len(x)) || x
hash = SHA256( field("sf-event-v1") || field(tenant_id) || field(event_type) || field(schema_version)
             || field(source_id) || field(event_time RFC3339Nano UTC) || field(partition_key)
             || field(source_sequence or "") || field(canonical payload) )
```

`event_id`, `received_at`, `correlation_id` and `traceparent` are excluded: retries of one logical event differ in
those but must hash identically. Wherever deduplication is promised, a second event with the same identity and a
different semantic hash is an `identity_conflict` and is quarantined rather than silently dropped or applied.
The golden value in `internal/event/event_test.go` was reproduced independently from this description.

## Derived identifiers

`DeriveID(namespace, parts...)` = first 128 bits of SHA-256 over length-prefixed parts, formatted as an RFC 9562
version-8 UUID. Used for normalized events (`sf.normalized`, transform version, tenant, event_id), so retries
and replays reproduce identical identifiers.

Aggregate records use `output_id` = the first 32 hex digits of SHA-256 over the NUL-terminated fields stage,
tenant, aggregation key, metric, window size in ms, window start in Unix microseconds and revision. The same
window revision therefore always has the same `output_id`.

## Aggregate records (`sf.aggregate.v1`)

The outbox relay publishes one JSON record per window revision (`internal/aggregate`, format version 1), keyed
`tenant_id|aggregation_key`:

| Field | Meaning |
|-------|---------|
| `aggregate_version` | 1 |
| `output_id` | identity of this window revision (above) |
| `stage`, `tenant_id`, `aggregation_key`, `event_type`, `entity`, `metric` | what is aggregated |
| `window_start`, `window_end`, `window_size_ms` | the window (UTC, RFC 3339) |
| `revision` | `count` while provisional, `count + 1` once final |
| `status` | `provisional` or `final` |
| `finalized_by` | `watermark` or `end_of_input` (final records only) |
| `count`, `sum`, `min`, `max` | the accumulator; decimals as strings with 6 fractional digits; mean = sum / count |
| `source_partition` | input partition that owns the window; -1 for windows written before milestone 9 |

Decoding is strict (unknown fields and trailing data are rejected) and validates the revision rule and the
`output_id`. Consumers keep the highest revision per window and never add revisions together; two records of
one window revision must be identical (`aggregate.View` reports `ErrDivergent` otherwise). Topic order is not
meaningful: a lower revision can arrive after a higher one. See [outbox](outbox.md).

## Event types (schema registry)

| Type | v | Payload | Metrics extracted |
|------|---|---------|-------------------|
| `device.temperature` | 1 | `device_id`, `value`, `unit` ∈ {C,F,K} with per-unit range, optional `battery_pct` | `temperature_c`, `battery_pct` |
| `http.request` | 1 | `service`, `route` (`/…`, printable ASCII), `method`, `status` 100–599, `latency_ms` 0–600000, `bytes` | `latency_ms`, `server_error` |
| `inventory.level` | 1 | `sku`, `warehouse`, `quantity` int 0–1e9 | `quantity` |
| `infra.health` | 1 | `host`, `cpu_pct`, `mem_pct` 0–100, `healthy` | `cpu_pct`, `mem_pct`, `unhealthy` |

Examples: [`internal/schema/testdata/examples`](../../internal/schema/testdata/examples). Validate offline with
`streamforge schema validate <file>`.

### Evolution

- Additive optional fields may join an existing version (pointer + `omitempty`); older payloads stay valid and their
  canonical form is unchanged (tested with `battery_pct`).
- Breaking changes require a new `schema_version` registered beside the old one. Unknown versions of a known type
  fail with `unknown_schema_version`; unknown types with `unknown_event_type`.
- Protobuf field numbers are never reused; removed fields go into `reserved`.

## Protobuf mapping

`EventEnvelope`/`EventSubmission` mirror the JSON types field-by-field (`internal/wire`). `payload_json` carries the
canonical JSON payload bytes. Round-trip tests verify JSON ↔ protobuf ↔ JSON preserves the semantic hash.

## Reason codes

`malformed_envelope`, `invalid_field`, `tenant_mismatch`, `unknown_event_type`, `unknown_schema_version`,
`invalid_payload`, `payload_too_large`, `timestamp_out_of_range`, `future_timestamp`, `identity_conflict`.
Codes are stable API.

Later stages add their own dead-letter reasons, documented with the stage. The aggregator uses
`invalid_normalized`, `invalid_contribution`, `identity_conflict`, `state_rejected`, `late_event` and
`future_event_time` ([state](state.md#delivery-semantics)). The analytics sink uses `invalid_aggregate` and
`aggregate_divergent` ([analytics](analytics.md#write-path-and-its-guarantees)).

Every stage follows one routing rule. A record that cannot be decoded has no trustworthy tenant, so it goes to
the restricted quarantine topic `sf.quarantine.v1` (`kind: quarantine`, no tenant). This applies to the
processor's malformed envelopes, the aggregator's undecodable `invalid_normalized` records and the sink's
`invalid_aggregate` records. Everything else goes to `sf.dlq.v1` under its tenant. `stage` and `source_topic` say
what `original` is: a raw event (processor), a normalized event (aggregator) or an aggregate record (sink).
The replay tool selects on them ([replay](replay.md)).

The registry declares each type's metric names (`Metrics` in the schema, the "Metrics extracted" column above,
including conditional ones). Their union is the query API's metric allowlist.

## Replay headers and audit records

`streamforge dlq replay -execute` republishes a dead letter's `original` unchanged, with headers:

| Header | Value |
|--------|-------|
| `sf-replay-id` | this execution's ID, `rp-<yyyymmddThhmmssz>-<16 hex>` (at most 64 bytes of `[A-Za-z0-9._-]`) |
| `sf-replay-lineage` | earlier replay IDs of the record, comma-separated, oldest first, at most 8 |
| `sf-tenant` | the tenant (raw topic only, as the gateway sets it) |

A stage that dead-letters a replayed record again copies the headers into `replay_id` and `replay_lineage` of the
new dead letter. Malformed header values are ignored.

Each execution writes two JSON records to `sf.audit.v1`, keyed by the replay ID:

```json
{"audit_version":1,"action":"dlq.replay","phase":"intent","replay_id":"rp-…","actor":"ops","tenant_id":"…",
 "reason":"…","filter":{…},"planned":3,"skipped":0,"at":"…"}
```

The second record has `phase` `result` and adds `replayed`, `failed` and the first `error`. The intent record is
acknowledged before anything is replayed.

`streamforge send -outcomes` writes one JSON line per event: `{"event_id","outcome","code"}`, the input of
`streamforge accounting`.
