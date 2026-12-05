# API reference

A short reference to every network interface StreamForge exposes. The machine-readable contracts are the
source of truth:

| Interface | Contract | Served by |
|-----------|----------|-----------|
| Ingestion REST | [api/openapi/streamforge.v1.yaml](../api/openapi/streamforge.v1.yaml) | `streamforge serve ingest`, default `127.0.0.1:8080` |
| Ingestion gRPC | [api/proto/streamforge/v1/ingest.proto](../api/proto/streamforge/v1/ingest.proto), [event.proto](../api/proto/streamforge/v1/event.proto) | `streamforge serve ingest`, default `127.0.0.1:8090` |
| Query REST | [api/openapi/query.v1.yaml](../api/openapi/query.v1.yaml) | `streamforge serve query`, default `127.0.0.1:8081` |
| Admin HTTP | this page | every service, on its own `admin_addr` |

`TestOpenAPIMatchesTheService` (`internal/query`) keeps the query spec's paths, parameters and metric names
equal to the service's. The protobuf contract is linted and its generated code checked by
`scripts/test/proto-check.sh`. The ingest OpenAPI file has no equivalent drift test.

## Authentication and scopes

Every API request carries `Authorization: Bearer <token>`. gRPC clients send the same value in the
`authorization` metadata key.

- Tokens are opaque random strings (`streamforge auth gen-token`). Services are configured with a JSON file
  of **SHA-256 hashes** only (`tokens_file`, `SF_TOKENS_FILE`), never with the tokens
  (`internal/auth`).
- Each token maps to one principal: a subject, **exactly one tenant**, and a set of scopes.
- The tenant always comes from the token. A `tenant_id` in an ingest body must match it or the event is
  rejected with `tenant_mismatch`. No query parameter selects a tenant.

| Scope | Grants |
|-------|--------|
| `ingest` | `POST /v1/events`, `POST /v1/events/batch`, gRPC `IngestService` |
| `query` | `GET /v1/analytics/windows`, `timeseries`, `summary`, `events` |
| `admin` | `GET /v1/analytics/pipeline-status`; CLI `streamforge dlq`, `streamforge accounting` |

Missing or unknown token: HTTP 401 (gRPC `UNAUTHENTICATED`). Valid token without the scope: HTTP 403
(gRPC `PERMISSION_DENIED`). The admin endpoints below have no authentication; they are meant for loopback or
an internal network only ([threat model](security/threat-model.md)).

## Ingestion

### REST

| Method and path | Body | Success |
|-----------------|------|---------|
| `POST /v1/events` | one `EventSubmission` (`application/json`, at most 68 KiB) | `202` with `{"result": EventResult}` |
| `POST /v1/events/batch` | `{"events": [EventSubmission, ...]}`, 1 to 500 events, at most 4 MiB | `202` if every event was accepted, `200` with mixed outcomes |

`EventSubmission` fields: `event_id`, `source_id`, `event_type`, `schema_version`, `event_time`, `payload`
(required), and `tenant_id`, `partition_key`, `correlation_id`, `source_sequence` (optional). Unknown fields
are rejected. The rules per field are in [data contracts](architecture/data-contracts.md#envelope).

**Outcomes.** Each event gets `accepted`, `rejected` or `unknown`. Batches are not atomic.

| Outcome | Single event | Meaning | Client action |
|---------|--------------|---------|---------------|
| `accepted` | 202 | the broker acknowledged the record (`acks=all`); not yet processed | done |
| `rejected` | 400, 413, 422 | invalid; `code` says why | fix, then resend with the same `event_id` |
| `rejected`, `broker_unavailable`, retryable | 503 + `Retry-After` | the broker definitely did not write it | retry with the same `event_id` |
| `unknown` | 504 `outcome_unknown` + `Retry-After` | the write may or may not have happened | retry with the same `event_id` |

Request-level refusals: 401, 403, 413 `body_too_large` or `batch_too_large`, 415 (wrong content type, or any
`Content-Encoding`), 429 `rate_limited` or `overloaded` + `Retry-After`, 503 `shutting_down`. Error codes are
listed in the OpenAPI `ErrorBody` schema and explained in [ingestion](architecture/ingestion.md).

```bash
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)
curl -sS -X POST http://127.0.0.1:8080/v1/events \
  -H "Authorization: Bearer $(cat tmp/ingest-token)" -H 'Content-Type: application/json' \
  -d '{"event_id":"evt-0001","source_id":"sensor-gw-1","event_type":"device.temperature","schema_version":1,
       "event_time":"'"$NOW"'","payload":{"device_id":"dev-42","value":71.6,"unit":"F"}}'
```

The body is the example from the OpenAPI file with the current time as `event_time`: the gateway refuses
event times more than 30 days old (`max_past_age`), and the OpenAPI example's fixed date
(2026-01-15) is now older than that. `tmp/ingest-token` stands for wherever you stored a token with the
`ingest` scope. Against the compose stack (port 18080, token from `tmp/compose/load-tokens.json`) this returned
`202` with `{"result":{"event_id":"evt-0001","outcome":"accepted","partition":3,"offset":9371}}`.

### gRPC

`streamforge.v1.IngestService`:

| RPC | Request | Response |
|-----|---------|----------|
| `SubmitEvent` | `SubmitEventRequest{event}` | `SubmitEventResponse{result}` |
| `SubmitBatch` | `SubmitBatchRequest{events}` (1 to 500) | `SubmitBatchResponse{results, accepted, rejected, unknown}` |

Per-event outcomes use the `Outcome` enum (`OUTCOME_ACCEPTED`, `OUTCOME_REJECTED`, `OUTCOME_UNKNOWN`) with
`code`, `detail`, `partition` and `offset`. Request-level failures are gRPC status codes
(`internal/ingress/grpc.go`):

| Condition | Code |
|-----------|------|
| missing or invalid token | `UNAUTHENTICATED` |
| token lacks the `ingest` scope | `PERMISSION_DENIED` |
| rate limited, in-flight bound, producer buffer | `RESOURCE_EXHAUSTED` |
| gateway draining | `UNAVAILABLE` |
| empty or oversized batch, other request errors | `INVALID_ARGUMENT` |
| message above 4 MiB | `RESOURCE_EXHAUSTED` (gRPC's own limit) |

The sample client is `streamforge send` (REST by default, `-grpc host:port` for gRPC, `-grpc-tls` for TLS).

## Query

All endpoints are `GET`, read-only, and scoped to the token's tenant. Unknown or repeated parameters are
rejected with 400. Semantics, bounds and backends are explained in [query](architecture/query.md).

| Path | Scope | Parameters | Returns |
|------|-------|------------|---------|
| `/v1/analytics/windows` | query | `metric`, `key`, `from`, `to`, `final`, `limit`, `cursor`, `backend` | latest revision per window, keyset-paginated (`next_cursor`) |
| `/v1/analytics/timeseries` | query | `metric` (required), `key`, `from`, `to` (required), `resolution`, `backend` | one bucket per `resolution` step; `no_data` buckets have `null` measures |
| `/v1/analytics/summary` | query | `key`, `from`, `to` (required), `backend` | one merged aggregate per metric |
| `/v1/analytics/events` | query | `from`, `to`, `limit`, `cursor` | metadata of applied events (no payload), keyset-paginated |
| `/v1/analytics/pipeline-status` | admin | none | outbox backlog and projection counts, measured at request time |

- `backend=projection` (default) reads `sf_analytics`. `backend=state` reads the authoritative window state.
- `metric` must be one of `battery_pct`, `cpu_pct`, `latency_ms`, `mem_pct`, `quantity`, `server_error`,
  `temperature_c`, `unhealthy`.
- Decimals are strings with 6 fraction digits. Times are RFC 3339 UTC.
- Every response has `meta`: `backend`, `stage`, `tenant_id`, `as_of`, `rows`, and where relevant
  `last_projected_at`, `scan_truncated`, `resolution`, `keys`, `windows`.

| Status | Codes |
|--------|-------|
| 400 | `unknown_parameter`, `repeated_parameter`, `missing_parameter`, `invalid_parameter`, `invalid_cursor`, `range_too_large`, `too_many_points` |
| 422 | `scan_limit`, `too_many_keys`, `result_too_large`, `unsupported_stage` |
| 429 | `overloaded` + `Retry-After` |
| 503 | `backend_unavailable`, `stage_unknown` + `Retry-After` |
| 504 | `timeout` |

The sample client is `streamforge query windows|timeseries|summary|events|pipeline-status [k=v...]`
(`-url`, `-all` to follow cursors; token from `SF_TOKEN` or `SF_TOKEN_FILE`). A worked example with a
response is in the [quickstart](tutorials/local-quickstart.md#query-the-api).

## Admin endpoints

Each service has an admin listener (`admin_addr`; local defaults: ingest 9181, processor 9182, aggregator
9183, sink 9184, query 9185). It must bind to loopback unless `SF_ALLOW_PUBLIC_BIND=true`
(`config.CheckListenAddr`). It has no authentication.

| Path | Services | Response |
|------|----------|----------|
| `GET /healthz` | all | `200 ok` while the process runs (liveness) |
| `GET /readyz` | all | `200` or `503` with `{"ready": bool, "checks": {name: "ok" or "fail: ..."}}`; checks dependencies such as the broker and the database |
| `GET /metrics` | all | Prometheus exposition; catalog in [observability](architecture/observability.md#catalog) |
| `GET /status` | processor, aggregator, sink | JSON: per-partition consumer state (pending, paused, committed, `failing_since`, `fenced`) and stage counters; the aggregator adds the window definition and an `outbox` object |
| `GET /status` | query | JSON request counters: successes, client errors, authorization failures, overload, timeouts, backend errors, oversized results |
| `/debug/pprof/*` | all, only with `enable_pprof` (`SF_ENABLE_PPROF`) | Go profiling; off by default |

The ingest service has no `/status`; its counters are in `/metrics`. `streamforge health -url
http://127.0.0.1:<port>/readyz` probes an admin endpoint. It accepts loopback HTTP URLs only and is the
container health check.
