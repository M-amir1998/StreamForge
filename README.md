# StreamForge

High-performance Go event-processing platform featuring distributed streaming, concurrent workers,
backpressure, fault recovery, real-time analytics, and production-grade observability.

> **Status: early development.** "High-performance" is a design goal, not a measured claim.
> Only what is listed under *Implemented* below exists today. See [PROJECT_STATUS.md](PROJECT_STATUS.md).

## What it is

StreamForge is an event ingestion, stream-processing and analytics pipeline written in Go on top of a
real Kafka-compatible broker, with PostgreSQL as the authoritative state store and ClickHouse as an
analytical projection. It is built to demonstrate correct, bounded, observable stream processing:
partition-aware consumption with safe offset commits, idempotent durable aggregation, event-time
windows with watermarks, transactional outbox publishing, dead-lettering and controlled replay.

It is not a Kafka clone and not a Flink replacement.

## Implemented

| Area | State |
|------|-------|
| Go module, single `streamforge` CLI | implemented |
| `streamforge doctor` (read-only environment checks) | implemented |
| `streamforge storage status` / `clean --dry-run` (budgeted, project-owned paths only) | implemented |
| Local quality gate (`scripts/check.sh`, `scripts/check.ps1`), race tests in a Linux container | implemented |
| Jenkins pipeline definition (no GitHub Actions) | defined, not yet run on a Jenkins server |
| Versioned event contracts: strict JSON, canonical payloads, semantic hash, derived IDs, 4 synthetic schemas, protobuf envelope ([data contracts](docs/architecture/data-contracts.md)) | implemented, unit + fuzz tested |

| Deterministic in-memory Kafka-semantics broker (synthetic, for tests) and pure processing pipeline with explicit dispositions | implemented, unit + race tested |
| `streamforge demo native` — in-process ingest → process → normalized/DLQ/quarantine with exact reconciliation | implemented |

| Ingestion gateway: REST + gRPC, bearer-token auth with scopes, tenant from principal, per-tenant/global rate limits, bounded bodies/batches/in-flight work, explicit accepted/rejected/unknown outcomes ([ingestion](docs/architecture/ingestion.md), [OpenAPI](api/openapi/streamforge.v1.yaml)) | implemented, integration tested against Kafka 4.4 |
| Sample producer clients (`streamforge send`): retry with jitter, stable IDs | implemented |
| Consumer runtime: partition sessions, key-ordered lanes, contiguous-prefix commits, pause/resume watermarks, drain-and-commit on revoke and shutdown ([consumer runtime](docs/architecture/consumer-runtime.md)); `serve processor` | implemented, unit + race + Kafka integration tested |
| Reliability: producer-buffer admission backpressure, fail-closed in-place retries, dead-letter fallback for refused effects, crash-point and overload tests ([reliability](docs/architecture/reliability.md)) | implemented, synthetic in-process tested |
| Durable aggregation state in PostgreSQL 18: deduplicating inbox with conflict detection, exact fixed-point window accumulators, monotonic partition progress and ownership-epoch fencing in one transaction per batch; offsets committed only after the database commit; forward-only checksummed migrations ([state](docs/architecture/state.md)); `serve aggregator` | implemented, tested against PostgreSQL 18.7 and Kafka 4.4 (crash replay, zombie owner, restart durability) |
| Event-time windows: tumbling and sliding, per-(partition, tenant) watermarks, allowed lateness, open/closed/final status, late events dead-lettered, bounded open windows, explicit end of input (`streamforge state`); results independent of batch boundaries ([event time](docs/architecture/state.md#event-time-watermarks-and-late-data)) | implemented, tested against an independent oracle on both stores, with crashes and rebalances |
| Transactional outbox: window snapshots written in the state transaction, content-derived revisions, leased relay publishing versioned aggregate records to `sf.aggregate.v1` at least once with byte-identical duplicates, backlog bound and pruning ([outbox](docs/architecture/outbox.md)) | implemented, tested on both stores and against Kafka 4.4 (relay crash after publish, lease takeover) |
| Analytics projection: `serve sink` consumes `sf.aggregate.v1` into an append-only table of window revisions (PostgreSQL schema `sf_analytics`; ClickHouse not installed, see [analytics](docs/architecture/analytics.md)); idempotent batched inserts, latest-revision queries, `streamforge analytics reconcile | latest | counts` | implemented, tested on memory and PostgreSQL and from a real Kafka topic (sink crash before offset commit) |
| Analytics query API (`serve query`, [query](docs/architecture/query.md), [OpenAPI](api/openapi/query.v1.yaml)): windows, timeseries, summary, event metadata and pipeline status; tenant from the token, strict parameter allowlists, projection or direct-state backend, keyset pagination, bounded range/rows/points/scan/keys/bytes/time/concurrency, read-only pools; sample client `streamforge query` | implemented, tested on memory and PostgreSQL (injection inputs, cross-tenant cursors, timeouts, overload) and against the running services |
| Dead-letter replay and event accounting ([replay](docs/architecture/replay.md)): `streamforge dlq list | replay` (dry run by default; admin token, audit reason and audit records for execution; replay IDs and lineage; never moves offsets), `streamforge accounting` (what happened to every event ID of a fixture, with cutoff and settle time); projection pruning of superseded revisions | implemented, tested in process (replay applies dead letters exactly once) and against Kafka |
| Kafka transport (franz-go): acks=all idempotent producer, murmur2 key placement verified against the real broker, cooperative consumer groups with manual commits, topic provisioning with bounded retention ([local stack](docs/development/local-stack.md)) | implemented, integration tested against Kafka 4.4 KRaft |

Everything else in the [implementation plan](docs/development/IMPLEMENTATION_PLAN.md) is planned.

## Quickstart (native, no Docker)

Requires Go 1.27.x.

```bash
source scripts/env.sh        # project-local Go caches under .cache/
go build ./...
go test ./...
go run ./cmd/streamforge doctor
go run ./cmd/streamforge storage status
go run ./cmd/streamforge demo native   # synthetic in-process run, no services
```

Full local gate: `scripts/check.sh` (bash) or `powershell -File scripts/check.ps1`.
Race detector: `scripts/test/race.sh` (runs inside `golang:1.27.4-bookworm`; cgo is required).

## Local stack (Docker)

```bash
scripts/dev/pg-password.sh                   # once: local PostgreSQL password in tmp/ (gitignored)
docker compose --profile core --profile state up -d   # Kafka 4.4 (1 GiB) + PostgreSQL 18 (512 MiB), loopback only
streamforge auth gen-token -tenant tenant-a -scopes ingest   # follow the printed instructions
SF_TOKENS_FILE=tmp/tokens.json go run ./cmd/streamforge serve ingest
go run ./cmd/streamforge serve processor -config configs/local/processor.json   # raw → normalized/DLQ
SF_POSTGRES_PASSWORD_FILE=tmp/pg-password \
  go run ./cmd/streamforge serve aggregator -config configs/local/aggregator.json  # normalized → windows → sf.aggregate.v1
SF_ANALYTICS_POSTGRES_PASSWORD_FILE=tmp/pg-password \
  go run ./cmd/streamforge serve sink -config configs/local/sink.json              # sf.aggregate.v1 → analytics projection
SF_POSTGRES_PASSWORD_FILE=tmp/pg-password SF_ANALYTICS_POSTGRES_PASSWORD_FILE=tmp/pg-password \
  go run ./cmd/streamforge analytics reconcile \
  -state-config configs/local/aggregator.json -config configs/local/sink.json      # projection vs state
SF_TOKENS_FILE=tmp/tokens.json SF_POSTGRES_PASSWORD_FILE=tmp/pg-password SF_ANALYTICS_POSTGRES_PASSWORD_FILE=tmp/pg-password   go run ./cmd/streamforge serve query -config configs/local/query.json            # read-only analytics API on :8081
SF_TOKEN_FILE=tmp/query-token go run ./cmd/streamforge query windows metric=cpu_pct limit=10   # token with the query scope
SF_TOKENS_FILE=tmp/tokens.json SF_ADMIN_TOKEN_FILE=tmp/admin-token   go run ./cmd/streamforge dlq replay -config configs/local/processor.json -reason-code future_event_time  # dry run
scripts/test/integration.sh                  # isolated stack (:19092, :15432), tests, durability check, then removed
docker compose --profile core --profile state down -v   # deletes only this project's volumes
```

See [docs/development/local-stack.md](docs/development/local-stack.md) for limits and disk bounds.

## License

MIT, see [LICENSE](LICENSE).
