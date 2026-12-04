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

| Ingestion gateway: REST + gRPC, bearer-token auth with scopes, tenant from principal, per-tenant/global rate limits, bounded bodies/batches/in-flight work, explicit accepted/rejected/unknown outcomes ([ingestion](docs/architecture/ingestion.md), [OpenAPI](api/openapi/streamforge.v1.yaml)) | implemented; real-broker integration pending (milestone 5) |
| Sample producer clients (`streamforge send`): retry with jitter, stable IDs | implemented |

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

## License

MIT, see [LICENSE](LICENSE).
