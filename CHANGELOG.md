# Changelog

All notable changes are recorded here. The project has not made a release yet.

## [Unreleased]

### Added
- Go module, `streamforge` CLI with `version`, `doctor`, `storage status|clean`.
- Storage guard with per-area budgets, free-disk reserve, symlink-safe dry-run cleanup.
- Event contracts: envelope, strict JSON decoding (duplicate/case-variant keys rejected), schema registry with
  four synthetic types, canonical payloads, semantic hash v1, deterministic derived IDs, protobuf API,
  `streamforge schema list|validate`.
- Deterministic in-memory broker (Kafka partitioner, cooperative rebalance, fencing, fault injection),
  pipeline stages with ACCEPTED/FILTERED/REJECTED/RETRYABLE_ERROR/TERMINAL_ERROR dispositions, processor with
  DLQ/quarantine before commit, synthetic workload generator, `streamforge demo native`.
- Ingestion gateway (REST + gRPC), hashed bearer tokens with scopes, process-local token-bucket rate limits,
  bounded in-flight admission, typed config with env/file precedence and file-only secrets, admin
  health/readiness, ordered shutdown, sample HTTP/gRPC clients, OpenAPI spec.
- Kafka transport: franz-go producer (acks=all, idempotent, murmur2 key partitioning, definite vs ambiguous
  error classification), consumer group adapter (cooperative-sticky, manual commits with local ownership
  fencing), kadm topic provisioning with retention/segment configs and no repartitioning, lag.
- `compose.yaml` with a loopback-only, memory-limited Kafka 4.4.0 KRaft node; `scripts/test/integration.sh`
  runs real-broker tests in an isolated compose project and removes its volume afterwards.
- Consumer runtime (`internal/consumer`): per-assignment partition sessions, key-hashed lanes, contiguous-prefix
  offset tracker, serialized monotonic commits, watermark pause/resume (resume on every new session), bounded
  drain-and-commit on revoke and shutdown, lost-session abandonment; `serve processor` service and
  `configs/local/processor.json`.
- Kafka adapter uses `BlockRebalanceOnPoll` so callbacks never interleave with dispatch; topic provisioning waits
  until created topics are visible.
- Reliability: ingest rejects with Retry-After when the producer buffer is near capacity; processor dead-letters
  effects the broker refuses permanently (with an original-less fallback) and fails closed on infrastructure errors;
  dead letters record runtime attempts; runtime exposes per-partition status (queue depth, oldest pending age,
  failure state) at the processor's `GET /status`; crash-point, overload, DLQ-outage and leak tests in `internal/e2e`.
- Local quality gate scripts, containerized race tests, fuzz smoke runner, Jenkinsfile.

### Security
- `golang.org/x/net` raised to v0.62.0 (from the version pulled in by gRPC) to clear govulncheck findings.
