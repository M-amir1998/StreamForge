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
- Durable state (`internal/state`, `internal/state/postgres`): PostgreSQL 18 store with deduplicating inbox
  (first writer wins, conflicts recorded), exact `numeric(38,6)` tumbling-window accumulators, monotonic
  partition progress and ownership-epoch fencing in one READ COMMITTED transaction per batch; embedded
  forward-only migrations with advisory locking and checksums; in-memory fake and a shared contract suite.
- Aggregator (`internal/aggregator`, `serve aggregator`, `configs/local/aggregator.json`): normalized events →
  windows; dead letters for invalid records, identity conflicts and records the database rejects (isolated per
  record); fails closed on database or DLQ outages.
- Consumer runtime `Sessions` hook: per-assignment session start (retried, fail closed) and end, session value in
  handler contexts, permanent stop of fenced sessions.
- Compose `state` profile (PostgreSQL 18.7, 512 MiB, loopback, password as compose secret from a gitignored file),
  `scripts/dev/pg-password.sh`; integration script runs PostgreSQL tests and a restart-durability check.
- Event-time windows (`internal/window`, migration `0002_event_time.sql`): tumbling and sliding windows,
  per-(partition, tenant) watermarks with an out-of-order bound, allowed lateness, window status
  open/closed/final, immutable stage definitions (`sf_stage`), window ownership per input partition, a bound on
  open windows per stream, explicit end of input. Records are judged one by one in offset order, so results do
  not depend on batch boundaries.
- Aggregator dead letters `late_event` and `future_event_time`; config `window_slide`, `out_of_order`,
  `allowed_lateness`, `max_open_windows`, `max_future_skew`; default stage `agg.v2`; event-time counters in
  `/status`.
- `streamforge state watermarks | end-of-input [-yes]`.
- Transactional outbox (migration `0003_outbox.sql`): every Apply and end of input writes one snapshot per
  changed window in the same transaction; revisions derived from content (count, count + 1 once final), enforced
  by a CHECK constraint; per-partition backlog bound `max_pending_outbox` (`ErrOutboxFull` stalls the partition).
- Outbox relay (`internal/outbox`), run by `serve aggregator`: leased claims with `FOR UPDATE SKIP LOCKED`, publish
  to `sf.aggregate.v1`, mark only acknowledged rows, release failures, park permanently refused records, prune
  published rows after `relay.prune_after`; `/status` outbox fields and `streamforge state outbox`.
- Analytics projection (`internal/analytics`, `internal/analytics/pgproj`, schema `sf_analytics` with its own
  migrations): append-only window revisions keyed by `output_id`, idempotent all-or-nothing batch inserts with
  divergence detection, latest-revision queries (`DISTINCT ON` over a revision-descending index), reconciliation
  against the state store; in-memory implementation and a shared contract suite.
- Analytics sink (`internal/sink`, `serve sink`, `configs/local/sink.json`): offsets committed after the insert,
  dead letters `invalid_aggregate` and `aggregate_divergent`, fail closed on projection or DLQ outages;
  `streamforge analytics reconcile [-strict] [-tenant t] | latest | counts`.
- Migrator runs independent migration sets (schema and bookkeeping table per set).
- Versioned aggregate records (`internal/aggregate`): deterministic `output_id`, strict decoding, and the
  consumer reduction `View` (highest revision wins, identical duplicates, divergence detection).
- Local quality gate scripts, containerized race tests, fuzz smoke runner, Jenkinsfile.

### Changed
- Undecodable records in the aggregator (`invalid_normalized`) and the sink (`invalid_aggregate`) go to the
  restricted quarantine topic instead of the DLQ, like the processor's malformed envelopes: no tenant can be
  trusted for them.
- The analytics projection's database is configured with its own variables (`SF_ANALYTICS_POSTGRES_*`).

### Fixed
- `analytics reconcile` read the state before the projection, so a pipeline running during reconciliation
  could be reported as divergence (`ahead`, `extra`); it now reads the projection first, and live progress
  shows up only as lag.

### Security
- `golang.org/x/net` raised to v0.62.0 (from the version pulled in by gRPC) to clear govulncheck findings.
