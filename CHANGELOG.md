# Changelog

All notable changes are recorded here.

## [Unreleased]

### Fixed
- Release report: sliding windows were listed as validated by study G, which used tumbling windows; they
  are covered by oracle tests only. Studies H and I are named as tests, not runs.

## [0.1.0-rc.1] - 2026-12-05

First pre-release. Tested versus planned features, and the evidence for each, are in the
[release report](docs/release/v0.1.0-rc.1.md). Not built: the ClickHouse projection (the analytical
projection runs on PostgreSQL). Not run: a Jenkins controller, a Helm install on a cluster. Open: one
intermittent end-to-end stall. Study E failed its oracle (documented).

### Fixed (release validation)
- README and API reference: the one-event `curl` example used a fixed `event_time` older than the gateway's
  30-day limit and got `422`; it now sends the current time. The README shows the response of a real run.
- `scripts/dev/compose-smoke.sh` prints the load generator's refusal (for example a disk-reserve shortfall)
  instead of exiting 1 silently.
- `scripts/render/plots.py` no longer marks a plot `-dirty` because the previous plot was just written.

### Added (release validation)
- Release report `docs/release/v0.1.0-rc.1.md`: fresh-clone gate results, feature matrix, versions,
  resources and Git checks.

### Added (milestones 1-17)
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
- Analytics query API (`internal/query`, `serve query`, `configs/local/query.json`, `api/openapi/query.v1.yaml`):
  windows, timeseries, summary, event metadata and admin pipeline status; tenant from the bearer token, strict
  per-endpoint parameter allowlists, metric allowlist from the schema registry, projection or direct-state
  backend, keyset cursors bound to tenant and filters, exact decimal merging (mean rounded to 6 decimals),
  `no_data` buckets with null measures, bounds on range, rows, points, scan, keys, response bytes, duration
  (504) and concurrency (429), read-only database pools with a server statement timeout; sample client
  `streamforge query`.
- State store: keyset paging of windows (`WindowsAfter`), stage definitions (`StageDef`), event metadata pages
  (`Events`) and identity lookup (`Lookup`); migrations `0004_inbox_byte_order.sql` (byte-order event IDs) and
  `0005_window_byte_order.sql` (byte-order window keys: a page is a primary-key range scan).
- Projection: keyset cursors, window-size filter, last insert time (`Freshness`), pruning of superseded
  revisions (`PruneSuperseded`, run by `serve sink`, `prune` config); migration `0002` (insertion-time indexes).
- Dead-letter tooling (`internal/replay`, `streamforge dlq list | replay`): bounded, tenant-scoped scans of the
  DLQ and quarantine topics without a consumer group (`broker.ReadTopic`), dry-run plans, execution with an
  admin token and audit reason, intent and result audit records on `sf.audit.v1`, replay IDs and lineage in
  headers (`sf-replay-id`, `sf-replay-lineage`) copied into new dead letters.
- Event accounting (`internal/accounting`, `streamforge accounting`, `streamforge send -outcomes`): every event ID
  of a client fixture classified at an observation cutoff after a settle time; zero loss claimed only when no
  accepted ID is pending or unaccounted.
- Schema registry declares each type's metric names (`MetricNames`).
- Versioned aggregate records (`internal/aggregate`): deterministic `output_id`, strict decoding, and the
  consumer reduction `View` (highest revision wins, identical duplicates, divergence detection).
- Local quality gate scripts, containerized race tests, fuzz smoke runner, Jenkinsfile.
- Prometheus metrics on every service's admin listener (`internal/telemetry`): one registry per service;
  counters read the components' own stats; HTTP and gRPC request metrics by route pattern; produce outcomes
  and latency; consumer queue depth, oldest queued age, handle and commit latency, batch sizes; background
  probes (`probe_interval`) for consumer lag (unknown kept distinct from zero), outbox backlog and event-time
  state, so a scrape never touches Kafka or PostgreSQL. Metric catalog in `docs/architecture/observability.md`.
- OpenTelemetry tracing, off by default (`trace_exporter: none|file`): a bounded local span file
  (`trace_max_bytes`, dropped spans counted); W3C `traceparent` written into every produced record; each
  stage batch attempt is a new trace linked to at most 32 producing spans; the outbox relay starts a trace
  per publication; API spans link (never adopt) the client's trace; PostgreSQL statement spans only inside a
  recorded span, without arguments; consumer spans follow a sampled upstream span.
- JSON logs carry `trace_id`/`span_id` for records logged in a span (API request errors, handler retries);
  warnings and errors are limited per message per minute (`log_repeat_limit`, with a `suppressed` count).
- Generated observability deployment files (`internal/obsgen` → `deploy/observability`): seven Grafana dashboards
  (Pipeline Overview, Stream Health, Processing, Event-Time Windows, Storage, Go Runtime, Reliability) filtered by
  a `traffic` label, Prometheus scrape configuration with fixed job names, SLO recording rules and 22 alerts with
  runbook links. The services test checks every metric and label they use against real scrapes.
- Runbooks (`docs/runbooks`), SLO definitions, alert thresholds, dependency graph and failure-mode table
  (`docs/architecture/slo.md`).
- Metrics: PostgreSQL pool statistics (`streamforge_db_pool_*`), free disk against `disk_reserve_bytes` (`disk_path`),
  ingest-to-commit latency (`streamforge_aggregator_ingest_to_commit_seconds`) with clock-skew counting.
- `scripts/test/promtool.sh`: promtool from the pinned Prometheus image checks the scrape configuration, lints the
  rules, parses every dashboard and rule expression and runs the alert unit tests
  (`deploy/observability/prometheus/rules/streamforge.rules.test.yml`).
- Workload driver (`internal/loadgen`, `streamforge load`): open-loop scheduled arrivals (steady, ramp, burst) with a
  bounded number of requests in flight and shedding instead of queueing, closed-loop workers, latency from the
  scheduled time (coordinated omission visible) plus service time and start lag, a fixed-size log-linear histogram,
  outcome classes per event, run directories `results/<run-id>/` (manifest, redacted config, non-sensitive system
  info, metrics JSON/CSV, histogram, accounting input). Methodology in `docs/benchmarks/README.md`.
- Workload generator: run-scoped event ID prefix, event time from the schedule (`NextAt`), valid filler up to 400
  bytes (`PadBytes`); hot keys now share one source and so one partition.
- Microbenchmarks of the hot paths (envelope codec, semantic hash, partitioner, admission, window assignment,
  REST batch, aggregator batch) and tests that pprof is served only on the admin listener and only when enabled.
- System-run harness `scripts/bench/system.sh` (isolated compose project, services as separate processes,
  sampler, scrapes, drain and accounting per run) and `scripts/bench/study.sh` for the pre-registered studies.
- `streamforge report`: one table row per run directory (latency, lag at load end with the lag probe's age, drain,
  goodput, CPU seconds per service, median container CPU over the measured window).
- Processor, aggregator and sink log their consumer lanes and `max_batch` when ready; the harness keeps those
  lines with each run (`setup/service-ready.jsonl`).
- Controlled failpoint for failure studies: `SF_FAILPOINT=after_handle:N` makes a consumer service exit after its
  Nth successful handler attempt, before the batch's offsets are marked complete (`internal/failpoint`).
- Workload late events (`-late-rate`, `-late-by`, `-late-after`): valid events far behind the stream, never
  resent as duplicates. `streamforge load -events` writes every attempted event with its tenant, kind and outcome.
- `scripts/bench/oracle.py`: an independent event-time oracle (Python standard library) that recomputes every
  tumbling window from the events file and compares it with the state store and the analytics projection
  through the query API, including final status, the revision rule and the accounting counts.
- Failure studies C–J (`scripts/bench/scenario.sh`, `scripts/bench/failcheck.py`): one fresh stack per
  scenario, faults at fixed offsets (failpoints, hard kills, a second group member, PostgreSQL and Kafka
  stopped), checks against the pre-registered plan, and a 1 s timeline per run. Results in
  `docs/benchmarks/failure-results.md`. G, D1–D3, C, F and J pass. E fails its oracle: no event was
  lost, but 132 on-time events were judged late after a partition stalled for the session timeout.
- `docs/architecture/state.md`: `out_of_order` + `allowed_lateness` must cover the longest upstream
  partition stall, as study E measured.
- Container image (`Dockerfile`): static binary on `scratch`, pinned builder, non-root `65532:65532`, needs
  no writable path; `streamforge health` gives it a health check without a shell.
- Compose profiles `app` (the five services as hardened containers, secrets as files) and `observability`
  (Prometheus and Grafana from the generated configuration and dashboards); `scripts/dev/compose-smoke.sh`
  runs all four profiles in an isolated project, loads them and checks accounting, targets and Grafana.
- Helm chart `deploy/helm/streamforge` with a values schema that refuses unsafe settings, and
  `scripts/dev/helm-check.sh` (lint, template, kubeconform from pinned images; no cluster).
- Jenkins: protobuf consistency, oracle tests, a JSON test report, a bounded native demo with accounting
  checks (`scripts/test/demo-check.sh`), the image, compose-smoke and Helm stages, history secret scan,
  and an asset-manifest check; stages that cannot run here fail as `NOT RUN`. See `docs/ci/jenkins.md`.
- Grafana screenshots of the provisioned dashboards from a compose demo run, recorded in
  `docs/assets/manifest.json` (`scripts/render/`).
- Deployment profiles A–E with measured resources: `docs/deploy/profiles.md`.
- Measured plots from committed evidence (`scripts/render/plots.py`): Study A latency against offered
  rate, and study D3's consumer lag through three hard kills; recorded in `docs/assets/manifest.json`.
- README rewritten around what was built and measured: architecture and crash-replay diagrams,
  narrowly stated guarantees, quickstart, one API example, study results, known limitations.
- Architecture overview, delivery semantics, concurrency, event time, storage model, threat model,
  benchmark methodology, local quickstart tutorial, API reference, and twelve decision records.
- Interview guide (`docs/interview/`) with topic pages and ten exercises; the deliberately broken
  exercise code builds only with `-tags exercise`.
- `scripts/test/doc_links.py`: relative links and heading anchors of every Markdown file are checked in
  `scripts/check.sh` and Jenkins.

### Changed (milestones 1-17)
- `streamforge_ingest_events_total{outcome="rejected"}` no longer includes broker refusals: they are
  `outcome="unavailable"` (retryable), so invalid input and service failures are told apart.
- Service logs write times in UTC.
- `workload.Spec.PayloadPadding` (unused) is replaced by `PadBytes`.
- Undecodable records in the aggregator (`invalid_normalized`) and the sink (`invalid_aggregate`) go to the
  restricted quarantine topic instead of the DLQ, like the processor's malformed envelopes: no tenant can be
  trusted for them.
- The analytics projection's database is configured with its own variables (`SF_ANALYTICS_POSTGRES_*`).
- Strict JSON decoding checks keys with a byte scanner instead of encoding/json's token stream (no allocation for
  plain keys); the old token walk stays as the fallback for malformed input and as the reference of a differential
  fuzz test (`FuzzCheckKeysMatches`). Interleaved microbenchmarks: envelope decoding -49%, admission -27..-29%,
  a 50-event REST batch -35%, a 500-record aggregator batch -42% (see `docs/benchmarks/results.md`).

### Fixed (milestones 1-17)
- PostgreSQL connections force custom plans (`plan_cache_mode=force_custom_plan`). On a fresh database the
  cached generic plan of the inbox lookup, built while the table was empty, compared every inbox row with
  every key until the first autoanalyze. In the compose smoke run, 35 lookups took 0.5–2.6 s and one
  aggregator transaction hit its 5 s timeout and was retried. With the setting there were none.
- Jenkins' optional ClickHouse stage called a script mode that does not exist; it now fails as `NOT RUN`.
- Kafka producer: `Produce` waited for every record's acknowledgement regardless of its context. With the
  broker stopped mid-request (failure study F), gateway requests outlived `publish_timeout` and held its
  in-flight slots. It now returns when the context ends, with unacknowledged records reported as ambiguous
  (`outcome_unknown`).
- `streamforge load` ramp and burst shapes: the next batch time came from the rate at the current batch, so a
  ramp from zero sent one batch and a burst could start up to one base-rate interval late. The schedule now
  integrates the rate. Steady runs were not affected.
- `analytics reconcile` read the state before the projection, so a pipeline running during reconciliation
  could be reported as divergence (`ahead`, `extra`); it now reads the projection first, and live progress
  shows up only as lag.

### Security (milestones 1-17)
- `golang.org/x/net` raised to v0.62.0 (from the version pulled in by gRPC) to clear govulncheck findings.
