# Observability

Every service exposes Prometheus metrics on its admin listener (`GET /metrics`, next to `/healthz`,
`/readyz` and `/status`), can record OpenTelemetry traces to a bounded local file, and writes JSON logs
correlated with those traces. Code: [internal/telemetry](../../internal/telemetry),
[internal/lifecycle/logging.go](../../internal/lifecycle/logging.go).

## Metrics

### Conventions

- **One registry per service.** Never the global default registry, so several services run in one process
  (the services test) without colliding.
- **One source of truth.** Counters are the components' own atomic `Stats`, read at scrape time. `/status`
  and `/metrics` cannot disagree, and the services test checks that they are equal after a run.
- **A scrape never touches Kafka or PostgreSQL.** Values that need a round trip come from background
  **probes**, which observe every `probe_interval` (default 15 s, `SF_PROBE_INTERVAL`), each observation
  bounded by 5 s. These values are consumer lag, the outbox backlog and the event-time state. The scrape
  serves the last observation with its age.
- **Unknown is not zero.**
  - A probe that never succeeded serves no values and no age.
  - Consumer lag is reported only when every partition's lag is known; `consumer_lag_known` says whether it
    is.
  - After a failed observation, the probe keeps serving the last values with `probe_up` 0 and a growing
    `probe_age_seconds`.
- **Labels come from closed sets only.**
  - Allowed: route patterns (never raw paths), outcomes, reason codes, configured topic and consumer-group
    names, stage names, status codes, gRPC method names.
  - Never: tenant IDs, event IDs, source IDs or tokens.
  - The services test fails on any label name outside an allowlist, or on a label value that contains the
    run's tenant ID or token.
- **Units.** Durations are seconds, sizes are bytes, counters end in `_total`.
  - Histograms (not summaries) carry latency, so quantiles aggregate across instances:
    `histogram_quantile(0.99, sum by (le) (rate(streamforge_http_request_duration_seconds_bucket[5m])))`.
  - p99 values of separate instances are never averaged.
- **Resets.** Counters reset when a process restarts; `rate()` and `increase()` handle that.

### Catalog

Every service also exports the Go runtime and process collectors (`go_*`, `process_*`).

**Every service**

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_build_info` | gauge | service, version | always 1 |
| `streamforge_ready` | gauge | — | 1 while the service reports ready |
| `streamforge_probe_up` | gauge | probe | 1 if the probe's last observation succeeded |
| `streamforge_probe_age_seconds` | gauge | probe | age of the values the probe serves (absent before the first success) |
| `streamforge_probe_failures_total` | counter | probe | failed observations |
| `streamforge_trace_spans_dropped_total` | counter | — | spans the trace file exporter did not write because the file reached `trace_max_bytes` |
| `streamforge_disk_free_bytes` | gauge (probe) | — | free bytes available to the service on the filesystem of `disk_path` (only with `disk_path` set) |
| `streamforge_disk_total_bytes` | gauge (probe) | — | size of that filesystem |
| `streamforge_disk_reserve_bytes` | gauge | — | `disk_reserve_bytes` (default 30 GiB): free space below it raises `StreamForgeDiskReserve` |

**HTTP and gRPC APIs** (ingest and query)

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_http_requests_total` | counter | server, route, code | requests by ServeMux pattern (`unmatched` otherwise) and status code |
| `streamforge_http_request_duration_seconds` | histogram | server, route | request duration (the query API's latency) |
| `streamforge_http_request_size_bytes` | histogram | server, route | body bytes read |
| `streamforge_http_response_size_bytes` | histogram | server, route | body bytes written |
| `streamforge_http_requests_in_flight` | gauge | server | requests being served |
| `streamforge_grpc_requests_total` | counter | method, code | gRPC requests by method and status code, including refused authentication |
| `streamforge_grpc_request_duration_seconds` | histogram | method | gRPC request duration |

**Ingest**

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_ingest_events_total` | counter | outcome | `accepted` (acknowledged by the broker), `rejected` (invalid or too large), `unavailable` (the broker refused the write before it happened; retryable), `unknown` (publication ambiguous) |
| `streamforge_ingest_requests_refused_total` | counter | reason | `rate_limited`, `overloaded` (in-flight bound), `backpressured` (producer buffer near capacity) |
| `streamforge_ingest_in_flight_requests` | gauge | — | admitted requests not yet answered |
| `streamforge_ingest_in_flight_capacity` | gauge | — | the bound (`max_in_flight`) |

**Broker producer** (every service that publishes)

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_broker_produce_records_total` | counter | topic, outcome | records by topic and outcome: `ok`, `error`, `ambiguous` (may have been written) |
| `streamforge_broker_produce_duration_seconds` | histogram | outcome | duration of a produce call until every record is acknowledged or failed |

**Consumer runtime** (processor, aggregator, sink; `group` is the configured consumer group)

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_consumer_events_total` | counter | group, event | polled, dispatched, handled; duplicate and not_owned records dropped; handler_error, retry; commit, commit_error; pause, resume; assigned, revoked, lost; drain_timeout; session_start_error; fenced_session, fenced_record |
| `streamforge_consumer_handle_duration_seconds` | histogram | group, outcome | one handler attempt over a batch: the stage's processing with its transaction and publishes (the sink's flush latency) |
| `streamforge_consumer_batch_records` | histogram | group | records per handler attempt (the sink's batch size) |
| `streamforge_consumer_commit_duration_seconds` | histogram | group, outcome | one offset commit call |
| `streamforge_consumer_queued_records` | gauge | group | records polled but not yet committable, all partitions (queue depth) |
| `streamforge_consumer_oldest_queued_seconds` | gauge | group | age of the oldest queued record (0 if none) |
| `streamforge_consumer_partitions` | gauge | group, state | `assigned`, `paused` (high watermark reached), `failing` (handler retrying) |
| `streamforge_consumer_lag_records` | gauge (probe) | group, topic | end offsets minus committed offsets, all partitions; absent when any partition is unknown |
| `streamforge_consumer_lag_known` | gauge (probe) | group, topic | 1 if every partition's lag is known |
| `streamforge_consumer_lag_partitions` | gauge (probe) | group, topic | partitions of the input topic |

**Processor**

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_processor_records_received_total` | counter | — | raw records received |
| `streamforge_processor_records_total` | counter | outcome | `accepted`, `filtered`, `rejected`, `dead_lettered`, `quarantined` |
| `streamforge_processor_output_rejected_total` | counter | — | effects the broker refused permanently (dead-lettered instead) |
| `streamforge_processor_publish_failures_total` | counter | — | effect publications not acknowledged (the batch is retried) |

**Aggregator and outbox relay**

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_aggregator_records_received_total` | counter | — | normalized records received |
| `streamforge_aggregator_events_total` | counter | outcome | `applied`, `duplicate`, `conflict`, `invalid`, `future_event_time`, `late`, `state_rejected` |
| `streamforge_aggregator_late_window_updates_dropped_total` | counter | — | window updates skipped because the window was final |
| `streamforge_aggregator_windows_finalized_total` | counter | — | windows finalized |
| `streamforge_aggregator_errors_total` | counter | kind | batch failures: `store`, `dlq`, `fenced`, `limit`, `outbox_full`, `ownership` |
| `streamforge_aggregator_sessions_total` | counter | — | partition ownership sessions started |
| `streamforge_aggregator_ingest_to_commit_seconds` | histogram | — | commit wall clock minus the gateway's `received_at`, once per contribution with a durable result (applied or already applied; redeliveries included; conflicts and late events excluded) |
| `streamforge_aggregator_ingest_clock_skew_total` | counter | — | contributions whose `received_at` was after the aggregator's commit clock (not observed as latency) |
| `streamforge_outbox_rows_written_total` | counter | — | window revisions written to the outbox |
| `streamforge_outbox_relay_cycles_total` | counter | — | relay cycles |
| `streamforge_outbox_relay_rows_total` | counter | event | `claimed`, `published`, `parked`, `pruned` |
| `streamforge_outbox_relay_errors_total` | counter | kind | `produce`, `mark`, `store` |
| `streamforge_outbox_pending_rows` | gauge (probe) | — | unpublished rows, parked ones included |
| `streamforge_outbox_parked_rows` | gauge (probe) | — | rows the broker refused permanently |
| `streamforge_outbox_oldest_pending_seconds` | gauge (probe) | — | age of the oldest unpublished row (0 when none is pending) |
| `streamforge_window_state_open` | gauge (probe) | stage | open windows (window state cardinality) |
| `streamforge_eventtime_streams` | gauge (probe) | stage, state | event-time streams (partition × tenant): `all`, `with_open_windows` |
| `streamforge_eventtime_lag_seconds` | gauge (probe) | stage | wall clock minus the oldest maximum event time among streams with open windows (absent when none) |

`eventtime_lag_seconds` is how far event time trails real time for the slowest stream that still holds
windows open. It serves as the watermark delay against live traffic. With replayed or historical
synthetic data it is large by construction.

**Sink and projection**

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_sink_records_received_total` | counter | — | aggregate records received |
| `streamforge_sink_revisions_total` | counter | outcome | `inserted`, `duplicate`, `invalid`, `divergent` |
| `streamforge_sink_errors_total` | counter | kind | `store`, `dlq` |
| `streamforge_projection_pruned_revisions_total` | counter | — | superseded revisions deleted |
| `streamforge_projection_prune_errors_total` | counter | — | failed prune rounds |

**PostgreSQL pools** (aggregator: `state`; sink: `projection`; query: both), read from pgxpool's
in-memory statistics at scrape time

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_db_pool_connections` | gauge | pool, state | `acquired`, `idle`, `constructing` |
| `streamforge_db_pool_max_connections` | gauge | pool | configured maximum |
| `streamforge_db_pool_acquires_total` | counter | pool | successful acquisitions |
| `streamforge_db_pool_empty_acquires_total` | counter | pool | acquisitions that waited because no idle connection was available |
| `streamforge_db_pool_empty_acquire_wait_seconds_total` | counter | pool | total time acquisitions waited |
| `streamforge_db_pool_canceled_acquires_total` | counter | pool | acquisitions canceled by their context while waiting |

**Query**

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `streamforge_query_requests_total` | counter | result | `ok`, `client_error`, `unauthorized`, `overloaded`, `timeout`, `backend_error`, `too_large` |

### Not measured

The spec's list of suggested metrics includes some that are not exported:

- **Rebalance duration.** Rebalances are counted (`assigned`, `revoked`, `lost`), not timed.
- **Database transaction retries.** The services do not retry a transaction in place: a failed batch is
  retried by the consumer runtime (`consumer_events_total{event="retry"}`) and counted by kind
  (`aggregator_errors_total{kind="store"}`, `sink_errors_total{kind="store"}`).
- **Per-partition metrics.** None are exported. `/status` lists each partition session.

## Dashboards and alerts

[internal/obsgen](../../internal/obsgen) defines the dashboards, rules and scrape configuration as Go
data and renders them into [deploy/observability](../../deploy/observability):

| File | Content |
|------|---------|
| `prometheus/prometheus.yml` | one job per service, `streamforge-<service>`, targets from `targets/*-<service>.json` |
| `prometheus/targets/local-<service>.json` | the local profile's loopback admin ports, labelled `traffic="synthetic"`, `profile="local"` |
| `prometheus/rules/streamforge.rules.yml` | SLO recording rules and the alerts of [SLOs](slo.md), each with a `runbook_url` |
| `grafana/provisioning/` | the Prometheus data source and the dashboard provider |
| `grafana/dashboards/*.json` | Pipeline Overview, Stream Health, Processing, Event-Time Windows, Storage, Go Runtime, Reliability |

- **Job names are a contract.** Only `streamforge_build_info` carries a `service` label, so dashboards
  and rules select services by `job`. A deployment profile must keep the job names.
- **Synthetic versus real traffic.** Every target carries a `traffic` label (`synthetic` in all
  local profiles). Every dashboard query filters on the `traffic` variable, and the recording rules
  keep it, so synthetic and real traffic never share a series.
- **Quantiles** are computed with `histogram_quantile` over `sum by (le, …)` of the bucket rates,
  never by averaging quantiles across instances.
- **Panels** carry units, a description, and a link to their runbook ([docs/runbooks](../runbooks/README.md)).

Regenerate after changing a definition:
`go test ./internal/obsgen -run TestGeneratedFilesAreCurrent -update`.

`internal/obsgen` tests check that:

- the committed files equal the rendering;
- every runbook link resolves;
- dashboards are valid JSON with unique UIDs and non-overlapping panels;
- every query filters on traffic.

The services integration test checks that every metric and every label used by a dashboard or rule
is exposed by the five real services. Its mutation checks are a misspelled metric and a label the
metric does not have; both fail it.

`scripts/test/promtool.sh` runs `promtool` from the pinned Prometheus image (`prom/prometheus:v3.13.5`,
no network). It checks:

- the scrape configuration;
- the rules, with `--lint=all`;
- every dashboard and rule expression, parsed by Prometheus itself as recording rules (125
  expressions);
- the alert unit tests in `prometheus/rules/streamforge.rules.test.yml`.

The alert unit tests use synthetic input series:

- **fast burn:** pages, and its availability ratio is 0.5 with half the eligible events failed;
- **invalid input:** burns no budget, with a ratio of 1;
- **sink:** stalled pages, slow does not;
- **lag:** unknown lag alerts on its own;
- **disk:** below the reserve pages;
- **target down:** pages after 2 minutes, not before.

Mutation checks on the recording rules both fail the tests: counting `rejected` as eligible, and
counting it as failed.

**Not verified: rendering.** Grafana has not been run against these files, so dashboard screenshots
are **pending**. Free disk was below the project's 30 GiB reserve for most of this milestone. The
deployment profiles (milestone 16) start Prometheus and Grafana.

**Screenshots from actual metrics** (once the images fit the disk budget):

1. Start Kafka and PostgreSQL (`docker compose up -d`) and the five services with their
   `configs/local/*.json`.
2. Start Prometheus with `deploy/observability/prometheus/prometheus.yml`, able to reach the loopback
   admin ports, and Grafana with `deploy/observability/grafana/provisioning` and the dashboards
   mounted at `/var/lib/grafana/dashboards/streamforge`.
3. Drive a recorded synthetic workload: `streamforge send` with a seed and an outcome file.
4. Capture each dashboard with the time range of the run. Every screenshot is labelled
   **synthetic workload**, with the workload command, seed and commit
   (`docs/assets/manifest.json`, milestone 17).

## Traces

Tracing is off by default (`trace_exporter: none`, a no-op provider: no span is created or allocated).
`trace_exporter: file` writes spans as JSON lines (the OpenTelemetry stdout exporter format) to
`trace_file`, batched (queue 2048, batches of 256, flushed every second and at shutdown). The file is
bounded by `trace_max_bytes` (default 64 MiB, at most 1 GiB): once a span would exceed it, that span and
every later one is dropped whole and counted in `streamforge_trace_spans_dropped_total`. There is no
network exporter: nothing leaves the host.

| Setting | Env | Default | Range |
|---------|-----|---------|-------|
| `trace_exporter` | `SF_TRACE_EXPORTER` | `none` | `none`, `file` |
| `trace_file` | `SF_TRACE_FILE` | — | required with `file` |
| `trace_max_bytes` | `SF_TRACE_MAX_BYTES` | 64 MiB | 1 B to 1 GiB |
| `trace_sample_ratio` | `SF_TRACE_SAMPLE_RATIO` | 1 | (0, 1] |

**Span model.** A stage handles batches of records from many requests, so a stage span is never a child
of an upstream span. Each one starts a new trace and **links** to the spans that produced its records:

| Span | Kind | Where | Links to |
|------|------|-------|----------|
| `POST /v1/events/batch` (route pattern) | server | ingest HTTP API | the client's `traceparent`, if valid |
| `/streamforge.v1.IngestService/...` | server | ingest gRPC API | the client's `traceparent` metadata, if valid |
| `processor process` | consumer | one handler attempt on a batch from `sf.raw.v1` | the ingest request spans |
| `aggregator process` | consumer | one handler attempt on a batch from `sf.normalized.v1` | the processor batch spans |
| `outbox publish` | producer | one relay publication of claimed outbox rows | — (a window revision aggregates many events) |
| `sink process` | consumer | one handler attempt on a batch from `sf.aggregates.v1` | the outbox publications |
| `GET /v1/analytics/...` (route pattern) | server | query API | the client's `traceparent`, if valid |
| `db <VERB>` | client | one PostgreSQL statement | child of the span it runs in |

- **Propagation.** The instrumented producer writes the current span context into each record's
  `traceparent` header (W3C trace context), replacing a header the record already carries. The event
  envelope keeps the client's own `traceparent` field for the record's lineage; it is not part of the
  semantic hash. A DLQ record stores the original value, not the headers; replay builds new headers
  for the records it publishes.
- **Links are bounded.** A stage span links to at most 32 distinct producing spans (in record order);
  the number of distinct spans it could not link is `streamforge.links_dropped`.
- **Retries are separate spans.** Each handler attempt is its own span, ending with the attempt's
  error status; the retry log line carries that span's IDs.
- **Server spans never adopt the client's trace.** A client's `traceparent` becomes a link, not the
  parent, so a client cannot choose the trace ID or force sampling.
- **Sampling.** `ParentBased(TraceIDRatioBased(trace_sample_ratio))` for new traces, except that a
  consumer span is sampled when any producing span it links to was sampled, so a sampled request is
  followed through every stage. Server spans ignore the client's sampled flag.
- **Statements.** `db` spans exist only inside a recorded span (probes, migrations and background
  queries create none). They record the statement's first keyword and rows affected, never the SQL
  arguments.
- **Bounded attributes.** At most 32 attributes, 8 events and 32 links per span; attribute values at
  most 512 bytes; error descriptions at most 300 characters. Attributes never include tenant IDs, event
  IDs, tokens or statement arguments.

## Logs

Every service writes JSON records to standard error with `service` and `version` on each record
(`log_level`, default `info`). A record logged with a context carrying a span gets `trace_id` and
`span_id`: request errors in the ingest and query APIs and handler retries in the consumer runtime are
logged that way, so a log line leads to its trace.

Warnings and errors are limited per message: at most `log_repeat_limit` (`SF_LOG_REPEAT_LIMIT`,
default 20, 0 for unlimited) records with the same level and message per minute. The first record
of that message in a later minute carries `suppressed`, the number dropped. At most 1024 distinct
messages are tracked per minute; further ones share one budget. Info and debug records are never
limited.

Secrets are read from `*_FILE` paths, and the services do not log configuration values, request headers
or statement arguments. The services test below checks that neither bearer token nor the database
password appears in any log record or span.

## Evidence

- `internal/telemetry` unit tests:
  - counters read the atomics live;
  - two registries coexist;
  - a lag probe never reports an unknown lag as a value, and keeps its last values with `probe_up` 0 and
    a growing age after a failure;
  - outbox and event-time probes;
  - HTTP labels are route patterns, never raw paths;
  - the producer wrapper counts outcomes and keeps buffer reporting.
  - Mutation checks: reporting the lag sum when a partition is unknown, and labelling by raw path, both
    fail the tests.
- `TestIngestProcessorAggregatorKafkaPostgres` (Kafka and PostgreSQL, the five real services) scrapes
  every `/metrics` after the run:
  - the exposition parses;
  - ingest counts the 60 accepted events, the 2 batch requests (`202`) and 60 records produced to
    `sf.raw.v1`;
  - processor, aggregator and sink counters equal their `/status` numbers;
  - the lag probes report 0 with `consumer_lag_known` 1 for all three groups;
  - the outbox probe reports 0 pending;
  - the query API counts 4 requests by route;
  - no label name is outside the allowlist, and no label value contains the tenant or the token;
  - every `streamforge_*` family exposed is described in this document.
  - Mutation check: wiring `aggregator_events_total{outcome="applied"}` to the received counter fails it.
- `internal/telemetry` tracing tests:
  - record headers carry the producing span and the caller's header slice is not modified;
  - malformed, oversized and all-zero `traceparent` values are ignored;
  - a consumer span is a new root with at most 32 deduplicated links and the error status of its attempt;
  - linked-sampled consumer spans are recorded at ratio 0, while a client's sampled flag records nothing;
  - HTTP spans link the client trace without adopting it, and the route label survives;
  - `db` spans are created only inside a span and never record arguments;
  - the trace file stays under its bound, and written plus dropped spans equal created spans.
  - Mutation checks: removing the consumer-kind check from the sampler, never sampling by link, and
    removing the file bound each fail the tests.
- `TestHandlerFailureLogCarriesTheAttemptSpan` runs the real consumer runtime on the in-memory broker
  with a handler that fails once. The retry log record carries the trace and span IDs of the failed
  attempt's span, and both attempt spans link to the producing span. Mutation check: logging the retry
  with the runtime's outer context fails it. Recorded example (log record and spans of one run):
  [docs/evidence/trace-log-correlation.txt](../evidence/trace-log-correlation.txt).
- `internal/lifecycle` tests: `trace_id`/`span_id` only with a span; times in UTC; the repeat limiter passes 3 of 10
  repeats per message and reports `suppressed` 7 once in the next window; info is never limited; the
  tracked keys stay bounded.
- `TestIngestProcessorAggregatorKafkaPostgres` also runs the five services with JSON loggers into one
  buffer and the trace file exporter, using random bearer tokens (48 hex characters each):
  - every log record is JSON from a known service;
  - no log line and no span contains either token or the database password, and no span contains the
    tenant;
  - the two ingest request spans are both linked from processor spans;
  - every aggregator link that resolves to a span of this run resolves to a processor batch span, and
    at least one does (the topics are shared between runs, so records from earlier runs link to spans
    in those runs' files);
  - likewise every sink link resolves to an outbox publication;
  - the refused gRPC call's span links to the client's `traceparent` and is not part of its trace;
  - every stage span is a new root;
  - `db` spans run inside aggregator batches, sink batches and query requests.
  - Mutation check: not writing `traceparent` into produced records fails it (processor spans link to no
    span of the run).
  - Recorded summary with one chain of IDs (ingest request → processor batch → aggregator batch and its
    statements; outbox publication → sink batch):
    [docs/evidence/trace-summary.txt](../evidence/trace-summary.txt).
- The same test enables gRPC (one call with an unknown token, refused as `Unauthenticated`) and
  `disk_path` on every service, scrapes all five, and checks every metric and label of the 125
  dashboard and rule expressions against what they expose (see [Dashboards and alerts](#dashboards-and-alerts)).
