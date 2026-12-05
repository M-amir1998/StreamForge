# Observability

Every service exposes Prometheus metrics on its admin listener (`GET /metrics`, next to `/healthz`,
`/readyz` and `/status`). Code: [internal/telemetry](../../internal/telemetry).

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
| `streamforge_ingest_events_total` | counter | outcome | `accepted` (acknowledged by the broker), `rejected` (invalid), `unknown` (publication ambiguous) |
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
