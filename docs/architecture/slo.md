# SLOs and reliability model

This page defines what StreamForge measures as service levels, the **example** targets of the local
profile, the alerts that guard them, and how each dependency fails.

The targets are objectives to alert against. They are not measured achievements: nothing here has
been run long enough to claim them, and a single-machine local stack cannot support availability
claims such as 99.99%. The milestone 14 benchmark reports record what was actually measured.

Rules and dashboards are generated from [internal/obsgen](../../internal/obsgen) into
[deploy/observability](../../deploy/observability). A test checks that every metric and label they
use is exposed by the real services ([observability](observability.md#dashboards-and-alerts)).

## Service-level indicators

| SLI | Definition | Source | Example objective (local) |
|-----|------------|--------|---------------------------|
| Ingest availability | accepted ÷ (accepted + unavailable + unknown) events | `streamforge_ingest_events_total` | 99% of eligible events over the window |
| Processing latency | aggregator commit time − gateway `received_at`, per contribution with a durable result | `streamforge_aggregator_ingest_to_commit_seconds` | p95 below 30 s |
| Analytics freshness | age of the oldest unpublished window revision, and the sink's lag | `streamforge_outbox_oldest_pending_seconds`, `streamforge_consumer_lag_records` (sink group) | oldest pending below 2 min |
| Bounded queues | queued records stay under the configured bounds under load | `streamforge_consumer_queued_records`, `streamforge_ingest_in_flight_requests` | never above `high_watermark` × partitions and `max_in_flight` |
| Accepted-event loss | accepted IDs neither processed nor dead-lettered after a drain | `streamforge accounting` (finite fixtures only) | zero unexplained in a finite test after drain |

**Ingest availability, precisely.**

- **Eligible events:** accepted, `unavailable` (the broker refused the write before it happened) and
  `unknown` (the outcome is ambiguous).
- **Bad events:** `unavailable` and `unknown`. The client recovers both by retrying with the same
  `event_id`, but the service did not deliver.
- **Excluded:** invalid input (`rejected`: malformed, schema, too large) and requests refused by the
  tenant's own rate limit.
- **Overload semantics.** Requests refused under overload (`overloaded`: the in-flight bound;
  `backpressured`: the producer buffer) are deliberate load shedding. They are counted per request
  (`streamforge_ingest_requests_refused_total`), not per event, and are **not** in the ratio. They
  have their own indicator and alert (`StreamForgeIngestLoadShedding`). Counting shed load as
  failure would push operators to admit work the system cannot carry.
- **Scope.** The ratio covers HTTP and gRPC alike: the counter is per event, after decoding.
  Requests that fail before decoding (500, authentication) are visible in
  `streamforge_http_requests_total` and `streamforge_grpc_requests_total`, not in this ratio.

**Processing latency, precisely.** The two timestamps come from two hosts' wall clocks (the
gateway's `received_at`, the aggregator's commit time), so the value includes their skew. A negative
difference is counted in `streamforge_aggregator_ingest_clock_skew_total` and not observed. A
redelivered event, after a crash or a rebalance, is observed again when its batch commits. Its
latency then honestly includes the redelivery. Conflicting and late events are dead-lettered, not
processed, so they are excluded and reported by the dead-letter metrics. Stage durations measured
with the monotonic clock are in `streamforge_consumer_handle_duration_seconds`.

**Freshness, precisely.** The projection's lag behind the authoritative state is the relay's lag
plus the sink's lag ([analytics](analytics.md)). Aggregate records carry no state commit time, so
end-to-end freshness is not a single metric. The two parts are alerted separately:

- outbox oldest pending age (`StreamForgeOutboxBacklog`);
- sink stalled with lag (`StreamForgeSinkStalled`).

`streamforge analytics reconcile` measures the actual difference window by window.

**Loss.** No metric can prove that nothing was lost. The accounting report does, for a finite
synthetic fixture: every accepted ID is looked up in the inbox and the dead letters after the lag
reaches zero ([replay and accounting](replay.md)).

## Windows and error budget

Example objective: 99% ingest availability, an error budget of 1% of eligible events.
Recording rules compute the failed ratio over 5 min, 30 min, 1 h and 6 h, per `traffic` value
(synthetic and real traffic never share a series). The **burn rate** is the failed ratio divided
by the budget: 1 spends exactly the budget over the SLO period.

| Alert | Condition | Meaning |
|-------|-----------|---------|
| `StreamForgeIngestAvailabilityFastBurn` (page) | burn > 14.4 over 1 h **and** 5 min, for 2 min | 2% of a 30-day budget in an hour |
| `StreamForgeIngestAvailabilitySlowBurn` (ticket) | burn > 6 over 6 h **and** 30 min, for 15 min | 5% of a 30-day budget in six hours |

The short window makes an alert stop soon after the burn stops.

## Alert thresholds

Every alert links to its runbook. Thresholds are examples for the local profile. Alerts on values
from background probes are paired with `StreamForgeTelemetryProbeFailing`: an unknown value is absent,
never 0, so it silences its own alert.

| Alert | Severity | Condition (for) | Runbook |
|-------|----------|-----------------|---------|
| `StreamForgeTargetDown` | page | scrape fails (2 min) | [service down](../runbooks/service-down.md) |
| `StreamForgeNotReady` | page | `/readyz` fails (5 min) | [service down](../runbooks/service-down.md) |
| `StreamForgeTelemetryProbeFailing` | ticket | probe failing or values older than 5 min (10 min) | [telemetry probes](../runbooks/telemetry-probes.md) |
| `StreamForgeBrokerUnavailable` | page | every produce failed or ambiguous (2 min) | [broker down](../runbooks/broker-down.md) |
| `StreamForgeIngestAvailabilityFastBurn` | page | see above | [broker down](../runbooks/broker-down.md) |
| `StreamForgeIngestAvailabilitySlowBurn` | ticket | see above | [broker down](../runbooks/broker-down.md) |
| `StreamForgeIngestLoadShedding` | ticket | > 1 request/s refused as overloaded or backpressured (10 min) | [ingest overload](../runbooks/ingest-overload.md) |
| `StreamForgeConsumerLagHigh` | ticket | lag > 10000 records (10 min) | [consumer lag](../runbooks/consumer-lag.md) |
| `StreamForgeConsumerLagUnknown` | ticket | some partition's lag unreadable (10 min) | [broker down](../runbooks/broker-down.md) |
| `StreamForgeHandlerFailing` | page | a partition failing and its oldest record > 5 min old (5 min) | [high error rate](../runbooks/high-error-rate.md) |
| `StreamForgeSinkStalled` | page | sink lag > 0 and nothing handled in 10 min (10 min) | [slow sink](../runbooks/slow-sink.md) |
| `StreamForgeProcessingLatencyHigh` | ticket | p95 ingest-to-commit > 30 s (10 min) | [consumer lag](../runbooks/consumer-lag.md) |
| `StreamForgeOutboxBacklog` | page | oldest unpublished revision > 2 min (5 min) | [outbox backlog](../runbooks/outbox-backlog.md) |
| `StreamForgeOutboxParked` | ticket | parked rows > 0 (5 min) | [outbox backlog](../runbooks/outbox-backlog.md) |
| `StreamForgeAPIErrorRate` | page | > 5% of an API's requests answer 5xx (5 min) | [high error rate](../runbooks/high-error-rate.md) |
| `StreamForgeStateStoreErrors` | page | aggregator or sink store errors (5 min) | [database failure](../runbooks/db-failure.md) |
| `StreamForgeDBPoolSaturated` | ticket | > 0.5 s waited per second for connections (10 min) | [database failure](../runbooks/db-failure.md) |
| `StreamForgeDeadLetterRate` | ticket | > 0.1 records/s dead-lettered or quarantined (10 min) | [dead letters](../runbooks/dlq.md) |
| `StreamForgeDeadLetterPublishFailing` | page | DLQ publication failing (5 min) | [dead letters](../runbooks/dlq.md) |
| `StreamForgeSlowQueries` | ticket | query API p95 > 1 s (10 min) | [slow queries](../runbooks/slow-query.md) |
| `StreamForgeDiskReserve` | page | free disk below `disk_reserve_bytes` (5 min) | [disk reserve](../runbooks/disk-reserve.md) |
| `StreamForgeHighMemory` | ticket | heap in use > 512 MiB (10 min) | [high memory](../runbooks/high-memory.md) |

**Not alertable:**

- DLQ age: no metric tracks the oldest unreplayed dead letter; `streamforge dlq list` shows the
  first and last failure times;
- end-to-end freshness;
- loss.

## Service dependency graph

There are no synchronous calls between services in the pipeline. Each arrow is a dependency on a
store or the broker, and a service fails closed when its dependency is down.

```mermaid
flowchart LR
  client([clients]) -->|HTTP / gRPC| ingest
  ingest -->|produce sf.raw.v1| kafka[(Kafka)]
  kafka -->|sf.raw.v1| processor
  processor -->|sf.normalized.v1, DLQ, quarantine| kafka
  kafka -->|sf.normalized.v1| aggregator
  aggregator -->|inbox, windows, outbox: one transaction| state[(PostgreSQL state)]
  aggregator -->|relay: sf.aggregates.v1| kafka
  kafka -->|sf.aggregates.v1| sink
  sink -->|revisions| projection[(PostgreSQL projection)]
  query -->|backend=state| state
  query -->|backend=projection| projection
  reader([API readers]) -->|HTTP| query
  prometheus([Prometheus]) -.->|scrape /metrics| ingest & processor & aggregator & sink & query
```

## Failure modes

The pipeline's correctness claim is narrow: at-least-once delivery with idempotent durable aggregation
effects, within topic retention and the documented ownership and transaction assumptions
([reliability](reliability.md), [state](state.md)). The local stack has one broker and one database
node: losing either one's disk loses data. Replication is not part of the local profile.

| Failure | Observable symptom | Data impact | Recovery | Verification |
|---------|--------------------|-------------|----------|--------------|
| Broker unavailable | ingest 503 `broker_unavailable` / 504 `outcome_unknown`; produce errors; lag unknown | none accepted is lost; unknown outcomes are retried by clients with the same IDs and deduplicated | restore the broker; services reconnect | produce ok, lag known, lag drains; accounting zero loss on a fixture |
| Ingest process crash | target down; clients see connection errors | in-flight requests unanswered; clients still hold their events | restart | clients' retries are accepted; accounting |
| Processor, aggregator or sink crash | target down; lag grows | uncommitted work is redone after restart; the inbox and idempotent inserts absorb duplicates | restart (any member of the group takes over) | lag drains; aggregator `duplicate` outcomes during redelivery |
| Rebalance during work | assigned/revoked/lost events; fenced sessions | a revoked partition drains and commits within `drain_timeout`; a lost one is redone by its new owner; stale owners are fenced at commit | automatic | `consumer_partitions` stable, no `ownership` errors |
| State database unavailable | aggregator store errors; outbox and watermark probes failing | none: the batch transaction does not commit, offsets do not advance | restore the database | store errors stop, lag drains, reconcile reports only lag |
| State database restored from an older backup | reconcile reports `ahead` windows | events since the backup are re-read from Kafka after the offset reset (within retention) | [restore and replay](../runbooks/restore-replay.md) | reconcile; accounting on a fixture |
| Projection database unavailable | sink store errors; sink stalled | the projection is stale; the state is current (`backend=state`) | restore the database | sink lag drains; `analytics reconcile -strict` |
| Relay down or broker refusing revisions | outbox backlog grows; `outbox_full` at `max_pending_outbox` | revisions wait in the outbox; partitions pause at the bound instead of dropping results | restore the broker or start a relay; parked rows need an operator | oldest pending falls |
| Slow sink | handler latency up; sink lag; pauses | none; freshness degrades | fix the projection database load | sink lag drains |
| Poison or invalid records | dead-letter rate; processor `dead_lettered`, aggregator `invalid`/`late`/`conflict` | the event is excluded until replayed; nothing else blocks | fix the cause, then `dlq replay -execute` | dead letters replayed once (inbox dedup) |
| DLQ unavailable | `kind="dlq"` errors; handler failing | the stage fails closed; nothing is committed past the record | restore the broker | errors stop, lag drains |
| Ingest overload | 429 refusals (`overloaded`, `backpressured`) with Retry-After | refused requests were never accepted; clients retry | reduce load or add capacity; fix a slow broker | refusals stop |
| Disk full | disk reserve alert; broker or database errors | the stores stop accepting writes, so every stage fails closed | free space (`storage clean`); retention | free disk above the reserve; stores healthy |
| Telemetry failure (probe, trace file) | `probe_up` 0; spans dropped | none on data; alerts that depend on the probe cannot fire | fix the probe's dependency; raise `trace_max_bytes` | probe up |
| Clock skew between gateway and aggregator | `ingest_clock_skew_total` grows; latency SLI distorted | none; `future_event_time` dead letters if event clocks run ahead | synchronise clocks (NTP) | skew counter flat |
| Retention shorter than an outage | accounting reports `unaccounted` IDs after the drain | events expired from the topic before they were handled are lost | none after the fact: size retention above the longest tolerated outage | accounting on fixtures |
