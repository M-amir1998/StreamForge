# Runbooks

One runbook per failure an alert or dashboard panel points to. Each has the same parts:

- **Alerts**: the rules that link here (`deploy/observability/prometheus/rules/streamforge.rules.yml`).
- **Impact**: what happens to data. The pipeline fails closed: a stage that cannot finish a batch
  retries it and stops committing that partition, so the backlog stays in Kafka (within retention).
- **Diagnose**, **Remediate** and **Verify**: commands, metrics and expected results.

Admin endpoints listen on loopback by default: ingest 9181, processor 9182, aggregator 9183, sink
9184, query 9185 (`/healthz`, `/readyz`, `/status`, `/metrics`, and `/debug/pprof/` with
`enable_pprof`). Logs are JSON on standard error. A record logged inside a span carries `trace_id`,
which leads to its spans when tracing is enabled ([observability](../architecture/observability.md)).

Thresholds are examples for the local profile, not measured limits; see [SLOs](../architecture/slo.md).

| Runbook | Alerts |
|---------|--------|
| [Service down or not ready](service-down.md) | StreamForgeTargetDown, StreamForgeNotReady |
| [Broker unavailable](broker-down.md) | StreamForgeBrokerUnavailable, StreamForgeIngestAvailabilityFastBurn, StreamForgeIngestAvailabilitySlowBurn, StreamForgeConsumerLagUnknown |
| [Consumer lag](consumer-lag.md) | StreamForgeConsumerLagHigh, StreamForgeProcessingLatencyHigh |
| [Slow or stalled sink](slow-sink.md) | StreamForgeSinkStalled |
| [Outbox backlog](outbox-backlog.md) | StreamForgeOutboxBacklog, StreamForgeOutboxParked |
| [Dead letters](dlq.md) | StreamForgeDeadLetterRate, StreamForgeDeadLetterPublishFailing |
| [Database failure](db-failure.md) | StreamForgeStateStoreErrors, StreamForgeDBPoolSaturated |
| [Restore and replay](restore-replay.md) | (procedure after a database restore or a dead-letter fix) |
| [High memory](high-memory.md) | StreamForgeHighMemory |
| [High error rate](high-error-rate.md) | StreamForgeAPIErrorRate, StreamForgeHandlerFailing |
| [Ingest overload](ingest-overload.md) | StreamForgeIngestLoadShedding |
| [Slow queries](slow-query.md) | StreamForgeSlowQueries |
| [Disk reserve](disk-reserve.md) | StreamForgeDiskReserve |
| [Telemetry probes](telemetry-probes.md) | StreamForgeTelemetryProbeFailing |
