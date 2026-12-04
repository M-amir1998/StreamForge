# Next steps

1. Milestone 13: observability (spec §21–§23). Covers:
   - Prometheus metrics on every service's admin listener (`/metrics`): ingress outcomes,
     request duration and size, publish failures and latency, consumer received/processed/
     duplicate/filtered/DLQ counts, commit latency and failures, stage duration, queue depth and
     oldest age, consumer lag (true end and committed offsets; unknown kept distinct), rebalances,
     DB retries, outbox pending and oldest age, sink batch size and flush latency, window state
     cardinality, watermark delay, late events, query duration, Go runtime. Low-cardinality labels
     only (no tenant, event or source IDs).
   - OpenTelemetry tracing for ingress, publish, consume/process, DB transaction, outbox, sink and
     query; W3C trace context through broker headers after size validation; batch span links with
     a bounded count; no-op exporter by default, bounded optional exporter; telemetry failures never
     block the data path.
   - slog fields: service, version, trace ID, safe reason codes; sampling of repetitive failures.
   - Grafana dashboards provisioned as JSON (Pipeline Overview, Stream Health, Processing,
     Event-Time Windows, Storage, Go Runtime, Reliability), SLO definitions and alert rules,
     runbooks per alert, a failure mode table, and an actual trace from a synthetic run.
   - Disk: Prometheus/Grafana images only if the reserve allows; otherwise validate metrics by
     scraping `/metrics` in tests and record the blocker.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
```
