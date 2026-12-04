# Next steps

1. Milestone 12: query API and replay tooling (spec §17–§19). Covers:
   - `serve query`: read-only REST with tenant authorization on every request (bearer tokens with
     the `query` scope):
     - latest window revisions, time series and a summary, from the analytics projection;
     - a direct state-store backend, labeled as such;
     - a typed allowlist of metrics, resolutions and filters;
     - keyset pagination with a deterministic tie breaker;
     - bounds on time range, rows, result bytes, duration and concurrency;
     - freshness and backend metadata;
     - an OpenAPI spec.
   - DLQ tooling: list and filter dead letters; dry-run replay by tenant, type, time range or IDs
     with max records and bytes; execution with an audit reason, a replay ID and lineage, into the
     raw topic (the pipeline's deduplication prevents double counting); an audit record on
     `sf.audit.v1`.
   - Reconciliation report per spec §18: accepted, filtered, dead-lettered, processed, pending and
     conflicting IDs at an observation cutoff with a settle time.
   - Retention for the projection (superseded provisional revisions) and the replay horizon.
   - Tests: cross-tenant access, SQL-injection inputs, boundary windows, late revisions, backend
     timeout, pagination stability, replay idempotency.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
```
