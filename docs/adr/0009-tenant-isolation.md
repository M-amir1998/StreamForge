# ADR 0009: Tenant from the token, tenant in every key

## Status

Accepted (milestones 4 to 13).

## Context

Several tenants share one gateway, one set of topics and one database. A tenant must not be able to write as
another tenant, read another tenant's results, or make another tenant's data wrong. One tenant's traffic
should not take capacity from the others at the edge.

## Decision

- **Identity:** each bearer token maps to exactly one tenant and a set of scopes (`ingest`, `query`, `admin`).
  Services store only SHA-256 hashes of tokens (`internal/auth`).
- **The tenant comes from the token, never from the request.** A body `tenant_id` must match or the event is
  rejected (`tenant_mismatch`). The query API has no tenant parameter.
- **The tenant is part of every key:** the event identity `(tenant, event_id)`, the default partition key, the
  semantic hash, every inbox, window and watermark key, the aggregate record key, and the query cursor's
  fingerprint.
- **Watermarks are per (partition, tenant)**, so one tenant's clock cannot make another tenant's events late
  ([ADR 0007](0007-event-time-watermarks-and-lateness.md)).
- **Records without a trustworthy tenant** go to the restricted quarantine topic and are never attributed to
  any tenant.
- **Per-tenant token buckets** at the gateway, plus a global bucket.
- **Operator tools are tenant-bound:** an admin token lists and replays only its own tenant's dead letters.
- **Telemetry never carries tenant IDs** in metric labels or span attributes ([observability](../architecture/observability.md)).

## Alternatives considered

- **Tenant from a header or the body.** Rejected: any client could claim any tenant. Tests send a spoofed
  `tenant_id` and the same event IDs under two tenants.
- **Topics, partitions or databases per tenant.** Not done: it multiplies resources on one host. The
  consequence is shared partitions (below).
- **Per-tenant scheduling inside consumers** (round robin, deficit round robin). Not implemented
  ([ADR 0008](0008-backpressure-and-admission.md)).
- **Tenant as a metric label.** Rejected: unbounded label cardinality, and tenant names in a monitoring system.

## Consequences

- Failure study J (tenant limit 1,000/s): `tenant-a` sent 3,000/s and was held at 1,000/s; `tenant-b` at
  300/s had all 10,500 events accepted with p99 108.5 ms; zero loss for both
  ([failure results](../benchmarks/failure-results.md#j-tenant-isolation-under-overload)).
- J shows isolation at the gateway only. Tenants share partitions, so one tenant's backlog delays another's
  processing. The DLQ topic and the database are shared too.
- Rate limits are per gateway process, not cluster-wide.
- Tokens have no expiry or rotation without a restart ([threat model](../security/threat-model.md)).

## References

- `internal/auth` (Go 1.27.4 standard library `crypto/rand` and `crypto/sha256`; no third-party auth
  library), `internal/ratelimit` (own token bucket), `internal/query`
- [Ingestion, authentication](../architecture/ingestion.md#authentication-and-tenancy), [query](../architecture/query.md#authorization-and-input-handling)
