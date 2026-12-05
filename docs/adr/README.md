# Architecture decision records

Short records of the decisions that shape StreamForge: the context, the decision, the alternatives and why
they were rejected, and the consequences. Each one links to the page that documents the design in full.
Versions are the ones in `go.mod`, `tools/go.mod` and `compose.yaml` at the time of writing
([dependencies](../dependencies.md)).

| # | Decision | Status |
|---|----------|--------|
| [0001](0001-go-and-module-boundaries.md) | Go, one module, one binary, interfaces at infrastructure boundaries | accepted |
| [0002](0002-kafka-kraft-via-franz-go.md) | Apache Kafka 4.4 in KRaft mode through franz-go | accepted |
| [0003](0003-at-least-once-with-idempotent-effects.md) | At-least-once delivery with idempotent durable effects | accepted |
| [0004](0004-partition-order-and-commit-prefix.md) | Per-key order within a partition, contiguous commit prefix | accepted |
| [0005](0005-postgresql-inbox-window-outbox.md) | PostgreSQL transaction for inbox, windows and outbox | accepted |
| [0006](0006-analytical-projection-on-postgresql.md) | Analytical projection on PostgreSQL; ClickHouse planned, not built | accepted, replaces the ClickHouse plan |
| [0007](0007-event-time-watermarks-and-lateness.md) | Event-time watermarks per partition and tenant, explicit lateness | accepted |
| [0008](0008-backpressure-and-admission.md) | Bounded admission that rejects instead of queueing | accepted |
| [0009](0009-tenant-isolation.md) | Tenant from the token, tenant in every key | accepted |
| [0010](0010-minimal-deployment-profile.md) | Modular deployment profiles, minimal profile first | accepted |
| [0011](0011-jenkins-without-github-actions.md) | Jenkins pipeline, no GitHub Actions | accepted; **pipeline never run on a Jenkins controller** |
| [0012](0012-reproducible-measurements.md) | Pre-registered, reproducible measurements | accepted |

## Format

Each record has the same sections: **Status**, **Context**, **Decision**, **Alternatives considered**,
**Consequences**, **References**. A record is not edited to change its decision. A new record supersedes it
and says so.
