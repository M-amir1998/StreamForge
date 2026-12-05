# ADR 0006: Analytical projection on PostgreSQL; ClickHouse planned, not built

## Status

Accepted (milestone 11). Replaces the plan to use ClickHouse as the analytical store. **ClickHouse was never
installed or integrated.**

## Context

The specification named ClickHouse as the analytical projection: a read-optimized copy of window results,
separate from the authoritative state, built from the aggregate topic. During milestone 11 free disk was
below the project's 30 GiB reserve, so the ClickHouse image was not pulled. The project owner then chose
PostgreSQL for the milestone ([PROJECT_STATUS](../../PROJECT_STATUS.md#blockers--notes)).

## Decision

- `serve sink` consumes `sf.aggregate.v1` into an **append-only table of window revisions**,
  `sf_analytics.aggregate_revisions`, keyed by `output_id` (a hash of the window identity and the revision).
- The projection sits behind the `analytics.Projection` interface (`internal/analytics`; PostgreSQL
  implementation `internal/analytics/pgproj`), in its own schema with its own migrations and connection
  settings.
- Semantics are written so that an append-only column store could implement them: no updates in place, no
  reliance on uniqueness for query correctness, latest revision chosen by the query (`DISTINCT ON ... ORDER
  BY revision DESC`).
- Superseded revisions older than 24 h are pruned; the latest revision of every window is kept.

## Alternatives considered

- **ClickHouse** (`MergeTree` ordered by window and revision, `argMax` or `LIMIT 1 BY` for the latest
  revision). Planned and documented ([analytics](../architecture/analytics.md#what-a-clickhouse-backend-changes)),
  not built: the image did not fit the disk reserve. The verified driver version is listed as planned in
  [dependencies](../dependencies.md), not imported.
- **Query the state tables only.** Kept as an option (`backend=state` in the query API), but as the only path
  it would put analytical reads on the aggregator's transactional tables.
- **Relying on `ReplacingMergeTree` merges or insert deduplication tokens.** Rejected in the design: both are
  eventual or bounded and not a uniqueness guarantee.

## Consequences

- PostgreSQL's primary key makes projection inserts idempotent. A ClickHouse backend would lose that and rely
  on the latest-revision query alone; the sink's divergence check would move into reconciliation.
- No column-store performance was measured. Nothing here says how analytical queries scale.
- The Jenkins "Analytics (ClickHouse)" stage fails as `NOT RUN` by design ([Jenkins](../ci/jenkins.md)).
- Compose profile C (analytics) is listed as not built ([deployment profiles](../deploy/profiles.md)).

## References

- `go.mod`: `github.com/jackc/pgx/v5` v5.13.0; `compose.yaml`: `postgres:18.7-alpine`
- Planned, not imported: `github.com/ClickHouse/clickhouse-go/v2` v2.52.0, `clickhouse/clickhouse-server` 26.8
- [Analytics](../architecture/analytics.md), [query](../architecture/query.md)
