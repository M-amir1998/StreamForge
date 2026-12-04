# Analytics projection

The state store (`sf_window_state`) is authoritative for window results. The analytics projection is a
read-optimized copy built from the aggregate topic `sf.aggregate.v1`. Queries run against it without
touching the aggregator's transactions. `serve sink` maintains it.

```text
aggregator ── state tx ──► sf_window_state + sf_outbox ── relay ──► sf.aggregate.v1 ── sink ──► sf_analytics.aggregate_revisions
                              (authoritative)                         (at least once)              (append-only, latest revision by query)
```

**Backend.** The spec names ClickHouse as the analytical store. ClickHouse is not installed: free disk is below
the reserve recorded in PROJECT_STATUS, so the image was not pulled. The projection therefore runs on
PostgreSQL. This is the minimal deployment profile's backend, labeled as such, behind the
`analytics.Projection` interface (`internal/analytics/pgproj`). Every semantic below is written so that an
append-only column store can implement it too:

- no updates in place;
- no reliance on uniqueness constraints for query correctness;
- latest revision chosen by the query.

PostgreSQL's primary key additionally makes inserts idempotent. A ClickHouse backend would lose that and rely
on the query alone (see [What a ClickHouse backend changes](#what-a-clickhouse-backend-changes)).

## Table design

`sf_analytics.aggregate_revisions` holds one row per **window revision**:

| Column(s) | Meaning |
|-----------|---------|
| `output_id` (primary key) | hash of the window identity and the revision ([data contracts](data-contracts.md#aggregate-records-sfaggregatev1)) |
| `stage`, `tenant_id`, `aggregation_key`, `event_type`, `entity`, `metric`, `window_size_ms`, `window_start`, `window_end` | the window |
| `revision`, `status`, `finalized_by` | the revision; a CHECK enforces `revision = count (+1 if final)` |
| `count`, `sum`, `min`, `max` | the accumulator, `numeric(38,6)` |
| `source_partition` | input partition that owns the window |
| `kafka_topic`, `kafka_partition`, `kafka_offset` | provenance of the first copy stored |
| `inserted_at` | projection time |

Rows are never updated. The only deletes are those of the retention job (superseded revisions, see
[Retention](#retention)). A unique index on (stage, tenant, key, metric, size, start, revision DESC, with
byte-order collation on the text columns) holds one row per window revision and is the latest-revision
index. Migration `0002` adds indexes on insertion time:

- per stage and tenant, for the query API's `last_projected_at`;
- global, for pruning.

The schema is separate (`sf_analytics`, with its own migration bookkeeping, `sf_analytics.schema_migrations`):

- the sink's database is configured independently (`configs/local/sink.json`, `postgres.dsn`, environment
  `SF_ANALYTICS_POSTGRES_DSN` and `SF_ANALYTICS_POSTGRES_PASSWORD_FILE`, distinct from the state database's
  `SF_POSTGRES_*`);
- it can be the state database, as in the local profile, or another server;
- the sink never reads state tables.

## Write path and its guarantees

The sink is a consumer-group member like the aggregator. For one batch of one partition it:

1. decodes and validates every record (strict JSON, revision rule, `output_id` recomputed);
2. inserts the valid ones in **one transaction**: `INSERT … ON CONFLICT (output_id) DO NOTHING`, then a check
   that every `output_id` of the batch is now stored **with the batch's content**;
3. sets aside records it can never accept, after the insert: undecodable ones go to quarantine
   (`invalid_aggregate`, no trustworthy tenant), divergent ones to the DLQ under their tenant
   (`aggregate_divergent`);
4. returns. The consumer runtime commits the batch's offsets after that, never before.

| Situation | Outcome |
|-----------|---------|
| relay published a revision twice (crash after publish, ambiguous produce) | second insert is a no-op (`duplicates` counter) |
| sink crashes after the insert, before the offset commit | the batch is consumed again, possibly cut at other boundaries; every insert is a no-op |
| insert outcome ambiguous (connection lost at commit) | the batch is retried; either the rows are there (no-op) or they are inserted |
| a revision arrives after a higher one of the same window | stored; queries still return the higher one |
| stored revision with different content (impossible for a correct producer) | the batch is isolated record by record; the divergent record is dead-lettered, the rest stored |
| projection or DLQ unavailable | the batch fails and is retried with backoff; offsets do not advance (fail closed) |

Lanes may run in parallel within a partition (default 2). Inserts are idempotent and order-independent, and the
runtime still commits only the contiguous handled prefix.

What is **not** claimed:

- The state commit, the Kafka offsets and the projection insert are three separate commits. They are never
  atomic together.
- The projection is eventually consistent with the state. Its lag is the relay lag plus the sink lag.
- There is no read-your-writes guarantee between the aggregator and the projection. A client that needs the
  newest value reads the state: `backend=state` of the [query API](query.md).

## Query semantics

`Projection.Latest(query)` returns, per window, the row with the **highest revision**:

```sql
SELECT DISTINCT ON (aggregation_key, metric, window_size_ms, window_start) …
FROM sf_analytics.aggregate_revisions
WHERE stage = $1 AND tenant_id = $2 [AND metric = … AND aggregation_key = … AND window_start in [from, to)]
ORDER BY aggregation_key, metric, window_size_ms, window_start, revision DESC
```

- **Ties.** Revisions of one window are unique (unique index), so the choice is deterministic. Two rows with
  one revision cannot exist, and their content would have to be identical anyway (content-derived revisions).
- **No double counting.** Revisions are never summed. A window's `count`, `sum`, `min` and `max` come from
  exactly one row.
- **Final only.** `FinalOnly` filters after choosing the latest revision. A window whose latest revision is
  provisional is excluded even if an older row of it is final, which cannot happen anyway: final is the last
  revision.
- **Tenant isolation.** Every query requires a stage and a tenant. Nothing returns rows across tenants.
- **Order.** Results are ordered by key, metric, size and start, in byte order (`COLLATE "C"`), identical to
  the state store's `Windows`.
- **Plan.** The unique index supplies the `DISTINCT ON` order. `TestLatestUsesTheWindowIndex` explains the
  statement `Latest` runs, prepared as pgx's statement cache prepares it, with one tenant holding about 1%
  of the table:
  - a page (with `LIMIT`) is `Unique → Index Scan using aggregate_revisions_window` with no Sort node;
  - on a later page the keyset comparison is part of the index condition, in the custom and in the generic
    plan. The statement contains only the filters a query sets: a guarded `NOT $n OR …` predicate could not
    be an index condition in a generic plan, and every page would read the tenant's revisions from the start;
  - an unbounded read (timeseries, summary) takes the whole tenant, and scanning another way then sorting is
    a cost-based choice. With the alternatives disabled, the index still supplies the order.

The in-memory projection (`analytics.Memory`) implements the same semantics for tests and the native demo.
Both pass the same contract suite (`internal/analytics/projtest`).

## Reconciliation

`streamforge analytics reconcile` compares the projection with the authoritative state, window by window
(per tenant, or one tenant with `-tenant`):

| Class | Meaning | Lag? |
|-------|---------|------|
| matching | latest projected revision equals the state, byte for byte | — |
| missing | window in state, not projected | yes |
| behind | projected at a lower revision | yes |
| ahead | projected at a higher revision than the state has | no: the state was restored or rolled back, or a bug |
| mismatched | same revision, different content | no |
| extra | projected window the state does not have | no |

Exit codes:

- differences lag cannot explain exit 1;
- lag alone exits 0 with a note, or 1 with `-strict` (use `-strict` after the pipeline drained, for example in
  tests and release checks).

Examples are capped at 10 lines. The projection is read before the state, tenant by tenant. The projection
only trails the state and revisions only grow, so a pipeline running during reconciliation appears as lag,
never as divergence (`TestReconcileDuringLiveProgressReportsOnlyLag`; reading in the other order reported
three windows `ahead` and three `extra` on a healthy pipeline).

```text
$ streamforge analytics reconcile -state-config configs/local/aggregator.json -config configs/local/sink.json -strict
stage agg.v2: 1 tenants, 2 windows in state, 2 projected: 2 matching, 0 missing, 0 behind, 0 ahead, 0 mismatched, 0 extra
projection equals the state
```

`streamforge analytics counts` prints windows, final windows and stored revisions. `streamforge analytics
latest -tenant t [-key k] [-metric m] [-final] [-limit n]` prints latest revisions as JSON lines.

Reconciliation reads each tenant's windows whole on both sides. Memory is bounded by the largest tenant,
which is fine for the bounded local workloads. The query API pages instead, with the same key order
(`Projection.Latest` and `WindowsAfter` with a keyset cursor).

## Retention

The projection receives about one revision per changed window per aggregator batch. `serve sink` prunes
superseded revisions (`prune` in `configs/local/sink.json`). Every `every` (1 minute), it deletes up to
`batch` (10 000) revisions:

- that were inserted more than `after` (24 hours) ago;
- **and** for which a higher revision of the same window is stored.

A round repeats at once while it deletes full batches. Failures are counted (`prune_errors` in `/status`)
and never stop the sink.

The latest revision of every window is never deleted, so queries and reconciliation are unaffected
(`FreshnessAndPruningKeepLatest` on memory and PostgreSQL; `TestPruneLoopKeepsLatestRevisions`: a backlog
larger than a batch drains, revisions younger than the horizon stay, and the projection still reconciles
with the state).

Pruning weakens two guarantees for **pruned** revisions only:

- **Replay of old records.** A replay of the aggregate topic that reaches a pruned revision inserts it
  again, so it is counted as inserted, not as a duplicate. It is pruned again in a later round. Queries
  never see it, because a higher revision exists. The "replay inserts nothing" evidence below holds for
  replays within the horizon.
- **Divergence detection.** A divergent copy of a pruned revision cannot be detected, since there is
  nothing to compare it with. The latest revision is still compared.

## What a ClickHouse backend changes

The design carries over. The table becomes `MergeTree` ordered by (stage, tenant, key, metric, size, start,
revision), and `Latest` becomes `argMax(…, revision)` grouped by the window, or `LIMIT 1 BY` the window
ordered by revision descending. Revisions of a window are unique, so the result is deterministic.

What is lost is the primary key, so duplicates are stored as extra rows:

- the query semantics above still hold, because they never assume uniqueness;
- `ReplacingMergeTree` merges and insert deduplication tokens may reduce duplicates but are never relied on;
- the sink's divergence check would move into reconciliation.

## Evidence

- **Contract suite** (`internal/analytics/projtest`, memory and PostgreSQL):
  - replays are no-ops;
  - a divergent revision rejects the whole batch, including a divergent pair within one batch;
  - the latest revision wins whatever the arrival order (late, lower revisions after a final one);
  - filters, limits and tenant isolation;
  - the revision history of a 400-record disordered stream inserted one by one, and again shuffled with a
    replayed third in batches of 7, gives identical projections that reconcile exactly with the state.
- **Reconciliation** classifies one window of each kind of difference correctly.
- **Sink:**
  - a member inserts everything and dies before any offset commit;
  - the next member replays every record with other batch boundaries and inserts nothing;
  - the projection reconciles with the state;
  - invalid and divergent records are dead-lettered;
  - projection and DLQ outages fail the batch.
- **Mutation check:** choosing the lowest instead of the highest revision fails the memory and PostgreSQL
  contracts, reconciliation and the sink replay test.
- **In-process scenario** (memory store and PostgreSQL): after the crash, takeover and rebalance, with the
  relays publishing throughout, the sink projects the aggregate topic and reconciliation reports only matching
  windows.
- **Kafka and PostgreSQL** (recorded run):
  - from the real aggregate topic (887 records: 837 revisions plus 50 relay duplicates), a sink member
    inserted 837 revisions and died before committing;
  - the second member replayed all 887 records and inserted 0;
  - the projection holds 837 revisions of 504 windows, and reconciliation reports 504 matching and nothing
    else.
- **Services:** ingest → processor → aggregator → relay → `serve sink` with real Kafka and PostgreSQL. The
  projection reconciles with the state for the run's tenant (9 windows).
