# Storage model

PostgreSQL holds two independent schemas:

- the **authoritative state** of the aggregation stage (tables `sf_*`, written by `serve aggregator`);
- the **analytics projection** (schema `sf_analytics`, written by `serve sink`).

In the local profile both live in one database. The sink is configured with its own connection settings
(`SF_ANALYTICS_POSTGRES_*`) and never reads state tables, so the projection can move to another server
([analytics](analytics.md#table-design)). This page summarizes keys, transactions and state transitions. The
detailed write path is in [state](state.md), the outbox in [outbox](outbox.md), the projection in
[analytics](analytics.md).

ClickHouse was the planned analytical store. It was not built: the projection runs on PostgreSQL
([ADR 0006](../adr/0006-analytical-projection-on-postgresql.md)).

## Tables

### State (`internal/state/postgres/migrations`)

| Table | Primary key | Other indexes and constraints | Holds |
|-------|-------------|-------------------------------|-------|
| `sf_partition_owner` | `(stage, topic, partition)` | `epoch > 0` | current ownership epoch per input partition |
| `sf_partition_progress` | `(stage, topic, partition)` | `next_offset >= 0`, `outbox_pending >= 0` | durable processing position and unpublished outbox rows per partition |
| `sf_inbox` | `(tenant_id, stage, event_id)`; `event_id` uses `COLLATE "C"` (0004) | `sf_inbox_stage_processed_at (stage, processed_at)` | one row per applied identity: semantic hash, normalized ID, event time, ingestion time, source offset |
| `sf_inbox_conflict` | `(tenant_id, stage, event_id, conflicting_hash)` | | identities seen again with a different semantic hash |
| `sf_window_state` | `(tenant_id, stage, aggregation_key, metric, window_size_ms, window_start)`; key text columns `COLLATE "C"` (0005) | partial index `sf_window_state_open (stage, partition, tenant_id, window_end) WHERE finalized_at IS NULL`; CHECKs `count > 0`, `max >= min`, `window_end > window_start`, finalized pair, revision rule; `fillfactor = 80` | window accumulators, owning partition, finality |
| `sf_stage` | `stage` | `slide_ms <= window_size_ms`, size a multiple of slide | immutable window definition, `end_of_input_at` |
| `sf_watermark` | `(stage, partition, tenant_id)` | FK to `sf_stage` | `max_event_time` and open-window count per stream |
| `sf_outbox` | `id` (identity) | `UNIQUE (stage, tenant_id, aggregation_key, metric, window_size_ms, window_start, revision)`; partial indexes `sf_outbox_pending (id)` for unpublished unparked rows and `sf_outbox_published (published_at)` | one snapshot per window revision, plus relay lease and publish state |
| `sf_schema_migrations` | | | applied migration files and their SHA-256 |

Values are `numeric(38,6)`: exact decimals with 6 fraction digits. Sums are independent of arrival order.
Mean is `sum / count` at query time ([state, window math](state.md#window-math)).

### Projection (`internal/analytics/pgproj/migrations`)

| Table | Key | Indexes | Holds |
|-------|-----|---------|-------|
| `sf_analytics.aggregate_revisions` | `output_id` (32 hex digits) | unique `aggregate_revisions_window (stage, tenant_id, aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start, revision DESC)`; `aggregate_revisions_freshness (stage, tenant_id, inserted_at)`; `aggregate_revisions_inserted_at (inserted_at)` | one row per window revision, append-only; CHECK on the revision rule |
| `sf_analytics.schema_migrations` | | | migration bookkeeping |

Migrations are forward-only, checksummed and serialized with `pg_advisory_xact_lock`. A failing migration
rolls back completely and is not recorded ([state, schema and migrations](state.md#schema-and-migrations)).

## One READ COMMITTED transaction per batch

`Store.Apply` (`internal/state/postgres/store.go`) runs each batch of one partition in one transaction at
READ COMMITTED, bounded by `tx_timeout` (default 5 s) and a transaction-local `lock_timeout` (2 s). In order:

1. lock the ownership row `FOR UPDATE` and compare the epoch (fencing);
2. read the stage row `FOR SHARE` and check the definition;
3. read the stored hashes of the batch's identities and the batch tenants' watermarks;
4. plan in Go (`state.MakePlan`): duplicates, conflicts, late events, window deltas, record by record;
5. insert new identities into `sf_inbox`, sorted;
6. upsert window deltas in key order;
7. advance watermarks and finalize windows whose end is at most `M - out_of_order - allowed_lateness`;
8. write one `sf_outbox` snapshot per changed window;
9. advance `sf_partition_progress` with `GREATEST` and add the new outbox rows to `outbox_pending`;
10. `COMMIT`. Only then may the consumer commit the batch's offsets.

The full list with the error each step can raise is in [state](state.md#one-batch-is-one-transaction).

**Why READ COMMITTED suffices.** Correctness does not rely on snapshot isolation:

- the ownership row lock serializes every state change of one (stage, partition), including its
  watermarks, and fences stale owners;
- the inbox primary key decides first-writer-wins for identities across partitions;
- accumulator updates are atomic in-place upserts;
- keys are written in a fixed order, so concurrent transactions take row locks in the same order.

A failed `COMMIT` is reported as `commit outcome unknown`. The retry is a no-op if it had committed, because
every identity is then a duplicate.

**Window update.** For a window with stored values `(n, s, lo, hi)` and a batch delta `(dn, ds, dlo, dhi)`:

```text
count'    = n + dn
sum'      = s + ds
min'      = LEAST(lo, dlo)
max'      = GREATEST(hi, dhi)
revision' = count'                 # count' + 1 if the same transaction finalizes the window
```

The update applies only if the row belongs to the batch's partition and is not final. Otherwise the whole
transaction rolls back with `ErrOwnership`.

## Fencing epochs

```text
Acquire(stage, partition, owner):
    INSERT ... epoch = 1  ON CONFLICT DO UPDATE SET epoch = epoch + 1   RETURNING epoch

Apply(batch, epoch e):
    SELECT epoch FROM sf_partition_owner WHERE (stage, topic, partition) = ... FOR UPDATE
    if stored epoch != e: abort with ErrFenced, nothing written
```

The consumer runtime calls `Acquire` through `consumer.Sessions` when a partition is assigned, before any
record of the session is dispatched. A fenced transaction ends that session for good: no retries, the
partition stays paused, and only the prefix completed before the fence is committed
([state, ownership fencing](state.md#ownership-fencing)). Kafka's group generation fences offset commits. The
epoch fences database writes, which Kafka cannot do. In the recorded takeover test the old owner committed 45
transactions before `Acquire` returned and none after; 101 were fenced (`PROJECT_STATUS.md`, milestone 8).

## The `plan_cache_mode` setting

`postgres.Open` sets `plan_cache_mode=force_custom_plan` on every connection it opens. The aggregator, the
sink and the query service all open their pools through it.

- pgx caches prepared statements. After five executions PostgreSQL may switch a statement to a generic plan
  and keep it.
- A generic plan of the inbox lookup built while `sf_inbox` was empty and unanalyzed was a nested loop over
  the whole table for every key of the batch. It was measured at 381 ms for 200 keys against 15,000 inbox
  rows, and at 0.5 to 2.6 s per batch under load, until the first autoanalyze replaced it.
- Custom plans see the array arguments and the current table size. The code comment puts the planning cost
  at well under a millisecond per batch.

The compose smoke run found the problem: one aggregator transaction hit `tx_timeout` and was retried.
`TestNoGenericPlanFromAnEmptyTable` fails without the setting
([deployment profiles](../deploy/profiles.md#smoke-test)).

## Outbox

A relay (`internal/outbox`) claims rows in short statements and publishes outside any transaction:

| Operation | Statement (abridged) |
|-----------|----------------------|
| Claim | `UPDATE sf_outbox SET lease_owner, lease_until = now() + lease, attempts + 1 FROM (SELECT id ... WHERE published_at IS NULL AND parked_at IS NULL AND (lease_until IS NULL OR lease_until < now()) ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED)` |
| Mark | in one transaction: `SET published_at = now()` where still unpublished, then decrement `outbox_pending` per partition in a fixed order |
| Release | clear the lease of rows this owner failed to publish |
| Park | `parked_at`, `last_error` for a record the broker refused permanently |
| Prune | delete published rows older than `relay.prune_after` (24 h), oldest first, at most 10,000 per run |

`relay.lease` must be at least twice `broker.produce_timeout` (defaults 30 s and 5 s), so a slow but live
relay's rows are not claimed by another relay.

## State transitions

### Window

Status `open` versus `closed` is computed from the watermark and not stored
([event time](event-time.md#window-status-and-finality)). Stored, a window is absent, provisional or final.

```mermaid
stateDiagram-v2
  [*] --> Provisional: first applied contribution, revision = count
  Provisional --> Provisional: more contributions, revision = new count
  Provisional --> Final: watermark past window close plus lateness, or input declared complete
  Final --> [*]
  note right of Final
    revision = count + 1
    finalized_at and finalized_by set
    no further updates
  end note
```

Every arrow that changes a window writes one outbox snapshot in the same transaction. An event whose windows
are all final changes nothing and is dead-lettered as `late_event`.

### Outbox row

```text
pending    = published_at IS NULL AND parked_at IS NULL AND (lease_until IS NULL OR lease_until < now())
leased     = published_at IS NULL AND parked_at IS NULL AND lease_until >= now()
published  = published_at IS NOT NULL
parked     = parked_at IS NOT NULL AND published_at IS NULL
```

```mermaid
stateDiagram-v2
  [*] --> Pending: written by the Apply transaction
  Pending --> Leased: Claim
  Leased --> Published: broker ack, then Mark
  Leased --> Pending: Release after a failed produce, or lease expiry
  Leased --> Parked: broker refused the record permanently
  Published --> [*]: Prune after prune_after
  Parked --> Parked: kept for an operator
```

A relay that dies after the broker acknowledgement and before `Mark` leaves the row leased. After the lease
expires it is pending again and is published a second time, byte-identically. That duplicate is the only
cost of the design ([delivery semantics](delivery-semantics.md#outbox-replay)).

## Retention and pruning

| Data | Retention in the code | Bound |
|------|-----------------------|-------|
| `sf_inbox` | **none**: no statement deletes inbox rows | grows with distinct identities. Deleting rows would shorten the replay horizon ([state](state.md#bounds-and-retention)) |
| `sf_window_state` | **none** | non-final rows per stream bounded by `max_open_windows`; final rows accumulate |
| `sf_outbox` | published rows pruned after `relay.prune_after` (24 h) | unpublished rows per partition bounded by `max_pending_outbox` (100,000; the partition stalls with `ErrOutboxFull`) |
| `sf_analytics.aggregate_revisions` | superseded revisions inserted more than `prune.after` (24 h) ago, deleted only if a higher revision of the same window exists | the latest revision of every window is never deleted |
| Kafka topics | time and bytes per partition (`internal/topics`, `Local`) | for example raw: 3 days or 64 MiB per partition |

The unbounded growth of the inbox and of final windows is a known limitation of a long-running deployment.
The local workloads are finite.

## Reconciliation

Two read-only tools compare stores.

**Projection against state.** `streamforge analytics reconcile` classifies every window, per tenant. With
`P(k)` the latest projected revision of window `k` and `S(k)` the state row:

| Class | Condition | Explained by lag? |
|-------|-----------|-------------------|
| matching | `P(k)` and `S(k)` exist, same revision, same bytes | — |
| missing | `S(k)` exists, `P(k)` does not | yes |
| behind | `P(k).revision < S(k).revision` | yes |
| ahead | `P(k).revision > S(k).revision` | no |
| mismatched | same revision, different content | no |
| extra | `P(k)` exists, `S(k)` does not | no |

It reads the projection before the state. Since the projection only trails the state and revisions only grow,
a running pipeline shows up as lag, never as divergence. Exit status is 1 for anything lag cannot explain,
and also for lag with `-strict` ([analytics](analytics.md#reconciliation)).

**Events against the client.** `streamforge accounting` classifies every event ID from the client's outcome
file against the inbox and the dead-letter topic after an observation cutoff ([replay](replay.md#accounting-report)).

**Restore.** A restored state backup is older than the committed offsets. The consumer group must be reset to
each partition's `sf_partition_progress.next_offset`, and the inbox makes the overlap harmless. This step is
manual ([restore and replay runbook](../runbooks/restore-replay.md)).

## Durability assumptions

- Default durable commit: `fsync`, `synchronous_commit` and `full_page_writes` are on and unchanged in
  compose.
- One PostgreSQL instance, no replication or failover. An outage makes the aggregator fail closed. Losing the
  volume loses the state, which can be rebuilt only from normalized events still inside Kafka retention
  ([state, durability](state.md#durability-and-availability-assumptions)).
- Host power loss was not tested. The restart test covers container restarts.
