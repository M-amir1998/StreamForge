# Durable processing state (PostgreSQL)

The aggregator (`streamforge serve aggregator`) consumes `sf.normalized.v1` and keeps window
accumulators in PostgreSQL. PostgreSQL is the authoritative store for:

- which events were applied (the inbox);
- the window aggregates;
- each partition's processing position;
- partition ownership.

Kafka offsets are only a resume hint. Code: `internal/state` (model, in-memory fake, contract
suite), `internal/state/postgres` (store, migrations), `internal/aggregator` (handler).

## One batch is one transaction

For each batch of one partition, `Store.Apply` runs a single READ COMMITTED transaction:

1. `set_config('lock_timeout', …)` and `set_config('statement_timeout', …)` for this transaction
   only. Apply also has a Go deadline (`tx_timeout`).
2. `SELECT epoch FROM sf_partition_owner … FOR UPDATE`. If the epoch is not the caller's, the
   transaction aborts with `ErrFenced` and changes nothing.
3. `INSERT INTO sf_inbox … ON CONFLICT DO NOTHING RETURNING …` inserts every identity of the batch
   (one statement, arrays via `unnest`).
4. For identities that were not inserted, it compares the semantic hash with the stored one:
   - same hash: a **duplicate**, ignored;
   - different hash: a **conflict**. It is recorded in `sf_inbox_conflict` and dead-lettered by
     the aggregator after the commit.
5. Only newly inserted contributions are folded into `sf_window_state` with an upsert. The upsert
   adds count and sum, takes LEAST of min and GREATEST of max, and increments the revision. Keys
   are sorted, so concurrent transactions take row locks in the same order.
6. `sf_partition_progress` advances monotonically (`GREATEST`).
7. COMMIT.

Only after step 7 may the consumer runtime commit the batch's Kafka offsets.

Why READ COMMITTED is enough:

- The ownership row lock serializes all state changes of one (stage, partition) and fences stale
  owners.
- The inbox primary key decides first-writer-wins for identities across partitions.
- Accumulator updates are atomic in-place upserts.

Correctness therefore does not depend on snapshot isolation. Serialization failures and deadlocks
are still classified as retryable if they occur.

## Ownership of windows across partitions

The processor keys `sf.normalized.v1` by `tenant|aggregation_key`. The raw topic is keyed by
`tenant/source` instead, so the processor step is the repartition. Every window of one
(tenant, event type, entity) is therefore owned by exactly one normalized partition. Windows never
need a cross-partition merge.

Concurrent transactions only meet on the same window row when keys are re-routed, for example
during a rebalance. The contract test "concurrent partitions share windows" covers that case.

## Delivery semantics

| Situation | Outcome |
|-----------|---------|
| crash before COMMIT | transaction rolled back; batch redelivered |
| crash after COMMIT, before offset commit | batch redelivered; every identity is a duplicate; state unchanged |
| COMMIT outcome unknown (connection lost during COMMIT) | Apply returns an error; the retry is a no-op if it had committed |
| same event published twice upstream (processor at-least-once) | second copy is a duplicate |
| same `(tenant, event_id)` with different content | first writer wins; later versions dead-lettered (`identity_conflict`) |
| superseded owner still running (GC pause, partition) | its transactions fail with `ErrFenced`; its session stops for good |
| record rejected by the database (constraint or value error) | batch retried record by record; only that record dead-lettered (`state_rejected`) |
| undecodable or invalid normalized record | dead-lettered (`invalid_normalized` / `invalid_contribution`), never sent to the database |
| database unavailable, timeout, lock timeout, deadlock | batch fails closed: nothing committed; retried with backoff, partition pauses when full |
| DLQ unavailable while a conflict must be reported | batch reported unhandled; the retry finds the same conflict (the inbox is unchanged) and publishes again |

Result: each identity contributes to window state **exactly once** (effectively-once state on
at-least-once input). Dead letters are at-least-once (a replayed batch reports its conflicts again)
and are keyed by `tenant/event_id`.

## Ownership fencing

`Acquire(stage, partition, owner)` increments `sf_partition_owner.epoch` and returns the new
value.

The consumer runtime calls it through the `consumer.Sessions` hook when a partition is assigned,
before any record of the session is dispatched. The epoch travels in the handler context.

- **Acquire fails:** it is retried (`SessionStartAttempts`, default 3). If it still fails, the
  runtime **fails closed**: `Run` stops consuming and returns the error, so no record is handled
  without an epoch.
- **Transaction fenced:** a transaction with an old epoch fails with `ErrFenced`. The aggregator
  returns `consumer.ErrFenced` and the runtime ends that session:
  - no retries;
  - later records are not handled (counted as `Fenced`);
  - the partition stays paused;
  - only the prefix completed before the fence is committed.

Kafka's group generation already prevents a stale member from committing offsets. The epoch adds
the same protection for database writes, which Kafka cannot fence.

## Window math

- **Windows:** tumbling and half-open, `[start, start + size)`. They are aligned to the Unix epoch
  in UTC with floor division, so pre-epoch timestamps also land correctly. Size is whole seconds,
  from 1 s to 7 d. A stage has one size; changing it requires a new `state_stage` (for example
  `agg.v2`).
- **Values:** fixed point with 6 decimal places (`numeric(38,6)` in PostgreSQL, int64 micro-units
  or `big.Int` in Go). Metric floats are rounded half away from zero to 1e-6 when converted.
  Sums are exact and independent of arrival order. A float accumulator would be wrong: 0.1 + 0.2
  is not 0.3.
- **Range:** a single value must satisfy |v| < 1e12. At that bound, 2^40 contributions still fit
  `numeric(38,6)`.
- **Mean:** computed at query time as sum / count.
- **Event time and late data:** M8 assigns windows by event time but has no watermark or
  allowed-lateness policy; every contribution is applied whenever it arrives. Watermarks, late
  handling and sliding windows are milestone 9.

## Schema and migrations

Tables (migration `0001_state.sql`):

- `sf_partition_owner`
- `sf_partition_progress`
- `sf_inbox` (PK `tenant_id, stage, event_id`)
- `sf_inbox_conflict`
- `sf_window_state` (PK `tenant_id, stage, aggregation_key, metric, window_size_ms, window_start`)
- `sf_schema_migrations`

Migrations are embedded SQL files named `NNNN_name.sql` and forward-only. The migrator:

- creates its bookkeeping table and applies each file in its own transaction, both under
  `pg_advisory_xact_lock`. Concurrent starters serialize, and a dead connection releases the lock;
- records a SHA-256 checksum per file and refuses to run if an applied file was edited
  (`ErrChecksum`);
- leaves no trace of a failing migration, because it rolls back completely and is not recorded;
- never drops or rewrites existing objects.

Future schema changes follow expand/contract: add columns or tables first, deploy readers, then
remove the old ones in a later migration.

`serve aggregator` runs migrations at startup when `postgres.migrate` is true (the local default).
Production deployments can run them as a separate step with the same code.

## Query plans (synthetic data)

Captured by `TestExplainPlans` on PostgreSQL 18.7 with 20,000 inbox rows, 8 tenants, 50 keys and
1-minute windows. `EXPLAIN (ANALYZE, BUFFERS)`; the test fails if the inbox lookup becomes a
sequential scan.

```text
## inbox_lookup (duplicate/conflict check for identities that were not inserted)
Nested Loop (actual rows=2.00 loops=1)
  ->  Function Scan on u (actual rows=2.00 loops=1)
  ->  Index Scan using sf_inbox_pkey on sf_inbox i (actual rows=1.00 loops=2)
        Index Cond: ((tenant_id = u.t) AND (stage = 'agg'::text) AND (event_id = u.e))

## windows_query (Windows(stage, tenant), ordered by key, limit 100)
Limit (actual rows=100.00 loops=1)
  ->  Sort  Sort Key: aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start
            Sort Method: top-N heapsort  Memory: 35kB
        ->  Bitmap Heap Scan on sf_window_state (actual rows=2500.00 loops=1)
              ->  Bitmap Index Scan on sf_window_state_pkey
                    Index Cond: ((tenant_id = 'tenant-3'::text) AND (stage = 'agg'::text))
```

The windows query sorts in memory because results use byte order (`COLLATE "C"`, the same as Go
string ordering) and the primary key uses the database collation. That is cheap per tenant at this
size. The query API (milestone 12) will page by window range and gets its own index if needed.

## Bounds and retention

| Item | Bound |
|------|-------|
| pool | `max_conns` (default 8); server `max_connections=40` in compose |
| transaction | `tx_timeout` 5 s, below the consumer drain timeout (enforced by config validation); `lock_timeout` 2 s |
| compose container | 512 MiB memory limit; peak 84 MiB in 1-second `docker stats` samples during the integration suite; `shared_buffers=64MB`, `max_wal_size=256MB`, `wal_keep_size=0` |
| data volume after the integration suite | 160 MiB (64 MiB of it WAL) |

State size is linear in its inputs:

- the inbox holds one row per distinct (tenant, stage, event);
- window state holds one row per (tenant, key, metric, window).

Neither has retention or an overflow policy in this milestone:

- **Inbox.** Deleting inbox rows shortens the replay horizon, because a replay older than the
  retained inbox would double count. Permanent deduplication needs permanent identity retention
  (or an authoritative rebuild). Retention therefore comes with the replay and reconciliation work
  in milestone 12, which defines the supported replay horizon first.
- **Windows.** Finalized windows (milestone 9) define when window rows may move out of the hot
  table.

Until then, the local workloads are bounded by design (synthetic generators with fixed event
counts). A long-running deployment would grow without bound, so this is a known limitation, not
an oversight.

`sf_window_state` uses `fillfactor = 80`. Every applied batch rewrites its window rows (MVCC
writes a new tuple version per update). The update touches no indexed column, so free space on
the page lets PostgreSQL use heap-only-tuple (HOT) updates instead of new index entries.
Autovacuum reclaims the dead versions.

## Durability and availability assumptions

- **Commit.** The store relies on PostgreSQL's default durable commit: `fsync=on`,
  `synchronous_commit=on`, `full_page_writes=on`, none changed in compose. A COMMIT that returned
  success is in the WAL on disk. A crash of PostgreSQL or the host loses no acknowledged
  transaction.
- **Docker Desktop on Windows.** The volume lives in the WSL2 VM's ext4 disk. The restart test
  verifies container restarts only; host power loss was not tested.
- **Single instance.** There is no replication or failover.
  - *Outage:* the aggregator fails closed. Transactions error, nothing is committed, partitions
    fill and pause, and work resumes when the database returns (bounded by Kafka retention).
  - *Volume loss:* the state is lost. It can be rebuilt only by replaying normalized events still
    inside Kafka retention (local profile: 72 h / 32 MiB per partition). Anything older is gone.

  Streaming replication, point-in-time recovery and backups on a schedule are production concerns
  outside this local profile.
- **Time.** Event time (producer clock, assigns the window) and ingestion time (gateway clock)
  are stored separately in the inbox (`event_time`, `ingested_at`), next to the stage's
  `processed_at`.

## Backup and restore (local stack)

`scripts/test/integration.sh backup` demonstrates the round trip:

1. Writes 500 contributions into a dedicated database.
2. Dumps it (`pg_dump -Fc`, ≈ 39 KB).
3. Drops the database.
4. Restores the dump into a new database (`pg_restore --no-owner`).
5. Verifies inbox, windows and progress against the oracle.

The same commands for the developer stack:

```bash
docker compose exec -T postgres pg_dump -U streamforge -d streamforge -Fc > tmp/state.dump
docker compose exec -T postgres psql -U streamforge -d postgres -c 'DROP DATABASE streamforge WITH (FORCE)'
docker compose exec -T postgres psql -U streamforge -d postgres -c 'CREATE DATABASE streamforge'
docker compose exec -T postgres pg_restore -U streamforge -d streamforge --no-owner < tmp/state.dump
```

Stop the aggregator first. `tmp/` is gitignored. A restored backup is older than the Kafka committed offsets. Resuming from
those offsets would skip every event between the backup and the restore. After a restore, reset the
aggregator's consumer group to each partition's `sf_partition_progress.next_offset`. Events after
that point are re-read from Kafka (within topic retention), and the inbox makes any overlap
harmless. Automating that reset is part of the replay tooling in milestone 12.

## Security

- **Password:** taken only from `SF_POSTGRES_PASSWORD_FILE`. A DSN containing a password is
  refused at startup (`postgres.DSNHasPassword`), and the error does not echo the DSN.
- **Local stack:** the password is a compose secret generated into the gitignored
  `tmp/pg-password` by `scripts/dev/pg-password.sh`, never printed.
- **Ports:** PostgreSQL listens on 127.0.0.1 only.
- **Data:** all of it is synthetic.

## Evidence

The same behavioral contract (`internal/state/statetest`) runs against the in-memory fake and
PostgreSQL. It covers:

- replay is a no-op;
- in-batch and cross-batch duplicates and conflicts;
- tenant isolation;
- fencing;
- monotonic progress;
- exact decimals;
- half-open boundaries;
- whole-batch rejection;
- byte ordering;
- concurrent partitions sharing windows.

PostgreSQL-only tests cover:

- migrations on an empty database, repeated, and four concurrent migrators;
- a tampered checksum;
- a failing migration rolling back;
- a database error after earlier statements rolling the whole transaction back (SQLSTATE 22021
  asserted);
- an old owner writing during a takeover (none of its transactions commit after the takeover);
- EXPLAIN plans;
- restart durability (write, `docker compose restart postgres`, read back);
- backup and restore (write, `pg_dump`, drop, `pg_restore`, read back).

`internal/app` runs the real service entry points: `serve ingest` → Kafka → `serve processor` →
Kafka → `serve aggregator` → PostgreSQL. A client retry submits every event twice, and the windows
equal the oracle.

End to end, `internal/e2e` runs on the in-process broker with both stores:

- a rebalance under at-least-once input;
- a crash after the state commit but before the offset commit;
- a zombie owner.

A real Kafka + PostgreSQL test crashes a member at the same point. Expected windows come from an
independent integer oracle computed from the generator's inputs. A mutation that disables inbox
deduplication makes all three in-process scenarios fail.
