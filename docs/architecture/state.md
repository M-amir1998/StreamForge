# Durable processing state (PostgreSQL)

The aggregator (`streamforge serve aggregator`) consumes `sf.normalized.v1` and keeps window
accumulators in PostgreSQL. PostgreSQL is the authoritative store for:

- which events were applied (the inbox);
- the window aggregates and their status (open, closed, final);
- each (partition, tenant) stream's event-time watermark;
- each partition's processing position;
- partition ownership.

Kafka offsets are only a resume hint. Code: `internal/window` (window assignment, watermark,
finality rule), `internal/state` (model, batch planning, in-memory fake, contract suite),
`internal/state/postgres` (store, migrations), `internal/aggregator` (handler).

## One batch is one transaction

For each batch of one partition, `Store.Apply` runs a single READ COMMITTED transaction:

1. `set_config('lock_timeout', …)` and `set_config('statement_timeout', …)` for this transaction
   only. Apply also has a Go deadline (`tx_timeout`).
2. `SELECT epoch FROM sf_partition_owner … FOR UPDATE`. If the epoch is not the caller's, the
   transaction aborts with `ErrFenced` and changes nothing.
3. It reads the stage definition from `sf_stage`. An unregistered stage fails with
   `ErrNotRegistered`; a batch whose window definition or topic differs from the registered one
   fails with `ErrStageMismatch`.
4. It reads the stored semantic hashes of the batch's identities (`sf_inbox` joined with
   `unnest`) and the watermarks of the batch's tenants on this partition (`sf_watermark`).
5. `state.MakePlan` (Go, pure) walks the batch **one record at a time in offset order**:
   - an identity already stored, or applied earlier in the same batch, is a **duplicate** (same
     semantic hash, ignored) or a **conflict** (different hash: recorded in `sf_inbox_conflict`,
     dead-lettered by the aggregator after the commit);
   - otherwise the event is judged against its stream's watermark *as advanced by the earlier
     records of the batch* (see [event time](#event-time-watermarks-and-late-data)). A late event
     is not applied; an applied event advances the watermark and adds to its windows' deltas.
6. Applied identities are inserted into `sf_inbox` (sorted). If fewer rows are inserted than
   planned, another partition inserted one of them concurrently; the batch fails with a transient
   error and the retry sees it as stored.
7. Window deltas are folded into `sf_window_state` with one upsert in key order: count and sum
   add up, min takes LEAST, max takes GREATEST, and the revision becomes the new count (see
   [revisions](outbox.md#revisions-come-from-content)). The update applies only if
   the row belongs to this partition and is not final; otherwise fewer rows come back and the
   batch fails with `ErrOwnership` (whole transaction rolled back).
8. `sf_watermark` advances (GREATEST of the maximum event time) and counts the windows the batch
   created. Windows of those streams whose end is at most `max_event_time − out_of_order −
   allowed_lateness` are marked final (`finalized_at`, `finalized_by = 'watermark'`, revision
   count + 1) and leave the open count. If a stream now has more than `max_open_windows`
   non-final windows, the batch fails with `ErrStateLimit`.
9. Every window the batch changed (updated or finalized) gets one snapshot row in `sf_outbox`
   (the [transactional outbox](outbox.md)), read back from `sf_window_state` in key order.
10. `sf_partition_progress` advances monotonically (`GREATEST`) and adds the new outbox rows to
    the partition's `outbox_pending` counter. Above `max_pending_outbox` the batch fails with
    `ErrOutboxFull` and the partition stalls until the relay catches up.
11. COMMIT.

Only after step 11 may the consumer runtime commit the batch's Kafka offsets.

Why READ COMMITTED is enough:

- The ownership row lock serializes all state changes of one (stage, partition), including its
  watermarks and the windows it owns, and fences stale owners.
- The inbox primary key decides first-writer-wins for identities across partitions.
- Accumulator updates are atomic in-place upserts.

Correctness therefore does not depend on snapshot isolation. Serialization failures and deadlocks
are still classified as retryable if they occur.

## Ownership of windows across partitions

The processor keys `sf.normalized.v1` by `tenant|aggregation_key`. The raw topic is keyed by
`tenant/source` instead, so the processor step is the repartition. Every window of one
(tenant, event type, entity) therefore comes from exactly one normalized partition.

Each window row records that partition (`sf_window_state.partition`), and only that partition may
update it. A write from another partition fails the batch with `ErrOwnership`, and the partition
stalls with an explicit error (aggregator stat `ownership_errors`). This can only happen if the
normalized topic is repartitioned or a producer keys records differently. In both cases, merging
the windows would mix two watermarks, so the store refuses rather than guess. A rebalance moves a
partition to another member but keeps its number, so ownership is unaffected.

Identities stay global: the same `(tenant, event_id)` read from two partitions is applied once,
first writer wins. The contract test "concurrent partitions" races four partitions with shared
identities.

## Delivery semantics

| Situation | Outcome |
|-----------|---------|
| crash before COMMIT | transaction rolled back; batch redelivered |
| crash after COMMIT, before offset commit | batch redelivered; every identity is a duplicate; state unchanged |
| COMMIT outcome unknown (connection lost during COMMIT) | Apply returns an error; the retry is a no-op if it had committed |
| same event published twice upstream (processor at-least-once) | second copy is a duplicate |
| same `(tenant, event_id)` with different content | first writer wins; later versions dead-lettered (`identity_conflict`) |
| event whose windows are all final (late) | not applied, not recorded; dead-lettered (`late_event`); a replay judges it late again |
| event time after now + `max_future_skew` | not applied; dead-lettered (`future_event_time`) before it can move the watermark |
| open-window limit exceeded, or a window owned by another partition | batch rolled back; partition stalls with an explicit error (`limit_errors`, `ownership_errors`) |
| superseded owner still running (GC pause, partition) | its transactions fail with `ErrFenced`; its session stops for good |
| record rejected by the database (constraint or value error) | batch retried record by record; only that record dead-lettered (`state_rejected`) |
| undecodable or invalid normalized record | quarantined if undecodable (`invalid_normalized`, no trustworthy tenant), dead-lettered if invalid (`invalid_contribution`); never sent to the database |
| database unavailable, timeout, lock timeout, deadlock | batch fails closed: nothing committed; retried with backoff, partition pauses when full |
| DLQ unavailable while a conflict or late event must be reported | batch reported unhandled; the retry finds the same conflict or late event (the inbox is unchanged) and publishes again |

Result: each identity contributes to window state **exactly once** (effectively-once state on
at-least-once input). Dead letters are at-least-once (a replayed batch reports its conflicts and
late events again) and are keyed by `tenant/event_id`; the source partition and offset identify a
repeat.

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

- **Windows:** half-open, `[start, start + size)`, starts aligned to multiples of `slide` since
  the Unix epoch (UTC, floor division). `slide = size` gives tumbling windows. `slide < size`
  gives sliding (hopping) windows, where `size` must be a multiple of `slide` and an event belongs
  to exactly `size / slide` windows (at most 60). Size and slide are whole seconds, size from 1 s
  to 7 d.
- **Values:** fixed point with 6 decimal places (`numeric(38,6)` in PostgreSQL, int64 micro-units
  or `big.Int` in Go). Metric floats are rounded half away from zero to 1e-6 when converted.
  Sums are exact and independent of arrival order. A float accumulator would be wrong: 0.1 + 0.2
  is not 0.3.
- **Range:** a single value must satisfy |v| < 1e12. At that bound, 2^40 contributions still fit
  `numeric(38,6)`.
- **Mean:** computed at query time as sum / count.
- **Empty windows** produce no row: a window exists once an applied event lands in it.

## Event time, watermarks and late data

A stage's window definition is registered in `sf_stage` when the aggregator starts:

| Setting | Default | Meaning |
|---------|---------|---------|
| `window_size` | 1m | window length |
| `window_slide` | 1m | distance between window starts (equal to size: tumbling) |
| `out_of_order` | 10s | disorder bound: watermark = max applied event time − out_of_order |
| `allowed_lateness` | 1m | how long after the watermark passes a window's end it still accepts events |
| `max_open_windows` | 10,000 | bound on non-final window rows per stream |
| `max_future_skew` | 5m | events later than now + skew are dead-lettered |

The definition is immutable. Registering a different one under the same name fails with
`ErrStageMismatch`, and so does a batch built with another definition. Changing the window
therefore means a new `state_stage`. The default stage is `agg.v2`; `agg.v1` was the milestone-8
definition, which had no watermark or lateness.

A new stage needs a new consumer group too. Under the old group it would resume from the old
stage's committed offsets and silently miss everything before them. The default group therefore
moved with the stage, to `sf-aggregator-v2`; a new group starts at the earliest retained offset,
so the new stage is rebuilt from the normalized topic within its retention.

**Streams and watermarks.** A stream is one (input partition, tenant). Its watermark is the
maximum event time applied so far minus `out_of_order`, persisted in `sf_watermark`. It never
decreases. Before a stream's first event it has no watermark and nothing of it is final.

Why per partition and tenant:

- Partitions are consumed independently, so no member waits for another partition's progress.
  There is no group-wide minimum watermark.
- Per tenant, one tenant's clock, or one tenant replaying old data, cannot make another tenant's
  events late. The contract test "watermarks are per tenant" puts tenant A five minutes ahead of
  tenant B; B's events stay on time.

**Window status:**

| Status | Condition | Meaning |
|--------|-----------|---------|
| open | watermark < end | more on-time events expected |
| closed | end ≤ watermark < end + allowed_lateness | on-time result complete; late events still update it (new revision) |
| final | watermark ≥ end + allowed_lateness, or end of input | never changes again; `finalized_at` and `finalized_by` are recorded |

**Late policy.** An event updates every window containing it that is not final. If some of its
windows are already final (possible with sliding windows), only those are skipped; the
aggregator counts them as `late_window_drops`. An event whose windows are *all* final is late:

- it is not applied and not recorded in the inbox;
- it is dead-lettered with reason `late_event`, its event time and the watermark it was judged
  against;
- a replay judges it late again (the watermark never decreases) and republishes the dead letter,
  so late dead letters are at-least-once.

**Batch boundaries do not matter.** Records are judged one by one in offset order against the
watermark as advanced by the earlier records, also inside one batch. Evidence:

- The contract test "results independent of batch boundaries" applies one disordered stream
  (with redeliveries, conflicts, partially and fully late events, sliding windows) with batch
  sizes 1, 7, 100 and the whole stream. Every run equals a sequential oracle in windows, status,
  open-window counts and counters.
- The end-to-end scenario does the same with a crash after a state commit, a takeover and a
  rebalance, with members that use batch sizes 7, 1 and 100.
- A mutation that judges every record against the watermark at the start of the batch fails
  both.

**Idle streams.** A stream's watermark advances only with its own events. Windows of a tenant
that stops sending stay open or closed until that tenant sends later events. There is no
wall-clock idle timeout, because it would make results depend on processing speed and outages.
When a stage's input is complete (a bounded backfill, a demo, decommissioning a stage), an
operator declares it explicitly:

```bash
streamforge state watermarks   -config configs/local/aggregator.json
streamforge state end-of-input -config configs/local/aggregator.json           # dry run: prints what would happen
streamforge state end-of-input -config configs/local/aggregator.json -yes      # finalizes every window
```

End of input takes every ownership lock of the stage, then sets `sf_stage.end_of_input_at` and
finalizes all non-final windows (`finalized_by = 'end_of_input'`), writing their final snapshots
to the outbox in the same transaction. Every batch reads the stage
row `FOR SHARE`, so a batch in flight, even on a partition acquired for the first time during
the command, either commits before the flag is set (and its windows are finalized) or sees the
flag. Afterwards every new event
of the stage is late; replays of applied events are still duplicates.

**Future event times.** An event later than now + `max_future_skew` would advance its watermark
and make every on-time event of the tenant late. The aggregator dead-letters it
(`future_event_time`) before it reaches the store. This is the one wall-clock check; the
ingestion gateway enforces the same bound, so this is a second line of defense.

**Upstream stalls count as disorder.** The normalized topic is keyed by aggregation key, so each
aggregator stream mixes events from every raw partition. Its watermark follows the fastest raw
partition. If one raw partition stops (a processor dies without leaving the group, and its
partitions wait for the session timeout before they are reassigned), the others keep pushing the
watermark forward. When the stalled backlog is replayed, its events can be behind the watermark by
the length of the stall. Events are only safe if `out_of_order` + `allowed_lateness` exceeds the
longest upstream stall: session timeout + restart + the time to catch up. An immediate restart does
not shorten the stall. The new process joins under a new member ID, and the dead member keeps its
partitions until its session expires, as in studies D1 and D3. Failure study E measured
this ([failure results](../benchmarks/failure-results.md#e-rebalance)). With a 15 s bound and the
15 s session timeout, 132 on-time events of one window were dead-lettered as late. The defaults
(10 s + 1 m against a 15 s session timeout) leave about 55 s of margin. Such events are not lost:
they are dead-lettered with reason `late_event` and counted by accounting. A replay judges them
late again, so a too-small bound must be fixed in a new stage, not by replay.

**Bounded state.** `max_open_windows` bounds the non-final window *rows* of a stream: keys ×
metrics × open windows. Overlap is bounded by the spec (at most 60 windows per event), row size
by the contract's field limits, and the number of tenants by the token registry. A batch that
would exceed it is rolled back and the partition stalls with an explicit error (`limit_errors`)
instead of dropping data. Raising the limit, or lowering `allowed_lateness` and `out_of_order`,
resolves it. With finalization, the open set is about (`window_size` + `out_of_order` +
`allowed_lateness`) / `window_slide` windows per key and metric: 2 to 3 with the defaults. The
synthetic workload (4 entities per event type and tenant, at most 3 metrics) stays far below the
default of 10,000.

**Timestamps before 1970** are not supported: contracts reject them. The window arithmetic still
floors correctly for them.

**Upgrade from milestone 8.** Migration `0002_event_time.sql` is additive:

- existing window rows keep their values;
- `window_end` is backfilled;
- `partition` stays NULL, because the writer of a legacy row is unknown.

Legacy rows are read-only for event-time processing: a write fails with `ErrOwnership`. A
watermark never finalizes them; only end of input does. `TestUpgradeFrom0001` applies 0001 alone,
writes milestone-8 rows, upgrades, and checks all of this.

## Schema and migrations

Tables:

- `0001_state.sql`:
  - `sf_partition_owner`
  - `sf_partition_progress`
  - `sf_inbox` (PK `tenant_id, stage, event_id`)
  - `sf_inbox_conflict`
  - `sf_window_state` (PK `tenant_id, stage, aggregation_key, metric, window_size_ms, window_start`)
  - `sf_schema_migrations`
- `0002_event_time.sql`:
  - `sf_stage` (window definition, end of input)
  - `sf_watermark` (PK `stage, partition, tenant_id`: maximum event time, open windows)
  - adds `partition`, `window_end`, `finalized_at`, `finalized_by` to `sf_window_state`, plus the
    partial index `sf_window_state_open (stage, partition, tenant_id, window_end) WHERE
    finalized_at IS NULL` used by finalization
- `0003_outbox.sql`:
  - `sf_outbox` (one row per window revision, with relay lease and publish state)
  - adds `outbox_pending` to `sf_partition_progress`
  - renumbers existing revisions to the content rule (count, or count + 1 once final), adds the
    CHECK constraint `sf_window_state_revision`, and backfills one outbox row per existing
    window (see [upgrade](outbox.md#upgrade-from-milestone-9))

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
1-minute tumbling windows. `EXPLAIN (ANALYZE, BUFFERS)`; the test fails if any of the plans
becomes a sequential scan.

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

## finalize_scan (finalization step: non-final windows of one stream up to the cut)
Index Only Scan using sf_window_state_open on sf_window_state w (actual rows=75.00 loops=1)
  Index Cond: ((stage = 'agg'::text) AND (partition = 0) AND (tenant_id = 'tenant-3'::text)
               AND (window_end <= '2026-03-01 00:10:00+00'::timestamp with time zone))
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
- **Windows.** Final windows never change, so they may move out of the hot table. Moving them
  (export to the analytics store, milestone 11; retention, milestone 12) is not implemented yet.
  Non-final windows are bounded per stream by `max_open_windows`. Late events are not in the
  inbox, so inbox retention must cover the replay horizon, not the lateness bound.

The outbox is bounded separately: unpublished rows per input partition by `max_pending_outbox`
(default 100,000; the partition stalls above it), published rows by the relay's pruning
(`relay.prune_after`, default 24 h). Rows the broker refused permanently are parked and kept for
an operator.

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
harmless. The reset is not automated: [restore and replay](../runbooks/restore-replay.md) gives the
procedure.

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
- half-open boundaries, tumbling and sliding;
- out-of-order events within the bound, allowed lateness, finality (final windows never change,
  late events stay late on replay);
- watermarks per tenant;
- window ownership by one partition;
- the open-window limit;
- end of input;
- immutable stage definitions;
- results independent of batch boundaries (sizes 1, 7, 100 and whole stream);
- whole-batch rejection;
- byte ordering;
- concurrent partitions with shared identities.

PostgreSQL-only tests cover:

- migrations on an empty database, repeated, and four concurrent migrators;
- a tampered checksum;
- a failing migration rolling back;
- an upgrade from 0001 with milestone-8 rows;
- watermarks and final windows surviving a restart (new pool, new owner);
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

- disordered input with late events, a crash, a takeover and a rebalance, with batch sizes 7, 1
  and 100;
- a rebalance under at-least-once input;
- a crash after the state commit but before the offset commit;
- a zombie owner.

A real Kafka + PostgreSQL test crashes a member at the same point. Expected windows come from an
independent integer oracle computed from the generator's inputs. A mutation that disables inbox
deduplication makes all three in-process scenarios fail.
