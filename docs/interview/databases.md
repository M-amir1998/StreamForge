# Databases

PostgreSQL holds the authoritative aggregation state (`internal/state/postgres`) and, in this repository, also
the analytics projection (`internal/analytics/pgproj`, schema `sf_analytics`). ClickHouse was **not** built:
the projection's design is written so that a column store could implement it, but no ClickHouse code or test
exists.

References: [architecture: state](../architecture/state.md), [storage model](../architecture/storage-model.md),
[analytics](../architecture/analytics.md). Most tests on this page need PostgreSQL: they are marked "(Docker)"
and run with `scripts/test/integration.sh up`, then `scripts/test/integration.sh test ...`, then
`scripts/test/integration.sh down`. The in-memory store (`state.Memory`) runs the same contract without Docker.

## 1. ACID and one transaction per batch

**Idea.** A transaction is atomic (all or nothing), consistent (constraints hold after it), isolated (concurrent
transactions do not see each other's partial work, to a degree set by the isolation level) and durable (a
committed transaction survives a crash). Putting every change that must agree into one transaction removes a
whole class of partial-failure states.

**In the code.** `postgres.Store.Apply` opens one transaction per batch, and `Store.applyTx` writes, in order:

1. the inbox rows of applied identities;
2. identity conflicts;
3. window accumulators (an upsert);
4. watermarks per (partition, tenant), and finalization of windows the watermark has passed;
5. one outbox row per changed window (`emitOutbox`);
6. the partition's progress.

Limits are checked inside the same transaction: `state.ErrStateLimit` (`max_open_windows`) and
`state.ErrOutboxFull` (`max_pending_outbox`) roll everything back.

**Question.** What inconsistent state would be possible if the outbox row were written in a second transaction
after the window update?

<details>
<summary>Expected reasoning</summary>

A crash between the two commits would leave a changed window with no outbox row. That revision would never be
published, and the projection would stay behind the state until some later event touched the same window, if
ever. Reconciliation would report the window as lagging forever. In one transaction, either both exist or
neither does, and the redelivered batch recreates both.

</details>

**Exercise.** In `state.Memory` ([`internal/state/memory.go`](../../internal/state/memory.go)), find how the
in-memory store gets the same all-or-nothing behaviour (`FailBeforeCommit` and `FailAfterCommit` are its test
hooks). Then run the
contract test that checks a failure before commit leaves nothing.

**Verify.**

```bash
go test -count=1 -run 'TestFailureBeforeCommitLeavesNoState|TestMemoryContract' -v ./internal/state/
scripts/test/integration.sh test -run 'TestDatabaseErrorRollsBackWholeTransaction|TestPostgresContract' -v ./internal/state/postgres/   # (Docker)
```

## 2. Isolation levels and locking

**Idea.** READ COMMITTED gives each *statement* a fresh snapshot; it allows another transaction's commit to
become visible between two statements of yours. REPEATABLE READ and SERIALIZABLE give the whole transaction one
snapshot and abort on conflicting writes, which the caller must retry. Explicit row locks (`SELECT ... FOR
UPDATE`) give targeted mutual exclusion under READ COMMITTED without aborting unrelated work.

**In the code.**

- `Store.Apply` uses `pgx.TxOptions{IsoLevel: pgx.ReadCommitted}`.
- The first statement locks the partition's ownership row `FOR UPDATE` and compares its epoch with the
  session's. A different epoch means a newer owner exists: `state.ErrFenced`. `Store.Acquire` increments the
  epoch when a session starts.
- The stage row is read `FOR SHARE`, so concurrent batches share it while `Store.EndOfInput` waits for them.
- The window upsert updates only rows whose `partition` matches and that are not final. If fewer rows come back
  than were sent, another partition owns one of the windows: `state.ErrOwnership`.
- Across partitions, two transactions can insert the same `(tenant, stage, event_id)`. The insert uses
  `ON CONFLICT DO NOTHING`. If fewer rows were inserted than planned, the batch fails with
  `errConcurrentIdentity` (transient), and the retry sees the identity as a duplicate.
- Rows are written in a sorted order (`sortedByIdentity`), so two transactions that touch the same keys take
  their locks in the same order.

**Question.** Why READ COMMITTED with explicit locks, instead of SERIALIZABLE?

<details>
<summary>Expected reasoning</summary>

- The only conflicts that matter are known in advance: ownership of the partition (one row) and identities
  inserted concurrently (detected by the row count). Both are handled explicitly and cheaply.
- SERIALIZABLE would also detect them, but by aborting transactions with serialization failures, including
  false positives from predicate locks on index pages. Each abort redoes a whole batch of up to `max_batch`
  records. Throughput here is limited by the cost per transaction (Study B2), so extra aborts are expensive.
- The cost of the chosen design: correctness depends on every writer following the protocol (lock the owner
  row first). The contract suite and `TestFencingUnderConcurrentOwners` check it.

</details>

**Exercise.** Two aggregator sessions, epochs 4 and 5, both believe they own partition 2. Walk through what each
one's next `Apply` does, statement by statement, and which one commits.

**Verify.**

```bash
go test -count=1 -run 'TestSupersededOwnerIsFenced|TestNoSessionFailsClosed' -v ./internal/aggregator/
scripts/test/integration.sh test -run TestFencingUnderConcurrentOwners -v ./internal/state/postgres/   # (Docker)
```

## 3. Indexes and query plans

**Idea.** A B-tree index serves equality and range lookups on a prefix of its columns, in its sort order. A
*partial* index covers only rows matching a predicate, so it stays small. An *index-only* scan answers from the
index when the visibility map says the heap pages are all-visible. The planner chooses using statistics; a
plan built from wrong statistics can be very slow.

**In the code.**

- Primary keys: `sf_inbox (tenant_id, stage, event_id)`; `sf_window_state (tenant_id, stage, aggregation_key,
  metric, window_size_ms, window_start)` ([migrations](../../internal/state/postgres/migrations/)).
- Partial indexes: `sf_window_state_open ... WHERE finalized_at IS NULL` (0002); `sf_outbox_pending ... WHERE
  published_at IS NULL AND parked_at IS NULL` (0003).
- Byte-order collation: migrations 0004 and 0005 give key columns `COLLATE "C"`, so the index order matches Go's
  string comparison and keyset pagination computed in Go agrees with SQL.
- `TestExplainPlans` captures three plans on 20,000 synthetic inbox rows and fails on any sequential scan; the
  committed plans are in [state: query plans](../architecture/state.md#query-plans-synthetic-data).
- `plan_cache_mode = force_custom_plan` in `postgres.Open`, with the measured reason in its comment.

**Question.** Why can the finalization query be an index-only scan, and why does it stay fast as history grows?

<details>
<summary>Expected reasoning</summary>

`sf_window_state_open` is on `(stage, partition, tenant_id, window_end)` and contains only non-final windows.
The finalization step needs exactly those columns for exactly those rows, so the index answers it, and the heap
is read only for pages not marked all-visible. Final windows leave the index when `finalized_at` is set, so the
index size follows the number of *open* windows (bounded by `max_open_windows` per stream), not the total
history.

</details>

**Exercise.** [Exercise 9: analyze EXPLAIN output](exercises/09-explain.md), including the cached generic plan
that this project measured at 381 ms for 200 keys against 15,000 inbox rows.

**Verify.**

```bash
scripts/test/integration.sh test -run 'TestExplainPlans|TestNoGenericPlanFromAnEmptyTable|TestWindowsAfterUsesThePrimaryKey' -v ./internal/state/postgres/   # (Docker)
```

## 4. MVCC

**Idea.** PostgreSQL never updates a row in place. An `UPDATE` writes a new tuple version and marks the old one
dead (its `xmax` is set); readers see the version that their snapshot allows. Dead versions are removed by
vacuum. If the new version fits on the same page and no indexed column changed, PostgreSQL can make a
heap-only-tuple (HOT) update and skip writing new index entries.

**In the code.**

- `sf_window_state` is created `WITH (fillfactor = 80)`, leaving room on each page for HOT updates of the
  accumulators, which change on every batch (`0001_state.sql`, and the reasoning in
  [state: bounds and retention](../architecture/state.md#bounds-and-retention)).
- The window upsert ends with `RETURNING tenant_id, (xmax = 0) AS inserted`. A freshly inserted row has
  `xmax = 0`; a row updated by `ON CONFLICT DO UPDATE` does not. The store uses this to count *new* windows per
  tenant for the `max_open_windows` limit, without a second query.

**Question.** Which update of `sf_window_state` cannot be a HOT update, and why?

<details>
<summary>Expected reasoning</summary>

Finalization sets `finalized_at`, which appears in the predicate of the partial index `sf_window_state_open`.
The row leaves that index, so the index must change and the update cannot be HOT. Accumulator updates
(`count`, `sum`, `min`, `max`, `revision`) touch no indexed column and can be HOT when the page has room.

</details>

**Exercise.** On the integration database (Docker), run a few hundred batches with the aggregator tests, then
query `pg_stat_user_tables` for `n_tup_upd` and `n_tup_hot_upd` on `sf_window_state`. Predict the ratio before
you look. This repository does not record that ratio; you would be the first to measure it.

**Verify.**

```bash
go test -count=1 -run 'TestAggregatesAndDeadLettersInvalidRecords|TestOpenWindowLimitStallsThePartition' -v ./internal/aggregator/
```

## 5. OLTP (PostgreSQL) and OLAP (ClickHouse)

**Idea.** An OLTP database serves many small transactions on rows: point lookups, updates, constraints. An OLAP
column store serves scans and aggregations over many rows: columns are stored and compressed separately,
inserts are batched, and updates are expensive or asynchronous. Duplicate control in a column store is usually
done at query time.

**In the code.**

- The state is OLTP work: per-identity lookups and per-window upserts in short transactions.
- The projection is append-only: `sf_analytics.aggregate_revisions` stores every revision once (primary key on
  `output_id`), and `pgproj.latestStatement` picks the latest revision with `DISTINCT ON ... ORDER BY revision
  DESC`. Nothing is updated in place, and queries do not rely on uniqueness
  ([`internal/analytics/pgproj/pgproj.go`](../../internal/analytics/pgproj/pgproj.go)).
- ClickHouse was not installed: free disk was below the project's reserve, so the image was not pulled
  ([analytics](../architecture/analytics.md)). What a ClickHouse backend would change is written down but not
  built or tested ([analytics: what a ClickHouse backend changes](../architecture/analytics.md#what-a-clickhouse-backend-changes)).

**Question.** If the projection moved to ClickHouse `MergeTree`, which guarantee would you lose, and why would
queries still be correct?

<details>
<summary>Expected reasoning</summary>

- Lost: the primary key on `output_id`, so a replayed revision is stored as an extra row. Insert deduplication
  and `ReplacingMergeTree` merges might remove some, but asynchronously and without a guarantee.
- Still correct: revisions of a window are unique and the query picks the highest per window (`argMax(...,
  revision)` or `LIMIT 1 BY` the window ordered by revision descending). Duplicates of the same revision are
  identical, so which copy is chosen does not matter.
- Also lost: the sink's divergence check (same `output_id`, different content), which would move into
  reconciliation.
- Say clearly in an interview that this is a design argument; StreamForge has no ClickHouse code.

</details>

**Exercise.** Write the ClickHouse `CREATE TABLE` and the latest-revision query for the `windows` endpoint from
the description in [analytics](../architecture/analytics.md#what-a-clickhouse-backend-changes). Then list which
tests in `projtest.Run` ([`internal/analytics/projtest/projtest.go`](../../internal/analytics/projtest/projtest.go))
would have to change because they assume idempotent inserts.

**Verify.**

```bash
go test -count=1 ./internal/analytics/                          # the in-memory projection runs the same suite
scripts/test/integration.sh test -run 'TestPostgresProjectionContract|TestLatestUsesTheWindowIndex' -v ./internal/analytics/pgproj/   # (Docker)
```

## 6. Retention

**Idea.** Every store that grows with input needs a retention rule, and every retention rule shortens what can
be replayed or deduplicated. The rule must be derived from the guarantee, not chosen for disk space alone.

**In the code.**

| Data | Retention | Where |
|------|-----------|-------|
| Kafka topics | bounded by time and bytes per partition (raw and normalized: 3 days) | `topics.Local` |
| `sf_inbox` | **none**: no `DELETE` on it exists | [state: bounds and retention](../architecture/state.md#bounds-and-retention) |
| `sf_outbox` published rows | pruned after `relay.prune_after` (default 24 h) | `Store.Prune`, `outbox.Relay.Run` |
| Parked outbox rows | kept for an operator | `Store.Park` |
| Projection | superseded revisions pruned; the latest of each window kept | `pgproj.Store.PruneSuperseded`, `app.PruneLoop` |

**Question.** Someone proposes deleting inbox rows older than 7 days to save space. What breaks, and what would a
safe rule need?

<details>
<summary>Expected reasoning</summary>

- Any redelivery of an event whose inbox row is gone counts it again: a Kafka replay from an old offset, a DLQ
  replay of an old dead letter, or a client retrying a very old `outcome_unknown`. The window state would be
  inflated.
- A safe rule ties inbox retention to the *replay horizon*: the longest time after which any path can still
  deliver the event (Kafka retention, the DLQ's 14 days, the client's retry window), plus a margin, and makes
  the replay tools refuse anything older. Late events are not in the inbox, so the lateness bound does not
  matter for this.
- The repository documents the inbox's growth as a known limitation, not as solved.

</details>

**Exercise.** Read `TestPruneLoopKeepsLatestRevisions` and `pgproj.Store.PruneSuperseded`. Explain why the prune
deletes a revision only if a *higher* revision of the same window exists, and what a query would return if it
deleted by age alone.

**Verify.**

```bash
go test -count=1 -run TestPruneLoopKeepsLatestRevisions -v ./internal/app/
go test -count=1 -run TestRunStopsOnCancelAndPrunes -v ./internal/outbox/
```
