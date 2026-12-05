# ADR 0005: One PostgreSQL transaction for inbox, windows and outbox

## Status

Accepted (milestones 8 to 10).

## Context

The aggregator turns a stream that contains duplicates into exact window totals. It must also publish every
change of a window downstream. If the deduplication marker, the window update and the downstream message were
written separately, a crash between two of them would either double count or lose a change.

## Decision

- **PostgreSQL 18.7 is the authoritative state store.** For each batch of one partition, `Store.Apply`
  (`internal/state/postgres/store.go`) runs one READ COMMITTED transaction that:
  1. locks the ownership row and checks the fencing epoch;
  2. inserts new identities into the inbox `sf_inbox` (primary key `tenant_id, stage, event_id`);
  3. folds window deltas into `sf_window_state` with exact `numeric(38,6)` upserts;
  4. advances watermarks and finalizes windows;
  5. writes one snapshot per changed window to `sf_outbox`;
  6. advances `sf_partition_progress` monotonically.
- **Kafka offsets are committed only after that transaction commits.** They are a resume hint; the inbox
  makes any overlap harmless.
- **Ownership fencing:** `Acquire` increments an epoch when a partition is assigned. A transaction with an
  older epoch fails with `ErrFenced`.
- **A relay** claims outbox rows with a lease (`FOR UPDATE SKIP LOCKED`), publishes them, and marks only
  acknowledged rows. No transaction stays open during a publish.
- **Every pool sets `plan_cache_mode=force_custom_plan`**, after a cached generic plan built on an empty
  inbox made lookups take 0.5 to 2.6 s per batch ([storage model](../architecture/storage-model.md#the-plan_cache_mode-setting)).

## Alternatives considered

- **Upsert windows without an inbox.** Rejected: a redelivered batch would count again. A mutation that
  disables inbox deduplication fails three end-to-end scenarios.
- **Publish to Kafka from the aggregator after its commit** (dual write). Rejected: a crash between commit and
  publish loses the change; publishing first can expose a change that then rolls back
  ([outbox](../architecture/outbox.md)).
- **SERIALIZABLE isolation.** Not needed: the ownership row lock serializes each partition's writes, the inbox
  key decides first-writer-wins, and upserts are atomic. Serialization failures would still be retried.
- **A process-local ownership flag.** Rejected by the specification: it cannot fence a paused or partitioned
  old owner. In the recorded takeover test, 101 transactions of the old owner were fenced and none committed
  after the takeover.
- **Revision as a transaction counter.** Rejected: batch boundaries would change revision numbers. Revisions
  are `count`, or `count + 1` once final.

## Consequences

- Each identity contributes to window state at most once, on at-least-once input, within the stated
  assumptions ([delivery semantics](../architecture/delivery-semantics.md)).
- Throughput is bounded by transactions per second. Study B2: with 16 records per transaction the aggregator
  fell behind at 2,000 events/s; with 256 and 500 it kept up
  ([results](../benchmarks/results.md#b2-aggregator-records-per-transaction-2000-eventss)).
- One database instance, no replication. The inbox and final windows have no retention yet.
- The outbox relay produces byte-identical duplicates after a crash; consumers keep the highest revision.

## References

- `go.mod`: `github.com/jackc/pgx/v5` v5.13.0
- `compose.yaml`: `postgres:18.7-alpine` (pinned by digest)
- [State](../architecture/state.md), [outbox](../architecture/outbox.md), [storage model](../architecture/storage-model.md)
