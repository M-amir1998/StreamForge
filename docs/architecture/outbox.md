# Transactional outbox and the aggregate topic

The aggregator's results live in PostgreSQL (`sf_window_state`, see [state](state.md)). Downstream
consumers, and the analytics projection planned for milestone 11, read them from the Kafka topic
`sf.aggregate.v1`. Publishing from the aggregator's transaction directly would be a dual write. If
the process died between the commit and the publish, the change would be lost; if it published
first and the transaction then rolled back, a change that never happened would be visible.

The outbox removes the dual write:

1. The same transaction that changes a window writes a snapshot of it to `sf_outbox`. The window
   and its snapshot commit together or not at all.
2. A relay reads committed outbox rows, publishes them and records which ones the broker
   acknowledged.

The relay can fail at any point without losing a change. The cost is duplicates, which the record
design makes harmless.

## What is written

Every Apply transaction writes one row per window it changed (updated by an applied event, or
finalized by the watermark), after all of the batch's window updates. End of input writes the
final snapshot of every window it finalizes. A window updated and finalized in the same batch
gets one row, its final snapshot. Windows the batch did not change get no row.

A row is a full snapshot: count, sum, min, max, status and revision, read back from
`sf_window_state` inside the transaction. It is not a delta, so a consumer does not need earlier
rows to interpret it.

## Revisions come from content

A window's revision is derived from its content, not from how many transactions touched it:

| Window | Revision |
|--------|----------|
| provisional (open or closed) | `count`: the number of contributions folded in |
| final | `count + 1` |

PostgreSQL enforces this with the CHECK constraint `sf_window_state_revision`.

The rule matters for exactly-once *effects*. With a counter of transactions, the same input split
into batches of 7 or of 100 would give the same window different revision numbers, and a replay
after a crash could publish "revision 4" twice with different content. With content-derived
revisions, one (window, revision) pair always denotes the same snapshot. Its `output_id`, a hash
of the window identity and the revision (see [data contracts](data-contracts.md#aggregate-records-sfaggregatev1)),
and its encoded bytes are identical however often it is produced. The contract test
`OutboxRevisionsIndependentOfBatchBoundaries` applies one disordered stream in batches of 1, 7 and
100 on both stores and compares the published snapshots.

A final revision is always greater than every provisional one (count + 1 > count), and a final
window never changes again, so "highest revision wins" also means "final wins".

## The relay

`internal/outbox` runs one relay per aggregator process (`relay.enabled`, default on). Each cycle:

1. **Claim** up to `relay.batch` (default 500) unpublished, unparked rows whose lease is free or
   expired, in ID order. Claiming sets `lease_owner`, `lease_until = now() + relay.lease` and
   increments `attempts`. The claim is a single `UPDATE … FROM (SELECT … FOR UPDATE SKIP LOCKED)`
   statement. No transaction stays open while publishing.
2. **Publish** the rows as aggregate records keyed `tenant_id|aggregation_key`, so all revisions
   of one window land on one partition.
3. **Mark** only the rows the broker acknowledged (`published_at = now()`), in one transaction
   that also decrements the per-partition backlog counters.
4. **Release** rows whose publish failed, so the next cycle retries them at once instead of
   waiting for the lease.
5. **Park** rows the broker refused permanently (`ErrRecordTooLarge` that is not ambiguous):
   `parked_at` and `last_error` are set, the row is kept, and the relay moves on. One bad record
   does not block the queue.

Marking and releasing use a context detached from the relay's cancellation, bounded by 5 s, so a
graceful stop that lands between the acknowledgement and the mark still records the batch
(`TestStopAfterAcknowledgementStillMarks`). Without that, every restart would republish up to one
batch.

Failed cycles back off (`retry.Policy`, 100 ms to 5 s with jitter). A cycle that published a full
batch is followed by the next one immediately; otherwise the relay waits `relay.interval`
(200 ms).

### Leases

A claim is a lease, not a lock held for the duration of the publish. Concurrent relays, for
example one per aggregator replica, skip each other's leased rows and do disjoint work
(`TestConcurrentRelaysDoDisjointWork`: three relays, every revision published exactly once).

If a relay dies, its leased rows become claimable when the lease expires. The lease must exceed
the longest a publish can take. Otherwise a slow but live relay's rows would be claimed and
published a second time. Configuration validation requires `relay.lease` ≥ 2 ×
`broker.produce_timeout` (defaults: 30 s against 5 s).

### Delivery guarantee

Delivery to Kafka is **at least once**:

| Failure | Effect |
|---------|--------|
| relay dies after the broker acknowledged, before marking | rows stay leased; after the lease another relay publishes them again (byte-identical duplicates, at most one batch per failure) |
| mark transaction fails | same as above |
| graceful stop right after the acknowledgement | the batch is still marked (detached, bounded context) |
| broker unavailable or produce times out | rows are released (or the lease expires) and republished; an ambiguous timeout may have been written, so this can duplicate too |
| PostgreSQL unavailable | claim fails, the relay backs off; nothing is published or lost |
| aggregator transaction rolls back | its outbox rows never existed |

Nothing is marked without an acknowledgement. `TestBrokerOutageLosesNothing` covers this. A
mutation that marks before the acknowledgement makes it fail.

### Ordering

The relay claims a window's rows in revision order, but topic order is **not** a contract. A
release after a partial failure, two relays, or a takeover after a lease can put a lower revision
after a higher one on the topic. Consumers must not rely on order. They keep the highest revision
per window.

## Consuming the topic

`aggregate.View` is the reference reduction:

- a record with a higher revision replaces the kept one;
- an equal revision must be identical (counted as a duplicate; different content is
  `ErrDivergent`, which a correct producer cannot cause);
- a lower revision is stale and ignored (counted).

Revisions are never added together. A consumer that folds the topic this way ends with exactly
the windows in `sf_window_state`, whatever the duplicates and order. The analytics sink is such a
consumer ([analytics](analytics.md)).

## Backlog limit

If the relay cannot publish (broker down, relay disabled), unpublished rows accumulate.
`sf_partition_progress.outbox_pending` counts them per input partition. Apply adds the batch's
rows in the progress upsert it already performs, and marking subtracts them. When a batch would
take a partition above `max_pending_outbox` (default 100,000), Apply fails with `ErrOutboxFull`.

The aggregator treats this like any transient store failure:

- the batch is not applied and its offsets are not committed;
- the partition stalls and retries with backoff (`outbox_full` in `/status`);
- consumer lag grows instead of PostgreSQL;
- when the relay catches up, processing resumes where it stopped.

`TestOutboxBacklogStallsThePartition` covers this.

Parked rows remain counted until an operator deals with them. A partition whose limit is used up
by parked rows stalls rather than silently dropping results. Windows written before milestone 9
have no recorded partition. Their backfilled rows are not counted, which is safe because they
belong to the bounded milestone-8 stage.

## Retention

The relay deletes published rows older than `relay.prune_after` (default 24 h) every
`relay.prune_every` (1 min), at most 10,000 per run, oldest first. Unpublished and parked rows are
never deleted. A consumer that needs to rebuild from scratch reads `sf_window_state`, or, from
milestone 12, a replay. It does not read the outbox.

## Operating it

- `/status` on the aggregator admin port has an `outbox` object: `relay_enabled`, `pending`
  (unpublished, including parked), `parked`, `oldest_pending_age_seconds`, and the relay counters
  `published`, `claimed`, `produce_errors`, `parked_by_relay`, `mark_errors`, `pruned`. The
  `stats` object adds `outbox_emitted` and `outbox_full`.
- `streamforge state outbox -config configs/local/aggregator.json` prints the backlog:

  ```text
  outbox: 2 unpublished rows (0 parked), oldest unpublished 1.2s
  ```

- A parked row needs a decision. Its `last_error` says why the broker refused it. The usual cause
  is a record above the topic's `max.message.bytes`, which aggregate records (a few hundred bytes)
  cannot reach with the configured limits.

## Upgrade from milestone 9

Migration `0003_outbox.sql`:

1. renumbers existing revisions to the content rule;
2. adds the CHECK constraint;
3. creates `sf_outbox`;
4. backfills one row per existing window, so every window's current state is published once;
5. initializes the backlog counters.

`TestUpgradeFrom0001` applies 0001, writes a window, applies the rest, and checks three things:

- the revision is 2 (count 2, provisional);
- the backfilled row (partition -1, sum 3.500000) is present, and marking it publishes it although
  its milestone-8 stage was never registered (an earlier version joined `sf_stage` when marking
  and would have republished such rows forever);
- end of input then writes the final snapshot at revision 3.

## Evidence

- State contract cases (memory and PostgreSQL):
  - `OutboxSnapshotPerChangedWindow`
  - `OutboxClaimsAreLeases`
  - `OutboxBacklogLimit`
  - `OutboxEndOfInputEmitsFinalSnapshots`
  - `OutboxRevisionsIndependentOfBatchBoundaries`
- Relay unit tests (`internal/outbox`):
  - every revision published once;
  - a crash after publish and before mark republishes exactly the unmarked batch, byte-identical;
  - a broker outage loses nothing;
  - concurrent relays do disjoint work;
  - a refused record is parked without blocking;
  - `Run` stops on cancel and prunes.
- In-process scenario `event_time_late_events_crash_rebalance` (memory store and PostgreSQL):
  - two relays run during the crash, takeover and rebalance;
  - once the outbox is drained, the aggregate topic reduced by `aggregate.View` equals
    `sf_window_state` byte for byte, with no extra windows.
- Kafka and PostgreSQL (`TestKafkaPostgresCrashReplay`, recorded run):
  - a relay published a batch of 50 to a real topic and died before marking;
  - two relays published the 837 pending rows after the dead relay's lease expired;
  - 887 records were read back: 504 windows plus exactly 50 duplicates, all identical to the
    first copies;
  - the latest revisions equal PostgreSQL.
- Service (`TestIngestProcessorAggregatorKafkaPostgres`): `serve aggregator`'s own relay drained
  all 9 window revisions of the run, and `/status` reports `published` equal to `outbox_emitted`.
