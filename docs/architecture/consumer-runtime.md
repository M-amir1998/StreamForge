# Consumer runtime

`internal/consumer` runs one consumer-group member on top of `broker.GroupConsumer`. Services
supply a `Handler`; the runtime owns polling, partition sessions, flow control, offsets and
rebalances. The processor (`serve processor`) is the first user; the aggregator and the sink
reuse it in later milestones.

```
            ┌──────────── poll loop (one goroutine) ─────────────┐
 Kafka ───▶ │ flow control → Poll → dispatch → periodic commit   │
            └────────────────────┬───────────────────────────────┘
                                 │ records of partition p
                    ┌────────────▼────────────┐
                    │ session(p): tracker +   │   lane = hash(key) % Lanes
                    │ lanes[0..L) queues      │──▶ lane workers ─▶ Handler
                    └─────────────────────────┘   (complete → tracker)
```

## Partition sessions and ownership

Each assignment of a partition starts a **session**: fresh lane queues, fresh offset tracker,
own context. Revocation or loss ends it. Records are dispatched only to the live session of their
partition.

Both broker implementations invoke listener callbacks only while the member is inside `Poll` or
`Close`. The Kafka adapter gets this from franz-go's `BlockRebalanceOnPoll`: records returned by a
poll keep rebalances blocked until the next `Poll` (which calls `AllowRebalance` first), and polls
wait while a callback runs. So between a poll's return and the next poll, which is where dispatch
and periodic commits happen, ownership cannot change.

The dispatcher **never drops records of an owned partition**. `GroupConsumer` has no seek: a record
that was fetched but not handed to a worker would be skipped for good once a later offset was
committed. Records for a partition without a live session would mean a broken callback guarantee.
They are counted (`NotOwned`) and logged as errors, and tests assert the count is zero.

## Safe commits

Lanes complete out of order. The per-session tracker registers offsets in dispatch order and
marks them complete as handlers succeed. The commit point is one past the last offset of the
longest fully completed prefix. Kafka offsets may have gaps (compaction, transaction markers), so
the tracker never assumes `offset+1`.

Commits are serialized by one mutex that covers computing the offsets, the `Commit` call and
recording the result. Committed offsets therefore only move forward. Periodic commits skip sessions
that are being revoked, because the revoke path commits those.

`RebalanceInProgress`, `IllegalGeneration` and similar errors map to `ErrStaleGeneration`. On the
periodic path they are logged at debug level and retried on the next tick. They are not treated as
fatal.

## Ordering

Within a partition, records with the same key are handled in offset order. The lane is chosen by
hashing the key, and a lane is sequential. With `Lanes=1` the whole partition is sequential. For
the processor the key is the producer's partition key, so the guarantee is per producer key.
Normalized output is re-keyed by `(tenant, aggregation key)`. Ordering across different raw keys
never existed, and event-time windows (milestone 9) handle that disorder.

## Flow control (bounded memory)

The poll loop alone calls `Pause` and `Resume`:

| Condition | Action |
|-----------|--------|
| new session | `Resume`: the Kafka client keeps a partition paused across revoke/reassign, so a session that inherited a pause would otherwise stall silently |
| pending ≥ `HighWatermark` | `Pause` |
| paused and pending ≤ `LowWatermark` | `Resume` |

"Pending" means dispatched records that are not yet committable, so in-flight records count. One
poll may overshoot the high watermark by at most `MaxPoll`, which makes the per-partition bound
`HighWatermark + MaxPoll` records. The poll loop never blocks on a full queue. Blocking it would
also block rebalances and heartbeat-driven progress.

## Handler failures

A failed handler attempt is retried with full-jitter backoff (`Retry` policy) without an attempt
limit. A partition that keeps failing fills up and pauses, and its commit point stays put while
other partitions continue. Turning a poison record into a DLQ effect is the handler's job: the
processor publishes DLQ/quarantine records for bad input. Infrastructure failures, such as a broker
that won't acknowledge, are retried until they recover or the partition moves.

## Rebalance, loss and shutdown

**Revoke** (`OnRevoked`):
1. Detach the sessions; detaching is idempotent.
2. Stop dispatch and wake lanes. Lanes finish their current attempt. They don't retry, and a backoff
   sleep ends early.
3. Wait up to `DrainTimeout`, then cancel any handlers still running.
4. Commit each session's completed prefix while the partition is still owned.

`DrainTimeout + CommitTimeout` must be below the group's rebalance timeout (validated at startup).
Otherwise the member is evicted while it is still draining.

**Lost** (`OnLost`, e.g. session expiry): sessions are cancelled without committing, because
ownership is already gone. Uncommitted work is redone by the next owner.

**Shutdown** (context cancelled): polling stops, then every session goes through the revoke steps
and the member leaves the group. The `OnRevoked` fired by `Close` finds nothing left to do.

The delivery guarantee is **at-least-once**. Work done after the last commit, whether cancelled
stragglers, lost sessions or crashes, is redone. Effects therefore carry deterministic IDs, and
downstream state deduplicates by identity (PostgreSQL inbox, milestone 8).

## Partition sessions with external state (`Sessions`)

A handler that keeps per-session state implements `consumer.Sessions`. The aggregator uses it to
take a fencing epoch from PostgreSQL.

- **StartSession** runs in `OnAssigned` before any record of the new session is dispatched. Its
  value is attached to every handler context of the session (`consumer.SessionValue`). It is
  retried `SessionStartAttempts` times (default 3, each bounded by `CommitTimeout`).
- **If StartSession still fails**, the runtime fails closed: `Run` stops polling and returns the
  error. The records of that poll are not dispatched, so nothing is handled without a session.
- **EndSession** runs exactly once per started session after it was released (drained and
  committed) or lost.
- **A handler error wrapping `consumer.ErrFenced`** ends the session's processing for good:
  - no retries;
  - queued and later records are not handled (counted in `Stats.Fenced`);
  - the partition is paused;
  - only the prefix completed before the fence is committed.

  `/status` shows `fenced: true` for that partition until the next rebalance moves it.

## Configuration

| Setting | Default | Notes |
|---------|---------|-------|
| `consumer.max_poll` | 500 | records per poll |
| `consumer.lanes` | 4 (processor) | per partition; 1 for stateful handlers that batch per partition |
| `consumer.max_batch` | 100 | records per handler call |
| `consumer.high_watermark` / `low_watermark` | 2000 / 1000 | per partition |
| `consumer.commit_interval` | 1s | periodic commit |
| `consumer.drain_timeout` | 10s | with `CommitTimeout` 10s, must stay below `broker.rebalance_timeout` (45s) |
| `broker.session_timeout` | 15s | |

## Evidence

- `internal/consumer/*_test.go` (memory broker and a scripted fake consumer):
  - key order across lanes;
  - no commit past an unhandled offset, checked by a wrapper on every commit;
  - retries;
  - backpressure bound;
  - two-member rebalance under load with an ownership-overlap detector;
  - drain timeout at shutdown;
  - lost session redo;
  - revoke and reassign inside one poll.

  The suite passes 20 consecutive runs under `-race`.
- `internal/consumer/kafka_integration_test.go` (real Kafka 4.4):
  - rebalance under load: every record is handled, there is no concurrent ownership, and
    committed equals the log end;
  - pause → revoke → reassign: a mutation that removed the new-session `Resume` made this test
    time out.
