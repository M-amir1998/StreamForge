# Delivery semantics

This page states what StreamForge guarantees about delivery, where the guarantee comes from in the
code, and where it stops. The stage-by-stage tables are in [state](state.md#delivery-semantics),
[outbox](outbox.md#delivery-guarantee), [analytics](analytics.md#write-path-and-its-guarantees) and
[reliability](reliability.md). This page ties them together.

## The guarantee, stated narrowly

- **Transport is at least once.** Every hop (client to gateway, gateway to `sf.raw.v1`, processor,
  aggregator, outbox relay, sink) may deliver a record more than once. No hop drops a record it has
  acknowledged.
- **Durable aggregation effects are idempotent.** Each `(tenant, stage, event_id)` contributes to the
  window state in PostgreSQL at most once, and an event that was accepted and is on time contributes
  once it has been processed. The deduplicating inbox and the window update commit in the same
  transaction ([storage model](storage-model.md)).
- **The analytical layer deduplicates logically.** The aggregate topic carries window *revisions*. The
  projection stores each revision once (primary key on `output_id`), and every query picks the highest
  revision per window. Revisions are never summed ([analytics](analytics.md#query-semantics)).

These hold only under the assumptions below.

| Assumption | Why it matters | Where it is enforced or documented |
|------------|----------------|------------------------------------|
| A replay stays inside Kafka retention | input older than retention cannot be redelivered | `internal/topics` (`Local`: raw and normalized topics keep 3 days, bounded by bytes per partition) |
| The inbox keeps every identity | an identity whose inbox row is gone would count twice | the inbox has **no** retention in the code: no `DELETE` on `sf_inbox` exists ([state, bounds and retention](state.md#bounds-and-retention)) |
| One state transaction per batch | inbox, windows, watermarks, outbox and progress change together or not at all | `Store.Apply` in `internal/state/postgres/store.go` |
| One owner per (stage, partition) at a time | a stale owner must not write | ownership epoch, `sf_partition_owner ... FOR UPDATE` ([fencing](storage-model.md#fencing-epochs)) |
| The normalized topic is not repartitioned | each window has exactly one owning partition | `ErrOwnership`; topic provisioning refuses partition-count changes ([partitioning](partitioning.md)) |
| A stage's window definition never changes | revisions and finality depend on it | `sf_stage`, `ErrStageMismatch` |
| Projection queries pick the latest revision | duplicates and stale revisions are stored or arrive late | `Projection.Latest` (`DISTINCT ON ... ORDER BY revision DESC`) |

## What is not claimed

- **No end-to-end exactly-once.** The PostgreSQL state commit, the Kafka offset commit and the projection
  insert are three separate commits. They are never atomic together.
- **Topics hold duplicates.** `sf.raw.v1`, `sf.normalized.v1`, `sf.aggregate.v1`, `sf.dlq.v1` and
  `sf.quarantine.v1` can each contain the same logical record twice. Consumers must deduplicate.
- **Dead letters are at least once.** A redelivered batch reports its late events and identity conflicts
  again ([state](state.md#delivery-semantics)).
- **Topic order is not a contract** for `sf.aggregate.v1`. A lower revision can arrive after a higher one
  ([outbox](outbox.md#ordering)).
- **The projection is eventually consistent** with the state. Its lag is the relay lag plus the sink lag.
  There is no read-your-writes guarantee ([analytics](analytics.md#write-path-and-its-guarantees)).
- **Filtered events leave no identity**, so accounting cannot prove their fate
  ([replay](replay.md#accounting-report)). The default pipeline has no filters.

## Ambiguous outcomes

An outcome is *ambiguous* when the caller cannot tell whether a write happened. StreamForge never treats an
ambiguous outcome as failure or as success. It retries with the same identity and lets deduplication decide.

| Where | What is ambiguous | How it surfaces | What resolves it |
|-------|-------------------|-----------------|------------------|
| Client to gateway | the request timed out or the connection dropped | no answer | the client retries with the same `event_id` |
| Gateway to Kafka | the record was sent, then `publish_timeout` expired or the connection was lost | HTTP 504 `outcome_unknown`, batch element `unknown`, gRPC `OUTCOME_UNKNOWN` | client retries with the same `event_id`; the inbox absorbs a second copy |
| Processor or aggregator effect to Kafka | a normalized record or dead letter may have been written | `broker.IsAmbiguous(err)`; the batch is not reported handled | the batch is retried; the duplicate effect has the same identity |
| Aggregator `COMMIT` | the connection was lost during `COMMIT` | `postgres: commit outcome unknown` | the retry is a no-op if the commit had happened (inbox) |
| Relay to Kafka | the produce timed out after sending | rows released or lease expires | republished byte-identically; the sink ignores the duplicate |
| Sink insert | the connection was lost at commit | batch error | the retry inserts nothing or inserts the missing rows (`ON CONFLICT (output_id) DO NOTHING`) |

`kafka.Producer.Produce` (`internal/broker/kafka/kafka.go`) returns when its context ends and marks the
records still in flight as ambiguous. Failure study F found that it used to wait past the deadline. The fix
and its tests are recorded in [failure results](../benchmarks/failure-results.md#f-broker-and-database-outage).

The client's side of the contract is in [ingestion](ingestion.md#what-an-acknowledgement-means). The
`event_id` must be stored before the first send and reused on every retry. The semantic hash excludes
`event_id`, `received_at`, `correlation_id` and `traceparent`, so two sends of one logical event hash the
same ([data contracts](data-contracts.md#canonical-payload-and-semantic-hash)).

## The commit prefix rule

A consumer commits offset `c` for a partition only if every record it dispatched below `c` has a durable
effect. The effect is the normalized record, dead letter or quarantine record (processor), the state
transaction (aggregator), or the projection insert (sink). Lanes finish out of order, so the commit point is
the end of the longest *contiguous* completed prefix, not the highest completed offset.

Let `o_1 < o_2 < … < o_n` be the offsets dispatched in one partition session. Kafka offsets can have gaps,
so `o_{k+1}` is not assumed to be `o_k + 1`. Then:

```text
commit_point = o_k + 1   for the largest k such that o_1 … o_k are all complete
             = none      if o_1 is not complete
```

The implementation is `tracker` in `internal/consumer/tracker.go`, driven by `Runtime.dispatch`,
`Runtime.lane` and `Runtime.commit` in `internal/consumer/runtime.go`:

```text
per partition session:
  offs[]   offsets in dispatch order (strictly increasing, gaps allowed)
  done[]   completion flag per entry
  head     first entry not yet known to be complete
  next     commit point, -1 until something completed

add(off):                      # poll loop, in offset order
  if off <= last registered: count a duplicate delivery, return
  append off to offs, false to done

complete(off):                 # lane goroutine, any order, after the effect is durable
  i = binary search for off in offs[head:]
  done[head + i] = true
  while head < len(offs) and done[head]:
      next = offs[head] + 1
      head = head + 1

commit(sessions, final):       # every commit_interval, and on revoke and shutdown
  lock commitMu
  for each session p:
      if not final and p is being revoked: skip          # the revoke path commits it
      if p.next > p.lastCommitted: offsets[p] = p.next
  Commit(offsets)                                       # broker commit
  if success: p.lastCommitted = p.next for each committed p
  unlock commitMu
```

Two properties follow.

- **Safety.** `next` only moves past an entry whose `done` flag is set, so no committed offset covers an
  unfinished record. The runtime tests wrap the consumer (`checked` in `internal/consumer/runtime_test.go`)
  and verify at every commit that all lower offsets were handled.
- **Monotonicity.** One mutex covers computing, calling and recording the commit, and only a larger
  `next` is sent. Committed offsets never move backwards.

A record that is never completed blocks its partition's commit point. Handlers retry in place without an
attempt limit. Record-specific failures become dead letters, so only infrastructure failures can hold the
point ([reliability](reliability.md#error-classification)).

## Sequences

### Accepted event

`202` means the broker acknowledged the record with `acks=all`. It does not mean processed or queryable.

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant G as Gateway
  participant R as sf.raw.v1
  participant P as Processor
  participant N as sf.normalized.v1
  participant A as Aggregator
  participant DB as PostgreSQL
  C->>G: POST /v1/events with bearer token and event_id E
  G->>G: authenticate, admit, validate, tenant from token
  G->>R: produce, key = partition key, acks=all
  R-->>G: ack (partition, offset)
  G-->>C: 202 accepted
  P->>R: poll
  P->>N: produce normalized record, derived normalized_id
  N-->>P: ack
  P->>R: commit offset after the contiguous prefix is durable
  A->>N: poll
  A->>DB: one transaction: inbox, windows, watermark, outbox, progress
  DB-->>A: COMMIT ok
  A->>N: commit offset
```

### Retry after an ambiguous acknowledgement

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant G as Gateway
  participant R as sf.raw.v1
  participant A as Aggregator
  participant DB as PostgreSQL
  C->>G: POST event E (attempt 1)
  G->>R: produce E
  Note over G,R: the record is written, but the ack does not arrive before publish_timeout
  G-->>C: 504 outcome_unknown, retryable
  C->>G: POST event E again, same event_id (attempt 2)
  G->>R: produce E
  R-->>G: ack
  G-->>C: 202 accepted
  Note over R: the raw topic now holds E twice
  A->>DB: first copy of E: inbox insert, windows updated
  A->>DB: second copy of E: same identity, same semantic hash
  DB-->>A: duplicate, state unchanged
```

If the second copy had the same identity but a different semantic hash, it would be an
`identity_conflict`: recorded in `sf_inbox_conflict` and dead-lettered, never applied.

### Normal consumer commit

```mermaid
sequenceDiagram
  autonumber
  participant K as Kafka
  participant L as Poll loop
  participant W1 as Lane 0
  participant W2 as Lane 1
  participant T as Tracker
  L->>K: Poll
  K-->>L: offsets 10, 11, 12
  L->>T: add 10, 11, 12
  L->>W1: queue 10 and 12 (same key hash)
  L->>W2: queue 11
  W2->>T: complete 11 (effect acknowledged)
  Note over T: 10 not done, commit point unchanged
  W1->>T: complete 10
  Note over T: prefix 10..11 done, next = 12
  L->>K: Commit offset 12 (commit_interval tick)
  W1->>T: complete 12
  Note over T: next = 13
  L->>K: Commit offset 13 (next tick)
```

### Crash after the state transaction, before the offset commit

```mermaid
sequenceDiagram
  autonumber
  participant K as sf.normalized.v1
  participant A1 as Aggregator 1
  participant A2 as Aggregator 2
  participant DB as PostgreSQL
  A1->>K: poll batch, offsets 100..199
  A1->>DB: Apply: inbox, windows, outbox rows, progress next_offset 200
  DB-->>A1: COMMIT ok
  Note over A1: process dies before committing offset 200
  Note over K: group still holds offset 100 for this partition
  A2->>DB: Acquire: epoch + 1
  A2->>K: poll from offset 100
  A2->>DB: Apply the same batch
  DB-->>A2: every identity is a duplicate, no window changed, no outbox row
  A2->>K: commit offset 200
```

Recorded evidence: failure study D2 stopped the aggregator at this point under load, with a failpoint
that exits after the state commit and before the offset commit. The oracle then matched all 823 windows in
both backends, so no replayed record was counted twice. The restarted aggregator's duplicate count (2,111)
also includes the workload's own resends, so it is weak evidence by itself
([failure results](../benchmarks/failure-results.md#d2-aggregator-failpoint-after_handle1500)). In-process and
real-Kafka tests cover the same point (`TestAggregationScenariosPostgres`, `TestKafkaPostgresCrashReplay`).

### Outbox replay

```mermaid
sequenceDiagram
  autonumber
  participant DB as PostgreSQL sf_outbox
  participant R1 as Relay 1
  participant R2 as Relay 2
  participant K as sf.aggregate.v1
  participant S as Sink
  participant PJ as Projection
  R1->>DB: Claim rows, set lease_owner and lease_until
  R1->>K: publish revision r of window W
  K-->>R1: ack
  Note over R1: process dies before MarkPublished
  Note over DB: rows stay unpublished until lease_until passes
  R2->>DB: Claim the expired rows
  R2->>K: publish revision r of W again, byte-identical
  K-->>R2: ack
  R2->>DB: MarkPublished, decrement outbox_pending
  S->>K: read both copies
  S->>PJ: INSERT ... ON CONFLICT (output_id) DO NOTHING
  PJ-->>S: first copy inserted, second is a no-op
```

A record is marked published only after the broker acknowledged it. `TestBrokerOutageLosesNothing` fails if
marking moves before the acknowledgement. `TestCrashAfterPublishBeforeMarkRepublishesIdentically` checks
that the second copy is byte-identical.

### Rebalance

The Kafka adapter uses cooperative-sticky assignment and `BlockRebalanceOnPoll`, so callbacks run only
inside `Poll` or `Close`, never while records are being dispatched
([consumer runtime](consumer-runtime.md#partition-sessions-and-ownership)).

```mermaid
sequenceDiagram
  autonumber
  participant GC as Group coordinator
  participant M1 as Member 1
  participant M2 as Member 2
  participant DB as PostgreSQL
  M2->>GC: join group
  GC-->>M1: revoke partition 3 (inside Poll)
  M1->>M1: OnRevoked: detach session, stop dispatch
  M1->>M1: wait for lanes, at most drain_timeout
  M1->>GC: commit completed prefix of partition 3
  M1->>M1: EndSession
  GC-->>M2: assign partition 3
  M2->>DB: StartSession: Acquire, epoch becomes e+1
  M2->>M2: Resume partition 3, dispatch from the committed offset
  Note over M1,DB: a stalled transaction of member 1 still carries epoch e
  M1->>DB: Apply with epoch e
  DB-->>M1: ErrFenced, rolled back
```

`drain_timeout + commit_timeout` must stay below the group's rebalance timeout. `Config.Validate` refuses
other values, because a member still draining after the rebalance timeout would be evicted. A member that
loses its session instead (`OnLost`) commits nothing: its uncommitted work is redone by the next owner.

Failure study E staged a rebalance under load. Ownership split cleanly and no event was lost, but the oracle
failed: 132 on-time events became late while one raw partition waited for the session timeout. See
[event time](event-time.md#study-e-an-upstream-stall-is-disorder).

## Where each guarantee is tested

| Claim | Evidence |
|-------|----------|
| no commit past an unhandled offset | commit wrapper in the runtime tests; `TestRuntimeRetriesAndNeverCommitsPastFailure` ([consumer runtime](consumer-runtime.md#evidence)) |
| effects before commit, crash points | `TestCrashPoints`, `TestCrashAfterCommit` (`internal/e2e`) |
| replayed state transaction is a no-op | state contract suite on the in-memory fake and PostgreSQL ([state](state.md#evidence)); mutation that disables inbox dedupe fails three scenarios |
| zombie owner cannot write | PostgreSQL fencing test: 0 transactions committed after `Acquire` returned (`PROJECT_STATUS.md`, milestone 8) |
| relay duplicates are byte-identical, nothing lost | `internal/outbox` tests; Kafka + PostgreSQL run: 887 records read back = 504 windows + 50 duplicates ([outbox](outbox.md#evidence)) |
| sink replay inserts nothing | sink tests on memory and PostgreSQL; real topic replay of 887 records inserted 0 ([analytics](analytics.md#evidence)) |
| whole pipeline under faults | failure studies D1, D2, D3, F with an independent oracle ([failure results](../benchmarks/failure-results.md)) |
