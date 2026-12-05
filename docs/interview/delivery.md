# Delivery semantics

What StreamForge guarantees, in one sentence you should be able to say without notes:

> **At-least-once delivery, with idempotent durable aggregation effects. There is no end-to-end exactly-once.**

Every hop may deliver a record more than once. Each `(tenant, stage, event_id)` changes the PostgreSQL window
state at most once, and the analytics layer keeps the highest revision per window. These hold only inside the
assumptions listed in [architecture: delivery semantics](../architecture/delivery-semantics.md#the-guarantee-stated-narrowly)
(Kafka retention, an inbox that keeps every identity, one owner per partition, no repartitioning, a fixed
window definition). Read that page; this one drills it.

## 1. At-most-once, at-least-once, exactly-once

**Idea.**

- **At-most-once:** commit (or acknowledge) before doing the work. A crash loses the work, never repeats it.
- **At-least-once:** do the work, then commit. A crash repeats the work, never loses it.
- **Exactly-once:** each input has its effect once. Across independent systems (Kafka, PostgreSQL, a client)
  this needs either one atomic commit across them or an idempotent effect. In practice, "exactly-once" is
  always scoped to *one* effect.

**In the code.** Every consumer commits *after* the effect is durable:

- the processor reports a record handled only after its normalized record or dead letter is acknowledged
  (`processor.Processor.HandleBatch`, [`internal/processor/processor.go`](../../internal/processor/processor.go));
- the aggregator returns `len(recs)` only after `Store.Apply` committed and its dead letters were acknowledged
  (`aggregator.Aggregator.Handle`, [`internal/aggregator/aggregator.go`](../../internal/aggregator/aggregator.go));
- the sink returns after the projection insert (`sink.Sink.Handle`, [`internal/sink/sink.go`](../../internal/sink/sink.go));
- `consumer.Runtime.commit` then commits only the contiguous prefix.

**Question.** An interviewer says: "Your aggregator writes the inbox and the window in one transaction, so it is
exactly-once." What do you answer?

<details>
<summary>Expected reasoning</summary>

- The *state effect* is idempotent: a redelivered event finds its inbox row and changes nothing. In that narrow
  sense, each event affects the window state once.
- The system is not exactly-once end to end. The state commit, the Kafka offset commit and the projection insert
  are three separate commits. A crash between the state commit and the offset commit redelivers the batch
  (absorbed by the inbox). The aggregate topic and the DLQ can hold duplicates, and dead letters are reported
  again on redelivery.
- So: at-least-once delivery, idempotent durable aggregation effects, and logical deduplication at query time.

</details>

**Exercise.** For each hop (client → gateway, gateway → raw, processor, aggregator, relay, sink), write which
of the three semantics it has on its own, and which mechanism makes the next hop safe.

**Verify.**

```bash
go test -count=1 -run 'TestCrashPoints|TestCrashAfterCommit' -v ./internal/e2e/
```

## 2. Ambiguous outcomes

**Idea.** A write is *ambiguous* when the writer cannot tell whether it happened: a timeout after sending, a
lost connection during `COMMIT`. Treating it as a failure invites a duplicate the writer thinks impossible.
Treating it as success risks a loss. The only safe answer is to retry with the *same identity* and let the
receiver deduplicate.

**In the code.**

- `broker.IsAmbiguous` ([`internal/broker/broker.go`](../../internal/broker/broker.go)): `ErrAmbiguous`, a
  deadline or a cancellation.
- `kafka.Producer.Produce` marks every unacknowledged record ambiguous when its context ends.
- `ingress.Service.Submit` answers such records with outcome `unknown`, code `outcome_unknown`, and
  `retryable: true`.
- `postgres.Store.Apply` returns "commit outcome unknown" when `COMMIT` fails. The runtime retries, and the
  inbox makes the retry a no-op if the commit had happened.
- The client side: `internal/client` assigns `event_id` once, before the first attempt, and reuses it on every
  retry (package comment in [`internal/client/client.go`](../../internal/client/client.go)).

**Question.** The gateway returns `outcome_unknown` for 10 events. The client retries 6 of them and gives up on
4. What can the operator say about those 4 later?

<details>
<summary>Expected reasoning</summary>

- Each of the 4 was either written to `sf.raw.v1` or not. `streamforge accounting` with the client's outcomes
  file answers it per ID: `unknown_processed`, `unknown_dead_lettered` or `unknown_not_found`. These classes
  are separate from the accepted ones, and the report claims zero loss only over accepted IDs (package comment
  in [`internal/accounting/accounting.go`](../../internal/accounting/accounting.go)).
- The 6 retried events count once each even if the first attempt was written, because the identity is
  `(tenant_id, event_id)` and the semantic hash matches.
- Measured: in failure study F (after the fix), 6,400 events were answered `outcome_unknown` during the Kafka
  outage and all 6,400 were found processed once Kafka returned
  ([failure results F](../benchmarks/failure-results.md#extra-run-not-pre-registered-f-after-the-producer-fix)).

</details>

**Exercise.** Read the ambiguous-outcomes table in
[architecture: delivery semantics](../architecture/delivery-semantics.md#ambiguous-outcomes). For each row,
find the function that produces the ambiguous signal and the one that resolves it.

**Verify.**

```bash
go test -count=1 -run 'TestAmbiguousAndUnavailableOutcomes' -v ./internal/ingress/
go test -count=1 -run 'TestAmbiguousCommitRetryChangesNothing' -v ./internal/state/
go test -count=1 -run 'TestAmbiguousCommitThenRetry' -v ./internal/aggregator/
go test -count=1 -run 'TestRetryKeepsStableIDs' -v ./internal/client/
```

## 3. Idempotency by identity and content

**Idea.** An effect is idempotent when applying it twice equals applying it once. Two ingredients make that
possible: a stable **identity** for each input, and a way to tell a true duplicate from a *different* input
that reuses an identity (a producer bug). StreamForge uses the identity for deduplication and a content hash
for conflict detection.

**In the code.**

- Identity: `(tenant_id, event_id)`. The inbox key is `(tenant_id, stage, event_id)`, inserted with
  `ON CONFLICT DO NOTHING` in `Store.applyTx`
  ([`internal/state/postgres/store.go`](../../internal/state/postgres/store.go)).
- Content: `event.SemanticHash` ([`internal/event/hash.go`](../../internal/event/hash.go)) excludes transport
  fields (`event_id`, `received_at`, `correlation_id`, `traceparent`). Same identity with a different hash is
  an identity conflict, recorded in `sf_inbox_conflict` and dead-lettered as `identity_conflict`.
- The decision is the pure planner `state.MakePlan` ([`internal/state/state.go`](../../internal/state/state.go)),
  shared by `state.Memory` and the PostgreSQL store.
- Deterministic derived IDs downstream: `event.DeriveID` builds the processor's `NormalizedID`;
  `aggregate.OutputID` identifies each window revision, and the projection inserts with
  `ON CONFLICT (output_id) DO NOTHING` (`pgproj.Store.Insert`).

**Question.** Why does the conflict check use a semantic hash instead of comparing raw request bytes?

<details>
<summary>Expected reasoning</summary>

A legitimate resend is not byte-identical: `received_at` changes, the trace context changes, JSON key order
or whitespace may change. Comparing bytes would report false conflicts on every retry. The semantic hash is
computed over the canonical payload and the meaningful envelope fields only, so two sends of one logical event
hash the same, and a reused ID with different content does not.

</details>

**Exercise.** [Exercise 7: handle duplicate IDs](exercises/07-duplicate-ids.md).

**Verify.**

```bash
go test -count=1 -tags exercise -run TestDuplicateIDs -v ./docs/interview/exercises/dupids/
go test -count=1 -run 'TestSemanticHashExcludesTransportFields|TestDeriveID' -v ./internal/event/
go test -count=1 -run 'TestIdentityConflictIsDeadLetteredNotApplied' -v ./internal/aggregator/
```

## 4. The transactional outbox

**Idea.** A service that must update its database *and* publish a message cannot make both atomic: there is no
transaction across PostgreSQL and Kafka. The outbox pattern writes the message into a table *in the same
transaction* as the state change. A separate relay publishes the rows and marks them. The result is that a
message exists if and only if the state change committed, and publication is at-least-once.

**In the code.**

- `emitOutbox` in `Store.applyTx` writes one `sf_outbox` row per changed window, in the batch's transaction.
- `outbox.Relay.Once` → `Store.Claim` (rows leased with `FOR UPDATE SKIP LOCKED`; no transaction is held while
  publishing) → `Producer.Produce` → `Store.MarkPublished` for the acknowledged rows, `Store.Release` for the
  failed ones, `Store.Park` for rows the broker refuses permanently
  ([`internal/outbox/relay.go`](../../internal/outbox/relay.go)).
- Revisions come from content, so a republished row is byte-identical, and consumers keep the highest revision.
- [Architecture: outbox](../architecture/outbox.md).

**Question.** The relay publishes 500 rows, Kafka acknowledges them, and the relay crashes before
`MarkPublished`. What happens, and why is it harmless?

<details>
<summary>Expected reasoning</summary>

- The rows stay leased. When the lease (30 s locally) expires, a relay claims them again and republishes them.
  The topic now has each of those 500 records twice.
- The duplicates are byte-identical, because the record is built from the stored window snapshot and its
  revision. The sink inserts by `output_id` with `ON CONFLICT DO NOTHING`, so the second copy inserts nothing,
  and queries pick the highest revision anyway.
- Duplicates per failure are bounded by one claimed batch.

</details>

**Exercise.** Read `TestCrashAfterPublishBeforeMarkRepublishesIdentically`. Then answer: why would publishing
*inside* the database transaction (produce, then commit) be worse than the outbox?

<details>
<summary>Answer</summary>

If the produce succeeds and the commit fails (or the process dies before it), the message describes a state
change that never happened, and no retry can take it back. Holding a transaction open during a network call
also holds row locks for the duration of the broker's latency.

</details>

**Verify.**

```bash
go test -count=1 -run 'TestCrashAfterPublishBeforeMarkRepublishesIdentically|TestConcurrentRelaysDoDisjointWork|TestBrokerOutageLosesNothing' -v ./internal/outbox/
```

## 5. Crash between the state commit and the offset commit

**Idea.** This is the classic at-least-once window: the effect is durable, the input's offset is not. On
restart, the input is redelivered. The effect must absorb it.

**In the code.**

- The aggregator's batch transaction commits inbox, windows, watermarks, outbox rows and partition progress
  together (`Store.applyTx`). The Kafka offset is committed later by the runtime.
- On redelivery, `state.MakePlan` finds every identity in the inbox and plans no change. The batch may be cut
  differently the second time; the planner works per identity, in offset order, so boundaries do not matter.

**Question.** After such a crash, can the second delivery produce a *different* window result than the first,
for example because the watermark moved in between?

<details>
<summary>Expected reasoning</summary>

No. The applied events are already in the inbox and are skipped; the watermark is stored in the same transaction
and only moves forward (`GREATEST`); the revision is derived from the window's content. The redelivered batch
changes nothing, so no new outbox row is written either. Failure study D2 ran exactly this crash (a failpoint
after the state commit, before the offset commit): the oracle matched all 823 windows in both backends
([failure results D2](../benchmarks/failure-results.md#d2-aggregator-failpoint-after_handle1500)).

</details>

**Exercise.**

1. Read `TestAmbiguousCommitThenRetry` in
   [`internal/aggregator/aggregator_test.go`](../../internal/aggregator/aggregator_test.go). It makes the first
   `COMMIT` succeed but report an error, then redelivers the same batch. Predict the window's count and sum
   before reading the assertion.
2. Read `TestCrashPoints` in [`internal/e2e/crash_test.go`](../../internal/e2e/crash_test.go), which does the
   same for the processor at two points: `before_effect` and `after_effect_before_commit`. Explain why only the
   second one expects the normalized output twice, and why that duplicate is harmless downstream.

**Verify.**

```bash
go test -count=1 -run TestAmbiguousCommitThenRetry -v ./internal/aggregator/
go test -count=1 -run 'TestCrashAfterCommit|TestCrashPoints' -v ./internal/e2e/
scripts/test/integration.sh test -run TestKafkaPostgresCrashReplay -v ./internal/e2e/   # (Docker)
```
