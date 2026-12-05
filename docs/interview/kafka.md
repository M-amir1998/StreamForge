# Kafka

StreamForge uses one Kafka broker locally (Apache Kafka 4.4.0 in Compose) through the franz-go client. The
adapter is [`internal/broker/kafka`](../../internal/broker/kafka/); every stage depends only on the interfaces
in [`internal/broker/broker.go`](../../internal/broker/broker.go), and unit tests use the in-memory broker in
[`internal/broker/memory`](../../internal/broker/memory/).

Topics (constants in [`internal/topics/topics.go`](../../internal/topics/topics.go)):

| Topic | Written by | Read by |
|-------|------------|---------|
| `sf.raw.v1` | ingest | processor |
| `sf.normalized.v1` | processor | aggregator |
| `sf.aggregate.v1` | outbox relay (in the aggregator) | sink |
| `sf.dlq.v1` | processor, aggregator, sink | `streamforge dlq`, accounting |
| `sf.quarantine.v1` | processor, aggregator, sink | operators only |
| `sf.audit.v1` | `streamforge dlq replay -execute` | operators |

Commands marked "(Docker)" need the integration containers (`scripts/test/integration.sh up`).

## 1. Partitioning and keys

**Idea.** A topic is split into partitions; each partition is an ordered, append-only log. The producer picks
the partition from the record key, so records with the same key land in the same partition, in order. The key
is a design decision: it fixes the unit of ordering and the unit of parallelism.

**In the code.**

- Raw records are keyed by `tenant/source_id` by default (`event.DefaultPartitionKey`, used by
  `schema.Registry.Admit`).
- The processor *re-keys*: normalized records use `tenant|aggregation_key` (`pipeline.Normalized.PartitionKey`),
  so every window of one aggregation group is in one normalized partition and owned by one aggregator.
- The producer uses `kgo.StickyKeyPartitioner(nil)`, Kafka's murmur2 hash (`kafka.NewProducer`).
  `broker.PartitionForKey` and `broker.Murmur2` implement the same function for the memory broker, tested
  against Kafka's own vectors.
- [Architecture: partitioning](../architecture/partitioning.md) lists every topic's key.

**Question.** Why is the raw topic keyed by source and the normalized topic by aggregation key, instead of
using one key for both?

<details>
<summary>Expected reasoning</summary>

- The raw key keeps one source's events in order and spreads sources over partitions. The gateway does not know
  the aggregation key: it depends on the event type and payload, which the processor decodes.
- Windows must have exactly one writer. Keying the normalized topic by aggregation key gives each window's
  updates one partition, so the aggregator can apply them in one transaction per batch without coordinating
  with other partitions.
- The price is an extra topic hop, and a skew risk: one hot aggregation key loads one normalized partition.

</details>

**Exercise.** Failure study E ran one tenant, `tenant-a`, with 8 sources on 4 partitions, and found that the
workload used only raw partitions 1 and 3 ([failure results E](../benchmarks/failure-results.md#e-rebalance)).
The generator names sources `src-0` … `src-7` (`internal/workload/synth.go`), so the raw keys are
`tenant-a/src-0` … `tenant-a/src-7`. Compute their partitions with `broker.PartitionForKey(key, 4)` in a
scratch program and check the finding. Then answer: how many sources would you need before every partition
is likely to get one, and what does this say about choosing a key with few distinct values?

<details>
<summary>Result</summary>

Computed for this guide: `src-0`, `src-4` and `src-6` map to partition 1; the other five map to partition 3.
Partitions 0 and 2 get nothing, so half of the processor's possible parallelism was idle in that run. With few
distinct keys, the hash's placement is lumpy; the number of keys, not the number of partitions, bounds the
parallelism.

</details>

**Verify.**

```bash
go test -count=1 -run TestKeyPartitioningMatchesKafka -v ./internal/broker/memory/
scripts/test/integration.sh test -run TestProducePartitioningMatchesMurmur2 -v ./internal/broker/kafka/   # (Docker)
```

## 2. Consumer groups and rebalancing

**Idea.** The members of a consumer group share a topic's partitions; each partition has at most one owner
at a time. When members join or leave, the group *rebalances*. With the cooperative-sticky protocol, only the
partitions that move are revoked, and the others keep flowing. A member that dies without leaving keeps its
partitions until its session times out.

**In the code.**

- `kafka.NewConsumer`: `kgo.ConsumerGroup`, `kgo.Balancers(kgo.CooperativeStickyBalancer())`,
  `kgo.BlockRebalanceOnPoll()`, and the three callbacks that call the runtime's `OnAssigned`, `OnRevoked` and
  `OnLost`.
- `consumer.Runtime.OnRevoked` drains and commits *while the partitions are still owned*. `OnLost` abandons
  them without committing.
- The adapter tracks ownership itself (`Consumer.Owns`), and `Consumer.Commit` refuses a partition it does not
  own with `broker.ErrNotOwner`.
- [Architecture: consumer runtime](../architecture/consumer-runtime.md#rebalance-loss-and-shutdown).

**Question.** A processor is killed with `taskkill /F` and restarted 2 s later. Its `/readyz` says ready. Why
does its lag keep growing for about 15 more seconds?

<details>
<summary>Expected reasoning</summary>

- The killed member did not leave the group. The coordinator still considers it the owner until the session
  timeout (15 s in the failure studies) expires. The restarted process joins under a new member ID and gets
  partitions only after that.
- `/readyz` checks the process and its dependencies, not partition ownership.
- Measured in failure study D3: consumption resumed 14.1–16.8 s after each kill, although every instance was
  ready about 2 s after its restart ([failure results D3](../benchmarks/failure-results.md#d3-hard-kills)). A
  graceful shutdown leaves the group at once, so the stall then lasts one rebalance.

</details>

**Exercise.** Read `TestRuntimeRebalanceUnderLoad` and `TestCooperativeRebalanceRevokesBeforeReassign`. Draw
the timeline of one partition moving from member A to member B: revoke callback, drain, commit, assign,
first poll. Mark where a record could be handled twice.

**Verify.**

```bash
go test -count=1 -run 'TestRuntimeRebalanceUnderLoad|TestRuntimeLostSessionRedoesWork' -v ./internal/consumer/
go test -count=1 -run 'TestCooperativeRebalanceRevokesBeforeReassign|TestCommitFencing' -v ./internal/broker/memory/
scripts/test/integration.sh test -run TestKafkaRuntimeRebalanceUnderLoad -v ./internal/consumer/   # (Docker)
```

## 3. Offsets and commits

**Idea.** A committed offset is the *next* offset the group should read. Committing offset N says "every record
before N is done". Auto-commit commits what was polled, not what was processed, so it can skip records after a
crash. StreamForge commits manually, and only a contiguous prefix of handled records.

**In the code.**

- `kgo.DisableAutoCommit()` in `kafka.NewConsumer`. `Consumer.Commit` sends `CommitOffsetsSync` and maps
  generation errors to `broker.ErrStaleGeneration` (`kafka.classifyCommit`).
- `consumer.tracker` ([`internal/consumer/tracker.go`](../../internal/consumer/tracker.go)): `add` registers a
  fetched offset, `complete` marks it handled, `committable` returns the end of the contiguous prefix.
- `consumer.Runtime.commit` commits each session's prefix every `CommitInterval` and on revoke and shutdown.
- New groups start at the earliest offset (`kgo.NewOffset().AtStart()`) unless `ResetToLatest` is set.

**Question.** Offsets 10–14 are fetched. 10, 11, 13 and 14 are handled; 12 is still failing. What is committed,
and what happens after a crash?

<details>
<summary>Expected reasoning</summary>

- Committed: 12. Records 10 and 11 are done; 12 is not, so nothing at or after it can be declared done.
- After a crash, the new owner reads from 12 and handles 12, 13 and 14 again. 13 and 14 are duplicates, which
  the next stage must absorb (deterministic output IDs, the aggregator's inbox).
- Committing 15 (the max handled + 1) would lose 12 for good. That is the bug in
  [exercise 1](exercises/01-offset-gap.md).

</details>

**Exercise.** [Exercise 1: fix an offset-gap bug](exercises/01-offset-gap.md).

**Verify.**

```bash
go test -count=1 -run 'TestTrackerContiguousPrefix|TestTrackerRandomOrder|TestRuntimeRetriesAndNeverCommitsPastFailure' -v ./internal/consumer/
go test -count=1 -run TestClassifyCommit -v ./internal/broker/kafka/
```

## 4. Replication, acks and min ISR

**Idea.** A partition can have several replicas; the in-sync replica set (ISR) is those caught up with the
leader. With `acks=all`, the leader acknowledges a write only after every replica in the ISR has it. With
`min.insync.replicas=2` and three replicas, an acknowledged write survives the loss of one broker, and the
leader refuses writes when fewer than two replicas are in sync.

**In the code.**

- `kgo.RequiredAcks(kgo.AllISRAcks())` in `kafka.NewProducer`.
- Locally every topic has replication factor 1 and min ISR 1 (`topics.Local`), because there is one broker.
  `kafka.TopicConfigs` turns a `topics.Spec` into broker settings; `Admin.EnsureTopics` creates topics and
  refuses to change an existing partition count.
- Retention is bounded by time and bytes per topic (raw: 3 days or 64 MiB per partition).

**Question.** With replication factor 1, what does `acks=all` guarantee, and what does it not?

<details>
<summary>Expected reasoning</summary>

- It guarantees that the single broker appended the record to its log before acknowledging it. The gateway
  never answers `accepted` before that.
- It does not survive the loss of that broker's disk: there is no other copy. This is stated as a non-goal
  ([threat model: non-goals](../security/threat-model.md#non-goals-and-unmitigated-risks)). Durability across
  machines would need replication factor 3 and min ISR 2, which this repository has not run.

</details>

**Exercise.** Write the `topics.Spec` you would use for `sf.raw.v1` on a three-broker cluster, and list which
validation in `topics.Spec.Validate` it must pass. Then explain what a producer sees when two of the three
brokers are down.

**Verify.**

```bash
go test -count=1 -run 'TestLocalSpecsValid' -v ./internal/topics/
go test -count=1 -run 'TestTopicConfigsFromSpec' -v ./internal/broker/kafka/
```

## 5. The idempotent producer

**Idea.** A producer retries a send when it gets no answer. Without protection, the retry can append the same
record twice. The idempotent producer gives each producer session an ID and numbers its records per
partition, so the broker drops a resend it has already written. It covers retries *inside one producer
session* only.

**In the code.** franz-go enables idempotent writes unless `kgo.DisableIdempotentWrite` is set; StreamForge
never sets it. The reliability document states the scope: "franz-go's idempotent producer retries inside one
session without creating duplicates" ([reliability: error classification](../architecture/reliability.md#error-classification)).

**Question.** If the producer is idempotent, why does StreamForge still need event IDs and an inbox?

<details>
<summary>Expected reasoning</summary>

Many duplicates come from outside the producer session:

- a client that retries after `outcome_unknown` sends a new HTTP request, and the gateway produces a new
  record;
- a processor that crashes after publishing and before committing re-reads and republishes its input after
  the restart, with a new producer session;
- the outbox relay republishes leased rows after a crash.

The idempotent producer cannot recognize any of these. Only an application identity, `(tenant_id, event_id)`,
checked durably by the consumer, can.

</details>

**Exercise.** List every place in the pipeline where a record can be written twice (start with the table in
[exercise 7](exercises/07-duplicate-ids.md)), and for each, name the mechanism that absorbs it downstream.

**Verify.**

```bash
go test -count=1 -run 'TestCrashPoints|TestCrashAfterCommit' -v ./internal/e2e/
```

## 6. Ordering scope

**Idea.** Kafka orders records within a partition, never across partitions. A consumer keeps that order only
if it processes a partition sequentially, or at least sequentially per key. Retrying a failed record
elsewhere (a retry topic) breaks order for its key.

**In the code.**

- Lanes are chosen by key hash (`consumer.laneOf`), so records with one key stay in offset order.
- Failed handlers retry in place with no attempt limit. There are no retry topics, by decision
  ([reliability: not implemented](../architecture/reliability.md#not-implemented-by-decision)).
- The outbox relay may publish revisions of one window out of order (two relays, or a retry). Consumers keep
  the highest revision (`aggregate.View.Add`, and `DISTINCT ON` in `pgproj.latestStatement`), so they do not
  depend on topic order.

**Question.** The processor runs 4 lanes per partition. Is the normalized topic still in raw-offset order?

<details>
<summary>Expected reasoning</summary>

- Per key, yes: one key's records go through one lane, in offset order, and are produced in that order.
- Across keys, no: lanes run concurrently, so records of different keys can be produced in a different order
  than they were read. Nothing downstream depends on cross-key order: the aggregator deduplicates by identity
  and assigns windows by event time.

</details>

**Exercise.** Read `TestRuntimeLanesHandleEverythingInKeyOrder`. On a branch, change `part.enqueue` to choose
the lane by offset instead of by key (`l := int(r.Offset % int64(len(p.lanes)))`), predict which assertion
fails, and run it.

**Verify.**

```bash
go test -count=1 -run TestRuntimeLanesHandleEverythingInKeyOrder -v ./internal/consumer/
go test -count=1 -run TestRelayPublishesEveryRevisionOnce -v ./internal/outbox/
```
