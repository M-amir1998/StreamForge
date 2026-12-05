# System design

Capacity, bottlenecks, skew, hot keys and availability, and a worked discussion of scaling StreamForge to a
larger workload.

**Rules for this page.** Every measured number comes from [benchmark results](../benchmarks/results.md) or
[failure results](../benchmarks/failure-results.md) and is cited. Every number derived from them is labelled
**derived** and shows its arithmetic. Every number that is neither is labelled **assumption**. All measurements
come from one laptop (Intel i5-1335U, 15.6 GB RAM), with Kafka capped at 2 CPUs and PostgreSQL at 1 CPU, one run
per point and 30 s of load per point. They do not transfer to other hardware
([results: limitations](../benchmarks/results.md#limitations)).

## 1. Capacity: what was measured

**Idea.** Capacity estimation starts from a measured baseline and a stated criterion for "sustainable", then
scales with explicit assumptions. A number without its criterion and environment means nothing.

**Measured** ([results: Study A](../benchmarks/results.md#study-a-offered-rate)):

| Fact | Value | Source |
|------|-------|--------|
| Highest sustainable rate on this host | **2,000 events/s** (all five criteria met) | Study A |
| 3,000 events/s | failed only on the client criterion (1.5% late starts); every event processed | Study A |
| 3,000 events/s after the decoder optimisation | met all criteria, **not claimed** as a higher sustainable rate (one run) | Study A-opt |
| 4,000 events/s | aggregator lag 25,011 at load end; drained in about 2 s | Study A |
| Gateway alone, closed loop, 50-event requests | 3,980 accepted events/s, p50 93 ms (not part of the matrix) | Study A notes |
| Mean event size | 237 bytes of JSON | Environment |
| Loss | processed = accepted in every run | all studies |

The sustainability criterion has five parts: client not limiting (late starts ≤ 1%), all accepted, p95 ≤ 250
ms, lag ≤ 5 s of input, and drained with zero loss ([plan](../benchmarks/plan.md#sustainability-criterion-study-a)).

**In the code.** The load generator is `streamforge load` ([`cmd/streamforge/cmd_load.go`](../../cmd/streamforge/cmd_load.go),
[`internal/loadgen/`](../../internal/loadgen/), events from [`internal/workload/`](../../internal/workload/)); open
loop, at most 128 requests in flight. [`scripts/bench/study.sh`](../../scripts/bench/study.sh) runs a study with a
fresh stack per point, and `streamforge report` turns run directories into the tables above. The method is in
[benchmarks: methodology](../benchmarks/methodology.md).

**Question.** An interviewer asks "how many events per second does StreamForge handle?" What is your answer?

<details>
<summary>Expected reasoning</summary>

"On one laptop, with Kafka on 2 CPUs and PostgreSQL on 1 CPU, 10-event HTTP requests and 237-byte events, the
highest rate that met all five sustainability criteria was 2,000 events/s, one 30 s run per point. At 3,000/s
the pipeline kept up but the load generator, sharing the host, could not keep its schedule, so it does not
count. I would not quote a number for other hardware without measuring." Then offer what limits it (next
section).

</details>

**Exercise.** Re-derive the criterion-4 bound for 2,000/s from the plan (5 s of input = 10,000 records) and check
the reported lag (585 records, probe age 2.5 s). Explain why a lag probe that is 3 s old makes criterion 4
unresolvable at 4,000/s.

**Verify.** Read the tables; then reproduce a point on your machine (Docker, about 75 s per point):

```bash
scripts/bench/study.sh A
```

## 2. Bottlenecks

**Idea.** The bottleneck is the resource whose saturation limits throughput. Saturated CPU is a symptom, not
proof: a resource can sit at its cap and still not be the limit. Change one variable and watch the throughput.

**Measured.**

- **Per-transaction cost limits the aggregator (Study B2).** At 2,000 events/s, 16 records per transaction fell
  behind (38,294 lag, 31.5 s drain, goodput 975/s); 64 fell behind less (19,014, 6.1 s); 256 and 500 kept up.
  PostgreSQL read at its 1-CPU cap at all four points, so CPU did not distinguish them; lag and drain time did
  ([results: B2](../benchmarks/results.md#b2-aggregator-records-per-transaction-2000-eventss)).
- **Request size drives gateway and broker cost (Study B1).** At 1,000 events/s, batch 1 cost the gateway 20.6
  CPU-seconds against 1.9 at batch 200, and Kafka's median CPU fell from 207% to 22%
  ([results: B1](../benchmarks/results.md#b1-events-per-request-1000-eventss)).
- **Processor lanes: a null result (Study B3).** No effect beyond noise at 2,000/s; the processor was not the
  bottleneck, and the lane setting was not observed in those runs
  ([results: B3](../benchmarks/results.md#b3-processor-lanes-4-partitions-2000-eventss)).
- **Profile.** Strict JSON decoding (`event.DecodeStrict`) was the largest application cost (17.5–28.5% of
  samples). Replacing its key pre-pass with a byte scanner cut processor and aggregator CPU by 13–27%, and did
  not change the aggregator's per-transaction limit
  ([results: profiling](../benchmarks/results.md#profiling-and-one-optimisation)).
- **Unexplained.** The gateway used about 200 µs of CPU per event at batch 10 in system runs, against about 9 µs
  per event in the 50-event microbenchmark. The gap is not broken down
  ([results: limitations](../benchmarks/results.md#limitations)).

**In the code.** The aggregator's batch is one transaction (`postgres.Store.Apply`); its size is `max_batch`
(500 locally), and the aggregator must run one lane per partition. See
[exercise 3: tune batch size](exercises/03-batch-size.md).

**Question.** Kafka and PostgreSQL were both at their CPU caps from 1,000 events/s upward, yet 2,000/s was
sustainable. How can a capped resource not be the bottleneck?

<details>
<summary>Expected reasoning</summary>

While consumers keep up they commit whatever has arrived, so they run many small transactions and produce many
small requests. CPU then tracks the *number* of transactions and requests, not the event volume. With larger
requests (B1, batch 200) the same 1,000 events/s used 72% of PostgreSQL and 22% of Kafka. The work expands to
fill the CPU because batching adapts to arrival, and the system only falls behind when the per-transaction cost
times the needed transaction rate exceeds what the database can do (B2).

</details>

**Exercise.** [Exercise 3](exercises/03-batch-size.md) shows the same per-call-cost effect on the real runtime
without Docker. Predict its four throughputs from a 1 ms per-call cost and 10 µs per record before running it.

**Verify.**

```bash
go test -count=1 -tags exercise -run TestBatchSizeThroughput -v ./docs/interview/exercises/batchtune/
go test -count=1 -run '^$' -bench BenchmarkHandle500 -benchmem ./internal/aggregator/
```

## 3. Partition skew

**Idea.** Parallelism is bounded by partitions, and the hash only spreads load evenly when there are many more
distinct keys than partitions. With few keys, some partitions get several and others none.

**Measured.** Failure study E: with one tenant and 8 sources on 4 partitions, the workload used only raw
partitions 1 and 3 ([failure results E](../benchmarks/failure-results.md#e-rebalance)). The second processor
owned partitions 2 and 3, so its share was real only because partition 3 was busy. This guide recomputed the
placement with `broker.PartitionForKey`: `tenant-a/src-0`, `src-4` and `src-6` map to 1, the rest to 3
([kafka, section 1](kafka.md#1-partitioning-and-keys)).

**In the code.** Raw key `tenant/source_id` (`event.DefaultPartitionKey`), normalized key
`tenant|aggregation_key` (`pipeline.Normalized.PartitionKey`), murmur2 placement (`broker.PartitionForKey`).

**Question.** Skew in the raw topic and skew in the normalized topic have different consequences. What are they?

<details>
<summary>Expected reasoning</summary>

- Raw skew limits the *processor*: busy partitions are handled by fewer members and lanes. The processor is
  stateless per record, so a busy raw partition can still use several lanes (key-hashed).
- Normalized skew limits the *aggregator*, which runs one lane per partition and one transaction stream per
  partition. A busy normalized partition is a serial bottleneck that more replicas cannot help.
- Raw skew also shapes event-time behaviour: in study E, the stalled raw partition fed every aggregator stream,
  and the healthy one advanced their watermarks alone.

</details>

**Exercise.** Choose a source count for 8 partitions such that every partition gets at least one source. Use
`broker.PartitionForKey` in a scratch program to check your choice, then explain why "enough sources" is not a
design you can rely on.

**Verify.**

```bash
go test -count=1 -run TestKeyPartitioningMatchesKafka -v ./internal/broker/memory/
go test -count=1 -run '^$' -bench BenchmarkPartitionForKey ./internal/broker/
```

## 4. Hot keys

**Idea.** A hot key is one key with a large share of the traffic. Because a key maps to one partition and one
lane, the hot key's throughput is capped by one sequential consumer, however many partitions exist.

**Measured.** Nothing. `streamforge load` has `-hot-key-rate`, but it was 0 in every run
([results: not run](../benchmarks/results.md#not-run)). Everything below is design reasoning.

**In the code.**

- A hot *source* is one raw key: one raw partition, one processor lane.
- A hot *aggregation key* is one normalized partition, one aggregator transaction stream, and the same few
  window rows updated by every batch. Batching helps here: the store applies a whole batch's contributions to a
  window in one upsert, so 500 events for one window cost one row update, not 500.

**Question.** One tenant's single device produces 30% of all events. Propose two mitigations and their costs.

<details>
<summary>Expected reasoning</summary>

- **Pre-aggregate before the hot partition** (a combiner): the processor or a new stage sums contributions per
  window over a short interval and emits partial aggregates. Cost: a new stage with its own state and
  idempotency; the inbox would deduplicate partials, not events, so per-event identity checks move upstream.
- **Salt the key** (`key#0..N`) to spread one key over N partitions, then merge the N partial windows in a second
  aggregation step or at query time. Cost: per-key order is lost across salts; finality needs every salt's
  watermark; queries or a second stage must merge revisions.
- Also: refuse at the edge with a per-tenant rate limit (exists today) if the hot traffic is abuse rather than
  value.

</details>

**Exercise.** Run a load with `-hot-key-rate 0.3` on the local stack and compare per-partition lag with a run at
0. Write down your prediction first. This would be the first hot-key measurement in the repository.

**Verify.**

```bash
go run ./cmd/streamforge load -h 2>&1 | grep -A1 -- '-hot-key-rate'
```

## 5. Availability trade-offs

**Idea.** When a dependency fails, a system can refuse work (stay correct, lose availability) or accept it
somewhere less safe (stay available, risk loss or inconsistency). Each boundary chooses explicitly.

**Measured** ([failure results F](../benchmarks/failure-results.md#f-broker-and-database-outage),
[D3](../benchmarks/failure-results.md#d3-hard-kills)):

| Failure | What the system chose | Measured |
|---------|-----------------------|----------|
| PostgreSQL down (~15 s) | ingest keeps accepting; backlog waits in Kafka; aggregator, sink and query not ready | every request in that span accepted; all ready 0.58 s after `compose start` returned |
| Kafka down | ingest refuses: `outcome_unknown` at the 5 s publish deadline (after the fix) | 6,400 `unknown`, all later found processed; zero loss |
| Consumer hard-killed | partitions wait for the session timeout | consumption resumed 14.1–16.8 s after each kill |

There is no failover: one broker and one database. Study F shows recovery after an outage, not availability
during one.

**In the code.** Fail closed everywhere in the pipeline: the runtime never commits past an unfinished record,
and handlers never report a record handled without a durable effect
([reliability](../architecture/reliability.md#error-classification)). Ingest has no local disk buffer, by
design: an event is accepted only when Kafka acknowledged it.

**Question.** Should the gateway write events to local disk when Kafka is down, so clients keep getting
`accepted`?

<details>
<summary>Expected reasoning</summary>

- Gain: availability of ingestion during broker outages.
- Cost: "accepted" would no longer mean "durably in the replicated log". A pod that dies with its disk loses
  acknowledged events; the local buffer needs its own bounds, replay order, deduplication and monitoring;
  backpressure is hidden until the disk fills.
- The current contract is simpler and honest: accepted means Kafka acknowledged it with acks=all, and every
  other answer tells the client to retry with the same ID. The right fix for broker outages is broker
  replication, not a second, weaker log.

</details>

**Exercise.** The session timeout is 15 s in the failure studies. List what gets better and what gets worse if
you lower it to 5 s (hint: false evictions during GC pauses or slow polls, and the event-time bound from study E).

**Verify.**

```bash
go test -count=1 -run 'TestDLQOutageFailsClosedWithoutHotLoop|TestOverloadIsBoundedAndRecovers' -v ./internal/e2e/
go test -count=1 -run 'TestBrokerOutageLosesNothing' -v ./internal/outbox/
```

## 6. Scaling to a larger workload

The interview prompt: *"Scale this to 50,000 events/s, sustained, for 100 tenants."* Work it from the measured
baseline, and say which numbers are assumptions.

### Assumptions

| # | Assumption | Why it matters |
|---|------------|----------------|
| A1 | Mean event 237 bytes of JSON, as measured | sizes bandwidth and storage; payload size was never swept |
| A2 | Clients send batches of 50–200 events | B1 measured batch 200 as far cheaper than batch 10 at the gateway |
| A3 | Many distinct sources and aggregation keys (≥ 10× the partition count); no single key above 1% of traffic | skew and hot keys were not measured |
| A4 | Same windows as the defaults: 1-minute tumbling, `out_of_order` 10 s, lateness 1 min | write volume per event |
| A5 | Service CPU per event stays near the measured values on server hardware | the only per-event costs we have come from one laptop |
| A6 | One aggregator partition sustains at least 2,000 events/s if its database is not shared with other partitions | B4: with one partition at 2,000/s the run kept up and drained with zero loss ("met the throughput and loss criteria"); it had 102 late starts in 5,000 requests, so the client criterion was not met. The database served only that partition |
| A7 | Replication factor 3, min ISR 2 on a three-broker cluster | durability across machines; never run here |

### Derived sizing

| Item | Arithmetic | Result |
|------|------------|--------|
| Ingest bandwidth | 50,000 × 237 B (A1) | **derived:** 11.85 MB/s of JSON into `sf.raw.v1` |
| Raw topic, 3-day retention, one copy | 11.85 MB/s × 259,200 s | **derived:** about 3.1 TB; × 3 replicas (A7) about 9.2 TB |
| Gateway CPU | B1 batch 200: 1.9 CPU-s / 30,000 events ≈ 63 µs/event; × 50,000/s | **derived:** about 3.2 cores (A2, A5); at batch 10 (12.8 s / 60,000 ≈ 213 µs) it would be about 10.7 |
| Processor CPU | A-opt 2,000/s: 11.2 CPU-s / 60,000 ≈ 187 µs/event; × 50,000/s | **derived:** about 9.3 cores (A5) |
| Aggregator CPU (Go side) | A-opt: 9.0 / 60,000 ≈ 150 µs/event; × 50,000/s | **derived:** about 7.5 cores (A5) |
| Sink CPU | A-opt: 2.4 / 60,000 = 40 µs/event; × 50,000/s | **derived:** about 2 cores (A5) |
| Normalized partitions | 50,000 / 2,000 per partition (A6) = 25; ×2 for catch-up and uneven keys | **assumption-based:** 48–64 partitions, created up front (counts are never changed in place) |
| Inbox growth | 50,000 × 86,400 | **derived:** 4.32 billion rows per day, with no retention today |

The CPU-seconds are measured from before the load to after the drain, over all 60,000 events of a run, so they
include idle and warm-up time; treat the per-event figures as upper bounds for that host.

### What breaks first, and the design changes

1. **The inbox.** 4.32 billion rows per day with no retention is the first hard limit, before CPU. The design
   must define a replay horizon (the longest path by which an event can be redelivered: Kafka retention, DLQ
   retention of 14 days, client retry windows), make every replay tool refuse anything older, and partition the
   inbox by time so old partitions can be dropped instead of deleted row by row.
2. **One PostgreSQL.** At 2,000/s the single database CPU was already at its cap, and the aggregator's limit is
   per transaction (B2). The state is owned per normalized partition (ownership rows, fencing epochs), so it can
   be split across several databases by partition range. One thing does not split cleanly: the inbox's
   cross-partition uniqueness, which `errConcurrentIdentity` relies on. A reused `event_id` with different
   content can map to a different aggregation key and partition, so per-shard inboxes would detect conflicts
   only within a shard. State that trade-off; do not hide it.
3. **The projection.** A column store fits the append-only, latest-revision design
   ([databases, section 5](databases.md#5-oltp-postgresql-and-olap-clickhouse)); it was not built here.
4. **Kafka.** Three brokers, RF 3, min ISR 2 (A7), partitions sized above, and producer batching (larger
   client requests, A2) because B1 showed broker CPU tracks request count.
5. **Event-time bounds.** `out_of_order + allowed_lateness` must exceed the longest stall (session timeout,
   restart, catch-up), as study E showed. With more partitions per member, a member loss stalls more partitions
   at once.
6. **Tenancy.** Rate limits are per process; with N gateways you need a shared quota or a limit of
   global ÷ N per gateway. Tenants share partitions, so a heavy tenant still delays others in the consumers
   (study J showed isolation only at the gateway).

### What to measure before committing to this design

- Study A on server hardware with the target partition count, repeated (variance was never measured).
- A hot-key sweep (`-hot-key-rate`) and a payload-size sweep (`-pad-bytes`): both exist in the generator and
  were never run.
- A long run (hours) to see vacuum, compaction and garbage-collection drift.
- End-to-end latency to the committed aggregate (`streamforge_aggregator_ingest_to_commit_seconds`), exported
  but not summarized in the studies.

**Question.** Which of your sizing numbers would you trust least, and why?

<details>
<summary>Expected reasoning</summary>

The partition count (A6). It rests on one run of one partition on a laptop with a dedicated 1-CPU database, it
assumes the database cost per transaction stays the same at a larger scale, and it ignores skew. The CPU
figures are measured per event and are upper bounds; the inbox and storage figures are plain arithmetic on the
rate and size, and are the most reliable.

</details>

**Exercise.** Redo the sizing table for 5,000 events/s and 10 tenants. Decide which design changes from the list
above you would still make, and which are premature at that size.

**Verify.** There is no test for a design. Check every number you quote against the two results documents; if
you cannot cite it, label it an assumption.
