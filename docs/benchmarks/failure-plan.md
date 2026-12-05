# Failure studies: plan (fixed before the runs)

This plan was committed before any of the runs below. Every run is reported, including runs that turn out
invalid or fail. A run is not repeated to obtain a pass; if a run is invalid (for example, a failpoint fires
outside the load window), it is reported as invalid and one replacement run may be made, which is also
reported.

The studies follow §26 of the specification, C to J. Studies A and B are in [results](results.md).

## Setup common to every scenario

- **Harness.** `scripts/bench/scenario.sh <name>`, built on `scripts/bench/system.sh`. Each scenario gets a
  fresh stack: new compose project volumes, topics and database, and freshly started services. Faults touch
  only this project's containers (`docker compose stop|start` of `streamforge-bench`) and the processes the
  harness started (by pid file). Hard kills are `taskkill /F`: no graceful shutdown, no offset commit.
- **Topology.** As in Studies A and B: Kafka 4.4.0 (1 broker, 2 CPUs, 1 GiB) and PostgreSQL 18.7 (1 CPU,
  512 MiB) in Docker Desktop (WSL2); ingest, processor, aggregator, sink and query as native processes; the
  load client on the same host.
- **Observation.** Every second, per service instance: up, readiness (`/readyz`), resident memory, consumer
  lag, queued records and lag-probe age (`SF_PROBE_INTERVAL=1s`). Container CPU and memory every 5 s. Every
  fault and recovery action is written with a millisecond timestamp to `markers.txt`.
- **Workload.** Open loop, steady 1000 events/s unless stated (half the sustainable rate of Study A), batch 10,
  at most 128 requests in flight, one tenant, 8 sources, 16 entities, seed 1.
- **Gateway limits** raised as in Study A, except in C and J.
- **Drain and accounting.** After the load, `streamforge accounting` waits up to 180 s for consumer lag to
  reach zero and classifies every accepted event ID.
- **Repetitions.** One run per scenario.

### Event-time configuration and oracle (D, E, G)

- Aggregator windows: tumbling 10 s, `out_of_order` 5 s, `allowed_lateness` 10 s (environment overrides for
  the aggregator only). A window is final once its stream's watermark (per partition and tenant) passes its end
  by 15 s.
- Workload: event time is the scheduled send time shifted back by up to 8 s (`-disorder 8s`), 5% exact resends
  (`-duplicate-rate 0.05`), and after the first 5,000 events 1% late events, two minutes behind the stream
  (`-late-rate 0.01 -late-by 2m -late-after 5000`). Disorder stays 7 s inside the lateness bound, so an on-time
  event can only turn late if its publication is delayed by more than 7 s; late events are 105 s past it.
- The client records every attempted event (`-events`).
- After accounting: `streamforge state end-of-input -yes` finalizes the remaining windows; the harness then
  waits until `streamforge analytics reconcile -strict` passes (projection equals state), at most 60 s.
- **Oracle** (`scripts/bench/oracle.py`, Python standard library, no code shared with the Go
  implementation): from the events file it deduplicates by event ID, drops late events, assigns tumbling
  windows and computes count, sum, minimum and maximum per (aggregation key, metric, window) in exact
  micro-units. It compares them with every window the query API returns, for the state store and for the
  analytics projection. It also checks that every window is final with revision = count + 1, that the
  accounting's processed count equals the unique on-time accepted events, and that its dead-lettered count
  equals the unique late ones.

**Oracle pass:** both backends exact (no missing, extra or different window), all final with the revision
rule, accounting counts as above, zero loss, and `analytics reconcile -strict` exit 0.

## Scenarios and pass criteria

### G: event-time correctness

60 s, the workload above, no fault. **Pass:** oracle pass.

### D: crash and restart

Same workload and oracle as G, 60 s.

- **D1, processor failpoint.** The processor starts with `SF_FAILPOINT=after_handle:2500`: it exits right after
  its 300th successful handler attempt, when that batch's normalized records are acknowledged by Kafka but its
  offsets are not committed. The harness restarts it without the failpoint as soon as it exits.
- **D2, aggregator failpoint.** The same for the aggregator with `after_handle:1500`: the state transaction has
  committed, the offsets have not.
- **D3, hard kills.** `taskkill /F` of the aggregator 20 s into the load, of the processor at 35 s and of the
  sink at 50 s, each restarted at once.

The counts aim at about 20–30 s into the load. They come from the 10 s gRPC smoke run at 500 events/s
(`20261205T023803Z-b5092c`: 859 processor and 577 aggregator handler attempts). The first version of this plan
said 300 and 150, which would have fired during warm-up; it was corrected before any run.

**Pass (D1, D2):**

1. The failpoint fired inside the measured window: after warm-up and at least 10 s before the load ends.
   Otherwise the run is invalid.
2. While the process was down, the group's committed offset for the logged partition was at or below the
   failing batch's first offset (read with `kafka-consumer-groups.sh` in the Kafka container).
3. After the restart, the replay was absorbed by deduplication: for D2 the restarted aggregator counts at
   least as many duplicates as the failing batch had records; for D1 the aggregator counts at least that many
   duplicates more than the workload's resends.
4. Oracle pass.

**Pass (D3):** oracle pass, and every killed instance ready again within 60 s of its restart.

**Measured, not pass criteria:** time from the fault until the instance is ready, and until its group's lag is
back under 2 s of input (2,000 records) for good.

### E: rebalance

Same workload and oracle as G, 60 s. A second processor (`processor-2`, same group, its own admin port) starts
15 s into the load and is hard-killed at 40 s.

**Pass:**

1. 25–35 s into the load, both processors own partitions, disjointly, and together all 4 (from both
   `/status`).
2. After the kill, the first processor owns all 4 partitions again before the load ends.
3. Oracle pass.

**Measured:** time from the start of `processor-2` to a stable assignment; from the kill to the first
processor owning all partitions; lag during each change.

The two-worker race on one partition (a zombie owner's stalled transaction after a takeover) is not staged
here. It is covered by `TestKafkaPostgresCrashReplay` and the PostgreSQL fencing tests (real Kafka and
PostgreSQL, in-process services), which are cited.

### C: backpressure

- A slow stage: aggregator `max_batch` 16 (Study B2 showed it falls behind at 2000/s).
- A realistic tenant limit: 3000 events/s, burst 3000.
- A burst load: 1000 events/s with bursts of 5000/s lasting 5 s every 20 s, for 60 s.
- The sink is hard-killed 25 s into the load and restarted at 45 s.

**Pass:**

1. Queued records of every consumer instance stay at or below `partitions × (high_watermark + max_poll)` at
   every sample.
2. Requests over the tenant limit are answered `throttled` (counted per event); no accepted event is lost
   (accounting zero loss after the drain).
3. Resident memory of every service stays below 512 MiB.
4. The sink's lag grows while it is stopped and reaches zero after the restart; `analytics reconcile -strict`
   then passes.

**Measured:** throttled share per burst, maximum lag per group, drain time, memory.

### F: broker and database outage

Steady 1000 events/s for 90 s. PostgreSQL is stopped (`docker compose stop postgres`) 20 s into the load and
started 15 s later; Kafka is stopped at 55 s and started 15 s later. Volumes are kept.

**Pass:**

1. No service process exits or needs a restart; every instance is ready again within 60 s of the dependency
   coming back.
2. Accounting after the drain: every accepted event is processed (zero loss). Events with an `unknown`
   outcome are reported with their resolution (processed or not found); they are not counted as loss or as
   success.
3. `analytics reconcile -strict` passes after the drain.

**Measured:** readiness of each service during each outage; client outcomes (`unavailable`, `unknown`, shed)
during the Kafka outage; time to recover; handler retries.

A single broker and a single database have no failover. Nothing here is a claim of high availability.

### J: tenant isolation under overload

Tenant limit 1000 events/s (burst 1000) and global limit 5000/s. Two clients at once for 40 s: `tenant-a` at
3000 events/s and `tenant-b` at 300 events/s.

**Pass:**

1. `tenant-b`: every event accepted, none throttled, p99 latency at most 250 ms.
2. `tenant-a`: accepted rate within 10% of 1000/s in the measured window; the rest throttled.
3. Accounting for each tenant (each with its own admin token): zero loss.

**Limitation stated in advance:** both tenants share partitions, so a backlog of one tenant delays the other's
processing. The rate limit protects the gateway and the pipeline's input; it is not per-tenant scheduling inside
the consumers.

### H and I: covered by tests

- **H, poison event and DLQ replay.** Covered by `TestReplayAppliesDeadLettersExactlyOnce` (in-process
  services, real code paths), the DLQ outage test (`TestDLQOutageFailsClosedWithoutHotLoop`) and the
  `streamforge dlq` command tests. In G, D and E the late events are dead-lettered for real; accounting counts
  them in the DLQ topic.
- **I, duplicate projection.** Covered by the sink replay test on real Kafka and PostgreSQL (member 1 inserts
  and dies before committing; member 2 replays with other batch boundaries and inserts nothing) and the
  projection contract suite. In D3 the sink is hard-killed under load and the projection must still reconcile.

## Report

For each scenario: hardware, versions, topology, configuration, warm-up, sample count, failure model, the
assertions with their measured values, a timeline (1 s resolution, committed as CSV under
`docs/benchmarks/data/`), and limitations.
