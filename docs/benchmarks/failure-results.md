# Failure studies C–J: results (milestone 15)

Measured on 2026-12-05. The plan and the pass criteria were committed before the first run
([failure-plan.md](failure-plan.md)). Every run is reported here, including the one that failed. No scenario
was repeated.

## Summary

| Scenario | Run | Fault | Result |
|----------|-----|-------|--------|
| G event-time correctness | `20261205T030916Z-05ada9` | none | **pass**: 884 windows exact in state and projection |
| D1 processor failpoint | `20261205T031137Z-a45db3` | exit after a handled, uncommitted batch | **pass** |
| D2 aggregator failpoint | `20261205T031407Z-94a3b5` | exit after the state commit, before the offset commit | **pass** |
| D3 hard kills | `20261205T031635Z-1b4c4c` | `taskkill /F` of aggregator, processor, sink | **pass** |
| E rebalance | `20261205T031855Z-49fbfa` | second processor joins, then is hard-killed | **fail** (oracle): no loss, but 132 on-time events judged late |
| C backpressure | `20261205T032116Z-2d28ef` | bursts over the tenant limit, slow aggregator, sink stopped 20 s | **pass** |
| F broker and database outage | `20261205T032440Z-b5bcad` | PostgreSQL stopped, then Kafka stopped, about 15 s each | **pass** |
| J tenant isolation | `20261205T032731Z-3b0999` (+ `-3511d5`) | tenant-a at 3× its limit beside tenant-b | **pass** |
| H poison event, DLQ replay | tests | | covered by tests (cited below) |
| *extra:* E with `allowed_lateness` 30 s | `20261205T033532Z-85d289` | as E | oracle exact (not pre-registered; E stays a fail) |
| *extra:* F after the producer fix | `20261205T034031Z-eb25c2` | as F | pass; the gateway answers at its deadline (not pre-registered) |
| I duplicate projection | tests | | covered by tests (cited below) |

Zero loss held in every run: accounting classified every accepted event ID as processed or dead-lettered.
F found a bug: during the broker outage, gateway requests outlived their publish deadline. It is fixed,
and an extra run confirms the fix ([F](#f-broker-and-database-outage)).

E failed on an assumption in the plan, not on a lost event. Its failure is explained in
[E: rebalance](#e-rebalance), and the limit it found is now documented in
[state.md](../architecture/state.md#event-time-watermarks-and-late-data).

## Environment

| Item | Value |
|------|-------|
| Host | 13th Gen Intel Core i5-1335U (10 cores, 12 threads), 15.6 GB RAM, Windows 11 Pro, CPU only |
| Go | 1.27.4 windows/amd64 |
| Containers | Docker Desktop (WSL2). Kafka 4.4.0: 1 broker, 2 CPUs, 1 GiB. PostgreSQL 18.7: 1 CPU, 512 MiB |
| Services | `streamforge serve` ingest, processor, aggregator, sink and query, as native processes on the same host, configs in `configs/local` plus the scenario's environment overrides (recorded in each run's `setup/`) |
| Client | `streamforge load` on the same host: HTTP, open loop, batch 10, at most 128 requests in flight, one tenant (two in J), 8 sources, 16 entities, seed 1 |
| Consumers | session timeout 15 s, rebalance timeout 45 s; 4 partitions per topic |
| Build | G, D1, D2: commit `91427cc`; D3, E, C, F, J: `2b2e7c4`. Both builds were marked dirty. For G, D1 and D2 the uncommitted files were the harness scripts, committed unchanged as `2b2e7c4`. For the later runs only documentation was uncommitted. The two commits differ only in `scripts/`, with no Go code. The extra runs (below) are listed with their own builds |

**Free disk.** Free disk was about 24 GiB, below the harness's default reserve of 30 GiB. The runs used
`SF_BENCH_RESERVE_GIB=20`, recorded in [PROJECT_STATUS](../../PROJECT_STATUS.md). Each run writes about
30 MB (mostly `outcomes.jsonl` and `events.jsonl`).

**Checks are reproducible.** After the eight runs, every run's `checks.json` was recomputed with
`scripts/bench/failcheck.py` as committed in `2b2e7c4`. Each one was identical to the file the run wrote.

The checker then changed twice for F, after review:

- recovery is measured from when `docker compose start` returned, not from the compose health check,
  which passed after the services were already ready;
- consumer retries are reported.

F's `checks.json` was regenerated with that checker. Its pass/fail result did not change.

### Observation

**Per-instance samples** (up, readiness, lag, queued records, resident memory, lag-probe age) were taken
less regularly than the plan's "every second". Gaps between samples of one instance:

| Run | Median | p95 |
|-----|--------|-----|
| G | 1.40 s | 1.53 s |
| D1, D2, D3, E, C | 0.79–0.92 s | 1.06–1.15 s |
| F | 0.99 s | 2.09 s |
| E extra, F extra | 0.87 s, 0.83 s | 1.26 s, 2.10 s |
| J | 0.97 s | 1.19 s |

- The longest gaps (up to 21 s) are while an instance was down, when there was nothing to sample.
- Recovery times below are bounded by this resolution, about ±1 s.

**Fault times.** Faults are scheduled on whole seconds of the bash clock, so they land up to about 1.3 s
after the nominal offset. The actual times are in each run's `markers.txt`, with milliseconds, and the
tables use them.

**Container CPU and memory** were sampled every 5 s.

**Data.** Each scenario's compact evidence is in [`data/<scenario>/`](data/), and the extra runs' in
`data/E-extra/` and `data/F-extra/`:

- `timeline.csv`: one row per second, per instance and for the client;
- `markers.txt`, `checks.json` (with the latency buckets dropped), `metrics.csv`, `config.json` and
  `service-events.txt`;
- the scenario's evidence files: `offsets-while-down.txt` (D1, D2; consumer IDs and container addresses
  removed) and the two processors' `/status` at 30 s (E);
- `data/J-tenant-b/`: the companion client's files.

Raw outcomes, events and samples are not committed.

## Client side (all scenarios)

These figures come from the measured window, after the 5 s warm-up. Latency is per request of 10 events,
measured from the scheduled time.

| Scenario | Requests | Late starts | Shed | p50 / p95 / p99 ms | Classes (events) |
|----------|----------|-------------|------|--------------------|------------------|
| G | 5500 | 43 | 0 | 9.2 / 56.3 / 85.0 | 55,000 accepted |
| D1 | 5500 | 27 | 0 | 7.9 / 43.0 / 68.6 | 55,000 accepted |
| D2 | 5500 | 73 | 0 | 9.6 / 51.7 / 74.8 | 55,000 accepted |
| D3 | 5500 | 44 | 0 | 8.4 / 52.7 / 74.8 | 55,000 accepted |
| E | 5500 | 83 | 0 | 11.9 / 59.4 / 82.9 | 55,000 accepted |
| C | 9500 | 170 | 0 | 9.2 / 48.6 / 74.8 | 80,980 accepted, 14,020 throttled |
| F | 6750 | 265 | 17,500 | 16.9 / 204.8 / 10,042.8 | 56,130 accepted, 8,810 throttled (`overloaded`), 2,560 unknown |
| J tenant-a | 10,500 | 199 | 0 | 3.4 / 54.8 / 85.0 | 35,000 accepted, 70,000 throttled |
| J tenant-b | 1,050 | 22 | 0 | 22.5 / 76.8 / 108.5 | 10,500 accepted |

## Event-time workload and oracle (G, D, E)

Every event-time run used the same 60 s workload:

- 60,000 events attempted, all accepted, of which 56,977 were unique;
- 3,023 resend lines: 5% exact resends;
- 520 late events, two minutes behind the stream after the first 5,000;
- event time shifted back by up to 8 s.

Windows were tumbling 10 s, with `out_of_order` 5 s and `allowed_lateness` 10 s.

After the drain, `state end-of-input` finalized the remaining windows and `analytics reconcile -strict`
passed. `scripts/bench/oracle.py` then recomputed every (key, metric, window) from `events.jsonl` and compared
it with the query API's state and projection backends. The oracle shares no code with the Go implementation.

| Run | Windows expected | State exact | Projection exact | Processed | Dead-lettered | Zero loss |
|-----|------------------|-------------|------------------|-----------|---------------|-----------|
| G | 884 | 884 | 884 | 56,457 | 520 | yes |
| D1 | 808 | 808 | 808 | 56,457 | 520 | yes |
| D2 | 823 | 823 | 823 | 56,457 | 520 | yes |
| D3 | 896 | 896 | 896 | 56,457 | 520 | yes |
| E | 896 | 796 (100 short) | 796 (100 short) | 56,325 | 652 | yes |

Every window the API returned was final with revision = count + 1. No window was missing or extra.

The number of windows differs between runs although the events are the same. Event time is taken from
the scheduled send time of each run, so window boundaries fall differently against the events.

## G: event-time correctness

There was no fault. **Pass:**

- the oracle matched all 884 windows in both backends;
- accounting matched exactly: 56,457 processed (unique on-time) and 520 dead-lettered (unique late).

## D: crash and restart

### D1: processor failpoint (`after_handle:2500`)

The failpoint fired 10.06 s into the load, after warm-up and well before the end. It fired on
`sf.raw.v1[1]` with offsets 3726–3728 (2 records): the normalized output was acknowledged by Kafka and the
offsets were not committed. The harness restarted the processor without the failpoint.

| Criterion | Measured | Pass |
|-----------|----------|------|
| fired inside the measured window | 10.06 s after load start | yes |
| committed offset while down ≤ first offset of the batch | 3443 ≤ 3726 | yes |
| replay absorbed by deduplication: aggregator duplicates ≥ resends + batch | 3833 ≥ 3025 | yes |
| oracle | 808/808 both backends, accounting exact | yes |

**Recovery (measured).**

- The processor was ready 4.82 s after its exit was observed. That includes 3.23 s of the harness reading
  the group's offsets with `kafka-consumer-groups.sh` and then the restart. The new process was ready
  0.41 s after it started.
- **Ready is not consuming.** `/readyz` reports the process and its dependencies, not partition
  ownership. The failpoint exits without leaving the group, so the dead member kept its partitions until
  its session expired. The restarted processor received records again about 15 s after the exit (lag
  grew by 1,000/s, nothing queued, until second 26 of the timeline). See [D3](#d3-hard-kills).
- Processor lag peaked at 16,298 records and was under 2,000 for good 17.08 s after the exit.
- When the offsets were read, partition 1 was 1,737 records behind its log end. The replay from the
  committed offset was absorbed as duplicates: the aggregator counted 3,833 against 3,023 workload
  resends.

### D2: aggregator failpoint (`after_handle:1500`)

The failpoint fired 34.49 s into the load on `sf.normalized.v1[1]`, offsets 5360–5364 (5 records). The state
transaction had committed and the offsets had not.

| Criterion | Measured | Pass |
|-----------|----------|------|
| fired inside the measured window | 34.49 s | yes |
| committed offset while down ≤ first offset of the batch | 5262 ≤ 5360 | yes |
| replay absorbed by deduplication: restarted aggregator's duplicates ≥ batch records | 2111 ≥ 5 (see below: workload resends alone meet this) | yes |
| oracle | 823/823 both backends, accounting exact | yes |

**Recovery.** The aggregator exited at 35.45 s (marker) and was restarted at 41.96 s, after the offset read,
and was ready at 42.54 s: 7.09 s from the exit. Its lag peaked at 16,583 and was under 2,000 for good
21.55 s after the exit.

The restarted aggregator's 2,111 duplicates include the replay from the committed offset and the
workload's own resends: about 5% of the 25 s of input it handled, roughly 1,250. So the criterion as
pre-registered (at least the 5 records of the failing batch) is met by the resends alone and is weak
evidence on its own. The oracle is the strong evidence: every window is exact, so no replayed record was
counted twice.

The restarted aggregator received records again about 13.5 s after the exit marker (14.5 s after the
failpoint fired), for the same reason as in D1.

### D3: hard kills

Each instance was killed with `taskkill /F`: no shutdown, no offset commit, no group leave. Each was
restarted at once and reported ready about 2 s later.

**Ready is not consuming.** The restarted member joins under a new member ID. The dead member still holds
its partitions until the coordinator expires its session (15 s). The timeline shows this for every kill:
after the restart, the instance queued nothing and its lag grew by about 1,000 records per second until
consumption resumed.

| Killed | Consumption resumed (s after the kill, ±1 s) |
|--------|-----------------------------------------------|
| aggregator | 14.6 |
| processor | 16.8 |
| sink | 14.1 |

Recovery after a hard kill is therefore bounded below by the session timeout, however fast the restart.
The peak lags below are that stall times the input rate.

| Killed | At (s) | Ready after restart (s) | Lag < 2,000 for good (s after kill) | Peak lag after kill |
|--------|--------|-------------------------|-------------------------------------|---------------------|
| aggregator | 20.35 | 2.17 | 33.10 | 15,680 |
| processor | 35.20 | 2.28 | 17.49 | 14,090 |
| sink | 49.89 | 2.19 | 16.95 | 13,498 |

**Pass:**

- every instance was ready within 3 s, well inside 60 s;
- the oracle matched all 896 windows in both backends;
- `analytics reconcile -strict` passed after 4 s.

The sink was killed under load, so its projection had to absorb a replay of uncommitted outbox records
(study I, below).

## E: rebalance

A second processor (`processor-2`, same group) started 16.25 s into the load and was hard-killed at
41.02 s.

| Criterion | Measured | Pass |
|-----------|----------|------|
| 25–35 s: both own partitions, disjointly, all 4 | at 30.16 s: `processor` [0, 1], `processor-2` [2, 3] | yes |
| after the kill, `processor` owns all 4 before the load ends | 15.82 s after the kill (56.8 s into a 60 s load) | yes |
| oracle | 100 of 896 windows short, in both backends; 132 extra dead letters | **no** |

**Measured:**

- 3.23 s from `processor-2` starting to the first processor giving up partitions;
- 15.82 s from the kill to the full takeover. This is the 15 s session timeout: a killed member does not
  leave the group, so its partitions wait until the coordinator expires it;
- processor lag peaked at 9,880 records during that wait.

### Why the oracle failed

**No event was lost.** Accounting classified all 56,977 accepted IDs: 56,325 processed and 652
dead-lettered. That is 132 more dead letters than the 520 late events of the workload, and 132 fewer
processed.

**One window.** All 100 short (key, metric, window) entries belong to the same tumbling window: the one
that started 16.1 s before the kill and ended 6.1 s before it. The shortfall, counted once per event, is
132 events, the same as the extra dead letters.

**What is checked and what is inferred.**

- The aggregator, which ran through the whole run, counted 664 `late` outcomes. That is more than the 652
  dead-lettered IDs, since a replayed late record is judged late again.
- The dead-letter reasons and the source of each of the 132 events were not recorded per event. The
  attribution to raw partition 3 below is an inference from the window's timing and the partition
  mapping, not a per-event check.

**How the stall caused it.**

1. The raw topic is keyed by `tenant/source`. With 8 sources and 4 partitions, the workload uses raw
   partitions 1 and 3; `processor-2` owned 3.
2. When `processor-2` was killed, raw partition 3 stopped for 15.8 s, until the session timeout. Raw
   partition 1 kept flowing through `processor`.
3. The normalized topic is keyed by aggregation key, so every aggregator stream receives events from
   both raw partitions. Its watermark (max event time − 5 s) was pushed forward by partition 1 alone.
4. The window was final once the watermark passed its end + 10 s. That is 8.9 s after the kill in event
   time, before the takeover at 15.8 s.
5. Partition 3's backlog from after the kill was then processed. Its events for that window arrived after
   the window was final and were judged late. The next window became final 18.9 s after the kill, after
   the takeover, so the replay still reached it in time.

**The plan's assumption was wrong.** The plan assumed that an on-time event could turn late only if its
publication were delayed by more than 7 s. An upstream partition stall is such a delay: it lasts as long
as the session timeout. The configured bound here was `out_of_order` + `allowed_lateness` = 15 s, against a
stall of 15.8 s.

**What this means.**

- `out_of_order` + `allowed_lateness` must exceed the longest upstream stall: session timeout, plus
  restart, plus catch-up.
- The shipped defaults (10 s + 1 m against a 15 s session timeout) leave about 55 s of margin.
- The scenario's short bound (15 s) was chosen to make lateness visible in a 60 s run. It did, but not in
  the way the plan predicted.
- A graceful shutdown leaves the group at once, and the stall then lasts one rebalance, not the session
  timeout.
- This is now documented in [state.md](../architecture/state.md#event-time-watermarks-and-late-data).

**Not repeated.** Following the plan, the pre-registered run was not repeated and E stays a fail.

### Extra run, not pre-registered: E with `allowed_lateness` 30 s

One run was made after the analysis to test the explanation. It is not part of the plan and does not
change E's result. It used the same scenario with `SF_AGG_ALLOWED_LATENESS=30s`, so the bound was
5 s + 30 s = 35 s against a stall of about 16 s. The run is `20261205T033532Z-85d289`, labelled
`allowed_lateness=30s`, with the build of `3de1e86` plus uncommitted changes to the harness scripts and docs, with no Go code.

| Check | Measured |
|-------|----------|
| ownership at 30 s | `processor` [0, 1], `processor-2` [2, 3] |
| kill → full takeover | 16.52 s |
| oracle | 896 of 896 windows exact in both backends; 56,457 processed and 520 dead-lettered, as expected |

With the bound above the stall, no on-time event was judged late. This is one run, so it supports the
explanation without proving it. The defaults (10 s + 1 m) were not run in this scenario.

## C: backpressure

The scenario had four parts:

- the aggregator was slowed (`max_batch` 16);
- the tenant limit was 3,000 events/s with a burst of 3,000;
- the load was 1,000 events/s with bursts of 5,000/s for 5 s every 20 s, for 60 s;
- the sink was hard-killed at 25.75 s and restarted at 45.96 s.

| Criterion | Measured | Pass |
|-----------|----------|------|
| queued records ≤ partitions × (high watermark + max poll), every sample | max processor 790 / 10,000; aggregator 18,064 / 24,000; sink 20,077 / 24,000 | yes |
| over-limit requests `throttled`, no accepted event lost | whole run: 98,960 accepted, 20,440 throttled, 0 unknown; accounting: 98,960 processed, zero loss | yes |
| resident memory < 512 MiB | max: aggregator 80.6, sink 67.4, ingest 34.1, processor 31.0, query 24.8 MiB | yes |
| sink lag grows while stopped, reaches zero after restart, reconcile passes | lag 24,012 at restart, zero 36.49 s later; `reconcile -strict` exit 0 | yes |

**Throttling per burst.** Per scheduled second, from `metrics.csv`:

| Burst | Offered events | Accepted | Throttled | Throttled share |
|-------|----------------|----------|-----------|-----------------|
| 0–5 s (warm-up) | 25,000 (600 shed) | 17,980 | 6,420 | 26% of attempted |
| 20–25 s | 25,000 | 17,990 | 7,010 | 28.0% |
| 40–45 s | 25,000 | 17,990 | 7,010 | 28.0% |

- In each burst's first second, everything is accepted from the bucket's stored tokens. In the second
  second about 1,000 events are throttled. From the third second, accepted events stay at 3,000/s, the
  tenant limit, and the remaining 2,000/s are throttled.
- Between bursts nothing is throttled.
- 600 events were shed in the first second of the run: the warm-up burst hit the 128 in-flight bound
  before the connections were warm. None were shed in the measured window.

**Peak lag:** aggregator 52,284 records, sink 25,063, processor 4,706. The aggregator, slowed to
`max_batch` 16, fell behind in every burst and caught up between them. Accounting waited 59 s after the
load for the lag to reach zero.

## F: broker and database outage

Steady 1,000 events/s for 90 s. Times are from load start, taken from the markers. Each marker is
written right before a command (`stop`) or right after it returns (the others):

| Dependency | `compose stop` called | `stop` returned | `compose start` returned | Compose health check passed |
|------------|---------------|---------|----------------|--------------------------------|
| PostgreSQL | 20.16 | 22.45 | 36.18 | 41.82 |
| Kafka | 55.16 | 60.02 | 71.23 | 85.84 |

| Criterion | Measured | Pass |
|-----------|----------|------|
| no service exits; all ready within 60 s of the dependency coming back | no instance ever down. All ready 0.58 s after `compose start` returned for PostgreSQL, and 10.11 s after it returned for Kafka | yes |
| accounting: every accepted event processed; unknown outcomes reported apart | 61,130 accepted and processed. The 2,560 `unknown` events were all found processed. 8,810 refused (`overloaded`) | yes |
| `analytics reconcile -strict` after the drain | exit 0 after 1 s | yes |

### Readiness during the outages

The figures are per-second samples from `data/F/timeline.csv`.

**PostgreSQL down.** From 21.6 s to 36.7 s, half a second after `compose start` returned:

- the aggregator, sink and query reported not ready;
- ingest and the processor, which do not use the database, stayed ready.

The client saw nothing: every request in that span was accepted. Normalized records queued in Kafka, and
the aggregator worked through them when the database returned.

**Kafka down.** From 59.1 s to 81.3 s, 10 s after `compose start` returned and 4.5 s before the compose
health check passed:

- ingest, the processor, the aggregator and the sink reported not ready;
- query, which reads only PostgreSQL, stayed ready.

**Consumer retries** (`streamforge_consumer_events_total{event="retry"}` after the run):

- aggregator 48;
- processor 0;
- sink 0. While the database was down, the aggregator produced no aggregates, so the sink had nothing to
  write.

### The client during the Kafka outage

Per scheduled second, from `metrics.csv`:

- **Two waves of timeouts.**
  - Requests scheduled at 56–57 s filled the client's 128 slots, waited and timed out after the 10 s
    client deadline: 1,280 events `unknown`, code `client_error`.
  - Their slots freed at 66–67 s. The next 128 requests went out and timed out the same way: another
    1,280 events.
  - Accounting later found all 2,560 processed: the gateway published them once Kafka returned.
- **57–66 s and 68–76 s:** every slot was taken by a waiting request, so 17,500 events were shed
  (counted, never sent).
- **76–85 s:** the gateway refused 881 requests (8,810 events) at once with `overloaded` (HTTP 429). Its
  in-flight bound is 256 requests, which is exactly the two waves of 128 the client had abandoned. They were
  still waiting in the gateway (`streamforge_ingest_requests_refused_total{reason="overloaded"}` = 881).
- **85 s on:** everything was accepted again.

**Finding: gateway requests outlived the publish deadline.** The gateway bounds each publish with
`publish_timeout` (5 s) and would then answer `outcome_unknown`. Here, requests waited more than 10 s, so the
client gave up first, and the abandoned requests then held the gateway's in-flight slots.

The cause was in `kafka.Producer.Produce`. It waited for franz-go's callback for every record and never
looked at its context. franz-go fails a *buffered* record when its context ends, which a unit test
confirms. It does not fail a record already sent in a produce request: the idempotent producer must wait
for that request's answer, and a broker that vanished mid-request gives none until the client's own
retry limits expire.

`Produce` now stops waiting when its context ends. It reports every unacknowledged record as ambiguous
(the gateway answers `outcome_unknown`), and later callbacks cannot change what it returned. Tests:

- `TestProduceStopsWaitingForInFlightRecordsAtTheDeadline`: a held callback. Removing the context wait
  makes it hang (mutation checked).
- `TestProduceWaitsForEveryAcknowledgement`.
- `TestProduceReturnsAtTheDeadlineWhenTheBrokerIsUnreachable`: a real client against a closed port.

The re-run after the fix is reported below as an extra run.

**Latency in the measured window:**

- p50 16.9 ms, p95 204.8 ms;
- p99 10,042.8 ms: the requests that waited for the request deadline;
- 265 late starts.

**What it shows.**

- A database outage stops only the stages that need the database. Ingestion goes on and the backlog waits
  in Kafka.
- A broker outage stops ingestion. Clients get timeouts while their requests wait, and then explicit
  refusals, not silent queueing.
- Every event the gateway acknowledged was processed after both outages.

This is recovery, not availability. One broker and one database have no failover.

### Extra run, not pre-registered: F after the producer fix

This run is `20261205T034031Z-eb25c2`, labelled `extra=produce-deadline-fix`. It used the build of
`3de1e86` plus the uncommitted `Produce` fix, the scenario unchanged and the corrected checker. The data is
in [`data/F-extra/`](data/F-extra/).

An earlier attempt at this run stopped and started the dependencies without any load: a quoting error in a
new harness option made the client exit with a usage error. It wrote no run directory and is not counted.

| | F (before the fix) | F extra (after the fix) |
|---|---|---|
| `compose start` returned → all ready: PostgreSQL / Kafka | 0.58 s / 10.11 s | 0.92 s / 8.43 s |
| `unknown` events and their code | 2,560, `client_error` (client timeout at 10 s) | 6,400, `outcome_unknown` (answered by the gateway) |
| refused `overloaded` | 8,810 | 0 |
| shed (client slots full) | 17,500 | 21,350 |
| latency p95 / p99 / max | 204.8 ms / 10,042.8 ms / at the client timeout | 5,046 ms / 5,243 ms / 5,836 ms |
| accounting | zero loss; every `unknown` processed | zero loss; all 6,400 `unknown` processed |
| `analytics reconcile -strict` | exit 0 | exit 0 |

**What changed.**

- During the Kafka outage the gateway now answers every request at its 5 s publish deadline, with
  `outcome_unknown`, instead of holding it.
- The client therefore gets a definite "maybe" in 5 s rather than a timeout, and the gateway's in-flight
  bound is never filled by abandoned requests.
- The number of `unknown` events is higher because each 5 s wave of 128 requests now ends with an answer and
  is followed by the next wave. Before, a wave held its slots for 10 s.
- Every one of those events was processed once Kafka returned. A client that retries with the same
  `event_id` would be deduplicated.

The latency figures of the two runs are not comparable as a performance result. They show where each
request ended: at the client's deadline before, at the gateway's after.

## J: tenant isolation under overload

The tenant limit was 1,000 events/s (burst 1,000) and the global limit 5,000/s. Two clients ran at once for
40 s with a 5 s warm-up:

- `tenant-a` at 3,000 events/s (`20261205T032731Z-3b0999`);
- `tenant-b` at 300 events/s (`20261205T032731Z-3511d5`).

| Criterion | Measured | Pass |
|-----------|----------|------|
| tenant-b: all accepted, none throttled, p99 ≤ 250 ms | 10,500 of 10,500 accepted; p99 108.5 ms | yes |
| tenant-a: accepted rate within 10% of 1,000/s, the rest throttled | 1,000/s accepted (35,000 in 35 s); 70,000 throttled | yes |
| accounting per tenant, each with its own admin token: zero loss | tenant-a 40,990 accepted, 40,990 processed; tenant-b 12,010 accepted, 12,010 processed | yes |

- tenant-a's excess was refused at the gateway, so tenant-b's requests were all admitted.
- The global limit (5,000/s) was not reached: 1,300 events/s were admitted in total.
- tenant-b's latency (p50 22.5 ms) was higher than tenant-a's (3.4 ms). Most of tenant-a's requests were
  refusals, which return before any publish. tenant-b's p99 stayed within the bound.
- As stated in the plan, both tenants share partitions. This run shows isolation at the gateway, not
  per-tenant scheduling inside the consumers, which stayed far below their capacity at 1,300 events/s.

## H and I: covered by tests

These two were not staged as system runs; the plan cites tests for them.

**H: poison event and DLQ replay.**

- `TestReplayAppliesDeadLettersExactlyOnce` (in-process services, real code paths) replays dead letters,
  and they are applied exactly once.
- `TestDLQOutageFailsClosedWithoutHotLoop` covers the dead-letter topic being unavailable.
- The `streamforge dlq` command tests cover inspection and replay.
- In G, D and E, real late events were dead-lettered: 520 per run (652 in E), counted by accounting in the
  DLQ topic.

**I: duplicate projection.**

- The sink replay test on real Kafka and PostgreSQL: member 1 inserts and dies before committing; member 2
  replays with other batch boundaries and inserts nothing.
- The projection contract suite.
- In D3 the sink was hard-killed under load. In C it was stopped for 20 s with 24,000 records waiting. In
  both, `analytics reconcile -strict` passed afterwards.

## Plan errata

- [failure-plan.md](failure-plan.md) says D1's processor "exits right after its 300th successful
  handler attempt" next to `after_handle:2500`. The plan's count was corrected from 300 to 2500 before any
  run (commit `91427cc`), but that sentence was not updated. The runs used 2500 (D1) and 1500 (D2), as
  their logs and `setup/` record.
- The plan's observation cadence, "every second", was not met exactly (see [Observation](#observation)).

## Limitations

- **One run per scenario.** Run-to-run variation was not measured, so recovery times are single
  observations, not distributions.
- **One host.** The client, the services, Kafka and PostgreSQL share it. Late starts are reported with
  every run.
- **Sampling.** Recovery times have about 1 s resolution (see [Observation](#observation)), not the
  plan's "every second".
- **No high availability.** One broker and one database. F shows recovery after an outage, not
  availability during one.
- **D1 and D2 restart times** include the harness's offset read before the restart (3.2 s and 5.3 s).
- **E's lateness bound (15 s) was a test setting.** The finding applies to any deployment whose bound is
  shorter than its longest upstream stall.
