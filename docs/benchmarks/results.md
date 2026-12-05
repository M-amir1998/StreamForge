# Benchmark results (milestone 14)

Measured on 2026-12-05. The plan, matrix and pass criteria were committed before the runs
([plan](plan.md)). Every planned point is reported here. The method and the run-directory format are in
[README](README.md).

## Environment

| Item | Value |
|------|-------|
| Host | 13th Gen Intel Core i5-1335U (10 cores, 12 threads), 15.6 GB RAM, Windows 11 Pro, CPU only |
| Go | 1.27.4 windows/amd64 |
| Containers | Docker Desktop (WSL2). Kafka 4.4.0: 1 broker, 2 CPUs, 1 GiB. PostgreSQL 18.7: 1 CPU, 512 MiB |
| Services | `streamforge serve` ingest, processor, aggregator, sink and query, as native processes on the same host, with the configs in `configs/local` |
| Client | `streamforge load` on the same host. HTTP, open loop, steady rate, at most 128 requests in flight. Mean event 237 bytes of JSON |
| Build | Studies A and B: commit `664a05c`, clean tree. Study A-opt: `664a05c` plus the scanner change later committed as `3b968a3` (its `system.json` says `dirty: true`) |

**Run length and repetitions.**

- Each point: a fresh stack, 30 s of load (5 s warm-up, a 25 s measured window), then the drain and accounting.
- One run per point. Differences smaller than run-to-run variation, which was not measured, cannot be told
  apart.

## How to read the tables

| Column | Meaning |
|--------|---------|
| n req | requests in the measured window. Latency is per request (10 events), from the scheduled time. Quantiles are bucket upper bounds, within 1.6% |
| late starts | requests that started more than 10 ms after their schedule. These are client or host saturation, not server latency |
| lag at end | records waiting for each consumer group when the load stopped, scraped before the drain. The lag probe ran every 5 s in these runs, so the figure describes the pipeline up to *probe age* seconds before load end (2.4–4.7 s here). At 4000/s a 3 s old figure covers 12,000 events of input, so lag near a bound cannot be resolved |
| drain s | how long `streamforge accounting` waited for the lag to reach zero. It polls once a second and starts about 1 s after the load ends, so 1.0 means drained by the first check |
| processed / accepted | IDs the state store applied, out of the IDs the gateway accepted (whole run, warm-up included). Equal numbers mean zero loss for that run |
| CPU s | `process_cpu_seconds_total` of each service, from before the load to after the drain |
| CPU % in load | container CPU from `docker stats` readings taken every 5–8 s **inside the measured window** (after warm-up, and stamped at least 2 s before load end, since a reading extends past its timestamp): median, maximum and number of readings (100% = one core). Kafka is capped at 2 CPUs, PostgreSQL at 1. Three readings per point, so the median is a coarse figure |

## Study A: offered rate

| point | run | offered/s | n req | p50 / p95 / p99 ms | shed | late starts | lag at end proc/agg/sink | drain s | processed / accepted | CPU s ingest/proc/agg/sink | CPU % in load kafka / pg: median (max, n) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| rate=250 | 20261205T014553Z-d9b26f | 250 | 625 | 6.0 / 14.8 / 52.2 | 0 | 2 | 210/230/281 (probe age 2.6 s) | 1.0 | 7500 / 7500 | 1.1/2.0/7.2/2.3 | 28 (121, n=3) / 67 (68, n=3) |
| rate=500 | 20261205T014701Z-4d52cc | 500 | 1250 | 6.1 / 48.1 / 135.2 | 0 | 0 | 110/220/174 (probe age 2.4 s) | 1.0 | 15000 / 15000 | 2.7/5.0/7.5/2.0 | 100 (203, n=3) / 99 (104, n=3) |
| rate=1000 | 20261205T014812Z-144a45 | 1000 | 2500 | 11.3 / 93.2 / 133.1 | 0 | 9 | 70/160/1238 (probe age 2.4 s) | 1.0 | 30000 / 30000 | 7.5/9.6/10.8/2.6 | 207 (212, n=3) / 103 (104, n=3) |
| rate=2000 | 20261205T014920Z-7062b6 | 2000 | 5000 | 23.3 / 98.3 / 155.6 | 0 | 35 | 230/355/884 (probe age 2.5 s) | 1.0 | 60000 / 60000 | 12.8/12.9/10.6/1.9 | 205 (205, n=3) / 103 (103, n=3) |
| rate=3000 | 20261205T015038Z-136bbe | 3000 | 7500 | 17.7 / 143.4 / 299.0 | 0 | 111 | 2375/1626/583 (probe age 2.7 s) | 1.1 | 90010 / 90010 | 14.8/15.6/13.0/2.0 | 203 (211, n=3) / 103 (104, n=3) |
| rate=4000 | 20261205T015153Z-42ccd0 | 4000 | 10000 | 58.9 / 188.4 / 217.1 | 0 | 114 | 4109/25011/390 (probe age 3.1 s) | 2.1 | 119700 / 119700 | 24.6/19.8/12.5/2.0 | 209 (211, n=3) / 104 (106, n=3) |

**Criterion check** (see [plan](plan.md#sustainability-criterion-study-a)):

| Rate | 1. client not limiting (late ≤ 1%) | 2. all accepted | 3. p95 ≤ 250 ms | 4. lag ≤ 5 s of input | 5. drained, zero loss | Sustainable |
|------|------|------|------|------|------|------|
| 250 | 0.3% | yes | 14.8 | 440 ≤ 1,250 | yes | **yes** |
| 500 | 0% | yes | 48.1 | 330 ≤ 2,500 | yes | **yes** |
| 1000 | 0.4% | yes | 93.2 | 230 ≤ 5,000 | yes | **yes** |
| 2000 | 0.7% | yes | 98.3 | 585 ≤ 10,000 | yes | **yes** |
| 3000 | **1.5%** | yes | 143.4 | 4,001 ≤ 15,000 | yes | no (criterion 1) |
| 4000 | **1.1%** | yes | 188.4 | 29,120 > 20,000 (unresolved: probe 3.1 s old) | yes | no (criterion 1) |

**Result.** The highest sustainable point on this host is **2000 events/s**.

The lag figures were up to 3.1 s old (probe age, see the table notes). At 4000/s that age covers about 12,400
events, more than the 9,120 by which the lag exceeded its bound, so criterion 4 is unresolved at 4000/s; the
point fails on criterion 1 regardless.

**What limits the rate.**

- **Containers at their CPU caps.** From 1000 events/s upward, the median in-load reading put PostgreSQL at
  its 1-CPU cap (103–104%) and Kafka at its 2-CPU cap (203–209%). At 500/s the medians were 99% and
  100%.
- **A cap is not by itself the bottleneck.** At the same 1000 events/s, 200-event requests (B1) brought the
  medians down to 72% for PostgreSQL and 22% for Kafka, and every rate up to 2000/s kept up and drained in about
  1 s. The consumers commit whatever has arrived, so while they keep up they commit many small transactions and
  produce many small requests; container CPU then tracks the number of transactions and requests, not the event
  volume. The cost per transaction is what limits throughput (B2), and these readings cannot separate CPU
  from commit latency within that cost.
- **4000/s.** The aggregator fell behind: 25,011 records of lag at load end (probe age 3.1 s), drained in
  about 2 s once the load stopped.
- **3000/s** failed only on the client criterion. The generator shares the host with five services, Kafka and
  PostgreSQL. Late starts mean the host, not the measured path, was saturated, so the criterion counts the
  point as not sustainable instead of crediting the pipeline.
- **Gateway latency** rose with load: p95 from 15 ms to 188 ms. Every accepted event was processed in every run.
- **Gateway ceiling.** A closed-loop run with 16 workers and 50-event requests (run `20261205T014201Z-693e5c`,
  not part of the matrix) sustained 3980 accepted events/s at the gateway, with p50 93 ms. That run hit the
  120,000-event cap.

## Study B: batching and concurrency

### B1: events per request, 1000 events/s

| point | run | offered/s | n req | p50 / p95 / p99 ms | shed | late starts | lag at end proc/agg/sink | drain s | processed / accepted | CPU s ingest/proc/agg/sink | CPU % in load kafka / pg: median (max, n) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| batch=1 | 20261205T015311Z-325e56 | 1000 | 24650 | 20.5 / 87.0 / 149.5 | 350 | 245 | 303/1036/379 (probe age 3.1 s) | 1.0 | 27832 / 27832 | 20.6/8.3/7.2/2.2 | 207 (210, n=3) / 100 (102, n=3) |
| batch=10 | 20261205T015419Z-037b9d | 1000 | 2500 | 10.0 / 85.0 / 122.9 | 0 | 3 | 0/95/977 (probe age 2.5 s) | 1.0 | 30000 / 30000 | 7.4/8.2/9.2/2.5 | 171 (206, n=3) / 103 (105, n=3) |
| batch=50 | 20261205T015527Z-a16c57 | 1000 | 500 | 8.3 / 19.7 / 39.4 | 0 | 0 | 900/1050/956 (probe age 2.7 s) | 1.0 | 30000 / 30000 | 2.2/5.4/10.4/2.4 | 33 (43, n=3) / 98 (107, n=3) |
| batch=200 | 20261205T015635Z-bdc70b | 1000 | 125 | 17.2 / 28.7 / 35.3 | 0 | 1 | 200/600/105 (probe age 2.4 s) | 0.0 | 30000 / 30000 | 1.9/2.8/6.0/2.6 | 22 (27, n=3) / 72 (76, n=3) |

**Batch 1.**

- This is 1000 requests/s.
- The gateway used **20.6 CPU-seconds**, against 1.9 at batch 200: about 10× the cost per event.
- The client could not keep the schedule: 350 events shed and 245 late starts. The point therefore does not
  meet criterion 1. It is a limit of the request rate on this host, not of the pipeline.

**Batch 50–200.** Lowest gateway CPU and the lowest tail latency per request. A 200-event request had a p99 of
35 ms, against 123 ms at batch 10. Larger batches also mean fewer late starts.

**Trade-off.** Larger requests delay each event until its batch is sent, and that wait is not part of these
numbers: events are generated when their batch is due.

### B2: aggregator records per transaction, 2000 events/s

| point | run | offered/s | n req | p50 / p95 / p99 ms | shed | late starts | lag at end proc/agg/sink | drain s | processed / accepted | CPU s ingest/proc/agg/sink | CPU % in load kafka / pg: median (max, n) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| agg_max_batch=16 | 20261205T015750Z-760da2 | 2000 | 5000 | 31.0 / 124.9 / 172.0 | 0 | 21 | 1360/38294/1297 (probe age 2.6 s) | 31.5 | 60000 / 60000 | 12.1/13.4/15.7/5.0 | 203 (204, n=3) / 100 (107, n=3) |
| agg_max_batch=64 | 20261205T015940Z-346973 | 2000 | 5000 | 36.9 / 92.2 / 114.7 | 0 | 89 | 1440/19014/753 (probe age 4.7 s) | 6.1 | 60000 / 60000 | 13.9/13.5/8.9/2.3 | 202 (210, n=3) / 104 (106, n=3) |
| agg_max_batch=256 | 20261205T020105Z-67d458 | 2000 | 5000 | 12.7 / 82.9 / 133.1 | 0 | 21 | 320/1224/1473 (probe age 2.5 s) | 1.0 | 60000 / 60000 | 12.4/13.9/12.0/2.8 | 204 (208, n=3) / 103 (106, n=3) |
| agg_max_batch=500 | 20261205T020212Z-01af87 | 2000 | 5000 | 49.2 / 141.3 / 172.0 | 0 | 27 | 490/1248/774 (probe age 2.5 s) | 1.0 | 60000 / 60000 | 13.9/13.9/11.1/2.2 | 205 (207, n=3) / 105 (105, n=3) |

This study shows the clearest effect.

- **16 records per transaction:** the aggregator fell behind. 38,294 records of lag at load end, 31.5 s to
  drain, goodput 975/s against 2000/s offered.
- **64:** 19,014 records of lag, 6.1 s to drain.
- **256 and 500:** both kept up.

Goodput here is processed unique IDs divided by the load time plus the drain time (`streamforge report`), so
an aggregator that falls behind shows up in it even though nothing is lost.

PostgreSQL read at its 1-CPU cap at all four points, so CPU readings do not tell the points apart; lag and
drain time do. Throughput depends on records per transaction, so the aggregator's cost is per transaction,
and batching is what makes 2000/s reachable with one database CPU. Every point still processed all 60,000
events: nothing was lost, it was late.

### B3: processor lanes, 4 partitions, 2000 events/s

| point | run | offered/s | n req | p50 / p95 / p99 ms | shed | late starts | lag at end proc/agg/sink | drain s | processed / accepted | CPU s ingest/proc/agg/sink | CPU % in load kafka / pg: median (max, n) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| proc_lanes=1 | 20261205T020320Z-09513c | 2000 | 5000 | 38.9 / 128.0 / 172.0 | 0 | 32 | 1270/1944/1546 (probe age 2.6 s) | 1.0 | 60000 / 60000 | 14.4/11.7/11.4/2.6 | 203 (209, n=3) / 103 (104, n=3) |
| proc_lanes=2 | 20261205T020432Z-bfc102 | 2000 | 5000 | 41.0 / 167.9 / 200.7 | 0 | 30 | 831/718/673 (probe age 2.7 s) | 1.0 | 60000 / 60000 | 13.6/12.5/11.3/2.7 | 202 (206, n=3) / 103 (105, n=3) |
| proc_lanes=4 | 20261205T020540Z-e9c5ff | 2000 | 5000 | 23.6 / 127.0 / 182.3 | 0 | 20 | 1740/1755/494 (probe age 2.5 s) | 1.0 | 60000 / 60000 | 12.7/13.4/10.6/2.5 | 204 (206, n=3) / 102 (103, n=3) |
| proc_lanes=8 | 20261205T020649Z-e58cbf | 2000 | 5000 | 28.7 / 105.5 / 157.7 | 0 | 27 | 1610/734/631 (probe age 2.6 s) | 1.0 | 60000 / 60000 | 12.8/12.9/11.9/2.8 | 206 (207, n=3) / 103 (105, n=3) |

No effect beyond noise. At 2000/s the processor is not the bottleneck: 11.7–13.4 CPU-seconds in all
cases, and lag at load end below 2000 records. More lanes would matter only for a processor-bound workload.

**Was the setting applied?** These runs did not record the lane count the processor started with: its log,
which states it, was overwritten by the next run. The override path was checked afterwards on a fresh stack:
with `SF_BENCH_ENV_processor=SF_CONSUMER_LANES=1` the processor logged `"lanes":1`. The harness now saves every
service's start-up line, with lanes and `max_batch`, as `setup/service-ready.jsonl` in each run. B3 itself
remains a null result whose setting was not observed in the run.

### B4: partitions of every topic, 2000 events/s

| point | run | offered/s | n req | p50 / p95 / p99 ms | shed | late starts | lag at end proc/agg/sink | drain s | processed / accepted | CPU s ingest/proc/agg/sink | CPU % in load kafka / pg: median (max, n) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| partitions=1 | 20261205T020756Z-effa47 | 2000 | 5000 | 11.8 / 73.7 / 116.7 | 0 | 102 | 720/782/825 (probe age 3.0 s) | 0.1 | 60000 / 60000 | 12.1/11.7/9.8/1.8 | 203 (207, n=3) / 71 (90, n=3) |
| partitions=2 | 20261205T020913Z-30434e | 2000 | 5000 | 10.5 / 58.4 / 75.8 | 0 | 4 | 1120/1296/0 (probe age 2.7 s) | 0.0 | 60000 / 60000 | 10.7/13.3/12.1/2.5 | 207 (214, n=3) / 100 (104, n=3) |
| partitions=4 | 20261205T021030Z-ed65e4 | 2000 | 5000 | 20.5 / 85.0 / 165.9 | 0 | 14 | 259/1900/1256 (probe age 2.9 s) | 0.0 | 60000 / 60000 | 11.5/11.9/10.9/2.1 | 211 (215, n=3) / 100 (110, n=3) |
| partitions=8 | 20261205T021145Z-f27dfe | 2000 | 5000 | 18.2 / 111.6 / 282.6 | 0 | 21 | 2177/962/423 (probe age 3.5 s) | 1.0 | 60000 / 60000 | 10.7/13.3/11.4/2.5 | 202 (212, n=3) / 101 (102, n=3) |

- All four points met the throughput and loss criteria.
- With one partition the processor and aggregator each run one lane, and the run still kept up.
- Tail latency differs between points (p99 76–283 ms), but with one run per point and no trend, this is not
  attributed to the partition count.
- The `streamforge_consumer_lag_partitions` gauge in each run confirms the partition count actually used.

## Profiling and one optimisation

### What the profile showed

- **Profile run.** CPU profiles of the ingest, processor and aggregator services were taken for 15 s at
  2000 events/s, with `scripts/bench/system.sh profile`. pprof was on the loopback admin listener only.
- **Operator error in that run.** The profile run (`20261205T021308Z-4b1634`) started its load about 3 s before
  the gateway was listening (a shell-precedence mistake). Its first 6,530 events are `unknown` (`client_error`).
  The run is not part of any table; the profiles were taken afterwards, while every service was serving.
- **Result.** `event.DecodeStrict` (strict JSON decoding of requests, envelopes and normalized records) was the
  largest application cost, measured as cumulative CPU samples:

| Service | DecodeStrict | of which the key pre-pass (`checkKeys`) |
|---------|--------------|------------------------------------------|
| ingest | 17.5% | 7.7% |
| processor | 26.2% | 13.8% |
| aggregator | 28.5% | 15.6% |

The pre-pass enforced the strict-decoding rules:

- case-insensitive duplicate keys at any depth;
- exact top-level field names;
- nesting depth.

It did this by walking every token through `encoding/json`'s `Decoder.Token`, which allocates for every token.

### The change

`checkKeys` became a byte scanner (`internal/event/scan.go`) that enforces the same rules:

- **Allocations.** None for keys that are plain lowercase ASCII.
- **Other keys.** Keys with escapes, non-ASCII bytes or capitals are decoded and lowered exactly as before.
- **Malformed input.** Any syntax error falls back to the old token walk, so error messages do not change.

**Evidence that behaviour did not change:**

- The old function is kept as the reference.
- `FuzzCheckKeysMatches` requires the same error for every input. It ran two 90-second fuzz sessions (2.17 million
  inputs in the first) with no difference.
- A table test covers escapes, Unicode case folding (including the Kelvin sign), depth 16/17, more than 16 keys
  and malformed input.
- Two mutations fail the tests: depth off by one, and treating ASCII capitals as plain.

### Microbenchmarks, before and after

Both versions were compiled as test binaries, the old one from a worktree of `664a05c`. They ran **interleaved**
(10 alternating rounds, 300 ms each) with the stack stopped.

An earlier non-interleaved run (all "before", then all "after") gave inconsistent numbers. It even showed the
unchanged control benchmark 39% slower, so it is discarded.

| Benchmark | Before ns/op, median (min-max) | After ns/op, median (min-max) | Change | allocs/op before / after |
|---|---|---|---|---|
| DecodeEnvelope | 6,681 (6,232-7,114) | 3,417 (3,326-4,308) | -48.9% | 89 / 11 |
| Admit/http.request | 4,679 (4,363-5,796) | 3,339 (3,251-3,481) | -28.6% | 70 / 35 |
| Admit/device.temperature | 3,465 (3,296-3,629) | 2,540 (2,403-2,737) | -26.7% | 55 / 34 |
| HTTPBatch50 (REST batch of 50) | 662,200 (642,197-901,721) | 432,556 (419,599-489,600) | -34.7% | 8,570 / 2,688 |
| Handle500 (aggregator, in-memory store) | 6,515,814 (6,069,776-6,748,442) | 3,756,046 (3,639,251-4,083,513) | -42.4% | 68,811 / 12,773 |
| DecodeAndView (control: does not use the pre-pass) | 4,514 (4,365-4,793) | 4,614 (4,450-5,016) | +2.2% | 34 / 34 |

The key scan on its own is 693 ns with 0 allocations, against 3,780 ns with 78 allocations for the token walk
(`BenchmarkCheckKeys`, one envelope).

### System effect (Study A-opt)

Same settings as Study A, new build, one run per point:

| point | run | offered/s | n req | p50 / p95 / p99 ms | shed | late starts | lag at end proc/agg/sink | drain s | processed / accepted | CPU s ingest/proc/agg/sink | CPU % in load kafka / pg: median (max, n) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| rate=2000 | 20261205T022246Z-00f8af | 2000 | 5000 | 29.7 / 149.5 / 180.2 | 0 | 9 | 1280/1387/1102 (probe age 2.7 s) | 1.0 | 60000 / 60000 | 11.0/11.2/9.0/2.4 | 201 (201, n=3) / 103 (104, n=3) |
| rate=3000 | 20261205T022359Z-1da582 | 3000 | 7500 | 53.2 / 172.0 / 200.7 | 0 | 69 | 810/2195/1451 (probe age 2.7 s) | 1.0 | 90010 / 90010 | 16.5/13.2/9.6/2.1 | 207 (209, n=3) / 103 (110, n=3) |
| rate=4000 | 20261205T022516Z-2a8bfa | 4000 | 10000 | 53.8 / 200.7 / 266.2 | 0 | 127 | 555/19946/1087 (probe age 2.5 s) | 1.0 | 119340 / 119340 | 22.0/15.0/9.1/1.6 | 203 (214, n=3) / 102 (104, n=3) |

| Rate | CPU s ingest / processor / aggregator, before → after |
|------|----------------------------------------------------------|
| 2000 | 12.8 / 12.9 / 10.6 → 11.0 / 11.2 / 9.0 |
| 3000 | 14.8 / 15.6 / 13.0 → 16.5 / 13.2 / 9.6 |
| 4000 | 24.6 / 19.8 / 12.5 → 22.0 / 15.0 / 9.1 |

**Service CPU.**

- Processor and aggregator CPU fell 13–27% at every rate.
- Gateway CPU fell at 2000/s and 4000/s and rose at 3000/s, which is within what one run per point cannot
  resolve.

**3000/s.** The point now met all five criteria: late starts 0.92% against 1.48%. Lower service CPU leaves more
host CPU for the client. With one run per point this is **not** claimed as a higher sustainable rate.

**4000/s.** 20,501 records of lag against the 20,000 bound of criterion 4. The lag probe value was 2.5 s
old at load end, and 2.5 s of input at this rate is 10,000 events, so this point is **unresolved** against the
criterion: it neither passes nor fails. The aggregator still carried almost all of that lag (19,946). The
decoder change lowered service CPU; it did not change the per-transaction cost that limits the aggregator.

## Limitations

- **One host for everything.** Generator, services and containers share one laptop. Late starts and container
  CPU are reported because of this, and absolute numbers do not transfer to other hardware or deployments.
- **Run length and repetitions.** One run of 30 s per point: no variance estimate, no long-running behaviour
  (compaction, vacuum, garbage-collection drift).
- **Topology.** A single Kafka broker without replication and one PostgreSQL CPU. Nothing here says anything
  about replication or network cost.
- **Request-level latency.** Latency is measured from the scheduled send to the gateway's answer. End-to-end
  latency to the committed aggregate is exported as `streamforge_aggregator_ingest_to_commit_seconds`, but it
  was not summarized for these runs.
- **Drain resolution.** Drain time has 1 s resolution.
- **Lag resolution.** The lag probe ran every 5 s, so lag at load end is 2.4–4.7 s old. Later runs use
  `SF_PROBE_INTERVAL=1s`, and the report prints the probe age with every lag figure.
- **Unexplained CPU per event at the gateway.** In system runs the gateway used about 200 µs of CPU per event
  at batch 10 (12.8 CPU-seconds for 60,000 events at 2000/s). In the microbenchmark a 50-event REST batch costs
  about 9 µs per event after the change, 13 µs before. The profile's top flat entries are Go runtime and system
  call time (network, scheduling, garbage collection), not application code, and this gap has not been broken
  down further.
- **Data kept locally.** Results directories (`results/<run-id>/`) are not in Git. The tables above are the
  committed summary, generated with `streamforge report`.

## Not run

Nothing in this document measures:

- **Payload size.** Events are 237 bytes of JSON on average; `-pad-bytes` up to 400 exists but was not swept.
- **Hot keys.** `-hot-key-rate` was 0.
- **Duplicates, invalid events and late events.** All rates were 0; correctness under these is covered by the
  test suites and by milestone 15.
- **gRPC at load.** All study points used HTTP. One 10 s gRPC smoke run against the real gateway
  (`20261205T023803Z-b5092c`, 500 events/s, batch 10) accepted and processed all 5,000 events, p99 77.8 ms.
  It was not part of the matrix and is not compared with the HTTP numbers.
- **Ramp and burst arrival shapes.** None of these runs used them. A scheduling bug in both shapes was found
  after the studies: the next batch time was set from the rate at the current batch, so a ramp from zero
  sent one batch and a burst could start up to one base-rate interval late. The scheduler now integrates the
  rate (`TestScheduleIntegratesTheRate`, `TestBurstStartsOnTime`). Steady runs were not affected.

## Reproduce

```bash
scripts/bench/study.sh A      # or A-opt, B1, B2, B3, B4; fresh stack per point, about 75 s each
streamforge report results/<run-id> ...
scripts/bench/system.sh up && scripts/bench/system.sh profile ingest 15 && scripts/bench/system.sh down
```
