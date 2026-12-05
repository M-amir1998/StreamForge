# Study plan (fixed before the runs)

This plan was committed before any Study A or B point was run. Every point listed here is reported,
whatever its result. A point that fails or does not settle is reported as such, not dropped or re-run until it
passes.

## Setup common to every point

- **Harness.** `scripts/bench/study.sh <study>` (around `scripts/bench/system.sh`). Each point gets a fresh
  stack: new compose project volumes, new topics, new database and freshly started services. Nothing carries
  over between points.
- **Topology.** Kafka 4.4.0 (1 broker, 2 CPUs, 1 GiB) and PostgreSQL 18.7 (1 CPU, 512 MiB) in Docker Desktop
  (WSL2). The five services run as native Windows processes. `streamforge load` runs on the same host
  (12 logical CPUs, 16 GB).
- **Gateway limits.** Raised so that they are not what is measured: `SF_TENANT_RATE=100000`,
  `SF_TENANT_BURST=200000`, `SF_GLOBAL_RATE=100000`, `SF_GLOBAL_BURST=200000`. Each run's `config.json`
  records them.
- **Workload.** One tenant, all four event types, 8 sources, 16 entities, no duplicates, no invalid events, no
  disorder, seed 1. Event time is the scheduled send time.
- **Client.** HTTP, open loop, steady rate, 128 requests in flight at most, 10 s request timeout, 10 ms late
  slack.
- **Length.** 30 s per point, of which 5 s is warm-up; the measured window is 25 s. The cap of 120,000 events
  per point keeps every partition under its retention bound.
- **Drain.** After the load, `streamforge accounting` waits up to 180 s for the consumer lag to reach zero, then
  classifies every accepted ID.
- **Repetitions.** One run per point. Run-to-run variance is not measured; that is a stated limitation of every
  result.

## Sustainability criterion (Study A)

A rate is **sustainable** when all of the following hold:

1. The client is not the bottleneck: no shed events, late starts at most 1% of requests.
2. The gateway accepts everything: no throttled, unavailable or unknown outcome in the measured window.
3. p95 latency from the scheduled time is at most 250 ms.
4. The pipeline keeps up: processor plus aggregator lag at load end is at most 5 seconds of input (5 × rate
   records).
5. The pipeline drains within 30 s of the load ending. Accounting settles with zero loss for the run.

The sustainable rate is the highest point that meets all five. The criterion does not interpolate between
points.

## Study A: offered rate

Steady open loop, batch 10. Offered rates: 250, 500, 1000, 2000, 3000 and 4000 events/s.

## Study B: batching and concurrency

One variable changes at a time; everything else stays at the defaults in `configs/local`.

| Sub-study | Offered rate | Variable | Values |
|-----------|--------------|----------|--------|
| B1 client batch | 1000/s | events per request (`-batch`) | 1, 10, 50, 200 |
| B2 aggregator batch | 2000/s | aggregator `consumer.max_batch` (records per database transaction) | 16, 64, 256, 500 (default) |
| B3 processor workers | 2000/s | processor `consumer.lanes` (4 partitions) | 1, 2, 4 (default), 8 |
| B4 partitions | 2000/s | partitions of every topic (`broker.partitions`) | 1, 2, 4 (default), 8 |

Each point reports:

- latency (p50, p95, p99) with the request count n;
- accepted rate;
- lag at load end;
- drain time;
- goodput;
- CPU seconds per service, from `process_cpu_seconds_total` before and after;
- the highest container CPU that the sampler saw.

## Addendum (after the A and B runs): optimisation check

Added after Studies A and B had run and the services had been profiled. It is therefore not part of the
pre-registered matrix.

- **Profile result.** `event.DecodeStrict` was the largest application-level CPU cost in ingest, processor and
  aggregator. About half of it was the key-check pre-pass.
- **Change.** That pre-pass was replaced by a byte scanner.
- **Study A-opt.** Repeats the Study A points at 2000, 3000 and 4000 events/s with the new build, under the same
  settings, and compares CPU seconds per service and the five criteria.

## What these runs do not show

- **Capacity of other hardware or deployments.** Everything shares one laptop.
- **Multi-broker behaviour, replication, network latency between hosts.**
- **Steady state over hours.** Each point lasts 30 s.
