# Measurement methodology

How StreamForge's measurements are made, checked and reported, and which numbers can be compared with which.
The tool reference (`streamforge load` flags, outcome classes, run-directory files) is in
[README](README.md). The results are in [results](results.md) (Studies A and B) and
[failure results](failure-results.md) (Studies C to J).

## Two kinds of measurement, never mixed

| Kind | Tool | Scope | Reported in |
|------|------|-------|-------------|
| Microbenchmark | `go test -bench` | one function in process: no broker, no database | [results, profiling](results.md#profiling-and-one-optimisation) |
| System run | `streamforge load` against the real gateway, Kafka 4.4 and PostgreSQL 18.7, with the five services as separate processes | the whole pipeline on one host | [results](results.md), [failure results](failure-results.md) |

Numbers of the two kinds never share a table. Nothing in either is a capacity claim for other hardware.

## How a system run is made

1. **Fresh stack per point.** `scripts/bench/system.sh up` starts Kafka and PostgreSQL in an isolated compose
   project (`streamforge-bench`, its own ports and volumes) and the services as native processes, one pid
   file per instance. `down` removes only that project's containers, volumes and processes. Nothing carries
   over between points.
2. **Load.** `streamforge load` runs an open loop by default. Requests are scheduled at absolute times and
   sent whether or not earlier ones returned. A request that falls due while every in-flight slot is busy is
   **shed**: counted, never queued.
3. **Latency from the schedule.** Each request's latency is measured from its scheduled time, so a stall in
   the gateway or the generator counts against latency (coordinated omission). Service time and start lag
   are reported separately, and late starts (more than `-late-slack` after the schedule) show when the
   generator, not the system, limited the run.
4. **Drain and accounting.** After the load, `streamforge accounting` waits for consumer lag to reach zero
   (up to a settle time) and classifies every accepted event ID against the inbox and the dead-letter topic.
   **Goodput comes from accounting, not from client acknowledgements.**
5. **Observation.** The harness samples every instance (up, readiness, lag, queued records, memory,
   lag-probe age) about every second, and container CPU and memory every 5 s. It scrapes `/metrics` before
   the load, at its end and after the drain. Fault and recovery actions go to `markers.txt` with millisecond
   UTC times.
6. **Summary.** `streamforge report results/<run-id>...` renders the tables committed in the results pages.

Drivers on top of `system.sh`:

```bash
scripts/bench/study.sh A          # or A-opt, B1, B2, B3, B4: the matrix of plan.md, one fresh stack per point
scripts/bench/scenario.sh G       # or D1, D2, D3, E, C, F, J: the failure studies of failure-plan.md
python scripts/bench/failcheck.py G results/<run-id>    # re-evaluate a run's criteria
streamforge report results/<run-id>
```

These scripts are bash for Git Bash on Windows. They stop and kill processes by pid file, with `taskkill /F`
for hard kills.

## How results are checked

| Check | What it compares | Independent of the Go code? |
|-------|------------------|-----------------------------|
| `streamforge accounting` | every accepted event ID against the inbox and the DLQ, after an observation cutoff | no: Go, but reads only stored facts ([replay](../architecture/replay.md#accounting-report)) |
| `streamforge analytics reconcile -strict` | projection against state, window by window | no |
| `scripts/bench/oracle.py` | recomputes every window from `events.jsonl` (deduplicate by ID, drop late events, assign tumbling windows, exact micro-units) and compares it with the query API on both backends; checks `revision = count + 1` and the accounting counts | **yes**: Python standard library, no shared code. Its own tests (`oracle_test.py`) run in `scripts/check.sh` |
| `scripts/bench/failcheck.py` | the run's measurements against the criteria fixed in [failure-plan.md](failure-plan.md); writes `checks.json` | yes |

After the failure runs, every `checks.json` was recomputed with the checker as committed and was identical to
the file the run wrote. F's was regenerated once more after a reviewed checker change, with the same result
([failure results](failure-results.md#environment)).

## Pre-registration

- The plans were committed before any of their runs: [plan.md](plan.md) for Studies A and B,
  [failure-plan.md](failure-plan.md) for C to J. They fix the matrix, the workload and the pass criteria.
- **Every planned run is reported**, including the one that failed (E). No run was repeated to obtain a pass.
  An invalid run is reported as invalid, and one replacement is allowed and reported too.
- Runs added after the analysis are labelled **not pre-registered** and never change a planned result. E with
  `allowed_lateness` 30 s, F after the producer fix, and the A-opt points are such runs.
- Mistakes in a plan are recorded as errata next to the results, not edited away
  ([failure results, plan errata](failure-results.md#plan-errata)).

## Manifests and committed data

| File | Content |
|------|---------|
| `results/<run-id>/manifest.json` | run ID, status (`completed`, `canceled`, `failed`), start, end, list of files |
| `config.json` | load and workload settings, the gateway limits read from `-gateway-config`, labels; no tokens or local paths |
| `system.json` | OS, architecture, CPUs, `GOMAXPROCS`, build version, revision and a `dirty` flag; no host name, user name or path (tested) |
| `docs/benchmarks/data/<scenario>/` | the committed compact evidence per failure run: timeline, markers, checks, config, manifest, reconciliation |
| `docs/assets/manifest.json` | every committed image with its size; `scripts/render/assets.py check` verifies it |

`results/` is not in Git. Each failure run wrote about 30 MB there (mostly outcome and event files).

## Disk reserve

`streamforge load` refuses to start when free disk is below `-reserve-gib` (default 30 GiB, the project's
storage guard). The harness passes `SF_BENCH_RESERVE_GIB`. Free disk was about 24 GiB during the failure
studies, so they ran with an explicit floor of 20 GiB; the default stayed 30. Every exception is recorded in
[PROJECT_STATUS.md](../../PROJECT_STATUS.md#disk-reserve-exception-agent-decision-open-to-veto).

## What is comparable

| Comparable | Not comparable |
|------------|----------------|
| points of one study: same host, build, harness and settings, one variable changed | any figure against another machine, a multi-broker cluster, or a network between hosts |
| the failure runs G, D1, D2, D3 and E with each other: same workload and event-time settings | window counts between those runs: event time is the scheduled send time, so window boundaries fall differently (884 to 896 windows) |
| microbenchmark rounds run **interleaved** (before and after alternating, 10 rounds) | a non-interleaved microbenchmark run: it gave inconsistent numbers and was discarded ([results](results.md#microbenchmarks-before-and-after)) |
| A-opt against A at the same rates, as CPU seconds per service | A-opt against A as a sustainable rate: one run per point, so no higher rate is claimed |
| lag figures with their probe age | lag from Studies A and B (probe every 5 s) against lag from C to J (probe every 1 s) without the age |
| HTTP study points with each other | the 10 s gRPC smoke run against the HTTP points |

## Stated limitations of every result

- **One host.** The generator, five services, Kafka and PostgreSQL share one laptop (12 logical CPUs, 16 GB,
  Windows 11, Docker Desktop on WSL2). Late starts are reported with every run because of this.
- **One run per point.** Run-to-run variance was not measured. Differences smaller than that variance cannot
  be told apart.
- **Short runs.** 30 s per point in Studies A and B, 40 to 90 s in the failure studies. Nothing here describes
  hours of operation (vacuum, compaction, garbage-collection drift).
- **Single broker, single database.** No replication; nothing about availability during an outage, only
  recovery after it.
- **Resolution.** Recovery times have about 1 s resolution; drain time 1 s; latency quantiles are histogram
  bucket upper bounds within 1.6 % above the true value.
