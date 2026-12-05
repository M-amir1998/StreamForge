# Benchmarks and workload runs

StreamForge measures itself in two separate ways:

- **Microbenchmarks** (`go test -bench`): one function in process, no broker and no database.
- **System runs** (`streamforge load`): the real gateway, Kafka and PostgreSQL, with the services running as
  separate processes.

The two kinds of number are never mixed in one table. Every number in these documents comes from a run whose
directory or command is cited. Nothing here is a capacity claim for other hardware.

Results: [results.md](results.md) (Studies A and B, profiling, one optimisation). Plan fixed before the runs:
[plan.md](plan.md). Failure studies C–J: [failure-results.md](failure-results.md), plan
[failure-plan.md](failure-plan.md).

## `streamforge load`

```bash
streamforge load -tokens-file tmp/load-tokens.json -rate 500 -duration 60s -warmup 10s -batch 50 \
  -gateway-config configs/local/ingest.json -label study=A
```

### What it does

**Open loop** (`-mode open`, the default):

- Requests are scheduled at absolute times from the arrival rate. The rate can be steady, a ramp from
  `-rate` to `-peak-rate`, or bursts of `-peak-rate` lasting `-burst-for` every `-burst-every`.
- Requests are sent whether or not earlier ones have returned.
- At most `-in-flight` requests run at once. A request that falls due while every slot is busy is **shed**:
  counted, never queued. The generator therefore cannot build an unbounded backlog, and it never slows down
  silently.

**Closed loop** (`-mode closed`):

- `-in-flight` workers each send their next request as soon as the previous one returns.
- The offered rate is whatever the system sustains.
- It is useful for finding a ceiling, not for measuring latency at a given rate.

**Coordinated omission.** Latency is measured per request from its **scheduled** time. If the gateway stalls,
or the generator falls behind, requests that should have started during the stall still count their waiting
time. Two related numbers are reported separately:

- *service time*, measured from the actual send;
- *start lag*, the difference between the scheduled time and the send.

A request that starts more than `-late-slack` after its schedule is a *late start*. Many late starts mean the
generator, not the system, limited the run.

**Events per request.**

- Each request carries `-batch` events of one tenant. The tenant's token comes from `-tokens-file`, a JSON
  object of tenant to token, or from `SF_TOKEN` / `SF_TOKEN_FILE`. A token is never passed as a flag.
- The client makes exactly one attempt per request. Retries would hide attempts; ingress duplicates are the
  workload's job (`-duplicate-rate`).

**Run isolation.**

- Every event ID starts with the run ID (`<run-id>.e-00000001`), so separate runs against one pipeline never
  collide in the inbox.
- Event time is the scheduled send time, shifted back by up to `-disorder`. A fast run therefore does not push
  event time ahead of wall time.

**Bounds:**

- 1,000,000 events per run (the accounting tool's bound);
- 1 hour;
- 1024 in-flight requests;
- 500 events per request.

The run refuses to start when free disk is below `-reserve-gib` (30 GiB by default).

### Outcome classes

Every attempted event gets exactly one class. The tests check `scheduled = attempted + shed` and
`attempted = sum of classes`.

| Class | Meaning |
|-------|---------|
| accepted | durably published to `sf.raw.v1` (HTTP 202 result `accepted`) |
| rejected | permanent refusal: invalid input, authentication, size |
| throttled | rate limited or overloaded (`rate_limited`, `overloaded`, HTTP 429, gRPC `ResourceExhausted`) |
| unavailable | `broker_unavailable`, `shutting_down` (HTTP 503) |
| unknown | the outcome is not known: timeout, network error, `outcome_unknown`, gRPC `Unavailable` |

Acknowledgements are not goodput. Goodput means unique events processed correctly, and it is taken from
`streamforge accounting -outcomes <run>/outcomes.jsonl` after the pipeline drains, never from the client's
acknowledgements.

### Run directory

The run writes `results/<run-id>/`. `results/` is ignored by Git; only small summaries are committed.

| File | Content |
|------|---------|
| `manifest.json` | run ID, status (`completed`, `canceled`, `failed`), start and end, list of files |
| `config.json` | load and workload settings, the ingest limits read from `-gateway-config`, labels. Tokens and local paths are never recorded |
| `system.json` | OS, architecture, CPUs, `GOMAXPROCS`, build version. No host name, user name or path (tested) |
| `metrics.json` | counts for the whole run and for the measured window, rates, latency summaries, per-second timeline |
| `metrics.csv` | per-second timeline by scheduled time: scheduled, attempted, shed and each class |
| `latency.json` | non-empty histogram buckets for latency, service time and start lag |
| `outcomes.jsonl` | one line per attempted event `{event_id, outcome, code}`, the accounting input |
| `events.jsonl` | with `-events`: every attempted event as sent, with tenant, workload kind and outcome (the oracle's input) |

The system harness adds, per run:

| File | Content |
|------|---------|
| `samples.txt` | per service instance, about every 1–2 s: up, readiness, consumer lag, queued records, resident memory, lag-probe age; container CPU and memory every 5 s |
| `markers.txt` | fault and recovery actions with millisecond UTC times (scenario runs) |
| `scrape-before/`, `scrape-end/`, `scrape-after/` | `/metrics` (and `/status` of consumers) before the load, at load end and after the drain |
| `reconciliation.json` | `streamforge accounting`: the fate of every accepted event ID |
| `setup/` | effective configs, non-secret overrides, each instance's start-up line, container limits |
| `oracle.json`, `checks.json`, `timeline.csv` | scenario runs: the oracle's comparison, the plan's criteria, a 1 s timeline |

## Failure scenarios

```bash
SF_BENCH_RESERVE_GIB=20 scripts/bench/scenario.sh G      # or D1, D2, D3, E, C, F, J
python scripts/bench/failcheck.py G results/<run-id>     # re-evaluate a run
```

- `scenario.sh` brings up a fresh stack, runs the load in the background and applies the scenario's faults
  at fixed offsets from load start: hard kills (`taskkill /F`) and restarts of service instances by pid file,
  a second instance in the same group, `docker compose stop|start` of Kafka or PostgreSQL, or a failpoint
  (`SF_FAILPOINT=after_handle:N`, see `internal/failpoint`).
- `scripts/bench/oracle.py` recomputes every window from `events.jsonl` with no code shared with the Go
  implementation and compares it with the state store and the projection through the query API.
- `scripts/bench/failcheck.py` evaluates the criteria fixed in [failure-plan.md](failure-plan.md).

### Precision

- The latency histogram has a fixed size (1,792 buckets). It is exact below 128 µs; above that a bucket
  spans at most 1/64 of its lower bound.
- Reported quantiles are bucket upper bounds, within 1.6% above the true value. A test checks this against a
  sorted oracle.
- Values above 1 hour are counted as overflow.

### Limitations

- The generator, the services, Kafka and PostgreSQL share one machine in local runs. A saturated CPU slows all
  of them together, so the late-start count is reported with every result.
- The schemas allow only small events. Valid filler (`-pad-bytes`, at most 400) goes into the correlation ID,
  event ID, source ID and `http.request` route, which brings an event to about 0.6 KB of JSON at most.
  4 KB events cannot be valid under the current schemas.
- Rates are per scheduled second. A run shorter than a few seconds says little about steady state.
