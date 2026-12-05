# ADR 0012: Pre-registered, reproducible measurements

## Status

Accepted (milestones 14 and 15).

## Context

Performance and failure numbers are easy to make look better than they are: re-running until a pass,
dropping inconvenient points, measuring latency from the send instead of the schedule, counting client
acknowledgements as processed events, or comparing runs from different setups. A reviewer cannot rerun the
studies on the same laptop, so the method has to be checkable from what is committed.

## Decision

- **Plans before runs.** [plan.md](../benchmarks/plan.md) and [failure-plan.md](../benchmarks/failure-plan.md)
  were committed before their runs, with the matrix, workload and pass criteria. Every planned run is
  reported, including failures. Runs added later are labelled as not pre-registered.
- **Fresh stack per point**, services as separate processes, real Kafka and PostgreSQL.
- **Open-loop load** with latency measured from the scheduled time; shed requests counted, never queued.
- **Goodput from accounting**, not from acknowledgements: `streamforge accounting` classifies every accepted
  event ID after the drain.
- **An independent oracle** (`scripts/bench/oracle.py`, Python standard library, no shared code) recomputes
  every window for the event-time studies.
- **Manifests:** every run writes its configuration, system description and build revision with a dirty
  flag, and no host names, user names, paths or tokens (tested).
- **Committed compact data** for every failure run under `docs/benchmarks/data/`.

## Alternatives considered

- **Closed-loop load only.** Rejected for latency: the offered rate becomes whatever the system sustains,
  which hides queueing. Kept for finding a gateway ceiling.
- **Repeating a run until it passes.** Rejected. E failed its oracle and stays a fail; one extra run with a
  longer lateness bound is reported separately.
- **Non-interleaved microbenchmarks.** Rejected after one such run gave inconsistent numbers (the unchanged control
  benchmark came out 39 % slower);
  before and after builds now run interleaved over 10 rounds.

## Consequences

- Results are honest about their limits: one run per point, one host shared by generator and system, short
  runs ([methodology](../benchmarks/methodology.md#stated-limitations-of-every-result)).
- Study A: the highest sustainable rate on this host by the pre-registered criterion was 2,000 events/s
  ([results](../benchmarks/results.md#study-a-offered-rate)). It is not a capacity claim for other hardware.
- Failure studies: [PROJECT_STATUS](../../PROJECT_STATUS.md) records 7 of 8 runs passing (C, D1, D2, D3, F, G, J
  pass); E failed its oracle with no loss, and its lesson changed the documented lateness rule
  ([failure results](../benchmarks/failure-results.md#summary)).
- `results/` is not in Git; only summaries and compact data are committed.

## References

- `streamforge load`, `streamforge report`, `streamforge accounting`
- `scripts/bench/system.sh`, `study.sh`, `scenario.sh`, `oracle.py`, `failcheck.py`
- [Benchmarks README](../benchmarks/README.md), [methodology](../benchmarks/methodology.md)
- Stack of every system run: Go 1.27.4, `apache/kafka:4.4.0`, `postgres:18.7-alpine`; the oracle and
  checker use only the Python standard library
