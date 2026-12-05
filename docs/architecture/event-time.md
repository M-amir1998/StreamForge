# Event time, watermarks and lateness

This page gives the formulas behind StreamForge's event-time windows and the policy for late data. The
reference implementation is `internal/window/window.go` (pure functions, no clock, no I/O). The batch
planner `state.MakePlan` (`internal/state/state.go`) and the PostgreSQL store apply it. The full
operational description, including end of input and upgrades, is in
[state](state.md#event-time-watermarks-and-late-data).

## Window boundaries

Times are UTC instants in microseconds since the Unix epoch. `floor` is floor division, which also rounds
correctly for negative values. The contracts reject event times before 2000-01-01
([data contracts](data-contracts.md#envelope)), so negative values never reach the store.

A window is the half-open interval `[start, start + size)`.

**Tumbling** (`slide = size`):

```text
start(t) = floor(t / size) * size
window(t) = [start(t), start(t) + size)
```

**Sliding or hopping** (`slide < size`, `size = m * slide`, `1 <= m <= 60`):

```text
last(t)   = floor(t / slide) * slide                  # latest start <= t
starts(t) = { last(t) - k * slide : k = 0 .. m-1 }    # every start with start <= t < start + size
```

Every instant belongs to exactly `m = size / slide` windows. `Spec.Starts` builds this set, and the window
tests compare it with a brute-force scan for 8,000 random instants (`PROJECT_STATUS.md`, milestone 9).

Constraints checked by `Spec.Validate`: `size` and `slide` are whole seconds, `1 s <= size <= 7 d`,
`size` is a multiple of `slide`, and `size / slide <= 60` (`window.MaxOverlap`).

## Watermark

A **stream** is one (stage, input partition, tenant). Its state is the maximum event time of the events
applied so far (`sf_watermark.max_event_time`):

```text
M(s)  = max { event_time(e) : e applied to stream s }     # undefined before the first applied event
W(s)  = M(s) - out_of_order                                # the watermark
```

- `W` never decreases, because `M` never decreases (`Mark.Advance` keeps the larger value; the store writes
  `GREATEST`).
- Only **applied** events move `M`. A late event does not. An event later than
  `now + max_future_skew` is dead-lettered (`future_event_time`) before it reaches the store, so one bad
  clock cannot finalize every window of a tenant.
- Before the first applied event a stream has no watermark, and nothing of it is final.

**Why per partition and tenant.** Partitions are consumed independently, so no member waits for another
partition, and there is no group-wide minimum. Per tenant, one tenant's clock or backfill cannot make
another tenant's events late. The contract case "watermarks are per tenant" puts one tenant five minutes
ahead of another; the second tenant's events stay on time ([state](state.md#event-time-watermarks-and-late-data)).

**Within a batch.** Records are judged one at a time in offset order, against the watermark as advanced by
the earlier records of the same batch. Results therefore do not depend on batch size. The contract case
"results independent of batch boundaries" checks batch sizes 1, 7, 100 and the whole stream. A mutation
that judges every record against the watermark at the start of the batch fails it.

## Window status and finality

For a window `w = [start, end)` of stream `s`, with `L = allowed_lateness`:

| Status | Condition | Meaning |
|--------|-----------|---------|
| open | `W(s) < end` | on-time events still expected |
| closed | `end <= W(s) < end + L` | on-time result complete; late events still update it |
| final | `W(s) >= end + L`, or end of input declared | never changes again |

In terms of the maximum event time, a window becomes final once `M(s) >= end + out_of_order + L`. The store
finalizes in the same transaction as the batch that moves the watermark (step 8 in
[state](state.md#one-batch-is-one-transaction)). "Closed" is computed, not stored. The aggregate record
status is `provisional` (open or closed) or `final`.

## Late policy

`Spec.Decide(t, M)` judges one event at time `t`:

```text
apply   = { start in starts(t) : window(start) is not final }
dropped = |starts(t)| - |apply|
late    = (apply is empty)
```

| Case | Effect |
|------|--------|
| no window final | applied to every window containing it |
| some windows final (sliding windows only) | applied to the others; the skipped ones are counted (`late_window_drops`) |
| all windows final | **late**: not applied, not written to the inbox, dead-lettered with reason `late_event`, its event time and the watermark it was judged against |

A replay judges a late event late again, because the watermark never decreases. Late dead letters are
therefore at least once, and a too-small bound must be fixed with a new stage, not with a replay
([replay](replay.md#replay)).

## Revisions

The revision of a window is derived from its content, not from how many transactions touched it:

```text
revision(w) = count(w)        while w is provisional
revision(w) = count(w) + 1    once w is final
```

PostgreSQL enforces this with the CHECK constraint `sf_window_state_revision`
(`internal/state/postgres/migrations/0003_outbox.sql`), and the projection with a CHECK on
`sf_analytics.aggregate_revisions` (`internal/analytics/pgproj/migrations/0001_projection.sql`).

Consequences:

- Revisions grow by the number of contributions a batch folds in, not by one per batch. Two runs of the
  same input with different batch sizes produce the same revision numbers for the same contents
  (contract case `OutboxRevisionsIndependentOfBatchBoundaries`).
- A final revision is larger than every provisional one, so "highest revision wins" also means "final wins".
- Failure studies G, D1, D2 and D3 found every window returned by the query API final with
  `revision = count + 1` after end of input ([failure results](../benchmarks/failure-results.md#event-time-workload-and-oracle-g-d-e)).

### A late revision, step by step

Defaults of the shipped config: 1 minute tumbling windows, `out_of_order` 10 s, `allowed_lateness` 1 min.
Window `w = [10:00:00, 10:01:00)` of one stream. It is closed once `M >= 10:01:10` and final once
`M >= 10:02:10`. Times below are event times, and every event belongs to the same stream (input partition
and tenant).

```mermaid
sequenceDiagram
  autonumber
  participant N as sf.normalized.v1
  participant A as Aggregator
  participant DB as PostgreSQL
  participant D as sf.dlq.v1
  participant K as sf.aggregate.v1
  N->>A: batch 1: three events in w (10:00:05 to 10:00:40)
  A->>DB: apply, count 3, M = 10:00:40
  DB-->>A: commit, outbox row for w, revision 3, provisional
  N->>A: batch 2: events of the next window up to 10:01:20
  A->>DB: apply, M = 10:01:20, W = 10:01:10
  Note over DB: w is closed (W at or past 10:01:00) but not final, no row for w
  N->>A: batch 3: a late event at 10:00:50
  A->>DB: W = 10:01:10 is before 10:01:00 + L = 10:02:00, so apply it
  DB-->>A: count 4, outbox row for w, revision 4, provisional
  N->>A: batch 4: an event at 10:02:15
  A->>DB: apply, M = 10:02:15, W = 10:02:05, past 10:02:00
  DB-->>A: w finalized, outbox row for w, revision 5 = count 4 + 1, final
  N->>A: batch 5: an event at 10:00:30
  A->>DB: every window of the event is final
  DB-->>A: late, not applied, not in the inbox, M unchanged
  A->>D: dead letter late_event with event time and watermark
  Note over K: the relay publishes revisions 3, 4 and 5 of w in any order
  Note over K: consumers keep revision 5
```

The relay publishes the three snapshots at least once and possibly out of order. The sink stores each once,
and queries return revision 5 ([analytics](analytics.md#query-semantics)).

## Configuration

Registered per stage in `sf_stage` and immutable: a different definition needs a new `state_stage` and a new
consumer group ([state](state.md#event-time-watermarks-and-late-data)).

| Setting | Default (`configs/local/aggregator.json`) | Role |
|---------|-------------------------------------------|------|
| `window_size` | 1m | window length |
| `window_slide` | 1m | distance between starts (equal to size: tumbling) |
| `out_of_order` | 10s | subtracted from `M` to give the watermark |
| `allowed_lateness` | 1m | how long after `W` passes the end a window still takes updates |
| `max_open_windows` | 10,000 | bound on non-final window rows per stream (`ErrStateLimit` beyond it) |
| `max_future_skew` | 5m | events later than now + skew are dead-lettered |

**Idle streams.** A stream's watermark moves only with its own events. There is no wall-clock idle timeout,
because that would make results depend on processing speed. A finite input is closed explicitly with
`streamforge state end-of-input -yes`, which finalizes every window of the stage.

## Study E: an upstream stall is disorder

The aggregator's streams mix events from every raw partition, because the processor re-keys records by
aggregation key ([partitioning](partitioning.md#repartitioning-for-aggregation)). The watermark of a stream
follows its fastest input. When one raw partition stops, the others keep moving `M` forward, and the stalled
backlog arrives later than the bound allows.

Failure study E measured this ([failure results](../benchmarks/failure-results.md#e-rebalance)):

- The run used a test bound of `out_of_order` 5 s + `allowed_lateness` 10 s = 15 s.
- A second processor was hard-killed. Its raw partition waited 15.8 s for the 15 s session timeout before
  it was reassigned.
- 132 on-time events of one window arrived after the window was final and were dead-lettered as late. In
  the oracle comparison, 100 of 896 (key, metric, window) entries were short.
- Accounting classified every accepted ID: no event was lost, but E failed its oracle criterion and stays a
  fail.
- One extra run that was not pre-registered used `allowed_lateness` 30 s, a 35 s bound against a stall of
  about 16 s. All 896 windows matched.

The rule that follows, now in [state](state.md#event-time-watermarks-and-late-data):

```text
out_of_order + allowed_lateness > longest upstream stall
longest upstream stall ~ session timeout + restart + catch-up
```

A hard-killed member does not leave the group, so its partitions wait for the session timeout even if a
replacement starts at once. A graceful shutdown leaves the group immediately. The shipped defaults
(10 s + 1 min against a 15 s session timeout) leave about 55 s of margin by this rule. The defaults were not
run in this scenario.

## Evidence

- `internal/window` tests: boundaries, the brute-force comparison, monotonic watermark, finality exactly at
  `end + lateness` and not 1 µs earlier, partially late events.
- State contract suite on the in-memory fake and PostgreSQL ([state](state.md#evidence)).
- Failure study G: 884 windows exact in state and projection, 56,457 processed and 520 late events
  dead-lettered, as the independent oracle predicted ([failure results](../benchmarks/failure-results.md#g-event-time-correctness)).
