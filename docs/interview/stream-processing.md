# Stream processing

Event time, windows, watermarks and late data. The formulas are in
[architecture: event time](../architecture/event-time.md); the reference implementation is
[`internal/window/window.go`](../../internal/window/window.go), a set of pure functions with no clock and no I/O.
The batch planner `state.MakePlan` ([`internal/state/state.go`](../../internal/state/state.go)) applies them,
and both stores run the result.

Shipped defaults (`configs/local/aggregator.json`): tumbling 1-minute windows, `out_of_order` 10 s,
`allowed_lateness` 1 min.

## 1. Event time and processing time

**Idea.** *Event time* is when something happened, stamped by the producer. *Processing time* is when the system
handles it. They differ by network delay, retries, backlogs and replays. Windows over event time give the same
answer however late the data is processed; windows over processing time give a different answer on every replay.

**In the code.**

- The envelope carries `event_time` (producer clock) and `received_at` (gateway clock). The inbox stores
  `event_time` and `ingested_at` next to the stage's `processed_at`.
- The gateway's time policy refuses event times beyond `now + 5 min` or older than 30 days
  (`event.TimePolicy`, configured in `app.RunIngest`; checks in
  [`internal/event/validate.go`](../../internal/event/validate.go)).
- The aggregator dead-letters an event later than `now + max_future_skew` as `future_event_time` before it
  reaches the store (`aggregator.Aggregator.Handle`). One bad clock therefore cannot push a watermark into the
  future and finalize every window of a tenant.

**Question.** Why does the aggregator check the future-time bound again, when the gateway already did?

<details>
<summary>Expected reasoning</summary>

- Records can reach the normalized topic without passing the gateway's check *at the current time*: a DLQ
  replay of an old record, a backlog processed hours later, or a record written by a different producer.
- More importantly, the consequence is worse at the aggregator: a single future event advances the stream's
  watermark (which never goes back) and makes every window of that tenant on that partition final at once. A
  check at the point of harm is cheap insurance.

</details>

**Exercise.** In `TestFutureEventTimeIsDeadLettered`, change the event time to `now + max_future_skew - 1s`.
Predict what happens to the watermark and to an on-time event that follows it.

**Verify.**

```bash
go test -count=1 -run 'TestValidateTimes' -v ./internal/event/
go test -count=1 -run 'TestFutureEventTimeIsDeadLettered' -v ./internal/aggregator/
```

## 2. Windows

**Idea.** A window groups events by event time. *Tumbling* windows are fixed and do not overlap; *sliding*
(hopping) windows have a size and a slide, so each event belongs to `size / slide` windows. Windows here are
half-open, `[start, start + size)`, so an event exactly at a boundary belongs to the later window.

**In the code.**

- `window.Tumbling(size, outOfOrder, lateness)` and `window.Spec` (`Size`, `Slide`, `OutOfOrder`, `Lateness`).
- `Spec.Starts(t)` returns every window start containing `t`; `Spec.Validate` requires whole seconds,
  `size` a multiple of `slide`, and at most 60 overlapping windows (`window.MaxOverlap`).
- A stage's window definition is stored in `sf_stage` and must never change: `state.ErrStageMismatch`.

**Question.** A sliding window with size 1 h and slide 1 min: how many window rows does one event touch, and
what does that do to the cost of a batch?

<details>
<summary>Expected reasoning</summary>

60 windows per event (`Spec.Overlap`). Each changed window is one upserted row and one outbox row, so the write
volume per event is up to 60 times that of a tumbling window. The 60-window cap in `Spec.Validate` bounds it.
Batches amortize the work only if several events in the batch share windows, which they do with a 1-minute
slide.

</details>

**Exercise.** Write a test case for `Spec.Starts` with size 10 s and slide 5 s at `t = 12:00:05.000000`
exactly. Predict the starts (half-open intervals), then compare with `TestExactBoundaries`.

**Verify.**

```bash
go test -count=1 -run 'TestStartsMatchesBruteForce|TestExactBoundaries|TestValidate' -v ./internal/window/
go test -count=1 -run TestChangedWindowDefinitionIsRefused -v ./internal/aggregator/
```

## 3. Watermarks

**Idea.** A watermark is the system's estimate that "no event older than this will arrive any more". It lets a
window be closed without waiting forever. A watermark that is too aggressive turns slow events into late ones;
one that is too cautious delays results.

**In the code.**

- `W = max applied event time − out_of_order` (`Spec.Watermark`). `Mark.Advance` keeps the larger time; the
  store writes it with `GREATEST`. Only applied events move it.
- One watermark per (stage, input partition, tenant): `state.StreamMark` holds `Partition`, `TenantID` and
  `Mark`. Partitions are consumed independently, and one tenant's clock cannot make another tenant's events late.
- `Store.Watermarks` and `streamforge state watermarks` show them.

**Question.** Failure study E judged 132 on-time events late although none was lost. Explain the mechanism and
the configuration rule that follows.

<details>
<summary>Expected reasoning</summary>

- When a processor was hard-killed, its raw partition stalled for about 15.8 s, the session timeout. The other
  raw partition kept flowing. The normalized topic is keyed by aggregation key, so each aggregator stream
  received events from both raw partitions, and its watermark was pushed forward by the healthy one alone.
- The test configuration had `out_of_order + allowed_lateness` = 5 s + 10 s = 15 s, shorter than the stall. One
  window became final before the stalled partition's events for it arrived; those events were then late.
- Rule: `out_of_order + allowed_lateness` must exceed the longest upstream stall (session timeout, restart,
  catch-up). The shipped defaults give 10 s + 1 min. One extra run, not pre-registered, with lateness 30 s
  matched all 896 windows; it supports the explanation without proving it, and study E stays a fail
  ([failure results E](../benchmarks/failure-results.md#e-rebalance)).

</details>

**Exercise.** [Exercise 8: explain a late revision](exercises/08-late-revision.md), step 5.

**Verify.**

```bash
go test -count=1 -run TestWatermarkFinalityAndStatus -v ./internal/window/
go test -count=1 -tags exercise -run TestLateRevision -v ./docs/interview/exercises/laterevision/
```

## 4. Late events, revisions and finality

**Idea.** Once a window's result is published, a late event can either be dropped, or change the window and
cause a *revised* result. StreamForge does both, in order: a window accepts late events for `allowed_lateness`
after its end (publishing new revisions), then becomes final, and later events are dead-lettered.

**In the code.**

| Status | Condition (`Spec.StatusOf`) |
|--------|-----------------------------|
| open | watermark < end |
| closed | end ≤ watermark < end + lateness |
| final | watermark ≥ end + lateness, or end of input declared |

- `Spec.Decide(t, mark)` returns the windows an event may still update; `Decision.Late` is true when there are
  none. The aggregator dead-letters a late event with reason `late_event`, the event time and the watermark.
- The revision is `count` while provisional and `count + 1` once final (`state.Window.Revision`). It comes from
  content, so it does not depend on batch boundaries or redelivery.
- `streamforge state end-of-input` declares a stage's input complete and finalizes every window
  (`Store.EndOfInput`).

**Question.** Why is the revision derived from the window's content instead of a counter incremented on each
update?

<details>
<summary>Expected reasoning</summary>

- A redelivered batch, or the same events cut into different batches, must produce the same revisions.
  Otherwise the outbox would publish revision numbers that differ between a run and its replay, and the sink's
  `output_id` (which includes the revision) would not deduplicate.
- With `revision = count` (or `count + 1` when final), the same set of applied events always yields the same
  revision, and the highest revision is always the most complete result.

</details>

**Exercise.** [Exercise 8](exercises/08-late-revision.md), steps 1–4, including the lateness-0 variant.

**Verify.**

```bash
go test -count=1 -run 'TestDecidePartialLateness' -v ./internal/window/
go test -count=1 -run 'TestLateEventsAreDeadLetteredNotApplied' -v ./internal/aggregator/
```

## 5. Determinism and order independence

**Idea.** A stream processor is easy to trust when the same input gives the same output regardless of how it
was batched, interleaved or replayed. That property can be tested directly against an independent oracle.

**In the code.**

- The pipeline is pure: `pipeline.Pipeline.Process` does no I/O, and its derived IDs depend only on input and
  configuration (`Config.TransformVersion`) ([`internal/pipeline/pipeline.go`](../../internal/pipeline/pipeline.go)).
- Within a batch, records are judged one at a time in offset order against the watermark as advanced by earlier
  records, so results do not depend on batch size. The store contract checks batch sizes 1, 7, 100 and the
  whole stream (`statetest.Run`, [`internal/state/statetest/`](../../internal/state/statetest/)).
- The aggregation scenarios in [`internal/e2e/`](../../internal/e2e/) compare the stored windows with an
  oracle computed separately.

**Question.** What does an oracle that "shares no code with the implementation" protect against that unit tests
of `window.Spec` do not?

<details>
<summary>Expected reasoning</summary>

A shared helper would carry the same bug into both sides, and the comparison would pass. An independent oracle
(failure studies use `scripts/bench/oracle.py`, written in Python) catches errors in the composition: batching,
watermark advance per stream, finalization timing, deduplication and the projection's latest-revision query. In
study G it matched all 884 windows in both the state and the projection
([failure results G](../benchmarks/failure-results.md#g-event-time-correctness)).

</details>

**Exercise.** [Exercise 6: implement a new pure transformation](exercises/06-pure-transformation.md). Then run
the order-independence property test and explain what it varies.

**Verify.**

```bash
go test -count=1 -run 'TestOrderIndependenceProperty|TestDeterministicIdentity' -v ./internal/pipeline/
go test -count=1 -run 'TestAggregationScenariosMemoryStore' -v ./internal/e2e/
```
