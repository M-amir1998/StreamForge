# Exercise 8: explain a late revision

**Goal.** Explain, step by step, why one window is published several times with increasing revisions, why an
event behind the watermark can still change a window, and why a later one cannot.

**Fixture.** [`laterevision/laterevision_test.go`](laterevision/laterevision_test.go) applies five events,
one per transaction, to `state.Memory` with the shipped defaults: 1-minute tumbling windows,
`out_of_order` 10 s, `allowed_lateness` 1 min. After each step it prints the watermark, the 12:00 window's
count, revision and status, and the outbox rows that transaction wrote.

## Background

- **Watermark** of a stream (input partition × tenant) = max applied event time − `out_of_order`. It never
  decreases (`window.Spec.Watermark`, `window.Mark.Advance`).
- **Status** of a window `[start, end)` (`window.Spec.StatusOf`):
  - open: watermark < end;
  - closed: end ≤ watermark < end + lateness (complete on time, still accepts late updates);
  - final: watermark ≥ end + lateness (never changes again).
- **Late event**: every window containing it is final (`window.Spec.Decide`). It is not applied and the
  aggregator dead-letters it as `late_event`.
- **Revision**: count while provisional, count + 1 once final (`state.Window.Revision`). It comes from the
  content, so it does not depend on batch boundaries. Every changed window writes one outbox row in the same
  transaction (`emitOutbox` in `internal/state/postgres/store.go`).

## Steps

1. For each event, predict the watermark, the 12:00 window's revision and status, and which windows get an
   outbox row:

   | Step | Event time |
   |------|------------|
   | e1 | 12:00:05 |
   | e2 | 12:01:20 |
   | e3 | 12:00:30 |
   | e4 | 12:02:15 |
   | e5 | 12:00:45 |

2. Run it:

   ```bash
   source scripts/env.sh
   go test -tags exercise -count=1 -v ./docs/interview/exercises/laterevision/
   ```

3. Explain each difference from your prediction.
4. Change `spec` to `window.Tumbling(time.Minute, 10*time.Second, 0)` (no allowed lateness). Predict which
   steps change, then update the expectations until the test passes again.
5. Read Study E in [failure results](../../benchmarks/failure-results.md#e-rebalance). Explain, with the same
   rules, how 132 on-time events were judged late although none was lost.

## Verify

```bash
go test -tags exercise -count=1 -v ./docs/interview/exercises/laterevision/
go test -count=1 -run 'TestWatermarkFinalityAndStatus|TestDecidePartialLateness' -v ./internal/window/
```

<details>
<summary>Expected output</summary>

```text
e1 at 12:00:05                           watermark=11:59:55 12:00 window: count=1 revision=1 status=open   late=0 outbox: 12:00@rev1
e2 at 12:01:20                           watermark=12:01:10 12:00 window: count=1 revision=1 status=closed late=0 outbox: 12:01@rev1
e3 at 12:00:30 (behind the watermark)    watermark=12:01:10 12:00 window: count=2 revision=2 status=closed late=0 outbox: 12:00@rev2
e4 at 12:02:15                           watermark=12:02:05 12:00 window: count=2 revision=3 status=final  late=0 outbox: 12:00@rev3 12:02@rev1
e5 at 12:00:45                           watermark=12:02:05 12:00 window: count=2 revision=3 status=final  late=1 outbox:
```

</details>

<details>
<summary>Explanation</summary>

- **e2** moves the watermark to 12:01:10, past the 12:00 window's end: it is *closed*. Closing changes no
  content, so no outbox row is written for it; only the 12:01 window, which e2 created, gets one.
- **e3** is 40 s behind the watermark, so it is out of order beyond `out_of_order`. It is still applied: the
  window is closed, not final. Revision 2 is the *late revision*: a new version of a window whose on-time
  result was already published. Consumers keep the highest revision per window (`aggregate.View.Add`, and
  `DISTINCT ON` in the projection's `latestStatement`), so it replaces revision 1.
- **e4** moves the watermark to 12:02:05 ≥ 12:01:00 + 1 min: the 12:00 window becomes *final*, revision
  3 = count + 1, `finalized_by = watermark`. Finalization changes the snapshot, so it is published.
  The 12:01 window is now closed (watermark ≥ 12:02:00) but not final (needs 12:03:00).
- **e5** belongs only to the final 12:00 window: late. Not applied, not in the inbox, no outbox row. The
  aggregator dead-letters it with reason `late_event`, the event time and the watermark it was judged
  against.
- **With lateness 0**, the 12:00 window is final as soon as the watermark passes 12:01:00, at e2: revision 2
  (count 1 + 1) is published then, e3 and e5 are both late, and the window ends with count 1. Checked by
  running the variant:

  ```text
  e2 at 12:01:20   12:00 window: count=1 revision=2 status=final  late=0 outbox: 12:00@rev2 12:01@rev1
  e3 at 12:00:30   12:00 window: count=1 revision=2 status=final  late=1 outbox:
  ```
- **Study E.** One raw partition stalled for the 15 s session timeout after its processor was killed. The
  other partition kept pushing the aggregator's watermark forward. The bound `out_of_order` +
  `allowed_lateness` was 5 s + 10 s = 15 s in that test, shorter than the stall, so a window became final
  before the stalled events arrived. The bound must exceed the longest upstream stall; the shipped defaults
  give 10 s + 1 min.

</details>

## Follow-up questions

- A dashboard reads the projection while revision 2 is the latest. Is that number wrong? (No: it is the
  correct provisional value; the status field says it is not final.)
- Why is the watermark per (partition, tenant) and not global? (See
  [state: event time](../../architecture/state.md#event-time-watermarks-and-late-data): partitions are
  consumed independently, and one tenant's clock cannot make another tenant's events late.)
