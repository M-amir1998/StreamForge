# Exercise 4: investigate a slow sink

**Goal.** Recognize a slow consumer from its signals, explain why memory stays bounded and nothing is lost,
and follow the runbook to a diagnosis.

**Fixture.** [`slowsink/slowsink_test.go`](slowsink/slowsink_test.go) runs the real consumer runtime on the
in-memory broker. A producer offers 2,000 records/s for 1.5 s. The handler costs 20 ms per call of at most 10
records (at most 500 records/s) until the "database" recovers, then it is instant. The test samples
`Runtime.Status()` and the broker's lag every 200 ms.

## Background

- [`docs/runbooks/slow-sink.md`](../../runbooks/slow-sink.md) is the operator procedure; this exercise is the
  model behind it.
- Flow control lives in `Runtime.flowControl` ([`internal/consumer/runtime.go`](../../../internal/consumer/runtime.go)):
  pause a partition at `high_watermark` pending records, resume at `low_watermark`. The poll loop never blocks
  on a full queue.
- The sink commits offsets only after `Sink.Handle` returns, i.e. after the projection insert committed
  ([`internal/sink/sink.go`](../../../internal/sink/sink.go)).

## Steps

1. Predict: during the slow phase, will `pending` grow without bound? Will `lag`? Will `committed` move?
2. Run it:

   ```bash
   source scripts/env.sh
   go test -tags exercise -count=1 -v ./docs/interview/exercises/slowsink/
   ```

   A run on the development machine (abridged):

   ```text
   slow     pending=290  paused=false committed=70    lag=310   oldest=150ms
   slow     pending=330  paused=true  committed=180   lag=600   oldest=307ms
   ...
   slow     pending=210  paused=true  committed=700   lag=2260  oldest=826ms
   drained  pending=0    paused=false committed=2960  lag=0     oldest=
   produced 2960, handled 2960, pauses 4, resumes 5, max pending 350 (bound 500)
   ```

3. Explain each column. Where is the backlog while the partition is paused?
4. Set `highWatermark` to 2000 and run again. What changes, and what does that cost in a real service?
5. Map the fixture to the runbook: which metric or command shows each thing you saw?
   - pending and paused: `/status` on the admin port and `streamforge_consumer_queued_records`;
   - lag: `streamforge_consumer_lag_records` for the sink group;
   - handler latency: `streamforge_consumer_handle_duration_seconds`;
   - is anything wrong, not just late: `streamforge analytics reconcile`.
6. Optional, with Docker: Study C in [failure results](../../benchmarks/failure-results.md#c-backpressure)
   stopped the sink for 20 s under load. Read how lag behaved and how `analytics reconcile -strict` was used.

## Verify

```bash
go test -tags exercise -count=1 -v ./docs/interview/exercises/slowsink/
go test -count=1 -run 'TestRuntimeBackpressurePausesAndResumes|TestShutdownUnderStalledSinkLeaksNothing' -v ./internal/consumer/ ./internal/e2e/
```

<details>
<summary>Explanation</summary>

- **Pending stays bounded.** It hovers between the low and high watermarks: the poll loop pauses fetching at
  400 and resumes at 200. The bound is `high_watermark + max_poll` (500 here) because one poll can overshoot.
  The test asserts it.
- **Lag grows.** Paused records are not fetched, so the backlog stays in the broker (Kafka in production),
  not in the process. Memory is bounded; the backlog is bounded only by topic retention. Lag that outlives
  retention is lost data, so a slow sink is an incident, not a curiosity.
- **Committed moves, slowly.** Every handled batch becomes committable, and the periodic commit advances.
  Nothing is skipped: after recovery `handled == produced`.
- **A higher watermark** buys a larger in-memory buffer and fewer pause/resume cycles. It does not change
  throughput, because the handler is the bottleneck, and it raises the memory per partition.
- **In production** the projection's insert (`pgproj.Store.Insert`) is the slow call. Study C measured sink lag
  of 24,012 at restart, back to zero 36.49 s later, and `reconcile -strict` exit 0.

</details>

## Follow-up questions

- Why must a slow handler not block the poll loop? (Rebalances and heartbeat-driven progress happen inside
  `Poll`; see the flow-control section of [consumer runtime](../../architecture/consumer-runtime.md#flow-control-bounded-memory).)
- A projection query is slow but the sink is fine. Which backend option of the query API avoids the
  projection, and what does it cost? (`backend=state`; load on the aggregator's database.)
