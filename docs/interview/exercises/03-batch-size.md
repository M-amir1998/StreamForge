# Exercise 3: tune batch size

**Goal.** Explain, with a model you run and a measurement from the repo, why the aggregator's records per
transaction decide its throughput, and pick a setting with a reason.

**Fixture.** [`batchtune/batchtune_test.go`](batchtune/batchtune_test.go) runs the real consumer runtime
(`internal/consumer`) on the in-memory broker. Its handler sleeps for a fixed cost per call plus a small cost
per record, which is the shape of a database transaction. It measures how long 2,000 records take for
`max_batch` = 1, 8, 64 and 512.

## Background

- `consumer.max_batch` bounds the records per `Handler.Handle` call (`Config.MaxBatch` in
  [`internal/consumer/runtime.go`](../../../internal/consumer/runtime.go)). For the aggregator one call is one
  PostgreSQL transaction (`Aggregator.Handle` → `Store.Apply`).
- A batch can only contain what is already queued for the lane, so `max_poll`, the arrival rate and the
  watermarks also shape the real batch size.
- The committed default for the aggregator is `max_batch` 500 ([`configs/local/aggregator.json`](../../../configs/local/aggregator.json)).

## Steps

1. Predict the throughput ratio between `max_batch=1` and `max_batch=512` for the constants in the file
   (`callCost` 1 ms, `perRecord` 10 µs).
2. Run it:

   ```bash
   source scripts/env.sh
   go test -tags exercise -count=1 -v ./docs/interview/exercises/batchtune/
   ```

   One run on the development machine printed:

   ```text
   max_batch=1    calls=2000  largest batch=1    elapsed=3.362s   throughput=595 records/s
   max_batch=8    calls=250   largest batch=8    elapsed=478ms    throughput=4188 records/s
   max_batch=64   calls=32    largest batch=64   elapsed=84ms     throughput=23840 records/s
   max_batch=512  calls=4     largest batch=512  elapsed=42ms     throughput=47980 records/s
   ```

   Your numbers will differ (timer resolution, machine load). The shape should not.
3. Set `perRecord` to 1 ms and `callCost` to 0. Predict, then run. What changed, and why?
4. Read Study B2 in [benchmark results](../../benchmarks/results.md#b2-aggregator-records-per-transaction-2000-eventss).
   At 2,000 events/s, `agg_max_batch=16` fell behind (38,294 records of lag at load end, 31.5 s to drain),
   64 fell behind less (19,014, 6.1 s), and 256 and 500 kept up. Explain this with your model.
5. Argue for a value. What do you lose with a very large batch?

## Verify

```bash
go test -tags exercise -count=1 -run TestBatchSizeThroughput -v ./docs/interview/exercises/batchtune/
go test -run '^$' -bench BenchmarkHandle500 -benchmem ./internal/aggregator/   # the real handler, in-memory store
```

<details>
<summary>Hint</summary>

Throughput ≈ batch / (callCost + batch × perRecord). When `callCost` dominates, throughput grows almost
linearly with the batch. When `perRecord` dominates, batching buys nothing.

</details>

<details>
<summary>Discussion</summary>

- **The model.** With a 1 ms fixed cost, batch 1 is bounded near 1,000 records/s before any overhead; batch
  512 amortizes the fixed cost over 512 records. With `callCost` 0, all sizes converge: there is nothing to
  amortize.
- **The measurement.** B2's container CPU readings could not tell the points apart (PostgreSQL was at its
  1-CPU cap at all four). Lag and drain time could. The results page concludes that the aggregator's cost is
  per transaction. The model reproduces that shape; it does not reproduce PostgreSQL's numbers.
- **Costs of a large batch:**
  - a failed batch is retried whole (`Aggregator.Handle` handles all or nothing), so one bad record costs
    more work before `Aggregator.isolate` finds it;
  - a longer transaction holds the partition's ownership row lock longer and must fit inside `tx_timeout`
    (5 s), which in turn must fit inside the drain timeout;
  - more records are redone after a crash, since offsets are committed per batch.
- **Choice.** Keep 256–500 on this hardware (both kept up in B2). The measured evidence stops there: B2 had
  one run per point, and the pass/fail lines between 64 and 256 were not explored.

</details>

## Follow-up questions

- Where else does the project batch for the same reason? (Ingest requests: Study B1, where batch 1 cost the
  gateway about 10× the CPU per event of batch 200. Outbox relay `Config.Batch`. Projection inserts in
  `pgproj.Store.Insert`.)
- Why would more `consumer.lanes` not help the aggregator? (It runs one lane per partition in
  `configs/local/aggregator.json`. Every `Apply` locks the partition's ownership row `FOR UPDATE`, so
  concurrent lanes of one partition would queue on that lock, and the watermark is judged in offset order.)
