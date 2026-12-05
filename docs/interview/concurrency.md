# Concurrency

How the services use goroutines, locks and channels, and how they keep memory bounded. The reference document
is [architecture: concurrency](../architecture/concurrency.md); this page turns it into questions and
exercises.

## 1. Goroutines and the scheduler

**Idea.** A goroutine is a cheap, runtime-scheduled function. The Go scheduler multiplexes goroutines (G) onto
OS threads (M) through processors (P); `GOMAXPROCS` sets the number of Ps, so at most that many goroutines run
Go code at the same moment. A goroutine blocked on a channel, a lock, a condition variable or network I/O is
parked and costs no CPU. StreamForge does not tune the scheduler and does not set `GOMAXPROCS` anywhere. Its
design choice is to keep the *number* of goroutines bounded by configuration.

**In the code.**

- Every service starts its goroutines in an `errgroup` in one `Run*` function: `app.RunIngest`,
  `app.RunProcessor`, `app.RunAggregator`, `app.RunSink`, `app.RunQuery` ([`internal/app/`](../../internal/app/)).
- The consumer runtime has **one poll loop** (`consumer.Runtime.Run`) and **`lanes` goroutines per owned
  partition** (`Runtime.lane`, started in `Runtime.OnAssigned`).
- The table of goroutines per service is in
  [architecture: concurrency](../architecture/concurrency.md#goroutines-per-service).

**Question.** A processor owns 4 partitions with `lanes = 4`. How many goroutines does the runtime start for
handling, and what bounds the total across a rebalance?

<details>
<summary>Expected reasoning</summary>

- 16 lane goroutines plus the poll loop. `net/http`, franz-go and pgxpool add their own, bounded by their
  configuration.
- On revoke, `Runtime.release` stops each session (`part.stop` closes `stopC` and broadcasts the condition
  variable). Lanes exit after their current attempt, and the release waits for them within `DrainTimeout`. New
  lanes start only for newly assigned partitions, so the count follows ownership instead of growing with
  traffic.
- `Config.Validate` caps lanes at 64.

</details>

**Exercise.** On a branch, add `pprof.Lookup("goroutine").WriteTo(os.Stdout, 1)` (package `runtime/pprof`)
in the middle of `TestRuntimeLanesHandleEverythingInKeyOrder`, while partitions are assigned, and count the
`Runtime.lane` stacks. Predict the number from the test's partition count and `Lanes` first. On the local stack
(Docker), the processor's `/status` on its admin port shows the partitions it owns.

**Verify.**

```bash
go test -count=1 -run 'TestRuntimeRebalanceUnderLoad|TestRuntimeShutdownDrainTimeout' -v ./internal/consumer/
```

## 2. Channels or a mutex

**Idea.** Use a channel to hand over ownership or to signal. Use a mutex to protect shared state that several
goroutines read and write. A buffered channel used with a non-blocking `select` is a counting semaphore that
refuses instead of queueing. A `sync.Cond` lets goroutines sleep until a guarded condition changes.

**In the code.**

| Mechanism | Where | Why this one |
|-----------|-------|--------------|
| Buffered channel as a semaphore, non-blocking `select` | `ingress.Service.Submit` (`s.sem`), `query.Service.wrap` | refuse at once with 429 when full; never queue |
| `sync.Mutex` + `sync.Cond` | `part.mu`, `part.cond` in [`internal/consumer/runtime.go`](../../internal/consumer/runtime.go) | lane queues are slices that the poll loop appends to and lanes take from; lanes sleep until there is work or a stop |
| Closed channel as a broadcast | `part.stopC`, closed once in `part.stop` | every waiter sees it, including a lane sleeping in a backoff `select` |
| `sync.Mutex` only | `Runtime.mu` (session map), `Runtime.commitMu` (commits are computed and sent one at a time) | short critical sections over maps |
| Atomics | `Stats` counters, `part.paused` | single counters read by metrics without locks |

**Question.** Why are the lane queues slices under a mutex instead of buffered channels?

<details>
<summary>Expected reasoning</summary>

- A channel has a fixed capacity, and a full channel blocks the sender. The sender here is the poll loop. If it
  blocked, it would stop polling, and with `BlockRebalanceOnPoll` it would also stop serving rebalance
  callbacks, so the member would eventually be evicted.
- Flow control works on the *tracker's* pending count (`part.pendingCount`), which includes records being
  handled, not only queued ones. The poll loop pauses the partition at the broker instead of blocking.
- A lane also needs to take a *batch* of up to `max_batch` records at once and to drop its whole queue when
  fenced (`p.lanes = make(...)`). Both are simple with a slice under a lock.

</details>

**Exercise.** Sketch the semaphore in `Submit` with a `sync.Mutex` and an `int` counter. Then list what you
had to write that the channel gave you for free (the release in `defer`, the capacity in `cap(s.sem)` for the
`ingest_in_flight_capacity` gauge).

**Verify.**

```bash
go test -count=1 -run 'TestInFlightBoundRejects|TestRateLimitAndOverload' -v ./internal/ingress/
go test -count=1 -run TestConcurrencyLimit -v ./internal/query/
```

## 3. Cancellation and shutdown

**Idea.** A goroutine you start must have a way to stop. Cancellation in Go is cooperative: the goroutine
must check a context or a channel. Shutdown order matters, because each stage must stop accepting work before
its dependencies close.

**In the code.**

- `app.RunIngest` documents its order: readiness false → drain flag (`Service.StartDrain`, new requests get
  `shutting_down`) → HTTP `Shutdown` and gRPC `GracefulStop` within `shutdown_timeout` → producer flush and
  close → admin listener last ([`internal/app/ingest.go`](../../internal/app/ingest.go)).
- `consumer.Runtime.Run`: when its context ends, it stops polling, then `release(sctx, rt.detachAll(), true)`
  drains and commits every partition, then closes the consumer, all under one deadline of
  `DrainTimeout + CommitTimeout + 5s`.
- `Runtime.lane` exits on `p.stopping`, `p.fenced`, `p.stopC` or `p.ctx.Done()`. "Draining means finishing the
  current attempt, not retrying."

**Question.** A handler is stuck in a retry loop because the database is down. The pod gets SIGTERM. What
happens to the partition's offsets, and how long does shutdown take at most?

<details>
<summary>Expected reasoning</summary>

- The lane is in a backoff `select`. Stopping the session closes `stopC`, the lane returns without retrying,
  and the failing batch is not marked complete.
- The final commit sends only the tracker's contiguous prefix, which ends before the failing batch. The next
  owner starts there and redoes that batch. Nothing is skipped.
- The bound is `DrainTimeout + CommitTimeout` (+5 s) inside `Run`. `Config.Validate` requires
  `DrainTimeout + CommitTimeout` below the group's rebalance timeout, and the Helm chart's
  `terminationGracePeriodSeconds` (30) is longer than every service's shutdown timeout.

</details>

**Exercise.** Read `TestRuntimeShutdownDrainTimeout`. Change its handler so it returns after the drain
timeout instead of before, predict the committed offset, and run it.

**Verify.**

```bash
go test -count=1 -run 'TestRuntimeShutdownDrainTimeout|TestConfigValidateAgainstRebalanceTimeout' -v ./internal/consumer/
go test -count=1 -run 'TestDrainRejectsNewWork' -v ./internal/ingress/
go test -count=1 -run 'TestShutdownUnderStalledSinkLeaksNothing' -v ./internal/e2e/
```

## 4. The race detector

**Idea.** A data race is two goroutines accessing the same memory without synchronization, at least one of
them writing. The result is undefined, not just "a stale value". `go test -race` instruments memory accesses
and reports races that *happen* during the run. It cannot prove their absence, so tests must exercise the
concurrent paths. It needs cgo; this machine has no C compiler, so the project runs it in a container.

**In the code.**

- [`scripts/test/race.sh`](../../scripts/test/race.sh) runs `go test -race` in the pinned
  `golang:1.27.4-bookworm` image. `SF_RACE_COUNT` sets `-count`, `SF_RACE_TAGS` sets build tags.
- The race-detector section of [architecture: concurrency](../architecture/concurrency.md#race-detector)
  records which runs passed.

**Question.** A test passes 100 times without `-race`. Why can it still have a data race, and why can `-race`
still miss it?

<details>
<summary>Expected reasoning</summary>

- Without `-race`, a racy read usually returns *a* value and the test's assertions may not look at it. On
  amd64 an aligned word write is not torn, so nothing visibly breaks. That is an accident of the platform,
  not a guarantee of the language.
- `-race` reports only races on accesses that actually happen in that run. If the two goroutines never touch
  the memory in an unsynchronized way during the test, nothing is reported. Hence `-count=N` and tests that
  deliberately overlap the operations (a status reader running while a lane writes).

</details>

**Exercise.** [Exercise 2: find a data race](exercises/02-race.md). Its fixture passes without `-race` and
fails with it.

**Verify.**

```bash
SF_RACE_TAGS=exercise scripts/test/race.sh ./docs/interview/exercises/racehunt/   # fails until fixed (Docker)
scripts/test/race.sh ./internal/consumer/                                         # passes (Docker)
```

## 5. Deadlocks

**Idea.** A deadlock needs a cycle of waits: two locks taken in different orders, a goroutine waiting on a
channel nobody will send to, or a callback that needs a lock its caller holds. The usual cures are a fixed
lock order, never calling out (to a handler, the broker, the database) while holding a lock, and bounding
every wait with a deadline.

**In the code.**

- `Runtime.lane` takes `p.mu`, cuts a batch, and **unlocks before calling `Handler.Handle`**. It locks again
  only to mark offsets complete. A slow handler therefore never blocks dispatch.
- Rebalance callbacks run on franz-go's group goroutine, but only while the poll loop is inside `Poll` or
  `Close`, never between a poll's return and the next call, because the Kafka adapter sets
  `kgo.BlockRebalanceOnPoll()` (see the `kafka.NewConsumer` comment in
  [`internal/broker/kafka/kafka.go`](../../internal/broker/kafka/kafka.go)). The callback `OnRevoked` waits for
  lanes to drain while the poll loop waits inside `Poll`. That is safe because lanes do not need the poll loop
  to finish their current attempt.
- In PostgreSQL, `Store.applyTx` sets `lock_timeout` (2 s) and `statement_timeout` per transaction, so a lock
  wait becomes an error that the runtime retries instead of a hang. PostgreSQL's own deadlock detector aborts
  one side of a true cycle, and `postgres.classify` treats that as transient.
- The aggregator locks its ownership row `FOR UPDATE` and the stage row `FOR SHARE`, always in that order.

**Question.** `OnRevoked` blocks until the partition's lanes finish. What would deadlock if a lane needed the
poll loop to make progress, and how does the code avoid it?

<details>
<summary>Expected reasoning</summary>

- The poll loop is blocked inside `Poll` while `OnRevoked` runs, and `OnRevoked` waits for the lane. If the
  lane in turn waited for
  something only the poll loop does (dispatching more records, or a commit that only the loop issues), neither
  could proceed.
- Lanes need nothing from the loop: they handle the batch they already hold, mark the tracker under `p.mu` (the
  loop does not hold `p.mu` while waiting), and exit on `stopC`. The wait is also bounded by `DrainTimeout`;
  after that the session is abandoned without committing beyond the prefix.

</details>

**Exercise.** List every lock in [`internal/consumer/runtime.go`](../../internal/consumer/runtime.go)
(`Runtime.mu`, `part.mu`, `Runtime.commitMu`, `Runtime.fatalMu`). For each function that takes two of them,
write the order. Check that no function takes them in the opposite order.

**Verify.**

```bash
go test -count=1 -run 'TestRuntimeSessionsAcrossRevokeReassign|TestCooperativeRebalanceRevokesBeforeReassign' -v ./internal/consumer/ ./internal/broker/memory/
```

## 6. Backpressure

**Idea.** When a consumer is slower than its producer, work piles up somewhere. Backpressure decides *where*:
in a bounded place that is visible and durable, not in process memory. StreamForge sheds at the edge (429) and
otherwise leaves the backlog in Kafka, where it is consumer lag.

**In the code.**

- `consumer.Runtime.flowControl` pauses a partition at `HighWatermark` pending records and resumes it at
  `LowWatermark`. Memory per partition is at most `HighWatermark + MaxPoll` records.
- The full chain is in [reliability: the backpressure chain](../architecture/reliability.md#the-backpressure-chain).
- Stalls with a bound: `state.ErrOutboxFull` (`max_pending_outbox`) and `state.ErrStateLimit`
  (`max_open_windows`) make the aggregator retry in place, so its partition fills and pauses.

**Question.** Why does the poll loop keep calling `Poll` while every partition is paused?

<details>
<summary>Expected reasoning</summary>

Polling is also how the member stays in its group: franz-go's group management and rebalance callbacks run
while the caller is inside `Poll`. A loop that stopped polling would block rebalances and could be evicted
after the rebalance timeout. A paused partition returns no records, so polling costs almost nothing.

</details>

**Exercise.** [Exercise 4: investigate a slow sink](exercises/04-slow-sink.md) measures this bound with the
real runtime.

**Verify.**

```bash
go test -count=1 -run TestRuntimeBackpressurePausesAndResumes -v ./internal/consumer/
go test -count=1 -run TestOverloadIsBoundedAndRecovers -v ./internal/e2e/
```

Measured: in failure study C, queued records stayed under the bound in every sample (aggregator max 18,064
against 24,000) and resident memory stayed under 512 MiB
([failure results C](../benchmarks/failure-results.md#c-backpressure)).

## 7. Worker pools with key affinity

**Idea.** A worker pool runs N goroutines over a shared queue. That loses per-key order. Hashing each item's
key to a fixed worker keeps per-key order and still gives parallelism across keys. The cost is skew: one hot
key loads one worker.

**In the code.**

- `consumer.laneOf` hashes the record key with FNV-1a modulo `lanes`. Each lane is sequential.
- The processor uses 4 lanes in `configs/local/processor.json`. The aggregator *must* use 1: its service
  configuration refuses anything else ("aggregator consumer.lanes must be 1" in
  [`internal/config/services.go`](../../internal/config/services.go)), because its transaction records "next
  offset" progress for the whole partition.
- `consumer.tracker` lets lanes finish out of order and still commit only a contiguous prefix of offsets.

**Question.** With 4 lanes, lane 2 is stuck on a failing record and lanes 0, 1 and 3 keep going. What does the
committed offset do, and what bounds the memory?

<details>
<summary>Expected reasoning</summary>

- The committed offset stops just before the stuck record. Later offsets complete in the tracker but cannot be
  committed past the gap.
- Pending records grow until the partition reaches `HighWatermark`, and then it pauses. After a crash, all
  completed records past the gap are redelivered, so the handler must be idempotent. The processor is: it
  publishes deterministic `NormalizedID`s, and the inbox deduplicates them later.

</details>

**Exercise.** [Exercise 1: fix an offset-gap bug](exercises/01-offset-gap.md) and
[exercise 3: tune batch size](exercises/03-batch-size.md).

**Verify.**

```bash
go test -count=1 -run 'TestTrackerContiguousPrefix|TestTrackerRandomOrder|TestRuntimeRetriesAndNeverCommitsPastFailure' -v ./internal/consumer/
```
