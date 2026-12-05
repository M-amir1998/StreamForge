# Go

The Go features this code relies on, each tied to the place where getting it wrong would break a guarantee.
Run `source scripts/env.sh` once per shell before any `go` command.

Each section has the same parts:

- **Idea:** a short explanation.
- **In the code:** where to read it.
- **Question:** one interview question, with the expected reasoning in a collapsed block.
- **Exercise:** a hands-on change.
- **Verify:** a command that checks it.

## 1. Interfaces and optional interfaces

**Idea.** A Go interface is satisfied implicitly. StreamForge keeps interfaces small and defines them where
they are consumed, so every stage can run against an in-memory implementation in unit tests and the real one in
integration tests. An *optional* interface is checked at run time with a type assertion: the caller uses the
extra capability only if the value has it.

**In the code.**

- `broker.Producer`, `broker.GroupConsumer` and `broker.GroupListener` in
  [`internal/broker/broker.go`](../../internal/broker/broker.go). Kafka implements them in
  [`internal/broker/kafka/kafka.go`](../../internal/broker/kafka/kafka.go) and the test broker in
  [`internal/broker/memory/memory.go`](../../internal/broker/memory/memory.go).
- `state.Store` and `state.Outbox` in [`internal/state/state.go`](../../internal/state/state.go), implemented
  by `state.Memory` and `postgres.Store`. Both run the same contract suite (`statetest.Run`).
- Optional interface 1: `ingress.Service.Submit` checks `s.producer.(broker.BufferReporter)` before using the
  producer-buffer check ([`internal/ingress/service.go`](../../internal/ingress/service.go)).
- Optional interface 2: `consumer.New` does `rt.sessions, _ = h.(Sessions)`. A handler that also implements
  `consumer.Sessions` (the aggregator) gets `StartSession` and `EndSession` around each partition session
  ([`internal/consumer/runtime.go`](../../internal/consumer/runtime.go)).

**Question.** Why does the gateway assert `broker.BufferReporter` instead of adding `Buffered()` to
`broker.Producer`?

<details>
<summary>Expected reasoning</summary>

- Only the Kafka producer has a client-side buffer worth reporting. Adding the method to `Producer` would force
  the memory broker and every test fake to invent a meaningless value.
- The assertion keeps `Producer` minimal, and the check degrades safely: with no reporter, admission skips the
  buffer check and the other bounds still apply (the in-flight semaphore and the rate limiter).
- The cost is that the capability is invisible in the type. A wrapper around the Kafka producer that forgot to
  forward `Buffered` would silently disable the check. This is why `TestProducerBufferBackpressure` exists.

</details>

**Exercise.** In a scratch test in `internal/ingress`, wrap the producer used by
`TestProducerBufferBackpressure` in a struct that embeds only `broker.Producer`. Predict whether the test still
passes, then run it.

**Verify.**

```bash
go test -count=1 -run TestProducerBufferBackpressure -v ./internal/ingress/
go test -count=1 -run 'TestMemoryContract' -v ./internal/state/
```

## 2. Pointer and value receivers

**Idea.** A value receiver works on a copy, so the method cannot change the caller's value. A pointer receiver
shares state, and must be used when the type holds a mutex, atomics or anything mutated in place. StreamForge
uses value receivers for small immutable values, so their methods are pure functions you can test without
setup.

**In the code.**

- `window.Mark.Advance` has a value receiver and *returns* the new mark. The caller must store it. All
  `window.Spec` methods (`Starts`, `Watermark`, `StatusOf`, `Decide`) take `Spec` by value
  ([`internal/window/window.go`](../../internal/window/window.go)).
- `schema.TemperatureV1.Normalize` and `Validate` have value receivers
  ([`internal/schema/payloads.go`](../../internal/schema/payloads.go)).
- `*consumer.Runtime`, `*ingress.Service` and `*outbox.Relay` have pointer receivers. They hold mutexes,
  atomic counters (`Stats`) and maps, and must never be copied.

**Question.** `Mark.Advance` is `func (m Mark) Advance(t time.Time) Mark`. What bug appears if a caller writes
`m.Advance(t)` and ignores the result, and how would you make that bug impossible?

<details>
<summary>Expected reasoning</summary>

- The watermark would never move: the method changed a copy. No window would close or become final, and
  `max_open_windows` would eventually stall the partition.
- Options: a pointer receiver that mutates in place, or keep the value API (it is easy to test and safe to
  share between goroutines) and rely on review and tests. The compiler does not require the result to be
  used, so the window tests are the guard.
- The value form fits a watermark, which must never go backwards. The function returns the max of old and new,
  and the store persists it with `GREATEST`.

</details>

**Exercise.** Write a three-line test that calls `m.Advance(t)` without assigning the result and asserts the
mark changed. Watch it fail, then fix the call. Run `go vet` and staticcheck
(`go tool -modfile=tools/go.mod staticcheck ./internal/window/`) on the failing version first, and note
whether either one reports the discarded result.

**Verify.**

```bash
go test -count=1 -run 'TestWatermarkFinalityAndStatus|TestExactBoundaries' -v ./internal/window/
```

## 3. Slices and maps

**Idea.** A slice is a pointer, a length and a capacity over a shared backing array. `append` writes in place
when capacity allows, so two slices over one array can overwrite each other. The full slice expression
`s[lo:hi:max]` caps the capacity, so an `append` to the result must copy. A map is a reference type, is not safe
for concurrent writes, and has random iteration order.

**In the code.**

- `consumer.Runtime.lane` takes a batch with `batch := p.lanes[i][:n:n]`, then keeps the rest with
  `p.lanes[i] = p.lanes[i][n:]` and releases the lock. `part.enqueue` appends new records to `p.lanes[i]`
  under the lock while the handler runs on `batch`.
- `pipeline.New` copies the caller's routes with `maps.Clone` and its slices with `append`, so later changes
  to the caller's `Config` cannot change a running pipeline
  ([`internal/pipeline/pipeline.go`](../../internal/pipeline/pipeline.go)).
- `Runtime.parts` (a map) is only touched under `rt.mu`. `Runtime.liveParts` copies the values out so callers
  can iterate without holding the lock.

**Question.** What does the third index in `p.lanes[i][:n:n]` protect against, given that `enqueue` keeps
appending to the same lane while the handler runs?

<details>
<summary>Expected reasoning</summary>

- Without it, `batch` has the capacity of the whole backing array. If a handler (or later code) ever appended
  to `batch`, the append would write into elements that `p.lanes[i][n:]` also covers. Those are records queued
  after the batch, written by `enqueue` under the lock while the lane goroutine does not hold it. That is a
  data race and silent record corruption.
- With capacity `n`, any append to `batch` allocates a new array, and the queued records are never shared.
- The current handlers only reslice `batch` (`batch = batch[handled:]`), so no test fails today if you remove
  the third index. The expression is defensive, and the reason should be in your head, not in a test.

</details>

**Exercise.** In a scratch file, build `q := make([]int, 0, 8)` with four elements, take `b := q[:2]` and
`b2 := q[:2:2]`, append to each, and print `q` after each append.

**Verify.**

```bash
go test -count=1 -run 'TestRuntimeLanesHandleEverythingInKeyOrder|TestOrderIndependenceProperty' -v ./internal/consumer/ ./internal/pipeline/
```

## 4. Errors: sentinels, wrapping, `errors.Is` and `errors.As`

**Idea.** Errors are values. A *sentinel* (`var ErrX = errors.New(...)`) names a class, `fmt.Errorf("...: %w",
err)` keeps the chain, `errors.Is` tests a class anywhere in the chain, and `errors.As` extracts a typed error.
Since Go 1.20 one `fmt.Errorf` can wrap several errors (`%w: %w`). StreamForge makes every retry decision by
error class, never by matching message text.

**In the code.**

- Broker classes in [`internal/broker/broker.go`](../../internal/broker/broker.go): `ErrAmbiguous`,
  `ErrRecordTooLarge`, `ErrUnavailable`, `ErrUnknownTopic`, and `broker.IsAmbiguous`, which also treats
  `context.DeadlineExceeded` and `context.Canceled` as ambiguous.
- `kafka.classifyProduce` wraps both the class and the franz-go cause:
  `fmt.Errorf("%w: %w", broker.ErrRecordTooLarge, err)`.
- `postgres.classify` ([`internal/state/postgres/store.go`](../../internal/state/postgres/store.go)) uses
  `errors.As(err, &pe)` to read the SQLSTATE of a `*pgconn.PgError`. Classes 22 and 23 (data, integrity)
  become `state.ErrData`; everything else is transient.
- `ingress.Service.Submit` uses `errors.As(err, &ve)` to turn an `*event.ValidationError` into a per-event
  rejection code.

**Question.** Why does `broker.IsAmbiguous` count `context.DeadlineExceeded` as "outcome unknown" rather than
"failed"?

<details>
<summary>Expected reasoning</summary>

A deadline says when the *caller* stopped waiting, not what the broker did. The record may already have been
sent and appended, with the acknowledgement lost or late. Treating it as failed would invite a retry that
creates a duplicate the caller believes cannot exist, or a rejection of an event that is in fact in the log.
So the gateway answers `outcome_unknown` and tells the client to retry *with the same `event_id`*; the
aggregator's inbox absorbs the duplicate. See [delivery](delivery.md#2-ambiguous-outcomes).

</details>

**Exercise.** Add a case to `TestClassifyProduce` for a wrapped `kerr.MessageTooLarge` (wrap it once more with
`fmt.Errorf("outer: %w", ...)`) and assert `errors.Is(got, broker.ErrRecordTooLarge)` and
`!broker.IsAmbiguous(got)`.

**Verify.**

```bash
go test -count=1 -run 'TestClassifyProduce|TestClassifyCommit' -v ./internal/broker/kafka/
```

## 5. Contexts

**Idea.** A `context.Context` carries cancellation, a deadline and request-scoped values down a call tree.
Cancellation flows from parent to child only. `context.WithoutCancel` (Go 1.21) keeps the values and drops the
parent's cancellation, which you need when work must finish even though the caller has gone.

**In the code.**

- `ingress.Service.Submit`:
  `pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.PublishTimeout)`. A client disconnect
  must not half-cancel a produce, but the publish is still bounded.
- `consumer.Runtime.Run`: handler contexts derive from `context.WithoutCancel(ctx)`, so shutdown can drain
  in-flight batches and commit after `Run`'s own context is cancelled. The drain is bounded by
  `DrainTimeout + CommitTimeout`.
- `outbox.Relay.publish`: marking rows published uses `context.WithoutCancel(ctx)` plus `finishTimeout`, so a
  graceful stop right after the acknowledgement does not republish the batch.
- Values: `consumer.SessionValue` carries the aggregator's fencing epoch. `consumer.Attempt` carries the retry
  attempt number.
- Cancellation checks in loops: `Runtime.lane` waits on a timer, `p.stopC` and `p.ctx.Done()` in one `select`.

**Question.** In `Submit`, why not simply pass the request context to `Produce`?

<details>
<summary>Expected reasoning</summary>

- If the client disconnects, the request context is cancelled. Some records of the batch may already be
  buffered or sent. Cancelling in the middle gives an outcome that nobody is waiting to hear, and the records may
  be in Kafka anyway.
- Detaching from cancellation and keeping a deadline gives a definite end: every record is acknowledged,
  refused, or reported ambiguous within `publish_timeout`, and the gateway's in-flight slot is released.
- `TestClientDisconnectDoesNotCancelPublish` checks this.
- The bound matters: failure study F found that `kafka.Producer.Produce` ignored its context, so requests
  outlived the deadline and held in-flight slots
  ([failure results F](../benchmarks/failure-results.md#f-broker-and-database-outage)).

</details>

**Exercise.** Read `kafka.Producer.Produce`. Explain what `returned` and `finished` protect against when a
callback arrives after the deadline. Then remove the `case <-ctx.Done():` branch on a branch and run the test
below. It should hang until the test timeout, which is the mutation check the failure report describes.

**Verify.**

```bash
go test -count=1 -run 'TestClientDisconnectDoesNotCancelPublish' -v ./internal/ingress/
go test -count=1 -run 'TestProduceStopsWaitingForInFlightRecordsAtTheDeadline|TestProduceWaitsForEveryAcknowledgement' -v ./internal/broker/kafka/
```

## 6. `defer`

**Idea.** `defer` runs when the function returns, in reverse order, and its arguments are evaluated when the
`defer` statement runs. Use it to release what you acquired on every path. Do not defer inside a long loop:
nothing is released until the function returns.

**In the code.**

- Semaphore release: `defer func() { <-s.sem }()` in `ingress.Service.Submit` and in `query.Service.wrap`
  ([`internal/query/query.go`](../../internal/query/query.go)).
- Transaction cleanup in `postgres.Store.Apply`: a deferred `tx.Rollback` with a *fresh* 2-second context.
  Rollback after a successful commit is a no-op. The fresh context lets a cancelled caller still return the
  connection to the pool cleanly.
- `defer cancel()` after every `context.WithTimeout`.

**Question.** Why does `Store.Apply` give the deferred rollback a new `context.Background()`-based context and
not the transaction's `ctx`?

<details>
<summary>Expected reasoning</summary>

The usual reason to roll back is that `ctx` has already expired or been cancelled (the 5 s `tx_timeout`, or a
revoked partition). A rollback on a dead context fails immediately and leaves the connection in an unknown
state, which pgx then has to discard. A short, independent deadline lets the rollback actually reach the server.

</details>

**Exercise.** Find the one place in `consumer.Runtime.lane` where a timer is stopped by hand on each `select`
branch instead of with `defer`, and explain why `defer` would be wrong there.

<details>
<summary>Answer</summary>

`t := time.NewTimer(d)` is inside the retry loop. A deferred `t.Stop()` would run only when `lane` returns, and
every retry would leave a timer pending until then. The code stops it on the branches that leave the loop
early.

</details>

**Verify.**

```bash
go test -count=1 -run 'TestConcurrencyLimit|TestTimeoutAndBackendFailure' -v ./internal/query/
go test -count=1 -run 'TestFailureBeforeCommitLeavesNoState' -v ./internal/state/
```

## Read next

[Concurrency](concurrency.md) covers goroutines, locks and the race detector, and builds on sections 3 and 5.
