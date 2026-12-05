# Concurrency model

This page describes which goroutines each service runs, how work is bounded, and how cancellation and
shutdown proceed. The consumer runtime's behaviour (sessions, commits, rebalances) is in
[consumer runtime](consumer-runtime.md). Code references are to `internal/consumer/runtime.go` unless
stated otherwise.

## Goroutines per service

Every service has one `Run*` function in `internal/app` that starts its goroutines in an `errgroup` and
returns when they have all stopped.

| Service | Goroutines |
|---------|------------|
| ingest (`RunIngest`) | HTTP API listener, gRPC server, admin listener, one per telemetry probe, one shutdown coordinator |
| processor (`RunProcessor`) | admin listener, probes, the consumer runtime: **one poll loop** plus **`lanes` goroutines per owned partition** and one waiter per partition session |
| aggregator (`RunAggregator`) | as the processor (with `lanes = 1`), plus the outbox relay (`outbox.Relay.Run`) |
| sink (`RunSink`) | as the processor, plus the projection prune loop (`PruneLoop`) when pruning is enabled |
| query (`RunQuery`) | HTTP API listener, admin listener, probes; the HTTP server's per-request goroutines |

`net/http` and gRPC add their own per-connection and per-request goroutines. franz-go and pgxpool run
their own background goroutines; they are bounded by the client's configuration and are not listed here.

## The consumer runtime

```mermaid
flowchart LR
  K[("Kafka partitions")] --> PL["poll loop: flowControl, Poll, dispatch, periodic commit"]
  PL -->|"records of partition p, lane = fnv32a(key) mod lanes"| Q0["lane queue 0 of p"]
  PL --> Q1["lane queue 1 of p"]
  Q0 --> L0["lane goroutine 0"]
  Q1 --> L1["lane goroutine 1"]
  L0 -->|"Handle, then complete offsets"| T["tracker of p"]
  L1 --> T
  T -->|"contiguous prefix"| PL
  PL -->|"Commit"| K
```

- **Poll loop** (`Runtime.Run`). The only goroutine that calls `Poll`, `Pause`, `Resume` and the periodic
  `Commit`. Each iteration runs `flowControl`, polls for at most `PollWait` (250 ms), dispatches, and commits
  every `commit_interval` (1 s).
- **Lanes** (`Runtime.lane`). One goroutine per lane of each partition session, started in
  `Runtime.OnAssigned`. A lane takes up to `max_batch` records from its queue, calls `Handler.Handle`, and
  marks the handled offsets complete in the tracker. A failed attempt is retried with full-jitter backoff
  and no attempt limit. During the backoff the lane also watches the session's stop channel and context.
- **Ordering.** The lane is chosen by hashing the record key (`laneOf`, FNV-1a), and a lane is sequential, so
  records with the same key are handled in offset order. `lanes = 1` makes the whole partition sequential.
  The aggregator requires 1 (its config validation refuses other values), because its batch progress must
  not pass unapplied offsets.
- **Rebalance callbacks** (`OnAssigned`, `OnRevoked`, `OnLost`) run on the poll loop's goroutine, inside
  `Poll` or `Close`. The Kafka adapter enables franz-go's `BlockRebalanceOnPoll`, so ownership cannot change
  between a poll's return and the next poll, which is where dispatch and periodic commits happen.

### Locks

| Lock | Protects | Notes |
|------|----------|-------|
| `Runtime.mu` | the map of live partition sessions | held briefly to look up, add or detach sessions |
| `part.mu` with `part.cond` | the lane queues, the tracker, `stopping`, `fenced`, failure details | lanes wait on the condition variable when their queue is empty |
| `Runtime.commitMu` | computing offsets, calling `Commit`, recording `lastCommitted` | makes commits monotonic |

`part.paused` and `part.lastCommitted` are atomics with a single writer (the poll loop and the holder of
`commitMu`). The counters in `Stats` are atomics.

## Bounded queues

Lane queues are slices guarded by `part.mu`, not channels. They are bounded by flow control, not by
capacity:

```text
pending(p) = records dispatched to session p that are not yet committable (tracker.pending)

if pending(p) >= high_watermark: Pause(p)
if paused and pending(p) <= low_watermark: Resume(p)

memory bound per partition: pending(p) <= high_watermark + max_poll
```

One poll can overshoot the high watermark by at most `max_poll`. The poll loop never blocks on a full queue.
Blocking it would also block rebalance callbacks and fetching. `TestRuntimeBackpressurePausesAndResumes`
checks that dispatched records stay within the high watermark plus one poll while the handler is blocked.

| Bound | Default (processor / aggregator / sink, `configs/local`) |
|-------|--------------------------------------------------------|
| `max_poll` | 500 / 1000 / 1000 |
| `high_watermark` / `low_watermark` | 2000/1000 / 5000/2500 / 5000/2500 |
| `max_batch` | 100 / 500 / 500 |
| `lanes` | 4 / 1 / 2 |

Other bounds in the pipeline do not queue at all:

- **Ingest in-flight requests.** `ingress.Service.Submit` takes a slot from a buffered channel of size
  `max_in_flight` (256) with a non-blocking `select`. With no free slot the request is refused with 429
  `overloaded`.
- **Producer buffer.** Ingest refuses a request when the franz-go buffer would pass 90 % of
  `max_buffered_records`.
- **Query concurrency.** `max_concurrent` (16) requests, then 429.
- **Relay.** At most `relay.batch` (500) rows per claim.

The full chain from client to handler is in [reliability](reliability.md#the-backpressure-chain).

## Cancellation

- **Handler contexts outlive the service context.** `Run` derives the parent of every partition context
  from `context.WithoutCancel(ctx)`. A shutdown signal stops polling but does not abort in-flight handler
  attempts. They are cancelled only when the drain times out, when a partition is lost, or when the session
  ends.
- **Ingest publishes are detached from the client.** The gateway produces with a context detached from the
  request (`context.WithoutCancel`), bounded by `publish_timeout`. A client that disconnects does not cancel
  a publish that has started (`TestClientDisconnectDoesNotCancelPublish`).
- **Relay marks are detached.** Marking and releasing outbox rows use a context detached from the relay's
  cancellation, bounded by 5 s, so a stop right after a broker acknowledgement still records it
  (`TestStopAfterAcknowledgementStillMarks`).
- **Rollback uses a fresh context.** `Store.Apply` rolls back with its own 2 s context, so a cancelled caller
  still returns the connection cleanly.

## Shutdown order

**Consumer services** (processor, aggregator, sink). When the context is cancelled, `Runtime.Run` stops
polling and calls `release` on every session:

1. `stop()` each session: no more dispatch; lanes finish their current attempt and do not retry.
2. Wait for the lanes, at most `drain_timeout` (10 s). Then cancel the stragglers' contexts.
3. Commit each session's contiguous prefix while the partition is still owned.
4. `EndSession`, then `Close` the consumer, which leaves the group.

After `Run` returns, the service sets readiness to false. The aggregator then stops its relay and waits for
it, because the relay shares the producer. Then the producer closes and the admin listener shuts down last.

Readiness turns false only after `Run` has drained and committed, so during the drain `/readyz` still answers
ready. No requests are routed to a consumer service, so this order affects nothing. (Until M17 the doc
comments of `RunProcessor` and `RunAggregator` listed "readiness false" first; they now match the code.)

`drain_timeout + commit_timeout` must be below the broker's rebalance timeout (`Config.Validate`, 10 s +
10 s against 45 s by default). Compose gives every app container `stop_grace_period: 30s`, longer than any
service's `shutdown_timeout`.

**Ingest.** Readiness false, then the drain flag (new requests get 503 `shutting_down`), then the HTTP and
gRPC servers stop and wait for in-flight requests (bounded by `shutdown_timeout`), then the producer flushes
and closes, then the admin listener closes.

**Lost partitions** skip the drain and the commit: `OnLost` cancels the sessions at once, because ownership is
already gone and the next owner redoes the uncommitted work.

## Race detector

The race detector needs cgo. The development host has no C toolchain, so `scripts/test/race.sh` runs
`go test -race` inside the pinned `golang:1.27.4-bookworm` container:

```bash
scripts/test/race.sh                          # all packages, -count=1
scripts/test/race.sh ./internal/consumer/...  # selected packages
SF_RACE_COUNT=20 scripts/test/race.sh ./internal/consumer/...
```

| Variable | Effect |
|----------|--------|
| `SF_RACE_COUNT` | `-count` (default 1) |
| `SF_RACE_TAGS` | build tags, for example `integration` |
| `SF_RACE_NETWORK`, `SF_RACE_KAFKA`, `SF_RACE_POSTGRES` | join a compose network to reach Kafka and PostgreSQL for integration tests |
| `SF_GO_IMAGE` | another Go image |

The container is limited to 3 GB and 4 CPUs, uses project-named volumes for the module and build caches, and
sets `GOTOOLCHAIN=local` and `-mod=readonly`.

Recorded runs (`PROJECT_STATUS.md`): the consumer tests passed 20 consecutive runs under `-race` (milestone
6); all 41 packages passed in milestone 16, and the integration packages passed under `-race` inside the
compose network.

## Tests that target concurrency

| Test | What it shows |
|------|---------------|
| `TestRuntimeLanesHandleEverythingInKeyOrder` | per-key order across 4 lanes, every record handled once |
| `TestRuntimeRebalanceUnderLoad`, `TestKafkaRuntimeRebalanceUnderLoad` | no partition handled by two members at once |
| `TestRuntimeShutdownDrainTimeout` | a stuck handler is cancelled after the drain timeout; only the completed prefix is committed |
| `TestRuntimeLostSessionRedoesWork` | lost sessions commit nothing; the work is redone |
| `TestFencedSessionStops` | a fenced session stops handling and stays paused |
| `TestShutdownUnderStalledSinkLeaksNothing` (`internal/e2e`) | shutdown with every partition paused and a stalled sink stays within the drain bound, with no goroutine leak |
| `tracker_test.go` | gaps, duplicates and out-of-order completion; a random-order property test |
