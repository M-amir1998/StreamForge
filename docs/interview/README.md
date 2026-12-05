# Interview preparation guide

This guide teaches you to explain, debug and extend StreamForge on your own: in an interview, at a whiteboard,
or with the code open and no assistant.

**Finishing this project is not mastery.** The repository works and its results are measured, but having built
it with help does not mean you can defend every line of it. Mastery shows when you can predict what a change
will do before you run it, find a bug you did not plant, and say "I don't know, here is how I would find out"
without bluffing. Study the code yourself, break it on a branch, fix it, and modify it until the predictions
come easily. This guide only gives you the route.

## How to use this guide

1. **Do the 30-minute walkthrough below** with the code open. Read only the functions named. At each stop, say
   the one-sentence summary out loud without looking.
2. **Work through the topic pages.** Each concept has the same parts: a short explanation, the files and
   functions in this repository, one interview question, the expected reasoning (collapsed: answer first, then
   open it), a hands-on exercise, and a command that verifies it.
3. **Do the ten [exercises](exercises/README.md).** Write your prediction down before you run anything. The gap
   between prediction and result is the lesson.
4. **Rehearse the narrow guarantee** until it is automatic: *at-least-once delivery with idempotent durable
   aggregation effects; no end-to-end exactly-once* ([delivery](delivery.md)).
5. **Quote only measured numbers**, from [benchmark results](../benchmarks/results.md) and
   [failure results](../benchmarks/failure-results.md), with their environment: one laptop, one run per point.
   Anything else is an estimate; say so.

Setup: Git Bash, then `source scripts/env.sh` once per shell before any `go` command. Commands marked
"(Docker)" need Docker; everything else runs on a plain checkout.

| Page | Covers |
|------|--------|
| [Go](go.md) | interfaces and optional interfaces, pointer and value receivers, slices and maps, error wrapping, contexts, `defer` |
| [Concurrency](concurrency.md) | goroutines and the scheduler, channels or a mutex, cancellation, the race detector, deadlocks, backpressure, worker pools |
| [Networking](networking.md) | HTTP or gRPC, deadlines, TCP underneath, connection pools |
| [Kafka](kafka.md) | partitioning, consumer groups, offsets, rebalances, replication and acks, the idempotent producer, ordering scope |
| [Delivery](delivery.md) | at-most/at-least/exactly-once and their scope, ambiguous outcomes, idempotency, the transactional outbox |
| [Databases](databases.md) | ACID, isolation, indexes and plans, MVCC, PostgreSQL OLTP versus ClickHouse OLAP (not built), retention |
| [Stream processing](stream-processing.md) | event and processing time, windows, watermarks, late events and revisions, determinism |
| [SRE](sre.md) | SLIs and SLOs, lag, retries, load shedding, observability, incident response |
| [Kubernetes](kubernetes.md) | probes, requests and limits, scaling (the chart was rendered and validated, never installed) |
| [Security](security.md) | tenant authentication, tenant isolation, resource limits, injection and secrets, known gaps |
| [System design](system-design.md) | capacity from measurements, bottlenecks, partition skew, hot keys, availability, scaling with assumptions |
| [Exercises](exercises/README.md) | ten practical exercises with fixtures, hints and solutions |

## The 30-minute repository walkthrough

Follow one event from the command line to the query API. Times are a budget, not a rule.

### 1. `cmd/streamforge` (3 min)

- **Read:** the command table in `main` ([`cmd/streamforge/main.go`](../../cmd/streamforge/main.go)), then
  `runServe` ([`cmd_serve.go`](../../cmd/streamforge/cmd_serve.go)): load the config, build a logger, call
  `app.RunIngest`, `app.RunProcessor`, `app.RunAggregator`, `app.RunSink` or `app.RunQuery`
  ([`internal/app/`](../../internal/app/)).
- **Say:** "One binary. Each `serve` subcommand loads a validated config and runs one service; the operator
  tools (`dlq`, `accounting`, `analytics reconcile`, `state`) live beside them."

### 2. `internal/ingress` (4 min)

- **Read:** `Service.Submit` ([`service.go`](../../internal/ingress/service.go)) from top to bottom: scope,
  drain flag, batch size, in-flight semaphore, producer-buffer check, rate limit, `schema.Registry.Admit` per
  event, one `Produce` with a detached, bounded context, then the outcome per event. Glance at `HTTPHandler`
  ([`http.go`](../../internal/ingress/http.go)) and `NewGRPCServer` ([`grpc.go`](../../internal/ingress/grpc.go)).
- **Say:** "The gateway refuses early and never queues. It answers `accepted` only after Kafka acknowledged
  with acks=all; a timeout after sending is `outcome_unknown`, and the client retries with the same ID."

### 3. `internal/broker/kafka` (3 min)

- **Read:** `NewProducer` and `Producer.Produce` ([`kafka.go`](../../internal/broker/kafka/kafka.go)),
  `classifyProduce`, then `NewConsumer` (cooperative-sticky, manual commits, `BlockRebalanceOnPoll`) and
  `Consumer.Commit`.
- **Say:** "The adapter turns franz-go into the small `broker` interfaces and classifies every error as
  too large, unavailable, or ambiguous. Rebalance callbacks only run inside `Poll`."

### 4. `internal/consumer` (5 min)

- **Read:** `Runtime.Run` (the poll loop), `Runtime.flowControl` (pause and resume), `Runtime.dispatch` and
  `laneOf` (key-hashed lanes), `Runtime.lane` (batch, handle, mark complete, retry in place),
  `Runtime.OnRevoked` and `Runtime.release` (drain, then commit), and the `tracker`
  ([`runtime.go`](../../internal/consumer/runtime.go), [`tracker.go`](../../internal/consumer/tracker.go)).
- **Say:** "Per partition: lanes keep per-key order, the tracker commits only a contiguous prefix of handled
  offsets, a full partition is paused rather than buffered, and a failing batch is retried in place forever
  while its partition fills and pauses."

### 5. `internal/processor` and `internal/pipeline` (3 min)

- **Read:** `Pipeline.Process` ([`pipeline.go`](../../internal/pipeline/pipeline.go)): decode, validate,
  normalize, filter, enrich, redact, route, with no I/O. Then `Processor.HandleBatch` and `Processor.effect`
  ([`processor.go`](../../internal/processor/processor.go)).
- **Say:** "A pure function decides each record's outcome; the processor publishes exactly one effect per
  record (normalized output, dead letter or quarantine) and reports the prefix whose effects were acknowledged.
  Output IDs are deterministic, so republishing is harmless."

### 6. `internal/aggregator`, `internal/state`, `internal/window` (4 min)

- **Read:** `Aggregator.Handle` ([`aggregator.go`](../../internal/aggregator/aggregator.go)): build
  contributions, dead-letter invalid and future records, one `Store.Apply` per batch, then dead-letter conflicts
  and late events. Then `state.MakePlan` ([`state.go`](../../internal/state/state.go)) and `Spec.Decide` and
  `Spec.StatusOf` ([`window.go`](../../internal/window/window.go)).
- **Say:** "One batch is one transaction. The pure planner decides per identity, in offset order: apply,
  duplicate, conflict or late. Windows are open, closed or final by the per-(partition, tenant) watermark."

### 7. `internal/state/postgres` (3 min)

- **Read:** `Store.Apply` and `Store.applyTx` ([`store.go`](../../internal/state/postgres/store.go)): ownership
  row `FOR UPDATE` and epoch check, inbox insert, conflicts, window upsert, watermarks and finalization,
  `emitOutbox`, progress. Then `classify`, and skim the [migrations](../../internal/state/postgres/migrations/).
- **Say:** "READ COMMITTED plus an explicit ownership lock. A stale owner is fenced, a duplicate changes nothing,
  and the outbox row commits with the window it describes."

### 8. `internal/outbox` (2 min)

- **Read:** `Relay.Once` and `Relay.publish` ([`relay.go`](../../internal/outbox/relay.go)): claim with a lease,
  produce, mark the acknowledged rows, release the failed ones, park the refused ones.
- **Say:** "At-least-once publication of window revisions. A crash after producing republishes identical bytes;
  consumers keep the highest revision."

### 9. `internal/sink` and `internal/analytics/pgproj` (2 min)

- **Read:** `Sink.Handle` ([`sink.go`](../../internal/sink/sink.go)), then `Store.Insert` and `latestStatement`
  ([`pgproj.go`](../../internal/analytics/pgproj/pgproj.go)).
- **Say:** "The projection is append-only in PostgreSQL (schema `sf_analytics`): insert by `output_id`, ignore
  duplicates, dead-letter divergent ones, and pick the latest revision per window at query time. There is no
  ClickHouse backend."

### 10. `internal/query` (1 min)

- **Read:** `Service.wrap` ([`query.go`](../../internal/query/query.go)): token, scope, parameter allowlist,
  concurrency semaphore (429), timeout (504), size bound.
- **Say:** "Every query is scoped to the token's tenant and bounded in concurrency, time, rows and bytes."

**Check yourself.** Without the code, draw the pipeline with its six topics and say, for each arrow, what is
committed when, and what happens if the process dies just after that commit.

## Troubleshooting checklist

Work top to bottom; most problems are found in the first lines.

**Build and tests**

- [ ] `source scripts/env.sh` was run in this shell (project-local caches, `GOTOOLCHAIN=local`), and
  `go version` reports go1.27.x.
- [ ] `go vet ./...` and `go test ./...` pass on a clean tree before you change anything.
- [ ] A test "does nothing": it may be integration-tagged. `-run` on a tagged test without
  `scripts/test/integration.sh` prints `ok ... [no tests to run]`.
- [ ] `-race` fails with a cgo error: run `scripts/test/race.sh` (Docker) instead.
- [ ] An exercise fixture does not compile or is not found: it needs `-tags exercise`.

**A request is refused or times out**

- [ ] 401/403: token missing, unknown, or without the scope (`ingest`, `query`, `admin`).
- [ ] 422 or a per-event `rejected`: read the code and field; `streamforge schema validate` reproduces it.
- [ ] 429: which reason? `streamforge_ingest_requests_refused_total{reason}`: `rate_limited`, `overloaded`
  (in-flight bound) or `backpressured` (producer buffer). [Runbook: ingest overload](../runbooks/ingest-overload.md).
- [ ] 504 `outcome_unknown`: the broker did not acknowledge within `publish_timeout`. Retry with the same IDs;
  check the broker ([runbook: broker down](../runbooks/broker-down.md)).

**Events are accepted but results are missing or late**

- [ ] `/readyz` on each service's admin port: the body names the failing dependency.
- [ ] Ready but not consuming after a restart: the old member's session has not expired yet (about 15 s in the
  failure studies).
- [ ] Lag per group (`streamforge_consumer_lag_records`): handling nothing, paused, slow, or rebalancing?
  [Runbook: consumer lag](../runbooks/consumer-lag.md). Never reset offsets forward.
- [ ] A partition in `/status` with `failing_since`, `attempts` and `last_error` set, and "handler failed;
  retrying" in the log: the handler hits an infrastructure error, and `committed` stays put. [Runbook: high error rate](../runbooks/high-error-rate.md).
- [ ] Aggregator stalled with `outbox_full` or a state limit: the relay is not publishing or windows are not
  finalizing. `streamforge state outbox`, `streamforge state watermarks`;
  [runbook: outbox backlog](../runbooks/outbox-backlog.md).
- [ ] Many `late_event` dead letters: a stalled partition or skewed clocks moved the watermark;
  `out_of_order + allowed_lateness` must exceed the longest stall ([stream processing](stream-processing.md#3-watermarks)).
- [ ] Projection behind the state: `streamforge analytics reconcile`; query with `backend=state` to compare;
  [runbook: slow sink](../runbooks/slow-sink.md).

**Proving nothing was lost (finite fixture)**

- [ ] `streamforge accounting -outcomes <file> ...` after the lag reaches zero: no accepted ID may be
  `pending` or `unaccounted`.
- [ ] `streamforge dlq list` for every dead-lettered ID; `streamforge dlq replay` is a dry run until `-execute`.
- [ ] Exercise 10 walks this end to end: [trace a failed event](exercises/10-trace-failed-event.md).

## Where the guide stops

- **ClickHouse** was not built; its discussion ([databases](databases.md#5-oltp-postgresql-and-olap-clickhouse))
  is design-level only.
- **Kubernetes**: the chart was rendered and validated, never installed ([kubernetes](kubernetes.md)).
- **The race detector** runs only in Docker on this machine.
- **No production traffic** has run against any objective, alert or limit described here.
