# Networking

The gateway speaks HTTP/JSON and gRPC. The services talk to Kafka through franz-go and to PostgreSQL through
pgx. This page covers the protocol choice, deadlines, what the code does (and does not do) about TCP, and
connection pools.

Commands marked "(Docker)" need the local stack or the integration containers. The others run on a plain
checkout after `source scripts/env.sh`.

## 1. HTTP/JSON or gRPC

**Idea.** Both protocols carry requests over TCP. HTTP/1.1 with JSON is universal, readable and easy to debug
with curl. gRPC runs over HTTP/2: one connection carries many concurrent streams, messages are protobuf
(smaller and typed by a schema), and deadlines propagate from client to server. The right question is not
which is faster, but whether both front ends enforce the *same* contract.

**In the code.**

- Both front ends call the same `ingress.Service.Submit`, so admission, validation, rate limits and outcomes
  are identical ([`internal/ingress/service.go`](../../internal/ingress/service.go)).
- HTTP: `ingress.HTTPHandler`, with `httpAPI.preflight` (auth, content type, body limit) and `readBody`
  ([`internal/ingress/http.go`](../../internal/ingress/http.go)).
- gRPC: `ingress.NewGRPCServer` with `grpc.MaxRecvMsgSize(GRPCMaxRecvBytes)` (4 MiB) and `authInterceptor`
  ([`internal/ingress/grpc.go`](../../internal/ingress/grpc.go)). `grpcCode` maps request errors to status
  codes: rate limited and overloaded become `RESOURCE_EXHAUSTED`, shutting down becomes `UNAVAILABLE`.
- The protobuf contract is in [`api/proto/`](../../api/proto/); submissions are converted by
  [`internal/wire`](../../internal/wire/) and validated like JSON.

**Question.** A gRPC batch has one invalid event and nine valid ones. What status does the call return, and
why is that not `INVALID_ARGUMENT`?

<details>
<summary>Expected reasoning</summary>

- The call succeeds with one result per event: nine `accepted` and one `rejected` with its validation code. A
  per-event outcome is the contract on both protocols (`TestBatchPartialResults` for HTTP, `TestGRPC` for gRPC).
- A call-level error is used only when the whole request is refused before admission: bad token, missing
  scope, too many events, overload or shutdown. Failing the whole call for one bad event would make the client
  resend nine events that were already accepted.

</details>

**Exercise.** Read `TestGRPC` in [`internal/ingress/ingress_test.go`](../../internal/ingress/ingress_test.go).
Add a case that sends a request without the `authorization` metadata and assert `codes.Unauthenticated`.

**Verify.**

```bash
go test -count=1 -run 'TestGRPC|TestBatchPartialResults|TestRequestErrors' -v ./internal/ingress/
```

What is measured: every benchmark study used HTTP. One 10 s gRPC smoke run (500 events/s) processed all 5,000
events; it is explicitly not compared with HTTP ([results: not run](../benchmarks/results.md#not-run)).

## 2. Deadlines and timeouts

**Idea.** Every network call needs a bound, or a slow peer holds your resources forever. A *timeout* is a
duration for one operation; a *deadline* is an absolute time that a whole call tree shares. gRPC sends the
client's deadline to the server; plain HTTP does not, so the server must set its own.

**In the code.**

| Bound | Value | Where |
|-------|-------|-------|
| HTTP server | `ReadHeaderTimeout` 5 s, `ReadTimeout` 15 s, `WriteTimeout` 20 s, `IdleTimeout` 60 s, `MaxHeaderBytes` 16 KiB | `ingress.NewServer` |
| Publish | `publish_timeout` 5 s, detached from the client (`context.WithoutCancel`) | `ingress.Service.Submit` |
| Kafka client | dial 5 s, retry timeout 30 s | `kafka.Config.common` |
| PostgreSQL | connect 5 s; transaction `tx_timeout` 5 s; `lock_timeout` 2 s | `postgres.Open`, `Store.Apply`, `Store.applyTx` |
| Query API | `timeout` per request, answered with 504; server-side `statement_timeout` on the read-only pool | `query.Service.wrap`, `app.RunQuery` |
| Sample client | 30 s per HTTP call when no client is given; caller's context for retries | `client.HTTP.post` |

**Question.** The gateway's `WriteTimeout` is 20 s and `publish_timeout` is 5 s. Why must the publish bound be
shorter, and what did failure study F find when the publish bound was not enforced?

<details>
<summary>Expected reasoning</summary>

- The gateway must answer before the server closes the connection; otherwise the client sees a broken
  connection instead of `outcome_unknown`, and has less information.
- In study F, `kafka.Producer.Produce` waited for franz-go's callback and ignored its context. With Kafka
  stopped, requests outlived the 5 s publish deadline, the client's 10 s timeout fired first, and abandoned
  requests kept holding the gateway's 256 in-flight slots: 8,810 events were then refused as `overloaded`.
  After the fix, every request was answered at the 5 s deadline with `outcome_unknown`, and none was refused
  as overloaded ([failure results F](../benchmarks/failure-results.md#f-broker-and-database-outage)).

</details>

**Exercise.** In a scratch test, start `ingress.NewServer` on `127.0.0.1:0` and open a raw TCP connection that
sends `POST / HTTP/1.1\r\n` and nothing else. Measure when the server closes it, and explain which timeout fired.

**Verify.**

```bash
go test -count=1 -run 'TestClientDisconnectDoesNotCancelPublish|TestAmbiguousAndUnavailableOutcomes' -v ./internal/ingress/
go test -count=1 -run 'TestProduceReturnsAtTheDeadlineWhenTheBrokerIsUnreachable' -v ./internal/broker/kafka/
go test -count=1 -run TestTimeoutAndBackendFailure -v ./internal/query/
```

## 3. TCP underneath

**Idea.** TCP gives an ordered byte stream with retransmission, but it does not tell the application whether
the peer *processed* anything. A peer that disappears without closing (a crash, a lost network path) leaves a
half-open connection: writes may succeed into the local buffer and reads simply wait. This is why
acknowledgements at the application level and deadlines are both needed.

**In the code.** StreamForge does not implement anything at the TCP level and does not tune socket options.
The touchpoints are:

- `ReadHeaderTimeout` in `ingress.NewServer` bounds clients that open a connection and send headers slowly.
- `IdleTimeout` closes idle keep-alive connections.
- The Kafka producer cannot know whether a request that was sent but not answered was written. Failure study
  F describes this: "a broker that vanished mid-request gives none [no answer] until the client's own retry
  limits expire". `Produce` now reports such records as ambiguous at the context deadline.

**Question.** The broker host loses power while a produce request is in flight. Why is the outcome
"unknown" and not "failed", even though no TCP connection is open any more?

<details>
<summary>Expected reasoning</summary>

The request may have reached the broker and been appended to the log before the power loss, with the response
lost. TCP's delivery of the request bytes says nothing about whether the broker wrote and replicated them.
Only the produce response (acks=all) says that. Without it, both outcomes are possible, so the honest answer
is "unknown"; the client retries with the same `event_id`, and the downstream inbox removes the duplicate if
the first write happened. See [delivery](delivery.md#2-ambiguous-outcomes).

</details>

**Exercise.** Read `TestProduceReturnsAtTheDeadlineWhenTheBrokerIsUnreachable` in
[`internal/broker/kafka/`](../../internal/broker/kafka/). It points a real client at a closed port. Explain why
a *closed* port (connection refused) is an easier case than a host that silently drops packets, and what
would bound the wait in the second case.

**Verify.**

```bash
go test -count=1 -run TestProduceReturnsAtTheDeadlineWhenTheBrokerIsUnreachable -v ./internal/broker/kafka/
```

## 4. Connection pools

**Idea.** Opening a connection costs round trips (TCP, maybe TLS, maybe authentication). A pool keeps
connections open and reuses them. Its size is a concurrency limit: callers beyond it wait for a free
connection, and that wait is latency that does not show up as database time.

**In the code.**

- PostgreSQL: `postgres.Open` builds a `pgxpool` with `max_conns` (default 8) and `MaxConnLifetime` 30 min.
  The query service opens its pool with `default_transaction_read_only` on and a server `statement_timeout`
  ([`internal/state/postgres/store.go`](../../internal/state/postgres/store.go), `app.RunQuery`).
- Pool saturation is an alert: `StreamForgeDBPoolSaturated` fires above 0.5 s of waiting per second
  ([SLO: alert thresholds](../architecture/slo.md#alert-thresholds)).
- HTTP: the pool lives in the `http.Transport`, not the `http.Client`. `client.HTTP.post` builds an
  `http.Client` with a nil transport when none is given, so it still shares `http.DefaultTransport`'s pool.
  The load generator clones the default transport and raises `MaxIdleConns`, `MaxIdleConnsPerHost` and
  `MaxConnsPerHost` to its in-flight bound (`loadgen.NewHTTPTarget` in
  [`internal/loadgen/target.go`](../../internal/loadgen/target.go)).
- `client.HTTP.post` reads the response body (bounded to 8 MiB) and closes it; a body left unread prevents the
  connection from being reused.

**Question.** Why does the load generator raise `MaxIdleConnsPerHost`, and what would happen at 128 requests
in flight with Go's default of 2?

<details>
<summary>Expected reasoning</summary>

With 2 idle connections kept per host, up to 126 of the 128 connections would be closed after each response
and new ones opened for the next requests. The generator would measure connection setup and the server's
accept path, and leave many sockets in TIME_WAIT on the client host. Sizing the idle pool to the in-flight
bound keeps one warm connection per concurrent request.

</details>

**Exercise.** The aggregator's pool has 8 connections and the aggregator has one lane per partition. With 4
partitions, how many connections can `Store.Apply` use at once, and what else uses the pool (the outbox relay's
`Claim` and `MarkPublished`, readiness checks, telemetry probes)? Then read
[runbook: database failure](../runbooks/db-failure.md) and find what it says about pool saturation.

**Verify.**

```bash
go test -count=1 -run 'TestRetryKeepsStableIDs' -v ./internal/client/
scripts/test/integration.sh test -run TestReadOnlyPools -v ./internal/query/   # (Docker) after: scripts/test/integration.sh up
```
