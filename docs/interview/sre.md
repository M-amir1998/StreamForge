# SRE

How you would know StreamForge is healthy, what you would do when it is not, and which numbers the repository
actually measured. References: [SLO](../architecture/slo.md), [observability](../architecture/observability.md),
[reliability](../architecture/reliability.md), the [runbooks](../runbooks/README.md), and the measured results in
[benchmark results](../benchmarks/results.md) and [failure results](../benchmarks/failure-results.md).

All objectives in this repository are *example* objectives for a local deployment. No production traffic has
ever run against them.

## 1. SLIs, SLOs and error budgets

**Idea.** An SLI is a measured ratio or distribution that users care about. An SLO is a target for it over a
window. The error budget is what the SLO allows to fail; burn-rate alerts fire when the budget is being spent
fast enough to run out within the window.

**In the code.**

| SLI | Metric | Example objective |
|-----|--------|-------------------|
| Ingest availability | `streamforge_ingest_events_total` | 99% of eligible events |
| Processing latency | `streamforge_aggregator_ingest_to_commit_seconds` | p95 below 30 s |
| Analytics freshness | `streamforge_outbox_oldest_pending_seconds`, sink lag | oldest pending below 2 min |
| Bounded queues | `streamforge_consumer_queued_records`, `streamforge_ingest_in_flight_requests` | never above the bounds |
| Accepted-event loss | `streamforge accounting` (finite fixtures only) | zero unexplained after a drain |

- Burn-rate alerts: `StreamForgeIngestAvailabilityFastBurn` (burn > 14.4 over 1 h and 5 min) and
  `StreamForgeIngestAvailabilitySlowBurn` (burn > 6 over 6 h and 30 min). They are generated in
  [`internal/obsgen/rules.go`](../../internal/obsgen/rules.go).
- Every generated alert must appear in `slo.md` (`TestAlertsAreDocumented`), where each one links to its
  runbook; `TestRunbookLinksResolve` checks the runbook links.

**Question.** Why are requests refused as `overloaded` *excluded* from the availability SLI?

<details>
<summary>Expected reasoning</summary>

Shedding is a deliberate decision to protect the system, not a failure to deliver work that was accepted.
Counting it as unavailability would push operators to admit work the system cannot carry, which turns a
controlled refusal into uncontrolled latency or memory growth. Shedding has its own indicator and alert
(`StreamForgeIngestLoadShedding`). What *is* counted bad: `unavailable` (broker refused before writing) and
`unknown` (outcome ambiguous).

</details>

**Exercise.** Compute the error budget in events for one day at 1,000 eligible events/s and a 99% objective.
Then compute how long a full outage (every event `unavailable`) may last before the fast-burn alert's 1-hour
condition is met.

<details>
<summary>Answer</summary>

- Budget: 1% of 86,400,000 events = 864,000 events per day.
- Burn rate 14.4 at a 1% objective means 14.4% of the hour's eligible events are bad. At a steady rate, a full
  outage reaches that after 0.144 h ≈ 8.6 min. The 5-minute window passes 14.4% much sooner, and the alert then
  needs its `for: 2m`, so it pages roughly 10–11 minutes into the outage. (Assumes steady traffic and clients
  that keep sending; this is arithmetic on the rule, not a measurement.)

</details>

**Verify.**

```bash
go test -count=1 -run 'TestAlertsAreDocumented|TestExpressionsAreWellFormed|TestGeneratedFilesAreCurrent' -v ./internal/obsgen/
scripts/test/promtool.sh   # (Docker) promtool checks and the alert unit tests
```

## 2. Consumer lag

**Idea.** Lag is the number of records between a group's committed offset and the partition's end. It is the
backlog. A lag that is large but falling is a recovering system; a lag that grows while nothing is handled is a
stuck one. Lag in records needs the input rate to be read as time.

**In the code.**

- `kafka.Admin.Lag` reads committed and end offsets; `app.lagProbe` exports
  `streamforge_consumer_lag_records` and `streamforge_consumer_lag_known` (lag that cannot be read is reported
  as unknown, never invented; `TestLagProbeNeverInventsAValue`).
- Alerts: `StreamForgeConsumerLagHigh` (> 10,000 records for 10 min), `StreamForgeConsumerLagUnknown`.
- [Runbook: consumer lag](../runbooks/consumer-lag.md): stuck, paused, slow, rebalancing, or burst.

**Question.** Lag on the aggregator group is 25,000 records. Is that an incident?

<details>
<summary>Expected reasoning</summary>

It depends on the trend and the rate. In Study A at 4,000 events/s, the aggregator had 25,011 records of lag at
load end and drained it in about 2 s after the load stopped
([results: Study A](../benchmarks/results.md#study-a-offered-rate)). At 2,000 events/s with 16 records per
transaction (Study B2) it had 38,294 and took 31.5 s. Ask: is it handling anything (`handled` rate), are
partitions paused or failing, and is the lag older than the retention margin? A stuck group is an incident at any
lag; a draining one is a capacity question.

</details>

**Exercise.** Read the runbook's five diagnostic steps. For each, name the metric and the code that produces it
(for "paused", `consumer.Runtime.flowControl` and `Stats.Pauses`).

**Verify.**

```bash
go test -count=1 -run 'TestLagProbeNeverInventsAValue' -v ./internal/telemetry/
```

## 3. Retries

**Idea.** Retry only what can succeed later, with backoff so retries do not synchronize into a thundering herd,
and with a bound somewhere so a permanent failure does not loop forever. *Full jitter* draws the delay uniformly
between 0 and the exponential ceiling.

**In the code.**

- `retry.Policy.Backoff` ([`internal/retry/retry.go`](../../internal/retry/retry.go)): uniform in
  `[0, min(Max, Initial × Multiplier^(attempt−1))]`; `retry.Do` stops on non-retryable errors, honours
  `Retry-After` and the context.
- The client retries only transient outcomes (`client.Transient`: 429, 503, 504, network) with the same IDs.
- The consumer runtime retries a failing batch **in place with no attempt limit**. Record-specific failures
  never reach it as errors, because handlers turn them into dead letters.

**Question.** Why does the consumer runtime have no maximum number of attempts, when every textbook says retries
must be bounded?

<details>
<summary>Expected reasoning</summary>

- The errors that reach the runtime are infrastructure failures: broker down, database down, DLQ unavailable.
  An attempt limit would turn a database outage into mass dead-lettering or skipping, which is data loss
  dressed as error handling.
- The bound is elsewhere: the partition fills and pauses (bounded memory), the commit point does not move (no
  loss), alerts fire (`StreamForgeHandlerFailing`, `StreamForgeStateStoreErrors`), and Kafka retention bounds
  how long the backlog can wait.
- Measured in failure study F (PostgreSQL stopped for about 15 s, then Kafka): over the whole run the
  aggregator's consumer retried 48 times, the processor's and sink's 0, and nothing was lost ([failure results F](../benchmarks/failure-results.md#f-broker-and-database-outage)).

</details>

**Exercise.** Using `retry.Policy` defaults (100 ms initial, 5 s max, multiplier 2), compute the backoff
*ceiling* for attempts 1 to 8. How many attempts does a lane make in a 15 s outage, on average?

**Verify.**

```bash
go test -count=1 -run 'TestBackoffBounds|TestDoStopsOnPermanent|TestDoHonorsRetryAfterAndContext' -v ./internal/retry/
go test -count=1 -run 'TestDLQOutageFailsClosedWithoutHotLoop' -v ./internal/e2e/
```

## 4. Load shedding

**Idea.** When demand exceeds capacity, refuse early and cheaply, tell the client when to come back, and do it
per tenant so one tenant cannot starve the others.

**In the code.** `ingress.Service.Submit` checks, in order, without queueing:

1. in-flight requests (`max_in_flight`, 256) → `overloaded`;
2. the producer buffer above 90% → `overloaded` (counted as `backpressured`), before the rate limiter so it
   spends no tokens;
3. per-tenant and global token buckets (`ratelimit.Limiter.Allow`) → `rate_limited`.

All three answer HTTP 429 or gRPC `RESOURCE_EXHAUSTED` with `Retry-After`. The rate limits are process-local:
N gateways admit up to N times the configured global rate (package comment in
[`internal/ratelimit/ratelimit.go`](../../internal/ratelimit/ratelimit.go)).

**Question.** What did the failure studies show about per-tenant limits?

<details>
<summary>Expected reasoning</summary>

- Study J: tenant-a offered 3,000 events/s against a 1,000/s tenant limit beside tenant-b at 300/s. tenant-a was
  admitted at 1,000/s with 70,000 events throttled; tenant-b had all 10,500 events accepted, p99 108.5 ms, and
  both tenants had zero loss.
- The limitation stated with it: tenants share partitions, so this shows isolation *at the gateway*, not fair
  scheduling inside the consumers.
- Study C: during bursts of 5,000/s against a 3,000/s limit, accepted events stayed at 3,000/s from the third
  second of each burst; nothing was throttled between bursts
  ([failure results](../benchmarks/failure-results.md#j-tenant-isolation-under-overload)).

</details>

**Exercise.** In `TestRateLimitAndOverload`, add a second tenant and assert that exhausting tenant A's bucket
does not refuse tenant B. Which `ratelimit.Config` field would make B refused anyway?

**Verify.**

```bash
go test -count=1 -run 'TestRateLimitAndOverload|TestInFlightBoundRejects|TestProducerBufferBackpressure' -v ./internal/ingress/
go test -count=1 -run 'TestTenantBucket|TestGlobalCapsAllTenants|TestBoundedCardinality' -v ./internal/ratelimit/
```

## 5. Observability: metrics, logs, traces, health

**Idea.** Metrics tell you *that* something is wrong and how much; logs tell you *what* happened to one request;
traces tell you *where* the time went across services. Health endpoints answer two different questions: is the
process alive (restart it if not), and can it serve right now (stop routing to it if not).

**In the code.**

- Metrics: Prometheus, labels from an allowlist, HTTP labels are route patterns (`TestHTTPLabelsAreRoutePatterns`).
  Dashboards and rules are generated by [`internal/obsgen`](../../internal/obsgen/).
- Logs: JSON to stderr with `service` and `version`; `trace_id` and `span_id` when the context has a span;
  warnings and errors limited per message per minute (`lifecycle.NewLogger` in
  [`admin.go`](../../internal/lifecycle/admin.go) calls `lifecycle.NewLoggerTo`; the handlers are in
  [`logging.go`](../../internal/lifecycle/logging.go)).
- Traces: off by default; `trace_exporter: file` writes bounded JSON lines; consumer spans *link* to producer
  spans instead of being their children ([observability: traces](../architecture/observability.md#traces)).
- Health: `lifecycle.AdminMux` serves `/healthz` (process only), `/readyz` (dependency checks, 503 if any fails)
  and optional pprof; the processor, aggregator, sink and query add `/status` (for the consumers: their partitions and each
  partition's pending, committed and failure state).

**Question.** Why do consumer spans start a new trace and link to the producing spans, instead of continuing the
producer's trace?

<details>
<summary>Expected reasoning</summary>

A consumer batch contains records from many requests. It cannot be the child of all of them, and making it the
child of one would hide the others and make that one trace arbitrarily long. A new root with bounded links (at
most 32) represents the fan-in honestly. Sampling follows the links, so a sampled request is still followed
through every stage.

</details>

**Exercise.** Read `TestLogRecordsCarryTheSpanContext` and find how it puts a span into the context and
checks the record. Then find, in `internal/lifecycle/logging.go`, the handler that adds `trace_id` and the one
that adds `suppressed`, and say in which order `NewLoggerTo` chains them.

**Verify.**

```bash
go test -count=1 -run 'TestLogRecordsCarryTheSpanContext|TestRepeatLimiterBoundsWarningsPerMessage' -v ./internal/lifecycle/
go test -count=1 -run 'TestHTTPLabelsAreRoutePatterns|TestConsumerSpanLinksBoundedAndNewRoot|TestFileExporterIsBounded' -v ./internal/telemetry/
```

## 6. Incident response

**Idea.** During an incident: stop the damage, restore service, then find the cause. Know before the incident
which actions are safe. Verify recovery with evidence, not with a quiet dashboard.

**In the code.**

- [Runbooks](../runbooks/README.md): one per alert, with diagnose, remediate and verify steps.
  `TestOperatorDocsCiteExistingCommands` and `TestRunbookLinksResolve` keep them from citing commands or links
  that do not exist.
- The failure-mode table in [SLO: failure modes](../architecture/slo.md#failure-modes) gives, per failure, the
  symptom, the data impact, the recovery and the verification.
- Verification tools: `streamforge accounting` (what happened to every event ID of a fixture),
  `streamforge analytics reconcile -strict` (projection against state), `streamforge state outbox`, and
  `streamforge dlq list` / `dlq replay` (dry run by default).

**Question.** Lag is growing on the processor and the on-call engineer proposes resetting the group's offsets to
the end "to catch up". What do you say?

<details>
<summary>Expected reasoning</summary>

No. Resetting forward skips every record between the committed offset and the end; those events were
acknowledged to clients and would never be processed. The runbook says it explicitly ("Never reset offsets
forward"). Find out *why* it lags (stuck handler, paused partitions, rebalancing loop, burst), fix that, and let
the backlog drain from Kafka. If capacity is the problem, add lanes or members up to the partition count.

</details>

**Exercise.** Pick one row of the failure-mode table, read the matching runbook, and write the incident timeline
you would expect, with the metric that changes at each step. Compare it with the matching failure study (D3 for
a crash, F for an outage).

**Verify.**

```bash
go test -count=1 -run 'TestOperatorDocsCiteExistingCommands|TestRunbookLinksResolve' -v ./cmd/streamforge/ ./internal/obsgen/
go test -count=1 -run 'TestBuildClassifiesEveryID' -v ./internal/accounting/
```
