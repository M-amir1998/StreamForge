# Backpressure, retries and dead letters

This document covers how StreamForge behaves when it is overloaded or something fails, and where
data is durable at each step.

## Where data is durable

| Stage | Durable? | Notes |
|-------|----------|-------|
| Client before a 202/200 | no | the client keeps the event and retries with the **same** `event_id` |
| Ingest request in flight | no (volatile) | bounded by `max_in_flight`; a crash before the broker ack yields `outcome_unknown`/no response, and the client retries |
| `sf.raw.v1` after broker ack (acks=all) | yes | single broker locally (RF=1): durable on that broker's disk, no replica |
| Processor queues (per-partition lanes) | no (volatile) | bounded by watermarks; lost on crash and re-read from the committed offset |
| Normalized / DLQ / quarantine effect after ack | yes | written **before** the input offset commits |
| Committed consumer offset | yes | only ever covers inputs whose effects were acknowledged |

An accepted event is never only in process memory after the gateway answers 202. After that point
it is either in the raw topic or, if the outcome was unknown, the client still holds it and
retries.

## The backpressure chain

```
client ──▶ admission ──▶ raw topic ──▶ consumer poll ──▶ lanes ──▶ effect publish
            │ in-flight        │ (backlog     │ pause at high   │ handler retries in
            │ rate limit       │  lives here)  │ watermark,      │ place, partition stays
            │ producer buffer  │              │ resume at low   │ paused (fail closed)
            ▼ 429 + Retry-After             ▼                 ▼
```

1. **Admission (ingest)**. Each check rejects immediately and never queues:
   - **in-flight requests** above `max_in_flight` → `overloaded`;
   - **per-tenant and global token buckets** → `rate_limited`;
   - **producer buffer** above 90 % of `max_buffered_records` → `overloaded`. This check runs
     before the rate limiter so it doesn't spend tokens.

   All three answer HTTP 429 / gRPC `RESOURCE_EXHAUSTED` with `Retry-After`. They're counted
   separately (`rate_limited`, `overloaded`, `backpressured`), and none of them count as accepted.
2. **Broker**. When processing is slower than admission, the backlog grows as consumer lag in
   the raw topic, which is durable and bounded by topic retention. It does not grow in process
   memory.
3. **Consumer**. A partition is paused once its pending records reach `high_watermark` and resumed
   at `low_watermark`. The poll loop keeps polling, so the member stays in its group. Memory per
   partition is bounded by `high_watermark + max_poll` records.
4. **Handler**. A failing handler is retried in place. Its partition fills up and pauses, and its
   commit point stays where it is. Other partitions keep flowing.

Process memory therefore has a fixed bound. Sustained overload ends up as either rejections at the
edge or lag in the broker, and both are observable.

## Error classification

| Where | Error | Class | Behavior |
|-------|-------|-------|----------|
| ingest | validation / schema / time policy | permanent | per-event `rejected` with code; never published |
| ingest | auth / scope | permanent | 401/403 |
| ingest | in-flight, rate, producer buffer | transient | 429 + Retry-After |
| ingest | broker definitely did not write (unknown topic, auth) | transient for the client | `broker_unavailable`, retryable |
| ingest | timeout / retries exhausted / cancelled after send | **unknown outcome** | `outcome_unknown` (504); retry with the same ID; downstream deduplicates |
| processor | malformed record, unknown schema, invalid payload | permanent, record-specific | DLQ (tenant known) or quarantine (no trustworthy tenant), then commit |
| processor | broker refuses the effect permanently (too large) | permanent, record-specific | dead letter `output_rejected`; if the dead letter is itself too large, it is republished without the embedded original |
| processor | broker unavailable, timeout, ambiguous ack, DLQ unavailable | transient, infrastructure | **fail closed**: not reported handled; retried in place with full-jitter backoff; partition pauses; never skipped |
| runtime | commit stale generation / rebalance in progress | expected during rebalances | retried on the next tick or committed by the revoke path |
| runtime | ownership lost (session expired) | lost | abandon without commit; the next owner redoes the work |

Retries:

- **Client SDK**: bounded exponential backoff with full jitter. It honours `Retry-After` and
  retries only transient and unknown outcomes, always with the same event IDs.
- **Producer**: franz-go's idempotent producer retries inside one session without creating
  duplicates.
- **Runtime**: retries in place with capped backoff and no attempt limit.

The runtime has no attempt limit on purpose. Its failures are infrastructure failures, and an
attempt limit would turn a DLQ or broker outage into mass dead-lettering. Record-specific failures
never reach the runtime as errors, because the processor converts them to dead letters.
Retrying in place keeps per-key order. StreamForge has no retry topics, since they would reorder
records within a key.

## Dead-letter records

`internal/dlq.Record` carries:
- the original event identity (`tenant_id`, `event_id`, type and schema version);
- the source topic, partition and offset;
- the stage and processing version;
- the reason code and a bounded error detail (512 bytes);
- the attempt count, plus first and last failure times;
- replay lineage;
- the original record, bounded and marked truncated when cut.

Tokens never enter envelopes, so dead letters contain no credentials.

`attempts` is the runtime handler attempt in which the dead letter was written. It is above 1 when
the record's batch had to be retried, for example during a DLQ outage.

A dead letter must be acknowledged before the failed input's offset is committed. If the DLQ topic
is unavailable, the partition fails closed: it stops, pauses and retries, and the status endpoint
reports it.

Records without a trustworthy tenant go to the restricted quarantine topic and are never attributed
to a tenant.

## Observability

- `GET /status` on the processor's admin port shows, per partition: pending records, oldest pending
  age, paused, committed and committable offsets, `failing_since`, attempts and last error. It also
  shows runtime and processor counters.
- The ingest service counts accepted, rejected, unknown, rate-limited, overloaded and backpressured
  requests. Prometheus metrics and alerts arrive in milestone 13.

## Evidence (synthetic in-process, `internal/e2e`)

These tests run on the in-memory broker. They check behavior and are not performance claims.

| Test | Shows |
|------|-------|
| `TestOverloadIsBoundedAndRecovers` | 8 clients for 0.7 s against a 20k/s tenant limit and a deliberately slow sink. A run on the development laptop: 16,000 accepted; ~6,000 requests rejected with Retry-After; max pending per partition 249 (bound 250); max broker lag ≈ 10,300; lag drained in ≈ 2.5 s. Accepted = processed exactly. |
| `TestCrashPoints/before_effect` | crash before the effect write: the takeover writes it once; nothing lost |
| `TestCrashPoints/after_effect_before_commit` | effect written, crash before commit: the takeover writes it again (expected duplicate, same normalized ID); nothing lost |
| `TestCrashAfterCommit` | crash after commit: no reprocessing of committed input |
| `TestDLQOutageFailsClosedWithoutHotLoop` | during a DLQ outage the commit point never passes the failing record; retries stay paced; after recovery each bad record has exactly one dead letter |
| `TestShutdownUnderStalledSinkLeaksNothing` | shutdown with every partition paused and the sink stalled completes within the drain bound; no goroutine leak |

## Not implemented (by decision)

- **Fair tenant scheduling** (round robin or deficit round robin) across tenants inside one
  partition. Ordering is per key within a partition, and admission-time per-tenant rate limits
  already bound each tenant's share. A scheduler would need its own starvation tests, and the spec
  lists it as optional.
- **Retry topics.** They would reorder records within a key. In-place retry is the policy.
