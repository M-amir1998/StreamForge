# ADR 0008: Bounded admission that rejects instead of queueing

## Status

Accepted (milestones 4 and 7).

## Context

When clients send faster than the pipeline processes, the excess must go somewhere. An unbounded in-process
queue hides the problem until memory runs out, and anything held only in memory is lost in a crash.

## Decision

- **The gateway rejects, it never queues.** In order: an in-flight bound (`max_in_flight` 256, a
  non-blocking semaphore), the producer buffer (reject above 90 % of `max_buffered_records`), then per-tenant
  and global token buckets. Each answers 429 (gRPC `RESOURCE_EXHAUSTED`) with `Retry-After`.
- **Bounded inputs:** body 68 KiB, batch 4 MiB / 500 events, gRPC message 4 MiB, server timeouts.
- **Backlog lives in Kafka**, which is durable and bounded by retention, not in process memory.
- **Consumers pause and resume** partitions at high and low watermarks of pending records; memory per
  partition is bounded by `high_watermark + max_poll`. The poll loop keeps polling, so the member stays in
  its group.
- **Downstream stalls fail closed.** A full outbox (`max_pending_outbox`), an open-window limit or an
  unavailable dependency stalls the partition with an explicit error; nothing is dropped.

## Alternatives considered

- **Queue requests at the gateway.** Rejected: volatile and unbounded; a 202 must mean the broker has it.
- **Drop data at a full queue.** Rejected: silent loss of accepted events.
- **Retry topics or an attempt limit in the consumer.** Rejected: retry topics reorder records within a key,
  and an attempt limit would turn a broker or DLQ outage into mass dead-lettering
  ([reliability](../architecture/reliability.md#error-classification)).
- **Fair tenant scheduling inside partitions.** Not implemented: admission-time per-tenant limits bound each
  tenant's share, and a scheduler would need its own starvation tests.

## Consequences

- Overload is visible as rejections at the edge or as consumer lag, both measured.
- Synthetic in-process test `TestOverloadIsBoundedAndRecovers`: maximum pending per partition 249 against a
  bound of 250; accepted equals processed ([reliability](../architecture/reliability.md#evidence-synthetic-in-process-internale2e)).
- Failure study C (real stack, bursts over the tenant limit, a slow aggregator, the sink stopped): queues
  within bounds, memory at most 81 MiB, zero loss ([PROJECT_STATUS](../../PROJECT_STATUS.md#validation-evidence-milestone-15)).
- Rate limits are process-local: N gateways admit N times the global rate.

## References

- `internal/ingress/service.go` (`Submit`), `internal/ratelimit`, `internal/consumer/runtime.go` (`flowControl`)
- [Reliability](../architecture/reliability.md), [concurrency](../architecture/concurrency.md#bounded-queues),
  [ingestion](../architecture/ingestion.md#bounds)
