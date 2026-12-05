# ADR 0007: Event-time watermarks per partition and tenant, explicit lateness

## Status

Accepted (milestone 9). Amended in documentation after failure study E (milestone 15): the lateness bound
must exceed the longest upstream stall.

## Context

Events arrive out of order: producers batch, retry and replay, and the processor re-keys records from
several raw partitions into one aggregation stream. Window results must not depend on arrival order or on
batch boundaries, and a window must eventually stop changing.

## Decision

- **Windows:** half-open `[start, start + size)`, epoch-aligned in UTC. Tumbling and sliding, at most 60
  windows per event ([event time](../architecture/event-time.md#window-boundaries)).
- **Watermark per stream**, where a stream is (stage, input partition, tenant):
  `max applied event time - out_of_order`, persisted, never decreasing.
- **Status:** open, closed (watermark past the end, late updates still allowed) and final (watermark past
  `end + allowed_lateness`, or an explicit end of input).
- **Late policy:** an event whose windows are all final is not applied; it is dead-lettered as `late_event`.
- **Revisions from content:** `count` while provisional, `count + 1` once final.
- **Future event times** beyond `now + max_future_skew` are dead-lettered before they can move a watermark.
- **Finite inputs** are closed explicitly with `streamforge state end-of-input`, never by a wall-clock timer.
- The stage definition is immutable; a new definition is a new stage and consumer group.

## Alternatives considered

- **A group-wide minimum watermark.** Rejected: members would wait on each other's partitions
  ([state](../architecture/state.md#event-time-watermarks-and-late-data)).
- **One watermark per partition for all tenants.** Rejected: one tenant's clock or backfill would make another
  tenant's events late.
- **A wall-clock idle timeout.** Rejected: results would depend on processing speed and outages.
- **Judging a whole batch against the watermark at its start.** Rejected: results would depend on batch size.
  A mutation doing this fails the contract and end-to-end tests.
- **Float accumulators.** Rejected: sums would depend on order. Values are fixed point with 6 decimals.

## Consequences

- Results are independent of batch boundaries (contract case with batch sizes 1, 7, 100 and the whole
  stream on both stores).
- Idle streams keep windows open until they send again or end of input is declared.
- Study E: with a 15 s bound and a 15.8 s stall of one raw partition, 132 on-time events were judged late. No
  event was lost, but E failed its oracle. The rule `out_of_order + allowed_lateness > longest upstream stall`
  is now documented; the defaults (10 s + 1 min) leave about 55 s of margin against a 15 s session timeout
  ([failure results](../benchmarks/failure-results.md#e-rebalance)).

## References

- `internal/window/window.go`, `internal/state` (`MakePlan`)
- [Event time](../architecture/event-time.md), [state](../architecture/state.md#event-time-watermarks-and-late-data)
