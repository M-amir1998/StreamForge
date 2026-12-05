# ADR 0004: Per-key order within a partition and a contiguous commit prefix

## Status

Accepted (milestone 6).

## Context

Kafka orders records per partition and commits one offset per partition. Handling a partition strictly
sequentially is simple but leaves the processor's CPU idle while it waits on the broker. Handling records
concurrently completes them out of order, and committing the highest completed offset would skip records that
are still in flight.

## Decision

- **Order guarantee:** records with the same key, within one partition, are handled in offset order. Nothing
  is claimed across keys or partitions ([partitioning](../architecture/partitioning.md)).
- **Lanes:** each partition session has `lanes` sequential workers; a record goes to lane
  `fnv32a(key) mod lanes`. Processor default 4, sink 2, aggregator 1 (required: its progress must not pass
  unapplied offsets).
- **Commit point:** the end of the longest contiguous completed prefix, computed by `tracker`
  (`internal/consumer/tracker.go`), which allows gaps in Kafka offsets. Commits are serialized and only move
  forward.
- **Retries in place**, without an attempt limit, so a failing record holds its partition's commit point.
  Record-specific failures become dead letters in the handler.
- **Repartitioning by aggregation key** in the processor, so each window has exactly one owning normalized
  partition.

## Alternatives considered

- **One sequential worker per partition.** Kept as the aggregator's mode (`lanes = 1`). For the processor,
  Study B3 found no effect of lanes at 2,000 events/s on this host, because the processor was not the
  bottleneck ([results](../benchmarks/results.md#b3-processor-lanes-4-partitions-2000-eventss)).
- **Commit the highest completed offset.** Rejected: it skips unfinished records for good.
- **Retry topics.** Rejected: they reorder records within a key ([reliability](../architecture/reliability.md#not-implemented-by-decision)).
- **A global order.** Not possible with partitions; not claimed.

## Consequences

- A poison record cannot stall a partition forever, because the handler turns it into a dead letter; an
  infrastructure outage does stall it, by design (fail closed).
- Adding partitions changes key placement; provisioning refuses it, and it is an operator migration.
- Evidence: tracker property test (random completion order), a wrapper that checks every commit in the
  runtime tests, two-member rebalance under load on the memory broker and on Kafka 4.4.

## References

- [Delivery semantics, commit prefix](../architecture/delivery-semantics.md#the-commit-prefix-rule),
  [consumer runtime](../architecture/consumer-runtime.md), [concurrency](../architecture/concurrency.md)
- franz-go v1.22.4: `DisableAutoCommit`, `BlockRebalanceOnPoll`, cooperative-sticky balancer
