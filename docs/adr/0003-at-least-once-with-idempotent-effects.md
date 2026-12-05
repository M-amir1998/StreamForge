# ADR 0003: At-least-once delivery with idempotent durable effects

## Status

Accepted (milestones 3 to 11).

## Context

Every hop can fail after doing its work and before recording that it did: a gateway whose acknowledgement
times out, a consumer that dies after its effect and before its offset commit, a relay that dies after the
broker acknowledged and before marking the row. A pipeline either loses those records, or redelivers them and
must make the redelivery harmless.

## Decision

- **Default delivery is at least once** on every hop. A record's offset is committed only after its effect
  is durable. Ambiguous outcomes (`outcome_unknown`, ambiguous produce, unknown `COMMIT`) are retried with
  the same identity, never treated as success or failure.
- **Effects are idempotent by identity:**
  - events carry a producer-assigned `event_id` that is reused on retry; identity is `(tenant, event_id)`;
  - normalized records get IDs derived from that identity and the transform version;
  - the aggregator's inbox applies each `(tenant, stage, event_id)` once, in the same transaction as the
    window update;
  - window revisions are derived from content, so a republished revision is byte-identical; the projection
    stores it once and queries pick the latest.
- **The claim is stated narrowly:** no end-to-end exactly-once; three separate commits (state, offsets,
  projection) that are never atomic together ([delivery semantics](../architecture/delivery-semantics.md)).

## Alternatives considered

- **At-most-once** (commit before the effect). Rejected: an accepted event could be lost.
- **Kafka transactions.** They make consume-transform-produce atomic within Kafka only. The specification
  warns not to extend that guarantee to external sinks, and the durable effect here is a PostgreSQL write.
- **Deduplication with a TTL cache.** Rejected: a TTL is not unlimited deduplication. The inbox keeps every
  identity; its retention is an open item, tied to the replay horizon.
- **Detect duplicates downstream only** (in the projection). Rejected: the window totals themselves must not
  double count.

## Consequences

- Topics contain duplicates, and every consumer must tolerate them. Dead letters are at least once.
- The inbox grows with the number of distinct identities; no retention exists yet
  ([storage model](../architecture/storage-model.md#retention-and-pruning)).
- Clients must persist `event_id` before the first send.
- Evidence: crash-point tests, the state contract suite on two stores, and failure studies D1 to D3 and F,
  where accounting found every accepted event processed or dead-lettered
  ([failure results](../benchmarks/failure-results.md#summary)).

## References

- [Delivery semantics](../architecture/delivery-semantics.md), [state](../architecture/state.md#delivery-semantics),
  [outbox](../architecture/outbox.md#delivery-guarantee), [data contracts](../architecture/data-contracts.md#derived-identifiers)
- franz-go v1.22.4 (idempotent producer), pgx v5.13.0, PostgreSQL 18.7
