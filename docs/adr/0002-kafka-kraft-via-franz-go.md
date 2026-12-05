# ADR 0002: Apache Kafka 4.4 in KRaft mode through franz-go

## Status

Accepted (milestone 5).

## Context

The pipeline needs a durable, partitioned log with consumer groups, manual offset commits and cooperative
rebalancing. The specification asked for one real broker as the mandatory integration target, no ZooKeeper,
a pure-Go Kafka client, and no compatibility claim for a broker that was not tested.

## Decision

- **Broker:** `apache/kafka:4.4.0`, a single KRaft node (combined broker and controller) in compose,
  1 GiB memory limit, 512 MiB heap, replication factor 1, automatic topic creation off.
- **Client:** franz-go v1.22.4 (`kgo`), with `kadm` v1.20.1 for provisioning and lag and `kmsg` v1.15.3
  for commit responses.
- **Producer:** `acks=all`, franz-go's idempotent producer, bounded buffer (`max_buffered_records`).
  `Produce` returns when its context ends and reports records still in flight as ambiguous.
- **Consumer:** the classic group protocol with the cooperative-sticky balancer, auto-commit disabled,
  `BlockRebalanceOnPoll`, manual commits of the contiguous prefix ([ADR 0004](0004-partition-order-and-commit-prefix.md)).
- **Topics** are provisioned explicitly with bounded retention. Provisioning is idempotent and refuses to
  change an existing topic's partition count.
- **Tests:** a deterministic in-memory broker for unit tests (murmur2 placement checked against Kafka's own
  test vectors), and integration tests against the real broker.

## Alternatives considered

- **Redpanda.** Not tested here, so not claimed compatible ([dependencies](../dependencies.md#broker-choice)).
- **KIP-848 server-side consumer groups.** franz-go v1.22 supports them, but only with range or sticky
  assignment and with a documented `STALE_MEMBER_EPOCH` commit hazard before Kafka 4.3. The classic protocol
  is what the integration tests exercise.
- **Kafka transactions (consume-transform-produce).** Not used. They would cover Kafka-to-Kafka hops only,
  not the PostgreSQL state or the projection ([ADR 0003](0003-at-least-once-with-idempotent-effects.md)).
- **A broker with ZooKeeper.** Excluded by the specification; Kafka 4.x has no ZooKeeper mode.

## Consequences

- One broker, RF=1: no broker high availability. Failure study F shows recovery after a Kafka outage, not
  availability during it ([failure results](../benchmarks/failure-results.md#f-broker-and-database-outage)).
- Listeners are PLAINTEXT without SASL or ACLs ([threat model](../security/threat-model.md#non-goals-and-unmitigated-risks)).
- Study F found that `Produce` waited past its deadline for callbacks of records sent to a vanished broker;
  it now returns at the context's end with those records marked ambiguous.

## References

- `go.mod`: `github.com/twmb/franz-go` v1.22.4, `pkg/kadm` v1.20.1, `pkg/kmsg` v1.15.3
- `compose.yaml`: `apache/kafka:4.4.0`
- [Local stack](../development/local-stack.md), [partitioning](../architecture/partitioning.md),
  [consumer runtime](../architecture/consumer-runtime.md)
