# Consumer lag

**Alerts:** `StreamForgeConsumerLagHigh` (more than 10000 records behind for 10 min),
`StreamForgeProcessingLatencyHigh` (p95 ingest-to-commit above the example 30 s objective).

**Impact.** None on correctness: the backlog waits in Kafka. Results are late, and the backlog is
lost if it outlives topic retention.

**Diagnose.** Stream Health and Processing dashboards, for the lagging `group`:

1. **Handling nothing?** `consumer_events_total{event="handled"}` rate 0 means the group is stuck,
   not slow. Partitions in state `failing` mean a batch keeps failing: see
   [high error rate](high-error-rate.md).
2. **Paused?** `consumer_partitions{state="paused"}` means queues reached `consumer.high_watermark`
   because handling is slower than fetching.
3. **Slow handling?** Handler attempt latency p95/p99. The aggregator's and the sink's include their
   database transaction: check pool wait ([database](db-failure.md)).
4. **Rebalancing?** Rebalance events (`assigned`, `revoked`, `lost`) in a loop mean members join
   and leave. Check `broker.session_timeout` and `broker.rebalance_timeout` against
   `consumer.drain_timeout`: draining must fit inside the rebalance timeout.
5. **Burst?** Compare the ingest accepted rate with the stage's handled rate.

**Remediate.**

- Remove the cause found above.
- Throughput per member grows with `consumer.lanes` and `consumer.max_batch`, keeping per-key order.
  More members help only up to the number of partitions. Partition counts are never changed in place:
  the aggregation key's ownership depends on them ([partitioning](../architecture/partitioning.md)).
- Never reset offsets forward to "catch up". That skips events.

**Verify.** The Lag drain panel is negative until lag is back near 0. The p95 ingest-to-commit
latency returns under the objective.
