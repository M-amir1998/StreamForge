# Partitioning and ordering

## Keys

| Topic | Key | Ordering guaranteed for |
|-------|-----|-------------------------|
| `sf.raw.v1` | `partition_key` (default `tenant/source_id`) | events of one (tenant, partition key) |
| `sf.normalized.v1` | `tenant|event_type|entity` (aggregation key) | events of one aggregation group |
| `sf.aggregate.v1` | `tenant|aggregation_key` | all revisions of one window (and of the group's other windows) |
| `sf.dlq.v1` | `tenant/event_id` | — |
| `sf.quarantine.v1` | `quarantine/topic/partition/offset` | — |

Ordering is **per partition only**. There is no global order across partitions, and none is claimed.

## Repartitioning for aggregation

Raw events are keyed by source, but windows are keyed by aggregation group. The processor therefore re-keys its
output: the normalized topic is partitioned by `(tenant, event_type, entity)`, so every window of an aggregation group
lives in exactly one normalized partition and is owned by exactly one aggregator at a time. Ingestion key and
aggregation key are deliberately different.

## Key → partition mapping

`partition = (murmur2(key) & 0x7fffffff) % partitions` — Kafka's default partitioner. The in-memory broker implements
the same function (`internal/broker/partition.go`) and is tested against the vectors from Apache Kafka's own test
suite, so key placement in unit tests matches a real broker.

## Changing partition counts

Adding partitions changes `% partitions` for most keys. Records of one key produced before and after the change land
in different partitions, so per-key ordering across the change is lost, and window ownership moves. StreamForge
never repartitions implicitly: topic provisioning refuses to change an existing topic's partition count. Increasing
partitions is an operator migration (drain, create a new versioned topic, switch producers).
