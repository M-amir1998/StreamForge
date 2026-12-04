# Local stack

`compose.yaml` runs the services StreamForge needs on one machine. It is a development setup:
a single broker with replication factor 1, plaintext listeners and no authentication on the broker.
It is not a production topology.

## Profiles

| Profile | Services | Added in |
|---------|----------|----------|
| `core` | Kafka 4.4.0 (KRaft, combined broker + controller) | milestone 5 |

PostgreSQL, ClickHouse and the observability stack join in later milestones as separate profiles,
so a contributor can run only what a task needs.

## Network exposure

Every published port binds to `127.0.0.1`. Host clients use `127.0.0.1:${SF_KAFKA_HOST_PORT:-9092}`;
containers on the compose network use `kafka:19093`. Nothing listens on a public interface, and the
compose file does not change host firewall settings.

## Resource and disk bounds

| Bound | Value | Why |
|-------|-------|-----|
| container memory | 1 GiB (`mem_limit`), heap 512 MiB | Kafka used ≈ 530 MiB during the integration tests |
| CPU | 2 cores | leaves room for services and benchmarks on a 12-thread laptop |
| default segment size | 8 MiB (`log.segment.bytes`) | byte retention deletes whole segments only |
| default retention | 32 MiB per partition, 72 h | bounds topics created without explicit config (tests) |
| `__consumer_offsets` | 4 partitions, 8 MiB segments | the default 50 × 100 MiB is out of proportion here |
| index files | 1 MiB max | the default preallocates 10 MiB per segment index |
| auto topic creation | disabled | topics are provisioned from `internal/topics` specs only |
| container logs | json-file, 2 × 10 MiB | |

StreamForge topics carry their own retention (see `internal/topics.Local`): the worst case for all
application topics with 4 partitions is ≈ 592 MiB, because Kafka keeps at most `retention.bytes`
plus the active segment per partition.

## Volumes and cleanup

Data lives in the named volume `<project>_kafka-data`.
`docker compose --profile core down` keeps it; `down -v` deletes only this project's volumes.
The integration script uses its own project name (`streamforge-it`) and port (19092), so it never
touches a developer's running stack, and it always removes its volume on exit.
Never use `docker system prune` or `docker volume prune` for this project: they affect unrelated
containers and data.

## Consumer-group protocol

The Kafka adapter uses the classic group protocol with the cooperative-sticky balancer and manual
commits. The classic `OffsetCommit` request validates the member ID and generation but not
partition ownership, so the adapter tracks its assignment and refuses commits for partitions it does
not own (`broker.ErrNotOwner`). Commit failures caused by a new generation map to
`broker.ErrStaleGeneration`.
