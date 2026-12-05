# Restore and replay

A procedure, not an alert: use it after the state database was restored from a backup, or after
the cause of dead letters was fixed.

## After a state database restore

A restored backup is older than the Kafka committed offsets. Resuming from those offsets would skip
every event between the backup and the restore.

1. Stop every aggregator of the stage.
2. Restore the dump ([state: backup and restore](../architecture/state.md)).
3. Read each partition's resume point: `SELECT partition, next_offset FROM sf_partition_progress
   WHERE stage = '<state_stage>'`.
4. Reset the aggregator's consumer group to those offsets with Kafka's own tool, per partition:
   `kafka-consumer-groups.sh --bootstrap-server <broker> --group <group> --topic sf.normalized.v1:<partition>
   --reset-offsets --to-offset <next_offset> --execute`. StreamForge does not automate this step.
5. Start the aggregators. Events after the backup are re-read within topic retention, and the inbox
   makes any overlap harmless.
6. The projection may now be **ahead** of the state. `streamforge analytics reconcile` reports this
   as `ahead`, a difference lag cannot explain. The relay republishes the windows the state changes
   from here on.

Events older than the topic's retention at the time of the restore are lost from the state. This is
the documented limit of a single-node broker and database.

## After fixing the cause of dead letters

1. `streamforge dlq list` with filters for the affected stage and reason.
2. `streamforge dlq replay` with the same filters prints the plan. Check the planned and skipped
   counts.
3. `streamforge dlq replay ... -execute -reason "<why>"` writes an audit intent, replays, then
   writes the result.
4. Verify with `streamforge accounting` on the fixture, or with the aggregator's `applied` counter.

See [replay and accounting](../architecture/replay.md).
