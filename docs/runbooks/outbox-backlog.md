# Outbox backlog

**Alerts:**

- `StreamForgeOutboxBacklog`: the oldest unpublished window revision is older than 2 min;
- `StreamForgeOutboxParked`: the broker refused rows permanently.

**Impact.**

- The state is correct, but revisions do not reach the projection. Freshness degrades.
- When a partition's unpublished rows reach `max_pending_outbox`, the aggregator refuses that
  partition's batches (`aggregator_errors_total{kind="outbox_full"}`). The partition pauses rather
  than dropping results, and its input lag grows.

**Diagnose.**

1. `streamforge state outbox -config configs/local/aggregator.json`: pending, parked and oldest age
   per partition.
2. Storage dashboard: relay rows (`claimed`, `published`, `parked`) and relay errors by kind
   (`produce`: broker; `mark`/`store`: database).
3. Is the relay enabled (`relay.enabled`) in some running aggregator?

**Remediate.**

- Broker or database down: see [broker unavailable](broker-down.md) or
  [database failure](db-failure.md). The relay catches up by itself.
- **Parked rows.** The broker refused the record as too large. Inspect them in `sf_outbox`
  (`parked_at IS NOT NULL`, `last_error`). A parked row stays counted and blocks nothing else; the
  operator decides how to handle it. There is no command that republishes parked rows. See
  [outbox](../architecture/outbox.md).

**Verify.** `streamforge_outbox_oldest_pending_seconds` falls under the threshold and
`streamforge_outbox_pending_rows` drains.
