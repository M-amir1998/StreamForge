# Slow or stalled sink

**Alert:** `StreamForgeSinkStalled`: the sink has lag but handled no record for 10 min.

**Impact.**

- The analytics projection falls behind the authoritative state. Queries with the default
  projection backend return older revisions; `backend=state` stays current.
- No revision is lost: the sink's offsets do not advance past unhandled records.

**Diagnose.**

1. Processing dashboard: sink batch failures by kind (`store`: projection database; `dlq`: dead
   letters cannot be published).
2. Storage dashboard: projection pool wait. Handler attempt latency for the sink group.
3. `streamforge analytics reconcile -config configs/local/sink.json`: `missing` and `behind`
   windows are lag; any other class is a real difference.

**Remediate.**

- Database errors: see [database failure](db-failure.md).
- DLQ failures: see [broker unavailable](broker-down.md).
- A slow projection database: check pruning (`prune` settings; `projection_prune_errors_total`) and
  the database's own load.
- Restart the sink if it is wedged. Inserts are idempotent, so a redelivered batch is harmless.

**Verify.**

- `consumer_events_total{event="handled"}` for the sink group grows again and sink lag drains.
- After the drain, `streamforge analytics reconcile -strict` exits 0.
