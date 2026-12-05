# Broker unavailable

**Alerts:**

- `StreamForgeBrokerUnavailable`: every produce of a service failed or was ambiguous for 2 min;
- `StreamForgeIngestAvailabilityFastBurn` / `SlowBurn`: unavailable or ambiguous ingest outcomes
  burn the example availability budget ([SLOs](../architecture/slo.md));
- `StreamForgeConsumerLagUnknown`: offsets cannot be read.

**Impact.** No accepted event is lost:

- ingest answers `503 broker_unavailable` (retryable: the write did not happen) or
  `504 outcome_unknown` (it may have happened). The client retries with the same `event_id`, and a
  duplicate is counted once by the aggregator's inbox;
- processor, aggregator and sink cannot publish their effects (or dead letters), so their batches
  retry and their offsets do not advance (fail closed);
- the relay cannot publish window revisions, so the outbox grows ([outbox backlog](outbox-backlog.md)).

**Diagnose.**

1. Pipeline Overview: `streamforge_ingest_events_total` by outcome. Stream Health: produced records by
   outcome, produce latency, lag known.
2. Broker health: `docker compose ps kafka` for the local stack, and the broker's own log.
3. Is the broker's disk full? See [disk reserve](disk-reserve.md).

**Remediate.** Restore the broker (restart the container, free its disk). The services reconnect by
themselves; no restart is needed. Clients with `unknown` outcomes must resend those events with the
same IDs. The sample client does it (`streamforge send`).

**Verify.**

- Produce outcome `ok` resumes and `streamforge_consumer_lag_known` returns to 1.
- Lag drains.
- For a finite synthetic fixture, `streamforge accounting -outcomes <file> ... -strict` reports zero
  loss after the drain ([replay and accounting](../architecture/replay.md)).
