# Dead letters

**Alerts:**

- `StreamForgeDeadLetterRate`: more than 0.1 records/s go to the DLQ or quarantine for 10 min;
- `StreamForgeDeadLetterPublishFailing`: a stage cannot publish dead letters.

**Impact.**

- A dead-lettered event is not in the aggregates until it is replayed. It is not lost: its original
  is in the DLQ record, unless the record was truncated.
- When the DLQ cannot be written, the stage fails closed. It retries the batch and does not commit
  past it.

**Diagnose.**

1. Processing dashboard, "Dead-lettered and quarantined" by stage and outcome.
2. `streamforge dlq list -config configs/local/processor.json [-stage aggregator] [-reason-code ...]`
   (admin token) lists metadata, never payloads. Group by `reason_code`:
   - `invalid_payload`, `unknown_schema_version`: a producer or schema problem;
   - `future_event_time`: client clocks ahead of `max_future_skew`;
   - `late_event`: events behind the watermark beyond `allowed_lateness`;
   - `identity_conflict`: the same `event_id` was sent with different content.
3. Quarantine (`-quarantine`) holds undecodable records with no trustworthy tenant. They are
   metadata only and never replayable.

**Remediate.**

- Fix the cause: the producer, the schema, the clocks or the lateness policy.
  Changing the window definition needs a new `state_stage`.
- Then replay: `streamforge dlq replay [filters]` prints the plan (a dry run). Run it again with
  `-execute -reason "<why>"`. Replays are deduplicated by the inbox, so running one twice is safe.
- Publish failures: see [broker unavailable](broker-down.md).

**Verify.** The dead-letter rate falls. After a replay, `streamforge dlq list` shows the replay ID
in the lineage of any record that failed again. `streamforge accounting` on a fixture shows those
IDs as processed.
