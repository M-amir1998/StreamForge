# High error rate

**Alerts:**

- `StreamForgeAPIErrorRate`: over 5% of an API's requests answer 5xx for 5 min;
- `StreamForgeHandlerFailing`: a consumer partition keeps failing and its oldest record is older
  than 5 min.

**Impact.**

- API: clients retry. Ingest 503 and 504 are retryable by design.
- Handler: the failing partition stops committing (fail closed). Records behind the failure wait;
  other partitions continue.

**Diagnose.**

1. **API.** Pipeline Overview: requests by route and code.
   - Ingest 503 (`broker_unavailable`) and 504 (`outcome_unknown`) come from the broker: see
     [broker unavailable](broker-down.md).
   - 500 comes from the service: read its `ERROR` logs.
   - Query `backend_error`: see [database failure](db-failure.md).
2. **Handler.** `/status` of the stage lists partitions with their state. Logs show
   `handler failed; retrying` with the partition, offset, attempt and error, and its `trace_id`. With
   tracing enabled, that trace's `<stage> process` span has the error and links to the spans that
   produced the batch.
3. Processing dashboard: batch failures by kind name the dependency.

**Remediate.** Restore the failing dependency. A record that can never succeed is not retried
forever: invalid input is dead-lettered by the stage. A handler that keeps failing therefore
points to a dependency, not a poison record.

**Verify.** `consumer_partitions{state="failing"}` returns to 0, oldest queued age falls, and 5xx
stop.
