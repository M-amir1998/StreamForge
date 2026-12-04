# Replay and event accounting

Two operator tools close the loop on events that did not make it through the pipeline:

- `streamforge dlq list | replay` lists dead letters and replays them under control;
- `streamforge accounting` reports what happened to every event ID of a finite fixture.

Both read Kafka without a consumer group (start to end offsets taken when the command starts,
`broker.ReadTopic`). They commit nothing and never change any consumer group's offsets.

## Authorization

Both commands need an **admin** token:

- the hash is in the token file (`-tokens`, `SF_TOKENS_FILE`);
- the token itself is in a file (`-token-file`, `SF_ADMIN_TOKEN_FILE`), never a flag, never printed.

The token is bound to one tenant, and every dead letter listed, planned or replayed belongs to it.
`-tenant` may only repeat that tenant. A query-scoped token is refused.

## Listing

```text
streamforge dlq list -config configs/local/processor.json [-stage aggregator] [-reason-code late_event] \
  [-type infra.health] [-ids a,b] [-from t] [-to t] [-max-records 1000] [-max-bytes 16777216]
```

- **Output.** One JSON line of metadata per dead letter: coordinates, stage, processing version,
  reason, bounded error detail, attempts, first and last failure, replay ID and lineage, original
  size. Originals are never printed.
- **Bounds.** The scan stops at `-max-records` matches or before the matched originals exceed
  `-max-bytes`. It then says so ("limit reached: more records may match").
- **Quarantine.** `-quarantine` lists the restricted quarantine topic. Those records have no
  trustworthy tenant: metadata only, never replayable.

## Replay

```text
streamforge dlq replay [filters]                                  # dry run: prints the plan, publishes nothing
streamforge dlq replay [filters] -execute -reason "schema fix v1.3 deployed"
```

| Dead letter of | Original | Replayed to | Key |
|----------------|----------|-------------|-----|
| processor (`invalid_payload`, `unknown_schema_version`, …) | raw envelope | `sf.raw.v1` | the envelope's partition key |
| aggregator (`future_event_time`, `late_event`, `state_rejected`, …) | normalized record | `sf.normalized.v1` | tenant \| aggregation key, as the processor keys it |
| analytics sink | aggregate record | not replayed (`stage_not_replayable`): aggregates are rebuilt from the authoritative state | — |
| quarantine | undecodable bytes | not replayed (`quarantine_not_replayable`) | — |

Other entries are skipped and reported:

- `original_unavailable`: the original was truncated;
- `original_undecodable`;
- `tenant_mismatch`: the original belongs to another tenant than the dead letter says;
- `repeated_dead_letter`: the same event failed again after an earlier replay. It is replayed once,
  from its latest occurrence.

**Identity and deduplication.** A replayed record is the original record: same tenant and event ID,
same normalized ID. Two cases:

- if the event was never applied, the aggregator applies it now;
- if it was (or another replay got there first), the inbox records a duplicate.

A dead letter replayed twice is therefore counted once (`TestReplayAppliesDeadLettersExactlyOnce`).
Reprocessing **under new rules** (another window definition or transform version) is not a replay. It
is a new aggregation stage (`state_stage`, a new namespace with its own inbox and windows), compared
with the old one before switching readers.

**Replay attempt IDs.** Each execution has its own ID (`rp-<UTC time>-<16 hex>`):

- it travels in the `sf-replay-id` header;
- the earlier IDs of the record travel in `sf-replay-lineage` (up to 8, oldest first);
- the processor and the aggregator copy both into any new dead letter (`replay_id`, `replay_lineage`),
  so a record that fails again keeps its history.

**Audit.** Execution requires `-reason` (8..512 characters) and writes to `sf.audit.v1`:

- an `intent` record (actor, tenant, reason, filter, planned and skipped counts) before anything is
  replayed. Without its acknowledgement nothing is published;
- a `result` record afterwards (replayed, failed, first error).

**Failure.** A failed produce may still have been written (ambiguous outcome). Running the same
replay again is safe because the inbox deduplicates.

**What replay never does:**

- reset or move consumer group offsets;
- write to any topic other than the stage's own input;
- cross tenants;
- run without a dry run being the default.

## Accounting report

`streamforge accounting` answers "what happened to each event I sent?" for a finite fixture:

```text
streamforge send -events 1000 -outcomes tmp/outcomes.jsonl          # the client records every final outcome
streamforge accounting -outcomes tmp/outcomes.jsonl -config configs/local/processor.json \
  -state-config configs/local/aggregator.json -settle 60s [-strict]
```

**Input.** The client's outcome file, one line per attempt: `{"event_id","outcome","code"}` with
outcome `accepted`, `rejected` or `unknown`. A batch whose call failed is written as `unknown` for
every event in it. An ID's attempts merge as follows:

- accepted if any attempt was accepted;
- otherwise unknown if any was unknown;
- otherwise rejected.

Extra attempts are counted as `duplicate_attempts`.

**Cutoff and settle time.** The tool polls the processor's and the aggregator's consumer lag until
it is zero, or until `-settle` expires. That moment is the **observation cutoff**. It then looks up
every ID:

- in the authoritative inbox (applied, conflicting);
- in the tenant's dead letters (bounded scan; `dlq_scan_limited` if the bound was hit);
- and counts the tenant's windows (latest revisions, final or not).

| Client said | Found | Class |
|-------------|-------|-------|
| accepted | applied | `processed` |
| accepted | dead letter | `dead_lettered` (terminal; replayable as above) |
| accepted | nothing, lag > 0 or unknown at the cutoff | `pending` |
| accepted | nothing, no lag at the cutoff | `unaccounted` |
| rejected | nothing | `rejected` (refused at admission) |
| rejected | applied or dead letter | `rejected_but_found` (anomaly) |
| unknown | applied / dead letter / nothing | `unknown_processed` / `unknown_dead_lettered` / `unknown_not_found` |

**Claims.** Zero loss is claimed for the fixture only if no accepted ID is `pending` or `unaccounted`
and no anomaly was found. Otherwise the statement says why:

- `unaccounted` means loss, or a FILTERED event. The processor counts filtered events but does not
  record their IDs. The default pipeline has no filters.
- `pending` makes no claim: settle longer.

**Exit status:**

- exit 1 for `unaccounted` or anomalies;
- with `-strict`, also exit 1 for `pending`.

The report is deterministic: IDs are sorted, examples are the first 10 of each class, and the same
fixture against the same stored state gives the same report. Lookups start at the cutoff; an event
applied while they run is reported as processed.

**Limitations.**

- Finite fixtures only, up to 1 000 000 attempts. There is no streaming hash method.
- The lag is per consumer group, not per tenant, so another tenant's backlog delays the settle.

## Evidence

- `internal/replay`:
  - filters and bounds;
  - plan targets and every refusal, including repeated dead letters;
  - no replay without an acknowledged intent audit, a reason, or the right tenant;
  - replay headers and lineage.
- `internal/e2e` `TestReplayAppliesDeadLettersExactlyOnce`:
  - the aggregator's clock is 25 hours behind and all 120 events are dead-lettered `future_event_time`;
  - after the clock is corrected, a per-tenant replay applies every event once and the windows equal
    the oracle;
  - a second replay of the same dead letters gives 120 duplicates and changes no revision;
  - no offset moved backwards;
  - 8 audit records (intent and result per execution).
- `cmd/streamforge` `TestDLQCommand` (Kafka):
  - listing is tenant-scoped and needs the admin scope;
  - the dry run publishes nothing;
  - execution without a reason is a usage error;
  - execution republishes the 3 dead letters to `sf.raw.v1` with the printed replay ID;
  - the audit topic holds its intent and result.
- `internal/accounting`:
  - every class, retries merged, unknown lag treated as lag;
  - the settle loop;
  - mutation check: treating unknown lag (-1) as drained fails the tests.
- Real services (`TestIngestProcessorAggregatorKafkaPostgres`): the 60 client attempts (30 IDs
  submitted twice) settle with zero lag, and all 30 IDs are `processed` with 30 duplicate attempts:
  "zero loss for this fixture: every accepted ID (30) was processed (30) or dead-lettered (0) by the
  cutoff".
