# Exercise 10: trace a failed event

**Goal.** Follow one failed event from admission to its dead letter, explain why its offset could be
committed without losing it, and use the operator tools to find it, account for it and replay it.

## Part A: the native demo (no Docker)

`streamforge demo native` runs ingest → raw topic → processor → normalized/DLQ/quarantine in process on the
in-memory broker (`demo.RunNative` in [`internal/demo/native.go`](../../../internal/demo/native.go)). It injects
undecodable records and envelopes with an unregistered schema version directly into the raw topic.

```bash
source scripts/env.sh
go run ./cmd/streamforge demo native -events 500 -json
```

A run for this guide printed (excerpt):

```text
"generated": {"duplicate": 26, "invalid": 13, "normal": 461},
"admission_accepted": 487,
"admission_rejected": {"invalid_payload": 13},
"raw_records": 491,
"dispositions": {"ACCEPTED": 487, "FILTERED": 0, "REJECTED": 2, "TERMINAL_ERROR": 2},
"topic_records": {"sf.dlq.v1": 2, "sf.normalized.v1": 487, "sf.quarantine.v1": 2, "sf.raw.v1": 491},
"unique_normalized_ids": 461,
```

1. Make every number add up: 500 generated, 491 raw records, 487 + 2 + 2 dispositions, 2 + 2 dead
   records, 487 normalized records but 461 unique IDs.
2. For each failure class, name the function that decides it and the topic it goes to:
   - rejected at the gateway (never reaches Kafka);
   - `REJECTED` by the processor;
   - `TERMINAL_ERROR` without a decodable envelope.
3. In `Processor.HandleBatch` ([`internal/processor/processor.go`](../../../internal/processor/processor.go)),
   find the rule that makes it safe to commit the offset of a dead-lettered record.

<details>
<summary>Expected reasoning</summary>

- **Counts.** 13 invalid submissions were rejected at admission with `invalid_payload`
  (`schema.Registry.Admit`, the check `ingress.Service.Submit` runs for every event): 500 − 13 = 487 accepted. The demo then wrote 2
  corrupt records and 2 unknown-version envelopes straight to the raw topic: 491. The 26 duplicates are
  exact resends with stable IDs: they are accepted and normalized again with the same `NormalizedID`, so
  487 normalized records hold 461 unique IDs. The aggregator's inbox would count them once.
- **Classes.**
  - Gateway rejection: the client gets `rejected` with a code. Nothing is written, so there is nothing to
    dead-letter.
  - `REJECTED`: the envelope decodes and has a trustworthy tenant, but violates the contract (here
    `unknown_schema_version`). `Pipeline.Process` decides; `Processor.effect` builds a `dlq.Record` for
    `sf.dlq.v1`, keyed `tenant/event_id`.
  - `TERMINAL_ERROR` without an envelope: no tenant can be trusted, so it goes to the restricted
    `sf.quarantine.v1` and is never replayable.
- **Why the commit is safe.** The dead letter is the record's durable effect. `HandleBatch` reports a record
  as handled only after its effect (normalized output or dead letter) was acknowledged by the broker. If the
  DLQ cannot be written, the prefix stops there and nothing after it is committed: fail closed
  (`TestDLQUnavailableFailsClosed`).

</details>

## Part B: the same path in the tests (no Docker)

```bash
go test -count=1 -run 'TestReplayAppliesDeadLettersExactlyOnce|TestDLQOutageFailsClosedWithoutHotLoop' -v ./internal/e2e/
go test -count=1 -run 'TestDLQUnavailableFailsClosed|TestDeadLetterCarriesAttempts' -v ./internal/processor/
go test -count=1 -run TestBuildClassifiesEveryID -v ./internal/accounting/
```

Read `TestReplayAppliesDeadLettersExactlyOnce` ([`internal/e2e/replay_test.go`](../../../internal/e2e/replay_test.go))
and answer: why does replaying the same dead letters twice not double count? (The replayed record keeps its
tenant and `event_id`; the inbox deduplicates it. See [replay](../../architecture/replay.md).)

## Part C: on the local stack (Docker, optional)

The stack is described in [local stack](../../development/local-stack.md) (profiles `core` and `state`, services
as host processes) and the [local quickstart](../../tutorials/local-quickstart.md); the DLQ commands follow the
[DLQ runbook](../../runbooks/dlq.md). Tokens are created with `streamforge auth gen-token`; the admin token
must have the `admin` scope and is read from a file, never passed on the command line.

```bash
docker compose --profile core --profile state up -d
# start ingest, processor and aggregator: streamforge serve <service> -config configs/local/<service>.json, then:
SF_TOKEN_FILE=tmp/ingest-token go run ./cmd/streamforge send -events 200 -outcomes tmp/outcomes.jsonl
SF_TOKENS_FILE=tmp/tokens.json SF_ADMIN_TOKEN_FILE=tmp/admin-token \
  go run ./cmd/streamforge dlq list -config configs/local/processor.json
SF_TOKENS_FILE=tmp/tokens.json SF_ADMIN_TOKEN_FILE=tmp/admin-token SF_POSTGRES_PASSWORD_FILE=tmp/pg-password \
  go run ./cmd/streamforge accounting -outcomes tmp/outcomes.jsonl \
  -config configs/local/processor.json -state-config configs/local/aggregator.json
SF_TOKENS_FILE=tmp/tokens.json SF_ADMIN_TOKEN_FILE=tmp/admin-token \
  go run ./cmd/streamforge dlq replay -config configs/local/processor.json -reason-code future_event_time   # dry run
docker compose --profile core --profile state down -v
```

1. Pick one dead letter from `dlq list`. Name its `stage`, `reason_code`, `source_partition` and
   `source_offset`, and find that record's consumer offset relative to the group's committed offset.
2. Find the same `event_id` in the accounting report. Which class is it in, and why is it not `unaccounted`?
3. Run the replay as a dry run. Which records would be replayed, which skipped, and why?

<details>
<summary>What to look for</summary>

- A dead letter's `source_offset` is below the committed offset of its stage's group: the record was
  handled (its effect is the dead letter) and the offset moved on. The event is not lost; it is parked.
- Accounting classifies an accepted ID as `dead_lettered` when it finds it in the DLQ topic. `unaccounted`
  means accepted and found nowhere after the lag reached zero, which is the only class that signals loss
  (`internal/accounting` package comment).
- `dlq replay` without `-execute` publishes nothing. With `-execute` it needs `-reason`, writes an audit
  record to `sf.audit.v1` first, republishes each original to its stage's input topic with a new replay ID,
  and never moves consumer offsets. Quarantine records, sink dead letters and truncated originals are
  skipped (`replay.Plan`).

</details>

## Verify

Part A: your arithmetic reconciles every count. Part B: the tests pass. Part C (optional): `accounting`
reports zero accepted IDs as `unaccounted`, and every `dlq list` entry you picked is explained.
