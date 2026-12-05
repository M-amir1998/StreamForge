# Exercise 7: handle duplicate IDs

**Goal.** Trace where duplicates come from in an at-least-once pipeline, predict what the deduplicating
inbox does with each kind, and check your predictions against the real store contract.

**Fixture.** [`dupids/dupids_test.go`](dupids/dupids_test.go) drives `state.Memory`, the in-process
implementation of the `state.Store` contract that `internal/state/postgres` also implements. Both run the same
contract suite (`statetest.Run`), and both decide with the same pure planner, `state.MakePlan`.

## Background: where duplicates come from

| Source | Mechanism | Same content? |
|--------|-----------|---------------|
| Client retry after `outcome_unknown` | the gateway may have written the first attempt (`ingress.Service.Submit`, `broker.IsAmbiguous`) | yes |
| Processor crash after publishing, before committing | the raw records are redelivered and republished (`processor.Processor.HandleBatch`) | yes (deterministic `NormalizedID`) |
| Aggregator crash after the state commit, before the offset commit | the batch is redelivered, maybe cut differently (`aggregator.Aggregator.Handle`) | yes |
| A producer bug reusing an `event_id` | a different event under an old identity | **no** |

The identity is `(tenant_id, event_id)`. Content is compared by the semantic hash (`event.SemanticHash`).

## Steps

1. Read the five steps in `TestDuplicateIDs`. For each one, write down `applied`, `duplicates` and
   `conflicts` before running anything. Also predict the final window count per tenant.
2. Run it:

   ```bash
   source scripts/env.sh
   go test -tags exercise -count=1 -v ./docs/interview/exercises/dupids/
   ```

3. Explain every line where you were wrong.
4. Find, in `internal/state/postgres/store.go` (`Store.applyTx`), the SQL that makes each decision durable:
   the inbox lookup, the inbox insert, the conflict insert.
5. Extend the test: replay step 4 (the conflict) again. What should happen, and what does
   `sf_inbox_conflict`'s primary key do with it?

## Verify

```bash
go test -tags exercise -count=1 -v ./docs/interview/exercises/dupids/
go test -count=1 -run 'TestMemoryContract|TestAmbiguousCommitRetryChangesNothing' -v ./internal/state/
```

<details>
<summary>Expected output</summary>

```text
1 first delivery                             applied=3 duplicates=0 conflicts=0
2a replay, batch [e1 e2]                     applied=0 duplicates=2 conflicts=0
2b replay, batch [e3 e4]                     applied=1 duplicates=1 conflicts=0
3 client resend of e2                        applied=0 duplicates=1 conflicts=0
4 e1 reused with other content               applied=0 duplicates=0 conflicts=1
5 tenant-b sends e1                          applied=1 duplicates=0 conflicts=0
tenant-a window 12:00 count=4 sum=4.000000 revision=4
tenant-b window 12:00 count=1 sum=1.000000 revision=1
```

</details>

<details>
<summary>Explanation</summary>

- **Replays (2a, 2b)** are absorbed whatever the batch boundaries: each identity is looked up individually,
  in offset order (`state.MakePlan`).
- **The client resend (3)** is a new record at a new offset with the same identity and the same hash: a
  duplicate. This is why clients must persist the `event_id` before the first attempt and reuse it
  (`internal/client` package comment).
- **The conflict (4)** is never applied; first writer wins. The aggregator records it in
  `sf_inbox_conflict` and dead-letters it with reason `identity_conflict` after the state commit, so an
  operator sees it. Silently keeping either version would hide a producer bug.
- **Tenants (5)** have separate identity spaces. A gateway-level guarantee backs this: the tenant comes from
  the token, never from the body (`auth` package comment), so one tenant cannot collide with another's IDs.
- **Replaying the conflict** reports the conflict again (the aggregator republishes the dead letter: dead
  letters are at-least-once) and the conflict row is inserted with `ON CONFLICT DO NOTHING`, so the table
  does not grow.
- **In PostgreSQL** the lookup is a join of `sf_inbox` with `unnest($1, $2)`; the insert is
  `INSERT ... ON CONFLICT DO NOTHING`, and if fewer rows were inserted than planned, another partition
  inserted one of the identities concurrently: `errConcurrentIdentity`, a transient error, and the retry
  sees it as a duplicate.

</details>

## Follow-up questions

- The inbox has no retention ([state: bounds and retention](../../architecture/state.md#bounds-and-retention)).
  What breaks if you delete old inbox rows, and what would a safe retention rule need to know?
- Where else in the pipeline is an effect made idempotent by a deterministic ID? (`aggregate.OutputID` and
  `ON CONFLICT (output_id) DO NOTHING` in the projection, `pgproj.Store.Insert`.)
