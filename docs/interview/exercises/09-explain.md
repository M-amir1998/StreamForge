# Exercise 9: analyze EXPLAIN output

**Goal.** Read PostgreSQL plans of the aggregator's hot statements, say which index each uses and why, and
explain a real performance bug this project found: a cached generic plan.

**Material.**

- The plans committed in [state: query plans](../../architecture/state.md#query-plans-synthetic-data),
  captured by `TestExplainPlans` in
  [`internal/state/postgres/postgres_integration_test.go`](../../../internal/state/postgres/postgres_integration_test.go)
  on 20,000 synthetic inbox rows. The test fails if any plan becomes a sequential scan.
- The plan-cache finding in [deployment profiles](../../deploy/profiles.md#smoke-test) and its guard,
  `TestNoGenericPlanFromAnEmptyTable` in the same test file.
- The schema: [`internal/state/postgres/migrations/`](../../../internal/state/postgres/migrations/).

## Part A: read the committed plans (no Docker)

For each of the three plans, answer: which index, which access method, how many rows, and is it the right
plan for the statement's job?

1. `inbox_lookup`: the duplicate check in `Store.applyTx`. Find the SQL in
   [`internal/state/postgres/store.go`](../../../internal/state/postgres/store.go).
2. `windows_query`: `Store.WindowsAfter`. Why is there a Sort node although the primary key starts with
   `(tenant_id, stage, aggregation_key, ...)`? Then read migration `0005_window_byte_order.sql`, which came
   later (milestone 12), and predict the plan on the current schema.
3. `finalize_scan`: the finalization `UPDATE` in `Store.applyTx`. Why can it be an *index-only* scan, and
   which index makes it so?

<details>
<summary>Expected reasoning</summary>

- **inbox_lookup.** A nested loop over the `unnest` of the batch's identities with an index scan on
  `sf_inbox_pkey` per identity: cost grows with the batch, not with the table. That is what makes
  deduplication affordable as the inbox grows.
- **windows_query.** A bitmap scan on the primary key's `(tenant_id, stage)` prefix, then a top-N heapsort.
  The query orders by `COLLATE "C"` (byte order, the same as Go's string comparison, so keyset cursors
  computed in Go agree with SQL), while the primary key was built in the database's default collation, so
  the index order did not match and every call sorted the tenant's windows. The committed plan and its
  explanation date from before milestone 12. Migration `0005` then gave `aggregation_key` and `metric` the
  `"C"` collation, which rebuilds the primary key in byte order; its comment says a page "becomes an index
  range scan". Prediction: on the current schema the Sort node disappears. This guide did not rerun the
  test to confirm it; Part C does.
- **finalize_scan.** `sf_window_state_open` is a *partial* index on `(stage, partition, tenant_id,
  window_end) WHERE finalized_at IS NULL` (migration `0002`). It holds only non-final windows, so it stays
  small however much history accumulates, and it contains every column the scan needs, so the heap is not
  visited for pages the visibility map marks all-visible.

</details>

## Part B: the cached generic plan (read, then optionally reproduce)

Read the "Found by the smoke run" paragraph in [deployment profiles](../../deploy/profiles.md#smoke-test) and
the comment above `plan_cache_mode` in `postgres.Open`.

1. Explain the mechanism in your own words: who prepares the statement, when PostgreSQL may switch to a
   generic plan, why a plan built on an empty table is bad, and when it stops being used.
2. Why is `force_custom_plan` acceptable for this workload? What does it cost?
3. What does `TestNoGenericPlanFromAnEmptyTable` check, and how would you prove the test can fail?

<details>
<summary>Expected reasoning</summary>

- pgx caches prepared statements per connection. After five executions PostgreSQL may keep a generic plan,
  which does not look at the parameter values. Built while `sf_inbox` was empty and not yet analyzed, it was
  a nested loop comparing every inbox row with every key. Measured: 381 ms for 200 keys against 15,000 rows,
  0.5–2.6 s under load, and one transaction hit the 5 s `tx_timeout`. It lasted until the first autoanalyze,
  about 70 s after start.
- A custom plan sees the arrays and the table's current statistics. Planning costs well under a millisecond
  per batch, against transactions that each carry up to `max_batch` records.
- The test runs the statement more than five times and asserts that no generic plan is used. Per the
  document, both of its assertions fail without the setting: that is the mutation check.

</details>

## Part C: run it yourself (Docker, optional)

```bash
scripts/test/integration.sh up
SF_RESULTS_DIR="$(pwd -W 2>/dev/null || pwd)/tmp/explain" \
  scripts/test/integration.sh test -run 'TestExplainPlans|TestNoGenericPlanFromAnEmptyTable' -v ./internal/state/postgres/
cat tmp/explain/explain-state.txt
scripts/test/integration.sh down
```

Then change one thing and predict the plan before you look: drop `sf_window_state_open` in a scratch database
and rerun the finalize query, or run the windows query for a tenant with ten times more windows.

## Verify

Part A and B: your written answers match the expected reasoning. Part C: the test passes and
`tmp/explain/explain-state.txt` contains the three plans with no `Seq Scan on sf_`.

## Follow-up questions

- `sf_window_state` uses `fillfactor = 80` so that accumulator updates can be HOT (heap-only tuple) updates.
  Which update in `Store.applyTx` cannot be HOT, and why? (The finalization sets `finalized_at`, a column in the
  partial index's predicate. A HOT update requires that no indexed column changes.)
- The outbox claim uses `FOR UPDATE SKIP LOCKED` (`Store.Claim`). What would plain `FOR UPDATE` do with
  three relays?
