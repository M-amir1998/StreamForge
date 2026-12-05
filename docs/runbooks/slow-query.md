# Slow queries

**Alert:** `StreamForgeSlowQueries`: analytics API p95 above 1 s for 10 min.

**Impact.** Slow reads only. Requests over `limits.timeout` answer `timeout`, and requests above
the concurrency bound answer `overloaded`.

**Diagnose.**

1. Pipeline Overview: query requests by result. Storage: wait time on the query's `state` and
   `projection` pools.
2. Which route? Latency is labelled by route pattern.
3. Wide requests: long time ranges (`limits.max_range`), many points or rows.
4. Plans: the projection's latest-revision read and the state's window pages use indexes; the plan
   tests show the expected plans ([query](../architecture/query.md),
   [analytics](../architecture/analytics.md)). Run `EXPLAIN` on the slow statement in the database.
5. Reproduce with the sample client: `streamforge query windows ...`.

**Remediate.**

- Narrow the requests, lower the limits, or relieve the database ([database failure](db-failure.md)).
- Pruning superseded projection revisions keeps the projection small.

**Verify.** p95 under 1 s on the Pipeline Overview query panels.
