# Next steps

1. Milestone 11: analytics projection (spec §16, second and third paragraphs). Covers:
   - A sink that consumes `sf.aggregate.v1` and writes an append-only projection of window
     revisions keyed by `output_id`, in batches with stable row IDs. Offsets are committed only
     after a confirmed insert; an ambiguous insert may be replayed.
   - Queries that pick the latest revision per window explicitly (`argMax(…, revision)` with a
     deterministic tie rule), never summing revisions and never relying on background merges or
     block-level deduplication for correctness.
   - A reconciliation CLI comparing the projection with `sf_window_state` (windows, counts,
     revisions).
   - Tests: duplicate inserts, retries with changed batch boundaries, crash before the offset
     commit, restart, late revisions.
   - A direct PostgreSQL query backend for the minimal profile, clearly labeled as such.
   - Disk: ClickHouse is a P1 image. Free space (28.37 GB) is below the 30 GiB floor recorded in
     PROJECT_STATUS. Per that decision the image is pulled only if space allows; otherwise
     ClickHouse is recorded as a blocker. The sink is then built behind an interface and tested
     with the PostgreSQL backend and an in-memory fake.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
```
