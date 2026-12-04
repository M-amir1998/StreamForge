# Next steps

1. Milestone 8: PostgreSQL durability. Covers:
   - `postgres:18.7-alpine` in compose under a `state` profile. Measure free disk before and after
     the pull and record it in PROJECT_STATUS.
   - pgx v5.
   - Embedded, versioned SQL migrations.
   - An inbox/dedup table keyed by (tenant, stage version, event_id) with semantic hash, storing
     conflicts.
   - Window state accumulators updated in the same transaction.
   - Partition ownership fencing: a per-partition epoch row, locked and compared in every
     transaction.
   - Offset commit only after the DB commit.
   - Crash and rollback tests against real PostgreSQL.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; Kafka image apache/kafka:4.4.0
```
