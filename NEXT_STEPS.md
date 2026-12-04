# Next steps

1. Milestone 10: transactional outbox relay and revisions. Covers:
   - An outbox table written in the same Apply transaction as the window changes: one versioned
     aggregate event per changed window (tenant, stage, key, metric, window, revision, values,
     status), so a committed state change always has its event and a rolled-back one never does.
   - A relay that publishes outbox rows to Kafka in order per window key with the idempotent
     producer, marks them published only after the broker acknowledged, survives crashes between
     publish and mark (duplicates carry the same revision, consumers keep the highest), and is
     fenced like the aggregator so two relays cannot interleave.
   - Bounded outbox growth (published rows pruned after a retention), backlog metrics, and tests
     that crash the relay at each step against both the in-memory fake and PostgreSQL + Kafka.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
```
