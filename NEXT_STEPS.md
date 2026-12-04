# Next steps

1. Milestone 10: transactional outbox relay and revisions (spec §14, §16). Covers:
   - Outbox rows written in the same Apply transaction as the window changes, with deterministic
     output IDs and monotonic revisions per window, so a committed state change always has its
     event and a rolled-back one never does; replays add nothing.
   - A relay that claims bounded batches with a short claim transaction plus a lease (no
     transaction held across the network call), publishes to the aggregate topic, marks rows
     published only after the broker acknowledged, retries, and takes over expired leases.
     Duplicate publishes after an uncertain outcome are allowed; consumers deduplicate by output
     ID and revision.
   - Several relays must not cause unbounded duplicate work. Tests: concurrent relays, crash after
     publish before mark, lease expiry, recovery; in-memory fake and PostgreSQL + Kafka.
   - Outbox age and pending-count reporting; unacknowledged rows are never deleted; retention of
     published rows is explicit.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
```
