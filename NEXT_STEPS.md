# Next steps

1. Milestone 2: `internal/event` envelope, canonical hash, derived IDs, payload schemas for
   four synthetic event types, JSON fixtures, protobuf envelope (`api/proto/streamforge/v1`), fuzz targets.
2. Milestone 3: in-memory broker with partitions/offsets/fault injection; pipeline stages with dispositions.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
```
