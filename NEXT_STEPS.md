# Next steps

1. Milestone 9: event-time windowing. Covers:
   - Per-partition watermarks: max event time seen minus allowed out-of-orderness, persisted with
     partition progress. The group watermark is the minimum over the partitions that carry data;
     idle partitions are handled explicitly.
   - Window close and finalization state. Allowed lateness: late events inside the lateness bound
     update a window again (revision++); events beyond it go to a late-event policy (dead-letter
     or side output, counted).
   - Sliding windows (size + slide) next to tumbling windows.
   - Tests against an independent oracle for out-of-order and late streams, on both stores.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
```
