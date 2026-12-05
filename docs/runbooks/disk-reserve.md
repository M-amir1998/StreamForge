# Disk reserve

**Alert:** `StreamForgeDiskReserve`: free bytes on the filesystem of a service's `disk_path` are
below `disk_reserve_bytes` (default 30 GiB) for 5 min. Only services configured with `disk_path`
report disk metrics.

**Impact.** A full disk stops Kafka and PostgreSQL. Then every stage fails closed
([broker](broker-down.md), [database](db-failure.md)). Trace files stop at `trace_max_bytes`
and drop spans rather than grow (`streamforge_trace_spans_dropped_total`).

**Diagnose.**

1. `streamforge storage status`: free disk, reserve, and the size of each StreamForge area (build
   and module caches, local data, results, tmp) against its budget.
2. Kafka topic size against retention, and PostgreSQL database size.

**Remediate.**

- `streamforge storage clean --dry-run` lists what would be removed. Only StreamForge's own areas
  are cleaned, never other files. Then run `streamforge storage clean --yes`.
- Remove unused Docker objects of this project only. Never run a global prune.
- Shorten topic retention only if the backlog it holds is no longer needed. Retention is the replay
  horizon.

**Verify.** `streamforge_disk_free_bytes` is above `streamforge_disk_reserve_bytes`.
