# High memory

**Alert:** `StreamForgeHighMemory`: heap in use above 512 MiB for 10 min. This is an example
threshold: set it below the service's memory limit.

**Impact.** Risk of an out-of-memory kill. A killed consumer loses only uncommitted in-memory work,
which is re-read from Kafka. A killed ingest loses in-flight requests; their clients retry.

**Diagnose.** Every buffer is bounded by configuration, so growth points to one of the bounds:

| Where | Bound | Dashboard |
|-------|-------|-----------|
| ingest requests in flight | `max_in_flight`, `max_batch_bytes` | Stream Health: ingest in flight |
| producer buffer | `max_buffered_records` | Pipeline Overview: refused `backpressured` |
| consumer queues | `consumer.high_watermark` × partitions | Stream Health: queued records |
| open windows | `max_open_windows` per partition and tenant | Event-Time Windows: open windows |
| query results | `limits` (rows, points, bytes) | Processing / query latency |

Go Runtime dashboard: goroutines (a leak grows without bound) and GC pause time. With
`enable_pprof` (admin listener, loopback only): `go tool pprof http://127.0.0.1:<admin port>/debug/pprof/heap`.

**Remediate.** Lower the bound that grows, or give the service more memory. Restart if the heap
does not come back down. Restarting is safe for every service.

**Verify.** Heap in use stays under the threshold through a burst.
