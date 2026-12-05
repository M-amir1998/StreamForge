# Ingest overload

**Alert:** `StreamForgeIngestLoadShedding`: more than 1 request/s refused for 10 min because of
`overloaded` (the `max_in_flight` bound) or `backpressured` (the producer buffer is near
`max_buffered_records`). Refusals by a tenant's own rate limit (`rate_limited`) are expected
behaviour and do not alert.

**Impact.** Refused requests were not admitted: their events are not accepted. The client keeps them
and retries after `Retry-After`. Load shedding protects the accepted path and keeps memory bounded.
It is reported separately from availability ([SLOs](../architecture/slo.md)).

**Diagnose.**

1. `backpressured` means the broker acknowledges slower than ingest admits. Check produce latency
   and outcomes (Stream Health), and [broker unavailable](broker-down.md).
2. `overloaded` means requests stay in flight too long, or the offered load is above capacity.
   Compare ingest in flight with capacity.
3. Is one tenant sending most of the load? Per-tenant limits are `tenant_rate` and `tenant_burst`.

**Remediate.**

- Fix a slow broker first.
- Raise `max_in_flight` only with memory headroom (each admitted request may hold up to
  `max_batch_bytes`).
- Run more ingest instances: ingest is stateless.
- Clients must honour `Retry-After` and back off; the sample client does.

**Verify.** Refusals with reason `overloaded` or `backpressured` stop, and accepted events per
second match the offered load.
