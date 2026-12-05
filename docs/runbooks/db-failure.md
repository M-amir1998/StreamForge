# Database failure

**Alerts:**

- `StreamForgeStateStoreErrors`: aggregator or sink batches fail on PostgreSQL for 5 min;
- `StreamForgeDBPoolSaturated`: callers wait more than 0.5 s per second for a connection.

**Impact.**

- **Aggregator:** the state transaction does not commit, so the batch retries and its offsets do
  not advance. The backlog waits in Kafka, bounded by its retention.
- **Sink:** the projection falls behind ([slow sink](slow-sink.md)).
- **Query:** reads fail with `backend_error`.
- Nothing is applied twice: the inbox, window updates and progress commit in one transaction.

**Diagnose.**

1. Processing dashboard: batch failures by kind. Besides `store`, the aggregator reports:
   - `limit`: too many open windows (`max_open_windows`);
   - `ownership`: an aggregation key was seen on two partitions;
   - `fenced`: a newer owner took the partition. This is expected during rebalances.
2. Storage dashboard: pool connections, wait time and canceled acquisitions per pool.
3. Logs: `tx_timeout` and `lock_timeout` expiries, connection refusals.
4. Database health: `docker compose exec postgres pg_isready` for the local stack. Look for long
   transactions in `pg_stat_activity`.

**Remediate.**

- Restore the database. The services reconnect and retry by themselves.
- If the pool is saturated by slow statements, find them (EXPLAIN; see
  [query](../architecture/query.md)) before raising `max_conns`. More connections add load to an
  already slow database.
- After restoring from a backup, follow [restore and replay](restore-replay.md).

**Verify.** Store errors stop, lag drains, and `streamforge analytics reconcile` reports only lag.
