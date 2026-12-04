# Analytics query API

`streamforge serve query` is a read-only REST API over window aggregates. The contract is
[api/openapi/query.v1.yaml](../../api/openapi/query.v1.yaml); a test keeps its paths, parameters and
metric names equal to the service's. `streamforge query` is the sample client.

| Endpoint | Scope | What it returns |
|----------|-------|-----------------|
| `GET /v1/analytics/windows` | query | latest revision of each window, keyset-paginated |
| `GET /v1/analytics/timeseries` | query | one metric in fixed buckets, merged across windows |
| `GET /v1/analytics/summary` | query | one merged aggregate per metric over a range |
| `GET /v1/analytics/events` | query | metadata of processed events (no payload), keyset-paginated |
| `GET /v1/analytics/pipeline-status` | admin | outbox backlog and projection counts, measured at request time |

```text
SF_TOKEN_FILE=tmp/query-token go run ./cmd/streamforge query timeseries metric=cpu_pct resolution=5m \
    from=2026-01-01T00:00:00Z to=2026-01-01T01:00:00Z
SF_TOKEN_FILE=tmp/query-token go run ./cmd/streamforge query -all windows metric=cpu_pct limit=500
```

## Authorization and input handling

- Every request needs a bearer token (hashed token file, as for ingestion). The tenant comes from
  the token. No parameter selects a tenant, and every read is scoped to the token's tenant.
- Each endpoint has a parameter allowlist. Unknown parameters (`tenant_id`, `order`, …) and repeated
  parameters are rejected with 400, so a typo never silently widens a query.
- The metric must be one the schema registry declares (`schema.Registry.MetricNames`; a test checks
  that every payload's metrics are declared, including conditional ones such as `battery_pct`).
- Aggregation keys are free text, 1..512 bytes of UTF-8 without control characters.
- Times are RFC 3339 between 1970 and 9999 with at most microsecond precision (PostgreSQL's).
- Every value reaches PostgreSQL as a bound parameter. The SQL text is fixed; no identifier, sort
  field or operator is taken from a request.
- Tests send injection inputs (`' OR '1'='1`, `'); DELETE FROM sf_inbox; --`, `%`, `\'`, `$1`) through
  both backends on PostgreSQL: they match nothing, and nothing else happens.

The service never writes. Both database pools set `default_transaction_read_only = on` and a
server-side `statement_timeout` equal to the request timeout (`TestReadOnlyPools` shows a `DELETE`
through the pool failing). The service never runs migrations (`migrate: true` is refused).

## Backends

| `backend` | Reads | Freshness | Cost |
|-----------|-------|-----------|------|
| `projection` (default) | `sf_analytics.aggregate_revisions`, latest revision per window | trails the state by the relay and sink lag | `DISTINCT ON` over the window index; a page reads it in order from the cursor |
| `state` | `sf_window_state`, the authoritative windows | newest | reads the aggregator's database and filters in the service |

`meta.last_projected_at` (projection backend) is the tenant's most recent projection insert. It is a
write time, not a lag measurement: an idle, caught-up pipeline also has an old one. Reconciliation
(`streamforge analytics reconcile`) measures the lag. After the pipeline drained, both backends return
identical results (`WindowsPaginateStablyOnBothBackends`, `TimeseriesMergesExactly…`, on memory and
PostgreSQL, and against real services in `TestIngestProcessorAggregatorKafkaPostgres`).

The state backend has no index for metric or time filters. It walks the tenant's windows in key
order, reading at most `max_scan` windows per request. A `/windows` page that hits the bound returns
what it found, `meta.scan_truncated: true` and a cursor after the last window **read**, so a truncated
scan never looks like the end of the data (`TestStateScanTruncationKeepsCursor`).

## Pagination

Results are ordered by aggregation key, metric, window size and window start, in byte order (`COLLATE
"C"` in PostgreSQL, plain string order in Go). This is a total order (the tuple identifies a window),
so the keyset needs no extra tie breaker. Events are ordered by event ID. Migration
`0004_inbox_byte_order.sql` gives `sf_inbox.event_id` the `C` collation, so the page query is an
index-only range scan of the primary key (`TestEventsUseThePrimaryKey` checks the plan). Migration
`0005_window_byte_order.sql` does the same for the window key columns of `sf_window_state`, so a state
backend page is a range scan of its primary key from the cursor (`TestWindowsAfterUsesThePrimaryKey`). Only
the indexes are rebuilt; the table is not rewritten. The page statements contain the keyset only on a later
page, so the comparison is an index condition in generic plans too (pgx caches prepared statements).

A cursor is opaque (base64url JSON). It holds the position and a fingerprint of the endpoint, tenant,
stage and filters. A cursor presented by another tenant or with other filters is rejected (400
`invalid_cursor`). `limit` and `backend` may change between pages because the order is the same.

**Consistency across pages.** Each page is a separate read; there is no snapshot across pages:

- a window appears at most once across a full pagination (the keyset moves strictly forward);
- a window may appear at a newer revision than a window on an earlier page was read at;
- windows created behind the cursor after it passed are not returned in that pagination.

Revisions only grow, so a later read is never older than an earlier one. A ClickHouse backend would
have the same property with the same keyset.

## Timeseries and summary semantics

- **Tumbling stages only.** Sliding windows overlap, and merging them would count an event in every
  window containing it. A sliding stage answers 422 `unsupported_stage`; its windows are listed by
  `/windows`. The stage definition is read once from the state store and cached (definitions are
  immutable), so later projection reads do not touch the state database.
- **Buckets.** `[from + i·resolution, from + (i+1)·resolution)`. `from` and `to` must be multiples
  of the resolution since the Unix epoch (UTC). The resolution must be the stage window size or an
  allowed value (1m, 5m, 15m, 1h, 6h, 24h) that is a multiple of it. Every window then falls into
  exactly one bucket, with no partial windows at the edges.
- **Merging.** The latest revision of every window starting in the bucket, across aggregation keys
  unless `key` is given. Counts and sums add, minima and maxima combine, all exactly in micro-units.
  The mean is `sum / count` rounded to 6 decimals, half away from zero. This rounding is the only
  inexact value; the float64 → micro-unit conversion at ingestion is the other tolerance (see
  [data contracts](data-contracts.md)). `meta.keys` reports the keys merged, at most `max_keys` (422
  `too_many_keys` beyond).
- **Missing versus zero.** A bucket without windows has status `no_data`, count 0 and `null`
  measures. A window never exists with count 0, so a measure is never `0` for lack of data.
- **Status.** `provisional` if a window present is not final; `final` if every window present is
  final. A window without any event has no row, so a late event of another key or stream can still
  add a window to a `final` bucket until that stream's watermark passes. "Final" means "every window
  present is final", not "the bucket can no longer change".
- **Bounds.** At most `max_points` buckets and `max_range` per request. If more than `max_scan`
  windows match, the request fails with 422 `scan_limit`; a truncated read would show false `no_data`
  buckets.
- **Summary.** One merged aggregate per metric over windows starting in `[from, to)` (multiples of the
  window size). Metrics without windows are absent.

## Bounds and failures

| Bound (`limits` in `configs/local/query.json`) | Default | Beyond it |
|-----------------------------------------------|---------|-----------|
| `max_rows` per page (`default_rows` without `limit`) | 1000 (100) | 400 `invalid_parameter` |
| `max_range` (`to - from`) | 31 days | 400 `range_too_large` |
| `max_points` (timeseries buckets) | 1500 | 400 `too_many_points` |
| `max_scan` (windows or events read per request) | 50 000 | 422 `scan_limit`, or `scan_truncated` on pages |
| `max_keys` (keys merged) | 1000 | 422 `too_many_keys` |
| `max_response_bytes` | 4 MiB | 422 `result_too_large` |
| `timeout` (request and server statement timeout) | 3 s | 504 `timeout` |
| `max_concurrent` requests | 16 | 429 `overloaded`, `Retry-After: 1` |

- The response is encoded into a buffer and its size checked before any header is written, so a
  response is never a 200 with a truncated body (`TestResponseSizeBound`).
- Only the server's own deadline answers 504. A client that went away gets nothing.
- Requests beyond `max_concurrent` are refused at once rather than queued (`TestConcurrencyLimit`).
- Backend errors answer 503 `backend_unavailable` with `Retry-After` and no internal detail (no
  addresses, no driver messages; `TestTimeoutAndBackendFailure`). Details go to the service log.
- The admin listener's `/status` counts requests, successes, client errors, authorization failures,
  overload, timeouts, backend errors and oversized results.

## Caching

There is no cache, and no Redis. Every response is computed from the database at request time, so no
result is stale beyond the projection lag that `last_projected_at` reports. A cache would have to key
on tenant, query, stage (processing version) and projection freshness. It is not needed at the local
scale and is left out on purpose.
