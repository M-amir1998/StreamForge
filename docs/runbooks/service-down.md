# Service down or not ready

**Alerts:** `StreamForgeTargetDown` (Prometheus cannot scrape `/metrics` for 2 min),
`StreamForgeNotReady` (`streamforge_ready` is 0 for 5 min).

**Impact.**

- **ingest down:** clients get connection errors and keep their events, retrying with the same
  `event_id`. Nothing accepted is lost.
- **processor, aggregator or sink down:** their input backlog grows in Kafka. Nothing is committed
  for unhandled records, so they are handled after restart, within topic retention.
- **query down:** analytics reads fail. The pipeline is unaffected.

**Diagnose.**

1. Is the process running? A service that fails configuration validation exits at start with the
   reason on standard error. Run `streamforge doctor` for the environment checks.
2. `curl -s http://127.0.0.1:<admin port>/healthz` and `/readyz`. `/readyz` fails while the service
   starts, while it drains at shutdown, and (query) when a database ping fails.
3. `curl -s http://127.0.0.1:<admin port>/status` for the service's counters and partition sessions.
4. Read the last error records: `level` `ERROR`, `msg` and `err`.

**Remediate.** Fix the reported cause and start the service again:
`streamforge serve <service> -config configs/local/<service>.json`. Restarting is always safe: the
consumers resume from committed offsets, and the aggregator's inbox makes redelivery harmless.

**Verify.** `up` and `streamforge_ready` are 1. For consumers, `streamforge_consumer_lag_records`
starts to fall (Reliability dashboard, Lag drain).
