# Telemetry probes

**Alert:** `StreamForgeTelemetryProbeFailing`: a probe's last observation failed
(`streamforge_probe_up` 0) or its values are older than 5 min, for 10 min.

**Impact on data:** none. **Impact on monitoring:** the values the probe serves are stale or
absent. An unknown value is never reported as 0, so the alerts that read it cannot fire:

- `lag_<group>`: consumer lag;
- `outbox`: outbox backlog;
- `watermarks`: event-time lag and open windows;
- `disk`: free disk.

**Diagnose.**

1. Logs: `telemetry probe failed` with the probe name and the error. Also
   `streamforge_probe_failures_total`.
2. The lag probe reads the broker; the outbox and watermark probes read the state database; the disk
   probe reads `disk_path`. Each observation is bounded by a 5 s timeout and runs every
   `probe_interval`.

**Remediate.** Restore the dependency ([broker](broker-down.md), [database](db-failure.md)) or fix
`disk_path`.

**Verify.** `streamforge_probe_up` returns to 1 and `streamforge_probe_age_seconds` stays below a few
`probe_interval`s.
