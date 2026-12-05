# Next steps

1. Milestone 14: load generator and benchmarks (spec §24, §25, §27; studies A and B of §26).
   - Workload driver (`internal/loadgen`, `streamforge load`) on top of `internal/workload`: open-loop
     scheduled arrivals (steady, burst, ramp) and closed-loop concurrency; bounded in-flight requests
     and no unbounded backlog; real HTTP and gRPC clients; counts of scheduled, attempted, acknowledged,
     rejected and failed events; latency from the scheduled time (coordinated omission visible) and from
     the send time; generator saturation reported (late starts), never hidden.
   - Run output `results/<run-id>/`: `manifest.json`, `config.json` (redacted), `system.json`
     (non-sensitive), `metrics.json`/`metrics.csv`, latency histogram, reconciliation against the
     pipeline (accounting, analytics). `results/` stays out of Git; a small committed summary only.
   - Microbenchmarks (`testing.B`, `ReportAllocs`): decoding and validation, semantic hash, partition
     selection, window aggregation, batch building, query decoding. pprof and runtime trace on an
     admin-only listener, off by default; one profiling-driven optimization measured before and after.
   - Studies A (offered rate vs p95 and goodput) and B (batch size and workers) on the local compose
     stack, small by default, extended runs opt-in; each report states hardware, versions, topology,
     config, warm-up, samples, results and limitations. The 100/500/1000 events/s sweep is a proposed
     input, adapted to what this machine sustains.
2. Milestone 15: failure-injection studies C, D, E, F, G, H, I, J (I on the PostgreSQL projection).
3. Milestone 16: compose profiles (Prometheus and Grafana scraping the fixed `streamforge-<service>`
   jobs with the `traffic` label; Grafana screenshots), Dockerfile, Helm, Jenkins gates.
4. Milestones 17–18: measured demos, README visuals, design walkthrough; release validation.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
scripts/test/promtool.sh             # needs Docker; prom/prometheus:v3.13.5
```
