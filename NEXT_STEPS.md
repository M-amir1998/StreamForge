# Next steps

Milestones 16 and 17 are done. M17: [README](README.md), [ADRs](docs/adr/README.md), [interview guide](docs/interview/README.md). M16: [deployment profiles](docs/deploy/profiles.md), [Jenkins](docs/ci/jenkins.md).
`scripts/dev/compose-smoke.sh` runs every compose profile and tears it down; `scripts/dev/helm-check.sh`
validates the chart without a cluster.

1. Milestone 18: release validation from a clean clone, final status report, release notes. Watch
   `TestAggregationScenariosPostgres/event_time_late_events_crash_rebalance`: it stalled once in M16
   and now reports per-partition progress when it times out. Run the README's `curl` example against
   the compose stack and record the real response (its shape is taken from the OpenAPI spec so far).

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
scripts/test/promtool.sh             # needs Docker; prom/prometheus:v3.13.5
scripts/bench/system.sh up|load|down # local system runs (ports 28080/28090/29181-29185, Kafka 29092, PG 25432)
scripts/dev/compose-smoke.sh         # all compose profiles as containers (ports 18080/18081, 19090, 13000)
scripts/dev/helm-check.sh            # Helm lint/template/kubeconform from pinned images
```
