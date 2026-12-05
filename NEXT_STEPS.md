# Next steps

Milestone 15 is done: [failure results](docs/benchmarks/failure-results.md). Rerun a scenario with
`SF_BENCH_RESERVE_GIB=20 scripts/bench/scenario.sh <G|D1|D2|D3|E|C|F|J>` (a fresh stack each time).

1. Milestone 16: compose profiles (Prometheus and Grafana scraping `streamforge-<service>` jobs with the
   `traffic` label; Grafana screenshots), Dockerfile, Helm, Jenkins gates.
2. Milestones 17-18: measured demos, README visuals, design walkthrough; release validation.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
scripts/test/promtool.sh             # needs Docker; prom/prometheus:v3.13.5
scripts/bench/system.sh up|load|down # local system runs (ports 28080/28090/29181-29185, Kafka 29092, PG 25432)
```
