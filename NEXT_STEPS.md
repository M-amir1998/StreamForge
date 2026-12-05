# Next steps

1. Milestone 15: failure-injection studies (spec §26 C-J) on the real stack, with `scripts/bench/system.sh` as the base.
   - Scenario runner (`scripts/bench/scenario.sh`) bounded to its own compose project and the PIDs it started.
   - C backpressure: stopped sink and a burst above the sustainable rate; bounded queues, growing lag, recovery.
   - D crash/restart: hard kill of processor/aggregator under load, restart, zero loss and exact aggregates;
     the controlled crash point is already covered by `TestKafkaPostgresCrashReplay` (cite it).
   - E rebalance: a second processor in the same group during load, then removed; ownership, no gaps.
   - F outage: stop PostgreSQL, then Kafka, during load; readiness, bounded retries, `unavailable` outcomes, recovery.
   - G event-time correctness: disorder, duplicates and late events against an independent oracle.
   - H poison event and DLQ replay, I duplicate projection, J tenant isolation: system runs where cheap,
     otherwise the existing tests cited with their labels (synthetic in-process vs real infrastructure).
   - Each report: hardware, versions, topology, config, failure model, results, limitations.
2. Milestone 16: compose profiles (Prometheus and Grafana scraping `streamforge-<service>` jobs with the
   `traffic` label; Grafana screenshots), Dockerfile, Helm, Jenkins gates.
3. Milestones 17-18: measured demos, README visuals, design walkthrough; release validation.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; apache/kafka:4.4.0 + postgres:18.7-alpine
scripts/test/promtool.sh             # needs Docker; prom/prometheus:v3.13.5
scripts/bench/system.sh up|load|down # local system runs (ports 28080/28090/29181-29185, Kafka 29092, PG 25432)
```
