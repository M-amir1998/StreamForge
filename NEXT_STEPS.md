# Next steps

All 18 milestones are done. The pre-release `v0.1.0-rc.1` was validated from a fresh clone; see the
[release report](docs/release/v0.1.0-rc.1.md) and [PROJECT_STATUS](PROJECT_STATUS.md#validation-evidence-milestone-18).

Open work, in priority order:

1. The intermittent stall of `TestAggregationScenariosPostgres/event_time_late_events_crash_rebalance`
   (once in M16; clean in 45 reruns and in the M18 run). On a timeout the test now prints per-partition
   progress. Keep that output when it happens again.
2. Run the Jenkinsfile on a real Jenkins controller and record the result in [Jenkins](docs/ci/jenkins.md).
3. ClickHouse projection (P1), when the disk allows its image: the mapping is in
   [analytics](docs/architecture/analytics.md#what-a-clickhouse-backend-changes).
4. Confirm in a normal browser that the four Mermaid diagrams listed in the release report render on
   GitHub (the headless check was inconclusive).
5. Optional, by the owner: a GitHub Release page for the tag, marked as a pre-release, for example
   `gh release create v0.1.0-rc.1 --prerelease --title "StreamForge v0.1.0-rc.1" --notes-file docs/release/v0.1.0-rc.1.md`.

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
