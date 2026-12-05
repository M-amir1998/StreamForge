# Jenkins pipeline

StreamForge's CI is the declarative [`Jenkinsfile`](../../Jenkinsfile). There are no GitHub Actions
workflows.

> **Status: no Jenkins controller has run this pipeline.** None was available on the development
> machine, and the Jenkinsfile has not been checked by Jenkins' declarative linter. A Jenkinsfile in the
> repository is not CI success. What *has* been run is each stage's command, locally; the results are
> under [Local run of every stage](#local-run-of-every-stage).

## Executor

- A Linux agent with `bash`, `git` and Go 1.27.x on `PATH`. `GOTOOLCHAIN=local`, so the agent's Go is used
  and nothing is downloaded.
- Docker for the optional Docker stages: race (when there is no C compiler), integration, image, compose
  smoke, Helm.
- `python3` (standard library only) for the benchmark oracle tests and the asset check. Without it the
  oracle tests print `SKIPPED`.
- Caches are workspace-local (`.cache/go-build`, `.cache/gomod`) and survive the cleanup. Everything
  else in the workspace is deleted in `post`.

The pipeline needs no credentials. It pushes nothing, publishes no image, and deploys nowhere.

## Behaviour

- One build at a time (`disableConcurrentBuilds`). A 60-minute timeout. The last 20 builds are kept;
  artifacts for the last 5.
- **Required stages** fail the build.
- **Optional stages** run only when their parameter is set. When off, Jenkins shows them as skipped,
  never as passed.
- **Two optional stages always fail with `NOT RUN`.** They cover things this repository does not have:
  a ClickHouse adapter and a Kubernetes cluster. Turning them on cannot produce a green result.
- `post { always }` archives `results/ci/`. It stops the integration and compose-smoke projects (only
  their own containers and volumes) and cleans the workspace.

## Stages

| Stage | When | What it runs | Local equivalent |
|-------|------|--------------|------------------|
| Toolchain | always | `go version`; `go mod download`, `verify`, `tidy -diff` | `scripts/check.sh` |
| Static checks | always | gofmt, `go vet`, staticcheck, protobuf lint and generated-code diff | `scripts/check.sh` |
| Unit tests | always | `go test -json` with coverage (the JSON event stream is the report); the oracle tests | `scripts/check.sh` |
| Race tests | `RUN_RACE` (default on) | `go test -race`, natively with a C compiler, else in a pinned Go container | `scripts/test/race.sh` |
| Fuzz smoke | always | each fuzz target for 10 s | `scripts/test/fuzz-smoke.sh 10s` |
| Security scans | always | govulncheck; gitleaks on the tree and on the history, redacted, tracing off | `scripts/check.sh` |
| Build binaries | always | `go build -trimpath ./cmd/...` | `make build` |
| Bounded demo | always | `streamforge demo native`, 5,000 events, in process; checks lag and per-record accounting | `scripts/test/demo-check.sh` |
| Integration | `RUN_INTEGRATION` | Kafka + PostgreSQL suite, restart durability, backup/restore; then the integration packages under `-race` | `scripts/test/integration.sh` |
| Prometheus rules | `RUN_INTEGRATION` | promtool: config, rule lint, every expression, alert unit tests | `scripts/test/promtool.sh` |
| Analytics (ClickHouse) | `RUN_ANALYTICS` | **fails as NOT RUN**: no ClickHouse adapter exists | — |
| Container image | `BUILD_IMAGES` | `docker build`; run read-only without capabilities; check the user is `65532:65532` | `make docker-build` |
| Compose deployment smoke | `BUILD_IMAGES` and `RUN_INTEGRATION` | every compose profile, load through the containerized gateway, accounting, Prometheus targets, `down -v` | `scripts/dev/compose-smoke.sh` |
| Helm | always (prints `SKIPPED` without Docker) | `helm lint --strict`, template, schema refusals, kubeconform | `scripts/dev/helm-check.sh` |
| Kubernetes smoke | `RUN_K8S_SMOKE` | **fails as NOT RUN**: needs an authorized cluster | — |
| Visual assets | `RUN_RENDER` | `assets.py check`: every file in `docs/assets/` is in the manifest, sizes match, ≤ 3 MiB | `python scripts/render/assets.py check` |
| Benchmarks (extended) | `RUN_EXTENDED_BENCHMARKS` | Go micro-benchmarks, 3 counts | `go test -bench=. ./internal/...` |

The load studies and failure experiments in [`docs/benchmarks/`](../benchmarks/) are not CI stages. They
take tens of minutes, need a quiet machine, and are run and reviewed by hand.

## Local run of every stage

The commands of every stage were run on the development machine. That is Windows 11 with Git Bash, and
Docker Desktop on WSL2, not a Linux Jenkins agent. These results come from a local run, not from Jenkins.
They were recorded for the M16 commit; see `PROJECT_STATUS.md` for the dated record.

| Stage | Local result |
|-------|--------------|
| Toolchain, static checks, unit tests, security scans | `scripts/check.sh`: passed |
| Race tests | `scripts/test/race.sh` on the changed packages: passed |
| Fuzz smoke | `scripts/test/fuzz-smoke.sh 10s`: passed |
| Build binaries, bounded demo | `scripts/test/demo-check.sh`: four checks ok |
| Integration, Prometheus rules | `scripts/test/integration.sh all`: the first run failed one subtest (a 30 s wait timed out; see below), the second passed; `scripts/test/promtool.sh`: passed |
| Compose smoke, Helm | passed; see [deployment profiles](../deploy/profiles.md) |
| Container image | build, read-only run without capabilities, user `65532:65532`: passed |
| Visual assets | `assets.py check`: 0 problems |
| Analytics (ClickHouse), Kubernetes smoke | not run (no adapter, no cluster) |

**Intermittent failure.** In the first full integration run,
`TestAggregationScenariosPostgres/event_time_late_events_crash_rebalance` timed out waiting for every
offset to be committed: 30 s, where it normally takes 8–15 s. The machine was more loaded than usual: the
state-store package took 79 s, against 34–43 s in later runs.

It did not fail again:

- 12 reruns of the subtest alone;
- 3 runs alongside the heaviest PostgreSQL packages;
- a second full integration run.

The plan-cache change was ruled out: with and without it, the subtest took 12.6–14.8 s. The cause is not
known. The test now reports each partition's committed and end offsets, and what each member applied,
when the wait times out, so a recurrence shows where progress stopped.
