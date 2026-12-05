# Jenkins pipeline

StreamForge's CI is the declarative [`Jenkinsfile`](../../Jenkinsfile). There are no GitHub Actions
workflows.

> **Status: no Jenkins controller has run this pipeline.** None was available on the development
> machine, and the Jenkinsfile has not been checked by Jenkins' declarative linter. A Jenkinsfile in the
> repository is not CI success. What *has* been run, locally, are the stage commands except the extended benchmarks and the two
> stages that cannot run here; the results are under [Local runs of the stage commands](#local-runs-of-the-stage-commands).

## Executor

- A Linux agent with `bash`, `git` and Go 1.27.x on `PATH`. `GOTOOLCHAIN=local`, so the agent's Go is used
  and nothing is downloaded.
- Docker for the optional Docker stages: race (when there is no C compiler), integration, image, compose
  smoke, Helm.
- `python3` (standard library only). The bounded demo's accounting checks need it and fail without it. The
  asset check needs it too. Without it, the oracle tests print `SKIPPED`.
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
| Unit tests | always | `go test -json` with coverage (the JSON event stream is the report); the oracle tests; Markdown link check | `scripts/check.sh` |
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

## Local runs of the stage commands

For M16, each stage's commands were run by hand on the development machine. That machine runs Windows 11
with Git Bash and Docker Desktop on WSL2, not a Linux Jenkins agent. These are local results, not a
Jenkins run. The dated record is in `PROJECT_STATUS.md`.

| Stage | What ran | Result |
|-------|----------|--------|
| Toolchain, static checks, security scans | `scripts/check.sh`: the same checks, plus the protobuf check and gitleaks on history | passed |
| Unit tests | the stage's exact lines: `go test -count=1 -json -coverprofile=… ./... > results/ci/unit.jsonl`, then `go tool cover` | passed: 47 packages, no failure, 56.4% statement coverage |
| Unit tests (oracle) | `python scripts/bench/oracle_test.py`, inside `scripts/check.sh` | passed |
| Race tests | `scripts/test/race.sh`, all packages (no C compiler here, so the container path) | passed: 41 packages |
| Fuzz smoke | `scripts/test/fuzz-smoke.sh 10s` | passed: 3 targets |
| Build binaries, bounded demo | `go build -trimpath -o bin/ ./cmd/...`; `scripts/test/demo-check.sh bin/streamforge 5000` | passed: 4 checks ok |
| Integration | `scripts/test/integration.sh` (`all`) | first run: one subtest timed out (see below); second run: passed |
| Integration (race) | the stage's second line, verbatim: the integration packages under `-race` in the compose network | passed |
| Prometheus rules | `scripts/test/promtool.sh` | passed |
| Container image | the stage's three commands, with a local tag | passed |
| Compose deployment smoke | `SF_SMOKE_RATE=300 SF_SMOKE_DURATION=20s scripts/dev/compose-smoke.sh`, with `SF_SMOKE_RESERVE_GIB=18` for the low disk (see `PROJECT_STATUS.md`) | passed: 6,010 accepted, 6,010 processed |
| Helm | `scripts/dev/helm-check.sh` | passed |
| Visual assets | `python scripts/render/assets.py check` (`python3` is the Windows Store alias here) | passed: 0 problems |
| Benchmarks (extended) | — | **not run** for M16 |
| Analytics (ClickHouse), Kubernetes smoke | — | not run: no adapter, no cluster |

**Intermittent failure.** In the first full integration run,
`TestAggregationScenariosPostgres/event_time_late_events_crash_rebalance` timed out waiting for every
offset to be committed. It ran about 9.5 s before that wait, which is normal for the whole subtest,
and then made no progress for 30 s. A slower machine does not explain that, so it looks like a stall.
(The state-store package also took 79 s in that run, against 34–43 s later; that is noted, not
explained.)

It did not fail again:

- 12 reruns of the subtest alone;
- 3 runs alongside the heaviest PostgreSQL packages;
- 30 runs while those packages ran in a loop;
- a second full integration run;
- the integration packages under `-race`.

The plan-cache change was ruled out: with and without it, the subtest took 12.6–14.8 s. The cause is not
known, and it stays open. The test now reports each partition's committed and end offsets, and what
each member applied, when the wait times out, so a recurrence shows where progress stopped.
