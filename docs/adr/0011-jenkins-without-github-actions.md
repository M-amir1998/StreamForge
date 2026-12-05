# ADR 0011: Jenkins pipeline, no GitHub Actions

## Status

Accepted (milestones 1 and 16). **The pipeline is defined but no Jenkins controller has ever run it.** The
Jenkinsfile has not been checked by Jenkins' declarative linter either. A Jenkinsfile in the repository is
not CI success.

## Context

The specification required Jenkins as the CI system and no GitHub Actions. No Jenkins controller was
available on the development machine.

## Decision

- A declarative [`Jenkinsfile`](../../Jenkinsfile) with required stages (toolchain, static checks, unit tests,
  fuzz smoke, security scans, build, bounded demo, Helm) and stages behind parameters (race, on by default;
  integration, Prometheus rules, image, compose smoke, visual assets, extended benchmarks).
- Two optional stages always fail with `NOT RUN`, because the repository has nothing for them to run: a
  ClickHouse adapter and a Kubernetes cluster. Turning them on cannot produce a green build.
- Every other stage has a **local equivalent** (`scripts/check.sh`, `scripts/test/*.sh`, `scripts/dev/*.sh`,
  `make` targets, `scripts/render/assets.py`, `go test -bench`). All but the benchmarks were run on the development machine and their results recorded
  ([Jenkins, local runs of the stage commands](../ci/jenkins.md#local-runs-of-the-stage-commands)).
- No credentials, no pushes, no image publication, no deployment from CI.
- There is no `.github/workflows` directory.

## Alternatives considered

- **GitHub Actions.** Excluded by the specification.
- **No CI definition, only local scripts.** Rejected: the stages, their gating and their artifacts are worth
  defining even before a controller exists.

## Consequences

- CI status is "pending" in [PROJECT_STATUS](../../PROJECT_STATUS.md). The evidence for each check is a local run on Windows 11
  with Git Bash and Docker Desktop, not a Linux Jenkins agent.
- Local results for milestone 16: unit tests 47 packages, 56.4 % statement coverage; race tests 41 packages
  in a container; one intermittent stall in an integration subtest that did not recur in the reruns listed
  there; its cause is unknown and it stays open
  ([Jenkins](../ci/jenkins.md#local-runs-of-the-stage-commands)).
- The race detector needs cgo, so on hosts without a C compiler the race stage runs in the pinned
  `golang:1.27.4-bookworm` container (`scripts/test/race.sh`).

## References

- [Jenkins](../ci/jenkins.md), [`Jenkinsfile`](../../Jenkinsfile)
- Tools in `tools/go.mod`: staticcheck v0.8.2, govulncheck v1.10.0, gitleaks v8.30.1, buf v1.74.0
