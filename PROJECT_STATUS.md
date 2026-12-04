# Project status

Last updated: 2026-12-04. This file is the recovery point for resumed sessions: read it, then
`git log --oneline`, then `scripts/check.sh --quick`.

## Milestones

| # | Milestone | State | Commit |
|---|-----------|-------|--------|
| 1 | Foundation | done | see git log (`chore: bootstrap StreamForge Go workspace`) |
| 2 | Event contracts | done | `feat(event): define versioned event contracts and validation` |
| 3 | Native pipeline + deterministic broker | done | `feat(pipeline): add deterministic event processing core` |
| 4 | REST + gRPC ingress, auth, rate limits | done | `feat(ingest): add bounded REST and gRPC event gateway` |
| 5–18 | see docs/development/IMPLEMENTATION_PLAN.md | planned | — |

## Environment actually used

| Item | Value |
|------|-------|
| OS | Windows 11 Pro (x86-64), 12 logical CPUs, 16 GB RAM, CPU only |
| Go | 1.27.4 windows/amd64, user-local SDK (no system install, PATH set per shell by `scripts/env.sh`) |
| Docker | Docker Desktop engine 29.8.1 (WSL2 backend), VM limit ≈ 8 GB, Compose 5.5.1 |
| C toolchain | none → `go test -race` runs in `golang:1.27.4-bookworm` container |
| Disk | ≈ 39 GB free at start; 30 GB reserve → ≈ 9 GB working budget (images + data + caches) |

## Storage budgets (configured, see `internal/storageguard`)

go-build cache 2 GiB, module cache 2 GiB, local service data 3 GiB, results 1 GiB, tmp 256 MiB,
free-disk reserve 30 GiB. Docker images are outside these areas and are tracked separately:
`golang:1.27.4-bookworm` 1.25 GB.

## Validation evidence (milestone 1)

| Check | Result |
|-------|--------|
| `scripts/check.sh` (gofmt, tidy-diff, vet, staticcheck, build, unit tests, govulncheck, gitleaks dir+history) | pass |
| `go test -race` natively on Windows | unavailable: `-race requires cgo` (no C compiler) |
| `scripts/test/race.sh` (Linux container) | pass |
| Jenkins | Jenkinsfile defined; **no Jenkins server run yet** (pending) |

## Validation evidence (milestone 2)

| Check | Result |
|-------|--------|
| unit tests `internal/event`, `internal/schema`, `internal/wire` | pass |
| golden semantic hash reproduced independently (Python, from the documented serialization) | match |
| fuzz smoke `FuzzDecodeEnvelope`, `FuzzCanonicalize` (20 s each) | pass after fix |
| bug found by fuzzing: duplicate / case-variant JSON keys accepted, payload bytes altered by HTML escaping | fixed, regression fixture committed |
| `buf lint` + generated code consistency (`scripts/test/proto-check.sh`) | pass |

## Validation evidence (milestone 3)

| Check | Result |
|-------|--------|
| memory broker: Kafka murmur2 vectors, cooperative rebalance, commit fencing, retention, pause, fault injection | pass |
| pipeline: dispositions, deterministic IDs, config-versioned lineage, filters/enrich/redact/route, order-independence property | pass |
| processor: effects acknowledged before commit; ambiguous DLQ ack stops the safe prefix | pass |
| `streamforge demo native` reconciliation test (counts match exactly) | pass |
| race tests (`scripts/test/race.sh ./internal/...`) | pass |

## Validation evidence (milestone 4)

| Check | Result |
|-------|--------|
| HTTP: status/code matrix (401/403/413/415/422/429/503/504), partial batches, tenant spoofing, same IDs across tenants | pass |
| in-flight bound rejects instead of queueing; client disconnect does not cancel an in-progress publish | pass |
| gRPC over bufconn: accepted/rejected per event, InvalidArgument / Unauthenticated / PermissionDenied | pass |
| sample client: ambiguous ack retried with identical IDs and semantic hashes | pass |
| config precedence (file < env), strict file, secrets only via `*_FILE`, redaction, loopback-only binds | pass |
| `serve ingest` lifecycle: ready → accept → cancel → ordered shutdown, listeners closed | pass |
| manual smoke: `serve ingest` (memory broker) + `send` REST 300 events and gRPC 100 events all accepted, 401 without token | pass |
| race tests for ingress/app/client/ratelimit | pass |
| Windows: `kill -INT` from Git Bash does not deliver a console interrupt to the Go process; shutdown is verified through context cancellation in tests | noted |

## Blockers / notes

- None blocking. Jenkins server not available locally: CI status is "pending", local gate is the evidence.
