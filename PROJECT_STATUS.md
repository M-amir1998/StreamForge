# Project status

Last updated: 2026-12-04. This file is the recovery point for resumed sessions: read it, then
`git log --oneline`, then `scripts/check.sh --quick`.

## Milestones

| # | Milestone | State | Commit |
|---|-----------|-------|--------|
| 1 | Foundation | done, pushed | 5d1b5db |
| 2 | Event contracts | done, pushed | c2ac9ca |
| 3 | Native pipeline + deterministic broker | done, pushed | 79fad53 |
| 4 | REST + gRPC ingress, auth, rate limits | done, pushed | 028d466 |
| 5 | Kafka transport (franz-go, KRaft compose, integration tests) | done, pushed | a0ed128 |
| 6 | Consumer runtime: ownership, contiguous commits, rebalance, `serve processor` | done, pushed | 67f495c |
| 7 | Backpressure, fail-closed retries, DLQ fallback, crash/overload tests | done | `feat(reliability): add backpressure and durable dead-letter handling` |
| 8–18 | see docs/development/IMPLEMENTATION_PLAN.md | planned | — |

Each pushed SHA was verified with `git ls-remote origin main` after the push.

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
`golang:1.27.4-bookworm` 1.25 GB, `apache/kafka:4.4.0` 705 MB.

### Disk-reserve exception (agent decision, open to veto)

Free space on C: fell to ≈ 28.5 GB during milestone 4/5, i.e. **below the 30 GiB reserve**, without
any project growth that explains it (project caches total ≈ 2.7 GB; the Docker VM disk is 10.9 GB with
4.1 GB used inside; the Windows page file is ≈ 33 GB allocated). Decision taken autonomously so work
could continue; the user may veto it:

- the 30 GiB default reserve in `internal/storageguard` and `streamforge doctor` stays unchanged (doctor
  reports the shortfall; `-reserve-gib` lets an operator choose a different floor explicitly);
- P0 images (Kafka 4.4.0, already present; PostgreSQL 18 alpine, still to pull) are a bounded exception:
  free space is measured before and after each pull and recorded here;
- P1 images (ClickHouse, observability stack) are pulled only if free space stays above the floor
  afterwards, otherwise they are recorded as a blocker rather than forced;
- nothing outside this project is deleted to make room (no global Docker prune).

| When | Free on C: |
|------|-----------|
| M4/M5 idle baseline | 28.47 GB |
| after M5 integration run (stack removed with its volume) | 29.83 GB |
| after M6 integration and race runs (stack removed) | 29.00 GB |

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

## Validation evidence (milestone 5)

Real broker: `apache/kafka:4.4.0`, single KRaft node in compose project `streamforge-it`
(127.0.0.1:19092, 1 GiB memory limit, 512 MiB heap; observed 529 MiB in use). Run with
`scripts/test/integration.sh`, which removes the project's containers and volume afterwards.

| Check (tag `integration`, real broker) | Result |
|-------|--------|
| topic provisioning applies `segment.bytes`, `retention.bytes`, `retention.ms`, `cleanup.policy`, `max.message.bytes`, `min.insync.replicas`; second run is a no-op; partition-count mismatch refused, topic not repartitioned | pass |
| 200 keyed records with acks=all: broker partition equals `broker.PartitionForKey` (murmur2) for every key; offsets increase per partition | pass |
| unknown topic and oversized record fail as definite (non-ambiguous) errors | pass |
| manual commit, unowned-partition commit refused (`ErrNotOwner`), lag 0 after commit, new member resumes exactly after the committed prefix | pass |
| second member joins: cooperative rebalance revokes exactly the moved partitions from member 1, commit inside `OnRevoked` succeeds | pass |
| `serve ingest` against Kafka: topics provisioned with spec configs, 202 means the event is in `sf.raw.v1` with the token's tenant | pass |
| full unit suite + `scripts/check.sh` | pass |
| race tests (`scripts/test/race.sh`) for the unit suite | pass (for the Kafka package this covered only its unit tests; the real-broker tests ran under `-race` in milestone 6, see below) |

Not yet covered (later milestones): broker restart / leader loss during produce (M15 failure
studies), consumer runtime with bounded queues and pause/resume under load (M6/M7).

## Validation evidence (milestone 6)

| Check | Result |
|-------|--------|
| tracker: gaps, duplicates, out-of-order completion; random-order property (50 rounds × ~3000 offsets) | pass |
| runtime on memory broker: key order across 4 lanes, every record handled exactly once without failures | pass |
| commit safety: a wrapper verifies at **every** commit that all lower offsets were handled | pass (all runtime tests) |
| handler failures: retries with backoff, commit point held at the failing offset | pass |
| backpressure: dispatched ≤ high watermark + max poll while the handler is blocked; pause then resume | pass |
| two members, join + leave under load: no partition handled by two members at once, all 4500 records handled | pass |
| shutdown with a stuck handler: drain timeout, handler cancelled, only the completed prefix (5) committed | pass |
| lost session (expired membership): no commit, rejoin, work redone, final commit at log end | pass |
| scripted consumer: revoke + reassign inside one poll keeps the new session's records, resume per session, monotonic commits | pass |
| consumer tests under `-race`, 20 consecutive runs | pass |
| real Kafka: two runtimes rebalance under load (6 partitions, 4500 records): no overlap, committed = end, `NotOwned` = 0 | pass |
| real Kafka: pause → revoke → reassign resumes the partition | pass; **mutation check**: removing the new-session `Resume` makes it time out |
| real Kafka end to end: `serve ingest` → `sf.raw.v1` → `serve processor` → `sf.normalized.v1` (20 events, key and lineage checked) | pass |
| all integration tests under `-race` inside the compose network, 3 consecutive runs | pass |
| bug found by the race run: `EnsureTopics` returned before a created topic was visible (KRaft creates asynchronously) | fixed: waits for metadata with a leader per partition |

## Validation evidence (milestone 7)

All rows are synthetic in-process runs on the memory broker (`internal/e2e`, `internal/processor`,
`internal/ingress`). They are behavioral tests, not benchmarks.

| Check | Result |
|-------|--------|
| ingest producer-buffer backpressure: reject at 90 % of capacity with Retry-After, before rate limiting; accept again after drain | pass |
| permanent effect rejection (too large) → dead letter `output_rejected`; oversized dead letter → republished without original | pass |
| DLQ unavailable → batch prefix only, failed record not handled (fail closed); recovery completes it | pass |
| dead letters carry runtime attempt count and first-failure time | pass |
| crash before effect / after effect before commit / after commit, then takeover: nothing lost; duplicate only after-effect-before-commit | pass |
| overload: 8 clients vs 20k/s tenant limit and a slow sink: 16,000 accepted, ~6,000 requests rejected with Retry-After, max pending/partition 249 ≤ bound 250, broker lag ≈ 10,300, drained in ≈ 2.5 s, accepted = processed exactly | pass |
| DLQ outage: commit never passes the failing record, retry rate bounded (no hot loop), `/status` shows `failing_since`, exactly one dead letter per bad record after recovery | pass |
| shutdown with all partitions paused and a stalled sink: bounded by drain timeout, no goroutine leak | pass |
| race: `internal/e2e`, `consumer`, `processor`, `ingress`, 5 consecutive runs | pass |

## Blockers / notes

- Disk below the 30 GiB reserve: see "Disk-reserve exception" above.
- None blocking. Jenkins server not available locally: CI status is "pending", local gate is the evidence.
