# Implementation plan

Milestones follow the master specification; each ends with tests, docs, review, commit and push.
Status values: `planned`, `partial`, `done` (validated as described in PROJECT_STATUS.md).

| # | Milestone | Commit subject | Priority |
|---|-----------|----------------|----------|
| 1 | Foundation: audit, module, CLI, storage guard, quality gate, Jenkinsfile | `chore: bootstrap StreamForge Go workspace` | P0 |
| 2 | Event contracts: envelope, identity/hash, JSON+protobuf, validation, fixtures | `feat(event): define versioned event contracts and validation` | P0 |
| 3 | Native pipeline + deterministic in-memory broker/state | `feat(pipeline): add deterministic event processing core` | P0 |
| 4 | HTTP/gRPC ingress, auth, tenant mapping, rate limiting | `feat(ingest): add bounded REST and gRPC event gateway` | P0 (gRPC P1) |
| 5 | Real broker (Apache Kafka KRaft) + franz-go adapter, topic provisioning | `feat(broker): integrate Kafka-compatible event transport` | P0 |
| 6 | Consumer runtime: partition ownership, contiguous commits, rebalance | `feat(consumer): enforce partition ownership and safe offset commits` | P0 |
| 7 | Backpressure, retries, DLQ/quarantine | `feat(reliability): add backpressure and durable dead-letter handling` | P0 |
| 8 | PostgreSQL inbox/dedup, window state, fencing | `feat(state): persist idempotent processing and window state` | P0 |
| 9 | Event-time windows, watermarks, late policy, oracle tests | `feat(window): add event-time aggregation and late-event policy` | P0 (sliding P1) |
| 10 | Transactional outbox relay and revisions | `feat(outbox): publish recoverable versioned aggregate events` | P0 |
| 11 | ClickHouse projection and logical dedup queries | `feat(analytics): add ClickHouse projection and query correctness` | P1 |
| 12 | Query API, DLQ replay, reconciliation | `feat(api): expose analytics and controlled event replay` | P1 |
| 13 | Metrics, traces, logs, dashboards, runbooks | `feat(observability): instrument stream health and recovery` | P1 |
| 14 | Load generator and benchmarks | `feat(bench): add reproducible streaming workload experiments` | P1 |
| 15 | Failure-injection studies | `test(e2e): verify replay and recovery under injected failures` | P1 |
| 16 | Compose profiles, Dockerfile, Helm, Jenkins gates | `feat(deploy): add resource-aware deployment profiles` | P0/P2 |
| 17 | Visuals, README, diagrams, interview guide | `docs: add measured demos and system design walkthrough` | P1 |
| 18 | Release validation | `chore: prepare validated initial release` | P0 |

## Key design decisions (summarized; ADRs in docs/adr)

- One Go module, one `streamforge` binary with service subcommands (`serve ingest|processor|aggregator|sink|query`).
- Broker: Apache Kafka 4.x in KRaft mode, single node RF=1 for local work; franz-go client.
- Default delivery: at-least-once transport with idempotent durable effects in PostgreSQL
  (inbox + window state + outbox in one transaction). No end-to-end exactly-once claim.
- Aggregation ownership: repartition normalized events by `(tenant, aggregation key)` so each window
  is owned by exactly one partition; offsets commit only after the DB transaction commits.
- ClickHouse is a projection; logical deduplication is done at query time (latest revision via argMax).
