# StreamForge

An event ingestion and stream-processing pipeline in Go, built to show correct, bounded and observable
stream processing on a real broker: partition-aware consumers with safe offset commits, idempotent
aggregation in PostgreSQL, event-time windows with watermarks, a transactional outbox, dead letters and
replay. Everything runs on one laptop, on synthetic data.

![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8) ![Kafka 4.4 KRaft](https://img.shields.io/badge/Kafka-4.4_KRaft-555)
![PostgreSQL 18](https://img.shields.io/badge/PostgreSQL-18-336791) ![CI: Jenkins, not yet run](https://img.shields.io/badge/CI-Jenkins_(not_yet_run)-lightgrey)
![License MIT](https://img.shields.io/badge/license-MIT-blue)

![Study D3: consumer lag through hard kills of the aggregator, processor and sink under 1,000 events/s; the gateway keeps accepting, every lag drains, and the oracle matches exactly](docs/assets/plots/crash-recovery.png)

*Measured, not illustrative: three services hard-killed in turn under load (`taskkill /F`, no graceful shutdown; study D3). Each
restarted consumer resumes from its last committed offset once the dead member's session expires. The
replay is absorbed as duplicates, and an independent oracle finds every window exact.
[Results](docs/benchmarks/failure-results.md) · [data](docs/benchmarks/data/D3/).*

## What is proved, and what is not

| | Status |
|---|---|
| Real Kafka 4.4 (KRaft, franz-go) and PostgreSQL 18 integration | integration-tested on every milestone (`scripts/test/integration.sh`) |
| At-least-once delivery with idempotent durable aggregation | crash, replay, rebalance and zombie-owner tests; failure studies D1–D3 with an independent oracle |
| Event-time windows: watermarks, lateness, revisions | tested against an independent oracle (study G exact); study E **failed** its oracle (see below) |
| Overload stays bounded; every accepted event is accounted for | studies A–C: queues bounded, zero loss, rejections visible |
| Tenant isolation (auth, rate limits, queries, replay) | unit and integration tests; study J |
| Container image, compose profiles, Grafana | measured smoke run and screenshots ([profiles](docs/deploy/profiles.md)) |
| Helm chart | linted, rendered and schema-validated; **never installed on a cluster** |
| Jenkins pipeline | defined; **no Jenkins controller has run it**. Its stage commands were run locally, except the extended benchmarks and two stages that cannot run here ([jenkins](docs/ci/jenkins.md)) |
| ClickHouse projection | **not built**: the analytical projection runs on PostgreSQL ([why](docs/adr/README.md)) |
| End-to-end exactly-once | **not claimed** |

## Architecture

```mermaid
flowchart LR
  C["clients<br/>(REST, gRPC)"] -->|bearer token| I[ingest]
  I -->|acks=all, idempotent| R[(sf.raw.v1)]
  R --> P[processor]
  P --> N[(sf.normalized.v1)]
  P --> D[("sf.dlq.v1 /<br/>sf.quarantine.v1")]
  N --> A[aggregator]
  A <-->|"one transaction per batch:<br/>inbox + windows + progress + outbox"| S[("PostgreSQL<br/>state")]
  A -->|outbox relay| G[(sf.aggregate.v1)]
  G --> K[sink]
  K --> J[("PostgreSQL<br/>analytics projection")]
  Q[query API] --> J
  Q -.-> S
```

Five services in one binary (`streamforge serve <service>`). Every consumer commits an offset only
after everything before it in that partition is done (a contiguous prefix). The aggregator commits its
offsets only after the database transaction. A crash between the two replays the batch, and the inbox
turns the replay into a no-op:

```mermaid
sequenceDiagram
  participant K as Kafka (sf.normalized.v1)
  participant A as aggregator
  participant DB as PostgreSQL
  K->>A: records at offsets 100..149
  A->>DB: one transaction: inbox insert (dedup), window update, progress, outbox
  Note over A: crash here: offsets not committed
  K->>A: same records again (after restart or rebalance)
  A->>DB: inbox already has them, so no window change (progress is monotonic)
  A->>K: commit offset 150
```

More: [overview](docs/architecture/overview.md), [delivery semantics](docs/architecture/delivery-semantics.md),
[event time](docs/architecture/event-time.md), [storage model](docs/architecture/storage-model.md),
[decision records](docs/adr/README.md).

## Guarantees, stated narrowly

- **At-least-once delivery** from an accepted request to the state store. The gateway answers `accepted`
  only after the broker's acknowledgement. When the outcome is unknown (timeout, broker gone), it says
  `unknown`, and the client resends with the same event ID.
- **Idempotent aggregation.** Durable window state changes once per unique event ID and stage, within
  Kafka's retention. The inbox keeps every identity; nothing prunes it, so its growth is the price of
  that. A conflicting resend (same ID, different content) is dead-lettered, not applied.
- **Order** is per partition, by key. Nothing orders events across partitions.
- **Analytics** receive window revisions at least once. Queries read the latest revision per window, so
  duplicates do not inflate results.
- **Not covered:** loss of the single broker's or database's disk, replay beyond retention, clock skew, and
  atomicity across Kafka and PostgreSQL beyond the inbox and outbox. Details:
  [delivery semantics](docs/architecture/delivery-semantics.md).

## Quickstart

Go 1.27.x, Git Bash or a POSIX shell. No Docker needed for the first step.

```bash
source scripts/env.sh                      # project-local Go caches under .cache/
go test ./...                              # deterministic unit, simulation and fuzz-seed tests
go run ./cmd/streamforge demo native       # in-process ingest → process → normalized/DLQ, exact accounting
```

With Docker, the whole system as containers (Kafka, PostgreSQL, five services, Prometheus, Grafana):

```bash
SF_SMOKE_KEEP=1 scripts/dev/compose-smoke.sh   # build, start, 30 s of load, accounting, checks
# Grafana: http://127.0.0.1:13000 · ingest: http://127.0.0.1:18080 · query: http://127.0.0.1:18081
scripts/dev/compose-smoke.sh down              # removes this project's containers and volumes only
```

Integration tests against a real broker and database: `scripts/test/integration.sh`. Step by step:
[local quickstart](docs/tutorials/local-quickstart.md).

### One event

```bash
TOKEN=$(sed -E 's/.*"tenant-a":"([^"]+)".*/\1/' tmp/compose/load-tokens.json)   # written by compose-smoke.sh
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)   # the gateway refuses event times more than 30 days old
curl -s -X POST http://127.0.0.1:18080/v1/events \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"event_id":"evt-0001","source_id":"sensor-gw-1","event_type":"device.temperature","schema_version":1,
       "event_time":"'"$NOW"'","payload":{"device_id":"dev-42","value":71.6,"unit":"F"}}'
```

```json
{"result":{"event_id":"evt-0001","outcome":"accepted","partition":3,"offset":9371}}
```

`202` means the broker acknowledged the event. That response is from a run against the compose stack;
partition and offset vary. Sending the same `event_id` again is accepted too: the aggregator's inbox, not the
gateway, removes the duplicate. Invalid input gets `422`
with a field-level code. Overload gets `429` or `503` with `Retry-After`. A publish timeout gets `504`, a
retryable error: the outcome is unknown, so resend with the same ID. [API reference](docs/api.md).

## Measured results

All numbers come from one laptop (13th-gen Intel i5, 16 GB RAM, Windows 11 with Docker Desktop on
WSL2). The services, Kafka, PostgreSQL and the load generator all share it. Treat the numbers as
behaviour, not as capacity.

![Study A: gateway p50, p95 and p99 latency against offered rate; sustainable up to 2,000 events/s on this host](docs/assets/plots/latency-vs-rate.png)

| Study | What it showed | Result |
|-------|----------------|--------|
| A: offered rate | sustainable up to **2,000 events/s** (p95 98 ms, zero loss). At 3,000 and 4,000/s the load generator fell behind; still zero loss | [results](docs/benchmarks/results.md#study-a-offered-rate) |
| B: batching | per-transaction cost limits throughput: at 16 records per aggregator transaction, goodput was 975/s of 2,000/s offered; 256 and 500 kept up | [results](docs/benchmarks/results.md#study-b-batching-and-concurrency) |
| C: backpressure | queues stayed within bounds, memory ≤ 81 MiB, tenant throttled over its limit, zero loss | pass |
| D1–D3: crashes | failpoints after handling and after the state commit; hard kills of three services: oracle exact | pass |
| E: rebalance | takeover in 15.8 s (session timeout). 132 on-time events were judged late after a partition stalled while another advanced the watermark. Nothing was lost, but the oracle failed. The lesson is documented | **fail**, explained |
| F: dependency outages | PostgreSQL and Kafka stopped under load: no process exited; all ready 0.6 s after PostgreSQL and 10.1 s after Kafka came back; zero loss. This study found a producer bug, now fixed | pass |
| G: event time | 884 windows exact in state and projection | pass |
| J: tenant isolation | the second tenant was unaffected while the first was held at its rate limit | pass |

Plans were committed before the runs: [plan](docs/benchmarks/plan.md), [failure plan](docs/benchmarks/failure-plan.md).
Method: [methodology](docs/benchmarks/methodology.md). Failure results: [failure-results](docs/benchmarks/failure-results.md).

## Observability

Prometheus metrics from every service, seven generated Grafana dashboards, SLO rules, 22 alerts with
runbooks, and trace and log correlation ([observability](docs/architecture/observability.md),
[runbooks](docs/runbooks/README.md)). These screenshots come from the compose stack during a demo run in
which the sink was stopped for 33 s:

![Grafana Stream Health: consumer lag near zero except a spike of about 27,000 records for the sink after its 33-second stop, drained within one scrape](docs/assets/grafana/stream-health.png)

More: [pipeline overview](docs/assets/grafana/pipeline-overview.png), [processing](docs/assets/grafana/processing.png),
[event time](docs/assets/grafana/event-time.png). How each asset was made, from which run and revision:
[manifest](docs/assets/manifest.json).

## Deployment profiles

| Profile | What runs | Status |
|---------|-----------|--------|
| A native | Go core with the in-memory broker | tested |
| B minimal | Kafka + PostgreSQL in compose, services as processes or containers | tested |
| C analytics | ClickHouse | not built |
| D observability | Prometheus + Grafana | tested |
| E Kubernetes | Helm chart | rendered and validated only |

Image: 38 MB, `scratch`, non-root, read-only root filesystem. Details and measured footprint:
[deployment profiles](docs/deploy/profiles.md).

## Known limitations

- Single Kafka broker and single PostgreSQL instance (development topology). No replication was tested.
- The analytical projection is PostgreSQL, not ClickHouse.
- No Jenkins run, no Kubernetes install.
- Study E failed its oracle, explained above: `out_of_order + allowed_lateness` must exceed the longest
  partition stall.
- One intermittent stall in an end-to-end test (once in M16; not reproduced in 45 reruns) is open
  ([details](docs/ci/jenkins.md#local-runs-of-the-stage-commands)).
- All measurements come from one shared laptop.

Release: [v0.1.0-rc.1](docs/release/v0.1.0-rc.1.md), a pre-release validated from a fresh clone.
Status and evidence per milestone: [PROJECT_STATUS.md](PROJECT_STATUS.md). Learning material:
[interview guide](docs/interview/README.md).

## License

MIT, see [LICENSE](LICENSE).
