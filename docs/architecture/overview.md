# Architecture overview

StreamForge is an event ingestion, stream-processing and analytics pipeline in Go. Clients send events to a
gateway. The gateway writes them to Kafka. Consumers validate them, aggregate them into event-time windows in
PostgreSQL, and publish window revisions that feed an analytics projection and a read-only query API.

It is a single-node portfolio project. Everything on this page was built and tested locally. Where the
original plan differs from what was built, the difference is stated. Status per milestone:
[PROJECT_STATUS.md](../../PROJECT_STATUS.md).

## Context

```mermaid
flowchart LR
  producer["Event producers: apps, devices, services (bearer token, ingest scope)"]
  analyst["API clients and dashboards (bearer token, query scope)"]
  operator["Operator: streamforge CLI (admin scope for DLQ, replay, accounting)"]
  subgraph sf["StreamForge"]
    gw["Ingestion gateway"]
    pipe["Processing pipeline"]
    api["Query API"]
  end
  kafka[("Apache Kafka 4.4, KRaft, single node")]
  pg[("PostgreSQL 18")]
  obs["Prometheus and Grafana (optional profile)"]
  producer -->|"REST or gRPC"| gw
  analyst -->|"REST"| api
  operator -->|"CLI over Kafka and PostgreSQL"| sf
  gw --> kafka
  kafka --> pipe
  pipe --> kafka
  pipe --> pg
  api --> pg
  obs -->|"scrapes /metrics"| sf
```

## Containers

```mermaid
flowchart TB
  client["Clients"]
  subgraph svc["streamforge serve (one binary, five services)"]
    ingest["ingest: REST :8080, gRPC :8090"]
    proc["processor"]
    agg["aggregator + outbox relay"]
    sink["sink"]
    query["query: REST :8081"]
  end
  subgraph kafka["Kafka topics"]
    raw[("sf.raw.v1")]
    norm[("sf.normalized.v1")]
    aggt[("sf.aggregate.v1")]
    dlq[("sf.dlq.v1")]
    quar[("sf.quarantine.v1")]
    audit[("sf.audit.v1")]
  end
  subgraph pg["PostgreSQL"]
    state[("state: sf_inbox, sf_window_state, sf_watermark, sf_outbox, ...")]
    proj[("sf_analytics.aggregate_revisions")]
  end
  cli["streamforge CLI: dlq, state, analytics, accounting"]
  client --> ingest
  ingest --> raw
  raw --> proc
  proc --> norm
  proc --> dlq
  proc --> quar
  norm --> agg
  agg -->|"one transaction per batch"| state
  agg --> dlq
  agg --> quar
  state -->|"relay reads the outbox"| agg
  agg -->|"relay publishes revisions"| aggt
  aggt --> sink
  sink --> proj
  sink --> dlq
  sink --> quar
  client --> query
  query -->|"backend=projection"| proj
  query -->|"backend=state"| state
  cli -->|"replay"| raw
  cli -->|"replay"| norm
  cli -->|"audit"| audit
```

Every service also serves an admin listener with `/healthz`, `/readyz` and `/metrics` ([API](../api.md#admin-endpoints)).

## Service responsibilities

| Service | Reads | Writes | Owns | Detail |
|---------|-------|--------|------|--------|
| ingest (`serve ingest`) | REST and gRPC requests | `sf.raw.v1` | authentication, tenant from the token, admission (in-flight, rate, producer buffer), strict validation, canonical payload | [ingestion](ingestion.md) |
| processor (`serve processor`) | `sf.raw.v1` (group `sf-processor`) | `sf.normalized.v1`, `sf.dlq.v1`, `sf.quarantine.v1` | normalization, derived IDs, re-keying by aggregation key | [reliability](reliability.md) |
| aggregator (`serve aggregator`) | `sf.normalized.v1` (group `sf-aggregator-v2`) | PostgreSQL state; `sf.aggregate.v1` through its relay; dead letters | deduplication, event-time windows, watermarks, fencing, the outbox | [state](state.md), [outbox](outbox.md) |
| sink (`serve sink`) | `sf.aggregate.v1` (group `sf-analytics-sink-v1`) | `sf_analytics.aggregate_revisions`; dead letters | idempotent projection of window revisions, pruning of superseded revisions | [analytics](analytics.md) |
| query (`serve query`) | the projection or the state, read-only pools | nothing | tenant-scoped, bounded analytics reads | [query](query.md) |
| CLI | Kafka without a consumer group, PostgreSQL | replays to `sf.raw.v1` or `sf.normalized.v1`, audit records | DLQ list and replay, end of input, reconciliation, accounting | [replay](replay.md) |

There are no synchronous calls between services in the pipeline. Topics and PostgreSQL are the only
interfaces between them.

## Topics

Declared in `internal/topics/topics.go`. Names carry a version: a breaking format change gets a new topic.
Retention below is the local profile (`topics.Local`, replication factor 1).

| Topic | Key | Partitions (local) | Retention | Producer | Consumer |
|-------|-----|--------------------|-----------|----------|----------|
| `sf.raw.v1` | partition key, default `tenant/source_id` | 4 | 3 days or 64 MiB per partition | ingest, replay | processor |
| `sf.normalized.v1` | `tenant\|event_type\|entity` | 4 | 3 days or 32 MiB | processor, replay | aggregator |
| `sf.aggregate.v1` | `tenant\|aggregation_key` | 4 | 7 days or 16 MiB | aggregator relay | sink |
| `sf.dlq.v1` | `tenant/event_id` | 1 | 14 days or 16 MiB | processor, aggregator, sink | `streamforge dlq`, accounting |
| `sf.quarantine.v1` | `quarantine/topic/partition/offset` | 1 | 14 days or 8 MiB | processor, aggregator, sink | `streamforge dlq list -quarantine` |
| `sf.audit.v1` | replay ID | 1 | 30 days or 8 MiB | replay CLI | operators |

Ordering is per partition only ([partitioning](partitioning.md)). The processor re-keys records so that every
window of an aggregation group lives in one normalized partition.

## Package dependencies

One Go module. Commands live in `cmd/streamforge`, everything else in `internal/`, wire contracts in `api/`.
The graph below is taken from the imports (`go list`), simplified: test-only packages are left out, and an
arrow means "imports".

```mermaid
flowchart TB
  cmd["cmd/streamforge"]
  app["internal/app (wiring)"]
  subgraph handlers["Stage logic"]
    ingress["ingress"]
    processor["processor"]
    aggregator["aggregator"]
    outbox["outbox"]
    sinkp["sink"]
    queryp["query"]
  end
  subgraph runtime["Runtime"]
    consumer["consumer"]
  end
  subgraph adapters["Adapters"]
    kafkaa["broker/kafka"]
    memb["broker/memory"]
    pgs["state/postgres"]
    pgproj["analytics/pgproj"]
  end
  subgraph model["Contracts and models"]
    state["state"]
    analytics["analytics"]
    aggregate["aggregate"]
    pipeline["pipeline"]
    dlq["dlq"]
    schema["schema"]
    auth["auth"]
  end
  subgraph leaves["Leaves: no internal imports"]
    event["event"]
    window["window"]
    broker["broker (interfaces)"]
    topics["topics"]
    retry["retry"]
  end
  cmd --> app
  app --> handlers
  app --> adapters
  handlers --> runtime
  handlers --> model
  adapters --> model
  runtime --> leaves
  model --> leaves
  adapters --> leaves
```

Rules the imports follow:

- **Stage logic depends on interfaces, not on infrastructure.** `processor`, `aggregator`, `outbox` and `sink`
  use `broker.Producer`, `state.Store`, `state.Outbox` and `analytics.Projection`. None of them imports
  `broker/kafka` or `state/postgres`. Only `internal/app` and `cmd/streamforge` choose the adapters.
- **The same contracts run on two implementations.** The in-memory broker and the in-memory state and
  projection pass the same contract suites as Kafka and PostgreSQL (`internal/state/statetest`,
  `internal/analytics/projtest`), which is how `streamforge demo native` runs without services.
- **Leaves import nothing internal.** `event`, `window`, `broker`, `topics`, `retry`, `ratelimit`,
  `lifecycle`, `storageguard` and `buildinfo` have no internal imports.
- **Known cross-links.** `analytics/pgproj` imports `state/postgres` for its pool and migrator.
  `telemetry` imports `consumer` and `state` for probes. `replay` imports `processor` and `aggregator` to
  reproduce their keys, and `accounting` imports `replay`. Go forbids import cycles, so none exists.

The reasons for this layout are in [ADR 0001](../adr/0001-go-and-module-boundaries.md).

## Planned versus built

The specification's architecture diagram differs from the code in these places:

| Planned | Built |
|---------|-------|
| ClickHouse as the analytical store | PostgreSQL schema `sf_analytics`, behind `analytics.Projection` ([ADR 0006](../adr/0006-analytical-projection-on-postgresql.md)) |
| sink reads the normalized topic and the aggregate topic | sink reads only `sf.aggregate.v1` |
| query service reads ClickHouse | query reads the projection or the state store (`backend=state`) |
| Redis optional | not used: no cache ([query](query.md#caching)) |
| Kubernetes | Helm chart rendered and schema-validated, never installed ([deployment profiles](../deploy/profiles.md)) |
| Jenkins CI | Jenkinsfile defined; no Jenkins controller has run it ([Jenkins](../ci/jenkins.md)) |

## Where to read next

| Topic | Page |
|-------|------|
| What is guaranteed and what is not | [delivery semantics](delivery-semantics.md) |
| Goroutines, bounds, shutdown | [concurrency](concurrency.md) |
| Windows, watermarks, late data | [event time](event-time.md) |
| Tables, transactions, retention | [storage model](storage-model.md) |
| Event envelope, hashes, IDs | [data contracts](data-contracts.md) |
| Metrics, traces, logs, SLOs | [observability](observability.md), [SLOs](slo.md) |
| Threats and mitigations | [threat model](../security/threat-model.md) |
| API reference | [API](../api.md) |
| Running it locally | [quickstart](../tutorials/local-quickstart.md), [deployment profiles](../deploy/profiles.md) |
| Measurements | [benchmark method](../benchmarks/methodology.md), [results](../benchmarks/results.md), [failure studies](../benchmarks/failure-results.md) |
| Operations | [runbooks](../runbooks/README.md) |
| Decisions | [ADRs](../adr/README.md) |
