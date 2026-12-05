# ADR 0010: Modular deployment profiles, minimal profile first

## Status

Accepted (milestones 5, 8 and 16).

## Context

The project runs on one Windows laptop (12 logical CPUs, 16 GB RAM) with Docker Desktop on WSL2. About 39 GB
was free at the start and 30 GB is kept as a reserve, which left a working budget of about 9 GB for images,
data and caches ([PROJECT_STATUS](../../PROJECT_STATUS.md)).
Running every component at once is neither possible on every machine nor needed for most tasks.

## Decision

Profiles add only what a task needs ([deployment profiles](../deploy/profiles.md)):

| Profile | Contents | Status |
|---------|----------|--------|
| A native | in-memory broker, state and projection; `streamforge demo native`, unit tests | tested |
| B minimal | Kafka + PostgreSQL in compose, services as host processes | tested (integration suite, Studies A to J) |
| B containers | B plus the five services as containers (`app` profile) | tested by `scripts/dev/compose-smoke.sh` |
| C analytics | ClickHouse | **not built** ([ADR 0006](0006-analytical-projection-on-postgresql.md)) |
| D observability | Prometheus and Grafana from generated files | tested by the compose smoke |
| E Kubernetes | Helm chart | **rendered and schema-validated only; never installed** |

- Every published port binds to `127.0.0.1`; every container has a memory and CPU limit (Kafka 1 GiB / 2,
  PostgreSQL 512 MiB / 1, each app container 256 MiB / 1).
- The application image is built from `scratch` with a static binary, runs as `65532:65532` with a read-only
  root filesystem and no capabilities.
- Scripts use their own compose project names and ports and remove only their own containers and volumes.

## Alternatives considered

- **One full stack for everything.** Rejected: Grafana alone is a 1.9 GB image, and the integration tests and
  benchmarks need only Kafka and PostgreSQL.
- **A local Kubernetes cluster (kind or k3d).** None was set up, so the chart is checked with `helm lint`,
  `helm template`, schema refusals and kubeconform instead, and nothing claims that it runs.
- **ClickHouse in the analytics profile.** Blocked by the disk reserve ([ADR 0006](0006-analytical-projection-on-postgresql.md)).

## Consequences

- Measured on the development machine: image 38 MB; nine containers healthy in 44 s; idle memory after the
  smoke load 10.6 to 16.4 MiB per app container, Kafka 445 MiB, PostgreSQL 99 MiB, Grafana 303 MiB of 384 MiB
  ([deployment profiles](../deploy/profiles.md#observed-resources-measured)). These are single readings, not
  peaks.
- Single broker, single database: no high availability in any profile.
- Nothing claims that the Helm chart runs on a cluster.

## References

- `compose.yaml`: `apache/kafka:4.4.0`, `postgres:18.7-alpine`, `prom/prometheus:v3.13.5`,
  `grafana/grafana:13.2.7-distroless` (all but Kafka pinned by digest)
- `Dockerfile`: `golang:1.27.4-bookworm` builder (by digest), `scratch` runtime
- Helm 4.3.2 and kubeconform v0.8.0 from pinned images (`scripts/dev/helm-check.sh`)
- [Local stack](../development/local-stack.md), [quickstart](../tutorials/local-quickstart.md)
