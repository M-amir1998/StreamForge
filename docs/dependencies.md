# Dependencies, versions and licenses

Versions were selected from the Go module proxy and official image registries on 2026-12-04.
Only dependencies actually imported are listed as "in use"; the rest are planned and will be
moved up when adopted (and verified) in their milestone.

## Toolchain

| Component | Version | License | Notes |
|-----------|---------|---------|-------|
| Go | 1.27.4 | BSD-3-Clause | `go.mod` declares `go 1.27.0`; `GOTOOLCHAIN=local` prevents silent toolchain downloads |
| golang container (race tests) | `golang:1.27.4-bookworm` | BSD-3-Clause + Debian | glibc image; race detector requires cgo |

## Go modules in use

| Module | Version | License | Purpose |
|--------|---------|---------|---------|
| golang.org/x/sys | v0.50.0 | BSD-3-Clause | free-disk queries for the storage guard |
| golang.org/x/sync | v0.25.0 | BSD-3-Clause | errgroup for service lifecycles |
| google.golang.org/grpc | v1.85.0 | Apache-2.0 | gRPC ingestion API |
| google.golang.org/protobuf | v1.36.12 | BSD-3-Clause | protobuf wire contracts |
| github.com/twmb/franz-go (kgo, kerr) | v1.22.4 | BSD-3-Clause | Kafka producer / consumer-group client |
| github.com/twmb/franz-go/pkg/kadm | v1.20.1 | BSD-3-Clause | topic provisioning, offsets, lag |
| github.com/twmb/franz-go/pkg/kmsg | v1.15.3 | BSD-3-Clause | commit response inspection |
| github.com/jackc/pgx/v5 (pgx, pgxpool, pgconn) | v5.13.0 | MIT | PostgreSQL driver and bounded pool for the state store |
| github.com/jackc/puddle/v2 (indirect) | v2.2.3 | MIT | pgxpool resource pool |
| golang.org/x/net (indirect) | v0.62.0 | BSD-3-Clause | raised from the gRPC default to clear govulncheck findings |
| github.com/prometheus/client_golang (prometheus, collectors, promhttp) | v1.25.0 | Apache-2.0 | per-service metric registries and the `/metrics` handler |
| github.com/prometheus/common (expfmt) | v0.72.0 | Apache-2.0 | parsing scrapes in the services test |
| github.com/prometheus/client_model | v0.6.3 | Apache-2.0 | metric data model (metric types in the services test) |
| github.com/prometheus/procfs (indirect) | v0.22.0 | Apache-2.0 | process collector |
| github.com/beorn7/perks, cespare/xxhash/v2, munnerz/goautoneg (indirect) | v1.0.1, v2.3.0, v0.0.0-20191010083416 | MIT, MIT, BSD-3-Clause | dependencies of client_golang |
| go.opentelemetry.io/otel, otel/trace, otel/sdk | v1.48.0 | Apache-2.0 | tracing API, W3C trace-context propagation, tracer provider and sampler |
| go.opentelemetry.io/otel/exporters/stdout/stdouttrace | v1.48.0 | Apache-2.0 | span encoder for the bounded trace file |
| go.opentelemetry.io/otel/metric, otel/log, auto/sdk (indirect) | v1.48.0, v1.48.0, v1.2.2 | Apache-2.0 | dependencies of the OpenTelemetry SDK (no OpenTelemetry metrics or logs are exported) |
| github.com/go-logr/logr, go-logr/stdr, google/uuid (indirect) | v1.4.4, v1.2.2, v1.6.0 | Apache-2.0, Apache-2.0, BSD-3-Clause | dependencies of the OpenTelemetry SDK |

## Container images in use

| Image | Tag | Size on disk | License |
|-------|-----|--------------|---------|
| apache/kafka (KRaft) | 4.4.0 | 705 MB | Apache-2.0 |
| postgres | 18.7-alpine (`sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71`) | 434 MB | PostgreSQL License |
| golang (race tests only) | 1.27.4-bookworm | 1.25 GB | BSD-3-Clause + Debian |
| prom/prometheus (`promtool` checks; 3.13 LTS, supported until 2027-07-31) | v3.13.5 (`sha256:aafa9d694e6a883c02db516d9f6e5b84e14195f49a2a6456a4cca815edda72b9`) | 362 MB | Apache-2.0 |

## Tools (separate `tools/go.mod`, invoked with `go tool -modfile=tools/go.mod`)

| Tool | Version | License |
|------|---------|---------|
| honnef.co/go/tools/cmd/staticcheck | v0.8.2 | MIT |
| golang.org/x/vuln/cmd/govulncheck | v1.10.0 | BSD-3-Clause |
| github.com/zricethezav/gitleaks/v8 | v8.30.1 | MIT |
| github.com/bufbuild/buf/cmd/buf | v1.74.0 | Apache-2.0 |
| google.golang.org/protobuf/cmd/protoc-gen-go | v1.36.12 | BSD-3-Clause |
| google.golang.org/grpc/cmd/protoc-gen-go-grpc | v1.6.2 | Apache-2.0 |

staticcheck plus `go vet` is the "narrowly scoped equivalent" of golangci-lint chosen to keep the
tool dependency footprint small.

## Planned (verified version numbers, not yet imported)

| Module / image | Version | License |
|----------------|---------|---------|
| github.com/ClickHouse/clickhouse-go/v2 | v2.52.0 | Apache-2.0 |
| clickhouse/clickhouse-server image | 26.8 (LTS) alpine | Apache-2.0 |

## Broker choice

Apache Kafka 4.x (KRaft, no ZooKeeper) is the single mandatory integration target: Apache-2.0
licensed, reference implementation of the protocol, transactions and KIP-848 consumer groups.
Redpanda is not tested and therefore not claimed compatible.

Consumer groups use the classic protocol with the cooperative-sticky balancer. franz-go v1.22
offers KIP-848 server-side assignment (`ServerSideBalancer`), but only with range/sticky
balancers and with a documented STALE_MEMBER_EPOCH commit hazard before Kafka 4.3; the classic
protocol is the conservative choice here and is what the integration tests exercise.
