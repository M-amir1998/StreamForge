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

## Tools (separate `tools/go.mod`, invoked with `go tool -modfile=tools/go.mod`)

| Tool | Version | License |
|------|---------|---------|
| honnef.co/go/tools/cmd/staticcheck | v0.8.2 | MIT |
| golang.org/x/vuln/cmd/govulncheck | v1.10.0 | BSD-3-Clause |
| github.com/zricethezav/gitleaks/v8 | v8.30.1 | MIT |

staticcheck plus `go vet` is the "narrowly scoped equivalent" of golangci-lint chosen to keep the
tool dependency footprint small.

## Planned (verified version numbers, not yet imported)

| Module / image | Version | License |
|----------------|---------|---------|
| github.com/twmb/franz-go (+ pkg/kadm) | v1.22.4 / v1.20.1 | BSD-3-Clause |
| github.com/jackc/pgx/v5 | v5.13.0 | MIT |
| github.com/ClickHouse/clickhouse-go/v2 | v2.52.0 | Apache-2.0 |
| github.com/prometheus/client_golang | v1.25.0 | Apache-2.0 |
| google.golang.org/grpc | v1.85.0 | Apache-2.0 |
| google.golang.org/protobuf | v1.36.12 | BSD-3-Clause |
| go.opentelemetry.io/otel (+sdk) | v1.48.0 | Apache-2.0 |
| golang.org/x/sync | v0.25.0 | BSD-3-Clause |
| apache/kafka (KRaft) image | 4.4.0 | Apache-2.0 |
| postgres image | 18.x alpine | PostgreSQL License |
| clickhouse/clickhouse-server image | 26.8 (LTS) alpine | Apache-2.0 |

## Broker choice

Apache Kafka 4.x (KRaft, no ZooKeeper) is the single mandatory integration target: Apache-2.0
licensed, reference implementation of the protocol, transactions and KIP-848 consumer groups.
Redpanda is not tested and therefore not claimed compatible.
