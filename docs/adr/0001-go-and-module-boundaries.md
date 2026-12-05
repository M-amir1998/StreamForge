# ADR 0001: Go, one module, one binary, interfaces at infrastructure boundaries

## Status

Accepted (milestone 1; layout unchanged since).

## Context

StreamForge has five services (ingest, processor, aggregator, sink, query) and operator tooling (replay,
reconciliation, accounting, load generation). The specification asked for distinct deployable services
without a giant shared package, explicit interfaces where they help testing, and a single Go module to
start with. The project runs on one laptop with a tight disk budget.

## Decision

- **One Go module** (`go 1.27.0` in `go.mod`, built with Go 1.27.4 and `GOTOOLCHAIN=local`). Developer tools
  live in a separate `tools/go.mod`, so they do not enter the main module's dependency graph.
- **One binary, `streamforge`, with subcommands**: `serve ingest|processor|aggregator|sink|query` and the
  tools (`dlq`, `state`, `analytics`, `accounting`, `load`, ...). One image serves every service.
- **`cmd/` stays thin.** Each service has one `Run*` function in `internal/app`, which reads config and wires
  adapters.
- **Stage logic depends on interfaces**: `broker.Producer`, `broker.GroupConsumer`, `state.Store`,
  `state.Outbox`, `analytics.Projection`. Only `internal/app` and `cmd/streamforge` import `broker/kafka`,
  `state/postgres` or `analytics/pgproj`.
- **Two implementations per interface**: in-memory (deterministic, for tests and `demo native`) and real
  (Kafka, PostgreSQL). Both pass the same contract suites.

## Alternatives considered

- **A binary per service.** The specification allowed either. Five images and five build targets would add
  disk and build cost for no isolation gain on one host. The subcommand split keeps each service's lifecycle,
  config and health checks separate anyway.
- **Several Go modules.** Rejected for now: shared contracts (`event`, `window`, `state`) would need versioned
  releases between modules for no benefit at this size.
- **A shared `common` or `util` package.** Rejected by the specification. Packages are split by concept; the
  leaves (`event`, `window`, `broker`, `topics`, `retry`) import nothing internal.
- **Abstracting everything behind interfaces.** Rejected. Interfaces exist where a second implementation is
  used (tests, the native demo), not for clocks or loggers in general.

## Consequences

- The import graph is acyclic by construction, and the direction is visible:
  [overview, package dependencies](../architecture/overview.md#package-dependencies).
- The same contract suite runs on the in-memory fakes and on PostgreSQL (`internal/state/statetest`,
  `internal/analytics/projtest`), so fake-backed tests are not mistaken for integration tests.
- One image (38 MB, measured; [deployment profiles](../deploy/profiles.md#container-image)) runs all five
  services.
- A few cross-links exist and are documented: `analytics/pgproj` uses `state/postgres` for its pool and
  migrator; `replay` imports `processor` and `aggregator` to reproduce their keys.

## References

- `go.mod`; `tools/go.mod` (staticcheck v0.8.2, govulncheck v1.10.0, gitleaks v8.30.1, buf v1.74.0)
- [Architecture overview](../architecture/overview.md)
- [Dependencies](../dependencies.md)
