# Changelog

All notable changes are recorded here. The project has not made a release yet.

## [Unreleased]

### Added
- Go module, `streamforge` CLI with `version`, `doctor`, `storage status|clean`.
- Storage guard with per-area budgets, free-disk reserve, symlink-safe dry-run cleanup.
- Event contracts: envelope, strict JSON decoding (duplicate/case-variant keys rejected), schema registry with
  four synthetic types, canonical payloads, semantic hash v1, deterministic derived IDs, protobuf API,
  `streamforge schema list|validate`.
- Deterministic in-memory broker (Kafka partitioner, cooperative rebalance, fencing, fault injection),
  pipeline stages with ACCEPTED/FILTERED/REJECTED/RETRYABLE_ERROR/TERMINAL_ERROR dispositions, processor with
  DLQ/quarantine before commit, synthetic workload generator, `streamforge demo native`.
- Ingestion gateway (REST + gRPC), hashed bearer tokens with scopes, process-local token-bucket rate limits,
  bounded in-flight admission, typed config with env/file precedence and file-only secrets, admin
  health/readiness, ordered shutdown, sample HTTP/gRPC clients, OpenAPI spec.
- Local quality gate scripts, containerized race tests, fuzz smoke runner, Jenkinsfile.
