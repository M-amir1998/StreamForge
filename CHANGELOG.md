# Changelog

All notable changes are recorded here. The project has not made a release yet.

## [Unreleased]

### Added
- Go module, `streamforge` CLI with `version`, `doctor`, `storage status|clean`.
- Storage guard with per-area budgets, free-disk reserve, symlink-safe dry-run cleanup.
- Event contracts: envelope, strict JSON decoding (duplicate/case-variant keys rejected), schema registry with
  four synthetic types, canonical payloads, semantic hash v1, deterministic derived IDs, protobuf API,
  `streamforge schema list|validate`.
- Local quality gate scripts, containerized race tests, fuzz smoke runner, Jenkinsfile.
