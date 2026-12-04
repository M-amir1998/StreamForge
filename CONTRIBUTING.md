# Contributing

1. Use Go 1.27.x. `source scripts/env.sh` keeps caches inside the project (`.cache/`).
2. Run `scripts/check.sh` (or `scripts/check.ps1`) before sending changes. It runs gofmt, `go mod tidy -diff`,
   `go vet`, staticcheck, unit tests, govulncheck and gitleaks.
3. Concurrency changes must pass `scripts/test/race.sh`.
4. Use small, conventional commits (`feat(scope): ...`, `fix(scope): ...`, `test: ...`, `docs: ...`).
5. Do not commit generated data, caches, broker/database volumes, profiles or secrets.
6. Every bug fix gets a deterministic regression test.
