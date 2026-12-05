#!/usr/bin/env bash
# Local quality gate: the same required checks Jenkins runs, without Docker.
# Usage: scripts/check.sh [--quick]
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=scripts/env.sh
source scripts/env.sh
TOOLS="-modfile=tools/go.mod"

step() { printf '\n==> %s\n' "$*"; }

step "go version"; go version
step "gofmt"
unformatted="$(gofmt -l $(git ls-files '*.go') || true)"
if [ -n "$unformatted" ]; then echo "unformatted files:"; echo "$unformatted"; exit 1; fi
step "go mod verify / tidy check"
go mod verify
GOFLAGS= go mod tidy -diff
step "go vet"; go vet ./...
step "staticcheck"; go tool $TOOLS staticcheck ./...
step "build"; go build ./...
step "unit tests"; go test -count=1 ./...
step "protobuf"; scripts/test/proto-check.sh
if command -v python >/dev/null 2>&1; then
  step "bench oracle tests"; python scripts/bench/oracle_test.py
  step "documentation links"; python scripts/test/doc_links.py
  step "visual assets"; python scripts/render/assets.py check
fi
if [ "${1:-}" != "--quick" ]; then
  step "govulncheck"; go tool $TOOLS govulncheck ./...
  step "gitleaks (working tree)"; go tool $TOOLS gitleaks dir . --no-banner --redact --config .gitleaks.toml
  step "gitleaks (history)"; go tool $TOOLS gitleaks git . --no-banner --redact --config .gitleaks.toml
fi
step "all required local checks passed"
