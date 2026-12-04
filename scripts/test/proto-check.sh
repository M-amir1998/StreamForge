#!/usr/bin/env bash
# Verifies protobuf definitions lint cleanly and generated Go code is up to date.
set -euo pipefail
cd "$(dirname "$0")/../.."
if ! command -v go >/dev/null 2>&1; then source scripts/env.sh; fi
go tool -modfile=tools/go.mod buf lint
go tool -modfile=tools/go.mod buf generate
if ! git diff --exit-code -- api/proto; then
  echo "generated protobuf code is stale: run 'go tool -modfile=tools/go.mod buf generate' and commit" >&2
  exit 1
fi
echo "protobuf: lint ok, generated code up to date"
