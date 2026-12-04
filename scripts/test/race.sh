#!/usr/bin/env bash
# Runs `go test -race` inside a glibc-based Linux Go container.
# The race detector needs cgo; Windows hosts without a C toolchain cannot run it
# natively, so this is the supported race environment for StreamForge.
# Uses project-named Docker volumes for module/build caches. Never prunes anything.
set -euo pipefail
cd "$(dirname "$0")/../.."
IMAGE="${SF_GO_IMAGE:-golang:1.27.4-bookworm}"
PKGS="${*:-./...}"
SRC="$(pwd -W 2>/dev/null || pwd)"
# Optional: SF_RACE_COUNT (default 1), SF_RACE_TAGS (e.g. integration),
# SF_RACE_NETWORK + SF_RACE_KAFKA (join a compose network to reach a broker
# and PostgreSQL; the password file is read from the mounted source tree).
EXTRA=()
if [[ -n "${SF_RACE_NETWORK:-}" ]]; then
  EXTRA+=(--network "$SF_RACE_NETWORK" -e "SF_KAFKA_BROKERS=${SF_RACE_KAFKA:-kafka:19093}"
    -e "SF_POSTGRES_DSN=${SF_RACE_POSTGRES:-postgres://streamforge@postgres:5432/streamforge?sslmode=disable}"
    -e "SF_POSTGRES_PASSWORD_FILE=/src/tmp/pg-password")
fi
MSYS_NO_PATHCONV=1 docker run --rm   --name "streamforge-race-$$"   --memory 3g --cpus 4   -v "$SRC:/src" -w /src   -v streamforge-gomod:/go/pkg/mod   -v streamforge-gocache:/root/.cache/go-build   -e GOTOOLCHAIN=local -e GOFLAGS=-mod=readonly -e CGO_ENABLED=1   "${EXTRA[@]}"   "$IMAGE" go test -race -count="${SF_RACE_COUNT:-1}" -tags "${SF_RACE_TAGS:-}" -timeout 15m $PKGS
