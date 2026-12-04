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
MSYS_NO_PATHCONV=1 docker run --rm \
  --name "streamforge-race-$$" \
  --memory 3g --cpus 4 \
  -v "$SRC:/src" -w /src \
  -v streamforge-gomod:/go/pkg/mod \
  -v streamforge-gocache:/root/.cache/go-build \
  -e GOTOOLCHAIN=local -e GOFLAGS=-mod=readonly -e CGO_ENABLED=1 \
  "$IMAGE" go test -race -count=1 $PKGS
