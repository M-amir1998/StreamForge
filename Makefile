# StreamForge developer commands. Requires bash (Git Bash on Windows).
# PowerShell users: scripts/check.ps1 covers the required checks.
SHELL := bash
GO_ENV := source scripts/env.sh &&
BIN := bin
VERSION ?= dev
LDFLAGS := -s -w -X github.com/M-amir1998/StreamForge/internal/buildinfo.Version=$(VERSION)

.PHONY: help fmt vet lint test race check build doctor storage-status clean-dry-run \
	demo-check docker-build compose-smoke compose-down helm-check assets-check

help:
	@grep -E '^[a-z][a-z-]+:' Makefile | cut -d: -f1 | sort | tr '\n' ' '; echo

fmt:
	@$(GO_ENV) gofmt -w $$(git ls-files '*.go')

vet:
	@$(GO_ENV) go vet ./...

lint:
	@$(GO_ENV) go tool -modfile=tools/go.mod staticcheck ./...

test:
	@$(GO_ENV) go test -count=1 ./...

race:
	@scripts/test/race.sh

check:
	@scripts/check.sh

build:
	@$(GO_ENV) mkdir -p $(BIN) && go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN)/ ./cmd/...

doctor:
	@$(GO_ENV) go run ./cmd/streamforge doctor

storage-status:
	@$(GO_ENV) go run ./cmd/streamforge storage status

clean-dry-run:
	@$(GO_ENV) go run ./cmd/streamforge storage clean --dry-run

demo-check: build
	@scripts/test/demo-check.sh $(BIN)/streamforge

docker-build:
	docker build -t streamforge:dev --build-arg VERSION=$(VERSION) --build-arg REVISION=$$(git rev-parse HEAD)$$(git diff --quiet HEAD || echo -dirty) .

compose-smoke:
	@scripts/dev/compose-smoke.sh

compose-down:
	@scripts/dev/compose-smoke.sh down

helm-check:
	@scripts/dev/helm-check.sh

assets-check:
	@python scripts/render/assets.py check
