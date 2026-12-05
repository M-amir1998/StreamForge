# syntax=docker/dockerfile:1
# StreamForge services and CLI in one static binary.
#
#   docker build -t streamforge:dev --build-arg REVISION=$(git rev-parse HEAD) .
#
# Builder: the Go toolchain image pinned by digest (the same Go version as
# scripts/env.sh). Runtime: scratch, so the image holds only the binary, CA
# certificates and the bundled default configs. It runs as a numeric non-root
# user, needs no writable filesystem (compose and Helm mount it read-only) and
# has no shell; container health checks use `streamforge health`.
FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-mod=readonly GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
ARG VERSION=dev
ARG REVISION=unknown
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -buildvcs=false \
      -ldflags "-s -w -X github.com/M-amir1998/StreamForge/internal/buildinfo.Version=${VERSION} -X github.com/M-amir1998/StreamForge/internal/buildinfo.Revision=${REVISION}" \
      -o /out/streamforge ./cmd/streamforge

FROM scratch
ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.title="streamforge" \
      org.opencontainers.image.source="https://github.com/M-amir1998/StreamForge" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.licenses="MIT"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/streamforge /streamforge
COPY configs/local /etc/streamforge
USER 65532:65532
ENTRYPOINT ["/streamforge"]
CMD ["help"]
