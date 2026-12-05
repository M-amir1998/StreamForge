#!/usr/bin/env bash
# Validates the generated Prometheus files with promtool from the pinned
# Prometheus image: the scrape configuration, the rules (lint included),
# every dashboard and rule expression (parsed as recording rules), and the
# alert unit tests in deploy/observability/prometheus/rules/*.test.yml.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
IMAGE="prom/prometheus:v3.13.5"
cd "$ROOT"
source scripts/env.sh >/dev/null
mkdir -p tmp/promql
SF_PROMQL_CHECK_FILE="$ROOT/tmp/promql/expressions.rules.yml" go test -count=1 -run TestWritePromQLCheckFile ./internal/obsgen >/dev/null
win() { if command -v cygpath >/dev/null; then cygpath -w "$1"; else echo "$1"; fi; }
promtool() {
  MSYS_NO_PATHCONV=1 docker run --rm --entrypoint promtool --network none \
    -v "$(win "$ROOT/deploy/observability/prometheus"):/etc/prometheus:ro" \
    -v "$(win "$ROOT/tmp/promql"):/check:ro" "$IMAGE" "$@"
}
promtool check config /etc/prometheus/prometheus.yml
promtool check rules --lint=all /etc/prometheus/rules/streamforge.rules.yml
promtool check rules /check/expressions.rules.yml
promtool test rules /etc/prometheus/rules/streamforge.rules.test.yml
