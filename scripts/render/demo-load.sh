#!/usr/bin/env bash
# The load behind the Grafana screenshots: against a compose stack kept up by
# `SF_SMOKE_KEEP=1 scripts/dev/compose-smoke.sh`, 240 s at 600 events/s with
# bursts to 1,500/s every 60 s (seed 3), and the sink container stopped for
# 30 s from second 90. Writes the times of each step to
# tmp/compose/demo-markers.txt; the load run lands in results/<run-id>.
#
#   scripts/render/demo-load.sh
#   scripts/render/grafana-screenshots.sh <demo start - 20 s> <demo end>
#
# Accounting afterwards: the `streamforge accounting` call of compose-smoke.sh
# with -outcomes results/<run-id>/outcomes.jsonl.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
export SF_COMPOSE_PROJECT=${SF_COMPOSE_PROJECT:-streamforge-smoke}
BIN=bin/streamforge
[[ -x $BIN ]] || BIN=bin/streamforge.exe
[[ -s tmp/compose/load-tokens.json ]] || { echo "run SF_SMOKE_KEEP=1 scripts/dev/compose-smoke.sh first" >&2; exit 1; }
compose() { docker compose -f compose.yaml --profile core --profile state --profile app --profile observability "$@"; }
M=tmp/compose/demo-markers.txt
mark() { echo "$1 $(date -u +%FT%TZ)" >>"$M"; }
: >"$M"
mark "demo start"
SF_LOAD_TOKENS_FILE=tmp/compose/load-tokens.json "$BIN" load -url "http://127.0.0.1:${SF_COMPOSE_INGEST_PORT:-18080}" -tokens-file tmp/compose/load-tokens.json \
  -gateway-config configs/local/ingest.json -rate 600 -shape burst -peak-rate 1500 -burst-every 60s -burst-for 10s \
  -duration 240s -warmup 5s -batch 10 -in-flight 64 -sources 8 -entities 16 -seed 3 -tenants tenant-a \
  -reserve-gib "${SF_SMOKE_RESERVE_GIB:-${SF_BENCH_RESERVE_GIB:-30}}" -label profile=compose -label demo=grafana \
  >tmp/compose/demo-load.out 2>&1 &
lp=$!
sleep 90
mark "sink stop"
compose stop sink >/dev/null 2>&1
sleep 30
mark "sink start"
compose start sink >/dev/null 2>&1
rc=0
wait $lp || rc=$?
mark "load end"
sleep 45
mark "demo end"
cat "$M"
tail -5 tmp/compose/demo-load.out
exit $rc
