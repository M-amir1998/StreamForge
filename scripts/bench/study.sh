#!/usr/bin/env bash
# Runs the study matrix of docs/benchmarks/plan.md: one fresh stack per point
# (scripts/bench/system.sh up / load / down), every point reported.
#
#   scripts/bench/study.sh A|B1|B2|B3|B4 [-n]     # -n: print the points only
set -uo pipefail
cd "$(dirname "$0")/../.."
study=${1:?study A, A-opt, B1, B2, B3 or B4}
dry=${2:-}
export SF_TENANT_RATE=100000 SF_TENANT_BURST=200000 SF_GLOBAL_RATE=100000 SF_GLOBAL_BURST=200000
export SF_BENCH_SETTLE=180s
COMMON=(-duration 30s -warmup 5s -in-flight 128 -max-events 120000 -sources 8 -entities 16 -seed 1)

points=()
case $study in
  A) for r in 250 500 1000 2000 3000 4000; do points+=("rate=$r|-rate $r -batch 10|"); done ;;
  A-opt) for r in 2000 3000 4000; do points+=("rate=$r|-rate $r -batch 10|"); done ;;
  B1) for b in 1 10 50 200; do points+=("batch=$b|-rate 1000 -batch $b|"); done ;;
  B2) for m in 16 64 256 500; do points+=("agg_max_batch=$m|-rate 2000 -batch 10|SF_BENCH_ENV_aggregator=SF_CONSUMER_MAX_BATCH=$m"); done ;;
  B3) for l in 1 2 4 8; do points+=("proc_lanes=$l|-rate 2000 -batch 10|SF_BENCH_ENV_processor=SF_CONSUMER_LANES=$l"); done ;;
  B4) for p in 1 2 4 8; do points+=("partitions=$p|-rate 2000 -batch 10|SF_TOPIC_PARTITIONS=$p"); done ;;
  *) echo "unknown study $study" >&2; exit 2 ;;
esac

runs=()
for pt in "${points[@]}"; do
  IFS='|' read -r label args env <<<"$pt"
  echo "=== study $study point $label ${env:+($env)}"
  [[ $dry == -n ]] && continue
  run=$(
    [[ -n $env ]] && export "${env?}"
    bash scripts/bench/system.sh down >/dev/null 2>&1
    bash scripts/bench/system.sh up >"tmp/bench/up-$study.log" 2>&1 || { echo "UP FAILED" >&2; tail -20 "tmp/bench/up-$study.log" >&2; exit 1; }
    # shellcheck disable=SC2086
    bash scripts/bench/system.sh load $args "${COMMON[@]}" -label "study=$study" -label "point=$label" | tail -1
  ) || echo "point $label: load or accounting failed (reported, not retried)" >&2
  bash scripts/bench/system.sh down >/dev/null 2>&1 || echo "down reported leftovers" >&2
  [[ -n $run && -d $run ]] && runs+=("$run")
done
[[ $dry == -n ]] && exit 0
mkdir -p results/studies
out="results/studies/$study-$(date -u +%Y%m%dT%H%M%SZ).md"
bin/streamforge report "${runs[@]}" >"$out"
echo "$out"
cat "$out"
