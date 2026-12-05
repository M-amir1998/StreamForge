#!/usr/bin/env bash
# Local system runs: Kafka and PostgreSQL in an isolated compose project
# (streamforge-bench: its own ports and volumes), the five services as
# separate `streamforge serve` processes on this host, `streamforge load` as
# the client. Only this project's containers, volumes and processes (by the
# PIDs it started) are touched; files go to tmp/bench and results/.
#
#   scripts/bench/system.sh up               # fresh stack + services
#   scripts/bench/system.sh load [args...]   # one load run: samples, scrapes, drain, accounting
#   scripts/bench/system.sh profile svc secs # CPU profile (secs < 20) into tmp/bench/profiles
#   scripts/bench/system.sh down             # stop services, remove the stack and its volumes
#
# Environment: SF_BENCH_SETTLE (drain wait for accounting, default 120s),
# SF_BENCH_RESERVE_GIB (refuse below this free disk, default 30),
# SF_BENCH_SAMPLE (sampling period, default 5), and any SF_* service setting
# (e.g. SF_TENANT_RATE), exported to the services and to the load client;
# SF_BENCH_ENV_<service>="K=V ..." sets variables for one service only.
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/env.sh >/dev/null

export SF_COMPOSE_PROJECT=streamforge-bench
export SF_KAFKA_HOST_PORT="${SF_BENCH_KAFKA_PORT:-29092}"
export SF_POSTGRES_HOST_PORT="${SF_BENCH_POSTGRES_PORT:-25432}"
ROOT="$(pwd -W 2>/dev/null || pwd)"
export SF_POSTGRES_PASSWORD_FILE="$ROOT/tmp/pg-password"
B=tmp/bench
BIN=bin/streamforge
[[ -f bin/streamforge.exe ]] && BIN=bin/streamforge.exe
SERVICES=(ingest processor aggregator sink query)
declare -A ADMIN=([ingest]=29181 [processor]=29182 [aggregator]=29183 [sink]=29184 [query]=29185)
INGEST_HTTP=127.0.0.1:28080
INGEST_GRPC=127.0.0.1:28090
QUERY_HTTP=127.0.0.1:28081
TENANT=tenant-a

compose() { docker compose -f compose.yaml --profile core --profile state "$@"; }

service_env() {
  export SF_KAFKA_BROKERS="127.0.0.1:${SF_KAFKA_HOST_PORT}"
  export SF_POSTGRES_DSN="postgres://streamforge@127.0.0.1:${SF_POSTGRES_HOST_PORT}/streamforge?sslmode=disable"
  export SF_ANALYTICS_POSTGRES_DSN="$SF_POSTGRES_DSN"
  export SF_ANALYTICS_POSTGRES_PASSWORD_FILE="$SF_POSTGRES_PASSWORD_FILE"
  export SF_TOKENS_FILE="$ROOT/$B/tokens.json"
  export SF_INGEST_HTTP_ADDR=$INGEST_HTTP SF_INGEST_GRPC_ADDR=$INGEST_GRPC SF_QUERY_HTTP_ADDR=$QUERY_HTTP
  export SF_ENABLE_PPROF=true
  export SF_PROBE_INTERVAL="${SF_PROBE_INTERVAL:-5s}"
}

check_disk() {
  local reserve="${SF_BENCH_RESERVE_GIB:-30}"
  python -c 'import shutil,sys; sys.exit(0 if shutil.disk_usage(".").free >= float(sys.argv[1]) * 2**30 else 1)' "$reserve" ||
    { echo "free disk below ${reserve} GiB: not starting" >&2; exit 1; }
}

answers() { curl -s -m 1 -o /dev/null "http://127.0.0.1:$1/healthz"; }

wait_healthy() {
  local svc=$1 deadline=$((SECONDS + 180))
  while ((SECONDS < deadline)); do
    local state
    state=$(docker inspect -f '{{.State.Health.Status}}' "$(compose ps -q "$svc")" 2>/dev/null || echo starting)
    [[ $state == healthy ]] && return 0
    sleep 3
  done
  echo "$svc not healthy" >&2
  return 1
}

alive() { tasklist //FI "PID eq $1" //NH 2>/dev/null | grep -q " $1 "; }

wait_ready() {
  local svc=$1 pid=$2 deadline=$((SECONDS + 120))
  while ((SECONDS < deadline)); do
    alive "$pid" || break
    curl -fsS -m 2 "http://127.0.0.1:${ADMIN[$svc]}/readyz" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "$svc (pid $pid) not ready; last log lines:" >&2
  tail -20 "$B/logs/$svc.log" >&2
  return 1
}

token() { # tenant scopes -> token on stdout; its hash entry appended to entries.txt
  local out
  out=$("$BIN" auth gen-token -tenant "$1" -subject bench -scopes "$2" 2>"$B/entry.txt")
  sed -n '/^{/p' "$B/entry.txt" >>"$B/entries.txt"
  echo "$out"
}

up() {
  for svc in "${SERVICES[@]}"; do
    if answers "${ADMIN[$svc]}"; then echo "port ${ADMIN[$svc]} already answers: run 'down' first" >&2; exit 1; fi
  done
  mkdir -p "$B/logs" "$B/profiles" results
  go build -trimpath -o bin/ ./cmd/streamforge
  [[ -f bin/streamforge.exe ]] && BIN=bin/streamforge.exe
  check_disk
  bash scripts/dev/pg-password.sh
  compose up -d
  wait_healthy kafka
  wait_healthy postgres
  : >"$B/entries.txt"
  local ingest admin
  ingest=$(token "$TENANT" ingest)
  admin=$(token "$TENANT" admin,query)
  (umask 077
   printf '{"%s":"%s"}\n' "$TENANT" "$ingest" >"$B/load-tokens.json"
   printf '%s\n' "$admin" >"$B/admin-token"
   { echo "["; paste -sd, "$B/entries.txt"; echo "]"; } >"$B/tokens.json")
  rm -f "$B/entry.txt" "$B/entries.txt"
  service_env
  for svc in "${SERVICES[@]}"; do
    # SF_BENCH_ENV_<service>="K=V ..." applies to that service only.
    local extra="SF_BENCH_ENV_$svc" kv
    for kv in ${!extra:-}; do export "${kv?}"; done
    SF_ADMIN_ADDR="127.0.0.1:${ADMIN[$svc]}" "$BIN" serve "$svc" -config "configs/local/$svc.json" >"$B/logs/$svc.log" 2>&1 &
    local winpid
    winpid=$(cat "/proc/$!/winpid" 2>/dev/null || echo "$!")
    for kv in ${!extra:-}; do unset "${kv%%=*}"; done
    echo "$winpid" >"$B/$svc.pid"
    # In order: the first services provision topics and run migrations.
    wait_ready "$svc" "$winpid"
    echo "$svc ready (pid $winpid)"
  done
}

metric() { # file name -> "label-set value" lines of one family
  grep -E "^$2(\{| )" "$1" 2>/dev/null || true
}

sampler() { # out-file: every SF_BENCH_SAMPLE seconds, lag, queue depth and container use
  local out=$1 every=${SF_BENCH_SAMPLE:-5}
  while :; do
    local ts tmp
    ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    for svc in processor aggregator sink; do
      tmp=$(curl -fsS -m 2 "http://127.0.0.1:${ADMIN[$svc]}/metrics" 2>/dev/null) || continue
      printf '%s\n' "$tmp" | grep -E '^streamforge_consumer_(lag_records|lag_known|queued_records|oldest_queued_seconds)' |
        sed "s/^/$ts $svc /" >>"$out"
    done
    docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' $(compose ps -q) 2>/dev/null |
      sed "s/^/$ts container /" >>"$out" || true
    sleep "$every"
  done
}

scrape() { # dir
  mkdir -p "$1"
  for svc in "${SERVICES[@]}"; do
    curl -fsS -m 5 "http://127.0.0.1:${ADMIN[$svc]}/metrics" >"$1/$svc.prom" || echo "scrape $svc failed" >&2
  done
  for svc in processor aggregator sink; do
    curl -fsS -m 5 "http://127.0.0.1:${ADMIN[$svc]}/status" >"$1/$svc-status.json" || true
  done
}

record_setup() { # run-dir: effective service configs, overrides and container limits
  mkdir -p "$1/setup"
  cp configs/local/*.json "$1/setup/"
  env | grep -E '^SF_' | grep -vE 'PASSWORD|TOKEN|DSN|_FILE=' | sort >"$1/setup/env-overrides.txt"
  # The settings each service started with, as it logged them ("<svc> ready").
  grep -h '"msg":"[a-z]* ready"' "$B"/logs/*.log >"$1/setup/service-ready.jsonl" 2>/dev/null || true
  for c in $(compose ps -q); do
    docker inspect -f '{{.Name}} image={{.Config.Image}} nano_cpus={{.HostConfig.NanoCpus}} memory={{.HostConfig.Memory}}' "$c"
  done >"$1/setup/containers.txt"
}

latest_run() { # newest results/<run-id> (run IDs sort by time)
  ls -d results/[0-9]*T[0-9]*Z-* 2>/dev/null | sort | tail -1 || true
}

load() {
  check_disk
  service_env
  local start pre="$B/scrape-before" samples="$B/samples.txt"
  rm -rf "$pre" && scrape "$pre"
  : >"$samples"
  sampler "$samples" &
  local spid=$!
  start=$(latest_run)
  local rc=0
  SF_LOAD_TOKENS_FILE="$B/load-tokens.json" "$BIN" load -url "http://$INGEST_HTTP" -gateway-config configs/local/ingest.json "$@" || rc=$?
  local run
  run=$(latest_run)
  if [[ -z $run || $run == "$start" ]]; then kill $spid; echo "no new run directory (load exit $rc)" >&2; return 1; fi
  scrape "$run/scrape-end"            # at load end, before the pipeline drains
  mv "$pre" "$run/scrape-before"
  local t0=$SECONDS arc=0
  # Goodput: what happened to every accepted ID once the pipeline drained.
  SF_ADMIN_TOKEN_FILE="$B/admin-token" "$BIN" accounting -config configs/local/processor.json \
    -state-config configs/local/aggregator.json -outcomes "$run/outcomes.jsonl" \
    -settle "${SF_BENCH_SETTLE:-120s}" >"$run/reconciliation.json" 2>"$run/accounting.log" || arc=$?
  echo "accounting_seconds=$((SECONDS - t0)) accounting_exit=$arc load_exit=$rc" >"$run/drain.txt"
  kill $spid 2>/dev/null || true
  wait $spid 2>/dev/null || true
  mv "$samples" "$run/samples.txt"
  scrape "$run/scrape-after"
  record_setup "$run"
  cat "$run/accounting.log" >&2
  [[ $arc == 0 ]] || echo "ACCOUNTING FAILED (exit $arc): see $run/reconciliation.json" >&2
  echo "$run"
  return $((rc || arc))
}

profile() { # svc seconds
  local svc=$1 secs=${2:-10}
  ((secs < 20)) || { echo "profile seconds must be < 20 (admin write timeout)" >&2; return 2; }
  curl -fsS -o "$B/profiles/$svc-cpu-$(date -u +%Y%m%dT%H%M%SZ).pprof" \
    "http://127.0.0.1:${ADMIN[$svc]}/debug/pprof/profile?seconds=$secs"
}

down() {
  for svc in "${SERVICES[@]}"; do
    if [[ -f $B/$svc.pid ]]; then
      local pid
      pid=$(cat "$B/$svc.pid")
      if alive "$pid"; then taskkill //F //PID "$pid" >/dev/null || kill "$pid" 2>/dev/null || true; fi
      rm -f "$B/$svc.pid"
    fi
  done
  local left=0
  for svc in "${SERVICES[@]}"; do
    if answers "${ADMIN[$svc]}"; then echo "port ${ADMIN[$svc]} still answers" >&2; left=1; fi
  done
  compose down -v --remove-orphans
  rm -f "$B/admin-token" "$B/load-tokens.json" "$B/tokens.json"
  return $left
}

case "${1:-}" in
  up) up ;;
  load) shift; load "$@" ;;
  profile) shift; profile "$@" ;;
  down) down ;;
  *) sed -n '2,17p' "$0"; exit 2 ;;
esac
