#!/usr/bin/env bash
# Local system runs: Kafka and PostgreSQL in an isolated compose project
# (streamforge-bench: its own ports and volumes), the services as separate
# `streamforge serve` processes on this host, `streamforge load` as the
# client. Only this project's containers, volumes and processes (by the PIDs
# it started, one pid file per instance) are touched; files go to tmp/bench
# and results/.
#
#   scripts/bench/system.sh up               # fresh stack + services
#   scripts/bench/system.sh load [args...]   # one load run: samples, scrapes, drain, accounting
#   scripts/bench/system.sh start|kill|restart <instance>  # e.g. processor-2 (own admin port)
#   scripts/bench/system.sh profile svc secs # CPU profile (secs < 20) into tmp/bench/profiles
#   scripts/bench/system.sh down             # stop every instance, remove the stack and its volumes
#
# Environment: SF_BENCH_SETTLE (drain wait for accounting, default 120s),
# SF_BENCH_RESERVE_GIB (refuse below this free disk, default 30),
# SF_BENCH_SAMPLE (service sampling period, default 1), SF_BENCH_STATS
# (docker stats period, default 5), and any SF_* service setting (e.g.
# SF_TENANT_RATE), exported to the services and to the load client;
# SF_BENCH_ENV_<instance>="K=V ..." (instance with '-' as '_', e.g.
# SF_BENCH_ENV_processor_2) sets variables for one instance only.
#
# Sourcing this file (scripts/bench/scenario.sh does) defines the functions
# without running a command.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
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
declare -A ADMIN=([ingest]=29181 [processor]=29182 [aggregator]=29183 [sink]=29184 [query]=29185
  [processor-2]=29186 [aggregator-2]=29187 [sink-2]=29188)
INGEST_HTTP=127.0.0.1:28080
INGEST_GRPC=127.0.0.1:28090
QUERY_HTTP=127.0.0.1:28081
TENANT=tenant-a
TENANT_B=tenant-b

compose() { docker compose -f compose.yaml --profile core --profile state "$@"; }

service_env() {
  export SF_KAFKA_BROKERS="127.0.0.1:${SF_KAFKA_HOST_PORT}"
  export SF_POSTGRES_DSN="postgres://streamforge@127.0.0.1:${SF_POSTGRES_HOST_PORT}/streamforge?sslmode=disable"
  export SF_ANALYTICS_POSTGRES_DSN="$SF_POSTGRES_DSN"
  export SF_ANALYTICS_POSTGRES_PASSWORD_FILE="$SF_POSTGRES_PASSWORD_FILE"
  export SF_TOKENS_FILE="$ROOT/$B/tokens.json"
  export SF_INGEST_HTTP_ADDR=$INGEST_HTTP SF_INGEST_GRPC_ADDR=$INGEST_GRPC SF_QUERY_HTTP_ADDR=$QUERY_HTTP
  export SF_ENABLE_PPROF=true
  export SF_PROBE_INTERVAL="${SF_PROBE_INTERVAL:-1s}"
}

check_disk() {
  local reserve="${SF_BENCH_RESERVE_GIB:-30}"
  python -c 'import shutil,sys; sys.exit(0 if shutil.disk_usage(".").free >= float(sys.argv[1]) * 2**30 else 1)' "$reserve" ||
    { echo "free disk below ${reserve} GiB: not starting" >&2; exit 1; }
}

now_ms() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }

# mark text: a fault or recovery marker, with a millisecond UTC time.
mark() { printf '%s %s\n' "$(now_ms)" "$*" >>"$B/markers.txt"; echo "[$(now_ms)] $*" >&2; }

answers() { curl -s -m 1 -o /dev/null "http://127.0.0.1:$1/healthz"; }

wait_healthy() {
  local svc=$1 deadline=$((SECONDS + 180))
  while ((SECONDS < deadline)); do
    local state
    state=$(docker inspect -f '{{.State.Health.Status}}' "$(compose ps -q "$svc")" 2>/dev/null || echo starting)
    [[ $state == healthy ]] && return 0
    sleep 1
  done
  echo "$svc not healthy" >&2
  return 1
}

alive() { tasklist //FI "PID eq $1" //NH 2>/dev/null | grep -q " $1 "; }

instances() { # running instances, by pid file
  local f
  for f in "$B"/*.pid; do [[ -e $f ]] && basename "$f" .pid; done
}

wait_ready() {
  local inst=$1 pid=$2 deadline=$((SECONDS + ${3:-120}))
  while ((SECONDS < deadline)); do
    alive "$pid" || break
    curl -fsS -m 2 "http://127.0.0.1:${ADMIN[$inst]}/readyz" >/dev/null 2>&1 && return 0
    sleep 0.2
  done
  echo "$inst (pid $pid) not ready; last log lines:" >&2
  tail -20 "$B/logs/$inst.log" >&2
  return 1
}

# start_svc instance: start one instance (log appended, so a restart keeps the
# previous lines) and wait until it is ready. Its extra variables come from
# SF_BENCH_ENV_<instance>.
start_svc() {
  local inst=$1 svc=${1%-[0-9]} var kv winpid
  var="SF_BENCH_ENV_${inst//-/_}"
  [[ -n ${ADMIN[$inst]:-} ]] || { echo "unknown instance $inst" >&2; return 2; }
  if answers "${ADMIN[$inst]}"; then echo "port ${ADMIN[$inst]} already answers" >&2; return 1; fi
  service_env
  for kv in ${!var:-}; do export "${kv?}"; done
  SF_ADMIN_ADDR="127.0.0.1:${ADMIN[$inst]}" "$BIN" serve "$svc" -config "configs/local/$svc.json" >>"$B/logs/$inst.log" 2>&1 &
  winpid=$(cat "/proc/$!/winpid" 2>/dev/null || echo "$!")
  for kv in ${!var:-}; do unset "${kv%%=*}"; done
  echo "$winpid" >"$B/$inst.pid"
  mark "$inst started (pid $winpid)"
  wait_ready "$inst" "$winpid" || return 1
  mark "$inst ready"
}

# kill_svc instance: hard kill (no graceful shutdown, no offset commit).
kill_svc() {
  local inst=$1 pid
  [[ -f $B/$inst.pid ]] || { echo "$inst has no pid file" >&2; return 1; }
  pid=$(cat "$B/$inst.pid")
  if alive "$pid"; then
    taskkill //F //PID "$pid" >/dev/null 2>&1 || true
    mark "$inst killed (pid $pid)"
  else
    mark "$inst already exited (pid $pid)"
  fi
  while alive "$pid"; do sleep 0.1; done
  rm -f "$B/$inst.pid"
}

token() { # tenant scopes -> token on stdout; its hash entry appended to entries.txt
  local out
  out=$("$BIN" auth gen-token -tenant "$1" -subject bench -scopes "$2" 2>"$B/entry.txt")
  sed -n '/^{/p' "$B/entry.txt" >>"$B/entries.txt"
  echo "$out"
}

up() {
  for inst in "${!ADMIN[@]}"; do
    if answers "${ADMIN[$inst]}"; then echo "port ${ADMIN[$inst]} already answers: run 'down' first" >&2; exit 1; fi
  done
  mkdir -p "$B/logs" "$B/profiles" results
  rm -f "$B"/logs/*.log "$B/markers.txt"
  go build -trimpath -o bin/ ./cmd/streamforge
  [[ -f bin/streamforge.exe ]] && BIN=bin/streamforge.exe
  check_disk
  bash scripts/dev/pg-password.sh
  compose up -d
  wait_healthy kafka
  wait_healthy postgres
  : >"$B/entries.txt"
  local ingest_a ingest_b admin_a admin_b
  ingest_a=$(token "$TENANT" ingest)
  ingest_b=$(token "$TENANT_B" ingest)
  admin_a=$(token "$TENANT" admin,query)
  admin_b=$(token "$TENANT_B" admin,query)
  (umask 077
   printf '{"%s":"%s","%s":"%s"}\n' "$TENANT" "$ingest_a" "$TENANT_B" "$ingest_b" >"$B/load-tokens.json"
   printf '%s\n' "$admin_a" >"$B/admin-token"
   printf '%s\n' "$admin_b" >"$B/admin-token-b"
   { echo "["; paste -sd, "$B/entries.txt"; echo "]"; } >"$B/tokens.json")
  rm -f "$B/entry.txt" "$B/entries.txt"
  # In order: the first services provision topics and run migrations.
  for svc in "${SERVICES[@]}"; do start_svc "$svc"; done
}

metric() { # file name -> "label-set value" lines of one family
  grep -E "^$2(\{| )" "$1" 2>/dev/null || true
}

# sampler out-file: every SF_BENCH_SAMPLE seconds, per running instance:
# up (1/0), readiness, resident memory, consumer lag and queue depth. Each
# line is stamped when its reading returned.
sample_one() { # instance out-file: one reading (readiness includes the service's dependency checks)
  local inst=$1 out=$2 body ts code
  body=$(curl -fsS -m 1 "http://127.0.0.1:${ADMIN[$inst]}/metrics" 2>/dev/null) || body=""
  code=$(curl -s -m 1 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${ADMIN[$inst]}/readyz" 2>/dev/null) || code=000
  ts=$(now_ms)
  if [[ -z $body ]]; then
    printf '%s %s up 0\n%s %s ready_http %s\n' "$ts" "$inst" "$ts" "$inst" "$code" >>"$out"
    return
  fi
  { printf 'up 1\nready_http %s\n' "$code"
    printf '%s\n' "$body" | grep -E '^(streamforge_consumer_(lag_records|lag_known|queued_records|oldest_queued_seconds|partitions)|process_resident_memory_bytes|streamforge_ingest_inflight|streamforge_probe_age_seconds)' || true
  } | sed "s/^/$ts $inst /" >>"$out"
}

sampler() {
  local out=$1 every=${SF_BENCH_SAMPLE:-0.2}
  while :; do
    local inst
    for inst in $(instances); do sample_one "$inst" "$out" & done
    wait
    sleep "$every"
  done
}

# stats_sampler out-file: docker stats of the stack's containers, stamped after
# the reading returns (one reading spans about the second before it).
stats_sampler() {
  local out=$1 every=${SF_BENCH_STATS:-5}
  while :; do
    local lines
    lines=$(docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' $(compose ps -q) 2>/dev/null) || lines=""
    [[ -n $lines ]] && printf '%s\n' "$lines" | sed "s/^/$(now_ms) container /" >>"$out"
    sleep "$every"
  done
}

scrape() { # dir
  mkdir -p "$1"
  local inst
  for inst in $(instances); do
    curl -fsS -m 5 "http://127.0.0.1:${ADMIN[$inst]}/metrics" >"$1/$inst.prom" 2>/dev/null || echo "scrape $inst failed" >&2
    case $inst in processor* | aggregator* | sink*)
      curl -fsS -m 5 "http://127.0.0.1:${ADMIN[$inst]}/status" >"$1/$inst-status.json" 2>/dev/null || true ;;
    esac
  done
}

record_setup() { # run-dir: effective service configs, overrides, start-up lines, markers and container limits
  mkdir -p "$1/setup"
  cp configs/local/*.json "$1/setup/"
  env | grep -E '^SF_' | grep -vE 'PASSWORD|TOKEN|DSN|_FILE=' | sort >"$1/setup/env-overrides.txt"
  # The settings each instance started with, as it logged them ("<svc> ready").
  grep -h '"msg":"[a-z]* ready"' "$B"/logs/*.log >"$1/setup/service-ready.jsonl" 2>/dev/null || true
  [[ -f $B/markers.txt ]] && cp "$B/markers.txt" "$1/markers.txt"
  for c in $(compose ps -q); do
    docker inspect -f '{{.Name}} image={{.Config.Image}} nano_cpus={{.HostConfig.NanoCpus}} memory={{.HostConfig.Memory}}' "$c"
  done >"$1/setup/containers.txt"
}

latest_run() { # newest results/<run-id> (run IDs sort by time)
  ls -d results/[0-9]*T[0-9]*Z-* 2>/dev/null | sort | tail -1 || true
}

SAMPLER_PIDS=()
start_samplers() { # samples-file
  sampler "$1" &
  SAMPLER_PIDS+=($!)
  stats_sampler "$1" &
  SAMPLER_PIDS+=($!)
}
stop_samplers() {
  local p
  for p in "${SAMPLER_PIDS[@]}"; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  SAMPLER_PIDS=()
}

# run_client args...: one `streamforge load` client; prints the run directory
# it wrote (taken from its own output, so concurrent clients do not mix up).
run_client() {
  local out="$B/load-$BASHPID.out" rc=0
  SF_LOAD_TOKENS_FILE="$B/load-tokens.json" "$BIN" load -url "http://$INGEST_HTTP" -gateway-config configs/local/ingest.json \
    -reserve-gib "${SF_BENCH_RESERVE_GIB:-30}" "$@" >"$out" || rc=$?
  cat "$out" >&2
  sed -n 's/^  results in //p' "$out" | tr '\\' '/'
  rm -f "$out"
  return $rc
}

# accounting run-dir [admin-token-file]: what happened to every accepted ID once
# the pipeline drained.
accounting() {
  local run=$1 tok=${2:-$B/admin-token} t0=$SECONDS arc=0
  SF_ADMIN_TOKEN_FILE="$tok" "$BIN" accounting -config configs/local/processor.json \
    -state-config configs/local/aggregator.json -outcomes "$run/outcomes.jsonl" \
    -settle "${SF_BENCH_SETTLE:-120s}" -timeout "${SF_BENCH_ACCOUNTING_TIMEOUT:-6m}" >"$run/reconciliation.json" 2>"$run/accounting.log" || arc=$?
  echo "accounting_seconds=$((SECONDS - t0)) accounting_exit=$arc" >>"$run/drain.txt"
  cat "$run/accounting.log" >&2
  [[ $arc == 0 ]] || echo "ACCOUNTING FAILED (exit $arc): see $run/reconciliation.json" >&2
  return $arc
}

load() {
  check_disk
  service_env
  local pre="$B/scrape-before" samples="$B/samples.txt" run rc=0
  rm -rf "$pre" && scrape "$pre"
  : >"$samples"
  start_samplers "$samples"
  run=$(run_client "$@") || rc=$?
  if [[ -z $run || ! -d $run ]]; then stop_samplers; echo "no run directory (load exit $rc)" >&2; return 1; fi
  scrape "$run/scrape-end"            # at load end, before the pipeline drains
  mv "$pre" "$run/scrape-before"
  echo "load_exit=$rc" >"$run/drain.txt"
  local arc=0
  accounting "$run" || arc=$?
  stop_samplers
  mv "$samples" "$run/samples.txt"
  scrape "$run/scrape-after"
  record_setup "$run"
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
  stop_samplers
  local inst pid left=0
  for inst in $(instances); do
    pid=$(cat "$B/$inst.pid")
    if alive "$pid"; then taskkill //F //PID "$pid" >/dev/null 2>&1 || kill "$pid" 2>/dev/null || true; fi
    rm -f "$B/$inst.pid"
  done
  for inst in "${!ADMIN[@]}"; do
    if answers "${ADMIN[$inst]}"; then echo "port ${ADMIN[$inst]} still answers" >&2; left=1; fi
  done
  compose down -v --remove-orphans
  rm -f "$B/admin-token" "$B/admin-token-b" "$B/load-tokens.json" "$B/tokens.json"
  return $left
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  case "${1:-}" in
    up) up ;;
    load) shift; load "$@" ;;
    start) start_svc "$2" ;;
    kill) kill_svc "$2" ;;
    restart) kill_svc "$2"; start_svc "$2" ;;
    profile) shift; profile "$@" ;;
    down) down ;;
    *) sed -n '2,23p' "$0"; exit 2 ;;
  esac
fi
