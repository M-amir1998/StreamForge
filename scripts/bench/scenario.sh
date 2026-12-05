#!/usr/bin/env bash
# Failure studies of docs/benchmarks/failure-plan.md, one fresh stack each
# (scripts/bench/system.sh). Faults touch only this project's containers and
# the processes the harness started.
#
#   scripts/bench/scenario.sh G|D1|D2|D3|E|C|F|J
#
# Each run leaves results/<run-id>/ with the usual load files plus
# samples.txt, markers.txt and the scenario's evidence; then
# scripts/bench/failcheck.py evaluates the plan's criteria into checks.json.
source "$(dirname "${BASH_SOURCE[0]}")/system.sh"
set +e # a failed step is recorded and the scenario continues to its report
name=${1:?scenario: G, D1, D2, D3, E, C, F or J}

export SF_TENANT_RATE=100000 SF_TENANT_BURST=200000 SF_GLOBAL_RATE=100000 SF_GLOBAL_BURST=200000
export SF_BENCH_SETTLE=180s
COMMON=(-rate 1000 -batch 10 -in-flight 128 -sources 8 -entities 16 -seed 1 -tenants "$TENANT" -max-events 150000)
# Event-time workload of the plan (D, E, G): disorder, resends and late events.
ET=(-events -disorder 8s -duplicate-rate 0.05 -late-rate 0.01 -late-by 2m -late-after 5000)
# SF_BENCH_ALLOWED_LATENESS overrides the plan's 10 s for runs reported as outside the plan.
event_time_config() { export SF_AGG_WINDOW_SIZE=10s SF_AGG_WINDOW_SLIDE=10s SF_AGG_OUT_OF_ORDER=5s SF_AGG_ALLOWED_LATENESS=${SF_BENCH_ALLOWED_LATENESS:-10s}; }

T0=0
at() { while ((SECONDS - T0 < $1)); do sleep 0.2; done; } # seconds since the load started

group_offsets() { # group: committed offsets as kafka-consumer-groups.sh reports them
  MSYS_NO_PATHCONV=1 docker exec -e KAFKA_HEAP_OPTS="-Xmx128m -Xms32m" "$(compose ps -q kafka)" \
    /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19093 --describe --group "$1" 2>&1
}

# watch_failpoint instance group: wait for the armed instance to exit, record
# the group's committed offsets while it is down, restart it without the
# failpoint.
watch_failpoint() {
  local inst=$1 group=$2 pid var deadline=$((SECONDS + 100))
  pid=$(cat "$B/$inst.pid")
  while alive "$pid" && ((SECONDS < deadline)); do sleep 0.1; done
  if alive "$pid"; then mark "$inst failpoint did not fire within 100 s"; return 1; fi
  mark "$inst exited (pid $pid)"
  rm -f "$B/$inst.pid"
  group_offsets "$group" >"$B/offsets-while-down.txt"
  mark "$inst committed offsets recorded"
  var="SF_BENCH_ENV_${inst//-/_}"
  unset "$var"
  start_svc "$inst"
}

status_of() { # instance file
  curl -fsS -m 5 "http://127.0.0.1:${ADMIN[$1]}/status" >"$2" 2>/dev/null || echo '{}' >"$2"
}

post_oracle() { # run: finalize, wait for the projection, compare with the oracle
  local run=$1 i ok=1
  "$BIN" state end-of-input -config configs/local/aggregator.json -yes >"$run/end-of-input.txt" 2>&1
  mark "end of input declared (exit $?)"
  for i in $(seq 1 60); do
    if "$BIN" analytics reconcile -config configs/local/sink.json -state-config configs/local/aggregator.json \
      -tenant "$TENANT" -strict -json >"$run/reconcile.json" 2>"$run/reconcile.log"; then ok=0; break; fi
    sleep 1
  done
  mark "analytics reconcile -strict exit $ok after ${i}s"
  echo "reconcile_strict_exit=$ok" >>"$run/drain.txt"
  for be in state projection; do
    SF_TOKEN_FILE="$B/admin-token" "$BIN" query -url "http://$QUERY_HTTP" -all -max-pages 1000 windows limit=1000 \
      backend=$be >"$run/windows-$be.jsonl" 2>"$run/query-$be.log" || echo "query $be failed" >&2
  done
  python scripts/bench/oracle.py --events "$run/events.jsonl" --tenant "$TENANT" --window-seconds 10 \
    --state "$run/windows-state.jsonl" --projection "$run/windows-projection.jsonl" \
    --accounting "$run/reconciliation.json" --require-final >"$run/oracle.json"
  mark "oracle exit $?"
}

post_reconcile() { # run: projection equals state once drained
  local run=$1 i ok=1
  for i in $(seq 1 60); do
    if "$BIN" analytics reconcile -config configs/local/sink.json -state-config configs/local/aggregator.json \
      -tenant "$TENANT" -strict -json >"$run/reconcile.json" 2>"$run/reconcile.log"; then ok=0; break; fi
    sleep 1
  done
  mark "analytics reconcile -strict exit $ok after ${i}s"
  echo "reconcile_strict_exit=$ok" >>"$run/drain.txt"
}

faults() { :; }
post() { :; }
LOAD=()
case $name in
  G)
    event_time_config
    LOAD=(-duration 60s -warmup 5s "${ET[@]}")
    post() { post_oracle "$1"; } ;;
  D1 | D2)
    event_time_config
    LOAD=(-duration 60s -warmup 5s "${ET[@]}")
    if [[ $name == D1 ]]; then
      export SF_BENCH_ENV_processor="SF_FAILPOINT=after_handle:2500"
      faults() { watch_failpoint processor sf-processor & WATCH=$!; }
    else
      export SF_BENCH_ENV_aggregator="SF_FAILPOINT=after_handle:1500"
      faults() { watch_failpoint aggregator sf-aggregator-v2 & WATCH=$!; }
    fi
    post() { wait "$WATCH"; mv "$B/offsets-while-down.txt" "$1/" 2>/dev/null; post_oracle "$1"; } ;;
  D3)
    event_time_config
    LOAD=(-duration 60s -warmup 5s "${ET[@]}")
    faults() {
      at 20; kill_svc aggregator; start_svc aggregator
      at 35; kill_svc processor; start_svc processor
      at 50; kill_svc sink; start_svc sink
    }
    post() { post_oracle "$1"; } ;;
  E)
    event_time_config
    LOAD=(-duration 60s -warmup 5s "${ET[@]}")
    faults() {
      at 15; start_svc processor-2
      at 30; status_of processor "$B/status-30s-processor.json"; status_of processor-2 "$B/status-30s-processor-2.json"
      mark "ownership recorded"
      at 40; kill_svc processor-2
    }
    post() { mv "$B"/status-30s-*.json "$1/"; post_oracle "$1"; } ;;
  C)
    export SF_BENCH_ENV_aggregator="SF_CONSUMER_MAX_BATCH=16"
    export SF_TENANT_RATE=3000 SF_TENANT_BURST=3000
    LOAD=(-duration 60s -warmup 5s -shape burst -peak-rate 5000 -burst-every 20s -burst-for 5s)
    faults() { at 25; kill_svc sink; at 45; start_svc sink; }
    post() { post_reconcile "$1"; } ;;
  F)
    LOAD=(-duration 90s -warmup 5s)
    faults() {
      at 20; mark "postgres stop"; compose stop postgres >/dev/null 2>&1; mark "postgres stopped"
      at 35; compose start postgres >/dev/null 2>&1; mark "postgres start"; wait_healthy postgres; mark "postgres healthy"
      at 55; mark "kafka stop"; compose stop kafka >/dev/null 2>&1; mark "kafka stopped"
      at 70; compose start kafka >/dev/null 2>&1; mark "kafka start"; wait_healthy kafka; mark "kafka healthy"
    }
    post() { post_reconcile "$1"; } ;;
  J)
    export SF_TENANT_RATE=1000 SF_TENANT_BURST=1000 SF_GLOBAL_RATE=5000 SF_GLOBAL_BURST=5000
    LOAD=(-duration 40s -warmup 5s -rate 3000)
    faults() {
      ( run_client -tenants "$TENANT_B" -rate 300 -batch 10 -in-flight 128 -sources 8 -entities 16 -seed 2 \
          -duration 40s -warmup 5s -label "scenario=J" -label "client=tenant-b" >"$B/run-b.path" ) &
      CLIENT_B=$!
    }
    post() {
      wait "$CLIENT_B"
      local rb
      rb=$(cat "$B/run-b.path")
      echo "$rb" >"$1/companion-run.txt"
      accounting "$rb" "$B/admin-token-b"
      record_setup "$rb"
    } ;;
  *) echo "unknown scenario $name" >&2; exit 2 ;;
esac

trap 'stop_samplers; down >/dev/null 2>&1 || echo "down reported leftovers" >&2' EXIT
down >/dev/null 2>&1
up >"$B/up-scenario-$name.log" 2>&1 || { echo "UP FAILED" >&2; tail -30 "$B/up-scenario-$name.log" >&2; exit 1; }

check_disk
service_env
pre="$B/scrape-before" samples="$B/samples.txt"
rm -rf "$pre"; scrape "$pre"
: >"$samples"
start_samplers "$samples"
mark "scenario $name: load starts"
T0=$SECONDS
run_client "${COMMON[@]}" "${LOAD[@]}" -label "scenario=$name" ${SF_BENCH_ALLOWED_LATENESS:+-label "allowed_lateness=$SF_BENCH_ALLOWED_LATENESS"} \
  ${SF_BENCH_LABEL:+-label "$SF_BENCH_LABEL"} >"$B/run.path" &
client=$!
faults
wait "$client"
rc=$?
mark "load ended (exit $rc)"
RUN=$(cat "$B/run.path")
[[ -n $RUN && -d $RUN ]] || { echo "no run directory (load exit $rc)" >&2; exit 1; }
scrape "$RUN/scrape-end"
mv "$pre" "$RUN/scrape-before"
echo "load_exit=$rc" >"$RUN/drain.txt"
accounting "$RUN"
post "$RUN"
stop_samplers
mv "$samples" "$RUN/samples.txt"
scrape "$RUN/scrape-after"
record_setup "$RUN"
for f in "$B"/logs/*.log; do # failpoint and lifecycle lines of the run (no payloads are logged)
  grep -hE '"msg":"(failpoint|[a-z]+ (ready|stopped)|partition session|consumer group)' "$f" | sed "s|^|$(basename "$f" .log) |"
done >"$RUN/service-events.txt" 2>/dev/null
python scripts/bench/failcheck.py "$name" "$RUN" >"$RUN/checks.json"
echo "checks exit $?: $RUN/checks.json" >&2
echo "$RUN"
