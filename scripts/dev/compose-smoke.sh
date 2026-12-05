#!/usr/bin/env bash
# Smoke test of the compose deployment profiles: build the image, start
# core + state + app (+ observability unless SF_SMOKE_OBSERVABILITY=0) in an
# isolated compose project, send a short synthetic load through the
# containerized gateway, reconcile every accepted event, check that
# Prometheus scrapes every service, record memory and image sizes, and stop.
#
#   scripts/dev/compose-smoke.sh            # leaves nothing running; volumes removed
#   SF_SMOKE_KEEP=1 scripts/dev/compose-smoke.sh   # keep the stack up (then: ... down)
#   scripts/dev/compose-smoke.sh down       # stop and remove this project's containers and volumes
#
# Writes tmp/compose/smoke-<time>/ (gitignored): load run directory link,
# accounting, Prometheus targets, docker stats, container settings.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
source scripts/env.sh >/dev/null

export SF_COMPOSE_PROJECT=streamforge-smoke
export SF_KAFKA_HOST_PORT="${SF_SMOKE_KAFKA_PORT:-39092}"
export SF_POSTGRES_HOST_PORT="${SF_SMOKE_POSTGRES_PORT:-35432}"
ROOT="$(pwd -W 2>/dev/null || pwd)"
export SF_POSTGRES_PASSWORD_FILE="$ROOT/tmp/pg-password"
export SF_COMPOSE_TOKENS_FILE="$ROOT/tmp/compose/tokens.json"
export SF_GRAFANA_PASSWORD_FILE="$ROOT/tmp/compose/grafana-admin-password"
PROFILES=(--profile core --profile state --profile app)
[[ ${SF_SMOKE_OBSERVABILITY:-1} == 1 ]] && PROFILES+=(--profile observability)
compose() { docker compose -f compose.yaml "${PROFILES[@]}" "$@"; }
BIN=bin/streamforge
[[ -f bin/streamforge.exe ]] && BIN=bin/streamforge.exe

if [[ ${1:-} == down ]]; then
  PROFILES+=(--profile observability)
  compose down -v --remove-orphans
  exit 0
fi

reserve="${SF_SMOKE_RESERVE_GIB:-${SF_BENCH_RESERVE_GIB:-30}}"
python -c 'import shutil,sys; sys.exit(0 if shutil.disk_usage(".").free >= float(sys.argv[1]) * 2**30 else 1)' "$reserve" ||
  { echo "free disk below ${reserve} GiB: not starting" >&2; exit 1; }

OUT="tmp/compose/smoke-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$OUT"
go build -trimpath -o bin/ ./cmd/streamforge
[[ -f bin/streamforge.exe ]] && BIN=bin/streamforge.exe
bash scripts/dev/pg-password.sh

# Tokens: one ingest token and one admin+query token for tenant-a. The gateway
# and the query service get only the hashes (a compose secret); the plain
# tokens stay in tmp/compose with mode 0600.
(umask 077
 ingest=$("$BIN" auth gen-token -tenant tenant-a -subject smoke -scopes ingest 2>"$OUT/e1")
 admin=$("$BIN" auth gen-token -tenant tenant-a -subject smoke -scopes admin,query 2>"$OUT/e2")
 { echo "["; sed -n '/^{/p' "$OUT/e1"; echo ","; sed -n '/^{/p' "$OUT/e2"; echo "]"; } >tmp/compose/tokens.json
 printf '{"tenant-a":"%s"}\n' "$ingest" >tmp/compose/load-tokens.json
 printf '%s\n' "$admin" >tmp/compose/admin-token
 [[ -s tmp/compose/grafana-admin-password ]] || od -An -tx1 -N24 /dev/urandom | tr -d ' \n' >tmp/compose/grafana-admin-password)
rm -f "$OUT/e1" "$OUT/e2"
# Compose bind-mounts secret files with their host mode; the services run as
# uid 65532, so the hashed-token file must be readable. It holds only hashes.
chmod 0644 tmp/compose/tokens.json

revision=$(git rev-parse HEAD)
[[ -z $(git status --porcelain --untracked-files=no) ]] || revision="$revision-dirty"
export SF_REVISION="$revision"
t0=$SECONDS
compose build >"$OUT/build.log" 2>&1
echo "image built in $((SECONDS - t0))s (revision $revision)"
t0=$SECONDS
compose up -d --wait --wait-timeout 300 >"$OUT/up.log" 2>&1 || { tail -40 "$OUT/up.log" >&2; compose ps >&2; compose logs --tail 30 >&2; exit 1; }
echo "stack healthy in $((SECONDS - t0))s"
compose ps --format '{{.Service}} {{.State}} {{.Health}}' >"$OUT/ps.txt"
cat "$OUT/ps.txt"

# Container settings that the profile promises: user, read-only root, no
# capabilities, no privilege escalation, limits.
for id in $(compose ps -q); do
  docker inspect -f '{{.Name}} user={{.Config.User}} read_only={{.HostConfig.ReadonlyRootfs}} cap_drop={{.HostConfig.CapDrop}} security_opt={{.HostConfig.SecurityOpt}} privileged={{.HostConfig.Privileged}} mem={{.HostConfig.Memory}} nano_cpus={{.HostConfig.NanoCpus}}' "$id"
done | sed 's|^/||' | sort >"$OUT/containers.txt"

# Load through the containerized gateway, then account for every event ID.
SF_LOAD_TOKENS_FILE=tmp/compose/load-tokens.json "$BIN" load -url "http://127.0.0.1:${SF_COMPOSE_INGEST_PORT:-18080}" \
  -tokens-file tmp/compose/load-tokens.json -gateway-config configs/local/ingest.json \
  -rate "${SF_SMOKE_RATE:-500}" -duration "${SF_SMOKE_DURATION:-30s}" -warmup 5s -batch 10 -in-flight 64 \
  -sources 8 -entities 16 -seed 1 -tenants tenant-a -reserve-gib "$reserve" \
  -label profile=compose -label smoke=1 >"$OUT/load.out" 2>&1 ||
  { cat "$OUT/load.out" >&2; echo "load step failed; the stack is still running: scripts/dev/compose-smoke.sh down" >&2; exit 1; }
run=$(sed -n 's/^  results in //p' "$OUT/load.out" | tail -1 | tr '\\' '/')
cat "$OUT/load.out"
echo "$run" >"$OUT/run.txt"
docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' $(compose ps -q) | sort >"$OUT/stats-after-load.txt"
export SF_KAFKA_BROKERS="127.0.0.1:${SF_KAFKA_HOST_PORT}"
export SF_POSTGRES_DSN="postgres://streamforge@127.0.0.1:${SF_POSTGRES_HOST_PORT}/streamforge?sslmode=disable"
SF_TOKENS_FILE=tmp/compose/tokens.json SF_ADMIN_TOKEN_FILE=tmp/compose/admin-token "$BIN" accounting -config configs/local/processor.json \
  -state-config configs/local/aggregator.json -outcomes "$run/outcomes.jsonl" -settle 120s -timeout 4m \
  >"$OUT/reconciliation.json" 2>"$OUT/accounting.log"
cat "$OUT/accounting.log"

# The query API in its container answers for the tenant.
SF_TOKEN_FILE=tmp/compose/admin-token "$BIN" query -url "http://127.0.0.1:${SF_COMPOSE_QUERY_PORT:-18081}" \
  pipeline-status >"$OUT/pipeline-status.json"
echo "query pipeline-status: $(wc -c <"$OUT/pipeline-status.json") bytes"

if [[ ${SF_SMOKE_OBSERVABILITY:-1} == 1 ]]; then
  # Wait for one scrape of every target (scrape interval 15 s).
  for _ in $(seq 1 40); do
    curl -fsS -m 5 "http://127.0.0.1:${SF_COMPOSE_PROMETHEUS_PORT:-19090}/api/v1/targets?state=active" >"$OUT/prom-targets.json" || true
    python - "$OUT/prom-targets.json" <<'EOF' && break
import json, sys
t = json.load(open(sys.argv[1]))["data"]["activeTargets"]
sys.exit(0 if len(t) == 5 and all(x["health"] == "up" for x in t) else 1)
EOF
    sleep 3
  done
  python - "$OUT/prom-targets.json" <<'EOF'
import json, sys
t = json.load(open(sys.argv[1]))["data"]["activeTargets"]
for x in sorted(t, key=lambda x: x["labels"]["job"]):
    print("prometheus target", x["labels"]["job"], x["labels"].get("profile"), x["health"])
EOF
  curl -fsS -m 5 "http://127.0.0.1:${SF_COMPOSE_GRAFANA_PORT:-13000}/api/health" >"$OUT/grafana-health.json" && echo "grafana: $(cat "$OUT/grafana-health.json" | tr -d '\n ')"
fi

docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' $(compose ps -q) | sort >"$OUT/stats-idle.txt"
docker image ls --format '{{.Repository}}:{{.Tag}} {{.Size}}' | grep -E '^(streamforge|apache/kafka|postgres|prom/prometheus|grafana/grafana):' | sort >"$OUT/images.txt"
for v in $(docker volume ls -q --filter "label=com.docker.compose.project=$SF_COMPOSE_PROJECT"); do
  echo "$v $(MSYS_NO_PATHCONV=1 docker run --rm --user 0 --network none -v "$v:/v:ro" --entrypoint du "apache/kafka:4.4.0" -sh /v 2>/dev/null | cut -f1)"
done >"$OUT/volumes.txt" 2>/dev/null || true
echo "evidence in $OUT"

if [[ ${SF_SMOKE_KEEP:-0} == 1 ]]; then
  echo "stack kept running: scripts/dev/compose-smoke.sh down"
else
  compose down -v --remove-orphans >"$OUT/down.log" 2>&1
  echo "stack removed (containers and this project's volumes)"
fi
