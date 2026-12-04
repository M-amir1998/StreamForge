#!/usr/bin/env bash
# Real-broker integration tests. Starts an isolated compose project
# (streamforge-it) on non-default host ports, runs `go test -tags integration`,
# and removes only that project's containers and volumes afterwards.
#
#   scripts/test/integration.sh            # up, test, down -v
#   scripts/test/integration.sh up         # start and wait for health
#   scripts/test/integration.sh test       # run tests against a running stack
#   scripts/test/integration.sh down       # stop and delete this project's volumes
set -euo pipefail
cd "$(dirname "$0")/../.."
# shellcheck source=../env.sh
source scripts/env.sh

export SF_COMPOSE_PROJECT=streamforge-it
export SF_KAFKA_HOST_PORT="${SF_IT_KAFKA_PORT:-19092}"
PROFILES=(--profile core)
compose() { docker compose -f compose.yaml "${PROFILES[@]}" "$@"; }

wait_healthy() {
  local svc=$1 deadline=$((SECONDS + 180))
  while ((SECONDS < deadline)); do
    local id state
    id=$(compose ps -q "$svc")
    state=$(docker inspect -f '{{.State.Health.Status}}' "$id" 2>/dev/null || echo starting)
    [[ $state == healthy ]] && { echo "$svc healthy"; return 0; }
    sleep 3
  done
  echo "$svc did not become healthy" >&2
  compose logs --tail 80 "$svc" >&2
  return 1
}

up() {
  compose up -d
  wait_healthy kafka
}

down() { compose down -v --remove-orphans; }

run_tests() {
  export SF_KAFKA_BROKERS="127.0.0.1:${SF_KAFKA_HOST_PORT}"
  go test -tags integration -count=1 -timeout 10m "${@:-./...}"
}

case "${1:-all}" in
  up) up ;;
  down) down ;;
  test) shift; run_tests "$@" ;;
  all)
    trap down EXIT
    up
    run_tests
    ;;
  *) echo "usage: $0 [all|up|test|down]" >&2; exit 2 ;;
esac
