#!/usr/bin/env bash
# Real-infrastructure integration tests. Starts an isolated compose project
# (streamforge-it: Kafka + PostgreSQL) on non-default host ports, runs
# `go test -tags integration`, runs the PostgreSQL restart-durability check,
# and removes only that project's containers and volumes afterwards.
#
#   scripts/test/integration.sh              # up, test, durability, down -v
#   scripts/test/integration.sh up           # start and wait for health
#   scripts/test/integration.sh test [pkgs]  # run tests against a running stack
#   scripts/test/integration.sh durability   # write, restart postgres, read
#   scripts/test/integration.sh backup       # write, pg_dump, drop, pg_restore, read
#   scripts/test/integration.sh down         # stop and delete this project's volumes
set -euo pipefail
cd "$(dirname "$0")/../.."
# shellcheck source=../env.sh
source scripts/env.sh

export SF_COMPOSE_PROJECT=streamforge-it
export SF_KAFKA_HOST_PORT="${SF_IT_KAFKA_PORT:-19092}"
export SF_POSTGRES_HOST_PORT="${SF_IT_POSTGRES_PORT:-15432}"
# Absolute (Windows form under Git Bash): go test runs in each package directory.
ROOT="$(pwd -W 2>/dev/null || pwd)"
export SF_POSTGRES_PASSWORD_FILE="${SF_POSTGRES_PASSWORD_FILE:-$ROOT/tmp/pg-password}"
PROFILES=(--profile core --profile state)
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
  bash scripts/dev/pg-password.sh
  compose up -d
  wait_healthy kafka
  wait_healthy postgres
}

down() { compose down -v --remove-orphans; }

export_env() {
  export SF_KAFKA_BROKERS="127.0.0.1:${SF_KAFKA_HOST_PORT}"
  export SF_POSTGRES_DSN="postgres://streamforge@127.0.0.1:${SF_POSTGRES_HOST_PORT}/streamforge?sslmode=disable"
}

run_tests() {
  export_env
  go test -tags integration -count=1 -timeout 10m "${@:-./...}"
}

# Committed state must survive a database restart: write, restart the
# container (same volume), read back and compare.
durability() {
  export_env
  SF_PG_DURABILITY=write go test -tags integration -count=1 -run '^TestDurability$' ./internal/state/postgres/
  compose restart postgres
  wait_healthy postgres
  SF_PG_DURABILITY=read go test -tags integration -count=1 -v -run '^TestDurability$' ./internal/state/postgres/
}

# Logical backup and restore of the authoritative state: write known state,
# dump it, drop the database, restore the dump into a new one, verify.
backup_restore() {
  export_env
  local db=sf_it_durability dump=tmp/state-backup.dump
  SF_PG_DURABILITY=write go test -tags integration -count=1 -run '^TestDurability$' ./internal/state/postgres/
  compose exec -T postgres pg_dump -U streamforge -d "$db" -Fc >"$dump"
  echo "backup: $(wc -c <"$dump") bytes"
  compose exec -T postgres psql -q -U streamforge -d streamforge -c "DROP DATABASE $db WITH (FORCE)"
  compose exec -T postgres psql -q -U streamforge -d streamforge -c "CREATE DATABASE $db"
  compose exec -T postgres pg_restore -U streamforge -d "$db" --no-owner <"$dump"
  SF_PG_DURABILITY=read go test -tags integration -count=1 -v -run '^TestDurability$' ./internal/state/postgres/
  rm -f "$dump"
}

case "${1:-all}" in
  up) up ;;
  down) down ;;
  test) shift; run_tests "$@" ;;
  durability) durability ;;
  backup) backup_restore ;;
  all)
    trap down EXIT
    up
    run_tests
    durability
    backup_restore
    ;;
  *) echo "usage: $0 [all|up|test|durability|backup|down]" >&2; exit 2 ;;
esac
