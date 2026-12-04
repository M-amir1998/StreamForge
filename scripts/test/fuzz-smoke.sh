#!/usr/bin/env bash
# Bounded fuzz smoke: runs every Fuzz* target for a short duration each.
# Usage: scripts/test/fuzz-smoke.sh [duration]   (default 10s per target)
# Extended fuzzing is opt-in: pass a longer duration explicitly.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [ -f scripts/env.sh ] && ! command -v go >/dev/null 2>&1; then source scripts/env.sh; fi
DUR="${1:-10s}"
found=0
while IFS= read -r file; do
  pkg="./$(dirname "$file")"
  for fn in $(grep -oE '^func (Fuzz[A-Za-z0-9_]+)' "$file" | awk '{print $2}'); do
    found=$((found + 1))
    echo "==> fuzz $pkg $fn ($DUR)"
    go test -run='^$' -fuzz="^${fn}\$" -fuzztime="$DUR" "$pkg"
  done
done < <(git ls-files --cached --others --exclude-standard '*_test.go')
echo "fuzz targets run: $found"
