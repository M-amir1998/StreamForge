#!/usr/bin/env bash
# Bounded end-to-end demo for CI: `streamforge demo native` (in-process broker,
# no Docker, no network), then checks its accounting instead of trusting the
# exit status alone: no remaining lag, every raw record has exactly one
# processor outcome, and every unique accepted event has one normalized ID.
#
#   scripts/test/demo-check.sh [bin/streamforge] [events]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
BIN=${1:-bin/streamforge}
[[ -x $BIN || ! -x $BIN.exe ]] || BIN=$BIN.exe
EVENTS=${2:-5000}
OUT=results/ci
mkdir -p "$OUT"
"$BIN" demo native -events "$EVENTS" -seed 1 -json >"$OUT/demo-native.json"
PY=python3
"$PY" -c '' 2>/dev/null || PY=python # on Windows, python3 may be the Store alias
"$PY" - "$OUT/demo-native.json" <<'EOF'
import json, sys
r = json.load(open(sys.argv[1], encoding="utf-8"))
checks = {
    "no remaining lag": r["total_lag"] == 0,
    "one outcome per raw record": sum(r["dispositions"].values()) == r["raw_records"],
    "one normalized ID per unique accepted event": r["unique_normalized_ids"] == r["unique_accepted_events"],
    "accepted events all normalized": r["topic_records"].get("sf.normalized.v1", 0) == r["admission_accepted"],
}
for name, ok in checks.items():
    print(("ok   " if ok else "FAIL ") + name)
sys.exit(0 if all(checks.values()) else 1)
EOF
