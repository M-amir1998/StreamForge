#!/usr/bin/env bash
# Screenshots of the provisioned Grafana dashboards from a running compose
# observability profile (scripts/dev/compose-smoke.sh with SF_SMOKE_KEEP=1),
# over a fixed, recorded time window. Uses an installed Chrome or Edge in
# headless mode with a throwaway profile under tmp/; nothing is installed.
#
#   scripts/render/grafana-screenshots.sh FROM_UTC TO_UTC   # e.g. 2026-12-05T03:53:40Z 2026-12-05T03:59:00Z
#
# Writes tmp/render/grafana/<dashboard>.png; scripts/render/assets.py copies
# the optimized images to docs/assets/ and records them in the manifest.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
from=${1:?from (UTC, RFC 3339)}
to=${2:?to (UTC, RFC 3339)}
GRAFANA="http://127.0.0.1:${SF_COMPOSE_GRAFANA_PORT:-13000}"
BROWSER=${SF_BROWSER:-}
for b in "/c/Program Files/Google/Chrome/Application/chrome.exe" "/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe" \
  "$(command -v chromium 2>/dev/null || true)" "$(command -v google-chrome 2>/dev/null || true)"; do
  [[ -z $BROWSER && -n $b && -x $b ]] && BROWSER=$b
done
[[ -n $BROWSER ]] || { echo "no Chrome, Edge or Chromium found (set SF_BROWSER)" >&2; exit 1; }
ms() { python -c 'import sys,datetime as d; print(int(d.datetime.fromisoformat(sys.argv[1].replace("Z","+00:00")).timestamp()*1000))' "$1"; }
f=$(ms "$from") t=$(ms "$to")
OUT=tmp/render/grafana
PROFILE=tmp/render/browser-profile
mkdir -p "$OUT" "$PROFILE"
ROOT="$(pwd -W 2>/dev/null || pwd)"
uids=${SF_DASHBOARDS:-"sf-pipeline-overview sf-stream-health sf-processing sf-event-time sf-reliability sf-storage sf-go-runtime"}
for uid in $uids; do
  url="$GRAFANA/d/$uid?orgId=1&from=$f&to=$t&kiosk&theme=light"
  "$BROWSER" --headless=new --disable-gpu --hide-scrollbars --no-first-run --no-default-browser-check \
    --user-data-dir="$ROOT/$PROFILE" --window-size="${SF_SHOT_SIZE:-1600,1100}" --virtual-time-budget=30000 \
    --screenshot="$ROOT/$OUT/${uid#sf-}.png" "$url" >/dev/null 2>&1
  echo "$OUT/${uid#sf-}.png ($(wc -c <"$OUT/${uid#sf-}.png") bytes)"
done
printf 'grafana %s\nfrom %s\nto %s\n' "$(curl -fsS -m 5 "$GRAFANA/api/health" | tr -d '\n ')" "$from" "$to" >"$OUT/window.txt"
