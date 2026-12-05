#!/usr/bin/env python3
"""Optimize rendered images into docs/assets/ and record each in docs/assets/manifest.json.

    python scripts/render/assets.py grafana  --run results/<run-id> --window tmp/render/grafana/window.txt \
        --revision <sha or description> --names pipeline-overview,stream-health,...
    python scripts/render/assets.py add --asset docs/assets/x.gif --kind measured --command "..." \
        --run <run-id> --trace results/<run-id>/file --seed 1 --revision <sha> --alt "..."
    python scripts/render/assets.py check   # every file listed, sizes match, at most 3 MiB each

Every entry records the asset, how it was produced, the run and seed behind it, the source revision, the
SHA-256 of the source trace, and whether it is measured or illustrative. Standard library plus Pillow.
"""
import argparse
import hashlib
import json
import os
import sys

MANIFEST = "docs/assets/manifest.json"


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load():
    try:
        with open(MANIFEST, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return {"description": "Visual assets: how each was made, from which run, and whether it is measured or illustrative.",
                "assets": []}


def save(m):
    m["assets"].sort(key=lambda a: a["asset"])
    os.makedirs(os.path.dirname(MANIFEST), exist_ok=True)
    with open(MANIFEST, "wb") as f:
        f.write((json.dumps(m, indent=2, ensure_ascii=False) + "\n").encode("utf-8"))


def upsert(m, entry):
    m["assets"] = [a for a in m["assets"] if a["asset"] != entry["asset"]] + [entry]


def optimize_png(src, dst, colors=128):
    from PIL import Image
    im = Image.open(src).convert("RGB")
    q = im.quantize(colors=colors, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE)
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    q.save(dst, optimize=True)
    return im.size


ALT = {
    "pipeline-overview": "Grafana Pipeline Overview dashboard: all five services up and ready; ingest accepting 600 to 800 events per second with bursts, no refusals.",
    "stream-health": "Grafana Stream Health dashboard: consumer lag near zero except a spike of about 27,000 records for the sink after it was stopped for 33 seconds; queued records and oldest queued age.",
    "processing": "Grafana Processing dashboard: handler latency, batch sizes and ingest-to-commit latency per stage during the demo load; no handler errors or retries.",
    "event-time": "Grafana Event-Time Windows dashboard: event-time lag, open windows and windows finalized per second during the demo load.",
    "reliability": "Grafana Reliability dashboard: retries, dead letters and outbox state during the demo load.",
    "storage": "Grafana Storage dashboard: PostgreSQL pool and transaction metrics during the demo load.",
    "go-runtime": "Grafana Go Runtime dashboard: memory, goroutines and GC of the five services during the demo load.",
}


MAX_BYTES = 3 * 1024 * 1024
REQUIRED = ("asset", "kind", "command", "run", "source_revision", "alt", "bytes")


def check(m):
    """Every file under docs/assets/ is in the manifest and matches its entry."""
    problems = []
    listed = {a["asset"] for a in m["assets"]}
    for a in m["assets"]:
        missing = [k for k in REQUIRED if not a.get(k)]
        if missing:
            problems.append(f"{a.get('asset', '?')}: missing {', '.join(missing)}")
        if a.get("kind") not in ("measured", "illustrative"):
            problems.append(f"{a['asset']}: kind must be measured or illustrative")
        if not os.path.isfile(a["asset"]):
            problems.append(f"{a['asset']}: file missing")
            continue
        size = os.path.getsize(a["asset"])
        if size != a.get("bytes"):
            problems.append(f"{a['asset']}: {size} bytes, manifest says {a.get('bytes')}")
        if size > MAX_BYTES:
            problems.append(f"{a['asset']}: {size} bytes exceeds {MAX_BYTES}")
    for root, _, files in os.walk(os.path.dirname(MANIFEST)):
        for f in files:
            p = os.path.join(root, f).replace(os.sep, "/")
            if p != MANIFEST and p not in listed:
                problems.append(f"{p}: not in the manifest")
    for p in problems:
        print("FAIL", p)
    print(f"{len(m['assets'])} assets, {len(problems)} problems")
    return 1 if problems else 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    g = sub.add_parser("grafana")
    g.add_argument("--run", required=True)
    g.add_argument("--window", required=True)
    g.add_argument("--revision", required=True)
    g.add_argument("--names", required=True)
    g.add_argument("--src", default="tmp/render/grafana")
    g.add_argument("--seed", type=int, default=3)
    a = sub.add_parser("add")
    for k in ("asset", "kind", "command", "run", "trace", "revision", "alt"):
        a.add_argument("--" + k, required=k != "trace")
    a.add_argument("--seed", type=int)
    a.add_argument("--note", default="")
    args = ap.parse_args()
    m = load()
    if args.cmd == "check":
        return check(m)
    if args.cmd == "grafana":
        window = dict(line.split(" ", 1) for line in open(args.window, encoding="utf-8").read().strip().splitlines())
        trace = os.path.join(args.run, "outcomes.jsonl")
        for name in args.names.split(","):
            dst = f"docs/assets/grafana/{name}.png"
            w, h = optimize_png(os.path.join(args.src, name + ".png"), dst)
            upsert(m, {
                "asset": dst, "kind": "measured", "type": "screenshot",
                "command": f"SF_SMOKE_KEEP=1 scripts/dev/compose-smoke.sh; scripts/render/demo-load.sh; "
                           f"scripts/render/grafana-screenshots.sh {window['from']} {window['to']}; "
                           f"python scripts/render/assets.py grafana --run {args.run} ...",
                "run": os.path.basename(args.run.rstrip("/")), "seed": args.seed,
                "window_utc": [window["from"], window["to"]],
                "source_revision": args.revision,
                "source_trace": "outcomes.jsonl of the run (not committed)", "source_trace_sha256": sha256(trace),
                "renderer": "Grafana " + json.loads(window["grafana"]).get("version", "?") + ", headless Chrome",
                "size_px": [w, h], "bytes": os.path.getsize(dst), "alt": ALT.get(name, name),
            })
            print(dst, os.path.getsize(dst), "bytes")
    else:
        e = {"asset": args.asset, "kind": args.kind, "command": args.command, "run": args.run,
             "seed": args.seed, "source_revision": args.revision, "alt": args.alt, "bytes": os.path.getsize(args.asset)}
        if args.trace:
            e["source_trace"] = args.trace
            e["source_trace_sha256"] = sha256(args.trace)
        if args.note:
            e["note"] = args.note
        upsert(m, e)
    save(m)


if __name__ == "__main__":
    sys.exit(main())
