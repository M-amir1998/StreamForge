#!/usr/bin/env python3
"""Measured plots for the README, rendered from committed evidence only.

    python scripts/render/plots.py latency    # Study A: gateway latency against offered rate
    python scripts/render/plots.py recovery   # Study D3: consumer lag through three hard kills

Each plot is written to docs/assets/plots/ and recorded in docs/assets/manifest.json with the
command, run, seed, source revision and the SHA-256 of the committed file it was drawn from.
Matplotlib (Agg backend) and Pillow; no network.
"""
import csv
import datetime as dt
import json
import os
import re
import subprocess
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import assets  # noqa: E402

OUT = "docs/assets/plots"
# Reference categorical slots 1-3 (validated: adjacent CVD dE 12.6, normal 28.1);
# below 3:1 contrast, so every series also carries a direct label and its own marker.
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"


def style(ax):
    ax.set_facecolor("white")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#bdbdbd")
    ax.tick_params(colors=INK2, labelsize=10)
    ax.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def revision():
    sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    # docs/assets holds this script's own outputs; writing one plot must not
    # mark the next one as made from a modified tree.
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no", "--", ".", ":(exclude)docs/assets"],
                           capture_output=True, text=True).stdout.strip()
    return sha + ("-dirty" if dirty else "")


def save(fig, name, entry):
    os.makedirs(OUT, exist_ok=True)
    tmp = os.path.join("tmp", "render", name + ".png")
    os.makedirs(os.path.dirname(tmp), exist_ok=True)
    fig.savefig(tmp, dpi=110, facecolor="white")
    plt.close(fig)
    dst = f"{OUT}/{name}.png"
    w, h = assets.optimize_png(tmp, dst, colors=64)
    m = assets.load()
    entry.update({"asset": dst, "kind": "measured", "type": "plot", "renderer": "matplotlib " + matplotlib.__version__,
                  "source_revision": revision(), "size_px": [w, h], "bytes": os.path.getsize(dst)})
    entry["source_trace_sha256"] = assets.sha256(entry["source_trace"])
    assets.upsert(m, entry)
    assets.save(m)
    print(dst, entry["bytes"], "bytes")


def latency():
    src = "docs/benchmarks/results.md"
    text = open(src, encoding="utf-8").read()
    section = text.split("## Study A: offered rate", 1)[1].split("**Criterion check**", 1)[0]
    rows = re.findall(r"^\| rate=(\d+) \| (\S+) \| \d+ \| \d+ \| ([\d.]+) / ([\d.]+) / ([\d.]+) \|", section, re.M)
    rate = [int(r[0]) for r in rows]
    p50, p95, p99 = ([float(r[i]) for r in rows] for i in (2, 3, 4))
    runs = [r[1] for r in rows]

    fig, ax = plt.subplots(figsize=(8, 4.6))
    style(ax)
    ax.axvspan(0, 2500, color="#f2f6fc", zorder=0)
    ax.text(250, 292, "sustainable on this host\n(all five criteria met)", color=INK2, fontsize=9, va="top")
    ax.text(3500, 112, "not sustainable:\nload generator fell behind", color=INK2, fontsize=9, va="top", ha="center")
    series = [("p99", p99, ORANGE, "s"), ("p95", p95, BLUE, "o"), ("p50", p50, AQUA, "^")]
    for label, ys, color, marker in series:
        ax.plot(rate, ys, color=color, linewidth=2, marker=marker, markersize=7,
                markeredgecolor="white", markeredgewidth=1.5, label=label)
        ax.annotate(label, (rate[-1], ys[-1]), xytext=(8, 0), textcoords="offset points",
                    color=INK, fontsize=10, va="center")
    ax.set_xlim(0, 4400)
    ax.set_ylim(0, 310)
    ax.set_xticks(rate)
    ax.set_xlabel("offered and accepted events per second (every accepted event processed)", color=INK2, fontsize=10)
    ax.set_ylabel("gateway latency, ms", color=INK2, fontsize=10)
    ax.set_title("Study A: ingest latency against offered rate (one run per point)", color=INK, fontsize=12, loc="left")
    ax.legend(frameon=False, loc="upper left", bbox_to_anchor=(0, 0.82), fontsize=9)
    fig.text(0.01, 0.01, "Laptop CPU, all services, Kafka and PostgreSQL on one host. Source: docs/benchmarks/results.md",
             color=INK2, fontsize=8)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    save(fig, "latency-vs-rate", {
        "command": "python scripts/render/plots.py latency",
        "run": ", ".join(runs), "seed": 1,
        "source_trace": src,
        "alt": "Line chart of gateway latency against offered rate in Study A. From 250 to 2,000 events per second, "
               "p95 rises from 15 to 98 ms and the rate is sustainable; at 3,000 and 4,000 events per second p99 reaches "
               "299 and 217 ms and the points fail because the load generator fell behind. Every accepted event was processed.",
    })


def ts(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


def recovery():
    d = "docs/benchmarks/data/D3"
    started = ts(json.load(open(f"{d}/manifest.json", encoding="utf-8"))["started"])
    seed = json.load(open(f"{d}/config.json", encoding="utf-8")).get("seed") if os.path.exists(f"{d}/config.json") else None
    events = {}
    for line in open(f"{d}/markers.txt", encoding="utf-8"):
        stamp, what = line.rstrip("\n").split(" ", 1)
        m = re.match(r"(aggregator|processor|sink) (killed|ready)", what)
        if m:
            events.setdefault(m.group(1), {})[m.group(2)] = (ts(stamp) - started).total_seconds()
    rows = list(csv.DictReader(open(f"{d}/timeline.csv", encoding="utf-8")))
    t = [int(r["t"]) for r in rows]

    def col(name):
        return [float(r[name]) if r[name] != "" else float("nan") for r in rows]

    fig, (ax, bx) = plt.subplots(2, 1, figsize=(8.5, 5.6), sharex=True, gridspec_kw={"height_ratios": [3, 1.2]})
    for a in (ax, bx):
        style(a)
    series = [("processor", BLUE, "o"), ("aggregator", ORANGE, "s"), ("sink", AQUA, "^")]
    for name, color, marker in series:
        k, r = events[name]["killed"], events[name]["ready"]
        for a in (ax, bx):
            a.axvspan(k, r, color=color, alpha=0.18, linewidth=0)
        ax.annotate(f"{name}\nkilled", (k, 1), xycoords=("data", "axes fraction"), xytext=(2, -2),
                    textcoords="offset points", va="top", fontsize=8.5, color=INK2)
        ax.plot(t, col(f"{name}_lag"), color=color, linewidth=2, marker=marker, markersize=4.5,
                markevery=3, label=f"{name} lag")
    ax.set_ylabel("consumer lag, records\n(end offset - committed)", color=INK2, fontsize=10)
    ax.set_title("Study D3: hard kills under 1,000 events/s; no loss, oracle exact", color=INK, fontsize=12, loc="left")
    ax.set_ylim(-500, 19000)
    ax.legend(frameon=False, loc="upper left", bbox_to_anchor=(0.0, 0.84), fontsize=9)
    # Direct labels at the largest value of each series, left of the point.
    for name, color, _ in series:
        ys = col(f"{name}_lag")
        i = max(range(len(ys)), key=lambda j: -1 if ys[j] != ys[j] else ys[j])
        ax.annotate(f"{name} {int(ys[i]):,}", (t[i], ys[i]), xytext=(-6, 2), textcoords="offset points",
                    fontsize=8.5, color=INK, ha="right")
    bx.plot(t, col("client_accepted"), color=INK2, linewidth=2)
    bx.set_ylim(0, 1300)
    bx.set_yticks([0, 1000])
    bx.set_ylabel("accepted/s", color=INK2, fontsize=10)
    bx.set_xlabel("seconds since load start (shaded: killed until ready again; load ends at 60 s)", color=INK2, fontsize=10)
    fig.text(0.01, 0.01, f"Run {json.load(open(f'{d}/manifest.json', encoding='utf-8'))['run_id']}. "
             "Gaps: no scrape while the process was down. Source: docs/benchmarks/data/D3", color=INK2, fontsize=8)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    save(fig, "crash-recovery", {
        "command": "python scripts/render/plots.py recovery",
        "run": json.load(open(f"{d}/manifest.json", encoding="utf-8"))["run_id"], "seed": seed,
        "source_trace": f"{d}/timeline.csv",
        "alt": "Two-panel chart of study D3. Top: consumer lag of the processor, aggregator and sink over 67 seconds, "
               "with shaded periods where each process was killed and restarted. Each restarted consumer's lag grows "
               "to between about 6,000 and 16,000 records until it consumes again about 15 seconds later, then drains. "
               "Bottom: the gateway kept accepting 1,000 events per second throughout.",
    })


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    {"latency": latency, "recovery": recovery}.get(cmd, lambda: sys.exit("usage: plots.py latency|recovery"))()
