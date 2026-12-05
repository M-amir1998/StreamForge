#!/usr/bin/env python3
"""Evaluate a failure-study run against docs/benchmarks/failure-plan.md.

    python scripts/bench/failcheck.py <scenario> results/<run-id>  > checks.json

Reads the run directory written by scripts/bench/scenario.sh (client files,
samples.txt, markers.txt, scrapes, accounting, oracle and scenario evidence),
writes <run>/timeline.csv (one row per second of the run, per instance: up,
ready, consumer lag, queued records, resident memory; client outcomes per
second) and prints the checks and measurements as JSON. Exit status 0 only
when every check of the scenario passes. Standard library only.
"""
import csv
import json
import os
import re
import sys
from datetime import datetime

LAG_OK = 2000  # "lag back under 2 s of input" at 1000 events/s
GROUP_OF = {"processor": "sf-processor", "aggregator": "sf-aggregator-v2", "sink": "sf-analytics-sink-v1"}


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def load_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def kv_file(path):
    out = {}
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                for part in line.split():
                    if "=" in part:
                        k, v = part.split("=", 1)
                        out[k] = v
    except OSError:
        pass
    return out


def read_samples(path):
    """-> {instance: [(t, {series: value})]} and container readings."""
    per = {}
    containers = []
    try:
        f = open(path, encoding="utf-8")
    except OSError:
        return per, containers
    with f:
        for line in f:
            p = line.split()
            if len(p) < 3:
                continue
            t = ts(p[0])
            if p[1] == "container":
                containers.append((t, p[2], " ".join(p[3:])))
                continue
            if len(p) < 4:
                continue
            inst, series, value = p[1], p[2], p[3]
            rows = per.setdefault(inst, [])
            if not rows or rows[-1][0] != t:
                rows.append((t, {}))
            try:
                rows[-1][1][series] = float(value)
            except ValueError:
                pass
    return per, containers


def total(sample, prefix):
    return sum(v for k, v in sample.items() if k.startswith(prefix))


def read_markers(path):
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                t, _, text = line.rstrip("\n").partition(" ")
                out.append((ts(t), text))
    except OSError:
        pass
    return out


def first_marker(markers, pattern, after=None):
    rx = re.compile(pattern)
    for t, text in markers:
        if (after is None or t >= after) and rx.search(text):
            return t
    return None


def prom(path):
    out = {}
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line and line[0] != "#":
                    k, _, v = line.strip().rpartition(" ")
                    try:
                        out[k] = float(v)
                    except ValueError:
                        pass
    except OSError:
        pass
    return out


def service_events(run):
    out = []
    try:
        with open(os.path.join(run, "service-events.txt"), encoding="utf-8") as f:
            for line in f:
                inst, _, js = line.partition(" ")
                try:
                    out.append((inst, json.loads(js)))
                except ValueError:
                    pass
    except OSError:
        pass
    return out


class Report:
    def __init__(self, scenario, run):
        self.r = {"scenario": scenario, "run": os.path.basename(run.rstrip("/")), "checks": [], "measured": {}}

    def check(self, cid, description, ok, value=None):
        self.r["checks"].append({"id": cid, "description": description, "pass": bool(ok), "value": value})

    def measure(self, key, value):
        self.r["measured"][key] = value


def timeline(run, start, per, metrics):
    insts = sorted(per)
    end = start
    for rows in per.values():
        if rows:
            end = max(end, rows[-1][0])
    secs = int(end - start) + 1
    cols = ["t"]
    for i in insts:
        cols += [i + "_up", i + "_ready", i + "_lag", i + "_queued", i + "_rss_mib"]
    client = ["scheduled", "accepted", "rejected", "throttled", "unavailable", "unknown", "shed"]
    cols += ["client_" + c for c in client]
    grid = [[s] + [""] * (len(cols) - 1) for s in range(secs)]
    for ci, inst in enumerate(insts):
        for t, s in per[inst]:
            k = int(t - start)
            if 0 <= k < secs:
                base = 1 + ci * 5
                grid[k][base] = int(s.get("up", 0))
                grid[k][base + 1] = 1 if s.get("ready_http", 0) == 200 else 0
                if "up" in s and s["up"] == 1:
                    grid[k][base + 2] = int(total(s, "streamforge_consumer_lag_records"))
                    grid[k][base + 3] = int(total(s, "streamforge_consumer_queued_records"))
                    grid[k][base + 4] = round(s.get("process_resident_memory_bytes", 0) / 2**20, 1)
    off = 1 + len(insts) * 5
    for row in metrics.get("timeline") or metrics.get("Timeline") or []:
        k = row.get("second", -1)
        if 0 <= k < secs:
            grid[k][off:off + len(client)] = [row.get(c, 0) for c in client]
    with open(os.path.join(run, "timeline.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(grid)


def recovery(per, markers, inst, fault_t, load_end):
    """Seconds from a fault to the instance being ready, and to its group's lag staying <= LAG_OK."""
    out = {}
    ready_t = first_marker(markers, r"^%s ready$" % re.escape(inst), fault_t)
    if ready_t is not None:
        out["seconds_to_ready"] = round(ready_t - fault_t, 2)
    rows = [(t, s) for t, s in per.get(inst, []) if t >= fault_t and s.get("up") == 1]
    ok_since = None
    peak = 0
    for t, s in rows:
        lag = total(s, "streamforge_consumer_lag_records")
        peak = max(peak, lag)
        if lag <= LAG_OK:
            ok_since = ok_since or t
        else:
            ok_since = None
    if ok_since is not None:
        out["seconds_to_lag_under_%d" % LAG_OK] = round(ok_since - fault_t, 2)
    out["peak_lag_after_fault"] = int(peak)
    return out


def failpoint_line(events, svc):
    for inst, e in events:
        if inst == svc and e.get("msg", "").startswith("failpoint fired"):
            return e
    return None


def committed_offset(path, topic, partition):
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                p = line.split()
                if len(p) >= 4 and p[1] == topic and p[2] == str(partition):
                    return p[3]
    except OSError:
        pass
    return None


def oracle_checks(rep, run):
    o = load_json(os.path.join(run, "oracle.json"), {}) or {}
    rep.check("oracle", "oracle: state and projection exact, all final, revision = count + 1, accounting counts", o.get("pass") is True,
              {"windows": {k: {f: v[f] for f in ("expected_windows", "matching", "mismatched", "missing", "extra", "not_final", "bad_revision")}
                           for k, v in (o.get("windows") or {}).items()},
               "input": o.get("input"), "accounting": o.get("accounting")})
    rec = kv_file(os.path.join(run, "drain.txt")).get("reconcile_strict_exit")
    rep.check("reconcile", "analytics reconcile -strict exit 0", rec == "0", rec)
    return o


def main():
    scenario, run = sys.argv[1], sys.argv[2]
    rep = Report(scenario, run)
    cfg = load_json(os.path.join(run, "config.json"), {}) or {}
    metrics = load_json(os.path.join(run, "metrics.json"), {}) or {}
    acc = load_json(os.path.join(run, "reconciliation.json"), {}) or {}
    start = ts(metrics["started"]) if metrics.get("started") else 0
    load_end = ts(metrics["finished"]) if metrics.get("finished") else start
    warm = cfg.get("load", {}).get("warmup", 0) / 1e9
    dur = cfg.get("load", {}).get("duration", 0) / 1e9
    per, containers = read_samples(os.path.join(run, "samples.txt"))
    markers = read_markers(os.path.join(run, "markers.txt"))
    events = service_events(run)
    timeline(run, start, per, metrics)
    rep.measure("samples_per_instance", {i: len(r) for i, r in per.items()})
    rep.measure("max_rss_mib", {i: round(max((s.get("process_resident_memory_bytes", 0) for _, s in r), default=0) / 2**20, 1) for i, r in per.items()})
    rep.measure("client_measured", metrics.get("measured"))
    rep.measure("latency_ms", metrics.get("latency"))
    rep.measure("accounting", {k: acc.get(k) for k in ("settled", "settle_wait", "client_accepted", "client_unknown", "classes", "zero_loss")})
    rep.measure("markers", [{"t_s": round(t - start, 3), "event": e} for t, e in markers])

    if scenario == "G":
        oracle_checks(rep, run)

    elif scenario in ("D1", "D2"):
        svc = "processor" if scenario == "D1" else "aggregator"
        fp = failpoint_line(events, svc)
        fired = ts(fp["time"]) if fp else None
        lo, hi = start + warm, start + dur - 10
        rep.check("fired_in_window", "failpoint fired after warm-up and at least 10 s before load end (else the run is invalid)",
                  fired is not None and lo <= fired <= hi, None if fired is None else round(fired - start, 3))
        if fp:
            topic, part = re.match(r"(.+)\[(\d+)\]$", fp["partition"]).groups()
            co = committed_offset(os.path.join(run, "offsets-while-down.txt"), topic, part)
            ok = co is not None and (co == "-" or int(co) <= fp["first_offset"])
            rep.check("offsets_not_committed", "committed offset of the failing partition while down <= the batch's first offset", ok,
                      {"partition": fp["partition"], "first_offset": fp["first_offset"], "last_offset": fp["last_offset"],
                       "records": fp["records"], "committed_while_down": co})
            dup = prom(os.path.join(run, "scrape-after", "aggregator.prom")).get('streamforge_aggregator_events_total{outcome="duplicate"}', 0)
            o = load_json(os.path.join(run, "oracle.json"), {}) or {}
            resends = (o.get("input") or {}).get("duplicate_lines", 0)
            need = fp["records"] if scenario == "D2" else fp["records"] + resends
            rep.check("replay_deduplicated", "aggregator duplicates after the replay >= " +
                      ("the failing batch" if scenario == "D2" else "workload resends + the failing batch"), dup >= need,
                      {"aggregator_duplicates": dup, "required": need})
            rep.measure("recovery", recovery(per, markers, svc, first_marker(markers, r"^%s exited" % svc) or fired, load_end))
        oracle_checks(rep, run)

    elif scenario == "D3":
        rec = {}
        ok = True
        for inst in ("aggregator", "processor", "sink"):
            kt = first_marker(markers, r"^%s killed" % inst)
            st = first_marker(markers, r"^%s started" % inst, kt)
            rt = first_marker(markers, r"^%s ready$" % inst, st)
            ok = ok and None not in (kt, st, rt) and rt - st <= 60
            rec[inst] = recovery(per, markers, inst, kt, load_end) if kt else None
            if kt is not None:
                rec[inst]["fault_at_s"] = round(kt - start, 2)
        rep.check("ready_after_restart", "every killed instance ready within 60 s of its restart", ok, rec)
        rep.measure("recovery", rec)
        oracle_checks(rep, run)

    elif scenario == "E":
        owned = {}
        for inst in ("processor", "processor-2"):
            st = load_json(os.path.join(run, "status-30s-%s.json" % inst), {}) or {}
            owned[inst] = sorted(p["partition"] for p in st.get("partitions") or [])
        a, b = set(owned["processor"]), set(owned["processor-2"])
        rep.check("split_ownership", "30 s in: both processors own partitions, disjointly, together all 4",
                  a and b and not (a & b) and (a | b) == {0, 1, 2, 3}, owned)
        kt = first_marker(markers, r"^processor-2 killed")
        back = None
        for t, s in per.get("processor", []):
            if kt and t >= kt and s.get('streamforge_consumer_partitions{group="sf-processor",state="assigned"}') == 4:
                back = t
                break
        rep.check("takeover_before_end", "after the kill the first processor owns all 4 partitions before the load ends",
                  back is not None and back <= load_end, None if back is None or kt is None else round(back - kt, 2))
        st2 = first_marker(markers, r"^processor-2 started")
        settle = None
        if st2:
            for t, s in per.get("processor", []):
                if t >= st2 and s.get('streamforge_consumer_partitions{group="sf-processor",state="assigned"}', 4) < 4:
                    settle = round(t - st2, 2)
                    break
        rep.measure("seconds_from_join_to_first_processor_giving_up_partitions", settle)
        rep.measure("seconds_from_kill_to_full_takeover", None if back is None or kt is None else round(back - kt, 2))
        rep.measure("processor_lag_peak", int(max((total(s, "streamforge_consumer_lag_records") for _, s in per.get("processor", [])), default=0)))
        oracle_checks(rep, run)

    elif scenario == "C":
        bounds = {}
        for svc in ("processor", "aggregator", "sink"):
            c = load_json(os.path.join(run, "setup", svc + ".json"), {}) or {}
            parts = (c.get("broker") or {}).get("partitions", 4)
            cons = c.get("consumer") or {}
            bounds[svc] = parts * (cons.get("high_watermark", 0) + cons.get("max_poll", 0))
        worst = {i: int(max((total(s, "streamforge_consumer_queued_records") for _, s in r), default=0)) for i, r in per.items() if i in bounds}
        rep.check("queues_bounded", "queued records <= partitions x (high_watermark + max_poll) at every sample",
                  all(worst[i] <= bounds[i] for i in worst), {"max_queued": worst, "bound": bounds})
        m = metrics.get("total") or {}
        cls = m.get("classes") or {}
        rep.check("throttled_not_lost", "over-limit events answered throttled; accounting zero loss",
                  cls.get("throttled", 0) > 0 and acc.get("zero_loss") is True, {"classes": cls, "zero_loss": acc.get("zero_loss")})
        rss = {i: max((s.get("process_resident_memory_bytes", 0) for _, s in r), default=0) / 2**20 for i, r in per.items()}
        rep.check("memory_bounded", "resident memory of every service < 512 MiB", all(v < 512 for v in rss.values()),
                  {i: round(v, 1) for i, v in rss.items()})
        rt = first_marker(markers, r"^sink ready$", first_marker(markers, r"^sink killed"))
        after = [(t, total(s, "streamforge_consumer_lag_records")) for t, s in per.get("sink", []) if rt and t >= rt and s.get("up") == 1]
        grew = bool(after) and after[0][1] > 0
        drained = next((t for t, lag in after if lag == 0), None)
        rec = kv_file(os.path.join(run, "drain.txt")).get("reconcile_strict_exit")
        rep.check("sink_catches_up", "sink lag accumulated while stopped, reached zero after restart; reconcile -strict exit 0",
                  grew and drained is not None and rec == "0",
                  {"sink_lag_at_restart": after[0][1] if after else None, "seconds_to_zero": None if drained is None else round(drained - rt, 2),
                   "reconcile_exit": rec})
        rep.measure("peak_lag", {i: int(max((total(s, "streamforge_consumer_lag_records") for _, s in r), default=0)) for i, r in per.items()})

    elif scenario == "F":
        exits = {i: sum(1 for _, s in r if s.get("up") == 0) for i, r in per.items()}
        recov = {}
        ok = all(v == 0 for v in exits.values())
        for dep in ("postgres", "kafka"):
            # from the moment `docker compose start` returned; the compose health
            # check ("<dep> healthy") passes later than the services' readiness
            back = first_marker(markers, r"^%s start$" % dep)
            when = None
            if back:
                by_t = {}
                for i, r in per.items():
                    for t, s in r:
                        if t >= back:
                            by_t.setdefault(i, []).append((t, s.get("ready_http") == 200))
                # the first time after which every instance's next reading is ready
                cand = [next((t for t, rd in v if rd), None) for v in by_t.values()]
                when = None if None in cand or not cand else max(cand) - back
            recov[dep] = None if when is None else round(when, 2)
            ok = ok and when is not None and when <= 60
        rep.check("no_exit_and_ready_again", "no instance exited; all ready within 60 s of each dependency coming back", ok,
                  {"samples_down": exits, "seconds_from_start_to_all_ready": recov})
        rep.check("zero_loss", "accounting: every accepted event processed (unknown outcomes reported separately)",
                  acc.get("zero_loss") is True, {"classes": acc.get("classes"), "client_unknown": acc.get("client_unknown")})
        rec = kv_file(os.path.join(run, "drain.txt")).get("reconcile_strict_exit")
        rep.check("reconcile", "analytics reconcile -strict exit 0", rec == "0", rec)
        nready = {}
        for i, r in per.items():
            nready[i] = sum(1 for _, s in r if s.get("ready_http") not in (200.0, None) and s.get("up") == 1)
        rep.measure("not_ready_samples_while_up", nready)
        rep.measure("client_total_classes", (metrics.get("total") or {}).get("classes"))
        rep.measure("client_shed", (metrics.get("total") or {}).get("shed_events"))
        retries = {}
        for svc in ("processor", "aggregator", "sink"):
            p = prom(os.path.join(run, "scrape-after", svc + ".prom"))
            retries[svc] = int(sum(v for k, v in p.items() if k.startswith("streamforge_consumer_events_total{") and 'event="retry"' in k))
        rep.measure("consumer_retry_events", retries)

    elif scenario == "J":
        other = open(os.path.join(run, "companion-run.txt"), encoding="utf-8").read().strip()
        mb = load_json(os.path.join(other, "metrics.json"), {}) or {}
        accb = load_json(os.path.join(other, "reconciliation.json"), {}) or {}
        cb = (mb.get("measured") or {}).get("classes") or {}
        p99 = (mb.get("latency") or {}).get("p99_ms")
        rep.check("tenant_b_unaffected", "tenant-b: all accepted, none throttled, p99 <= 250 ms",
                  cb.get("throttled", 1) == 0 and cb.get("accepted", 0) == (mb.get("measured") or {}).get("attempted_events") and p99 is not None and p99 <= 250,
                  {"classes": cb, "p99_ms": p99, "run": os.path.basename(other)})
        acc_rate = metrics.get("accepted_rate")
        rep.check("tenant_a_limited", "tenant-a: accepted rate within 10% of 1000/s, the rest throttled",
                  acc_rate is not None and 900 <= acc_rate <= 1100 and ((metrics.get("measured") or {}).get("classes") or {}).get("throttled", 0) > 0,
                  {"accepted_rate": acc_rate, "classes": (metrics.get("measured") or {}).get("classes")})
        rep.check("zero_loss_both", "accounting zero loss for each tenant", acc.get("zero_loss") is True and accb.get("zero_loss") is True,
                  {"tenant-a": acc.get("zero_loss"), "tenant-b": accb.get("zero_loss")})
    else:
        raise SystemExit("unknown scenario " + scenario)

    rep.r["pass"] = all(c["pass"] for c in rep.r["checks"])
    sys.stdout.write(json.dumps(rep.r, indent=2) + "\n")
    return 0 if rep.r["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
