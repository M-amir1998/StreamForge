#!/usr/bin/env python3
"""Independent event-time oracle for system runs (failure studies D and G).

It recomputes every tumbling window from the events the load client sent
(results/<run>/events.jsonl, written by `streamforge load -events`) and
compares the result with the windows the pipeline produced, as returned by
the query API (`streamforge query windows -all`, one JSON page per line), for
the state store and for the analytics projection.

It shares no code with the Go implementation. What it encodes, from the
documented rules (docs/architecture), is:

  - an event counts once per event ID (inbox deduplication); duplicates are
    exact resends;
  - aggregation key = event type + "|" + entity, with the entity per type:
    device_id, service + route, warehouse + ":" + sku, host;
  - metrics per type: temperature_c (the workload sends Celsius only),
    latency_ms and server_error (status >= 500), quantity, cpu_pct, mem_pct
    and unhealthy (not healthy); values are exact in micro-units because the
    workload rounds them to 1e-3;
  - window start = floor(event time / size) * size since the Unix epoch;
  - events of kind "late" are generated far behind the stream and must not
    reach any window (they are dead-lettered);
  - after end of input every window is final, with revision = count + 1.

Exit status 0 only when both backends match exactly and nothing is missing
or extra. Standard library only.
"""
import argparse
import json
import sys
from decimal import Decimal, ROUND_HALF_EVEN

MICRO = Decimal(1000000)


def epoch_us(ts):
    """RFC 3339 UTC ('...Z', up to 9 fractional digits) -> integer microseconds."""
    if not ts.endswith("Z"):
        raise ValueError("timestamp not in UTC: " + ts)
    body = ts[:-1]
    frac = ""
    if "." in body:
        body, frac = body.split(".")
    date, clock = body.split("T")
    y, mo, d = (int(x) for x in date.split("-"))
    h, mi, s = (int(x) for x in clock.split(":"))
    # days from civil (proleptic Gregorian), Howard Hinnant's algorithm
    y -= mo <= 2
    era = (y if y >= 0 else y - 399) // 400
    yoe = y - era * 400
    doy = (153 * (mo + (-3 if mo > 2 else 9)) + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    days = era * 146097 + doe - 719468
    us = int((frac + "000000")[:6]) if frac else 0
    return ((days * 86400 + h * 3600 + mi * 60 + s) * 1000000) + us


def micro(value):
    """A JSON number or decimal string -> micro-units (exact for <= 6 places)."""
    q = (Decimal(str(value)) * MICRO).quantize(Decimal(1), rounding=ROUND_HALF_EVEN)
    return int(q)


def metrics(event_type, p):
    if event_type == "device.temperature":
        if p.get("unit", "C") != "C":
            raise ValueError("oracle handles Celsius readings only")
        out = [("temperature_c", p["value"])]
        if "battery_pct" in p:
            out.append(("battery_pct", p["battery_pct"]))
        return p["device_id"], out
    if event_type == "http.request":
        return p["service"] + p["route"], [("latency_ms", p["latency_ms"]), ("server_error", 1 if p["status"] >= 500 else 0)]
    if event_type == "inventory.level":
        return p["warehouse"] + ":" + p["sku"], [("quantity", p["quantity"])]
    if event_type == "infra.health":
        return p["host"], [("cpu_pct", p["cpu_pct"]), ("mem_pct", p["mem_pct"]), ("unhealthy", 0 if p["healthy"] else 1)]
    raise ValueError("unknown event type " + event_type)


def expected(events_path, size_us, tenant):
    seen = {}
    stats = {"lines": 0, "accepted_lines": 0, "unique_accepted": 0, "duplicate_lines": 0, "late_unique": 0,
             "not_accepted_lines": 0, "other_tenant_lines": 0, "conflicting_resends": 0}
    with open(events_path, encoding="utf-8") as f:
        for line in f:
            stats["lines"] += 1
            e = json.loads(line)
            if e["tenant"] != tenant:
                stats["other_tenant_lines"] += 1
                continue
            if e["outcome"] != "accepted":
                stats["not_accepted_lines"] += 1
                continue
            stats["accepted_lines"] += 1
            ev = e["event"]
            prev = seen.get(ev["event_id"])
            if prev is not None:
                stats["duplicate_lines"] += 1
                if prev[1] != ev:
                    stats["conflicting_resends"] += 1
                continue
            seen[ev["event_id"]] = (e["kind"], ev)
    windows = {}
    for kind, ev in seen.values():
        stats["unique_accepted"] += 1
        if kind == "late":
            stats["late_unique"] += 1
            continue
        entity, ms = metrics(ev["event_type"], ev["payload"])
        t = epoch_us(ev["event_time"])
        start = (t // size_us) * size_us
        for name, value in ms:
            k = (ev["event_type"] + "|" + entity, name, start)
            v = micro(value)
            w = windows.get(k)
            if w is None:
                windows[k] = {"count": 1, "sum": v, "min": v, "max": v}
            else:
                w["count"] += 1
                w["sum"] += v
                w["min"] = min(w["min"], v)
                w["max"] = max(w["max"], v)
    return windows, stats


def observed(pages_path, size_us):
    out = {}
    with open(pages_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            for r in json.loads(line)["data"]:
                if r["window_size_ms"] * 1000 != size_us:
                    raise ValueError("window size %s ms, expected %d us" % (r["window_size_ms"], size_us))
                k = (r["aggregation_key"], r["metric"], epoch_us(r["window_start"]))
                if k in out:
                    raise ValueError("window listed twice: %r" % (k,))
                out[k] = {"count": r["count"], "sum": micro(r["sum"]), "min": micro(r["min"]), "max": micro(r["max"]),
                          "status": r["status"], "revision": r["revision"]}
    return out


def compare(exp, obs, require_final):
    res = {"expected_windows": len(exp), "observed_windows": len(obs), "matching": 0, "mismatched": 0,
           "missing": 0, "extra": 0, "not_final": 0, "bad_revision": 0, "examples": []}

    def example(kind, k, e, o):
        if len(res["examples"]) < 10:
            res["examples"].append({"problem": kind, "key": k[0], "metric": k[1], "window_start_us": k[2],
                                    "expected": e, "observed": o})

    for k, e in exp.items():
        o = obs.get(k)
        if o is None:
            res["missing"] += 1
            example("missing", k, e, None)
            continue
        if any(o[f] != e[f] for f in ("count", "sum", "min", "max")):
            res["mismatched"] += 1
            example("values", k, e, o)
            continue
        if require_final and o["status"] != "final":
            res["not_final"] += 1
            example("not_final", k, e, o)
            continue
        if require_final and o["revision"] != e["count"] + 1:
            res["bad_revision"] += 1
            example("revision", k, e, o)
            continue
        res["matching"] += 1
    for k, o in obs.items():
        if k not in exp:
            res["extra"] += 1
            example("extra", k, None, o)
    res["exact"] = (res["matching"] == len(exp) and res["extra"] == 0)
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--events", required=True)
    ap.add_argument("--tenant", required=True)
    ap.add_argument("--window-seconds", type=int, required=True, help="tumbling window size")
    ap.add_argument("--state", help="query pages, backend=state")
    ap.add_argument("--projection", help="query pages, backend=projection")
    ap.add_argument("--accounting", help="reconciliation.json of the run (checks processed and dead-lettered counts)")
    ap.add_argument("--require-final", action="store_true", help="every window final with revision = count + 1")
    a = ap.parse_args()
    size_us = a.window_seconds * 1000000
    exp, stats = expected(a.events, size_us, a.tenant)
    report = {"oracle": "scripts/bench/oracle.py", "tenant": a.tenant, "window_seconds": a.window_seconds,
              "input": stats, "windows": {}}
    ok = stats["conflicting_resends"] == 0 and stats["not_accepted_lines"] == 0
    for name, path in (("state", a.state), ("projection", a.projection)):
        if path:
            r = compare(exp, observed(path, size_us), a.require_final)
            report["windows"][name] = r
            ok = ok and r["exact"] and (not a.require_final or (r["not_final"] == 0 and r["bad_revision"] == 0))
    if a.accounting:
        with open(a.accounting, encoding="utf-8") as f:
            acc = json.load(f)
        classes = acc.get("classes", {})
        want_processed = stats["unique_accepted"] - stats["late_unique"]
        got_processed, got_dead = classes.get("processed", 0), classes.get("dead_lettered", 0)
        report["accounting"] = {"expected_processed": want_processed, "processed": got_processed,
                                "expected_dead_lettered": stats["late_unique"], "dead_lettered": got_dead,
                                "settled": acc.get("settled"), "zero_loss": acc.get("zero_loss")}
        ok = ok and got_processed == want_processed and got_dead == stats["late_unique"] and acc.get("zero_loss") is True
    report["pass"] = ok
    sys.stdout.write(json.dumps(report, indent=2) + "\n")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
