#!/usr/bin/env python3
"""Tests of scripts/bench/oracle.py: python scripts/bench/oracle_test.py"""
import json
import os
import random
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import oracle  # noqa: E402


def line(kind, eid, t, qty, outcome="accepted", tenant="tenant-a"):
    return json.dumps({"tenant": tenant, "kind": kind, "outcome": outcome, "event": {
        "event_id": eid, "source_id": "src-0", "event_type": "inventory.level", "schema_version": 1, "event_time": t,
        "payload": {"sku": "sku-1", "warehouse": "wh-1", "quantity": qty}}})


def page(rows):
    return json.dumps({"data": rows}) + "\n"


def row(start, count, s, lo, hi, status="final", revision=None):
    return {"aggregation_key": "inventory.level|wh-1:sku-1", "metric": "quantity", "window_start": start,
            "window_size_ms": 10000, "count": count, "sum": s, "min": lo, "max": hi, "status": status,
            "revision": count + 1 if revision is None else revision}


class OracleTest(unittest.TestCase):
    def test_epoch_matches_datetime(self):
        rnd = random.Random(1)
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        for _ in range(2000):
            dt = epoch + timedelta(microseconds=rnd.randrange(-3 * 10**16, 3 * 10**16))
            ts = dt.strftime("%Y-%m-%dT%H:%M:%S.%f") + "123Z"  # nanoseconds are truncated
            want = (dt - epoch) // timedelta(microseconds=1)
            self.assertEqual(oracle.epoch_us(ts), want, ts)
        self.assertEqual(oracle.epoch_us("1970-01-01T00:00:00Z"), 0)
        self.assertEqual(oracle.epoch_us("1969-12-31T23:59:59.5Z"), -500000)

    def test_window_floor_and_micro(self):
        self.assertEqual((-1 // 10) * 10, -10)  # floor, also before 1970
        self.assertEqual(oracle.micro(12.345), 12345000)
        self.assertEqual(oracle.micro("0.000001"), 1)

    def run_oracle(self, events, state_rows, accounting=None):
        d = tempfile.mkdtemp()
        ev, st = os.path.join(d, "events.jsonl"), os.path.join(d, "state.jsonl")
        with open(ev, "w", encoding="utf-8") as f:
            f.write("\n".join(events) + "\n")
        with open(st, "w", encoding="utf-8") as f:
            f.write(page(state_rows))
        exp, stats = oracle.expected(ev, 10 * 1000000, "tenant-a")
        return oracle.compare(exp, oracle.observed(st, 10 * 1000000), True), stats

    def test_dedupe_late_and_exact_match(self):
        events = [line("normal", "e1", "2026-12-05T10:00:01Z", 5),
                  line("duplicate", "e1", "2026-12-05T10:00:01Z", 5),
                  line("normal", "e2", "2026-12-05T10:00:09.999999Z", 7),
                  line("normal", "e3", "2026-12-05T10:00:10Z", 1),
                  line("late", "e4", "2026-12-05T09:50:00Z", 100),
                  line("normal", "e5", "2026-12-05T10:00:11Z", 3, tenant="tenant-b")]
        rows = [row("2026-12-05T10:00:00Z", 2, "12.000000", "5.000000", "7.000000"),
                row("2026-12-05T10:00:10Z", 1, "1.000000", "1.000000", "1.000000")]
        r, stats = self.run_oracle(events, rows)
        self.assertTrue(r["exact"], r)
        self.assertEqual((stats["unique_accepted"], stats["late_unique"], stats["duplicate_lines"]), (4, 1, 1))

    def test_detects_double_count_missing_extra_and_revision(self):
        events = [line("normal", "e1", "2026-12-05T10:00:01Z", 5), line("normal", "e2", "2026-12-05T10:00:21Z", 2)]
        cases = {
            "values": [row("2026-12-05T10:00:00Z", 2, "10.000000", "5.000000", "5.000000"),
                       row("2026-12-05T10:00:20Z", 1, "2.000000", "2.000000", "2.000000")],
            "missing": [row("2026-12-05T10:00:00Z", 1, "5.000000", "5.000000", "5.000000")],
            "extra": [row("2026-12-05T10:00:00Z", 1, "5.000000", "5.000000", "5.000000"),
                      row("2026-12-05T10:00:20Z", 1, "2.000000", "2.000000", "2.000000"),
                      row("2026-12-05T09:50:00Z", 1, "100.000000", "100.000000", "100.000000")],
            "revision": [row("2026-12-05T10:00:00Z", 1, "5.000000", "5.000000", "5.000000", revision=1),
                         row("2026-12-05T10:00:20Z", 1, "2.000000", "2.000000", "2.000000")],
            "not_final": [row("2026-12-05T10:00:00Z", 1, "5.000000", "5.000000", "5.000000", status="provisional"),
                          row("2026-12-05T10:00:20Z", 1, "2.000000", "2.000000", "2.000000")],
        }
        for problem, rows in cases.items():
            r, _ = self.run_oracle(events, rows)
            self.assertFalse(r["exact"] and r["not_final"] == 0 and r["bad_revision"] == 0, problem)
            self.assertEqual(r["examples"][0]["problem"], problem)


if __name__ == "__main__":
    unittest.main()
