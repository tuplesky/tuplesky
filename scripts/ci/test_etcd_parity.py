"""Tests for etcd_parity.py: what it reads from a run, which runs count, and
what the pairs say of the milestone."""
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

import etcd_parity as parity


def percentiles(count, mean_ms, p50_ms, p99_ms):
    return {"count": count, "mean_ns": int(mean_ms * 1e6), "p50_ns": int(p50_ms * 1e6), "p99_ns": int(p99_ms * 1e6)}


def bench(kind, wrap, completed=6000, wall_s=10, callers=30, refused=0, unknown=0, mean_ms=50.0):
    return {
        "schedule": {"callers": callers},
        "achieved": {"completed": completed, "refused": refused, "unknown": unknown, "wall_ns": int(wall_s * 1e9)},
        "paths": {
            "put": {"service": wrap(percentiles(completed // 2, mean_ms, 5.0, 9.0))},
            kind: {"service": wrap(percentiles(completed // 2, mean_ms, 7.0, 12.0))},
        },
    }


def run(pair, side, ops=1000.0, load="mixed", callers=30, p50=5.0, problems=()):
    return {
        "name": f"{pair}-{load}-{callers}-{side}", "pair": pair, "side": side, "load": load, "callers": callers,
        "ops_per_s": ops, "paths": {"put": {"p50_ms": p50, "p99_ms": 2 * p50}}, "server_cores": 2.0,
        "server_busy": 0.9, "client_busy": 0.5, "problems": list(problems),
    }


def reading(ratio=1.0, single=1.0, latency=1.0, pairs=3):
    runs = []
    for pair in range(1, pairs + 1):
        runs += [run(pair, "tuplesky", 1000 * ratio), run(pair, "etcd", 1000)]
        runs += [run(pair, "tuplesky", 1000 * single, callers=1, p50=5 * latency), run(pair, "etcd", 1000, callers=1)]
    return runs


FACTS = {"etcd": "3.7.5", "commit": "abc", "profile": "replay", "cpu": "a CPU", "server_cpus": "0-2",
         "client_cpus": "3", "seconds": 60, "filesystem": "ext4"}


class Reading(unittest.TestCase):
    def test_both_benches_reports_read_the_same(self):
        ours = parity.read_bench(bench("contended-transaction", lambda p: p))
        theirs = parity.read_bench(bench("compare-and-swap", lambda p: {"observed": p}))
        self.assertEqual(ours, theirs)
        self.assertEqual(ours["ops_per_s"], 600)
        self.assertEqual(set(ours["paths"]), {"put", "contended"})
        # 6,000 operations of 50 ms over 10 s are 30 in flight.
        self.assertAlmostEqual(ours["busy_callers"], 30)

    def test_an_absent_distribution_is_left_out(self):
        report = bench("get", lambda p: {"observed": p})
        report["paths"]["scan"] = {"service": {"absent": "no samples"}}
        self.assertEqual(set(parity.read_bench(report)["paths"]), {"put", "get"})

    def test_the_cpu_is_read_over_the_measured_window_alone(self):
        def sample(t, servers, client_idle):
            return {"t": t, "servers": {"7": servers}, "cpus": {"0": [t, 0.0], "3": [t, client_idle]}}
        # The warm-up, up to t = 10, burns 50 s of server CPU and none of the client's.
        samples = [sample(0, 0, 0), sample(5, 50, 5), sample(10, 50, 10), sample(15, 60, 14), sample(20, 70, 18)]
        cpu = parity.read_cpu(samples, 10, [3])
        self.assertAlmostEqual(cpu["server_cores"], 2.0)
        self.assertAlmostEqual(cpu["client_busy"], 0.2)
        self.assertAlmostEqual(cpu["server_busy"], 1.0)

    def test_a_window_with_no_sample_inside_is_refused(self):
        samples = [{"t": 0, "servers": {}, "cpus": {}}, {"t": 9, "servers": {}, "cpus": {}}]
        with self.assertRaises(ValueError):
            parity.read_cpu(samples, 1, [])


class WhatCounts(unittest.TestCase):
    GOOD = {"not_completed": 0, "busy_callers": 29.5, "callers": 30, "client_busy": 0.7, "wall_s": 60, "servers_lost": 0}

    def test_a_good_run_counts(self):
        self.assertEqual(parity.problems(self.GOOD, 60), [])

    def test_each_rule_alone_stops_a_run_from_counting(self):
        for change in ({"not_completed": 1}, {"busy_callers": 18}, {"client_busy": 0.95}, {"wall_s": 30},
                       {"servers_lost": 1}):
            with self.subTest(change):
                self.assertEqual(len(parity.problems(self.GOOD | change, 60)), 1)


class Verdict(unittest.TestCase):
    def state(self, runs):
        return parity.verdict(parity.cells(runs))["state"]

    def test_the_states(self):
        self.assertEqual(self.state(reading(ratio=1.01)), "met")
        self.assertEqual(self.state(reading(ratio=0.8)), "checkpoint")
        self.assertEqual(self.state(reading(ratio=0.6)), "below")

    def test_latency_at_one_caller_is_part_of_the_target(self):
        self.assertEqual(self.state(reading(ratio=1.1, latency=1.3)), "checkpoint")

    def test_throughput_at_one_caller_is_not(self):
        self.assertEqual(self.state(reading(ratio=1.1, single=0.5)), "met")

    def test_the_lowest_cell_decides(self):
        runs = reading(ratio=1.2)
        for pair in (1, 2, 3):
            runs += [run(pair, "tuplesky", 500, load="writes"), run(pair, "etcd", 1000, load="writes")]
        self.assertEqual(self.state(runs), "below")

    def test_a_pair_with_a_run_that_does_not_count_leaves_no_verdict(self):
        runs = reading(ratio=1.2)
        runs[0]["problems"] = ["the client CPUs were 95% busy"]
        table = parity.cells(runs)
        self.assertEqual([c["pairs"] for c in table], [3, 2])
        self.assertEqual(parity.verdict(table)["state"], "incomplete")

    def test_a_reading_with_no_single_caller_has_no_verdict(self):
        self.assertEqual(self.state([r for r in reading(ratio=1.2) if r["callers"] > 1]), "incomplete")

    def test_ratios_are_taken_pair_by_pair(self):
        # The machine doubled in speed between the pairs; the ratio did not move.
        runs = [run(1, "tuplesky", 500), run(1, "etcd", 1000), run(2, "tuplesky", 1000), run(2, "etcd", 2000)]
        cell = parity.cells(runs)[0]
        self.assertEqual(cell["ratio"], 0.5)
        self.assertEqual(cell["ratio_range"], [0.5, 0.5])


class Schedule(unittest.TestCase):
    def test_pairs_alternate_which_side_goes_first(self):
        order = list(parity.schedule(["mixed"], [30], 2))
        self.assertEqual([side for *_, side in order], ["tuplesky", "etcd", "etcd", "tuplesky"])

    def test_cpus_are_named_as_taskset_names_them(self):
        self.assertEqual(parity.parse_cpus("0-2,5"), [0, 1, 2, 5])

    def test_a_shared_cpu_is_refused(self):
        with tempfile.TemporaryDirectory() as out, self.assertRaisesRegex(SystemExit, "must not share"):
            parity.main(["run", f"{out}/r", "--etcd-bin", out, "--server-cpus", "0-3", "--client-cpus", "3"])


class Summary(unittest.TestCase):
    def summarize(self, runs):
        with tempfile.TemporaryDirectory() as out, contextlib.redirect_stdout(io.StringIO()):
            directory = Path(out)
            (directory / "runs").mkdir()
            (directory / "facts.json").write_text(json.dumps(FACTS))
            for index, one in enumerate(runs):
                (directory / "runs" / f"{index:03}.json").write_text(json.dumps(one))
            code = parity.summarize(directory)
            return code, (directory / "summary.md").read_text()

    def test_a_low_ratio_is_reported_and_does_not_fail(self):
        code, text = self.summarize(reading(ratio=0.5))
        self.assertEqual(code, 0)
        self.assertIn("Below the 0.75x checkpoint", text)
        self.assertIn("| mixed | 30 | 3 of 3 | 0.50x (0.50–0.50) | 500 / 1,000 |", text)

    def test_a_failed_run_fails_and_is_named(self):
        runs = reading()
        failed = {k: runs[0][k] for k in ("name", "pair", "side", "load", "callers")} | {"problems": ["failed: gone"]}
        code, text = self.summarize([failed] + runs[1:])
        self.assertEqual(code, 1)
        self.assertIn("- 1-mixed-30-tuplesky: failed: gone", text)
        self.assertIn("No verdict", text)

    def test_nothing_run_fails(self):
        self.assertEqual(self.summarize([])[0], 1)


if __name__ == "__main__":
    unittest.main()
