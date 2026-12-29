"""Tests for etcd_parity.py: what it reads from a run, which runs count, and
what the pairs say of the milestone."""
import argparse
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import etcd_parity as parity


def times(count, mean_ms, p50_ms, p99_ms):
    return {"count": count, "mean_ns": int(mean_ms * 1e6), "p50_ns": int(p50_ms * 1e6), "p99_ns": int(p99_ms * 1e6)}


def bench(kind, wrap, **achieved):
    """A report of 6,000 operations in 10 s from 30 callers."""
    outcomes = {"offered": 6000, "completed": 6000, "refused": 0, "unknown": 0, "wall_ns": 10 * 10**9}
    return {
        "schedule": {"callers": 30},
        "achieved": outcomes | achieved,
        "paths": {"put": {"service": wrap(times(3000, 50, 5, 9))}, kind: {"service": wrap(times(3000, 50, 7, 12))}},
    }


WINDOW = {"opened_unix_ns": 100 * 10**9, "closed_unix_ns": 110 * 10**9, "service": times(6000, 50, 6, 11)}


def run(pair, side, ops=1000.0, load="mixed", callers=30, p50=5.0):
    return {
        "name": f"{pair}-{load}-{callers}-{side}", "pair": pair, "side": side, "load": load, "callers": callers,
        "ops_per_s": ops, "p50_ms": p50, "p99_ms": 2 * p50, "server_cores": 2.0, "server_busy": 0.9,
        "client_busy": 0.5, "problems": [],
    }


def facts(loads=("mixed", "writes"), callers=(1, 30, 120), pairs=3, **changed):
    # As the file gives it back: the plan's entries are lists.
    plan = [list(entry) for entry in parity.schedule(loads, callers, pairs)]
    return {"etcd": "3.7.5", "commit": "abc", "profile": "replay", "cpu": "a CPU", "server_cpus": "0-2",
            "client_cpus": "3", "seconds": 60, "filesystem": "ext4", "plan": plan} | changed


def reading(of, ratio=1.0, single=1.0, latency=1.0):
    """Every run of the plan, TupleSky at these ratios of etcd."""
    runs = []
    for pair, load, callers, side in of["plan"]:
        ours = side == "tuplesky"
        ops = 1000 * (single if callers == 1 else ratio) if ours else 1000
        runs.append(run(pair, side, ops, load, callers, 5 * latency if ours and callers == 1 else 5))
    return runs


class Reading(unittest.TestCase):
    def test_both_benches_reports_read_the_same(self):
        ours = parity.read_bench(bench("contended-transaction", lambda p: p), WINDOW)
        theirs = parity.read_bench(bench("compare-and-swap", lambda p: {"observed": p}), WINDOW)
        self.assertEqual(ours, theirs)
        self.assertEqual(ours["ops_per_s"], 600)
        self.assertEqual(set(ours["paths"]), {"put", "contended"})
        self.assertEqual(ours["not_completed"], 0)
        # 6,000 operations of 50 ms over 10 s are 30 in flight.
        self.assertAlmostEqual(ours["busy_callers"], 30)

    def test_a_runs_median_is_its_operations_not_its_kinds(self):
        # The kinds' medians are 5 and 7 ms, and only the client saw them all.
        window = WINDOW | {"service": times(6000, 50, 9, 11)}
        self.assertEqual(parity.read_bench(bench("get", lambda p: p), window)["p50_ms"], 9)

    def test_every_operation_that_did_not_complete_is_counted(self):
        for changed, count in (({"offered": 6001}, 1), ({"refused": 2, "offered": 6002}, 2),
                               ({"unknown": 1, "offered": 6003}, 3), ({"unknown": 1}, 1)):
            with self.subTest(changed):
                report = bench("get", lambda p: p, **changed)
                self.assertEqual(parity.read_bench(report, WINDOW)["not_completed"], count)

    def test_an_absent_distribution_is_left_out(self):
        report = bench("get", lambda p: {"observed": p})
        report["paths"]["scan"] = {"service": {"absent": "no samples"}}
        self.assertEqual(set(parity.read_bench(report, WINDOW)["paths"]), {"put", "get"})


class Cpu(unittest.TestCase):
    @staticmethod
    def sample(t, servers, client_idle):
        # CPU 0 is the servers' and full, 3 the client's, and 4 nobody's and idle.
        return {"t": t, "servers": {"7": servers}, "cpus": {"0": [t, 0.0], "3": [t, client_idle], "4": [t, t]}}

    def test_the_cpu_is_read_over_the_measured_window_alone(self):
        # The warm-up, up to t = 10, burns 50 s of server CPU and none of the client's.
        samples = [self.sample(0, 0, 0), self.sample(5, 50, 5), self.sample(10, 50, 10), self.sample(15, 60, 14),
                   self.sample(20, 70, 18)]
        cpu = parity.read_cpu(samples, 9.9, 20.1, [0], [3])
        self.assertAlmostEqual(cpu["server_cores"], 2.0)
        self.assertAlmostEqual(cpu["client_busy"], 0.2)
        self.assertAlmostEqual(cpu["server_busy"], 1.0)
        # Then the client sorts its samples: its CPU is full, the servers' idle.
        after = [self.sample(21, 70, 18), self.sample(25, 70, 18)]
        self.assertEqual(parity.read_cpu(samples + after, 9.9, 20.1, [0], [3]), cpu)

    def test_a_window_with_fewer_than_two_samples_is_refused(self):
        samples = [self.sample(0, 0, 0), self.sample(5, 0, 0), self.sample(9, 0, 0)]
        with self.assertRaises(ValueError):
            parity.read_cpu(samples, 4, 8, [0], [3])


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
    def state(self, of, runs):
        return parity.verdict(of, parity.cells(parity.planned(of, runs)))["state"]

    def test_the_states(self):
        full = facts()
        for ratio, state in ((1.01, "met"), (0.8, "checkpoint"), (0.6, "below")):
            self.assertEqual(self.state(full, reading(full, ratio)), state)

    def test_latency_at_one_caller_is_part_of_the_target(self):
        self.assertEqual(self.state(facts(), reading(facts(), ratio=1.1, latency=1.3)), "checkpoint")

    def test_throughput_at_one_caller_is_not(self):
        self.assertEqual(self.state(facts(), reading(facts(), ratio=1.1, single=0.5)), "met")

    def test_the_lowest_cell_decides(self):
        runs = reading(facts(), ratio=1.2)
        for one in runs:
            if (one["load"], one["callers"], one["side"]) == ("writes", 120, "tuplesky"):
                one["ops_per_s"] = 500
        self.assertEqual(self.state(facts(), runs), "below")

    def test_less_than_the_milestone_asks_for_has_no_verdict(self):
        for less in (facts(pairs=1, seconds=10), facts(pairs=2), facts(seconds=59), facts(loads=["mixed"]),
                     facts(callers=[30, 120]), facts(callers=[1, 30]), facts(profile="strict"),
                     facts(filesystem="tmpfs"), facts(filesystem=parity.NO_FILESYSTEM)):
            with self.subTest(parity.shortfalls(less)):
                self.assertEqual(len(parity.shortfalls(less)), 2 if less["seconds"] == 10 else 1)
                self.assertEqual(self.state(less, reading(less, ratio=2)), "partial")

    def test_pairs_that_do_not_alternate_have_no_verdict(self):
        fixed = facts()
        fixed["plan"].sort(key=lambda entry: (entry[0], entry[3]))
        self.assertEqual(self.state(fixed, reading(fixed, ratio=2)), "partial")

    def test_more_than_the_milestone_asks_for_decides_nothing_more(self):
        more = facts(callers=[1, 10, 30, 120], pairs=4)
        runs = reading(more, ratio=1.2)
        for one in runs:
            if one["callers"] == 10 and one["side"] == "tuplesky":
                one["ops_per_s"] = 500
        self.assertEqual(self.state(more, runs), "met")

    def test_a_run_that_does_not_count_leaves_no_verdict(self):
        runs = reading(facts(), ratio=1.2)
        runs[0]["problems"] = ["the client CPUs were 95% busy"]
        self.assertEqual(self.state(facts(), runs), "incomplete")

    def test_whatever_left_no_record_leaves_no_verdict(self):
        runs = reading(facts(), ratio=1.2)
        for what, kept in {
            "a run": runs[1:],
            "a whole pair": [r for r in runs if (r["pair"], r["load"], r["callers"]) != (3, "mixed", 30)],
            "a whole load": [r for r in runs if r["load"] == "mixed"],
        }.items():
            with self.subTest(what):
                self.assertEqual(self.state(facts(), kept), "incomplete")

    def test_ratios_are_taken_pair_by_pair(self):
        # The machine doubled in speed between the pairs; the ratio did not move.
        runs = [run(1, "tuplesky", 500), run(1, "etcd", 1000), run(2, "tuplesky", 1000), run(2, "etcd", 2000)]
        cell = parity.cells(runs)[0]
        self.assertEqual(cell["ratio"], 0.5)
        self.assertEqual(cell["ratio_range"], [0.5, 0.5])


# Stands for coord-harness: notes how it was called, and on `up` leaves what
# the script waits for.
HARNESS = """#!/bin/sh
echo "$1 single=${COORD_HARNESS_SINGLE_THREAD-unset} args=$*" >> "$PARITY_TEST_CALLS"
if [ "$1" = up ]; then
  for i in 1 2 3 4 5; do mkdir -p "$3/n$i"; echo phase=live > "$3/n$i/coordd.log"; done
  : > "$3/harness.pids"
fi
"""


class Provisioning(unittest.TestCase):
    def test_the_arguments_choose_the_runtime_whatever_the_environment_says(self):
        for runtime in parity.RUNTIMES:
            with self.subTest(runtime), tempfile.TemporaryDirectory() as tmp:
                tmp = Path(tmp)
                (tmp / "state").mkdir()
                (tmp / "coord-harness").write_text(HARNESS)
                (tmp / "coord-harness").chmod(0o755)
                args = argparse.Namespace(bin=tmp, profile="replay", runtime=runtime, server_cpus="0")
                exported = {"COORD_HARNESS_SINGLE_THREAD": "true", "PARITY_TEST_CALLS": str(tmp / "calls")}
                side = parity.TupleSky(args, tmp / "state", tmp)
                with mock.patch.dict(os.environ, exported):
                    side.up()
                side.down()
                calls = (tmp / "calls").read_text().splitlines()
                self.assertEqual([call.split()[:2] for call in calls],
                                 [["provision", "single=unset"], ["up", "single=unset"]])
                for call in calls:
                    self.assertEqual("--single-thread" in call, runtime == "single")


class Schedule(unittest.TestCase):
    def test_pairs_alternate_which_side_goes_first(self):
        order = list(parity.schedule(["mixed"], [30], 2))
        self.assertEqual([side for *_, side in order], ["tuplesky", "etcd", "etcd", "tuplesky"])

    def test_cpus_are_named_as_taskset_names_them(self):
        self.assertEqual(parity.parse_cpus("0-2,5"), [0, 1, 2, 5])

    def test_a_load_or_caller_count_named_twice_is_refused(self):
        for repeated in (["--callers", "30,1,30"], ["--loads", "mixed,mixed"]):
            errors = io.StringIO()
            with self.subTest(repeated), contextlib.redirect_stderr(errors), self.assertRaises(SystemExit):
                parity.main(["run", "/nowhere", "--etcd-bin", "/nowhere", *repeated])
            self.assertIn("names a value twice", errors.getvalue())

    def test_a_shared_cpu_is_refused(self):
        with tempfile.TemporaryDirectory() as out, self.assertRaisesRegex(SystemExit, "must not share"):
            parity.main(["run", f"{out}/r", "--etcd-bin", out, "--server-cpus", "0-3", "--client-cpus", "3"])


class Summary(unittest.TestCase):
    def summarize(self, of, runs):
        with tempfile.TemporaryDirectory() as out, contextlib.redirect_stdout(io.StringIO()), \
                mock.patch.dict("os.environ"):
            os.environ.pop("GITHUB_STEP_SUMMARY", None)
            directory = Path(out)
            (directory / "runs").mkdir()
            (directory / "facts.json").write_text(json.dumps(of))
            for index, one in enumerate(runs):
                (directory / "runs" / f"{index:03}.json").write_text(json.dumps(one))
            code = parity.summarize(directory)
            return code, (directory / "summary.md").read_text()

    def test_a_low_ratio_is_reported_and_does_not_fail(self):
        code, text = self.summarize(facts(), reading(facts(), ratio=0.5))
        self.assertEqual(code, 0)
        self.assertIn("Below the 0.75x checkpoint", text)
        self.assertIn("Lowest throughput ratio past one caller: 0.50x", text)
        self.assertIn("| mixed | 30 | 3 of 3 | 0.50x (0.50–0.50) | 500 / 1,000 |", text)

    def test_a_short_run_shows_its_ratios_and_no_verdict(self):
        smoke = facts(pairs=1, seconds=10)
        code, text = self.summarize(smoke, reading(smoke, ratio=0.5))
        self.assertEqual(code, 0)
        self.assertIn("Not a reading of the milestone", text)
        self.assertIn("- 10 s a run, not 60", text)
        self.assertIn("| mixed | 30 | 1 of 1 | 0.50x (0.50–0.50) | 500 / 1,000 |", text)
        self.assertNotIn("checkpoint", text)
        self.assertNotIn("target", text)

    def test_a_failed_run_fails_and_is_named(self):
        runs = reading(facts())
        failed = {k: runs[0][k] for k in ("name", "pair", "side", "load", "callers")} | {"problems": ["failed: gone"]}
        code, text = self.summarize(facts(), [failed] + runs[1:])
        self.assertEqual(code, 1)
        self.assertIn("- 1-mixed-1-tuplesky: failed: gone", text)
        self.assertIn("No verdict", text)

    def test_a_run_with_no_record_fails_and_is_named(self):
        code, text = self.summarize(facts(), reading(facts())[1:])
        self.assertEqual(code, 1)
        self.assertIn("- 1-mixed-1-tuplesky: it left no record", text)

    def test_a_second_record_does_not_hide_a_failed_one(self):
        runs = reading(facts())
        failed = runs[0] | {"problems": ["the client CPUs were 95% busy"]}
        code, text = self.summarize(facts(), [failed] + runs)
        self.assertEqual(code, 1)
        self.assertIn("- 1-mixed-1-tuplesky: the client CPUs were 95% busy; it left more than one record", text)


if __name__ == "__main__":
    unittest.main()
