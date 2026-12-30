"""Tests for check_traces.py (task-d135): the counters it reads, the table it
takes and how it splits the work. The traces themselves are checked by the
trace job."""
from __future__ import annotations

import contextlib
import io
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest import mock

import check_traces as ct

ROW = {"row": 22, "steps": 120, "pr": [1], "weekly": [1, 7], "fired": ["gate_crashes"]}
MUTANT = {"name": "m", "what": "w", "file": "f.rs", "old": "a", "new": "b", "row": 22, "steps": 120, "seed": 1}


def errors(table: dict) -> list[str]:
    """table_errors over a fixture repository holding f.rs, whose text has
    MUTANT's ``old`` once (Astra on #456, round 8: not the real table)."""
    with tempfile.TemporaryDirectory() as root, mock.patch.object(ct, "ROOT", Path(root)):
        (Path(root) / "f.rs").write_text("a\n", encoding="utf-8")
        return ct.table_errors(table)


class CounterTests(unittest.TestCase):
    def test_the_stats_counters_are_read(self):
        found = ct.parse_stats("Stats { executed: 12, gate_crashes: 1, probe_rounds: None, gone_on_nothing: false }")
        self.assertEqual(found, {"executed": 12, "gate_crashes": 1})

    def test_faults_are_read_as_they_stopped(self):
        end = {"crashes": 9, "stats": "Stats { crashes: 9 }", "faults": "Stats { crashes: 2, gate_crashes: 1 }"}
        self.assertEqual(ct.fault_counters(end), {"crashes": 2, "gate_crashes": 1})
        self.assertEqual(ct.quiet(ROW, ct.fault_counters(end)), [])

    def test_healing_alone_fires_nothing(self):
        # Healing restarts every node: crashes and campaigns at the end,
        # none as the faults stopped (Astra on #456).
        row = {**ROW, "fired": ["crashes", "campaigns", "collector_restarts"]}
        end = {"crashes": 3, "campaigns": 2, "healed": True,
               "stats": "Stats { crashes: 3, campaigns: 2, collector_restarts: 0 }",
               "faults": "Stats { crashes: 0, campaigns: 0, collector_restarts: 0 }"}
        self.assertEqual(ct.quiet(row, ct.fault_counters(end)), ["crashes", "campaigns", "collector_restarts"])

    def test_a_trace_without_its_faults_fires_nothing(self):
        self.assertEqual(ct.quiet(ROW, ct.fault_counters({"stats": "Stats { gate_crashes: 1 }"})), ["gate_crashes"])


class TableTests(unittest.TestCase):
    def test_the_repository_table_is_sound(self):
        for sim in ct.SIMS.values():
            with self.subTest(sim.table.name):
                self.assertEqual(ct.table_errors(tomllib.loads(sim.table.read_text(encoding="utf-8"))), [])

    def test_a_sound_table(self):
        self.assertEqual(errors({"row": [ROW], "mutant": [MUTANT]}), [])

    def test_a_row_twice(self):
        self.assertIn("row 22 is listed twice", errors({"row": [ROW, ROW]}))

    def test_a_pr_seed_must_run_weekly_too(self):
        found = errors({"row": [{**ROW, "pr": [3]}]})
        self.assertIn("row 22: every pr seed must be a weekly seed too", found)

    def test_a_row_must_name_its_counters(self):
        self.assertIn("row 22: fired must name the counters that show its faults", errors({"row": [{**ROW, "fired": []}]}))

    def test_a_mutant_must_change_something(self):
        self.assertIn("mutant m: old and new are the same", errors({"row": [], "mutant": [{**MUTANT, "new": MUTANT["old"]}]}))

    def test_a_mutant_twice(self):
        self.assertIn("mutant m is listed twice", errors({"row": [], "mutant": [MUTANT, MUTANT]}))

    def test_a_mutant_needs_its_file(self):
        self.assertIn("mutant m: no file no/such.rs", errors({"row": [], "mutant": [{**MUTANT, "file": "no/such.rs"}]}))

    def test_a_mutant_text_must_occur_once(self):
        found = errors({"row": [], "mutant": [{**MUTANT, "old": "no such text anywhere"}]})
        self.assertIn("mutant m: its text occurs 0 times in f.rs, not once", found)

    def test_a_mutant_needs_its_row(self):
        broken = dict(MUTANT)
        del broken["row"]
        self.assertIn("mutant m: no row", errors({"row": [], "mutant": [broken]}))


class ShardTests(unittest.TestCase):
    def test_the_shards_cover_every_trace_once(self):
        table = {"row": [ROW, {**ROW, "row": 23, "weekly": [1, 4, 5]}]}
        every = ct.units(table, "weekly", None)
        self.assertEqual(len(every), 5)
        parts = [ct.shard_of(every, f"{k}/3") for k in (1, 2, 3)]
        self.assertEqual(sorted((r["row"], s) for p in parts for r, s, _ in p), sorted((r["row"], s) for r, s, _ in every))

    def test_only_keeps_the_rows_named(self):
        table = {"row": [ROW, {**ROW, "row": 23}]}
        self.assertEqual([r["row"] for r, *_ in ct.units(table, "pr", [23])], [23])

    def test_every_seed_runs_at_each_number_of_voters(self):
        found = [(s, n) for _, s, n in ct.units({"row": [ROW]}, "weekly", None, (3, 5))]
        self.assertEqual(found, [(1, 3), (1, 5), (7, 3), (7, 5)])

    def test_a_shard_out_of_range(self):
        with self.assertRaises(ValueError):
            ct.shard_of([1, 2], "3/2")

    def test_a_shard_is_read_as_numbers(self):
        self.assertEqual(ct.parse_shard("02/2"), (2, 2))



class VerdictTests(unittest.TestCase):
    """Only a search that ended refuses a trace (Astra on #456, round 6)."""

    HEALED = {"healed": True, "faults": "Stats { gate_crashes: 1 }"}

    def verdict(self, outcome: str, end: dict | None = None) -> str:
        out = io.StringIO()
        replay = mock.Mock(return_value=(outcome, ""))
        with tempfile.TemporaryDirectory() as work, \
                mock.patch.object(ct, "simulate", return_value=None), \
                mock.patch.object(ct, "replay", replay), \
                mock.patch.object(ct.sim_trace, "Trace", return_value=mock.Mock(end=self.HEALED if end is None else end)), \
                contextlib.redirect_stdout(out):
            ok = ct.check_row(ct.SIMS["protocol"], ROW, 1, 3, 1, Path(work))
        self.replayed = replay.called
        self.assertEqual(ok, outcome == "behaviour" and end is None)
        return out.getvalue()

    def test_a_behaviour_passes(self):
        self.assertIn("ok: row 22 seed 1: a behaviour of the model, healed, gate_crashes 1", self.verdict("behaviour"))

    def test_a_run_that_did_not_heal_fails_before_the_search(self):
        said = self.verdict("behaviour", {"faults": "Stats { gate_crashes: 1 }"})
        self.assertIn("the run did not heal", said)
        self.assertFalse(self.replayed)

    def test_a_quiet_run_fails_before_the_search(self):
        said = self.verdict("behaviour", {"healed": True, "faults": "Stats { gate_crashes: 0 }"})
        self.assertIn("its faults did not fire (gate_crashes 0)", said)
        self.assertFalse(self.replayed)

    def test_a_timeout_is_inconclusive(self):
        said = self.verdict("timeout")
        self.assertIn("timeout, inconclusive", said)
        self.assertNotIn("not a behaviour", said)

    def test_a_refusal_is_not_a_behaviour(self):
        self.assertIn("refused, not a behaviour of the model", self.verdict("refused"))

    def test_an_error_is_inconclusive(self):
        self.assertIn("error, inconclusive", self.verdict("error"))


if __name__ == "__main__":
    unittest.main()
