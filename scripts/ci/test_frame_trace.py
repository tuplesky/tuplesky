"""Tests for frame_trace.py (task-d184): what it reads of a trace, the module it
writes, and the traces it takes for no whole run. The traces themselves are
checked by the trace job."""
from __future__ import annotations

import contextlib
import io
import json
import shutil
import tempfile
import unittest
from pathlib import Path

import frame_trace as ft

HEAD = {"model": "FrameLog", "row": 1, "voters": 3, "seed": 1}
START = ft.START
TOOK = {"s": 1, "v": 1, "e": "durable", "o": {**START, "a": [1], "d": 1}, "m": [{"k": "accepted", "b": 0, "l": [1]}]}
BOOT = {"s": 2, "v": 1, "e": "boot", "o": {**START, "a": [1], "d": 1}, "m": []}
END = {"end": {"healed": True}}


class Checks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)

    def trace(self, *lines: dict) -> Path:
        path = self.work / "t.jsonl"
        path.write_text("".join(json.dumps(line) + "\n" for line in lines), encoding="utf-8")
        return path

    def check(self, *lines: dict) -> str:
        with contextlib.redirect_stdout(io.StringIO()):
            return ft.check(self.trace(*lines), None, 1)


class TraceTests(Checks):
    def test_what_bounds_the_model_is_read(self):
        report = {**TOOK, "m": [{"k": "report", "b": 7, "l": [1], "y": 0, "m": [[1, 4]]}]}
        trace = ft.Trace(self.trace(HEAD, TOOK, BOOT, report, END))
        self.assertEqual((trace.n, trace.commands, trace.max_ballot, trace.restarts), (3, 4, 7, 1))
        self.assertEqual(trace.end, {"healed": True})

    def test_the_module_holds_each_line(self):
        ft.write_run(ft.Trace(self.trace(HEAD, TOOK, BOOT, END)), self.work)
        module = (self.work / "FrameTraceRun.tla").read_text(encoding="utf-8")
        self.assertIn('m |-> {[k |-> "accepted", b |-> 0, l |-> <<1>>, y |-> 0, m |-> {}]}, r |-> FALSE', module)
        self.assertEqual(module.count("r |-> TRUE"), 1)
        self.assertIn("MaxRestarts = 1", (self.work / "FrameTraceRun.cfg").read_text(encoding="utf-8"))

    def test_the_ends_are_named_to_the_model(self):
        trace = ft.Trace(self.trace(HEAD, {"ending": 1}, TOOK, END))
        self.assertEqual((trace.ending, len(trace.lines)), ([1], 1))
        ft.write_run(trace, self.work)
        self.assertIn("TheEnds == {1}\n", (self.work / "FrameTraceRun.tla").read_text(encoding="utf-8"))

    def test_a_trace_cut_off_is_no_whole_run(self):
        self.assertEqual(self.check(HEAD, TOOK), "unsupported")

    def test_an_empty_run_is_not_checked(self):
        self.assertEqual(self.check(HEAD, END), "unsupported")

    def test_another_models_trace_is_not_checked(self):
        self.assertEqual(self.check({**HEAD, "model": "Recovery"}, TOOK, END), "unsupported")

    def test_a_line_after_the_counters_is_refused(self):
        self.assertEqual(self.check(HEAD, END, TOOK), "unsupported")


@unittest.skipUnless(shutil.which("tlc"), "needs tlc")
class ModelTests(Checks):
    LEADS = {"s": 0, "v": 0, "e": "request", "o": {**START, "a": [1]}, "m": [{"k": "frame", "b": 0, "l": [1]}]}

    def test_a_vote_for_what_was_proposed_is_a_behaviour(self):
        self.assertEqual(self.check(HEAD, self.LEADS, TOOK, END), "behaviour")

    def test_a_vote_for_what_nobody_proposed_is_refused(self):
        self.assertEqual(self.check(HEAD, TOOK, END), "refused")

    def test_nothing_is_proposed_after_the_end(self):
        more = {**self.LEADS, "o": {**START, "a": [1, 2]}, "m": [{"k": "frame", "b": 0, "l": [1, 2]}]}
        self.assertEqual(self.check(HEAD, self.LEADS, more, END), "behaviour")
        self.assertEqual(self.check(HEAD, {"ending": 2}, self.LEADS, more, END), "behaviour")
        self.assertEqual(self.check(HEAD, {"ending": 1}, self.LEADS, more, END), "refused")

    def test_a_vote_said_before_it_is_durable_is_refused(self):
        early = {**TOOK, "o": START}
        self.assertEqual(self.check(HEAD, self.LEADS, early, END), "refused")

    def test_an_empty_log_is_accepted_by_who_installed_it(self):
        nothing = [{"k": "accepted", "b": 1, "l": []}]
        installed = {"s": 3, "v": 0, "e": "frame", "o": {**self.PROMISED, "y": 1}, "m": nothing}
        self.assertEqual(self.check(HEAD, *self.BOUND, installed, END), "behaviour")
        promised = {**installed, "o": self.PROMISED}
        self.assertEqual(self.check(HEAD, *self.BOUND, promised, END), "refused")
        self.assertEqual(self.check(HEAD, {**TOOK, "o": START, "m": [{**nothing[0], "b": 3}]}, END), "refused")

    # Voter 1 binds ballot 1 with voter 0's promise.
    PROMISED = {**START, "p": 1}
    REPORT = {"k": "report", "b": 1, "l": [], "y": 0, "m": [[]]}
    BOUND = (
        {"s": 0, "v": 1, "e": "timer", "o": PROMISED, "m": [{"k": "campaign", "b": 1, "l": []}]},
        {"s": 1, "v": 0, "e": "frame", "o": PROMISED, "m": [REPORT]},
        {"s": 2, "v": 1, "e": "frame", "o": {**PROMISED, "y": 1}, "m": [{"k": "sync", "b": 1, "l": []}]},
    )

    def late(self, o: dict, **said) -> str:
        line = {"s": 3, "v": 2, "e": "frame", "o": o, "m": [{**self.REPORT, **said}]}
        return self.check(HEAD, *self.BOUND, line, END)

    def test_a_report_after_its_ballot_is_bound_is_checked_as_well(self):
        self.assertEqual(self.late(self.PROMISED), "behaviour")
        self.assertEqual(self.late(START), "refused")
        self.assertEqual(self.late(self.PROMISED, y=1), "refused")
        self.assertEqual(self.late(self.PROMISED, m=[[1]]), "refused")

    def test_only_a_fast_follower_votes_ahead(self):
        ahead = [{"k": "ahead", "b": 0, "l": [], "m": [[1]]}]
        for v, outcome in ((0, "refused"), (1, "behaviour")):
            view = {**START, "a": [1]} if v == 0 else {**START, "t": [1]}
            line = {"s": 1, "v": v, "e": "request", "o": view, "m": ahead}
            self.assertEqual(self.check(HEAD, line, END), outcome)
        nothing = {"s": 1, "v": 1, "e": "request", "o": {**START, "t": [1]}, "m": [{**ahead[0], "m": []}]}
        self.assertEqual(self.check(HEAD, nothing, END), "refused")

    def test_a_ballot_that_is_not_bound_decides_nothing(self):
        early = {"s": 1, "v": 1, "e": "timer", "o": self.PROMISED, "m": [{"k": "decided", "b": 1, "l": []}]}
        self.assertEqual(self.check(HEAD, early, END), "refused")


if __name__ == "__main__":
    unittest.main()
