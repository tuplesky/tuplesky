"""Tests for sim_trace.py: python3 -m unittest test_sim_trace (from scripts/ci).

The TLC tests run only where `tlc` is on PATH (the model job)."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

import sim_trace as st

A = "aa00000000000000"
B = "0b00000000000000"


def view(p=(0, 0), y=(0, 0), x=(), d=0, r=()):
    return {"p": list(p), "y": list(y), "x": list(x), "d": d, "r": [list(e) for e in r]}


def write(lines: list[dict]) -> Path:
    head = {"row": 2, "voters": 3, "seed": 1, "capacity": 32, "decide_nothing": False, "catch_up": True}
    f = tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False)
    f.write("\n".join(json.dumps(x) for x in [head, *lines]) + "\n")
    f.close()
    return Path(f.name)


# One command, decided slowly and executed: node 0 proposes and accepts it,
# node 1 pre-accepts and accepts it, node 0 commits, executes it and makes
# the execution durable.
DECIDED = [
    {"s": 1, "e": "0 Admitted", "n": {"0": view(r=[(A, "Accept", [], True)])}},
    {"s": 2, "e": "1 Proposal", "n": {"1": view(r=[(A, "Accept", [], True)])}},
    {"s": 3, "e": "0 SlowAck", "n": {"0": view(r=[(A, "Commit", [], True)])}},
    {"s": 4, "e": "0 execute", "n": {"0": view(x=[A])}},
    {"s": 5, "e": "0 durable", "n": {"0": view(x=[A], d=1)}},
    {"end": {"crashes": 0, "healed": True}},
]


class ParseTests(unittest.TestCase):
    def test_commands_are_numbered_in_identity_order(self):
        path = write([{"s": 1, "e": "0 Admitted", "n": {"0": view(r=[(A, "Accept", [B], True)])}}])
        trace = st.Trace(path)
        self.assertEqual(trace.ids, {B: 1, A: 2})
        self.assertEqual(trace.obs[-1][0][4], frozenset({(2, 2, frozenset({1}))}))

    def test_a_ballot_maps_to_its_number_times_voters_plus_its_leader(self):
        path = write([{"s": 1, "e": "2 Promise", "n": {"2": view(p=(3, 2))}}])
        trace = st.Trace(path)
        self.assertEqual(trace.obs[-1][2][0], 11)
        self.assertEqual(trace.max_ballot, 11)

    def test_a_placeholder_is_not_a_record_and_a_crash_is_not_a_line(self):
        path = write(
            [
                {"s": 1, "e": "1 Peer", "n": {"1": view(r=[(A, "Start", [], False)])}},
                {"s": 2, "e": "1 crash", "n": {}},
            ]
        )
        trace = st.Trace(path)
        self.assertEqual(len(trace.obs), 1)
        # A crash after the last change shows in no line: nothing to spend.
        self.assertEqual(trace.restarts, 0)

    def test_a_crash_belongs_to_its_voter_up_to_the_next_line(self):
        lines = [*DECIDED[:3], {"s": 4, "e": "2 crash", "n": {}}, *DECIDED[3:]]
        trace = st.Trace(write(lines))
        self.assertEqual(trace.restarts, 1)
        steps = st.steps(trace, 8)
        # Lines: the start, then DECIDED's five; the crash comes between
        # the third and fourth of those, steps[3].
        self.assertTrue(steps[3].endswith("h |-> 5, r |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 1)]"))
        self.assertTrue(steps[2].endswith("r |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0)]"))

    def test_steps_name_what_the_next_line_changes(self):
        trace = st.Trace(write(DECIDED))
        steps = st.steps(trace, 8)
        self.assertEqual(len(steps), len(trace.obs) - 1)
        none = "r |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0)"
        self.assertEqual(steps[0], f"[v |-> {{0}}, c |-> {{1}}, b |-> {{0}}, h |-> 3, {none}]")
        self.assertEqual(steps[3], f"[v |-> {{0}}, c |-> {{1}}, b |-> {{0}}, h |-> 4, {none}]")

    def test_the_end_line_keeps_the_counters(self):
        self.assertEqual(st.Trace(write(DECIDED)).end, {"crashes": 0, "healed": True})


class UnsupportedTests(unittest.TestCase):
    def test_a_trace_without_its_counters_is_not_checked(self):
        self.assertEqual(st.check(write(DECIDED[:2]), None, 8, 5), "unsupported")

    def test_a_trace_of_more_than_four_commands_is_not_checked(self):
        ids = [f"{i:02x}00000000000000" for i in range(5)]
        lines = [{"s": 1, "e": "0 Admitted", "n": {"0": view(r=[(c, "PreAccept", [], True) for c in ids])}}]
        self.assertEqual(st.check(write([*lines, DECIDED[-1]]), None, 8, 5), "unsupported")


# Node 0's commit taken back to an acceptance: only a restart of node 0 does
# that.
ROLLBACK = {"s": 6, "e": "0 Storage", "n": {"0": view(r=[(A, "Accept", [], True)])}}


@unittest.skipUnless(shutil.which("tlc"), "needs tlc")
class CheckTests(unittest.TestCase):
    def test_a_decided_execution_is_a_behaviour(self):
        self.assertEqual(st.check(write(DECIDED), None, 8, 5), "behaviour")

    def test_an_execution_without_a_quorum_is_refused(self):
        # Node 0 commits command A with only its own acceptance.
        lines = [DECIDED[0], {"s": 3, "e": "0 SlowAck", "n": {"0": view(r=[(A, "Commit", [], True)])}}]
        self.assertEqual(st.check(write([*lines, DECIDED[-1]]), None, 8, 5), "refused")

    def test_a_commit_lost_in_its_voters_crash_is_a_behaviour(self):
        lines = [*DECIDED[:3], {"s": 5, "e": "0 crash", "n": {}}, ROLLBACK, DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "behaviour")

    def test_another_voters_crash_explains_no_rollback(self):
        # Astra on #441: node 2's crash, before the rollback or after it.
        before = [*DECIDED[:3], {"s": 5, "e": "2 crash", "n": {}}, ROLLBACK, DECIDED[-1]]
        self.assertEqual(st.check(write(before), None, 8, 5), "refused")
        after = [*DECIDED[:3], ROLLBACK, {"s": 7, "e": "2 crash", "n": {}}, DECIDED[-1]]
        self.assertEqual(st.check(write(after), None, 8, 5), "refused")


if __name__ == "__main__":
    unittest.main()
