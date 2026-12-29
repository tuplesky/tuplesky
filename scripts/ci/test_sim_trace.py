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


def CRASH(v, s):
    return {"s": s, "e": f"{v} crash", "n": {}}


def BOOT(v, s):
    """The line a restart writes once its boot is in the trace."""
    return {"s": s, "e": f"{v} boot", "n": {}}


# Node 0's commit taken back to an acceptance: only a restart of node 0
# does that. Its boot's line, and the same change on a line of its own.
ROLLBACK = {"s": 6, "e": "0 Boot boot", "n": {"0": view(r=[(A, "Accept", [], True)])}}
ROLLED = {"s": 6, "e": "0 Storage", "n": {"0": view(r=[(A, "Accept", [], True)])}}
# Node 2 pre-accepts command A.
PRE2 = {"s": 5, "e": "2 Proposal", "n": {"2": view(r=[(A, "PreAccept", [], True)])}}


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

    def test_a_boot_that_changes_nothing_is_a_line_of_its_own(self):
        # Node 2 crashes and boots while node 0 executes; its boot changes
        # nothing the model sees.
        lines = [*DECIDED[:3], CRASH(2, 4), DECIDED[3], BOOT(2, 4), *DECIDED[4:]]
        trace = st.Trace(write(lines))
        self.assertEqual(trace.restarts, 1)
        self.assertEqual(trace.obs[5], trace.obs[4])
        steps = st.steps(trace, 8)
        # Lines: the start, DECIDED's first four, the boot, the last.
        self.assertIn("r |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0), d |-> {}, s |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0)", steps[3])
        self.assertEqual(steps[4], "[v |-> {}, c |-> {}, b |-> {}, h |-> 3, r |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 1), d |-> {2}, s |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0), k |-> {}]")
        self.assertIn("r |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 1), d |-> {}, s |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 1)", steps[5])

    def test_a_crash_is_spent_at_its_own_boot(self):
        # Astra on #441, round 2: node 2 pre-accepts while node 0 is down;
        # node 0's restart is the rollback's line, not node 2's.
        lines = [*DECIDED[:3], CRASH(0, 5), PRE2, ROLLBACK, BOOT(0, 6), DECIDED[-1]]
        trace = st.Trace(write(lines))
        steps = st.steps(trace, 8)
        self.assertIn("r |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0), d |-> {}, s |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0)", steps[3])
        self.assertIn("h |-> 4, r |-> (0 :> 1 @@ 1 :> 0 @@ 2 :> 0), d |-> {0}, s |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0)", steps[4])

    def test_only_a_voter_that_crashes_soon_holds_acceptances_in_memory(self):
        # Node 0 crashes at step 5: within PENDING_STEPS of every line
        # before, so its acceptances there may wait for their batch. At
        # step 5 + PENDING_STEPS + 1 it would be too late.
        soon = st.steps(st.Trace(write([*DECIDED[:3], CRASH(0, 5), BOOT(0, 6), DECIDED[-1]])), 8)
        self.assertTrue(soon[0].endswith("k |-> {0}]"))
        late = 3 + st.PENDING_STEPS + 1
        far = st.steps(st.Trace(write([*DECIDED[:3], CRASH(0, late), BOOT(0, late + 1), DECIDED[-1]])), 8)
        self.assertTrue(far[0].endswith("k |-> {}]"))
        self.assertTrue(far[2].endswith("k |-> {}]"))
        self.assertTrue(far[3].endswith("k |-> {0}]"))

    def test_a_boot_with_no_crash_is_not_checked(self):
        with self.assertRaises(st.Unsupported):
            st.Trace(write([*DECIDED[:3], BOOT(1, 4), DECIDED[-1]]))

    def test_steps_name_what_the_next_line_changes(self):
        trace = st.Trace(write(DECIDED))
        steps = st.steps(trace, 8)
        self.assertEqual(len(steps), len(trace.obs) - 1)
        none = "r |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0), d |-> {}, s |-> (0 :> 0 @@ 1 :> 0 @@ 2 :> 0), k |-> {}"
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


@unittest.skipUnless(shutil.which("tlc"), "needs tlc")
class CheckTests(unittest.TestCase):
    def test_a_decided_execution_is_a_behaviour(self):
        self.assertEqual(st.check(write(DECIDED), None, 8, 5), "behaviour")

    def test_an_execution_without_a_quorum_is_refused(self):
        # Node 0 commits command A with only its own acceptance.
        lines = [DECIDED[0], {"s": 3, "e": "0 SlowAck", "n": {"0": view(r=[(A, "Commit", [], True)])}}]
        self.assertEqual(st.check(write([*lines, DECIDED[-1]]), None, 8, 5), "refused")

    def test_a_commit_lost_in_its_voters_crash_is_a_behaviour(self):
        lines = [*DECIDED[:3], CRASH(0, 5), ROLLBACK, BOOT(0, 6), DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "behaviour")

    def test_a_crash_and_its_boot_lines_apart_are_a_behaviour(self):
        # Astra on #441, round 2: node 2 pre-accepts between node 0's crash
        # and its boot.
        lines = [*DECIDED[:3], CRASH(0, 5), PRE2, ROLLBACK, BOOT(0, 6), DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "behaviour")

    def test_an_unchanged_boot_after_a_durable_window_is_a_behaviour(self):
        # Astra on #441, round 3: node 2 catches A up, its window's batch
        # lands (no line shows it), and it crashes before executing A; its
        # boot shows the same view, the row reloaded.
        pulled = {"s": 6, "e": "2 Peer", "n": {"2": view(r=[(A, "Commit", [], True)])}}
        lines = [*DECIDED[:5], pulled, CRASH(2, 7), BOOT(2, 7), DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "behaviour")

    def test_an_install_that_changes_no_view_before_an_unchanged_boot(self):
        # Astra on #441, round 5: node 1 learns A's commit itself, then
        # pulls A, which node 0 made durable; the window's batch writes
        # its COMMIT row, and node 1 crashes before executing A. Its boot
        # shows COMMIT, as before.
        commit1 = {"s": 3, "e": "1 Commit", "n": {"1": view(r=[(A, "Commit", [], True)])}}
        lines = [*DECIDED[:3], commit1, *DECIDED[3:5], CRASH(1, 7), BOOT(1, 7), DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "behaviour")
        # Without node 0's durable execution there is no page: the commit
        # held only in memory is lost.
        lines = [*DECIDED[:3], commit1, DECIDED[3], CRASH(1, 7), BOOT(1, 7), DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "refused")
        # Astra on #441, round 6: node 1 down before node 0 executes A, its
        # boot after node 0 made A durable: no page reached it while down.
        lines = [*DECIDED[:3], commit1, CRASH(1, 3), *DECIDED[3:5], BOOT(1, 7), DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "refused")
        # Round 7: the same with node 2's pre-acceptance between node 0's
        # durable execution and node 1's boot.
        lines = [*DECIDED[:3], commit1, CRASH(1, 3), *DECIDED[3:5], dict(PRE2, s=6), BOOT(1, 7), DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "refused")

    def test_another_voters_crash_explains_no_rollback(self):
        # Astra on #441: node 2's crash, before the rollback or after it.
        before = [*DECIDED[:3], CRASH(2, 5), BOOT(2, 5), ROLLED, DECIDED[-1]]
        self.assertEqual(st.check(write(before), None, 8, 5), "refused")
        after = [*DECIDED[:3], ROLLED, CRASH(2, 7), BOOT(2, 7), DECIDED[-1]]
        self.assertEqual(st.check(write(after), None, 8, 5), "refused")

    def test_a_crash_after_the_rollback_explains_it_not(self):
        lines = [*DECIDED[:3], ROLLED, CRASH(0, 7), BOOT(0, 7), DECIDED[-1]]
        self.assertEqual(st.check(write(lines), None, 8, 5), "refused")

    def test_explain_succeeds_only_on_a_behaviour_reaching_the_line(self):
        self.assertEqual(st.check(write(DECIDED), None, 8, 5, explain=3), "explained")
        self.assertEqual(st.check(write(DECIDED), None, 8, 5, explain=99), "unsupported")
        refused = [DECIDED[0], {"s": 3, "e": "0 SlowAck", "n": {"0": view(r=[(A, "Commit", [], True)])}}]
        self.assertEqual(st.check(write([*refused, DECIDED[-1]]), None, 8, 5, explain=3), "refused")

if __name__ == "__main__":
    unittest.main()
