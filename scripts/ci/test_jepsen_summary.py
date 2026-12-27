"""Tests for the Jepsen job summary."""
import datetime
import json
import os
import tempfile
import unittest

import jepsen_summary as js


def file_line(ts, thread, msg):
    return f"2026-09-27 {ts},000{{GMT}}\tINFO\t[{thread}] jepsen.print: {msg}\n"


LOG = "".join(
    [
        "2026-09-27 10:00:00,000{GMT}\tINFO\t[jepsen test runner] jepsen.core: Running test\n",
        file_line("10:00:01", "jepsen worker 0", "0\t:invoke\t:txn\t[[:append 1 1]]"),
        file_line("10:00:02", "jepsen worker 0", "0\t:ok\t:txn\t[[:append 1 1]]"),
        file_line("10:00:03", "jepsen worker 1", "1\t:invoke\t:txn\t[[:r 1 nil]]"),
        file_line("10:00:04", "jepsen nemesis", ":nemesis\t:info\t:kill\t:all"),
        file_line("10:00:05", "jepsen nemesis", ':nemesis\t:info\t:kill\t{"n1" "", "n2" ""}'),
        # In flight across the heal: not a final read.
        file_line("10:00:40", "jepsen nemesis", ":nemesis\t:info\t:start\t:all"),
        file_line("10:00:41", "jepsen worker 1", "1\t:fail\t:txn\t[[:r 1 nil]]\ttimeout"),
        # The final reads: worker 0 on n1 served, worker 1 on n2 did not.
        file_line("10:01:41", "jepsen worker 0", "0\t:invoke\t:txn\t[[:r 1 nil]]"),
        file_line("10:01:41", "jepsen worker 1", "1\t:invoke\t:txn\t[[:r 1 nil]]"),
        file_line("10:01:42", "jepsen worker 0", "0\t:ok\t:txn\t[[:r 1 [1]]]"),
        file_line(
            "10:01:51",
            "jepsen worker 1",
            '1\t:fail\t:txn\t[[:r 1 nil]]\t[:no-client "throw+: {:type :jepsen.tuplesky.client/shim-not-ready,'
            ' :node \\"n2\\", :error \\"bind: Timeout\\"}"]',
        ),
    ]
)

# The wipe cell (#313 T9), shared with the pairs' and sweeps' tests:
# successes at +1, +14 and +21 s, the leader wiped at +4 to +5 s, a late
# activation at +10 to +11 s deferred for the wiped n1 (not a fault), and
# no heal, so every report's window runs to +21 s: 3 `ok` in 21 s.
WIPE_LOG = "".join(
    [
        "2026-09-27 10:00:00,000{GMT}\tINFO\t[jepsen test runner] jepsen.core: Running test\n",
        file_line("10:00:00", "jepsen worker 0", "0\t:invoke\t:txn\t[[:append 1 1]]"),
        file_line("10:00:01", "jepsen worker 0", "0\t:ok\t:txn\t[[:append 1 1]]"),
        file_line("10:00:04", "jepsen nemesis", ":nemesis\t:info\t:wipe-leader\tnil"),
        file_line("10:00:05", "jepsen nemesis", ':nemesis\t:info\t:wipe-leader\t{:wiped "n1"}'),
        file_line("10:00:10", "jepsen nemesis", ":nemesis\t:info\t:activate\t#{:early-proposal}"),
        file_line("10:00:11", "jepsen nemesis", ':nemesis\t:info\t:activate\t{:deferred ["n1"]}'),
        file_line("10:00:13", "jepsen worker 0", "0\t:invoke\t:txn\t[[:append 1 2]]"),
        file_line("10:00:14", "jepsen worker 0", "0\t:ok\t:txn\t[[:append 1 2]]"),
        file_line("10:00:20", "jepsen worker 0", "0\t:invoke\t:txn\t[[:r 1 nil]]"),
        file_line("10:00:21", "jepsen worker 0", "0\t:ok\t:txn\t[[:r 1 [1 2]]]"),
    ]
)


def wipe_store(d):
    """A store holding WIPE_LOG and a valid verdict."""
    with open(os.path.join(d, "jepsen.log"), "w") as f:
        f.write(WIPE_LOG)
    with open(os.path.join(d, "results.edn"), "w") as f:
        f.write("{:workload {:valid? true},\n :valid? true}\n")
    return d


RESULTS = """{:perf {:latency-graph {:valid? true}, :valid? true},
 :stats {:valid? true, :count 5},
 :workload {:valid? false, :anomaly-types (:G1a :lost-update)},
 :valid? false}
"""

VOTER = """coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true
recovered promise=None records=0 payloads=0 executed=0 history=0 frontier=0 position=0
this voter leads ballot 0
this voter's machine refused: Backpressure (1 so far)
this voter's machine refused: Backpressure (2 so far)
this voter's machine refused: Backpressure (4 so far)
cannot reach a voter on the peer plane: voter 03 Control: 127.0.0.1:7003: Rejected(Transport("connection lost")) (2 so far)
metrics {"stages":[]}
coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true
recovered promise=Some(1) records=10 payloads=10 executed=9 history=0 frontier=9 position=9
this voter follows ballot 3 led by 02020202
this voter's machine refused: Backpressure (1 so far)
this voter's machine refused: Promise(CandidateBehind { candidate: ExecutionPosition(1), own: ExecutionPosition(9) }) (1 so far)
cannot reach a voter on the peer plane: voter 02 Control: 127.0.0.1:7002: Rejected(Transport("connection lost")) (3 so far)
cannot reach a voter to submit to it: voter 02: 127.0.0.1:7102: Rejected(Timeout) (1 so far)
metrics {"stages":[{"stage":"Admission","metrics":{"Observed":{"entered":40,"completed":38,"refused":2,"latency":{"count":38,"total":{"secs":0,"nanos":19000000},"max":{"secs":0,"nanos":2000000}}}}},{"stage":"ClientTransit","metrics":{"Unavailable":"NotInstrumented"}},{"stage":"Journal","metrics":{"Observed":{"entered":120,"completed":120,"refused":0,"latency":{"count":120,"total":{"secs":1,"nanos":200000000},"max":{"secs":0,"nanos":45500000}}}}},{"stage":"Materialization","metrics":{"Observed":{"entered":0,"completed":0,"refused":0,"latency":{"count":0,"total":{"secs":0,"nanos":0},"max":{"secs":0,"nanos":0}}}}}],"durability":{"Unavailable":"NotInstrumented"},"cost":{"Observed":{"executed":400,"busy":{"secs":6,"nanos":500000000},"uptime":{"secs":10,"nanos":0},"recent":{"Observed":{"span":{"secs":1,"nanos":0},"busy":{"secs":0,"nanos":900000000},"executed":40}},"established_fast":30,"established_slow":90,"reads":{"served":300,"refused":2,"rounds":290,"confirmed":290,"waited_confirm_ms":600,"waited_index_ms":1500,"waited_ms":2340,"snapshots":150,"behind":4},"journal_syncs":{"Observed":100},"waits":{"Observed":{"appender":{"count":20,"time":{"secs":0,"nanos":200000000}},"materializer":{"count":4,"time":{"secs":0,"nanos":40000000}}}},"cpu":{"Observed":{"domain":{"secs":3,"nanos":0},"process":{"secs":8,"nanos":0}}}}}}
"""


class ParseTests(unittest.TestCase):
    def test_file_and_console_layouts(self):
        console = "INFO [2026-09-27 10:00:02,000] jepsen worker 0 - jepsen.print 0\t:ok\t:txn\t[[:append 1 1]]\n"
        for line in (file_line("10:00:02", "jepsen worker 0", "0\t:ok\t:txn\t[[:append 1 1]]"), console):
            (op,) = js.parse_ops([line])
            self.assertEqual((op.thread, op.process, op.type, op.f), ("jepsen worker 0", "0", "ok", ":txn"))

    def test_non_op_lines_are_skipped(self):
        self.assertEqual(js.parse_ops(["2026-09-27 10:00:00,000{GMT}\tINFO\t[x] jepsen.core: hello\n"]), [])

    def test_results(self):
        self.assertEqual(js.parse_results(RESULTS), ("false", [":G1a", ":lost-update"]))
        self.assertEqual(js.parse_results(""), ("missing", []))

    def test_the_verdict_wherever_the_results_print_it(self):
        # Nine checkers and more print in no order; a nested verdict is
        # indented further and is not the run's.
        nested = " :shims {:resolves 67,\n         :valid? false,\n         :ops 3402}"
        for text in ("{:perf {:valid? false},\n :valid? true,\n" + nested + "}\n",
                     "{:valid? true,\n" + nested + "}\n",
                     "{:perf {:valid? false},\n" + nested + ",\n :valid? true}\n"):
            self.assertEqual(js.parse_results(text), ("true", []))

    def test_process_cpu_sums_each_boots_last_reading(self):
        metrics = next(line for line in VOTER.splitlines() if '"cost"' in line)
        reading = lambda secs: metrics.replace('"process":{"secs":8', f'"process":{{"secs":{secs}')
        boot = "coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true"
        # The first boot's 5 s is its last reading; the second's counter
        # starts again, and its last reading is 8 s.
        v = js.parse_voter([boot, reading(2), reading(5), boot, reading(3), reading(8)])
        self.assertEqual(v.process_cpu, 13.0)
        self.assertIsNone(js.parse_voter([boot]).process_cpu)

    def test_a_profile_is_costed_at_the_boot_it_sampled(self):
        metrics = next(line for line in VOTER.splitlines() if '"cost"' in line)
        # A reading at `up` s of uptime, with the loop's CPU and the commands
        # executed by then.
        at = lambda up, cpu, executed: (metrics.replace('"domain":{"secs":3', f'"domain":{{"secs":{cpu}')
                                        .replace('"uptime":{"secs":10', f'"uptime":{{"secs":{up}')
                                        .replace('"executed":400,', f'"executed":{executed},'))
        start = lambda t: f"2026-10-08 {t} Jepsen starting  /opt/tuplesky/coordd --config coordd.toml"
        boot = "coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true"
        header = "leader thread 7 (n1), 0.90 of a core over the 5 s before, sampled at 99 Hz from 2026-10-08 10:01:00 to 2026-10-08 10:01:20 UTC; Samples: 1K\n"
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "leader-profile.txt")
            with open(path, "w") as f:
                f.write(header)
            # One boot, read at 50 s (10:00:50) and 90 s (10:01:30) of
            # uptime, either side of the window, and at 300 s after a
            # change of load: the window's own 3 s over 600 commands.
            v = js.parse_voter([start("10:00:00"), boot, at(50, 2, 400), at(90, 5, 1000), at(300, 60, 2000)])
            window = js.sampled_cost(v, path)
            self.assertEqual((window.cpu[0], window.executed), (3.0, 600))
            # Killed and restarted after the window: the first boot's, not
            # the last line's.
            v = js.parse_voter([start("10:00:00"), boot, at(50, 2, 400), at(90, 5, 1000),
                                start("10:02:00"), boot, at(10, 1, 50)])
            self.assertEqual(v.cost.cpu[0], 1.0)
            self.assertEqual(js.sampled_cost(v, path).cpu[0], 3.0)
            # Killed within the window, before a reading after it: from the
            # reading before it to its last.
            v = js.parse_voter([start("10:00:00"), boot, at(50, 2, 400), at(65, 4, 700), start("10:03:00"), boot])
            window = js.sampled_cost(v, path)
            self.assertEqual((window.cpu[0], window.executed), (2.0, 300))
            # No reading before the window: the first after it counts from
            # the boot's start, so it is left uncosted.
            v = js.parse_voter([start("10:00:55"), boot, at(40, 2, 400)])
            self.assertIsNone(js.sampled_cost(v, path))
            # No command between the readings either side: left uncosted.
            v = js.parse_voter([start("10:00:00"), boot, at(50, 2, 400), at(90, 3, 400)])
            self.assertIsNone(js.sampled_cost(v, path))
            # Restarted within the window: not known.
            v = js.parse_voter([start("10:00:00"), boot, at(50, 2, 400), start("10:01:10"), boot, at(10, 1, 50)])
            self.assertIsNone(js.sampled_cost(v, path))

    def test_a_boots_executed_count_is_its_position(self):
        # Since task-d116 `executed=` counts the retained records with an
        # execution; the position is what the boot executed through.
        bounded = ("recovered promise=Some(1) records=40 payloads=12 executed=31 "
                   "history=31 tails=9 frontier=88762 position=88762\n")
        self.assertEqual(js.parse_voter([bounded]).executed, "88762")
        # A line from before `position=`: its `executed=`.
        older = "recovered promise=Some(1) records=10 payloads=10 executed=9 history=0\n"
        self.assertEqual(js.parse_voter([older]).executed, "9")

    def test_voter_counts_sum_each_boots_highest(self):
        v = js.parse_voter(VOTER.splitlines(keepends=True))
        self.assertEqual(v.boots, 2)
        self.assertEqual(v.executed, "9")
        self.assertEqual(v.role, "follows ballot 3 led by 02020202")
        self.assertEqual(v.ballot, 3)
        self.assertEqual(v.counts["Backpressure"], 5)
        self.assertEqual(v.counts["CandidateBehind"], 1)
        # Each plane keeps its own counter, so each has its own column.
        self.assertEqual(v.counts["cannot reach (peer)"], 5)
        self.assertEqual(v.counts["cannot reach (collector)"], 1)
        # The other plane's refusal is by design, not a failure.
        self.assertNotIn("alert 120", v.counts)
        self.assertNotIn("stopped", v.counts)
        self.assertEqual(v.after_start, {})

    def test_stages_from_the_last_metrics_line(self):
        v = js.parse_voter(VOTER.splitlines(keepends=True))
        # The first boot's empty snapshot is replaced by the last one, and
        # a stage that is not instrumented is left out, not read as zero.
        self.assertEqual(set(v.stages), {"Admission", "Journal", "Materialization"})
        self.assertEqual(v.stages["Journal"], (120, 120, 0, 120, 1.2, 0.0455))
        self.assertEqual(js.parse_voter(["metrics {not json\n"]).stages, {})

    def test_cost_from_the_last_metrics_line(self):
        v = js.parse_voter(VOTER.splitlines(keepends=True))
        self.assertEqual(v.cost, js.Cost(400, 6.5, 10.0, (0.9, 1.0), 300, 2, 2340, 30, 90, (3.0, 8.0), 100, (0.2, 0.04), None, 290, 290, 150, 4))
        # A first snapshot has no interval, a voter before task-d50 no
        # reads, one before task-d54 no CPU, and an unavailable cost no
        # reading at all.
        first = {"Observed": {"executed": 0, "busy": {"secs": 0, "nanos": 0}, "uptime": {"secs": 1, "nanos": 0},
                              "recent": {"Unavailable": "NotInstrumented"}}}
        self.assertEqual(js.parse_cost({"cost": first}), js.Cost(0, 0.0, 1.0, None, 0, 0, 0))
        self.assertIsNone(js.parse_cost({"cost": {"Unavailable": "NotInstrumented"}}))
        self.assertIsNone(js.parse_cost({}))
        # A later snapshot without a cost clears an earlier one's.
        self.assertIsNone(js.parse_voter(VOTER.splitlines(keepends=True) + ['metrics {"stages":[]}\n']).cost)

    def test_counts_after_the_final_start(self):
        republished = "this voter's machine refused: ProposalRepublished(CommandIdDigest32(ab)) ({} so far)\n"
        running = [
            "coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true\n",
            republished.format(1),
            "2026-09-28 02:40:28 Jepsen starting  /opt/tuplesky/coordd --config coordd.toml\n",
            republished.format(1),  # an earlier start: not the final one
            republished.format(2),
            "2026-09-28 02:45:28 Jepsen starting  /opt/tuplesky/coordd --config coordd.toml\n",
            "/opt/tuplesky/coordd already running.\n",
            republished.format(4),
            republished.format(8),
        ]
        v = js.parse_voter(running)
        self.assertEqual(v.counts["ProposalRepublished"], 8)
        self.assertEqual(v.after_start, {"ProposalRepublished": 6})
        # Started again by the final heal: its new boot counts from zero.
        restarted = running[:6] + [
            "coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true\n",
            republished.format(1),
        ]
        v = js.parse_voter(restarted)
        self.assertEqual(v.after_start, {"ProposalRepublished": 1})
        # Quiet after the final start.
        self.assertEqual(js.parse_voter(running[:7]).after_start, {})


class SummaryTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        store = self.dir.name
        with open(os.path.join(store, "jepsen.log"), "w") as f:
            f.write(LOG)
        with open(os.path.join(store, "results.edn"), "w") as f:
            f.write(RESULTS)
        os.mkdir(os.path.join(store, "n1"))
        with open(os.path.join(store, "n1", "coordd.log"), "w") as f:
            f.write(VOTER)
        with open(os.path.join(store, "n1", "executed-at-end"), "w") as f:
            f.write("5820\n")
        os.mkdir(os.path.join(store, "n2"))
        with open(os.path.join(store, "n2", "coordd.log"), "w") as f:
            f.write(VOTER)
        with open(os.path.join(store, "n2", "executed-at-end"), "w") as f:
            f.write("cannot open n2.redb: I/O error\n")
        self.text = js.summarize(store, ["n1", "n2"], "Jepsen")

    def tearDown(self):
        self.dir.cleanup()

    def test_verdict_and_anomalies(self):
        self.assertIn("`:valid? false`", self.text)
        self.assertIn("`:G1a`, `:lost-update`", self.text)

    def test_counts_and_last_ok(self):
        self.assertIn("| 4 | 2 | 2 | 0 | 10:01:42 (+101 s) | 10:00:40 (+39 s) |", self.text)

    def test_ok_and_invoked_per_window(self):
        # Two invokes and one ok in the first 30 s, none in the two windows
        # of the kill, then the final reads' two invokes and one ok.
        self.assertIn("`ok` / invoked per 30 s: 0s:1/2 · 30s:0/0 · 60s:0/0 · 90s:1/2", self.text)

    def test_throughput_until_the_heal(self):
        # One ok before the heal at +39 s; the final read after it is left out.
        self.assertIn("**Throughput:** 1 `ok` in 39 s until the final heal, 0.0 `ok`/s", self.text)
        self.assertIn("| `:txn` | 1 | 1000 | 1000 | 1000 | 1000 |", self.text)

    def test_each_node_back_serving_after_a_fault_ends(self):
        # The start at 10:00:40 is the final heal, after the workload's
        # last invocation: the final reads tell what followed it.
        self.assertNotIn("Back serving", self.text)

    def test_back_serving_takes_the_slowest_nodes_median(self):
        at = lambda s: datetime.datetime(2026, 9, 27, 10, 0, s)
        op = lambda s, w, t="ok", f=":txn": js.Op(at(s), f"jepsen worker {w}", str(w), t, f, "", "")
        nem = lambda s, f: js.Op(at(s), "jepsen nemesis", ":nemesis", "info", f, "", "")
        inv = lambda s, w: op(s, w, "invoke")
        # n2's operation invoked at 9, during the pause, and answered at 12
        # is held across the resume: not evidence that n2 serves again.
        client = [inv(0, 0), inv(0, 1), op(1, 0), op(1, 1), inv(9, 1), inv(12, 0), op(12, 0), op(12, 1),
                  inv(14, 1), op(14, 1), inv(31, 0), op(31, 0), inv(32, 1), op(32, 1)]
        nemesis = [nem(2, ":pause"), nem(3, ":pause"), nem(10, ":resume"), nem(11, ":resume"),
                   nem(20, ":start-partition"), nem(21, ":start-partition"), nem(29, ":stop-partition"), nem(30, ":stop-partition"),
                   # The final heal, after the last invocation: left out.
                   nem(40, ":resume"), nem(41, ":resume")]
        text = "\n".join(js.back_serving(client, nemesis, ["n1", "n2"], at(0)))
        self.assertIn("median 2.0 s, at most 3.0 s (n2, after `:resume` at +11 s)", text)
        self.assertIn("| `:resume` | 11 | 1.0 | 3.0 | 3.0 (n2) |", text)
        self.assertIn("| `:stop-partition` | 30 | 1.0 | 2.0 | 2.0 (n2) |", text)
        self.assertNotIn("| `:resume` | 41 |", text)
        # The domain's gap after each start: the pause done at 3, the first
        # ok of an operation invoked after it at 12; the partition done at
        # 21, the next at 31.
        gaps = "\n".join(js.domain_gaps(client, nemesis, at(0)))
        self.assertIn("from each of 2 starts to the first `ok` on any node of an operation invoked after it", gaps)
        self.assertIn("| `:pause` | 3 |  | 9.0 |", gaps)
        self.assertIn("| `:start-partition` | 21 |  | 10.0 |", gaps)

    def test_the_disk_full_cell(self):
        # The fill at +5 s, the cleanup and restart at +12 s, the clients
        # running on to +21 s: the cleanup is no final heal, and the fill
        # is a fault's start.
        at = lambda s: datetime.datetime(2026, 9, 27, 10, 0, s)
        op = lambda s, w, t="ok": js.Op(at(s), f"jepsen worker {w}", str(w), t, ":txn", "", "")
        nem = lambda s, f, v="": js.Op(at(s), "jepsen nemesis", ":nemesis", "info", f, v, "")
        client = [op(0, 1, "invoke"), op(1, 1), op(6, 1, "invoke"), op(9, 1), op(20, 1, "invoke"), op(21, 1)]
        nemesis = [nem(4, ":fill-disk"), nem(5, ":fill-disk", '{:node "n1", :size 2147483648, :free-after 0}'),
                   nem(11, ":clear-disk"), nem(12, ":clear-disk", '{:node "n1", :exited true, :stop-line true}')]
        self.assertIsNone(js.final_heal(nemesis))
        gaps = "\n".join(js.domain_gaps(client, nemesis, at(0)))
        self.assertIn("| `:fill-disk` | 5 |", gaps)
        text = "\n".join(js.disk_section(nemesis, at(0)))
        self.assertIn("- filled at +5 s: `{:node \"n1\", :size 2147483648, :free-after 0}`", text)
        self.assertIn("- cleaned up and restarted at +12 s: `{:node \"n1\", :exited true, :stop-line true}`", text)
        self.assertNotIn("**", text.replace("**Disk-full cell:**", ""))

    def test_a_disk_full_cell_that_tested_nothing_says_so(self):
        at = lambda s: datetime.datetime(2026, 9, 27, 10, 0, s)
        nem = lambda s, f, v="": js.Op(at(s), "jepsen nemesis", ":nemesis", "info", f, v, "")
        refused = [nem(5, ":fill-disk", '{:node "n1", :refused "the store is on overlay, not a tmpfs"}'),
                   nem(12, ":clear-disk", ":nothing-filled")]
        self.assertIn("**The fill was refused**", "\n".join(js.disk_section(refused, at(0))))
        running = [nem(5, ":fill-disk", '{:node "n1", :free-after 0}'),
                   nem(12, ":clear-disk", '{:node "n1", :exited false, :stop-line false}')]
        self.assertIn("**coordd was still running at the cleanup**", "\n".join(js.disk_section(running, at(0))))
        self.assertEqual(js.disk_section([nem(5, ":kill", ":all")], at(0)), [])

    def test_the_domains_gap_after_a_wipe(self):
        # The wipe cell (#313 T9): the leader wiped at +5 s; the first ok of
        # an operation invoked after it, through a survivor, at +14 s.
        at = lambda s: datetime.datetime(2026, 9, 27, 10, 0, s)
        op = lambda s, w, t="ok": js.Op(at(s), f"jepsen worker {w}", str(w), t, ":txn", "", "")
        nem = lambda s, f: js.Op(at(s), "jepsen nemesis", ":nemesis", "info", f, "", "")
        client = [op(0, 1, "invoke"), op(1, 1), op(6, 1, "invoke"), op(14, 1), op(20, 1, "invoke"), op(21, 1)]
        nemesis = [nem(4, ":wipe-leader"), nem(5, ":wipe-leader")]
        gaps = "\n".join(js.domain_gaps(client, nemesis, at(0)))
        self.assertIn("| `:wipe-leader` | 5 |  | 9.0 |", gaps)

    def test_a_wipe_is_no_final_heal(self):
        ops = js.parse_ops(WIPE_LOG.splitlines(keepends=True))
        nemesis = js.fault_ops(ops)
        self.assertIsNone(js.final_heal(nemesis))
        client = [o for o in ops if not o.process.startswith(":")]
        oks, secs, _ = js.throughput(client, js.final_heal(nemesis))
        self.assertEqual((oks, secs), (3, 21.0))
        with tempfile.TemporaryDirectory() as d:
            text = js.summarize(wipe_store(d), ["n1", "n2"], "Jepsen")
        self.assertIn("**Throughput:** 3 `ok` in 21 s until the last operation", text)
        # The table's last fault operation is the wipe, not "none".
        self.assertIn("| 3 | 3 | 0 | 0 | 10:00:21 (+21 s) | 10:00:05 (+5 s) |", text)

    def test_a_heal_last_is_the_final_heal(self):
        ops = js.parse_ops(LOG.splitlines(keepends=True))
        nemesis = js.fault_ops(ops)
        self.assertEqual(js.final_heal(nemesis), nemesis[-1].at)

    def test_final_reads_pair_invocations_after_the_heal(self):
        self.assertIn("1 of 2 nodes served a final read", self.text)
        self.assertIn("| n1 | 1 | 0 |  |", self.text)
        self.assertIn("| n2 | 0 | 1 | `shim-not-ready: bind: Timeout` ×1 |", self.text)
        self.assertNotIn("`timeout` ×", self.text)

    def test_faults_and_voters(self):
        self.assertIn("<summary>Faults (2)</summary>", self.text)
        self.assertIn('| 10:00:04 | 3 | `:kill` | :all | {"n1" "", "n2" ""} |', self.text)
        self.assertIn("| 10:00:40 | 39 | `:start` | :all | - |", self.text)
        self.assertIn("| n1 | 2 | 9 | 5820 | follows ballot 3 led by 02020202 | 3 |", self.text)
        # A store that did not open reads "?", not a number.
        self.assertIn("| n2 | 2 | 9 | ? | follows ballot 3 led by 02020202 | 3 |", self.text)

    def test_stages(self):
        self.assertIn("| n1 | Journal | 120 | 0 | 10.00 | 45.5 | 1.2 |", self.text)
        self.assertIn("| n2 | Admission | 38 | 2 | 0.50 | 2.0 | 0.0 |", self.text)
        # A stage nothing passed through has no row.
        self.assertNotIn("Materialization", self.text)

    def test_domain_loop(self):
        self.assertIn(
            "Reads served | Reads refused | Mean read wait (ms) | Rounds | Reads per round | Rounds confirmed |"
            " Snapshots | Snapshots per read | Held behind |",
            self.text,
        )
        self.assertIn("Loop CPU per command (ms) | Process CPU per command (ms) |", self.text)
        self.assertIn("Journal syncs per command | Loop CPU per command (ms)", self.text)
        self.assertIn("Process CPU per command (ms) | Appender wait per command (ms) | Materializer wait per command (ms) |", self.text)
        self.assertIn(
            "| n1 | 400 | 6.5 | 10.0 | 65% | 90% | 16.25 | 25% of 120 | 0.25 | 7.50 | 20.00 | 0.50 | 0.10 | 300 | 2 | 7.8 |"
            " 290 | 1.03 | 100% | 150 | 0.50 | 4 |",
            self.text
        )

    def test_executed_at_end_without_a_file(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(js.read_executed_at_end(d), "-")

    def test_throughput_without_faults(self):
        ops = js.parse_ops(
            [
                file_line("10:00:00", "jepsen worker 0", "0\t:invoke\t:read\tnil"),
                file_line("10:00:01", "jepsen worker 1", "1\t:invoke\t:write\t3"),
                file_line("10:00:01", "jepsen worker 0", "0\t:ok\t:read\t3"),
                file_line("10:00:02", "jepsen worker 0", "0\t:invoke\t:read\tnil"),
                file_line("10:00:03", "jepsen worker 1", "1\t:info\t:write\t3\ttimeout"),
                file_line("10:00:04", "jepsen worker 0", "0\t:ok\t:read\t3"),
            ]
        )
        oks, secs, latencies = js.throughput(ops, None)
        self.assertEqual((oks, secs), (2, 4.0))
        self.assertEqual(latencies, {":read": [1000.0, 2000.0]})

    def test_percentiles_are_nearest_rank(self):
        ms = [float(i) for i in range(1, 101)]
        self.assertEqual([js.percentile(ms, q) for q in (0.5, 0.95, 0.99)], [50.0, 95.0, 99.0])
        self.assertEqual(js.percentile([7.0], 0.99), 7.0)

    def test_network_under_a_simulated_wan(self):
        def wan_line(msg):
            return f"2026-09-27 10:00:00,000{{GMT}}\tINFO\t[jepsen nemesis] jepsen.tuplesky.wan: {msg}\n"

        lines = [
            wan_line('WAN regions: {"n1" "us-east", "n2" "us-west"}'),
            wan_line("WAN clients: first"),
            wan_line("WAN round trip n1 -> n2 : 66.4 ms, profile 66 ms"),
            wan_line("WAN round trip n2 -> control : nil ms, profile 66 ms"),
            file_line("10:00:01", "jepsen worker 0", "0\t:invoke\t:read\tnil"),
        ]
        self.assertEqual(
            js.parse_network(lines),
            ("first", [("n1", "n2", "66.4", "66"), ("n2", "control", "nil", "66")]),
        )
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "jepsen.log"), "w") as f:
                f.writelines(lines)
            text = js.summarize(d, ["n1", "n2"], "Jepsen")
        self.assertIn("round trips measured at setup; clients beside the first node", text)
        self.assertIn("| n1 | n2 | 66.4 | 66 |", text)

    def test_latency_by_the_clients_region(self):
        def wan_line(msg):
            return f"2026-09-27 10:00:00,000{{GMT}}\tINFO\t[jepsen nemesis] jepsen.tuplesky.wan: {msg}\n"

        def op_line(ms, thread, msg):
            return f"2026-09-27 10:00:01,{ms}{{GMT}}\tINFO\t[{thread}] jepsen.print: {msg}\n"

        nodes = ["n1", "n2", "n3", "n4", "n5"]
        lines = [
            wan_line('WAN regions: {"n1" "us-east", "n2" "us-west", "n3" "eu-west", "n4" "us-east", "n5" "us-west"}'),
            wan_line("WAN clients: local"),
            wan_line("WAN round trip n1 -> n2 : 70.4 ms, profile 70 ms"),
            # Worker 0 (n1, us-east): a write in 40 ms; worker 3 (n4,
            # us-east): a read in 2 ms; worker 2 (n3, eu-west): a write in
            # 160 ms; worker 6 (n2, us-west, 6 mod 5): a fail, no latency.
            op_line("000", "jepsen worker 0", "0\t:invoke\t:write\t1"),
            op_line("000", "jepsen worker 3", "3\t:invoke\t:read\tnil"),
            op_line("000", "jepsen worker 2", "2\t:invoke\t:write\t2"),
            op_line("000", "jepsen worker 6", "6\t:invoke\t:cas\t[1 2]"),
            op_line("002", "jepsen worker 3", "3\t:ok\t:read\t1"),
            op_line("040", "jepsen worker 0", "0\t:ok\t:write\t1"),
            op_line("050", "jepsen worker 6", "6\t:fail\t:cas\t[1 2]"),
            op_line("160", "jepsen worker 2", "2\t:ok\t:write\t2"),
        ]
        self.assertEqual(js.parse_regions(lines)["n4"], "us-east")
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "jepsen.log"), "w") as f:
                f.writelines(lines)
            text = js.summarize(d, nodes, "Jepsen")
        self.assertIn("**Latency by the clients' region**", text)
        self.assertIn("| Region | Nodes | Clients | `ok`/s | All | `:read` | `:write` |", text)
        self.assertIn("| us-east | n1, n4 | 2 | ", text)
        row = next(l for l in text.splitlines() if l.startswith("| us-east |"))
        self.assertTrue(row.endswith("| 2 / 40 | 2 / 2 | 40 / 40 |"), row)
        row = next(l for l in text.splitlines() if l.startswith("| us-west |"))
        self.assertTrue(row.endswith("| - | - | - |"), row)
        self.assertIn("| eu-west | n3 | 1 | ", text)

    def test_missing_files_leave_sections_out(self):
        with tempfile.TemporaryDirectory() as empty:
            text = js.summarize(empty, [], "Jepsen")
        self.assertIn("no results.edn", text)
        self.assertIn("No `jepsen.log`", text)
        self.assertNotIn("Voters", text)


STRICT_VOTER = """coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true
recovered promise=None records=0 payloads=0 executed=0 history=0 frontier=0 position=0
metrics {"stages":[{"stage":"Materialization","metrics":{"Observed":{"entered":5,"completed":5,"refused":0,"latency":{"count":5,"total":{"secs":0,"nanos":50000000},"max":{"secs":0,"nanos":20000000}}}}}],"frontiers":{"Observed":{"journal":120,"materialized":120,"checkpoint":0}}}
"""

# Killed after its last interval line: what it had applied, and how much of
# that its projection held durably.
REPLAY_VOTER = STRICT_VOTER.replace(
    '"materialized":120,"checkpoint":0}', '"materialized":118,"checkpoint":0,"projection_durable":64}'
)


class ProfileTests(unittest.TestCase):
    """task-j06: the journal profile the voters ran, from their own metrics."""

    def summarize(self, voter, profile=None):
        with tempfile.TemporaryDirectory() as store:
            for node in ["n1", "n2"]:
                os.mkdir(os.path.join(store, node))
                with open(os.path.join(store, node, "coordd.log"), "w") as f:
                    f.write(voter)
            return js.summarize(store, ["n1", "n2"], "TupleSky", profile)

    def test_a_replay_run_shows_each_voters_projection_durable(self):
        text = self.summarize(REPLAY_VOTER, "replay")
        self.assertNotIn("dispatched as", text)
        self.assertIn("| Executed at end | Projection durable | Last role |", text)
        self.assertIn("| n1 | 1 | 0 | - | 64 of 118 | - |", text)
        self.assertIn("a `Materialization` entry is a working projection commit", text)
        self.assertIn("so under this profile it is the projection's last durable commit", text)
        self.assertIn("| n1 | Materialization | 5 | 0 | 10.00 | 20.0 | 0.1 |", text)

    def test_a_strict_run_has_no_projection_column_or_caption(self):
        text = self.summarize(STRICT_VOTER, "strict")
        self.assertNotIn("dispatched as", text)
        self.assertNotIn("Projection durable", text)
        self.assertNotIn("working projection commit", text)
        self.assertNotIn("last durable commit", text)

    def test_a_run_whose_voters_ran_another_profile_says_so_first(self):
        text = self.summarize(STRICT_VOTER, "replay")
        self.assertTrue(
            text.startswith(
                "## TupleSky\n\n**The voters ran the strict journal profile; this run was dispatched as replay.**"
            ),
            text[:200],
        )
        self.assertIn("dispatched as strict", self.summarize(REPLAY_VOTER, "strict"))

    def test_voters_that_report_no_frontiers_are_not_judged(self):
        # A build from before task-61's frontiers, or no metrics line at all.
        self.assertNotIn("dispatched as", self.summarize(VOTER, "replay"))


class PeggedLoopTests(unittest.TestCase):
    def test_no_list_is_no_section(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(js.pegged_loops(d), [])

    def test_each_stretch_then_each_profile(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "leader-profile-pegged.txt"), "w") as f:
                f.write("Restarted voters' loops at or above 0.9 of a core for 5 s or more, watched from A\n"
                        "n1 pid 7 (boot at tick 9): pegged from B, profiled into leader-profile-pegged-1.txt\n")
            with open(os.path.join(d, "leader-profile-pegged-1.txt"), "w") as f:
                f.write("pegged loop 1, restarted thread 7 (n1), 0.98 of a core; 1K samples\n"
                        "by object: coordd 99.00%\n"
                        "  60.00%  coordd  [.] coord_consensus::executor::next_executable\n")
            out = "\n".join(js.pegged_loops(d))
        self.assertIn("**Pegged loops**", out)
        self.assertIn("- n1 pid 7 (boot at tick 9): pegged from B", out)
        self.assertIn("**Pegged loop 1, profiled**", out)
        self.assertIn("next_executable", out)


class LeaderChangeTests(unittest.TestCase):
    """Each change of leader: the kill that answered it, the stall in
    `ok`s, whether the new leader had just been cut off or restarted, and
    its loop in the stall, with the frames its whole-run samples took."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        store = self.dir.name
        t0 = datetime.datetime(2026, 9, 27, 10, 0, 0)

        def at(s):
            return t0 + datetime.timedelta(seconds=s)

        def log(node, lines):
            os.makedirs(os.path.join(store, node))
            with open(os.path.join(store, node, "coordd.log"), "w") as f:
                f.write("2026-09-27 10:00:00 Jepsen starting /opt/tuplesky/coordd\ncoordd domain=d roles=[Voter]\n")
                for line in lines:
                    if isinstance(line, int):
                        line = f'metrics {{"cost":{{"Observed":{{"uptime":{{"secs":{line},"nanos":0}}}}}}}}'
                    f.write(line + "\n")

        log("n1", ["this voter leads ballot 0", 10])
        # n2 takes ballot 1 after n1's kill at +12; n3, cut off from +22 to
        # +27, takes ballot 2 from n2 with no kill.
        log("n2", [10, "this voter leads ballot 1", 20, 30, "this voter follows ballot 2 led by 03030303", 40])
        log("n3", [10, 20, 30, "this voter leads ballot 2", 40])
        # Ten `ok`s a second, none from +12 to +15 or from +33 to +36.
        self.client = [js.Op(at(i / 10), "jepsen worker 0", "0", "ok", ":read", "", "")
                       for i in range(450) if not (120 <= i < 150 or 330 <= i < 360)]

        def nem(s, f, v):
            return js.Op(at(s), "jepsen nemesis", ":nemesis", "info", f, v, "")

        self.nemesis = [
            nem(11, ":kill", ":primaries"), nem(12, ":kill", '{"n1" ""}'),
            nem(16, ":start", ":all"), nem(17, ":start", '{"n1" :started, "n2" :already-running}'),
            nem(21, ":start-partition", ":follower"),
            nem(22, ":start-partition", '[:isolated {"n3" #{"n1" "n2"}, "n1" #{"n3"}, "n2" #{"n3"}}]'),
            nem(27, ":stop-partition", "nil"), nem(27, ":stop-partition", ":network-healed"),
        ]
        # Loop CPU, cumulative: n3's at a full core from +33 to +36, the
        # others' at 0.1 throughout.
        rate = {101: lambda t: 0.1 * t, 102: lambda t: 0.1 * t,
                103: lambda t: 0.1 * min(t, 33) + 1.0 * max(0, min(t, 36) - 33) + 0.1 * max(0, t - 36)}
        with open(os.path.join(store, "cpu-samples-threads.csv"), "w") as f:
            f.write("time,pid,start,loop_cpu_s,loop_runq_s,workers_cpu_s,workers_runq_s,workers\n")
            for t in range(45):
                for pid, fn in rate.items():
                    f.write(f"2026-09-27 10:00:{t:02d}.000000,{pid},7,{fn(t):.4f},0,0,0,1\n")
        with open(os.path.join(store, "cpu-samples-nodes.csv"), "w") as f:
            f.write("pid,start,node\n101,7,n1\n102,7,n2\n103,7,n3\n")
        with open(os.path.join(store, "leader-profile-loops.txt"), "w") as f:
            f.write("Every coordd domain loop, sampled at 49 Hz\n")
            for t in (33, 34, 35):
                f.write(f"10:00:{t} 103 40 main;coordd::main;coord_consensus::follower::Follower::advance_campaign;"
                        "coord_consensus::recovery::entry_order;alloc::collections::btree::search::find_key_index\n")
                f.write(f"10:00:{t} 103 9 main;coordd::main;coord_consensus::follower::Follower::advance_campaign"
                        "::{{closure}};__memcmp_avx2_movbe\n")
            f.write("10:00:13 102 2 main;coordd::main;coord_daemon::node::Node::on_event\n")

    def tearDown(self):
        self.dir.cleanup()

    def changes(self) -> str:
        return "\n".join(js.leader_changes(self.client, self.nemesis, ["n1", "n2", "n3"], self.client[0].at, self.dir.name))

    def test_a_kill_answers_the_change_after_it_and_a_heal_can_take_the_lead(self):
        text = self.changes()
        self.assertIn("**Leader changes:** 2 after the first ballot, 1 after a kill of the leader and 1 with no kill before.", text)
        self.assertIn("| 1 | n2 | n1 | n1 at +12 | 3 (+12 to +15) | no | 0.10 | 0 | 2 samples |", text)
        self.assertIn("| 2 | n3 | n2 | none | 3 (+33 to +36) | cut off +22 to +27 | 1.00 | 3 | "
                      "147 samples: `recovery::entry_order` 82%, `Follower::advance_campaign` 18% |", text)

    def test_without_samples_the_loop_and_frames_are_empty(self):
        for name in ("cpu-samples-threads.csv", "leader-profile-loops.txt"):
            os.remove(os.path.join(self.dir.name, name))
        self.assertIn("| 2 | n3 | n2 | none | 3 (+33 to +36) | cut off +22 to +27 | - | 0 | - |", self.changes())

    def test_one_ballot_is_no_section(self):
        for node in ("n2", "n3"):
            os.remove(os.path.join(self.dir.name, node, "coordd.log"))
        self.assertEqual(self.changes(), "")

    def test_a_lead_line_is_timed_between_its_metrics_lines(self):
        lines = js.lead_lines(os.path.join(self.dir.name, "n2", "coordd.log"))
        self.assertEqual(lines, [(1, datetime.datetime(2026, 9, 27, 10, 0, 10), datetime.datetime(2026, 9, 27, 10, 0, 20))])


class RunQueueTests(unittest.TestCase):
    """task-d55: the domain loop's run-queue time, where the voters report
    it, is a column of its own; a run whose voters do not report it has
    none."""

    def summary(self, voter: str) -> str:
        with tempfile.TemporaryDirectory() as store:
            with open(os.path.join(store, "jepsen.log"), "w") as f:
                f.write(LOG)
            with open(os.path.join(store, "results.edn"), "w") as f:
                f.write(RESULTS)
            os.mkdir(os.path.join(store, "n1"))
            with open(os.path.join(store, "n1", "coordd.log"), "w") as f:
                f.write(voter)
            return js.summarize(store, ["n1"], "Jepsen")

    def test_a_voter_that_reports_its_run_queue_has_the_column(self):
        voter = VOTER.replace(
            '"process":{"secs":8,"nanos":0}}',
            '"process":{"secs":8,"nanos":0},"domain_scheduling":{"Observed":'
            '{"run_queue":{"secs":0,"nanos":600000000},"voluntary":900,"involuntary":40}}}',
        )
        self.assertNotEqual(voter, VOTER)
        self.assertEqual(js.parse_voter(voter.splitlines(keepends=True)).cost.run_queue, 0.6)
        text = self.summary(voter)
        self.assertIn("Materializer wait per command (ms) | Loop run queue per command (ms) |", text)
        self.assertIn("| 0.50 | 0.10 | 1.50 | 300 |", text)
        self.assertIn("run queue is the time", text)

    def test_a_voter_that_does_not_has_no_column(self):
        self.assertIsNone(js.parse_voter(VOTER.splitlines(keepends=True)).cost.run_queue)
        text = self.summary(VOTER)
        self.assertNotIn("run queue", text.lower())


def booted(at: str, executed: int, replayed: str | None = None) -> str:
    """One start of a replay voter: Jepsen's line and coordd's."""
    lines = [
        f"{at} Jepsen starting  /opt/tuplesky/coordd --config coordd.toml",
        "coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true",
        "storage projection=./state/gen-000001 journaled_through=Some(1) owed=0 baseline=0",
        f"recovered promise=None records={executed} payloads={executed} executed={executed} history=0 "
        f"frontier={executed} position={executed}",
    ]
    if replayed:
        lines.append(replayed)
    return "\n".join(lines) + "\n"


class LeadLineTests(unittest.TestCase):
    """A voter's uptime counts from its runtime, after the store opens, so
    its lines are its boot's start plus that time plus their uptime."""

    def test_a_boots_time_to_its_runtime_moves_its_lines(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "coordd.log")
            with open(path, "w") as f:
                f.write("2026-09-27 10:00:00 Jepsen starting /opt/tuplesky/coordd\ncoordd domain=d roles=[Voter]\n")
                f.write('metrics {"cost":{"Observed":{"uptime":{"secs":10,"nanos":0}}}}\n')
                f.write("2026-09-27 10:01:00 Jepsen starting /opt/tuplesky/coordd\ncoordd domain=d roles=[Voter]\n")
                f.write("this voter leads ballot 3\n")
                f.write('metrics {"cost":{"Observed":{"uptime":{"secs":10,"nanos":0}}}}\n')
            t = lambda s: datetime.datetime(2026, 9, 27, 10, 0, 0) + datetime.timedelta(seconds=s)
            self.assertEqual(js.lead_lines(path), [(3, t(60), t(70))])
            self.assertEqual(js.lead_lines(path, [(0.0, 0.0), (8.0, 7.0)]), [(3, t(68), t(78))])


class BootTests(unittest.TestCase):
    """task-d55: every start of every voter, with what its attach replayed."""

    LOG = (
        booted("2026-10-03 01:41:25", 0, "replayed records=0 from=0 through=0 took_ms=0.0 attach_ms=3.1")
        + booted("2026-10-03 01:43:05", 95, "replayed records=90 from=200 through=290 took_ms=41.5 attach_ms=52.0")
        # A build before task-d55 prints no `replayed` line.
        + booted("2026-10-03 01:44:00", 95)
    )

    def test_each_boot_is_parsed(self):
        boots = js.parse_voter(self.LOG.splitlines(keepends=True)).boot_rows
        self.assertEqual([b.started for b in boots], ["2026-10-03 01:41:25", "2026-10-03 01:43:05", "2026-10-03 01:44:00"])
        self.assertEqual(boots[1].replayed, (90, 200, 290, 41.5, 52.0))
        self.assertIsNone(boots[2].replayed)
        self.assertEqual([b.executed for b in boots], ["0", "95", "95"])

    def summarize(self, voter):
        with tempfile.TemporaryDirectory() as store:
            os.mkdir(os.path.join(store, "n1"))
            with open(os.path.join(store, "n1", "coordd.log"), "w") as f:
                f.write(voter)
            return js.summarize(store, ["n1"], "TupleSky", "replay")

    def test_the_table_has_a_row_a_boot(self):
        text = self.summarize(self.LOG)
        self.assertIn("**Boots** (every start of each voter", text)
        # No thread samples: the time to the runtime reads `-`.
        self.assertIn("| n1 | 1 | 2026-10-03 01:41:25 | 0 | 0 | 0 | 0.0 | 3.1 | - | - | 0 |", text)
        self.assertIn("| n1 | 2 | 2026-10-03 01:43:05 | 90 | 200 | 290 | 41.5 | 52.0 | - | - | 95 |", text)
        self.assertIn("| n1 | 3 | 2026-10-03 01:44:00 | - | - | - | - | - | - | - | 95 |", text)

    def test_a_boot_to_its_runtime_from_the_thread_samples(self):
        # Two processes on n1: the first sampled with its workers up, the
        # second with none for 3 s, its main thread at 0.8 of a core.
        rows = [("2026-10-03 01:41:26.0", 100, 1.0, 1), ("2026-10-03 01:43:05.5", 200, 0.1, 0),
                ("2026-10-03 01:43:06.5", 200, 0.9, 0), ("2026-10-03 01:43:07.5", 200, 1.7, 0),
                ("2026-10-03 01:43:08.5", 200, 2.5, 1)]
        threads = {}
        for when, pid, cpu, workers in rows:
            at = datetime.datetime.strptime(when, "%Y-%m-%d %H:%M:%S.%f")
            threads.setdefault(at, {})[(pid, pid)] = (cpu, 0.0, 0.0, 0.0, workers)
        named = {(100, 100): "n1", (200, 200): "n1", (300, 300): "n2"}
        delays = js.boot_delays(threads, named)
        self.assertEqual(delays["n1"][0], (0.0, 0.0))
        self.assertAlmostEqual(delays["n1"][1][0], 3.0)
        self.assertAlmostEqual(delays["n1"][1][1], 2.4)
        self.assertNotIn("n2", delays)

    def test_voters_that_report_no_replay_have_no_table(self):
        self.assertNotIn("**Boots**", self.summarize(REPLAY_VOTER))
        self.assertNotIn("**Boot phases**", self.summarize(REPLAY_VOTER))

    BOOT = (
        "boot journal_open_ms=120.5 projection_open_ms=3.0 baseline_ms=40.2 guard_scan_ms=1.5 attach_ms=900.0 "
        "intake_index_ms=210.0 intake_entries=4096 key_index_ms=480.5 key_versions=150000 "
        "recovery_replay_ms=8.5 recovery_rows=2000 replay_ms=12.0 "
        "protocol_read_ms=25.0 protocol_read_rss_mib=80.0 follower_ms=30.0 follower_rss_mib=95.0 restore_tails=12 "
        "voter_ms=60.0 total_ms=1125.2"
    )

    def test_a_boots_phases_from_its_boot_line(self):
        log = (
            booted("2026-10-03 01:41:25", 0, "replayed records=0 from=0 through=0 took_ms=0.0 attach_ms=3.1")
            + booted("2026-10-03 01:43:05", 95,
                     "replayed records=90 from=200 through=290 took_ms=41.5 attach_ms=52.0\n" + self.BOOT)
        )
        boots = js.parse_voter(log.splitlines(keepends=True)).boot_rows
        self.assertIsNone(boots[0].phases)
        self.assertEqual(boots[1].phases["key_index_ms"], 480.5)
        self.assertEqual(boots[1].phases["key_versions"], 150000)
        text = self.summarize(log)
        self.assertIn("**Boot phases** (#245", text)
        self.assertIn("| n1 | 1 | - | - | - | - | - | - | - | - | - | - | - | - | - | - | - | - |", text)
        self.assertIn(
            "| n1 | 2 | 120.5 | 3.0 | 40.2 | 1.5 | 210.0 | 480.5 | 8.5 | 12.0 | 900.0 | - | 25.0 | 30.0 | 60.0 | 1125.2 "
            "| 150000 | 4096 |",
            text,
        )



class CheckpointTests(unittest.TestCase):
    """task-d51: each voter's publications, and what each held the loop."""

    LOG = (
        "coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true\n"
        "checkpoint represented=4095 retired=true reclaimed=0 took_ms=171 loop_ms=4.5 pin_ms=0.1 export_ms=77.7 "
        "write_ms=82.2 drain_ms=0.0 sync_ms=3.8 append_ms=0.2 retire_ms=0.6 reclaim_ms=0.0\n"
        "checkpoint represented=8190 retired=true reclaimed=1 took_ms=240 loop_ms=12.5 pin_ms=0.1 export_ms=90.0 "
        "write_ms=100.0 drain_ms=2.0 sync_ms=0.0 append_ms=5.0 retire_ms=5.0 reclaim_ms=30.0\n"
        "this node could not publish a recovery checkpoint after 61000 ms: abandoned\n"
    )
    # task-d66: the domain thread's own time over each step; `-` off Linux.
    THREADS = (
        "checkpoint represented=4095 retired=true reclaimed=0 took_ms=171 loop_ms=4.5 pin_ms=0.1 export_ms=77.7 "
        "write_ms=82.2 drain_ms=0.0 sync_ms=3.8 append_ms=0.2 retire_ms=0.6 reclaim_ms=0.0 "
        "drain_cpu_ms=0.1 drain_runq_ms=0.0 sync_cpu_ms=0.2 sync_runq_ms=0.1 "
        "append_cpu_ms=0.1 append_runq_ms=0.0 retire_cpu_ms=0.4 retire_runq_ms=0.1\n"
        "checkpoint represented=8190 retired=true reclaimed=1 took_ms=240 loop_ms=40.0 pin_ms=0.1 export_ms=90.0 "
        "write_ms=100.0 drain_ms=30.0 sync_ms=0.0 append_ms=5.0 retire_ms=5.0 reclaim_ms=30.0 "
        "drain_cpu_ms=1.0 drain_runq_ms=25.0 sync_cpu_ms=0.0 sync_runq_ms=0.0 "
        "append_cpu_ms=1.5 append_runq_ms=0.5 retire_cpu_ms=2.0 retire_runq_ms=1.0\n"
        "checkpoint represented=12285 retired=true reclaimed=1 took_ms=200 loop_ms=8.0 pin_ms=0.1 export_ms=90.0 "
        "write_ms=100.0 drain_ms=2.0 sync_ms=0.0 append_ms=5.0 retire_ms=1.0 reclaim_ms=30.0 "
        "drain_cpu_ms=- drain_runq_ms=- sync_cpu_ms=- sync_runq_ms=- "
        "append_cpu_ms=- append_runq_ms=- retire_cpu_ms=- retire_runq_ms=-\n"
    )
    # Before task-d51 the line has no loop_ms.
    OLD = (
        "checkpoint represented=65527 retired=true reclaimed=0 took_ms=171 export_ms=77.7 write_ms=82.2 "
        "drain_ms=0.0 sync_ms=3.8 append_ms=0.2 retire_ms=0.6 reclaim_ms=0.0\n"
    )

    def summarize(self, voter):
        with tempfile.TemporaryDirectory() as store:
            os.mkdir(os.path.join(store, "n1"))
            with open(os.path.join(store, "n1", "coordd.log"), "w") as f:
                f.write(voter)
            return js.summarize(store, ["n1"], "TupleSky")

    def test_each_publication_is_parsed(self):
        v = js.parse_voter(self.LOG.splitlines(keepends=True))
        self.assertEqual(v.checkpoints, [(171, 4.5), (240, 12.5)])
        self.assertEqual(v.checkpoints_failed, 1)
        self.assertEqual(js.parse_voter(self.OLD.splitlines(keepends=True)).checkpoints, [(171, None)])

    def test_the_table_reads_the_loop(self):
        text = self.summarize(self.LOG)
        self.assertIn("**Checkpoints**", text)
        self.assertIn("| n1 | 2 | 1 | 8.5 | 12.5 | 1 | 240 | - | - |", text)

    def test_the_thread_readings_are_summed_over_the_steps(self):
        v = js.parse_voter(self.THREADS.splitlines(keepends=True))
        self.assertEqual(len(v.checkpoints), 3)
        # The third has no reading, so it is left out of both columns.
        self.assertEqual(v.checkpoint_threads, [(4.5, 0.8, 0.2), (40.0, 4.5, 26.5)])

    def test_the_table_reads_the_thread_at_the_mean_and_the_longest(self):
        text = self.summarize(self.THREADS)
        self.assertIn("| n1 | 3 | 0 | 17.5 | 40.0 | 1 | 240 | 2.6 / 4.5 | 13.3 / 26.5 |", text)

    def test_a_line_without_loop_ms_leaves_its_columns_empty(self):
        self.assertIn("| n1 | 1 | 0 | - | - | - | 171 |", self.summarize(self.OLD))

    def test_no_publication_no_table(self):
        self.assertNotIn("**Checkpoints**", self.summarize(REPLAY_VOTER))

    def test_the_images_cost_a_record_represented(self):
        # task-d92's C10: 167.7 ms of export and 182.2 of write over 12,285
        # records represented, the last publication at 8190.
        self.assertIn("| n1 | 2 | 1 | 8.5 | 12.5 | 1 | 240 | - | - | 8190 | 13.65 / 14.83 |", self.summarize(self.LOG))

    def test_journal_groups_and_commits_per_command(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0},
                "journal_appends": 800, "projection_commits": 500, "journal_syncs": {"Observed": 820}}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        text = self.summarize(line)
        self.assertIn("**Journal groups and projection commits**", text)
        self.assertIn("| n1 | 1000 | 800 | 1.25 | 500 | 2.00 | 0.82 |", text)
        self.assertNotIn("Groups: protocol", text)
        # task-d84's groups by what they carried, where the line has them.
        cost["journal_groups"] = {"protocol": 300, "application": 200, "both": 290, "other": 10}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertIn("| n1 | 1000 | 800 | 1.25 | 500 | 2.00 | 0.82 | 300 / 200 / 290 / 10 |", self.summarize(line))

    def test_the_intake_index_from_the_metrics_line(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0}}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        # A build from before task-d113: no table.
        self.assertNotIn("**The intake index**", self.summarize(line))
        cost["intake_index"] = {"entries": 40, "bytes": 4096, "executed": 800, "executed_bytes": 2 * 2**20}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        text = self.summarize(line)
        self.assertIn("**The intake index**", text)
        self.assertIn("| n1 | 1000 | 40 | 0.00 | 800 | 2.00 | 0.80 |", text)

    def test_what_ended_each_hold(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0}}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertNotIn("**What ended each hold**", self.summarize(line))
        # A build with the counts but no hold: no table either.
        cost["hold_ends"] = {"full": 0, "deadline": 0, "read": 0, "settle": 0, "other": 0}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertNotIn("**What ended each hold**", self.summarize(line))
        cost["hold_ends"] = {"full": 10, "deadline": 5, "read": 80, "settle": 3, "other": 2}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        text = self.summarize(line)
        self.assertIn("**What ended each hold**", text)
        self.assertIn("| n1 | 100 | 10 (10%) | 5 (5%) | 80 (80%) | 3 (3%) | 2 (2%) |", text)

    def test_the_voters_table_shows_the_history_sweep(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0}}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        # A build from before task-d110: no column, no caption.
        text = self.summarize(line)
        self.assertNotIn("History: records", text)
        self.assertNotIn("cost.history", text)
        cost["history"] = {"records": 5200, "kept": 1400, "sweeps": 3}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        text = self.summarize(line)
        self.assertIn("| Executed at end | History: records / kept / sweeps | Last role |", text)
        self.assertIn("| 5200 / 1400 / 3 |", text)
        self.assertIn("`cost.history` (task-d110)", text)
        self.assertNotIn("execution order (#221)", text)
        # A build that forgets history in execution order: the other maps too.
        cost["history"] = {"records": 1500, "kept": 0, "sweeps": 0, "entries": 4100, "largest_map": 1500}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        text = self.summarize(line)
        self.assertIn("| 1500 / 0 / 0; 4100 in the other maps, largest 1500 |", text)
        self.assertIn("execution order (#221)", text)

    def test_admission_refusals_summed_over_boots(self):
        with tempfile.TemporaryDirectory() as store:
            os.mkdir(os.path.join(store, "n1"))
            with open(os.path.join(store, "n1", "coordd.log"), "w") as f:
                f.write("coordd domain=d roles=[Voter]\n"
                        "admission: per_second=1000 rate_limited=1 session_busy=0 other=0\n"
                        "admission: per_second=1000 rate_limited=4 session_busy=1 other=0\n"
                        "coordd domain=d roles=[Voter]\n"
                        "admission: per_second=1000 rate_limited=2 session_busy=0 other=3 collection_bound=5\n")
            text = js.admission_table(store, ["n1"])
        self.assertIn("**Admission** (each frontend's `admission` line", "\n".join(text))
        # The last line of each boot, summed: 4 + 2 rate-limited; the first
        # boot's build had no collector's bound, the second's 5.
        self.assertIn("| n1 | 2 | 1000 | 6 | 1 | 3 | 5 |", text)
        with tempfile.TemporaryDirectory() as store:
            os.mkdir(os.path.join(store, "n1"))
            with open(os.path.join(store, "n1", "coordd.log"), "w") as f:
                f.write("coordd domain=d roles=[Voter]\n"
                        "admission: per_second=1000 rate_limited=0 session_busy=0 other=0\n")
            self.assertIn("| n1 | 1 | 1000 | 0 | 0 | 0 | - |", js.admission_table(store, ["n1"]))
            self.assertEqual(js.admission_table(store, ["n1", "n2"])[-2], "| n1 | 1 | 1000 | 0 | 0 | 0 | - |")
        with tempfile.TemporaryDirectory() as store:
            os.mkdir(os.path.join(store, "n1"))
            with open(os.path.join(store, "n1", "coordd.log"), "w") as f:
                f.write("coordd domain=d roles=[Voter]\n")
            self.assertEqual(js.admission_table(store, ["n1"]), [])

    def test_offers_and_a_full_table(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0}}
        snapshot = {"stages": [], "cost": {"Observed": cost}}
        line = lambda: "metrics " + json.dumps(snapshot) + "\n"
        self.assertNotIn("**Offers and a full table**", self.summarize(line()))
        # #297 put the offers at the line's top level, and table_full in cost.
        snapshot["offers"] = {"reoffered": 4, "solicited": 7, "refused": 0, "returned": 3000,
                              "unreturnable": 2, "kept": 50, "returned_again": 48, "kept_now": 0}
        cost["table_full"] = 1234
        text = self.summarize(line())
        self.assertIn("**Offers and a full table** (#297, #298", text)
        self.assertIn("| n1 | 4 | 7 | 0 | 3000 | 48 | 50 | 0 | 2 | 0.050 | 0.048 | 0.002 | 1234 |", text)

    def test_batching_by_voter(self):
        cost = {"executed": 2000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 10, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 5},
                "flushes": {"flushes": 500, "peer_events": 1500, "api_events": 500},
                "proposals": {"proposals": 400, "frames": 50}}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        text = self.summarize(line)
        self.assertIn("**Batching by voter** (each voter", text)
        self.assertIn("| n1* | 2000 | 500 | 4.00 | 4.00 | 50 | - | - | - | 8.00 | - | - |", text)

    def test_the_quic_paths(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0}}
        snapshot = {"stages": [], "cost": {"Observed": cost}}
        line = lambda: "metrics " + json.dumps(snapshot) + "\n"
        # A build from before #297: no table.
        self.assertNotIn("**QUIC paths**", self.summarize(line()))
        path = lambda plane, lane, replica, rtt, least, sent, lost: {
            "plane": plane, "lane": lane, "role": "Voter", "replica": replica, "rtt_micros": rtt,
            "min_rtt_micros": least, "cwnd": 120000, "congestion_events": 2, "lost_packets": lost,
            "lost_bytes": lost * 1200, "sent_packets": sent}
        snapshot["paths"] = [path("Peer", "Control", "02020202", 70000, 69000, 5000, 5),
                             path("Peer", "Bulk", "02020202", 70000, 69000, 0, 0),
                             path("Api", "Control", "aa", 70000, 68000, 300, 3),
                             path("Api", "Control", "bb", 140000, 139000, 100, 1)]
        text = self.summarize(line())
        self.assertIn("**QUIC paths** (#297", text)
        self.assertIn("| n1 | peer | Control | 02020202 | 70.0 | 69.0 | 120000 | 2 | 5 | 5000 | 0.10% |", text)
        self.assertNotIn("| n1 | peer | Bulk |", text)
        self.assertIn("| n1 | api (2 paths) | - | - | - | 68.0 | - | 4 | 4 | 400 | 1.00% |", text)
        self.assertNotIn("samples shorter than the path can carry:", text)
        # A sample shorter than the path can carry stays as its least for good.
        snapshot["paths"][0]["min_rtt_micros"] = 199
        self.assertIn("**Finding: 1 busy peer path(s) keep a least round trip under a quarter", self.summarize(line()))

    def test_the_leader_relay_and_proposal_frames(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0}}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        # A build from before task-d102: no table.
        self.assertNotIn("**Leader relay and proposal frames**", self.summarize(line))
        cost["relay"] = {"relayed": 900, "fallbacks": 12, "not_leading": 3}
        cost["proposals"] = {"proposals": 4000, "proposal_bytes": 480000, "payload_bytes": 96000,
                             "frames": 500, "framed": 2000, "frontiers": 3000, "frontier_bytes": 60000}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        text = self.summarize(line)
        self.assertIn("**Leader relay and proposal frames** (task-d102", text)
        self.assertIn("| n1 | 900 | - | 12 | 3 | - | - | - | - | - | - | 4000 | 500 (4.0) | 480.0 | 96.0 | 3000 | 60.0 | - | - |", text)
        # A build with #230's follower counts.
        cost["relay"].update({"frames_taken": 700, "payloads_taken": 2800, "known": 40, "not_taken": 5})
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertIn("| n1 | 900 | - | 12 | 3 | 700 | 2800 | 40 | 5 | - | - | 4000 |", self.summarize(line))
        # #296's kept payloads and #300's asks of the leader alone.
        cost["relay"].update({"kept": 30, "kept_taken": 25, "asked_leader": 9})
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertIn("| n1 | 900 | 9 | 12 | 3 | 700 | 2800 | 40 | 5 | 30 | 25 | 4000 |", self.summarize(line))
        for key in ("frames_taken", "payloads_taken", "known", "not_taken", "kept", "kept_taken", "asked_leader"):
            del cost["relay"][key]
        # The loop's flushes, task-d73's causes beside task-d102's events.
        cost["flushes"] = {"idle": 50, "events": 10, "queued": 0, "appending": 5,
                           "flushes": 60, "api_events": 120, "peer_events": 300, "by_events": [0] * 9}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertIn("| 3000 | 60.0 | 60 | 2.00 / 5.00 |", self.summarize(line))
        del cost["flushes"]
        # A follower that never led: its relay, no frames.
        cost["proposals"] = {"proposals": 0, "proposal_bytes": 0, "payload_bytes": 0,
                             "frames": 0, "framed": 0, "frontiers": 0, "frontier_bytes": 0}
        line = "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertIn("| n1 | 900 | - | 12 | 3 | - | - | - | - | - | - | 0 | 0 (-) | 0.0 | 0.0 | 0 | 0.0 | - | - |", self.summarize(line))

    def test_the_hand_offs_by_cause(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0}}
        line = lambda: "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        # A build from before task-d115: no table.
        self.assertNotIn("**Hand-offs by cause**", self.summarize(line()))
        cost["hand_offs"] = {"bound": 10, "flush": 200, "idle": 150, "answer": 30, "watch": 0}
        text = self.summarize(line())
        self.assertIn("**Hand-offs by cause** (task-d115", text)
        self.assertIn("| n1 | 10 | 200 | 150 | 30 | 0 | 390 | - | 0.390 |", text)
        cost["flushes"] = {"idle": 50, "events": 10, "queued": 0, "appending": 5,
                           "flushes": 260, "api_events": 120, "peer_events": 300, "by_events": [0] * 9}
        self.assertIn("| n1 | 10 | 200 | 150 | 30 | 0 | 390 | 1.50 | 0.390 |", self.summarize(line()))

    def test_the_gate(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0}}
        line = lambda: "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertNotIn("**Gate**", self.summarize(line()))
        cost["gate"] = {"denied": 3, "deferred": 41, "remembered": 7}
        text = self.summarize(line())
        self.assertIn("**Gate** (#268", text)
        self.assertIn("| n1 | 3 | 41 | 7 |", text)

    def test_the_refused_voter_names(self):
        cost = {"executed": 1000, "busy": {"secs": 1, "nanos": 0}, "uptime": {"secs": 60, "nanos": 0},
                "recent": {"Unavailable": "NotInstrumented"}, "reads": {"served": 0},
                "traffic": {"Observed": {"sent_frames": 1}}}
        line = lambda: "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"
        self.assertNotIn("**Refused voter names**", self.summarize(line()))
        cost["traffic"]["Observed"]["refused_voter_names"] = 0
        self.assertIn("**Refused voter names** (#272", self.summarize(line()))
        self.assertIn("0 at every voter (1)", self.summarize(line()))
        cost["traffic"]["Observed"]["refused_voter_names"] = 2
        self.assertIn("NOT ZERO: n1 2.", self.summarize(line()))



class CarryReadingTests(unittest.TestCase):
    """The readings the L4/L7 carry asks for: task-d97's tails, the read
    wait's parts, the leader's groups per `metrics` line, the replicated
    features' status, and the early copies."""

    @staticmethod
    def line(executed, appends, commits, uptime, served=0, extra=None):
        d = lambda s: {"secs": int(s), "nanos": int(round((s - int(s)) * 1e9))}
        cost = {"executed": executed, "busy": d(1), "uptime": d(uptime),
                "recent": {"Unavailable": "NotInstrumented"},
                "reads": {"served": served, "refused": 0, "rounds": served, "confirmed": served,
                          "waited_ms": 3 * served, "waited_confirm_ms": served, "waited_index_ms": 2 * served},
                "journal_appends": appends, "projection_commits": commits}
        cost.update(extra or {})
        return "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"

    def summarize(self, logs, files=None):
        with tempfile.TemporaryDirectory() as store:
            for node, text in logs.items():
                os.mkdir(os.path.join(store, node))
                with open(os.path.join(store, node, "coordd.log"), "w") as f:
                    f.write(text)
            for (node, name), text in (files or {}).items():
                os.makedirs(os.path.join(store, node), exist_ok=True)
                with open(os.path.join(store, node, name), "w") as f:
                    f.write(text)
            return js.summarize(store, sorted(logs), "TupleSky")

    def test_the_tails_and_the_read_waits_parts_by_voter(self):
        # 98 waits of 1 ms, one of 12 ms and one of 40 ms (command_cost's).
        waits = {"buckets": [[35, 98], [49, 1], [56, 1]], "max": {"secs": 0, "nanos": 40_000_000}}
        extra = {"release": {"commands": 100, "distributions": {"whole": waits}},
                 "resends": {"calls": 4, "scanned": 8, "time": {"secs": 0, "nanos": 4_000_000},
                             "longest": {"secs": 0, "nanos": 2_000_000}, "early": 37}}
        text = self.summarize({"n1": self.line(100, 50, 40, 10, served=10, extra=extra),
                               "n2": self.line(100, 50, 40, 10)})
        self.assertIn("**Tails of the waits**", text)
        self.assertIn("| Wait | n1 | n2 |", text)
        self.assertIn("| Leader: learned to released | 1.02 / 12.29 / 40.0 | - |", text)
        self.assertNotIn("Leader: of it, the group's journal sync", text)
        # 10 reads: 1 ms to confirm, 1 more to the index, 1 more to answer.
        self.assertIn("| Read wait, mean: confirmation / the index after it / the answer after the index "
                      "| 1.00/1.00/1.00 | - |", text)
        self.assertIn("| Early copies (task-d98) |", text)
        self.assertIn("| n1 | 4 | 1.000 | 2.00 | 2.0 | 0 / 0 / 0 | 37 |", text)

    def test_a_voter_that_only_refused_reads_has_no_mean_wait(self):
        waits = {"buckets": [[35, 1]], "max": {"secs": 0, "nanos": 1_000_000}}
        refusing = self.line(100, 50, 40, 10, extra={"release": {"distributions": {"whole": waits}}})
        refusing = refusing.replace('"refused": 0', '"refused": 3')
        text = self.summarize({"n1": self.line(100, 50, 40, 10, served=10), "n2": refusing})
        self.assertIn("| Read wait, mean: confirmation / the index after it / the answer after the index "
                      "| 1.00/1.00/1.00 | - |", text)

    def test_a_build_without_distributions_prints_no_tails(self):
        text = self.summarize({"n1": self.line(100, 50, 40, 10, served=10)})
        self.assertNotIn("**Tails of the waits**", text)

    def test_the_leaders_groups_per_metrics_line(self):
        leader = ("coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true\n"
                  + self.line(100, 80, 50, 10, served=5) + self.line(300, 180, 100, 20, served=9)
                  + self.line(600, 330, 160, 30, served=12))
        text = self.summarize({"n1": leader, "n2": self.line(600, 330, 160, 30)})
        self.assertIn("The leader's (n1) commands, journal groups and projection commits per", text)
        self.assertIn("| 20 | 200 | 100 | 2.00 | 50 | 4.00 |", text)
        self.assertIn("| 30 | 300 | 150 | 2.00 | 60 | 5.00 |", text)

    def test_the_features_at_start_and_end(self):
        held = ("epoch 3 leader ab12 (this node)\nactive early-proposal,release-at-execution\nactivating -\n"
                "voter ab12 advertised early-proposal,release-at-execution prepared - held early-proposal,release-at-execution\n"
                "voter cd34 advertised early-proposal,release-at-execution prepared - held early-proposal\n")
        follower = ("epoch 3 leader ab12 (not this node: its view is not the domain's)\n"
                    "active early-proposal,release-at-execution\nactivating -\n")
        text = self.summarize(
            {"n1": self.line(1, 1, 1, 1), "n2": self.line(1, 1, 1, 1)},
            {("n1", "features-start.txt"): held, ("n1", "features-end.txt"): held,
             ("n2", "features-start.txt"): follower, ("n2", "features-end.txt"): "no admin socket\n"})
        self.assertIn("**Replicated features**", text)
        self.assertIn("| n1 | early-proposal,release-at-execution (leads) | 1 of 2 "
                      "| early-proposal,release-at-execution (leads) | 1 of 2 |", text)
        self.assertIn("| n2 | early-proposal,release-at-execution |  | no admin socket |  |", text)

    def test_the_features_after_an_activation_under_load(self):
        start = ("epoch 3 leader ab12 (this node)\nactive early-proposal\nactivating -\n"
                 "voter ab12 advertised early-proposal,answer-on-release prepared - held early-proposal\n")
        late = ("epoch 3 leader ab12 (this node)\nactive early-proposal,answer-on-release\nactivating -\n"
                "voter ab12 advertised early-proposal,answer-on-release prepared - held early-proposal,answer-on-release\n")
        text = self.summarize(
            {"n1": self.line(1, 1, 1, 1), "n2": self.line(1, 1, 1, 1)},
            {("n1", "features-start.txt"): start, ("n1", "features-late.txt"): late,
             ("n1", "features-end.txt"): late, ("n2", "features-end.txt"): late})
        self.assertIn("After the activation under load: active", text)
        self.assertIn("| n1 | early-proposal (leads) | 1 of 1 | early-proposal,answer-on-release (leads) | 1 of 1 "
                      "| early-proposal,answer-on-release (leads) | 1 of 1 |", text)
        self.assertIn("| n2 | - |  | - |  | early-proposal,answer-on-release (leads) | 1 of 1 |", text)

    def test_a_run_that_activated_nothing_prints_no_features(self):
        self.assertNotIn("**Replicated features**", self.summarize({"n1": self.line(1, 1, 1, 1)}))

    def test_every_voters_features_at_genesis_without_an_activation(self):
        both = "decided-nothing,release-at-execution"
        leader = (f"epoch 1 leader ab12 (this node)\nactive {both}\nactivating -\n"
                  f"voter ab12 advertised {both} prepared - held {both}\n"
                  f"voter cd34 advertised {both} prepared - held {both}\n")
        follower = f"epoch 1 leader ab12 (not this node: its view is not the domain's)\nactive {both}\nactivating -\n"
        text = self.summarize(
            {"n1": self.line(1, 1, 1, 1), "n2": self.line(1, 1, 1, 1)},
            {("n1", "features-genesis.txt"): leader, ("n1", "features-end.txt"): leader,
             ("n2", "features-genesis.txt"): follower, ("n2", "features-end.txt"): follower})
        self.assertIn("| Node | At genesis: active | Holding, at genesis | At end: active | Holding, at end |", text)
        self.assertNotIn("At start: active", text)
        self.assertIn(f"| n1 | {both} (leads) | 2 of 2 | {both} (leads) | 2 of 2 |", text)
        self.assertIn(f"| n2 | {both} |  | {both} |  |", text)

    def test_a_featureless_genesis_then_an_activation(self):
        start = ("epoch 1 leader ab12 (this node)\nactive release-at-execution\nactivating -\n"
                 "voter ab12 advertised release-at-execution prepared - held release-at-execution\n")
        text = self.summarize(
            {"n1": self.line(1, 1, 1, 1), "n2": self.line(1, 1, 1, 1)},
            {("n1", "features-genesis.txt"): "epoch 1 leader ab12 (this node)\nactive -\nactivating -\n",
             ("n1", "features-start.txt"): start, ("n1", "features-end.txt"): start,
             ("n2", "features-genesis.txt"): "no admin socket\n"})
        self.assertIn("| Node | At genesis: active | Holding, at genesis | At start: active | Holding, at start "
                      "| At end: active | Holding, at end |", text)
        self.assertIn("| n1 | none (leads) | 0 of 0 | release-at-execution (leads) | 1 of 1 "
                      "| release-at-execution (leads) | 1 of 1 |", text)
        self.assertIn("| n2 | no admin socket |  | - |  | - |  |", text)


class RunnerCpuTests(unittest.TestCase):
    """Where the runner's CPU went over the workload, from the sampler's
    rows around it: the first invocation (10:00:01) to the final heal
    (10:00:40), one operation completed in it."""

    SAMPLES = (
        "time,host_busy_s,host_total_s,cpus,servers_s,clients_s,jvm_s,plumbing_s\n"
        "2026-09-27 10:00:00.500000,0.00,0.00,4,0.00,0.00,0.00,0.00\n"
        "2026-09-27 10:00:20.000000,40.00,80.00,4,20.00,4.00,10.00,1.00\n"
        "2026-09-27 10:00:41.500000,82.00,164.00,4,40.00,8.00,20.00,2.00\n"
        "2026-09-27 10:01:50.000000,300.00,440.00,4,90.00,9.00,180.00,3.00\n"
    )

    def summary(self, samples):
        with tempfile.TemporaryDirectory() as store:
            with open(os.path.join(store, "jepsen.log"), "w") as f:
                f.write(LOG)
            with open(os.path.join(store, "results.edn"), "w") as f:
                f.write(RESULTS)
            if samples is not None:
                with open(os.path.join(store, "cpu-samples.csv"), "w") as f:
                    f.write(samples)
            return js.summarize(store, ["n1", "n2"], "Jepsen")

    def test_the_rows_around_the_workload_are_differenced(self):
        text = self.summary(self.SAMPLES)
        self.assertIn("over the 41 s between the samples around the workload, 4 CPUs", text)
        self.assertIn("over the 1 operations completed in that time", text)
        self.assertIn("| the servers under test | 40.0 | 0.98 | 40000.00 |", text)
        self.assertIn("| their Jepsen clients (shims) | 8.0 | 0.20 | 8000.00 |", text)
        self.assertIn("| Jepsen's JVM | 20.0 | 0.49 | 20000.00 |", text)
        self.assertIn("| everything else (the kernel's interrupts included) | 12.0 | 0.29 | 12000.00 |", text)
        self.assertIn("| **the host, busy** | 82.0 | 2.00 | 82000.00 |", text)
        self.assertIn("| idle | 82.0 | 2.00 | - |", text)

    def test_no_samples_no_table(self):
        self.assertNotIn("Runner CPU", self.summary(None))

    def test_samples_that_do_not_bracket_the_workload_are_left_out(self):
        late = self.SAMPLES.splitlines(keepends=True)
        self.assertNotIn("Runner CPU", self.summary(late[0] + "".join(late[3:])))

    def test_a_row_that_does_not_parse_drops_the_table(self):
        self.assertNotIn("Runner CPU", self.summary(self.SAMPLES + "garbage,1,2,3,4,5,6,7\n"))

    def test_steal_is_its_own_row_and_not_everything_else(self):
        samples = "".join(
            line.rstrip("\n") + ("," + steal if i else ",steal_s") + "\n"
            for i, (line, steal) in enumerate(zip(self.SAMPLES.splitlines(), ("", "0.00", "1.00", "5.00", "9.00")))
        )
        text = self.summary(samples)
        self.assertIn("| everything else (the kernel's interrupts included) | 7.0 | 0.17 | 7000.00 |", text)
        self.assertIn("| steal (the VM runnable, its hypervisor running something else) | 5.0 | 0.12 | 5000.00 |", text)
        self.assertIn("| **the host, busy** | 82.0 | 2.00 | 82000.00 |", text)


class LeaderLoopTests(unittest.TestCase):
    """The leader's loop against the host's idle, from the sampler's
    thread rows: two voters, n1's loop the busier in the first second and
    n2's in the second, over the samples around the workload (10:00:00.5
    to 10:00:41.5, with one at 10:00:20 between)."""

    SAMPLES = (
        "time,host_busy_s,host_total_s,cpus,servers_s,clients_s,jvm_s,plumbing_s,steal_s\n"
        "2026-09-27 10:00:00.500000,0.00,0.00,4,0.00,0.00,0.00,0.00,0.00\n"
        "2026-09-27 10:00:20.000000,58.50,78.00,4,20.00,4.00,10.00,1.00,1.95\n"
        "2026-09-27 10:00:41.500000,144.50,164.00,4,40.00,8.00,20.00,2.00,1.95\n"
    )
    THREADS = (
        "time,pid,start,loop_cpu_s,loop_runq_s,workers_cpu_s,workers_runq_s,workers\n"
        "2026-09-27 10:00:00.500000,101,7,1.0,1.0,1.0,1.0,4\n"
        "2026-09-27 10:00:00.500000,102,7,1.0,1.0,1.0,1.0,4\n"
        "2026-09-27 10:00:20.000000,101,7,10.75,20.5,5.0,9.0,4\n"
        "2026-09-27 10:00:20.000000,102,7,2.0,2.0,3.0,3.0,4\n"
        "2026-09-27 10:00:41.500000,101,7,11.75,21.5,7.0,11.0,4\n"
        "2026-09-27 10:00:41.500000,102,7,23.5,2.0,9.0,13.0,4\n"
    )

    def summary(self, threads):
        with tempfile.TemporaryDirectory() as store:
            for name, text in (("jepsen.log", LOG), ("results.edn", RESULTS), ("cpu-samples.csv", self.SAMPLES)):
                with open(os.path.join(store, name), "w") as f:
                    f.write(text)
            if threads is not None:
                with open(os.path.join(store, "cpu-samples-threads.csv"), "w") as f:
                    f.write(threads)
            return js.summarize(store, ["n1", "n2"], "Jepsen")

    def test_the_leader_is_the_busiest_loop_in_each_second(self):
        text = self.summary(self.THREADS)
        self.assertIn("once a second over the 2 seconds between the samples around the workload", text)
        # 19.5 s then 21.5 s: idle 1.00 then 0.00 cores; steal 0.10 then
        # 0; the leader n1 (500 ms/s of CPU, 1000 ms/s queued) then n2
        # (1000 ms/s of CPU, none queued).
        self.assertIn("| host idle (cores) | 0.50 | 0.00 | 1.00 |", text)
        self.assertIn("| steal (cores) | 0.05 | 0.00 | 0.10 |", text)
        self.assertIn("| leader's loop CPU (ms/s) | 750 | 1000 | 500 |", text)
        self.assertIn("| leader's loop run queue (ms/s) | 500 | 0 | 1000 |", text)
        self.assertIn("The voters' tokio threads, the transport's workers and the blocking pool (2 voters, up to 4 each): CPU 14.0 s (0.34 cores, 14000.00 ms per operation), "
                      "run queue 22.0 s (0.54 cores, 22000.00 ms per operation).", text)

    def test_a_correlation_needs_three_seconds(self):
        self.assertIn("second by second: -.", self.summary(self.THREADS))

    def test_no_thread_samples_no_table(self):
        self.assertNotIn("leader's loop and the host's idle", self.summary(None))
        self.assertNotIn("leader's loop and the host's idle", self.summary(self.THREADS + "garbage\n" + "x,1,2,3,4,5,6,7\n"))



class WakeupTests(unittest.TestCase):
    """task-d91's R4: each voter's threads by kind, from the sampler's
    --wakeups rows around the workload (one operation completed in it)."""

    WAKES = (
        "time,pid,start,kind,threads,cpu_s,runq_s,slices\n"
        "2026-09-27 10:00:00.500000,101,7,domain loop,1,1.0,0.5,100\n"
        "2026-09-27 10:00:00.500000,101,7,tokio threads,2,1.0,1.0,1000\n"
        "2026-09-27 10:00:00.500000,102,7,domain loop,1,1.0,0.0,100\n"
        "2026-09-27 10:00:41.500000,102,7,domain loop,1,1.5,0.0,200\n"
        "2026-09-27 10:00:41.500000,101,7,checkpoint,1,0.1,0.02,10\n"
        "2026-09-27 10:00:41.500000,101,7,tokio threads,2,2.0,3.0,3000\n"
        "2026-09-27 10:00:41.500000,101,7,domain loop,1,3.0,1.5,600\n"
    )

    def summary(self, wakes):
        with tempfile.TemporaryDirectory() as store:
            for name, text in (("jepsen.log", LOG), ("results.edn", RESULTS),
                               ("cpu-samples.csv", LeaderLoopTests.SAMPLES)):
                with open(os.path.join(store, name), "w") as f:
                    f.write(text)
            if wakes is not None:
                with open(os.path.join(store, "cpu-samples-wakeups.csv"), "w") as f:
                    f.write(wakes)
            return js.summarize(store, ["n1", "n2"], "Jepsen")

    def test_each_kind_per_operation_and_per_wakeup_leader_first(self):
        text = self.summary(self.WAKES)
        self.assertIn("over the 41 s between the samples around the workload", text)
        rows = [line for line in text.splitlines() if line.startswith(("| 101", "| 102"))]
        self.assertEqual(rows, [
            "| 101 (leader) | domain loop | 1 | 500.00 | - | 2000 | 4000 | 1000.00 |",
            "| 101 (leader) | tokio threads | 2 | 2000.00 | - | 1000 | 500 | 2000.00 |",
            # A kind first seen inside the window counts from nothing.
            "| 101 (leader) | checkpoint | 1 | 10.00 | - | 2000 | 10000 | 20.00 |",
            "| 102 | domain loop | 1 | 100.00 | - | 0 | 5000 | 0.00 |",
        ])

    def test_a_voter_restarted_in_the_window_counts_both_boots(self):
        # 102 killed after 10:00:20, its new boot 103 started before 10:00:41.
        wakes = (
            "time,pid,start,kind,threads,cpu_s,runq_s,slices\n"
            "2026-09-27 10:00:00.500000,101,7,domain loop,1,1.0,0.5,100\n"
            "2026-09-27 10:00:00.500000,102,7,domain loop,1,1.0,0.0,100\n"
            "2026-09-27 10:00:20.000000,101,7,domain loop,1,2.0,1.0,300\n"
            "2026-09-27 10:00:20.000000,102,7,domain loop,1,1.2,0.0,150\n"
            "2026-09-27 10:00:41.500000,101,7,domain loop,1,3.0,1.5,600\n"
            "2026-09-27 10:00:41.500000,103,9,domain loop,1,0.4,0.0,40\n"
        )
        rows = [line for line in self.summary(wakes).splitlines() if line.startswith(("| 101", "| 102", "| 103"))]
        self.assertEqual(rows, [
            "| 101 (leader) | domain loop | 1 | 500.00 | - | 2000 | 4000 | 1000.00 |",
            "| 102 | domain loop | 1 | 50.00 | - | 0 | 4000 | 0.00 |",
            "| 103 | domain loop | 1 | 40.00 | - | 0 | 10000 | 0.00 |",
        ])

    def test_parks_per_operation_from_a_sampler_that_counts_them(self):
        wakes = (
            "time,pid,start,kind,threads,cpu_s,runq_s,slices,parks\n"
            "2026-09-27 10:00:00.500000,101,7,domain loop,1,1.0,0.5,100,80\n"
            "2026-09-27 10:00:00.500000,101,7,tokio threads,1,1.0,1.0,1000,900\n"
            "2026-09-27 10:00:41.500000,101,7,tokio threads,1,2.0,3.0,3000,2500\n"
            "2026-09-27 10:00:41.500000,101,7,domain loop,1,3.0,1.5,600,480\n"
        )
        rows = [line for line in self.summary(wakes).splitlines() if line.startswith("| 101")]
        self.assertEqual(rows, [
            "| 101 (leader) | domain loop | 1 | 500.00 | 400.00 | 2000 | 4000 | 1000.00 |",
            "| 101 (leader) | tokio threads | 1 | 2000.00 | 1600.00 | 1000 | 500 | 2000.00 |",
        ])

    def test_no_file_or_a_row_that_does_not_parse_no_table(self):
        self.assertNotIn("Wakeups and the wait for a core", self.summary(None))
        self.assertNotIn("Wakeups and the wait for a core", self.summary(self.WAKES + "x,1,2,3,4,5,6,7\n"))


def d62_metrics(fast, slow, reasons, oldest_s, uptime_s, traffic=True):
    path, deps, missing, slow_first, unclassified = reasons
    cost = {
        "executed": 1000,
        "busy": {"secs": 1, "nanos": 0},
        "uptime": {"secs": uptime_s, "nanos": 0},
        "recent": {"Unavailable": "NotInstrumented"},
        "established_fast": fast,
        "established_slow": slow,
        "reads": {"served": 0, "refused": 0, "rounds": 0, "confirmed": 0, "waited_ms": 0},
        "fast_path": {"missed_path": path, "missed_deps": deps, "missed_missing": missing,
                      "missed_slow_first": slow_first, "missed_unclassified": unclassified,
                      "acks": 900, "acks_reordered": 180},
        "unordered": {"pending": 3, "reordered": 1, "oldest": {"secs": oldest_s, "nanos": 0}, "leader_log": 7},
        "release": {"commands": 1000, "predecessors": {"secs": 1, "nanos": 760000000},
                    "group": {"secs": 0, "nanos": 900000000}, "projection": {"secs": 7, "nanos": 800000000}},
        "traffic": {"Observed": {"sent_frames": 9960, "sent_bytes": 1, "sent_streams": 3100, "sent_lost": 64,
                                 "sent_lost_streams": 1, "received_frames": 1, "received_bytes": 1,
                                 "received_streams": 1, "datagrams_sent": 5090}}
        if traffic else {"Unavailable": "NotInstrumented"},
    }
    return "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"


def d59_metrics(served, loop_ms_per_cmd, resends=None):
    """A voter that executed 1000 commands with its loop's CPU at
    loop_ms_per_cmd each, its read barrier having served `served`."""
    cost = {
        "executed": 1000,
        "busy": {"secs": 1, "nanos": 0},
        "uptime": {"secs": 120, "nanos": 0},
        "recent": {"Unavailable": "NotInstrumented"},
        "reads": {"served": served, "refused": 0, "rounds": served, "confirmed": served, "waited_ms": 0},
        # 1000 commands at loop_ms_per_cmd milliseconds each is that many seconds.
        "cpu": {"Observed": {"domain": {"secs": int(loop_ms_per_cmd), "nanos": round(loop_ms_per_cmd % 1 * 1e9)},
                             "process": {"secs": 2, "nanos": 0}}},
    }
    if resends is not None:
        cost["resends"] = resends
    return "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"


class ResendAndFollowerTests(unittest.TestCase):
    def voters(self, *lines):
        return {f"n{i}": js.parse_voter([line]) for i, line in enumerate(lines, 1)}

    def test_the_timer_per_call_on_the_voter_that_ran_it(self):
        voters = self.voters(
            d59_metrics(500, 0.8, {"decided": 3, "acknowledged": 1, "unanswered": 2, "duplicate_votes": 0, "calls": 480,
                                   "scanned": 12000, "time": {"secs": 0, "nanos": 48000000},
                                   "longest": {"secs": 0, "nanos": 1500000}}),
            d59_metrics(0, 0.6, {"decided": 0, "acknowledged": 0, "unanswered": 0, "duplicate_votes": 0, "calls": 0,
                                 "scanned": 0, "time": {"secs": 0, "nanos": 0}, "longest": {"secs": 0, "nanos": 0}}),
        )
        text = "\n".join(js.resend_table(voters))
        self.assertIn("| n1 | 480 | 0.100 | 1.50 | 25.0 | 3 / 1 / 2 |", text)
        self.assertNotIn("| n2 |", text)
        # A build before task-d59 has no timer to show.
        self.assertEqual(js.resend_table(self.voters(d59_metrics(500, 0.8, {"decided": 1, "acknowledged": 0,
                                                                          "unanswered": 0, "duplicate_votes": 0}))), [])

    def test_the_leader_beside_a_follower_by_phase(self):
        voters = self.voters(d59_metrics(500, 0.8), d59_metrics(0, 0.6), d59_metrics(0, 0.6))
        run = "main;coordd::serve::Domain<P>::run::{{closure}}"
        with tempfile.TemporaryDirectory() as store:
            with open(os.path.join(store, "leader-profile-chains.txt"), "w") as f:
                f.write("leader\n    100.00%  coordd  [.] x\n"
                        f"50.00% {run};coord_daemon::node::Node<P>::settle;x\n"
                        f"50.00% {run};coord_daemon::node::Machine::resend_unvoted;x\n")
            with open(os.path.join(store, "follower-profile-chains.txt"), "w") as f:
                f.write("follower\n    100.00%  coordd  [.] x\n"
                        f"100.00% {run};coord_daemon::node::Node<P>::settle;x\n")
            with open(os.path.join(store, "leader-profile-alloc-chains.txt"), "w") as f:
                f.write("leader dwarf\n    10.00%  libc.so.6  [.] malloc\n"
                        f"10.00% {run};coord_daemon::voter::Voter<P>::pump_reads;__rust_alloc;malloc\n")
            text = "\n".join(js.leader_and_follower(store, voters))
        # Leader 800 µs a command, half each; the follower 600, all settle.
        self.assertIn("| `coord_daemon::node::Node<P>::settle` | 400.0 | 600.0 | -200.0 |", text)
        self.assertIn("| `coord_daemon::node::Machine::resend_unvoted` | 400.0 | 0.0 | +400.0 |", text)
        self.assertIn("| **all** | 800.0 | 600.0 | +200.0 |", text)
        self.assertIn("| `coord_daemon::voter::Voter<P>::pump_reads` | 80.0 |", text)


    def test_the_loops_by_leaf_kind(self):
        run = "main;coordd::serve::Domain<P>::run::{{closure}}"
        lead = js.read_chains_from_lines([
            "header",
            "    40.00%  coordd  [.] mi_malloc",
            f"40.00% {run};coord_daemon::node::Node<P>::settle;mi_malloc",
            "    20.00%  libc.so.6  [.] __memcmp_avx2_movbe",
            f"20.00% {run};coord_consensus::leader::Leader::propose;alloc::collections::btree::search::search_tree (inlined);__memcmp_avx2_movbe",
            "    10.00%  libc.so.6  [.] __memmove_avx_unaligned_erms",
            f"10.00% {run};coord_journal_api::record::JournalRecordV1::encode;__memmove_avx_unaligned_erms",
            "    30.00%  coordd  [.] coord_daemon::node::Node<P>::settle",
            f"30.00% {run};coord_daemon::node::Node<P>::settle",
        ])
        follow = js.read_chains_from_lines([
            "header",
            "    100.00%  coordd  [.] aws_lc_0_32_aes_gcm_encrypt",
            f"100.00% {run};coord_transport::send;aws_lc_0_32_aes_gcm_encrypt",
        ])
        text = "\n".join(js.leaf_kinds_table(lead, follow, 500.0, 200.0, "n3"))
        self.assertIn("| allocator | 200.0 (40.0%) | 0.0 (0.0%) |", text)
        self.assertIn("| B-tree search | 100.0 (20.0%) | 0.0 (0.0%) |", text)
        self.assertIn("| memcpy, memmove | 50.0 (10.0%) | 0.0 (0.0%) |", text)
        self.assertIn("| crypto | 0.0 (0.0%) | 200.0 (100.0%) |", text)
        self.assertIn("| the rest | 150.0 (30.0%) | 0.0 (0.0%) |", text)
        self.assertIn("| **all** | 500.0 | 200.0 |", text)
        self.assertEqual(js.leaf_kinds_table([], [], None, None), [])

    def test_the_sampled_follower_is_costed_at_its_own_loop(self):
        # n3 is slower than n2: the profile sampled n3, so its phases are
        # costed at its 900 µs, not the followers' mean of 750.
        voters = self.voters(d59_metrics(500, 0.8), d59_metrics(0, 0.6), d59_metrics(0, 0.9))
        run = "main;coordd::serve::Domain<P>::run::{{closure}}"
        with tempfile.TemporaryDirectory() as store:
            with open(os.path.join(store, "leader-profile-chains.txt"), "w") as f:
                f.write("leader thread 1 (n1), 0.30 of a core\n    100.00%  coordd  [.] x\n"
                        f"100.00% {run};coord_daemon::node::Node<P>::settle;x\n")
            with open(os.path.join(store, "follower-profile-chains.txt"), "w") as f:
                f.write("follower thread 3 (n3), 0.25 of a core over the 5 s before\n    100.00%  coordd  [.] x\n"
                        f"100.00% {run};coord_daemon::node::Node<P>::settle;x\n")
            self.assertEqual(js.profiled_node(os.path.join(store, "follower-profile-chains.txt")), "n3")
            text = "\n".join(js.leader_and_follower(store, voters))
        self.assertIn("900 on the sampled follower, n3", text)
        self.assertIn("| `coord_daemon::node::Node<P>::settle` | 800.0 | 900.0 | -100.0 |", text)

    def test_the_sampled_leader_is_costed_at_its_own_loop(self):
        # n1 served the reads at the end, but the profile sampled n2 while
        # it led: the leader's phases are costed at n2's 600 µs.
        voters = self.voters(d59_metrics(500, 0.8), d59_metrics(100, 0.6), d59_metrics(0, 0.9))
        run = "main;coordd::serve::Domain<P>::run::{{closure}}"
        with tempfile.TemporaryDirectory() as store:
            with open(os.path.join(store, "leader-profile.txt"), "w") as f:
                f.write("leader thread 2 (n2), 0.30 of a core over the 5 s before; Samples: 5K\n")
            with open(os.path.join(store, "leader-profile-chains.txt"), "w") as f:
                f.write("leader thread 2 (n2), 0.30 of a core\n    100.00%  coordd  [.] x\n"
                        f"100.00% {run};coord_daemon::node::Node<P>::settle;x\n")
            with open(os.path.join(store, "follower-profile-chains.txt"), "w") as f:
                f.write("follower thread 3 (n3), 0.25 of a core\n    100.00%  coordd  [.] x\n"
                        f"100.00% {run};coord_daemon::node::Node<P>::settle;x\n")
            text = "\n".join(js.leader_and_follower(store, voters))
        self.assertIn("| `coord_daemon::node::Node<P>::settle` | 600.0 | 900.0 | -300.0 |", text)


class MemoryAndCopiesTests(unittest.TestCase):
    def test_each_voter_at_its_end_and_its_peak(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "cpu-samples-memory.csv")
            with open(path, "w") as f:
                f.write("time,pid,start,rss_kib,hwm_kib\n"
                        "2026-10-07 10:00:00.000000,11,1,102400,102400\n"
                        "2026-10-07 10:00:00.000000,12,1,153600,153600\n"
                        "2026-10-07 10:00:01.000000,11,1,133120,204800\n"
                        "2026-10-07 10:00:01.000000,12,1,174080,174080\n")
            samples = js.read_memory(path)
        text = "\n".join(js.voters_memory(samples))
        # pid 11: 130 MiB at the end, 130 the largest sampled, 200 its high-water mark.
        self.assertIn("| 11 | 2 | 130 | 130 | 200 |", text)
        self.assertEqual(js.memory_summary(samples), {"processes": 2, "end_mean": 150.0, "end_max": 170.0, "hwm_max": 200.0})
        self.assertEqual(js.voters_memory({}), [])

    def test_memcmp_and_memmove_by_caller_and_what_a_phase_calls(self):
        run = "main;coordd::serve::Domain<P>::run::{{closure}}"
        flush = run + ";coordd::serve::Domain<P>::stops_on_flush"
        chains = js.read_chains_from_lines([
            "header",
            "    30.00%  libc.so.6  [.] __memcmp_avx2_movbe",
            f"30.00% {flush};coord_consensus::leader::Leader::propose;alloc::collections::btree::search::search_tree (inlined);__memcmp_avx2_movbe",
            "    20.00%  libc.so.6  [.] __memmove_avx_unaligned_erms",
            f"20.00% {flush};coord_journal_api::record::JournalRecordV1::encode;alloc::raw_vec::finish_grow;__memmove_avx_unaligned_erms",
            "    50.00%  coordd  [.] mi_malloc",
            f"50.00% {flush};mi_malloc",
        ])
        text = "\n".join(js.copies_table(chains, 10.0))
        # 30% and 20% of a 1000 µs loop.
        self.assertIn("| `coord_consensus::leader::Leader::propose` | `alloc::collections::btree::search::search_tree` | 300.0 | 0.0 |", text)
        self.assertIn("| `coord_journal_api::record::JournalRecordV1::encode` | `alloc::raw_vec::finish_grow` | 0.0 | 200.0 |", text)
        # mimalloc counts as the allocator.
        self.assertAlmostEqual(js.loop_split(chains)["alloc"], 50.0)
        children = "\n".join(js.children_table(chains, 10.0, "follower"))
        self.assertIn("| `coordd::serve::Domain<P>::stops_on_flush` | **all** | **1000.0** |", children)
        self.assertIn("| | `coord_consensus::leader::Leader::propose` | 300.0 |", children)
        self.assertIn("| | `(in mi_malloc)` | 500.0 |", children)


TRANSPORT_SYSCALLS = """leader process 100, each thread's CPU and system calls, counted from 2026-10-08 10:00:00 to 2026-10-08 10:00:20 UTC (20 s); perf stat -x, --per-thread
coordd-100,1000.00,msec,task-clock,1000000000,100.00,0.050,CPUs utilized
tokio-rt-worker-101,1500.00,msec,task-clock,1500000000,100.00,0.075,CPUs utilized
tokio-rt-worker-102,500.00,msec,task-clock,500000000,100.00,0.025,CPUs utilized
appender-103,100.00,msec,task-clock,100000000,100.00,0.005,CPUs utilized
coordd-100,2000,,syscalls:sys_enter_futex,1000000000,100.00,100.000,/sec
tokio-rt-worker-101,6000,,syscalls:sys_enter_futex,1500000000,100.00,300.000,/sec
tokio-rt-worker-102,4000,,syscalls:sys_enter_futex,500000000,100.00,200.000,/sec
appender-103,500,,syscalls:sys_enter_futex,100000000,100.00,25.000,/sec
tokio-rt-worker-101,3000,,syscalls:sys_enter_sendmsg,1500000000,100.00,150.000,/sec
tokio-rt-worker-102,1000,,syscalls:sys_enter_sendmmsg,500000000,100.00,50.000,/sec
tokio-rt-worker-101,2000,,syscalls:sys_enter_recvmsg,1500000000,100.00,100.000,/sec
"""

TRANSPORT_CHAINS = [
    "header",
    "    40.00%  [kernel.kallsyms]  [k] _raw_spin_unlock_irqrestore",
    "8.00% start_thread;tokio::runtime::task::harness::Harness<T,S>::poll;quinn::connection::State::drive_transmit;"
    "quinn_proto::connection::Connection::poll_transmit;__libc_sendmsg;__x64_sys_sendmsg;udp_sendmsg;_raw_spin_unlock_irqrestore",
    "12.00% start_thread;tokio::runtime::scheduler::multi_thread::worker::Context::park_timeout;"
    "tokio::runtime::scheduler::multi_thread::park::Parker::park;std::sys::sync::condvar::futex::Condvar::wait_timeout;"
    "syscall;__x64_sys_futex;futex_wait;_raw_spin_unlock_irqrestore",
    "20.00% start_thread;coord_transport::endpoint::Transport::deliver;tokio::sync::mpsc::chan::Tx<T,S>::send;"
    "tokio::runtime::park::Inner::unpark;syscall;__x64_sys_futex;futex_wake;_raw_spin_unlock_irqrestore",
    "    30.00%  coordd  [.] aes_gcm_encrypt_avx512",
    "30.00% start_thread;quinn_proto::connection::Connection::poll_transmit;ring::aead::seal;aes_gcm_encrypt_avx512",
    "    20.00%  coordd  [.] quinn_proto::frame::Ack::encode",
    "10.00% start_thread;quinn_proto::connection::Connection::poll_transmit;quinn_proto::frame::Ack::encode",
    "10.00% start_thread;quinn_proto::connection::Connection::handle_event;quinn_proto::frame::Ack::encode",
    "    10.00%  coordd  [.] coord_transport::wire::decode",
    "10.00% start_thread;tokio::runtime::task::harness::Harness<T,S>::poll;coord_transport::wire::decode",
]


class TransportTests(unittest.TestCase):
    def test_the_leaders_threads_per_command(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "leader-profile-syscalls.txt")
            with open(path, "w") as f:
                f.write(TRANSPORT_SYSCALLS)
            kinds, commands = js.syscalls_per_command(path, 500.0)
        # The loop's 1000 ms over its 500 µs per command: 2000 commands.
        self.assertAlmostEqual(commands, 2000.0)
        n, cpu, calls = kinds["tokio threads"]
        self.assertEqual(n, 2)
        self.assertAlmostEqual(cpu, 1000.0)
        self.assertAlmostEqual(calls["futex"], 5.0)
        self.assertAlmostEqual(calls["sends"], 2.0)
        self.assertAlmostEqual(calls["receives"], 1.0)
        self.assertAlmostEqual(kinds["domain loop"][1], 500.0)
        self.assertAlmostEqual(kinds["`appender`"][2]["futex"], 0.25)
        self.assertEqual(js.syscalls_per_command(os.path.join("/nonexistent", "x"), 500.0), ({}, None))

    def test_task_clock_in_nanoseconds(self):
        # The runner's perf gives task-clock in ns, where 6.8 gave msec.
        text = TRANSPORT_SYSCALLS.replace("1000.00,msec,task-clock", "1000000000,,task-clock").replace(
            "1500.00,msec,task-clock", "1500000000,,task-clock").replace(
            "500.00,msec,task-clock", "500000000,,task-clock").replace(
            # A thread that ran 10 ms: as small as milliseconds would be,
            # read by the file's unit, not its own size.
            "100.00,msec,task-clock", "10000000,,task-clock")
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "leader-profile-syscalls.txt")
            with open(path, "w") as f:
                f.write(text)
            kinds, commands = js.syscalls_per_command(path, 500.0)
        self.assertAlmostEqual(commands, 2000.0)
        self.assertAlmostEqual(kinds["tokio threads"][2]["futex"], 5.0)
        self.assertAlmostEqual(kinds["tokio threads"][1], 1000.0)
        self.assertAlmostEqual(kinds["`appender`"][1], 5.0)

    def test_calls_perf_did_not_count_are_said_not_zero(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "leader-profile-syscalls.txt")
            with open(path, "w") as f:
                f.write(TRANSPORT_SYSCALLS.splitlines()[0] + "\n"
                        "coordd-100,1000.00,msec,task-clock,1000000000,100.00,0.050,CPUs utilized\n"
                        "coordd-100,<not supported>,,syscalls:sys_enter_futex,0,100.00,,\n"
                        "tokio-rt-worker-101,<not supported>,,syscalls:sys_enter_futex,0,100.00,,\n")
            kinds, _ = js.syscalls_per_command(path, 500.0)
            note = js.syscall_note(path)
        self.assertIsNone(kinds["domain loop"][2]["futex"])
        self.assertEqual(note[0], "perf counted none of these system calls: `futex` (<not supported>)")

    def test_the_tokio_threads_by_what_they_did(self):
        chains = js.read_chains_from_lines(TRANSPORT_CHAINS)
        kinds, parking = js.transport_split(chains)
        # The send under quinn's transmit is the send; the cipher under it crypto.
        self.assertAlmostEqual(kinds["send (`sendmsg` and the kernel's UDP send)"], 8.0)
        self.assertAlmostEqual(kinds["crypto (packet protection)"], 30.0)
        self.assertAlmostEqual(kinds["parking and waking (futex, epoll, the I/O driver's waker)"], 32.0)
        # A frame's caller above it names the QUIC kind, not the leaf alone.
        self.assertAlmostEqual(kinds["QUIC transmit (quinn's packet building)"], 10.0)
        self.assertAlmostEqual(kinds["QUIC receive (quinn's packet handling)"], 10.0)
        self.assertAlmostEqual(kinds["TupleSky: `coord_transport`"], 10.0)
        self.assertAlmostEqual(parking["tokio::runtime::park::Inner::unpark"], 20.0)
        self.assertAlmostEqual(parking["tokio::runtime::scheduler::multi_thread::park::Parker::park"], 12.0)

    def test_the_tables_in_microseconds_per_command(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "leader-profile-syscalls.txt"), "w") as f:
                f.write(TRANSPORT_SYSCALLS)
            with open(os.path.join(d, "transport-profile-chains.txt"), "w") as f:
                f.write("\n".join(TRANSPORT_CHAINS) + "\n")
            voters = {"n1": js.parse_voter([d59_metrics(4, 0.5)])}
            text = "\n".join(js.transport_tables(d, voters))
        # The file has no epoll or write lines: not counted, not none.
        self.assertIn("| domain loop | 1 | 500.0 | 1.00 | 0.00 | 0.00 | - | - |", text)
        self.assertIn("| tokio threads | 2 | 1000.0 | 5.00 | 2.00 | 1.00 | - | - |", text)
        # 30% of the tokio threads' 1000 µs per command.
        self.assertIn("| crypto (packet protection) | 300.0 |", text)
        self.assertIn("| `tokio::runtime::park::Inner::unpark` | 200.0 |", text)

    def test_the_five_parts_for_the_leader_and_a_follower(self):
        follower_counts = ("follower process 200, each thread's CPU and system calls, counted from 2026-10-08 10:00:00 "
                           "to 2026-10-08 10:00:20 UTC (20 s); perf stat -x, --per-thread\n"
                           "coordd-200,500.00,msec,task-clock,500000000,100.00,0.025,CPUs utilized\n"
                           "tokio-rt-worker-201,1000.00,msec,task-clock,1000000000,100.00,0.050,CPUs utilized\n")
        follower_chains = [
            "header",
            "    50.00%  [kernel.kallsyms]  [k] udp_sendmsg",
            "50.00% start_thread;quinn_proto::connection::Connection::poll_transmit;__libc_sendmsg;udp_sendmsg",
            "    50.00%  [kernel.kallsyms]  [k] __x64_sys_futex",
            "50.00% start_thread;tokio::runtime::park::Inner::park;syscall;__x64_sys_futex",
        ]
        with tempfile.TemporaryDirectory() as d:
            for name, text in (("leader-profile-syscalls.txt", TRANSPORT_SYSCALLS),
                               ("transport-profile-chains.txt", "\n".join(TRANSPORT_CHAINS) + "\n"),
                               ("follower-profile-syscalls.txt", follower_counts),
                               ("transport-profile-follower-chains.txt", "\n".join(follower_chains) + "\n")):
                with open(os.path.join(d, name), "w") as f:
                    f.write(text)
            # n1 serves reads, so it leads at 500 µs a command; n2 follows at 250.
            voters = {"n1": js.parse_voter([d59_metrics(4, 0.5)]), "n2": js.parse_voter([d59_metrics(0, 0.25)])}
            text = "\n".join(js.transport_tables(d, voters))
        self.assertIn("**The tokio threads in five parts, leader and follower**", text)
        # The leader's 1000 µs: send 8%, QUIC 50% (crypto 30, transmit 10,
        # receive 10), TupleSky's 10%, parking 32%. The follower's 500 µs
        # (its loop's 500 ms over 250 µs: 2000 commands): send and parking.
        self.assertIn("| send (`sendmsg` and the kernel's UDP send) | 80.0 (8.0%) | 250.0 (50.0%) |", text)
        self.assertIn("| QUIC: packet protection and connection state (crypto, quinn's transmit, receive, timers and "
                      "streams) | 500.0 (50.0%) | 0.0 (0.0%) |", text)
        self.assertIn("| TupleSky's own code on those threads | 100.0 (10.0%) | 0.0 (0.0%) |", text)
        self.assertIn("| parking and wake-ups (futex, epoll, the I/O driver's waker) | 320.0 (32.0%) | 250.0 (50.0%) |",
                      text)
        self.assertIn("| **all** | 1000.0 | 500.0 |", text)


class FastPathTests(unittest.TestCase):
    def summary(self, n1, n2):
        with tempfile.TemporaryDirectory() as store:
            for name, text in (("jepsen.log", LOG), ("results.edn", RESULTS)):
                with open(os.path.join(store, name), "w") as f:
                    f.write(text)
            for node, text in (("n1", n1), ("n2", n2)):
                os.makedirs(os.path.join(store, node))
                with open(os.path.join(store, node, "coordd.log"), "w") as f:
                    f.write(text)
            return js.summarize(store, ["n1", "n2"], "Jepsen")

    def test_reasons_held_release_and_traffic(self):
        text = self.summary(
            d62_metrics(40, 960, (900, 20, 30, 10, 0), 12, 60) + d62_metrics(40, 960, (900, 20, 30, 10, 0), 2, 120),
            d62_metrics(0, 1000, (900, 20, 30, 10, 0), 0, 120, traffic=False),
        )
        self.assertIn("| n1 | 40 | 960 | 900 / 20 / 30 / 10 / 0 | yes | 900 (180) | 3 (1) | 2.0 / 12.0 | 7 "
                      "| 1.76 / 0.90 / 7.80 | 9.96 / 3.10 / 5.09 | 3.21 | 64 (1) |", text)
        self.assertIn("| n2 | 0 | 1000 | 900 / 20 / 30 / 10 / 0 | **no** (960 of 1000) |", text)
        self.assertNotIn("no voter established", text)

    def test_release_reads_the_journal_part_or_the_older_projection(self):
        # #176 names the third part `journal`; a build before it, `projection`.
        older = d62_metrics(40, 960, (900, 20, 30, 10, 0), 0, 60)
        newer = older.replace('"projection":', '"journal":')
        self.assertNotEqual(older, newer)
        for line in (older, newer):
            self.assertIn("| 1.76 / 0.90 / 7.80 |", self.summary(line, line))

    def test_a_run_with_no_fast_decision_is_a_finding(self):
        line = d62_metrics(0, 960, (900, 20, 30, 10, 0), 0, 60)
        self.assertIn("**Finding: no voter established a command on the fast path** (1920 slow, 0 fast).",
                      self.summary(line, line))


class LeadershipTests(unittest.TestCase):
    """task-d67: each ballot's fast share, before and after a leader change."""

    summary = FastPathTests.summary

    def test_each_ballot_takes_what_its_leader_established_while_it_led(self):
        m = lambda fast, slow: d62_metrics(fast, slow, (slow, 0, 0, 0, 0), 0, 60)
        # n1 leads ballot 1, is killed, and leads ballot 3 in its next boot;
        # n2 leads ballot 2 in between, then follows ballot 3.
        n1 = ("coordd domain=d roles=[Voter] phase=starting votes=true\n" + m(0, 0)
              + "this voter leads ballot 1\n" + m(10, 90) + m(30, 170)
              + "coordd domain=d roles=[Voter] phase=starting votes=true\n"
              + "this voter follows ballot 2 led by n2\n" + m(0, 0)
              + "this voter leads ballot 3\n" + m(50, 50))
        n2 = ("coordd domain=d roles=[Voter] phase=starting votes=true\n" + "this voter follows ballot 1 led by n1\n"
              + m(0, 0) + "this voter leads ballot 2\n" + m(5, 15)
              + "this voter follows ballot 3 led by n1\n" + m(5, 15))
        v = js.parse_voter(n1.splitlines(keepends=True))
        self.assertEqual(v.leaderships, [[1, 30, 170], [3, 50, 50]])
        text = self.summary(n1, n2)
        self.assertIn("**Leaderships**", text)
        self.assertIn("| 1 | n1 | 30 | 170 | 15.0% |\n| 2 | n2 | 5 | 15 | 25.0% |\n| 3 | n1 | 50 | 50 | 50.0% |", text)

    def test_one_leadership_has_no_table(self):
        line = "this voter leads ballot 1\n" + d62_metrics(10, 90, (90, 0, 0, 0, 0), 0, 60)
        self.assertNotIn("**Leaderships**", self.summary(line, "this voter follows ballot 1 led by n1\n"))


class LeaderProfileTests(unittest.TestCase):
    def test_the_header_objects_and_symbols(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "leader-profile.txt")
            with open(path, "w") as f:
                f.write(
                    "leader thread 7, 0.28 of a core over the 5 s before; Samples: 5K\n"
                    "by object: coordd 61.20%, libc.so.6 22.10%\n"
                    "     7.17%  coordd  [.] coord_consensus::leader::Leader::resend_unvoted\n"
                    "     1.81%  [kernel.kallsyms]  [k] irqentry_exit_to_user_mode\n"
                )
            text = "\n".join(js.leader_profile(path))
        self.assertIn("leader thread 7, 0.28 of a core", text)
        self.assertIn("Its samples by object: coordd 61.20%, libc.so.6 22.10%.", text)
        self.assertIn("| 7.17% | `coordd` | `coord_consensus::leader::Leader::resend_unvoted` |", text)
        self.assertIn("| 1.81% | `[kernel.kallsyms]` | `irqentry_exit_to_user_mode` |", text)

    def test_a_call_graph_gives_shares_with_callees(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "leader-profile-inclusive.txt")
            with open(path, "w") as f:
                f.write("leader thread 7, call graph\n    60.00%     2.00%  coordd  [.] coordd::serve::Domain<P>::run\n")
            text = "\n".join(js.leader_profile_inclusive(path))
        self.assertIn("| 60.00% | 2.00% | `coordd` | `coordd::serve::Domain<P>::run` |", text)
        self.assertEqual(js.leader_profile_inclusive(os.path.join(d, "none.txt")), [])

    def test_no_profile_no_block(self):
        self.assertEqual(js.leader_profile("/nonexistent/leader-profile.txt"), [])
        self.assertEqual(js.leader_loop_split("/nonexistent/leader-profile-chains.txt"), [])

    def test_folded_stacks_split_by_phase_and_allocator_caller(self):
        run = "main;tokio::runtime::Runtime::block_on;coordd::serve::Domain<P>::run::{{closure}}"
        turn = run + ";coordd::serve::Domain<P>::turn::{{closure}} (inlined)"
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "leader-profile-chains.txt")
            with open(path, "w") as f:
                f.write(
                    "leader thread 7, call graph; each symbol, then its stacks\n"
                    "    40.00%  coordd  [.] coord_consensus::leader::Leader::resend_unvoted\n"
                    f"40.00% {turn};coord_daemon::voter::Voter<P>::resend_proposals (inlined);"
                    "coord_consensus::leader::Leader::resend_unvoted\n"
                    "    30.00%  libc.so.6  [.] malloc\n"
                    f"20.00% {turn};coord_daemon::voter::Voter<P>::pump_reads;"
                    "coord_daemon::reads::Reads::due;alloc::vec::Vec<T>::push;__rust_alloc;malloc\n"
                    f"10.00% {run};coordd::serve::Domain<P>::carry;<alloc::vec::Vec<T> as core::clone::Clone>::clone;malloc\n"
                    "    20.00%  libc.so.6  [.] 0x00000000001621f8\n"
                    f"15.00% {turn};coord_daemon::voter::Voter<P>::pump_reads;alloc::raw_vec::finish_grow;"
                    "alloc::alloc::realloc (inlined);0x00000000001621f8\n"
                    "5.00% 0x00000000001621f8\n"
                    "    10.00%  libc.so.6  [.] unlink_chunk.isra.0\n"
                    f"10.00% {turn};coord_daemon::voter::Voter<P>::pump_reads;free;_int_free;unlink_chunk.isra.0\n"
                )
            split = js.loop_split(js.read_chains(path))
            text = "\n".join(js.leader_loop_split(path))
        self.assertAlmostEqual(split["reached"], 95.0)
        # glibc's internals count, by their bare names.
        self.assertAlmostEqual(split["alloc"], 55.0)
        self.assertAlmostEqual(split["phases"]["coord_daemon::voter::Voter<P>::pump_reads"], 45.0)
        self.assertAlmostEqual(split["owners"]["coord_daemon::reads::Reads::due"], 20.0)
        # A Rust allocator frame marks an unresolved libc address as allocation.
        self.assertAlmostEqual(split["owners"]["coord_daemon::voter::Voter<P>::pump_reads"], 25.0)
        self.assertIn("The stacks reached the loop in 95.0% of 100.0%.", text)
        self.assertIn("| `coord_daemon::voter::Voter<P>::resend_proposals` | 40.00% | 0.00% |", text)
        self.assertIn("| `coordd::serve::Domain<P>::carry` | 10.00% | 10.00% |", text)
        self.assertIn("| `(the stack did not unwind to the loop)` | 5.00% | 0.00% |", text)
        self.assertIn("| `coord_daemon::reads::Reads::due` | 20.00% |", text)


class KindsTests(unittest.TestCase):
    def test_each_kind_share_and_clients(self):
        lines = [
            file_line("10:00:01", "jepsen worker 0", "0\t:invoke\t:read\tnil"),
            file_line("10:00:02", "jepsen worker 0", "0\t:ok\t:read\t1"),
            file_line("10:00:01", "jepsen worker 1", "1\t:invoke\t:write\t1"),
            file_line("10:00:02", "jepsen worker 1", "1\t:ok\t:write\t1"),
            file_line("10:00:03", "jepsen worker 2", "2\t:invoke\t:cas\t[1 2]"),
            file_line("10:00:04", "jepsen worker 2", "2\t:fail\t:cas\t[1 2]"),
            file_line("10:00:05", "jepsen worker 1", "1\t:invoke\t:cas\t[1 2]"),
            file_line("10:00:06", "jepsen worker 1", "1\t:ok\t:cas\t[1 2]"),
        ]
        client = [o for o in js.parse_ops(lines) if not o.process.startswith(":")]
        self.assertEqual(
            js.kinds_line(client, None),
            "**Operations by kind** (share of those completed, and the clients that invoked it): "
            "`:cas` 50% (2 clients), `:read` 25% (1 clients), `:write` 25% (1 clients)",
        )

    def test_one_kind_is_no_line(self):
        lines = [
            file_line("10:00:01", "jepsen worker 0", "0\t:invoke\t:txn\tnil"),
            file_line("10:00:02", "jepsen worker 0", "0\t:ok\t:txn\tnil"),
        ]
        client = [o for o in js.parse_ops(lines) if not o.process.startswith(":")]
        self.assertEqual(js.kinds_line(client, None), "")

    def test_occupancy_counts_a_client_still_waiting(self):
        lines = [
            file_line("10:00:01", "jepsen worker 0", "0\t:invoke\t:read\tnil"),
            file_line("10:00:03", "jepsen worker 0", "0\t:ok\t:read\t1"),
            file_line("10:00:02", "jepsen worker 1", "1\t:invoke\t:write\t1"),
            file_line("10:00:05", "jepsen worker 0", "0\t:invoke\t:read\tnil"),
            file_line("10:00:06", "jepsen worker 0", "0\t:ok\t:read\t1"),
        ]
        client = [o for o in js.parse_ops(lines) if not o.process.startswith(":")]
        # 2 s and 1 s done, worker 1 waiting from :02 to the end at :06.
        self.assertEqual(js.occupancy(client, None), (2, 7.0))


class BootsTests(unittest.TestCase):
    def test_every_boot_in_the_window_counts(self):
        t = [datetime.datetime(2026, 11, 10, 0, 0, s) for s in range(5)]
        samples = {
            t[0]: {(9, 1): (5.0,), (1, 1): (1.0,), (2, 1): (1.0,)},
            # Voter 2 missing from the window's first sample alone.
            t[1]: {(1, 1): (1.5,)},
            t[2]: {(1, 1): (2.0,), (2, 1): (1.4,)},
            # Voter 2 killed; restarted as pid 3, counted from its start.
            t[3]: {(1, 1): (2.5,), (3, 7): (0.2,)},
            t[4]: {(1, 1): (3.0,), (3, 7): (0.5,)},
        }
        # pid 9 was last seen before the window and grew nothing in it.
        boots = js.boots_over(samples, t[1], t[4])
        self.assertEqual(set(boots), {(1, 1), (2, 1), (3, 7)})
        self.assertAlmostEqual(js.boots_delta(boots, 0), 1.5 + 0.4 + 0.5)
        self.assertEqual(js.boots_over(samples, t[1], datetime.datetime(2026, 11, 10, 0, 1)), {})


class PartitionsTest(unittest.TestCase):
    """A partition that cut n2 off for 10 s, with its loop sampled."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        store = self.dir.name
        grudge = '[:isolated {"n1" #{"n2"}, "n2" #{"n1" "n3"}, "n3" #{"n2"}}]'
        lines = [
            file_line("10:00:00", "jepsen worker 0", "0\t:invoke\t:read\tnil"),
            file_line("10:00:01", "jepsen worker 0", "0\t:ok\t:read\t1"),
            file_line("10:00:10", "jepsen nemesis", ":nemesis\t:info\t:start-partition\t:follower"),
            file_line("10:00:10", "jepsen nemesis", f":nemesis\t:info\t:start-partition\t{grudge}"),
            file_line("10:00:20", "jepsen nemesis", ":nemesis\t:info\t:stop-partition\tnil"),
            file_line("10:00:20", "jepsen nemesis", ":nemesis\t:info\t:stop-partition\t:network-healed"),
            # n2's worker, invoked after the heal, answered 1.5 s after it.
            file_line("10:00:21", "jepsen worker 1", "1\t:invoke\t:read\tnil"),
            file_line("10:00:21", "jepsen worker 1", "1\t:ok\t:read\t1"),
            file_line("10:00:30", "jepsen worker 0", "0\t:invoke\t:read\tnil"),
            file_line("10:00:31", "jepsen worker 0", "0\t:ok\t:read\t1"),
        ]
        with open(os.path.join(store, "jepsen.log"), "w") as f:
            f.write("".join(lines))
        # Loop CPU, cumulative: n2 grows 0.5 s a second before the cut and
        # 0.02 while cut off; n1 and n3 0.4 throughout.
        rate = {101: lambda t: 0.4 * t, 103: lambda t: 0.4 * t,
                102: lambda t: 0.5 * min(t, 10) + 0.02 * max(0, min(t, 20) - 10) + 0.5 * max(0, t - 20)}
        with open(os.path.join(store, "cpu-samples-threads.csv"), "w") as f:
            f.write("time,pid,start,loop_cpu_s,loop_runq_s,workers_cpu_s,workers_runq_s,workers\n")
            for t in range(0, 32):
                for pid, fn in rate.items():
                    f.write(f"2026-09-27 10:00:{t:02d}.000000,{pid},7,{fn(t):.4f},0,0,0,1\n")
        with open(os.path.join(store, "cpu-samples-nodes.csv"), "w") as f:
            f.write("pid,start,node\n101,7,n1\n102,7,n2\n103,7,n3\n")
        self.text = js.summarize(store, ["n1", "n2", "n3"], "TupleSky")

    def tearDown(self):
        self.dir.cleanup()

    def test_the_node_cut_off_is_read_from_the_grudge(self):
        self.assertEqual(js.cut_off('[:isolated {"n1" #{"n2"}, "n2" #{"n1" "n3"}, "n3" #{"n2"}}]', ["n1", "n2", "n3"]), "n2")
        self.assertIsNone(js.cut_off('[:isolated {"n1" #{"n3"}, "n2" #{"n3"}, "n3" #{"n1" "n2"}}]', ["n1", "n2", "n3", "n4"]))
        self.assertIsNone(js.cut_off(":follower", ["n1", "n2"]))

    def test_each_partition_with_its_loop_before_and_while_cut_off(self):
        self.assertIn("**Partitions:** 1, held 10.0–10.0 s; the cut-off voter's loop at a median of 0.02 cores "
                      "while cut off, 0.50 as long before; its first `ok` after the heal a median of 1.0 s", self.text)
        self.assertIn("| n2 | 10 | 10.0 | 0.02 | 0.50 | 0.40 | 1.0 |", self.text)

    def test_without_samples_the_loop_columns_are_empty(self):
        os.remove(os.path.join(self.dir.name, "cpu-samples-nodes.csv"))
        text = js.summarize(self.dir.name, ["n1", "n2", "n3"], "TupleSky")
        self.assertIn("| n2 | 10 | 10.0 | - | - | - | 1.0 |", text)


class RecoveredLeaderTests(unittest.TestCase):
    """#390 row A: the voters' state digests after the barrier, and
    leadership moved to the last-recovered voter."""

    ROOT = "ab" * 32
    OTHER = "cd" * 32

    # What a run logs after its final reads: the digests, the transfer, a
    # client operation under the new leader, and the digests again.
    END_OPS = "".join(
        [
            file_line("10:02:06", "jepsen nemesis", ":nemesis\t:info\t:digests\t:barrier"),
            file_line("10:02:07", "jepsen nemesis", ":nemesis\t:info\t:digests\t{:result :agree}"),
            file_line("10:02:07", "jepsen nemesis", ":nemesis\t:info\t:transfer\tnil"),
            file_line("10:02:09", "jepsen nemesis", ":nemesis\t:info\t:transfer\t{:result :moved}"),
            file_line("10:02:10", "jepsen worker 0", "0\t:invoke\t:read\t[1000000000 nil]"),
            file_line("10:02:11", "jepsen worker 0", "0\t:ok\t:read\t[1000000000 nil]"),
            file_line("10:02:20", "jepsen nemesis", ":nemesis\t:info\t:digests\t:transfer"),
        ]
    )

    def summarize(self, files, log=LOG):
        with tempfile.TemporaryDirectory() as d:
            for name, text in {"jepsen.log": log, "results.edn": RESULTS, **files}.items():
                os.makedirs(os.path.dirname(os.path.join(d, name)), exist_ok=True)
                with open(os.path.join(d, name), "w") as f:
                    f.write(text)
            return js.summarize(d, ["n1", "n2"], "Jepsen"), js.recovered_leader_findings(d)

    def digests(self, at, result, n2):
        return (f"result={result} at={at} bound_s=60 waited_s=1.2 leader=n1\n"
                f"node=n1 position=120 revision=80 root={self.ROOT}\n{n2}\n")

    def test_the_end_of_a_run_changes_no_count(self):
        # Neither the digests nor the transfer is a fault, and the
        # operation after it is no final read and ends no window.
        before, _ = self.summarize({})
        after, _ = self.summarize({}, LOG + self.END_OPS)
        self.assertEqual(before, after)
        ops = js.parse_ops((LOG + self.END_OPS).splitlines(keepends=True))
        self.assertEqual([o.f for o in js.fault_ops(ops)], [":kill", ":kill", ":start"])

    def test_what_the_voters_log_after_the_run_changes_no_figure(self):
        # The harness's mark, then the digest's walk and the transfer: n2
        # takes the lead, and both use CPU and establish commands.
        def metrics(uptime, cpu, fast):
            used = {"secs": cpu, "nanos": 0}
            read = json.dumps({"cost": {"Observed": {
                "executed": fast, "busy": used, "uptime": {"secs": uptime, "nanos": 0}, "established_fast": fast,
                "cpu": {"Observed": {"loop_thread": used, "process": used}}}}})
            return f"metrics {read}\n"

        start = ("2026-09-27 10:00:00 Jepsen starting coordd\n"
                 "coordd domain=tuplesky-harness roles=[Voter] phase=starting votes=true\n")
        n1 = start + "this voter leads ballot 0\n" + metrics(100, 10, 50)
        n2 = start + metrics(100, 5, 0)
        mark = js.END_OF_RUN + "\n"
        run, _ = self.summarize({"n1/coordd.log": n1, "n2/coordd.log": n2})
        ended, _ = self.summarize({
            "n1/coordd.log": n1 + mark + "this voter follows ballot 1 led by 02020202\n" + metrics(120, 30, 50),
            "n2/coordd.log": n2 + mark + "this voter leads ballot 1\n" + metrics(120, 40, 60),
        }, LOG + self.END_OPS)
        self.assertIn("leads ballot 0", run)
        self.assertEqual(run, ended)
        # Without the mark, all of it would count.
        unmarked, _ = self.summarize({
            "n1/coordd.log": n1, "n2/coordd.log": n2 + "this voter leads ballot 1\n" + metrics(120, 40, 60)})
        self.assertIn("**Leader changes:** 1 after the first ballot", unmarked)
        # A voter that stops after the mark is still seen to stop.
        for text, stopped in ((n1, 0), (n1 + mark + js.MARKERS[0][1] + "\n", 1)):
            v = js.parse_voter(text.splitlines(keepends=True))
            self.assertEqual(v.counts.get(js.MARKERS[0][0], 0), stopped)
            self.assertEqual(v.process_cpu, 10)

    def test_one_state_and_a_moved_lead(self):
        same = f"node=n2 position=120 revision=80 root={self.ROOT}"
        text, findings = self.summarize({
            "digests-barrier.txt": self.digests("barrier", "agree", same),
            "digests-transfer.txt": self.digests("transfer", "agree", same),
            "transfer.txt": "result=moved target=n2 why=restarted-last from=n1 ballot_before=4 ballot_after=5 "
                            "waited_s=0.4\nok=190 fail=3 info=0\n"})
        self.assertEqual(findings, [])
        self.assertNotIn("**After the barrier:**", text)
        self.assertIn(f"**State digests:** every voter has one state at position 120 (`{self.ROOT[:16]}`), "
                      "1.2 s after they were asked.", text)
        self.assertIn("**Leadership transfer:** n2 (restarted last) took the lead from n1 in 0.4 s, ballot 4 to 5; "
                      "then 190 `ok`, 3 `fail`, 0 `info` on fresh keys.", text)
        self.assertLess(text.index("**Leadership transfer:**"), text.index("**State digests after the transfer:**"))

    def test_two_states_at_one_position(self):
        text, findings = self.summarize({"digests-barrier.txt": self.digests(
            "barrier", "differ",
            f"node=n2 position=120 revision=80 root={self.OTHER}\n"
            f"differs_at=120 root={self.ROOT} voters=n1\ndiffers_at=120 root={self.OTHER} voters=n2")})
        self.assertEqual(findings, ["voters hold different states at one position, at the barrier"])
        self.assertIn("**After the barrier:** voters hold different states at one position", text)
        self.assertIn(f"| n2 | 120 | 80 | `{self.OTHER[:16]}` | - |", text)
        self.assertIn(f"120: `{self.OTHER[:16]}` from n2", text)

    def test_a_voter_that_gave_no_digest(self):
        text, findings = self.summarize({"digests-transfer.txt": self.digests(
            "transfer", "apart", "node=n2 position=- revision=- root=- why=exit_124")})
        self.assertEqual(findings, ["the voters did not all answer with a digest at one position, after the transfer"])
        self.assertIn("| n2 | - | - | `-` | exit_124 |", text)

    def test_a_lead_that_did_not_move_or_did_not_serve(self):
        text, findings = self.summarize({"transfer.txt": "result=not-moved target=n2 why=caught-up from=n1 "
                                         "ballot_before=4 ballot_after=- waited_s=60.0\nok=9 fail=0 info=0\n"})
        self.assertEqual(findings, ["leadership did not move to n2"])
        self.assertIn("**Leadership transfer: not moved.** n2 was asked to lead after n1 and did not in 60.0 s.", text)
        _, findings = self.summarize({"transfer.txt": "result=moved target=n2 why=caught-up from=n1 ballot_before=4 "
                                      "ballot_after=5 waited_s=1.0\nok=0 fail=2 info=4\n"})
        self.assertEqual(findings, ["no operation was served after leadership moved to n2"])

    def test_a_lead_that_went_on_to_another_voter(self):
        moved = ("result=moved target=n2 why=caught-up from=n1 ballot_before=4 ballot_after=5 waited_s=1.0\n"
                 "ok=190 fail=2 info=0 taken_by={} taken_ballot={}\n")
        text, findings = self.summarize({"transfer.txt": moved.format("n1", "6")})
        finding = "n1 took the lead on from n2, at ballot 6, before the operations after the transfer ended"
        self.assertEqual(findings, [finding])
        self.assertIn(f"**After the barrier:** {finding} (below).", text)
        _, findings = self.summarize({"transfer.txt": moved.format("?", "-")})
        self.assertEqual(findings, ["who led when the operations after the transfer ended was not read from every voter"])
        _, findings = self.summarize({"transfer.txt": moved.format("-", "-")})
        self.assertEqual(findings, [])

    def test_a_build_without_digests_is_not_a_finding(self):
        text, findings = self.summarize({"digests-barrier.txt": self.digests(
            "barrier", "unsupported", "node=n2 position=- revision=- root=- why=unsupported")})
        self.assertEqual(findings, [])
        self.assertIn("**State digests:** not compared", text)


class BarrierTests(unittest.TestCase):
    """#313 T4 / #312 A: the quiescent barrier at the end of a run, and the
    final reads over every configured voter."""

    # The barrier's operation comes after the final reads: it must not be
    # read as the final heal, which would leave no final reads at all.
    BARRIER_OPS = "".join(
        [
            file_line("10:01:52", "jepsen nemesis", ":nemesis\t:info\t:barrier\tnil"),
            file_line("10:02:05", "jepsen nemesis",
                      ':nemesis\t:info\t:barrier\t{:result :behind, :target 120}'),
        ]
    )

    def store(self, d, barrier=None, log=LOG):
        with open(os.path.join(d, "jepsen.log"), "w") as f:
            f.write(log)
        with open(os.path.join(d, "results.edn"), "w") as f:
            f.write(RESULTS)
        if barrier is not None:
            with open(os.path.join(d, "barrier.txt"), "w") as f:
                f.write(barrier)
        return d

    def test_fault_ops_leave_the_barrier_out(self):
        ops = js.parse_ops((LOG + self.BARRIER_OPS).splitlines(keepends=True))
        self.assertEqual([o.f for o in js.fault_ops(ops)], [":kill", ":kill", ":start"])

    def test_the_barrier_is_not_the_final_heal(self):
        with tempfile.TemporaryDirectory() as d:
            text = js.summarize(self.store(d, log=LOG + self.BARRIER_OPS), ["n1", "n2"], "Jepsen")
        self.assertIn("| 4 | 2 | 2 | 0 | 10:01:42 (+101 s) | 10:00:40 (+39 s) |", text)
        self.assertIn("1 of 2 nodes served a final read", text)

    def test_final_reads_count_every_configured_voter(self):
        # n3 is configured but no final read was invoked on it: it counts,
        # as a node that served none.
        with tempfile.TemporaryDirectory() as d:
            text = js.summarize(self.store(d), ["n1", "n2", "n3"], "Jepsen")
        self.assertIn("1 of 3 nodes served a final read", text)
        self.assertIn("| n3 | 0 | 0 | no final read was invoked |", text)

    def test_caught_up(self):
        with tempfile.TemporaryDirectory() as d:
            self.store(d, "result=caught-up bound_s=60 waited_s=12.1 target=120\n"
                          "node=n1 executed=120 gap=0 fresh=yes running=yes\n"
                          "node=n2 executed=120 gap=0 fresh=yes running=yes\n")
            b = js.read_barrier(d)
            text = js.summarize(d, ["n1", "n2"], "Jepsen")
        self.assertEqual(b.behind, [])
        self.assertIn("**Barrier:** every voter reached executed position 120 12.1 s after the clients stopped "
                      "(bound 60 s).", text)
        self.assertNotIn("not every voter caught up", text)

    def test_behind_names_the_voters(self):
        with tempfile.TemporaryDirectory() as d:
            self.store(d, "result=behind bound_s=60 waited_s=60.2 target=120\n"
                          "node=n1 executed=120 gap=0 fresh=yes running=yes\n"
                          "node=n2 executed=40 gap=80 fresh=yes running=yes\n"
                          "node=n3 executed=- gap=- fresh=no running=no\n")
            b = js.read_barrier(d)
            text = js.summarize(d, ["n1", "n2", "n3"], "Jepsen")
        self.assertEqual([v["node"] for v in b.behind], ["n2", "n3"])
        self.assertIn("**Barrier: not every voter caught up** with the clients stopped: n2, n3 (below).", text)
        self.assertIn("| n2 | 40 | 80 | yes | yes |", text)
        self.assertIn("| n3 | - | - | no | no |", text)

    def test_a_wiped_voter_is_not_behind(self):
        # The wipe cell (#313 T9): n1's store was deleted for good, and the
        # barrier waited for n2 and n3 alone.
        with tempfile.TemporaryDirectory() as d:
            self.store(d, "result=caught-up bound_s=60 waited_s=3.0 target=120\n"
                          "node=n1 executed=- gap=- fresh=no running=no wiped=yes\n"
                          "node=n2 executed=120 gap=0 fresh=yes running=yes\n"
                          "node=n3 executed=120 gap=0 fresh=yes running=yes\n")
            b = js.read_barrier(d)
            text = js.summarize(d, ["n1", "n2", "n3"], "Jepsen")
        self.assertEqual(b.behind, [])
        self.assertEqual([v["node"] for v in b.wiped], ["n1"])
        self.assertIn("**Barrier:** every voter but n1, wiped, reached executed position 120 3.0 s after the "
                      "clients stopped (bound 60 s).", text)
        self.assertIn("| n1 | - | - | no | wiped |", text)
        self.assertNotIn("not every voter caught up", text)

    def test_no_barrier(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertIsNone(js.read_barrier(d))
            with open(os.path.join(d, "barrier.txt"), "w") as f:
                f.write("garbage\n")
            self.assertIsNone(js.read_barrier(d))
