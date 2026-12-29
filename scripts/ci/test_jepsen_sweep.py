"""Tests for jepsen_sweep.py: python3 -m unittest test_jepsen_sweep (from scripts/ci)."""

import datetime
import io
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

import jepsen_sweep as sw
from test_jepsen_summary import wipe_store


def op(ts, worker, kind, f):
    return f"2026-09-27 {ts}{{GMT}}\tINFO\t[jepsen worker {worker}] jepsen.print: {worker}\t:{kind}\t:{f}\tnil\n"


def metrics(served, executed, loop_s, appends=None, commits=None, run_queue_s=None):
    cost = {
        "executed": executed,
        "busy": {"secs": 1, "nanos": 0},
        "uptime": {"secs": 10, "nanos": 0},
        "recent": {"Unavailable": "NotInstrumented"},
        "reads": {"served": served, "refused": 0, "rounds": served, "confirmed": served, "waited_ms": 0},
        "cpu": {"Observed": {"domain": {"secs": 0, "nanos": int(loop_s * 1e9)}, "process": {"secs": 2, "nanos": 0}}},
    }
    if appends is not None:
        cost["journal_appends"] = appends
        cost["projection_commits"] = commits
    if run_queue_s is not None:
        cost["cpu"]["Observed"]["domain_scheduling"] = {
            "Observed": {"run_queue": {"secs": 0, "nanos": int(run_queue_s * 1e9)}}
        }
    return "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"


SAMPLES = (
    "time,host_busy_s,host_total_s,cpus,servers_s,clients_s,jvm_s,plumbing_s,steal_s\n"
    "2026-09-27 09:59:59.000000,100,400,4,10,1,2,0.5,0\n"
    # 12 s apart: 40 s of the host's, 24 busy, 1 of it steal.
    "2026-09-27 10:00:11.000000,124,440,4,22,2,6,1.5,1\n"
)
THREADS = (
    "time,pid,start,loop_cpu_s,loop_runq_s,workers_cpu_s,workers_runq_s,workers\n"
    "2026-09-27 09:59:59.000000,1,1,1.0,0,2.0,0,1\n"
    "2026-09-27 09:59:59.000000,2,1,1.0,0,2.0,0,1\n"
    "2026-09-27 10:00:11.000000,1,1,2.0,0,4.0,0,1\n"
    "2026-09-27 10:00:11.000000,2,1,2.0,0,4.0,0,1\n"
)
WAKES = (
    "time,pid,start,kind,threads,cpu_s,run_queue_s,timeslices\n"
    "2026-09-27 09:59:59.000000,1,1,appender,1,0.5,0,10\n"
    "2026-09-27 09:59:59.000000,1,1,materializer,1,0.5,0,10\n"
    "2026-09-27 09:59:59.000000,1,1,other,2,0.5,0,10\n"
    "2026-09-27 10:00:11.000000,1,1,appender,1,1.5,0,20\n"
    "2026-09-27 10:00:11.000000,1,1,materializer,1,2.5,0,20\n"
    "2026-09-27 10:00:11.000000,1,1,other,2,1.0,0,20\n"
)


def history():
    """Over 10 s: worker 0 reads twice (100 ms, 300 ms), worker 1 writes
    once (1 s) and fails a cas (500 ms), worker 2 has a cas in flight at
    the end, from 10:00:08."""
    return [
        op("10:00:00,000", 0, "invoke", "read"),
        op("10:00:00,100", 0, "ok", "read"),
        op("10:00:01,000", 1, "invoke", "write"),
        op("10:00:02,000", 1, "ok", "write"),
        op("10:00:03,000", 0, "invoke", "read"),
        op("10:00:03,300", 0, "ok", "read"),
        op("10:00:04,000", 1, "invoke", "cas"),
        op("10:00:04,500", 1, "fail", "cas"),
        op("10:00:08,000", 2, "invoke", "cas"),
        op("10:00:10,000", 0, "invoke", "read"),
        op("10:00:10,000", 0, "ok", "read"),
    ]


class SweepTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def store(self, name, tuplesky=True, samples=True):
        path = os.path.join(self.tmp.name, name)
        os.makedirs(path)
        with open(os.path.join(path, "jepsen.log"), "w") as f:
            f.writelines(history())
        with open(os.path.join(path, "results.edn"), "w") as f:
            f.write("{:workload {:valid? true},\n :valid? true}\n")
        if tuplesky:
            for node, served, loop in (("n1", 4, 3.0), ("n2", 0, 1.0)):
                os.makedirs(os.path.join(path, node))
                with open(os.path.join(path, node, "coordd.log"), "w") as f:
                    f.write(metrics(served, 10, loop, 4, 5, 0.02) if served else metrics(served, 10, loop))
        if samples:
            for suffix, text in (("", SAMPLES), ("-threads", THREADS), ("-wakeups", WAKES)):
                with open(os.path.join(path, f"cpu-samples{suffix}.csv"), "w") as f:
                    f.write(text)
            with open(os.path.join(path, "cpu-samples-host.txt"), "w") as f:
                f.write("model=Some CPU\nmhz=2000\ncpus=4\n")
        return path

    def test_the_journal_and_projection_threads(self):
        path = self.store("h")
        # n1's line with its pipeline threads: six appends of about 1 ms and
        # two of 16.4 to 20 ms, 5 s busy; a materializer with no slow job.
        with open(os.path.join(path, "n1", "coordd.log")) as f:
            line = json.loads(f.read()[len("metrics "):])
        line["cost"]["Observed"]["waits"] = {"Observed": {
            "appender_jobs": {"count": 8, "served": {"secs": 5, "nanos": 0},
                              "served_each": {"buckets": [[35, 6], [52, 2]], "max": {"secs": 0, "nanos": 20000000}}},
            "materializer_jobs": {"count": 3, "served": {"secs": 1, "nanos": 0},
                                  "served_each": {"buckets": [[35, 3]], "max": {"secs": 0, "nanos": 1000000}}},
        }}
        line["cost"]["Observed"]["release"] = {"distributions": {
            "round": {"buckets": [[35, 10]], "max": {"secs": 0, "nanos": 1000000}}}}
        with open(os.path.join(path, "n1", "coordd.log"), "w") as f:
            f.write("metrics " + json.dumps(line) + "\n")
        step = sw.read_step("head", "30", path)
        self.assertEqual(list(step.pipelines), ["n1"])
        appender = step.pipelines["n1"]["appender"]
        self.assertEqual(appender.jobs, 8)
        self.assertAlmostEqual(appender.busy_s, 5.0)
        self.assertAlmostEqual(appender.slow_jobs, 0.25)
        # Midpoints: 960 µs six times, (16384 + 20000) / 2 twice.
        self.assertAlmostEqual(appender.slow_time, 2 * 18192 / (6 * 960 + 2 * 18192))
        self.assertEqual(step.pipelines["n1"]["materializer"].slow_jobs, 0)
        self.assertEqual(step.round_ms, (1.0, 1.0))
        text = sw.render([step], "Sweep")
        self.assertIn("**The voters' journal and projection threads**", text)
        self.assertIn("| 30 | head | 1.00 / 1.00 | n1 | 8 | 5.0 | 50% | 25% | 86% | 3 | 1.0 | 10% | 0% | 0% |", text)

    def test_counts_a_command_over_the_voters(self):
        path = self.store("h")
        # Both voters carry traffic; only n1 counts journal groups. The
        # leader, n1, executed 10 commands.
        for node, datagrams, acks in (("n1", 30, 10), ("n2", 20, 5)):
            with open(os.path.join(path, node, "coordd.log")) as f:
                line = json.loads(f.read()[len("metrics "):])
            line["cost"]["Observed"]["traffic"] = {"Observed": {
                "datagrams_sent": datagrams, "acks_sent": acks, "sent_frames": 40,
                "api": {"datagrams_sent": 5, "acks_sent": 1},
                "api_frames": {"submissions": 2, "releases": 3},
            }}
            with open(os.path.join(path, node, "coordd.log"), "w") as f:
                f.write("metrics " + json.dumps(line) + "\n")
        step = sw.read_step("head", "30", path)
        self.assertAlmostEqual(step.counts["peer_datagrams"], 5.0)
        self.assertAlmostEqual(step.counts["peer_acks"], 1.5)
        self.assertAlmostEqual(step.counts["peer_frames"], 8.0)
        self.assertAlmostEqual(step.counts["api_datagrams"], 1.0)
        self.assertAlmostEqual(step.counts["api_releases"], 0.6)
        self.assertAlmostEqual(step.counts["journal_groups"], 0.4)
        self.assertNotIn("evidence_for_marked", step.counts)
        self.assertNotIn("relayed", step.counts)
        text = sw.render([step], "Sweep")
        self.assertIn("**Counts a command, over the five voters**", text)
        # A count no voter carries gets no column.
        self.assertIn("| 30 | head | 5.00 | 1.50 | 8.00 | 1.00 | 0.20 | 0.40 | 0.60 | 0.40 | 0.50 |", text)
        self.assertNotIn("Relayed to the leader alone", text)
        # task-d102's relay and proposal frames, where a build counts them.
        for node, relayed in (("n1", 0), ("n2", 8)):
            with open(os.path.join(path, node, "coordd.log")) as f:
                line = json.loads(f.read()[len("metrics "):])
            line["cost"]["Observed"]["relay"] = {"relayed": relayed, "fallbacks": 1, "not_leading": 0, "asked_leader": 2}
            line["cost"]["Observed"]["proposals"] = {"proposals": 40 if node == "n1" else 0, "frames": 10 if node == "n1" else 0}
            with open(os.path.join(path, node, "coordd.log"), "w") as f:
                f.write("metrics " + json.dumps(line) + "\n")
        step = sw.read_step("head", "30", path)
        self.assertAlmostEqual(step.counts["relayed"], 0.8)
        self.assertAlmostEqual(step.counts["relay_fallbacks"], 0.2)
        self.assertAlmostEqual(step.counts["relay_asked_leader"], 0.4)
        self.assertAlmostEqual(step.counts["proposals"], 4.0)
        self.assertAlmostEqual(step.counts["proposal_frames"], 1.0)
        self.assertNotIn("proposal_bytes", step.counts)
        self.assertNotIn("relay_not_taken", step.counts)
        self.assertIn("Relayed to the leader alone", sw.render([step], "Sweep"))
        # #230's follower counts, where a build has them: n2 took 6 frames
        # with 24 payloads and left 2 untaken.
        with open(os.path.join(path, "n2", "coordd.log")) as f:
            line = json.loads(f.read()[len("metrics "):])
        line["cost"]["Observed"]["relay"].update({"frames_taken": 6, "payloads_taken": 24, "known": 1, "not_taken": 2})
        with open(os.path.join(path, "n2", "coordd.log"), "w") as f:
            f.write("metrics " + json.dumps(line) + "\n")
        step = sw.read_step("head", "30", path)
        self.assertAlmostEqual(step.counts["relay_frames_taken"], 0.6)
        self.assertAlmostEqual(step.counts["relay_payloads_taken"], 2.4)
        self.assertAlmostEqual(step.counts["relay_known"], 0.1)
        self.assertAlmostEqual(step.counts["relay_not_taken"], 0.2)
        self.assertIn("Relayed, not taken", sw.render([step], "Sweep"))

    def test_labels(self):
        self.assertEqual(sw.label("head@30=/s/1"), ("head", "30", 1, "/s/1"))
        self.assertEqual(sw.label("etcd@6n=/s/2"), ("etcd", "6n", 1, "/s/2"))
        self.assertEqual(sw.label("swiftpaxos@120=/s/3"), ("swiftpaxos", "120", 1, "/s/3"))
        self.assertEqual(sw.label("etcd-snap100@30=/s/4"), ("etcd-snap100", "30", 1, "/s/4"))
        self.assertEqual(sw.label("etcd-tls@30=/s/5"), ("etcd-tls", "30", 1, "/s/5"))
        self.assertEqual(sw.label("etcd-tlsauth@120=/s/6"), ("etcd-tlsauth", "120", 1, "/s/6"))
        self.assertEqual(sw.label("head@30#2=/s/8"), ("head", "30", 2, "/s/8"))
        with self.assertRaises(ValueError):
            sw.label("head@30#0=/s/9")
        with self.assertRaises(ValueError):
            sw.label("etcd-auth@30=/s/7")
        with self.assertRaises(ValueError):
            sw.label("other@30=/s/1")

    def test_clients_mix_and_latency(self):
        step = sw.read_step("head", "30", self.store("h"))
        # 5 completed (3 reads, a write, a failed cas), 4 `ok`, over 10 s.
        self.assertEqual(step.completed, 5)
        self.assertAlmostEqual(step.ok_per_s, 0.4)
        self.assertAlmostEqual(step.completed_per_s, 0.5)
        # 0.1 + 1 + 0.3 + 0.5 + 0 s done, and 2 s in flight at the end.
        self.assertAlmostEqual(step.busy_clients, 0.39)
        self.assertAlmostEqual(step.mix[":read"], 0.6)
        self.assertAlmostEqual(step.writes_per_op, 0.4)
        self.assertEqual(step.latency[":read"], (100.0, 300.0))
        self.assertNotIn(":cas", step.latency)

    def test_the_runners_cpu_per_operation_by_part(self):
        step = sw.read_step("head", "30", self.store("h"))
        cpu = step.cpu
        # Per operation, over the five completed: 12 s of the servers'.
        self.assertAlmostEqual(cpu["servers"], 2400.0)
        self.assertAlmostEqual(cpu["clients"], 200.0)
        self.assertAlmostEqual(cpu["jvm"], 800.0)
        self.assertAlmostEqual(cpu["plumbing"], 200.0)
        # 24 busy, less 1 steal and 18 in the groups.
        self.assertAlmostEqual(cpu["else"], 1000.0)
        self.assertAlmostEqual(cpu["busy"], 4800.0)
        # 2 s of loops, split 3:1 by the voters' own lines.
        self.assertAlmostEqual(cpu["leader_loop"], 300.0)
        self.assertAlmostEqual(cpu["followers_loops"], 100.0)
        self.assertAlmostEqual(cpu["tokio"], 800.0)
        self.assertAlmostEqual(cpu["appender"], 200.0)
        self.assertAlmostEqual(cpu["materializer"], 400.0)
        self.assertAlmostEqual(cpu["voters_other"], 100.0)
        self.assertAlmostEqual(step.idle_cores, 16 / 12)
        self.assertAlmostEqual(step.steal_cores, 1 / 12)
        self.assertEqual((step.model, step.cpus), ("Some CPU", "4"))

    def test_commands_a_projection_commit_at_each_voter(self):
        path = self.store("h")
        # n2, a follower, executed 10 commands in 4 projection commits; n1,
        # the leader, in 5.
        with open(os.path.join(path, "n2", "coordd.log"), "w") as f:
            f.write(metrics(0, 10, 1.0, 4, 4))
        step = sw.read_step("head", "30", path)
        self.assertEqual(step.per_projection_commit, {"n1": (2.0, True), "n2": (2.5, False)})
        text = sw.render([step], "Sweep")
        self.assertIn("| Idle cores | Steal cores | Commands a projection commit, by voter |", text)
        self.assertIn(" | 2.00* / 2.50 |", text)
        self.assertIn("not the rows each writes", text)

    def test_a_voter_without_projection_commits_is_left_out(self):
        step = sw.read_step("head", "30", self.store("h"))
        self.assertEqual(step.per_projection_commit, {"n1": (2.0, True)})
        etcd = sw.read_step("etcd", "30", self.store("e", tuplesky=False))
        self.assertEqual(etcd.per_projection_commit, {})
        self.assertIn("| 30 | etcd |", sw.render([etcd], "Sweep"))

    def test_the_leaders_commands_groups_and_run_queue(self):
        step = sw.read_step("head", "30", self.store("h"))
        self.assertAlmostEqual(step.commands_per_op, 2.0)
        self.assertAlmostEqual(step.per_group, 2.5)
        self.assertAlmostEqual(step.per_commit, 2.0)
        self.assertAlmostEqual(step.run_queue_per_cmd_ms, 2.0)

    def test_etcd_has_no_commands(self):
        step = sw.read_step("etcd", "30", self.store("e", tuplesky=False))
        self.assertIsNone(step.commands_per_op)
        self.assertNotIn("leader_loop", step.cpu)
        self.assertAlmostEqual(step.cpu["servers"], 2400.0)

    def test_swiftpaxos_beside_is_read_as_etcd_is_and_has_its_ratio_to_etcd(self):
        # A store that happens to hold coordd logs is still not read for
        # voters: the side says what ran.
        step = sw.read_step("swiftpaxos", "30", self.store("s", tuplesky=True))
        self.assertIsNone(step.commands_per_op)
        self.assertEqual(step.counts, {})
        self.assertEqual(step.memory, {})
        self.assertAlmostEqual(step.cpu["servers"], 2400.0)
        text = sw.render([step, sw.read_step("etcd", "30", self.store("e", tuplesky=False))], "Sweep")
        self.assertIn("| 30 | swiftpaxos | 1.00× | 1.00× | 1.00× |", text)
        self.assertIn("SwiftPaxos's, and every other etcd row's", text)
        snap = sw.read_step("etcd-snap100", "30", self.store("e100", tuplesky=False))
        self.assertIsNone(snap.commands_per_op)
        text = sw.render([snap, sw.read_step("etcd", "30", self.store("e2", tuplesky=False))], "Sweep")
        self.assertIn("| 30 | etcd-snap100 | 1.00× |", text)
        tls = sw.read_step("etcd-tlsauth", "30", self.store("et", tuplesky=False))
        self.assertIsNone(tls.commands_per_op)
        text = sw.render([tls, sw.read_step("etcd", "30", self.store("e3", tuplesky=False))], "Sweep")
        self.assertIn("| 30 | etcd-tlsauth | 1.00× |", text)
        self.assertNotIn("| 30 | swiftpaxos | 0 / ", text)

    def test_the_batch_depth(self):
        path = self.store("h")
        # The leader n1: 10 executed, 40 proposals in 8 frames, 5 turns.
        with open(os.path.join(path, "n1", "coordd.log")) as f:
            line = json.loads(f.read()[len("metrics "):])
        line["cost"]["Observed"]["proposals"] = {"proposals": 40, "frames": 8}
        line["cost"]["Observed"]["flushes"] = {"flushes": 5}
        with open(os.path.join(path, "n1", "coordd.log"), "w") as f:
            f.write("metrics " + json.dumps(line) + "\n")
        step = sw.read_step("head", "30", path)
        self.assertAlmostEqual(step.batch["per_frame"], 5.0)
        self.assertAlmostEqual(step.batch["per_turn"], 2.0)
        etcd = sw.read_step("etcd", "30", self.store("e", tuplesky=False))
        text = sw.render([step, etcd], "Sweep")
        # 2400 ms of servers' CPU an operation; 10 commands a group of 4,
        # 2 a commit of 5 at the leader; no follower commits.
        self.assertIn("| 30 | head | 2400.000 | 5.00 | 2.00 | 2.50 | 2.00 | - |", text)
        section = text[text.index("**Batch depth**"):]
        section = section[:section.index("\n\n", section.index("| ---"))]
        self.assertNotIn("| 30 | etcd |", section)

    def test_a_run_without_samples(self):
        step = sw.read_step("head", "30", self.store("h", samples=False))
        self.assertEqual(step.cpu, {})
        self.assertAlmostEqual(step.commands_per_op, 2.0)

    def test_a_wipe_run_counts_to_its_last_operation(self):
        # A wipe is a fault start, not a heal: the window runs to the last
        # client operation (+21 s), as the summary and the pairs read it.
        path = os.path.join(self.tmp.name, "w")
        os.makedirs(path)
        step = sw.read_step("head", "20", wipe_store(path))
        self.assertEqual(step.window_s, 21.0)

    def test_the_tables_and_the_ratio_to_etcd_at_each_step(self):
        steps = [
            sw.read_step("head", "30", self.store("h30")),
            sw.read_step("base", "30", self.store("b30")),
            sw.read_step("etcd", "30", self.store("e30", tuplesky=False)),
            sw.read_step("head", "60", self.store("h60")),
        ]
        text = sw.render(steps, "Sweep")
        self.assertIn("## Sweep", text)
        self.assertIn("**Runner:** Some CPU (4 CPUs)", text)
        self.assertIn("| 30 | head | 0.4 | 0.5 | 0.4 of 30 | 60% (1) / 20% (1) / 20% (2) | 100.0 / 300.0 | 1000.0 / 1000.0 | - |", text)
        self.assertIn("| 30 | etcd | 0.4 | 0.5 | 0.4 of 30 |", text)
        # Per command: 2400 / 2 commands an operation; per write: 2400 / 0.4.
        self.assertIn("| 30 | head | 2.000 | 1200.000 | 200.000 | 400.000 | 6000.000 | 2.50 | 2.00 | 2.000 | - |", text)
        self.assertIn("| 30 | etcd | - | - | - | - | 6000.000 | - | - | - | - |", text)
        self.assertIn("**Against etcd at the same step**", text)
        self.assertIn("on this runner, Some CPU (4 CPUs);", text)
        self.assertIn("| 30 | head | 1.00× | 1.00× | 1.00× | 1.00× | 1.00× | 1.00× | - |", text)
        # No etcd at 60: no ratio row for it.
        self.assertNotIn("| 60 | head | 1.00×", text)

    def test_a_bad_baseline_gives_no_ratio_and_the_sweep_exits_3(self):
        # #312, #8: an etcd run that failed, was cut short or left no
        # verdict gives no ratio; the head's own rows stay.
        cases = {
            "invalid, exit 42": ({"results.edn": "{:valid? false}\n :valid? false}\n", "test-exit": "42\n"},
                                 "the test exited with status 42; `:valid? false`"),
            "interrupted": ({"test-exit": "124\n"}, "the test exited with status 124"),
            "no results.edn": ({"results.edn": None}, "no results.edn (the test did not finish)"),
            "no history": ({"jepsen.log": ""}, "no client operations in jepsen.log"),
        }
        head = self.store("h")
        for i, (case, (files, why)) in enumerate(cases.items()):
            with self.subTest(case):
                etcd = self.store(f"e{i}", tuplesky=False)
                for name, text in files.items():
                    if text is None:
                        os.remove(os.path.join(etcd, name))
                    else:
                        with open(os.path.join(etcd, name), "w") as f:
                            f.write(text)
                argv = ["jepsen_sweep.py", f"head@30={head}", f"etcd@30={etcd}"]
                with mock.patch.object(sys, "argv", argv), mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}), \
                        mock.patch("sys.stdout", new_callable=io.StringIO) as out:
                    self.assertEqual(sw.main(), 3)
                text = out.getvalue()
                self.assertIn("**Not qualified: 1 of 2 runs left out of every table below**", text)
                self.assertIn(f"| 30 | etcd | `{etcd}` | {why} |", text)
                self.assertIn("| 30 | head | 0.4 | 0.5 |", text)
                self.assertNotIn("| 30 | etcd | 0.4 |", text)
                self.assertNotIn("**Against etcd at the same step**", text)
        argv = ["jepsen_sweep.py", f"head@30={head}", f"etcd@30={self.store('good', tuplesky=False)}"]
        with mock.patch.object(sys, "argv", argv), mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}), \
                mock.patch("sys.stdout", new_callable=io.StringIO) as out:
            self.assertEqual(sw.main(), 0)
        self.assertIn("**Against etcd at the same step**", out.getvalue())

    def test_the_labels_file_holds_each_runs_side_step_and_store(self):
        head, etcd = self.store("h"), self.store("e", tuplesky=False)
        labels = os.path.join(self.tmp.name, "labels.json")
        argv = ["jepsen_sweep.py", "--baseline", "etcd-tls", f"head@30#2={head}", f"etcd-tls@30={etcd}"]
        with mock.patch.object(sys, "argv", argv), \
                mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": "", "JEPSEN_SWEEP_LABELS": labels}), \
                mock.patch("sys.stdout", new_callable=io.StringIO):
            sw.main()
        with open(labels) as f:
            got = json.load(f)
        self.assertEqual(got["baseline"], "etcd-tls")
        self.assertEqual(got["runs"], [
            {"side": "head", "step": "30", "rep": 2, "store": os.path.realpath(head)},
            {"side": "etcd-tls", "step": "30", "rep": 1, "store": os.path.realpath(etcd)},
        ])

    def test_an_unqualified_head_measures_no_capacity(self):
        good, bad = self.store("h1"), self.store("h2")
        with open(os.path.join(bad, "test-exit"), "w") as f:
            f.write("1\n")
        steps = [sw.read_step("head", "30", good), sw.read_step("head", "30", bad, 2)]
        self.assertIsNone(steps[0].unqualified)
        self.assertEqual(steps[1].unqualified, "the test exited with status 1")
        self.assertAlmostEqual(sw.capacity(steps, "30"), steps[0].completed_per_s)
        self.assertIsNone(sw.capacity(steps[1:], "30"))

    def test_batching_by_voter(self):
        path = self.store("h120")
        with open(os.path.join(path, "n2", "coordd.log"), "a") as f:
            f.write('metrics {"cost":{"Observed":{"executed":2000,"busy":{"secs":1,"nanos":0},'
                    '"uptime":{"secs":10,"nanos":0},'
                    '"flushes":{"flushes":500,"peer_events":1500,"api_events":500},'
                    '"proposals":{"proposals":800,"frames":100},'
                    '"cpu":{"Observed":{"domain":{"secs":1,"nanos":0},'
                    '"domain_scheduling":{"Observed":{"voluntary":3000,"involuntary":5}}}},'
                    '"traffic":{"Observed":{"datagrams_sent":6000,"send_calls":5000,'
                    '"api":{"datagrams_sent":2000,"send_calls":1000}}}}}}\n')
        step = sw.read_step("head", "120", path)
        t = step.turns["n2"]
        self.assertEqual((t.executed, t.turns, t.per_turn, t.events_per_turn, t.turns_per_s), (2000, 500, 4.0, 4.0, 50.0))
        self.assertEqual((t.peer_datagrams, t.api_datagrams, t.send_calls, t.per_frame, t.switches, t.loop_ms),
                         (3.0, 1.0, 3.0, 8.0, 1.5, 0.5))
        text = sw.render([step], "Sweep")
        self.assertIn("**Batching by voter**", text)
        self.assertIn("| 120 | head | n2 | 2000 | 500 | 4.00 | 4.00 | 50 | 3.00 | 1.00 | 3.00 | 8.00 | 1.50 | 0.500 |",
                      text)

    def test_client_deadlines_and_paths_by_plane(self):
        path = self.store("h120")
        with open(os.path.join(path, "shim-stats.txt"), "w") as f:
            f.write("late_established=30 late_gave_up=5 late_ms=60000 late_other=0 late_unknown=15 ops=1000 "
                    "resolves=80 shims=120 timed_out=50\n")
        path_of = lambda plane, cwnd, sent, lost, events, rtt, least: (
            f'{{"plane":"{plane}","lane":"Control","role":"Voter","replica":"aa","rtt_micros":{rtt},'
            f'"min_rtt_micros":{least},"cwnd":{cwnd},"congestion_events":{events},"lost_packets":{lost},'
            f'"lost_bytes":0,"sent_packets":{sent}}}')
        with open(os.path.join(path, "n2", "coordd.log"), "a") as f:
            f.write('metrics {"cost":{"Observed":{"executed":2000,"busy":{"secs":1,"nanos":0},'
                    '"uptime":{"secs":10,"nanos":0}}},"paths":['
                    + ",".join([path_of("Api", 12000, 1000, 10, 4, 70000, 69000),
                                path_of("Api", 24000, 3000, 30, 2, 140000, 139000),
                                path_of("Api", 99999, 50, 0, 0, 70000, 69000),
                                path_of("Peer", 500000, 9000, 9, 1, 80000, 79000)])
                    + ']}\n')
        step = sw.read_step("head", "120", path)
        self.assertEqual(step.shims["timed_out"], 50)
        api = step.planes["api"]
        self.assertEqual((api.paths, api.window_p50, api.window_min, api.window_max, api.lost, api.sent),
                         (2, 24000, 12000, 24000, 40, 4000))
        text = sw.render([step], "Sweep")
        self.assertIn("| 120 | head | 1000 | 50 (5.0%) | 30 (60%) | 15 (30%) | 5 (10%) | 0 (0%) | 1.60 | 1200 |", text)
        self.assertIn("| 120 | head | api | 2 | 24000 (12000–24000) | 40 of 4000 (1.00%) | 3.0 | 140.0 | 69.0 |", text)
        self.assertIn("| 120 | head | peer | 1 | 500000 (500000–500000) | 9 of 9000 (0.10%) | 1.0 | 80.0 | 79.0 |", text)

    def test_voters_behind(self):
        path = self.store("h120")
        # n1 executed to 5000 and kept up; n2 stopped 2600 short, was
        # refused for backpressure twice in its boot and pulled 41 pages.
        with open(os.path.join(path, "n1", "executed-at-end"), "w") as f:
            f.write("5000\n")
        with open(os.path.join(path, "n2", "executed-at-end"), "w") as f:
            f.write("2400\n")
        with open(os.path.join(path, "n2", "coordd.log"), "a") as f:
            # The machine's refusals are said at powers of two, a lower
            # bound; the door's are exact on each boot's `the api plane
            # ended` line, summed.
            f.write("this voter's machine refused: Backpressure (1 so far)\n")
            f.write("this voter's machine refused: Backpressure (2 so far)\n")
            f.write("the api plane ended: queued_local=9 queued_remote=1 not_a_voter=0 saturated=0 unavailable=0 "
                    "refused=3 released=5 returned=0\n")
            f.write("catch-up paths: pacer_asks=3 asked=9 pages=4 pulled=256\n")
            f.write("coordd domain=d node=n2\n")
            f.write('metrics {"cost":{"Observed":{"executed":2400,"busy":{"secs":1,"nanos":0},'
                    '"uptime":{"secs":10,"nanos":0},'
                    '"traffic":{"Observed":{"sent_bytes":480000,"sent_lost":0,"sent_lost_streams":0}},'
                    '"relay":{"payloads_taken":2390,"not_taken":4,"kept":3,"kept_taken":2}}}}\n')
            f.write("the api plane ended: queued_local=9 queued_remote=1 refused=4 released=5\n")
            f.write("catch-up paths: pacer_asks=9 asked=50 pages=41 pulled=2624\n")
        step = sw.read_step("head", "120", path)
        self.assertEqual(step.behind["n1"], sw.Behind(short=0, backpressure=0, refused=None, pages=None))
        n2 = step.behind["n2"]
        self.assertEqual((n2.short, n2.backpressure, n2.refused, n2.pages), (2600, 2, 7, 41))
        text = sw.render([step, sw.read_step("etcd", "120", self.store("e120", tuplesky=False))], "Sweep")
        self.assertIn("**Voters behind**", text)
        self.assertIn("| Step | Side | n1 | n2 |", text)
        self.assertIn("| 120 | head | 0 / 0 / - | 2600 / ≥2 / 41 |", text)
        self.assertIn("(each cell: commands short / `Backpressure` refusals, at least / catch-up pages)", text)
        behind = text.split("**Voters behind**")[1].split("**Against etcd")[0]
        self.assertNotIn("| 120 | etcd | 0 / ", behind)
        self.assertIn("**Voters behind, their relay and sends**", text)
        self.assertEqual(
            (n2.payloads_taken, n2.not_taken, n2.sent_bytes_per_command, n2.sent_lost, n2.sent_lost_streams),
            (2390, 4, 200.0, 0, 0),
        )
        self.assertIn("| 120 | head | n2 | 2600 | ≥2 | 7 | 41 | 2390 | 4 | 3 | 2 | 200 | 0 (0) |", text)
        self.assertIn("| 120 | head | n1 | 0 | 0 | - | - | - | - | - | - |", text)

    def test_the_voters_memory(self):
        path = self.store("m")
        # n1 led (its commits) and was sampled twice; n2 restarted, so its
        # end is its second boot's and its peak the larger high-water mark.
        with open(os.path.join(path, "cpu-samples-memory.csv"), "w") as f:
            f.write("time,pid,start,rss_kib,hwm_kib\n"
                    "2026-09-27 10:00:00.000000,1,1,102400,102400\n"
                    "2026-09-27 10:00:10.000000,1,1,153600,204800\n"
                    "2026-09-27 10:00:00.000000,2,1,51200,307200\n"
                    "2026-09-27 10:00:10.000000,3,9,40960,61440\n")
        with open(os.path.join(path, "cpu-samples-nodes.csv"), "w") as f:
            f.write("pid,start,node\n1,1,n1\n2,1,n2\n3,9,n2\n")
        step = sw.read_step("head", "30", path)
        self.assertEqual(step.memory, {"n1": (150.0, 200.0), "n2": (40.0, 300.0)})
        # etcd's members: n1 led at term 2, then n2 at term 3, so n2 is
        # starred; an etcd run without samples has no row.
        epath = self.store("e", tuplesky=False)
        with open(os.path.join(epath, "cpu-samples-memory.csv"), "w") as f:
            f.write("time,pid,start,rss_kib,hwm_kib\n"
                    "2026-09-27 10:00:10.000000,7,1,81920,92160\n"
                    "2026-09-27 10:00:10.000000,8,1,71680,102400\n")
        with open(os.path.join(epath, "cpu-samples-nodes.csv"), "w") as f:
            f.write("pid,start,node\n7,1,n1\n8,1,n2\n")
        for node, lines in (("n1", ['{"msg":"8e9e05c52164694d became leader at term 2"}']),
                            ("n2", ['{"msg":"91bc3c398fb3c146 became follower at term 2"}',
                                    '{"msg":"91bc3c398fb3c146 became leader at term 3"}'])):
            os.makedirs(os.path.join(epath, node))
            with open(os.path.join(epath, node, "etcd.log"), "w") as f:
                f.write("\n".join(lines) + "\n")
        estep = sw.read_step("etcd", "30", epath)
        self.assertEqual(estep.etcd_leader, "n2")
        self.assertEqual(estep.memory, {"n1": (80.0, 90.0), "n2": (70.0, 100.0)})
        text = sw.render([step, estep, sw.read_step("etcd", "30", self.store("e2", tuplesky=False))], "Sweep")
        self.assertIn("**The servers' memory**", text)
        self.assertIn("| 30 | head | 150 / 200* | 40 / 300 |", text)
        self.assertIn("| 30 | etcd | 80 / 90 | 70 / 100* |", text)
        section = text[text.index("**The servers' memory**"):text.index("**Against etcd")]
        self.assertEqual(section.count("| 30 | etcd"), 1)


class ServerProfileTests(unittest.TestCase):
    """server_profile.py's counts an operation, and etcd by kind of work."""

    setUp, tearDown, store = SweepTests.setUp, SweepTests.tearDown, SweepTests.store

    def test_the_servers_counts_and_etcd_by_kind(self):
        path = self.store("e", tuplesky=False)
        import datetime
        at = lambda s: datetime.datetime(2026, 9, 27, 10, 0, s, tzinfo=datetime.timezone.utc).timestamp()
        # 10:00:01 to 10:00:05: a write, a read and a failed cas completed.
        with open(os.path.join(path, "cpu-samples-servers.txt"), "w") as f:
            f.write(f"comm=etcd\npids=1 2 3 4 5\nwindow_start={at(1)}\nwindow_end={at(5)}\ninterfaces=5\n"
                    "packets_sent=30\npackets_received=36\nsyscalls=1,200\ncontext_switches=90\n"
                    "task_clock_ms=6.0\nleader_pid=1\nfollower_pid=2\n")
        with open(os.path.join(path, "cpu-samples-servers-etcd-leader.txt"), "w") as f:
            f.write("runtime.mallocgc;go.etcd.io/raft/v3.(*raft).Step;main\n"
                    "[k]__x64_sys_futex;runtime.futex;google.golang.org/grpc.(*Server).serve\n"
                    "crypto/aes.gcmAesEnc;crypto/tls.(*Conn).Write;google.golang.org/grpc.(*Server).serve\n"
                    "go.etcd.io/bbolt.(*Cursor).search;go.etcd.io/etcd/server/v3/storage/backend.(*readTx).UnsafeRange\n")
        with open(os.path.join(path, "cpu-samples-servers-etcd-follower.txt"), "w") as f:
            f.write("[unknown]\n0x1234\n")
        step = sw.read_step("etcd", "30", path)
        self.assertEqual(step.servers["ops"], 3)
        leader = step.etcd_profile["leader"]
        self.assertEqual(leader[0], 4)
        self.assertEqual(leader[1], {"allocator": 25.0, "kernel": 25.0, "crypto": 25.0, "B-tree search": 25.0})
        self.assertEqual(leader[2]["gRPC"], 50.0)
        self.assertEqual(leader[2]["TLS"], 25.0)
        self.assertEqual(leader[2]["raft"], 25.0)
        self.assertEqual(leader[2]["MVCC and apply"], 25.0)
        self.assertEqual(leader[3], 0.0)
        self.assertEqual(step.etcd_profile["follower"][3], 100.0)
        text = sw.render([step], "Sweep")
        self.assertIn("**The servers' system calls, context switches and packets an operation**", text)
        self.assertIn("| 30 | etcd | 4.0 | 3 | 400.00 | 30.00 | 10.00 | 12.00 | 2.000 |", text)
        self.assertIn("**etcd by call graph**", text)
        self.assertIn("| 30 | etcd | leader | 4 | 0% | 25.0% | 25.0% | 0.0% | 25.0% |", text)
        self.assertIn("| 30 | etcd | follower | 2 | 100% |", text)

    def test_no_counts_no_table(self):
        step = sw.read_step("etcd", "30", self.store("e", tuplesky=False))
        self.assertEqual(step.servers, {})
        self.assertNotIn("system calls, context switches", sw.render([step], "Sweep"))


class HeadAgainstBaseTests(unittest.TestCase):
    """A step that runs base, head, head, base: each pair and the means."""

    @staticmethod
    def made(side, rep, completed, servers, busy):
        step = sw.Step(side, "30", "/s", rep)
        step.completed_per_s = completed
        step.cpu = {"servers": servers, "busy": busy}
        return step

    def test_each_pair_and_the_mean_over_both_orders(self):
        steps = [
            self.made("base", 1, 1000.0, 1.0, 2.0),
            self.made("head", 1, 1100.0, 0.9, 1.8),
            self.made("head", 2, 950.0, 1.05, 2.1),
            self.made("base", 2, 1000.0, 1.0, 2.0),
        ]
        rows = [line for line in sw.render(steps, "Sweep").splitlines() if line.startswith("| 30 | ")]
        self.assertIn("| 30 | 1 | base, head | +10.0% | -10.0% | -10.0% |", rows)
        self.assertIn("| 30 | 2 | head, base | -5.0% | +5.0% | +5.0% |", rows)
        self.assertIn("| 30 | mean | both | +2.5% | -2.5% | -2.5% |", rows)
        # The second runs are named as such in the other tables.
        self.assertIn("| 30 | head #2 |", sw.render(steps, "Sweep"))

    def test_one_pair_has_no_mean_and_a_lone_side_no_table(self):
        one = [self.made("head", 1, 1100.0, 0.9, 1.8), self.made("base", 1, 1000.0, 1.0, 2.0)]
        text = sw.render(one, "Sweep")
        self.assertIn("| 30 | 1 | head, base | +10.0% |", text)
        self.assertNotIn("| 30 | mean |", text)
        self.assertNotIn("**Head against base**", sw.render([self.made("head", 1, 1.0, 1.0, 1.0)], "Sweep"))

    def test_a_missing_run_drops_its_own_pair_and_no_other(self):
        # base, head, head #2, base #2 with the first head missing: the second
        # pair stands alone and the first base is in no pair.
        steps = [
            self.made("base", 1, 500.0, 2.0, 4.0),
            self.made("head", 2, 1100.0, 0.9, 1.8),
            self.made("base", 2, 1000.0, 1.0, 2.0),
        ]
        rows = [line for line in sw.render(steps, "Sweep").splitlines() if line.startswith("| 30 | ")]
        self.assertIn("| 30 | 1 | head, base | +10.0% | -10.0% | -10.0% |", rows)
        self.assertFalse([r for r in rows if r.startswith("| 30 | 2 | ") or r.startswith("| 30 | mean | ")])

    def test_a_measure_missing_from_one_run_drops_that_pair_from_its_means(self):
        # Pair 1's head has no CPU samples: the CPU means are pair 2's alone,
        # base 10 against head 11, not base (1 + 10) / 2 against head 11.
        steps = [
            self.made("base", 1, 1000.0, 1.0, 2.0),
            self.made("head", 1, 1100.0, None, None),
            self.made("head", 2, 1100.0, 11.0, 22.0),
            self.made("base", 2, 1000.0, 10.0, 20.0),
        ]
        rows = [line for line in sw.render(steps, "Sweep").splitlines() if line.startswith("| 30 | ")]
        self.assertIn("| 30 | 1 | base, head | +10.0% | - | - |", rows)
        self.assertIn("| 30 | mean | both | +10.0% | +10.0% | +10.0% |", rows)


class OfferedRateTests(unittest.TestCase):
    """CLIENTS@RATE steps: the label, the capacity and the crowded mark."""

    @staticmethod
    def made(side, step, completed, busy):
        s = sw.Step(side, step, "/s", 1)
        s.completed_per_s = completed
        s.busy_clients = busy
        return s

    def test_a_label_with_an_offered_rate(self):
        self.assertEqual(sw.label("head@480@2000#2=/s"), ("head", "480@2000", 2, "/s"))
        self.assertEqual(sw.offered("480@2000"), (480, 2000))
        self.assertEqual(sw.offered("120"), (120, None))
        self.assertEqual(sw.offered("48n@900"), (None, 900))
        with self.assertRaises(ValueError):
            sw.label("head@480@0.5=/s")

    def test_capacity_is_the_heads_mean_at_the_step(self):
        steps = [
            self.made("head", "120", 2000.0, 40.0),
            self.made("etcd", "120", 5000.0, 40.0),
            self.made("head", "120", 2200.0, 40.0),
            self.made("head", "30", 1000.0, 18.0),
        ]
        self.assertEqual(sw.capacity(steps, "120"), 2100.0)
        self.assertIsNone(sw.capacity(steps, "240"))

    def test_a_crowded_offered_step_is_marked(self):
        free = self.made("head", "480@2000", 2000.0, 100.0)
        crowded = self.made("head", "480@4000", 3000.0, 400.0)
        unthrottled = self.made("head", "120", 2000.0, 119.0)
        self.assertFalse(sw.crowded(free))
        self.assertTrue(sw.crowded(crowded))
        self.assertFalse(sw.crowded(unthrottled))

    def test_busy_clients_of_the_step_and_a_starved_run_flagged(self):
        # etcd-tls busy 26 and 25 of 30 (25.5); a head at 19.5 is under 80%
        # of that and flagged, one at 22 is not; etcd's own rows never are.
        steps = [self.made("etcd-tls", "30", 2500.0, 26.0), self.made("etcd-tls", "30", 2500.0, 25.0),
                 self.made("head", "30", 2000.0, 19.5), self.made("head", "30", 2000.0, 22.0),
                 self.made("base", "120", 2000.0, 45.0)]
        self.assertTrue(sw.starved(steps[2], steps, "etcd-tls"))
        self.assertFalse(sw.starved(steps[3], steps, "etcd-tls"))
        self.assertFalse(sw.starved(steps[0], steps, "etcd-tls"))
        self.assertFalse(sw.starved(steps[4], steps, "etcd-tls"))  # no baseline at its step
        self.assertEqual(sw.busy_cell(steps[2], steps, "etcd-tls"), "19.5 of 30 ⚑")
        self.assertEqual(sw.busy_cell(steps[3], steps, "etcd-tls"), "22.0 of 30")
        self.assertEqual(sw.busy_cell(self.made("head", "48n", 1.0, 3.0), steps, "etcd-tls"), "3.0")


class NotOkTests(unittest.TestCase):
    def test_withheld_reads_and_failures_by_kind(self):
        s = sw.Step("head", "120", "/s", 1)
        s.completed = 10
        s.not_ok = {(":read", "fail", ":output-withheld"): 2, (":cas", "fail", "(none given)"): 5,
                    (":write", "info", ":timeout"): 1}
        self.assertEqual(sw.withheld(s), 2)
        text = "\n".join(sw.not_ok_table([s]))
        self.assertIn("| 120 | head | 2 / 0 | 0 / 1 | 5 / 0 | 2 |", text)
        self.assertIn("cas fail `(none given)` ×5", text)
        self.assertEqual(sw.not_ok_table([sw.Step("head", "30", "/s", 1)]), [])


class BaselineTests(unittest.TestCase):
    """--baseline etcd-tls: ratios over etcd with TLS, the mean of its runs."""

    @staticmethod
    def made(side, rep, completed, servers):
        step = sw.Step(side, "30", "/s", rep)
        step.completed_per_s = completed
        step.cpu = {"servers": servers}
        return step

    def test_ratios_over_the_tls_baseline_mean_with_plain_etcd_beside(self):
        steps = [
            self.made("head", 1, 1000.0, 1.0),
            self.made("etcd-tls", 1, 2100.0, 0.55),
            self.made("etcd", 1, 2400.0, 0.5),
            self.made("etcd-tls", 2, 1900.0, 0.45),
            self.made("head", 2, 1200.0, 1.2),
        ]
        text = sw.render(steps, "Sweep", "etcd-tls")
        rows = [line for line in text.split("**Against etcd at the same step**")[1].splitlines()
                if line.startswith("| 30 | ")]
        # etcd-tls's mean: 2000/s at 0.5 ms an operation.
        self.assertEqual(rows, [
            "| 30 | head | - | 0.50× | 2.00× | - | - | - | - |",
            "| 30 | etcd | - | 1.20× | 1.00× | - | - | - | - |",
            "| 30 | head #2 | - | 0.60× | 2.40× | - | - | - | - |",
            "| 30 | head mean | - | 0.55× | 2.20× | - | - | - | - |",
        ])
        self.assertIn("etcd's with TLS on both planes", text)

    def test_an_unqualified_baseline_run_leaves_the_mean(self):
        # #312, #8: etcd-tls #2 was invalid, so the ratios are over #1 alone.
        steps = [
            self.made("head", 1, 1000.0, 1.0),
            self.made("etcd-tls", 1, 2100.0, 0.55),
            self.made("etcd-tls", 2, 1900.0, 0.45),
        ]
        steps[2].unqualified = "`:valid? false`"
        text = sw.render(steps, "Sweep", "etcd-tls")
        self.assertIn("**Not qualified: 1 of 3 runs left out of every table below**", text)
        self.assertIn("| 30 | etcd-tls #2 | `/s` | `:valid? false` |", text)
        self.assertIn("| 30 | head | - | 0.48× | 1.82× | - | - | - | - |", text)

    def test_without_the_baseline_at_a_step_no_ratio(self):
        text = sw.render([self.made("head", 1, 1000.0, 1.0), self.made("etcd", 1, 2000.0, 0.5)], "Sweep", "etcd-tls")
        self.assertNotIn("**Against etcd at the same step**", text)


if __name__ == "__main__":
    unittest.main()


class ByRoleTests(unittest.TestCase):
    """Each server's CPU over the window, and the leader against the followers."""

    def test_node_cpu_takes_each_server_between_the_two_rows(self):
        with tempfile.TemporaryDirectory() as store:
            with open(os.path.join(store, "cpu-samples-nodes.csv"), "w") as f:
                f.write("pid,start,node\n10,1,n1\n11,1,n2\n12,9,n2\n")
            with open(os.path.join(store, "cpu-samples-procs.csv"), "w") as f:
                f.write(
                    "time,pid,start,cpu_s\n"
                    "2026-11-14 08:00:00.000000,10,1,5.00\n"
                    "2026-11-14 08:00:00.000000,11,1,3.00\n"
                    "2026-11-14 08:02:00.000000,10,1,65.00\n"
                    "2026-11-14 08:02:00.000000,11,1,23.00\n"
                    # n2 restarted inside the window: its new process counts from its start.
                    "2026-11-14 08:02:00.000000,12,9,4.00\n"
                )
            a = datetime.datetime(2026, 11, 14, 8, 0, 0)
            b = datetime.datetime(2026, 11, 14, 8, 2, 0)
            self.assertEqual(sw.node_cpu(store, a, b), {"n1": 60.0, "n2": 24.0})
            self.assertEqual(sw.node_cpu(store, a, datetime.datetime(2026, 11, 14, 8, 1, 0)), {})

    def test_the_table_puts_the_leader_against_the_followers_mean(self):
        steps = []
        for side, leader in (("head", "n1"), ("etcd-tls", "n3")):
            step = sw.Step(side, "120", "/s")
            step.node_cpu = {"n1": 0.5, "n2": 0.2, "n3": 0.3, "n4": 0.2, "n5": 0.3}
            step.leader_node = leader
            steps.append(step)
        text = sw.render(steps, "Sweep", baseline="etcd-tls")
        self.assertIn("**The servers' CPU per operation by role**", text)
        self.assertIn("| 120 | head | n1 | 0.500 | 0.250 | 0.200–0.300 | 2.00 | 1.500 |", text)
        self.assertIn("| 120 | etcd-tls | n3 | 0.300 | 0.300 | 0.200–0.500 | 1.00 | 1.500 |", text)
