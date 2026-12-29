"""Tests for jepsen_pairs.py: python3 -m unittest test_jepsen_pairs (from scripts/ci)."""

import io
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

import jepsen_pairs as jp


def op(ts, worker, kind, f="read"):
    return f"2026-09-27 {ts}{{GMT}}\tINFO\t[jepsen worker {worker}] jepsen.print: {worker}\t:{kind}\t:{f}\tnil\n"


def metrics(served, executed, loop_s, process_s, streams=None):
    cost = {
        "executed": executed,
        "busy": {"secs": 1, "nanos": 0},
        "uptime": {"secs": 10, "nanos": 0},
        "recent": {"Unavailable": "NotInstrumented"},
        "reads": {"served": served, "refused": 0, "rounds": served, "confirmed": served, "waited_ms": 0},
        "cpu": {"Observed": {"domain": {"secs": 0, "nanos": int(loop_s * 1e9)}, "process": {"secs": process_s, "nanos": 0}}},
    }
    if streams is not None:
        cost.update(
            established_fast=100,
            established_slow=900,
            fast_path={"missed_path": 810, "missed_deps": 90},
            traffic={"Observed": {"sent_frames": 10000, "sent_streams": streams, "sent_lost": 64 if streams < 5000 else 2,
                                  "sent_lost_streams": 1 if streams < 5000 else 2, "datagrams_sent": 5000}},
        )
    return "metrics " + json.dumps({"stages": [], "cost": {"Observed": cost}}) + "\n"


def store(root, name, read_ms, leader_loop_s, process_s):
    """A run of four reads over 10 s (0.4 `ok`/s), each taking read_ms,
    with a leader n1 and a follower n2 that each executed 1000 commands."""
    path = os.path.join(root, name)
    os.makedirs(os.path.join(path, "n1"))
    os.makedirs(os.path.join(path, "n2"))
    lines = []
    for i, second in enumerate((0, 3, 6, 10)):
        lines.append(op(f"10:00:{second:02d},000", i, "invoke"))
        lines.append(op(f"10:00:{second:02d},{read_ms:03d}", i, "ok"))
    with open(os.path.join(path, "jepsen.log"), "w") as f:
        f.writelines(lines)
    with open(os.path.join(path, "n1", "coordd.log"), "w") as f:
        f.write(metrics(4, 1000, leader_loop_s, process_s))
    with open(os.path.join(path, "n2", "coordd.log"), "w") as f:
        f.write(metrics(0, 1000, 0.4, process_s))
    with open(os.path.join(path, "results.edn"), "w") as f:
        f.write(VALID)
    return path


VALID = "{:workload {:valid? true},\n :valid? true}\n"


class WipeTests(unittest.TestCase):
    def test_a_wipe_run_counts_to_its_last_operation(self):
        # The wipe cell heals nothing (jepsen_summary.final_heal): 3 `ok`
        # in 21 s, not the first one over the 5 s to the wipe.
        from test_jepsen_summary import wipe_store
        with tempfile.TemporaryDirectory() as d:
            run = jp.read_run("head", wipe_store(d))
        self.assertAlmostEqual(run.ok_per_s, 3 / 21)


class PairTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = self.tmp.name
        # Pair 1 ran base then head, pair 2 head then base.
        self.runs = [
            jp.read_run("base", store(root, "1", 50, 0.6, 2)),
            jp.read_run("head", store(root, "2", 40, 0.5, 2)),
            jp.read_run("head", store(root, "3", 30, 0.5, 1)),
            jp.read_run("base", store(root, "4", 60, 0.7, 2)),
        ]

    def tearDown(self):
        self.tmp.cleanup()

    def test_a_run_reads_its_measures(self):
        run = self.runs[0]
        # Four `ok` from the first invocation to the last completion, 10.05 s.
        self.assertAlmostEqual(run.ok_per_s, 4 / 10.05)
        self.assertEqual(run.read_p99, 50)
        # Both voters' process CPU (2 s each) over the 4 operations.
        self.assertAlmostEqual(run.voters_cpu_per_op, 1000.0)
        self.assertAlmostEqual(run.leader_loop, 0.6)
        self.assertAlmostEqual(run.followers_loop, 0.4)
        self.assertAlmostEqual(run.leader_excess, 0.2)
        self.assertIsNone(run.servers_cpu_per_op)

    def test_a_named_profile_whose_window_cannot_be_costed_stays_in_percent(self):
        run = jp.Run(label="x", store="", leader_loop=0.8)
        self.assertEqual(run.profile_loop, 0.8)
        run.sampled_leader = "n2"
        self.assertIsNone(run.profile_loop)
        run.sampled_leader_loop = 0.6
        self.assertEqual(run.profile_loop, 0.6)

    def test_pairs_take_either_order(self):
        paired = jp.pairs(self.runs)
        self.assertEqual([(b.store[-1], h.store[-1]) for b, h in paired], [("1", "2"), ("4", "3")])

    def test_a_numbered_run_missing_from_its_pair_leaves_the_others_paired(self):
        # Pair 1's head left no store: base1, head2, base2, base3, head3.
        # Two at a time would compare base1 with head2 and drop the rest.
        def run(label, n):
            return jp.Run(label=label, store=f"{label}{n}", pair=n)

        runs = [run("base", 1), run("head", 2), run("base", 2), jp.Run(label="etcd", store="e"),
                run("base", 3), run("head", 3)]
        self.assertEqual([(b.store, h.store) for b, h in jp.pairs(runs)], [("base2", "head2"), ("base3", "head3")])

    def test_a_numbered_pair_whose_etcd_run_is_missing_is_compared_with_none(self):
        # Pair 1's etcd run left no store: base#1, head#1, head#2, base#2, etcd#2.
        def run(label, n):
            return jp.Run(label=label, store=f"{label}{n}", pair=n)

        runs = [run("base", 1), run("head", 1), run("head", 2), run("base", 2), run("etcd", 2)]
        groups = jp.beside_etcd(runs)
        self.assertEqual([(e.store, [r.store for r in rs]) for e, rs in groups], [("etcd2", ["head2", "base2"])])

    def test_the_command_line_takes_a_pair_number(self):
        argv = sys.argv
        try:
            sys.argv = ["jepsen_pairs.py", "base#1=" + self.runs[0].store, "head#1=" + self.runs[1].store]
            with mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}), \
                    mock.patch("sys.stdout", new_callable=io.StringIO) as out:
                self.assertEqual(jp.main(), 0)
            self.assertIn("| Pair (head less base) |", out.getvalue())
            for bad in ("etcd#x=" + self.runs[0].store, "base#x=" + self.runs[0].store):
                sys.argv = ["jepsen_pairs.py", bad]
                with mock.patch("sys.stderr", new_callable=io.StringIO):
                    self.assertEqual(jp.main(), 2)
        finally:
            sys.argv = argv

    def test_the_table_gives_each_pair_and_the_mean(self):
        text = jp.render(self.runs, "Paired")
        self.assertIn("| 1 | base | 0.4 | 50 | 1000.00 | - | - | - | 0.600 | 0.400 | 0.200 |", text)
        # Pair 1: read p99 40 against 50; pair 2: 30 against 60.
        self.assertIn("| 1 | +0.0 (+0.1%) | -10 (-20.0%) | +0.00 (+0.0%) | - | - | - | -0.100 (-16.7%) | +0.000 (+0.0%) | -0.100 (-50.0%) |", text)
        self.assertIn("| 2 | +0.0 (+0.3%) | -30 (-50.0%) | -500.00 (-50.0%) | - | - | - | -0.200 (-28.6%) |", text)
        self.assertIn("| mean (smallest to largest) of 2 | +0.0 (0.0 to 0.0) | -20 (-30 to -10) |", text)

    def test_profiles_are_costed_per_command_by_build(self):
        profile = (
            "leader thread 1, 0.30 of a core over the 5 s before, sampled at 999 Hz; Samples: 5K\n"
            "by object: coordd 60.00%, libc.so.6 25.00%\n"
            "    {resend:>6}%  coordd  [.] coord_consensus::leader::Leader::resend_unvoted\n"
            "     5.00%  libc.so.6  [.] malloc\n"
        )
        for run in self.runs:
            with open(os.path.join(run.store, "leader-profile.txt"), "w") as f:
                f.write(profile.format(resend="20.00" if run.label == "base" else "10.00"))
        runs = [jp.read_run(r.label, r.store) for r in self.runs]
        self.assertEqual(runs[0].profile[("coordd", "coord_consensus::leader::Leader::resend_unvoted")], 20.0)
        text = jp.render(runs, "Paired")
        # Base: 20% of 0.6 and 0.7 ms, 130 µs; head: 10% of 0.5 ms, 50 µs.
        self.assertIn("| `coord_consensus::leader::Leader::resend_unvoted` | `coordd` | 130.0 | 50.0 | -80.0 |", text)
        self.assertIn("| `malloc` | `libc.so.6` | 32.5 | 25.0 | -7.5 |", text)

    def test_traffic_and_fast_path_by_pair(self):
        root = self.tmp.name
        runs = []
        for name, label, streams in (("t1", "base", 10000), ("t2", "head", 3100)):
            path = store(root, name, 50, 0.6, 2)
            with open(os.path.join(path, "n1", "coordd.log"), "w") as f:
                f.write(metrics(4, 1000, 0.6, 2, streams))
            runs.append(jp.read_run(label, path))
        self.assertAlmostEqual(runs[1].frames_per_stream, 10000 / 3100)
        text = jp.render(runs, "Paired")
        self.assertIn("| 1 | base | 10.0% | 90.0% | 10.00 | 10.00 | 1.00 | 5.00 | 2 | 2 |", text)
        self.assertIn("| 2 | head | 10.0% | 90.0% | 10.00 | 3.10 | 3.23 | 5.00 | 64 | 1 |", text)
        self.assertIn("| 1 | +0.0% (+0.0%) | +0.0% (+0.0%) | +0.00 (+0.0%) | -6.90 (-69.0%) | +2.23 (+222.6%) "
                      "| +0.00 (+0.0%) | +62 (+3100.0%) | -1 (-50.0%) |", text)

    def test_a_call_graph_run_is_costed_with_its_callees(self):
        with open(os.path.join(self.runs[1].store, "leader-profile-inclusive.txt"), "w") as f:
            f.write("leader thread 1, call graph\n"
                    "    60.00%     2.00%  coordd  [.] coordd::serve::Domain<P>::run\n"
                    "    20.00%    10.00%  coordd  [.] coord_daemon::voter::Voter<P>::pump_reads\n")
        runs = [jp.read_run(r.label, r.store) for r in self.runs]
        text = jp.render(runs, "Paired")
        self.assertIn("(run 2, head, the job's call-graph profile; microseconds per command, of its 500)", text)
        self.assertIn("| `coord_daemon::voter::Voter<P>::pump_reads` | `coordd` | 100.0 | 50.0 |", text)

    def test_a_call_graph_run_is_split_by_phase_per_command(self):
        turn = "coordd::serve::Domain<P>::run::{{closure}};coordd::serve::Domain<P>::turn::{{closure}}"
        with open(os.path.join(self.runs[1].store, "leader-profile-chains.txt"), "w") as f:
            f.write("leader thread 1, call graph\n"
                    "    60.00%  libc.so.6  [.] malloc\n"
                    f"60.00% {turn};coord_daemon::voter::Voter<P>::pump_reads;malloc\n"
                    "    40.00%  coordd  [.] coord_consensus::leader::Leader::resend_unvoted\n"
                    f"40.00% {turn};coord_daemon::voter::Voter<P>::resend_proposals;"
                    "coord_consensus::leader::Leader::resend_unvoted\n")
        runs = [jp.read_run(r.label, r.store) for r in self.runs]
        text = jp.render(runs, "Paired")
        # 60% and 40% of the run's 500 µs per command.
        self.assertIn("| `coord_daemon::voter::Voter<P>::pump_reads` | 300.0 | 300.0 |", text)
        self.assertIn("| `coord_daemon::voter::Voter<P>::resend_proposals` | 200.0 | 0.0 |", text)
        self.assertIn("(run 2, head: 300.0 µs per command in", text)

    def test_the_resend_timer_and_the_profiled_share_by_pair(self):
        root = self.tmp.name
        runs = []
        for name, label, resends, share in (("r1", "base", None, "10.00"), ("r2", "head", True, "1.00")):
            path = store(root, name, 50, 0.6, 2)
            if resends:
                text = metrics(4, 1000, 0.6, 2)
                cost = json.loads(text[len("metrics "):])
                cost["cost"]["Observed"]["resends"] = {"decided": 0, "acknowledged": 0, "unanswered": 0,
                                                       "duplicate_votes": 0, "calls": 400, "scanned": 10000,
                                                       "time": {"secs": 0, "nanos": 40000000},
                                                       "longest": {"secs": 0, "nanos": 2000000}}
                with open(os.path.join(path, "n1", "coordd.log"), "w") as f:
                    f.write("metrics " + json.dumps(cost) + "\n")
            with open(os.path.join(path, "leader-profile.txt"), "w") as f:
                f.write("leader thread 1\nby object: coordd 60.00%\n"
                        f"    {share}%  coordd  [.] coord_consensus::leader::Leader::resend_unvoted\n")
            runs.append(jp.read_run(label, path))
        self.assertAlmostEqual(runs[1].resend_ms_per_call, 0.1)
        text = jp.render(runs, "Paired")
        # The base has no timer; its profile gives 10% of 0.6 ms, 60 µs.
        self.assertIn("| 1 | base | - | - | - | 60.0 |", text)
        self.assertIn("| 2 | head | 0.100 | 2.00 | 25.0 | 6.0 |", text)
        self.assertIn("| 1 | - | - | - | -54.0 (-90.0%) |", text)

    def test_the_allocator_copies_and_memory_by_pair(self):
        for run, (alloc_sym, alloc_pct, rss) in zip(self.runs[:2], (("_int_malloc", "20.00", 130), ("mi_malloc", "5.00", 175))):
            with open(os.path.join(run.store, "leader-profile.txt"), "w") as f:
                f.write("leader thread 1\nby object: coordd 60.00%\n"
                        f"    {alloc_pct}%  libc.so.6  [.] {alloc_sym}\n"
                        "    10.00%  libc.so.6  [.] __memcmp_avx2_movbe\n")
            with open(os.path.join(run.store, "cpu-samples-memory.csv"), "w") as f:
                f.write("time,pid,start,rss_kib,hwm_kib\n"
                        f"2026-10-07 10:00:00.000000,1,1,{rss * 1024},{(rss + 10) * 1024}\n")
        runs = [jp.read_run(r.label, r.store) for r in self.runs[:2]]
        # Base: 20% of 0.6 ms; head: 5% of 0.5 ms.
        self.assertAlmostEqual(runs[0].alloc_us, 120.0)
        self.assertAlmostEqual(runs[1].alloc_us, 25.0)
        text = jp.render(runs, "Paired")
        self.assertIn("| 1 | base | 120.0 | 60.0 | 0.0 |", text)
        self.assertIn("| 2 | head | 25.0 | 50.0 | 0.0 |", text)
        self.assertIn("| 1 | -95.0 (-79.2%) | -10.0 (-16.7%) |", text)
        self.assertIn("| 1 | base | 130 | 130 | 140 |", text)
        self.assertIn("| 1 | +45 (+34.6%) | +45 (+34.6%) | +45 (+32.1%) |", text)

    def test_the_loops_and_tokio_threads_over_the_workload(self):
        path = self.runs[0].store
        with open(os.path.join(path, "cpu-samples.csv"), "w") as f:
            f.write("time,host_busy_s,host_total_s,cpus,servers_s,steal_s\n"
                    "2026-09-27 09:59:59.000000,0,0,4,10,0\n"
                    "2026-09-27 10:00:11.000000,0,0,4,14,0\n")
        # Two voters, the second killed after 10:00:05 and restarted as
        # pid 3, whose readings count from its start.
        with open(os.path.join(path, "cpu-samples-threads.csv"), "w") as f:
            f.write("time,pid,start,loop_cpu_s,loop_runq_s,workers_cpu_s,workers_runq_s,workers\n"
                    "2026-09-27 09:59:59.000000,1,1,1.0,0,2.0,0,8\n"
                    "2026-09-27 09:59:59.000000,2,1,1.0,0,2.0,0,8\n"
                    "2026-09-27 10:00:05.000000,1,1,1.3,0,2.4,0,8\n"
                    "2026-09-27 10:00:05.000000,2,1,1.1,0,2.2,0,8\n"
                    "2026-09-27 10:00:11.000000,1,1,1.6,0,2.8,0,8\n"
                    "2026-09-27 10:00:11.000000,3,5,0.1,0,0.2,0,8\n")
        run = jp.read_run("base", path)
        # Four completed reads: 4 s; 0.6 + 0.1 + 0.1 s; 0.8 + 0.2 + 0.2 s.
        self.assertAlmostEqual(run.servers_cpu_per_op, 1000.0)
        self.assertAlmostEqual(run.loops_cpu_per_op, 200.0)
        self.assertAlmostEqual(run.workers_cpu_per_op, 300.0)

    def test_the_leaders_tokio_threads_by_build(self):
        for run, futex in zip(self.runs[:2], (2000, 1000)):
            with open(os.path.join(run.store, "leader-profile-syscalls.txt"), "w") as f:
                f.write("leader process 100, each thread's CPU and system calls, counted from 2026-10-08 10:00:00 "
                        "to 2026-10-08 10:00:20 UTC (20 s); perf stat -x, --per-thread\n"
                        "coordd-100,600.00,msec,task-clock,1,100.00,0.03,CPUs utilized\n"
                        "tokio-rt-worker-101,300.00,msec,task-clock,1,100.00,0.015,CPUs utilized\n"
                        f"tokio-rt-worker-101,{futex},,syscalls:sys_enter_futex,1,100.00,1,/sec\n")
            with open(os.path.join(run.store, "transport-profile-chains.txt"), "w") as f:
                f.write("header\n    100.00%  [kernel.kallsyms]  [k] futex_wake\n"
                        "50.00% start_thread;tokio::runtime::park::Inner::unpark;__x64_sys_futex;futex_wake\n"
                        "50.00% start_thread;quinn_proto::connection::Connection::poll_transmit;__x64_sys_sendmsg;futex_wake\n")
        runs = [jp.read_run(r.label, r.store) for r in self.runs[:2]]
        text = jp.render(runs, "Paired")
        # Base: 600 ms of loop over 0.6 ms per command, 1000 commands; head: 0.5 ms, 1200.
        self.assertIn("| domain loop: CPU (µs) | 600.0 | 500.0 | -100.0 |", text)
        self.assertIn("| tokio threads: CPU (µs) | 300.0 | 250.0 | -50.0 |", text)
        self.assertIn("| `futex`, tokio threads | 2.00 | 0.83 | -1.17 |", text)
        self.assertIn("| tokio: send (`sendmsg` and the kernel's UDP send) (µs) | 150.0 | 125.0 | -25.0 |", text)
        # The same in the five parts; no follower profile, no follower rows.
        self.assertIn("| tokio in five parts, leader: parking and wake-ups (futex, epoll, the I/O driver's waker) (µs) "
                      "| 150.0 | 125.0 | -25.0 |", text)
        self.assertNotIn("tokio in five parts, follower", text)
        # A follower's tokio threads, profiled on the head's run only: n2's
        # loop at 400 µs a command and 400 ms in the window, 1000 commands.
        with open(os.path.join(self.runs[1].store, "follower-profile-syscalls.txt"), "w") as f:
            f.write("follower process 200, each thread's CPU and system calls, counted from 2026-10-08 10:00:00 "
                    "to 2026-10-08 10:00:20 UTC (20 s); perf stat -x, --per-thread\n"
                    "coordd-200,400.00,msec,task-clock,1,100.00,0.02,CPUs utilized\n"
                    "tokio-rt-worker-201,200.00,msec,task-clock,1,100.00,0.01,CPUs utilized\n")
        with open(os.path.join(self.runs[1].store, "transport-profile-follower-chains.txt"), "w") as f:
            f.write("header\n    100.00%  [kernel.kallsyms]  [k] udp_recvmsg\n"
                    "100.00% start_thread;quinn::endpoint::State::drive_recv;__x64_sys_recvmsg;udp_recvmsg\n")
        text = jp.render([jp.read_run(r.label, r.store) for r in self.runs[:2]], "Paired")
        self.assertIn("| tokio in five parts, follower: receive (`recvmsg` and the kernel's UDP receive) (µs) "
                      "| - | 200.0 | - |", text)

    def test_acknowledgements_and_the_two_planes(self):
        for run, acks in zip(self.runs[:2], (1500, 500)):
            for node, served in (("n1", 4), ("n2", 0)):
                text = metrics(served, 1000, 0.6, 2, streams=4000)
                cost = json.loads(text[len("metrics "):])
                traffic = cost["cost"]["Observed"]["traffic"]["Observed"]
                traffic.update(send_calls=6000, acks_sent=acks, acks_received=acks,
                               api={"datagrams_sent": 3000, "datagrams_received": 2000, "send_calls": 3000,
                                    "acks_sent": 1000, "acks_received": acks})
                with open(os.path.join(run.store, node, "coordd.log"), "w") as f:
                    f.write("metrics " + json.dumps(cost) + "\n")
        runs = [jp.read_run(r.label, r.store) for r in self.runs[:2]]
        self.assertAlmostEqual(runs[0].send_calls_per_cmd, 6.0)
        # Two voters, each 5000 peer datagrams over its 1000 commands.
        self.assertAlmostEqual(runs[0].peer_datagrams_all, 10.0)
        self.assertAlmostEqual(runs[1].api_acks_received_all, 1.0)
        text = jp.render(runs, "Paired")
        self.assertIn("Acknowledgements and the two planes", text)
        self.assertIn("| 1 | base | 6.00 | 1.50 | 1.50 | 10.00 | 6.00 | 4.00 | 6.00 | 2.00 | 3.00 |", text)
        self.assertIn("| 1 | +0.00 (+0.0%) | -1.00 (-66.7%) | -1.00 (-66.7%) |", text)
        # Before task-d70 there is no api block: the group's api columns stay empty.
        self.assertIsNone(self.runs[2].api_send_calls_all)

    def test_the_followers_symbols_and_outbox_by_build(self):
        chains = (
            ("    60.00%  coordd  [.] coord_core::outbox::Outbox::release\n"
             "60.00% start_thread;coord_daemon::node::Node::settle;coord_core::outbox::Outbox::release\n"
             "    40.00%  coordd  [.] mi_free\n"
             "40.00% start_thread;coord_daemon::node::Node::settle;coord_core::outbox::Outbox::release;mi_free\n"),
            ("    10.00%  coordd  [.] coord_core::outbox::Outbox::release\n"
             "10.00% start_thread;coord_daemon::node::Node::settle;coord_core::outbox::Outbox::release\n"
             "    90.00%  coordd  [.] coord_daemon::node::Node::settle\n"
             "90.00% start_thread;coord_daemon::node::Node::settle\n"),
        )
        for run, text in zip(self.runs[:2], chains):
            with open(os.path.join(run.store, "follower-profile-chains.txt"), "w") as f:
                f.write("header\n" + text)
        with open(os.path.join(self.runs[0].store, "follower-profile-chains.txt")) as f:
            named = f.read().replace("header", "follower thread 2 (n2), 0.25 of a core", 1)
        with open(os.path.join(self.runs[0].store, "follower-profile-chains.txt"), "w") as f:
            f.write(named)
        runs = [jp.read_run(r.label, r.store) for r in self.runs[:2]]
        # The base's profile names its voter; the head's does not.
        self.assertEqual(runs[0].sampled_follower, "n2")
        self.assertAlmostEqual(runs[0].sampled_follower_loop, 0.4)
        self.assertIsNone(runs[1].sampled_follower)
        # Nor does either leader profile: they scale by the read-serving leader.
        self.assertEqual(runs[0].profile_loop, runs[0].leader_loop)
        with open(os.path.join(self.runs[0].store, "leader-profile.txt"), "w") as f:
            f.write("leader thread 2 (n2), 0.30 of a core over the 5 s before; Samples: 5K\n")
        named = jp.read_run("base", self.runs[0].store)
        # Named, the profile scales by n2's own loop, though n1 served the reads.
        self.assertEqual(named.sampled_leader, "n2")
        self.assertAlmostEqual(named.profile_loop, 0.4)
        self.assertAlmostEqual(named.leader_loop, 0.6)
        text = jp.render(runs, "Paired")
        self.assertIn("The follower's loop by symbol", text)
        # Shares of the sampled follower's own samples, not scaled by the
        # followers' mean loop cost.
        self.assertIn("| `coord_core::outbox::Outbox::release` | 60.00% | 10.00% | -50.00 |", text)
        self.assertIn("| `mi_free` | 40.00% | 0.00% | -40.00 |", text)
        # With what it calls: all of the base's samples, a tenth of the head's.
        self.assertIn("| `coord_core::outbox::Outbox::release` and what it calls | 100.00% | 10.00% | -90.00 |", text)

    def etcd_store(self, name, read_ms, servers_s=None):
        """An etcd run of the same four reads, with no voters, and the
        runner's samples when servers_s is given (its CPU over the run)."""
        path = os.path.join(self.tmp.name, name)
        os.makedirs(path)
        with open(os.path.join(path, "jepsen.log"), "w") as f:
            for i, second in enumerate((0, 3, 6, 10)):
                f.write(op(f"10:00:{second:02d},000", i, "invoke"))
                f.write(op(f"10:00:{second:02d},{read_ms:03d}", i, "ok"))
        with open(os.path.join(path, "results.edn"), "w") as f:
            f.write(VALID)
        if servers_s is not None:
            with open(os.path.join(path, "cpu-samples.csv"), "w") as f:
                f.write("time,host_busy_s,host_total_s,cpus,servers_s,steal_s\n"
                        "2026-09-27 09:59:59.000000,0,0,4,10,0\n"
                        f"2026-09-27 10:00:11.000000,0,0,4,{10 + servers_s},0\n")
        return jp.read_run("etcd", path)

    def test_each_run_against_the_etcd_run_after_its_pair(self):
        with open(os.path.join(self.runs[0].store, "cpu-samples.csv"), "w") as f:
            f.write("time,host_busy_s,host_total_s,cpus,servers_s,steal_s\n"
                    "2026-09-27 09:59:59.000000,0,0,4,10,0\n"
                    "2026-09-27 10:00:11.000000,0,0,4,14,0\n")
        with open(os.path.join(self.runs[0].store, "cpu-samples-host.txt"), "w") as f:
            f.write("model=Some CPU\nmhz=2000\ncpus=4\n")
        first = jp.read_run("base", self.runs[0].store)
        runs = [first, self.runs[1], self.etcd_store("e1", 10, 2), self.runs[2], self.runs[3], self.etcd_store("e2", 20)]
        # The etcd runs between them leave the pairs as they were.
        self.assertEqual([(b.store[-1], h.store[-1]) for b, h in jp.pairs(runs)], [("1", "2"), ("4", "3")])
        self.assertEqual((first.ok_p50, first.ok_p99), (50, 50))
        text = jp.render(runs, "Paired")
        self.assertIn("**Against etcd on this runner**", text)
        self.assertIn("over the operations completed; on Some CPU (4 CPUs); a ratio read on one CPU model", text)
        # 2 s of etcd's CPU over its four operations; 4 s of the base's.
        self.assertIn("| 1 | etcd | 0.4 | 10 | 10 | 500.00 |", text)
        self.assertIn("| 1 | base | 0.4 (1.00×) | 50 (5.00×) | 50 (5.00×) | 1000.00 (2.00×) |", text)
        self.assertIn("| 1 | head | 0.4 (1.00×) | 40 (4.00×) | 40 (4.00×) | - |", text)
        self.assertIn("| 2 | etcd | 0.4 | 20 | 20 | - |", text)
        self.assertIn("| 2 | base | 0.4 (1.00×) | 60 (3.00×) | 60 (3.00×) | - |", text)
        # The base's p99 at 5 and 3 times etcd's, the head's at 4 and 1.5.
        self.assertIn("| base, mean of 2 | 1.00× (1.00× to 1.00×) | 4.00× (3.00× to 5.00×) | 4.00× (3.00× to 5.00×) | 2.00× |", text)
        self.assertIn("| head, mean of 2 | 1.00× (1.00× to 1.00×) | 2.75× (1.50× to 4.00×) | 2.75× (1.50× to 4.00×) | - |", text)

    def test_one_run_against_etcd_without_a_pair(self):
        text = jp.render([self.runs[1], self.etcd_store("e", 10)], "Beside etcd")
        self.assertIn("| 1 | head | 0.4 (1.00×) | 40 (4.00×) | 40 (4.00×) | - |", text)
        self.assertIn("| head, mean of 1 | 1.00× | 4.00× | 4.00× | - |", text)
        self.assertIn("no pair to compare", text)

    # #312, #8: a baseline that failed, was cut short, left no verdict or
    # no history gives no ratio, and the comparison says which and why.
    BAD_BASELINES = {
        "invalid, exit 42": ({"results.edn": "{:workload {:valid? false},\n :valid? false}\n", "test-exit": "42\n"},
                             "the test exited with status 42; `:valid? false`"),
        "valid, but interrupted": ({"results.edn": VALID, "test-exit": "124\n"}, "the test exited with status 124"),
        "no results.edn": ({"results.edn": None}, "no results.edn (the test did not finish)"),
        "unknown verdict": ({"results.edn": "{:workload {:valid? :unknown},\n :valid? :unknown}\n"},
                            "`:valid? :unknown`"),
        "no history": ({"jepsen.log": ""}, "no client operations in jepsen.log"),
    }

    def spoil(self, path, files):
        for name, text in files.items():
            if text is None:
                os.remove(os.path.join(path, name))
            else:
                with open(os.path.join(path, name), "w") as f:
                    f.write(text)

    def test_a_bad_etcd_baseline_gives_no_ratio(self):
        for case, (files, why) in self.BAD_BASELINES.items():
            with self.subTest(case):
                etcd = self.etcd_store("bad-" + case.replace(" ", "-").replace(",", ""), 10)
                self.spoil(etcd.store, files)
                argv = ["jepsen_pairs.py", "head=" + self.runs[1].store, "etcd=" + etcd.store]
                with mock.patch.object(sys, "argv", argv), mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}), \
                        mock.patch("sys.stdout", new_callable=io.StringIO) as out:
                    self.assertEqual(jp.main(), 3)
                text = out.getvalue()
                self.assertIn("**Not qualified: 1 of 2 runs left out of every table below**", text)
                self.assertIn(f"| 2 | etcd | `{etcd.store}` | {why} |", text)
                self.assertNotIn("×", text)
                self.assertNotIn("**Against etcd on this runner**", text)

    def test_a_bad_run_drops_its_pair_and_its_etcd_comparison_only(self):
        # Pair 1 ran base#1, head#1, etcd#1; pair 2 head#2, base#2, etcd#2.
        # Pair 2's base is invalid and pair 1's etcd run interrupted: no pair
        # difference for pair 2, no etcd ratio for pair 1, and pair 2's head
        # against its own etcd run.
        def numbered(run, n):
            run.pair = n
            return run

        self.spoil(self.runs[3].store, {"results.edn": "{:valid? false}\n :valid? false}\n"})
        e1, e2 = self.etcd_store("e1", 10), self.etcd_store("e2", 20)
        self.spoil(e1.store, {"test-exit": "124\n"})
        runs = [jp.read_run(r.label, r.store) for r in self.runs]
        runs = [numbered(runs[0], 1), numbered(runs[1], 1), numbered(jp.read_run("etcd", e1.store), 1),
                numbered(runs[2], 2), numbered(runs[3], 2), numbered(jp.read_run("etcd", e2.store), 2)]
        text = jp.render(runs, "Paired")
        self.assertIn("**Not qualified: 2 of 6 runs left out of every table below**", text)
        self.assertIn("| mean (smallest to largest) of 1 |", text)
        self.assertIn("| 1 | etcd | 0.4 | 20 | 20 | - |", text)
        self.assertIn("| 1 | head | 0.4 (1.00×) | 30 (1.50×) | 30 (1.50×) | - |", text)
        self.assertNotIn("| base, mean of", text)
        self.assertIn("| head, mean of 1 |", text)

    def test_a_good_baseline_is_drawn_and_exits_0(self):
        etcd = self.etcd_store("good", 10)
        self.spoil(etcd.store, {"test-exit": "0\n"})
        self.assertIsNone(jp.read_run("etcd", etcd.store).unqualified)
        argv = ["jepsen_pairs.py", "head=" + self.runs[1].store, "etcd=" + etcd.store]
        with mock.patch.object(sys, "argv", argv), mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}), \
                mock.patch("sys.stdout", new_callable=io.StringIO) as out:
            self.assertEqual(jp.main(), 0)
        self.assertNotIn("Not qualified", out.getvalue())
        self.assertIn("| 1 | head | 0.4 (1.00×) | 40 (4.00×) | 40 (4.00×) | - |", out.getvalue())

    def test_the_leaders_tails_and_early_copies_by_pair(self):
        def with_tails(path, slow_ms, early):
            log = os.path.join(path, "n1", "coordd.log")
            with open(log) as f:
                snap = json.loads(f.read()[len("metrics "):])
            cost = snap["cost"]["Observed"]
            # 98 waits of 1 ms and two in the bucket from 10.24 ms (49) or
            # from 20.48 ms (53): p99 at 12.29 or 24.58 ms.
            cost["release"] = {"commands": 100, "distributions": {
                "whole": {"buckets": [[35, 98], [slow_ms, 2]], "max": {"secs": 0, "nanos": 30_000_000}}}}
            cost["resends"] = {"early": early}
            with open(log, "w") as f:
                f.write("metrics " + json.dumps(snap) + "\n")
            return jp.read_run("base" if os.path.basename(path) == "1" else "head", path)
        runs = [with_tails(self.runs[0].store, 53, 0), with_tails(self.runs[1].store, 49, 1500)]
        self.assertAlmostEqual(runs[0].leader_release_whole_p99, 24.576)
        self.assertAlmostEqual(runs[1].early_per_cmd, 1.5)
        text = jp.render(runs, "Paired")
        self.assertIn("**The leader's tails**", text)
        self.assertIn("| 1 | base | - | - | 24.58 | - | - | - | 0.00 |", text)
        self.assertIn("| 2 | head | - | - | 12.29 | - | - | - | 1.50 |", text)
        self.assertIn("| 1 | - | - | -12.29 (-50.0%) | - | - | - | +1.50 |", text)

    def test_runs_that_are_not_side_by_side_are_not_paired(self):
        text = jp.render([self.runs[0], self.runs[3]], "Paired")
        self.assertIn("no pair to compare", text)


if __name__ == "__main__":
    unittest.main()
