"""Tests for jepsen_scenario.sh's wipe and disk-full cells: python3 -m unittest test_jepsen_scenario (from scripts/ci)."""

import os
import subprocess
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "jepsen_scenario.sh")


def scenario(nemesis, time_limit="", name="faults", **inputs):
    """Runs the script for a scenario (faults by default) with these inputs
    (IN_*); returns (exit code, settings, stderr)."""
    with tempfile.NamedTemporaryFile("r", suffix=".env") as out:
        env = {"PATH": os.environ["PATH"], "SCENARIO": name, "IN_NEMESIS": nemesis,
               "IN_TIME_LIMIT": time_limit, "GITHUB_ENV": out.name, **inputs}
        done = subprocess.run(["bash", SCRIPT], env=env, capture_output=True, text=True)
        settings = dict(line.split("=", 1) for line in out.read().splitlines() if "=" in line)
    return done.returncode, settings, done.stderr


class WipeLeaderTests(unittest.TestCase):
    def test_a_wipe_inside_the_workload(self):
        code, settings, _ = scenario("wipe-leader:60")
        self.assertEqual(code, 0)
        self.assertEqual(settings["WIPE_LEADER"], "60")
        self.assertEqual(settings["NEMESIS"], "none")
        self.assertEqual(settings["TIME_LIMIT"], "300")

    def test_leading_zeros_are_base_ten(self):
        code, settings, _ = scenario("wipe-leader:060")
        self.assertEqual(code, 0)
        self.assertEqual(settings["WIPE_LEADER"], "60")
        code, settings, _ = scenario("wipe-leader:08", "30")
        self.assertEqual(code, 0)
        self.assertEqual(settings["WIPE_LEADER"], "8")
        # The time limit too: the job's $((TIME_LIMIT + 1200)) reads 090
        # as bad octal and 020 as 16.
        for limit, exported in (("090", "90"), ("020", "20")):
            code, settings, _ = scenario("wipe-leader:10", limit)
            self.assertEqual((code, settings["TIME_LIMIT"]), (0, exported), limit)
        code, settings, _ = scenario("", "090")
        self.assertEqual((code, settings["TIME_LIMIT"]), (0, "90"))

    def test_zero_is_refused_however_written(self):
        for nemesis in ("wipe-leader:0", "wipe-leader:00", "wipe-leader:000"):
            code, _, err = scenario(nemesis)
            self.assertEqual(code, 1, nemesis)
            self.assertIn("positive whole SECS", err)

    def test_the_last_second_of_the_workload_and_no_later(self):
        code, settings, _ = scenario("wipe-leader:299")
        self.assertEqual((code, settings["WIPE_LEADER"]), (0, "299"))
        for nemesis, limit in (("wipe-leader:300", ""), ("wipe-leader:400", ""), ("wipe-leader:30", "30"),
                               ("wipe-leader:30", "020")):
            code, _, err = scenario(nemesis, limit)
            self.assertEqual(code, 1, (nemesis, limit))
            self.assertIn("SECS must be less than the time limit", err)
        code, settings, _ = scenario("wipe-leader:19", "020")
        self.assertEqual((code, settings["WIPE_LEADER"]), (0, "19"))

    def test_a_wipe_is_a_cell_of_its_own(self):
        for nemesis in ("wipe-leader:60,kill", "kill,wipe-leader:60", "wipe-leader:", "wipe-leader:1e3",
                        "wipe-leader:9999999"):
            code, _, err = scenario(nemesis)
            self.assertEqual(code, 1, nemesis)
            self.assertIn("cell of its own", err)

    def test_no_wipe_beside_swiftpaxos(self):
        # SwiftPaxos beside runs fault-free; the wipe (and the lag cell)
        # set the harness's nemesis to none but are faults all the same.
        sweep = {"IN_CONCURRENCY": "10,20", "IN_SWIFTPAXOS": "beside"}
        for nemesis in ("wipe-leader:60", "lag-follower:10", "kill"):
            code, _, err = scenario(nemesis, name="throughput", **sweep)
            self.assertEqual(code, 1, nemesis)
            self.assertIn(f"swiftpaxos beside runs without faults; give nemesis none, not {nemesis}", err)
        code, settings, _ = scenario("none", name="throughput", **sweep)
        self.assertEqual((code, settings["SWIFTPAXOS_BESIDE"]), (0, "true"))

    def test_no_wipe_without_the_cell(self):
        code, settings, _ = scenario("")
        self.assertEqual(code, 0)
        self.assertEqual(settings["WIPE_LEADER"], "")



class FillDiskTests(unittest.TestCase):
    def test_a_fill_and_its_cleanup_inside_the_workload(self):
        code, settings, _ = scenario("fill-disk:60:30")
        self.assertEqual(code, 0)
        self.assertEqual(settings["FILL_DISK"], "60:30")
        self.assertEqual(settings["NEMESIS"], "none")
        self.assertIn("the leader's disk filled at 60 s, cleaned up and restarted 30 s later",
                      settings["TUPLESKY_SUFFIX"])
        code, settings, _ = scenario("fill-disk:060:08")
        self.assertEqual((code, settings["FILL_DISK"]), (0, "60:8"))

    def test_the_cleanup_must_fall_inside_the_workload(self):
        code, settings, _ = scenario("fill-disk:200:99")
        self.assertEqual((code, settings["FILL_DISK"]), (0, "200:99"))
        for nemesis, limit in (("fill-disk:200:100", ""), ("fill-disk:20:10", "30"), ("fill-disk:20:10", "020")):
            code, _, err = scenario(nemesis, limit)
            self.assertEqual(code, 1, (nemesis, limit))
            self.assertIn("SECS plus HOLD must be less than the time limit", err)

    def test_a_fill_is_a_cell_of_its_own(self):
        for nemesis in ("fill-disk:60:30,kill", "kill,fill-disk:60:30", "fill-disk:60", "fill-disk:0:30",
                        "fill-disk:60:0", "fill-disk:60:30:1", "fill-disk:"):
            code, _, err = scenario(nemesis)
            self.assertEqual(code, 1, nemesis)
            self.assertIn("cell of its own", err)

    def test_no_fill_beside_swiftpaxos(self):
        sweep = {"IN_CONCURRENCY": "10,20", "IN_SWIFTPAXOS": "beside"}
        code, _, err = scenario("fill-disk:60:30", name="throughput", **sweep)
        self.assertEqual(code, 1)
        self.assertIn("give nemesis none, not fill-disk:60:30", err)

    def test_no_fill_without_the_cell(self):
        code, settings, _ = scenario("")
        self.assertEqual((code, settings["FILL_DISK"]), (0, ""))


class OwnWorkloadTests(unittest.TestCase):
    def test_a_workload_of_our_own_runs_no_baseline(self):
        for workload in ("lease", "watch", "session", "restore"):
            code, settings, _ = scenario("", IN_WORKLOAD=workload)
            self.assertEqual((code, settings["WORKLOAD"], settings["SWIFTPAXOS_NEMESIS"]), (0, workload, "skip"))
            self.assertEqual(settings["NEMESIS"], "kill,pause,partition")
        code, settings, _ = scenario("", IN_WORKLOAD="lease", IN_SWIFTPAXOS="pause")
        self.assertEqual((code, settings["SWIFTPAXOS_NEMESIS"]), (0, "skip"))
        for beside in ({"ETCD_BESIDE": "true"}, {"IN_SWIFTPAXOS": "beside"}):
            code, _, err = scenario("none", IN_WORKLOAD="lease", **beside)
            self.assertEqual(code, 1, beside)
            self.assertIn("TupleSky's alone", err)


if __name__ == "__main__":
    unittest.main()
