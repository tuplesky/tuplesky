"""Tests for scripts/bench/lab.py: where each side's servers keep their stores,
that all of them are measured, and the table of readings that lack something."""
import argparse
import json
import sys
import tempfile
import unittest
import warnings
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))
import lab  # noqa: E402

# A server that writes to its data directory and waits to be stopped.
ETCD = """#!/bin/sh
for a in "$@"; do case "$a" in --data-dir=*) echo kept > "$(mkdir -p "${a#*=}"; echo "${a#*=}")/wal";; esac; done
exec sleep 60
"""
REPORT = {"achieved": {"completed": 10, "wall_ns": 10**9, "failed": 0, "refused": 0, "unknown": 0, "abandoned": 0},
          "paths": {}}
BENCH = f"""#!/bin/sh
for a in "$@"; do case "$a" in -out=*) echo '{json.dumps(REPORT)}' > "${{a#*=}}";; esac; done
"""
WAN_BENCH = f"""#!/bin/sh
while [ "$1" != --out ]; do shift; done
echo '{json.dumps(REPORT)}' > "$2"
"""
# A script's process has the script's name, as a voter's has coordd's.
COORDD = f"""#!{sys.executable}
import time
print('''storage projection=state/gen-000001 journaled_through=Some(900) owed=0 baseline=100
replayed records=20 from=880 through=900 took_ms=2.0 attach_ms=9.5 facts=600
boot journal_open_ms=1.0 attach_ms=9.5 key_index_ms=1.5 recovery_replay_ms=6.0 replay_ms=2.0 total_ms=20.5
coordd phase=live''', flush=True)
time.sleep(60)
"""
# Says that every voter is live and names them `late` seconds after. In round
# `short` it runs one less than it was asked for.
HARNESS = f"""#!{sys.executable}
import json, pathlib, subprocess, sys, time
bins = pathlib.Path(__file__).parent
state = pathlib.Path(sys.argv[sys.argv.index("--dir") + 1])
nodes = [state / f"n{{i}}" for i in range(1, 6)]
if sys.argv[1] == "provision":
    for node in nodes:
        node.mkdir()
        (node / "coordd.toml").write_text("")
    (state / "harness.json").write_text(json.dumps({{"voters": [{{"api": "a:1", "peer": "a:2"}}] * 5}}))
    sys.exit()
late, short = json.loads((bins / "plan").read_text())
rounds = bins / "rounds"
rounds.write_text((rounds.read_text() if rounds.exists() else "") + "x")
voters = [subprocess.Popen([bins / "coordd"]) for _ in nodes[len(rounds.read_text()) == short:]]
for node in nodes:
    (node / "coordd.log").write_text("coordd phase=live")
time.sleep(late)
(state / "harness.pids").write_text("".join(f"{{v.pid}}\\n" for v in voters))
time.sleep(60)
"""


def reading(side, round_, ops, failed=0, **latency):
    memory = {"rss": 50, "hwm": 60, "pss": 40}
    return {"side": side, "round": round_, "ops_per_s": ops, "not_completed": failed, "server_us_per_op": 100,
            "client_us_per_op": 10, "memory_mib": memory,
            "latency_ms": {k: {"p50": v, "p99": 2 * v, "p999": 3 * v} for k, v in latency.items()}}


def cells(text, side):
    row = next(line for line in text.splitlines() if line.startswith(f"| {side} |"))
    return [c.strip() for c in row.strip("|").split("|")]


class Disks(unittest.TestCase):
    def setUp(self):
        warnings.simplefilter("ignore", ResourceWarning)  # The servers' logs are open until the lab ends.
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = Path(held.name)
        self.bins = self.root / "bin"
        self.bins.mkdir()
        self.binary("etcdctl", "#!/bin/sh\n")
        self.binary("etcd-bench", BENCH)
        for i in range(1, 6):
            (self.root / "disks" / str(i)).mkdir(parents=True)

    def binary(self, name, text):
        (self.bins / name).write_text(text)
        (self.bins / name).chmod(0o755)

    def round(self):
        a = argparse.Namespace(
            voters=5, callers=1, ops=10, warmup=0, mix="put=100", keyspace=1, hot_keys=1, value_bytes=1,
            server_cpus="", client_cpus="", perf="", rtt_ms=0, loss="", keep=True, disks=self.root / "disks")
        return lab.one(a, 1, "etcd", lab.Etcd(self.bins, {}), self.root / "run", self.root / "state")

    def test_every_member_of_etcd_has_a_disk_of_its_own(self):
        self.binary("etcd", ETCD)
        self.assertEqual(self.round()["ops_per_s"], 10)
        for i in range(1, 6):
            self.assertEqual((self.root / "disks" / str(i) / "store" / "wal").read_text(), "kept\n")
        kept = [d for d in (self.root / "state").iterdir() if d.is_dir() and not d.is_symlink()]
        self.assertEqual(kept, [])

    def test_a_server_that_keeps_its_store_elsewhere_gives_no_reading(self):
        self.binary("etcd", ETCD.replace("${a#*=}", "${a#*=}-elsewhere"))
        with self.assertRaisesRegex(lab.NoReading, "server 1 kept nothing on its disk"):
            self.round()


    def test_an_etcd_member_that_stops_during_the_run_gives_no_reading(self):
        self.binary("etcd", ETCD.replace("exec sleep 60", 'case "$*" in *name=n5*) exec sleep 2;; esac; exec sleep 60'))
        self.binary("etcd-bench", BENCH + "sleep 2\n")
        with self.assertRaisesRegex(lab.NoReading, "1 of 5 servers stopped during the run"):
            self.round()


class Voters(unittest.TestCase):
    def setUp(self):
        warnings.simplefilter("ignore", ResourceWarning)
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = Path(held.name)
        (self.root / "bin").mkdir()
        for name, text in (("coordd", COORDD), ("coord-harness", HARNESS), ("coord-wan-bench", WAN_BENCH)):
            (self.root / "bin" / name).write_text(text)
            (self.root / "bin" / name).chmod(0o755)

    def lab(self, rounds, late=0, short=0, settings="", more=()):
        """The lab's exit code, and how many voters each reading has."""
        (self.root / "bin" / "plan").write_text(json.dumps([late, short]))
        argv = ["lab.py", "--out", str(self.root / "out"), "--state", str(self.root / "state"),
                "--side", f"new{settings}={self.root / 'bin'}", "--rounds", str(rounds), "--ops", "10", "--warmup", "0",
                *more]
        with mock.patch.object(sys, "argv", argv), mock.patch.object(lab, "log"), mock.patch("builtins.print"), \
                mock.patch.object(lab.TupleSky, "named_within", 2):
            code = lab.main()
        kept = json.loads((self.root / "out" / "readings.json").read_text())
        return code, [len(r["server_us_per_op_each"]) for r in kept["readings"]], kept["broken"]

    def test_voters_named_after_they_are_live_are_all_measured(self):
        self.assertEqual(self.lab(rounds=1, late=2), (0, [5], []))

    def test_a_round_that_lacks_a_voter_is_refused_and_the_one_before_stands(self):
        self.assertEqual(self.lab(rounds=2, short=2), (1, [5], ["round 2 new: 4 of 5 voters run"]))

    def test_killed_voters_start_again_and_say_how_long_it_took(self):
        self.assertEqual(self.lab(rounds=1, more=["--starts", "2"]), (0, [5], []))
        starts = json.loads((self.root / "out" / "readings.json").read_text())["readings"][0]["starts"]
        self.assertEqual([(s["records"], s["facts"], s["total_ms"]) for s in starts], [(800, 600, 20.5)] * 2)
        table = (self.root / "out" / "table.md").read_text().split("| side | starts |")[1]
        self.assertEqual(cells(table, "new")[1:], ["2", "800", "75%", "20 (20–20)", "10.0"])

    def test_a_word_in_a_setting_is_a_string(self):
        self.assertEqual(self.lab(rounds=1, settings="@journal.execution_records=facts,runtime.worker_threads=0",
                                  more=["--keep"]), (0, [5], []))
        config = (self.root / "state" / "n1" / "coordd.toml").read_text()
        self.assertIn('[journal]\nexecution_records = "facts"\n', config)
        self.assertIn("[runtime]\nworker_threads = 0\n", config)


class Table(unittest.TestCase):
    def test_a_kind_that_a_client_never_completed_is_left_out_of_its_cells_alone(self):
        text = lab.table([reading("etcd", 1, 100, get=1), reading("new", 1, 150, put=2), reading("new", 2, 150, put=4)],
                         ["etcd", "new"], "etcd")
        self.assertIn("| get p50/p99 ms | put p50/p99 ms |", text)
        self.assertEqual(cells(text, "etcd")[3:5], ["1.0 / 2.0", lab.NONE])
        self.assertEqual(cells(text, "new")[2:5], ["1.50x (1.50–1.50)", lab.NONE, "3.0 / 6.0"])

    def test_a_round_whose_reference_did_nothing_has_no_ratio(self):
        stalled = reading("etcd", 1, 0, failed=7)
        text = lab.table([stalled, reading("new", 1, 150, put=2)], ["etcd", "new"], "etcd")
        self.assertEqual((cells(text, "etcd")[1], cells(text, "etcd")[-1]), ("0", "7"))
        self.assertEqual(cells(text, "new")[2], lab.NONE)
        text = lab.table([stalled, reading("new", 1, 150), reading("etcd", 2, 100), reading("new", 2, 120)],
                         ["etcd", "new"], "etcd")
        self.assertEqual(cells(text, "new")[2], "1.20x (1.20–1.20)")


if __name__ == "__main__":
    unittest.main()
