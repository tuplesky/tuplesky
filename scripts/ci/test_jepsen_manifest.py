"""Tests for jepsen_manifest.py: python3 -m unittest test_jepsen_manifest (from scripts/ci)."""

import os
import tempfile
import unittest

import jepsen_manifest as jm


COMMAND = ("lein run test --nodes-file /tmp/nodes --workload register --nemesis kill,partition "
           "--rate 20 --time-limit 10 --concurrency 1n --bin-dir /tmp/bin --seed 4207849484")
SOURCE = "3d41f13" + "0" * 33
FEATURES = """domain epoch 1, voter 1, leader 1 (this node)
active early-proposal,exact-pre-accept
"""
BARRIER = """result=caught-up bound_s=120 waited_s=3.1 target=900
node=n1 executed=900 gap=0 fresh=yes running=yes
node=n2 executed=900 gap=0 fresh=yes running=yes
"""


def client(second, worker, kind, f="read"):
    return (f"2026-12-14 12:00:{second:02d},000{{GMT}}\tINFO\t[jepsen worker {worker}] jepsen.print: "
            f"{worker}\t:{kind}\t:{f}\tnil\n")


def nemesis(second, f, value):
    return (f"2026-12-14 12:00:{second:02d},500{{GMT}}\tINFO\t[jepsen nemesis] jepsen.print: "
            f":nemesis\t:info\t:{f}\t{value}\n")


FAULTS = (nemesis(2, "kill", ":one") + nemesis(3, "kill", '{"n1" ""}')
          + nemesis(4, "start-partition", ":one") + nemesis(5, "start-partition", '[:isolated {"n1" #{"n2"}}]')
          + nemesis(6, "stop-partition", "nil") + nemesis(6, "stop-partition", ":network-healed")
          + nemesis(7, "start", ":all") + nemesis(8, "start", '{"n1" ""}'))


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.ws = os.path.join(self.tmp.name, "ws")

    def store(self, command=COMMAND, faults=FAULTS, root="jepsen/tuplesky/store/tuplesky register",
              stamp="20261214T120000.000Z", **files):
        path = os.path.join(self.ws, root, stamp)
        for n in ("n1", "n2"):
            os.makedirs(os.path.join(path, n))
        log = "2026-12-14 12:00:00,000{GMT}\tINFO\t[main] jepsen.core: Command line:\n" + command + "\n"
        for s in range(0, 11):
            log += client(s, 0, "invoke") + client(s, 0, "ok")
        contents = {"jepsen.log": log + faults, "results.edn": "{:workload {:valid? true},\n :valid? true}\n",
                    "test-exit": "0\n", "run.env": f"label=head\nsource={SOURCE}\nprofile=replay\n",
                    "barrier.txt": BARRIER, "n1/features-genesis.txt": FEATURES,
                    "n2/features-genesis.txt": FEATURES, "n1/coordd.log": "serving\n",
                    "n2/coordd.log": "serving\n"}
        contents.update(files.pop("replace", {}))
        for name, text in contents.items():
            if text is not None:
                with open(os.path.join(path, name), "w") as f:
                    f.write(text)
        return path

    def run_of(self, **kw):
        self.store(**kw)
        [run] = jm.build(self.ws, env={})["runs"]
        return run

    def test_a_run_that_holds_is_qualified_and_says_what_it_ran(self):
        run = self.run_of()
        self.assertEqual(run["why_not"], [])
        self.assertTrue(run["qualified"])
        self.assertEqual((run["seed"], run["offered_per_s"], run["profile"], run["source"]),
                         (4207849484, 20.0, "replay", SOURCE))
        self.assertEqual(run["features"]["genesis"],
                         dict.fromkeys(("n1", "n2"), ["early-proposal", "exact-pre-accept"]))
        self.assertEqual(run["faults"]["injected"], {"kill": 1, "partition": 1})
        # The window ends at the final heal.
        self.assertEqual(run["completed"], 9)
        self.assertEqual(run["valid"], "true")
        self.assertEqual(run["barrier"]["result"], "caught-up")

    def test_a_fault_that_found_nothing_to_act_on_was_not_injected(self):
        for value in ("{}", ":no-leader-named", "nil", '{"n1" :refused}'):
            with self.subTest(value=value):
                self.tmp.cleanup()
                faults = nemesis(2, "kill", ":one") + nemesis(3, "kill", value)
                run = self.run_of(faults=faults, command=COMMAND.replace("kill,partition", "kill"))
                self.assertEqual(run["faults"], {"injected": {"kill": 0}, "completed": {":kill": 1}})
                self.assertEqual(run["why_not"], ["kill was asked for and never injected"])

    def test_a_cell_is_a_fault_that_was_asked_for(self):
        command = COMMAND.replace("--nemesis kill,partition", "--nemesis none --wipe-leader 5")
        run = self.run_of(command=command, faults="")
        self.assertEqual(run["faults"]["injected"], {"wipe-leader": 0})
        self.assertFalse(run["qualified"])

    def test_a_cell_or_a_clock_fault_that_was_injected_counts(self):
        # As Jepsen logs them (jepsen.nemesis.combined, jepsen.tuplesky.nemesis).
        for asked, name, done in (
                ("clock", "clock", nemesis(3, "bump-clock", '{"n1" 4000}')),
                ("clock", "clock", nemesis(3, "strobe-clock", '{"n1" {:delta 4}}')),
                ("none --hold-peer-links 5", "hold-peer-links", nemesis(3, "hold-peers", "[:held 7001]"))):
            for faults, times in ((nemesis(2, "x", "nil") + done, 1), ("", 0)):
                with self.subTest(asked=asked, times=times, done=done):
                    self.tmp.cleanup()
                    run = self.run_of(command=COMMAND.replace("kill,partition", asked), faults=faults)
                    self.assertEqual(run["faults"]["injected"], {name: times})
                    self.assertEqual(run["qualified"], times == 1)

    def test_every_voter_must_show_its_features(self):
        run = self.run_of(replace={"n2/features-genesis.txt": None})
        self.assertEqual(run["why_not"], ["the features at genesis are not known of n2"])
        [run] = jm.build(self.ws, env={"NODES": "3"})["runs"]
        self.assertIn("the run shows 2 voters of 3", run["why_not"])

    def test_every_voter_must_have_left_its_log(self):
        for text in (None, ""):
            for names in (("n2",), ("n1", "n2")):
                with self.subTest(text=text, names=names):
                    self.tmp.cleanup()
                    run = self.run_of(replace={f"{n}/coordd.log": text for n in names})
                    self.assertEqual(run["stops"], {})
                    self.assertEqual(run["why_not"], [f"no coordd log of {', '.join(names)}, so nothing shows "
                                                      "whether it stopped"])

    def test_the_barrier_must_hold_every_voter_to_the_target(self):
        head, n1, n2 = BARRIER.splitlines(keepends=True)
        behind = "not every voter caught up at the barrier"
        cases = ((head, ["the barrier has no row for n1, n2"]), (head + n1, ["the barrier has no row for n2"]),
                 (head + n1 + n2.replace("gap=0", "gap=4"), [behind]),
                 (head + n1 + n2.replace("fresh=yes", "fresh=no"), [behind]),
                 # Cut short within a row.
                 (head + n1 + "node=n2 executed=900", [behind]),
                 (head + n1 + n2.replace("gap=0 fresh=yes running=yes", "gap=- fresh=- running=no wiped=yes"),
                  ["the barrier lists 1 wiped voters where the test wipes 0"]))
        for text, why in cases:
            with self.subTest(text=text):
                self.tmp.cleanup()
                self.assertEqual(self.run_of(replace={"barrier.txt": text})["why_not"], why)

    def test_a_head_that_gave_no_state_digest_is_not_qualified(self):
        why = ["this build gave no state digest, so the voters' states were not compared"]
        agree, none = "result=agree at={} position=900\n", "result=unsupported at={}\n"
        cases = ((none, agree, "head", "", why), (agree, none, "head, pair 1", "main", why),
                 (agree, agree, "head", "", []),
                 # A pair's base may be a build from before the digests, and
                 # +env: may run the head's side as one.
                 (none, none, "base, pair 1", "main", []), (none, none, "head, pair 1", "main+env:A=1", []))
        for barrier, transfer, label, base, expected in cases:
            with self.subTest(label=label, base=base, barrier=barrier):
                self.tmp.cleanup()
                self.store(replace={
                    "digests-barrier.txt": barrier.format("barrier"),
                    "digests-transfer.txt": transfer.format("transfer"),
                    "run.env": f"label={label}\nsource={SOURCE}\nprofile=replay\n"})
                [run] = jm.build(self.ws, env={"IN_PAIR_BASE": base})["runs"]
                self.assertEqual(run["why_not"], expected)
                self.assertEqual(run["digests"], {"barrier": barrier.split()[0][7:],
                                                  "transfer": transfer.split()[0][7:]})

    def test_a_disk_full_run_must_have_filled_the_disk_and_restarted_the_voter(self):
        filled = nemesis(2, "fill-disk", "nil") + nemesis(3, "fill-disk", '{:node "n1", :free-after 0}')
        cleared = nemesis(5, "clear-disk", "nil") + nemesis(6, "clear-disk", '{:node "n1", :exited true}')
        cases = ((filled + cleared, []), (filled, ["shows no cleanup and restart"]),
                 (filled.replace("after 0", "after 4096") + cleared, ["left the filesystem with space free"]))
        for faults, why in cases:
            with self.subTest(why=why):
                self.tmp.cleanup()
                run = self.run_of(command=COMMAND.replace("kill,partition", "none --fill-disk 2:1"), faults=faults)
                self.assertEqual(len(run["why_not"]), len(why))
                for got, part in zip(run["why_not"], why):
                    self.assertIn(part, got)

    def test_a_feature_activated_in_the_run_must_have_taken_hold(self):
        more = FEATURES.replace("exact-pre-accept", "exact-pre-accept,d1,d2")
        why = ["the features the test activated are not shown active on n2"]
        cases = (({"n1/features-end.txt": more, "n2/features-end.txt": more}, []),
                 # A voter killed before the end status was taken left the one from the activation.
                 ({"n1/features-end.txt": more, "n2/features-late.txt": more, "n2/features-end.txt": "refused\n"}, []),
                 ({"n1/features-end.txt": more}, why),
                 # A restart that lost them.
                 ({"n1/features-end.txt": more, "n2/features-late.txt": more, "n2/features-end.txt": FEATURES}, why))
        for files, expected in cases:
            with self.subTest(files=files):
                self.tmp.cleanup()
                run = self.run_of(command=COMMAND + " --activate d1 --activate-after 5:d2", replace=files)
                self.assertEqual(run["why_not"], expected)

    def test_a_wiped_voter_is_held_to_neither_the_barrier_nor_an_activation(self):
        more = FEATURES.replace("exact-pre-accept", "exact-pre-accept,d1")
        wiped = BARRIER.replace("node=n2 executed=900 gap=0 fresh=yes running=yes",
                                "node=n2 executed=- gap=- fresh=- running=no wiped=yes")
        command = COMMAND.replace("kill,partition", "none --activate d1 --wipe-leader 3")
        faults = nemesis(3, "wipe-leader", "nil") + nemesis(4, "wipe-leader", '{:wiped "n2"}')
        for text, why in ((wiped, []), (BARRIER, ["the features the test activated are not shown active on n2",
                                                  "the barrier lists 0 wiped voters where the test wipes 1"])):
            with self.subTest(why=why):
                self.tmp.cleanup()
                run = self.run_of(command=command, faults=faults,
                                  replace={"n1/features-end.txt": more, "barrier.txt": text})
                self.assertEqual(run["why_not"], why)

    def test_what_is_missing_or_wrong_is_named(self):
        cases = {
            "results.edn": ("{:workload {:valid? false},\n :valid? false}\n", "`:valid? false`"),
            "test-exit": (None, "the test's exit status was not recorded"),
            "run.env": ("label=head\n", "its source is not known"),
            "barrier.txt": (None, "no end-of-run barrier"),
            "n1/features-genesis.txt": ("no admin socket\n", "the features at genesis are not known of n1"),
            "n1/coordd.log": ("this node stopped: release-record-mismatch(7)\n",
                              "a voter stopped on a divergence or a recovery cycle"),
        }
        for name, (text, why) in cases.items():
            with self.subTest(name=name):
                self.tmp.cleanup()
                run = self.run_of(replace={name: text})
                self.assertFalse(run["qualified"])
                self.assertIn(why, run["why_not"])

    def test_the_last_seed_given_is_the_one_it_ran_with(self):
        argv = jm.command_line(["x Command line:", COMMAND + " --seed 7"])
        self.assertEqual(jm.seed(argv), 7)
        self.assertIsNone(jm.seed(["test"]))
        self.assertIsNone(jm.command_line(["no such line"]))

    def test_a_baseline_run_needs_no_voter_of_ours(self):
        run = self.run_of(root="etcd-test/store/etcd", replace={
            "run.env": "label=etcd, r1\n", "barrier.txt": None, "n1/features-genesis.txt": None,
            "n2/features-genesis.txt": None})
        self.assertEqual((run["system"], run["why_not"]), ("etcd", []))

    def test_the_domains_that_runs_were_provisioned_with_are_no_runs(self):
        store = self.store()
        os.makedirs(os.path.join(self.ws, "jepsen/tuplesky/store/tuplesky-runs/1798398097384-95662/n1"))
        self.assertEqual(jm.stores(self.ws), [("tuplesky", store)])

    def test_a_job_with_no_store_still_has_a_manifest(self):
        m = jm.build(self.ws, env={"SCENARIO": "service", "OTHER": "x", "GITHUB_RUN_ID": "5",
                                   "GITHUB_REPOSITORY": "a/b"})
        self.assertEqual((m["runs"], m["settings"]), ([], {"SCENARIO": "service"}))
        self.assertEqual(m["job"]["url"], "https://github.com/a/b/actions/runs/5")
        self.assertIn("No run left a store", jm.markdown(m))

    def test_the_table_has_a_row_for_each_run(self):
        self.store()
        self.store(stamp="20261214T130000.000Z", replace={"test-exit": "1\n"})
        text = jm.markdown(jm.build(self.ws, env={}))
        self.assertIn("| head | 4207849484 | kill 1, partition 1 | 20.0 | 1.06 | true | yes |", text)
        self.assertIn("no: the test exited with status 1 |", text)


if __name__ == "__main__":
    unittest.main()
