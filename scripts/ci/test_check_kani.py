"""Tests for check_kani.py: python3 -m unittest test_check_kani (from scripts/ci)."""

import tomllib
import unittest

import check_kani as ck

PARALLEL = """\
Thread 0: Checking harness h::holds...
Thread 0:   - Stub: lane -> lane_of
Thread 1: Checking harness h::breaks...
Thread 2: Checking harness h::outgrows...
Thread 1: 
VERIFICATION RESULT:
 ** 1 of 342 failed
Failed Checks: a held send
 File: "crates/a/src/lib.rs", line 7, in take

VERIFICATION:- FAILED
Verification Time: 60.2s

Thread 1: Checking harness h::late...
Thread 0: 
VERIFICATION RESULT:
 ** 0 of 3 failed

VERIFICATION:- SUCCESSFUL
Verification Time: 0.5s

Thread 2: 
VERIFICATION RESULT:
 ** 1 of 9 failed
Failed Checks: unwinding assertion loop 0
 File: "crates/a/src/lib.rs", line 9, in walk

VERIFICATION:- FAILED
Verification Time: 2s

Thread 1: 
CBMC failed
VERIFICATION:- FAILED

Manual Harness Summary:
Verification failed for - h::late
Complete - 1 successfully verified harnesses, 3 failures, 4 total.
"""


class ReadingTests(unittest.TestCase):
    def test_each_thread_s_result_goes_to_its_harness(self):
        self.assertEqual(
            ck.verdicts(PARALLEL),
            {
                "h::holds": {"ok": True, "checks": [], "seconds": 0.5},
                "h::breaks": {"ok": False, "checks": ["a held send"], "seconds": 60.2},
                # Neither the loops' bound nor the time is a check of its own.
                "h::outgrows": {"ok": False, "checks": [], "seconds": 2.0},
                "h::late": {"ok": False, "checks": [], "seconds": None},
            },
        )

    def test_one_job_names_no_thread(self):
        log = "Checking harness h::holds...\n\nVERIFICATION:- SUCCESSFUL\nVerification Time: 1.5s\n"
        self.assertEqual(ck.verdicts(log), {"h::holds": {"ok": True, "checks": [], "seconds": 1.5}})

    def test_a_build_that_fails_has_no_harness(self):
        self.assertEqual(ck.verdicts("error: could not compile `a`\n"), {})


class RunningTests(unittest.TestCase):
    def test_a_harness_has_a_core_and_its_memory(self):
        self.assertEqual(ck.jobs_for(5, 4, 16.8), 3)
        self.assertEqual(ck.jobs_for(2, 4, 16.8), 4)
        self.assertEqual(ck.jobs_for(5, 2, 4.0), 1)


class MutantTests(unittest.TestCase):
    def test_every_edit_must_find_its_text_once(self):
        files = {"a.rs": "one two two"}
        edit = {"file": "a.rs", "old": "one", "new": "1"}
        self.assertEqual(ck.mutate(files, {"name": "m", "edit": [edit]}), {"a.rs": "1 two two"})
        for old in ("two", "three"):
            with self.assertRaises(ValueError):
                ck.mutate(files, {"name": "m", "edit": [edit, {**edit, "old": old}]})

    def test_edits_of_one_file_add_up(self):
        edits = [{"file": "a.rs", "old": "a", "new": "b"}, {"file": "a.rs", "old": "c", "new": "d"}]
        self.assertEqual(ck.mutate({"a.rs": "a c"}, {"name": "m", "edit": edits}), {"a.rs": "b d"})

    def test_the_listed_mutants_fit_the_sources(self):
        config = tomllib.loads((ck.ROOT / "proofs" / "kani.toml").read_text(encoding="utf-8"))
        for mutant in config["mutant"]:
            with self.subTest(mutant["name"]):
                files = {e["file"]: (ck.ROOT / e["file"]).read_text(encoding="utf-8") for e in mutant["edit"]}
                self.assertNotEqual(ck.mutate(files, mutant), files)
                self.assertIn(mutant["crate"], config["crates"])
                self.assertTrue(mutant["what"] and mutant["fails"])


if __name__ == "__main__":
    unittest.main()
