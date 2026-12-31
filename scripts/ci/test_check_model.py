"""Tests for check_model.py: python3 -m unittest test_check_model (from scripts/ci)."""

import contextlib
import io
import json
import re
import subprocess
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest import mock

import check_model as cm


class OutcomeTests(unittest.TestCase):
    def test_tlc_reports_the_violated_invariant(self):
        text = "Error: Invariant Safety is violated.\nError: The behavior up to this point is:\n"
        self.assertEqual(cm.tlc_outcome(text), "violates:Safety")

    def test_tlc_reports_a_clean_run(self):
        self.assertEqual(cm.tlc_outcome("Model checking completed. No error has been found.\n"), "holds")

    def test_tlc_reports_anything_else_as_an_error(self):
        self.assertEqual(cm.tlc_outcome("Error: TLC threw an unexpected exception.\n"), "error")

    def test_apalache_reports_a_violation_of_the_invariant_it_checked(self):
        text = "State 14: state invariant 0 violated.\nEXITCODE: ERROR (12)\n"
        self.assertEqual(cm.apalache_outcome(text, "Safety"), "violates:Safety")

    def test_apalache_reports_a_clean_run(self):
        text = "Checker reports no error up to computation length 14\nEXITCODE: OK\n"
        self.assertEqual(cm.apalache_outcome(text, "Safety"), "holds")

    def test_apalache_reports_a_type_error_as_an_error(self):
        self.assertEqual(cm.apalache_outcome("EXITCODE: ERROR (120)\n", "Safety"), "error")


class TableTests(unittest.TestCase):
    def setUp(self):
        self.table = tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))

    def test_every_check_names_files_that_exist(self):
        modules = {p.stem for p in cm.SPEC.glob("*.tla")} | {p.stem for p in (cm.SPEC / "witness").glob("*.tla")}
        for check in self.table["check"]:
            with self.subTest(check=check["name"]):
                self.assertIn(check["module"], modules)
                if check["tool"] == "tlc":
                    self.assertTrue((cm.SPEC / check["config"]).is_file())
                else:
                    self.assertEqual(check["tool"], "apalache")
                    self.assertTrue(check["cinit"] and check["invariant"] and check["length"] > 0)

    def test_every_check_has_a_known_set_and_outcome(self):
        names = set()
        for check in self.table["check"]:
            with self.subTest(check=check["name"]):
                self.assertNotIn(check["name"], names)
                names.add(check["name"])
                self.assertIn(check["set"], {"pr", "nightly", "weekly"})
                self.assertRegex(check["expect"], r"^(holds|violates:\w+)$")

    def test_every_configuration_is_run(self):
        listed = {check["config"] for check in self.table["check"] if "config" in check}
        on_disk = {str(p.relative_to(cm.SPEC)) for p in cm.SPEC.glob("*/*.cfg")}
        self.assertEqual(on_disk - listed, set())


CONFIGS = {
    "off.cfg": "CONSTANTS\n    CommitLinkCheck = FALSE\n    DecideNothing = TRUE\n    FixesOff = {}\nSPECIFICATION S",
    "on.cfg": "CONSTANTS\n    CommitLinkCheck = TRUE\n    DecideNothing = TRUE\n    FixesOff = {}\nSPECIFICATION S",
    "s.cfg": 'CONSTANTS CommitLinkCheck = TRUE DecideNothing = FALSE FixesOff = {"d33"}\nSPECIFICATION S',
    "o.cfg": 'CONSTANTS\n CommitLinkCheck = TRUE\n DecideNothing = FALSE\n FixesOff = {"d77", "d80"}',
    "off-norule.cfg": "CONSTANTS\n CommitLinkCheck = FALSE\n DecideNothing = FALSE\n FixesOff = {}",
    "on-norule.cfg": "CONSTANTS\n CommitLinkCheck = TRUE\n DecideNothing = FALSE\n FixesOff = {}",
}


def check(name, case, role, config, expect, variant=None, seeds=None):
    c = {"name": name, "case": case, "role": role, "tool": "tlc", "config": config, "expect": expect}
    if variant:
        c.update(variant=variant, seeds=seeds)
    return c


class CalibrationTests(unittest.TestCase):
    SEEDS = [{"row": 1, "voters": 3, "seed": 7, "found": "a"},
             {"row": 19, "voters": 3, "seed": 507, "decide_nothing": True, "found": "b"}]
    CHECKS = [check("off", "d125", "off", "off.cfg", "violates:Safety", "v507", ["19/3/507"]),
              check("on", "d125", "on", "on.cfg", "holds", "v507", ["19/3/507"]),
              check("search", "d33", "search", "s.cfg", "holds"),
              check("other-off", "d77", "off", "o.cfg", "violates:Safety", "v77", ["19/3/507"]),
              check("norule-off", "d125", "off", "off-norule.cfg", "violates:Safety", "v507n", ["19/3/507"]),
              check("norule-on", "d125", "on", "on-norule.cfg", "holds", "v507n", ["19/3/507"]),
              check("other-seed-off", "d125", "off", "off.cfg", "violates:Safety", "v2564", ["19/3/2564"]),
              check("other-seed-on", "d125", "on", "on.cfg", "holds", "v2564", ["19/3/2564"]),
              check("lone-on", "d125", "on", "on.cfg", "holds", "vlone", ["19/3/507"])]

    def entries(self):
        return {"seed": [
            {"fixture": cm.fixture_id(self.SEEDS[0]), "row": 1, "voters": 3, "seed": 7, "observable": "o",
             "fix": "task-d34", "model": "not represented", "why": "w", "checker": "replay"},
            {"fixture": cm.fixture_id(self.SEEDS[1]), "row": 19, "voters": 3, "seed": 507,
             "decide_nothing": True, "observable": "o", "fix": "task-d125", "model": "represented",
             "why": "w", "case": "d125", "witnesses": ["off", "on"], "checker": "model and replay",
             "result": "r"},
        ]}

    def errors(self, calibration):
        settings = cm.case_errors(self.CHECKS, read=CONFIGS.__getitem__)[1]
        return cm.calibration_errors(self.SEEDS, calibration, self.CHECKS, settings)

    def test_the_table_maps_every_kept_seed(self):
        seeds = json.loads(cm.SEEDS.read_text(encoding="utf-8"))
        calibration = tomllib.loads((cm.SPEC / "calibration.toml").read_text(encoding="utf-8"))
        table = tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))
        checks = table["check"]
        errors, settings = cm.case_errors(checks, variants=table["variants"])
        self.assertEqual(errors, [])
        self.assertEqual(cm.calibration_errors(seeds, calibration, checks, settings), [])

    def test_the_test_checks_are_consistent(self):
        self.assertEqual(cm.case_errors(self.CHECKS, read=CONFIGS.__getitem__)[0], [])

    def test_a_complete_table_passes(self):
        self.assertEqual(self.errors(self.entries()), [])

    def test_a_missing_seed_fails(self):
        table = self.entries()
        table["seed"].pop()
        self.assertIn("1 entries for 2 kept seeds", self.errors(table))

    def test_a_seed_out_of_order_fails(self):
        table = self.entries()
        table["seed"].reverse()
        self.assertTrue(any("row 19 where seeds.json has 1" in e for e in self.errors(table)))

    def test_a_seed_with_the_same_key_but_another_record_fails(self):
        seeds = [dict(self.SEEDS[0]), dict(self.SEEDS[1])]
        seeds[0]["catch_up"] = True
        errors = cm.calibration_errors(seeds, self.entries(), self.CHECKS)
        self.assertTrue(any("is not seeds.json's record" in e for e in errors))
        seeds = [dict(self.SEEDS[0], found="another description"), self.SEEDS[1]]
        errors = cm.calibration_errors(seeds, self.entries(), self.CHECKS)
        self.assertTrue(any("is not seeds.json's record" in e for e in errors))

    def test_the_decide_nothing_option_must_match(self):
        table = self.entries()
        del table["seed"][1]["decide_nothing"]
        self.assertTrue(any("decide_nothing differs" in e for e in self.errors(table)))

    def test_every_entry_names_its_fix_or_why_not(self):
        table = self.entries()
        del table["seed"][0]["fix"]
        self.assertTrue(any("needs its fix" in e for e in self.errors(table)))
        table["seed"][0]["fix_exception"] = "seeds.json names none"
        self.assertEqual(self.errors(table), [])

    def test_a_represented_seed_needs_an_off_and_on_pair(self):
        table = self.entries()
        table["seed"][1]["witnesses"] = ["on"]
        errors = self.errors(table)
        self.assertTrue(any("variant v507 has no off run" in e for e in errors))
        self.assertTrue(any("no off and on pair" in e for e in errors))

    def test_each_claimed_variant_must_be_paired(self):
        table = self.entries()
        table["seed"][1]["witnesses"] = ["off", "on", "lone-on"]
        self.assertTrue(any("variant vlone has no off run" in e for e in self.errors(table)))

    def test_a_witness_of_another_case_fails(self):
        table = self.entries()
        table["seed"][1]["witnesses"] = ["other-off", "on"]
        errors = self.errors(table)
        self.assertTrue(any("other-off is not a check of case 'd125'" in e for e in errors))
        self.assertTrue(any("no off and on pair" in e for e in errors))

    def test_a_witness_of_another_seed_fails(self):
        table = self.entries()
        table["seed"][1]["witnesses"] = ["other-seed-off", "other-seed-on"]
        errors = self.errors(table)
        self.assertTrue(any("other-seed-off does not reproduce seed 19/3/507" in e for e in errors))

    def test_a_witness_with_the_seeds_rule_off_fails(self):
        table = self.entries()
        table["seed"][1]["witnesses"] = ["norule-off", "norule-on"]
        errors = self.errors(table)
        self.assertTrue(any("norule-off runs task-d121's rule off, the seed on" in e for e in errors))

    def test_a_witness_must_be_a_check(self):
        table = self.entries()
        table["seed"][1]["witnesses"].append("gone")
        self.assertTrue(any("witness gone is not in checks.toml" in e for e in self.errors(table)))

    def test_the_checker_follows_the_class(self):
        table = self.entries()
        table["seed"][1]["checker"] = "replay"
        self.assertTrue(any("checker must be 'model and replay'" in e for e in self.errors(table)))
        del table["seed"][1]["result"]
        self.assertTrue(any("needs the model's result" in e for e in self.errors(table)))

    def test_every_seed_is_settled(self):
        table = self.entries()
        table["seed"][0]["model"] = "open"
        self.assertTrue(any("not 'open'" in e for e in self.errors(table)))

    def test_a_seed_not_reached_names_a_search_of_its_case_that_holds(self):
        table = self.entries()
        table["seed"][0].update(model="not reached", checker="model and replay", result="r", case="d33")
        self.assertTrue(any("names no search" in e for e in self.errors(table)))
        table["seed"][0]["witnesses"] = ["on"]
        self.assertTrue(any("on is not a check of case 'd33'" in e for e in self.errors(table)))
        table["seed"][0]["witnesses"] = ["search"]
        self.assertEqual(self.errors(table), [])


class CaseTests(unittest.TestCase):
    def errors(self, checks, configs=CONFIGS):
        return cm.case_errors(checks, read=configs.__getitem__)[0]

    def test_an_on_run_with_its_fix_off_fails(self):
        c = check("x", "d33", "on", "s.cfg", "holds", "v", ["1/3/7"])
        self.assertTrue(any("has d33's fix off" in e for e in self.errors([c])))

    def test_a_search_with_its_fix_on_fails(self):
        c = check("x", "d33", "search", "on.cfg", "holds")
        self.assertTrue(any("has d33's fix on" in e for e in self.errors([c])))

    def test_a_commented_out_assignment_does_not_count(self):
        configs = {"c.cfg": 'CONSTANTS\n    CommitLinkCheck = TRUE\n    DecideNothing = FALSE\n'
                            '\\*    FixesOff = {"d33"}\n    FixesOff = {}\n(* FixesOff = {"d33"} *)\nSPECIFICATION S'}
        c = check("x", "d33", "search", "c.cfg", "holds")
        self.assertTrue(any("has d33's fix on" in e for e in self.errors([c], configs)))

    def test_a_setting_assigned_twice_or_missing_fails(self):
        configs = {"c.cfg": 'CONSTANTS FixesOff = {"d33"} FixesOff = {} CommitLinkCheck = TRUE',
                   "m.cfg": "CONSTANTS CommitLinkCheck = TRUE DecideNothing = FALSE"}
        errors = self.errors([check("x", "d33", "search", "c.cfg", "holds"),
                              check("y", "d33", "search", "m.cfg", "holds")], configs)
        self.assertTrue(any("x: FixesOff is assigned more than once" in e for e in errors))
        self.assertTrue(any("x: DecideNothing is not assigned" in e for e in errors))
        self.assertTrue(any("y: FixesOff is not assigned" in e for e in errors))

    def test_settings_after_the_constants_section_do_not_count(self):
        configs = {"c.cfg": 'CONSTANTS CommitLinkCheck = TRUE DecideNothing = FALSE FixesOff = {}\n'
                            'INVARIANT FixesOff = {"d33"}'}
        self.assertTrue(any("has d33's fix on" in e
                            for e in self.errors([check("x", "d33", "search", "c.cfg", "holds")], configs)))

    def test_an_apalache_run_reads_its_constant_init(self):
        module = "Constants(check) ==\n    /\\ CommitLinkCheck = check /\\ DecideNothing = FALSE\n    /\\ FixesOff = {}\n\nCheckOff == Constants(FALSE)\nCheckOn == Constants(TRUE)\n"
        found, problems = cm.apalache_settings(module, "CheckOff")
        self.assertEqual((found["CommitLinkCheck"], found["DecideNothing"], problems), (False, False, []))
        self.assertTrue(cm.apalache_settings(module, "CheckOn")[0]["CommitLinkCheck"])

    def test_an_off_run_must_find_a_violation(self):
        c = check("x", "d125", "off", "off.cfg", "holds", "v", ["1/3/7"])
        self.assertTrue(any("must find a violation" in e for e in self.errors([c])))

    def test_an_off_run_names_its_variant_and_seeds(self):
        c = check("x", "d125", "off", "off.cfg", "violates:Safety")
        self.assertTrue(any("needs its variant and seeds" in e for e in self.errors([c])))

    def test_an_unknown_case_fails(self):
        c = check("x", "d99", "off", "off.cfg", "violates:Safety", "v", ["1/3/7"])
        self.assertTrue(any("unknown case" in e for e in self.errors([c])))

    def test_an_on_run_holds_or_runs_its_script_to_the_end(self):
        configs = {"on.cfg": "CONSTANTS CommitLinkCheck = TRUE DecideNothing = FALSE FixesOff = {}"}
        ran = check("x", "d34", "on", "on.cfg", "violates:NotDone", "v", ["1/3/7"])
        self.assertFalse(any("must hold" in e for e in self.errors([ran], configs)))
        unsafe = check("y", "d34", "on", "on.cfg", "violates:Safety", "v", ["1/3/7"])
        self.assertTrue(any("must hold or run to its end" in e for e in self.errors([unsafe], configs)))

    def test_a_run_to_its_end_checks_not_done_last(self):
        head = "CONSTANTS CommitLinkCheck = TRUE DecideNothing = FALSE FixesOff = {}\nSPECIFICATION S\n"
        configs = {"last.cfg": head + "INVARIANT Safety\nINVARIANT NotLearned\nINVARIANT NotDone\n",
                   "first.cfg": head + "INVARIANT Safety\nINVARIANT NotDone\nINVARIANT NotLearned\n",
                   "alone.cfg": head + "INVARIANT NotDone\n\\* INVARIANT NotLearned\n"}
        runs = [check(n, "d34", "on", f"{n}.cfg", "violates:NotDone", "v", ["1/3/7"])
                for n in ("last", "first", "alone")]
        errors = self.errors(runs, configs)
        self.assertFalse(any("last:" in e for e in errors))
        self.assertTrue(any("first: NotDone must be its last invariant" in e for e in errors))
        self.assertTrue(any("alone: NotDone must be its last invariant" in e for e in errors))


class BindingTests(unittest.TestCase):
    VARIANTS = {"v": {"module": "Calibration", "script": "D80Held", "off_script": "D80HeldRestart"},
                "a": {"module": "Seed", "script": "Seed"}}
    FILES = {
        "held-on.cfg": "CONSTANTS CommitLinkCheck = TRUE DecideNothing = FALSE FixesOff = {} Script <- D80Held",
        "held-off.cfg": 'CONSTANTS CommitLinkCheck = TRUE DecideNothing = FALSE FixesOff = {"d80"} Script <- D80HeldRestart',
        "pending-on.cfg": "CONSTANTS CommitLinkCheck = TRUE DecideNothing = FALSE FixesOff = {} Script <- D80",
        "witness/Seed.tla": ("Seed ==\n    << [a |-> 1],\n       [a |-> 2],\n       [a |-> 3] >>\n"
                             "Constants(check) ==\n    /\\ CommitLinkCheck = check /\\ DecideNothing = FALSE\n"
                             "    /\\ FixesOff = {} /\\ Script = Seed\n\nCheckOn == Constants(TRUE)\n"),
    }

    def errors(self, checks):
        return cm.case_errors(checks, read=self.FILES.__getitem__, variants=self.VARIANTS)[0]

    def test_the_variants_scripts_pass(self):
        self.assertEqual(self.errors([
            check("on", "d80", "on", "held-on.cfg", "holds", "v", ["9/3/296"]) | {"module": "Calibration"},
            check("off", "d80", "off", "held-off.cfg", "violates:X", "v", ["9/3/296"]) | {"module": "Calibration"},
        ]), [])

    def test_another_script_under_the_variant_fails(self):
        c = check("on", "d80", "on", "pending-on.cfg", "holds", "v", ["9/3/296"]) | {"module": "Calibration"}
        self.assertTrue(any("binds script D80, variant v's on run is D80Held" in e for e in self.errors([c])))

    def test_another_module_fails(self):
        c = check("on", "d80", "on", "held-on.cfg", "holds", "v", ["9/3/296"]) | {"module": "Seed507"}
        self.assertTrue(any("runs module Seed507" in e for e in self.errors([c])))

    def test_an_unknown_variant_fails(self):
        c = check("on", "d80", "on", "held-on.cfg", "holds", "w", ["9/3/296"]) | {"module": "Calibration"}
        self.assertTrue(any("variant 'w' is not in" in e for e in self.errors([c])))

    def test_an_apalache_run_checks_to_the_scripts_length(self):
        c = {"name": "ap", "case": "d125", "role": "on", "tool": "apalache", "module": "Seed", "cinit": "CheckOn",
             "expect": "holds", "variant": "a", "seeds": ["19/3/507"], "length": 3}
        self.assertEqual(self.errors([c]), [])
        self.assertTrue(any("checks to length 2, the script has 3 steps" in e for e in self.errors([c | {"length": 2}])))

    def test_a_concatenated_script_has_no_literal_length(self):
        module = "Two ==\n    << [a |-> 1],\n       [a |-> 2] >>\n    \\o Rest\nOne ==\n    << [a |-> 1] >>\n"
        self.assertIsNone(cm.script_length(module, "Two"))
        self.assertEqual(cm.script_length(module, "One"), 1)


class ShardTests(unittest.TestCase):
    def test_each_check_is_in_one_shard_and_the_shards_balance(self):
        table = tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))
        checks = table["check"]
        split = cm.shards(checks, 4)
        names = [n for shard in split for n in shard]
        self.assertEqual(sorted(names), sorted(c["name"] for c in checks))
        by_name = {c["name"]: c for c in checks}
        loads = [sum(cm.weight(by_name[n]) for n in shard) for shard in split]
        self.assertLessEqual(max(loads) - min(loads), max(cm.weight(c) for c in checks))

    def test_one_shard_is_every_check(self):
        checks = [{"name": "a", "tool": "tlc"}, {"name": "b", "tool": "tlc", "parallel": True, "minutes": 30}]
        self.assertEqual(cm.shards(checks, 1), [["b", "a"]])

    def test_the_heaviest_runs_go_to_different_shards(self):
        checks = [{"name": n, "tool": "tlc", "parallel": True, "minutes": 90} for n in ("x", "y")]
        checks.append({"name": "s", "tool": "tlc"})
        self.assertEqual(cm.shards(checks, 2), [["x", "s"], ["y"]])

    def test_a_measured_time_counts_and_not_the_limit(self):
        # By their limits a and b would share the load; b takes seconds.
        checks = [{"name": n, "tool": "tlc", "parallel": True, "minutes": 30, "seconds": s}
                  for n, s in (("a", 1200), ("b", 6), ("c", 1100), ("d", 200))]
        self.assertEqual(cm.shards(checks, 2), [["a", "b"], ["c", "d"]])

    def test_an_unmeasured_run_counts_a_third_of_its_limit(self):
        self.assertEqual(cm.weight({"name": "a", "tool": "tlc", "parallel": True, "minutes": 30}), 600)
        self.assertEqual(cm.weight({"name": "a", "tool": "apalache"}), 200)
        self.assertEqual(cm.weight({"name": "a", "tool": "tlc"}), 2)

    def test_every_job_has_room_for_a_slow_runner(self):
        """The jobs model.yml splits the runs over: none is expected to take
        over two thirds of its limit. A pull request makes the pr set and at
        most every nightly run."""
        checks = tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))["check"]
        workflow = (cm.ROOT / ".github" / "workflows" / "model.yml").read_text(encoding="utf-8")
        deep = r"""contains\(fromJSON\('\["weekly", "all"\]'\), inputs\.set\)"""
        minutes = re.search(rf"timeout-minutes: \$\{{\{{ {deep} && (\d+) \|\| (\d+) \}}\}}", workflow)
        split = re.search(rf"shard: \$\{{\{{ fromJSON\({deep} && '(\[.*?\])' \|\| '(\[.*?\])'\) \}}\}}", workflow)
        seconds = {c["name"]: cm.weight(c) for c in checks}
        for chosen, limit, jobs in (("all", minutes[1], split[1]), ("pr", minutes[2], split[2]),
                                    ("nightly", minutes[2], split[2])):
            jobs = json.loads(jobs)
            self.assertEqual(jobs, list(range(1, len(jobs) + 1)))
            for names in cm.split(checks, chosen, len(jobs)):
                self.assertLessEqual(sum(seconds[n] for n in names), int(limit) * 60 * 2 // 3)


class SetTests(unittest.TestCase):
    CHECKS = [{"name": "a", "set": "pr"}, {"name": "b", "set": "nightly"},
              {"name": "c", "set": "nightly"}, {"name": "d", "set": "weekly"}]

    def names(self, *args):
        return [c["name"] for c in cm.select(self.CHECKS, *args)]

    def test_a_set_is_its_own_runs(self):
        self.assertEqual(self.names("pr"), ["a"])
        self.assertEqual(self.names("nightly"), ["b", "c"])
        self.assertEqual(self.names("weekly"), ["d"])
        self.assertEqual(self.names("all"), ["a", "b", "c", "d"])

    def test_a_pull_request_adds_the_nightly_runs_it_changes(self):
        self.assertEqual(self.names("pr", {"c", "d"}), ["a", "c"])

    def test_jobs_that_add_different_nightly_runs_leave_none_out(self):
        """One job can't read the base and adds every nightly run, the others
        add `deep` alone: each pr run and `deep` still run exactly once."""
        checks = tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))["check"]
        every = {c["name"] for c in checks}
        needed = sorted(c["name"] for c in cm.select(checks, "pr", {"deep"}))
        for blind in range(4):
            made = []
            for job, names in enumerate(cm.split(checks, "pr", 4)):
                selected = cm.select(checks, "pr", every if job == blind else {"deep"})
                made += [c["name"] for c in selected if c["name"] in names]
            with self.subTest(blind=blind):
                self.assertEqual(sorted(n for n in made if n in needed), needed)

    def test_a_set_is_split_whole(self):
        checks = tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))["check"]
        for chosen, parts in (("pr", {"pr", "nightly"}), ("nightly", {"nightly"}), ("weekly", {"weekly"}),
                              ("all", {"pr", "nightly", "weekly"})):
            names = [n for job in cm.split(checks, chosen, 4) for n in job]
            self.assertEqual(sorted(names), sorted(c["name"] for c in checks if c["set"] in parts))

    def test_a_pull_request_makes_no_run_of_over_a_minute(self):
        for check in tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))["check"]:
            if check["set"] == "pr":
                with self.subTest(check=check["name"]):
                    self.assertLessEqual(check.get("seconds", 0), 60)


class ChangedTests(unittest.TestCase):
    """Which nightly runs a change can affect."""

    TREE = {
        "spec/tla/checks.toml": """
[[check]]
name = "bound"
set = "nightly"
module = "MC"
config = "bounds/bound.cfg"
expect = "holds"
[[check]]
name = "script"
set = "nightly"
module = "Seed"
expect = "holds"
[[check]]
name = "other"
set = "nightly"
module = "Other"
config = "bounds/other.cfg"
expect = "holds"
""",
        "spec/tla/MC.tla": "EXTENDS Base,\n  TLC\n",
        "spec/tla/Base.tla": "EXTENDS Integers \\* not Other\nR == INSTANCE Rows\n",
        "spec/tla/Rows.tla": "Row == 1\n",
        "spec/tla/witness/Seed.tla": "EXTENDS Base\n",
        "spec/tla/Other.tla": "EXTENDS Integers\n",
        "spec/tla/bounds/bound.cfg": "INVARIANT Safety\n",
        "spec/tla/bounds/other.cfg": "INVARIANT Safety\n",
        "tools/manifest.toml": "tlc 1\n",
    }

    def changed(self, **edits):
        head = dict(self.TREE)
        for path, text in edits.pop("files", {}).items():
            head[path] = text
        checks = tomllib.loads(head["spec/tla/checks.toml"])["check"]
        return cm.changed_checks(checks, head.get, self.TREE.get)

    def test_nothing_changed_adds_nothing(self):
        self.assertEqual(self.changed(files={"crates/a.rs": "x", "spec/tla/README.md": "x"}), set())

    def test_a_module_affects_the_runs_that_reach_it(self):
        self.assertEqual(self.changed(files={"spec/tla/MC.tla": "EXTENDS Base\n"}), {"bound"})
        self.assertEqual(self.changed(files={"spec/tla/Rows.tla": "Row == 2\n"}), {"bound", "script"})
        self.assertEqual(self.changed(files={"spec/tla/Other.tla": "x\n"}), {"other"})

    def test_a_configuration_affects_its_run(self):
        self.assertEqual(self.changed(files={"spec/tla/bounds/other.cfg": "INVARIANT Other\n"}), {"other"})

    def test_an_entry_affects_its_run_but_not_by_its_set_or_time(self):
        table = self.TREE["spec/tla/checks.toml"]
        self.assertEqual(self.changed(files={"spec/tla/checks.toml": table.replace('"holds"', '"violates:Safety"', 1)}), {"bound"})
        self.assertEqual(self.changed(files={"spec/tla/checks.toml": table.replace('set = "nightly"', 'set = "nightly"\nseconds = 9')}), set())
        added = table + '[[check]]\nname = "new"\nset = "nightly"\nmodule = "Other"\nexpect = "holds"\n'
        self.assertEqual(self.changed(files={"spec/tla/checks.toml": added}), {"new"})

    def test_the_tools_and_the_script_affect_every_run(self):
        for path in cm.COMMON_INPUTS:
            with self.subTest(path=path):
                self.assertEqual(self.changed(files={path: "changed"}), {"bound", "script", "other"})

    def test_the_real_runs_reach_the_modules_they_are_built_on(self):
        checks = {c["name"]: c for c in tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))["check"]}
        self.assertEqual(set(cm.module_files(checks["deep"]["module"], cm.read_tree)),
                         {"spec/tla/MC.tla", "spec/tla/Recovery.tla"})
        self.assertEqual(set(cm.module_files(checks["seed507-on-apalache"]["module"], cm.read_tree)),
                         {"spec/tla/witness/Seed507.tla", "spec/tla/Scripted.tla", "spec/tla/Recovery.tla"})
        for path in cm.COMMON_INPUTS:
            self.assertIsNotNone(cm.read_tree(path), path)

    def test_a_comment_separates_a_keyword_from_its_module(self):
        tree = self.TREE | {"spec/tla/MC.tla": "EXTENDS(* note *)Base\n", "spec/tla/Base.tla": "R == INSTANCE(* (* a *) b *)Rows\n"}
        checks = tomllib.loads(tree["spec/tla/checks.toml"])["check"]
        for path in ("spec/tla/Base.tla", "spec/tla/Rows.tla"):
            with self.subTest(path=path):
                self.assertIn("bound", cm.changed_checks(checks, (tree | {path: "changed"}).get, tree.get))

    def test_a_push_is_compared_as_a_whole(self):
        """A push of two commits, the model's edit in the first: only the
        revision before the push shows it. One that isn't there affects all."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def git(*args):
                return subprocess.run(["git", "-C", tmp, "-c", "user.name=t", "-c", "user.email=t@example.com",
                                       "-c", "commit.gpgsign=false", *args],
                                      check=True, capture_output=True, text=True).stdout.strip()
            def commit(files):
                for path, text in files.items():
                    (root / path).parent.mkdir(parents=True, exist_ok=True)
                    (root / path).write_text(text, encoding="utf-8")
                git("add", "-A")
                git("commit", "-qm", "c")
                return git("rev-parse", "HEAD")
            git("init", "-q")
            before = commit(self.TREE)
            commit({"spec/tla/MC.tla": "EXTENDS Base\n"})
            commit({"crates/a.rs": "x"})
            checks = tomllib.loads(self.TREE["spec/tla/checks.toml"])["check"]
            with mock.patch.object(cm, "ROOT", root), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(cm.changed_since(checks, before), {"bound"})
                self.assertEqual(cm.changed_since(checks, "HEAD^1"), set())
                for missing in ("0" * 40, "1" * 40, "none", ""):
                    self.assertEqual(cm.changed_since(checks, missing), {"bound", "script", "other"})

    def test_the_job_compares_with_what_each_event_started_from(self):
        workflow = (cm.ROOT / ".github" / "workflows" / "model.yml").read_text(encoding="utf-8")
        for event, base in (("pull_request", "'HEAD^1'"), ("push", "github.event.before"),
                            ("merge_group", "github.event.merge_group.base_sha")):
            self.assertIn(f"github.event_name == '{event}' && {base}\n", workflow)

    def test_a_revision_is_read_as_it_was_and_must_be_there(self):
        head = cm.read_revision("HEAD")
        self.assertIn("MODULE Recovery", head("spec/tla/Recovery.tla"))
        self.assertIsNone(head("spec/tla/NoSuch.tla"))
        with self.assertRaises(subprocess.CalledProcessError):
            cm.read_revision("no-such-revision")


if __name__ == "__main__":
    unittest.main()
