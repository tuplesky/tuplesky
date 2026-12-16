"""Tests for check_model.py: python3 -m unittest test_check_model (from scripts/ci)."""

import json
import tomllib
import unittest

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
                self.assertIn(check["set"], {"pr", "weekly"})
                self.assertRegex(check["expect"], r"^(holds|violates:\w+)$")

    def test_every_configuration_is_run(self):
        listed = {check["config"] for check in self.table["check"] if "config" in check}
        on_disk = {str(p.relative_to(cm.SPEC)) for p in cm.SPEC.glob("*/*.cfg")}
        self.assertEqual(on_disk - listed, set())


class CalibrationTests(unittest.TestCase):
    SEEDS = [{"row": 1, "voters": 3, "seed": 7, "found": "a"},
             {"row": 19, "voters": 3, "seed": 507, "decide_nothing": True, "found": "b"}]
    CHECKS = [{"name": "off", "expect": "violates:Safety"}, {"name": "on", "expect": "holds"}]

    def entries(self):
        return {"seed": [
            {"row": 1, "voters": 3, "seed": 7, "observable": "o", "model": "not represented", "why": "w",
             "checker": "replay"},
            {"row": 19, "voters": 3, "seed": 507, "decide_nothing": True, "observable": "o",
             "model": "represented", "why": "w", "witnesses": ["off", "on"], "checker": "model and replay",
             "result": "r"},
        ]}

    def errors(self, calibration):
        return cm.calibration_errors(self.SEEDS, calibration, self.CHECKS)

    def test_the_table_maps_every_kept_seed(self):
        seeds = json.loads(cm.SEEDS.read_text(encoding="utf-8"))
        calibration = tomllib.loads((cm.SPEC / "calibration.toml").read_text(encoding="utf-8"))
        checks = tomllib.loads((cm.SPEC / "checks.toml").read_text(encoding="utf-8"))["check"]
        self.assertEqual(cm.calibration_errors(seeds, calibration, checks), [])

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

    def test_the_decide_nothing_option_must_match(self):
        table = self.entries()
        del table["seed"][1]["decide_nothing"]
        self.assertTrue(any("decide_nothing differs" in e for e in self.errors(table)))

    def test_a_represented_seed_needs_a_witness_that_finds_it_and_one_that_holds(self):
        table = self.entries()
        table["seed"][1]["witnesses"] = ["on"]
        self.assertTrue(any("no witness finds its failure" in e for e in self.errors(table)))
        table["seed"][1]["witnesses"] = ["off"]
        self.assertTrue(any("no witness holds" in e for e in self.errors(table)))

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

    def test_a_seed_not_reached_names_a_search_that_holds(self):
        table = self.entries()
        table["seed"][0].update(model="not reached", checker="model and replay", result="r")
        self.assertTrue(any("names no search" in e for e in self.errors(table)))
        table["seed"][0]["witnesses"] = ["off"]
        self.assertTrue(any("search off is not a check that holds" in e for e in self.errors(table)))
        table["seed"][0]["witnesses"] = ["on"]
        self.assertEqual(self.errors(table), [])


if __name__ == "__main__":
    unittest.main()
