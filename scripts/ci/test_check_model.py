"""Tests for check_model.py: python3 -m unittest test_check_model (from scripts/ci)."""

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


if __name__ == "__main__":
    unittest.main()
