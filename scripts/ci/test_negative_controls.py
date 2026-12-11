"""Self-test of negative_controls.sh's argument check (task-j05 step 7).

Only the names asked for are checked here: the script refuses an unknown
one before it runs Cargo, so these cases need no toolchain.
"""

import pathlib
import subprocess
import unittest

SCRIPT = pathlib.Path(__file__).with_name("negative_controls.sh")


def run(*names):
    return subprocess.run(
        ["bash", str(SCRIPT), *names],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


class ArgumentCheck(unittest.TestCase):
    def assert_refused(self, *names, bad):
        result = run(*names)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(f"'{bad}' is not a control", result.stdout)
        self.assertNotIn("caught", result.stdout)

    def test_a_former_name_beside_a_control_is_refused(self):
        self.assert_refused(
            "late-completion-after-reconcile", "late-completion", bad="late-completion"
        )

    def test_two_controls_in_one_argument_are_refused(self):
        pair = "pointer-before-durable-stamp skip-replay-validation"
        self.assert_refused("late-completion-after-reconcile", pair, bad=pair)

    def test_a_typo_is_refused(self):
        self.assert_refused("skip-replay-validatoin", bad="skip-replay-validatoin")


if __name__ == "__main__":
    unittest.main()
