"""Self-test of negative_controls.sh (task-j05 step 7).

The argument check: the script refuses an unknown name before it runs
Cargo, so these cases need no toolchain. The diagnostic check: a stand-in
`cargo` on PATH fails each named test with a message the test chooses, so
the runner's matching is tested without building anything.
"""

import os
import pathlib
import subprocess
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("negative_controls.sh")


def run(*names, env=None):
    return subprocess.run(
        ["bash", str(SCRIPT), *names],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env=env,
    )


# Fails `cargo test ... -- --exact NAME` as libtest does, with $FAKE_PANIC
# as the panic message, and refuses every `cargo check` as a release build
# of a control is refused.
FAKE_CARGO = """#!/usr/bin/env bash
if [ "$1" = test ]; then
  name="${@: -1}"
  printf 'failures:\\n\\n---- %s stdout ----\\n%s\\n\\nfailures:\\n    %s\\n\\n' \\
    "$name" "$FAKE_PANIC" "$name"
  echo "test result: FAILED. 0 passed; 1 failed"
  exit 101
fi
echo "error: a release build refuses them" >&2
exit 101
"""

PUBLICATION = (
    "coord-checkpoint/publication_crash::"
    "a_crash_at_every_step_of_a_publication_under_replay_leaves_a_baseline_that_loads"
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


class DiagnosticCheck(unittest.TestCase):
    def run_with_panic(self, panic):
        with tempfile.TemporaryDirectory() as bin_dir:
            cargo = pathlib.Path(bin_dir, "cargo")
            cargo.write_text(FAKE_CARGO)
            cargo.chmod(0o755)
            env = dict(os.environ)
            env["PATH"] = bin_dir + os.pathsep + env["PATH"]
            env["FAKE_PANIC"] = panic
            return run("skip-replay-validation", env=env)

    def test_an_unrelated_refusal_of_the_lost_projection_is_not_a_catch(self):
        # A boot that refused for another reason, such as the copied
        # journal failing to open, is the fixture's failure (#375 review).
        result = self.run_with_panic(
            "case, the projection lost (Empty): owed Reinstall, refused: "
            "the journal: unrelated I/O failure"
        )
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(f"ERROR   skip-replay-validation: {PUBLICATION} did not fail with", result.stdout)

    def test_the_behind_baseline_refusal_is_a_catch(self):
        result = self.run_with_panic(
            "case, the projection lost (Empty): owed Reinstall, refused: the attach: "
            "the pointer was refused: the projection does not continue the journal: "
            "the projection is behind the published baseline"
        )
        self.assertIn(f"caught  skip-replay-validation: {PUBLICATION}", result.stdout)


if __name__ == "__main__":
    unittest.main()
