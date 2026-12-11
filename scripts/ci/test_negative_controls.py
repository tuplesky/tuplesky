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

    # The publication matrix's two diagnostics, as its one run prints them
    # (#376 review: each is checked on its own).
    EMPTY = (
        "case, the projection lost (Empty): owed Reinstall, refused: the attach: "
        "the pointer was refused: the projection does not continue the journal: "
        "the projection is behind the published baseline"
    )
    EMPTY_UNRELATED = (
        "case, the projection lost (Empty): owed Reinstall, refused: "
        "the journal: unrelated I/O failure"
    )
    FOREIGN = (
        'case, the projection lost (Foreign): owed Refuse("replay does not reinstall '
        'over a record the journal lacks"), served with reinstalled = false'
    )
    FOREIGN_UNRELATED = (
        'case, the projection lost (Foreign): owed Refuse("replay does not reinstall '
        'over a record the journal lacks"), refused: the journal: unrelated I/O failure'
    )

    def assert_not_caught(self, result, missing):
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertNotIn(f"caught  skip-replay-validation: {PUBLICATION}", result.stdout)
        errors = [
            line
            for line in result.stdout.splitlines()
            if line.startswith(f"ERROR   skip-replay-validation: {PUBLICATION} did not fail with")
        ]
        self.assertEqual(len(errors), 1, result.stdout)
        self.assertIn(missing, errors[0])

    def test_both_refusals_are_a_catch(self):
        result = self.run_with_panic(self.EMPTY + "\n" + self.FOREIGN)
        self.assertIn(f"caught  skip-replay-validation: {PUBLICATION}", result.stdout)

    def test_an_unrelated_refusal_of_the_lost_projection_is_not_a_catch(self):
        # A boot that refused for another reason, such as the copied
        # journal failing to open, is the fixture's failure (#375 review),
        # though the foreign case is caught in the same run.
        result = self.run_with_panic(self.EMPTY_UNRELATED + "\n" + self.FOREIGN)
        self.assert_not_caught(result, "(Empty)")

    def test_the_foreign_projection_refused_for_another_reason_is_not_a_catch(self):
        result = self.run_with_panic(self.EMPTY + "\n" + self.FOREIGN_UNRELATED)
        self.assert_not_caught(result, "(Foreign)")

    def test_either_refusal_alone_is_not_a_catch(self):
        self.assert_not_caught(self.run_with_panic(self.EMPTY), "(Foreign)")
        self.assert_not_caught(self.run_with_panic(self.FOREIGN), "(Empty)")


if __name__ == "__main__":
    unittest.main()
