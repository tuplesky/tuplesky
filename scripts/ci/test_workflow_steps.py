"""Tests for workflow_steps.py: python3 -m unittest test_workflow_steps (from scripts/ci)."""

import io
import json
import os
import tempfile
import unittest

import workflow_steps as ws

HERE = os.path.dirname(os.path.abspath(__file__))
JEPSEN_YML = os.path.join(HERE, "..", "..", ".github", "workflows", "jepsen.yml")


def ctx(**kw):
    base = {"inputs": {}, "env": {}, "workspace": "/ws", "temp": "/tmp/rt", "status": "success"}
    base.update(kw)
    return base


class ExpressionTests(unittest.TestCase):
    def test_or_returns_the_first_truthy_operand(self):
        c = ctx(inputs={"pairs": ""})
        self.assertEqual(ws.interpolate("${{ inputs.pairs || '3' }}", c), "3")
        c = ctx(inputs={"pairs": "5"})
        self.assertEqual(ws.interpolate("${{ inputs.pairs || '3' }}", c), "5")

    def test_and_or_as_a_conditional(self):
        e = "${{ contains(inputs.etcd-version, '@tcp') && 'tuned' || 'default' }}"
        self.assertEqual(ws.interpolate(e, ctx(inputs={"etcd-version": "beside+tls@tcp"})), "tuned")
        self.assertEqual(ws.interpolate(e, ctx(inputs={"etcd-version": "beside+tls"})), "default")

    def test_starts_with_gives_a_boolean_as_text(self):
        e = "${{ startsWith(inputs.etcd-version, 'beside') }}"
        self.assertEqual(ws.interpolate(e, ctx(inputs={"etcd-version": "Beside+tls"})), "true")
        self.assertEqual(ws.interpolate(e, ctx(inputs={"etcd-version": "latest"})), "false")

    def test_strings_compare_ignoring_case(self):
        self.assertTrue(ws.evaluate("env.X == 'True'", ctx(env={"X": "true"})))
        self.assertFalse(ws.evaluate("env.X != 'true'", ctx(env={"X": "TRUE"})))

    def test_status_functions_and_negation(self):
        e = "always() && env.CPU_MISS != 'true'"
        self.assertTrue(ws.evaluate(e, ctx(status="failure")))
        self.assertFalse(ws.evaluate(e, ctx(env={"CPU_MISS": "true"})))
        self.assertTrue(ws.evaluate("failure()", ctx(status="failure")))
        self.assertFalse(ws.evaluate("success()", ctx(status="failure")))
        self.assertTrue(ws.evaluate("!startsWith(env.A, 'x') && (env.B == '' || env.B == 'y')",
                                    ctx(env={"A": "zx", "B": "y"})))

    def test_an_unknown_context_or_function_is_refused(self):
        for e in ("github.event_name == 'push'", "hashFiles('x')", "format('{0}', 'a')", "env.A === 'b'"):
            with self.assertRaises(ws.Refused, msg=e):
                ws.evaluate(e, ctx())

    def test_quotes_double_inside_a_string(self):
        self.assertEqual(ws.interpolate("${{ 'it''s' }}", ctx()), "it's")


class EnvFileTests(unittest.TestCase):
    def test_lines_and_blocks(self):
        with tempfile.NamedTemporaryFile("w", delete=False) as f:
            f.write("A=1\nB=x=y\nC<<EOF\nline one\nline two\nEOF\n\nD=\n")
        try:
            self.assertEqual(ws.read_env_file(f.name),
                             {"A": "1", "B": "x=y", "C": "line one\nline two", "D": ""})
        finally:
            os.unlink(f.name)

    def test_an_unclosed_block_is_refused(self):
        with tempfile.NamedTemporaryFile("w", delete=False) as f:
            f.write("C<<EOF\nline\n")
        try:
            with self.assertRaises(ws.Refused):
                ws.read_env_file(f.name)
        finally:
            os.unlink(f.name)


class RunTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.ws = os.path.join(self.dir.name, "ws")
        os.makedirs(os.path.join(self.ws, "sub"))
        self.summary = os.path.join(self.dir.name, "summary.md")

    def tearDown(self):
        self.dir.cleanup()

    def run_job(self, steps, names, inputs=None, wf_env=None, environ=None, env_out=None):
        path = os.path.join(self.dir.name, "wf.json")
        with open(path, "w") as f:
            json.dump({"env": wf_env or {}, "jobs": {"j": {"env": {"JOBV": "job"}, "steps": steps}}}, f)
        environ = {"PATH": os.environ["PATH"], **(environ or {})}
        out = io.StringIO()
        code = ws.run_steps(path, "j", names, inputs or {}, self.ws, self.dir.name, self.summary,
                            environ=environ, out=out, env_out=env_out)
        return code, out.getvalue()

    def read(self, name):
        with open(os.path.join(self.ws, name)) as f:
            return f.read()

    def test_env_flows_from_step_to_step_and_the_caller_wins(self):
        steps = [
            {"name": "one", "run": 'echo "SET=from-one" >> "$GITHUB_ENV"\necho /opt/x >> "$GITHUB_PATH"'},
            {"name": "two", "working-directory": "sub",
             "run": 'echo "$SET $WFV $JOBV $KEPT $INV $(pwd) ${PATH%%:*}" > ../out; echo hi >> "$GITHUB_STEP_SUMMARY"'},
        ]
        code, _ = self.run_job(steps, ["one", "two"], inputs={"x": "in"},
                               wf_env={"WFV": "wf", "KEPT": "workflow's", "INV": "${{ inputs.x || 'd' }}"},
                               environ={"KEPT": "caller's"})
        self.assertEqual(code, 0)
        self.assertEqual(self.read("out").split(),
                         ["from-one", "wf", "job", "caller's", "in", os.path.join(self.ws, "sub"), "/opt/x"])
        with open(self.summary) as f:
            self.assertEqual(f.read(), "hi\n")

    def test_env_out_holds_what_the_workflow_and_the_steps_set(self):
        out = os.path.join(self.dir.name, "env.json")
        steps = [{"name": "one", "run": 'echo "SET=x" >> "$GITHUB_ENV"; exit 1'}]
        code, _ = self.run_job(steps, ["one"], wf_env={"WFV": "${{ inputs.v || 'd' }}"},
                               environ={"OTHER": "not the workflow's"}, env_out=out)
        self.assertEqual(code, 1)
        with open(out) as f:
            self.assertEqual(json.load(f), {"JOBV": "job", "SET": "x", "WFV": "d"})

    def test_bash_e_stops_a_step_at_its_first_failure(self):
        steps = [{"name": "s", "run": "false\necho reached > out"}]
        code, out = self.run_job(steps, ["s"])
        self.assertEqual(code, 1)
        self.assertFalse(os.path.exists(os.path.join(self.ws, "out")))
        self.assertIn("::error::s: exited with status 1", out)

    def test_after_a_failure_only_always_steps_run(self):
        steps = [
            {"name": "bad", "run": "exit 3"},
            {"name": "plain", "run": "touch plain"},
            {"name": "always", "if": "always() && env.CPU_MISS != 'true'", "run": "touch always"},
            {"name": "failure", "if": "${{ failure() }}", "run": "touch failure"},
        ]
        code, _ = self.run_job(steps, ["bad", "plain", "always", "failure"])
        self.assertEqual(code, 1)
        self.assertFalse(os.path.exists(os.path.join(self.ws, "plain")))
        self.assertTrue(os.path.exists(os.path.join(self.ws, "always")))
        self.assertTrue(os.path.exists(os.path.join(self.ws, "failure")))

    def test_continue_on_error_does_not_fail_the_job(self):
        steps = [{"name": "soft", "continue-on-error": True, "run": "exit 1"},
                 {"name": "next", "run": "touch next"}]
        code, out = self.run_job(steps, ["soft", "next"])
        self.assertEqual(code, 0)
        self.assertTrue(os.path.exists(os.path.join(self.ws, "next")))
        self.assertIn("::warning::soft", out)

    def test_a_false_if_skips_and_steps_run_in_the_order_asked(self):
        steps = [{"name": "a", "run": "echo a >> order"},
                 {"name": "b", "if": "env.ETCD_BESIDE == 'true'", "run": "echo b >> order"},
                 {"name": "c", "run": "echo c >> order"}]
        code, _ = self.run_job(steps, ["c", "b", "a"], environ={"ETCD_BESIDE": "false"})
        self.assertEqual((code, self.read("order")), (0, "c\na\n"))

    def test_uses_steps_missing_steps_and_other_shells_are_refused(self):
        steps = [{"name": "u", "uses": "actions/checkout@x"}, {"name": "py", "shell": "python", "run": "pass"},
                 {"name": "twice", "run": "true"}, {"name": "twice", "run": "true"}]
        for name in ("u", "py", "twice", "absent"):
            with self.assertRaises(ws.Refused, msg=name):
                self.run_job(steps, [name])


@unittest.skipUnless(ws.yaml is not None, "PyYAML is not installed")
class JepsenWorkflowTests(unittest.TestCase):
    """The steps benchmark.yml asks of jepsen.yml exist, run in bash, and
    every expression on the way to them is one this runner reads."""

    STEPS = [
        "Choose the scenario's settings",
        "Prepare the etcd test beside TupleSky",
        "Install Leiningen and this repository's Jepsen",
        "Fetch the etcd test's dependencies",
        "Deploy a domain on it and put a write through every voter",
        "Run the Jepsen test",
        "Show every voter's execution order around a stop",
        "Fail on a divergence stop",
        "Pack the Jepsen store",
    ]

    def test_the_benchmarks_steps_read(self):
        wf_env, job_env, steps = ws.load_job(JEPSEN_YML, "jepsen")
        c = ctx(inputs={"etcd-version": "beside+tls", "scenario": "throughput"})
        for value in list(wf_env.values()) + list(job_env.values()):
            ws.interpolate(value, c)
        self.assertEqual(ws.interpolate(wf_env["ETCD_BESIDE"], c), "true")
        self.assertEqual(ws.interpolate(wf_env["IN_VOTER_WORKERS"], ctx()), "2")
        for name in self.STEPS:
            step = ws.find_step(steps, name)
            if "if" in step:
                ws.evaluate(str(step["if"]), c)
            for v in (step.get("env") or {}).values():
                ws.interpolate(v, c)
            self.assertNotIn("${{", step["run"], name)

    def test_a_run_without_inputs_tests_the_dispatch_default_fork_commit(self):
        with open(JEPSEN_YML, encoding="utf-8") as f:
            workflow = ws.yaml.safe_load(f)
        # YAML 1.1 reads the key `on` as true.
        inputs = workflow[True]["workflow_dispatch"]["inputs"]
        self.assertEqual(
            ws.interpolate(workflow["env"]["JEPSEN_REF"], ctx()),
            inputs["jepsen-ref"]["default"],
        )


if __name__ == "__main__":
    unittest.main()
