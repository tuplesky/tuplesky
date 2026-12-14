#!/usr/bin/env python3
"""Run named steps of a workflow's job here, as a GitHub runner would.

    scripts/ci/workflow_steps.py WORKFLOW JOB --step NAME [--step NAME]...
        [--input NAME=VALUE]... [--workspace DIR] [--temp DIR]
        [--summary FILE]

The real-host benchmark (`benchmark.yml`, docs/operations/aws-benchmark.md)
runs the `jepsen` job's own steps on a control host in the cloud, read from
the same commit's `jepsen.yml`, so a run on real hosts is the procedure the
docker-cluster job follows, its eligibility rule, its run order and its
tables, and cannot drift from it. Only the steps that stand the cluster up,
build and upload are the benchmark's own.

What a runner does and this does too, for each step named, in the order
given:

* Its `run` script with `bash -e` (GitHub's default shell on Linux), from
  `working-directory` under the workspace when the step names one.
* The workflow's `env`, then the job's, then the step's, each value
  evaluated as an expression where it holds `${{ }}`, with `inputs` from
  `--input`. A variable already in this process's environment is kept: the
  caller's word wins over the workflow's.
* `GITHUB_ENV`, `GITHUB_PATH` and `GITHUB_OUTPUT` as a fresh file a step,
  read after it (`NAME=VALUE` lines and `NAME<<DELIMITER` blocks), and
  `GITHUB_STEP_SUMMARY` as one file that every step appends to.
* `if:`, by the expression subset below; a step without one runs while no
  step has failed. `continue-on-error: true` keeps a failure from counting.

The expressions: string, number, boolean and null literals; `inputs.NAME`,
`env.NAME`, `github.workspace` and `runner.temp`; `!`, `==`, `!=` (strings
compared ignoring case, as GitHub does), `&&` and `||` (which return an
operand, as GitHub's do), parentheses; and `always()`, `success()`,
`failure()`, `startsWith`, `endsWith` and `contains`. Anything else is
refused, naming the step, rather than guessed at. `uses:` steps are refused
too: the caller does what they do in its own way.

Exits with 1 when a step that counts failed, after running the steps whose
`if:` still holds (`always()`), 2 for a step it cannot run as written.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile

try:
    import yaml
except ImportError:  # pragma: no cover - the runner and the control host have it
    yaml = None


class Refused(Exception):
    """A step, or an expression in it, that this runner does not run."""


# --- expressions -----------------------------------------------------------

TOKEN = re.compile(
    r"""\s*(?:
        (?P<str>'(?:[^']|'')*')
      | (?P<num>-?\d+(?:\.\d+)?)
      | (?P<op>==|!=|&&|\|\||!|\(|\)|,)
      | (?P<name>[A-Za-z_][A-Za-z0-9_-]*(?:\.[A-Za-z_][A-Za-z0-9_-]*)*)
    )""",
    re.X,
)


def tokens(text: str) -> list[tuple[str, str]]:
    out, pos = [], 0
    text = text.strip()
    while pos < len(text):
        m = TOKEN.match(text, pos)
        if not m or m.end() == pos:
            raise Refused(f"cannot read the expression at: {text[pos:]!r}")
        kind = m.lastgroup
        out.append((kind, m[kind]))
        pos = m.end()
    return out


def truthy(v) -> bool:
    return not (v is None or v is False or v == "" or v == 0)


def same(a, b) -> bool:
    if isinstance(a, str) and isinstance(b, str):
        return a.lower() == b.lower()
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b if isinstance(a, bool) and isinstance(b, bool) else str(a).lower() == str(b).lower()
    if a is None or b is None:
        return a is b
    try:
        return float(a) == float(b)
    except (TypeError, ValueError):
        return str(a).lower() == str(b).lower()


def text(v) -> str:
    if v is None:
        return ""
    if v is True:
        return "true"
    if v is False:
        return "false"
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


class Expr:
    """A recursive-descent reader of the subset, evaluated as it is read."""

    def __init__(self, source: str, context: dict):
        self.toks = tokens(source)
        self.i = 0
        self.ctx = context
        self.source = source

    def peek(self):
        return self.toks[self.i] if self.i < len(self.toks) else (None, None)

    def take(self, value=None):
        tok = self.peek()
        if tok[0] is None or (value is not None and tok[1] != value):
            raise Refused(f"expected {value or 'more'} in {self.source!r}")
        self.i += 1
        return tok

    def value(self):
        v = self.or_()
        if self.i != len(self.toks):
            raise Refused(f"unread input in {self.source!r}: {self.toks[self.i:]}")
        return v

    def or_(self):
        v = self.and_()
        while self.peek() == ("op", "||"):
            self.take()
            w = self.and_()
            v = v if truthy(v) else w
        return v

    def and_(self):
        v = self.eq()
        while self.peek() == ("op", "&&"):
            self.take()
            w = self.eq()
            v = w if truthy(v) else v
        return v

    def eq(self):
        v = self.unary()
        while self.peek() in (("op", "=="), ("op", "!=")):
            op = self.take()[1]
            w = self.unary()
            v = same(v, w) if op == "==" else not same(v, w)
        return v

    def unary(self):
        if self.peek() == ("op", "!"):
            self.take()
            return not truthy(self.unary())
        return self.atom()

    def atom(self):
        kind, tok = self.take()
        if kind == "str":
            return tok[1:-1].replace("''", "'")
        if kind == "num":
            return float(tok)
        if kind == "op" and tok == "(":
            v = self.or_()
            self.take(")")
            return v
        if kind == "name":
            if self.peek() == ("op", "("):
                return self.call(tok)
            if tok in ("true", "false"):
                return tok == "true"
            if tok == "null":
                return None
            return self.lookup(tok)
        raise Refused(f"unexpected {tok!r} in {self.source!r}")

    def call(self, fn):
        self.take("(")
        args = []
        if self.peek() != ("op", ")"):
            args.append(self.or_())
            while self.peek() == ("op", ","):
                self.take()
                args.append(self.or_())
        self.take(")")
        status = self.ctx["status"]
        if fn == "always" and not args:
            return True
        if fn == "success" and not args:
            return status == "success"
        if fn == "failure" and not args:
            return status == "failure"
        if fn in ("startsWith", "endsWith", "contains") and len(args) == 2:
            a, b = text(args[0]).lower(), text(args[1]).lower()
            return {"startsWith": a.startswith, "endsWith": a.endswith, "contains": a.__contains__}[fn](b)
        raise Refused(f"no function {fn} with {len(args)} arguments here ({self.source!r})")

    def lookup(self, name):
        head, _, rest = name.partition(".")
        if head == "inputs" and rest:
            return self.ctx["inputs"].get(rest, "")
        if head == "env" and rest:
            return self.ctx["env"].get(rest, "")
        if name == "github.workspace":
            return self.ctx["workspace"]
        if name == "runner.temp":
            return self.ctx["temp"]
        raise Refused(f"no context {name!r} here ({self.source!r})")


def evaluate(source: str, context: dict):
    """The value of a bare expression (an `if:` without `${{ }}`)."""
    source = source.strip()
    if source.startswith("${{") and source.endswith("}}"):
        source = source[3:-2]
    return Expr(source, context).value()


TEMPLATE = re.compile(r"\$\{\{(.*?)\}\}", re.S)


def interpolate(value, context: dict) -> str:
    """A value with each `${{ }}` replaced by its expression's text."""
    if not isinstance(value, str):
        return text(value)
    return TEMPLATE.sub(lambda m: text(Expr(m[1], context).value()), value)


# --- the files a step writes -------------------------------------------------


def read_env_file(path: str) -> dict[str, str]:
    """GITHUB_ENV's or GITHUB_OUTPUT's settings: NAME=VALUE lines, and
    NAME<<DELIMITER ... DELIMITER blocks."""
    out: dict[str, str] = {}
    try:
        with open(path, encoding="utf-8") as f:
            lines = f.read().split("\n")
    except OSError:
        return out
    i = 0
    while i < len(lines):
        line = lines[i]
        i += 1
        if not line:
            continue
        if "<<" in line and ("=" not in line or line.index("<<") < line.index("=")):
            name, delim = line.split("<<", 1)
            body = []
            while i < len(lines) and lines[i] != delim:
                body.append(lines[i])
                i += 1
            if i == len(lines):
                raise Refused(f"{path}: {name}'s block never reaches {delim!r}")
            i += 1
            out[name] = "\n".join(body)
        elif "=" in line:
            name, val = line.split("=", 1)
            out[name] = val
        else:
            raise Refused(f"{path}: not a setting: {line!r}")
    return out


def read_path_file(path: str) -> list[str]:
    try:
        with open(path, encoding="utf-8") as f:
            return [p for p in f.read().splitlines() if p.strip()]
    except OSError:
        return []


# --- the job -------------------------------------------------------------


def load_job(workflow: str, job: str):
    with open(workflow, encoding="utf-8") as f:
        source = f.read()
    if yaml is not None:
        doc = yaml.safe_load(source)
    else:
        # JSON is YAML too: a workflow written as JSON (the tests' own) reads
        # without PyYAML.
        try:
            doc = json.loads(source)
        except ValueError:
            raise Refused("PyYAML is not installed (python3-yaml)") from None
    jobs = doc.get("jobs") or {}
    if job not in jobs:
        raise Refused(f"{workflow} has no job {job!r} (it has {', '.join(jobs)})")
    return doc.get("env") or {}, jobs[job].get("env") or {}, jobs[job].get("steps") or []


def find_step(steps, name):
    found = [s for s in steps if s.get("name") == name]
    if len(found) != 1:
        raise Refused(f"the job has {len(found)} steps named {name!r}, not one")
    step = found[0]
    if "uses" in step or "run" not in step:
        raise Refused(f"step {name!r} is not a run step")
    if step.get("shell", "bash") != "bash":
        raise Refused(f"step {name!r} runs in {step['shell']}, not bash")
    return step


def condition(value, context) -> bool:
    """An `if:` or `continue-on-error:` as YAML gives it: a boolean, or an
    expression."""
    if isinstance(value, bool):
        return value
    return truthy(evaluate(str(value), context))


def run_steps(workflow, job, names, inputs, workspace, temp, summary, environ=None, out=sys.stdout,
              env_out=None) -> int:
    environ = dict(os.environ if environ is None else environ)
    wf_env, job_env, steps = load_job(workflow, job)
    chosen = [find_step(steps, n) for n in names]
    env = dict(environ)
    env.update({"GITHUB_WORKSPACE": workspace, "RUNNER_TEMP": temp, "GITHUB_STEP_SUMMARY": summary,
                "GITHUB_ACTIONS": env.get("GITHUB_ACTIONS", "true"), "CI": env.get("CI", "true")})
    ctx = {"inputs": inputs, "env": env, "workspace": workspace, "temp": temp, "status": "success"}
    # The workflow's and the job's env, the caller's own variables kept.
    named = set()
    for layer in (wf_env, job_env):
        for name, value in layer.items():
            named.add(name)
            if name not in environ:
                env[name] = interpolate(value, ctx)
    failed = False
    try:
        failed = run_each(chosen, env, ctx, workspace, out, named)
    finally:
        if env_out:
            with open(env_out, "w", encoding="utf-8") as f:
                json.dump({k: env[k] for k in sorted(named) if k in env}, f, indent=2)
    return 1 if failed else 0


def run_each(chosen, env, ctx, workspace, out, named) -> bool:
    """Each step in turn; whether one that counts failed. `named` gathers
    every variable the steps set."""
    failed = False
    for step in chosen:
        name = step["name"]
        ctx["status"] = "failure" if failed else "success"
        cond = step.get("if")
        go = (not failed) if cond is None else condition(cond, ctx)
        if not go:
            print(f"::group::{name}: skipped (if: {cond if cond is not None else 'success()'})", file=out)
            print("::endgroup::", file=out)
            continue
        step_env = dict(env)
        for k, v in (step.get("env") or {}).items():
            step_env[k] = interpolate(v, ctx)
        with tempfile.TemporaryDirectory(prefix="step-") as files:
            step_env["GITHUB_ENV"] = os.path.join(files, "env")
            step_env["GITHUB_PATH"] = os.path.join(files, "path")
            step_env["GITHUB_OUTPUT"] = os.path.join(files, "output")
            for f in ("env", "path", "output"):
                open(os.path.join(files, f), "w").close()
            script = os.path.join(files, "step.sh")
            with open(script, "w", encoding="utf-8") as f:
                f.write(step["run"])
            cwd = os.path.join(workspace, interpolate(step.get("working-directory", ""), ctx))
            print(f"::group::{name}", file=out, flush=True)
            status = subprocess.run(["bash", "-e", script], cwd=cwd, env=step_env).returncode
            print(f"::endgroup::", file=out, flush=True)
            written = read_env_file(step_env["GITHUB_ENV"])
            env.update(written)
            named.update(written)
            added = read_path_file(step_env["GITHUB_PATH"])
            if added:
                env["PATH"] = os.pathsep.join(list(reversed(added)) + [env.get("PATH", "")])
        if status != 0:
            soft = condition(step.get("continue-on-error", False), ctx)
            print(f"::{'warning' if soft else 'error'}::{name}: exited with status {status}", file=out, flush=True)
            if not soft:
                failed = True
    return failed


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("workflow")
    p.add_argument("job")
    p.add_argument("--step", action="append", default=[],
                   help="a step's name; repeat, in order (none: only evaluate the env, for --env-out)")
    p.add_argument("--env-out", default=None,
                   help="write the workflow's, the job's and the steps' variables as they ended, as JSON")
    p.add_argument("--input", action="append", default=[], help="NAME=VALUE, as a dispatch input")
    p.add_argument("--workspace", default=os.environ.get("GITHUB_WORKSPACE", os.getcwd()))
    p.add_argument("--temp", default=os.environ.get("RUNNER_TEMP", tempfile.gettempdir()))
    p.add_argument("--summary", default=os.environ.get("GITHUB_STEP_SUMMARY", os.devnull))
    a = p.parse_args(argv)
    inputs = {}
    for item in a.input:
        if "=" not in item:
            p.error(f"--input takes NAME=VALUE, not {item!r}")
        k, v = item.split("=", 1)
        inputs[k] = v
    try:
        return run_steps(a.workflow, a.job, a.step, inputs, os.path.abspath(a.workspace),
                         os.path.abspath(a.temp), os.path.abspath(a.summary), env_out=a.env_out)
    except Refused as e:
        print(f"::error::{e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
