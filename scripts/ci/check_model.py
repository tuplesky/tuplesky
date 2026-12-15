#!/usr/bin/env python3
"""Check the TLA+ model of recovery (spec/tla, task-d134).

Runs Apalache's type checker on the model, then every TLC run that
``spec/tla/checks.toml`` lists for the chosen set, and compares each outcome
with the one the table expects: ``holds`` (TLC finds no error) or
``violates:<Invariant>`` (TLC reports that invariant violated, as a witness
must). Prints one line per run with its time and state count, and exits
non-zero if any outcome differs or a run exceeds its time limit.

The tools come from tools/manifest.toml (``install_tools.py --models``):
``apalache-mc`` and ``tlc`` on PATH.
"""
from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = ROOT / "spec" / "tla"


def typecheck(module: str) -> bool:
    with tempfile.TemporaryDirectory(prefix="apalache-") as tmp:
        started = time.monotonic()
        proc = subprocess.run(
            ["apalache-mc", "typecheck", f"--out-dir={tmp}", str(SPEC / module)],
            capture_output=True,
            text=True,
            check=False,
        )
        secs = time.monotonic() - started
    ok = proc.returncode == 0 and "Type checker [OK]" in proc.stdout
    print(f"{'ok' if ok else 'FAIL'}: apalache-mc typecheck {module} ({secs:.0f} s)")
    if not ok:
        sys.stdout.write(proc.stdout[-4000:])
        sys.stderr.write(proc.stderr[-4000:])
    return ok


def tlc_outcome(text: str) -> str:
    violated = re.search(r"Error: Invariant (\w+) is violated", text)
    if violated:
        return f"violates:{violated.group(1)}"
    if "Model checking completed. No error has been found." in text:
        return "holds"
    return "error"


def apalache_outcome(text: str, invariant: str) -> str:
    if re.search(r"state invariant \d+ violated", text) and "EXITCODE: ERROR (12)" in text:
        return f"violates:{invariant}"
    if "EXITCODE: OK" in text and "Checker reports no error" in text:
        return "holds"
    return "error"


def command(check: dict, workers: str) -> list[str]:
    module = f"{check['module']}.tla"
    if check["tool"] == "apalache":
        return [
            "apalache-mc",
            "check",
            "--out-dir=apalache-out",
            f"--cinit={check['cinit']}",
            f"--init={check.get('init', 'ScriptInit')}",
            f"--next={check.get('next', 'ScriptNext')}",
            f"--inv={check['invariant']}",
            f"--length={check['length']}",
            module,
        ]
    return [
        "tlc",
        "-workers",
        workers if check.get("parallel", False) else "1",
        "-deadlock",
        "-cleanup",
        "-config",
        Path(check["config"]).name,
        module,
    ]


def run(check: dict, workers: str) -> bool:
    name = check["name"]
    with tempfile.TemporaryDirectory(prefix=f"model-{name}-") as tmp:
        work = Path(tmp)
        for f in SPEC.glob("*.tla"):
            shutil.copy(f, work)
        for f in (SPEC / "witness").glob("*.tla"):
            shutil.copy(f, work)
        if "config" in check:
            shutil.copy(SPEC / check["config"], work)
        limit = int(check.get("minutes", 10)) * 60
        started = time.monotonic()
        try:
            proc = subprocess.run(
                command(check, workers), cwd=work, capture_output=True, text=True, timeout=limit, check=False
            )
            text = proc.stdout + proc.stderr
        except subprocess.TimeoutExpired:
            print(f"FAIL: {name}: no outcome within {limit // 60} min")
            return False
        secs = time.monotonic() - started
    if check["tool"] == "apalache":
        got = apalache_outcome(text, check["invariant"])
        count = f"length {check['length']}"
    else:
        got = tlc_outcome(text)
        states = re.findall(r"([\d,]+) distinct states found", text)
        count = f"{states[-1] if states else '?'} distinct states"
    ok = got == check["expect"]
    print(f"{'ok' if ok else 'FAIL'}: {name} ({check['tool']}): {got} (expected {check['expect']}), {count}, {secs:.0f} s")
    if not ok:
        sys.stdout.write(text[-6000:])
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--set", default="pr", help="which runs of checks.toml: pr (default), weekly or all")
    parser.add_argument("--only", action="append", help="run only the named checks")
    parser.add_argument("--workers", default="auto", help="TLC workers for runs marked parallel")
    parser.add_argument("--skip-typecheck", action="store_true")
    args = parser.parse_args()
    table = tomllib.loads((SPEC / "checks.toml").read_text(encoding="utf-8"))
    ok = True
    if not args.skip_typecheck:
        for module in table["typecheck"]["modules"]:
            ok &= typecheck(module)
    for check in table["check"]:
        if args.only and check["name"] not in args.only:
            continue
        if not args.only and args.set != "all" and check["set"] != args.set:
            continue
        ok &= run(check, args.workers)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
