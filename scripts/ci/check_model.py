#!/usr/bin/env python3
"""Check the TLA+ model of recovery (spec/tla, task-d134).

Runs Apalache's type checker on the model, then every TLC run that
``spec/tla/checks.toml`` lists for the chosen set, and compares each outcome
with the one the table expects: ``holds`` (TLC finds no error) or
``violates:<Invariant>`` (TLC reports that invariant violated, as a witness
must). Prints one line per run with its time and state count, and exits
non-zero if any outcome differs or a run exceeds its time limit.

First it checks the calibration table, ``spec/tla/calibration.toml``,
against the seeds protocol_sim keeps: one entry per seed, in order, each
represented in the model, with the checks that reproduce it with its fix off
and hold with it on; modelled but not reached, with the search that ran with
its fix off; or not represented, with what the model leaves out.

The tools come from tools/manifest.toml (``install_tools.py --models``):
``apalache-mc`` and ``tlc`` on PATH.
"""
from __future__ import annotations

import argparse
import hashlib
import json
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
SEEDS = ROOT / "crates" / "coord-consensus" / "fixtures" / "protocol_sim" / "seeds.json"


def fixture_id(seed: dict) -> str:
    """A kept seed's identity: the digest of its whole record, so two seeds
    that share a row, size and seed but differ in knobs or in what they
    found are told apart."""
    canonical = json.dumps(seed, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


# How each case turns its fix off in a TLC configuration.
FIX_OFF = {
    "d77": lambda cfg: re.search(r'FixesOff = \{[^}]*"d77"', cfg) is not None,
    "d80": lambda cfg: re.search(r'FixesOff = \{[^}]*"d80"', cfg) is not None,
    "d33": lambda cfg: re.search(r'FixesOff = \{[^}]*"d33"', cfg) is not None,
    "d125": lambda cfg: re.search(r"CommitLinkCheck = FALSE", cfg) is not None,
}
ROLES = {"off", "on", "search", "related"}


def case_errors(checks: list[dict], read=lambda path: (SPEC / path).read_text(encoding="utf-8")) -> list[str]:
    """A calibration check must name a known case and role; an "off" run
    must find a violation and an "on" run hold; and a TLC run's
    configuration must turn its case's fix off for "off" and "search", and
    leave it on for "on"."""
    errors = []
    for check in checks:
        if "case" not in check and "role" not in check:
            continue
        name, case, role = check["name"], check.get("case"), check.get("role")
        if case not in FIX_OFF or role not in ROLES:
            errors.append(f"check {name}: unknown case {case!r} or role {role!r}")
            continue
        if role == "off" and not check["expect"].startswith("violates:"):
            errors.append(f"check {name}: an off run must find a violation")
        if role == "on" and check["expect"] != "holds":
            errors.append(f"check {name}: an on run must hold")
        if check["tool"] == "tlc" and role != "related":
            off = FIX_OFF[case](read(check["config"]))
            if off != (role in {"off", "search"}):
                errors.append(f"check {name}: its configuration has {case}'s fix {'off' if off else 'on'}")
    return errors


def calibration_errors(seeds: list[dict], calibration: dict, checks: list[dict]) -> list[str]:
    """What is wrong with the calibration table: a seed missing, out of
    order or added (by its whole record's digest), an entry without its fix,
    a classification it does not allow, or witnesses that do not exercise
    its fix. A represented seed needs, among checks of its case, an "off"
    run that finds a violation and an "on" run that holds; a seed not reached
    names searches of its case that ran with its fix off and held."""
    errors = []
    entries = calibration.get("seed", [])
    if len(entries) != len(seeds):
        errors.append(f"{len(entries)} entries for {len(seeds)} kept seeds")
    by_name = {c["name"]: c for c in checks}
    for i, (kept, entry) in enumerate(zip(seeds, entries)):
        at = f"entry {i + 1} ({entry.get('row')}/{entry.get('voters')}/{entry.get('seed')})"
        for key in ("row", "voters", "seed"):
            if entry.get(key) != kept[key]:
                errors.append(f"{at}: {key} {entry.get(key)} where seeds.json has {kept[key]}")
        if entry.get("decide_nothing", False) != kept.get("decide_nothing", False):
            errors.append(f"{at}: decide_nothing differs from seeds.json")
        if entry.get("fixture") != fixture_id(kept):
            errors.append(f"{at}: fixture {entry.get('fixture')} is not seeds.json's record {fixture_id(kept)}")
        if not entry.get("fix") and not entry.get("fix_exception"):
            errors.append(f"{at}: needs its fix, or fix_exception saying why none is named")
        if not entry.get("observable") or not entry.get("why"):
            errors.append(f"{at}: needs observable and why")
        witnesses = entry.get("witnesses", [])
        model = entry.get("model")
        checker = "replay" if model == "not represented" else "model and replay"
        if entry.get("checker") != checker:
            errors.append(f"{at}: checker must be {checker!r}")
        if model != "not represented" and not entry.get("result"):
            errors.append(f"{at}: needs the model's result")
        named = []
        for name in witnesses:
            if name not in by_name:
                errors.append(f"{at}: witness {name} is not in checks.toml")
            elif by_name[name].get("case") != entry.get("case"):
                errors.append(f"{at}: witness {name} is not a check of case {entry.get('case')!r}")
            else:
                named.append(by_name[name])
        if model == "represented":
            if not any(c["role"] == "off" and c["expect"].startswith("violates:") for c in named):
                errors.append(f"{at}: represented, but no off run of its case finds its failure")
            if not any(c["role"] == "on" and c["expect"] == "holds" for c in named):
                errors.append(f"{at}: represented, but no on run of its case holds")
        elif model == "not reached":
            if not witnesses:
                errors.append(f"{at}: not reached, but names no search")
            for c in named:
                if c["role"] != "search" or c["expect"] != "holds":
                    errors.append(f"{at}: {c['name']} is not a search of its case that holds")
        elif model == "not represented":
            if witnesses or entry.get("case"):
                errors.append(f"{at}: not represented, but names a case or witnesses")
        else:
            errors.append(f"{at}: model must be represented, not reached or not represented, not {model!r}")
    return errors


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
    calibration = tomllib.loads((SPEC / "calibration.toml").read_text(encoding="utf-8"))
    seeds = json.loads(SEEDS.read_text(encoding="utf-8"))
    errors = case_errors(table["check"]) + calibration_errors(seeds, calibration, table["check"])
    for error in errors:
        print(f"FAIL: calibration.toml: {error}")
    if not errors:
        print(f"ok: calibration.toml maps all {len(seeds)} kept seeds")
    ok = not errors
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
