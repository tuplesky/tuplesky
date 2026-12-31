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

``--set pr`` leaves out the runs that take over a minute: they are in the
``nightly`` set. With ``--changed-from REV``, it also makes each ``nightly`` run
that could come out differently than at REV: one whose modules, configuration
or entry in ``checks.toml`` changed, or any if the tools or this script did, or if REV can't be read.

The tools come from tools/manifest.toml (``install_tools.py --models``):
``apalache-mc`` and ``tlc`` on PATH.
"""
from __future__ import annotations

import argparse
import functools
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


CFG_KEYWORDS = r"(?:SPECIFICATION|INIT|NEXT|INVARIANTS?|PROPERTY|PROPERTIES|CONSTRAINTS?|ACTION_CONSTRAINTS?|SYMMETRY|VIEW|CHECK_DEADLOCK|POSTCONDITION|ALIAS|CONSTANTS?)\b"
REQUIRED = ("FixesOff", "CommitLinkCheck", "DecideNothing")


def strip_comments(text: str) -> str:
    r"""TLA+ comments out: nested ``(* ... *)`` blocks, each a space since it
    separates words, and ``\*`` to the end of a line."""
    out, depth, i = [], 0, 0
    while i < len(text):
        if text.startswith("(*", i):
            depth, i = depth + 1, i + 2
        elif depth and text.startswith("*)", i):
            depth, i = depth - 1, i + 2
            if not depth:
                out.append(" ")
        elif depth:
            i += 1
        elif text.startswith("\\*", i):
            end = text.find("\n", i)
            i = len(text) if end < 0 else end
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


def parse_value(raw: str):
    raw = raw.strip()
    if raw in ("TRUE", "FALSE"):
        return raw == "TRUE"
    if raw.startswith("{"):
        inner = raw[1:-1].strip()
        return frozenset(x.strip().strip('"') for x in inner.split(",") if x.strip())
    return raw


def assignments(text: str) -> tuple[dict, list[str]]:
    """The constant assignments ``Name = value`` a text makes, with the
    names assigned more than once."""
    found, twice = {}, []
    for name, raw in re.findall(r"\b(\w+)\s*(?:=|<-)\s*(\{[^}]*\}|[\w\"-]+)", text):
        if name in found:
            twice.append(name)
        found[name] = parse_value(raw)
    return found, twice


def cfg_sections(text: str):
    """A TLC configuration's sections, as (keyword, body) in order, with
    comments out: one reading for every check of a configuration."""
    text = strip_comments(text)
    return zip(re.findall(CFG_KEYWORDS, text), re.split(CFG_KEYWORDS, text)[1:])


def cfg_settings(text: str) -> tuple[dict, list[str]]:
    """A TLC configuration's active constant assignments (comments out)."""
    return assignments(" ".join(body for head, body in cfg_sections(text) if head.startswith("CONSTANT")))


def cfg_invariants(text: str) -> list[str]:
    """A TLC configuration's invariants, in the order TLC checks them
    (comments out)."""
    return [name for head, body in cfg_sections(text) if head.startswith("INVARIANT")
            for name in re.findall(r"\w+", body)]


def apalache_settings(module_text: str, cinit: str) -> tuple[dict, list[str]]:
    """An Apalache run's constants: its ConstInit, ``cinit == Constants(V)``,
    applied to the module's ``Constants(check) ==`` conjunction."""
    text = strip_comments(module_text)
    call = re.search(rf"^{re.escape(cinit)}\s*==\s*Constants\((TRUE|FALSE)\)", text, re.M)
    body = re.search(r"^Constants\(check\)\s*==(.*?)(?=^\S|\Z)", text, re.M | re.S)
    if not call or not body:
        return {}, []
    return assignments(body.group(1).replace("= check", f"= {call.group(1)}"))


def settings_of(check: dict, read) -> tuple[dict, list[str]]:
    if check["tool"] == "tlc":
        found, twice = cfg_settings(read(check["config"]))
    else:
        found, twice = apalache_settings(read(module_path(check["module"])), check["cinit"])
    errors = [f"check {check['name']}: {name} is assigned more than once" for name in twice]
    errors += [f"check {check['name']}: {name} is not assigned" for name in REQUIRED if name not in found]
    return found, errors


def script_length(module_text: str, script: str) -> int | None:
    """The number of steps of a script written as one literal sequence; None
    for any other definition, a literal continued by concatenation (`\\o`)
    among them, whose length the literal alone does not give."""
    text = strip_comments(module_text)
    body = re.search(rf"^{re.escape(script)}\s*==\s*<<(.*?)>>", text, re.M | re.S)
    if body is None or re.match(r"\s*\\o\b", text[body.end():]):
        return None
    return len(re.findall(r"\[\s*a\s*\|->", body.group(1)))


def module_path(module: str) -> str:
    return f"{module}.tla" if (SPEC / f"{module}.tla").exists() else f"witness/{module}.tla"


def binding_errors(check: dict, found: dict, variants: dict, read) -> list[str]:
    """An off or on run must run its variant's module and script, and an
    Apalache run must check to the script's length."""
    name, variant = check["name"], variants.get(check.get("variant"))
    if variant is None:
        return [f"check {name}: variant {check.get('variant')!r} is not in checks.toml's variants"]
    errors = []
    if check["module"] != variant["module"]:
        errors.append(f"check {name}: runs module {check['module']}, variant {check['variant']}'s is {variant['module']}")
    script = variant.get("off_script", variant["script"]) if check["role"] == "off" else variant["script"]
    if found.get("Script") != script:
        errors.append(f"check {name}: binds script {found.get('Script')}, variant {check['variant']}'s {check['role']} run is {script}")
    if check["tool"] == "apalache":
        length = script_length(read(module_path(variant["module"])), script)
        if length is None or check.get("length") != length:
            errors.append(f"check {name}: checks to length {check.get('length')}, the script has {length} steps")
    return errors


def fix_is_off(case: str, settings: dict) -> bool:
    if case == "d125":
        return settings.get("CommitLinkCheck") is False
    return case in settings.get("FixesOff", frozenset())


CASES = {"d77", "d80", "d33", "d125", "d34", "d71", "d78", "d123", "d178"}
ROLES = {"off", "on", "search", "related"}


def case_errors(checks: list[dict], read=lambda path: (SPEC / path).read_text(encoding="utf-8"),
                variants: dict | None = None) -> tuple[list[str], dict]:
    """A calibration check must name a known case and role; an "off" run
    must find a violation and an "on" run hold, and both name the script
    variant they pair under and the seeds it reproduces; and its active
    settings must turn its case's fix off for "off" and "search" and leave
    it on for "on". Returns the errors and each check's settings."""
    errors, settings = [], {}
    for check in checks:
        if "case" not in check and "role" not in check:
            continue
        name, case, role = check["name"], check.get("case"), check.get("role")
        if case not in CASES or role not in ROLES:
            errors.append(f"check {name}: unknown case {case!r} or role {role!r}")
            continue
        if role == "off" and not check["expect"].startswith("violates:"):
            errors.append(f"check {name}: an off run must find a violation")
        # An on run holds, or runs its script to the end with every other
        # invariant holding (`NotDone` violated last): the fast path's
        # scripts, where `ENABLED` over the possible-fast rule is too slow
        # for a never-stuck check.
        if role == "on" and check["expect"] not in {"holds", "violates:NotDone"}:
            errors.append(f"check {name}: an on run must hold or run to its end")
        # TLC reports the first invariant a state breaks, so `NotDone` goes
        # last, after the script's own: ahead of them it would hide one
        # broken at the last step.
        if role == "on" and check["expect"] == "violates:NotDone" and check["tool"] == "tlc":
            invariants = cfg_invariants(read(check["config"]))
            if len(invariants) < 2 or invariants[-1] != "NotDone" or invariants.count("NotDone") > 1:
                errors.append(f"check {name}: NotDone must be its last invariant, after the script's own")
        if role in {"off", "on"} and not (check.get("variant") and check.get("seeds")):
            errors.append(f"check {name}: an {role} run needs its variant and seeds")
        found, problems = settings_of(check, read)
        errors += problems
        settings[name] = found
        if role in {"off", "on"} and check.get("variant") and variants is not None:
            errors += binding_errors(check, found, variants, read)
        if role != "related" and not problems:
            off = fix_is_off(case, found)
            if off != (role in {"off", "search"}):
                errors.append(f"check {name}: its configuration has {case}'s fix {'off' if off else 'on'}")
    return errors, settings


def calibration_errors(seeds: list[dict], calibration: dict, checks: list[dict], settings: dict | None = None) -> list[str]:
    """What is wrong with the calibration table: a seed missing, out of
    order or added (by its whole record's digest), an entry without its fix,
    a classification it does not allow, or witnesses that do not exercise
    its fix. A represented seed needs, among checks of its case, an "off"
    run that finds a violation and an "on" run that holds; a seed not reached
    names searches of its case that ran with its fix off and held. A
    represented seed's off and on runs must name it among the seeds their
    script reproduces, run task-d121's rule as the seed did (given each
    check's settings), and pair: each variant claimed has both. Searches and
    related runs are supplementary."""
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
            key = f"{kept['row']}/{kept['voters']}/{kept['seed']}"
            rule = kept.get("decide_nothing", False)
            variants: dict[str, set] = {}
            for c in named:
                if c["role"] not in {"off", "on"}:
                    continue
                if key not in c.get("seeds", []):
                    errors.append(f"{at}: {c['name']} does not reproduce seed {key}")
                    continue
                if settings is not None and settings.get(c["name"], {}).get("DecideNothing") != rule:
                    errors.append(f"{at}: {c['name']} runs task-d121's rule {'off' if rule else 'on'}, the seed {'on' if rule else 'off'}")
                    continue
                variants.setdefault(c.get("variant"), set()).add(c["role"])
            for variant, roles in sorted(variants.items(), key=lambda v: str(v[0])):
                if roles != {"off", "on"}:
                    errors.append(f"{at}: variant {variant} has no {'on' if 'off' in roles else 'off'} run")
            if not any(roles == {"off", "on"} for roles in variants.values()):
                errors.append(f"{at}: represented, but no off and on pair of its case reproduces it")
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


# What every run depends on besides its own files: the checkers, what installs
# them, this script and the job that runs it.
COMMON_INPUTS = ("tools/manifest.toml", "scripts/ci/install_tools.py", "scripts/ci/check_model.py",
                 ".github/workflows/model.yml")


def module_files(module: str, read) -> dict[str, str]:
    """A module's file and those of the modules it extends or instantiates, as
    path: text. A module with no file here is one of the checkers' own."""
    files, todo = {}, [module]
    while todo:
        name = todo.pop()
        for path in (f"spec/tla/{name}.tla", f"spec/tla/witness/{name}.tla"):
            text = None if path in files else read(path)
            if text is not None:
                files[path] = text
                code = strip_comments(text)
                for names in re.findall(r"\bEXTENDS\s+(\w+(?:\s*,\s*\w+)*)", code):
                    todo += re.findall(r"\w+", names)
                todo += re.findall(r"\bINSTANCE\s+(\w+)", code)
    return files


def run_inputs(check: dict, read) -> dict:
    """What decides a run's outcome: its entry but for the set it is in and its
    measured time, its modules and its configuration."""
    found = {"entry": {k: v for k, v in check.items() if k not in {"set", "seconds"}}}
    found |= module_files(check["module"], read)
    if "config" in check:
        found["config"] = read(f"spec/tla/{check['config']}")
    return found


def changed_checks(checks: list[dict], read, read_base) -> set[str]:
    """The checks whose inputs differ between two trees, each given by a
    function from a path to its text, None for a file the tree lacks."""
    if any(read(path) != read_base(path) for path in COMMON_INPUTS):
        return {c["name"] for c in checks}
    base = tomllib.loads(read_base("spec/tla/checks.toml") or "")
    before = {c["name"]: c for c in base.get("check", [])}
    return {c["name"] for c in checks
            if c["name"] not in before or run_inputs(c, read) != run_inputs(before[c["name"]], read_base)}


def read_tree(path: str) -> str | None:
    file = ROOT / path
    return file.read_text(encoding="utf-8") if file.is_file() else None


def read_revision(revision: str):
    """Reads files as they were at a git revision, which must be there."""
    git = ["git", "-C", str(ROOT)]
    commit = subprocess.run([*git, "rev-parse", "--verify", f"{revision}^{{commit}}"],
                            capture_output=True, text=True, check=True).stdout.strip()
    paths = set(subprocess.run([*git, "ls-tree", "-r", "--name-only", "--full-tree", "-z", commit],
                               capture_output=True, text=True, check=True).stdout.split("\0"))

    @functools.cache
    def read(path: str) -> str | None:
        if path not in paths:
            return None
        return subprocess.run([*git, "show", f"{commit}:{path}"], capture_output=True, encoding="utf-8", check=True).stdout

    return read


def changed_since(checks: list[dict], revision: str) -> set[str]:
    """The checks whose inputs differ between a git revision and the working
    tree: all of them if the revision can't be read."""
    try:
        read_base = read_revision(revision)
    except subprocess.CalledProcessError:
        print(f"no revision {revision} here to compare with: every nightly run is made")
        return {c["name"] for c in checks}
    return changed_checks(checks, read_tree, read_base)


def select(checks: list[dict], chosen: str, changed: set[str] = frozenset()) -> list[dict]:
    """The checks of a set, with the nightly ones a change could affect."""
    return [c for c in checks if chosen in ("all", c["set"]) or c["set"] == "nightly" and c["name"] in changed]


def weight(check: dict) -> int:
    """A run's share of a shard, in seconds: its measured time. Without one,
    a third of its limit for a bound or an Apalache run, about what the
    measured ones take of theirs, and two seconds for a script."""
    if "seconds" in check:
        return int(check["seconds"])
    if check.get("parallel") or check["tool"] == "apalache":
        return int(check.get("minutes", 10)) * 20
    return 2


def shards(checks: list[dict], count: int) -> list[list[str]]:
    """The checks split into `count` shards of about equal weight (heaviest
    first, each to the lightest shard so far; ties by name), so the weekly
    run fits parallel jobs. Every check is in exactly one shard."""
    loads, names = [0] * count, [[] for _ in range(count)]
    for check in sorted(checks, key=lambda c: (-weight(c), c["name"])):
        i = loads.index(min(loads))
        loads[i] += weight(check)
        names[i].append(check["name"])
    return names


def split(checks: list[dict], chosen: str, count: int) -> list[list[str]]:
    """A set's runs over the jobs. A pull request's jobs each find the nightly
    runs to add on their own, and one that can't read the base adds them all.
    So a run's job must not depend on which are added: the split is of every
    nightly run, apart from the pr set's so that each is balanced alone."""
    if chosen != "pr":
        return shards(select(checks, chosen), count)
    each = [shards(select(checks, part), count) for part in ("pr", "nightly")]
    return [a + b for a, b in zip(*each)]


def main() -> int:
    # One line a run, as it finishes: a job stopped at its time limit then
    # still shows how far it got.
    sys.stdout.reconfigure(line_buffering=True)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--set", default="pr", choices=("pr", "nightly", "weekly", "all"),
                        help="which runs of checks.toml: pr (default), nightly, weekly or all")
    parser.add_argument("--changed-from", metavar="REV",
                        help="also make the nightly runs whose inputs differ from this git revision's")
    parser.add_argument("--only", action="append", help="run only the named checks")
    parser.add_argument("--workers", default="auto", help="TLC workers for runs marked parallel")
    parser.add_argument("--skip-typecheck", action="store_true")
    parser.add_argument("--shard", default="1/1",
                        help="K/N: run only shard K of N of the selected checks (the type check runs in shard 1)")
    args = parser.parse_args()
    shard, count = (int(x) for x in args.shard.split("/"))
    if not 1 <= shard <= count:
        parser.error(f"--shard {args.shard}: K must be 1 to N")
    table = tomllib.loads((SPEC / "checks.toml").read_text(encoding="utf-8"))
    calibration = tomllib.loads((SPEC / "calibration.toml").read_text(encoding="utf-8"))
    seeds = json.loads(SEEDS.read_text(encoding="utf-8"))
    errors, settings = case_errors(table["check"], variants=table.get("variants", {}))
    errors += calibration_errors(seeds, calibration, table["check"], settings)
    for error in errors:
        print(f"FAIL: calibration.toml: {error}")
    if not errors:
        print(f"ok: calibration.toml maps all {len(seeds)} kept seeds")
    ok = not errors
    if not args.skip_typecheck and shard == 1:
        for module in table["typecheck"]["modules"]:
            ok &= typecheck(module)
    changed = set()
    if args.changed_from:
        changed = changed_since([c for c in table["check"] if c["set"] == "nightly"], args.changed_from)
        print(f"nightly runs that the change since {args.changed_from} can affect: {', '.join(sorted(changed)) or 'none'}")
    selected = ([c for c in table["check"] if c["name"] in args.only] if args.only
                else select(table["check"], args.set, changed))
    jobs = shards(selected, count) if args.only else split(table["check"], args.set, count)
    mine = set(jobs[shard - 1])
    for check in selected:
        if check["name"] in mine:
            ok &= run(check, args.workers)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
