#!/usr/bin/env python3
"""Run the Kani harnesses (proofs/kani.md, task-d136).

In order, stopping at nothing and failing if anything failed:

* ``harnesses``: every harness of the crates that ``proofs/kani.toml`` names
  succeeds, and each is one that a mutant there must make fail.
* ``mutants``: each change that ``proofs/kani.toml`` lists, made to a copy of
  the workspace, makes every harness the entry names fail on a check of its
  own: running out of time, or out of the harness's loop bound, is no answer.

The tools come from tools/manifest.toml (``install_tools.py --kani``), with
the Rust toolchain its ``kani`` entry names installed by rustup.
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from queue import Queue

ROOT = Path(__file__).resolve().parents[2]
STEPS = ("harnesses", "mutants")

# What the harnesses leave out (proofs/kani.md): the crates forbid unsafe
# code, so memory safety is the compiler's, and a mutant shows that an
# assertion is reached.
FLAGS = (
    "-Z", "stubbing", "-Z", "unstable-options",
    "--no-memory-safety-checks", "--no-assertion-reach-checks",
    "--output-format", "terse",
)

# Reading what Kani says.

LINE = re.compile(r"(?:Thread (?P<thread>\d+): ?)?(?P<said>.*)")


def verdicts(log: str) -> dict[str, dict]:
    """Each harness of a log and what came of it: ``ok``, the ``checks`` that
    failed (without the loops' bounds) and its ``seconds``. With more than
    one job, a line that names a thread starts what is said of its harness."""
    found, running, current = {}, {}, "0"
    for line in log.splitlines():
        match = LINE.fullmatch(line)
        said, current = match["said"], match["thread"] or current
        if checking := re.fullmatch(r"Checking harness (\S+?)\.\.\.", said):
            running[current] = checking[1]
            found[checking[1]] = {"ok": False, "checks": [], "seconds": None}
            continue
        result = found.get(running.get(current))
        if result is None:
            continue
        if check := re.fullmatch(r"Failed Checks: (.*)", said):
            if not check[1].startswith("unwinding assertion"):
                result["checks"].append(check[1])
        elif said.startswith("VERIFICATION:- "):
            result["ok"] = said.startswith("VERIFICATION:- SUCCESSFUL")
        elif seconds := re.fullmatch(r"Verification Time: ([\d.]+)s", said):
            result["seconds"] = float(seconds[1])
    return found


# Running Kani.


def kani_environment(root: Path) -> tuple[Path, dict[str, str]]:
    """The driver, and the environment it runs in: its own toolchain, which
    it looks for beside itself, and no flags of the workspace's jobs."""
    tools = tomllib.loads((root / "tools" / "manifest.toml").read_text(encoding="utf-8"))
    toolchain = next(t for t in tools["tool"] if t["name"] == "kani")["toolchain"]
    command = shutil.which("cargo-kani")
    if command is None:
        raise SystemExit("cargo-kani is not installed: python3 scripts/ci/install_tools.py --kani")
    home = Path(command).resolve().parents[1]
    built_for = (home / "rust-toolchain-version").read_text(encoding="utf-8").strip()
    if not built_for.startswith(toolchain):
        raise SystemExit(f"this Kani is built for Rust {built_for}, not tools/manifest.toml's {toolchain}")
    rustc = subprocess.run(["rustup", "which", "--toolchain", toolchain, "rustc"], capture_output=True, text=True, check=False)
    if rustc.returncode != 0:
        raise SystemExit(f"Kani's Rust toolchain is not installed: rustup toolchain install {toolchain}\n{rustc.stderr}")
    link = home / "toolchain"
    if not link.exists():
        link.unlink(missing_ok=True)
        link.symlink_to(Path(rustc.stdout.strip()).parents[1])
    environment = dict(os.environ, RUSTUP_TOOLCHAIN=toolchain, PATH=f"{home / 'bin'}:{os.environ['PATH']}")
    for flags in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS"):
        environment.pop(flags, None)
    return Path(command), environment


def jobs_for(need: float, cores: int, memory: float) -> int:
    """How many harnesses may run at a time, each on a core and with ``need``
    GB of the ``memory``: one that runs out of it is killed."""
    return max(1, min(cores, int(memory // need)))


def memory_gb() -> float:
    return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1e9


class Kani:
    """Kani on ``cores`` and ``memory`` GB, for crates that need so many GB
    a harness."""

    def __init__(self, root: Path, needs: dict[str, float], cores: int, memory: float, timeout: int):
        self.command, self.environment = kani_environment(root)
        self.needs, self.cores, self.memory, self.timeout = needs, cores, memory, timeout

    def run(self, workspace: Path, crate: str, target: Path, only: list[str]) -> tuple[dict[str, dict], str]:
        """What comes of the crate's harnesses, or of those named."""
        argv = [str(self.command), "-p", crate, *FLAGS,
                "-j", str(jobs_for(self.needs[crate], self.cores, self.memory)),
                "--harness-timeout", f"{self.timeout}s", "--target-dir", str(target)]
        if only:
            argv += ["--exact", *(arg for name in only for arg in ("--harness", name))]
        out = subprocess.run(argv, cwd=workspace, env=self.environment, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True, check=False)
        return verdicts(out.stdout), out.stdout


def tail(log: str) -> str:
    return "\n".join(log.splitlines()[-60:])


def harness_errors(kani: Kani, root: Path, target: Path, config: dict) -> list[str]:
    errors = []
    expected = {(m["crate"], name) for m in config["mutant"] for name in m["fails"]}
    for crate in config["crates"]:
        started = time.monotonic()
        results, log = kani.run(root, crate, target, [])
        spent = time.monotonic() - started
        if not results:
            errors.append(f"{crate}: Kani ran no harness:\n{tail(log)}")
            continue
        for name, result in sorted(results.items(), key=lambda r: -(r[1]["seconds"] or kani.timeout)):
            seconds = "no answer" if result["seconds"] is None else f"{result['seconds']:.1f} s"
            print(f"  {seconds:>9}  {name}{'' if result['ok'] else '  FAILED'}", flush=True)
            if not result["ok"]:
                errors.append(f"{crate}: {name} fails: {'; '.join(result['checks']) or 'no answer in the time or the loops it has'}")
            if (crate, name) not in expected:
                errors.append(f"{crate}: no mutant in proofs/kani.toml shows that {name} can fail")
        for name in sorted(name for of, name in expected if of == crate and name not in results):
            errors.append(f"proofs/kani.toml: {crate} has no harness {name}")
        print(f"{crate}: {sum(r['ok'] for r in results.values())} of {len(results)} harnesses hold in {spent:.0f} s", flush=True)
    return errors


# Mutants.


def copy_workspace(root: Path, to: Path) -> None:
    """A copy of what cargo reads: the workspace's files and its members."""
    members = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]["members"]
    for name in ("Cargo.toml", "Cargo.lock", ".cargo", *sorted({m.split("/")[0] for m in members})):
        source = root / name
        if source.is_dir():
            shutil.copytree(source, to / name, ignore=shutil.ignore_patterns("target", "node_modules"))
        elif source.exists():
            shutil.copy2(source, to / name)


def mutate(files: dict[str, str], mutant: dict) -> dict[str, str]:
    """The files the mutant changes, changed; each ``old`` must occur once."""
    changed = {}
    for edit in mutant["edit"]:
        text = changed.get(edit["file"], files[edit["file"]])
        count = text.count(edit["old"])
        if count != 1:
            raise ValueError(f"mutant {mutant['name']}: {edit['old']!r} occurs {count} times in {edit['file']}, not once")
        changed[edit["file"]] = text.replace(edit["old"], edit["new"])
    return changed


def mutant_error(kani: Kani, workspace: Path, target: Path, mutant: dict) -> list[str]:
    """What is wrong with how the harnesses take the mutant, made to the
    copy at ``workspace`` and undone."""
    files = {e["file"]: (workspace / e["file"]).read_text(encoding="utf-8") for e in mutant["edit"]}
    try:
        changed = mutate(files, mutant)
    except ValueError as error:
        return [str(error)]
    for file, text in changed.items():
        (workspace / file).write_text(text, encoding="utf-8")
    started = time.monotonic()
    results, log = kani.run(workspace, mutant["crate"], target, mutant["fails"])
    for file, text in files.items():
        (workspace / file).write_text(text, encoding="utf-8")
    if not results:
        return [f"mutant {mutant['name']}: Kani ran no harness, so it says nothing:\n{tail(log)}"]
    errors = []
    for name in mutant["fails"]:
        if name not in results or not results[name]["checks"]:
            holds = name in results and results[name]["ok"]
            errors.append(f"mutant {mutant['name']} is not caught: {name} {'still holds' if holds else 'gives no answer'}")
    caught = len(mutant["fails"]) - len(errors)
    print(f"mutant {mutant['name']}: {caught} of {len(mutant['fails'])} harnesses catch it, in {time.monotonic() - started:.0f} s", flush=True)
    return errors


def mutant_errors(kani: Kani, root: Path, target: Path, mutants: list[dict]) -> list[str]:
    """Two mutants at a time, each worker with a copy of its own: most have
    a harness or two."""
    workers = min(2, kani.cores, jobs_for(max(kani.needs.values()), kani.cores, kani.memory))
    each = Kani(root, kani.needs, kani.cores // workers, kani.memory / workers, kani.timeout)
    with tempfile.TemporaryDirectory() as tmp, ThreadPoolExecutor(workers) as pool:
        free = Queue()
        for worker in range(workers):
            workspace = Path(tmp) / str(worker)
            workspace.mkdir()
            copy_workspace(root, workspace)
            free.put((workspace, target / str(worker)))

        def run(mutant: dict) -> list[str]:
            workspace, mine = free.get()
            try:
                return mutant_error(each, workspace, mine, mutant)
            finally:
                free.put((workspace, mine))

        return [error for errors in pool.map(run, mutants) for error in errors]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("steps", nargs="*", metavar="step", help=f"{', '.join(STEPS)} (default: both)")
    parser.add_argument("--only", action="append", help="mutant name(s) to run; default all")
    parser.add_argument("--jobs", type=int, default=os.cpu_count() or 2, help="the most harnesses at a time; the machine's memory may allow fewer")
    parser.add_argument("--timeout", type=int, default=600, help="seconds a harness may take")
    args = parser.parse_args()
    steps = args.steps or list(STEPS)
    if unknown := set(steps) - set(STEPS):
        parser.error(f"no step {', '.join(sorted(unknown))}")
    config = tomllib.loads((ROOT / "proofs" / "kani.toml").read_text(encoding="utf-8"))
    mutants = [m for m in config["mutant"] if not args.only or m["name"] in args.only]
    kani = Kani(ROOT, config["crates"], args.jobs, memory_gb(), args.timeout)
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")) / "kani"
    errors = []
    for step in steps:
        if step == "harnesses":
            found = harness_errors(kani, ROOT, target, config)
        else:
            found = mutant_errors(kani, ROOT, target / "mutants", mutants)
        print(f"{step}: {'failed' if found else 'ok'}", flush=True)
        errors += found
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
