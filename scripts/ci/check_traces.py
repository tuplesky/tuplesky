#!/usr/bin/env python3
"""Check a simulator's traces against its TLA+ model (task-d135, task-d184).

``--sim protocol`` (the default) is protocol_sim, as the text below says.
``--sim frame`` is frame_sim (TIP-0003), whose table is
``spec/tla/frame-traces.toml``: its traces are of eight commands, at three and
five voters, and ``frame_trace.py`` replays them.

For each row ``spec/tla/traces.toml`` lists, runs protocol_sim's row on each
seed the chosen set names, shortened to four commands and the row's steps
(``PROTOCOL_SIM_SCALE``), with ``PROTOCOL_SIM_MODEL_TRACE`` writing its trace,
and has ``sim_trace.py`` replay the trace on the model. A trace passes when
it is a behaviour of the model, its run healed, and each counter the row
names in ``fired`` is above zero as the faults stopped (the end line's
``faults``, before healing restarts every node): the row's faults happened in
the run the model accepted.

Then each guard removal (``[[mutant]]``): its ``old`` text, which must occur
once in its file, becomes ``new`` while protocol_sim runs the mutant's row
and seed, and the checker must refuse the trace. The file is put back after. The same run
without the change is checked first, and must be a behaviour: else its refusal
would show nothing of the change.

Prints one line per trace and exits non-zero if any fails. Needs ``cargo``
and ``tlc`` (``install_tools.py --models``) on PATH.
"""
from __future__ import annotations

import argparse
import contextlib
import dataclasses
import io
import os
import re
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import frame_trace  # noqa: E402
import sim_trace  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
TABLE = ROOT / "spec" / "tla" / "traces.toml"
FRAME_TABLE = ROOT / "spec" / "tla" / "frame-traces.toml"
SETS = ("pr", "weekly")


@dataclasses.dataclass(frozen=True)
class Sim:
    """A simulator: its table, its test and the prefix of its settings, the
    commands and voters of its traces, and what replays one."""

    table: Path
    test: str
    prefix: str
    commands: int
    voters: tuple[int, ...]
    replay: object


SIMS = {
    "protocol": Sim(TABLE, "protocol_sim", "PROTOCOL_SIM", 4, (3,), sim_trace),
    "frame": Sim(FRAME_TABLE, "frame_sim", "FRAME_SIM", 8, (3, 5), frame_trace),
}


def parse_stats(text: object) -> dict[str, int]:
    """Every whole number in the simulator's `Stats` as Rust prints it."""
    return {name: int(value) for name, value in re.findall(r"\b(\w+): (\d+)\b", str(text or ""))}


def fault_counters(end: dict) -> dict[str, int]:
    """The counters as the faults stopped (``faults``, the same `Stats`):
    healing restarts every node, so a crash or a campaign counted at the end
    can be healing's alone (Astra on #456). None without that field."""
    return parse_stats(end.get("faults"))


def quiet(row: dict, seen: dict[str, int]) -> list[str]:
    """The counters of ``fired`` that were not above zero in ``seen``, the
    counters as the faults stopped."""
    return [c for c in row["fired"] if seen.get(c, 0) <= 0]


def table_errors(table: dict) -> list[str]:
    """What is wrong with the table: each row once, with its steps, seeds for
    each set and counters; each mutant with its edit, row and seed."""
    errors, seen = [], set()
    for row in table.get("row", []):
        n = row.get("row")
        if n in seen:
            errors.append(f"row {n} is listed twice")
        seen.add(n)
        if not isinstance(row.get("steps"), int) or row["steps"] <= 0:
            errors.append(f"row {n}: steps must be a positive whole number")
        for s in SETS:
            if not row.get(s) or not all(isinstance(x, int) for x in row[s]):
                errors.append(f"row {n}: {s} must name at least one seed")
        if set(row.get("pr", [])) - set(row.get("weekly", [])):
            errors.append(f"row {n}: every pr seed must be a weekly seed too")
        if not row.get("fired"):
            errors.append(f"row {n}: fired must name the counters that show its faults")
    for m in table.get("mutant", []):
        for key in ("name", "what", "file", "old", "new", "row", "steps", "seed"):
            if key not in m:
                errors.append(f"mutant {m.get('name', '?')}: no {key}")
        if m.get("old") == m.get("new"):
            errors.append(f"mutant {m.get('name', '?')}: old and new are the same")
    # A mutant's edit is checked here, in a second, rather than at the end
    # of the last shard (Gemini on #456).
    names = [m.get("name") for m in table.get("mutant", [])]
    for name in sorted({n for n in names if names.count(n) > 1}, key=str):
        errors.append(f"mutant {name} is listed twice")
    for m in table.get("mutant", []):
        if not isinstance(m.get("file"), str) or not isinstance(m.get("old"), str):
            continue
        path = ROOT / m["file"]
        if not path.is_file():
            errors.append(f"mutant {m.get('name', '?')}: no file {m['file']}")
            continue
        count = path.read_text(encoding="utf-8").count(m["old"])
        if count != 1:
            errors.append(f"mutant {m.get('name', '?')}: its text occurs {count} times in {m['file']}, not once")
    return errors


def units(table: dict, which: str, only: list[int] | None, voters: tuple[int, ...] = (3,)) -> list[tuple[dict, int, int]]:
    """Each row, seed and number of voters the set checks, in row order."""
    return [
        (row, seed, n)
        for row in table["row"] if not only or row["row"] in only
        for seed in row[which] for n in voters
    ]


def parse_shard(shard: str) -> tuple[int, int]:
    """``K/N`` as the numbers K and N, with 1 <= K <= N."""
    k, n = (int(x) for x in shard.split("/"))
    if not 1 <= k <= n:
        raise ValueError(f"--shard {shard}: K must be 1 to N")
    return k, n


def shard_of(items: list, shard: str) -> list:
    """Shard K of N (``K/N``): every N-th item from the K-th on."""
    k, n = parse_shard(shard)
    return items[k - 1::n]


def simulate(sim: Sim, row: int, voters: int, seed: int, steps: int, out: Path) -> str | None:
    """Run the row on the seed and write its trace to ``out``; the error, if
    the run failed."""
    env = dict(os.environ)
    env.update({
        f"{sim.prefix}_SCALE": f"{sim.commands},{steps}",
        f"{sim.prefix}_ONE": f"{row},{voters},{seed}",
        f"{sim.prefix}_MODEL_TRACE": str(out),
    })
    run = subprocess.run(
        ["cargo", "test", "-q", "--locked", "-p", "coord-consensus", "--test", sim.test, "one_seed_from_the_environment"],
        cwd=ROOT, env=env, capture_output=True, text=True,
    )
    if run.returncode != 0:
        return (run.stdout + run.stderr)[-2000:]
    return None


def replay(sim: Sim, out: Path, minutes: int, prefix: bool = False) -> tuple[str, str]:
    """The checker's outcome for the trace, and what it printed (shown only
    when the outcome is not the one wanted)."""
    said = io.StringIO()
    with contextlib.redirect_stdout(said):
        if sim.replay is sim_trace:
            outcome = sim_trace.check(out, None, 8, minutes, prefix=prefix)
        else:
            outcome = sim.replay.check(out, None, minutes, prefix=prefix)
    return outcome, said.getvalue()


def check_row(sim: Sim, row: dict, seed: int, voters: int, minutes: int, work: Path) -> bool:
    started = time.monotonic()
    name = f"row {row['row']} seed {seed}" + (f" at {voters} voters" if len(sim.voters) > 1 else "")
    out = work / f"s{row['row']}-v{voters}-s{seed}.jsonl"
    failed = simulate(sim, row["row"], voters, seed, row["steps"], out)
    if failed:
        print(f"FAIL: {name}: the simulator failed\n{failed}", flush=True)
        return False
    # A run that did not heal, or whose faults did not fire, fails before
    # the search, in seconds (Gemini on #456).
    end = sim.replay.Trace(out).end or {}
    seen = fault_counters(end)
    silent = quiet(row, seen)
    shown = ", ".join(f"{c} {seen.get(c, 0)}" for c in row["fired"])
    if not end.get("healed"):
        print(f"FAIL: {name}: the run did not heal ({time.monotonic() - started:.0f} s)", flush=True)
        return False
    if silent:
        print(f"FAIL: {name}: its faults did not fire ({shown}) ({time.monotonic() - started:.0f} s)", flush=True)
        return False
    outcome, said = replay(sim, out, minutes)
    took = time.monotonic() - started
    if outcome != "behaviour":
        # Only a search that ended without the trace refuses it; a timeout
        # or a TLC error settles nothing (Astra on #456, round 6).
        verdict = {
            "refused": "refused, not a behaviour of the model",
            "timeout": "timeout, inconclusive",
        }.get(outcome, f"{outcome}, inconclusive")
        print(f"FAIL: {name}: {verdict} ({took:.0f} s)\n{said}", flush=True)
        return False
    print(f"ok: {name}: a behaviour of the model, healed, {shown} ({took:.0f} s)", flush=True)
    return True


def check_mutant(sim: Sim, mutant: dict, minutes: int, work: Path, sound: set[tuple]) -> bool:
    """``sound`` has the runs that are behaviours without a change."""
    started = time.monotonic()
    path = ROOT / mutant["file"]
    text = path.read_text(encoding="utf-8")
    count = text.count(mutant["old"])
    if count != 1:
        print(f"FAIL: mutant {mutant['name']}: its text occurs {count} times in {mutant['file']}, not once", flush=True)
        return False
    voters = mutant.get("voters", 3)
    run = (mutant["row"], voters, mutant["seed"], mutant["steps"])
    out = work / f"mutant-{mutant['name']}.jsonl"
    if run not in sound:
        failed = simulate(sim, *run, out)
        outcome, said = ("the simulator failed", failed) if failed else replay(sim, out, minutes)
        if outcome != "behaviour":
            print(f"FAIL: mutant {mutant['name']}: without the change: {outcome}\n{said}", flush=True)
            return False
        sound.add(run)
        out.unlink()
    try:
        path.write_text(text.replace(mutant["old"], mutant["new"]), encoding="utf-8")
        failed = simulate(sim, *run, out)
    finally:
        path.write_text(text, encoding="utf-8")
    took = time.monotonic() - started
    if not out.exists():
        print(f"FAIL: mutant {mutant['name']}: no trace written ({took:.0f} s)\n{failed or ''}", flush=True)
        return False
    # A run the mutant broke can stop before its counters: its lines so far
    # are what the checker must refuse.
    outcome, said = replay(sim, out, minutes, prefix=failed is not None)
    took = time.monotonic() - started
    if outcome != "refused":
        print(f"FAIL: mutant {mutant['name']}: {outcome}, but the checker must refuse it ({took:.0f} s)\n{said}", flush=True)
        return False
    where = next((line.strip() for line in said.splitlines() if "refused after" in line), "refused")
    print(f"ok: mutant {mutant['name']}: {mutant['what']}: {where[where.find('refused'):]} ({took:.0f} s)", flush=True)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sim", default="protocol", choices=sorted(SIMS), help="whose traces: protocol_sim's (default) or frame_sim's")
    parser.add_argument("--set", default="pr", choices=SETS, help="which seeds of the table: pr (default) or weekly")
    parser.add_argument("--only", action="append", type=int, help="check only these rows (and no mutant)")
    parser.add_argument("--minutes", type=int, default=30, help="most minutes TLC takes on one trace (CI runs about 2.5 times slower than a laptop)")
    parser.add_argument("--no-mutants", action="store_true")
    parser.add_argument("--shard", default="1/1", help="K/N: check every N-th trace from the K-th; shard N runs the mutants")
    args = parser.parse_args()
    sim = SIMS[args.sim]
    table = tomllib.loads(sim.table.read_text(encoding="utf-8"))
    errors = table_errors(table)
    for e in errors:
        print(f"FAIL: {sim.table.name}: {e}")
    if errors:
        return 1
    k, n = parse_shard(args.shard)
    ok = True
    with tempfile.TemporaryDirectory(prefix="sim-traces-") as tmp:
        work = Path(tmp)
        for row, seed, voters in shard_of(units(table, args.set, args.only, sim.voters), args.shard):
            ok &= check_row(sim, row, seed, voters, args.minutes, work)
        if not args.only and not args.no_mutants and k == n:
            sound: set[tuple] = set()
            for mutant in table.get("mutant", []):
                ok &= check_mutant(sim, mutant, args.minutes, work, sound)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
