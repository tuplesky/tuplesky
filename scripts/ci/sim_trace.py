#!/usr/bin/env python3
"""Check protocol_sim traces against spec/tla's model (task-d135).

`protocol_sim.rs` writes a trace when `PROTOCOL_SIM_MODEL_TRACE` names a
file: a header line with the run's row, voters, seed and switches, one line
for each transition that changed what the model sees of a voter, and a last
line with the run's fault and heal counters. This script turns a trace into
`TraceRun.tla` (the observations as `TheTrace`) and a TLC configuration for
`TraceCheck.tla`, and runs TLC: the trace is a behaviour of the model when
TLC reports `Unchecked` violated (the last line reached).

    sim_trace.py check TRACE.jsonl [--keep DIR] [--hidden N] [--prefix]

The model's walks over dependencies are unrolled for at most four commands
(`KBound`), so a trace may name at most four: a run shortened with
`PROTOCOL_SIM_SCALE=4,STEPS`. A trace must end with its counters line, so a
cut-off file is not taken for a whole run (`--prefix` checks one anyway,
to debug).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from check_model import tlc_outcome

ROOT = Path(__file__).resolve().parents[2]
SPEC = ROOT / "spec" / "tla"

PHASES = {"PreAccept": 1, "Accept": 2, "Commit": 3}
# The model's unrolled walks (Recovery.tla's KBound).
MAX_COMMANDS = 4
# An acceptance can wait for its batch only at a voter that crashes within
# this many simulator steps: a batch is durable long before the voter's next
# crash otherwise, and each acceptance that may wait multiplies the search.
PENDING_STEPS = int(os.environ.get("SIM_TRACE_PENDING_STEPS", "20"))


class Unsupported(Exception):
    """A trace this checker does not take."""


class Trace:
    """A parsed trace: the header, the observations in order, the counters."""

    def __init__(self, path: Path):
        lines = path.read_text().splitlines()
        self.head = json.loads(lines[0])
        # Commands are numbered in identity order, the order the code
        # chains re-proposals in (a BTreeMap over `CommandId`).
        seen: set[str] = set()
        for raw in lines[1:]:
            line = json.loads(raw)
            for view in line.get("n", {}).values():
                seen.update(view["x"])
                for c, _phase, deps, _payload in view["r"]:
                    seen.add(c)
                    seen.update(deps)
        self.ids: dict[str, int] = {c: i + 1 for i, c in enumerate(sorted(seen))}
        self.n = int(self.head["voters"])
        self.end = None
        self.ends = 0
        self.restarts = 0
        # Each voter's restarts by each line: a crash is spent at its own
        # boot, the line the restart wrote, as the voter is down between
        # (Astra on #441, round 2).
        crashed = [0] * self.n
        down = [0] * self.n
        last_line = None
        self.crashes = [tuple(crashed)]
        # The voters down on each line: crashed before it, not booted yet.
        self.down = [()]
        # Each crash: after which line (counted from 1), whose, and its
        # simulator step.
        self.crash_lines: list[tuple[int, int, int]] = []
        self.max_ballot = 0
        empty = {"p": 0, "y": 0, "x": (), "d": 0, "r": frozenset()}
        state = [dict(empty) for _ in range(self.n)]
        self.obs = [self.freeze(state)]
        self.events = ["init"]
        for raw in lines[1:]:
            line = json.loads(raw)
            if "end" in line:
                self.end = line["end"]
                self.ends += 1
                continue
            if self.ends:
                raise Unsupported("a line after the counters")
            v, _, what = line["e"].partition(" ")
            if what == "crash":
                down[int(v)] += 1
                self.crash_lines.append((len(self.obs), int(v), int(line["s"])))
                continue
            if what == "boot":
                v = int(v)
                if not down[v]:
                    raise Unsupported(f"step {line['s']}: voter {v} boots with no crash")
                down[v] -= 1
                crashed[v] += 1
                if last_line == (line["s"], v):
                    # The boot changed what the model sees: its line is the
                    # restart's.
                    self.crashes[-1] = tuple(crashed)
                    self.down[-1] = tuple(u for u in range(self.n) if down[u])
                else:
                    # It changed nothing: a line of its own, as it was.
                    self.line(self.obs[-1], line, crashed, down)
                last_line = None
                continue
            for node, view in line["n"].items():
                state[int(node)] = self.view(view)
            frozen = self.freeze(state)
            if frozen != self.obs[-1]:
                self.line(frozen, line, crashed, down)
                last_line = (line["s"], int(v)) if what.startswith("Boot") else None
        # A voter down at the end restarted in no line: nothing to spend.
        self.restarts = sum(self.crashes[-1])

    def line(self, obs: tuple, line: dict, crashed: list[int], down: list[int]) -> None:
        """A line: its observation, its event, each voter's restarts by
        it, and the voters down on it."""
        self.obs.append(obs)
        self.events.append(f'{line["s"]} {line["e"]}')
        self.crashes.append(tuple(crashed))
        self.down.append(tuple(u for u in range(self.n) if down[u]))

    def step(self, i: int) -> int:
        """The simulator step of line i (0: the start)."""
        return 0 if i == 0 else int(self.events[i].split(" ", 1)[0])

    def cmd(self, c: str) -> int:
        return self.ids[c]

    def ballot(self, b: list[int]) -> int:
        number, leader = b
        mapped = number * self.n + leader
        if mapped % self.n != leader:
            raise ValueError(f"ballot {b} does not map")
        self.max_ballot = max(self.max_ballot, mapped)
        return mapped

    def view(self, v: dict) -> dict:
        records = []
        for c, phase, deps, _payload in v["r"]:
            if phase not in PHASES:
                continue  # a placeholder: known by identity only
            records.append((self.cmd(c), PHASES[phase], frozenset(self.cmd(d) for d in deps)))
        return {
            "p": self.ballot(v["p"]),
            "y": self.ballot(v["y"]),
            "x": tuple(self.cmd(c) for c in v["x"]),
            "d": int(v["d"]),
            "r": frozenset(records),
        }

    @staticmethod
    def freeze(state: list[dict]) -> tuple:
        return tuple((s["p"], s["y"], s["x"], s["d"], s["r"]) for s in state)


def tla_set(items) -> str:
    return "{" + ", ".join(items) + "}"


def tla_obs(obs: tuple) -> str:
    voters = []
    for i, (p, y, x, d, r) in enumerate(obs):
        recs = tla_set(
            f"<<{c}, {ph}, {tla_set(str(d) for d in sorted(deps))}>>" for c, ph, deps in sorted(r, key=lambda t: t[0])
        )
        seq = "<<" + ", ".join(str(c) for c in x) + ">>"
        voters.append(f"{i} :> [p |-> {p}, y |-> {y}, x |-> {seq}, d |-> {d}, r |-> {recs}]")
    return "(" + " @@ ".join(voters) + ")"


def tla_counts(counts: tuple) -> str:
    return "(" + " @@ ".join(f"{v} :> {n}" for v, n in enumerate(counts)) + ")"


def steps(trace: Trace, hidden: int) -> list[str]:
    """For each line but the last, the voters the next line changes, the
    commands it changes there, the ballots those voters are at, and each
    voter's crashes up to the next line."""
    out = []
    for i, (old, new) in enumerate(zip(trace.obs, trace.obs[1:])):
        # Each restart the run took here is one more step.
        restarts = sum(trace.crashes[i + 1]) - sum(trace.crashes[i])
        voters, cmds, ballots = set(), set(), set()
        moved = 0
        for v, (a, b) in enumerate(zip(old, new)):
            if a == b:
                continue
            voters.add(v)
            ballots.update((a[0], a[1], b[0], b[1]))
            recs_a = {c: (ph, deps) for c, ph, deps in a[4]}
            recs_b = {c: (ph, deps) for c, ph, deps in b[4]}
            changed = {c for c in recs_a.keys() | recs_b.keys() if recs_a.get(c) != recs_b.get(c)}
            cmds.update(changed)
            moved += len(changed) + len(set(a[2]) ^ set(b[2]))
            cmds.update(set(a[2]) ^ set(b[2]))
            # A crash can take back executions and put others in their place.
            k = 0
            while k < min(len(a[2]), len(b[2])) and a[2][k] == b[2][k]:
                k += 1
            cmds.update(a[2][k:])
            cmds.update(b[2][k:])
        out.append(
            f"[v |-> {tla_set(map(str, sorted(voters)))}, c |-> {tla_set(map(str, sorted(cmds)))}, "
            f"b |-> {tla_set(map(str, sorted(ballots)))}, h |-> {min(moved + 2, hidden) + restarts}, "
            f"r |-> {tla_counts(trace.crashes[i + 1])}, d |-> {tla_set(map(str, trace.down[i]))}, "
            f"s |-> {tla_counts(trace.crashes[i])}, "
            f"k |-> {tla_set(str(v) for v in sorted({v for at, v, s in trace.crash_lines if at > i and s - trace.step(i + 1) <= PENDING_STEPS}))}]"
        )
    return out


def write_run(trace: Trace, work: Path, hidden: int) -> None:
    body = ",\n    ".join(tla_obs(o) for o in trace.obs)
    zero = tla_counts((0,) * trace.n)
    moves = ",\n    ".join(steps(trace, hidden)) or (
        f"[v |-> {{}}, c |-> {{}}, b |-> {{}}, h |-> 0, r |-> {zero}, d |-> {{}}, s |-> {zero}, k |-> {{}}]")
    (work / "TraceRun.tla").write_text(
        "------------------------------- MODULE TraceRun -------------------------------\n"
        "EXTENDS TraceCheck\n\n"
        f"TheTrace ==\n  << {body} >>\n\n"
        f"TheSteps ==\n  << {moves} >>\n"
        "================================================================================\n"
    )
    k = max(len(trace.ids), 1)
    head = trace.head
    (work / "TraceRun.cfg").write_text(
        "CONSTANTS\n"
        f"    N = {trace.n}\n"
        f"    K = {k}\n"
        f"    MaxBallot = {max(trace.max_ballot, 1)}\n"
        f"    Window = {int(head.get('capacity', 32))}\n"
        f"    MaxRestarts = {trace.restarts}\n"
        "    CommitLinkCheck = TRUE\n"
        f"    DecideNothing = {'TRUE' if head.get('decide_nothing') else 'FALSE'}\n"
        f"    CatchUp = {'TRUE' if head.get('catch_up', True) else 'FALSE'}\n"
        "    RefusedCampaigns = FALSE\n"
        "    InstallerRule = TRUE\n"
        "    OwnLabel = FALSE\n"
        "    CodeTails = TRUE\n"
        "    FixesOff = {}\n"
        f'    Env = {{"fast", "bag", "storage", "payload"{', "early"' if head.get("early") else ""}}}\n'
        "    Trace <- TheTrace\n"
        "    Pends <- TracePends\n"
        "    Steps <- TheSteps\n"
        "INIT TraceInit\n"
        "NEXT TraceNext\n"
        "VIEW TraceView\n"
        "INVARIANT Unchecked\n"
        "CONSTRAINT Furthest\n"
    )


def run_tlc(work: Path, minutes: int, run: str = "TraceRun") -> tuple[str, bool]:
    """TLC's output on the module ``run``, and whether it ended within the limit."""
    log = work / "tlc.log"
    with log.open("w") as out:
        proc = subprocess.Popen(
            ["tlc", "-workers", "auto", "-deadlock", "-cleanup", "-config", f"{run}.cfg", f"{run}.tla"],
            cwd=work,
            stdout=out,
            stderr=subprocess.STDOUT,
        )
        try:
            proc.wait(timeout=minutes * 60)
            ended = True
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            ended = False
    return log.read_text(), ended


def check(
    path: Path, keep: Path | None, hidden: int, minutes: int, explain: int | None = None, prefix: bool = False
) -> str:
    """The check's outcome: "behaviour" (the trace is one), "refused" (TLC
    found it is not), "timeout", "error" (TLC failed), "unsupported" (not
    checked), or "explained" (`explain`)."""
    try:
        trace = Trace(path)
        if trace.ends != 1 and not prefix:
            raise Unsupported("no counters line: the run did not end" if not trace.ends else "two counters lines")
        if len(trace.ids) > MAX_COMMANDS:
            raise Unsupported(f"{len(trace.ids)} commands, more than the model's {MAX_COMMANDS}")
        if explain is not None and not 1 <= explain <= len(trace.obs):
            raise Unsupported(f"--explain {explain}: the trace has lines 1 to {len(trace.obs)}")
    except Unsupported as e:
        print(f"FAIL: {path.name}: not checked: {e}")
        return "unsupported"
    with tempfile.TemporaryDirectory(prefix="sim-trace-") as tmp:
        work = Path(keep) if keep else Path(tmp)
        work.mkdir(parents=True, exist_ok=True)
        for f in SPEC.glob("*.tla"):
            shutil.copy(f, work)
        write_run(trace, work, hidden)
        if explain is not None:
            # A behaviour reaching line `explain`, printed in full.
            run = (work / "TraceRun.tla").read_text()
            run = run.replace("\n=====", f"\nExplain == ti < {explain}\n=====", 1)
            (work / "TraceRun.tla").write_text(run)
            cfg = (work / "TraceRun.cfg").read_text().replace("INVARIANT Unchecked", "INVARIANT Explain")
            (work / "TraceRun.cfg").write_text(cfg.replace("CONSTRAINT Furthest\n", ""))
        started = time.monotonic()
        text, ended = run_tlc(work, minutes)
    secs = time.monotonic() - started
    if explain is not None:
        sys.stdout.write(text)
        outcome = tlc_outcome(text) if ended else "timeout"
        if outcome == "violates:Explain":
            return "explained"
        print(f"FAIL: {path.name}: no behaviour reaching line {explain} ({outcome})")
        return "refused" if outcome == "holds" else "timeout" if outcome == "timeout" else "error"
    reached = [int(m) for m in re.findall(r'<<"reached", (\d+)>>', text)]
    furthest = max(reached, default=1)
    total = len(trace.obs)
    what = f"{total} lines, {len(trace.ids)} commands, ballots to {trace.max_ballot}, {trace.restarts} restarts"
    outcome = tlc_outcome(text) if ended else "timeout"
    if outcome == "violates:Unchecked":
        print(f"ok: {path.name}: a behaviour of the model ({what}), {secs:.0f} s")
        return "behaviour"
    if outcome in ("holds", "timeout"):
        nxt = trace.events[furthest] if furthest < total else "end"
        why = "refused" if ended else f"no outcome within {minutes} min, furthest"
        print(f"FAIL: {path.name}: {why} after line {furthest} of {total} ({what}); next: {nxt}, {secs:.0f} s")
        print(f"  line {furthest}: {tla_obs(trace.obs[furthest - 1])}")
        if furthest < total:
            print(f"  line {furthest + 1}: {tla_obs(trace.obs[furthest])}")
        return "refused" if ended else "timeout"
    print(f"FAIL: {path.name}: TLC error ({what})")
    sys.stdout.write(text[-4000:])
    return "error"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check")
    c.add_argument("traces", nargs="+", type=Path)
    c.add_argument("--keep", type=Path)
    c.add_argument("--hidden", type=int, default=8, help="most steps between two lines")
    c.add_argument("--minutes", type=int, default=20)
    c.add_argument("--explain", type=int, help="print a behaviour reaching this line")
    c.add_argument("--prefix", action="store_true", help="check a trace with no counters line (debugging)")
    args = parser.parse_args()
    done = [check(t, args.keep, args.hidden, args.minutes, args.explain, args.prefix) for t in args.traces]
    ok = all(d in ("behaviour", "explained") for d in done)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
