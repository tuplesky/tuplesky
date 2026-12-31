#!/usr/bin/env python3
"""Check the frame simulator's traces against spec/tla/FrameLog.tla (TIP-0003).

`crates/coord-consensus/tests/frame_sim.rs` writes a trace when
`FRAME_SIM_MODEL_TRACE` names a file: a header with the run's row, voters and
seed, one line for each step of a voter that changed what the model has of it
or said something, and a last line with the run's counters. This turns a trace
into `FrameTraceRun.tla` and a TLC configuration for `FrameTrace.tla`, and runs
TLC: the trace is a behaviour of the model when TLC reports `Unchecked`
violated (the last line reached).

    frame_trace.py check TRACE.jsonl [--keep DIR] [--minutes N] [--prefix]

A trace must end with its counters line, so that a cut-off file is not taken for
a whole run (`--prefix` checks one anyway: a run that a mutant stopped).
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import sys
import tempfile
import time
from pathlib import Path

from check_model import tlc_outcome
from sim_trace import SPEC, Unsupported, run_tlc

START = {"p": 0, "y": 0, "a": [], "d": 0, "t": [], "c": 0}


class Trace:
    """A parsed trace: the header, the lines in order, the counters."""

    def __init__(self, path: Path):
        lines = [json.loads(raw) for raw in path.read_text().splitlines()]
        if not lines or lines[0].get("model") != "FrameLog":
            raise Unsupported("not a trace for FrameLog")
        self.head, *rest = lines
        self.n = int(self.head["voters"])
        ends = [i for i, line in enumerate(rest) if "end" in line]
        if ends and ends != [len(rest) - 1]:
            raise Unsupported("a line after the counters")
        self.end = rest.pop()["end"] if ends else None
        # The commands that end the configuration, each named before a line has it.
        self.ending = [line["ending"] for line in rest if "ending" in line]
        rest = [line for line in rest if "ending" not in line]
        self.lines = rest
        self.restarts = sum(line["e"] == "boot" for line in rest)
        numbers = {0}
        self.commands = 0
        for line in rest:
            view = line["o"]
            numbers |= {view["p"], view["y"]}
            logs = [view["a"], view["t"]]
            for said in line["m"]:
                numbers |= {said["b"], said.get("y", 0)}
                logs += [said["l"], *said.get("m", [])]
            self.commands = max([self.commands, *(c for log in logs for c in log)])
        self.max_ballot = max(numbers)


def tla_seq(log: list[int]) -> str:
    return "<<" + ", ".join(map(str, log)) + ">>"


def tla_line(line: dict, before: dict) -> str:
    """The line, with the most steps that may lead to it: one for each thing
    that it changes of the voter or says, and two for what does not show."""
    view = line["o"]
    said = [
        f'[k |-> "{s["k"]}", b |-> {s["b"]}, l |-> {tla_seq(s["l"])}, y |-> {s.get("y", 0)}, '
        f'm |-> {{{", ".join(map(tla_seq, s.get("m", [])))}}}]'
        for s in line["m"]
    ]
    full, was = view["a"] + view["t"], before["a"] + before["t"]
    boot = line["e"] == "boot"
    moved = len(set(full) ^ set(was)) + sum(view[k] != before[k] for k in "pydc") + len(said) + 2
    return (
        f'[v |-> {line["v"]}, o |-> [p |-> {view["p"]}, y |-> {view["y"]}, a |-> {tla_seq(view["a"])}, '
        f'd |-> {view["d"]}, t |-> {tla_seq(view["t"])}, c |-> {view["c"]}], m |-> {{{", ".join(said)}}}, '
        f'r |-> {"TRUE" if boot else "FALSE"}, h |-> {moved + boot}]'
    )


def write_run(trace: Trace, work: Path) -> None:
    state = [START] * trace.n
    body = []
    for line in trace.lines:
        body.append(tla_line(line, state[line["v"]]))
        state[line["v"]] = line["o"]
    (work / "FrameTraceRun.tla").write_text(
        "----------------------------- MODULE FrameTraceRun -----------------------------\n"
        "EXTENDS FrameTrace\n\nTheEnds == {" + ", ".join(map(str, trace.ending)) + "}\n\n"
        "TheTrace ==\n  <<\n    " + ",\n    ".join(body) + "\n  >>\n"
        "================================================================================\n"
    )
    commands = ", ".join(map(str, range(1, max(trace.commands, 1) + 1)))
    (work / "FrameTraceRun.cfg").write_text(
        "CONSTANTS\n"
        f"    N = {trace.n}\n"
        f"    Cmds = {{{commands}}}\n"
        f"    MaxBallot = {trace.max_ballot}\n"
        f"    MaxRestarts = {trace.restarts}\n"
        "    FastPath = TRUE\n"
        '    Learning = "any"\n'
        '    ReadAt = "none"\n'
        "    Broken = {}\n"
        "    Ends <- TheEnds\n"
        "    Trace <- TheTrace\n"
        "INIT TraceInit\n"
        "NEXT TraceNext\n"
        "VIEW TraceView\n"
        "INVARIANT Unchecked\n"
        "CONSTRAINT Furthest\n"
    )


def check(path: Path, keep: Path | None, minutes: int, prefix: bool = False) -> str:
    """The check's outcome: "behaviour" (the trace is one), "refused" (TLC
    found it is not), "timeout", "error" (TLC failed) or "unsupported"."""
    try:
        trace = Trace(path)
        if trace.end is None and not prefix:
            raise Unsupported("no counters line: the run did not end")
        if not trace.lines:
            raise Unsupported("no lines")
    except Unsupported as e:
        print(f"FAIL: {path.name}: not checked: {e}")
        return "unsupported"
    with tempfile.TemporaryDirectory(prefix="frame-trace-") as tmp:
        work = Path(keep) if keep else Path(tmp)
        work.mkdir(parents=True, exist_ok=True)
        for f in ("FrameLog.tla", "FrameTrace.tla"):
            shutil.copy(SPEC / f, work)
        write_run(trace, work)
        started = time.monotonic()
        text, ended = run_tlc(work, minutes, "FrameTraceRun")
    secs = time.monotonic() - started
    furthest = max((int(m) for m in re.findall(r'<<"reached", (\d+)>>', text)), default=0)
    total = len(trace.lines)
    what = f"{total} lines, {trace.commands} commands, ballots to {trace.max_ballot}, {trace.restarts} restarts"
    outcome = tlc_outcome(text) if ended else "timeout"
    if outcome == "violates:Unchecked":
        print(f"ok: {path.name}: a behaviour of the model ({what}), {secs:.0f} s")
        return "behaviour"
    if outcome in ("holds", "timeout"):
        why = "refused" if ended else f"no outcome within {minutes} min, furthest"
        print(f"FAIL: {path.name}: {why} after line {furthest} of {total} ({what}), {secs:.0f} s")
        if furthest < total:
            line = trace.lines[furthest]
            before = [x["o"] for x in trace.lines[:furthest] if x["v"] == line["v"]] or [START]
            print(f"  voter {line['v']} before: {json.dumps(before[-1])}")
            print(f"  line {furthest + 1}: {json.dumps(line)}")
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
    c.add_argument("--minutes", type=int, default=20)
    c.add_argument("--prefix", action="store_true", help="check a trace with no counters line")
    args = parser.parse_args()
    done = [check(t, args.keep, args.minutes, args.prefix) for t in args.traces]
    return 0 if all(d == "behaviour" for d in done) else 1


if __name__ == "__main__":
    sys.exit(main())
