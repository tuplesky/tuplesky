#!/usr/bin/env python3
"""Compare TupleSky with etcd over TLS, the load generator on CPUs of its own
(milestone 2, #481; task-d174).

    scripts/ci/etcd_parity.py run OUT_DIR --etcd-bin DIR [options]
    scripts/ci/etcd_parity.py summary OUT_DIR

`run` stands a fresh five-member cluster up for every run, on the server
CPUs, and drives it from the client CPUs with a light closed-loop client:
`coord-wan-bench` for TupleSky, `kine-bench -arm etcd` for etcd. Both offer the
same mix, keys, value size and connections (one per caller, spread over the
five members) for the same measured time. A pair is one run of each side, and
the pairs alternate which goes first, so drift within the job falls on both.
Then it writes the summary, as `summary` does again from the kept files.

Why not Jepsen's clients (milestone 1's reading): they shared the servers'
CPUs, and etcd's kept 18 to 38 of 120 callers busy, so etcd was read at a load
where it batches little. `docs/operations/etcd-parity.md` has the reading and
its caveats.

A run counts only if all of these hold; otherwise it is marked and the command
fails, because a ratio over it would describe the harness:

* every operation offered completed (none refused, unknown or abandoned);
* the callers were busy: their mean number of operations in flight is at least
  90% of them;
* the client CPUs had room: under 90% busy, so the client was not the limit;
* the measured window lasted at least 90% of the time asked for;
* every server process was alive at the end.

The ratios never fail the command. A plan that covers all the milestone asks
for gets the summary's verdict, and what follows from it is the owner's. A
smaller one gets its ratios and no verdict.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MEMBERS = 5
SIDES = ("tuplesky", "etcd")
# Each load as (coord-wan-bench's mix, kine-bench's): the same three shapes,
# whose contended transaction kine-bench names `cas`.
LOADS = {
    "mixed": ("put=33,get=34,contended=33", "put=33,get=34,cas=33"),
    "writes": ("put=50,contended=50", "put=50,cas=50"),
}
KEYSPACE, HOT_KEYS, VALUE_BYTES = 10_000, 16, 256

TARGET = 1.0  # completions against etcd's, at every load past one caller
CHECKPOINT = 0.75  # where the owner decides on protocol changes
LATENCY_TARGET = 1.25  # p50 at one caller, over etcd's

# What a reading of the milestone covers. Anything less shows its ratios only.
MILESTONE_CELLS = [(load, callers) for load in LOADS for callers in (1, 30, 120)]
MILESTONE_PAIRS = 3
MILESTONE_SECONDS = 60
# How a voter's network and domain loop share threads, as the summary says it.
RUNTIMES = {"default": "the default runtime", "single": "one thread for a voter's network and loop"}
NO_FILESYSTEM = "an unnamed filesystem"
NOT_A_DISK = ("tmpfs", "ramfs", NO_FILESYSTEM)

BUSY_CALLERS = 0.9
CLIENT_CPU = 0.9
WINDOW = 0.9


# --- reading a run ---------------------------------------------------------


def observed(value):
    """A measurement, whichever bench wrote it; None where it is absent."""
    if isinstance(value, dict):
        for key in ("Observed", "observed"):
            if key in value:
                return value[key]
        return None if ("Absent" in value or "absent" in value) else value
    return value


def read_bench(report: dict, window: dict) -> dict:
    """What either bench's report and measured window say of a run, in one
    shape."""
    achieved, service = report["achieved"], window["service"]
    wall = achieved["wall_ns"] / 1e9
    paths = {}
    for name, path in report["paths"].items():
        kind = "contended" if name in ("contended-transaction", "compare-and-swap") else name
        if times := observed(path["service"]):
            paths[kind] = {"p50_ms": times["p50_ns"] / 1e6, "p99_ms": times["p99_ns"] / 1e6}
    return {
        "callers": report["schedule"]["callers"],
        "opened": window["opened_unix_ns"] / 1e9,
        "closed": window["closed_unix_ns"] / 1e9,
        "wall_s": wall,
        "ops_per_s": achieved["completed"] / wall if wall else 0.0,
        # An abandoned operation is in no outcome's count.
        "not_completed": max(abs(achieved["offered"] - achieved["completed"]),
                             achieved["refused"] + achieved["unknown"]),
        "busy_callers": service["count"] * service["mean_ns"] / 1e9 / wall if wall else 0.0,
        "p50_ms": service["p50_ns"] / 1e6,
        "p99_ms": service["p99_ns"] / 1e6,
        "paths": paths,
    }


def read_cpu(samples: list[dict], opened: float, closed: float, server_cpus: list[int],
             client_cpus: list[int]) -> dict:
    """The servers' cores and each side's CPUs' busy share, from the first
    sample inside the measured window to the last. The warm-up comes before
    it, and the client's sorting and reporting after."""
    inside = [s for s in samples if opened <= s["t"] <= closed]
    if len(inside) < 2:
        raise ValueError("fewer than two CPU samples fall inside the measured window")
    first, last = inside[0], inside[-1]
    seconds = last["t"] - first["t"]
    used = sum(last["servers"].get(pid, 0.0) - first["servers"].get(pid, 0.0) for pid in last["servers"])

    def busy(cpus):
        total = idle = 0.0
        for cpu in cpus:
            total += last["cpus"][str(cpu)][0] - first["cpus"][str(cpu)][0]
            idle += last["cpus"][str(cpu)][1] - first["cpus"][str(cpu)][1]
        return 1 - idle / total if total else 0.0

    return {
        "server_cores": used / seconds,
        "client_busy": busy(client_cpus),
        "server_busy": busy(server_cpus),
    }


def problems(run: dict, seconds: float) -> list[str]:
    """Why a run does not count, if it doesn't."""
    found = []
    if run["not_completed"]:
        found.append(f"{run['not_completed']} operations did not complete")
    if run["busy_callers"] < BUSY_CALLERS * run["callers"]:
        found.append(f"only {run['busy_callers']:.1f} of {run['callers']} callers were busy")
    if run["client_busy"] >= CLIENT_CPU:
        found.append(f"the client CPUs were {run['client_busy']:.0%} busy")
    if run["wall_s"] < WINDOW * seconds:
        found.append(f"measured for {run['wall_s']:.1f} s of {seconds:g}")
    if run["servers_lost"]:
        found.append(f"{run['servers_lost']} servers were gone at the end")
    return found


# --- the summary -----------------------------------------------------------


def planned(facts: dict, runs: list[dict]) -> list[dict]:
    """Every run the plan names, in its order. One that left no record is
    there with that as its problem, and so is one that left several, so
    neither can go unnoticed."""
    kept = {}
    for one in runs:
        key = (one["pair"], one["load"], one["callers"], one["side"])
        if key in kept:
            one = one | {"problems": [*kept[key]["problems"], *one["problems"], "it left more than one record"]}
        kept[key] = one
    out = []
    for pair, load, callers, side in facts["plan"]:
        missing = {"name": f"{pair}-{load}-{callers}-{side}", "pair": pair, "load": load, "callers": callers,
                   "side": side, "problems": ["it left no record"]}
        out.append(kept.get((pair, load, callers, side), missing))
    return out


def shortfalls(facts: dict) -> list[str]:
    """What keeps the plan from being a reading of the milestone."""
    plan = [tuple(entry) for entry in facts["plan"]]
    found = []
    pairs = min(len({p for p, *cell, _ in plan if tuple(cell) == wanted}) for wanted in MILESTONE_CELLS)
    if pairs < MILESTONE_PAIRS:
        found.append(f"{pairs} pairs at some load and caller count of the milestone's, not {MILESTONE_PAIRS}")
    loads = list(dict.fromkeys(load for _, load, _, _ in plan))
    callers = list(dict.fromkeys(count for _, _, count, _ in plan))
    if plan != list(schedule(loads, callers, max((p for p, *_ in plan), default=0))):
        found.append("the pairs do not alternate which side goes first")
    if facts["seconds"] < MILESTONE_SECONDS:
        found.append(f"{facts['seconds']:g} s a run, not {MILESTONE_SECONDS}")
    if facts["profile"] != "replay":
        found.append(f"the {facts['profile']} profile, not replay")
    if facts["filesystem"] in NOT_A_DISK:
        found.append(f"state on {facts['filesystem']}, not a disk")
    return found


def cells(runs: list[dict]) -> list[dict]:
    """Each load and caller count of the planned runs, its pairs' ratios and
    each side's means. A pair with a run that does not count gives no ratio."""
    out = []
    keys = sorted({(r["load"], r["callers"]) for r in runs}, key=lambda k: (list(LOADS).index(k[0]), k[1]))
    for load, callers in keys:
        mine = [r for r in runs if (r["load"], r["callers"]) == (load, callers)]
        pairs = []
        for number in sorted({r["pair"] for r in mine}):
            pair = {r["side"]: r for r in mine if r["pair"] == number}
            if set(pair) == set(SIDES) and not any(r["problems"] for r in pair.values()):
                pairs.append(pair)

        def mean(values):
            values = list(values)
            return sum(values) / len(values) if values else None

        ratios = [p["tuplesky"]["ops_per_s"] / p["etcd"]["ops_per_s"] for p in pairs]
        out.append({
            "load": load,
            "callers": callers,
            "pairs": len(pairs),
            "asked": len({r["pair"] for r in mine}),
            "ratio": mean(ratios),
            "ratio_range": [min(ratios), max(ratios)] if ratios else None,
            "p50_ratio": mean(p["tuplesky"]["p50_ms"] / p["etcd"]["p50_ms"] for p in pairs),
            "sides": {
                side: {
                    "cpu_us_per_op": mean(p[side]["server_cores"] * 1e6 / p[side]["ops_per_s"] for p in pairs),
                    **{key: mean(p[side][key] for p in pairs)
                       for key in ("ops_per_s", "p50_ms", "p99_ms", "client_busy", "server_busy")},
                }
                for side in SIDES
            },
        })
    return out


def verdict(facts: dict, table: list[dict]) -> dict:
    """Where the reading stands against the milestone. Only a plan that covers
    all the milestone asks for has one, and only when every pair counted."""
    if shortfalls(facts):
        return {"state": "partial"}
    if any(c["pairs"] < c["asked"] for c in table):
        return {"state": "incomplete"}
    mine = [c for c in table if (c["load"], c["callers"]) in MILESTONE_CELLS]
    lowest = min(c["ratio"] for c in mine if c["callers"] > 1)
    latency = max(c["p50_ratio"] for c in mine if c["callers"] == 1)
    if lowest >= TARGET and latency <= LATENCY_TARGET:
        state = "met"
    elif lowest >= CHECKPOINT:
        state = "checkpoint"
    else:
        state = "below"
    return {"state": state, "lowest": lowest, "latency": latency}


STATES = {
    "met": "**This reading meets milestone 2's target.** The milestone needs it on two CPU models.",
    "checkpoint": "**At or past the 0.75x checkpoint, short of the target.** The owner decides on protocol changes here.",
    "below": "**Below the 0.75x checkpoint.**",
    "incomplete": "**No verdict:** a run does not count or left no record.",
    "partial": "**Not a reading of the milestone**, so no verdict:",
}


def render(facts: dict, runs: list[dict]) -> str:
    table = cells(runs)
    outcome = verdict(facts, table)
    lines = [
        f"## TupleSky against etcd {facts['etcd']} with TLS, clients on their own CPUs",
        "",
        STATES[outcome["state"]],
        "",
    ]
    if outcome["state"] == "partial":
        lines += [*(f"- {reason}" for reason in shortfalls(facts)), ""]
    if "lowest" in outcome:
        lines.append(f"- Lowest throughput ratio past one caller: {outcome['lowest']:.2f}x (target {TARGET:.2f}x)")
        lines.append(f"- Highest p50 ratio at one caller: {outcome['latency']:.2f}x (target {LATENCY_TARGET:.2f}x or less)")
    lines += [
        "",
        f"`{facts['commit']}`, {facts['profile']} profile, {RUNTIMES[facts.get('runtime', 'default')]}, {facts['cpu']}. Servers on CPUs {facts['server_cpus']}, "
        f"client on {facts['client_cpus']}. {facts['seconds']:g} s a run, state on {facts['filesystem']}. "
        "Ratios are the mean of the pairs', TupleSky over etcd. p50 and p99 are over every operation of a run. "
        "CPU is the five servers' together.",
        "",
        "| Load | Callers | Pairs | Throughput ratio (range) | ops/s | p50 (ms) | p99 (ms) | Servers' CPU per op (µs) "
        "| Server CPUs busy | Client CPUs busy |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for c in table:
        ours, theirs = c["sides"]["tuplesky"], c["sides"]["etcd"]
        if not c["pairs"]:
            lines.append(f"| {c['load']} | {c['callers']} | 0 of {c['asked']} | - | - | - | - | - | - | - |")
            continue
        low, high = c["ratio_range"]
        both = lambda key, form: f"{ours[key]:{form}} / {theirs[key]:{form}}"  # noqa: E731
        lines.append(
            f"| {c['load']} | {c['callers']} | {c['pairs']} of {c['asked']} | {c['ratio']:.2f}x ({low:.2f}–{high:.2f}) "
            f"| {both('ops_per_s', ',.0f')} | {both('p50_ms', '.2f')} | {both('p99_ms', '.1f')} "
            f"| {both('cpu_us_per_op', ',.0f')} | {both('server_busy', '.0%')} | {both('client_busy', '.0%')} |")
    lines += ["", "Each pair of figures is TupleSky / etcd.", ""]
    bad = [r for r in runs if r["problems"]]
    if bad:
        lines += ["**Runs that do not count:**", ""]
        lines += [f"- {r['name']}: {'; '.join(r['problems'])}" for r in bad]
        lines.append("")
    return "\n".join(lines)


def summarize(out: Path) -> int:
    facts = json.loads((out / "facts.json").read_text())
    runs = planned(facts, [json.loads(p.read_text()) for p in sorted(out.glob("runs/*.json"))])
    text = render(facts, runs)
    (out / "summary.md").write_text(text)
    print(text)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as summary:
            summary.write(text)
    return 1 if any(r["problems"] for r in runs) else 0


# --- running ---------------------------------------------------------------


def parse_cpus(text: str) -> list[int]:
    """`0-2,5` as the CPUs it names."""
    cpus = []
    for part in text.split(","):
        low, _, high = part.partition("-")
        cpus += range(int(low), int(high or low) + 1)
    return cpus


def schedule(loads, callers, pairs):
    """Every run in order: all of a pair's cells side by side, the side that
    goes first alternating from pair to pair."""
    for pair in range(1, pairs + 1):
        seq = ("base", "tuplesky", "etcd")
        k = (pair-1) % 3
        order = seq[k:] + seq[:k]
        for load in loads:
            for count in callers:
                for side in order:
                    yield pair, load, count, side


class Sampler(threading.Thread):
    """Reads each server's CPU seconds and each CPU's total and idle time,
    twice a second, on the clock the clients name their window by."""

    def __init__(self, pids):
        super().__init__(daemon=True)
        self.pids, self.samples, self.over = pids, [], threading.Event()
        self.tick = os.sysconf("SC_CLK_TCK")

    def sample(self):
        servers, cpus = {}, {}
        for pid in self.pids:
            try:
                fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
            except OSError:
                continue
            servers[str(pid)] = (int(fields[11]) + int(fields[12])) / self.tick
        for line in Path("/proc/stat").read_text().splitlines():
            name, *times = line.split()
            if name.startswith("cpu") and name != "cpu":
                # user to steal; guest time is already in user's.
                times = [int(t) / self.tick for t in times[:8]]
                cpus[name[3:]] = [sum(times), times[3] + times[4]]
        self.samples.append({"t": time.time(), "servers": servers, "cpus": cpus})

    def run(self):
        while not self.over.wait(0.5):
            self.sample()

    def finish(self):
        self.over.set()
        self.join()
        return self.samples


def alive(pid: int) -> bool:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[0] != "Z"
    except OSError:
        return False


def wait_for(what: str, ready, seconds: float = 90):
    deadline = time.monotonic() + seconds
    while not ready():
        if time.monotonic() > deadline:
            raise RuntimeError(f"{what} within {seconds:g} s")
        time.sleep(0.25)


def stop(processes, pids=()):
    """Ends the servers this run started, then what started them."""
    for pid in pids:
        if alive(pid):
            os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + 20
    while any(alive(pid) for pid in pids) and time.monotonic() < deadline:
        time.sleep(0.1)
    for process in processes:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def window_file(report: Path) -> Path:
    """Where a client writes its measured window, beside its report."""
    return report.with_suffix(".window.json")


class TupleSky:
    def __init__(self, args, state: Path, logs: Path):
        self.args, self.state, self.logs = args, state, logs
        self.processes, self.pids = [], []

    def up(self):
        shape = ["--dir", self.state, "--voters", str(MEMBERS), "--edge-port", "0",
                 "--journal-profile", self.args.profile, "--max-admitted-per-second", "100000"]
        if self.args.runtime == "single":
            shape.append("--single-thread")
        harness = self.args.bin / "coord-harness"
        with open(self.logs / "provision.log", "w") as log:
            subprocess.run([harness, "provision", *shape], check=True, stdout=log, stderr=log)
        with open(self.logs / "harness.log", "w") as log:
            self.processes.append(subprocess.Popen(
                ["taskset", "-c", self.args.server_cpus, harness, "up", *shape, "--coordd", self.args.bin / "coordd"],
                stdout=log, stderr=log))
        voters = [self.state / f"n{i}" / "coordd.log" for i in range(1, MEMBERS + 1)]
        wait_for("not every voter was live", lambda: all(
            log.exists() and "phase=live" in log.read_text(errors="replace") for log in voters))
        self.pids = [int(pid) for pid in (self.state / "harness.pids").read_text().split()]

    def client(self, load, callers, seconds, out):
        return [self.args.bin / "coord-wan-bench", "--dir", self.state, "--label", out.stem,
                "--durability", f"{self.args.profile}, one host", "--callers", str(callers),
                "--frontends", str(MEMBERS), "--mix", LOADS[load][0], "--keyspace", str(KEYSPACE),
                "--hot-keys", str(HOT_KEYS), "--value-bytes", str(VALUE_BYTES),
                "--warmup-ops", str(self.args.warmup_ops), "--measured-ops", "1000000000",
                "--measured-seconds", str(seconds), "--out", out, "--window-out", window_file(out)]

    def down(self):
        stop(self.processes, self.pids)
        for i in range(1, MEMBERS + 1):
            log = self.state / f"n{i}" / "coordd.log"
            if log.exists():
                shutil.copy(log, self.logs / f"n{i}.log")


class Etcd:
    def __init__(self, args, state: Path, logs: Path):
        self.args, self.state, self.logs = args, state, logs
        self.processes, self.pids = [], []

    def certificates(self):
        """One authority and one certificate for the members and the client,
        ECDSA P-256 as TupleSky's are."""
        def openssl(*command):
            subprocess.run(["openssl", *map(str, command)], check=True, capture_output=True, cwd=self.state)
        new = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
        openssl("req", "-x509", *new, "-keyout", "ca.key", "-out", "ca.pem", "-subj", "/CN=parity-ca", "-days", 2)
        openssl("req", *new, "-keyout", "node.key", "-out", "node.csr", "-subj", "/CN=parity-node")
        (self.state / "node.ext").write_text(
            "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\nkeyUsage=digitalSignature\n")
        openssl("x509", "-req", "-in", "node.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
                "-out", "node.pem", "-days", 2, "-extfile", "node.ext")

    def url(self, member, port):
        return f"https://127.0.0.1:{12000 + 100 * member + port}"

    def up(self):
        self.certificates()
        members = range(1, MEMBERS + 1)
        cluster = ",".join(f"n{i}={self.url(i, 80)}" for i in members)
        cert, key, ca = (self.state / name for name in ("node.pem", "node.key", "ca.pem"))
        for i in members:
            with open(self.logs / f"n{i}.log", "w") as log:
                self.processes.append(subprocess.Popen(
                    ["taskset", "-c", self.args.server_cpus, self.args.etcd_bin / "etcd", "--name", f"n{i}",
                     "--data-dir", self.state / f"n{i}", "--initial-cluster", cluster,
                     "--listen-client-urls", self.url(i, 79), "--advertise-client-urls", self.url(i, 79),
                     "--listen-peer-urls", self.url(i, 80), "--initial-advertise-peer-urls", self.url(i, 80),
                     "--cert-file", cert, "--key-file", key, "--trusted-ca-file", ca, "--client-cert-auth",
                     "--peer-cert-file", cert, "--peer-key-file", key, "--peer-trusted-ca-file", ca,
                     "--peer-client-cert-auth"], stdout=log, stderr=log))
        self.pids = [process.pid for process in self.processes]
        health = [self.args.etcd_bin / "etcdctl", "--endpoints", self.endpoints(), "--cert", cert, "--key", key,
                  "--cacert", ca, "endpoint", "health"]
        wait_for("not every etcd member was healthy",
                 lambda: subprocess.run(health, capture_output=True).returncode == 0)

    def endpoints(self):
        return ",".join(self.url(i, 79) for i in range(1, MEMBERS + 1))

    def client(self, load, callers, seconds, out):
        return [self.args.bin / "kine-bench", "-arm", "etcd", "-endpoints", self.endpoints(),
                "-cert", self.state / "node.pem", "-key", self.state / "node.key", "-ca-file", self.state / "ca.pem",
                "-observe-events=false", "-label", out.stem, "-durability", "etcd's default, one host",
                "-callers", str(callers), "-mix", LOADS[load][1], "-keyspace", str(KEYSPACE),
                "-hot-keys", str(HOT_KEYS), "-value-bytes", str(VALUE_BYTES),
                "-warmup-ops", str(self.args.warmup_ops), "-measured-ops", "1000000000",
                "-measured-seconds", str(seconds), "-out", out, "-window-out", window_file(out)]

    def down(self):
        stop(self.processes)


SYSTEMS = {"tuplesky": TupleSky, "etcd": Etcd, "base": TupleSky}


def one(args, out: Path, pair, load, callers, side) -> dict:
    name = f"{pair}-{load}-{callers}-{side}"
    state, logs = args.state / name, out / "logs" / name
    if state.exists():
        raise RuntimeError(f"{state} is already there; give --state a directory of its own")
    state.mkdir(parents=True)
    logs.mkdir(parents=True, exist_ok=True)
    os.sync()  # what the run before wrote is not this one's to flush
    args = copy.copy(args)
    if side == 'base':
        args.runtime = 'default'
        args.bin = Path(os.environ['RUNNER_TEMP']) / 'baseline'
    system = SYSTEMS[side](args, state, logs)
    tracer = None
    run = {"name": name, "pair": pair, "load": load, "callers": callers, "side": side}
    try:
        system.up()
        time.sleep(2)
        report = out / "bench" / f"{name}.json"
        report.parent.mkdir(exist_ok=True)
        checks=[]
        for pid in system.pids:
            for t in (Path('/proc')/str(pid)/'task').iterdir():
                try: checks.append(sorted(os.sched_getaffinity(int(t.name))))
                except ProcessLookupError: pass
        assert len(system.pids)==5 and all(c and set(c)<={0,1,2} for c in checks)
        run['masks']=checks
        if os.environ['CELL']=='long':
            path=out/'traces'/name
            path.mkdir(exist_ok=True,parents=True)
            os.environ['TRACE_START']=str(path/'start')
            with (path/'trace.txt').open('wb') as dest:
                tracer=subprocess.Popen(['sudo','python3','-Es',ROOT/'scripts/ci/stall_trace.py',
                    path/'start',os.environ['GITHUB_RUN_ID'],str(args.seconds),
                    Path(os.environ['RUNNER_TEMP'])/'pause.so','long'],stdout=dest)
        sampler = Sampler(system.pids)
        sampler.start()
        with open(logs / "client.log", "w") as log:
            client = subprocess.run(
                ["taskset", "-c", args.client_cpus, *system.client(load, callers, args.seconds, report)],
                stdout=log, stderr=log, timeout=args.seconds + 300)
        samples = sampler.finish()
        (out / 'bench' / (name+'.cpu.json')).write_text(json.dumps(samples))
        if tracer:
            run['trace_exit']=tracer.wait(timeout=args.seconds+10)
            run['marker_ns']=int(Path(os.environ['TRACE_START']).read_text())
        if client.returncode:
            raise RuntimeError(f"the client failed: {(logs / 'client.log').read_text()[-400:]}")
        run |= read_bench(json.loads(report.read_text()), json.loads(window_file(report).read_text()))
        run |= read_cpu(samples, run["opened"], run["closed"], parse_cpus(args.server_cpus),
                        parse_cpus(args.client_cpus))
        run["servers_lost"] = sum(not alive(pid) for pid in system.pids)
        run["problems"] = problems(run, args.seconds)
        if run.get('trace_exit'):run['problems'].append('missed trace deadline')
    except (RuntimeError, ValueError, OSError, KeyError, subprocess.SubprocessError) as error:
        run["problems"] = [f"failed: {error}"]
    finally:
        system.down()
        shutil.rmtree(state, ignore_errors=True)
    return run


def text_of(*command) -> str:
    try:
        return subprocess.run([str(c) for c in command], capture_output=True, text=True, timeout=30).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def facts_of(args) -> dict:
    model = next((line.partition(":")[2].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                  if line.startswith("model name")), "unknown CPU")
    return {
        "commit": text_of("git", "-C", ROOT, "rev-parse", "--short=12", "HEAD") or "unknown commit",
        "etcd": text_of(args.etcd_bin / "etcd", "--version").partition("\n")[0].rpartition(" ")[2] or "(unknown)",
        "cpu": f"{model} ({os.cpu_count()} CPUs)",
        "kernel": os.uname().release,
        "filesystem": text_of("findmnt", "-n", "-o", "FSTYPE", "-T", args.state) or NO_FILESYSTEM,
        "profile": args.profile,
        "runtime": args.runtime,
        "server_cpus": args.server_cpus,
        "client_cpus": args.client_cpus,
        "seconds": args.seconds,
    }


def run_all(args) -> int:
    if set(parse_cpus(args.server_cpus)) & set(parse_cpus(args.client_cpus)):
        raise SystemExit("etcd_parity.py: the servers and the client must not share a CPU")
    needed = [args.bin / name for name in ("coordd", "coord-harness", "coord-wan-bench", "kine-bench")]
    for binary in needed + [args.etcd_bin / "etcd", args.etcd_bin / "etcdctl"]:
        if not os.access(binary, os.X_OK):
            raise SystemExit(f"etcd_parity.py: {binary} is not executable; build or fetch it first")
    out = args.out
    if (out / "runs").exists():
        raise SystemExit(f"etcd_parity.py: {out} already holds a reading")
    (out / "runs").mkdir(parents=True)
    args.state.mkdir(parents=True, exist_ok=True)
    plan = list(schedule(args.loads, args.callers, args.pairs))
    (out / "facts.json").write_text(json.dumps(facts_of(args) | {"plan": plan}, indent=2) + "\n")
    for index, (pair, load, callers, side) in enumerate(plan, 1):
        run = one(args, out, pair, load, callers, side)
        (out / "runs" / f"{index:03}.json").write_text(json.dumps(run, indent=2) + "\n")
        reading = f"{run['ops_per_s']:,.0f} ops/s" if "ops_per_s" in run else "no reading"
        print(f"[{index}/{len(plan)}] {run['name']}: {reading}"
              + (f" DOES NOT COUNT: {'; '.join(run['problems'])}" if run["problems"] else ""), flush=True)
    return int(any(json.loads(p.read_text())["problems"] for p in (out/'runs').glob('*.json')))


def listed(kind):
    """A comma-separated argument. A value named twice is refused: its runs
    would share a name, and one's record would stand for both."""
    def parse(text):
        values = [kind(part) for part in text.split(",")]
        if len(set(values)) < len(values):
            raise argparse.ArgumentTypeError(f"`{text}` names a value twice")
        return values
    return parse


def load_name(text: str) -> str:
    if text not in LOADS:
        raise argparse.ArgumentTypeError(f"no load `{text}`: {', '.join(LOADS)}")
    return text


def positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"{value} is not positive")
    return value


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run the comparison and summarize it")
    run.add_argument("out", type=Path)
    run.add_argument("--etcd-bin", type=Path, required=True, help="where etcd and etcdctl are")
    run.add_argument("--bin", type=Path, default=ROOT / "target/release", help="where TupleSky's binaries are")
    run.add_argument("--state", type=Path, help="where the clusters keep their state (default OUT/state)")
    run.add_argument("--loads", type=listed(load_name), default=list(LOADS))
    run.add_argument("--callers", type=listed(positive), default=[1, 30, 120])
    run.add_argument("--pairs", type=positive, default=3)
    run.add_argument("--seconds", type=positive, default=60, help="measured seconds a run")
    run.add_argument("--warmup-ops", type=positive, default=3000)
    run.add_argument("--server-cpus", default="0-2")
    run.add_argument("--client-cpus", default="3")
    run.add_argument("--profile", choices=["replay", "strict"], default="replay")
    run.add_argument("--runtime", choices=["default", "single"], default="default",
                     help="TupleSky's threads: tokio's workers beside the loop, or one thread for both")
    commands.add_parser("summary", help="summarize a kept reading again").add_argument("out", type=Path)
    args = parser.parse_args(argv)
    args.out = args.out.resolve()
    if args.command == "summary":
        return summarize(args.out)
    args.state = (args.state or args.out / "state").resolve()
    args.bin, args.etcd_bin = args.bin.resolve(), args.etcd_bin.resolve()
    return run_all(args)


if __name__ == "__main__":
    sys.exit(main())
