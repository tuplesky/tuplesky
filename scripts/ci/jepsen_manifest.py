#!/usr/bin/env python3
"""A Jepsen job's qualification manifest (#312, D; task-d153;
docs/operations/jepsen.md).

    jepsen_manifest.py --workspace WS --out qualification.json
        [--disk-probe FILE]

WS is the workspace the `jepsen` job ran in (tuplesky/, jepsen/ and
etcd-test/ under it). The settings come from the environment, where the
job's steps left them (jepsen_scenario.sh). It writes, as JSON, and as
Markdown to $GITHUB_STEP_SUMMARY when set, what a citation of the job has
to say:

* the sources: each commit as checked out, and each run's own product
  commit, which in a pair is its side's;
* the settings the job resolved, and each run's command line as Jepsen
  logged it, so what ran is read from the run and not from what was asked;
* each run's seed, from that command line. It fixes the operations and
  faults Jepsen draws, not when they interleave, so a run is still its
  history, kept in its store;
* the features each voter had active at genesis, and after each later
  activation;
* the faults asked for and how many of each the nemesis injected;
* the offered and the achieved load;
* the outcome: the test's exit status, `:valid?`, the anomalies, the
  end-of-run barrier, how the voters' state digests compared and the voters
  that stopped on a divergence.

A run is `qualified` only when all of the outcome holds, every fault asked
for was injected at least once (a disk-full cell by jepsen_disk_check.py's
rules), every voter has its log, its row at the barrier, its features at
genesis and those the test activated, and nothing else the manifest needs is missing; `why_not` says
what doesn't. It is a record and fails no job: the job's own
steps do that.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import glob
import json
import os
import platform
import re
import shlex
import subprocess
import sys

import jepsen_disk_check
import jepsen_summary as js
import jepsen_sweep as sw

SEED_NOTE = ("each run's `seed` fixes the operations and faults Jepsen draws, not when they interleave, "
             "so a run is its history, kept in its store (jepsen.log, history.edn)")

ROOTS = (("tuplesky", "jepsen/tuplesky/store"), ("etcd", "etcd-test/store"),
         ("swiftpaxos", "jepsen/swiftpaxos/store"))

# The settings jepsen_scenario.sh resolves, and the inputs it passes on.
SETTINGS = ("SCENARIO", "WORKLOAD", "NEMESIS", "WAN", "WAN_CLIENTS", "TIME_LIMIT", "CONCURRENCY", "SWEEP", "RATE",
            "NODES", "STORE", "PROFILE", "COORD_HARNESS_CHECKPOINT_AFTER_RECORDS", "ADMISSION_RATE", "FEATURES",
            "BASE_FEATURES", "VOTER_WORKERS", "BASE_VOTER_WORKERS", "VOTER_ENV", "REGISTER_MIX", "REGISTER_QUIRKS",
            "KEY_COUNT", "KEY_DIST", "READ_RATIO", "KILL_TARGETS", "PARTITION_TARGETS", "PARTITION_SECONDS",
            "LAG_FOLLOWER", "WIPE_LEADER", "FILL_DISK", "HOLD_PEER_LINKS", "RECOVERY_TIME", "IN_PAIR_BASE",
            "ETCD_VERSION", "ETCD_BESIDE", "JEPSEN_REF", "ETCD_TEST_REF")

# A fault, by its flag in the test's command line, and the nemesis
# operations that inject it.
NEMESES = {"kill": (":kill",), "pause": (":pause",), "partition": (":start-partition",),
           "packet": (":start-packet",), "clock": (":bump-clock", ":strobe-clock")}
CELLS = {"--lag-follower": ":lag-kill", "--wipe-leader": ":wipe-leader", "--fill-disk": ":fill-disk",
         "--hold-peer-links": ":hold-peers"}

STOP = re.compile(r"this node stopped: ((?:release-record-mismatch|incompatible-admission|recovery-cycle)\([^)]*\))")


def git_head(path: str) -> str | None:
    """The commit checked out at `path` itself, not one of a directory above."""
    if not os.path.exists(os.path.join(path, ".git")):
        return None
    try:
        got = subprocess.run(["git", "-C", path, "rev-parse", "HEAD"], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    return got.stdout.strip() or None


def stores(ws: str) -> list[tuple[str, str]]:
    """(system, store) for every run, in the order they started (Jepsen
    names a run's directory by its start time). `tuplesky-runs` isn't one:
    it holds the domains that the runs were provisioned with."""
    found = [(system, path) for system, root in ROOTS
             for path in glob.glob(os.path.join(ws, root, "*", "[0-9]*"))
             if os.path.isdir(path) and not os.path.islink(path)
             and os.path.basename(os.path.dirname(path)) != "tuplesky-runs"]
    return sorted(found, key=lambda x: os.path.basename(x[1]))


def read_text(path: str) -> str | None:
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read()
    except OSError:
        return None


def read_run_env(store: str) -> dict[str, str]:
    """run.env, which the job writes into a store: the run's label and
    side, its product commit and its journal profile."""
    text = read_text(os.path.join(store, "run.env")) or ""
    return dict(line.split("=", 1) for line in text.splitlines() if "=" in line)


def command_line(lines) -> list[str] | None:
    """The test's arguments, from the `Command line:` Jepsen logs at a
    test's start, or None when the log has none."""
    lines = iter(lines)
    for line in lines:
        if line.rstrip().endswith("Command line:"):
            try:
                words = shlex.split(next(lines, ""))
            except ValueError:
                return None
            return words[2:] if words[:2] == ["lein", "run"] else None
    return None


def option(argv: list[str] | None, name: str) -> str | None:
    """The last value given for `name`, which is the one the CLI keeps."""
    at = [i for i, a in enumerate(argv or []) if a == name and i + 1 < len(argv)]
    return argv[at[-1] + 1] if at else None


def seed(argv: list[str] | None) -> int | None:
    """The seed the test was given; None when it drew one it didn't say."""
    got = option(argv, "--seed")
    return int(got) if got and got.lstrip("-").isdigit() else None


def features(store: str) -> dict[str, dict[str, list[str] | str]]:
    """The features each voter reported active, by when the harness asked:
    {"genesis": {"n1": [...]}, ...}; a voter with no admin socket has the
    text it left instead."""
    out: dict = {}
    for at in ("genesis", "start", "late", "end"):
        for path in sorted(glob.glob(os.path.join(store, "n*", f"features-{at}.txt"))):
            got = js.read_features(path)
            if got:
                out.setdefault(at, {})[os.path.basename(os.path.dirname(path))] = got.get("active", got.get("none"))
    return out


def voters(store: str, barrier) -> list[str]:
    """Every voter the run shows: the nodes that left files in its store and
    those its barrier names."""
    left = {os.path.basename(p) for p in glob.glob(os.path.join(store, "n*")) if os.path.isdir(p)}
    return sorted(left | {v["node"] for v in (barrier.voters if barrier else [])})


def not_activated(argv: list[str] | None, active: dict, nodes: list[str]) -> list[str]:
    """The voters that don't show every feature the test activated, at setup
    (--activate) or under load (--activate-after SECS:FEATURES), in the last
    status they left. An activation under load that never took hold throws
    nothing, so only the statuses show it."""
    asked = [option(argv, "--activate") or "", (option(argv, "--activate-after") or "").partition(":")[2]]
    wanted = {f for names in asked for f in names.split(",") if f}
    out = []
    for node in nodes:
        known = [got for at in ("end", "late", "start") if isinstance(got := active.get(at, {}).get(node), list)]
        if not wanted <= set(known[0] if known else ()):
            out.append(node)
    return out


def took_effect(op) -> bool:
    """Whether a completed nemesis operation did something to a node: not
    one that met an error, or answered that it found nothing to act on
    (`{}` for a pause of no voter, `:no-leader-named`, `:refused`)."""
    value = op.value.strip()
    return not (op.error.strip() or value in ("", "nil", "{}") or value.startswith((":no-", ":nothing-"))
                or ":refused" in value)


def faults(argv: list[str] | None, ops: list) -> dict:
    """The faults asked for, by the command line, and how many of each the
    nemesis injected. It runs one operation at a time and Jepsen logs each
    twice, as invoked and as completed; the completion says what it did."""
    done = js.fault_ops(ops)[1::2]
    counts = collections.Counter(o.f for o in done if took_effect(o))
    asked = [n for n in (option(argv, "--nemesis") or "none").split(",") if n not in ("", "none")]
    injected = {n: sum(counts[f] for f in NEMESES.get(n, (f":{n}",))) for n in asked}
    for flag, f in CELLS.items():
        if option(argv, flag) not in (None, "0"):
            injected[flag[2:]] = counts[f]
    return {"injected": injected, "completed": dict(sorted(collections.Counter(o.f for o in done).items()))}


def stops(store: str) -> dict[str, list[str]]:
    """The divergence and recovery-cycle stops in each voter's log."""
    out = {}
    for path in sorted(glob.glob(os.path.join(store, "n*", "coordd.log"))):
        if got := STOP.findall(read_text(path) or ""):
            out[os.path.basename(os.path.dirname(path))] = got
    return out


def load(run: dict, side: str, store: str, client: list) -> None:
    """The run's window, completions and latency, as the sweep's tables
    count them."""
    step = sw.read_step(side, run.get("label") or "-", store)
    start, end = sw.window(client)
    run["client_threads"] = len({o.thread for o in client})
    run["window"] = {"start": start.isoformat(), "end": end.isoformat(), "seconds": step.window_s}
    run["completed"] = step.completed
    run["completed_per_s"] = step.completed_per_s and round(step.completed_per_s, 2)
    run["ok_per_s"] = step.ok_per_s and round(step.ok_per_s, 2)
    run["mix"] = {k: round(v, 4) for k, v in step.mix.items()}
    run["latency_ms"] = {k: {"p50": v[0], "p99": v[1]} for k, v in step.latency.items()}


def read_run(system: str, store: str, ws: str, settings=None) -> dict:
    """One run, and whether it stands as evidence. Of the job's settings,
    NODES says how many voters its cluster has and IN_PAIR_BASE what a
    pair's runs were compared with."""
    settings = settings or {}
    cluster = settings.get("NODES") or ""
    env = read_run_env(store)
    run: dict = {"system": system, "store": os.path.relpath(store, ws), "label": env.get("label"),
                 "source": env.get("source"), "profile": env.get("profile")}
    text = read_text(os.path.join(store, "jepsen.log"))
    lines = (text or "").splitlines()
    argv = command_line(lines)
    ops = js.parse_ops(lines)
    run["seed"] = seed(argv)
    run["command"] = argv
    offered = option(argv, "--rate")
    run["offered_per_s"] = None if offered is None else "unthrottled" if float(offered) == 0 else float(offered)
    run["faults"] = faults(argv, ops)
    client = [o for o in ops if not o.process.startswith(":")]
    if client:
        load(run, "head" if system == "tuplesky" else system, store, client)

    why = []
    if (unfit := js.eligibility(store)) is not None:
        why.append(unfit)
    run["test_exit"] = (read_text(os.path.join(store, "test-exit")) or "").strip() or None
    if run["test_exit"] is None:
        why.append("the test's exit status was not recorded")
    results = read_text(os.path.join(store, "results.edn"))
    if results is not None:
        run["valid"], run["anomalies"] = js.parse_results(results)
    if argv is None:
        why.append("no command line in jepsen.log")
    for name, n in run["faults"]["injected"].items():
        if n == 0:
            why.append(f"{name} was asked for and never injected")
    if system == "tuplesky":
        run["features"] = features(store)
        barrier = js.read_barrier(store)
        nodes = voters(store, barrier)
        if not nodes or (cluster.isdigit() and len(nodes) != int(cluster)):
            why.append(f"the run shows {len(nodes)} voters of {cluster or 'an unknown number'}")
        at_genesis = run["features"].get("genesis", {})
        if unknown := [n for n in nodes if not isinstance(at_genesis.get(n), list)]:
            why.append(f"the features at genesis are not known of {', '.join(unknown)}")
        wiped = {v["node"] for v in barrier.wiped} if barrier else set()
        if without := not_activated(argv, run["features"], [n for n in nodes if n not in wiped]):
            why.append(f"the features the test activated are not shown active on {', '.join(without)}")
        if option(argv, "--fill-disk") not in (None, "0"):
            why += jepsen_disk_check.check(store)[0]
        if barrier is None:
            run["barrier"] = None
            why.append("no end-of-run barrier")
        else:
            run["barrier"] = {"result": barrier.result, "waited_s": barrier.waited_s, "bound_s": barrier.bound_s,
                              "target": barrier.target, "behind": [v["node"] for v in barrier.behind],
                              "wiped": [v["node"] for v in barrier.wiped]}
            if barrier.result != "caught-up" or barrier.behind:
                why.append("not every voter caught up at the barrier")
            # A barrier.txt cut short still begins with its result.
            if unnamed := [n for n in nodes if n not in {v["node"] for v in barrier.voters}]:
                why.append(f"the barrier has no row for {', '.join(unnamed)}")
            asked_wipes = 0 if option(argv, "--wipe-leader") in (None, "0") else 1
            if len(wiped) != asked_wipes:
                why.append(f"the barrier lists {len(wiped)} wiped voters where the test wipes {asked_wipes}")
        run["digests"] = {head["at"]: head["result"] for head, *_ in js.read_digests(store) if "at" in head}
        # The job's rule (jepsen.yml's barriers): a build that gives no
        # digest is a failure in the head alone, and not in a pair whose
        # +env: may start the head's binaries as an older build's.
        if "unsupported" in run["digests"].values() and (run["label"] or "").startswith("head") \
                and "+env:" not in (settings.get("IN_PAIR_BASE") or ""):
            why.append("this build gave no state digest, so the voters' states were not compared")
        run["stops"] = stops(store)
        if unread := [n for n in nodes if not read_text(os.path.join(store, n, "coordd.log"))]:
            why.append(f"no coordd log of {', '.join(unread)}, so nothing shows whether it stopped")
        if run["stops"]:
            why.append("a voter stopped on a divergence or a recovery cycle")
        for name in ("source", "profile", "seed"):
            if run[name] is None:
                why.append(f"its {name} is not known")
    run["qualified"] = not why
    run["why_not"] = why
    return run


def host(disk_probe: str | None) -> dict:
    cpu = re.search(r"^model name\s*: (.*)$", read_text("/proc/cpuinfo") or "", re.M)
    memory = re.search(r"^MemTotal:\s*(\d+) kB$", read_text("/proc/meminfo") or "", re.M)
    probe = read_text(disk_probe) if disk_probe else None
    return {"cpu": cpu and cpu[1].strip(), "cpus": os.cpu_count(), "memory_kb": memory and int(memory[1]),
            "kernel": platform.release(), "image": os.environ.get("ImageVersion"),
            "disk": probe.splitlines() if probe else None}


def build(ws: str, disk_probe: str | None = None, env=None) -> dict:
    env = os.environ if env is None else env
    run_id, repo = env.get("GITHUB_RUN_ID"), env.get("GITHUB_REPOSITORY")
    return {
        "manifest": "tuplesky jepsen qualification manifest",
        "version": 1,
        "written": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "job": {"run": run_id, "attempt": env.get("GITHUB_RUN_ATTEMPT"), "event": env.get("GITHUB_EVENT_NAME"),
                "ref": env.get("GITHUB_REF"),
                "url": f"{env.get('GITHUB_SERVER_URL', 'https://github.com')}/{repo}/actions/runs/{run_id}"
                if repo and run_id else None},
        "sources": {
            "tuplesky": git_head(os.path.join(ws, "tuplesky")),
            "tuplesky_base": git_head(os.path.join(ws, "tuplesky-base")),
            "jepsen": git_head(os.path.join(ws, "jepsen")),
            "etcd_test": git_head(os.path.join(ws, "etcd-test")),
        },
        "settings": {k: env[k] for k in SETTINGS if env.get(k)},
        "seed_note": SEED_NOTE,
        "network": {"cluster": "docker containers on one runner", "wan": env.get("WAN") or "none"},
        "host": host(disk_probe),
        "runs": [read_run(system, store, ws, env) for system, store in stores(ws)],
    }


def markdown(m: dict) -> str:
    s = m["sources"]
    out = ["## Qualification manifest", "",
           f"TupleSky `{(s['tuplesky'] or '?')[:12]}`, Jepsen fork `{(s['jepsen'] or '?')[:12]}`. "
           "The job keeps it whole as the artifact `qualification`.", ""]
    if not m["runs"]:
        return "\n".join(out + ["**No run left a store**, so the job qualifies nothing.", ""])
    out += ["| Run | Seed | Faults injected | Offered/s | ok/s | `:valid?` | Qualified |",
            "| --- | --- | --- | ---: | ---: | --- | --- |"]
    for r in m["runs"]:
        injected = ", ".join(f"{k} {n}" for k, n in r["faults"]["injected"].items()) or "none asked"
        out.append(f"| {r['label'] or r['system']} | {'-' if r['seed'] is None else r['seed']} | {injected} "
                   f"| {r['offered_per_s'] or '-'} | {r.get('ok_per_s') or '-'} | {r.get('valid', '-')} "
                   f"| {'yes' if r['qualified'] else 'no: ' + '; '.join(r['why_not'])} |")
    return "\n".join(out + [""])


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--workspace", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--disk-probe")
    a = p.parse_args(argv)
    m = build(a.workspace, a.disk_probe)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(m, f, indent=2)
        f.write("\n")
    text = markdown(m)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(text + "\n")
    print(json.dumps(m, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
