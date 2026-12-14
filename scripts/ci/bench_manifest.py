#!/usr/bin/env python3
"""The real-host benchmark's qualification manifest (#312, D; #313 T6b;
docs/operations/aws-benchmark.md).

    bench_manifest.py --workspace WS --env ENV --out MANIFEST.json
        [--plan PLAN.json] [--state STATE.json] [--facts FACTS.json]
        [--rtt RTT.json] [--hosts-cpu DIR] [--labels LABELS.json]
        [--cluster aws|docker]

WS is the workspace the jepsen job's steps ran in (tuplesky/, jepsen/ and
etcd-test/ under it), ENV the settings they ended with
(workflow_steps.py --env-out). It writes, as JSON, and as Markdown to
$GITHUB_STEP_SUMMARY when set:

* the sources: TupleSky's, the Jepsen fork's and the etcd test's commits
  as checked out, and the etcd version the run resolved;
* the settings the steps ran with (scenario, workload, faults, network,
  time limit, clients, rate, journal profile, checkpoint interval,
  features asked and each run's features at genesis, workers, store, the
  etcd baseline), and that there is no seed to give: Jepsen draws its
  operations from the JVM's unseeded randomness, so a run is its history,
  kept in its store;
* the hosts: where each ran (region, zone, instance type and image), its
  CPU, memory, kernel and system, the filesystem its stores sat on and its
  idle fdatasync latency, and the round trips between them;
* each run: its system, its clients and offered rate, what it completed
  and at what rate, its latency by kind, the busy cores of every node over
  its workload and the servers' CPU per completed operation from them, and
  the eligibility rule's verdict (jepsen_summary.eligibility: exit status
  0, client operations logged, `:valid? true`), the same rule T6a's tables
  apply;
* at each step, TupleSky's mean completions a second over its eligible
  runs against the sweep's own baseline's (`--baseline`: etcd with TLS
  under `beside+tls`), each run labelled as the sweep labelled it
  (--labels, jepsen_sweep.py's JEPSEN_SWEEP_LABELS), so side rows never
  enter it, and whether it meets or beats it: milestone 1's question,
  asked on real hosts. A step without eligible runs of both says which is
  missing; without labels there is no verdict, and it says so.
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
import statistics
import subprocess
import sys

import jepsen_summary as js
import jepsen_sweep as sw

USER_HZ = 100
SEED_NOTE = ("none: Jepsen draws its operations from the JVM's unseeded randomness, so a run is its "
             "history, kept in its store (jepsen.log, history.edn)")


def git_head(path: str) -> str:
    try:
        return subprocess.run(["git", "-C", path, "rev-parse", "HEAD"], capture_output=True, text=True,
                              timeout=30).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def read_json(path):
    if not path or not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def read_env(path) -> dict:
    out = {}
    if path and os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            out = json.load(f)
    return out


def stores(ws: str) -> list[tuple[str, str]]:
    """(system, store) for every run, in the order they started (Jepsen
    names a run's directory by its start time)."""
    found = []
    for system, root in (("tuplesky", "jepsen/tuplesky/store"), ("etcd", "etcd-test/store")):
        for path in glob.glob(os.path.join(ws, root, "*", "[0-9]*")):
            if os.path.isdir(path) and not os.path.islink(path):
                found.append((system, path))
    return sorted(found, key=lambda x: os.path.basename(x[1]))


def read_labels(path: str | None) -> dict | None:
    """The sweep's own labels (jepsen_sweep.py with JEPSEN_SWEEP_LABELS):
    {"baseline": SIDE, "by_store": {realpath: {"side", "step", "rep"}}}, or
    None when the sweep wrote none."""
    if not path or not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        got = json.load(f)
    return {"baseline": got["baseline"],
            "by_store": {r["store"]: {"side": r["side"], "step": r["step"], "rep": r["rep"]} for r in got["runs"]}}


def load_samples(directory: str | None) -> dict[str, list[tuple[float, int, int]]]:
    """node -> [(time, busy jiffies, all jiffies)] from bench_hosts.py sample."""
    out = {}
    if not directory or not os.path.isdir(directory):
        return out
    for path in glob.glob(os.path.join(directory, "*.log")):
        rows = []
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                parts = line.split()
                if len(parts) < 6 or parts[1] != "cpu":
                    continue
                try:
                    t = float(parts[0])
                    vals = [int(x) for x in parts[2:]]
                except ValueError:
                    continue
                idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
                # guest and guest_nice are already counted in user and nice.
                total = sum(vals[:8])
                rows.append((t, total - idle, total))
        out[os.path.splitext(os.path.basename(path))[0]] = rows
    return out


def busy_cores(rows, start: float, end: float) -> float | None:
    """Busy cores over [start, end]: the samples nearest inside it."""
    inside = [r for r in rows if start <= r[0] <= end]
    if len(inside) < 2:
        return None
    a, b = inside[0], inside[-1]
    if b[0] <= a[0]:
        return None
    return round((b[1] - a[1]) / USER_HZ / (b[0] - a[0]), 3)


def utc_seconds(t: dt.datetime) -> float:
    return t.replace(tzinfo=dt.timezone.utc).timestamp()


def read_run(system: str, store: str, samples: dict, ws: str, labels: dict | None) -> dict:
    """One run. Its side and step are the sweep's own label for its store
    (head, etcd-tls, etcd, etcd-tlsauth, etcd-snapN; the clients), so the
    manifest compares the runs the sweep's table does; a store the sweep
    did not label has none, and enters no comparison."""
    lab = (labels or {}).get("by_store", {}).get(os.path.realpath(store))
    run = {"system": system, "side": lab["side"] if lab else None, "step": lab["step"] if lab else None,
           "store": os.path.relpath(store, ws), "eligible": False}
    run["why_not"] = js.eligibility(store)
    run["eligible"] = run["why_not"] is None
    exit_path = os.path.join(store, "test-exit")
    if os.path.exists(exit_path):
        with open(exit_path, encoding="utf-8") as f:
            run["test_exit"] = f.read().strip()
    results = os.path.join(store, "results.edn")
    if os.path.exists(results):
        with open(results, encoding="utf-8", errors="replace") as f:
            run["valid"], run["anomalies"] = js.parse_results(f.read())
    log = os.path.join(store, "jepsen.log")
    if not os.path.exists(log):
        return run
    with open(log, encoding="utf-8", errors="replace") as f:
        ops = js.parse_ops(f.readlines())
    client = [o for o in ops if not o.process.startswith(":")]
    if not client:
        return run
    step = sw.read_step(run["side"] or ("head" if system == "tuplesky" else "etcd"), run["step"] or "-", store)
    start, end = sw.window(client)
    run["client_threads"] = len({o.thread for o in client})
    run["window"] = {"start": start.isoformat(), "end": end.isoformat(), "seconds": step.window_s}
    run["completed"] = step.completed
    run["completed_per_s"] = step.completed_per_s and round(step.completed_per_s, 2)
    run["ok_per_s"] = step.ok_per_s and round(step.ok_per_s, 2)
    run["mix"] = {k: round(v, 4) for k, v in step.mix.items()}
    run["latency_ms"] = {k: {"p50": v[0], "p99": v[1]} for k, v in step.latency.items()}
    cores = {n: busy_cores(rows, utc_seconds(start), utc_seconds(end)) for n, rows in sorted(samples.items())}
    run["busy_cores"] = cores
    known = [c for c in cores.values() if c is not None]
    if known and step.completed and len(known) == len(cores) and step.window_s:
        run["servers_cpu_ms_per_op"] = round(sum(known) * step.window_s * 1000 / step.completed, 4)
    features = os.path.join(store, "features-genesis.txt")
    if os.path.exists(features):
        with open(features, encoding="utf-8", errors="replace") as f:
            run["features_at_genesis"] = f.read().strip()[:2000]
    return run


def verdict(runs: list[dict], labels: dict | None) -> dict:
    """At each step: TupleSky's (the head's) mean completions a second over
    its eligible runs, the sweep's baseline's (etcd-tls under
    `beside+tls`), and their ratio. Side rows (plain etcd beside TLS,
    etcd-tlsauth, etcd-snapN) never enter it. A step without eligible runs
    of both says which is missing."""
    if labels is None:
        return {"baseline": None, "steps": [],
                "missing": "the sweep wrote no labels (JEPSEN_SWEEP_LABELS), so no run is compared"}
    baseline = labels["baseline"]
    steps = []
    order = []
    for r in runs:
        if r["step"] and r["step"] not in order:
            order.append(r["step"])
    for step in order:
        def mean(side):
            xs = [r["completed_per_s"] for r in runs
                  if r["side"] == side and r["step"] == step and r["eligible"] and r.get("completed_per_s")]
            return (round(statistics.mean(xs), 2), len(xs)) if xs else (None, 0)
        ts, n_ts = mean("head")
        base, n_base = mean(baseline)
        row = {"step": step, "tuplesky_completed_per_s": ts, "tuplesky_runs": n_ts,
               "baseline_completed_per_s": base, "baseline_runs": n_base}
        if ts and base:
            row["ratio"] = round(ts / base, 3)
            row["meets_or_beats"] = ts >= base
        else:
            row["missing"] = " and ".join(
                w for w, n in (("TupleSky", n_ts), (baseline, n_base)) if not n) + ": no eligible run"
        steps.append(row)
    out = {"baseline": baseline, "steps": steps}
    if not steps:
        out["missing"] = "the sweep labelled no run"
    return out


SETTINGS = ("SCENARIO", "WORKLOAD", "NEMESIS", "WAN", "TIME_LIMIT", "IN_CONCURRENCY", "SWEEP", "RATE",
            "PROFILE", "COORD_HARNESS_CHECKPOINT_AFTER_RECORDS", "IN_FEATURES", "IN_VOTER_WORKERS", "STORE",
            "ETCD_VERSION",
            "ETCD_HEADLINE", "ETCD_SIDE_ROWS", "ETCD_RTT_MS", "REGISTER_MIX", "KEY_COUNT", "RECOVERY_TIME",
            "JEPSEN_REF", "ETCD_TEST_REF")


def build(a) -> dict:
    env = read_env(a.env)
    plan, state = read_json(a.plan), read_json(a.state)
    facts, rtt = read_json(a.facts) or {}, read_json(a.rtt)
    samples = load_samples(a.hosts_cpu)
    hosts = {}
    if state:
        for h in state.get("hosts", []):
            hosts[h["name"]] = {k: h.get(k) for k in ("role", "region", "zone", "type", "instance_id", "image",
                                                       "image_name", "private_ip")}
    for node, got in facts.items():
        hosts.setdefault(node, {}).update(got)
    labels = read_labels(a.labels)
    runs = [read_run(system, store, samples, a.workspace, labels) for system, store in stores(a.workspace)]
    return {
        "manifest": "tuplesky real-host benchmark qualification manifest",
        "version": 1,
        "written": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "cluster": a.cluster,
        "sources": {
            "tuplesky": git_head(os.path.join(a.workspace, "tuplesky")),
            "jepsen": git_head(os.path.join(a.workspace, "jepsen")),
            "etcd_test": {"repo": env.get("ETCD_TEST_REPO", ""),
                          "commit": git_head(os.path.join(a.workspace, "etcd-test"))},
            "etcd_version": env.get("ETCD_VERSION", ""),
        },
        "settings": {k: env[k] for k in SETTINGS if k in env},
        "seed": SEED_NOTE,
        "network": {"shape": (plan or {}).get("shape", a.cluster),
                    "regions": [r["name"] for r in (plan or {}).get("regions", [])],
                    "round_trips": rtt},
        "hosts": hosts,
        "cost_ceiling_usd": (plan or {}).get("cost", {}).get("ceiling_usd"),
        "runs": runs,
        "verdict": verdict(runs, labels),
    }


def fmt(x, spec=".0f"):
    return "-" if x is None else format(x, spec)


def markdown(m: dict) -> str:
    out = [f"## Qualification manifest ({m['cluster']})", ""]
    s = m["sources"]
    out.append(f"TupleSky `{s['tuplesky'][:12]}`, Jepsen fork `{s['jepsen'][:12]}`, "
               f"etcd {s['etcd_version'] or '?'} with its test `{s['etcd_test']['commit'][:12]}`. "
               f"Network: {m['network']['shape']}"
               + (f" over {', '.join(m['network']['regions'])}" if m["network"]["regions"] else "")
               + (f", largest round trip between nodes {m['network']['round_trips']['max_ms']} ms"
                  if m["network"].get("round_trips") else "") + ".")
    if m.get("cost_ceiling_usd") is not None:
        out.append(f"Cost ceiling as planned: ${m['cost_ceiling_usd']:.2f}.")
    v = m["verdict"]
    if v.get("missing") and not v["steps"]:
        out += ["", f"**No verdict:** {v['missing']}."]
    else:
        out += ["", f"| Clients | TupleSky completed/s | runs | {v['baseline']} completed/s | runs | Ratio | Meets or beats |",
                "| --- | ---: | ---: | ---: | ---: | ---: | --- |"]
        for row in v["steps"]:
            verdict_cell = ("yes" if row["meets_or_beats"] else "no") if "ratio" in row else f"- ({row['missing']})"
            out.append(f"| {row['step']} | {fmt(row['tuplesky_completed_per_s'])} | {row['tuplesky_runs']} "
                       f"| {fmt(row['baseline_completed_per_s'])} | {row['baseline_runs']} | {fmt(row.get('ratio'), '.3f')} "
                       f"| {verdict_cell} |")
    out += ["", "| Run | Step | Completed/s | Servers' CPU ms/op | Busy cores (each node) | Eligible |",
            "| --- | ---: | ---: | ---: | --- | --- |"]
    for r in m["runs"]:
        cores = ", ".join(f"{n} {fmt(c, '.2f')}" for n, c in (r.get("busy_cores") or {}).items()) or "-"
        out.append(f"| {r['side'] or 'unlabelled ' + r['system']} `{os.path.basename(r['store'])}` | {r['step'] or '-'} "
                   f"| {fmt(r.get('completed_per_s'))} | {fmt(r.get('servers_cpu_ms_per_op'), '.3f')} | {cores} "
                   f"| {'yes' if r['eligible'] else 'no: ' + (r['why_not'] or '')} |")
    if m["hosts"]:
        out += ["", "| Host | Where | Type | CPU | Memory | Kernel | Stores on |", "| --- | --- | --- | --- | ---: | --- | --- |"]
        for name, h in sorted(m["hosts"].items()):
            mem = f"{int(h['memory_kb']) // 1024 // 1024} GiB" if str(h.get("memory_kb", "")).isdigit() else "-"
            out.append(f"| {name} | {h.get('zone') or '-'} | {h.get('type') or '-'} | {h.get('cpu_model', '-')} "
                       f"x{h.get('cpus', '?')} | {mem} | {h.get('kernel', '-')} | {h.get('opt', '-')} |")
    out.append("")
    return "\n".join(out)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--workspace", required=True)
    p.add_argument("--env", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--plan")
    p.add_argument("--state")
    p.add_argument("--facts")
    p.add_argument("--rtt")
    p.add_argument("--hosts-cpu")
    p.add_argument("--labels", help="the sweep's labels, as jepsen_sweep.py writes them to JEPSEN_SWEEP_LABELS")
    p.add_argument("--cluster", choices=["aws", "docker"], default="aws")
    a = p.parse_args(argv)
    m = build(a)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(m, f, indent=2)
    text = markdown(m)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(text + "\n")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
