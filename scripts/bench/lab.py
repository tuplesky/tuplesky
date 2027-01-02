#!/usr/bin/env python3
"""TupleSky builds against etcd with mutual TLS, under one load (TIP-0001).

    scripts/bench/lab.py --out DIR --side NAME=BIN_DIR ... --side etcd=BIN_DIR \
        [--voters 5] [--callers 30] [--ops 40000] [--rounds 3] \
        [--state DIR] [--disks DIR] [--server-cpus 0-2] [--client-cpus 3] [--rtt-ms 0]

Every side is stood up fresh for each run, in rotation: a round runs every
side once and the next round starts one side later, so a drift of the machine
falls on all of them. A side's BIN_DIR holds coordd, coord-harness and
coord-wan-bench, or, for the side whose name starts with `etcd`, etcd and
etcd-bench (adapters/kine/cmd/etcd-bench), which offers the same work.

Servers and clients run on disjoint CPUs when both sets are given, so what a
client costs is not taken from the servers it measures. A reading has the
completed operations a second, the service p50 and p99 of each kind, the
servers' and the client's CPU an operation (utime+stime over the measured
run, warm-up included), and each server's resident and proportional memory
at the end with its high-water mark.

A side's NAME can carry settings after `@`, KEY=VALUE separated by `,`: an
upper-case key is an environment variable of its servers, and any other a
line for a voter's coordd.toml as section.key (runtime.worker_threads=0,
journal.execution_records=facts).

With --starts N, voters 1 to N are killed (SIGKILL) one after another once the
load is done, and started again. The reading has how long each start took, and
the records it read from its local image on.

What limits the servers is the caller's choice. --state on tmpfs with little
CPU leaves the CPU; --state on a disk, or --disks with one that
scripts/bench/slow-disk.sh made with a delay on every flush for each server,
leaves the storage; and --rtt-ms puts a round trip between any two servers and none between a client and its server
(netem on the loopback, both ways, under sudo), which leaves the network.
"""

import argparse
import json
import os
import pathlib
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import time

TICK = os.sysconf("SC_CLK_TCK")


def log(*words):
    print(*words, file=sys.stderr, flush=True)


def cpu_seconds(pid):
    """utime+stime of a process, exited threads included."""
    fields = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / TICK


def thread_cpu(pid):
    """CPU seconds of a process's live threads by name."""
    out = {}
    for task in pathlib.Path(f"/proc/{pid}/task").iterdir():
        try:
            text = (task / "stat").read_text()
        except OSError:
            continue
        name = re.sub(r"[-_ ]?\d+$", "", text[text.index("(") + 1 : text.rindex(")")])
        fields = text.rsplit(")", 1)[1].split()
        out[name] = out.get(name, 0) + (int(fields[11]) + int(fields[12])) / TICK
    return out


def memory(pid):
    """Resident, peak resident and proportional memory in MiB."""
    status = pathlib.Path(f"/proc/{pid}/status").read_text()
    rollup = pathlib.Path(f"/proc/{pid}/smaps_rollup").read_text()
    take = lambda text, key: int(re.search(rf"^{key}:\s+(\d+)", text, re.M)[1]) / 1024
    return {"rss": take(status, "VmRSS"), "hwm": take(status, "VmHWM"),
            "anon": take(status, "RssAnon"), "pss": take(rollup, "Pss")}


def io_bytes(pid):
    text = pathlib.Path(f"/proc/{pid}/io").read_text()
    return {k: int(v) for k, v in re.findall(r"^(\w+): (\d+)", text, re.M)}


def pinned(cpus, argv):
    return ["taskset", "-c", cpus, *argv] if cpus else argv


def free_ports(count):
    held = []
    for _ in range(count):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        held.append(s)
    ports = [s.getsockname()[1] for s in held]
    for s in held:
        s.close()
    return ports


def stop(processes, pids):
    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    end = time.time() + 20
    while time.time() < end and any(pathlib.Path(f"/proc/{p}/exe").exists() and alive(p) for p in pids):
        time.sleep(0.05)
    for pid in pids:
        if alive(pid):
            os.kill(pid, signal.SIGKILL)
    for p in processes:
        if p.poll() is None:
            p.terminate()
        p.wait()


def running(stat):
    """Whether the process or thread of this stat file runs. One that is gone does
    not, and neither does a zombie."""
    try:
        return stat.read_text().rsplit(")", 1)[1].split()[0] not in "ZX"
    except OSError:
        return False


def alive(pid):
    return running(pathlib.Path(f"/proc/{pid}/stat"))


def threads(pid):
    """How many threads `pid` has left. A killed process is a zombie once its first
    thread has ended, and its files stay locked until the others have too."""
    try:
        tasks = list(pathlib.Path(f"/proc/{pid}/task").iterdir())
    except OSError:
        return 0
    return sum(running(task / "stat") for task in tasks)


class NoReading(Exception):
    """A round's servers didn't start or its client gave no report; the other
    rounds still stand."""


class Link:
    """A round trip between servers, and loss: what goes from one to another is
    marked by its ports and leaves through a band of the loopback's queue that
    delays and drops."""

    def __init__(self, rtt_ms, loss):
        self.rtt_ms, self.loss = rtt_ms, loss

    def up(self, rules, ports):
        if not (self.rtt_ms or self.loss):
            return
        self.down()
        table = "\n".join(["table inet lab {", "set servers { type inet_service; elements = { " +
                           ", ".join(map(str, ports)) + " } }", "chain out { type filter hook output priority 0;",
                           *(f"{rule} meta priority set 1:2" for rule in rules), "}", "}"])
        subprocess.run(["sudo", "nft", "-f", "-"], input=table, text=True, check=True)
        tc = ["sudo", "tc", "qdisc", "add", "dev", "lo"]
        subprocess.run([*tc, "root", "handle", "1:", "prio", "bands", "3", "priomap", *["0"] * 16], check=True)
        subprocess.run([*tc, "parent", "1:2", "netem", "limit", "200000", "delay", f"{self.rtt_ms / 2}ms",
                        *(["loss", self.loss] if self.loss else [])], check=True)

    def down(self):
        if self.rtt_ms or self.loss:
            subprocess.run(["sudo", "tc", "qdisc", "del", "dev", "lo", "root"], capture_output=True)
            subprocess.run(["sudo", "nft", "delete", "table", "inet", "lab"], capture_output=True)


def toml(value):
    """A setting's value as TOML has it: a word is a string."""
    return value if re.fullmatch(r"-?[\d.]+|true|false|[\"'\[].*", value) else json.dumps(value)


def start_report(said):
    """What a voter's startup report says of its start: `records` from its local
    image on, `facts` of them that had no rows, and the parts' times."""
    line = lambda name: dict(re.findall(r"(\w+)=(\S+)", re.search(rf"^{name} .*$", said, re.M)[0]))
    storage, replayed, boot = line("storage"), line("replayed"), line("boot")
    parts = ("replay_ms", "recovery_replay_ms", "key_index_ms", "attach_ms", "total_ms")
    return {"records": int(replayed["through"]) - int(storage["baseline"]), "facts": int(replayed.get("facts", 0)),
            **{k: float(boot[k]) for k in parts}}


class TupleSky:
    # Each server has one socket a plane, which it sends from too.
    link_rules = ("udp sport @servers udp dport @servers",)
    named_within = 10  # seconds

    def __init__(self, bins, settings):
        self.bins, self.settings = bins, settings

    def up(self, a, state):
        self.state, self.harness, self.again = state, None, []
        env = dict(os.environ, **{k: v for k, v in self.settings.items() if k.isupper()})
        env.setdefault("COORD_HARNESS_MAX_ADMITTED_PER_SECOND", "1000000")
        subprocess.run([self.bins / "coord-harness", "provision", "--dir", state, "--voters", str(a.voters),
                        "--edge-port", "0", "--journal-profile", a.profile],
                       check=True, env=env, stdout=subprocess.DEVNULL)
        extra = {}
        for key, value in self.settings.items():
            if not key.isupper():
                section, name = key.split(".", 1)
                extra.setdefault(section, []).append(f"{name} = {toml(value)}")
        extra.setdefault("metrics", []).append("interval_seconds = 1")
        if a.workers:
            extra.setdefault("runtime", []).append(f"worker_threads = {a.workers}")
        for config in state.glob("n*/coordd.toml"):
            text = config.read_text()
            for section, lines in extra.items():
                body = "\n".join(lines)
                if re.search(rf"^\[{section}\]", text, re.M):
                    for line in lines:
                        name = line.split(" =")[0]
                        text = re.sub(rf"(?m)^{name} = .*\n", "", text)
                    text = re.sub(rf"(?m)^\[{section}\]$", f"[{section}]\n{body}", text)
                else:
                    text += f"\n[{section}]\n{body}\n"
            config.write_text(text)
        self.harness = subprocess.Popen(
            pinned(a.server_cpus, [str(self.bins / "coord-harness"), "up", "--dir", str(state), "--coordd",
                                   str(self.bins / "coordd"), "--voters", str(a.voters), "--edge-port", "0"]),
            env=env, stdout=open(state / "harness.log", "w"), stderr=subprocess.STDOUT)
        logs = [state / f"n{i}" / "coordd.log" for i in range(1, a.voters + 1)]
        for _ in range(600):
            if all(p.exists() and "coordd phase=live" in p.read_text() for p in logs):
                break
            if self.harness.poll() is not None:
                raise NoReading(f"the harness exited: {(state / 'harness.log').read_text()[-2000:]}")
            time.sleep(0.1)
        else:
            raise NoReading("the domain never came up")
        # The whole mesh: a run that starts while links form reads those.
        time.sleep(1.5)
        voters = json.loads((state / "harness.json").read_text())["voters"]
        self.server_ports = [int(v[plane].rsplit(":", 1)[1]) for v in voters for plane in ("api", "peer")]
        # The harness names its processes once it has started all of them, which
        # can be after they are live. And it goes on without one that stopped.
        end = time.time() + self.named_within
        while len(running := set(self.pids())) != a.voters:
            if time.time() > end:
                raise NoReading(f"{len(running)} of {a.voters} voters run")
            time.sleep(0.1)
        return sorted(running)

    def pids(self):
        """The voters that run, of those that the harness has named so far."""
        named = self.state / "harness.pids"
        pids = [int(p) for p in named.read_text().split()] if named.exists() else []
        return [p for p in pids if alive(p) and
                pathlib.Path(f"/proc/{p}/comm").read_text().strip().startswith("coordd")]

    def load(self, a, state, out):
        return [str(self.bins / "coord-wan-bench"), "--dir", str(state), "--label", "lab", "--durability", a.profile,
                "--warmup-ops", str(a.warmup), "--measured-ops", str(a.ops), "--callers", str(a.callers),
                "--frontends", str(a.voters), "--mix", a.mix, "--keyspace", str(a.keyspace), "--hot-keys",
                str(a.hot_keys), "--value-bytes", str(a.value_bytes), "--deadline-ms", "30000", "--out", str(out)]

    def achieved(self, report):
        done = report["achieved"]
        return done["completed"], done["wall_ns"], done["refused"] + done["unknown"] + done["abandoned"]

    def start_again(self, a, pid, out):
        """Kill the voter `pid` and start it as it was started."""
        proc = pathlib.Path(f"/proc/{pid}")
        split = lambda name: [os.fsdecode(x) for x in (proc / name).read_bytes().split(b"\0") if x]
        argv, env = split("cmdline"), dict(x.split("=", 1) for x in split("environ"))
        os.kill(pid, signal.SIGKILL)
        while alive(pid) or threads(pid):
            time.sleep(0.01)
        began = time.monotonic()
        with open(out, "w") as said:
            self.again.append(subprocess.Popen(pinned(a.server_cpus, argv), env=env, stdout=said,
                                               stderr=subprocess.STDOUT))
        while "coordd phase=live" not in out.read_text():
            if self.again[-1].poll() is not None or time.monotonic() > began + 120:
                raise NoReading(f"a killed voter didn't come back: {out.read_text()[-2000:]}")
            time.sleep(0.01)
        return {"live_ms": round((time.monotonic() - began) * 1000), **start_report(out.read_text())}

    def down(self):
        stop([*([self.harness] if self.harness else []), *self.again], [*self.pids(), *(p.pid for p in self.again)])


class Etcd:
    # A connection between members has a peer port at the end that accepted it.
    link_rules = ("tcp sport @servers", "tcp dport @servers")

    def __init__(self, bins, settings):
        self.bins, self.settings = bins, settings

    def certificates(self, state):
        ssl = lambda *w: subprocess.run(["openssl", *w], check=True, cwd=state, capture_output=True)
        ssl("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", "ca.key")
        ssl("req", "-x509", "-new", "-key", "ca.key", "-subj", "/CN=lab", "-days", "2", "-out", "ca.pem")
        (state / "ext").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n")
        for name in ("member", "client"):
            ssl("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", f"{name}.key")
            ssl("req", "-new", "-key", f"{name}.key", "-subj", f"/CN={name}", "-out", f"{name}.csr")
            ssl("x509", "-req", "-in", f"{name}.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
                "-days", "2", "-extfile", "ext", "-out", f"{name}.pem")

    def up(self, a, state):
        self.members = []
        self.certificates(state)
        ports = free_ports(2 * a.voters)
        self.clients = [f"https://127.0.0.1:{p}" for p in ports[: a.voters]]
        peers = [f"https://127.0.0.1:{p}" for p in ports[a.voters :]]
        # Numbered from 1, as the servers' disks are (`one`).
        cluster = ",".join(f"n{i}={u}" for i, u in enumerate(peers, 1))
        env = dict(os.environ, **{k: v for k, v in self.settings.items() if k.isupper()})
        for i, (client, peer) in enumerate(zip(self.clients, peers), 1):
            tls = [f"--{p}{k}={state}/{v}" for p in ("", "peer-") for k, v in
                   (("cert-file", "member.pem"), ("key-file", "member.key"), ("trusted-ca-file", "ca.pem"))]
            argv = [str(self.bins / "etcd"), f"--name=n{i}", f"--data-dir={state}/n{i}",
                    f"--listen-client-urls={client}", f"--advertise-client-urls={client}",
                    f"--listen-peer-urls={peer}", f"--initial-advertise-peer-urls={peer}",
                    f"--initial-cluster={cluster}", "--initial-cluster-state=new", "--client-cert-auth",
                    "--peer-client-cert-auth", "--log-level=error", *tls]
            self.members.append(subprocess.Popen(pinned(a.server_cpus, argv), env=env, stderr=subprocess.STDOUT,
                                                 stdout=open(state / f"n{i}.log", "w")))
        probe = [str(self.bins / "etcdctl"), f"--endpoints={','.join(self.clients)}", f"--cacert={state}/ca.pem",
                 f"--cert={state}/client.pem", f"--key={state}/client.key", "endpoint", "health"]
        for _ in range(100):
            if subprocess.run(probe, capture_output=True).returncode == 0:
                break
            time.sleep(0.2)
        else:
            raise NoReading("etcd never became healthy")
        time.sleep(1)
        self.state = state
        self.server_ports = ports[a.voters :]
        return [m.pid for m in self.members]

    def load(self, a, state, out):
        return [str(self.bins / "etcd-bench"), f"-endpoints={','.join(self.clients)}", f"-ca={state}/ca.pem",
                f"-cert={state}/client.pem", f"-key={state}/client.key", f"-warmup-ops={a.warmup}",
                f"-measured-ops={a.ops}", f"-callers={a.callers}", f"-mix={a.mix}", f"-keyspace={a.keyspace}",
                f"-hot-keys={a.hot_keys}", f"-value-bytes={a.value_bytes}", "-deadline=30s", f"-out={out}"]

    def achieved(self, report):
        done = report["achieved"]
        return done["completed"], done["wall_ns"], done["failed"]

    def down(self):
        stop(self.members, [m.pid for m in self.members])


def clear(a, state):
    shutil.rmtree(state, ignore_errors=True)
    for i in range(1, a.voters + 1) if a.disks else ():
        shutil.rmtree(a.disks / str(i) / "store", ignore_errors=True)


def one(a, round_, name, side, run_dir, state):
    clear(a, state)
    state.mkdir(parents=True)
    for i in range(1, a.voters + 1) if a.disks else ():
        store = a.disks / str(i) / "store"
        store.mkdir()
        (state / f"n{i}").symlink_to(store)
    run_dir.mkdir(parents=True, exist_ok=True)
    link = Link(a.rtt_ms, a.loss)
    try:
        pids = side.up(a, state)
        link.up(side.link_rules, side.server_ports)
        idle = [memory(p) for p in pids]
        before = [cpu_seconds(p) for p in pids]
        threads = [thread_cpu(p) for p in pids]
        io = [io_bytes(p) for p in pids]
        report_path = run_dir / "client.json"
        client = subprocess.Popen(pinned(a.client_cpus, side.load(a, state, report_path)),
                                  stderr=open(run_dir / "client.log", "w"), stdout=subprocess.DEVNULL)
        perf = None
        if a.perf:
            time.sleep(2)
            perf = subprocess.Popen(["perf", "record", "-F", a.perf_hz, "-g", "--call-graph", a.perf, "-o",
                                     str(run_dir / "perf.data"), "-p", ",".join(map(str, pids)), "--", "sleep", "6"],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        _, status, usage = os.wait4(client.pid, 0)
        client.returncode = os.waitstatus_to_exitcode(status)
        if perf:
            perf.wait()
        if stopped := sum(not alive(p) for p in pids):
            raise NoReading(f"{stopped} of {len(pids)} servers stopped during the run")
        after = [cpu_seconds(p) for p in pids]
        threads_after = [thread_cpu(p) for p in pids]
        io_after = [io_bytes(p) for p in pids]
        mem = [memory(p) for p in pids]
        if client.returncode:
            raise NoReading(f"the client failed: {(run_dir / 'client.log').read_text()[-2000:].strip()}")
        for i in range(1, a.voters + 1) if a.disks else ():
            if not any((a.disks / str(i) / "store").iterdir()):
                raise NoReading(f"server {i} kept nothing on its disk")
        starts = []
        for i, pid in enumerate(pids[: a.starts] if isinstance(side, TupleSky) else [], 1):
            starts.append(side.start_again(a, pid, run_dir / f"start-{i}.log"))
    finally:
        # The last metrics line is printed after the load.
        time.sleep(1.2 if isinstance(side, TupleSky) else 0)
        side.down()
        link.down()
        for source in [*state.glob("n*/coordd.log"), *state.glob("n*.log")]:
            stem = source.parent.name + ".log" if source.name == "coordd.log" else source.name
            shutil.copy(source, run_dir / stem)
    report = json.loads(report_path.read_text())
    done, wall, bad = side.achieved(report)
    every = a.ops + a.warmup
    split = {}
    for start, end in zip(threads, threads_after):
        for thread, seconds in end.items():
            split[thread] = split.get(thread, 0) + seconds - start.get(thread, 0)
    reading = {
        "side": name, "round": round_, "ops_per_s": done / (wall / 1e9), "not_completed": bad, "wall_s": wall / 1e9,
        "server_us_per_op": sum(b - x for b, x in zip(after, before)) / every * 1e6,
        "server_us_per_op_each": [round((b - x) / every * 1e6, 1) for b, x in zip(after, before)],
        "client_us_per_op": (usage.ru_utime + usage.ru_stime) / every * 1e6,
        "threads_us_per_op": {k: round(v / every * 1e6, 1) for k, v in sorted(split.items(), key=lambda i: -i[1])},
        "write_bytes_per_op": sum(b["write_bytes"] - x["write_bytes"] for b, x in zip(io_after, io)) / every,
        "wchar_per_op": sum(b["wchar"] - x["wchar"] for b, x in zip(io_after, io)) / every,
        "syscw_per_op": sum(b["syscw"] - x["syscw"] for b, x in zip(io_after, io)) / every,
        "memory_mib": {k: round(statistics.mean(m[k] for m in mem), 1) for k in mem[0]},
        "idle_rss_mib": round(statistics.mean(m["rss"] for m in idle), 1),
        "latency_ms": {kind: {q: path["service"][f"{q}_ns"] / 1e6 for q in ("p50", "p99", "p999")}
                       for kind, path in report["paths"].items()},
        "starts": starts,
    }
    (run_dir / "reading.json").write_text(json.dumps(reading, indent=2))
    if not a.keep:
        clear(a, state)
    return reading


NONE = "–"


def paired(readings, name, reference, value):
    """`value` against the reference's of the same round: mean and range. A
    round whose reference did nothing has no ratio."""
    of = {r["round"]: value(r) for r in readings if r["side"] == reference}
    ratios = [value(r) / of[r["round"]] for r in readings if r["side"] == name and of.get(r["round"])]
    if name == reference:
        return ""
    return f"{statistics.mean(ratios):.2f}x ({min(ratios):.2f}–{max(ratios):.2f})" if ratios else NONE


def starts_table(readings, order):
    """How long a killed voter took to start, and the time a record it read."""
    lines = ["| side | starts | records, median | of facts | start ms, median (range) | reading them, µs a record |",
             "|" + " --- |" * 6]
    for name in order:
        starts = [s for r in readings if r["side"] == name for s in r.get("starts", ())]
        if not starts:
            continue
        of = lambda k: [s[k] for s in starts]
        records = sum(of("records"))
        read = sum(of("recovery_replay_ms")) + sum(of("replay_ms"))
        total = of("total_ms")
        lines.append(f"| {name} | {len(starts)} | {statistics.median(of('records')):,.0f} | "
                     f"{sum(of('facts')) / records if records else 0:.0%} | {statistics.median(total):,.0f} "
                     f"({min(total):,.0f}–{max(total):,.0f}) | {read * 1000 / records if records else 0:.1f} |")
    return "\n".join(lines)


def table(readings, order, reference):
    kinds = [k for k in ("get", "put", "contended-transaction", "transaction", "scan")
             if any(k in r["latency_ms"] for r in readings)]
    short = {"contended-transaction": "cas", "transaction": "txn"}
    head = ["side", "ops/s", f"vs {reference}, by round"] + [f"{short.get(k, k)} p50/p99 ms" for k in kinds] + \
           ["server µs/op", "client µs/op", "RSS / peak / PSS MiB", "failed"]
    lines = ["| " + " | ".join(head) + " |", "|" + " --- |" * len(head)]
    mean = lambda rows, f: statistics.mean(f(r) for r in rows)
    for name in order:
        rows = [r for r in readings if r["side"] == name]
        if not rows:
            continue
        rate = mean(rows, lambda r: r["ops_per_s"])
        cells = [name, f"{rate:,.0f}", paired(readings, name, reference, lambda r: r["ops_per_s"])]
        for k in kinds:
            # A client reports no kind of operation that it never completed.
            having = [r["latency_ms"][k] for r in rows if k in r["latency_ms"]]
            cells.append(" / ".join(f"{mean(having, lambda of: of[q]):.1f}" for q in ("p50", "p99")) if having else NONE)
        cells += [f"{mean(rows, lambda r: r['server_us_per_op']):.0f}", f"{mean(rows, lambda r: r['client_us_per_op']):.0f}",
                  " / ".join(f"{mean(rows, lambda r: r['memory_mib'][m]):.0f}" for m in ("rss", "hwm", "pss")),
                  str(sum(r["not_completed"] for r in rows))]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=pathlib.Path, required=True)
    p.add_argument("--side", action="append", required=True, help="NAME[@SETTINGS]=BIN_DIR")
    p.add_argument("--reference", default="", help="the side the others are compared with; etcd if there is one")
    p.add_argument("--state", type=pathlib.Path, default=pathlib.Path("/dev/shm/tuplesky-lab"))
    p.add_argument("--disks", type=pathlib.Path,
                   help="a directory with one filesystem a server, 1 to --voters: server N keeps its store on DISKS/N")
    p.add_argument("--voters", type=int, default=5)
    p.add_argument("--callers", type=int, default=30)
    p.add_argument("--ops", type=int, default=30000)
    p.add_argument("--warmup", type=int, default=1000)
    p.add_argument("--rounds", type=int, default=2)
    p.add_argument("--mix", default="put=33,get=34,contended=33")
    p.add_argument("--keyspace", type=int, default=1000)
    p.add_argument("--hot-keys", type=int, default=3)
    p.add_argument("--value-bytes", type=int, default=32)
    p.add_argument("--profile", default="replay", choices=("replay", "strict"))
    p.add_argument("--workers", type=int, default=0, help="Tokio workers a voter; 0 leaves the daemon's default")
    p.add_argument("--rtt-ms", type=float, default=0, help="round trip between any two servers")
    p.add_argument("--loss", default="", help="loss each way between servers, as netem takes it (0.1%%), of packets that may be "
                   "as long as a message: docs/operations/etcd-lab.md")
    p.add_argument("--server-cpus", default="")
    p.add_argument("--client-cpus", default="")
    p.add_argument("--perf", default="", help="record the servers for 6 s with this call graph (fp, dwarf)")
    p.add_argument("--perf-hz", default="499")
    p.add_argument("--starts", type=int, default=0, help="voters to kill and start again once the load is done")
    p.add_argument("--keep", action="store_true", help="keep the last run's state directory")
    a = p.parse_args()
    a.out = a.out.resolve()
    a.disks = a.disks and a.disks.resolve()
    sides = {}
    for spec in a.side:
        label, _, bins = spec.rpartition("=")
        base, _, settings = label.partition("@")
        parsed = dict(s.split("=", 1) for s in settings.split(",") if s)
        kind = Etcd if base.startswith("etcd") else TupleSky
        sides[label] = kind(pathlib.Path(bins).resolve(), parsed)
    names = list(sides)
    reference = a.reference or next((n for n in names if n.startswith("etcd")), names[0])
    readings, broken = [], []
    for round_ in range(a.rounds):
        for step in range(len(names)):
            name = names[(round_ + step) % len(names)]
            # A side of many settings has a name longer than a file may.
            slug = f"{names.index(name) + 1}-" + re.sub(r"[^\w.-]+", "_", name)[:80]
            try:
                r = one(a, round_ + 1, name, sides[name], a.out / f"{round_ + 1}-{slug}", a.state)
            except (NoReading, OSError, subprocess.SubprocessError) as e:
                # Named beside the table, and the lab's own failure once it is done.
                broken.append(f"round {round_ + 1} {name}: {e}")
                log(broken[-1])
                continue
            readings.append(r)
            log(f"round {round_ + 1} {name}: {r['ops_per_s']:,.0f} ops/s, server {r['server_us_per_op']:.0f} µs/op, "
                f"client {r['client_us_per_op']:.0f}, rss {r['memory_mib']['rss']:.0f}, failed {r['not_completed']}")
    starts = ["", starts_table(readings, names)] if a.starts else []
    text = "\n".join([table(readings, names, reference), *starts, *(f"\nNo reading: {b}" for b in broken)])
    (a.out / "readings.json").write_text(json.dumps({"args": {k: str(v) for k, v in vars(a).items()}, "readings": readings,
                                                     "broken": broken}, indent=2))
    (a.out / "table.md").write_text(text + "\n")
    print(text)
    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
