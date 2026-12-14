#!/usr/bin/env python3
"""Read the benchmark's hosts over SSH, from its control host
(docs/operations/aws-benchmark.md).

    bench_hosts.py facts  --cluster DIR --out FACTS.json [--probe DISK_PROBE.py]
    bench_hosts.py rtt    --cluster DIR --out RTT.json [--count N]
    bench_hosts.py sample --cluster DIR --out-dir DIR

DIR is a cluster directory as jepsen/tuplesky/docker/up.sh writes it: a
`nodes` file, one name a line, and `id_ed25519`, the key root on every node
takes. The jepsen job's sampler (cpu_sampler.py) reads the machine it runs
on, which on the docker cluster holds every node; on real hosts it holds
only the clients, so these read the nodes themselves:

* `facts`: each node's CPU model and count, memory, kernel, the filesystem
  under /opt (where every test keeps its stores) and, with --probe,
  disk_probe.py's fdatasync latency there while the disk is idle.
* `rtt`: the round trip between every two nodes, and from this host to
  each, by ping (min / avg / max, ms); its `max_ms` is the largest between
  two nodes, which times etcd's heartbeat on a WAN (jepsen_etcd.sh's
  ETCD_RTT_MS).
* `sample`: each node's first /proc/stat line once a second, stamped with
  this host's clock as it arrives (UNIX seconds), into OUT/NODE.log, until
  it is stopped (SIGTERM or SIGINT); the manifest reads each run's window
  from them (bench_manifest.py).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time


def nodes_of(cluster: str) -> list[str]:
    with open(os.path.join(cluster, "nodes"), encoding="utf-8") as f:
        return [n.strip() for n in f if n.strip()]


def ssh_cmd(cluster: str, node: str, command: str) -> list[str]:
    return ["ssh", "-q", "-i", os.path.join(cluster, "id_ed25519"), "-o", "BatchMode=yes",
            "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
            "-o", "ServerAliveInterval=15", f"root@{node}", command]


def ssh(cluster: str, node: str, command: str, timeout=120, stdin=None) -> str:
    done = subprocess.run(ssh_cmd(cluster, node, command), capture_output=True, text=True,
                          timeout=timeout, input=stdin)
    return done.stdout


FACTS = r"""
echo "cpu_model=$(sed -n 's/^model name[[:space:]]*: //p' /proc/cpuinfo | head -1)"
echo "cpus=$(nproc)"
echo "memory_kb=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)"
echo "kernel=$(uname -r)"
echo "os=$(. /etc/os-release && echo "$PRETTY_NAME")"
echo "opt=$(findmnt -no SOURCE,FSTYPE,OPTIONS -T /opt | head -1)"
echo "clock=$( (chronyc -c tracking 2>/dev/null | cut -d, -f2,5) || echo unknown)"
"""


def facts(cluster: str, probe: str | None) -> dict:
    out = {}
    for node in nodes_of(cluster):
        got = {}
        for line in ssh(cluster, node, FACTS).splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                got[k] = v
        if probe:
            with open(probe, encoding="utf-8") as f:
                script = f.read()
            text = ssh(cluster, node,
                       "d=/opt/bench-disk-probe; mkdir -p $d && cat > /tmp/disk_probe.py && "
                       "python3 /tmp/disk_probe.py $d; rmdir $d", timeout=300, stdin=script)
            got["disk_probe"] = [l for l in text.splitlines() if l.strip()]
        out[node] = got
    return out


PING = re.compile(r"= ([\d.]+)/([\d.]+)/([\d.]+)/")


def ping(cluster: str, node: str | None, target: str, count: int) -> dict | None:
    command = f"ping -n -q -c {count} -i 0.2 {target}"
    text = (ssh(cluster, node, command, timeout=60) if node else
            subprocess.run(command.split(), capture_output=True, text=True, timeout=60).stdout)
    m = PING.search(text)
    return {"min_ms": float(m[1]), "avg_ms": float(m[2]), "max_ms": float(m[3])} if m else None


def rtt(cluster: str, count: int = 10) -> dict:
    nodes = nodes_of(cluster)
    pairs, worst = {}, 0.0
    for i, a in enumerate(nodes):
        for b in nodes[i + 1:]:
            r = ping(cluster, a, b, count)
            pairs[f"{a}-{b}"] = r
            if r:
                worst = max(worst, r["avg_ms"])
    control = {n: ping(cluster, None, n, count) for n in nodes}
    return {"pairs": pairs, "from_control": control, "max_ms": round(worst, 3)}


def sample(cluster: str, out_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    stop = threading.Event()
    procs = []

    def pump(node):
        with open(os.path.join(out_dir, f"{node}.log"), "a", encoding="utf-8") as f:
            while not stop.is_set():
                p = subprocess.Popen(ssh_cmd(cluster, node, "while :; do head -n 1 /proc/stat; sleep 1; done"),
                                     stdout=subprocess.PIPE, text=True)
                procs.append(p)
                for line in p.stdout:
                    if line.startswith("cpu "):
                        f.write(f"{time.time():.3f} {line}")
                        f.flush()
                    if stop.is_set():
                        break
                p.kill()
                if not stop.is_set():
                    time.sleep(2)  # a dropped link: again

    threads = [threading.Thread(target=pump, args=(n,), daemon=True) for n in nodes_of(cluster)]
    for t in threads:
        t.start()

    def end(*_):
        stop.set()
        for p in procs:
            p.kill()

    signal.signal(signal.SIGTERM, end)
    signal.signal(signal.SIGINT, end)
    while not stop.is_set():
        stop.wait(1)
    for t in threads:
        t.join(timeout=5)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("facts")
    f.add_argument("--cluster", required=True)
    f.add_argument("--out", required=True)
    f.add_argument("--probe", default=None)
    r = sub.add_parser("rtt")
    r.add_argument("--cluster", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--count", type=int, default=10)
    s = sub.add_parser("sample")
    s.add_argument("--cluster", required=True)
    s.add_argument("--out-dir", required=True)
    a = p.parse_args(argv)
    if a.cmd == "facts":
        data = facts(a.cluster, a.probe)
    elif a.cmd == "rtt":
        data = rtt(a.cluster, a.count)
    else:
        sample(a.cluster, a.out_dir)
        return 0
    with open(a.out, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2)
    print(json.dumps(data, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
