"""Place Jepsen and all its shims off the servers. Check actual threads while the clients run."""
import json
import os
from pathlib import Path
import sys
import time


def fmt(cpus):
    return ",".join(map(str, sorted(cpus)))


def layout(groups, single):
    # Never put a known SMT sibling of a client CPU on the server side.
    assert len(groups) >= 2 and sum(map(len, groups)) >= 4, groups
    clients = set()
    for g in reversed(groups):
        clients.update(g)
        if len(clients) >= 2:
            break
    servers = sorted(set.union(*groups) - clients)
    assert len(servers) >= 2, groups
    return servers[:1 if single else 2], sorted(clients)[:2]


def plan():
    groups = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        d = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        siblings = (d / "thread_siblings_list").read_text().strip()
        groups.setdefault(siblings, set()).add(cpu)
    srv, cli = layout(list(groups.values()), os.environ["CELL"] == "cpu")
    print("TOPOLOGY", json.dumps([sorted(g) for g in groups.values()]))
    print("MASKS", fmt(srv), fmt(cli))
    with open(os.environ["GITHUB_ENV"], "a") as f:
        print("SERVER_CPUS=" + fmt(srv), file=f)
        print("CLIENT_CPUS=" + fmt(cli), file=f)


def ticks():
    # user, nice, system, idle, iowait, irq, softirq, steal (guest already counted).
    out = {}
    for line in Path("/proc/stat").read_text().splitlines():
        key, *fields = line.split()
        if key.startswith("cpu") and key[3:].isdigit():
            out[int(key[3:])] = list(map(int, fields[:8]))
    return out


def sample(allowed):
    seen = dict.fromkeys(allowed, 0)
    threads = dict.fromkeys(allowed, 0)
    wrong = set()
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            name = Path("/proc", pid, "comm").read_text().strip()
            if name not in allowed:
                continue
            seen[name] += 1
            for tid in os.listdir(f"/proc/{pid}/task"):
                try:
                    mask = os.sched_getaffinity(int(tid))
                except ProcessLookupError:
                    continue
                threads[name] += 1
                if not mask or not mask <= allowed[name]:
                    wrong.add((name, fmt(mask)))
        except (PermissionError, ProcessLookupError, FileNotFoundError):
            continue
    return seen, threads, sorted(wrong)


def monitor(marker, duration, side):
    srv = set(map(int, os.environ["SERVER_CPUS"].split(",")))
    cli = set(map(int, os.environ["LOAD_CPUS"].split(",")))
    assert not srv & cli
    allowed = {"coordd": srv, "etcd": srv, "java": cli, "coord-jepsen": cli}
    limit = time.monotonic() + 180
    while time.monotonic() < limit:
        try:
            start = int(marker.read_text()) / 1e9
            if 0 <= time.monotonic() - start < 1:
                break
        except (FileNotFoundError, ValueError):
            pass
        time.sleep(.03)
    else:
        raise RuntimeError("missing workload marker")
    first = ticks()
    rows = []
    # Sample during the workload, avoiding startup and teardown.
    for sec in range(2, duration - 1, 2):
        time.sleep(max(0, start + sec - time.monotonic()))
        seen, threads, wrong = sample(allowed)
        rows.append([round(time.monotonic() - start, 3), seen, threads, wrong])
    time.sleep(max(0, start + duration - .1 - time.monotonic()))
    last = ticks()

    def activity(cpus):
        def one(c):
            delta = [b - a for a, b in zip(first[c], last[c])]
            return sum(delta[:3] + delta[5:7]) / sum(delta)
        return [round(one(c), 4) for c in sorted(cpus)]

    srv_name = "etcd" if side == "etcd" else "coordd"
    other = "coordd" if side == "etcd" else "etcd"
    passes = [not bad and seen[srv_name] == 5 and seen[other] == 0
              and threads[srv_name] >= 5 and threads["java"] > 0
              and (threads["coord-jepsen"] > 0) == (side != "etcd")
              for _, seen, threads, bad in rows]
    record = dict(leg=marker.parent.name, side=side, srv=fmt(srv), cli=fmt(cli),
                  srv_active=activity(srv), cli_active=activity(cli),
                  masks_checked=sum(sum(t.values()) for _, _, t, _ in rows),
                  samples=len(rows), passes=sum(passes),
                  shims=max(seen["coord-jepsen"] for _, seen, _, _ in rows),
                  mismatches=[w for _, _, _, w in rows if w])
    marker.with_suffix(".affinity.json").write_text(json.dumps([record, rows]))
    print("AFFINITY", json.dumps(record), flush=True)
    assert passes and all(passes), "CPU placement check failed"


if __name__ == "__main__":
    if sys.argv[1] == "plan":
        plan()
    else:
        monitor(Path(sys.argv[1]), int(sys.argv[2]), sys.argv[3])
