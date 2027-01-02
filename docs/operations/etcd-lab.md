# TupleSky builds against TLS etcd, by what limits them

`scripts/bench/lab.py` runs TupleSky builds and etcd with mutual TLS under one
load and says, for each, the operations a second, p50 and p99 by kind, the
servers' CPU an operation and their memory. It is for finding what a change
pays, and where. Milestone 2's readings
([#481](https://github.com/tuplesky/tuplesky/issues/481)) are task-d174's.

## What it holds equal

- One light closed-loop client for each system (`coord-wan-bench`,
  `adapters/kine/cmd/etcd-bench`): the same callers, mix, keys and value sizes,
  each caller on one connection to one server, the servers taken in turn.
- The servers on some CPUs and the client on others (`--server-cpus`,
  `--client-cpus`).
- Every side stood up fresh in every round, in rotation. A side is compared
  with the reference's run **of the same round**, and the table gives the mean
  of those ratios and their range: a shared machine drifts by 10% or more
  between rounds, so two averages from different minutes say little.

## The conditions

| Limit | How | What it leaves |
| --- | --- | --- |
| CPU | `--state` in memory, five servers on three CPUs | work an operation |
| Storage | `--state` on the runner's disk, or `--disks` with one of `scripts/bench/slow-disk.sh`'s for each server, whose every flush takes a fixed time | syncs an operation waits for |
| Network | `--rtt-ms`, between any two servers and not between a client and its server; `--loss` | round trips an operation waits for |

`--loss` drops packets of the loopback, whose MTU is 65,536 bytes. A message of
etcd's is one packet there, and one chance to be lost. QUIC cuts the same message
into datagrams of about 1,450 bytes, as a network would cut both. So with large
messages etcd loses less here than it would between machines.

The `perf-lab` workflow runs all three on GitHub's Intel, AMD and arm64
machines and names the CPU model beside each table.

```
scripts/bench/lab.py --out /tmp/lab --server-cpus 0-2 --client-cpus 3 \
  --side main=/path/to/main --side "head@runtime.worker_threads=0=/path/to/head" \
  --side etcd=/path/to/etcd --callers 120 --mix put=100 --rounds 3
```

One build can be compared with itself under two settings, as
`--side rows=/path/to/head --side "facts@journal.execution_records=facts=/path/to/head"`.

**How long a start takes:** with `--starts N`, N voters are killed one after
another once the load is done, and started again. A second table has the time of
each side's starts. It depends on how many records there are since the voter's
last local image, which is chance, so the table has that too, and the time a
record.

## The profile-guided build

`scripts/build/pgo.sh OUT_DIR` builds `coordd` with a profile of itself under
these loads. A voter's code runs to several megabytes with no hot loop: under
callgrind two of three first-level cache misses were for instructions. The
profile puts what runs together in one place. A [release](releases.md) ships that
build.
