# TupleSky against etcd, the clients apart

The comparison milestone 2 is read from (#481, task-d174): TupleSky and etcd
over TLS, five members each on one host, with the load generator on a CPU the
servers don't use. `scripts/ci/etcd_parity.py` runs it, and the `etcd-parity`
workflow runs that on a CI runner.

## The milestone

At every load, with three alternating pairs of 60 s runs and the state on disk:

* **Throughput:** at 30 and 120 callers, at least etcd's operations a second.
* **Latency:** at one caller, p50 within 1.25 times etcd's.
* **Two CPU models** each read this way.
* **At 0.75 times etcd's throughput,** the owner decides on protocol changes.

No paid benchmark runs before the full target is met ([the AWS
runbook](aws-benchmark.md)).

## What a run is

| | TupleSky | etcd |
| --- | --- | --- |
| Servers | five voters, `replay` profile, the genesis's own features | five members as shipped, client certificates and TLS on both planes |
| Client | `coord-wan-bench` | `kine-bench -arm etcd` |
| Connections | one a caller, QUIC, spread over the five voters | one a caller, gRPC over TLS, spread over the five members |

Both clients are closed loops: a caller sends its next operation when the last
one is answered. Both offer 10,000 keys, 16 contended keys, 256-byte values
and the same mix:

* **`mixed`:** a third each of puts, point reads and contended transactions.
  Reads are linearizable on both sides.
* **`writes`:** half puts, half contended transactions. The transaction's
  compare holds for any key written before, and both branches write.

The servers run on CPUs 0 to 2 and the client on CPU 3 of a four-CPU runner.
Every run has a fresh cluster and a warm-up that isn't measured. A pair is one
run of each side. Which side goes first alternates, so a runner that speeds up
or slows down over the job moves both.

A run counts only if every operation offered completed, at least 90% of the
callers were busy on average, the client's CPU was under 90% busy, the window
lasted, and no server died. CPU is read between the times the client itself
opened and closed its window, so neither the warm-up nor its reporting is in
it. p50 and p99 are over every operation of a run, whatever its kind.

A run that doesn't count, or left no record, makes the job red and leaves the
reading without a verdict. A low ratio never does. Only a plan that covers all
the milestone asks for gets a verdict: both loads at 1, 30 and 120 callers,
three pairs, 60 s, `replay`, on a disk. Anything less shows its ratios and says
what it lacks.

## Running it

On a CI runner, dispatch `etcd-parity`. Its defaults are the milestone's
reading. A pull request that touches the comparison runs it with one pair of
10 s runs, which shows that it works and is not a reading.

Locally, with the release binaries built, `kine-bench` in `target/release` and
an etcd release unpacked:

```
scripts/ci/etcd_parity.py run OUT --etcd-bin ETCD_DIR --pairs 1 --seconds 10
```

`--worker-threads N` (the workflow's `worker-threads`) sets each voter's
`[runtime] worker_threads`, and the workflow's `pgo` builds `coordd` with
`scripts/build/pgo.sh`. The summary names both; without them TupleSky is a
plain release build at its defaults. Five voters on three CPUs are what
`worker_threads = 0` is for. etcd stays as shipped: `GOMAXPROCS` at 1 or 2
cost it 2 to 9% of its throughput there.

`OUT/summary.md` is the reading, `OUT/runs/` each run's figures, `OUT/bench/`
the clients' reports and `OUT/logs/` the servers' logs.

## What it does not say

* **Not a real network or a host each.** All five members share three CPUs, so
  throughput follows the servers' CPU per operation. On hosts of their own each
  member has its own CPUs, and what limits TupleSky may be its leader's one
  domain loop instead.
* **Not Jepsen's comparison.** Milestone 1 read the register test, whose
  clients share the servers' CPUs. etcd's kept 18 to 38 of 120 clients busy
  there, so it was read at a load where it batches little
  ([jepsen.md](jepsen.md)).
* **CPU models differ.** The summary names the runner's. Two readings compare
  only on the same model.
