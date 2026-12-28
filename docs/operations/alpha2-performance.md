# TupleSky alpha.2 performance against etcd with mutual TLS

This report covers the first pass. The [second comparison](alpha2-durable.md)
measures the subsequent read and projection changes on fast and slow storage.

On five voters sharing a four-CPU Intel GitHub runner with 30 Jepsen
clients, the candidate completed **2,819 operations/s** against **2,442 for etcd
3.7.5**. The original alpha.2 already completed **2,817** with the same
worker count. The candidate used less CPU in the leader loop in both
pairs. Its incremental throughput gain in this test was too small to
distinguish from variation between runs.

On a second, more variable runner the candidate beat etcd in one pair
and fell behind in the other. Keep the worker count and projection
window workload-specific. The candidate changes neither default.

## Matched comparison

[Two pairs on one runner](https://github.com/tuplesky/tuplesky/actions/runs/52252202543)
used the release tag `v0.1.0-alpha.2` (`57c51187`) and candidate
`cba4293b`. Both used one Tokio worker per voter, a synced journal,
the default replay profile, redb and the same checkpoint policy.
The runner was a four-CPU Intel Xeon 6975P-C. Docker used ext4 with
write barriers explicitly enabled for all three systems. The virtual
device's power-loss behavior remains outside this measurement.

Each run used 75 seconds of unthrottled `register-etcd-mix` with five
voters and three groups of ten clients. Both clients used the pinned
Jepsen fork. TupleSky used its normal authenticated QUIC path. etcd
required client certificates on the client and peer planes and kept
its default snapshot cadence. See [the TLS configuration](jepsen.md).

| Pair | Build in run order | Completed/s | Successful/s | p50 ms | p99 ms | Server CPU ms/op | Busy clients |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | alpha.2 | 2,778.8 | 1,844.9 | 9 | 23 | 0.87 | 25.7 |
| 1 | candidate | 2,790.2 | 1,857.0 | 9 | 19 | 0.89 | 25.6 |
| 1 | etcd TLS | 2,425.3 | 1,618.7 | 6 | 29 | 0.97 | 18.4 |
| 2 | candidate | 2,847.6 | 1,890.4 | 9 | 20 | 0.86 | 25.8 |
| 2 | alpha.2 | 2,854.4 | 1,894.9 | 9 | 19 | 0.87 | 25.6 |
| 2 | etcd TLS | 2,458.2 | 1,639.8 | 6 | 25 | 0.97 | 18.3 |

All six histories passed Jepsen. Every group check passed with no short
keys or stopped threads. All TupleSky voters reached their final
execution barrier within 4.2 seconds. Completions include compare-and-set
precondition failures, the only failures recorded in this experiment.
There were zero indeterminate operations. The latency percentiles cover
successful operations only. Throughput comparisons use the arithmetic
mean of each build's rates. The candidate led etcd by 15.4% in completions
and 15.0% in successful operations. Against alpha.2, the two changes in
completed throughput were +0.41% and −0.24%.

The candidate's p99 was lower than etcd's in both pairs. Its median was
3 ms higher, and mean end-of-run memory per voter was 136 MiB versus
62 MiB for etcd. Server CPU includes all voters and excludes the clients.
The Jepsen clients shared the machine with those voters, and fewer clients
were busy on etcd. These are end-to-end workload results. They do not
establish which server saturates first with dedicated clients, across
a WAN, or with a different read/write mix.

## Worker sizing and sensitivity to disk latency

A [worker-only experiment](https://github.com/tuplesky/tuplesky/actions/runs/52250293898)
ran the unmodified alpha with two then one Tokio workers per voter on a
four-CPU Xeon Platinum 8573C. Completions increased from 1,562 to 1,651/s
(+5.7%) and successful-operation p99 fell from 34 to 31 ms. This single
60-second pair used profiling and the runner's default disk mount without
write barriers. Its rates should only be compared within that job.

A [second two-pair comparison](https://github.com/tuplesky/tuplesky/actions/runs/52262603535)
tested the code and worker setting together. The workflow ran for 60
seconds per side on a four-CPU AMD EPYC 9V74, with write barriers on,
two workers per alpha voter and one per candidate voter. The client mix
and concurrency stayed the same.

| Pair | Build in run order | Completed/s | Successful/s | p50 ms | p99 ms | Server CPU ms/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | alpha.2, two workers | 1,213.8 | 805.6 | 14 | 166 | 1.20 |
| 1 | candidate, one worker | 974.2 | 641.5 | 14 | 281 | 1.23 |
| 1 | etcd TLS | 595.8 | 396.0 | 13 | 467 | 1.25 |
| 2 | candidate, one worker | 819.9 | 541.3 | 15 | 297 | 1.30 |
| 2 | alpha.2, two workers | 782.3 | 516.8 | 16 | 331 | 1.37 |
| 2 | etcd TLS | 1,166.6 | 780.8 | 10 | 226 | 1.17 |

All six histories and group checks passed, with zero indeterminate
operations. Every voter reached the final barrier within 8.3 seconds.
Mean completed throughput was 897/s for the candidate, 998/s for
alpha.2 and 881/s for etcd. The same etcd build nearly doubled its rate
between runs. The runner's 4 KiB append probe measured a 15.561 ms
`fdatasync` p99 and 622 ms maximum, compared with 0.311 and 2.381 ms
in the matched comparison. The candidate's journal sync p99 was
164–197 ms here and 4–5 ms in the matched comparison. Neither the code
nor the worker count can be isolated from this combined experiment.

On a shared host, first measure sync latency. If the host is CPU-bound,
try this setting and repeat the comparison on the same hosts. A
dedicated host with spare cores may benefit from more workers.

```toml
[runtime]
worker_threads = 1
```

## Where the candidate spends less work

* **Queued peer events.** The leader can take already queued control
  frames without constructing the full select loop for every frame.
  Each frame still goes through the same provenance checks, voter step,
  read barrier and outbox. The loop charges every event to the existing
  eight-peer and 64-event budgets. It checks the journal queue, hand-off
  deadline, registered wake, certificate renewal, link changes, stop
  conditions and record settlement before taking another frame. Other
  work such as a materializer notification can wait up to seven additional
  ready events. The leader's loop CPU fell from 146 to 142 and from
  147 to 139 microseconds per command in the two matched pairs. Total
  server CPU per operation was approximately flat against alpha.2.
* **Row decoding.** The decoder borrows the outer postcard payload from
  a checked slice until the inner decoder finishes. Record kind, schema
  version, length cap, exact consumption and older Sync schemas are still
  checked. Encoding, persistent formats, recovery rules and durability
  barriers are unchanged. Median time to decode just the envelope in a
  release microbenchmark fell from 29 to 7 ns for 32 bytes and from
  2,311 to 7 ns for 4 KiB. This isolates the removed allocation and byte
  walk. Reading storage and decoding the contents still cost time.

## Local experiments

Five voters ran on one Linux host with a four-CPU quota and an overlay
filesystem. The native `coord-wan-bench` used all five frontends, 30
callers, 600 warm-up operations and a fixed seed. The mixed workload
used 33% puts, 34% reads and 33% contended transactions, 1,000 keys
and three hot keys. Each run started on fresh stores. Local CPU is an
estimate from the five daemons' thread ticks including warm-up. The
rates and latency percentiles exclude warm-up. The native workload
differs from the Jepsen register test.

| Workload | Runs per build | Measured ops/run | Alpha ops/s | Candidate ops/s | CPU µs/op, alpha → candidate | Read p99 ms, alpha → candidate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed, 32 B | 4 | 36,000 | 4,152 | 4,324 | 773 → 748 | 29.4 → 26.7 |
| Mixed, 4 KiB | 2 | 22,000 | 1,804 | 1,835 | 1,902 → 1,884 | 94.5 → 92.3 |
| 90% reads, 32 B | 2 | 33,000 | 6,903 | 7,575 | 421 → 393 | 19.7 → 19.3 |

All 508,000 measured operations completed without refusals, unknown
outcomes or abandonment. The table shows means of individual runs,
including the per-run p99s. The 4 KiB result changed sign across pairs.
Treat these small samples as directional.

Two earlier trials used one binary with switches for the proposed
scheduling changes. Draining queued control events improved mixed
throughput by 5.3% and 6.2% before the final stop and deadline checks.
Delaying new read confirmation rounds under load by 2 ms reduced the
90%-read workload's sent frames per operation from 2.27 to 1.60 but
reduced throughput by 2.5%. A 4 ms delay lost 22.6%. The candidate
keeps the original read timing.

### Projection batching in the replay profile

In the first candidate run on Actions, 91–93% of each follower's
projection commits flushed at the deadline. A separate local experiment
compared the usual limit of 32 records or 5 ms with 64 records or 10 ms
on the same candidate. These settings batch the database projection.
The journal still syncs and a blocked projection reader can request a
commit. The larger window can add 5 ms of hold time for a projection
consumer such as a watch.

| Callers | Runs per setting | Completed/s | Server CPU µs/op | Read p99 ms | Projection commits per execution |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 30 | 4 × 30,000 ops | 4,147 → 4,218 | 773 → 731 | 28.1 → 27.0 | 0.056 → 0.031 |
| 2 | 2 × 4,000 ops | 1,031 → 1,240 | 2,090 → 1,830 | 10.8 → 8.3 | 0.233 → 0.111 |

The mixed workload used 32-byte values. Warm-up was 600 operations
at 30 callers and 150 at two. At 30 callers one pair favored the default.
At two callers both pairs favored larger batches, with a mean throughput
gain of 20.2%. This is an option to test for a lightly loaded shared host
when projection delay is acceptable. Merge these fields into the existing
journal configuration. The strict profile ignores them in alpha.2.
All etcd comparisons used the original projection settings.

```toml
[journal]
projection_commit_records = 64
projection_commit_ms = 10
```

## Correctness evidence

The full repository proof check verified 2,961 functions with no
rejections and detected all 794 listed mutations. Verification passed
again with Z3 seeds 1 and 2. The trust inventory and proof formatting
checks passed. The new
[Verus contract](../../crates/coord-daemon/src/peer_budget.rs) proves
that the allowance is zero exactly when either budget is spent. A
positive allowance fits both budgets and exhausts at least one. The
mutation that ignores the pending flush is rejected. The proof covers the
arithmetic. Transport scheduling, postcard decoding and the asynchronous
loop are outside its scope. The existing quorum, ballot,
read, persistence and release proofs retain their original assumptions.

The targeted Rust suites passed 1,650 distinct tests, including 625
checked consensus tests. Seven tests were marked ignored locally. These
include three manual measurements, two pending membership changes and
the two LazyFS tests run separately on GitHub. The storage contract
suite compares the new decoder with the original on every truncation
and every single-byte header substitution for five sample rows.

* A [150-second Jepsen append run](https://github.com/tuplesky/tuplesky/actions/runs/52252239830)
  with kills, pauses, partitions and a checkpoint threshold of 200
  records returned a valid history. There were 780 successes, 76 guard
  failures and 112 dial or bind failures, with no indeterminate outcomes.
  The five voters reached position 684 after healing. The faults did
  interrupt availability.
* [LazyFS](https://github.com/tuplesky/tuplesky/actions/runs/52263020337)
  dropped unsynced writes during eight rounds per profile. Every quorum
  read back all 727 acknowledged puts in replay and all 478 in strict.
  The test confirmed kills at all four journal and projection write/sync
  sites. Three individual targets in replay and two in strict were not
  reached within the 200-put window.
* Two local 60-second register tests killed and upgraded all five voters
  in turn, then rolled one back and upgraded it again on the same store.
  The checker found zero violations and zero malformed reads. Replay
  established 25,290 writes and completed 59,293 reads, with 7 writes
  unknown and 263 reads incomplete. Strict established 9,513 writes and
  completed 22,515 reads, with 3 writes unknown and 99 reads incomplete.
  All voters converged to position 25,313 in replay and 9,536 in strict,
  counting each recovered prefix and subsequent executions.
* Repeating the rolling test with the optional 64-record, 10 ms
  projection window also produced zero violations and zero malformed
  reads. All five voters reached 36,505. The checker counted 83,307
  completed reads, 36,477 established writes, 2,247 incomplete reads
  and eight unknown writes. The rolling tests had different background
  CPU load and serve as safety checks only.

## Repeating the comparison

Run the following from the repository with the candidate on the named
branch. Use the same client count, workload, profile and disk mode for
every side. For the deployment comparison, change the worker input to
`2/1` and the time limit to 60.

```sh
gh workflow run jepsen.yml --ref perf/alpha2-tls \
  -f scenario=throughput -f workload=register-etcd-mix -f concurrency=30 \
  -f time-limit=75 -f store=disk-barrier -f profile=replay \
  -f etcd-version=beside:3.7.5+tls@fork -f voter-workers=1/1 \
  -f pair-base=57c51187ddb082cf9a6c979652a7ce8a885e8ab8 \
  -f pairs=2 -f swiftpaxos=skip
```

Follow [the Verus toolchain instructions](../../proofs/README.md) before
running the proof checks.

```sh
python3 scripts/ci/check_proofs.py
python3 scripts/ci/check_proofs.py verify --seeds 2
cargo test --locked -p coord-store-api -p coord-storage -p coord-storage-redb \
  -p coord-transport -p coord-daemon -p coordd -p coord-sim
cargo test --locked --profile checked -p coord-consensus
```
