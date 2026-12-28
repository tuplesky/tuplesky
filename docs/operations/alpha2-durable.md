# TupleSky alpha.2 on slow storage against etcd with mutual TLS

The [controlled stall tests](alpha2-stalls.md) revisit the 5 ms losses
below, with identical scheduled pauses for all three builds and
separate CPU and network comparisons.

The candidate completed more operations than alpha.2 in **seven of eight**
paired comparisons and more than etcd TLS in **six of eight**. It won
every pair at 12 and 25 ms of added flush latency. Both losses to etcd
came on a runner with a 5 ms delay and long, variable stalls. The result
does **not** establish a consistent win across disks.

A [separate experiment](#testing-the-effect-of-projection-syncs)
with a longer projection durability timer won all four comparisons
on steadier disks at 5 and 12 ms. Its incremental benefit in local
runs was small and disappeared during shared stalls. The candidate
keeps the 100 ms durability timer.

The main change lets a confirmed leader read use already released
execution results without waiting for an additional local journal
append. It also batches more projection work under replay. It keeps
the [first pass](alpha2-performance.md)'s bounded handling of queued
peer events and checked borrowing of stored row payloads. The quorum
size, vote durability, journal syncs, wire format and storage format
are unchanged.

## Completed operations per second

| Added flush delay | Probe p50 / p99 ms | Pairs | alpha.2 | Candidate | etcd TLS | vs alpha.2 | vs etcd |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 0.274 / 11.344 | 2 | 1,803.95 | 1,895.40 | 1,465.70 | +5.1% | +29.3% |
| 5 ms | 5.608 / 93.130 | 2 | 485.95 | 397.20 | 541.80 | -18.3% | -26.7% |
| 12 ms | 13.462 / 19.288 | 2 | 494.80 | 528.70 | 470.95 | +6.9% | +12.3% |
| 25 ms | 26.107 / 26.467 | 2 | 266.25 | 281.10 | 233.40 | +5.6% | +20.4% |

All 24 histories passed Jepsen, with no indeterminate operations,
short key groups or stopped clients. Every TupleSky voter caught up
within 10.4 seconds of clients stopping. The ordering by successful
operations per second was the same in every pair.

### Why the individual pairs matter

| Added flush delay | Pair | alpha.2 | Candidate | etcd TLS | vs alpha.2 | vs etcd |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 1 | 1,793.2 | 1,821.0 | 976.9 | +1.6% | +86.4% |
| None | 2 | 1,814.7 | 1,969.8 | 1,954.5 | +8.5% | +0.8% |
| 5 ms | 1 | 612.2 | 400.8 | 434.8 | -34.5% | -7.8% |
| 5 ms | 2 | 359.7 | 393.6 | 648.8 | +9.4% | -39.3% |
| 12 ms | 1 | 489.9 | 526.4 | 472.7 | +7.5% | +11.4% |
| 12 ms | 2 | 499.7 | 531.0 | 469.2 | +6.3% | +13.2% |
| 25 ms | 1 | 268.5 | 280.8 | 234.7 | +4.6% | +19.6% |
| 25 ms | 2 | 264.0 | 281.4 | 232.1 | +6.6% | +21.2% |

The ordinary and 5 ms runners were AMD EPYC 9V74s. On ordinary storage
etcd's second rate was twice its first. The lead in that second pair
was just 0.8%. At 5 ms the alpha's rate fell by 41% between runs and
etcd's rose by 49%. The candidate lost to etcd in both pairs. Its
journal sync p99 reached 459 ms in each pair, while the p99 time
waiting in the loop's run queue was under 1 ms. Reducing CPU per
operation did little for those stalls. The single pre-test disk probe
cannot tell us how much of the loss is due to the runner.

The 12 ms runner was an EPYC 9V45 and the 25 ms runner another 9V74.
The latter's measured flush time varied least. There the candidate
completed about 20% more operations than etcd, and reduced mean p99
latency from 191 ms to 128 ms. Comparing the different jobs as a
single latency curve would mix different machines and storage behavior.

### Successful operations, latency and resource use

| Flush delay | Build | Successful/s | p50 ms | p99 ms | CPU ms/op | Resident MiB/voter | Busy clients |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| None | alpha.2 | 1,196.85 | 13.0 | 37.5 | 1.160 | 120.0 | 27.0 |
| None | Candidate | 1,261.55 | 11.5 | 54.5 | 1.015 | 122.5 | 26.8 |
| None | etcd TLS | 979.00 | 9.5 | 156.0 | 1.135 | 56.5 | 22.8 |
| 5 ms | alpha.2 | 313.60 | 32.5 | 420.5 | 1.380 | 87.5 | 29.6 |
| 5 ms | Candidate | 264.00 | 29.5 | 491.0 | 1.255 | 80.0 | 29.6 |
| 5 ms | etcd TLS | 360.05 | 32.0 | 368.0 | 0.955 | 53.5 | 29.6 |
| 12 ms | alpha.2 | 320.25 | 53.5 | 127.5 | 1.345 | 84.0 | 29.6 |
| 12 ms | Candidate | 351.65 | 53.0 | 93.0 | 1.205 | 86.0 | 29.6 |
| 12 ms | etcd TLS | 312.40 | 63.0 | 141.5 | 0.960 | 53.0 | 29.8 |
| 25 ms | alpha.2 | 173.85 | 105.0 | 198.0 | 1.630 | 76.5 | 29.6 |
| 25 ms | Candidate | 187.45 | 103.5 | 128.0 | 1.535 | 74.0 | 29.6 |
| 25 ms | etcd TLS | 156.25 | 143.0 | 190.5 | 1.635 | 52.0 | 29.8 |

The candidate used less server CPU per completed operation than alpha.2
in all eight pairs. It used more CPU per operation than etcd at 5 and
12 ms, and more memory per voter in every pair. On ordinary storage
the median was 2 ms higher than etcd's and p99 increased against alpha.2.

### How the comparison ran

Each comparison used five voters and 30 unthrottled Jepsen clients
(three groups of ten) for 60 seconds per build. The workload was
`register-etcd-mix` with reads, writes and compare-and-set. All systems
used the same Jepsen fork, version 0.3.15-tuplesky. TupleSky used
authenticated QUIC, its normal grant checks, one Tokio worker per voter,
redb and a synced replay journal. etcd 3.7.5 used its default snapshot
count and [mutual TLS on both clients and peers](jepsen.md). The paired
job calls this row `etcd`. Its individual run titles confirm `with tls`.

The base was [v0.1.0-alpha.2](https://github.com/tuplesky/tuplesky/releases/tag/v0.1.0-alpha.2)
at `57c51187`. The candidate was [3ba24399](https://github.com/tuplesky/tuplesky/commit/3ba24399).
Only the measurement workflow and disk setup differ in the
[three-condition job](https://github.com/tuplesky/tuplesky/actions/runs/52274900887)
and [25 ms job](https://github.com/tuplesky/tuplesky/actions/runs/52275832754).
Each condition had its own four-CPU GitHub runner. Within a condition,
all three builds used the same runner and storage. TupleSky ran in
alternating order, followed each time by etcd. A trend over the job
could therefore favor or hurt etcd.

All runs used ext4 with write barriers. Delayed runs used one new 6 GiB
loop-backed filesystem per job. Linux `dm-delay` added a delay only
to flush requests. The workflow checked the backing device at every
container's `/opt` mount, covering both TupleSky and etcd data. The
probe measured a real `fdatasync` after each 4 KiB append before the
workload. No system skipped a sync. This models a slow flush on a
shared disk. Independent disks, bandwidth limits, cache behavior after
power loss and a WAN can give different results.

Completed rates include failed compare-and-set preconditions. The
successful rates exclude those failures. Times are for successful
operations. Each number is the arithmetic mean of the individual
run rates or run percentiles, and the gains are ratios of mean rates.
CPU is server time summed over voters per completed operation, and
resident memory is the end-of-run mean per voter. The clients shared
the machine with the servers and used different drivers. These small
samples measure this workload and cannot establish a universal ordering.

### Earlier comparison

The initial read and projection build (`ba537efc`) won all seven pairs
for both completed and successful operations against both baselines.
The jobs used an Intel Xeon 6975P-C on
[ordinary storage](https://github.com/tuplesky/tuplesky/actions/runs/52271396642),
an AMD EPYC 7763 with [5 ms](https://github.com/tuplesky/tuplesky/actions/runs/52271409278)
and an AMD EPYC 9V45 with [12 ms](https://github.com/tuplesky/tuplesky/actions/runs/52271706150).
The later build tightens the authorization rule and proves additional
properties. These earlier results are reported separately.

| Added flush delay | Probe p50 / p99 ms | Pairs | alpha.2 | Candidate | etcd TLS | vs alpha.2 | vs etcd |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 0.143 / 0.338 | 2 | 2,757.65 | 2,897.80 | 2,281.05 | +5.1% | +27.0% |
| 5 ms | 5.713 / 6.804 | 3 | 1,086.23 | 1,174.20 | 1,034.90 | +8.1% | +13.5% |
| 12 ms | 13.507 / 73.069 | 2 | 496.00 | 517.70 | 456.20 | +4.4% | +13.5% |

All 21 histories passed with no indeterminate operations. Per-pair
throughput gains ranged from 2.4% to 9.0% over alpha.2 and 11.2% to
28.9% over etcd. The candidate's p99 was lower than etcd's in all seven
pairs. Its CPU cost per operation exceeded etcd's in all five delayed
pairs.

## What changed

Alpha.2 already allows the leader to disclose final results for learned,
executed commands before the local application append finishes when the
domain has activated release at execution. A current read used to wait for
that append even after it had obtained quorum confirmation and reached
its execution point. A slow flush could keep a caller waiting for state
that had already produced a final answer.

A confirmed read now takes one gated snapshot and adds closed execution
groups in order. For a group ahead of the journal, every application in
it must have passed the activated final release gate. Each release must
match the command, execution position, revision and result digest. A session,
permission or trust change blocks the group until it is journaled. The
first gap stops the entire prefix. This check applies to every batch in a
group, even where the final batch qualifies.

The read barrier and its output gate on the same voter use the same
prefix rule. It grants no authority to vote, forget, establish or advance a
checkpoint. The quorum round still starts after the request, and every
proposal below its read index must execute. Votes keep their original
durable payload and journal requirements.
The planner checks authorization and the frontend reauthorizes output.
The freshness requirement for a remote frontend is unchanged. Watches
wait for the projection. If an append loses a group, both kinds of view
become unavailable. See [Sections 4.5 and 6.3](../design/tuplesky-design.md)
for the recovery argument and read conditions.

Replay now groups projection commits up to **128 records or 20 ms** by
default. Journal groups still sync. A consumer waiting on the projection
can ask for its commit earlier. A quiet projection can trail by up to
15 ms more in the absence of such a request. Strict ignores both settings.
To restore the alpha.2 projection hold, set the following in the existing
journal section.

```toml
[journal]
projection_commit_records = 32
projection_commit_ms = 5
```

## Local experiments

The native Rust client used 30 callers, five frontends, five voters with one
Tokio worker apiece and replay with real syncs on a Linux overlay. Each
trial started from a fresh store. Seed 1 selected a 33/34/33 mix of puts,
current reads and contended transactions across 1,000 keys with three hot
keys and 32-byte values. Each trial warmed up for 600 requests. The client
then completed 35,000, 15,000 or 9,000 requests for the 0, 5 and 12 ms
conditions respectively.
The extra latency in these local trials came from sleeping **after**
successful `fsync` and `fdatasync` calls. These Rust-only comparisons use
a different client and different storage from the Jepsen comparison.

| Added sync latency | Build | Ops/s | CPU μs/op | Syncs/execution | Projection commits/execution | Read p99 ms | Put p99 ms | Contended p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | alpha.2 | 4,246 | 749 | 0.215 | 0.055 | 36.6 | 33.8 | 33.7 |
| None | Candidate | 4,521 | 655 | 0.198 | 0.016 | 24.7 | 25.6 | 25.8 |
| 5 ms | alpha.2 | 1,808 | 981 | 0.133 | 0.106 | 54.3 | 45.7 | 45.1 |
| 5 ms | Candidate | 2,219 | 727 | 0.110 | 0.029 | 46.9 | 46.8 | 48.0 |
| 12 ms | alpha.2 | 914 | 1,036 | 0.131 | 0.130 | 104.4 | 87.3 | 88.0 |
| 12 ms | Candidate | 1,084 | 807 | 0.109 | 0.055 | 78.5 | 82.6 | 82.8 |

The candidate gained **6.5%, 22.7% and 18.5%** respectively. Each row
averages three runs. The order alternated within each set of three
pairs. All 18 runs ended with all five voters at the same execution
position. Every measured request completed with no refusals, unknown
results or abandonments. CPU sums voter time. The counters include
warm-up. At 5 ms, put and contended p99 increased by 1.1 and 2.9 ms
despite the throughput gain.

The leader's counters show where the time went. In alpha.2, a served
read waited another 1.36, 7.69 or 14.66 ms on average after reaching
its execution point. The candidate brought those waits down to 0.05,
0.06 and 0.08 ms. At 12 ms the wait to reach the execution point
itself was still 24.21 ms. This includes waiting for the durable votes
needed to learn the writes. The candidate also took fewer journal syncs
and projection commits per execution.

### Isolating the optimizations

A separate 24-run comparison ran four builds in order and then in
reverse under each storage condition. These are mean completed
operations per second. The first pass contains the peer loop and row
decoder changes. The third column of results uses the new read path
with alpha.2's 32-record, 5 ms commit hold. The last column uses the
new 128-record, 20 ms hold as well.

| Added sync latency | alpha.2 | First pass | First pass + read change | Both changes |
| --- | ---: | ---: | ---: | ---: |
| None | 4,395 | 4,312 | 4,588 | 4,640 |
| 5 ms | 1,866 | 1,816 | 2,230 | 2,296 |
| 12 ms | 916 | 897 | 1,066 | 1,070 |

Most of the improvement comes from the read change. The first pass
alone trailed alpha.2 in these runs. At 5 ms, the larger hold added
another 3.0% to throughput and reduced CPU from 763 to 725 μs/op.
It also increased read p99 from 37 to 44 ms in that comparison.
At 12 ms it added only 0.3% to throughput.

A 256-record, 50 ms pilot on the first pass reached only 3,915 ops/s
in one ordinary-storage trial. The 128-record limit leaves room
below the 256-record pipeline bound.

### Network experiments

The network experiments used the initial read and projection build
(`ba537efc`) as their control. With the 5 ms penalty, sending a read
confirmation to two rotating followers first and contacting the rest
after 2 ms if needed cut frames from
5.63 to 4.71 per operation. The quorum requirement stayed at three
out of five. It reached 2,387 ops/s against 2,299 for the control.
Contacting three first gave 2,224 ops/s. Combining the two-peer start,
single decoding and draining ready follower events gave 2,247 ops/s.
These single trials and two control runs called for a repeat.

Two ordinary-disk trials per variant put draining follower events
6.2% ahead of the control and avoiding a second decode 3.0% ahead.
Part of this sweep overlapped source checks, and bypassing a follower
step can postpone recovery work. Neither change ships. Borrowing the
quorum instead of cloning it was 5.8% slower on ordinary storage and
within 1.1% of the control on delayed storage in three rotations. It
was also left out.

A follow-up rotated two variants and the control through all three
starting positions, first with a steady 5 ms delay and then with
the shared stalls described below. Each cell gives the mean rate
and frames sent per operation.

| Condition | Full fanout | Two followers first | Drain ready follower events |
| --- | ---: | ---: | ---: |
| 5 ms | 2,244 / 5.49 | 2,225 / 4.56 | 2,190 / 5.30 |
| 5 ms + stalls | 1,652 / 5.44 | 1,691 / 4.72 | 1,690 / 5.43 |

Starting with two followers reduced traffic by 13% to 17%. Both
variants gained about 2% during stalls and lost throughput under a
steady delay. We kept full fanout and the normal follower handling.

## Testing the effect of projection syncs

The replay profile periodically makes its working projection durable.
On slow storage, that can compete with the journal for flushes. A
separate experiment changed only the candidate's
`journal.projection_durable_ms` from 100 to 1,000. Every journal group
still syncs, the projection remains bounded by 64 commits and 4,096
records, and a checkpoint still requires a durable projection. The
longer timer can increase recovery work and keep more redb pages live.
It is independent of the projection commit hold.

Three rotations of the native test per condition gave the following
mean rates. The last condition ran 12,000 measured operations per
trial. Every 500 ms, all five voters held sync completions during a
125 ms window on the same clock, in addition to the 5 ms delay. This
models correlated stalls with the same schedule across builds. It
does not reproduce the exact stalls of a hosted runner.

| Added delay | alpha.2 | Candidate | Candidate with 1 s timer | Timer gain |
| --- | ---: | ---: | ---: | ---: |
| 5 ms | 1,824 | 2,194 | 2,258 | +2.9% |
| 12 ms | 914 | 1,082 | 1,090 | +0.7% |
| 5 ms + stalls | 1,409 | 1,704 | 1,683 | -1.2% |

The candidate beat alpha.2 by 21.0% with shared stalls. Lengthening the
durability timer gave back 1.2% of the candidate's throughput. The
default stays at 100 ms.

A [second comparison on GitHub Actions](https://github.com/tuplesky/tuplesky/actions/runs/52278415540)
applied the 1 s timer to the candidate alone, with the same release and
etcd baselines. In addition to the initial disk probe, the benchmark
timed 100 synced appends before each side. Those probes sample the
runner when idle and cannot tell us its latency under load.

**The 1 s setting won all four pairs** in completed operations per
second, successful operations per second and p99 latency. All 12 histories
passed the same checks, with no indeterminate outcomes. The probe column
reports the initial measurement on each runner.

| Added flush delay | Probe p50 / p99 ms | Pairs | alpha.2 | Candidate, 1 s | etcd TLS | vs alpha.2 | vs etcd |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5 ms | 6.000 / 7.411 | 2 | 1,263.15 | 1,361.35 | 1,174.65 | +7.8% | +15.9% |
| 12 ms | 13.580 / 15.441 | 2 | 510.25 | 548.30 | 482.75 | +7.5% | +13.6% |

At 5 ms the Xeon 6975P-C's six per-run probes had p99s of 6.94–7.42 ms.
The candidate's own successful-operation p99 averaged 27.5 ms against
42.5 ms for alpha.2 and 42 ms for etcd. At 12 ms the EPYC 7763's probes
had p99s of 13.79–20.08 ms. The same successful-operation p99s were
69, 98 and 104.5 ms respectively. The candidate used more server CPU
per operation than etcd in all four pairs.

Neither runner reproduced the long stalls of the earlier 5 ms job.
The 100 ms and 1 s builds ran on different hosts in Jepsen. Use the
local comparison above to judge the timer's incremental effect.
To try the experimental setting on a replay deployment, set
`projection_durable_ms = 1000` in the existing `[journal]` section
and measure restart time and file growth as well as throughput.

## Correctness and recovery

Verus checks the transitions that track each group's eligibility,
including the concrete comparison with the final result. It checks
`Flights::readable` against a contiguous prefix and proves that any
execution it covers in the modeled history either reached the journal
or belongs to a closed group marked eligible. The existing journal
theorem remains independent of that mark. The trust inventory records
the same queue invariant precondition for both queries.

This proof depends on the daemon supplying the right eligibility
events and the store classifying authorization mutations correctly.
The connection between those events and the group mark is tested in
Rust. The proofs do not cover the entire runtime, network or hardware.
Regression tests cover a release held across activation, open groups,
missing and speculative releases, wrong command, position, revision
and digest, a blocked earlier group, a failed append and an uncached
authorization change.

The [Verus run](https://github.com/tuplesky/tuplesky/actions/runs/52275037030)
passed the trust and formatting checks. It verified 2,971 items, including
2,191 in consensus and 53 in storage, and rejected all 799 mutations.
Five new mutations test the first gap, a speculative result, a missed
release, another command's result and an unjournaled policy change. The
final storage crate also passed with Z3 seeds 1 and 2 locally. An
[earlier full check](https://github.com/tuplesky/tuplesky/actions/runs/52272194147)
on `97229343` passed both extra seeds for the entire proof set at that
point.

The checked consensus profile passed 625 tests. The other eight affected
packages passed 1,056 tests with 7 ignored. The latter include two
LazyFS cases run separately below. Formatting, documentation and Clippy
with warnings denied also passed.

[Power-loss tests](https://github.com/tuplesky/tuplesky/actions/runs/52275530453)
dropped unsynced writes on LazyFS after kills and shutdown. Every
recovery quorum returned all 338 acknowledged puts in replay and
307 in strict. Of 12 scheduled rounds per profile, strict missed the
ninth kill point within the bound of 200 puts. The other 23 targets
were reached. An [earlier run](https://github.com/tuplesky/tuplesky/actions/runs/52271712094)
on `ba537efc` recovered 411 and 473 acknowledged puts respectively,
with three missed targets across 16 rounds.

A [fault run on the final code](https://github.com/tuplesky/tuplesky/actions/runs/52275843700)
killed voters and partitioned the network with 12 ms of added flush
delay. The probe's p99 was 210 ms. At a target of 200 operations/s over
120 seconds, Jepsen found the history valid. It recorded 3,598 successes,
1,843 compare-and-set misses, 221 other failures and 55 indeterminate
operations. All five voters reached execution position 4,607 within
10.3 seconds after clients stopped. The [earlier fault run](https://github.com/tuplesky/tuplesky/actions/runs/52273889295)
also passed with 35 indeterminate operations and all voters at position
7,004 after 8.3 seconds. These runs exercise safety and demonstrate
interruptions to availability.

Local 60-second register tests killed and upgraded all five alpha.2
voters one at a time, then rolled one back and upgraded it again on
the same files. The checker reported no violations and no malformed
reads. There were incomplete requests during the interruptions. All
five voters converged in each test.

| Profile | Established writes | Completed reads | Unknown writes | Incomplete reads | Final execution position |
| --- | ---: | ---: | ---: | ---: | ---: |
| replay | 41,449 | 95,641 | 4 | 1,243 | 41,468 |
| strict | 28,298 | 66,308 | 6 | 228 | 28,322 |
| replay, 1 s timer | 45,192 | 104,359 | 3 | 1,380 | 45,209 |

## Reproducing the runs

From a checkout of TupleSky, use the measurement branch
[`perf/alpha2-policy-bench`](https://github.com/tuplesky/tuplesky/commit/1301681c)
for the first three storage conditions and
[`perf/alpha2-flush25`](https://github.com/tuplesky/tuplesky/commit/0616f3f7)
for the fourth. For the 1 s projection timer experiment use
[`perf/alpha2-cadence`](https://github.com/tuplesky/tuplesky/commit/98a76ec4).
Each delayed test creates a fresh disk image on a
disposable GitHub-hosted Linux runner. The performance branch itself
retains the original CI workflows.

```sh
for ref in perf/alpha2-policy-bench perf/alpha2-flush25 perf/alpha2-cadence
do
  gh workflow run jepsen.yml --ref "$ref" \
    -f scenario=throughput -f workload=register-etcd-mix -f concurrency=30 \
    -f time-limit=60 -f store=disk-barrier -f profile=replay \
    -f etcd-version=beside:3.7.5+tls@fork -f voter-workers=1/1 \
    -f pair-base=57c51187ddb082cf9a6c979652a7ce8a885e8ab8 \
    -f pairs=2 -f swiftpaxos=skip
done
```

For local checks, use the [pinned Verus tools](../../proofs/README.md)
and the Go version in `adapters/kine/go.mod`.

```sh
python3 scripts/ci/check_proofs.py
cargo test --locked --profile checked -p coord-consensus
cargo test --locked -p coord-storage -p coord-storage-redb -p coord-store-api \
  -p coord-transport -p coord-daemon -p coordd -p coord-sim -p coord-session
```
