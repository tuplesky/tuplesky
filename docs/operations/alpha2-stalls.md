# TupleSky alpha.2 with controlled storage stalls

[The new candidate](https://github.com/tuplesky/tuplesky/commit/2b5a1b4c)
beat both the release tag and etcd 3.7.5 with mutual TLS in **10 of 10
matched slow-storage rotations**. Only 10 of 27 attempts met both
timing and workload criteria. Under the 5 ms delay with a 24%
stall schedule on buffered backing it averaged 1,022 completions/s,
7.5% above the tag and 15.6% above etcd.
The candidate still loses under CPU contention and in some network runs.
With five voters on one logical CPU it trailed etcd by 25.5%. One of three
network comparisons went to etcd by 1.8 completions/s.

The [earlier 5 ms result](alpha2-durable.md) was 486 completions/s
for alpha.2, 397 for the previous candidate and 542 for etcd with TLS.
That job retained percentiles and no time series of device stalls.
The new candidate also lost on a noisy runner, where the underlying
device ran past the requested pauses. **The loss did not recur under
matched stalls** for either candidate. A 5 ms flush delay and even a
similar journal p99 were insufficient to reproduce the regression.
The original cause remains open.

## How much the selection matters

A rotation runs all three builds once. The starting build cycles between rotations.
We count completions and successful requests separately. Slow storage
includes six rotations with steady 5 or 25 ms delay and 21 with added
pauses. These counts are for the new candidate alone.

| Slow-storage conditions | Rotations | Faster than alpha.2 | Faster than etcd | Faster than both | More successes/s than both |
| --- | ---: | ---: | ---: | ---: | ---: |
| Every attempt, including unequal stalls | 27 | 22 | 23 | 21 | 22 |
| Same schedule within timing limits | 13 | 13 | 13 | 13 | 13 |
| Also no failed reads or group warnings | 10 | 10 | 10 | 10 | 10 |

These sets are nested. Four of the ten clean rotations include
injected pauses. Fourteen rotations missed a pause deadline in at
least one leg. They account for all six losses and eight wins on
completions. The other three exclusions are the 64% schedule below.
The clean result alone cannot establish a consistent win on a noisy
physical disk.

## Matched results

Each row reports arithmetic means for the listed number of complete
three-build rotations **on one runner**. A win requires the candidate
to beat both controls in that rotation. Percent differences use the
means within the row. Both TupleSky builds in this table used one Tokio worker.
The previous and current candidates ran in separate jobs. Compare
each against its own controls.

| Constraint | Rotations | alpha.2/s | Tested/s | etcd TLS/s | vs alpha.2 | vs etcd | Wins |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Ordinary disk | 3 | 1,504.6 | 1,666.6 | 939.5 | +10.8% | +77.4% | 3/3 |
| One CPU for five voters | 3 | 732.6 | 906.5 | 1,216.6 | +23.7% | −25.5% | 0/3 |
| 5 ms one way | 3 | 1,355.0 | 1,368.3 | 1,321.0 | +1.0% | +3.6% | 2/3 |
| 5 ms flush | 3 | 1,044.8 | 1,141.6 | 956.4 | +9.3% | +19.4% | 3/3 |
| 5 ms + 24% stalls | 3 | 950.4 | 1,022.0 | 884.4 | +7.5% | +15.6% | 3/3 |
| 5 ms + 24% stalls, direct | 1 | 839.9 | 909.7 | 760.1 | +8.3% | +19.7% | 1/1 |
| 25 ms flush | 3 | 263.2 | 276.4 | 233.1 | +5.0% | +18.6% | 3/3 |

Completions include failed compare-and-set preconditions. Successful
operations exclude them. In the matched histories there were no other
failures and no indeterminate operations. All TupleSky voters crossed
the execution barrier within 8.7 seconds of clients stopping. The bound was 60 seconds.

In all, the candidate beat alpha.2 in 18/19 rotations and etcd in 15/19.
It won 15/19 on completions and 15/19 on successful operations against
both. The matched comparisons of this build include 2,456,637 operations.

### Latency and CPU cost

In each cell the order is **alpha.2 / candidate / etcd TLS**. The p99
is the mean of the per-run p99s of successful requests, in milliseconds.
CPU ms/op is the sampled process CPU of all five servers divided by
completions in the measurement interval. Clients are excluded. Cores
are estimated from the same samples and their duration.

| Constraint | Successful/s | p99 ms | CPU ms/op | Cores |
| --- | ---: | ---: | ---: | ---: |
| Ordinary disk | 998.5 / 1,108.7 / 625.7 | 41.3 / 32.0 / 49.3 | 1.49 / 1.35 / 2.22 | 2.19 / 2.22 / 2.03 |
| One CPU for five voters | 484.5 / 603.9 / 812.0 | 233.0 / 190.7 / 156.3 | 0.98 / 0.89 / 0.62 | 0.70 / 0.78 / 0.75 |
| 5 ms one way | 897.3 / 907.0 / 879.3 | 36.3 / 36.3 / 39.3 | 1.56 / 1.53 / 1.49 | 2.03 / 2.02 / 1.89 |
| 5 ms flush | 674.4 / 760.2 / 636.7 | 52.3 / 37.7 / 63.3 | 1.59 / 1.48 / 1.17 | 1.62 / 1.65 / 1.08 |
| 5 ms + 24% stalls | 614.3 / 681.6 / 588.2 | 480.0 / 478.7 / 483.0 | 0.96 / 0.88 / 0.66 | 0.92 / 0.89 / 0.58 |
| 5 ms + 24% stalls, direct | 540.2 / 603.7 / 507.3 | 485.0 / 481.0 / 488.0 | 1.49 / 1.39 / 1.10 | 1.23 / 1.26 / 0.82 |
| 25 ms flush | 171.2 / 183.8 / 155.0 | 200.7 / 143.7 / 195.0 | 1.71 / 1.57 / 1.74 | 0.43 / 0.43 / 0.40 |

* **CPU.** All five server containers were pinned to logical CPU 0.
  The main loop's p99 wait on the run queue was 4.17–6.74 ms per pass
  that executed work. The candidate took 0.89 CPU ms/op against
  etcd's 0.62. This runner also had occasional storage stalls. Throughput
  varied from 773 to 1,122/s for the candidate and 1,066 to 1,449/s
  for etcd. The candidate lost to etcd in all three rotations and to
  alpha.2 in one.
* **Network.** Linux netem added 5 ms one way between voters, with the
  clients local. The candidate's three rates were 1,389.8, 1,368.9 and
  1,346.2/s against etcd's 1,295.3, 1,319.6 and 1,348.0. Its 1.0%
  mean advantage over the alpha is small relative to the run spread.
* **Storage.** At 25 ms of added delay the candidate used about 0.43
  cores and took 144 ms at p99 against 201 ms for the alpha and
  195 ms for etcd. During the 24% stall schedule, each successful
  p99 approached the 459 ms pause length. The throughput gain made
  little difference to the tail.

Memory use stayed above etcd's. With the 24% stalls on buffered backing,
mean end-of-run resident memory was 107 MiB per voter for each TupleSky
build and 55 MiB for etcd. At 25 ms the corresponding numbers were
68, 71 and 51 MiB. These measurements are taken at the end, so a peak
during recovery might be higher.

These are resource constraints imposed on whole systems. The CPU run
also paid for I/O. The network run also used CPU. Each job shared its
machine with the load generator. A different runner, especially a
different disk, can move all three numbers. Three repetitions give a
limited estimate of variation.

## Replaying the 5 ms case

The benchmark used a fresh 6 GiB loop-backed ext4 volume with write
barriers enabled on the host and the volume. All five containers
mounted their data directories there. Linux dm-delay delayed flushes
by 5 or 25 ms while leaving ordinary reads and writes undelayed.
A 4 KiB append and fdatasync probe verified the delay before testing.
All three builds ran with the same storage setup, in turn, with fresh
data. All retained real flushes. The behavior of the hosted virtual
device under physical power loss is outside this test.

We replayed three synthetic schedules. Each starts from the first
recorded Jepsen operation on the monotonic clock and repeats every
5 seconds on absolute deadlines. The same clock and offsets applied
to all three builds. Pausing the volume blocked new I/O for all voters.
An in-flight write can take time to drain. The controller recorded
the issue time, suspension return and resume return for **every** request.

| Requested duty | Pause starts in ms | Durations in ms | Total per 60 s |
| --- | --- | --- | ---: |
| 23.94% | 400, 1100, 2060, 2790, 3950 | 93, 459, 93, 459, 93 | 14.364 s |
| 67.98% | 200, 800, 1400, 2000, 2500, 2700, 3300, 3900, 4480 | 459, 459, 459, 459, 93, 459, 459, 459, 93 | 40.788 s |
| 64.26% | 200, 900, 1600, 2300, 3000, 3700, 4400 | 459 each | 38.556 s |

The earlier runner's append probe p99 was 93.130 ms. The previous
candidate's group journal sync p99 reached 459 ms. Those observations set the
**lengths** of the synthetic pauses. The frequencies are experimental
choices. The severe schedule aims to push the p99 back into the same
range. The third schedule is a separate follow-up. On direct I/O,
35 of the 38 missed pauses across the two severe jobs were 93 ms
pauses. We spaced out seven long pauses per cycle, keeping the timing
guard unchanged. None of the schedules identifies the cause of the
original stalls.

The first controller called dmsetup. If an I/O was still draining
when a pause should have ended, that replay failed. The 60 s tests and the encoding
prototype used the device-mapper ioctl directly to remove process startup and
udev waits. They additionally required each issue and resume to be at most
1 ms early or 10 ms late. A single miss removes the whole three-build
rotation. A second set of 60 s jobs used preallocated backing extents
and direct I/O on the loop device to avoid an extra page cache.
The ext4 journal, checksums, barriers and flush delays stayed in place.

### How close the timings were

| Build | Schedule | Pauses | Max issue delay ms | Max drain from start ms | Max resume delay ms | Mean group sync p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Previous | 5 ms + 24% stalls, direct | 540 | 2.724 | 129.704 | 4.500 | 393.2 |
| Previous | 5 ms + 24% stalls | 240 | 3.093 | 18.039 | 32.179 | 114.7 |
| Previous | 5 ms + 68% stalls | 324 | 2.050 | 14.951 | 0.710 | 524.3 |
| Main | 5 ms + 24% stalls | 540 | 1.395 | 7.257 | 1.010 | 120.1 |
| Main | 5 ms + 24% stalls, direct | 180 | 1.710 | 56.583 | 1.747 | 131.1 |
| Encoding PoC | 5 ms + 24% stalls, direct | 360 | 5.069 | 129.814 | 3.181 | 524.3 |

For the candidate's 60 s run with 24% stalls and buffered backing,
all 540 requested pauses finished within the guard. The largest issue
delay was 1.395 ms and the largest resume delay was 1.010 ms.
The slowest suspension returned 7.257 ms from its scheduled start.

To check whether all three systems actually saw the same windows,
align each run at its first operation. For each pause count only the
interval from the **last** of the three suspension returns to the
scheduled resume. This excludes all time spent draining outstanding
I/O and any extra delay after the specified end. The three rotations
shared 14.300, 14.296 and 14.309 seconds of full suspension out of
14.364 seconds requested per run, or **over 99.5%**. The controller
timestamps are rounded to the nearest microsecond.

The candidate's rates were 1,002.9, 1,028.5 and 1,034.6/s. Its group
journal sync p99 ranged from 114.69 to 131.07 ms, well below the
original 459 ms despite a client p99 of about 479 ms.

With direct I/O and the 24% schedule, the prior candidate reached a
524.29 ms journal sync p99 in two rotations. It still beat both
controls in each. Its mean over all three was 906.6/s against
845.5 for alpha.2 and 748.9 for etcd. The new candidate won its
sole matched direct-I/O rotation on this schedule. In the other two,
suspension took 173.8 ms from the start of a 93 ms window for the
candidate and 97.2 ms in another 93 ms window for etcd. The two
68% jobs for the main candidate lost all rotations to timing errors.

### Long stalls and failed reads

On the 64.26% schedule the main candidate averaged **379.9/s** against
354.3 for alpha.2 and 338.6 for etcd. It led by 7.2% and 12.2%.
All 756 pauses met the timing check. The latest issue was 2.111 ms
late and the latest resume was 0.489 ms late. The longest drain
returned 286.55 ms after its scheduled start. Issue to resume time
for alpha.2, candidate and etcd averaged 38.559, 38.557 and 38.557
seconds per leg respectively. Equal requested schedules cannot
force equal service times on in-flight I/O. After deducting the
longest drain of each pause across the three builds, common full
suspension covered 93.91%, 94.42% and 95.82% of the requested time.

The main candidate's journal sync p99 reached 524.29 ms in all three
rotations, exceeding the historical 459 ms. Successful requests
averaged 253.6/s against 229.9 and 226.0. The main candidate had two
failed reads and alpha.2 had eleven. All five voters caught up within
10.4 seconds. We keep these runs separate because a failed read
counts as a completion and provides no value to the client.

The table gives **alpha.2 / tested build / etcd TLS** for each measure.
The previous candidate's first rotation missed a deadline on etcd,
so there is no matched p99 for it. In its third rotation the workload
also skipped one group sample with a busy or unstarted thread.

| Build and rotation | Timing | Completed/s | Successful/s | Successful p99 ms | Failed reads |
| --- | --- | ---: | ---: | ---: | ---: |
| Main 1 | Pass | 354.3 / 375.7 / 338.8 | 228.5 / 251.4 / 226.3 | 510 / 501 / 518 | 2 / 2 / 0 |
| Main 2 | Pass | 349.0 / 381.2 / 339.9 | 227.2 / 254.3 / 227.0 | 511 / 501 / 512 | 4 / 0 / 0 |
| Main 3 | Pass | 359.7 / 382.9 / 337.1 | 233.9 / 255.2 / 224.7 | 507 / 526 / 511 | 5 / 0 / 0 |
| Previous 1 | Miss | 348.2 / 381.8 / 358.6 | 225.1 / 255.5 / 239.7 | — | 6 / 2 / 0 |
| Previous 2 | Pass | 368.5 / 398.9 / 360.8 | 236.6 / 264.2 / 238.3 | 522 / 493 / 512 | 5 / 2 / 0 |
| Previous 3 | Pass | 369.1 / 395.6 / 345.8 | 237.7 / 265.1 / 228.4 | 508 / 496 / 512 | 1 / 1 / 0 |

In the [register client](../../crates/coord-jepsen/src/protocol.rs)
an unknown read result is a failed read. An unknown write or CAS
would be [indeterminate](../../crates/coord-jepsen/src/ops.rs).
The failures above have reason `resolved-unknown` and every history
had zero indeterminate operations. The read failures are an
availability issue under prolonged stalls.

### What failed the timing check

| Build | Schedule | Dropped rotations | Missed pauses | Raw alpha.2/s | Raw tested/s | Raw etcd/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Previous, pilot | 5 ms + 24% stalls | 1 | 1 / 120 | 937.8 | 992.7 | 882.4 |
| Previous | 5 ms + 24% stalls | 3 | 11 / 540 | 788.3 | 861.4 | 757.1 |
| Previous | 5 ms + 68% stalls | 2 | 3 / 648 | 388.4 | 410.7 | 356.0 |
| Main, 40 s | 5 ms + 24% stalls | 3 | 15 / 360 | 711.1 | 617.0 | 689.5 |
| Main, crossover | 5 ms + 24% stalls | 3 | 5 / 360 | 787.8 | 851.1 | 714.9 |
| Main | 5 ms + 68% stalls | 3 | 65 / 972 | 146.7 | 189.0 | 150.9 |
| Main | 5 ms + 68% stalls, direct | 3 | 21 / 972 | 284.2 | 281.3 | 259.1 |
| Main | 5 ms + 24% stalls, direct | 2 | 2 / 360 | 844.2 | 907.5 | 761.0 |
| Previous | 5 ms + 68% stalls, direct | 3 | 17 / 972 | 325.2 | 342.1 | 310.5 |
| Previous | 5 ms + 64% long stalls, direct | 1 | 1 / 252 | 348.2 | 381.8 | 358.6 |

The failed rows are diagnostic. Reporting the raw rates keeps a
practical risk visible. On the 40 s EPYC 9V74 stall runner the
candidate averaged 617.0/s against 711.1 and 689.5. The first two
rotations were losses to both. The slowest suspension took about
943 ms from its scheduled start. All three rotations missed at least
one deadline. The common fully suspended intervals covered just
80.2–81.3% of the scheduled time. In the 40 s crossover, the three smooth rotations
qualified and the three stalled rotations failed timing. We cannot
attribute the difference between its two conditions solely to the
scheduled stalls.

All 234 throughput histories returned valid Jepsen verdicts.
Across all builds and prototypes, 24 of 78 rotations failed timing.
Another 5 met timing and had failed reads. The remaining 49 rotations
met both criteria.
The excluded histories included 77 failures labelled
`resolved-unknown`. None of those requests enters the matched results.
Timing failures were concentrated on slower hosts, so the matched
numbers alone can overstate performance on variable disks.

### Rechecking the previous candidate

| Constraint | Rotations | alpha.2/s | Tested/s | etcd TLS/s | vs alpha.2 | vs etcd | Wins |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Ordinary disk | 3 | 2,627.7 | 2,823.6 | 2,028.9 | +7.5% | +39.2% | 3/3 |
| One CPU for five voters | 3 | 1,078.1 | 1,056.6 | 1,814.9 | −2.0% | −41.8% | 0/3 |
| 5 ms one way | 3 | 1,325.5 | 1,355.9 | 1,323.8 | +2.3% | +2.4% | 3/3 |
| 5 ms flush | 3 | 1,231.8 | 1,320.9 | 1,159.3 | +7.2% | +13.9% | 3/3 |
| 5 ms + 24% stalls, direct | 3 | 845.5 | 906.6 | 748.9 | +7.2% | +21.1% | 3/3 |
| 5 ms + 24% stalls | 2 | 966.8 | 1,008.5 | 873.5 | +4.3% | +15.5% | 2/2 |
| 5 ms + 68% stalls | 1 | 381.9 | 412.3 | 354.0 | +8.0% | +16.5% | 1/1 |

The previous candidate is `f95798cf`. Its 40 s pilot used dmsetup.
The 60 s comparisons repeated the more precise schedule with the
previous code and fresh alpha.2 and etcd controls. The pilot's CPU
loss was 41.8% against etcd. The main candidate's CPU job had a
different processor and more variable storage.

## What the candidate changes

The earlier [durability and read changes](alpha2-durable.md) remain.
They let a confirmed read use the contiguous prefix with matching,
final execution releases, while keeping authorization changes behind
the journal. The replay profile batches up to 128 records or 20 ms
of background projection work and retains the 100 ms projection
durability setting. Relative to the tag, the trust inventory records
the existing queue invariant for the new read query. Relative to
the previous candidate, the new batching work adds no trusted
functions or assumptions.

1. The leader now queues the common proposals of one turn once.
   It splits at the existing byte threshold and serializes each
   chunk once. Each destination still owns a separate outbox
   entry with that voter's prerequisites. A ballot, context or
   recipient change flushes the old batch. The same prerequisites
   apply to every split for a given voter.
2. The QUIC sender reuses two bounded vectors of descriptors and
   the byte count from admission. It clears both before the next
   wait, including after partial writes or lost credit. The stream
   limit, timeouts, queue budgets and flow-control permits are
   unchanged.

These changes retain the quorum, voting rules, feature activation
requirements, release checks, per-group journal sync, checkpoint
ordering and on-disk and wire encodings. The benchmark controls and
other prototypes live outside the proposed code.

## What the prototypes bought

The native tests used the same machine, one worker per voter, five
voters, 30 callers and the release's driver. The mix was 42% puts,
16% gets and 42% contended transactions with 32-byte values, 1,000
keys and three hot keys. The local delay held successful sync returns
for a further 5 ms. These are separate from the Jepsen comparisons.
There was no etcd in the native tests.

| Local workload | alpha.2 | Previous | New | vs alpha.2 | vs previous |
| --- | ---: | ---: | ---: | ---: | ---: |
| Five voters on CPU 0 | 1,165.1 | 1,329.7 | 1,333.2 | +14.4% | +0.3% |
| Ordinary storage | 3,933.1 | 4,129.9 | 3,994.4 | +1.6% | −3.3% |
| Successful sync + 5 ms | 1,892.7 | 2,118.6 | 2,147.3 | +13.5% | +1.4% |

There were three rotations per workload and 600 warm-up operations per
trial. All 27 trials completed their fixed operation counts, with no
refusals, unknowns or abandoned operations. All voters ended level.
At 5 ms the mean time a read waited **after** its index was ready
fell from 8.13 ms on the release to 0.062 ms previously and 0.058 ms
now. The earlier changes account for most of the difference from the
tag. There is no reliable overall speedup over the previous candidate
from this local comparison alone.

Shorter screens used two runs per variant with the order reversed.
They help decide what to keep testing. Timing drift was large enough
that small differences should be treated cautiously.

| Change | Control/s | Experiment/s | Condition |
| --- | ---: | ---: | --- |
| Profile-guided optimization | 1,421 | 1,484 | CPU, 34% reads |
| Profile-guided optimization | 2,277 | 2,109 | 5 ms, 34% reads |
| Hold application-only appends 0.9 or 4 ms | 2,277 | 2,274 or 2,151 | 5 ms, 34% reads |
| Space read rounds by 1 ms | 2,277 | 2,246 | 5 ms, 34% reads |
| Reuse QUIC descriptors | 1,242 | 1,417 | CPU |
| Encode proposals once | 1,242 | 1,294 | CPU |
| Encode proposals once | 2,089 | 2,081 | 5 ms |
| Collapse repeated current KV and session rows | 1,242 | 1,335 | CPU |
| Same row change | 2,089 | 2,020 | 5 ms |
| Gather for 1 ms on followers after a slow append | 2,089 | 1,861 | 5 ms |
| Gather for 1.2 ms on leader and 1.8 ms on followers | 2,089 | 1,866 | 5 ms |
| QUIC ACK threshold 32 and 5 ms maximum delay | 1,350 | 1,273 | CPU |
| Same QUIC setting | 2,085 | 2,041 | 5 ms |
| mimalloc v2 | 1,350 | 1,326 | CPU |
| Disable batch compression with mimalloc v2 | 2,053 | 1,990 | 5 ms |
| One runtime thread with mimalloc v2 | 1,326 | 1,361 | CPU |
| Combine allocator, one thread, ACKs and uncompressed journal | 2,085 | 2,061 | 5 ms |

The extra waiting on the leader and followers cut syncs per execution from 0.09289 to 0.08837
and cost 10.7% throughput. A separate flat profile of the new candidate
found 1,055 of 6,922 samples in allocation code. About 30% fell outside
the executable. This motivated the allocator trial. The screens gave
no reason to change the allocator, ACK policy or compression default.

### Reusing the sealed journal encoding

A further experiment serialized immutable records once, retained the
encoded bytes through append, moved owned updates into the overlay
and used borrowed keys within each collection. It retained record
validation, re-derived the digest on decode, and checked the bytes
against the original serializer in debug builds. Holding another
encoding may substantially increase memory on long backlogs. A QUIC
variant combined small writes to a stream up to 16 KiB. Three trials
per setting used 12,800 operations for CPU and 14,400 with slow syncs.

| Local configuration | Shared CPU/s | µs of server CPU/op | 5 ms flush/s |
| --- | ---: | ---: | ---: |
| Main candidate | 1,383.1 | 689.3 | 2,168.2 |
| Journal and overlay | 1,445.5 | 652.7 | 2,200.8 |
| Also pack QUIC writes | 1,442.8 | 654.7 | 2,189.5 |
| Also use one event loop | 1,485.1 | 643.6 | 2,203.6 |
| All three changes | 1,450.1 | 655.0 | 2,160.6 |

The local storage and transport prototype passed 503 tests with one
ignored. Its packed stream path passed all 61 transport tests with
packing enabled. The Actions variant used a single event loop and
the journal and overlay changes, with no packing.

| Constraint | Rotations | alpha.2/s | Tested/s | etcd TLS/s | vs alpha.2 | vs etcd | Wins |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| One CPU for five voters | 3 | 978.7 | 1,190.6 | 1,592.1 | +21.7% | −25.2% | 0/3 |
| 5 ms one way | 3 | 827.3 | 893.5 | 828.2 | +8.0% | +7.9% | 1/3 |
| 5 ms + 24% stalls, direct | 3 | 819.6 | 883.8 | 713.7 | +7.8% | +23.8% | 3/3 |

On the 40 s direct-I/O test all 360 pauses met the guard. All three
journal sync p99 measurements were 524.29 ms. Each
rotation beat both controls, with a mean successful p99 of 481.7 ms
against 484.3 for alpha.2 and 489.7 for etcd. End-of-run resident
memory averaged 89 MiB per voter for the prototype, 90 for the alpha
and 53 for etcd. This short run does not bound memory during recovery.

On one shared CPU, the prototype used 0.77 CPU ms/op against 0.94
for alpha.2 and 0.57 for etcd. All three systems used about 0.90
cores. Even on a runner with a 0.626 ms fdatasync p99, the prototype
lost every CPU comparison to etcd. On the network run a large win
in the first rotation pulled up the mean. The second lost to alpha.2
and the third to etcd. These results do not justify changing the
runtime policy or retaining encoded bytes in production.

The local version of the encoding prototype with one event loop also
passed the five-voter rolling test. Replay reached position 34,059 and
strict 23,389. The checker found zero violations or malformed reads.
Replay recorded four unknown writes and 921 incomplete reads. Strict
recorded eight unknown writes and 553 incomplete reads.

An [independent CPU experiment](https://github.com/tuplesky/tuplesky/actions/runs/52375517347)
ran QUIC and the domain on one Tokio event loop per voter. The
journal and materializer kept their own threads. The workflow header
still reports the requested worker count of one. Both single-loop experiments used a current-thread runtime. It averaged 1,023.2/s
against 780.1 for alpha.2 and 1,218.6 for etcd. It lost to etcd in
all three rotations, averaging 0.90 vs 0.77 CPU ms/op, despite a
better mean successful p99 of 54.3 vs 58.7 ms. This ran on a separate
Xeon 8573C and cannot establish the incremental gain over the main
candidate on the EPYC.

### Remaining CPU cost

The one-event-loop run came closest to etcd on one shared CPU.
At the same CPU utilization, moving from 1,023.2 to 1,218.6/s would
require about 16% less CPU per completion, from 0.90 ms to 0.76 ms.
In the main CPU test, moving from 906.5 to 1,216.6/s would require
a reduction from 0.89 ms to 0.66 ms. These estimates scale the
observed cost by the throughput ratio and ignore sampling error. The throughput data show little room for
extra waiting to coalesce requests. The allocation profile and the
cost of the CPU runs make client and peer message processing the
next places to measure separately.

## Safety, recovery and verification

[Verus](https://github.com/tuplesky/tuplesky/actions/runs/52374467096)
checked 2,976 items, including 2,196 in consensus. The trust and
format checks passed. All 802 guard-removal mutations were rejected.
The new proof checks the actual merge code. On success each recipient
is unchanged and has exactly the union of its old and incoming waits.
On rejection the old batch is unchanged. Three new mutations swap the
recipient or discard an old or new wait. A five-voter regression test
changes the eligible early recipients between proposals and checks
each release against the correct subset of barriers and identical bytes.
The proof covers the merge. Rust tests cover the surrounding wiring,
serialization and QUIC behavior. End-to-end runtime and physical disk
behavior remain outside the proof.

The main build passed a second full local verification, including
Z3 seeds 1 and 2, with the same 2,976 items passing under each seed.
The journal encoding prototype passed the trust and format checks
and a full default-seed verification. The 802 mutation results above
are for the main candidate.

The checked consensus profile passed 626 tests. Eight other packages
passed 1,056 with seven ignored, including two LazyFS tests run
separately. Clippy with warnings denied, formatting and documentation
checks passed.

* [LazyFS power loss](https://github.com/tuplesky/tuplesky/actions/runs/52374657238)
  passed under replay and strict with seed 20261228. Unsynced writes
  were lost. Every recovery quorum read back all 725 acknowledged
  puts in replay and all 407 in strict. Of 24 rounds, 21 reached the intended kill
  point and three hit the cap of 200 puts first.
* [Voter kills and partitions](https://github.com/tuplesky/tuplesky/actions/runs/52375815570)
  produced a valid Jepsen history at a target of 200/s. There were
  14,138 successes, 7,171 compare-and-set misses, 56 other failures
  and 64 indeterminate outcomes. All voters reached position 17,966
  within 6.2 seconds after clients stopped.
* Local 60 s register tests replaced all five running alpha.2 voters
  one by one, then rolled one back to the tag and forward again on
  its existing files. Both profiles had zero checker violations and
  zero malformed reads. Forced restarts interrupted requests.

| Profile | Established writes | Completed reads | Unknown writes | Incomplete reads | All voters at |
| --- | ---: | ---: | ---: | ---: | ---: |
| Replay | 14,062 | 33,325 | 4 | 122 | 14,086 |
| Strict | 11,106 | 26,377 | 4 | 31 | 11,127 |

## Reproducing the three-build comparisons

Each job used five voters and 30 unthrottled clients in three groups
of ten with the same register mix. Five clients read and 25 mixed
writes and compare-and-set. TupleSky used authenticated QUIC, the
replay profile and one Tokio worker per voter. etcd 3.7.5 required
mutual TLS for clients and peers. Both used the [same pinned Jepsen
fork](https://github.com/tuplesky/jepsen/commit/0d524a53c9c462bcfab60ec2d270b1714afc0e70).
The three execution orders were alpha/candidate/etcd, candidate/etcd/alpha
and etcd/alpha/candidate. No outcomes were used to choose the order.

| Job | Tested code | Measurement branch under `perf/` | Time per history |
| --- | --- | --- | ---: |
| [First replay](https://github.com/tuplesky/tuplesky/actions/runs/52371400580) | f95798cf | alpha2-replay | 40 s |
| [Previous, controlled](https://github.com/tuplesky/tuplesky/actions/runs/52375180091) | f95798cf | alpha2-controlled-prior | 60 s |
| [Current, crossover and constraints](https://github.com/tuplesky/tuplesky/actions/runs/52374651990) | 2b5a1b4c | alpha2-trace-final | 40 s |
| [Current, controlled](https://github.com/tuplesky/tuplesky/actions/runs/52375165456) | 2b5a1b4c | alpha2-controlled | 60 s |
| [Previous, direct I/O](https://github.com/tuplesky/tuplesky/actions/runs/52385897167) | f95798cf | alpha2-direct-prior | 60 s |
| [Current, direct I/O](https://github.com/tuplesky/tuplesky/actions/runs/52385882131) | 2b5a1b4c | alpha2-direct | 60 s |
| [Previous, long stalls](https://github.com/tuplesky/tuplesky/actions/runs/52390700880) | f95798cf | alpha2-longprior | 60 s |
| [Current, long stalls](https://github.com/tuplesky/tuplesky/actions/runs/52390689429) | 2b5a1b4c | alpha2-long | 60 s |
| [Sealed encoding](https://github.com/tuplesky/tuplesky/actions/runs/52387836988) | 2634b704 | alpha2-encoded-poc | 40 s |
| [One event loop](https://github.com/tuplesky/tuplesky/actions/runs/52375517347) | 4467376a | alpha2-one-runtime | 40 s |

The measurement branches use disposable GitHub-hosted Linux runners.
A timing failure marks the job red even when Jepsen found every
history valid. Consult the results job for per-build tables and
actual pauses. Set the branch and duration from the table.

```sh
gh workflow run jepsen.yml --ref perf/alpha2-controlled \
  -f scenario=throughput -f workload=register-etcd-mix -f concurrency=30 \
  -f time-limit=60 -f store=disk-barrier -f profile=replay \
  -f etcd-version=beside:3.7.5+tls@fork -f voter-workers=1/1 \
  -f pair-base=57c51187ddb082cf9a6c979652a7ce8a885e8ab8 \
  -f pairs=3 -f swiftpaxos=skip
```

To check the candidate locally, use the [pinned proof tools](../../proofs/README.md).

```sh
python3 scripts/ci/check_proofs.py --seeds 2
cargo test --locked --profile checked -p coord-consensus
cargo test --locked -p coord-storage -p coord-storage-redb -p coord-store-api \
  -p coord-session -p coord-sim -p coord-daemon -p coordd -p coord-transport
```
