# TIP-0003 notes: milestone 2

What was found while working towards milestone 2
([#481](https://github.com/tuplesky/tuplesky/issues/481)): at least etcd's
throughput, with TLS, on mixed load and on writes only. The design that
follows from it is [TIP-0003](tip-0003-perf2.md). Every figure here is from
the branch `claude/youthful-hawking-ewpc68` or a throwaway build off it.

## The projection's share of the disk

The etcd comparison's 60 s readings on GitHub's runners gave TupleSky
less than the short readings before them had: 0.42 to 0.46x of etcd's
writes a second at 30 callers on Neoverse-V3 runners, against 0.55x over
seconds. The disk was the reason. The runners' disks are capped (`fio`:
19,700 writes/s and 340 MB/s on the Neoverse, 34,700 and 222 MB/s on a
Xeon 6975P-C), and five voters on one of them sat at the cap: 19,200 to
19,500 writes/s, or 215 MB/s, where etcd used 11,000 to 12,000 and 72 to
116 MB/s. A short reading ends before the cap's burst allowance does.

**Where the bytes went.** All five voters, 30 callers, half puts and
half contended transactions of 256 B, on a disk held to the Neoverse
runner's cap (cgroup blkio throttle), 60 s a reading:

| `projection_durable_ms` | ops/s | put p99 | device KiB/op | device writes/op |
|---|---|---|---|---|
| 100 (64 commits, 4,096 records) | 3,356, 3,384 | 27 ms | 50 | 5.5 |
| 1,000 | 3,728, 3,819 | 18 ms | 37 | 2.6 |
| 2,000 | 3,773, 3,798 | 21 ms | 34 | 1.9 |
| 5,000 | 3,602, 3,748 | 25 ms | 31 | 1.4 |
| etcd 3 (TLS) | 5,204, 5,483 | 13 ms | 11 | 1.7 |

The journal's part is 13 KiB, half of it the zeroes written ahead of the
data. The rest is redb's durable commits: each writes every page changed
since the last one, and most of the pages a second of load changes are
changed many times in it.

**What a longer interval costs.** Not memory: resident sets were 107 to
116 MiB at 30 callers whatever the interval, and 116 to 139 at 120. The
projection's file grew by 5 to 12%. A follower killed under load (`kill
-9`) replayed 1,813 records in 39 ms at 2 s, against 23 in under a
millisecond at 100 ms, and served 1.3 to 1.6 s after its restart in
either case: the start's time goes to reading the journal. A domain that
goes idle makes the last commits durable with a sync of its own. There are
now up to a second of them (14 to 33 MB at 1,000 to 3,000 commands a
second, in a simulation of redb's tables), so that sync runs on the materializer's thread: on the domain's,
as it did, a request that came in that moment would wait for it.

**The syncs and the images in between** (runs 52460193115 and 52463259774
to 52463271382 on `vicaya/tuplesky-perf`). A 2 s interval alone made the
p99 worse on the EPYC runners: a sync of tens of megabytes, or an image
of every voter at once, held the journals' writes back for seconds. So a
sync goes to the device in pieces of 256 KiB in file order
(`coord-writeback`; 32 to 256 KiB made no difference), voters that share
a clock make their projections durable at turns of their own, and an image
is written at 16 MiB/s, doubled every 5 s. A page the kernel failed to
write in a piece fails that sync and every later one, since a later
`fdatasync` would not report it. TupleSky against etcd, by runner, with
the settings of alpha.2 and with all of these:

| runner | writes, 30 callers | p99, ms (etcd) | writes, 120 callers |
|---|---|---|---|
| EPYC 7763 | 0.91 → 1.08x | 36 → 20 (19) | 0.71 → 0.77x |
| EPYC 9V74 | 0.60 → 0.91x | 42 → 17 (16) | 0.52 → 0.69x |
| Xeon 6973P-C | 0.58 → 0.81x | 42 → 17 (12) | 0.50 → 0.63x |
| Xeon 6975P-C | 0.72 → 0.85x | 36 → 18 (11) | 0.57 → 0.63x |
| Neoverse-N2 | 0.82 → 1.03x | 33 → 16 (16) | 0.60 → 0.73x |
| Neoverse-V3 | 0.43 → 0.72x | 49 → 17 (8) | 0.36 → 0.60x |

**The least a write can cost the disk** (run 52475135478, nine runners,
two rounds of five sides). Medians over the runners, for writes and for
the mix of puts, reads and contended transactions, all five voters:

| build | writes, 30: of etcd's ops/s | p99, ms | KiB an op | server CPU, µs an op | writes, 120 | mix, 120 |
|---|---|---|---|---|---|---|
| before step 4 | 0.77x | 26 | 36 | 606 | 0.63x | 0.75x |
| history in segments, compressed | 0.77x | 21 | 31 | 595 | 0.67x | 0.81x |
| and no redo of the execution in the journal | 0.82x | 20 | 24 | 555 | 0.68x | 0.83x |
| and nothing durable but the journal | 0.90x | 18 | 18 | 555 | 0.71x | 0.87x |
| etcd | 1.00x | 12 | 14.5 | 478 | 1.00x | 1.00x |

The last three are throwaway builds, on the fork's `perf/floor`; only the
first part of the second row is built. So the journal alone, with one
copy of each command and one of its result, is 18 KiB a write, about 1.25
times etcd's, and the floor for this protocol without a change to what a
voter journals. **At 120 callers the disk is not what is left:** the
floor's build is still at 0.71 and 0.87x, on 508 and 393 µs of CPU an
operation against etcd's 390 and 398. Compression saved 1 KiB a write
with random values, so segments are not compressed.

**Executed history in segments** (task-d117, step 4). On a 4-CPU machine,
30 writers for 200 s: 49.8 → 39.1 KiB an operation at the device, p99
26.1 → 22.9 ms. 120 writers for 150,000 operations: 1.06x the operations
(1.01 to 1.11), 809 → 758 µs of server CPU an operation, and the resident
set 126 → 136 MiB, since the map holds up to two segments' rows.

On CI the first build of it (run 52479702274) was no better than the one
before it on the runners with a slower disk. All five voters cut their
segments at the same positions and wrote them at once, some 20 MB every
second or two, and the journals' syncs waited behind them: the p99 of 30
writers on Neoverse-N2 went from 17 to 24 ms. So a segment's file is now
written over most of the time until the next is due. Run 52491825709, nine
runners (6973P-C, two 6975P-C, 8573C, three EPYC 9V45, two Neoverse-V3),
three rounds, medians over the runners of the ratio to etcd and of the
p99 of puts:

| load | before step 4 | segments at once | segments spread out | etcd's p99 |
|---|---|---|---|---|
| 30 writers | 0.70x, 25 ms | 0.74x, 20 ms | 0.77x, 15 ms | 11 ms |
| 30, mixed | 0.93x, 14 ms | 0.95x, 15 ms | 0.99x, 12 ms | 10 ms |
| 120 writers | 0.58x, 56 ms | 0.59x, 47 ms | 0.60x, 42 ms | 30 ms |
| 120, mixed | 0.76x, 41 ms | 0.76x, 35 ms | 0.77x, 32 ms | 26 ms |

The resident set is about 20 MiB more in each (147 → 170 MiB for 30
writers; etcd 110).

**The loop must not wait for the materializer.** With each voter on a disk
of its own held to 3,000 writes a second and 125 MB/s, a trace of the
scheduler at 120 writers showed the domain loop asleep in
`Frontier::due_history`, 28 ms in every second and up to 10 ms at a time.
The loop asks at every turn whether a segment is due, which takes the
recovery map for writing, and a projection commit held it for reading all
the while it lowered. The commit now lowers over a copy, a pointer a
table, and the question is never waited for. The waits are gone from the
trace; three rounds gave 1.04x the operations (1.01 to 1.07) and a p99 of
83 ms against 97. etcd's there is 38 ms. What is left of the difference
is mostly CPU: five voters need 2.7 of the 3 CPUs they have, and each is
runnable without one for about as long as it runs.

**The event log in segments** (task-d117, step 4). What grew with a run
after that was `events_v1`: about 590 B a write (the value before and
after, and their metadata), kept until compaction and copied into every
image. It was 97% of an image after two minutes of writes, 158 MB. It is a
log by revision, as history is one by position, so it is kept the same way.
Run 52522236791, nine runners (two 6973P-C, 6975P-C, 8573C, EPYC 9V45 and
9V74, three Neoverse-N2), three rounds, medians over the runners of the
ratio to etcd, the p99 of puts, the bytes at the device an operation and
the resident set:

| load | history alone in segments | the event log too | etcd |
|---|---|---|---|
| 30 writers | 0.85x, 20 ms, 37 KiB, 222 MiB | 0.91x, 15 ms, 31 KiB, 204 MiB | 14 ms, 14 KiB, 178 MiB |
| 30, mixed | 1.03x, 15 ms, 26 KiB, 163 MiB | 1.07x, 13 ms, 22 KiB, 143 MiB | 13 ms, 12 KiB, 221 MiB |
| 120 writers | 0.65x, 49 ms, 33 KiB, 231 MiB | 0.69x, 43 ms, 28 KiB, 210 MiB | 38 ms, 8 KiB, 171 MiB |
| 120, mixed | 0.83x, 40 ms, 23 KiB, 228 MiB | 0.85x, 35 ms, 19 KiB, 205 MiB | 34 ms, 7 KiB, 276 MiB |

30 mixed callers are ahead of etcd on every one of the nine (1.03 to
1.27x). At 120 the difference that is left is CPU: 554 µs an operation
against 418 for writes.

With each voter on a disk of its own held to 3,000 writes a second and 125
MB/s, on one machine: 30 writers 1.16x the operations of the build before
(two rounds) and a p99 of 18 ms against 62; 120 writers 1.14x and 67 against
123 (etcd's 38). With a `Compact` every 25,000 puts: 1.13x (three rounds,
1.08 to 1.19) and 36 against 66 ms, at the same CPU.

The first build of it was wrong about memory: 201 MiB after 300,000 writes
where the one before had 171. A heap profile had 47 MiB of event rows in
memory, some 60,000 where 8,000 were expected. The rows a segment holds
left at the rate new ones came, one for one, and the next segment waits
until they are gone, so the log only grew. Now four go for each that comes
(145 MiB), and a test runs a load that never stops.

**What is left in the projection** is the current rows. redb is 4.6% of the
servers' CPU at 120 writers, so taking those out as well could save about
that much CPU and some 9 KiB of the bytes an operation (inferred from the
sizes), for a store of our own under every current read. Not taken.

**Where it stands against etcd.** Milestone 2's readings (#481) of
`78c846d6`, built with `scripts/build/pgo.sh` and with `worker_threads = 0`:
three pairs of 60 s each, five voters on one disk and three CPUs
(`etcd-parity` runs 52540093140 to 52540112516 on the fork). Throughput
against etcd's, and the p99 of every operation with etcd's in brackets:

| runner | mixed, 30 | writes, 30 | mixed, 120 | writes, 120 |
|---|---|---|---|---|
| EPYC 7763 | 1.33x, 14 ms (20) | 1.14x, 16 (18) | 1.03x, 42 (50) | 0.84x, 53 (53) |
| Xeon 6975P-C, three | 1.03 to 1.07x, 9 to 10 (11 to 12) | 0.86 to 0.90x, 11 to 12 (11) | 0.81 to 0.84x, 26 to 29 (28 to 30) | 0.64 to 0.68x, 33 to 37 (29 to 31) |
| EPYC 9V45, two | 0.93 to 1.01x, 11 to 12 (11 to 12) | 0.79 to 0.81x, 13 to 15 (10 to 11) | 0.73 to 0.76x, 29 to 34 (27 to 29) | 0.61x, 38 to 43 (27 to 32) |

At one caller it does 1.10 to 1.56x etcd's operations, at 0.67 to 0.91 of
its p50. The target is 1.0x in every cell on two CPU models, so it is
**not met**: 120 writers miss it on every CPU, and 120 mixed and 30 writers
miss it on the newer ones.

With a disk for each voter, as separate machines have, each held to 3,000
writes a second and 125 MB/s (one 4-CPU machine, five voters on three
CPUs, three rounds; alpha.2 at its defaults). The p99 is of puts, and the
memory is a voter's resident set:

| load | alpha.2 | this | with the profile | etcd |
|---|---|---|---|---|
| 30, mixed | 0.53x, 35 ms, 148 MiB | 0.89x, 19 ms, 114 MiB | 1.06x, 16 ms, 119 MiB | 15 ms, 114 MiB |
| 30 writers | 0.45x, 58 ms, 150 MiB | 0.75x, 25 ms, 113 MiB | 0.84x, 23 ms, 118 MiB | 17 ms, 95 MiB |
| 120, mixed | 0.46x, 86 ms, 152 MiB | 0.70x, 66 ms, 121 MiB | 0.76x, 66 ms, 121 MiB | 35 ms, 130 MiB |
| 120 writers | 0.44x, 106 ms, 160 MiB | 0.63x, 89 ms, 123 MiB | 0.69x, 71 ms, 127 MiB | 51 ms, 103 MiB |

By what limits it (`perf-lab` run 52540117101; short runs, three rounds,
four runners a row: one arm64 and three x86_64 of the Neoverse-N2 and V3,
6975P-C, 6973P-C, 8370C, EPYC 7763, 9V74 and 9V45). The median runner's
throughput against etcd's and the range, and the p99 of puts. Writes here
are puts alone:

| limit | load | alpha.2 | this, with the profile | p99, ms: alpha.2, this, etcd |
|---|---|---|---|---|
| CPU | mixed, 30 | 0.78x (0.69 to 0.82) | 1.13x (1.00 to 1.27) | 12, 10, 12 |
| CPU | mixed, 120 | 0.66x (0.63 to 0.71) | 0.97x (0.90 to 1.10) | 34, 30, 33 |
| CPU | writes, 30 | 0.62x (0.55 to 0.66) | 0.87x (0.77 to 0.98) | 13, 11, 12 |
| CPU | writes, 120 | 0.49x (0.45 to 0.51) | 0.72x (0.68 to 0.86) | 41, 40, 34 |
| the runner's disk | mixed, 30 | 0.79x (0.76 to 1.09) | 1.20x (1.17 to 1.39) | 51, 90, 90 |
| the runner's disk | writes, 120 | 0.49x (0.47 to 0.64) | 0.76x (0.72 to 1.05) | 169, 118, 132 |
| a flush of 5 ms | mixed, 30 | 1.43x (1.25 to 1.56) | 2.11x (1.87 to 2.32) | 19, 14, 33 |
| a flush of 5 ms | mixed, 120 | 0.91x (0.82 to 1.23) | 1.34x (1.32 to 1.78) | 39, 32, 41 |
| a flush of 5 ms | writes, 120 | 0.66x (0.62 to 0.74) | 0.99x (0.90 to 1.23) | 51, 37, 44 |
| 5 ms round trip | mixed, 120 | 0.76x (0.74 to 0.88) | 0.98x (0.97 to 1.08) | 30, 25, 23 |
| 40 ms round trip | mixed, 120 | 1.28x (1.28 to 1.30) | 1.30x (1.30 to 1.30) | 86, 83, 84 |
| 40 ms round trip | writes, 120 | 0.95x (0.94 to 0.97) | 0.99x (0.98 to 0.99) | 89, 84, 84 |

A voter's memory in these rows is 42 to 70 MiB (medians), against 78 to
129 for alpha.2 and 53 to 62 for etcd. The p99 of the runner's disk is mostly
that of the two 9V74 runners, whose disk stalled every side.

**What is left is CPU,** 441 to 535 µs an operation against 289 to 330 for
120 writers on the newer CPUs. The profile of the loop is flat, and the
disk's floor (above) does not reach etcd there either. So the rest is in
how much work the protocol has each voter do for a command.

**The frame as the unit of decision, measured** (B2 and B3 of
[the batching rule](design/tuplesky-batching-rule.md), Section 10.7). A
scratch build off this branch, on the fork and never to land: one binary,
with the protocol chosen when a voter starts.
- **B2:** a follower takes the leader's frame whole. One journal row holds
  the frame's bytes, one acknowledgement goes back once it is durable, and
  the leader counts a majority a frame. Each frame names the digest of the
  chain before it, which the follower checks. Execution and materialization
  stay a command at a time, at every voter.
- **B3:** B2, and the leader proposes by frame: one row, one barrier and one
  encoding for all four followers, without a command's dependency row,
  record or votes.
- **What it leaves out:** elections, recovery, catch-up and re-sends know
  nothing of these rows, so the readings are without faults and the savings
  are upper bounds. Every voter executed every command in all 450 runs.

Locally, for the go/no-go (Xeon at 2.3 GHz, five voters on three CPUs, on
tmpfs, no profile, 3 or 4 rounds): servers' CPU an operation in µs, and p99
in ms. The mix is a third each of reads, puts and contended transactions:

| callers | load | base | B2 | B3 |
|---|---|---|---|---|
| 120 | mixed | 513, 44 | 359, 31 | 306, 27 |
| 120 | puts | 620, 53 | 407, 34 | 359, 31 (B2 beside it: 391, 33) |
| 30 | puts | 543, 12.7 | 366, 8.5 | 334, 8.2 |
| 5 | puts | 1,209, 5.4 | 934, 3.8 | 898, 3.8 |
| 1 | puts | 1,700, 1.7 | 1,480, 1.5 | 1,367, 1.3 |

- **B2 − B1 at 120 callers is −0.15 ms an operation mixed, and −0.21 for
  puts.** The rule goes at −0.10 or more. This branch's base has B1 already
  (task-d102's frame batch). p99 falls at 1 and 5 callers
  (puts alone; p50 was not tabled).
- **B3 − B2** is −0.03 to −0.05 ms.
- **Where it comes from:** the audit bounded the loop's part at 0.11 to
  0.13 ms, and the loop gives 0.12 mixed (0.17 for puts). The materializer
  and the appender, which that bound left out, give 0.03 more (0.05), with
  no payload row to move at an execution.
- **At 120 callers** a follower's loop goes from 84 to 50 µs a command and
  the leader's from 136 to 105, then to 77 under B3. A lowering holds 17
  commands at a follower in every build.
- **One encoding for the four followers, without the protocol change,** is
  not worth taking: queueing and encoding are 2 to 3% of the leader's loop.

Against etcd (`perf-lab` run 52585393330 on the fork, each build with its
profile and `worker_threads = 0`, three rounds; EPYC 9V74 and 9V45, Xeon
8573C, 6975P-C and 8370C, Neoverse-N2, and EPYC 7763 for the disk rows).
The median runner's throughput against etcd's and the range, then the p99:

| limit | load | runners | this branch | B2 | B3 | p99, ms: branch, B2, B3, etcd |
|---|---|---|---|---|---|---|
| CPU | mixed, 1 | 7 | 1.55x (1.25 to 1.76) | 1.81x (1.47 to 1.88) | 1.93x (1.54 to 1.94) | 1.1, 0.8, 0.7, 1.0 |
| CPU | mixed, 5 | 7 | 1.00x (0.98 to 1.18) | 1.21x (1.20 to 1.35) | 1.29x (1.25 to 1.39) | 2.7, 2.1, 2.1, 3.7 |
| CPU | mixed, 30 | 7 | 1.01x (0.99 to 1.16) | 1.30x (1.29 to 1.45) | 1.44x (1.41 to 1.54) | 7.9, 5.9, 5.7, 11.4 |
| CPU | writes, 30 | 7 | 0.78x (0.76 to 0.91) | 1.13x (1.09 to 1.21) | 1.25x (1.23 to 1.37) | 8.6, 6.2, 5.6, 8.6 |
| CPU | mixed, 120 | 7 | 0.95x (0.89 to 0.99) | 1.33x (1.24 to 1.37) | 1.49x (1.40 to 1.54) | 30, 21, 20, 39 |
| CPU | writes, 120 | 7 | 0.71x (0.65 to 0.74) | 1.08x (1.02 to 1.12) | 1.26x (1.17 to 1.28) | 39, 24, 22, 33 |
| the runner's disk | writes, 120 | 4 | 0.79x (0.68 to 0.92) | 1.18x (1.02 to 1.37) | 1.38x (1.21 to 1.55) | 35, 27, 25, 35 |
| a flush of 5 ms | writes, 120 | 4 | 1.09x (0.95 to 1.16) | 1.43x (1.29 to 1.47) | 1.51x (1.43 to 1.63) | 34, 24, 22, 43 |

- **In these short runs B2 alone is at or over etcd at every load on every
  runner,** and its p99 is under etcd's in each. A voter's resident memory at 120 callers is 48 to
  59 MiB under B2 and B3, against 61 to 73 for this branch and 56 to 62 for
  etcd.
- **B3 with two of the five voters lazy** (they journal and acknowledge a
  frame, and don't execute it) is 1.60x etcd (1.50 to 1.67) for 120 writers.
  Only writes were read: the build has no way to forward a lazy voter's
  reads.

**On milestone 2's own runs it is closer** (`etcd-parity`, runs 52590413645
to 52590431330 on the fork, built with `scripts/build/pgo.sh` and with
`worker_threads = 0`): three pairs of 60 s each, on the runner's
disk, puts and contended transactions together as the writes, one runner a
row. One caller was not run. Throughput against etcd's, and the p99 of
every operation with etcd's in brackets:

| build | runner | mixed, 30 | writes, 30 | mixed, 120 | writes, 120 |
|---|---|---|---|---|---|
| B2 | Xeon 6975P-C | 1.30x, 8 ms (12) | 1.17x, 9 (11) | 1.06x, 22 (30) | **0.89x**, 28 (31) |
| B2 | Xeon 6973P-C | 1.31x, 11 (13) | 1.15x, 12 (12) | 1.11x, 25 (33) | **0.95x**, 31 (34) |
| B2 | EPYC 9V45 | 1.21x, 12 (13) | 1.01x, 14 (12) | 1.00x, 28 (30) | **0.87x**, 34 (34) |
| B3 | EPYC 9V45 | 1.28x, 11 (12) | 1.12x, 12 (12) | 1.17x, 26 (33) | 1.00x, 32 (34) |
| B3 | EPYC 9V45 | 1.29x, 12 (13) | 1.17x, 12 (12) | 1.13x, 28 (32) | **0.97x**, 31 (32) |
| B3 | Xeon 8573C | 1.41x, 14 (19) | 1.26x, 17 (17) | 1.22x, 32 (45) | 1.06x, 39 (47) |

- **Mixed and 30 writers are at or over etcd's throughput with either build.** This branch without them
  is at 0.61x for 120 writers on the 9V45 and at 0.64 to 0.68x on the
  6975P-C (above).
- **120 writers need B3, and it leaves no margin there:** 0.97 to 1.06x,
  as an upper bound. What recovery, catch-up and re-sends by frame add has
  to come from somewhere else, so the frame alone is not shown to meet the
  milestone in that one cell on the newest CPUs.
