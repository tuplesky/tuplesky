# TIP-0003 notes: phase F6

Milestone 2's full reading, and frame ballots for new domains
([TIP-0003](tip-0003-perf2.md), Section 8).

## What the build is

F6's build is F1 to F5 with the performance work that was read beside them
([milestone 2's notes](tip-0003-m2-notes.md)). That work came to `main` in four parts:
[task-d198](archive/tuplesky-alpha-prs-plan.md#task-d198) (CPU),
[task-d199](archive/tuplesky-alpha-prs-plan.md#task-d199) (the lab),
[task-d200](archive/tuplesky-alpha-prs-plan.md#task-d200) (journal and projection) and
[task-d201](archive/tuplesky-alpha-prs-plan.md#task-d201) (executed history).
[Task-d202](archive/tuplesky-alpha-prs-plan.md#task-d202) turns the feature on, and
[task-d205](archive/tuplesky-alpha-prs-plan.md#task-d205) has releases ship the build with a
profile.

## The milestone's reading

`etcd-parity`, on GitHub's runners: three alternating pairs of 60 s at each load, five
members a side on three CPUs, the client on the fourth, all with TLS, on the runner's disk.
Each run counts only if all five voters decided by frame. The target is 1.00x etcd at 30
and 120 callers, on two CPU models, and a p50 of at most 1.25x at one caller. **With a
profile-guided build it is met on all four CPU models that we got:**

| CPU | mixed, 30 | writes, 30 | mixed, 120 | writes, 120 | p50, 1 caller |
|---|---|---|---|---|---|
| Xeon 8370C | 1.47x | 1.37x | 1.34x | 1.15x | 0.73x |
| Xeon 6975P-C | 1.30x | 1.20x | 1.23x | 1.08x | 0.81x |
| Xeon 6973P-C | 1.39x | 1.23x | 1.25x | 1.03x | 0.73x |
| EPYC 9V45 | 1.28x | 1.12x | 1.14x | 1.03x | 0.82x |
| EPYC 9V45, again | 1.19x | 1.07x | 1.16x | 1.03x | 0.88x |

The second reading on the 9V45 and the one on the 6975P-C have `worker_threads = 1`, the
others 0. A second one on the 6973P-C lacks a run, so it has no verdict; its lowest is 1.05x.

p99 of all operations, TupleSky and etcd, in ms:

| CPU | mixed, 30 | writes, 30 | mixed, 120 | writes, 120 |
|---|---|---|---|---|
| Xeon 8370C | 10.9, 17.6 | 12.0, 17.6 | 27.9, 44.5 | 35.2, 46.5 |
| Xeon 6975P-C | 7.6, 11.9 | 8.3, 11.2 | 19.2, 29.6 | 24.2, 30.9 |
| Xeon 6973P-C | 9.4, 11.9 | 10.7, 10.9 | 23.9, 29.1 | 30.6, 29.4 |
| EPYC 9V45 | 11.1, 13.7 | 11.9, 12.4 | 25.8, 34.0 | 32.1, 35.9 |
| EPYC 9V45, again | 11.0, 12.2 | 13.0, 12.4 | 24.4, 32.3 | 31.0, 39.5 |

**The margin is thin in one cell:** 120 writers, 1.03x on the newest CPUs. Every pair there
was over 1.00x, 1.01x the lowest.

**A plain build with the default workers misses it by a little.** 120 writers: 1.05x and
1.13x on the EPYC 9V74, 0.98x on the Xeon 8573C, 0.95x on the 6975P-C. At one caller on the
6975P-C it does 0.82x of etcd's operations, where the other build does 1.36x: with five voters on three
CPUs, a worker a core costs a voter a wake of another thread for every frame.

**What each part gives.** F5 alone, a plain build with the defaults, was at 0.57x (EPYC
9V74), 0.65x and 0.66x (6975P-C) and 0.84x (7763) for 120 writers. The branch without
frames was at 0.61 to 0.84x, with the profile ([milestone 2's notes](tip-0003-m2-notes.md)).
So the milestone needs both, and a profile.

## The lab: what limits it

`perf-lab` keeps every side on one machine and takes away the CPU, the disk or the network
([task-d199](archive/tuplesky-alpha-prs-plan.md#task-d199)). Medians of four runners a
condition: three x86_64 (Xeon 6975P-C, EPYC 7763, 9V45 and 9V74 were among them) and one
arm64 (Neoverse N2), three rounds each. Five members on three CPUs, all with TLS.
Every voter decided by frame, with every part of F6 in the build
([the run](https://github.com/vicaya/tuplesky-perf/actions/runs/53100276531)).
Operations a second against etcd, and p99 of puts in ms:

| Limit | Load | alpha.2 | plain build | with a profile | p99: alpha.2, profile, etcd |
|---|---|---|---|---|---|
| CPU | mixed, 30 | 0.70x | 1.15x | 1.45x | 9.1, 5.2, 8.8 |
| CPU | mixed, 120 | 0.61x | 1.21x | 1.43x | 27.1, 14.9, 25.4 |
| CPU | writes, 30 | 0.56x | 1.02x | 1.24x | 10.4, 5.8, 8.7 |
| CPU | writes, 120 | 0.46x | 1.02x | 1.20x | 36.1, 18.2, 27.8 |
| CPU | mixed, 1 | 0.80x | 1.28x | 1.83x | 1.2, 0.7, 0.9 |
| Runner's disk | mixed, 30 | 0.80x | 1.36x | 1.75x | 17.5, 6.6, 11.9 |
| Runner's disk | writes, 120 | 0.52x | 1.15x | 1.37x | 37.0, 17.4, 28.9 |
| Runner's disk | mixed, 1 | 0.84x | 1.25x | 1.71x | 2.0, 1.1, 1.7 |
| 5 ms a flush | mixed, 30 | 1.75x | 2.83x | 2.98x | 18.6, 11.8, 35.8 |
| 5 ms a flush | mixed, 120 | 1.26x | 2.21x | 2.42x | 30.4, 18.4, 41.1 |
| 5 ms a flush | writes, 120 | 0.90x | 1.71x | 1.89x | 38.5, 19.5, 43.4 |
| 5 ms a flush | mixed, 1 | 0.59x | 1.09x | 1.13x | 12.8, 7.6, 15.7 |
| 40 ms round trip | mixed, 30 | 1.26x | 1.27x | 1.27x | 83.2, 81.4, 83.0 |
| 40 ms round trip | mixed, 120 | 1.27x | 1.30x | 1.31x | 87.8, 83.1, 86.2 |
| 40 ms round trip | writes, 120 | 0.94x | 0.99x | 1.00x | 94.2, 83.8, 86.2 |
| 5 ms round trip | mixed, 120 | 0.77x | 1.19x | 1.34x | 39.7, 21.0, 33.3 |
| 40 ms, 0.1% loss | mixed, 120 | 1.26x | 1.31x | 1.32x | 98.4, 84.3, 112.7 |

- **The lowest on any runner**, where the CPU or a disk is the limit, is 1.10x with a
  profile: one caller at 5 ms a flush. At 30 and 120 callers it is 1.12x.
- **Without a profile** writes do not beat etcd on every CPU: 0.93x at 30 callers and 0.96x
  at 120 on the EPYC 9V45, and 0.99x at 120 on one of two Xeon 6975P-C.
- **Memory:** past one caller, a voter holds 34 to 67 MiB at the end of the CPU and disk
  loads, etcd 52 to 62, alpha.2 77 to 133.
- **An earlier run read 1.04 to 2.58x at 5 ms a flush.** One of etcd's five members wrote to
  memory there and not to its slow disk, which a reviewer found. The lab now refuses a
  reading if a member's disk stays empty.
- **Writes at 40 ms** are a draw: every write takes the same two round trips on both sides.

## A lossy path: the window, not the loss

The last row above was a step back at first: with 0.1% loss a put's p99 was 171 ms, and 100
in alpha.2.
More throughput does not excuse it, since a frame ballot made it so.

- **What it was not.** Acknowledging every packet, or within 1 ms, changed nothing (153 to
  191 ms). Nor did the packet threshold of loss detection.
- **What it was.** CUBIC cuts the window for every loss and widens it only while it is filled.
  The links between voters are seldom full, so their windows went down to 5 to 33 KB, and a
  frame waited a round trip for each windowful. A per-command ballot spreads a caller's
  evidence over links from every voter. In a frame ballot a voter's callers all wait for its
  one link to the leader, so one small window makes all of them late.
- **BBR** has no such window, and p99 was 83 to 89 ms. But quinn's BBR is experimental, and
  twice it stopped the leader's link to a voter for more than 5 s.
- **What fixed it:** a floor of 64 KiB under the window of a link between nodes
  ([task-d203](archive/tuplesky-alpha-prs-plan.md#task-d203)).

Three rounds on an EPYC 9V45 and an EPYC 7763 each, mixed, 120 callers, round trips of 40 ms,
all sides with TLS. Operations a second against etcd, and the median of a put's p99 in ms:

| Path | alpha.2 | frames, no floor | frames, 64 KiB | p99: alpha.2, no floor, 64 KiB, etcd |
|---|---|---|---|---|
| no loss | 1.27x | 1.30x | 1.30x | 88, 84, 84, 88 |
| 0.1% loss | 1.27x | 1.21x | 1.31x | 96, 169, 84, 111 |
| 1% loss | 1.07x | 0.88x | 1.26x | 159, 303, 131, 149 |
| 20 Mbit/s, a queue of 200 packets | 0.82x | 0.70x | 0.75x | 190, 459, 217, 108 |

A first run on an EPYC 7763 and a Xeon 6975P-C read the same for 64, 128 and 256 KiB, and at
50 Mbit/s 1.00x to etcd with the floor, 1.06x without and 1.11x for alpha.2.

- **Losses** no longer cost more than the packet that is sent again.
- **The loss is the loopback's,** whose MTU is 65,536 bytes. A message of etcd's over 1,450
  bytes or so is one packet there and several datagrams of QUIC's, so etcd loses less here
  than it would between machines.
- **No queue filled.** Without the floor the leader's queue for a follower did, and that
  voter's callers got answers without a known outcome: 28 of 72,000.
- **Narrow links** are not helped or hurt much, and there TupleSky does not beat etcd
  ([#527](https://github.com/tuplesky/tuplesky/issues/527)). At
  20 Mbit/s the leader's link is full: it sends each follower about 470 bytes a write or
  transaction, 1.9 KB in all. Without the floor some frames were sent twice.
- **Longer paths** need more: at 140 ms a window of 64 KiB is 470 KB/s. The floor is a
  setting for that reason (`COORDD_WINDOW_FLOOR`), and could follow the round trip
  ([#529](https://github.com/tuplesky/tuplesky/issues/529)).

## The kill test: two faults that look alike

The full run of all parts failed once in
`voters_killed_mid_write_keep_every_answer_under_replay`. The test was repeated on the
fork's runners, 4 to 12 at a time:

| Build | Runs | Failures |
|---|---|---|
| before | 2,221 | 6 |
| with both changes below, 8 and 12 at a time | 2,000 | 0 |

In each of the six logs a voter redials another and is refused (`connection lost`).

- **One is a race** between two dials of a pair, which left a link one way until it aged out.
  It is on `main` and in alpha.2, and task-d204 fixes it. It takes some 5,000 pairs of dials
  to see it once.
- **Five end after 5 s.** A voter that is killed and restarted at once is refused while
  the other, with the lower ID, holds its connection to the dead process
  ([#533](https://github.com/tuplesky/tuplesky/issues/533)). It may then take the lead from a
  healthy leader. The test asked each leader once for a feature, and the next leader knew
  nothing of it. The test now asks again. The refusal itself is as before.
- **Telling them apart:** only the first goes on for longer than the idle timeout.
