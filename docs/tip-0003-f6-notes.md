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
[Task-d202](archive/tuplesky-alpha-prs-plan.md#task-d202) turns the feature on.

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
