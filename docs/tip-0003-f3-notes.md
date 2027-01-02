# TIP-0003 notes: phase F3

The machine of [TIP-0003](tip-0003-perf2.md)'s frame ballots. **Being built.** The
core is there with its simulator ([task-d182](archive/tuplesky-alpha-prs-plan.md#task-d182)), and the daemon runs it
([task-d183](archive/tuplesky-alpha-prs-plan.md#task-d183)), and whole voters run through
`protocol_sim`'s faults with their traces checked against the model
([task-d184](archive/tuplesky-alpha-prs-plan.md#task-d184)). [The gate](#the-gate) was read twice. One of its
three conditions did not hold at first, and [all three do](#the-gate-again-with-less-cpu)
now that a command costs less CPU.

## The parts

One machine for every role, beside today's `Leader` and `Follower` and not inside
them. Those two are mostly bookkeeping for each command, which one log replaces.

1. **The core** (`frames/machine.rs`): F1's `VoterLog`, `VoteCount` and `select`
   driven by F2's messages and rows. It leads, follows, takes over and catches
   up. What goes in is a command, a message or a row made durable. What comes
   out is a row to write, a message with the row it waits for, and the decided
   log to execute. It has a simulator of its own, at three and five voters.
2. **The node:** the core as a third `Machine` in `coord-daemon`, with
   admission, execution, releases and reads (`frames/replica.rs`). Nothing turns
   it on but the tests and one cargo feature, since no released build may know
   it before F5.
3. **The fault rows:** `tests/frame_sim.rs` runs the shell around the core
   through `protocol_sim`'s rows, and its traces are checked against
   `FrameLog.tla`.

Then the gate, against today's performance branch.

## What the core has to keep

From F1's `requires` and F2's notes:

- Nothing is said of a step before its row is durable. The leader's frames are
  the exception (rule 2), but for a domain's first leader, which waits once.
- A candidate binds a ballot once.
- Frames and Syncs of a ballot that the voter itself led are dropped. After a
  restart it leads nothing but still follows that ballot.
- The peer store rows that a frame Sync teaches are in the journal before its
  log row, or with it.
- A Sync that does not fit one batch goes through staged rows. While they are being
  moved, a row for a later command, another Sync's rows and a second attempt at the
  same ballot would each spoil the log ([review of
  #494](https://github.com/tuplesky/tuplesky/pull/494#discussion_r5096453515)). So
  an install gives out all its batches in one turn, the move among them, and a voter
  that restarts within one first deletes what was never switched in and finishes the
  move. Nothing it does later can be in the journal before that.
- A tail has at most `MAX_TAIL` commands.
- In-memory executions ahead of the leader's own journal have a bound: the
  machine proposes at most `MAX_OPEN` commands past its journal, and past what is
  decided.
- At three voters the fast-set follower does not decide by its own count if
  reads are to wait for the leader's commit alone.

## What building the core showed

- **A turn is one write, in one batch or a few.** What claims that something is
  durable waits for the batch that has its rows. A batch takes effect whole, and
  each step of the model is within one, so a crash comes between two steps.
- **A voter can execute more than its rows say it accepted.** It takes a command
  ahead, learns that it is decided, and executes it, since its journal has the
  bytes. A crash can then come before the row that calls it accepted. The first
  version refused to start from such a store. What was executed now counts as
  accepted, as in the model's restart.
- **The log finds a command by an index of its own.** F1's search read the whole
  log for each command. The index is proved to say what the search said, so rule 1
  still rests on nothing that the machine keeps beside it.
- **What a turn gives up again is not spoken of.** A voter can take a command
  ahead, or a frame, and lose it in the same turn to a decision or a Sync. Its
  vote would break nothing, as if it had voted first. But nobody has a use for it.
- **A Sync that comes again is acknowledged at its own end.** The first version
  acknowledged all that the voter had accepted. That can be more than the leader
  knows, which then took no notice and sent its Sync for ever.
- **A restart writes at once that it accepted what it executed.** Else rows
  written later leave a tail on the disk that is longer than there may be, and
  the next restart refuses it.
- **A selection can need bytes that only a lost voter had.** The candidate goes on
  taking reports until it binds. If the holder gives nothing between two ticks,
  its report is dropped and the selection made again from who is still heard. The
  Sync counts the stores of the majority that was selected from, and no others.
- **A Sync sent before its ballot is bound durably** broke nothing in the
  simulator. A ballot is bound once, whatever happens to its candidate, so the
  wait in rule 9 may not be needed for safety. It stays: the proof has it.

- **A turn can be larger than a journal record.** The first version gave a turn's
  rows as one batch, so four 1 MiB puts in one turn stopped a leader, and a voter
  that lacked 4 MiB died again on each restart (review on
  [#495](https://github.com/tuplesky/tuplesky/pull/495)). A turn now gives as many
  batches as it needs, cut between steps. What a voter learns to be decided is
  learned a row at a time. A Sync's install is one step, so a large one is staged:
  its rows, then the log row that switches them in, then their move, in the same
  turn. A crash after any of these batches leaves a voter that finishes the move.
- **Under load, a fetch must not start again for each decision.** It did, so a
  voter that was behind threw every part away and asked for the log once more. A
  fetch now goes on to its end, and the longest decision that came meanwhile is
  fetched after it.
- **A voter that follows the leader needs no fetch.** The leader has up to three full
  frames on their way to it, and the next goes as one is acknowledged. So a voter
  that is behind is sent the log from where it is until it is on the live frames
  again, and what is proposed meanwhile goes in longer frames. Three frames are at
  most 3 MiB, once a round trip. A voter behind a long link and a load above that does
  not catch up.
- **A late frame is not a lost one.** QUIC sends a lost packet again, so a frame is
  lost only with its link, or when a link or a voter had no room for it. At first the
  voter acknowledged where it is at every gap, and the leader took that, or a tick of
  250 ms without news, for a loss and sent up to four frames again. On a link that
  loses packets every loss did that, the copies filled the link, and more came late.
  With voters 70 to 140 ms apart, 360 commands a second of 1 KiB and 1% of packets
  lost, a put took 7 s where it takes 80 to 170 ms now.
- **So the leader goes back only for a reason:** the voter dropped a frame and says
  where it is, its link was replaced, its link refused a message (then at the next
  tick), or it said nothing for four ticks while something was on its way. The last is
  a guess, so one frame goes, and each time the leader waits twice as long, up to
  sixteen ticks.
- **A frame that comes twice is acknowledged twice, and is no gap.** The leader took
  it for one and sent the live frames again, which then came twice too, for ever.
  It now keeps how far it had sent when it last went back, and goes by a repeated
  acknowledgement only past that.
- **A voter that is being repaired learns as it goes.** A decision past what it has
  covers what it has.
- **A frame can come before the one it follows,** a moment if nothing was lost, and a
  round trip if a packet was: each stream between two voters has a reader of its own.
  The voter dropped it, and was sent it again a round trip later, with all that came
  since. At 16 KiB a command and 900 a second, 80 ms from the leader, that was some
  twenty times in twelve seconds. Now it keeps such frames, up to four full ones, and
  takes them when the one before them comes. Only if it can't keep one does it say
  where it is.
- **A Sync can take the staged way with nothing to stage.** One that only shortens
  the log, by more rows than a batch deletes, left its mark in the log row for
  good. The voter went on, and a restart lost what it had taken since. Part 3's
  simulator found it. The mark now goes with the last deletion, and a voter that
  finds one finishes that first.
- **Each step has to make room for itself.** The first version of the batches
  checked that a small Sync fits one, and not that it fits what the turn had
  already. The tests had one large step in each turn.

## What the simulator covers

`tests/frame_machine.rs` runs domains of three and five voters. Links lose,
repeat and reorder messages, some journals are slow, voters crash with any part of their
batches durable and start again from their rows, and candidates compete. A voter's
turn takes in several events at times. All decide one log, what may be
materialized is on the disk, and once nothing is lost every voter gets it all
and the domain goes on. After that, messages are lost again under the settled
leader, and what a voter missed has to come without another ballot. Every other
domain has small bounds (`Limits`), so that logs come in many parts and most Syncs
are staged; voters crash with only some of those batches durable. CI runs 1,000
domains (`FRAME_RUNS`).

Fifty-one faults were put into the machine one at a time, and the tests catch 48.
Among them: an acknowledgement, a vote ahead, a report or the leader's own vote
before it is durable; rows left past a cut, or not shortened; each step of a staged
install left out; each part of the repair left out; and the counted stores lost.
The random runs alone do not find those that say something too early in every
setting, nor those that only make repair slow, so a test of its own pins each. The
three that pass change nothing that can be seen: a restarted voter that takes staged
commands for journaled (they are), what would wait for a batch that is always there,
and one of two ends that are equal after an install.

How the leader sends got fourteen more, and the tests catch 13. With the other one a
frame that was read from the store goes out though the voter has it by then.

## The node

**What it takes from today's:** admission, execution, the applier, the releases,
the read rounds, the peer stores' check and the flush. The machine's turn is the
runtime's flush, so what a voter does between two flushes is one batch, or as few
as a journal record's size allows.

- **A command executes only from a batch that was given out.** Decided is not
  enough: the leader's frames go before its own journal has them, and a follower
  can learn of a decision in the turn that brings the command. The journal then
  has the command's row before its execution, as rule 11 asks.
- **An executed command's payload stays in its entries row.** The store used to
  refuse an execution without a pending payload to move to `payload_v1` (task-d113,
  rule (b)). Writing it there would journal each payload twice. Past the start of
  a frame log it now takes one without. A voter of such a domain served nobody
  executed history the old way, and a checkpoint of it had no payloads, until
  [F5](tip-0003-f5-notes.md) moved those rows to the executed history.
- **For F4: that rule goes by position alone.** The store keeps the lowest start of
  a frame log that it ever saw. TIP Section 7 lets a per-command ballot follow a
  frame ballot that no majority installed. A voter that did install that one would
  then take any later execution without a payload. F4 has to check that an entries
  row covers the position, or to clear the start when such a ballot is left.
- **The peer stores that a Sync teaches are journaled in a batch before the one
  that installs it.** F2's notes said the same batch. Earlier does as well: a
  crash between the two leaves a voter that knows more stores than it needs. The
  voter records them as the Sync is installed and not at the turn's end: a wiped
  peer that spoke in between was taken for the one that the Sync counted (reviews
  on [#496](https://github.com/tuplesky/tuplesky/pull/496)).
- **A promise can come late, and the voter has to follow it then.** A leader
  promises a higher ballot only once its own log is durable, so the machine can
  move as a batch completes and not as a message arrives. The voter around it
  looks after each flush. Reads need the same care: a promise counts for one only
  once it is durable.
- **There is no evidence for each command.** Only the leader's release answers a
  client, so the three ways to answer on it (`answer_on_release`, batched rounds,
  releases at execution) are always on in a frame ballot.
- **A retry key used again for another command** is refused at its execution. No
  table of keys is kept beside the log.
- **The whole log was in memory** until [F5](tip-0003-f5-notes.md). The gate's memory
  figures have to be read with that.

**The measured build** was `coordd` with the cargo feature
`frame-ballots-without-activation`, which started a new domain in frame ballots. It was for
the gate alone, and [F5](tip-0003-f5-notes.md#the-feature) removed it. Every other build
refused to open a store that has a frame log, to serve it or to back it up. Now one is
refused that lacks the feature's marker. `coordd` looks after the attach, through the read gate: a
journal-first store has its protocol rows in the recovery map and not in the
projection, so the rollback guard, which reads the projection, never sees them.
`--check` opens no store, so it says nothing of it.

`coord-daemon/tests/frames.rs` runs three real nodes over journal-first stores:
commands, a repeated one, reads, a lost leader and restarts from the store, and
random schedules of them all (`FRAME_NODE_RUNS`, 60 in CI).
**A voter in frame ballots stops at the first batch that its journal definitely did
not take,** whoever's it is. Today's protocol learns a lost row again. Here later
batches rest on it and none says so: a voter could reach a Sync's label without the
stores that the Sync counted. A review found this.

Eighteen faults were put into the node, the store and the shell one at a time, and
the tests catch 17. The other leaves out a look at the machine's ballot that the end
of the turn repeats. Several got past the first version of the tests, so each has a
test of its own.

`coordd`'s own tests ran on the measured build too. The multi-host ones pass. Nine
of the 88 in `tests/cli.rs` do not, and are not meant to: six restore a backup,
which it refuses until F4, and three look for what only the old protocol writes or
sends (a command's own records, a proposal sent early). So does one in
`tests/jepsen_shim.rs`, which restores a backup.

## The fault rows

`tests/frame_sim.rs` has whole voters with a journal each, a collector and its
client, at three and five voters. It is a file of its own and not a mode of
`protocol_sim`. That one's nodes are today's `Leader`, `Follower` and `Recovery`,
and its rows reach into their messages. A row has the same number there as here,
and most of its rates. These differ:

- **Row 1:** the capacity is 8, not 32, so that its bursts go past it.
- **Row 5:** a repeated command reaches as many voters as a new one.
- **Row 18:** a command reaches 35% of the voters, and the leader is also deposed
  when nothing of its own is undurable. Without both, an old leader hardly ever
  gets a read that it could answer.
- **Row 21:** any batch fails, at 3%, and not payload batches at 15%.
- **Row 24:** 10% of the messages are lost, and catch-up is not slowed.
- **Everywhere:** `protocol_sim` keeps a majority up through its own crashes, and
  `frame_sim` does not.

| Rows | Here |
| --- | --- |
| 1 to 5, 9, 10, 12, 14, 18, 19, 21 to 24 | The same fault, on a frame ballot. |
| 16, 17: acknowledgements to followers are lost | There are none. A follower learns from its leader's `Decided`, and lost messages are in every row. |
| 20: a crash between a command's payload and its order | There is no such place: an entries row has both. |

**The crash matrix:** in one run each, a voter crashes once after each of its
writes, before it hears that the write is durable and after. Every voter does, at
three and five voters. One seed has small limits and lost messages, and 42 of its
crashes leave staged rows on the disk.

**What the traces showed:**

- **They find what the simulator does not.** Six faults that let something out
  too early, or leave something out of a report, pass `frame_sim`'s own checks in
  the runs that were tried. The model refuses the trace of each. What such a
  fault breaks needs a crash at the right moment, and the trace shows the missing
  vote without one.
- **They found one step that the proof does not have.** A voter that was asked again
  for its report made a new one from the log as it was then. If it had learned a
  decision since its promise, that was another report for the same ballot, and
  rule 8 is proved for one. It may be harmless, since what it learned is decided,
  but nothing shows that. The voter keeps the promise's report now and sends that
  again. A restart forgets it, and the candidate's next ballot asks anew. A
  reviewer found this in 4 of 4,000 runs, on seeds that the set did not have.
- **The other refusals were the check's.** All that had to change was in the check:
  the model lets a voter learn only what its leader knows now, and promise only
  while the candidate still campaigns. A late message does neither. The proof has
  both steps wider, so no rule changed.
- **The simulator found one.** Every other run has small limits, so that batches
  fill up and Syncs are staged. In row 10 a voter then lost, on a restart, what it
  had taken after a Sync that only shortened its log.
- **A trace check needs its own copy of what the model forgets.** `FrameLog` drops a
  ballot's reports once it is bound, so a late report was taken unread. The trace
  module keeps them.
- **A refused trace needs a control.** Each mutant's run is checked without its
  change too, and must be a behaviour then.

## The gate

The first reading, on 2026-12-30: the measured build with F3 merged into the performance
branch, against that branch (the base). Two of [the three conditions](tip-0003-perf2.md#the-f3-gate)
hold, and the third does not. The owner chose to cut CPU before F4, with no change
to the protocol.

- **Base:** `a71b7706`, the head of `claude/youthful-hawking-ewpc68`.
- **Measured build, for the local pair:** `cb08ed65`, the base with F3's node
  (`66cb0a7f`) merged in, built with `frame-ballots-without-activation`.
- **For milestone 2's runs:** `af43e96d` in `vicaya/tuplesky-perf`, which is `cb08ed65`
  with that feature on by default. EPYC 9V74: [first](https://github.com/vicaya/tuplesky-perf/actions/runs/52759353055) and
  [second](https://github.com/vicaya/tuplesky-perf/actions/runs/52759355756). Xeon [6973P-C](https://github.com/vicaya/tuplesky-perf/actions/runs/52759359467)
  and [6975P-C](https://github.com/vicaya/tuplesky-perf/actions/runs/52759363177).
- All of it is from before a voter kept its promise's report (above).

**1. The saving is real: yes.** One pair with the base run twice, five voters on
three CPUs of a Xeon, state in memory:

| Load | ops/s, base → frames | Servers' CPU an operation (µs) | p99 (ms) | Memory a voter (MiB) |
| --- | --- | --- | --- | --- |
| Mixed, 120 callers | 5,395 → 7,904 (1.47x) | 529 → 346 (104 less was asked for) | 38.7 → 29.6 | 64 → 80 |
| Puts, 120 callers | 3,658 → 7,115 (1.95x) | 776 → 389 (131 less was asked for) | 55.6 → 31.2 | 76 → 96 |
| Mixed, 30 callers | 3,689 → 5,193 (1.41x) | 706 → 509 | 15.6 → 11.3 | |
| Puts, 30 callers | 3,301 → 5,281 (1.60x) | 781 → 493 | 17.7 → 10.8 | |

Memory goes up since the whole log stayed in it until [F5](tip-0003-f5-notes.md).

**2. Low load is no worse: yes.** p50 and p99 of puts, in ms:

| Load | Base | Frames |
| --- | --- | --- |
| Mixed, 5 callers | 2.8 / 5.5 | 2.2 / 4.2 |
| Puts, 5 callers | 3.0 / 6.5 | 2.3 / 4.6 |
| Mixed, 1 caller | 1.2 / 2.3 | 1.0 / 1.9 |
| Puts, 1 caller | 1.1 / 2.0 | 0.9 / 1.7 |

**3. 120 writers at 1.0 times etcd on two CPU models: no, on one.** Milestone 2's own
runs, three pairs of 60 s each. Throughput over etcd's, with the range of the
pairs:

| Load | EPYC 9V74 | EPYC 9V74 again | Xeon 6973P-C | Xeon 6975P-C |
| --- | --- | --- | --- | --- |
| Mixed, 1 caller | 1.30x | 1.65x | 1.45x | 1.57x |
| Mixed, 30 callers | 1.42x | 1.72x | 1.33x | 1.33x |
| Mixed, 120 callers | 1.25x | 1.24x | 1.14x | 1.13x |
| Puts, 1 caller | 1.39x | 1.44x | 1.27x | 1.31x |
| Puts, 30 callers | 1.30x | 1.41x | 1.18x | 1.18x |
| Puts, 120 callers | 1.06x (0.98–1.12) | 1.14x (1.01–1.29) | **0.98x (0.97–0.99)** | **0.93x (0.91–0.95)** |

p50 at one caller is 0.68 to 0.75 times etcd's in every run. The one cell that
falls short is puts at 120 callers on the two Xeons. The EPYC runs are of one model
and spread more. Arm64 was not read.

## The gate again, with less CPU

Read on 2026-12-30, after work was taken out of each command. **All three conditions
hold**, with one CPU model short of etcd at 120 writers. Nothing in the protocol, the
messages or the durable bytes changed:

- A frame voter takes a command's name from its log and does not hash the payload again.
- A hash domain's key is a constant and not derived at each digest.
- Keys and values are encoded as byte strings, which writes the same bytes faster.
- A row's envelope is read in place, and a journal record is counted once.
- A queued transition and its record share one body, so its rows are not copied.

- **Base, for the local pair:** `a71b7706` again.
- **Measured build, for the local pair:** `9a25323d`, a local commit: the first reading's
  `cb08ed65` with the rest of F3 and these changes.
- **For milestone 2's runs:** `e1384594` in `vicaya/tuplesky-perf`, which is `9a25323d`
  with the feature on by default. The changes on `main` are the same but for what `main`
  lacks of the performance branch.

Most of the changes would help the base as well, which does not have them. So what the
table shows is not the frames' saving alone. That was read before the changes, and
condition 1 held then too (529 to 346 µs, and 776 to 389).

**1. The saving is real: yes.** The same pair as before, and the base run twice:

| Load | ops/s, base → frames | Servers' CPU an operation (µs) | p99 (ms) | Memory a voter (MiB) |
| --- | --- | --- | --- | --- |
| Mixed, 120 callers | 5,785 → 9,590 (1.66x) | 495 → 291 (104 less was asked for) | 35.6 → 22.3 | 60 → 64 |
| Puts, 120 callers | 4,360 → 8,587 (1.97x) | 671 → 330 (131 less was asked for) | 47.6 → 25.3 | 71 → 79 |
| Mixed, 30 callers | 4,015 → 5,881 (1.46x) | 656 → 456 | 13.8 → 9.3 | |
| Puts, 30 callers | 3,520 → 5,959 (1.69x) | 752 → 449 | 16.3 → 9.5 | |

**2. Low load is no worse: yes.** p50 and p99 of puts, in ms:

| Load | Base | Frames |
| --- | --- | --- |
| Mixed, 5 callers | 2.6 / 5.5 | 2.1 / 4.5 |
| Puts, 5 callers | 3.1 / 6.6 | 2.3 / 5.0 |
| Mixed, 1 caller | 0.7 / 1.7 | 0.7 / 1.5 |
| Puts, 1 caller | 1.2 / 2.6 | 1.0 / 2.2 |

**3. 120 writers at 1.0 times etcd on two CPU models: yes, on five of six.** Milestone 2's
own runs, three pairs of 60 s each. Throughput over etcd's:

| CPU | Mixed, 1 / 30 / 120 callers | Puts, 1 / 30 callers | Puts, 120 callers | Puts, 120 callers: p99, ours / etcd's (ms) |
| --- | --- | --- | --- | --- |
| [Xeon 6975P-C](https://github.com/vicaya/tuplesky-perf/actions/runs/52807509651) | 1.58x / 1.49x / 1.27x | 1.32x / 1.33x | 1.09x (1.08–1.11) | 34.3 / 29.9 |
| [Xeon 6975P-C again](https://github.com/vicaya/tuplesky-perf/actions/runs/52807565241) | 1.68x / 1.51x / 1.28x | 1.42x / 1.34x | 1.11x (1.09–1.13) | 34.0 / 28.3 |
| [Xeon Platinum 8573C](https://github.com/vicaya/tuplesky-perf/actions/runs/52807537135) | 1.52x / 1.49x / 1.33x | 1.44x / 1.37x | 1.19x (1.16–1.20) | 36.0 / 39.9 |
| [Xeon Platinum 8370C](https://github.com/vicaya/tuplesky-perf/actions/runs/52807555528) | 1.43x / 1.53x / 1.35x | 1.44x / 1.45x | 1.20x (1.19–1.21) | 32.1 / 45.2 |
| [EPYC 7763](https://github.com/vicaya/tuplesky-perf/actions/runs/52807518366) | 1.88x / 1.78x / 1.51x | 1.63x / 1.65x | 1.36x (1.36–1.37) | 35.1 / 53.0 |
| [EPYC 9V74](https://github.com/vicaya/tuplesky-perf/actions/runs/52807575144) | 1.98x / 1.63x / 1.45x | 1.37x / 1.58x | 1.07x (0.87–1.23) | 224.7 / 230.4 |
| [EPYC 9V45](https://github.com/vicaya/tuplesky-perf/actions/runs/52807527879) | 1.28x / 1.29x / 1.13x | 1.25x / 1.10x | **0.95x (0.92–0.98)** | 38.0 / 32.0 |
| [EPYC 9V45 again](https://github.com/vicaya/tuplesky-perf/actions/runs/52807545635) | 1.46x / 1.26x / 1.15x | 1.27x / 1.08x | 1.00x (0.97–1.01) | 35.2 / 33.3 |

- **p50 at one caller** is at most 0.79 times etcd's in every run.
- **The 9V45 is short** at 120 writers only. Our servers use 84 to 87% of their CPUs there
  and etcd's 94 to 95%, though an operation costs us less CPU. Five voters flush one
  disk between them in these runs.
- **p99 at 120 writers is worse than etcd's** on the 6975P-C and the 9V45, by 6 to 20%.
- **That 9V74's disk was slow** for both sides, at about half the CPU, and its pairs
  spread too much to say more.
- Arm64 was not read.
