# TIP-0003 notes: phase F3

The machine of [TIP-0003](tip-0003-perf2.md)'s frame ballots. **Being built.** The
core is there with its simulator ([task-d182](archive/tuplesky-alpha-prs-plan.md#task-d182)), and the daemon runs it
([task-d183](archive/tuplesky-alpha-prs-plan.md#task-d183)), and whole voters run through
`protocol_sim`'s faults with their traces checked against the model
([task-d184](archive/tuplesky-alpha-prs-plan.md#task-d184)). The gate is next.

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
- **A voter that follows the leader needs no fetch.** It acknowledges where it is
  whenever a frame or a decision shows a gap. The leader sends four frames from
  there, and four more once those are acknowledged, until the voter is on the live
  frames again. In a test at 120 commands a step it missed 24,000 while 33,600 more
  came, and was sent 62,640. Before, it was sent 3.75 million and never got there.
  Four frames are at most 4 MiB, once a round trip. That is far above any load on a
  LAN. A voter behind a long link and a load above that does not catch up.
- **A frame that comes twice is acknowledged twice, and is no gap.** The leader took
  it for one and sent the live frames again, which then came twice too, for ever.
  It now keeps the end of what it sent again, and goes by a repeated acknowledgement
  only past that.
- **A voter that is being repaired learns as it goes.** A decision past what it has
  covers what it has.
- **A Sync can take the staged way with nothing to stage.** One that only shortens
  the log, by more rows than a batch deletes, left its mark in the log row for
  good. The voter went on, and a restart lost what it had taken since. Part 3's
  simulator found it. The mark now goes with the last deletion, and a voter that
  finds one finishes that first.
- **Each step has to make room for itself.** The first version of the batches
  checked that a small Sync fits one, and not that it fits what the turn had
  already. The tests had one large step in each turn.

## What the simulator covers

`tests/frame_machine.rs` runs domains of three and five voters. Links lose and
repeat messages, some journals are slow, voters crash with any part of their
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
  a frame log it now takes one without, since nothing trims the entries before F5.
  So until F5 a voter of such a domain serves nobody executed history the old way,
  and a checkpoint of it has no payloads.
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
- **The whole log is in memory until F5 trims it.** The gate's memory figures
  have to be read with that.

**The measured build.** `coordd` with the cargo feature
`frame-ballots-without-activation` starts a new domain in frame ballots. It is for
the gate alone. Every other build refuses to open a store that has a frame log, to
serve it or to back it up. It looks after the attach, through the read gate: a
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
and its rows reach into their messages. A row has the same number and the same
rates there as here.

| Rows | Here |
| --- | --- |
| 1 to 5, 9, 10, 12, 14, 18, 19, 21 to 24 | The same fault, on a frame ballot. |
| 16, 17: acknowledgements to followers are lost | There are none. A follower learns from its leader's `Decided`, and lost messages are in every row. |
| 20: a crash between a command's payload and its order | There is no such place: an entries row has both. |

**The crash matrix:** in one run each, a voter crashes once after each of its
writes, before it hears that the write is durable and after. Every voter does, at
three and five voters.

**What the traces showed:**

- **They find what the simulator does not.** Six faults that let something out
  too early, or leave something out of a report, pass `frame_sim`'s own checks in
  the runs that were tried. The model refuses the trace of each. What such a
  fault breaks needs a crash at the right moment, and the trace shows the missing
  vote without one.
- **The traces found no fault in the machine.** All that had to change was in the check:
  the model lets a voter learn only what its leader knows now, and promise only
  while the candidate still campaigns. A late message does neither. The proof has
  both steps wider, so no rule changed.
- **The simulator found one.** Every other run has small limits, so that batches
  fill up and Syncs are staged. In row 10 a voter then lost, on a restart, what it
  had taken after a Sync that only shortened its log.
- **A trace check needs its own copy of what the model forgets.** `FrameLog` drops a
  ballot's reports once it is bound, so a late report was taken unread. The trace
  module keeps them. All 90 traces of the weekly set passed that as well.
