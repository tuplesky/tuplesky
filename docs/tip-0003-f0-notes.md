# TIP-0003 notes: phase F0

What modelling and proving [TIP-0003](tip-0003-perf2.md)'s rules found, before
any code. Rule numbers are the TIP's.

## What the model and the proof changed in the design

- **A decided log's start is not itself recorded as decided.** Votes name
  whole logs, so a voter that learns a prefix of what was decided (a cut of a
  frame, a page of catch-up) finds no votes for exactly that prefix. Rule 6
  therefore defines what a voter may execute as any start of a decided log
  (`known` in the proof).
- **Any reporter's tail will do** (rule 8, third clause). There is no need for
  the longest part that all of the fast set's reporters agree on: a fast
  decision needs every member of the fixed fast set, so each reporter from it
  has the decision, and whatever else one of them has was not decided and can
  go anywhere. With C1's any-three-quarters quorums this fails,
  and a count of agreeing reporters is needed.
- **The candidate's own report is not special.** The proof takes any
  majority's reports, with the candidate's among them or not (the model, only
  majorities with it). What it needs is every byte, before it binds.
- **A candidate may be late.** Once a majority has gone on to a higher ballot, a
  voter behind may learn what that ballot decided and report it under its own
  older label, so a label no longer says whose log it is. The proof's invariant
  lets go of such ballots: a Sync has all that may be decided below it, or a
  majority will never install it. The model checks the first half alone
  (`SyncComplete`), and it holds in every bound, so the second half may be more
  than is needed.
- **How a follower learns decides how low a read may wait** (rule 12). If only
  the leader tells followers what is decided, a read can wait for the leader's
  committed position and its Sync's end. If a follower can count votes itself,
  it may execute and answer before the leader knows, and a read has to wait for
  the leader's whole log. `frame-read-peer-learned` shows the stale read. A
  collector that answers on its own count does the same
  (`frame-read-collector-answers`), though no voter has learned anything.
- **A log holds admissions, not commands.** One command id can be submitted
  under two admissions (task-d14). A digest over ids alone would count votes for
  the two together. Each entry is an id with its admission digest, and the proof
  keeps an id from standing in a log twice under either.
- **A frame's start says too little.** The TIP first had a follower compare
  digests where a frame starts. The model always compared the whole overlap, so
  it did not show the gap. A follower that caught up from a later ballot can
  agree with an old frame there and hold another command after it
  (`frame-start-digest`: three voters, one restart, 14 steps).
- **A restart need not hold executions back, but the store does.** The rules are
  safe if a voter restarts with executions ahead of its journal, once its log is
  written up to them. The model and the proof allow that. The store refuses to
  open in that state (`JournaledStore::attach`), and keeping it so costs nothing
  here, so rule 11 keeps today's order.
- **A first leader has nothing that binds its ballot.** Every other ballot's
  Sync is durable before its leader leads. The first leader starts as the leader
  again if its store is unused, and cannot tell that it sent frames before
  (`frame-genesis-early`). Task-d98's fourth condition has to stay.
- **What stays from today can break a claim made for the new rules.** Task-d10's
  wait had no end but reaching the voter ahead, so with it a lost voter could
  block a domain that these rules alone would not. The model has no such wait,
  so it did not show this. Review found it, and task-d179 ended the wait.

## What review found in the evidence

A run or mutant that must fail shows something only if it fails for the rule it
names. Review of the first version found some that did not:
- **Two model runs.** `frame-read-below-sync` failed with nothing broken too,
  since followers learned by their own count. `frame-slot-rule` failed on a
  command that stood twice in a log, not on a lost decision. Both now fail for
  their rule, and hold with the rule back.
- **`frame-genesis` dropped votes that could still count.** To keep states few,
  the model drops a fast vote that disagrees with its leader's log, since that
  log only grows. A first leader that boots again on an unused store can propose
  another log, and the vote then counts. The model now keeps such votes at that
  ballot, and the run still holds. `frame-genesis-vote` must reach a decision
  that rests on one. What that restart finds unused is now also read after the
  crash, not before it.
- **`AnyMajorityLeads` was empty where nobody learns.** It spoke of what voters
  had executed, and in those bounds none had. It now speaks of what is decided.
- **Three mutants.** Two guarded states that the model cannot reach, and are
  gone. One let a restarted leader go on with a log that its crash had lost. It
  now goes on from its journal.
- **Three more were rejected because the solver gave up.** The conditions of a
  read now stand in lemmas of their own, so each fails on a condition. All 20
  mutants do.

## What to watch when it is coded

- **A vote before the journal is caught only if the model lets the vote
  out.** The first version of that variant held, because a crash took the vote
  back along with the row. The simulator's version has to deliver the message
  and lose the row.
- **A restart can lose any part of the leader's undurable log,** not all or
  nothing, since a journal group can cut between frames.

## Larger bounds, run once

CI's weekly run has no room for these, so they are not in `checks.toml`. Each
is `FrameLogMC.tla` with the constants below, the fast path on unless the row
says otherwise, and nothing broken, on a four-core runner of the fork (runs
52608704267 and 52627747851, 2026-12-29). All hold `Safety` and `LabelTrue` over
the whole state graph.

| Voters, commands, ballots, restarts | With | States | Time |
|---|---|---|---|
| 3, 3, 0-2, 1 | no learning | 13.77M | 34 min |
| 3, 2, 0-4, 1 | the slow path, no learning | 30.23M | 104 min |
| 3, 2, 0-2, 1 | learning by one's own count | 9.93M | 38 min |
| 3, 2, 0-2, 0 | a read at the leader's commit, learning from the leader | 17.92M | 56 min |
| 5, 2, 0-2, 1 | the slow path, no learning | 61.53M | 191 min |
| 5, 2, 0-2, 0 | no learning | 72.97M | 171 min |

They checked `AnyMajorityLeads` as it was first written, which says nothing in
the four without learning. They were run again as it is now (run 52641391809).
The first five hold it too, with as many states. Two did not finish in the
330 minutes they had, so they prove nothing, though neither had found a
violation: the last one, 51.3M states in with 5.8M waiting, and a third at five
voters that learns, 56.4M in with 5.4M waiting.

## Sizes

- **The model:** `spec/tla/FrameLog.tla`. Its bounds, states and times are in
  [the model's README](../spec/tla/README.md).
- **The proof:** `crates/coord-consensus/src/frame_log`, 54 functions, proved in
  about two seconds on their own. The whole-system proof of today's protocol
  (`system`) is five times as long. Not all of that is the design: `system` also
  covers memory ahead of the journal and clients' histories, and `link.rs` ties
  it to the code's reports. None of that has a counterpart here yet.
