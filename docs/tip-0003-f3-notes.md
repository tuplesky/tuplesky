# TIP-0003 notes: phase F3

The machine of [TIP-0003](tip-0003-perf2.md)'s frame ballots. **Being built.** This
is the plan and what F1 and F2 left for it. Findings replace it as they come.

## The parts

One machine for every role, beside today's `Leader` and `Follower` and not inside
them. Those two are mostly bookkeeping for each command, which one log replaces.

1. **The core** (`frames/machine.rs`): F1's `VoterLog`, `VoteCount` and `select`
   driven by F2's messages and rows. It leads, follows, takes over and catches
   up. What goes in is a command, a message or a row made durable. What comes
   out is a row to write, a message with the row it waits for, and the decided
   log to execute. It has a simulator of its own, at three and five voters.
2. **The node:** the core as a third `Machine` in `coord-daemon`, with
   admission, execution, releases and reads. Nothing turns it on but a test's
   setting, since no build knows the feature before F5.
3. **The whole system's simulator:** `protocol_sim` starts domains in a frame
   ballot, and its traces are checked against `FrameLog.tla`.

Then the gate, against today's performance branch.

## What the core has to keep

From F1's `requires` and F2's notes:

- Nothing is said of a step before its row is durable. The leader's frames are
  the exception (rule 2), but for a domain's first leader, which waits once.
- A candidate binds a ballot once.
- Frames and Syncs of a ballot that the voter itself led are dropped. After a
  restart it leads nothing but still follows that ballot.
- A frame Sync's install writes, in one batch, its log row and the peer store
  rows it teaches.
- A tail has at most `MAX_TAIL` commands.
- Looking a command up reads a table, not the log.
- In-memory executions ahead of the leader's own journal have a bound.
- At three voters the fast-set follower does not decide by its own count if
  reads are to wait for the leader's commit alone.
