# TIP-0003 notes: phase F1

What writing [TIP-0003](tip-0003-perf2.md)'s rules as code found
([task-d180](archive/tuplesky-alpha-prs-plan.md#task-d180)). Rule numbers are the
TIP's. The code is `crates/coord-consensus/src/frames`, and nothing calls it.

## What the code changed in the model

- **A leader votes for a part of its log.** The model's leader made its whole log
  durable and voted for that. A real one goes on proposing while its journal
  flushes, so its vote is nearly always for less than it holds. The step now
  takes any durable start of the log, in the proof and in the TLA+ model. No
  bound that was run again gained a state (`frame-fast`, `frame-learn-fast` and
  `frame-genesis`), only edges. The proof has a mutant for a vote past what is
  durable.
- **A follower does not know how far it voted.** The model's frame step asks that
  the frame end past the voter's last vote, and the code has only the log. The
  two agree because a voter's log always has what it voted for at its label, or
  denies it with something decided (`frame_log/votes.rs`). So a frame that makes
  the log longer also goes past the vote.

## What the code has to know that the rules only imply

- **Whether it leads.** After a restart a voter still follows the ballot it led,
  by label and by promise, and must not go on leading. So `VoterLog` keeps
  that itself: only `bind` and a domain's start set it, and a promise, a
  restart, a Sync or a decision that its log lacked clears it.
- **Where a digest has to be compared again.** A decision or a Sync can come as
  its end alone, or as the entries from some position on. If the digests differ
  where it starts, the voter asks for it from further back (`Differs`).
- **What a disagreement with a decision means.** If a decision denies what the
  voter knows to be decided, two decisions conflict, and it must stop
  (`Decided`, which `learn` alone returns). If a Sync or a candidate's own
  selection does, or the selection ends before it, a majority went on to a
  higher ballot. The voter refuses it and goes on (`Behind`). The first version
  told it to stop there. Review found it on #493. The random runs did not look
  at why a Sync was refused, and never reach this case, so a test makes it.

## What is counted

- **Fast votes are kept only while they are for positions in a row.** The model
  keeps every one. To forget one is safe, and the leader's frame brings an
  acceptance after it. A vote can come before the leader has the command, so
  its digest is kept and compared when the frontier is asked for.
- **A vote that comes late or twice changes nothing,** if it is at or below what its
  voter accepted or what is decided.
- **The fast set is checked where the count starts:** it has the leader and is a
  majority. Without a member, any position would be decided by nobody.
- **The frontier is exact for the votes kept:** what it returns is decided by
  them, and nothing further is.
- **The selection takes the longest tail** of those that go on from the longest
  accepted log. Rule 8 allows any.

## What the theorems rest on

- **A digest that collides** is the one exception, and each contract names the two
  logs (`clash`).
- **The names.** The model's entries and ballots are numbers. The theorems hold
  for any names that tell entries, commands and ballots apart and keep the
  ballots' order. `theorem_names` shows that every domain has such names, so the
  theorems are not empty. Each was also seen to fail with `assert(false)` in it.
- **What the caller still owes** is in the theorems' `requires`, for F3: who
  leads a ballot and who is in its fast set; that a message is what its sender
  sent, of the ballot it names; that a candidate binds a ballot once; and that a
  voter says nothing of a step before its row is durable. The first ballot's
  Sync is taken as bound (rule 2's wait, which only the TLA+ model checks).
- **A leader that restarts** no longer leads in its `VoterLog`, but still follows
  its ballot. `take_frame`, `pre_accept` and `install` require that the voter is
  not the ballot's leader, so F3 has to drop frames and Syncs of a ballot the
  voter itself led.
- **Reports** are taken to be shorter than `usize::MAX` entries.

## Left for later phases

- `VoterLog` looks a command up by reading its log. F3's command table replaces
  that, together with the retry window of rule 5.
- The whole log stays in memory. F5 cuts it.

## Sizes

- **The code:** about 1,700 lines with their contracts and loop invariants, of which
  700 are code.
- **The proofs beside it:** about 2,000 lines. All of `frames` is proved in about
  eight seconds.
- **The tests:** eleven, one of which runs 10,000 domains in two seconds. Six of
  eight changes to the code made it fail; one needed an even number of
  voters, which now has a case, and one changed nothing that can be seen, and
  the proof rejects it.
