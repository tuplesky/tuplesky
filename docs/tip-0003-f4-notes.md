# TIP-0003 notes: phase F4

The first frame ballot of a running domain ([TIP-0003](tip-0003-perf2.md), Section 7).
**Being built.** The model and the layout are there. Nothing calls the layout yet.

## The parts

1. **The model** ([`FrameStart.tla`](../spec/tla/README.md#the-first-frame-ballot-tip-0003)):
   ballots of both kinds in one domain, the executed start, the layout and what a
   crash takes back.
2. **The layout as proved code:** today's selection, laid out after the start, has
   the form that rule 8 starts from.
3. **The machine:** a per-command candidate that takes catch-up pages while it
   campaigns, binds a frame ballot and hands the domain to the frame machine, and
   the way back where no majority installed it.
4. **Mixed versions and activation,** in the simulator first, then Jepsen and LazyFS.

## What the model found

- **What was executed must be durable before a voter installs a frame ballot.**
  Its undecided per-command records go in that step. If the executions that the start
  counts are only in memory then, a crash leaves it with neither. It holds for a
  voter that has no such records as well: one that comes from a frame ballot no
  majority installed, whose start was lower, would be behind its new label's start.
  In one journal the order of the writes gives this, so the code has to keep it.
- **There may be no order at all.** Catch-up writes what it pulls as commits and
  executes it later. So a voter that is still at an old label can report commits of a
  higher ballot, which it has not executed, beside another's older acceptances. An
  entry's place after its dependency may then be another command's, or two reports
  ask for opposite orders. The candidate's ballot can't win any more: in every such
  state the model reached, a majority had promised a higher one. The layout's code
  needs an answer that says "no order", and the candidate gives up on it, as today's
  selection does (`IncompatibleAccepted`).
- **The comparison past the start matters from five voters on.** With three, a voter
  outside the later majority is the late candidate itself, so nobody is left to
  install its Sync. Tests of the refusal need five voters. A voter that can't compare
  (it was restored from a checkpoint, or trimmed its records) ends with a log that
  differs from what it executed, and nothing else goes wrong for it.
- **What the start covers has to be known without its names.** A candidate that was
  restored from a checkpoint can't tell by name that a reported command is before its
  start. The model has the names, so this is left to the layout's code (below).

## The layout

`leader/takeover/layout.rs` takes the order from `takeover::plan`, whose proofs already
say that it has every command once and in one order, and leaves out what the candidate
executed.

- **What the start covers is known by name.** A store keeps the identity of every
  command that it executed, also where a trim dropped the command's other rows, and a
  restart reads them all back. `coordd` installs no peer's checkpoint yet. When F5 lets
  one, a candidate has to hold as many names as its start covers, or a command that was
  executed could get a second place.
- **"No layout" has four reasons:** an entry whose dependency is neither executed nor
  before it, a command to be proposed again that nothing here describes, a command whose
  admission nobody here knows, and a commit that waits here and isn't in the log. The last
  came since the report was cut. So the candidate executes what its catch-up brought
  before it lays out, and as far as every reporter it counts, which only it can check.
- **"Decided comes first" is for a command with all that it goes after.** A fast quorum can
  choose a command before its predecessor. Then the log has the predecessor first, decided
  or not. Nobody can have learned the later one as committed before that.
- **Not every bad order is refused.** Two entries that nothing orders get places one
  after the other. The candidate is then a late one, whose ballot can't win, and a voter
  that executed another order refuses the Sync.
- **What arrived after the report was cut isn't in the Sync,** unless another report named
  it. Today's takeover proposes the rest with the selection. Here the leader puts it in its
  first frames, by the filter that `plan` has: neither an entry nor to be proposed again.
- **In the simulator** (a throwaway change, 2026-12-30): `lay_out`, called in each of the
  15,923 takeovers of `protocol_sim`'s 52 tests, had a log for every one, 10,069 of them
  not empty. A campaigning voter takes no catch-up pages there yet, so the late candidate
  isn't among them.
