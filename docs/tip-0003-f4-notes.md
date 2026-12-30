# TIP-0003 notes: phase F4

The first frame ballot of a running domain ([TIP-0003](tip-0003-perf2.md), Section 7).
**Being built.** The model is there, and no code yet.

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
  start. The model has the names, so this is left to the layout's code.
