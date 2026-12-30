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

- **What was executed must be durable before the records go.** A voter that installs a
  frame ballot drops its undecided per-command records. If the executions it counts
  in the start are only in memory then, a crash leaves it with neither. In one
  journal the order of the writes gives this, so the code has to keep that order.
- **An entry's place can be taken.** A voter that is still at an old label can learn
  what a higher ballot decided, by catch-up, and then report both. A candidate that
  reads this finds an entry whose place after its dependency is another command's.
  Its ballot can't win any more: in every such state the model reached, a majority
  had promised a higher one. So the layout only has to be total there, and may be anything.
- **The comparison past the start matters from five voters on.** With three, a voter
  outside the later majority is the late candidate itself, so nobody is left to
  install its Sync. Tests of the refusal need five voters.
