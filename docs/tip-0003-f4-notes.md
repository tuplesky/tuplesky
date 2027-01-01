# TIP-0003 notes: phase F4

The first frame ballot of a running domain ([TIP-0003](tip-0003-perf2.md), Section 7).
**Built, in review.** The model, the layout, the machines, the daemon, and a simulator
with voters of both kinds. Jepsen and LazyFS switched running domains.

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

## The step into the ballot

`frames/machine.rs` has the frame machine's side. `Machine::cross` makes a machine for a
voter whose log doesn't start where the ballot's does: it comes from per-command ballots,
or from a frame ballot that no majority installed. It is the voter that it was until it
installs or binds the ballot (`Machine::bind_first`), and one batch has that whole step.

- **It takes the ballot's Sync, the Sync's parts and the reports, and nothing else.** Until
  the step the store is the old voter's, so only that voter promises. Whoever holds the
  machine drops it when a higher ballot comes. The first version still took campaigns and
  promised them, which a test found.
- **A voter can have executed what its own log lacks.** It is in a frame ballot that no
  majority installed, catches up to the start of another, and crashes before the step. It
  restarts as the old voter, whose log may end before what it executed, or have other
  commands there. So a restart resumes that log only as far as both agree. The old log
  itself has to stay as it was: its label still says what it is, and it may be the only
  report of what was decided before it. The simulator met the first case about once in
  20,000 runs, and `Machine::resume` refused the store.
- **A candidate gives up if the newest label is a ballot whose log isn't its own.** What was
  decided may be in that reporter's records only. Another voter, which can read them, has
  to stand. If the newest label is a frame ballot's and the candidate comes from
  per-command ballots, it goes by the log from there on (`Machine::stand`).
- **A fetch begins again with each new leader.** A voter that is far behind needs one that
  stays for as long as the log takes to come. The simulator's runs end with such a leader.

- **A frontier says where its log starts.** Digests of two logs that start at different
  positions differ, whatever is in them. A `Decided` of the ballot that a voter left, or of
  a newer one whose Sync it hasn't heard, so seemed to deny what the voter executed, and
  stopped it (found in review of #506). It costs a few bytes at
  most, and no released build reads this message yet.

`tests/frame_start.rs` runs real frame machines beside voters in per-command ballots,
which are the model's and not the code's: all commands conflict there, so what such a
voter accepted is a log. Candidates of both kinds stand, links lose messages, and a voter
crashes with any part of its batches written. 45,000 seeds held on 2026-12-31, 1,000 of
them run with the tests. Four deliberate mistakes are caught: rows of the old log that
stay, a past without rows, a promise on the way, and a newer label passed over. The last
one only by its own test, since voters that executed past the wrong log refuse it. What a
majority's disks accepted at one ballot counts as decided there, also if no machine learns
it. A candidate that loses the selection's last command is so caught at the second seed, and
by what machines had learned only at the 815th.

## The candidate

`follower/first_frame.rs` is a per-command candidate's side. It ends in a `FrameStep`,
which whoever runs the voter takes: the first frame ballot's log and start, or the reports
of a frame ballot that is there already. Two switches turn it on, one for what a voter's
reports say and one for leading by frame. Nothing sets them yet.

- **A voter says how far it executed in a message of its own,** beside its report's pages
  (F2's `Report` without a log). The candidate can have a voter's pages without that
  message, or the message without the pages. So it checks that every voter the selection
  counted has said it, and asks the silent ones again.
- **It executes first and selects after.** Catch-up commits what it pulls before it
  executes it, and a selection made in between would not name those commits. The layout
  refuses such a state (`Waiting`), so the order is not left to luck.
- **A voter in a frame ballot reports what is in its log as only taken in,** at its label,
  and what it executed is pulled. That holds only where the selection counts the report of
  a newer per-command ballot. If its label is the newest, the candidate goes by its log.
- **Its log may have the only payload.** The first version counted it as a voter that
  reports nothing. But a vote rests on a payload, and the step into a frame ballot moves
  the voter's payloads into its log. If the voter with the other copy is lost, no report
  showed the payload, and today's rule then decides the command as nothing (task-d121),
  though it was decided. `switch_sim` found it (row 4 as it was then, seed 336), once it
  compared each decision's value and not only its place. So the candidate asks for the
  report's pages,
  which the voter makes from its log at its promise, and for the payloads. It keeps those
  pages: an old leader's frontier can still bring it more of the log, and pages of two
  reports don't go together (found in review of #507). The switch's TLA+ model can't
  show it, since it has no payloads that can be lost.
- **The labels it heard are not the labels it counts.** A voter's position can come without
  its pages, or its report can be set aside. The first version took that voter's newer label
  for its answer, then selected without it. The frame voter's report was the newest
  that was left, and what a majority had accepted before was lost. So the source of the
  selection is checked. If it is a frame ballot, the candidate goes by its log, and leaves
  out the voters with newer labels.
- **It can execute more after the log is laid out.** The log is then laid out again when the
  step is taken. A campaign gives one step.
- **It takes no page once it has its step.** What a page brings is compared with what the
  donor executed, and a change of role would drop that. So a voter heard of later, or a page
  that was on its way, opens nothing any more. A step that wasn't taken
  ends with its campaign: the voter is a follower again then, and takes pages.
- **It lets another voter stand if nobody can bring it that far.** A restored voter has
  executed what it can't serve. The first version waited for that and campaigned anew each
  time that its timer fired, before the others' did, so the domain had no leader. `coordd`'s
  test of a successor with one empty voter found it, once its voters turned frame ballots
  on. Now each second campaign is held back, as today's are after a refusal.
- **It drops no reporter.** If the one furthest ahead is lost, the next campaign has a new
  ballot, which that voter doesn't answer. So the verified set of answers stays as it was.
- **A step is for one promise.** A higher ballot can come between the selection and the
  step, and the step is then for nobody.

## Going over

`frames/crossing.rs` joins the two machines. A `Crossing` holds the frame machine beside
the per-command one until the step, and then takes its place.

- **The per-command voter goes on until the step.** It promises, serves catch-up and
  answers for what it executed, and the crossing has nothing to write. So dropping the
  crossing undoes nothing. It is dropped when the voter promises another ballot, executes
  one more command, or takes a catch-up page, which it can once its campaign ended.
- **A voter installs a Sync only when it has nothing left to execute.** It pulls from the
  Sync's leader as far as the log's start, and the leader says the Sync again until it is
  acknowledged, so there is no timer of its own.
- **A Sync can come to a voter that never heard the campaign,** a deposed leader among
  them. It takes the Sync as the campaign first, by the code that answers one, and
  installs the Sync when it comes again.
- **It takes only what is of its ballot.** The first version gave every frame message to the
  crossing, which passes over the Sync of a newer ballot. A voter that missed that ballot's
  campaign and had lost its leader would have waited for good. The voter by command takes
  such a Sync now, and drops the crossing for it.
- **It pulls at its active ballot,** also where a newer one is synchronized and not active
  yet (#422). The first version pulled only at the synchronized one, so a voter in that
  state never reached the log's start.
- **The old rows go after the step, not in it.** The journal keeps the order, so a crash can
  leave the step without the deletions but not the other way around. A voter that restarts
  in a frame ballot has to delete them again (`Replica::drop_unexecuted`). The first version
  deleted a command's payload by the right key in the wrong collection, so it stayed. A
  command's rows also go in one batch now, since a restart finds the payload by the record.
- **A step is for the highest promise, durable or not.** The promise of a newer ballot can be
  in the journal and not yet known to be. The step writes the promise row too, so it would
  have taken that promise back, and a vote that the voter had promised away with it
  (`Follower::promising`).
- **The boot goes on, so its barriers do.** The frame machine takes the allocator over at
  the step. With a new one, a barrier of the old voter's could complete a batch of the new.

## The daemon

`Node::change_role` takes the step where it changes roles today, so every path that steps
a voter ends there. `FrameRules` has the two switches. Only the measured build of
`coordd` sets them, which now also starts from a used store: such a voter begins by
command and goes on by frame from the next election. A leader by command that turns the
feature on doesn't wait for one. It steps down and campaigns once more, as one that a
follower outranked does.

- **What a voter executed after the start is read from its store.** A pipelined store may not
  show it yet, so the step waits a turn and is tried again.
- **A held Sync is checked again when a peer's store is recorded,** as today's are. It can be
  with the follower, with the node or with the crossing. The Sync that a voter leaves its
  log for is checked once more as it leaves, since it can have waited for the disk.
- **What the Sync counted is learned at the step.** A store learned a turn later could come
  after its owner's next message, which may name another one.
- **The label moves before the turn ends.** A candidate leads as soon as it binds, and its
  batches are cut later. The first version said its old ballot's configuration in between.
- **On restart the promise row says which voter it is.** If its synchronized ballot is the
  log row's label, it is in that frame ballot.
- **The log is not all that was executed.** A frame leader knew a repeated command by its log
  alone, and this log starts after the domain's first commands. A client that asked again for
  one of those had it proposed again, and every voter stopped at its execution. A frame voter
  now knows what was executed before its log, at the step and after a restart.

## The way back

A leader that crashes right after it binds a frame ballot is in it alone. The others may go
on by command, or by a frame log that starts further on. `Machine::on_sync` passed over such
a Sync, so that voter would have been out of its domain for good.

- **One way for both cases.** `Replica::steps_aside` gives out the Sync it can't install,
  and the node makes a follower by command from the voter's store. The follower keeps the
  old frame voter inside it (`Follower::take_place`) for its log and its boot. It then
  installs the Sync as any follower does, or crosses into the other log.
- **It waits for its own writes.** The follower is read from the store, so the frame voter
  steps aside only when its promise and its log are durable, and the node only when the
  store shows them.
- **The report comes from the log, not from the last message.** A voter that restarted has
  no message to repeat. The first version then said its label without a log, and a candidate
  would have waited for report pages that no one had.
- **It doesn't campaign.** Today's report has nothing of its log. If it hears no leader, it
  stops with an error, and the restarted process is a frame voter again, which can.
- **A store can have executed more than its voter says.** It pulled what the other log
  starts after, and crashed. On restart `frame_voter::restore` finds where the two agree
  and gives the frame voter that position. The store stays ahead, so the follower that it
  becomes next starts from the store's position. The first version compared the two for
  equality, and that voter never came back.
- **The log row goes last.** A restart finds the other rows by it, and its label shows that
  they are of a ballot that the voter left.
- **What the log has becomes rows of the voter's own first.** The step into the frame ballot
  moved its payloads into the log, and the log goes. A command there may have been decided
  before that step, by votes that rest on this voter's copy. The first version let the log
  go with it. The next selection found the command and no payload, and decided it as
  nothing. (`switch_sim`, row 7, seed 840, found it.) So the follower that takes the voter's
  place records each command that isn't executed as one that comes after a higher promise:
  with its payload and without a vote. These batches go before the new label's.
- **The old log stays until the new label is durable.** The label moves in memory while its
  batch is on its way. The first version let the log go then. If that batch definitely
  failed, the voter went back to the frame ballot's label with nothing to report for it.
  The next selection went by that empty report and changed an order that was chosen (found
  in review of #509).
- **It stops at a lost batch until the old rows are gone,** as a voter in a frame ballot does.
  The deletions rest on the label, and a later log on the deletions. The simulator crashes
  voters but fails no batch, so it could not find this. Now a failed batch is a crash.
- **Its report is its promise.** A per-command leader sent its Sync again only for a `Promise`,
  which a frame voter never says. So a voter that lost the one Sync stayed out until the
  next election. The leader takes the report for that now. A voter that restarted has no
  report for the ballot: a new one could differ from the first, and rule 8 is proved for
  one a promise (F3). It comes back with the next election, which its own
  campaign brings about.
- **Two logs agree at a position only with the same admission.** One can have decided nothing
  for a command that the other has.

## Both kinds in one domain

`coord-daemon`'s `tests/switch_sim.rs` has voters by command and by frame in one domain.
Each learns at a time of its own that all read a frame ballot's messages, and turns the
feature on later. A restart reads its rows with the daemon's own code.

- **It found three faults** that the tests by hand had not: a step that took a newer promise
  back, payload rows that stayed after it, and with a row that loses pages, the selection
  from a frame voter's empty report ([The candidate](#the-candidate)). A review found the
  last one first. The rows had to be made for it: Syncs that reach one voter, reports in
  part, and much that is decided and that nobody executed.
- **It found two more once it compared values.** The first version held each decided command
  to its place and not to its value, which a review noticed. Then a command decided with
  its payload was executed as nothing, once in some thousand runs: a frame voter's log had
  the last copy, and the candidate didn't see it ([The candidate](#the-candidate)) or the
  voter had let the log go ([The way back](#the-way-back)). It also counts a follower's vote
  from the rows that land, since a vote that no message carried can be read by a candidate.
- **A decision isn't an answer yet.** The simulator first held each decided command before
  every command that came later. One that waits for an undecided command can still come after
  a later one. It holds from when all that it waits for is decided too.
- **Every voter at once is a row of its own.** All crash together, so each has only what its
  disk has. With a voter that treats a batch as durable before it is, this row fails (three
  voters, seed 86), and so does the one with long cut-offs (seed 28). The other seven pass.
- **One break isn't caught:** a candidate that doesn't wait for what its reporters executed.
  Every command waits for the one before it today, so the layout has the executed commands
  in the order of their execution, and nothing differs. With narrower conflicts it would.
- **One seed of 5,000 fails a debug check before any voter goes by frame:** row 5, three
  voters, seed 2033. A voter that led keeps the history of an executed command that is not
  queued to be forgotten. That is memory only, and a later sweep takes it.

## Jepsen and LazyFS

`coordd`'s measured build took `COORDD_FRAMES_AFTER` ([F5](tip-0003-f5-notes.md#the-feature)
has replaced both by the feature). A new domain started by command, and each voter turned
frame ballots on that many seconds after its own start. A restarted voter counted again, so
with kills the voters turned it on at quite different times.

- **LazyFS:** the kill test of task-j05 with the switch after 10 s and 16 rounds, under both
  profiles. Every answered put (1,359 and 652) was read back at every quorum, and 1,342 and
  635 of them were answered after the switch.
- **Jepsen,** 300 s at 20 operations a second, valid in every run. What each voter logs shows
  that all of them went over while the domain served:

| Workload | Voters | On after | Faults | CPU | ok | fail | info |
|---|---|---|---|---|---|---|---|
| append | 5 | 60 s | kill, pause, partition | Xeon 8370C | 2,605 | 208 | 1 |
| wr | 5 | 30 s | kill, pause, partition | EPYC 9V45 | 2,675 | 196 | 0 |
| register | 3 | 30 s | kill, pause, partition | Xeon 8573C | 1,718 | 736 | 16 |
| append | 5 | 60 s | packets, three regions | EPYC 7763 | 3,624 | 2,570 | 0 |

  An operation that failed did not happen. Under kills most of those of `append` and `wr`
  are clients that got no connection. With `register` and over the regions they are compares
  that didn't match, and today's protocol over the regions has as many (3,658 ok, 2,573
  fail). Twenty runs before these, on earlier states of the code, were valid too, with
  every voter gone over. Sixteen of those had the two faults that lose a payload, and none
  of them met one.

- **`coordd`'s own tests** in the measured build, with the switch after 5 s: two of 88 fail.
  - One waits for a voter to lead ballot 1, a number that the switch has used by then.
  - One, in one of four runs, has a restored voter beside two that were `init`ed by mistake.
    The two can't execute to where its log starts, and elect one of themselves. Today's
    protocol lets them once the restored voter is gone. Restores are F5's
    ([#512](https://github.com/tuplesky/tuplesky/issues/512)).

  Without `COORDD_FRAMES_AFTER` a new domain is by frame from its start in that build, and
  five fail. Three look for what only a ballot by command does. Two have restored voters,
  which begin by command, beside one that begins by frame, and no domain that is activated
  has both.
- **What none of them reached:** the way back to a ballot by command. No voter was alone in a
  frame ballot that the others then passed over. The simulator and the daemon's tests have it.
- **The runs are from the fork,** whose Jepsen workflow builds the measured `coordd`. That
  workflow has no input left for it here. When a build knows the feature, its `features`
  input does this without a special build.

## What F4 costs

`main` before F4 (`a8cf2bcc`) and the whole of F4 (`40d60b4c`), one after the other on the
same runner, five voters, `replay`: 60 rounds a load on ten runners with seven CPU models,
Intel, AMD and arm64. In memory but for the last row. A value is F4's over the earlier one's,
with its 95% interval:

| Load | By command, ops/s | p99 | By frame, ops/s | p99 | The same build twice, ops/s |
|---|---|---|---|---|---|
| writes, 120 callers | 0.996 (0.991–1.001) | 1.004 | 0.995 (0.990–1.000) | 1.007 | 1.001 |
| mixed, 120 | 0.994 (0.989–0.999) | 1.012 | 0.992 (0.989–0.996) | 1.011 | 1.000 |
| writes, 30 | 0.992 (0.987–0.996) | 1.011 | 0.997 (0.994–0.999) | 1.001 | 1.006 |
| mixed, 30 | 0.995 (0.992–0.998) | 1.007 | 0.991 (0.988–0.994) | 1.008 | 1.003 |
| writes, 1 | 0.995 (0.992–0.997) | 0.995 | 0.990 (0.987–0.993) | 1.008 | 1.009 |
| writes, 120, on disk | 1.001 (0.989–1.014) | 0.987 | 0.988 (0.969–1.007) | 0.997 | 0.994 |

- **At most about 1%,** and memory is within 1% too. The same build measured twice differs by
  up to 0.9%, and the code's layout can move a build by more, so what part of it is F4's
  isn't known.
- **By frame stays far ahead of by command:** 10,017 ops/s and 4,993 with 120 writers.
- **It says nothing of etcd.** That reading is F6's.
- **One of 1,800 starts gave no reading,** of the build before F4: the client's first
  connection timed out.
