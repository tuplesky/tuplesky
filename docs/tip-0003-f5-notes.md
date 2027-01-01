# TIP-0003 notes: phase F5

What a domain in frame ballots needs to be kept: memory and restarts that don't grow
with its log, checkpoints, reinstalls and changes of voters
([TIP-0003](tip-0003-perf2.md), Section 8). All parts are there.

## The parts

1. **The log's start leaves memory**
   ([task-d194](archive/tuplesky-alpha-prs-plan.md#task-d194)). Below.
2. **Restores and voters that come back** ([task-d195](archive/tuplesky-alpha-prs-plan.md#task-d195)):
   a checkpoint of a domain in frame ballots, a voter that starts from one, a restored
   domain's first frame ballot ([#512](https://github.com/tuplesky/tuplesky/issues/512)),
   and one that lacks much of the log. [Below](#restores-and-voters-that-come-back).
3. **Trimming:** nothing to build. A trim deletes the records of commands decided by
   command below a floor. A frame log has none, and its rows stay, as every other payload
   does.
4. **A change of voters** ([task-d196](archive/tuplesky-alpha-prs-plan.md#task-d196)) out of
   a frame ballot, and the next configuration's first one. [Below](#a-change-of-voters).
5. **A build that knows the feature** ([task-d197](archive/tuplesky-alpha-prs-plan.md#task-d197)),
   in place of the measured one. [Below](#the-feature).

`coordd` itself trims nothing yet and changes no voters, in ballots of either kind (that
work is planned for after the beta). So F5 brings the libraries for parts 3 and 4 as far as
they are for ballots by command.

## The log's start leaves memory

F3 kept the whole log of a ballot in memory, at every voter, and a restart read all of it.
Now a voter keeps what it didn't execute, and of what it did the last 4,096 commands or
16 MiB, whichever is less. It drops a sixteenth of that at a time, 256 commands.

- **It is the same log.** Positions still count from the log's start, and digests do too. A
  log says nothing of what it dropped: not its digests, not whether it has a command. So
  no message changed, and no rule. A first version moved every position down by what was
  dropped. It could be proved, but every vote, report and peer's place had to move with
  it, and each of those was a way to be wrong.
- **What is dropped is decided, durable and executed.** Decided, so that no candidate can
  cut the log there. Durable, so that the store has it for whoever asks. Executed, so that
  a restart never needs it.
- **The proof has the dropped commands as ghost state.** The view of a log is still all of
  it, so what F1 proved holds as it was. New is that a voter's log and its last decided
  place are never before what it dropped.
- **A command that was dropped is known by its name.** The log can't say any more that it
  has the command, so whoever proposes has to know. The voter keeps the names of all that
  it executed, about 30 bytes each, as voters by command do. A client that asks again for
  one is answered from its own node's record.
- **Others are served from the store.** A follower that lacks frames, or a voter that asks
  for a part of the log, may ask for what is gone. The machine notes what is owed, and the
  node reads the rows after the turn and answers. An answer reads at most 512 rows. The voter
  that asked compares digests, as it does with any part.
- **Nothing is dropped before the log is in use:** until a ballot of this log has decided
  something that was not in its Sync. Before that the voter may have to leave the log for
  another one that starts elsewhere ([F4](tip-0003-f4-notes.md)), which takes the place of
  every row.

### Where the rows go

An executed command's payload is in its entries row, which is in `protocol_v1`. That
collection is the recovery map: it is in memory, and every local checkpoint has a copy.
So the rows have to leave it, or nothing is gained.

- **They go to `decided_v1`,** the store's executed history of what was decided. A row goes
  as it is, for all its commands, under the position of the first. A command by command
  has its decided record there, and one by frame the row that decided it. The two are told
  apart by the record's kind.
- **The log row says when.** It has a new field, `from`: the place where the live rows
  begin. The voter writes it when it drops commands. The store then moves the rows before
  that place, in the same durable step. The voter can't see a store that has done half of
  it.
- **A row moves whole.** The voter drops up to the start of a row. So it is copied, and
  neither split nor decoded.
- **A restart reads from `from` on.** What is before it isn't read.
- **Three other places were considered.** A new collection: a store lists its collections in
  its manifest, and an older build refuses one with more. The payloads one by one in
  `payload_v1`, where a command by command has them: each execution would write 1 KB more to
  the journal or decode its row again. The same rows under another key in `protocol_v1`:
  they would stay in the map.
- **Whoever reads an executed command's payload has to look in both.** `executed_entry` does.
  It mends two things that were wrong since F3. A donor had no payload for a command that a
  frame ballot decided. And a client that asked again for a read got no answer from the
  record, since what it had asked could not be read there.

**The log row has a new field, and its version is still 1.** No released build writes this row
or can open a store with one. A store of an older measured build can't be read by a newer one.

### What it showed

- **The log row goes after the rows that it speaks of.** It says how much was accepted. The
  first version wrote it at once when commands were dropped. A turn's commands that were not
  given to the journal yet were then accepted by the row, and in none. If the voter crashed
  between the two batches, it refused its own store.
- **A trim keeps the log's rows.** They have the payloads of their commands, and payloads
  are common state, which a trim never touches: a trimmed voter still exports what the
  others do. The first version let a row go once the floor was past it.
- **A row can have by-command records after it in the history.** A voter may have executed
  past the log's start by command before it had the log. Those commands have a decided
  record each, at positions that the log's row covers too. The first lookup took the last
  record at or before a position, met one of these and found nothing. A peer that lacked
  the log from there on would not have got it from this voter. It now goes back to the row,
  no further than the log's start.
- **Large steps show in the latency.** The first version let what it keeps double, and then
  dropped 4,096 commands in one turn. Their rows moved in one batch, and what came
  meanwhile waited for it: at 30 callers p99.9 went from 9 to 13 ms. But a smaller step
  cost more, since each drop copied the 4,096 names that stayed. Now the log leaves them
  where they are until as many were dropped, and takes only the dropped ones out of its
  index. A drop costs about 50 ns a command in steps of any size.
- **A log that the voter left is in its store still.** A voter that was left alone in a
  frame ballot goes on by command, and keeps the log until it installs another ballot. What
  it executes meanwhile is past the log's start, and can be other than what the log has
  there: the same command decided as nothing, say. So a row of the log counts only where no
  by-command record says what was decided. And recovery reads those records, however far
  past the log's start they are, for as long as the voter can still leave the log: until
  its first row has moved.
- **The leader doesn't answer for what it dropped.** Asked again for a command that it
  executed, it used to send the release again, for as long as it ran. For a dropped one it
  says nothing, as a leader by command that forgot one. The collector looks at its own
  node's record once it asked twice, even if it heard nothing at all. The simulators and the
  daemon's tests have that path now; they stopped without it.
- **Still in memory:** the names. What a voter that is behind fetches was too, until
  [task-d195](#a-voter-that-lacks-much-of-the-log).

### What it costs and saves

The voter before this change and after it, five voters on one GitHub runner with their
clients, only writes and half reads, in 60 pairs of short runs on ten runners. The long
runs have 360,000 commands each, 20 pairs. In brackets is the 95% range of the ratio.

| Workload | Throughput | p99 | Memory of a voter |
|---|---|---|---|
| Writes, 120 callers | 0.982 (0.974–0.990) | 1.019 (1.010–1.029) | 0.873 |
| Half reads, 120 callers | 0.990 (0.982–0.998) | 1.007 (0.998–1.016) | 0.975 |
| Writes, 30 callers | 0.984 (0.977–0.991) | 1.020 (1.013–1.028) | 0.964 |
| Half reads, 30 callers | 0.992 (0.984–1.001) | 1.009 (0.997–1.022) | 0.954 |
| Writes, 120 callers, long | 0.980 (0.962–0.998) | 1.032 (1.005–1.060) | **0.372** (410 to 152 MiB) |

The same code beside itself read 1.002 to 1.010 in throughput and 0.990 to 1.001 in p99.
So it costs 1 to 2%. That is the writing: each payload now goes into the projection too,
as it does by command. Steps of an eighth cost the same, and of a sixty-fourth a little
more. With the first version's large steps, p99 was 1.06 to 1.16.

### Under faults

On the fork, with a build whose voters keep only 64 commands, so that rows move all the
time, and that says when they do:

| Run | Voters | On after | Faults | Valid verdicts | Moves of rows at a voter |
|---|---|---|---|---|---|
| Jepsen `append` | 5 | 60 s | kill, pause, partition | 328 | 542–823 |
| Jepsen `wr` | 5 | 30 s | kill, pause, partition | 328 | 453–561 |
| Jepsen `register` | 3 | 30 s | kill, pause, partition | 348 | 70–215 |
| Jepsen `append` | 5 | 60 s | packets, three regions | 406 | 944–997 |

No verdict was false or unknown, and no voter stopped. Voters that were behind were served
from another's store in the first three, up to 421 times by one. LazyFS killed a voter
in 28 of 32 rounds and dropped what it had not synced; the other four never came to the
write or sync that they were to be killed at. All 1,436 answered puts were read back at
every quorum. Four Jepsen runs and one of LazyFS with the first version's large steps
were valid too.

## Restores and voters that come back

### A checkpoint has every payload

A checkpoint is the common state, and has to be the same whichever voter it comes from.
Payloads are part of it. By command they are in `payload_v1`. By frame they are in the
log's rows, and nowhere else.

- **An export reads the payloads from the log's rows** and writes them as `payload_v1` has
  them. So an artifact doesn't tell how a command was decided, and an older build can
  install it. Only what was executed goes in: the rows have undecided commands too.
- **It streams them.** The history is as long as the domain is old.
- **Every test of the daemon's voters compares their state roots now.** With the old export
  the roots differ as soon as one voter executed a command by command and another by frame.
  That takes a voter that crashes between its vote and its execution, so the simplest test
  didn't show it.

### A voter that starts from a checkpoint

It has every command up to the checkpoint's boundary as executed by command, though frame
ballots decided some of them. [F4](tip-0003-f4-notes.md) built what it needs: it compares
what it executed after the log's start with the log, and refuses one that differs. So it
joins, votes and can lead.

- **It reads all of that into memory,** and writes it again as the log's rows. `coordd`
  can't install a peer's checkpoint into a voter yet, by command or by frame. Whoever
  builds that has to let the voter's log begin at the boundary. A voter that was down
  since before the domain's first frame ballot does the same with what it missed
  ([#518](https://github.com/tuplesky/tuplesky/issues/518)).

### Empty voters beside a restored one

A restored voter can execute only what comes after its backup's boundary, and no peer can
give voters with empty stores what is before it. If those are a majority, the domain can't
serve ([#512](https://github.com/tuplesky/tuplesky/issues/512)). With frame ballots it did:

1. The restored voter led the first frame ballot, whose log starts at the boundary. The
   empty voters had its Sync, and could never install it.
2. They took that for having no leader, and one stood. It counted the other's report, and
   laid out a log that starts at 0.

Two things were wrong, and each is mended:

- **A voter that has its ballot's Sync has a leader,** though it can't install it yet. By
  command it was so already: there the ballot's Sync counts as soon as it is taken.
- **A candidate gives up if its majority knows less than some voter executed.** What one
  voter executed was decided, so any majority has it. If none of theirs does, stores were
  lost or were never the domain's. Voters say how far they executed in their reports and
  in a frame ballot's Sync. A report also passes on what its voter heard from others,
  since the next candidate may never hear from the one that is ahead. The switch simulator
  fails if a sound domain ever comes to this: it didn't in 36,000 runs.

**What is left:** a voter remembers that in memory only. If every empty voter that heard
it restarts while the restored one is down, they serve an empty state. By command they do
so too, without a restart. The restore guide says now that such a majority serves after an
election. It said that they couldn't.

### A voter that lacks much of the log

A voter that comes back after a change of leader gets a Sync, and has to have the whole log
before it installs it. It held all that it lacked until the last part came, since only the
log's end was known to be right. An hour at 10,000 commands a second, of 300 bytes each, is
10 GB.

- **A part says whether the log is decided through it.** Whoever sends it knows. The voter
  learns such a part (rule 6) once the next part, or the end, confirms its digest. So it
  holds one part, and what isn't decided yet.
- **It needs no trust in the sender that wasn't there.** Rule 6 already learns what another
  voter says is decided. And the next part's digest comes from the sender's own rows, so a
  part that was damaged on the way is not learned.
- **What it learned is durable.** A restart goes on from there, not from the beginning.
- **The message has a new field,** and its version is the same. No released build takes part
  in frame ballots.

### Runs of this part

The same runs on the fork as [for the first part](#under-faults). No verdict was false or
unknown, and no voter stopped:

| Run | Voters | On after | Valid verdicts | Moves of rows at a voter | Most served by one |
|---|---|---|---|---|---|
| Jepsen `append` | 5 | 60 s | 292 | 612–1,542 | 132 |
| Jepsen `wr` | 5 | 30 s | 352 | 420–992 | 50 |
| Jepsen `register` | 3 | 30 s | 474 | 294–641 | 21 |
| Jepsen `append`, three regions | 5 | 60 s | 394 | 888–890 | 0 |

LazyFS killed a voter in 27 of 32 rounds, and all 1,724 answered puts were read back at
every quorum. `coordd`'s own tests in the measured build, with the switch after 5 s, now
fail in one place only: the test that waits for ballot 1, a number that the switch has used
by then. The restored voter beside two empty ones passed 16 times out of 16.

## A change of voters

By command, a change of voters fences a majority of the old ones, asks each for what may
have been decided, selects from that, and certifies the one state that a majority of them
reports. In a frame ballot the log does all of it but the last step.

### The end is a command

The leader puts the end of the configuration into the log, as the last thing in it
([rule 13](tip-0003-perf2.md#changing-the-voters)). Once that is decided:

- **Every voter ends at the same place.** One that is behind gets there by the log, as it
  gets everything else. So its report says what every other's does.
- **It is the fence.** No ballot of the old configuration decides anything after it, so no
  voter needs a seal of its own. A majority of the old voters still has to say that they
  executed it.
- **It is the selection.** By command, a coordinator selects from the reports of a majority,
  and each voter reports one state, once. Two coordinators that asked different majorities
  could leave no state with a majority. Here nobody selects.

`LogEnd` reads it from an old voter's store: the change, the place, and from them the
stance and the terminal state that the libraries for a change by command take. From there
on it is the same: a certificate, installs, an activation. The digest of the log stands
where the digest of the selection does.

- **It names no floor.** Voters publish floors one by one, so two reports could differ in
  theirs. The next configuration starts from a checkpoint at the end, which no floor is
  past.
- **An entry shows by its admission that it is the end.** Commands of the service have no
  admission facts, and shared one marker. The end has its own. So a voter that has only
  names, and the proof, can see that a log has ended. No row and no message changed.
- **It has to come before any build knows the feature.** A voter without the rule would go
  on after the end.

### The next configuration

- **Its voters have stores of their own.** Each installs the old one's checkpoint at the end,
  and takes over nothing else: no promise, no log. That holds for a voter of both, too. So
  a store has one configuration's log, or none ([#520](https://github.com/tuplesky/tuplesky/issues/520)).
- **It starts with an election,** by command, as any domain whose stores have a history.
  Its first frame ballot is the one of [Section 7](tip-0003-perf2.md#7-starting-it-in-a-running-domain).
  The log starts after the old one's end.
- **A client that got no answer asks it again.** The state has what the old one executed for
  it, so the command isn't executed twice.

### What it showed

- **The store kept where a log started after the log was gone.** A voter that leaves its log
  deletes the row that says so. The store's index took the first start it ever saw, until a
  restart. It then took a command that has no payload anywhere, past that place, for one of
  the log's, and not for damage.
- **A follower took the service's commands ahead.** `coordd` only asks a leader, so it never
  happened. With the end it would have mattered: the follower takes nothing after it.
- **An end that was not decided got out of its log.** A review found it. A voter that was
  alone in the first frame ballot reports its log to a candidate by command, and takes the
  payloads along when it goes back. The end went with them. Then a ballot by command executed
  it with others after it, or the next first log had it somewhere in the middle. Now it stays
  where it is. A ballot by command never orders one, so no voter's copy of it can have
  counted for a decision. The proof and the model start after the first frame ballot, and
  can't see this. The switch simulator has a row for it now.
- **The simulator's reads hid the case that matters.** A read at a leader that is cut off
  waited there for good, and no second one came. Whether one that comes after the end is
  refused was never asked. Reads give up now in that row.

### What is not there

`coordd` changes no voters, by command or by frame. Nothing asks for the end, nothing moves
the checkpoint, and nothing starts the next voters. All of that is
[planned for after the beta](design/tuplesky-prs-plan.md) for both kinds of ballot. This part
is the rule, its proof, and the libraries.

### Evidence

- **Proof:** `theorem_end` and `theorem_read_before_the_end`, for any number of voters,
  ballots and crashes, and the code's steps refine them. Four mutants, one for each way to
  add to a log, in the design and in the code.
- **Model:** `frame-end`, and `frame-end-reads` in the weekly set. Three runs leave out a part
  of the rule, and each fails for it.
- **Simulator:** row 25 ends the configuration while commands still come and the leader
  crashes or is cut off, often with two leaders that end it for different voters. In
  4,000 runs 480 reads came to a leader that did not know of the end yet, and none was
  answered. The model accepts the traces, and refuses them without either guard.
- **On the way to the first frame ballot:** `switch_sim`'s row 10 asks a voter that is alone
  in its frame ballot for the end. In 200 runs 50 of them left the log again, and 13 were
  decided. It fails if the end goes along in the report or among the payloads.
- **Daemon:** the last configuration ends in a frame ballot with a voter down. Three new ones
  start from the certified state, go on by command, then by frame, restart, and end in turn.

## The feature

`coordctl feature activate frame-log` takes a running domain to frame ballots. It has to have
`answer-on-release` and `batched-round` active. The leader prepares every voter, writes the
activation, campaigns once more, and leads a frame ballot. That is F4's way in, with the
switch that every other feature has. The measured build and its variable are gone.

- **The leader counted voters that hadn't prepared.** A voter's support row names all that
  its build has. So the row that it wrote for one feature names the next one too, and the
  leader took that for its answer to the next prepare. An activation could then be written
  before every voter had the marker, and a voter could still go back to a build without the
  feature. Features so far act toward a voter only once it says that it holds them, so it
  did no harm. A frame ballot acts toward all at once. The leader now counts the answers to
  the prepare itself. That goes for every feature.
- **A voter that hasn't prepared takes no part,** for the same reason: a store must have the
  marker before it has a row of a frame log. `coordd` opens no store that has the rows
  without it. A candidate without it that hears of a newer frame ballot waits, since it
  could neither go by that log nor leave it out.
- **The leader asks every voter to prepare that doesn't say it holds the feature,** also one
  whose report it has: a voter that lost its store since takes no record without a marker.
- **A new domain starts by command,** also where its genesis names the feature. The measured
  build started new voters in a frame ballot, and one that was restored beside them began by
  command. Now there is one way in, and it costs a new domain one election.
- **The kill test does both.** It kills by command for half of its rounds, then asks for the
  switch and kills through it. So CI has the switch with real processes in every run, and the
  weekly LazyFS run has it too. LazyFS makes no sockets, and `coordd` takes the request on
  one beside its state, so the run's script patches it.
- **An activation needs a moment with every voter up.** The leader keeps what it was asked in
  memory, as for every feature. If it is killed first, somebody has to ask again. Under kills,
  pauses and partitions every few seconds that moment may not come in five minutes.

### Runs with the feature

`coordd` as it is built for a release, but for keeping 64 commands in memory and saying when
it moves rows. No verdict was false or unknown, and no voter stopped:

| Jepsen run | Voters | Activated | Valid verdicts |
|---|---|---|---|
| `append` | 5 | under load, between kills, pauses and partitions | 328 |
| `append`, three regions | 5 | under load | 400 |
| `wr` | 5 | before the faults | 328 |
| `register` | 3 | before the faults | 474 |
| `wr`, twice | 5 | never: asked for between the faults | 656 |
| `register`, twice | 3 | never: asked for between the faults | 624 |

In the last four the domain stayed by command, with some of its voters prepared and others
not.

LazyFS killed a voter in 28 of 34 rounds, and all 2,017 answered puts were read back at every
quorum. 649 of those that were answered between kills were decided by frame.
