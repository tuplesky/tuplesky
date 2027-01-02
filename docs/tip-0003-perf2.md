# TIP-0003: One Log per Domain, Decided by Frame

**Status:** Accepted by the owner on 2026-12-30, as [Section 9](#9-decisions-for-the-owner) recommends. [The F3 gate](#the-f3-gate) was read on the same day. Its third condition did not hold until each command's CPU was cut, and now all three do ([the reading](tip-0003-f3-notes.md#the-gate-again-with-less-cpu)). Phase F1 is built: the rules as pure code with no caller, proved to take the steps below ([notes](tip-0003-f1-notes.md)). Phase F2 is built too: the messages and rows, which a build reads and nothing sends or writes ([notes](tip-0003-f2-notes.md)). F3 is built: its machine runs in the daemon, behind a cargo feature that no release has ([notes](tip-0003-f3-notes.md)). F4 is built: a running domain goes over to frame ballots, in the same build ([notes](tip-0003-f4-notes.md)). F5 and F6 are built ([F5's notes](tip-0003-f5-notes.md), [F6's](tip-0003-f6-notes.md)), and new domains decide by frame. F7 is being built ([design](tip-0003-f7-design.md), [notes](tip-0003-f7-notes.md)).  
**Tracking issue:** [tuplesky/tuplesky#481](https://github.com/tuplesky/tuplesky/issues/481) (milestone 2)  
**Builds on:** [the batching rule](design/tuplesky-batching-rule.md), Section 10 (the frame as the unit of decision, agreed 2026-11-13), and [TIP-0001](tip-0001-perf.md)  
**Notes:** what the work finds goes in `docs/tip-0003-<phase>-notes.md`, one file a phase: [milestone 2](tip-0003-m2-notes.md), [phase F0](tip-0003-f0-notes.md)

## 1. Summary

**The proposal.** From a chosen ballot on, a domain keeps one log. A position in it is durable and means the same in every ballot. Voters acknowledge how far they hold the leader's log, not each command. Recovery takes the longest log at the newest ballot.

**Why.** The milestone's hardest load is writes only at 120 callers, and its target is 1.0 times etcd on two CPU models. On the milestone's own runs ([Section 2](#2-what-was-measured)):
- **Without a protocol change,** the performance branch reads 0.61 to 0.84 times, by CPU.
- **A throwaway build that decides and proposes by frame** reads 0.97 to 1.06 times. It has no recovery, catch-up or re-sends, so that is an upper bound.
- **So the frame is needed, and alone is not shown to be enough** in that one cell on the newest CPUs. The build passes the other three loads that were run.

**What is new against Section 10.** That plan kept the per-command recovery rules and put frames beside them. This design replaces them. A voter's dependency path is already the digest of a linear history, since a domain has one conflict key. Once positions are durable, the dependency graph adds nothing that the log does not say. So:
- recovery is one rule in place of the source rule, the possible-fast rule and their three orders;
- the fast path stays, and costs recovery one extra clause;
- a command is decided at one place, so the cases where a later ballot decided a command again under other dependencies cannot arise.

**What is shown already.** The rules below are proved in Verus for any number of voters, ballots, commands and crashes, and checked in TLA+ over complete state graphs at three and five voters. Rules were also broken on purpose, in 26 ways, and the proof or the model catches each ([Section 5](#5-evidence)).

**What the owner is asked** is in [Section 9](#9-decisions-for-the-owner).

## 2. What was measured

From [the milestone 2 notes](tip-0003-m2-notes.md). **B2:** followers take the leader's frame whole. **B3:** the leader proposes by frame too. Both builds leave out recovery, catch-up and re-sends, so they are upper bounds. **Today's branch** is `claude/youthful-hawking-ewpc68`, milestone 2's performance work, which is not merged.

| Against etcd with TLS | today's branch | B2 | B3 |
|---|---|---|---|
| Short runs, writes, 120 callers, 7 runners, median | 0.71x | 1.08x | 1.26x |
| Short runs, mixed, 120 callers, 7 runners, median | 0.95x | 1.33x | 1.49x |
| The milestone's own runs, writes, 120 callers | 0.61x to 0.84x | 0.87x to 0.95x | 0.97x to 1.06x |
| The same on the EPYC 9V45, the one CPU read for all three | 0.61x | 0.87x | 0.97x to 1.00x |
| The milestone's own runs, 30 callers and mixed at 120 | 0.73x to 1.33x | 1.00x to 1.31x | 1.12x to 1.41x |

- **The three columns of the milestone's own runs are from different CPUs,** but for the 9V45. One caller was not run for B2 or B3.
- **p99 and memory, in the short runs:** p99 under etcd's at every load, and a voter at 48 to 59 MiB against etcd's 56 to 62. In the milestone's own runs p99 is at or under etcd's, but for B2 with 30 writers on the 9V45 (14 ms against 12). Memory was not read there.
- **The milestone needs B3, and B3 leaves no margin** in its hardest cell. What recovery, catch-up and re-sends cost has to come from somewhere else, so the frame alone is not shown to meet the milestone there on the newest CPUs. This design is built for B3 from the start. If the real build falls short there, two lazy voters are the reserve (1.60x in the same short runs, writes only).

## 3. The rules

The numbers are those the model and the proof use. Voters, ballots, the slow majority and the fixed fast set (C2) are today's ([design 4.2](design/tuplesky-design.md#s4-2)).

### What a voter holds

1. **One log.** A command's place is its position, counted from the domain's first. What stands there is the command as it was admitted: its id and its admission digest. The log's digest at a position chains the digest before it with both. (`graph::chain` takes the id alone, since today's votes carry the admission beside the path.) Equal digests at a position mean equal logs up to it, admission facts included. So a retry under other facts (task-d14) is another entry: votes for the two never count together, and a tail that has the one disagrees with a frame that has the other (rule 4). No log has one command id twice, under the same facts or others. A frame is any run of positions. How a leader cuts its log into frames means nothing to the protocol, so a later leader may cut it otherwise.

   A voter holds, durably:
   - the ballot it promised;
   - its **label**: the ballot whose Sync it installed last;
   - its **accepted log**;
   - a **tail**: commands it took ahead of the leader's frame, in its own order after the accepted log.

### Normal operation

2. **The leader** puts each command at the end of its log, once, and sends frames at once, before its own journal has them. Its own vote counts only when that write is durable.
   - **The first leader of a domain waits once.** Nobody bound its ballot (rule 9), and `coordd` starts it as the leader again when it finds its store unused. Such a start cannot tell that it sent frames before it crashed. So it sends no frame before a row of its own leadership is durable, as today (task-d98, [design 4.8](design/tuplesky-design.md#s4-8), condition 4).
3. **A follower** at the ballot takes a frame if it starts where the follower's log ends or within it, and the two logs agree at the last position that both have. To see that, the follower chains the frame's entries from the digest at the frame's start. If they differ there, it takes nothing of the frame and acknowledges nothing.
   - **Agreeing where the frame starts is not enough.** A follower can catch up with what a later ballot decided while it still follows the old one. A late frame of the old ballot may then start where the two agree, and differ from what the follower executed.
   - **What it writes:** one row, with what its log lacks of the frame: all of it as received, unless the frame starts within the log. If the frame ends within the log, the log stays as it is.
   - **What it acknowledges:** the frame's end, once that is durable. One acknowledgement covers all before it.
4. **The tail after a frame.** If the frame agrees with the tail, the follower drops from the tail what the frame covers. The row then names the range and carries no payload again. If they disagree, the whole tail goes, and the row carries the frame's payloads and facts.
5. **The fast path.** A follower in the fast set that gets a command from its collector first puts it at the end of its tail, unless it knows the command already: from its log, its tail, what it executed or the retry window, under any admission facts. It votes for the digest of its whole log through that command once that is durable. A command is decided fast when the leader's durable log and every other fast-set member's vote have the same digest at its position.
6. **Decided** means that a majority holds the log durably at one ballot, or rule 5. Everything before a decided position is decided with it. The leader counts, and tells the others its frontier as a position and a digest, with the position where its log starts, since digests of logs that start elsewhere can't be compared. A voter executes as far as it knows the log to be decided. It takes missing positions from any voter that executed them.

### Taking over

7. **A promise carries a report:** the label, the accepted log's end and digest, and the tail's digests. A voter reports after all it wrote before is durable. It votes at no lower ballot again.
8. **A candidate selects** from a majority's reports:
   1. it takes the newest label among them;
   2. it takes the longest accepted log at that label;
   3. if a reporter at that label, in that ballot's fast set, holds a log that starts with that one and goes on in its tail, it takes that reporter's whole log.
9. **The candidate binds** the selection as its ballot's Sync once it holds every byte of it, durably, then leads. A reporter in its majority holds each byte, since a voter acknowledges only what it has. If one of them is lost first, nothing was bound, and it selects again from the reports it can still use. It gives up if it knows of a decision that the selection lacks: a majority has then gone on without it.
10. **A follower installs a Sync whole,** and only that of the ballot it promised last, above its label. Its log becomes the Sync's, its label the ballot, and its tail goes, in one durable step, and only with every byte in hand. Until then it keeps its old label and does not vote.
    - **What it knows to be decided stays,** even past the Sync's end.
    - **It learns on the way what is decided.** The bytes come in parts. Whoever sends one says whether it knows the log to be decided through it. The voter takes such a part into its log by rule 6 once the next one confirms its digest, so a voter that lacks much of the log never has to hold all of it.
    - **A Sync that disagrees with what it knows to be decided is refused.** That is no fault: a late candidate can bind after a majority went on without it ([Section 4](#4-why-it-holds)), and its ballot decides nothing. A voter stops only when two decisions differ.
11. **After a restart** a voter holds what its journal has. It leads nothing and campaigns only at a new ballot. Its executed state is never ahead of its journal, as today: a leader may learn of a majority, execute and answer before its own disk has the frame (rule 6), but its projection takes only what its journal has, and the store refuses to open otherwise. (The model and the proof allow more: executions ahead of the journal, if the log is written up to them first.)

### Reads

12. **A read** at the leader notes where the leader's log ends. It is answered once a majority has confirmed the ballot after the read came, and the leader has executed that far. This is today's rule. It covers all that was decided before the read came, whoever counted the votes: the leader, a follower, or a collector that answered a client.

### Changing the voters

13. **The end of a configuration** is one of the service's own commands, and the last one of the configuration's log. It names the next configuration.
    - A leader proposes nothing after it. A follower takes nothing ahead after it: neither after one in its accepted log nor after one in its tail.
    - It is decided as any command is. Until then it can be lost with its ballot, and the log goes on with others.
    - Only a frame ballot orders it. If a voter leaves the log for a ballot by command ([Section 7](#7-starting-it-in-a-running-domain)), the end stays there: no majority installed that log, so it was not decided. The voter neither reports it nor takes it along, as it does the other commands.
    - A leader whose log has it answers no reads. The next configuration may write once it is decided, and this one doesn't hear of that.
    - An entry says that it is the end by its admission, which no other command's can be. So names and digests are enough to know that a log has ended.

## 4. Why it holds

**The one invariant.** Say that a ballot *may still decide* a log if the votes already cast there, with those that voters may still cast, are enough. Voting never adds to this, and promising a higher ballot takes from it. The invariant is that a ballot's Sync starts with everything that any lower ballot may still decide, unless a majority has already gone on to a higher ballot.

**Why a selection keeps it** (`takeover::lemma_selects`). Let `s` be the newest label among a majority's reports.
- **Ballots between `s` and the candidate's:** no reporter voted there, and none ever will. Nothing can be decided there.
- **Ballot `s`, slow:** some reporter was in the majority, so its accepted log has the decision. All accepted logs at `s` are starts of one leader's log, so the longest has it too.
- **Ballot `s`, fast:** every reporter from the fast set voted for it, so each holds it in its log or tail.
- **Ballots below `s`:** the Sync of `s` has it, and every log at label `s` starts with that Sync.

**Review's case on [#276](https://github.com/tuplesky/tuplesky/pull/276#issuecomment-6858204830)** is why the label comes first and the length second. A deposed leader's undecided frames can sit at positions where a later ballot decided a command fast. Its label is older, so its frames are not looked at. The model fails with either simpler rule: the longest log whatever its label, or the newest entry position by position.

**Why the end is the end** (`once::theorem_end`). No log, of a ballot or of a voter, has anything after an end, since both ways to add to a log refuse it. All that is ever decided is one log. So what was decided before the end's decision, or is after it at any ballot, is a start of the log that the end closes. Every voter that executed the end executed that log, and has the same state. Nothing has to be selected among reports, and no voter has to be fenced: the decided end does both. A read that was answered came to a leader whose log had no end, so none was decided when it came (`once::theorem_read_before_the_end`).

**Late candidates.** A candidate can bind after a majority went on to a higher ballot. A reporter may by then hold what that ballot decided, under its own older label. The proof claims nothing of such a selection and needs nothing, because that majority will never install it. In every bound of the model, even these Syncs have all that was decided below them.

## 5. Evidence

**The proof** is `crates/coord-consensus/src/frame_log`, about 2,700 lines, and CI runs it. Today's protocol takes 12,100 (`system`), which also cover a voter whose memory is ahead of its journal, and clients' histories. It shows, for any run:
- all that is decided, at any time and ballot, is one log (`theorem_one_log`), and every voter executes starts of it (`theorem_one_order_ever`);
- no command stands at two positions, under the same admission facts or others (`theorem_once`);
- once a configuration's end is decided, nothing else ever is, and no read that comes after that is answered (`theorem_end`, `theorem_read_before_the_end`);
- a read misses nothing decided before it came, by whoever's count, and nothing executed before it came, though every voter that did has restarted since and forgotten it (`theorem_read`);
- the steps are possible: in one run a follower takes a frame, executes it, restarts and executes it again (`witness_steps`). Another decides a command fast, loses its leader and decides the command again at the same position (`witness_takeover`). In a third, two voters hold one command as two admissions, and neither is decided until the next leader picks one (`witness_two_admissions`).

**The model** is [`spec/tla/FrameLog.tla`](../spec/tla/FrameLog.tla). A run that holds has searched every state its constants allow, with no bound on depth. It also checks what the proof does not: from any state, the reports of any majority give a selection with everything decided. So under these rules no loss of a minority blocks a domain for good. That rests on the end of task-d10's wait (task-d179, Section 6). Runs and times are in [its README](../spec/tla/README.md).

**Rules broken one at a time.** 23 mutants of the proof and 18 runs of the model must fail in CI, each for the rule it names. Rules 5, 6 and 9 have none of their own yet:

| Rule | Broken how | Proof | Model |
|---|---|---|---|
| 1 | A leader proposes a command its log has; or has under other admission facts | yes | |
| 2 | The leader's vote leaves before its journal has the frame | yes | yes |
| 2 | The leader's vote is for more than its journal has | yes | |
| 2 | A domain's first leader sends a frame before a row of its own is durable, crashes and leads again | | yes |
| 3 | A follower takes a frame that does not follow what it holds, though the two agree where the frame starts | yes | yes |
| 4 | A tail is kept past a disagreement | yes | |
| 7 | A vote after a higher promise | yes | yes |
| 7 | A deposed leader goes on | yes | |
| 8 | The longest log, whatever its label | yes | yes |
| 8 | The newest entry, position by position; a log labelled with the ballot that first proposed it | | yes |
| 8 | Any log of the newest label; fewer reports than a majority | yes | |
| 8 | The tails are left out | yes | yes |
| 8 | A tail off the accepted log | yes | |
| 10 | Frames kept past the Sync; the label before the bytes | yes | yes |
| 10 | A Sync installed over executed commands that it lacks | yes | |
| 11 | A restarted leader goes on | yes | yes |
| 11 | A restarted voter's executions are ahead of its log | yes | |
| 12 | No majority behind the read; too low a position | yes | yes |
| 12 | A confirmation from before the read | yes | |
| 12 | A read waits for the leader's commit alone, while followers count votes themselves; or a collector does and answers ([Section 8](#8-phases)) | | yes |
| 13 | A leader proposes after the end; a follower takes a command ahead after it | yes | yes |
| 13 | A leader whose log has ended answers a read | | yes |

**The code** of F1 (`crates/coord-consensus/src/frames`) is proved to take the model's steps, or a digest collided. 33 mutants of it must fail in CI too, among them ones for rules 5 and 9 ([notes](tip-0003-f1-notes.md)).

**What neither covers yet:** the first frame ballot ([Section 7](#7-starting-it-in-a-running-domain)), dropping the log's old part, how the next configuration gets the last one's state ([F5's notes](tip-0003-f5-notes.md#a-change-of-voters)), results and retries (so the retry window in rule 5), and a machine that calls the code. The proof takes ballot 0 as a bound one, so rule 2's wait is checked by the model alone. The simulator, the crash matrix and Jepsen cover code once there is some.

## 6. What it replaces

Within frame ballots, today's recovery rules ([design 4.9](design/tuplesky-design.md#s4-9)) go or shrink:

| Today | With one log |
|---|---|
| Possible-fast rule and its three orders (task-d71, d78, d123, d148) | Rule 8's third clause |
| What a candidate executed is carried, never proposed again (task-d77, d151) | Its position says it is decided |
| The check on links to commands a selection lacks (task-d33, d125) | A log has no gaps |
| Holding a Sync that leaves out something unexecuted (task-d147, d149) | A Sync starts at a position. A voter behind it catches up first |
| Commits merged into a voter's copy of a Sync (task-d80) | Rule 10: what a voter knows to be decided stays |
| Demoting and releasing records at a marker (task-d11, d24, d178) | The log is replaced whole |
| Deciding a command as nothing when its payload is lost (task-d121) | Only what has its bytes is acknowledged, so nothing decided lacks them at a majority |
| Path logs: setting aside, early synchronizations (task-d34, d67, d68) | Rule 4 |
| No fast vote before the whole Sync is installed (task-d150) | Rule 10: until then a voter keeps its old label and does not vote |
| A voter behind another that it heard of does not campaign (task-d10) | Not needed for safety. Kept as a preference, so that the voter ahead leads, with the end that task-d179 gave it: a voter held back twice with nothing executed in between campaigns the second time. Before that the wait ended only at that position or a restart, so it could block a domain whose one voter ahead was lost |
| No early send to a follower that could count a fast quorum from it (task-d98) | Sent to every follower. A frame is not the leader's vote, and nobody counts it as one. The other half of task-d98, the first leader's wait, stays (rule 2) |

**Unchanged:** command identity and admission, execution in groups, results kept for the retry window, answers on the leader's release, the relay at load, stores' identities, and stopping a voter that sees a second decision.

**A command sent twice.** Neither the leader proposes nor a follower takes ahead (rule 5) what its log, its executed history or the retry window has. The log alone is not enough: a command executed before the log's start may still be in the retry window, and a tail that takes it again could put it at a second position. If a client's retry outlives both, today's rule for a forgotten command answers it.

## 7. Starting it in a running domain

**By ballot, not by position.** A Sync says whether its ballot is by frame or by command, and a ballot is wholly one or the other. A feature, `FrameLog`, needs every configured voter, as others do (task-d99). A leader whose store has it active campaigns once more and leads a frame ballot.

**What the feature needs,** carried over from the batching rule's Section 10.7:
- **`FrameLog` requires `BatchedRound`, which requires `AnswerOnRelease` (R8).** A frame ballot sends no per-command votes, so a collector that counts them would never answer.
- **Every decoder is listed by role (R9),** in F2's change. Task-d99 counts voters, not frontends, so F2 says for each new kind who reads it, and activation waits for each role on that list. It is voters alone ([F2's notes](tip-0003-f2-notes.md#who-reads-what)).
- **A build knows the feature only from the change that completes F5.** Activation is one-way, and before that a domain could neither trim nor change voters.
- **A voter takes part once it has prepared.** Its store then has the marker that no build without the feature opens. Before that it says nothing to a frame candidate, takes no frame ballot's Sync, and as a candidate leads neither by frame nor by command once it hears of a newer frame ballot. Every voter has prepared before any store has the feature active, so no candidate waits for that ([F5's notes](tip-0003-f5-notes.md#the-feature)).
- **A new domain starts by command too,** also if its genesis names the feature. Its first leader goes over at once, so there is one way in.
- **The name:** in Section 10.7 `FrameLog` was the dark step and `FrameDecision` the one that decides. Here there is one feature, and it decides.

**There is no ordered switch, and none is needed.** Each store turns a feature on at its own time ([design](design/tuplesky-design.md), "No ordered switch"), so a candidate that has not yet done so may come after a frame ballot. The newest label among its majority's reports says what it does:
- **A frame ballot:** it selects by rule 8 and leads a frame ballot itself, active in its store or not. Every voter supports it by then.
- **A per-command ballot:** it selects by today's rules. From a reporter with an older label, it takes as decided:
  - if that label is a per-command ballot, its records at COMMIT, executed or not, as today's source rule takes them (task-d12). The rest of what it reports is proposed again, as now;
  - if that label is a frame ballot, what it executed. No majority installed that ballot, so nothing else in its log was decided there. The rest of its log is proposed again if the selection has it: it can have been decided before, by votes that rest on this voter's copy of the payload, and only the log still has that copy. An end of the configuration is not (rule 13).

So a per-command ballot can only follow a frame ballot that no majority installed. If a majority had, the candidate would have met one of its voters, or a later ballot that did, and led by frame. A ballot that no majority installed decided nothing, so nothing is lost by passing over it.

**The first frame ballot's candidate:**
1. selects by today's rules, since the newest label it reads is a per-command ballot;
2. executes as far as any reporter in its majority had, by catch-up during its campaign;
3. starts the log there, and lays out after it what of the selection is not executed yet, in the order in which today's takeover proposes it (`takeover::plan`). Positions are today's execution positions.

**Step 2 is new work.** Today neither a promise nor a report says how far the reporter executed, a voter that campaigns refuses catch-up pages, and a candidate may bind while it is behind a reporter. So:
- the report says how far its voter executed (F2);
- a candidate for the first frame ballot takes catch-up pages while it campaigns (F4);
- if the reporter that is furthest ahead is lost first, the candidate campaigns again, and selects from a majority that answers the new ballot. It waits for no single voter beyond one campaign. The lost one compares what it executed when it returns, as below.

**The order after the start** follows the dependencies, and is not the selected entries first with the re-proposals after them:
- **Commits that nobody executed** are in it, from any reporter that supplies them. The start covers only what was executed.
- **An entry that depends on a command proposed again comes after that command** (task-d34, the simulator's row 10, seed 58). The other entries come first, in dependency order, then the commands proposed again, each with the entries that wait for it.
- **What the start covers is left out,** and every other command stands once. What reached the candidate after it cut its report goes into its frames, unless the selection has it from another report.
- **A late candidate may find no such order.** A voter can take from its peers what a higher ballot decided, and report it beside its older records. An entry's place may then be taken, or two reports ask for opposite orders. That candidate's ballot can't win, since a majority promised a higher one, so it gives up when there is no order. ([The model](../spec/tla/README.md#the-first-frame-ballot-tip-0003) found it.)

**The start's digest** is a hash of the domain and the start's position, and of nothing else. Two candidates that start at one position so give it the same digest, and equal digests after it mean equal logs from there. If they start at different positions, nothing compares the two: digests are compared only within one ballot or one label, and both name one Sync. A Sync names its start, a voter that installs it takes that start with it, and every later frame ballot keeps it.

**A command decided as nothing** (task-d121) takes an execution position today, so it takes a position in the log. It is an entry like another, whose admission is the nothing marker, and voters execute it as a refusal, as now. So positions do not shift. The first frame ballot may still decide one, since it selects by today's rules. Later ones decide no new ones (Section 6).

**A voter that installs it** drops its undecided per-command records after that durable step, never before it. A crash can come between the two, so a voter that restarts in a frame ballot drops what is left of them. Its journal has all that it executed before that step, whatever ballot it comes from: after a crash it must still be as far as the start, and what was dropped can't be executed again. If it is behind the start, it catches up first, as now. If it executed past the start, it keeps what it executed and compares it with the Sync, position by position, admission digests included. If one differs, it refuses the Sync (rule 10).
- **It stops only if what differs is known to be decided,** by the leader's frontier or a peer's executions. Then two decisions differ, and the store is damaged or there is a bug.
- **A refusal alone shows neither.** The candidate may be late: a majority went on to a higher ballot, which decided what this Sync lacks. Any other first Sync has all that was decided.
- **So it takes what records there are.** A voter compares the positions whose executed records it still has. One that was restored from a checkpoint, or has trimmed them, skips the rest and counts how many it skipped.

**A voter in a frame ballot that no majority installed** can meet a newer ballot that its log doesn't lead to: one by command, or a frame ballot whose log starts elsewhere. It promises that ballot as any other, and goes on by command until it has installed it:
- **It keeps its label and its log until then.** It reports that log and serves its parts, since a later candidate may still find that label to be the newest.
- **It executes what the newer ballot decided first,** by catch-up. That can differ from its own log, where nothing was decided.
- **Installing drops the old log.** A ballot by command writes the promise row, and the log's rows go after it. A frame ballot replaces them in its step.
- **After a crash on the way it is the voter that it was,** in its old frame ballot. It takes as executed only what its log agrees with, and goes the same way again when it hears the newer Sync.

**No way back** once a majority has installed a frame ballot. Until a leader leads one, a domain is untouched.

**What today's rules have to give:** a selection that holds all that a lower ballot may still decide, in one order. The whole-system proof (`system`) shows that today's decisions never conflict. That its selection, laid out as above, has the form rule 8 starts from still has to be proved, and is part of phase F4, with this section's own model.

## 8. Phases

Each has its own changes and notes file. No phase starts paid runs.

| Phase | What | Done when |
|---|---|---|
| **F0** | This document, the model and the proof | The owner accepts it |
| **F1** | The log, the vote count and rule 8 as pure code, proved to do what the model's steps do. No caller | The proof covers each function, and its mutants fail |
| **F2** | Journal and wire kinds, readers only: the frame row, the marker, the report, the frame request. Decoders one release ahead of writers | Old and new builds read each other's stores and streams |
| **F3** | The machine in frame ballots, behind the feature: leader, follower, takeover, catch-up, reads. The simulator starts domains at a frame ballot, and its traces are checked against the model | The simulator's rows and the crash matrix pass at three and five voters |
| **F3 gate** | One pair of F3's build against today's branch, and milestone 2's runs beside it | [The gate below](#the-f3-gate) |
| **F4** | The first frame ballot with its model and proof, mixed versions, and a voter that joins across it | The layout's own cases pass: with an executed start, a commit nobody executed, and an entry E that depends on a command D proposed again, the log goes on with the commit, D and E in dependency order, each once. Jepsen, LazyFS and the activation under load pass |
| **F5** | Storage: executed history cut from frames, checkpoints, reinstall. A change of voters | A domain can trim, reinstall and change voters in frame ballots |
| **F6** | Milestone 2's full reading, on two CPU models, then the feature on by default for new domains | The milestone's target |
| **F7** | [An execution's journal record without its rows](tip-0003-f7-design.md), in four steps. Accepted on 2027-01-02 | [Its own gate](tip-0003-f7-design.md#8-evidence) holds, and the default has changed one release after the reader |

**No released build before F5** knows the feature (Section 7).

### The F3 gate

One pair, alternated (R13), of F3's build against today's branch, locally at 1, 5, 30 and 120 callers. F4 starts only if all three hold. If one does not, the work stops and the owner decides:
- **The saving is real:** servers' CPU an operation at 120 callers falls by at least half of what B3's fell. That is 104 µs mixed (B3: 513 to 306) and 131 µs for puts (620 to 359).
- **Low load is no worse:** neither p50 nor p99 at 1 or 5 callers rises by more than the base runs' spread (R16).
- **The milestone is still in reach:** on milestone 2's own runs, 120 writers are at 1.0 times etcd or over on two CPU models. F4 and F5 add work and take none away, so a build under it here does not get there without something else, such as lazy voters.

**Against Section 10.7's steps:**
- **Gone:** the dark run that wrote both kinds of record and compared two selections at each Sync, the boundary at a position with its flag on every frame, frames held by name without their bytes, and reports of both kinds. The proof takes the comparison's place, once F1 ties the code to it.
- **Kept:** readers before writers, dark until the feature, the feature's prerequisites (R8, R9), and a measured gate before the expensive part.
- **Added:** changing voters and trimming are named as work.

**Likely gains to measure in F3, not counted above:**
- **A slow leader disk hurts less.** Rule 6 lets a majority without the leader's own disk decide. Today a stalled leader disk stops every write (task-d98's hold). The leader's projection still waits for its own journal (rule 11), so a restart has nothing to repair. F3 has to bound how far executions in memory may go ahead of the disk.
- **Reads that do not wait for writes in flight.** A read may wait for what the leader has committed, and its Sync's end at least, and not for its whole log, but only if nobody acts on a decision before the leader has learned it. Followers must learn only from the leader, and a collector must answer only on the leader's release. On `main` a collector does: a release follows the leader's learning, a speculative one also waits for it, and answering on a collector's own count (task-d64) is not built. So this gain and task-d64 rule each other out. Followers do but for one: at three voters, the fast-set follower counts a fast decision itself (task-d98). In frame ballots it must not. The model checks the rule, and finds a stale read where a follower or a collector counts for itself. It has to be proved before it is used.

## 9. Decisions for the owner

1. **Replace, or put beside.** Accept one log with its own recovery in place of Section 10.3's per-command rules with frames beside them. *Recommended.* It is less to build and far less to argue. What it gives up is Section 10.7's step of running both selections side by side in tests before one decides. Section 10.7's estimate of 11 to 15 weeks was for that plan and is not made again here: F1 will show how fast the code follows the proof.
2. **The fixed fast set only.** Frame ballots support C2, today's only configured choice. With C1 (any three quarters), rule 8's third clause needs a count of agreeing reporters. *Recommended:* leave C1 out.
3. **Go to F1.** It is pure code with proofs, with no format, wire or behaviour change, so it can be dropped without a trace.
