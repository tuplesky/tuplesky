# TIP-0003: One Log per Domain, Decided by Frame

**Status:** Draft, for the owner's review. No protocol code is written.  
**Tracking issue:** [tuplesky/tuplesky#481](https://github.com/tuplesky/tuplesky/issues/481) (milestone 2)  
**Builds on:** [the batching rule](design/tuplesky-batching-rule.md), Section 10 (the frame as the unit of decision, agreed 2026-11-13), and [TIP-0001](tip-0001-perf.md)  
**Notes:** what the work finds goes in `docs/tip-0003-<phase>-notes.md`, one file a phase: [milestone 2](tip-0003-m2-notes.md), [phase F0](tip-0003-f0-notes.md)

## 1. Summary

**The proposal.** From a chosen ballot on, a domain keeps one log. A position in it is durable and means the same in every ballot. Voters acknowledge how far they hold the leader's log, not each command. Recovery takes the longest log at the newest ballot.

**Why.** Without a protocol change, milestone 2's performance branch reaches 0.7 times etcd on writes only at 120 callers, the milestone's hardest load. In a throwaway build, deciding by frame took that to 1.0 to 1.26 times, with p99 and memory at or under etcd's ([Section 2](#2-what-was-measured)).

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
| The milestone's own runs, writes, 120 callers | 0.61x to 0.68x | 0.87x to 0.95x | 0.97x to 1.06x |
| The milestone's own runs, the other three loads | 0.73x to 1.07x | 1.00x to 1.31x | 1.12x to 1.41x |

- **p99 and memory:** p99 under etcd's in the short runs at every load, and a voter at 48 to 59 MiB against etcd's 56 to 62.
- **The milestone needs B3, and B3 leaves no margin** in its hardest cell. This design is built for B3 from the start. If the real build falls short there, two lazy voters are the reserve (1.60x in the same short runs, writes only).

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
3. **A follower** at the ballot takes a frame if it starts where the follower's log ends or within it, and the two logs agree at the last position that both have. To see that, the follower chains the frame's entries from the digest at the frame's start. If they differ there, it takes nothing of the frame and acknowledges nothing.
   - **Agreeing where the frame starts is not enough.** A follower can catch up with what a later ballot decided while it still follows the old one. A late frame of the old ballot may then start where the two agree, and differ from what the follower executed.
   - **What it writes:** one row, the frame as received. If the frame ends within the log, the log stays as it is.
   - **What it acknowledges:** the frame's end, once that is durable. One acknowledgement covers all before it.
4. **The tail after a frame.** If the frame agrees with the tail, the follower drops from the tail what the frame covers. The row then names the range and carries no payload again. If they disagree, the whole tail goes, and the row carries the frame's payloads and facts.
5. **The fast path.** A follower in the fast set that gets a command from its collector first puts it at the end of its tail. It votes for the digest of its whole log through that command once that is durable. A command is decided fast when the leader's durable log and every other fast-set member's vote have the same digest at its position.
6. **Decided** means that a majority holds the log durably at one ballot, or rule 5. Everything before a decided position is decided with it. The leader counts, and tells the others its frontier as a position and a digest. A voter executes as far as it knows the log to be decided. It takes missing positions from any voter that executed them.

### Taking over

7. **A promise carries a report:** the label, the accepted log's end and digest, and the tail's digests. A voter reports after all it wrote before is durable. It votes at no lower ballot again.
8. **A candidate selects** from a majority's reports:
   1. it takes the newest label among them;
   2. it takes the longest accepted log at that label;
   3. if a reporter at that label, in that ballot's fast set, holds a log that starts with that one and goes on in its tail, it takes that reporter's whole log.
9. **The candidate binds** the selection as its ballot's Sync once it holds every byte of it, durably, then leads. A reporter in its majority holds each byte, since a voter acknowledges only what it has. If one of them is lost first, nothing was bound, and it selects again from the reports it can still use. It gives up if it knows of a decision that the selection lacks: a majority has then gone on without it.
10. **A follower installs a Sync whole.** Its log becomes the Sync's, its label the ballot, and its tail goes, in one durable step, and only with every byte in hand. Until then it keeps its old label and does not vote. What it knows to be decided stays, even past the Sync's end.
11. **After a restart** a voter holds what its journal has. It leads nothing and campaigns only at a new ballot. Its executed state may be ahead of its journal, since a leader can learn of a majority without its own disk (rule 6). What it executed is decided, so its log then goes as far as that: it writes those positions to its journal before it promises, votes or reports.

### Reads

12. **A read** at the leader notes where the leader's log ends. It is answered once a majority has confirmed the ballot after the read came, and the leader has executed that far. This is today's rule. It covers all that was decided before the read came, whoever counted the votes: the leader, a follower, or a collector that answered a client.

## 4. Why it holds

**The one invariant.** Say that a ballot *may still decide* a log if the votes already cast there, with those that voters may still cast, are enough. Voting never adds to this, and promising a higher ballot takes from it. The invariant is that a ballot's Sync starts with everything that any lower ballot may still decide, unless a majority has already gone on to a higher ballot.

**Why a selection keeps it** (`takeover::lemma_selects`). Let `s` be the newest label among a majority's reports.
- **Ballots between `s` and the candidate's:** no reporter voted there, and none ever will. Nothing can be decided there.
- **Ballot `s`, slow:** some reporter was in the majority, so its accepted log has the decision. All accepted logs at `s` are starts of one leader's log, so the longest has it too.
- **Ballot `s`, fast:** every reporter from the fast set voted for it, so each holds it in its log or tail.
- **Ballots below `s`:** the Sync of `s` has it, and every log at label `s` starts with that Sync.

**Review's case on [#276](https://github.com/tuplesky/tuplesky/pull/276#issuecomment-6858204830)** is why the label comes first and the length second. A deposed leader's undecided frames can sit at positions where a later ballot decided a command fast. Its label is older, so its frames are not looked at. The model fails with either simpler rule: the longest log whatever its label, or the newest entry position by position.

**Late candidates.** A candidate can bind after a majority went on to a higher ballot. A reporter may by then hold what that ballot decided, under its own older label. The proof claims nothing of such a selection and needs nothing, because that majority will never install it. In every bound of the model, even these Syncs have all that was decided below them.

## 5. Evidence

**The proof** is `crates/coord-consensus/src/frame_log`, about 2,400 lines, and CI runs it. Today's protocol takes 12,100 (`system`), which also cover a voter whose memory is ahead of its journal, and clients' histories. It shows, for any run:
- all that is decided, at any time and ballot, is one log (`theorem_one_log`), and every voter executes starts of it (`theorem_one_order_ever`);
- no command stands at two positions, under the same admission facts or others (`theorem_once`);
- a read misses nothing decided before it came, by whoever's count, and nothing executed before it came, though every voter that did has restarted since and forgotten it (`theorem_read`);
- the steps are possible: one run decides a command fast, loses its leader and decides the command again at the same position (`witness_takeover`). In another, two voters hold one command as two admissions, and neither is decided until the next leader picks one (`witness_two_admissions`).

**The model** is [`spec/tla/FrameLog.tla`](../spec/tla/FrameLog.tla). A run that holds has searched every state its constants allow, with no bound on depth. It also checks what the proof does not: from any state, any majority can elect a leader from its own reports, so no loss of a minority blocks a domain for good. Runs and times are in [its README](../spec/tla/README.md).

**Rules broken one at a time.** 22 mutants of the proof and 14 runs of the model must fail in CI. Rules 5, 6 and 9 have none of their own yet:

| Rule | Broken how | Proof | Model |
|---|---|---|---|
| 1 | A leader proposes a command its log has; or has under other admission facts | yes | |
| 2 | The leader's vote leaves before its journal has the frame | yes | yes |
| 3 | A follower takes a frame that does not follow what it holds, though the two agree where the frame starts | yes | yes |
| 4 | A tail is kept past a disagreement | yes | |
| 7 | A vote after a higher promise | yes | yes |
| 7 | A report before its writes are durable; a deposed leader goes on | yes | |
| 8 | The longest log, whatever its label | yes | yes |
| 8 | The newest entry, position by position; a log labelled with the ballot that first proposed it | | yes |
| 8 | Any log of the newest label; fewer reports than a majority | yes | |
| 8 | The tails are left out | yes | yes |
| 8 | A tail from outside the fast set; a tail off the accepted log | yes | |
| 10 | Frames kept past the Sync; the label before the bytes | yes | yes |
| 10 | A Sync installed over executed commands that it lacks | yes | |
| 11 | A restarted leader goes on | yes | yes |
| 11 | A restarted voter's log stops short of what it executed | yes | |
| 12 | No majority behind the read; too low a position | yes | yes |
| 12 | A confirmation from before the read | yes | |
| 12 | A read waits for the leader's commit alone, while followers count votes themselves; or a collector does and answers ([Section 8](#8-phases)) | | yes |

**What neither covers yet:** the first frame ballot ([Section 7](#7-starting-it-in-a-running-domain)), dropping the log's old part, a change of voters, results and retries, and the code. The simulator, the crash matrix and Jepsen cover code once there is some.

## 6. What it replaces

Within frame ballots, today's recovery rules ([design 4.9](design/tuplesky-design.md#s4-9)) go or shrink:

| Today | With one log |
|---|---|
| Possible-fast rule and its three orders (task-d71, d78, d123, d148) | Rule 8's third clause |
| What a candidate executed is carried, never proposed again (task-d77, d151) | Its position says it is decided |
| The check on links to commands a selection lacks (task-d33, d125) | A log has no gaps |
| Holding a Sync that leaves out something unexecuted (task-d147, d149) | A Sync starts at a position. A voter behind it catches up first |
| Commits merged into a voter's copy of a Sync (task-d80) | Rule 10's last sentence |
| Demoting and releasing records at a marker (task-d11, d24, d178) | The log is replaced whole |
| Deciding a command as nothing when its payload is lost (task-d121) | Only what has its bytes is acknowledged, so nothing decided lacks them at a majority |
| Path logs: setting aside, early synchronizations (task-d34, d67, d68, d150) | Rule 4 |
| A voter behind another that it heard of does not campaign (task-d10) | Not needed for safety. Kept, so that the voter ahead leads |
| No early send to a follower that could count a fast quorum from it (task-d98) | Sent to every follower. A frame is not the leader's vote, and nobody counts it as one |

**Unchanged:** command identity and admission, execution in groups, results kept for the retry window, answers on the leader's release, the relay at load, stores' identities, and stopping a voter that sees a second decision.

**A command sent twice.** The leader does not propose what its log or the retry window has. If a client's retry outlives both, today's rule for a forgotten command answers it.

## 7. Starting it in a running domain

**By ballot, not by position.** A Sync says whether its ballot is by frame or by command, and a ballot is wholly one or the other. A feature, `FrameLog`, needs every configured voter, as others do (task-d99). A leader whose store has it active campaigns once more and leads a frame ballot.

**There is no ordered switch, and none is needed.** Each store turns a feature on at its own time ([design](design/tuplesky-design.md), "No ordered switch"), so a candidate that has not yet done so may come after a frame ballot. The newest label among its majority's reports says what it does:
- **A frame ballot:** it selects by rule 8 and leads a frame ballot itself, active in its store or not. Every voter supports it by then.
- **A per-command ballot:** it selects by today's rules. From a reporter with an older label, it takes as decided:
  - if that label is a per-command ballot, its records at COMMIT, executed or not, as today's source rule takes them (task-d12). The rest of what it reports is proposed again, as now;
  - if that label is a frame ballot, what it executed. No majority installed that ballot, so nothing else in its log was decided there.

So a per-command ballot can only follow a frame ballot that no majority installed. If a majority had, the candidate would have met one of its voters, or a later ballot that did, and led by frame. A ballot that no majority installed decided nothing, so nothing is lost by passing over it.

**The first frame ballot's candidate:**
1. selects by today's rules, since the newest label it reads is a per-command ballot;
2. executes as far as any reporter in its majority had, by catch-up, as now;
3. starts the log there, and lays out after it what of the selection is not executed yet, in the order in which today's takeover proposes it (`takeover::plan`). Positions are today's execution positions.

**The order after the start** follows the dependencies, and is not the selected entries first with the re-proposals after them:
- **Commits that nobody executed** are in it, from any reporter that supplies them. The start covers only what was executed.
- **An entry that depends on a command proposed again comes after that command** (task-d34, the simulator's row 10, seed 58). The other entries come first, in dependency order, then the commands proposed again, each with the entries that wait for it.
- **What the start covers is left out,** and every other command stands once.

**The start's digest** is a hash of the domain and the start's position, and of nothing else. Two candidates that start at one position so give it the same digest, and equal digests after it mean equal logs from there. If they start at different positions, nothing compares the two: digests are compared only within one ballot or one label, and both name one Sync. A Sync names its start, a voter that installs it takes that start with it, and every later frame ballot keeps it.

**A command decided as nothing** (task-d121) takes an execution position today, so it takes a position in the log. It is an entry like another, whose admission is the nothing marker, and voters execute it as a refusal, as now. So positions do not shift. A frame ballot decides no new ones (Section 6).

**A voter that installs it** drops its undecided per-command records in the same durable step. If it is behind the start, it catches up first, as now. If it executed past the start, it keeps what it executed (rule 10) and compares it with the log, position by position, admission digests included. One that differs stops it.
- **That comparison is a check, not what safety rests on.** Today's protocol gives every voter one order, and the first Sync has all of it that was decided. The check finds a damaged store or a bug.
- **So it takes what records there are.** A voter compares the positions whose executed records it still has. One that was restored from a checkpoint, or has trimmed them, skips the rest and counts how many it skipped.

**No way back** once a majority has installed a frame ballot. Until a leader leads one, a domain is untouched.

**What today's rules have to give:** a selection that holds all that a lower ballot may still decide, in one order. The whole-system proof (`system`) shows that today's decisions never conflict. That its selection, laid out as above, has the form rule 8 starts from still has to be proved, and is part of phase F4, with this section's own model.

## 8. Phases

Each has its own changes and notes file. No phase starts paid runs.

| Phase | What | Done when |
|---|---|---|
| **F0** | This document, the model and the proof | The owner accepts it |
| **F1** | The log, the vote count and rule 8 as pure code, proved to do what the model's steps do. No caller | The proof covers each function, and its mutants fail |
| **F2** | Journal and wire kinds, readers only: the frame row, the marker, the report, the frame request. Format version and decoders one release ahead of writers | Old and new builds read each other's stores and streams |
| **F3** | The machine in frame ballots, behind the feature: leader, follower, takeover, catch-up, reads. The simulator starts domains at a frame ballot, and its traces are checked against the model | The simulator's rows and the crash matrix pass at three and five voters |
| **F3 gate** | Milestone 2's runs on the fork | At least half of B3's saving over today, and no p50 rise at 1 and 5 callers. If not, stop and report |
| **F4** | The first frame ballot with its model and proof, mixed versions, and a voter that joins across it | The layout's own cases pass: with an executed start, a commit nobody executed, and an entry E that depends on a command D proposed again, the log goes on with the commit, D and E in dependency order, each once. Jepsen, LazyFS and the activation under load pass |
| **F5** | Storage: executed history cut from frames, checkpoints, reinstall. A change of voters | A domain can trim, reinstall and change voters in frame ballots |
| **F6** | Milestone 2's full reading, on two CPU models, then the feature on by default for new domains | The milestone's target |

**Until F5,** a domain in frame ballots refuses a change of voters, and the feature is for tests only.

**Against Section 10.7's steps:**
- **Gone:** the dark run that wrote both kinds of record and compared two selections at each Sync, the boundary at a position with its flag on every frame, frames held by name without their bytes, and reports of both kinds. The proof takes the comparison's place, once F1 ties the code to it.
- **Kept:** readers before writers, dark until the feature, and a measured gate before the expensive part.
- **Added:** changing voters and trimming are named as work.

**Likely gains to measure in F3, not counted above:**
- **A slow leader disk hurts less.** Rule 6 lets a majority without the leader's own disk decide. Today a stalled leader disk stops every write (task-d98's hold). Rule 11 is the price: the projection may then be durable ahead of the journal, so a restart has to write the log up to it first. F3's crash matrix needs a crash at each point between the two.
- **Reads that do not wait for writes in flight.** A read may wait for what the leader has committed, and its Sync's end at least, and not for its whole log, but only if nobody acts on a decision before the leader has learned it. Followers must learn only from the leader, and a collector must answer only on the leader's release. On `main` a collector does: a release follows the leader's learning, a speculative one also waits for it, and answering on a collector's own count (task-d64) is not built. So this gain and task-d64 rule each other out. Followers do but for one: at three voters, the fast-set follower counts a fast decision itself (task-d98). In frame ballots it must not. The model checks the rule, and finds a stale read where a follower or a collector counts for itself. It has to be proved before it is used.

## 9. Decisions for the owner

1. **Replace, or put beside.** Accept one log with its own recovery in place of Section 10.3's per-command rules with frames beside them. *Recommended.* It is less to build and far less to argue. What it gives up is Section 10.7's step of running both selections side by side in tests before one decides. Section 10.6's 10 to 14 weeks was for that plan and is not re-estimated here: F1 will show how fast the code follows the proof.
2. **The fixed fast set only.** Frame ballots support C2, today's only configured choice. With C1 (any three quarters), rule 8's third clause needs a count of agreeing reporters. *Recommended:* leave C1 out.
3. **Go to F1.** It is pure code with proofs, with no format, wire or behaviour change, so it can be dropped without a trace.
