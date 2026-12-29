# TupleSky beta task plan

The 49 open tasks, split out of the [task plan](design/tuplesky-prs-plan.md) on 2026-12-29. That page has the index, the release gates and how to use the plan. Finished tasks are in the [alpha archive](archive/tuplesky-alpha-prs-plan.md).

| Section | Tasks | Tracked in |
|---|---|---|
| [For beta](#for-beta) | The rest of task-d143, and milestone 2 | [#427](https://github.com/tuplesky/tuplesky/issues/427), [#481](https://github.com/tuplesky/tuplesky/issues/481) |
| [Not scheduled](#not-scheduled) | Seven tasks on the single domain that nobody has placed before or after beta | Here only |
| [After beta: voter replacement and held items](#after-beta-voter-replacement-and-held-items) | Replacing a voter, trimming history, and the rest of protocol state in the journal | [#480](https://github.com/tuplesky/tuplesky/issues/480) |
| [After beta: multi-domain nodes](#after-beta-multi-domain-nodes) | One node process that hosts many domains (design Section 3.4) | Here only |
| [After beta: production](#after-beta-production) | Observers, regional membership, qualification and packaging | Gates G5 and G6 |

[Left over from finished tasks](#left-over-from-finished-tasks) lists the small items that archived entries still owe.

## For beta

- **Milestone 2** ([#481](https://github.com/tuplesky/tuplesky/issues/481)): match TLS etcd with the clients off the servers' CPUs. Its first step, [task-d174](design/tuplesky-prs-plan.md#task-d174), is finished. Its next specifications go in this section as their pull requests land.
- **task-d143:** the tests of single modules are out (#475). The weekly simulator sweep is what is left.

<a id="task-d143"></a>
### task-d143: Retire safety tests property by property

**Prerequisites:** task-d33, task-d132, task-d142.  
**Design:** None.

**Implement:** From TIP-0002 §6.5 (#382). A table maps each candidate test to the theorem that covers it (S1 to S9), that theorem's premises, the integration checks that remain, and a guard-removal control that fails the proof. A test leaves only through that table, and only after task-d140's and task-d142's proofs have run beside the weekly sweep for one full release.
- **Never retired:** progress and liveness tests (the capped-`Sync` test, oracles 5 and 6), budgets, `differential.rs`, `model.rs`'s scenarios, and `negative_controls.sh`'s `CASES`, where a check refuses a removal. A `rule × fence` smoke matrix also stays: catch-up, rows 1 to 24 and the `seeds.json` seeds, with counters showing that faults and healing fired.

**Acceptance:** The table, the release's side-by-side record, and a mutation control for each removal. Any claim about CI time is measured on matched runs.

**Review boundary:** Tests and CI. No change to code.

**Part 1: the tests of one module.** The table is [`proofs/retired.toml`](../proofs/retired.toml), and the proof job checks it. 62 tests are out: of the outbox, the journal's head and frontiers, ballots and seals, floors, handoffs, paths and the command table, the ledger, and a selection. The rows of a proposal, a seal and a Sync, which only candidates decoded, have a round-trip test of their own.
- **How they were chosen:** each of about 3,500 small changes to the code was run against the 265 candidates of the December estimate and against every other test. A test left if Verus rejects each change that only the candidates noticed, or a test that stays notices it.
- **Side by side:** v0.1.0-alpha.2 is the release. task-d140's and task-d142's proofs were on main by December 26. The weekly sweep ran beside them on December 27 (run 52101487488) with task-d121's rule off, and passed. The sweep with the rule on had not run beside them yet, so no simulator run is retired in this part.
- **What stays:** the other 203 candidates. 163 of them drive a whole follower or leader. The proofs cover what those machines call and a model of the system, not that the machines take the model's steps (`proofs/README.md`, "What is proved of the whole system"), so no theorem covers such a test, and these tests are the integration checks that the table's premises rest on. 61 of the 203 are the only test to notice some change that Verus accepts or does not read.
- **Next:** the simulator's weekly sweep, once the sweep with the rule on has run beside the proofs too.

## Not scheduled

- **task-d65:** the decision is made and the conservative key stays. What is open is the design step for a finer conflict model, a WAN item.
- **task-d118:** needed before any release that promises a rolling upgrade across #294.
- **task-d56:** a prerequisite of task-64.

<a id="task-d13"></a>
### task-d13: Keep a diverged node stopped across a restart

**Prerequisites:** task-d17.  
**Design:** Sections 4.7, 5.4, 17.6.

**Implement:** A node that stops on `release-record-mismatch` has executed the domain's commands in another order than the leader, and its store holds a history the domain did not decide. The stop ends the process and nothing more, so a restarted node serves again from that store. Write a durable stop marker with the stop, naming the command and the ballot, and refuse to start while it is there, until an operator clears it. A diverged node is not brought back by catch-up, which adds to a history and cannot undo one: it is rebuilt by replacement through membership (Section 5.4, task-d41).

**Acceptance:** A node stopped on a mismatch refuses to start, saying why and naming the command; it starts after the marker is cleared, and a node replaced through membership starts without it.

**Review boundary:** The marker, its check at start and its clearing. Planned only; no change to how divergence is detected.

<a id="task-d56"></a>
### task-d56: Keep a restarted voter from stalling the domain

**Prerequisites:** task-31, task-d01, task-d08, task-d10.  
**Design:** Sections 4.9, 11.3 (unchanged).

**Implement:** In task-j06's replay faults run, one follower's restart stopped the whole domain for about 27 s, while the other three voters were a healthy majority. The leader's control lane to the restarting voter filled (`QueueFull { lane: Control }` three times, after 355 to 412 frames) and the connection was cut. The restarted voter, unable to reach the leader, campaigned with "no leader" and took ballot 3. The leader then followed it and caught up from a peer's executed history. `QueueFull` lines appear in the strict faults runs too (21 and 23 against 55 here), so the profile did not cause this.

- **What catch-up serves stays off the control lane to a voter far behind.** What filled the lane were the positions above what the voter had reported executed and below the leader's, which is the range task-d08's catch-up serves. For a voter in that state, proposals, re-sends and commit frontiers in that range are dropped, not queued, and catch-up brings it up. A full control lane is then never what cuts a voter.
- **Only a voter far behind is exempted.** A follower a few proposals behind is still in the quorum, and at three voters it may be the only other member, so dropping its proposals would stall the domain. The exemption holds only for a voter that has asked for catch-up, or whose reported executed position is more than one catch-up window (task-d25's 64 commands) behind the leader's. It never holds while the leader cannot form a quorum without that voter.
- **A restarted voter does not take the ballot from a live leader.** Before it campaigns, it holds while any peer reports a leader of its ballot or later that is reaching a majority. This is a pre-vote in effect: a peer answers a campaign it could not join without promising anything. A voter that hears no leader from a majority campaigns as before.
- **Open design question: a voter that heals behind campaigns first, and wins (review's reproduction on #98's takeover gap).** A voter cut off long enough has its election timer run out. When it heals just after the leader is lost, it campaigns at once, ahead of the voters that were level and would have led with nothing to fetch. It wins while it is within the table-capacity window task-d01's refusal allows, and then fetches every payload it lacks before it can bind. Review's runs (five voters, `strict` on tmpfs, 30 callers at about 200 commands a second; a follower paused N s before the leader is killed and resumed 4 s after): with the paused voter losing, a follower executes again 7.1 to 8.1 s after the kill. Paused 2 s before, it wins 409 to 495 commands behind and executes again at 13.1 to 14.1 s. Paused 4 s before, it wins 836 behind and executes again at 18.1 s. The fetch's per-frame cost is fixed separately (the takeover-gap PR); what remains is the fetch itself and the leader it puts in place. Two ways, neither chosen:
  - **A pre-vote that a voter behind the others' frontier loses.** A peer answers a pre-vote with its executed position, without promising, and a candidate that a majority reports ahead of it by more than a small margin (one catch-up window, say) does not campaign. That is task-d01's refusal with a margin far below the table capacity, asked before the ballot rises, so a lost pre-vote costs no ballot.
  - **A short deferral after a heal.** A voter that has just regained a majority waits a fraction of an election timeout before it campaigns, so a level voter's timer fires first. That is cheaper, but it only biases the race; it rules nothing out.

**Acceptance:**
- A three- and five-voter in-process test kills and restarts one follower under load, the leader's control lane to it sized to fill. No other voter's callers go more than one election timeout unanswered, and no ballot changes. Without the change, the same test shows the lane filling and a ballot change (negative control).
- At three voters under load, a follower a few proposals behind keeps receiving every proposal and the domain keeps serving; only one that has asked for catch-up or is more than a catch-up window behind is exempted, and never the only other member of the leader's quorum.
- A restarted voter cut off from the leader alone does not change the ballot while a majority still hears the leader. One cut off from a majority still campaigns.
- In the Jepsen faults run, no restart of a single follower is followed by more than one election timeout with nothing served.

**Review boundary:** What the leader queues for a voter that is behind, and when a restarted voter campaigns. No change to what a ballot decides, to recovery selection or to the catch-up protocol.

<a id="task-d57"></a>
### task-d57: Bound a read's index by what the confirming voters had voted

**Prerequisites:** task-d50.  
**Design:** Sections 2.2, 4.5, 6.3 (amended in this task's first PR).

**Implement:** task-d50's read index is the leader's next sequence number when the read arrives, and the read waits until every proposal below it has executed. Under load that is every proposal in flight. In task-j06's runs the read's index wait was 23.2 of its 35.0 ms, both counted from arrival, so 20.0 ms of it after the round confirmed, and a read cost what a write costs (p50 27 against 24 ms) where etcd's read is under its write (7 against 9). Reads are 64% of the Jepsen workload.

- **Why not the commit frontier.** The leader cannot see every completion. A fast-path one is collected from a fast quorum's votes by the client's collector. A slow-path one the collector may learn from a slow quorum's acknowledgements before the leader does (learning is all-to-all, task-d09). So a read indexed at the leader's commit frontier, even with every command still inside its fast window added, could miss a write already answered to a client. Ruling that out needs a time bound, which the design does not assume.
- **Why not the read's keys.** Every command conflicts with every other in a domain (Section 2.2), and a read returns the domain's revision, so a write to another key answered before the read arrived still bounds what the read must return.
- **What the confirmation round can carry.** Each follower's answer to the round carries the highest sequence number of this ballot it has voted on, fast or slow, when it answers. A write answered to a client before the read arrived was voted by a quorum before then, and the round starts after the read arrives. Every quorum that answers holds at least `f` followers besides the leader, so any `f + 1` followers include one that voted the write before it confirmed. Once `f + 1` followers have confirmed, the read's index is the highest number they reported plus one. It is never below this ballot's first proposal and never above the leader's next sequence number. With fewer, the index is task-d50's.
- **First, the reading that sizes it.** The read waits reported so far are cumulative from arrival: the wait after confirmation is the index wait less the confirmation wait, and the wait after the index the total less the index (task-d62). The reading reports all three, with the reads held behind their snapshot beside them. On the runner with task-d58 the third was 5.3 to 8.3 ms of every read, with 1.07 to 1.21 holds per read served: the projection's commit trailing execution, which this task does not touch and task-d52's lag does. At each read's arrival, the leader records its next sequence number less each of three positions: its executed frontier, its commit frontier, and the highest sequence it has seen a follower vote. The averages go into `cost.reads`. This lands, and runs on the Jepsen runner, before the design amendment is written.
- **What it buys.** The rule removes from the index only proposals that none of the `f + 1` fastest followers had voted when they answered the round: the sync-and-wire window, a few ms if the reading says so. If most of the 23.2 ms is proposals already voted and waiting to execute, the read's lever is the apply lag (task-d52), not the index, and the reading says that instead. At three voters, a proposal one follower has voted on is already decided with the leader's acceptance, so the read waits for an acknowledgement's transit and the apply, not a proposal's whole round.
- **The leader's own acceptance is no evidence here.** It is in every quorum, so it would put every proposal in the index. The bound is from followers only, and a round with `f` followers is not enough.
- **Once the index is short, the round is on the read's path.** task-d58 keeps one confirmation round in flight per ballot, so a read that arrives just after a round starts waits for that round and then its own: up to one round's confirmation time more. Under task-d50's index that wait hides under the index wait (4.6 to 6.3 ms of confirmation, the total unchanged). Once this task shortens the index wait it may not, so the reading counts the confirmation wait apart, and a confirmation wait that grows as the index wait shrinks is task-d58's rule, not the barrier failing.

**Acceptance:**
- The first step's reading is reported for a six-node run on the Jepsen runner, and the gate below is set from it: if the sync-and-wire window is most of the index wait, the leader's read wait (`waited_index_ms` over `served`) falls by at least half and the read p50 is below the write p50; if it is not, the task stops at the reading and the read's wait moves to task-d52's apply lag.
- A linearizability check of a register history through every frontend (`coord-register`, `scripts/bench/register-faults.sh`) finds no violation under a leader kill, a leader pause and a leader partition. A build that takes the bound from `f` followers instead of `f + 1` fails a schedule built for it (negative control), as does one that counts the leader's acceptance.
- task-d30's simulator runs the read barrier under its protocol oracle with reads interleaved, and finds no read below a write answered before it.
- The design amendment states the rule and the argument above, and why a commit-frontier index and a key-restricted one are not safe.

**Review boundary:** What the confirmation round carries and how the read's index is taken from it. No change to execution order, to when a round confirms, or to what a read may observe.

<a id="task-d64"></a>
### task-d64: Design collector-side early completion

**Prerequisites:** task-d63.  
**Design:** Sections 4, 6.4 (amended by this task).

**Implement:** The reference's client completes on an early, result-bearing reply plus enough acknowledgements, without waiting for the leader to learn. TupleSky's `LeaderReply` carries ordering evidence, not a result, and the collector requires its own learning predicate and the leader's release. A collector that completes early needs a tentative result bound to its order and prefix, and a predicate proving its whole ordering basis, predecessor effects, authorization and session state included. A tentative result is never a `ReleasedResult`, and a checksum is not the evidence. This task writes the design amendment and its bounded model first.

**Acceptance:** The amendment, and a model that finds no completion recovery could contradict: evidence reaching the collector before the leader learns, a missing predecessor's evidence, a ballot change, and a crash after the answer and before the application.

**Review boundary:** Design and model. Nothing is exposed until recovery keeps every outcome answered this way.

<a id="task-d65"></a>
### task-d65: Decide the conflict model

**Prerequisites:** task-d62.  
**Design:** Section 2.2 (amended by this task, if it changes).

**Implement:** Every ordered command is initialized with the one `CONSERVATIVE_KEY`, so writes to unrelated keys share one dependency and path history, and an unrelated reordering or an unresolved predecessor holds up the rest. The reference tracks keys apart. Replacing the key with the user's is not a patch: transactions, ranges, leases, policy and session state, revisions, watches and recovery all depend on the total order. With task-d62's fast-path reasons, either keep the total order and cut its cost explicitly, or write and prove a finer model. The counterexamples behind direct-dependency equality and `reordered` (task-d34) stay as tests for whichever invariant replaces them.

- **The decision, recorded** (#98). task-d65's key sweep on the runner (append, 30 clients, `key-count` 3 to 100, exponential keys then uniform) left the leader's fast share flat at 1 to 2% while `guard-failed` fell from 63% to 23%, and task-d67's code left it there: 1.6% at 3 uniform keys and 1.65% at 100. The planner sees the keys and the chain does not. Every command carries the one conservative key, so a fast decision needs each fast-set follower to have pre-accepted every earlier command in the leader's order, and thirty clients from five origins is Section 2.2's fifty-caller case (2%). This confirms Section 2.2's decision: the conservative key stays, and the fast path is not where the runner's time goes (task-d72); one hop it saves is a container round trip, about 0.1 ms.
- **The finer predicate stays this task's design step**, the WAN item, after task-d63's build and task-d66's job. A fast decision would then fix a command's per-key predecessors instead of its place in one chain, so revision assignment (deterministic application in the total order) and recovery need an order every voter computes alike from per-key dependencies, and ranges, watches, leases and policy still conflict with everything. The consensus layer is already per key (paths per key, multi-key conflicts in recovery), so the cost is the model and its proof, with the simulator's 1,000-seed sweeps as the harness, not the code.

**Acceptance:** A decision recorded with task-d62's numbers. If the model changes, its design amendment and bounded model land before any code, with recovery and retirement tests.

**Review boundary:** A decision and, if any, a design. No code in this task.

<a id="task-d76"></a>
### task-d76: Choose a whole fast set after a failure

**Prerequisites:** task-d31, task-d68.  
**Design:** Sections 4.2 and 4.9 (amended by this task); Section 11.7's mixed-version gate.

**Implement:** On the Jepsen runner, in a run whose every kill was at the leader (#98), four of five new leaders ran at 81 to 87% fast. The fifth, n5 in ballot 2, ran at 5.7%. `c2_default` is the leader and the next ⌊N/2⌋ voters in identity order, wrapping, so n5's set was {n5, n1, n2}, and n2, the leader just killed, was down for all but the last 8 s of n5's term. A C2 fast decision needs every member of the set, so a dead member is no fast decision for the term, and at five voters a kill lands in the next leader's set about one time in two. The candidate knows who promised in its campaign.
- **The choice:** a candidate chooses its C2 set among the voters that promised. That holds at every size that can elect: at three voters, the leader and the other promiser; at five, the leader and two of its promisers. A leader whose member dies later re-chooses by the mechanism Section 4.2 already names, a higher ballot with itself as leader. A set is never re-chosen within a ballot, which Section 4.2 forbids.
- **The record exists; its carriage does not.** The signed ballot record, `BallotConfigurationV1.fast_set` with a majority's promises over the ballot message, already names a fast set, and `coord-membership` turns it into a C2 configuration. But nothing on the consensus wire carries it. Every production path builds `c2_default` locally: a follower builds it when it adopts a ballot, and that is the only source configuration recovery is given (task-d31's `select_from`, `Campaign::knowing`). A candidate that never adopted the source ballot supplies none, and recovery builds `c2_default` for it. `SyncDecision` carries no fast set.
- **First, the design step.** It says:
  - how the ballot record reaches the followers, and the mixed-version gate (Section 11.7) that a new field on the Sync, or a new message, costs: the cost that kept the member's positions out of task-d71's report;
  - what replaces recovery's rule that a ballot whose configuration is not known ran under the default. Once a chosen set can exist, a candidate that never adopted the source ballot cannot assume the default. So the set is durable at every voter that adopted the ballot and readable from its report, or the campaign refuses until a reporter that held it answers;
  - why recovery stays sound with it.

**Acceptance:** The design step before code. The protocol simulator, every row at 1,000 seeds per row and size, with catch-up and without. On the runner, a run with every kill at the leader: each new leader's fast share near the others', whichever voter was killed.

**Review boundary:** How a ballot's fast set is chosen and carried. No change to the fast and slow quorum sizes or to the learning predicate.

<a id="task-d118"></a>
### task-d118: Switch a replicated limit at a position in the command order

**Prerequisites:** task-d99.  
**Design:** Section 13, amended by this task.

**Why.** #294 lowers `max_lease_bytes` from 7 MiB to 3 MiB, so a lease at its quota revokes and expires in one journal record and within a view's budget. The quota is a replicated limit: every voter's planner refuses an attachment past it, and the refusal is a result. In a domain whose voters run builds on both sides of #294, an attachment that takes a lease past 3 MiB is applied at a new revision by an older voter and refused with `ErrLeaseQuota` by a newer one, and from then on the two hold different revisions (Codex on #294, r4574125851: three attachments of a 1-byte key and 1 MiB value cost 3,147,285 bytes). task-d99's activation doesn't close this. It is a peer exchange outside the command order (`Node::activate_feature`), so voters learn it at different positions, and a planner rule it switched would diverge the same way.

**The release condition, until this task is built.** One build per domain across #294: every voter of a domain runs a build from before it, or every voter one from after it, never a mix. A release that crosses #294 and promises a rolling upgrade needs this task first. No release is tagged, so no older build is in the field.

**What it builds:**
- **A feature, with its prepare marker,** as task-d99's are: the lease quota at 3 MiB.
- **A service command, proposed once the feature is active,** that sets a state row naming the limits in force. Every voter applies it at the same position, as any committed command. A voter can decode it, since activation needed every voter's support.
- **The planner reads the limits from that row,** not from `PlanLimits::default()`: 7 MiB before the command's position and 3 MiB after it, at every voter alike. A replay reaches the same switch at the same position.
- **Leases already past 3 MiB at the switch** keep their attachments and take no more. Their revoke and expiry stay refused as `TooManyEvents` while their batch is past a record (#294), and a client can delete keys to shrink one, then revoke it.
- **The next replicated limit** a release changes goes through the same row.

**Acceptance.**
- A domain of mixed builds (older and newer voters) that attaches past 3 MiB before the switch lands the same results and digests at every voter.
- After the switch, every voter refuses the attachment at the same position, and a voter restarted from its journal replays to the same refusal.
- A negative control that reads the default limits instead of the row diverges in the mixed domain.

**Review boundary:** the switch of one replicated limit at a committed position. No change to the lease quota's value, the journal's records or the wire beyond the service command.

## After beta: voter replacement and held items

The owner put voter replacement outside beta on 2026-12-27, and holds task-d117's step 4 ([#480](https://github.com/tuplesky/tuplesky/issues/480)). What is already on `main`:

- **task-d117:** steps 1 to 3. Step 4, executed history in segments, is held.
- **task-d115:** the design step, [the batching rule](design/tuplesky-batching-rule.md). The frame decision waits for task-d117's step 4, and option 3 and the leader log wait for the owner.
- **task-d27:** the forgetting floor is agreed in `coordd`, off by default. The trim waits for task-d32 and task-d41, and takes in task-d131.

<a id="task-d117"></a>
### task-d117: Keep protocol state in the journal only

**Prerequisites:** task-j05, task-j06, task-d113, task-d115.  
**Design:** Section 17.17, with Sections 17.1, 17.3.4 and 17.16 amended by each code step as it lands.

Proposal 2 of [the batching rule](design/tuplesky-batching-rule.md#41-proposal-2-protocol-state-in-the-journal-only-lever-7) (the lead's order on #185). The audit counted about 14 rows a command at a follower; about 11.8 of them are copies of what the journal holds: protocol rows, payloads, retry rows and executed history, and a meta row a command.

**The design step (this task's first PR, docs only)** is Section 17.17. What it settles:
- **Where each collection goes.** Live protocol state to a recovery map in memory, kept by the store's lowering and carried by the local image. The retry window to memory, versioned for views, with each retained result's request beside it. Executed history to an in-memory buffer, then to immutable segments of `FLOOR_INTERVAL` positions written off the loop. `meta_v1` once a commit.
- **What each reader reads instead,** with its cost and bound: boot, catch-up served, a campaign's report and its executed rows, resolve, settlement, planning, a divergence stop, trim and its fence, and both images.
- **Journal retention still ends at the published image.** No reader of history reads the journal.
- **Boot replays `(C, J]` into memory** under both profiles: the tail since the last published image, which a publication due every 65,536 records by default keeps near that length under either (inferred 0.2 to 0.4 s; the largest observed on the runner under `strict` was 0.66 s, task-d51). It is not a hard bound: replay's 30 s minimum can hold a publication past it, and a failed one leaves the previous image in force until its retry.
- **The store and image formats,** raised by each step, and the conversion, a release condition that isn't built.
- **The crash matrix and fault runs** each step re-earns.
- **Not taken:** history from the journal by position (retention would follow the slowest voter, and boot reads every retained record), one history row a commit in the projection, and history in memory.

**The code, in four steps, one PR each:**
1. **`meta_v1` once a commit.** No format change. Built: `Lowered::keep` writes each `meta_v1` key once a commit, with its last value.
2. **Live protocol state in the recovery map,** the image's recovery section and the recovery replay. Node-private only. It waits for task-j05's composed matrix (#212) on the carry.
3. **The retry window in memory,** with the request beside each result. It changes `retry_v1` in the common hash and both images.
4. **Executed history in segments,** with the history digest in the floor's root in place of `payload_v1` and `execution_v1`.

**Size** (Section 17.17, point 9, on the batching rule's terms): net about −155 to −165 µs a command over five voters, −0.10 to −0.11 ms an operation locally and −0.14 to −0.15 on the 7763. By step: −0.007, −0.032 to −0.039, −0.033 and −0.028 locally. Every figure is from row counts and the materializer's profile shares, not a pair.

**What it supersedes:** task-d103's proposal row, task-d104's retry rows (its rules apply to the window in memory), lever 6's part 2, and task-d113's keying by order for the rows that leave. task-d113's intake keys and its index stay, in memory.

**Acceptance.**
- **The design step** reviewed against the readers it names. Every reader of the collections that leave is in Section 17.17's table.
- **Each code step:**
  - its pair, local and on the runner: the counting build's bytes by table and the materializer's µs a command at each voter, against its row in point 9;
  - the crash cuts of point 8 at every cut under `strict` and `replay`, with the negative control;
  - the tests point 8 lists, rewritten to the same claim;
  - the boot line's new phases at 10⁵ and 10⁶ commands;
  - the fault runs point 8 lists, on the runner (testing's).
- **A release condition,** carried like task-d113's: the first release that promises an upgrade in place needs the conversion built.

**Review boundary:** Where the projection keeps protocol, retry and executed-history state, and what boot, donors, campaigns, resolve and the images read instead. No change to the journal's records, the wire, the protocol, what a vote rests on or what is released. The store and both images change format under raised versions, and a domain runs one layout.

<a id="task-d115"></a>
### task-d115: Hold the single domain to the batching rule

**Prerequisites:** task-d72, task-d84.  
**Design:** Sections 4.3, 17.3 and 17.4, through [the batching rule](design/tuplesky-batching-rule.md).

From the owner's rule, given on #185 by the lead: "Journal and store are for recovery. Storing command state individually, paying a storage round trip per command, is not batching. Batching for storage is one storage round trip per batch. Same for networking: one syscall per batch instead of one per command."

**This task is the design step, docs only.** [The batching rule](design/tuplesky-batching-rule.md) holds:
- **The audit** against the rule, a turn at a time, by role ([6835865051](https://github.com/tuplesky/tuplesky/pull/185#issuecomment-6835865051)).
- **The rows a commit writes, by collection.** About 14 a command at a follower, 2 of them application rows.
- **The cost model:** per command and per turn, by part, with each step's prediction at 4, 8 and 16 commands a turn.
- **Five proposals under the rule:**
  - protocol state in the journal only (lever 7, which leads);
  - execution from memory with the store written behind;
  - one journal record a turn;
  - the peer plane;
  - the client plane.
- **Levers 1 and 2 and the leader-log end state:** what the single domain gives up there, the fault model, and what can be built without deciding.

**What follows it.**
- **Each proposal is its own task, with its own design step where it changes recovery.** Proposal 2 changes boot, catch-up, a campaign after a restart, and the answers from the record.
- **Levers 4, 8, 5 and 6 go ahead as PRs, in that order.**
  - Lever 8 carries the fix for task-d97's run-queue sample, which is 35 of the leader loop's 55 syscalls a turn.
  - Lever 5 is reshaped into proposal 1's first step: one read view a turn.
- **Option 3 and the leader log wait for the owner,** with the document's Sections 6.2 and 6.3.
- **The frame decision's step-4 go/no-go also opens TIP-0002's machine proofs** (task-d139, #382). The command table's proofs started before it (the owner's choice, Dec 23). Until then the proofs take the per-command protocol as their reference. If step 5 goes ahead, task-d139 adds a refinement for the frames' flagged suffix.

**Acceptance.**
- **The document is reviewed against the audit and the profiles it cites.**
- **Each code step's acceptance reads its own pair** against the cost model's prediction for that step, locally and on the runner. Every figure in the model but #251's is from counts and profile shares, not measured as a pair.

<a id="task-d27"></a>
### task-d27: Wire quorum-safe forgetting into coordd

**Prerequisites:** task-53, task-j04, task-d08, task-d26.  
**Design:** Sections 5.3, 5.4.

**Implement:** Quorum-safe floors and trim exist as libraries (task-51 to task-53), and `coordd` wires none of them: the payload, executed, dependency and proposal rows, session rows and retry records are never reclaimed, so disk grows with history and recovery reads grow with it. Wire the floor into `coordd`; trim every row below it that no voting, recovery, dependency resolution, execution or deduplication path still needs; reclaim abandoned sessions' rows and retry records by an executed command or under the activated floor, never on a local timer, since both are in the common hash task-d37 scrubs; check disk headroom before publishing a checkpoint. A voter behind the floor, which catch-up can no longer serve, stops with a named reason and waits for task-d32. Trimming stays off by default until task-d32 is in, so no voter is stopped behind a floor that nothing can bring it back from. The trim drops the execution ordinals with the identities (Section 13.1), and an ordinal is `execution_order.len()` at the moment of execution, which `CommandTable::forgotten` (task-d77) reads back as the count of executions past a command; once the trim drops ordinals that length is no count, the next ordinal would collide with a live one and `forgotten` would undercount. Give the ordinal its own counter, kept across the trim (from the review of task-d77).

**Split, from the review of its first PR.** task-d27 lands in three parts, in order. The first agrees a floor and forgets nothing: every voter exports, keeps and promises the shared checkpoint every `FLOOR_INTERVAL` executed positions, and a majority's promises activate it. It rests on work that lands first in its own PR: a third barrier space for the runtime's own batches, an applier that hands on the facts of batches it did not lower (kept only when shared), and the node reconciling them. The first part exports inline, on the serving loop, at O(common state) in reads, memory and written bytes with an fsync per chunk, so it refuses `[floor] enabled = true` at start over a measured cap of common state and stops promising once an image outgrows it; the notes record the measurement and the operator's path when a floor does not reopen. The second part's first item moves the export off the serving loop onto the pinned snapshot task-d37 builds: the snapshot is opened in `Node::execute` at the boundary, the export and the image's write run on a worker within a bound derived from the state size, and the readiness is journaled on the turn the worker reports; the cap then goes. The second part then trims below the activated floor and stops a voter behind it; the third reclaims sessions' rows and retry records. `FLOOR_INTERVAL` is a schema constant until it moves into `policy_v1` with task-d35's report and scrub intervals. The floor stays off by default until its export is off the serving loop.

**What catch-up serves around the floor (seed 73, #185, #307 review).** A catch-up window installs only entries that carry their decided record: it ends before one that comes without it, and the follower asks another donor. Within an epoch every voter that executed a command holds that record in `decided_v1` until a trim deletes it. Nothing deletes one yet: `plan_trim` has no caller, and the store's lowering deletes one only for a dependency delete naming an executed command of its own epoch (`after_execution`), which no path issues (the Sync's release deletes only records undecided here). For a floor F at execution position F, the conditions for wiring the trim:
- **Rows above F stay.** The trim deletes no `decided_v1`, `execution_v1` or `payload_v1` row at a position above F, so a donor serves every command above its floor with its record. Rows at F and below may go: the checkpoint at F holds what they made.
- **An ask whose `after` is below F gets no entries; one whose `after` is F or above is served as now.** A donor never serves an entry below F without its record.
- **The answer names the floor.** An empty page is also what a donor with nothing new sends, and the pacer ends a probe on a round that brings no page (`Pacer`, the `round` branch), so an empty page cannot be the signal. The donor's answer to an ask below F carries F (a field on `CatchUpPage`, under the floor's feature gate), and a voter answered with a floor above its frontier stops asking for pages and stops as this task's Acceptance says, naming F and its frontier.
- **task-d121's rule decides no new nothing above a floor** (Section 4.9, #315 review). The trim drops an executed command's identity with its rows, so above F a missing row is no evidence that a command never executed, and the rule's check that the candidate didn't execute `D` reads it as not executed. Wiring the trim keeps that guard, or replaces it with a floor that keeps the identity of every executed command a retained record names. Whether the candidate's floor alone is enough, or the reporters' floors are needed too, is argued only loosely so far.
- **A voter below F takes the checkpoint, not pages** (task-d32), and until it has, it neither votes nor campaigns. That is the floor's own rule (`recovery_obligation`, task-53), which the machine does not enforce yet; this task's stop enforces it and task-d32 ends it.

**Why a report needs nothing at or below F.** After a trim, a restarted voter restores only the records above F, so "what a voter voted for stays in its report until it has executed it and a table's capacity past it" no longer holds by itself for commands at F and below. It holds while every candidate is at or above F: a candidate chains after what it executed (task-d12, `from_recovered`), so no selection decides a position it executed again, and a command at or below F missing from a report was executed there before everything above F. A candidate below F is the case that breaks it, which is why the stop above must hold before any trim runs.

**The two premises and their exceptions.** A voter that ran a command it holds no decision of would break two premises recovery reads every report on. The simulator's `forget_rows` knob reached both breaks when a window ran such a command with no dependencies of its own (seed 73, and row 3 seed 0 under review's heavier knob). Neither premise is unconditional, and neither exception is a window's:
- **What a voter voted for stays in its report until it is executed and forgotten,** except at a Sync's release (`on_sync`): a vote leaves unexecuted there, and the selection that released it read that very vote.
- **A command missing from a voter's report was executed there before everything the report holds,** except where a voter accepted a Sync entry naming a command it never held (node 1 at seed 147: it refused `9157` under its promise, then installed the Sync's `9d97` at ACCEPT naming it). #305 covers this where another report holds the command. Where none does, the selection is refused as `Behind` (task-d05), and task-d119 brings the command to the voter where it can still vote at that Sync's ballot.

**A restore's boundary is such a floor.** A restored store holds the `execution_v1` and `payload_v1` rows at or below the backup's boundary B and no `decided_v1` row: `decided_v1` is node-private and a shared checkpoint carries only the common collections. So every donor of the successor serves the entries at or below B without their records, and a voter of the successor below B refuses each at the first and never catches up by pages. Every voter of a successor must start at or above B, filled by the restore and not by `init`, until task-d32 can bring one up from the checkpoint. `docs/operations/disaster-recovery.md` (step 5) says to restore every voter of the successor from the same backup, and `one_backup_restores_every_voter_of_a_successor` (the CLI tests) restores all three voters of a successor that way, after which they agree on a new command and each serves the restored state. #313 T10's negative tests are beside it: an `init`ed voter beside two restored ones is refused its campaign as behind; an `init`ed genesis leader, which comes back leading the genesis ballot with no election, leads no restored voter, since a restored store that has promised nothing starts as if it had promised the ballot after the genesis one (`coordd`'s `voter`); and two `init`ed voters beside a restored genesis leader serve nothing. A majority `init`ed with the genesis leader among them is an empty cluster that serves, and nothing tells it apart from one; the release notes say so. A local reinstall (`reinstall_if_invalid`) carries every collection, node-private ones included, so it keeps its decided records.

**Acceptance:** A long run keeps disk bounded by the floor's distance. A voter held down past the floor stops, naming the floor and its own frontier, and serves nothing. A crash at every step of a trim leaves either the old or the new floor, never less. A test trims at a floor F and then asks with `after` below F, at F and above it: below, the answer has no entries and names F, and the asker stops; at and above, every entry comes with its decided record.

**Review boundary:** Floor wiring, trim and reclamation, and, first in their own PR, the runtime barrier space, the applier's delivery of other batches' facts and the node's reconcile. No change to the floor's certificate format.

**Throughput (#98, the #173 carry):** the `service` row lost 17% of its rate over 300 s, and the register runs about 10% over 120 s, in base and head alike. A 900 s `service` run with CPU a command and the appender's and materializer's service time per 30 s reads whether cost a command rises with executed history: the executed-history set, the ordinals and the rows Section 13.1 leaves to this task. If it does, this trim is a throughput item as well as a disk one, and moves ahead of task-d84. R2 (below) found a step, not a slope, so it does not.

**R2, read locally (#174 review; [notes](tuplesky-impl-notes.md#cost-a-command-over-executed-history-r2-for-task-d27)).** Three voters on one host, `replay`, stores on tmpfs, 750,000 operations at 10 callers, about 304,000 commands executed in 400 s. Each voter's CPU a command per 30 s window:
- **The domain loop does not grow with history.** At the leader it is 0.48 to 0.53 ms a command in every full window, first to last, and at the followers 0.39 to 0.44.
- **The process steps up once publications start, and does not slope (#174 review).** The leader's process goes from 1.345 ms a command in the first window to 1.45 to 1.48 in every later full window but the publication's (1.892), and a follower's from 1.151 to 1.27 to 1.31. So the 10 to 14% is the publications starting, the first near the end of the first window, not history slowing the path, which is task-d46's question answered for this run. Each publication's export and write rise roughly in proportion to the journal position it represents: 1.0 to 1.3 s and 0.2 to 0.3 s at 73,000 records, 9.3 to 11.0 s and 6.5 to 8.0 s at 790,000, about 16 to 26 µs a record. The rate held: 24,800 commands in the first window and 24,000 in the last full one.
- **So the batch's lever is the publication's own cost (task-d92), not this trim.** Trimming stays off by default until task-d32 is in, and task-d32 needs task-d41's chain, so the trim cannot be in the batch. It stays the long-run bound: its first reading, when it is built, is the rows the publication exports by kind at two positions, to show how much of an image is rows it reclaims (the payload, executed, dependency and proposal rows) rather than the application's keys.

**The intake index's executed part grows until this trim (#243 review, [6825093758](https://github.com/tuplesky/tuplesky/pull/243#issuecomment-6825093758)).** task-d113 step 2 keeps one entry a command executed (command to position) and nothing removes it before a floor forgets a prefix. Review measured 27.1 bytes an entry with a counting allocator over 10⁵ and 10⁶ entries, so about 27 MB a million commands at each voter. The metrics line reports it as `executed_bytes` at 28 bytes an entry (`EXECUTED_ENTRY_BYTES`). The trim drops the entries below the floor with the rows.

<a id="task-d131"></a>
### task-d131: Drop the execution ordinals of forgotten commands

**Prerequisites:** task-d27.  
**Design:** Section 13.1 (the ordinals), unchanged in meaning.

**Folded into task-d27's trim (Dec 13, the owner's call).** From task-d127's heap profile: `CommandTable::execution_order` keeps one ordinal for every command a replica executed, about 40 bytes an operation for as long as the voter runs. #385 dropped the ordinals of forgotten commands as a prefix in ordinal order, with their own counter. Its simulator sweep passed, and on task-d127's probe the map went from 5 to 7 MiB to 0.3 MiB a voter. Review found three things that keep it out until the floor exists:
- **Recovery can need the order of two commands the candidate forgot.** The selection's possible-fast rule asks `executed_before(A, D)` of commands in the reports (task-d71; `model.rs`'s fixture keeps C when A executed before D and re-proposes it when the order is unknown). A lagging reporter can still name A and a dependency on D after the candidate has forgotten both. The guard in `role.rs` bounds how far the candidate is behind a reporter, not the other way round. With both ordinals pruned the order is gone. The simulator at 100 seeds a row never reached the case, but nothing excludes it.
- **One old live record pins the prune.** An executed record still live when catch-up starts stops the prefix, while catch-up installs each later command beyond capacity and retires it. The map then grows with the commands pulled.
- **A restart allocates for the whole history.** Recovery notes every executed record before retiring them, so the queue's backing allocation is history-sized even after the prune empties it.

task-d27's trim bounds the ordinals with `history` and the rows, below an activated floor that no reporter can be behind, and its stop keeps a voter below the floor out of every report. The ordinals' own counter, which task-d27 already names, is the piece #385 built that the trim reuses.

<a id="task-d32"></a>
### task-d32: Reinstall a voter behind the forgetting floor as a learner

**Prerequisites:** task-50, task-d27, task-d41.  
**Design:** Sections 5.4, 17.6.

**Implement:** Once task-d27 trims below the floor, a voter whose frontier is below it cannot be served by catch-up, which pulls executed history the peers no longer hold. Such a voter is reinstalled as a learner through task-d39's staging and verification, under a prepared transition (task-d42), from a peer's current export at or above the floor, keeping nothing of its old obligations, and rejoins voting only through the path design Section 5.4 names, which is task-d41's replacement, triggered by the floor rather than by a stop.

**Acceptance:** A voter held down past the floor is reinstalled, catches up from the checkpoint and the suffix above it, and its executed rows above the checkpoint equal the leader's. A crash at every step of the reinstall leaves either the old stopped voter or the installed learner. Its old promises and acceptances are never reported. A voter of a restored cluster that started below the restore's boundary, which is a floor of this kind (task-d27), is brought up the same way; until this task is in, every voter of a successor is restored from the same backup (`docs/operations/disaster-recovery.md`, step 5).

**Review boundary:** The reinstall trigger and its wiring to task-50's install. No change to the checkpoint format or to how a learner becomes a voter.

<a id="task-d41"></a>
### task-d41: Replace one voter through the sealed handoff

**Prerequisites:** task-59, task-d13, task-d38, task-d39, task-d40, task-d42, task-d43.  
**Design:** Sections 5.4, 10.3.

**Implement:** A voter whose store is lost, corrupt or diverged cannot restart as itself (Section 5.4), and nothing replaces it today. The coordinator is an operator-run, restartable `coordd` command whose stage comes from durable evidence through task-54's `resume`, with the prepared transition as its authorization. It drives these steps:
1. an operator records the prepared transition (task-d42), naming the voter to replace and its successor incarnation, and the successor is staged (task-d39);
2. once readiness holds (task-d38), the coordinator executes task-d42's point of no return and seals the old configuration;
3. it drives terminal recovery (task-d43), collects the terminal reports and publishes the certificate;
4. it collects the old majority's handoff approvals, has a majority of the successor record its install, and activates;
5. each successor installs the new configuration and applies the epoch-boundary record at P+1, which completes the prepared record (task-d40).

Before step 2 the operator can cancel; after it the transition completes with the healthy majority readiness counted, and a successor that fails later is replaced by the next transition. Write the runbook in `docs/operations`, including the cases where more than f voters are stopped or lost, or voters are in task-d36's undecided state: sealing needs an old majority that agrees, so those cases are disaster recovery (a restore as a new cluster, task-59), not replacement. A node stopped by task-d13, task-d36 or task-d37 is replaced this way, task-d32 reuses the path for a voter behind the forgetting floor, and task-m03 builds on it.

- **The old epoch's commands at a voter of the new one (seed 73, #185).** A catch-up window installs only entries that carry their decided record, and `coordd` serves a record only if its row is of the asker's epoch (`catch_up_entry_at`). So a voter of the successor epoch that lacks some of the old epoch's commands gets no page of them it can install. The handoff keeps one of two conditions. Either every command of epoch E−1 executes before any of epoch E, and a voter of E votes only once it has executed through the seal: the sealed handoff's terminal state at P, applied at P+1 (task-d40). A voter of E that lacks commands of E−1 cannot get them from pages of E, so the task names how it gets through P: it catches up while still in E−1, from a voter synchronized at E−1's ballot, which then has to keep serving until its successors have executed through P; or it installs the terminal checkpoint at P, as a staged successor does (task-d39), keeping nothing of E−1 below P. Or the old epoch's commands are served with their old epoch's records. Then a command of E−1 that a voter of E does not hold was executed before everything it holds of E, which is how recovery's `from_below` arm (task-d33) reads a command missing from a report. Serving one with no record, to be run with no dependencies of its own, breaks that reading: seed 73.
- **Replicated features at the handoff (task-d99, #196 review).** The staged generation gets the voter's own feature rows through `carry_feature_rows`, and selection passes them to `select_installed`, which refuses a staging that lacks them. Read those rows from the active generation only once the feature driver's last batch is durable and materialized: a record installed after they were read would be missed.

**Acceptance:** A stress run and a Jepsen scenario each wipe a voter's store under load and replace it, at three and at five voters, with no anomaly, final reads on every node, and the pause and the write stall across activation measured and reported. The replaced incarnation, restarted on its old store, is refused by every voter. A coordinator killed after each durable step resumes to the same successor, and one killed between the point of no return and the first seal resumes to sealing, never to stable. A successor that never reaches readiness leaves the old configuration serving, and cancelling the prepared transition returns it to stable; a cancellation after the point of no return is refused, and a stale coordinator's seal request for a cancelled transition is refused by every voter. With more than f voters stopped, or voters undecided, the command refuses to seal and names the runbook's disaster-recovery section.

**Review boundary:** Orchestration and the runbook. No change to the handoff rules of task-54 to task-57 beyond task-d38's evidence, task-d42's point of no return, task-d43's terminal recovery and task-d44's serving rule.

<a id="task-d35"></a>
### task-d35: Chain every replica's execution

**Prerequisites:** task-49, task-d08, task-d12, task-d17.  
**Design:** Sections 4.7, 17.6, 17.16 (amended by this task).

**Implement:** Every replica executes the committed commands in one order, and nothing records that order in a form two replicas can compare cheaply: the result digest of each executed row says what one command answered, not what came before it or what it wrote. Keep an execution chain over the one order: `h_P = BLAKE3(domain tag ‖ version ‖ h_(P−1) ‖ P ‖ command ‖ result digest ‖ write-set digest)`.

- **The write set** is the updates the command's execution makes to the collections in the common hash (`in_common_hash()`), plus the replicated `meta_v1` fields `KV_REVISION`, `LEASE_AUTHORITY` and `RETENTION_FLOOR`, so the chain and task-d37's scrub root cover the same state. The command's own `executed_v1` row is left out, so `h_P` never hashes the row it is written into, and protocol rows are left out, since they can differ by path (task-d08 deletes a voter's own row of a pulled command). A refusal (task-d12) takes its position and contributes what it writes; an answered retry takes no position and writes nothing, so it contributes nothing. Trimming (task-d27) and physical MVCC garbage collection are not executions and are outside the chain; `Compact` is an execution, and its `RETENTION_FLOOR` write is inside it.
- **`h_0`** hashes the genesis pin and the genesis policy rows. The genesis policy is written today from node-local configuration (`write_genesis_policy`), and `sts` is optional for a peer-only voter, so correct voters can hold different `policy_v1` rows, and a voter without the trust rule may refuse a session the others establish. Move the genesis policy, or its digest, into the signed genesis manifest, refuse at `init` a voter whose configured policy differs, and confirm with a test whether a differing policy changes execution today.
- **The report interval, the scrub interval and the enforcement mode** of task-d36 and task-d37 are replicated state, not node configuration: voters compare only at positions they share, and a domain qualified in report-only mode has to turn enforcing without a new genesis, which the genesis pin never admits. The signed genesis manifest carries their initial values, and an admin-signed executed command changes them, so every voter switches at the same position and the change is in the chain. They live in `policy_v1`, which is in the common hash, so a checkpoint carries them to a learner and the scrub root covers them; the value in force at P is the one before P executes. A node-local setting of any of the three is refused at start.
- **Where it lives:** `h_P` is written in the batch that applies the command: in that command's `executed_v1` row, and in `ApplyBase` and the execution frontier, so every base guard checks that the chain continues. A restart reads the tail with the frontier.
- **Where it travels:** a shared checkpoint manifest and a backup carry the `(P, h_P)` of their boundary, and an install seeds the chain from it. A restore starts a new chain from the successor cluster's genesis, since it carries no configuration, policy, sessions or leases (`coord_checkpoint::restore`). task-d08's pages carry each row's result digest, write-set digest and `h`: the puller checks `h_Q = H(h_(Q−1) ‖ Q ‖ command ‖ r ‖ w)` before executing a pulled command, and a page that fails the check is a bad page, fetched again from another donor, not the puller's own divergence. A difference between the puller's own `h` after executing and the page's is decided by task-d36's rule, never on one donor's word; this amends task-d08's stop on a catch-up difference.
- **The manifest scales:** the shared checkpoint manifest must fit one snapshot frame, and at one descriptor per ~1 MiB chunk, each with both boundary keys, it runs out at about 6 GiB of Kine-shaped state (`ExportError::ManifestTooLarge`). Paginate the chunk descriptors under a root over descriptor pages, and state the supported state size.
- **Versioned:** the chain's encoding is a versioned format feature, admitted like the others (`feature::admit`); reports and pages carry the version, and voters on different versions do not compare.
- **Tools:** task-d17's description prints the chain's prefix, and so does the Jepsen job's `coord-jepsen-executed` (`crates/coord-jepsen` on #98's branch) once that branch carries this.

The executed row, the execution frontier and `ApplyBase`, the journal record (in `coordd`'s composition the durable record of execution), the checkpoint manifest, the backup format and the genesis manifest change. There is no production deployment yet, so old stores and artifacts are refused with a named error rather than migrated, and the Jepsen and stress harnesses start from fresh stores.

**Acceptance:** Replicas that execute one order hold equal chains at every position, across the deterministic cluster tests at three and five voters, restarts and task-d08 catch-up. One differing result, write set, refusal or order changes the chain from that position on; an answered retry leaves it unchanged. A pulled command whose result matches but whose writes differ is caught; with the write-set digest left out of the chain it is not (negative control). A page whose chain does not continue is fetched from another donor and stops nothing. A learner installed from a checkpoint continues the donor's chain. An 8 GiB Kine-shaped state exports and installs. Two voters configured with different genesis policies are refused, and so is a node-local interval or mode. An executed change of an interval or the mode takes effect at the same position on every voter, across restarts and catch-up, and a learner staged after the change scrubs at the same positions as the voters. An old-format store or artifact is refused, naming the format.

**Review boundary:** The chain's definition, where it is written and carried, what the genesis manifest binds, the command that changes the intervals and the mode, and the manifest's pagination. No change to what is executed or in what order.

<a id="task-d36"></a>
### task-d36: Compare execution chains between voters

**Prerequisites:** task-d13, task-d35.  
**Design:** Sections 5.4, 17.6 (amended by this task).

**Implement:** A replica that executes in another order, or writes something else for the same command, is found today only when its collector happens to hold half of that command's evidence (task-d06, task-d12), and the five-node stop `release-record-mismatch(c96f0e70)` could not be explained for want of anything more. No existing message can carry a comparison: follower machines ignore timers, `Committed` is the leader's and names a ballot sequence number rather than an execution position, and acknowledgements go out when a command is accepted, not when it executes. Add one.

- **Reports:** every voter sends every other voter a report of `(P, h_P)` for each P it has executed that is a multiple of the report interval in force there (task-d35), and resends its latest on a timer driven by `coordd`'s loop. The report is a new peer message kind, one per interval per peer, and each voter keeps each configured voter's reports for the last few intervals. A voter lagging past what is kept asks its peers for their durable `h` at a position it has executed.
- **The rule,** which each voter applies to itself at each reported P: only once a majority of the configured voters, itself included, report the same `h` at P does it decide. If its own `h` is that one, nothing happens. If not, it stops durably (task-d13), naming the first differing position, which it finds between the last matching report and P by asking a peer for `h` at the positions in between. A missing report is never disagreement.
- **When no majority can form:** a voter enters a durable undecided-divergence state at P, distinct from task-d13's marker, as soon as reports disagree there and no `h` can still reach a majority. Only a durably stopped voter counts as one that cannot report; a voter that has not reported, or whose report does not count at P (task-d37's floors, below), is one that could still agree. So the state is entered when every configured voter has reported and no `h` has a majority, or when the voters that can still report cannot make one. In that state the voter serves nothing and keeps reporting, and the state survives restarts until an operator clears it or disaster recovery (task-59) replaces the domain: several replicas disagree, and nothing says which are right.
- **Who counts at P:** the configured voters of the epoch that executed P, so the old voters up to a handoff's terminal position, except the forced scrub at that position, which task-d38 compares among the successors. A learner's values at or below its install position S′ are its donor's labels and never count (task-d39).
- **Alert** on the first disagreement a voter sees, whatever the rule then decides.
- **Catch-up** (task-d35) settles a difference with a donor by this rule.
- **Modes:** report-only (log and alert, no stop and no undecided state) and enforcing, held in task-d35's replicated state. A domain starts in the genesis manifest's mode, runs report-only through a qualification run, and is turned enforcing by task-d35's admin-signed command. Voters on different chain versions do not compare.

**Acceptance:** At three and five voters, in the deterministic cluster:
- a replica whose application is perturbed at one position stops once a majority has reported past it, naming that position, and no other replica stops;
- with one voter partitioned and another perturbed, no voter stops while the partitioned one is silent, and only the perturbed one stops once it reports;
- a perturbed leader is stopped by its followers' agreement;
- three disagreeing replicas enter the undecided state durably, stay in it across restarts and serve nothing;
- with one voter durably stopped and the other two disagreeing, both enter the undecided state;
- the first disagreement raises an alert;
- report-only mode stops nothing and alerts, and the executed switch to enforcing takes effect at one position on every voter;
- no voter stops across the kill, partition, restart, Sync and catch-up scenarios of task-d30.

With the comparison disabled, the same perturbation is found only through a half-held release, or not at all (negative control).

**Review boundary:** The report message, the rule, the undecided state, the modes and the stop. No change to commit or execution.

<a id="task-d37"></a>
### task-d37: Scrub the replicated state at agreed positions

**Prerequisites:** task-49, task-d13, task-d36.  
**Design:** Sections 5.3, 17.16 (amended by this task).

**Implement:** The chain says what a replica executed; it cannot say that its storage still holds it. A lost or misdirected write, or a row that rots at rest, leaves the chain intact and the state wrong until something reads the row.

- **The root:** at every position that is a multiple of the scrub interval in force there (task-d35), and at the positions task-d38 forces, `Node::execute` opens a read snapshot right after `applier.apply` returns for that position and hands it to a background thread. A position materialized by replay or by a deferred redo, which applies up to 64 records in one transaction, gets no root and counts as absent. The snapshot handle must be one that can move to that thread (`SnapshotSource::View` has no `Send` bound today). The thread computes the canonical shared-checkpoint root in one pass, with a traversal that computes only the root and keeps no chunk in memory (`export_shared` keeps them all), under export limits that are schema constants (the root depends on `chunk_target_bytes`) and a CPU and I/O budget, off the serving loop. A local checkpoint image is not used: `export_local` is itself a full logical export in one read transaction, run synchronously on the serving loop by `maintain`, and each publish reclaims the previous image.
- **The pin's cost is stated and bounded:** while the snapshot is open, redb cannot reuse pages freed after it, so the file grows by about the write volume during the scrub. The scrub's time bound is derived from the state size and the budget, and a scrub that exceeds it is abandoned and reported, never queued behind the next.
- **The floor:** the root at P covers the common state normalized to an activated floor, and the report carries that floor's subject: `(P, floor, root)`. A node records a floor's activation in its own node-private `checkpoint_v1`, at no execution position, so two correct voters can scrub P under different floors: roots are compared only between reports under the same floor. A report under another floor neither agrees nor disagrees and does not count as reported, so under task-d36's rule its voter is one that could still agree. Each voter scrubs P once, so a floor activation that straddles a scrub position leaves that position without a decision, never in the undecided state, and the next scrub position decides. Rows in the common hash are reclaimed only under an activated floor or by an executed command, never on a local timer (task-d27). MVCC history and events are already normalized to the replicated retention floor.
- **The decision:** each voter records `(P, floor, root)` durably and reports it on task-d36's path, under task-d36's rule. A missing root is absent, not different; a root that differs from a majority's under the same floor stops the voter durably; roots that disagree under one floor, where no root can still reach a majority counting every voter that could still agree, enter task-d36's undecided state.

**Acceptance:** A logically wrong but well-formed common row written directly into one voter's store, bypassing execution, stops that voter at the next scrub position, and only it. Two voters with different trimming progress under one floor report the same root, and a voter that activated a floor before scrubbing P and one that activated it after do not stop each other, neither enters the undecided state, and the next scrub position decides. A scrub skipped on one voter stops nobody. Across a long run every voter reports the same root at every scrub position. A scrub completes at 8 GiB under load within its derived bound. Execution never waits on a scrub beyond opening its snapshot, and the file's growth during a scrub is measured and within the stated bound.

**Review boundary:** Scrub positions, the snapshot root and its traversal, the floor it is compared under, the exchange and the stop. No change to the checkpoint format beyond task-d35's.

<a id="task-d38"></a>
### task-d38: Bind the handoff to the execution chain

**Prerequisites:** task-57, task-d35, task-d37, task-d39, task-d43.  
**Design:** Sections 10.3, 17.6 (amended by this task, in a design PR of its own reviewed before the implementation, since it changes the evidence behind gate G5; the same PR carries task-d42's point of no return and task-d43's terminal recovery).

**Implement:** The terminal state binds the root of a full export of the terminal common state, and a successor's install record is written only when its install receipt's root is that root (`record_install`). So every handoff reads, hashes and rewrites the whole state inside the write pause: about ten seconds per GiB of state on the estimate that motivated this task. Bind the terminal state to the execution chain at the terminal position instead, `(P, h_P)`, which task-d43's terminal recovery brings every sealed old voter to: under load the old voters have executed different prefixes when they seal, and nothing else brings them to one position. The successor set and `closure_root` stay bound field by field, and task-56's thirteen-change test is run again.

- **Install evidence:** a successor's install record is written from a continuing voter's store at P whose chain is `h_P`, or from a staged learner that task-d39 has verified and that executed the suffix to P with its own chain reaching `h_P`. A learner's `(P, h_P)` alone is its donor's label, and is not evidence.
- **The boundary check:** P is a forced scrub position of the successor epoch. Every successor, continuing voter or learner, opens its snapshot at P before it applies task-d40's epoch-boundary record at P+1, which is the only thing that changes the common state after P: continuing voters learn P only after the seal, and nothing executes between P and that record. Each successor reports its root at P under task-d36's rule among the successor's voters, and one that differs stops durably and is replaced (task-d41). Activation does not wait for these roots.
- **The exposure, stated:** a successor's state was last verified at its last completed scrub that matched a majority, if it is a continuing voter, or at its verification, if it is a learner, and not at activation. The exposure lasts until the first scrub at or after P that a majority of the successors completes.
- **Readiness** (Section 10.3.2), checked before task-d42's point of no return, after which the transition cannot be cancelled:
  - **The old majority can finish.** A majority of the old voters are live, neither stopped nor undecided, and have reported to each other within the last report interval, so after begin-sealing each can pull what it lacks (task-d44) and reach P. Their execution spread is within a stated bound, so task-d43's closure is usually a few pages. A voter behind task-d27's forgetting floor, which nothing can serve, counts as lost: sealing would turn a degraded state that can still be cancelled into a stuck one.
  - **The chain agrees.** A majority of the old voters report one `h` at the latest report position, counting the voter being replaced as unable to report. A difference visible only in the chain, such as a write later overwritten and compacted below the retention floor, passes every scrub, and would seal and then never certify (`MixedTerminal`).
  - **The learners are ready, and a majority of the successor set is healthy.** Every named learner is verified, within the gap, and has its voter-role leaf enrolled (task-d40). The ready learners and the healthy continuing voters together are a majority of the successor set, where a healthy continuing voter is live, neither stopped nor undecided, and its last completed scrub matched a majority. Health is counted over the continuing voters, not required of each, so at five voters with C lost and D stopped, replacing either one is still ready, and a stopped voter never counts. Requiring the learner keeps a transition from activating without it: at three voters, A and B alone are a majority of {A, B, C′}, and the new epoch would run at f = 0.

**Acceptance:** A handoff whose successors are two continuing voters and one staged learner activates with no full-state export or install inside the pause. The pause and the write stall across activation are both measured, at 1 GiB and at 8 GiB of state, and neither grows with the state beyond run-to-run noise. A successor whose chain at P differs is refused an install record, and an unverified learner is refused one. Replacing C at three voters with a learner installed from a voter A that has rotted: the learner's verification fails if A's export was wrong, and A is outvoted at P's scrub by B and the learner if A rotted afterwards. A learner and a continuing voter report the same root at P, each taken before the boundary command. A chain difference that no scrub shows fails readiness, and nothing is sealed. At five voters with one voter lost and another stopped, replacing either one is ready, and with a third stopped, neither is. A spread beyond the stated bound is not ready. A transition whose learner is not verified or not enrolled is not ready, even when the continuing voters alone are a majority of the successor set, and a voter behind the forgetting floor counts as lost. task-57's crash-at-every-durable-step tests pass with the new evidence.

**Review boundary:** What the terminal state and the install evidence bind, readiness, and the successor epoch's scrub at P. No change to sealing, certificate uniqueness or the activation quorum.

<a id="task-d39"></a>
### task-d39: Follow the domain as a staged learner

**Prerequisites:** task-50, task-d08, task-d37, task-d42.  
**Design:** Sections 5.4, 10.3, 17.6 (amended by this task).

**Implement:** Nothing today can bring a replica that is not a voter up to date. task-d08's donor serves only a voter synchronized at the requester's ballot (`serve_catch_up` in `coord-daemon`), a learner never receives `NewLeader` or `Sync` and so has no ballot to name, a `coordd` that is not a voter runs `Backing::Serving`, which only reads, and the checkpoint snapshot frames have no caller outside `coord-checkpoint`. And a successor staged for the voter it replaces has that voter's `ReplicaId` at a new incarnation, which the binder refuses today: an observer's or learner's certificate naming a committed voter's node does not bind (`Membership::non_voter_names_voter`, design Section 10.1). Past the binder, `PeerProvenance` carries the bound role and only a Voter-bound connection is keyed by replica, but `serve_catch_up` admits by replica alone, and `addressed()` in `coordd` sends only to the committed incarnation. This task narrows `non_voter_names_voter` to that one case: a Learner certificate binds at the incarnation a prepared transition names. The link key and the provenance role are then what keep the staged learner from speaking as the voter: its link is its own, and consensus, the donor and the collector skip its frames except where this task serves it by role.

- **Identity and routing:** provenance carries the connection's bound role and incarnation. Frames on a learner-bound connection reach only the donor path, never the voting path, and replies to a learner are addressed to its bound incarnation. A donor admits a requester by (replica, incarnation, learner role) against the prepared-transition record (task-d42) read from its own store.
- **Learner mode in `coordd`:** a node started as a staged incarnation that the prepared transition names opens a new generation, fetches a current shared-checkpoint export from a donor over the transport's bulk lane, giving the snapshot frames their caller, installs it at its position S′ (task-50), and then pulls executed history from there.
- **Verification:** the learner scrubs as the voters do (task-d37) and asks the voters for the roots they recorded. It is verified at the first position at or after S′ where both its own root and a majority of the configured voters' roots exist under one floor, once its root equals theirs; any mismatch there fails it. It is not ready before that. The first scrub position alone is not enough: with one voter lost, the majority is exactly the other two, and one abandoned scrub, a replayed position with no root, or a floor mismatch there would leave the learner never ready.
- **Floors:** the install writes no floor certificate and the export leaves out `checkpoint_v1`, so a learner cannot compute its root under the voters' floor once one is active. The learner fetches the activated floor certificates from its donor, checks each against the old configuration's voters, and records them before its first scrub.
- **task-d08's contract widens:** a donor also serves the staged incarnation that the prepared transition names, with no ballot. Sealed old voters keep serving it up to the terminal position, since serving executed history is not voting.
- **Never a voter:** a learner votes on nothing and counts toward no quorum, and its reports and roots serve only its readiness, not any majority of the configured voters.
- **Size:** the supported state size is the one task-d35 states.

**Acceptance:** A learner staged under load is verified, reaches the readiness gap and stays within it. A donor refuses a learner that the prepared transition does not name, and no frame from a learner reaches the voting path. After the seal, a learner reaches the terminal position from sealed voters. A learner restarted mid-install either resumes or starts the install again, never selecting a partial generation. A learner whose root differs from the majority's at its verification position is not ready. With one voter lost, a learner still verifies across an abandoned scrub, a replayed position and a floor that activates between two scrub positions. A learner staged while a floor is active computes its root under that floor. An 8 GiB state stages.

**Review boundary:** Learner mode, identity and routing, the checkpoint transfer, verification, the floor certificates and task-d08's widened contract. No change to what a voter votes on.

<a id="task-d40"></a>
### task-d40: Install an activated configuration into the running daemon

**Prerequisites:** task-57, task-58, task-m01, task-d01, task-d39, task-d42, task-d43, task-d44.  
**Design:** Sections 4.8, 7.2, 10.3, 10.4, 20.4 (amended by this task, in a design PR of its own reviewed before the implementation, which decides what happens to the old epoch's state).

**Implement:** `coordd` starts from its genesis and never changes configuration while it runs. `PeerBinder::install` has no production caller (`coord-membership/src/binder.rs`). The machines cannot switch epoch: `ConfigurationIdentity` is fixed in the follower's configuration, the only first ballot of an epoch is the genesis ballot at start, and the store rewrites its ballot and fence into the epoch of the application base. Nothing records an activated configuration either: `ConfigurationChain::extend` needs handoff approvals signed by a majority of the previous epoch (`ActivationEvidenceV1::Handoff`), which is not task-57's activation, and nothing writes `config_v1`.

- **The epoch boundary is applied, not proposed.** `config_v1` is in the common hash, so it is inside task-d37's root, and two valid records of one epoch can hold different bytes. The old majority's handoff approvals are evidence the certificate hash does not cover (`coord-types`, `config_v1`). They differ with the majority that signed, with approvals collected again by a replacement coordinator, and with a record learned from a peer.
  - Each successor applies an epoch-boundary record at position P+1 when it installs the activated configuration. The record is derived from the certificate's covered fields and the transition's subject, which also gives it its command identity in the chain, so its bytes are identical on every successor, and there is no proposal, de-duplication or recovery path to get wrong.
  - Applying it writes those fields into `config_v1`, advances the execution frontier's configuration (which the root also hashes), completes task-d42's prepared record, and extends the chain.
  - It is an ordinary old-epoch application at P+1 that carries the epoch it enters, `enters: E+1`, a journal record change folded into task-d35's format bump. Today nothing advances the execution frontier's configuration: every frontier derivation copies it from `base.configuration` (`coord-storage`, `journaled.rs`). One frontier helper sets it to `enters`.
  - The store admits the record only when the base is the queued frontier at the certificate's old epoch, at P with chain value `h_P`; the node holds its install record and the published activation; and the updates are exactly those derived from the certificate's covered fields and the subject.
  - After it, every stamp and fence is of the new epoch with no further change: the persistence layer stamps ballots and fences with the base's epoch (`persistence.rs`), and `application_base()` reads the queued frontier.
  - Once a node knows P durably, from installing the chosen closure (task-d43) or from its install record, the store records P. The closure fixes P but not `h_P`, which is known only once the voter has executed to P, so the boundary's admission check takes `h_P` from the voter's own execution or from the certificate. From then on it admits nothing on the old-epoch base past P except the boundary record, and nothing else at P+1, and names the refusal. A late page, a pull, or a re-proposed command reaching the old machine could otherwise take P+1. The boundary's own admission check (base at P with `h_P`) could then never pass, and the node would have to be replaced; the store's refusal names the fault when it happens.
  - A proposed boundary would not hold. A client command pre-accepted at a successor can be re-proposed by the next leader's recovery ahead of it, since recovery anchors the first fresh proposal after the recovered tail (`leader.rs`). It would be stamped with the old epoch and admitted at P+1. So until it applies the boundary, a successor executes nothing past P: its old-epoch machine executes only the closure, and its new-epoch machine starts after the boundary.
  - The approvals, which task-d41's coordinator collects, are kept node-private in `checkpoint_v1`, served to a peer that asks, and read with `config_v1` when `ConfigurationChain` verifies the chain at start.
  - A node starts from the latest activated configuration rather than the genesis.
- **The protocol epoch switches after the boundary record.** Installing the activated configuration is a node-private step, recorded in `checkpoint_v1`. The node applies the boundary record, and only then rebuilds itself and its machines under the new identity, so the new epoch's ballot, fence and promise rows carry the epoch the base now has. The new epoch's first ballot is an election among the successors (task-d01). A successor that crashes between its install record and the boundary record applies the boundary at start.
- **Old state:** the design amendment decides, for each of these, what is dropped, kept or carried at the boundary, and the implementation tests each:
  - payload rows never executed;
  - the old epoch's protocol rows, including the store's ballot fence and promise rows, and the seal row;
  - the in-memory tables and outbox, and collector obligations;
  - lease authority (Section 7.2);
  - the floor lineage (`ActivatedFloorV1.configuration`);
  - task-d36 and task-d37's recorded reports, roots and undecided state;
  - `coordd`'s parked evidence and undeliverable map;
  - the renewal driver's own copy of the membership and its `votes` flag.
- **Catch-up across the switch:** a successor behind P pulls up to P under task-d44's rule, which the switched voters keep serving, and above P from the new epoch's voters.
- **The binder:** install the new membership into the running peer binder and disconnect at once a bound peer that no longer classifies as `Renewal`. The overlap an in-place key rotation allows, capped by `retire_at`, stays task-m03's.
- **Promotion:** a successor that was a learner (task-d39) enrolls a voter-role leaf for its committed key while it is staged, against task-d42's record, as part of readiness (task-d38). Renewal refuses a role change, and without the early enrollment an issuer outage at activation would leave f at 0 until the new voter re-enrolls. Promotion is then a reconnect under that leaf: the renewal driver's membership and `votes` flag are updated, and `coordd` switches from learner mode to voter mode.
- **Recovery:** a successor that crashes between the published activation and its own install learns the new epoch from a peer. Frontends and the Rust collector, which has no epoch refresh today, follow the new epoch.

- **Replicated features at promotion (task-d99, #196 review).** A joiner holds no feature rows, since images carry no `checkpoint_v1`:
  - promotion calls `coord_checkpoint::feature::promotion_missing` and completes only after the joiner's `FeatureHeld`. task-d99's driver re-sends only to configured voters, so that ordering is this task's;
  - `coord_daemon::feature::Features` takes its `EpochVoters` once, in `open`. At an epoch change it needs the new voters: abandon a prepare in flight, and clear the advertisements and the held set. Until then it drops every message from a joiner as not from a voter.

**Acceptance:** After an activation that replaces C by D, every continuing voter refuses C's old incarnation and admits D without a restart, D votes as a voter, the collector routes to D, and the new epoch elects its first leader. Every successor's position P+1 is the epoch-boundary record, with identical bytes, and a client command pre-accepted at a successor before the switch executes after it, never before. A non-boundary application offered at P+1, after the closure is installed and after the install record, is refused by name. A boundary record whose base, chain value or updates differ from the certificate's is refused, and after the boundary every new stamp and fence carries the new epoch. `config_v1` is byte-identical on every successor, including one whose approvals came from a different majority, were collected again by a replacement coordinator, or were learned from a peer, and the first scrub after activation stops nobody. A restart comes up in the activated configuration and verifies its chain. A successor that crashes before its install learns the epoch from a peer, and one that crashes between its install and the boundary record applies the boundary at start. A successor behind P at the seal reaches P and then the new epoch. D's leaf renews as a voter's after promotion, and under an issuer outage promotion is still only a reconnect. The old epoch's state is dropped, kept or carried as the design amendment decides, each with a test.

**Review boundary:** Installing an activated configuration into running nodes, the epoch-boundary record, the store's admission of it and its refusal of anything else past P, and promoting a learner. No change to the handoff rules or to credential classification.

<a id="task-d42"></a>
### task-d42: Record an authorized, prepared transition

**Prerequisites:** task-54, task-55, task-m01.  
**Design:** Section 10.3 (amended in task-d38's design PR).

**Implement:** The design's first handoff state, "Preparing: authorize successor and stage replicas" (Section 10.3.2), has no record. task-m01 defines only activated configurations. The handoff's one durable record is the seal row (`SealRecordV1` in `protocol_v1`); cancel stances and their tombstones exist only in task-54's pure model. A `Transition` holds only its epochs and a subject digest. `Evidence.authorized`, which task-54's `resume` reads, has no row behind it. Successor incarnations are first named in the terminal state, after the seal. So a donor has nothing to admit a staged learner against, and a coordinator nothing durable to give `resume` as its authorization. Record the transition's lifecycle in admin-signed executed commands, so every voter holds it in its own store, in the domain's order and in the chain:

- **Prepare** names the old and the successor epoch, the successor incarnations and keys, and a nonce the admin chooses, so a transition retried after a cancel is a new Prepare with a new subject. Its digest is the transition's subject, which later seal stances reference, and it is `resume`'s authorization (`Evidence.authorized`). It is refused unless its old epoch is the configuration's current epoch, and while another transition is open: the domain permits one transition at a time.
- **Begin sealing** is the point of no return, executed once readiness holds (task-d38). A voter seals for a transition only once it has executed that transition's begin-sealing command: the node checks its own store before `BallotState::seal`, which today refuses only another transition, the wrong epoch or a voter that is not voting. A seal request for any other transition, a cancelled one or one not yet begun is refused, and a voter refused as not begun pulls what it lacks (task-d44).
- **Cancel** closes a prepared transition, and is refused once begin-sealing has executed.
- **Completion:** the epoch-boundary record that each successor applies at P+1 (task-d40) completes the record, which frees the domain for the next transition.
- **Kept, and in the common hash:** the record lives in `config_v1`, beside the activated records, so it reaches a learner's checkpoint, the chain's write set and the scrub root. A completed or cancelled record is kept, and every lifecycle command naming its subject is refused, so an admin-signed Prepare replayed after its retry record is compacted cannot reopen the transition and block the domain.

A cancel cannot be an executed command without this ordering. A seal is a per-voter row in `protocol_v1`, outside the common hash and the chain's write set, so executing a cancel cannot read it, and there is no durable cancel stance for a seal to refuse against. A stale coordinator could then seal a majority after every voter had executed the cancel, or a cancel committed at a majority could be overtaken by a seal before either voter executes it. Begin-sealing and cancel are both commands in the one execution order, so exactly one of them comes first on every voter. Every seal follows an executed begin-sealing, so no voter both seals a transition and holds it cancelled. A minority seal of a cancelled transition, which would block the voter's own replacement (`FencedByAnother`), cannot form.

- **`resume`** reads an executed cancel as the cancellation and returns `Stable`, and reads an executed begin-sealing as `Sealing` even before any stance, never returning to `Stable` after it. The daemon writes no per-voter cancel stances.
- **The model:** task-54's stance scripts gain the executed begin-sealing and cancel, and the model is run again: no script seals a cancelled transition or leaves a minority fence of one.

**Acceptance:** A prepared transition, once executed, is held by every voter that executes it, across restarts. A second transition while one is open is refused, and one after the previous one completed or was cancelled is admitted; `resume` for it is not fenced by the previous transition's seal rows (`FencedByAnother`). Seal stances name its subject, and `resume` reads its authorization from it. A cancellation before begin-sealing returns the domain to stable, and every donor then refuses the staged learner. A cancellation after begin-sealing is refused, and so is begin-sealing after a cancellation. A voter refuses to seal a transition it has not executed begin-sealing for, including a stale coordinator's retry after a cancel. A Prepare naming an epoch other than the current one is refused, and so is every lifecycle command naming a completed or cancelled subject, including a replay of its Prepare after its retry record is compacted. The same transition retried after a cancel with a new nonce is admitted. The cancel committed at a majority and the seal requested before either voter executes it resolve to one outcome on every voter. A record not signed by the admin key is refused.

**Review boundary:** The record, its commands, their admission checks, the seal's check against the executed record, and what reads it. No change to certificates or activation.

<a id="task-d43"></a>
### task-d43: Recover the terminal closure after the seal

**Prerequisites:** task-55, task-56, task-d05, task-d11, task-d14, task-d44.  
**Design:** Sections 4.8, 10.3.2 (amended in task-d38's design PR).

**Implement:** Nothing after the seal brings the old voters to one terminal position. Under load they have executed different prefixes when they seal:
- `announce_committed` requires a leader that is leading, which a fenced leader is not, so a follower that missed acknowledgements never commits what the leader executed;
- no ballot can be promised after a seal (`BallotState` refuses it), so there is no terminal Sync;
- `Sealed` carries no recovery report (`coord-consensus/src/messages.rs`).

task-56's `closure_root` takes a `SyncDecision` that nothing produces or installs. Terminal recovery is Section 10.3.2's and task-55's, and no code does it. Add it:

- **Seal reports** carry the machine's recovery report, including its pending Sync entries, not the bare ledger's. It is built at the seal cut, which task-55 already makes complete before the report is published, and bounded as task-d05 bounds a campaign's. Each report also carries the reporter's executed position and chain value `(P_r, h_r)`, and nothing more of its executed history, so reports stay small. A prepare answer carries the reporter's current `(P_r, h_r)`, while the recovery-report entries stay at the seal cut. That is safe, since anything a sealed voter executes after its cut is committed history, checked against the segment's chain, and it lets a reporter that pulls (below) come within the limit in its next answer.
- **The executed segment:** after phase 1 the coordinator fetches, from the bound reporter (the one with the highest `P_r` in the majority read), its executed sequence over `(P_low, P_bound]`, where `P_low` is the majority's lowest `P_r`. For each position it carries the command, its admission digest, its decided dependencies and `h`.
  - The pages reuse the recovery report's paging (`ReportAssembler`, `MAX_REPORT_PAGES`) and are checked against the chain, `h_Q = H(h_(Q−1) ‖ Q ‖ …)`, from `h_low` to `h_bound`.
  - Every other reporter's `h_r` is checked against the segment at its `P_r`, and a mismatch is a task-d36 divergence, not a tie to break.
  - Without the segment the closure would depend on one node's executed history. At five voters with E lost, A commits and executes X1..Xk, which B and C accepted, and its frontier messages to B, C and D are lost. The closure is chosen at {A, B, C}, and then A crashes for good. Nobody else executed those commands, task-d44 serves only executed history, and every later coordinator must propose the same value. Every commit quorum is a majority that includes the leader (`quorum.rs`), and a vote counts only once its payload and dependency rows are durable (`follower.rs`). So a surviving reporter holds each such command's payload; what was missing is the decided order, which the segment carries.
- **The selection's input:** the rule a Sync uses (`recovery::select_with`) runs over the majority's seal reports.
  - Its single-ballot check exists to know that no reporter will accept anything more. A seal is that promise for every ballot of the configuration, so here the check is that every report is a seal report of this transition.
  - Reports are built from ledger records, which lose commands once they are executed and reclaimed. A campaign covers that gap with the candidate's executed tail and its `supplied` answer, and a coordinator has neither; the segment is that input. A command in the segment, or at or below `P_low`, counts as supplied. So a COMMIT entry whose payload its holder has forgotten is not `HalfInitialized`: a campaign would set that report aside (`campaign.rs`), and a bare majority has none to spare.
- **The closure is the decision, carried by reference.** The segment spans the execution gap between the slowest and the fastest reporter read, and at five voters a voter outside every commit quorum can lag without limit. A chosen value has to fit an accepted row (`MAX_ENVELOPE_PAYLOAD`, about 2 MiB) and a prepare answer (a `ProtocolEvidence` frame, 4 MiB). At 100 to 150 bytes an entry, that holds a lag of only tens of thousands of positions. After begin-sealing, a value that cannot be accepted cannot be refused either, unlike a campaign that task-d20 refuses, so the closure is never carried inline. The value the coordinator proposes holds:
  - `(P_low, h_low)`, `(P_bound, h_bound)`, and a root over the closure's pages;
  - the pages themselves: the executed segment, then every selected entry with its dependencies and the commands the rule would re-propose, chained after the selection's tail in a canonical order, each entry with the reporters that hold its payload.

  Handling of the pages:
  - **Storage:** an acceptor fetches the pages and stores them durably, checked against the root and the chain, before it writes its accepted row. So the closure survives the loss of the bound reporter and of the coordinator. A later coordinator that adopts an accepted value fetches its pages from any acceptor of that value. If none can be reached, it prepares again at a higher ballot with another majority: a value held only by an unreachable minority was not chosen, so the fresh majority may propose anew, and a coordinator never waits on a single node.
  - **Commitment:** every entry installs as committed, whatever its phase at the reporters. A Sync install commits only entries already at COMMIT, and the rest wait for a leader's re-proposal, which terminal recovery does not have, so under load a command in flight at the seal would otherwise keep every voter short of the end.
  - **The end:** P is the closure's end.
  - **The spread's limit:** `MAX_REPORT_PAGES` bounds the spread the pages admit. A reporter further behind than that first pulls through task-d44 until its report comes within the limit, rather than the handoff failing. Readiness (task-d38) keeps the usual spread to a few pages.
- **Single-decree Paxos over the closure,** under handoff ballots `(round, coordinator incarnation)`, separate from the configuration's ballots, which the seal keeps refusing:
  - a prepare at `h` writes a durable promise row and returns the voter's accepted `(h′, S′)`, if any, as the value by reference, and its seal report;
  - the coordinator proposes the accepted value with the highest `h′` among a majority's answers, or else a new closure computed from that majority's seal reports and the fetched segment;
  - an accept at `h` succeeds only if `h` is at least the voter's promise and the voter holds every page of the value, and writes a durable accepted row;
  - the rows and the pages live in `protocol_v1`, keyed by the transition;
  - a closure is chosen once a majority has accepted it at one `h`, and a voter installs only a closure it knows was chosen.
- **Install and execute:** a voter behind the majority's lowest `P_r` first pulls up to it (task-d44). It then executes the closure from its own position:
  - first the executed segment from the stored pages, taking each payload from its own ledger or from a named holder (`serve_payloads` already serves a payload to any voter that asks);
  - then the rest (task-d14's facts, and task-d11's demotion of what the closure did not select), to P;
  - only then does it make its terminal report (task-56). So the report's `closure_root` is the chosen closure's, and its `(P, h_P)` (task-d38) is what the voter executed.
- **A voter that executed past its report's position:** a voter outside the majority, or a reporter that kept executing commits it learned after its cut (sealed voters do), can have executed past the bound. Each such command was committed by a majority quorum, which intersects the majority read, so the selection covers it with the same decided dependencies, and the voter's executed suffix is a prefix of the closure. Such a voter checks `h` at every position it has already executed against the closure's, skips those positions, and executes the rest. A mismatch is a task-d36 divergence.

**Acceptance:**
- At five voters, E is lost. A commits and executes X1..Xk, which B and C accepted, its frontier messages to B, C and D are lost, the closure is chosen at {A, B, C}, and A crashes for good. B, C and D execute the closure to one P from their stored pages, taking X1..Xk's payloads from the named holders, and report one terminal root.
- At five voters, with E lost and D far behind in the majority read, the closure's pages carry D's whole lag, and the chosen value still fits one accepted row and one prepare answer. The worst case the pages admit is measured, as task-d20 measures its largest Sync. A reporter further behind than that pulls first, and the handoff completes.
- An acceptor that does not hold every page refuses to accept, and pages that fail the root or the chain are refused.
- At three voters, with C wiped and B lagging at the seal under load, A has executed and reclaimed commands B never received. B executes them from the closure's executed segment, both reach one P, and they report one terminal root. At five voters, the same holds with two voters lagging.
- At three voters with C being replaced, B holds a COMMIT entry for X without its payload, and A executed X long ago. The selection succeeds, and B takes X's payload from A.
- A command accepted but not committed at the seal ends committed in the closure, and every voter executes to P.
- A voter outside the majority that executed past the bound skips what it executed, and one whose `h` differs from the closure's at a position it executed is stopped as a task-d36 divergence. Two reports at one position with different `h` are a divergence, not a tie.
- At five voters, two coordinators reading different majorities, one of which holds a possible fast decision, choose one closure, and the voters of both majorities install that one.
- A coordinator killed once the closure is in one voter's accepted row, and a second coordinator reading another majority, lead to one chosen closure and one root.
- A command decided at a minority of acceptors before the seal is in the closure.
- A coordinator adopting a value whose answering acceptor becomes unreachable fetches the pages from another acceptor of that value, or prepares again with another majority.
- A reporter that pulls after its seal reports its current position in its next prepare answer.
- A sealed voter restarted mid-install resumes from its durable promise and accepted rows and its stored pages.
- A sealed voter never promises a ballot of the configuration.

**Review boundary:** The seal report's contents, fetching and paging the executed segment, the selection's input rule, the closure as a decision carried by reference with its pages and payload holders, the handoff Paxos with its rows and stored pages, and installing and executing the closure. No change to what the seal fences or to the certificate's selection over terminal roots.

<a id="task-d44"></a>
### task-d44: Serve executed history across a transition

**Prerequisites:** task-d08, task-d35, task-d39, task-d42.  
**Design:** Sections 5.4, 10.3.2 (amended in task-d38's design PR).

**Implement:** Once one voter seals, the old configuration decides nothing new, so a voter behind begin-sealing or behind the terminal position can learn them only from another node's executed history. Today nothing serves it:
- a sealed follower returns before acknowledging a proposal (`on_proposal` in `coord-consensus`), so a leader behind begin-sealing gets no answer to its re-sent proposals;
- a leader never pulls (`Machine::request_catch_up` in `coord-daemon`), and cannot seal before it executes begin-sealing;
- task-d08 answers only a requester synchronized at the donor's ballot (`synchronized_at`), so two voters at different ballots never serve each other;
- after the switch, the continuing voters are no longer old voters at any ballot, and a voter that never sealed can be behind P with nobody to ask.

Add one rule: a node that has executed a transition's begin-sealing serves the old epoch's executed history it holds to every old voter and every named successor of that transition, sealed or not, with no ballot.
- **Identity:** a requester is admitted by (replica, incarnation) against the prepared record, and replies go to its bound incarnation, as task-d39 routes a learner's. `serve_catch_up` admits by `ReplicaId` alone and replies to incarnation `ZERO`, which `addressed()` resolves to the committed incarnation (`coord-daemon`), so a successor that shares the replaced voter's `ReplicaId` would never get its pages. An old voter that is not a successor is served only until activation, after which task-d40's binder refuses it and the replaced incarnation is refused everywhere (task-d41).
- **Who takes part:** a node stopped by task-d13, undecided (task-d36) or diverged neither serves, nor pulls, nor makes a terminal report. The requester checks its own state before it asks.
- **What it serves:** up to the terminal position once task-d43 has chosen it. Pages are tagged by the transition's subject and checked against the chain as task-d35 checks them.
- **Pulling:** a leader behind begin-sealing steps down and pulls as a follower, rather than pulling while it holds vote sets, proposals and speculation for commands the pull retires. A seal refused because the voter has not executed begin-sealing makes that voter pull.
- **After the switch:** serving continues, to successors only, until a floor activated in the new epoch passes the terminal position; task-d40's design amendment carries the floor lineage across the boundary. task-d32 then reinstalls a voter still behind it.

Serving is not voting: nothing here counts toward a quorum.

**Acceptance:**
- At three voters with C lost, B leads, and A executes begin-sealing on the fast path. A's acknowledgement to B is dropped, and A is sealed. B steps down, pulls begin-sealing from A, executes it, and seals.
- Two voters synchronized at different ballots serve each other once either has executed begin-sealing.
- At five voters with E replaced, a D that never sealed and is behind P at activation reaches P from the switched voters.
- A successor that shares the replaced voter's `ReplicaId` at a new incarnation receives its pages, and the replaced incarnation receives none. After activation, an old voter that is not a successor is refused.
- A node that has not executed begin-sealing serves nothing under this rule, and a requester that is neither an old voter nor a named successor is refused. A stopped, undecided or diverged node neither serves nor pulls.
- Once a floor activated in the new epoch passes P, serving under this rule stops and task-d32's reinstall takes over.

**Review boundary:** The serving rule, its admission by incarnation and routing, who takes part, the leader's step-down and pull, and the pull on a seal refused as not begun. No change to what is decided or to how a voter votes.

<a id="task-m03"></a>
### task-m03: Connect observer staging to sealed handoff and activation

**Prerequisites:** task-m01, task-o02, task-57, task-j04, task-58, task-d40, task-d41.  
**Design:** Sections 4.8, 10.3, 17.16.

**Implement:** Integrate modeled seal/terminal/activation with non-voter readiness, shared journal/certificates, authoritative notifications and finalized-stream epoch links. Support replacement and 3→5/5→3. Installing an activated membership into a running daemon is task-d40's, and replacing one voter, without observers, is task-d41's; this task builds on both and adds observer staging, the in-place key rotation's overlap, finalized-stream epoch links, authoritative client notifications and resizing.

Carry a voter's in-place voting-key rotation (Section 20.4) as the same committed transition: a successor configuration that differs from its predecessor in exactly one voter's key, sealed, certified and activated through the same handoff, with no manifest edit and no restart as the mechanism, using task-d40's install of the activated membership into the running daemon. What this task adds is the rotation's overlap: a bound peer that no longer classifies as `Renewal` because its key rotated is re-armed or disconnected by `RenewalPolicy::retire_at`, not by its leaf's `notAfter`. A node that hosts several domains (design Section 3.4) rotates its key by one transition in each, and holds a leaf for each key until the last of them activates. Re-enable task-58's ignored end-to-end replacement tests here: they replace a node's key in place and keep its state, which is this rotation.

A learner's certificate stops binding, by design, once its node is committed as a voter: a non-voter role holds a committed voter's name only while a prepared transition names that incarnation (design Section 10.1, task-d39), none does once the node is activated, and the binder refuses it at any generation. So activation moves the promoted node to its Voter certificate and drops the link it held as a learner; it does not carry that link over.

**Acceptance:** Staged replica cannot vote early; common snapshot/current KV not local protocol recovery. Old disk stays fenced; preserve requests/revisions/leases/policy/lineage and delayed voting obligations. Physical copies may exceed five while each active voter set respects cap. A running node's voting key is replaced with the same command identifier and outcome afterwards; the retired credential is refused, `inspect` reports it stale against the committed incarnation, and a peer still bound under the retired key is disconnected by `retire_at`, not by its leaf's `notAfter`. The replaced node keeps its journal stream, checkpoints and epoch metadata.

**Review boundary:** No ad hoc dual-majority algorithm, rollback after seal without authority or self-promoted observer majority-loss rescue.

## After beta: multi-domain nodes

Design [Section 3.4](design/tuplesky-design.md#s3-4) states how one node process hosts many domains, and task-t01 through task-t09 deliver it. Nothing here is built: `coordd` serves one domain per process. task-t04 is a prerequisite of task-j07, whose many-group measurements need a process that hosts many groups, and task-t08 is one of task-q01. Cross-domain transactions and transparent sharding stay deferred.

<a id="task-t01"></a>
### task-t01: Specify the multi-domain node contracts and formats

**Prerequisites:** task-02, task-03, task-41, task-42, task-43, task-d121, task-m01.  
**Design:** Sections 3.3, 3.4, 10.1, 10.2, 11.2, 20.4, 22.1.

**Implement:** Freeze what the rest of the workstream builds against, as types, codecs, vectors and schema, with no runtime behavior. Today a peer evidence frame (`KIND_PEER_EVIDENCE`, version 1) wraps a protocol message that names no domain, `Ballot` carries only epoch, number and leader, and epochs overlap across domains, so only the connection says which domain a frame belongs to.

- **The frame.** A peer evidence frame version that names its `DomainId`, and a `Hello` capability that says a peer connection carries several domains. Without the capability a connection carries exactly the one domain its `HelloV1` names, frame for frame as today, so a domain whose voters run mixed builds keeps working.
- **The leaf.** A leaf names one identity URI for each domain it reaches (design Section 3.4), all with the same cluster, node, role and key, each with its own incarnation. Define how a leaf is read into that set, and refuse a leaf whose URIs disagree on the cluster, node or role, or name one domain twice. A build from before this task reads only the first URI, so a one-domain node keeps a leaf with one. Define the server name by which a dialer asks a node that holds several leaves for the one it needs.
- **The observer's key.** `ObserverEntryV1` names node, incarnation, region, addresses and capabilities, and no key. Add `ObserverEntryV2` with the observer's public key, encoded as `VoterRecordV1` encodes a voter's, and `ObserverCatalogV2`, whose attested message covers it. Discovery pages keep their `V1` entries, since a client needs no observer's key. No daemon produces or reads a catalog yet, so nothing stored has to be converted.
- **The allowed-domain rule,** as a pure function of the leaf's identities, the presented key, the bound role and each hosted domain's records, following the table of design Section 3.4:
  - a voter, from `GroupConfigurationV1`: node, incarnation and key;
  - an observer or event relay, from a verified `ObserverCatalogV2`: node, incarnation and key;
  - a staging learner, from the successors of the domain's open prepared transition: node, incarnation and key. The function takes them as an input. The record that names them is task-d42's, and until it exists the input is empty and no learner is admitted;
  - a node's own frontend as a collector, from whichever of the configuration and the catalog names the node: node and incarnation. Its key is under no record, so the check says so rather than comparing it with the node's;
  - an external collector, whose node no record of the domain names: the one domain its handshake names, until task-m02 defines its grant.

  The rule also applies the committed-voter rule of Section 10.1 in each domain, and gives a connection without the capability at most the domain its `Hello` names.
- **The configuration.** A `[[domain]]` array in the daemon configuration (manifest, endpoint catalog, projection root, checkpoint directories, grants and policy per domain). The listeners, identity and journal root are process-wide, and the current flat form is the one-domain case. Limits follow design Section 19.3: replicated semantic limits, such as the request byte bound and the command-table capacity (task-d05), belong to the domain; lanes, receive budgets, caches and dial budgets are process-wide, each with the per-domain share task-t02 enforces.
- **The genesis leader.** An optional `initial_leader` in the genesis manifest, under its signature. A build that does not know the field would drop it, pin another digest and start from another ballot, so a manifest that names one carries a new protocol version, as `features` and `restores` do (design Section 10.2).

**Acceptance:** Golden vectors round-trip both frame versions, a leaf with one URI and with several, and the `V2` catalog. A domain-naming frame on a connection not negotiated for it is a protocol violation. The allowed-domain function:

- returns {A, B} for a voter committed in A and B but not C under a leaf that names all three, and {A} when the leaf names only A;
- admits a voter whose committed incarnations in A and B differ, each under its own URI;
- excludes a wrong incarnation, a wrong key and a wrong role;
- returns {A} for an observer listed only in A's catalog, and nothing for the same node and incarnation under a different key. With the comparison of keys removed, that case is admitted (negative control);
- returns nothing for an observer from a `V1` catalog, from one whose attestation does not verify, or from one whose key was changed after it was attested;
- returns {B} for a learner that only B's prepared transition names, nothing for the same learner under a different key, and nothing when no transition is open;
- gives no observer or learner a domain from a voter configuration, and refuses one whose node is a committed voter in that domain;
- returns, for a node's own frontend, the domains among its leaf's in which the node is a voter or an observer at that incarnation, whatever key the collector's leaf certifies, and nothing in a domain that has the node at another incarnation;
- returns at most the `Hello`'s domain without the capability, with the same key check.

Configuration rejects unknown fields, duplicate domain identities, and two domains sharing a projection root or a checkpoint directory. A manifest naming an `initial_leader` that is not a voter fails verification, as does one that names a leader at an older protocol version, and a build from before the field refuses the new version. A manifest without the field verifies to the same digest and genesis ballot as today. The existing one-domain configuration parses unchanged.

**Review boundary:** No routing, issuance, storage sharing or runtime change. Nothing inside a domain's protocol changes. A certificate still reaches only the domains it names (design Section 20.4).

<a id="task-t02"></a>
### task-t02: Route one endpoint's connections and frames by domain

**Prerequisites:** task-t01, task-31, task-32, task-42, task-d03, task-d122, task-d171.  
**Design:** Sections 3.3, 3.4, 11.3, 19.2, 19.4.

**Implement:** The endpoint holds one domain and refuses any other at the handshake; `LinkKey::Replica` names a node and incarnation but no domain; `PeerBinder` holds one committed configuration and one domain, and reads only a leaf's first identity URI; and transport events carry no domain.

- **The hosted set.** Give the endpoint a hosted-domain set that can change while it runs. An API connection is accepted for any hosted domain, and its events are tagged with that domain for the runtime to route. Before the caller is authenticated, the refusal for an unhosted domain is indistinguishable from an unauthorized one. The bind check the transport makes before the runtime sees a caller (task-d122) uses the named domain's own verification settings and its own "fresh until" instant, so a domain whose policy may be stale refuses binds alone.
- **The binder.** It becomes a map from domain to each role's authority source, and computes each connection's allowed-domain set (task-t01) at the handshake and again whenever a source changes in any hosted domain: a configuration install, an observer catalog, a prepared transition opened or closed, or a collector grant. The dialing end applies the same rule to the leaf it is shown.
- **Links.** On the peer plane a pair of nodes keeps one connection set for each bound role, carrying every domain both host in that role. Identity is keyed on the transport's connection handle, never on addresses or QUIC connection-ID bytes. The link of a voter is keyed by its node and key and no longer by one incarnation, since the domains may have different ones.
- **Routing.** An incoming peer frame is routed by the domain it names after one lookup in the set, with the provenance of the incarnation the leaf names there; outside the set it is dropped and counted by reason. An outgoing frame names its domain in the frame and as its fair-queue group.
- **Budgets.** The group caps of the lanes (64, and 16 on bulk), the receive budget and the connections' windows (task-d171) stay node-wide, with a per-domain share, so a domain over its share is refused and other domains are not.

**Acceptance:** Two domains between the same two nodes use one connection set, counted. A peer committed in A and B that sends a frame for C has it dropped and counted while A and B continue on the same connection. Installing a configuration that removes the peer from B stops B's frames at once and leaves A's flowing, although its leaf still names B. An observer listed in A only receives A's finalized frames and has its B frames dropped; a second credential for it at the same incarnation under another key reaches neither; and a catalog that gives it a new key stops the old one's connection without waiting for its leaf to expire. A learner that B's prepared transition names reaches B's staging path and nothing in A. An API client naming an unhosted domain and one naming a hosted domain it may not use see the same refusal. One domain saturating its share does not delay another domain's control frames, and one domain's stale policy does not refuse another's binds. Negative controls: routing before the allowed-set lookup admits the C frame; a connection keyed by address breaks under migration in the packet simulation (task-32).

**Review boundary:** No per-frame cryptography or address-based identity. A connection on the API plane, a collector's included, still binds one domain. What evidence is counted, and when a command is established, are unchanged.

<a id="task-t03"></a>
### task-t03: Share one journal and store across a node's domains

**Prerequisites:** task-t01, task-j04, task-j08.  
**Design:** Sections 3.4, 17.3, 17.15, 17.16.

**Implement:** The storage core is already multi-stream: `JournaledStore` keeps a map of domains, `append_pending` groups one record per stream into one synced write, and a test shows two domains sharing that write. The serving composition is not. `JournaledDomain` owns the store by value, and flushing returns every domain's events to whichever domain asked. A barrier is told apart by incarnation, boot and sequence. The voter, the runtime and the applier each allocate from a fixed range of sequences that starts afresh at every boot (`BarrierAllocator`), so two domains in one boot issue the same barriers and collide in a grouped write as `DuplicateBarrier`. `LocalCheckpointStore::reclaim` deletes every image in its directory except the one it keeps, and the shared images of a forgetting floor (`SharedImageStore`) are kept in one directory too. Genesis initialization refuses a journal that already maps any stream. Add domain-scoped handles over one shared writer, routing each domain's flushed events and frontiers to it alone; barriers unique across the process, by one boot identity for the process and one allocator for each range that every domain draws from, so no start can issue an earlier boot's barrier; a separate redb root and separate checkpoint directories per domain, enforced at open; an attach intent that verifies a new domain's genesis and adds its stream to an existing node journal without re-initializing it; and enumeration at startup that cross-checks attached streams against configuration, reporting and keeping a mapped stream with no configured domain rather than deleting it.

**Acceptance:** N domains are grouped into one synced write with distinct barriers. Each domain observes only its own events, frontiers and watch progress. A crash between the grouped write and materialization recovers every domain to its durable head, under the replay profile (the default) and under strict. One domain's checkpoint reclamation leaves every other domain's images in place. A domain is attached to a journal already serving another. A journal fail-stop stops every domain on it and reports the list, and so does a failed write of one domain's projection. After a restart no barrier equals one an earlier boot issued on any stream. Negative controls: per-applier allocators produce `DuplicateBarrier` in a grouped write; a shared checkpoint directory is refused at open.

**Review boundary:** No shard-set routing or writer pool, which is task-j07's. No repair or restart of one domain's storage while the others serve: a storage failure stops the process. No change to journal-first ordering or durability within a domain, and no cross-domain snapshot or checkpoint.

<a id="task-t04"></a>
### task-t04: Host several domains in one coordd process

**Prerequisites:** task-t02, task-t03, task-41, task-d02, task-d03.  
**Design:** Sections 3.4, 10.1, 13, 20.4, 22.1, 22.3.

**Implement:** `coordd` places one configuration and builds one store, voter, frontend, peer plane and serving task. Its serving loop already runs one domain as one task. Extract the per-domain open path (verified genesis, placement, attach, recovery, frontend, peer resolution) and run one task per configured domain under a supervisor that owns the process-wide parts: node identity and leaf renewal (task-d02), the endpoint and its routing (task-t02), re-dial per peer rather than per domain (task-d03), the shared store (task-t03) and diagnostics. The node issuer grants a leaf for several domains, each through that domain's own rule (design Section 10.1), and a renewal keeps every domain the leaf names; today it signs one domain a leaf, and the node refuses a renewal that names another. The node's own leaf has to name every configured domain, and `coordd` refuses to start where it does not. The admin socket serves the process, and a request on it names its domain. The domain set is fixed at start, and the process may still exit when any domain task fails; failure isolation and run-time attach are task-t09's. Startup, status and diagnostic lines carry `domain=`. Metrics map domains onto the bounded shard labels in place of the hard-coded shard zero, never onto per-domain labels. `init`, `backup`, `restore` and `inspect` take `--domain` when a node hosts more than one.

**Acceptance:** One process serves three domains through one API port and one peer port. One leaf renewal serves every domain. The issuer refuses a request in which one of the domains has no rule for the workload, and signs nothing narrower in its place. A node whose leaf lacks a configured domain does not start, and says which. A peer hosting two of the domains is re-dialled once, not once per domain. An idle domain holds no worker pool or full cache of its own, and metric label cardinality is bounded independent of domain count. The one-domain configuration and the existing CLI tests pass with only the `domain=` prefix added.

**Review boundary:** Failure isolation and run-time attach and detach are task-t09's, leadership placement is task-t05's, and the SDK and CLI are task-t06's and task-t07's. Rotating the key of a node that hosts several domains is task-m03's. No cross-domain command, and no change inside a domain's protocol or storage rules.

<a id="task-t09"></a>
### task-t09: Isolate domain failures and attach domains at run time

**Prerequisites:** task-t04, task-d13.  
**Design:** Sections 3.4, 13, 17.15, 22.1.

**Implement:** After task-t04 any domain task's end ends the process, so one tenant's divergence takes every tenant on the node down, and the domain set is fixed at start. Give each hosted domain its own lifecycle under the supervisor. A domain task that ends fenced or diverged is stopped, its listeners' routing for that domain is withdrawn with a named reason, and it is reported; the other domains keep serving. The process exits only on a process-wide failure: a storage failure, whether of the journal or of any domain's own store, an expired node leaf or a failed supervisor. A diverged domain stays stopped across a restart by task-d13's marker, which is then the domain's and not the node's. Adding a domain while the process runs is an explicit operator action. It first obtains a leaf that names the domain, presents it, and re-dials the peers that share the domain, since a connection made under the earlier leaf does not reach it. Then it attaches the domain through task-t03's attach path and task-t04's open path, and adds it to the endpoint's hosted set only once it is ready. Detaching one withdraws it from the hosted set, stops its task and deletes nothing; its journal stream and redb root stay for inspection or re-attach. Readiness and diagnostics report each domain's lifecycle separately from the process's.

**Acceptance:** Of three hosted domains, one made to diverge is stopped while the other two keep serving requests and elections, and its clients receive the named refusal rather than a hang. After a restart it is still stopped, and the other two serve. A storage failure, in the journal or in one domain's projection, still ends the process and names every domain it stopped. A domain attached at run time serves without a restart and without a ballot change in the others; a detached domain stops serving, its data remains, and re-attaching it recovers from its durable head. Negative control: with isolation removed, the divergence ends the process.

**Review boundary:** Lifecycle and supervision only. No cross-domain recovery, no automatic re-attach of a stopped domain, and no deletion of a domain's data, which stays an explicit operator step outside this task.

<a id="task-t05"></a>
### task-t05: Place and move leadership per hosted domain

**Prerequisites:** task-t01, task-t04, task-d01.  
**Design:** Sections 3.4, 4.2, 10.2, 10.3.1.

**Implement:** The genesis ballot's leader is the lowest-identity voter of every domain (`genesis_ballot` in `coordd`), so domains that share voters all start led from one node. Election jitter is keyed by replica alone (`Election::new`'s salt), which would then hand every domain of a failed leader to the same survivor. Honor the genesis manifest's `initial_leader` (task-t01) for the genesis ballot, derived identically on voters and frontends from the committed configuration. Derive election jitter from the domain as well as the replica. Make the operator's campaign request (task-d01) name a domain, as a request on the node's admin socket; `SIGUSR1`, which names none, stays only where the process hosts one domain. Report each domain's current leader.

**Acceptance:** Three domains on nodes a, b and c with initial leaders c, b and a come up led that way. Stopping c starts recovery in its domain alone; the other two change no ballot and keep serving. With identical voter sets and no initial leaders, repeated seeded failovers do not place every domain on one survivor. A campaign request for one domain on one node moves that domain only. A manifest without `initial_leader` behaves exactly as today.

**Review boundary:** No automatic rebalancing or latency-driven placement (task-m04), and no quorum table (task-m01). Recovery and promise rules stay task-26's.

<a id="task-t06"></a>
### task-t06: Address several domains from one Rust SDK process

**Prerequisites:** task-t01, task-34, task-37, task-j10.  
**Design:** Sections 3.4, 6.5, 11.5, 19.4.

**Implement:** The SDK binds one domain per `ClientInstance` and one pool per endpoint, and an API connection binds one domain in its handshake. Add a multi-domain client over the existing lifecycle: one credential source shared by every domain, and, per domain, a client instance, session binding (task-37), stable invocation state and a bounded pool keyed by endpoint and domain, under an aggregate bound so adding domains cannot multiply connections without limit. Resolve a domain's endpoints from its signed catalog or bootstrap response. Return typed errors for a domain unknown locally, a domain refused by the node, and a session not established. Persisted instance state stays per domain, and restoring one domain's state into another is refused.

**Acceptance:** One process sends requests to two domains hosted on the same nodes, and each keeps its own invocation identities, retry floors and resolution. A retry presented to the wrong domain is refused locally. Revoking the session in one domain leaves the other serving. Connections stay within the aggregate bound as domains are added. Beyond each domain's session binding there is no token exchange per request or per domain.

**Review boundary:** No cross-domain request, transaction or ordering, and no implicit default domain.

<a id="task-t07"></a>
### task-t07: Select domains in coordctl and report them from coordd

**Prerequisites:** task-t05, task-t06, task-40.  
**Design:** Sections 3.4, 8.2, 20.3, 22.1.

**Implement:** `coordctl` has login, refresh, logout and status against a broker, and the operator commands `feature`, `state`, `session` and `catch-up`, which reach one node through its admin socket and act on the one domain it hosts. Add a `--domain` argument, required by every domain-scoped command and never defaulted to the first configured domain. An operator command that names no domain keeps working against a node that hosts one, and is refused by a node that hosts several. Keep per-domain session state in the secure store keyed by broker and domain, beside the broker-level login and its refresh family. `status` shows per-domain session state without secrets. `domains` lists the domains the caller's bootstrap catalogs name. `leader campaign --domain D` asks the node behind the admin socket to campaign, through task-t05's per-domain trigger. Like the other operator commands it is local, and open only to whoever the socket's permissions admit; it is logged with its domain, not replicated, and refused where the node is not a voter of D. Add `coordd domains`, listing a node's hosted domains with each one's phase, role and leader.

**Acceptance:** One browser login serves sessions in two domains; broker-level refresh stays serialized as task-40 requires. A domain-scoped command without `--domain` is refused with a named error. A campaign request is refused at a node that does not host the domain or does not vote in it, and leaves the node's other domains' ballots alone. No network listener takes one. No token or key appears in arguments, output or logs. Login, refresh, logout and status behave as before for a caller that names no domain.

**Review boundary:** No policy bypass for operators, no plaintext credential store, and no membership change from the CLI, which is task-m03's.

<a id="task-t08"></a>
### task-t08: Qualify multi-domain nodes on separate hosts

**Prerequisites:** task-t05, task-t07, task-t09, task-d04.  
**Design:** Sections 3.4, 13, 21.5, 22.2.

**Implement:** Extend `coord-harness provision` with `--domains` (distinct domain identities, a signed genesis per domain, optional initial leaders and voter subsets) over task-d04's `--hosts`. Add a multi-domain section to `docs/operations/multi-host-test.md`. Run a schedule of three nodes and three domains with leaders on distinct nodes: stop each node in turn, make one domain diverge, send a peer frame for a domain its sender is not committed in, and dial as an observer under a second key at a listed incarnation. Replacing a node in one domain's configuration is added once task-d41 lands, and listed as pending until then.

**Acceptance:** Every domain on a node uses the same single API port and single peer port. Stopping a node starts recovery only in the domains it led, and the others serve throughout. The unauthorized peer frame is dropped and counted on real daemons, the second observer key is admitted to no domain, and the diverged domain does not affect the other two. Journal syncs per committed command across three domains are recorded against a three-process baseline, and the measurement feeds task-j07 rather than asserting a fixed ratio. The runbook is followed once on three real hosts.

**Review boundary:** Test tooling and evidence only; `coord-harness` stays test-only. No throughput claim beyond what was measured.

## After beta: production

What is already on `main`:

- **task-62:** the harness and the published rows. The impaired and region-loss rows have not run ([results](operations/wan-results.md#the-rows-that-were-not-run)). The milestone run on real hosts is held in #480.
- **task-d04:** the tooling and the runbook. The run on three real hosts has not been done.

<a id="task-j07"></a>
### task-j07: Validate multi-group batching and resource isolation

**Prerequisites:** task-j03, task-j05, task-31, task-t04.  
**Design:** Sections 1, 17.3.3–17.3.4, 17.15, 11, 21.

**Implement:** Many sparse plus hot groups on bounded shard set; scheduling/sync/queue/materialization/checkpoint/index/rewrite/rejection metrics. Node-wide budgets prevent per-idle-domain full caches/threads. Evaluate explicit versus internal grouping without extra idle timers.

**Acceptance:** Reproducible low-load/saturation results retain within-domain ordering, bounded memory and no artificial idle wait. Shard failure blast radius explicit. Compare equivalent single-store reference, record whether writer pool helps or adds queueing.

**Review boundary:** No universal throughput/latency assertion or consensus choice justified by one microbenchmark.

<a id="task-o01"></a>
### task-o01: Specify finalized frames and observer capabilities

**Prerequisites:** task-02, task-03, task-28, task-49.  
**Design:** Sections 3, 6.7, 6.9.2.

**Implement:** FinalizedFrameV1 origin/epoch/execution/revision/digest, complete events/common state/authorization transitions and capability snapshots. Specify exporter eligibility/source continuity and Rust/Go vectors/reference observer.

**Acceptance:** Model excludes speculation, missing history/mixed restore identities and fake KV advancement for non-KV state. Relay cannot advertise MVCC/promotion eligibility. Bounded chunking exposes no partial revision.

**Review boundary:** No private voter-journal streaming or hash-as-Byzantine-proof claim.

<a id="task-o02"></a>
### task-o02: Build MVCC observer install, catch-up and serving lifecycle

**Prerequisites:** task-o01, task-j03, task-50.  
**Design:** Sections 6.7.2–6.7.4, 6.9.

**Implement:** Authorized inactive snapshot install, validated replay cursor, atomic common state/events/frontier, source resumption and reinstall on retention exhaustion using common materializer/profile. Scope identity/domain strictly.

**Acceptance:** Kill source/observer during install/replay and verify lineage/outcomes. Same KV revision with behind policy execution is not caught up. Wrong scope/voting rejected. Offline observer neither pins source obligations indefinitely nor gates mutations.

**Review boundary:** No leader eligibility, new voter authority or automatic promotion.

<a id="task-o03"></a>
### task-o03: Add regional relays, bounded fan-out and source failover

**Prerequisites:** task-o02, task-31.  
**Design:** Sections 3.3, 6.7.4.

**Implement:** Sparse loop-free sources, bounded fan-out/queues, subscription/snapshot admission, reconnect jitter and health. Resume same finalized prefix from another eligible source; no permanently required exporter.

**Acceptance:** Slow/disconnected region cannot consume all control/voter resources. Failover neither skips nor accepts conflicting prefix. Report total distribution versus voter-NIC cost. Retention loss returns explicit compaction/reinstall state.

**Review boundary:** No observer acknowledgement in write completion or cluster-wide observer mesh.

<a id="task-o04"></a>
### task-o04: Route Kine watches to observers with correct progress

**Prerequisites:** task-o02, task-48.  
**Design:** Sections 6.8, 6.4, 6.9.3.

**Implement:** Freeze exact Kine revision/fork, route eligible regional watches/fallback, historical/live attach, complete-revision resume, per-watch markers/cancellation and needed edge patch. Commit cross-language/bridge fixtures. Preserve strict per-selected-output authorization; ordered observer revocation replay supplements it.

**Acceptance:** Actual API server list/watch-gap, future/compacted start, events queued before progress, no-match filter, chunks/restart/source loss/compaction. No SQL polling or per-event external token exchange. Source head cannot outrun delivered frontier and permission barriers cannot be skipped.

**Review boundary:** No assumption old WaitForSyncTo or new EventBatch exists at wrong pin; healthy boot is not cache correctness proof.

<a id="task-o05"></a>
### task-o05: Add observer historical reads and authoritative read fences

**Prerequisites:** task-o04, task-18.  
**Design:** Sections 6.8.1, 6.9.

**Implement:** First authorized historical reads; then capability-gated ordered ReadFence with bound invocation/options/scope/execution/revision/permission and observer snapshot wait. Handle pin/compaction/source cancellation. Keep strict output authorization and current-read fallback.

**Acceptance:** Reject fence predating a later invocation, stale policy admission and newer data with old header. No indefinite wait after retention/source loss. Differential Get/List/Count/pages; feature off uses authoritative full read.

**Review boundary:** No unproved ReadIndex clone, stale current-read downgrade or token-only static permission cache.

<a id="task-o06"></a>
### task-o06: Qualify observer correctness and regional scaling

**Prerequisites:** task-o03, task-o04, task-o05, task-j05.  
**Design:** Sections 14.3, 21.4–21.6, 23.1.

**Implement:** Combined relay/Kine/policy/compaction/storage/network failures, event-only versus MVCC capability, and rising observer/subscriber load. Include acknowledged write then voter failure/source change.

**Acceptance:** Complete histories, bounded queues and resumable exact outcomes/revisions; event/read delay separate from mutation. Added unavailable observer changes no quorum/completion condition. Publish measured supported capacity, not physical infinity inferred from no protocol cap. Source switch preserves established result and history.

**Review boundary:** No quorum-fault-tolerance gain from observer count or hidden API-server freshness bypass.

<a id="task-m02"></a>
### task-m02: Make Kine a full epoch-aware trusted collector

**Prerequisites:** task-m01, task-33, task-48, task-c01.  
**Design:** Sections 3.2, 10.5.

**Implement:** Authorized Go client direct fan-out, exact completion, configuration refresh, stable retry, voter identity dedup and historical result handling. Shared language-neutral Rust/Go traces; optional local sidecar measured separately.

**Acceptance:** Identical decisions on lost/reordered/mixed path/ballot/epoch evidence. No normal serial directory lookup. Offline client never blocks activation. Partial client death repaired by voters; epoch retry does not duplicate mutation. Late valid old outcome is not blindly discarded.

**Review boundary:** No leader-only trust, loose majority or arbitrary public client as trusted collector.

<a id="task-m04"></a>
### task-m04: Implement conservative regional placement and quorum tuning

**Prerequisites:** task-m03, task-m02.  
**Design:** Sections 1.5, 10.3.1, 10.3.3.

**Implement:** Hard failure-domain constraints, current-set leader/fast-quorum scoring versus slower voter moves, dry-run explanations, operation identities, hysteresis/residence/rate limits and initial operator approval. Status not exclusively dependent on affected tenant.

**Acceptance:** Noise does not trigger storms; reject fast layout violating regional budget. Quorum changes use ballots, not local client rewrites. Interrupted work resumes idempotently. Repair needs neither removed node nor all observers.

**Review boundary:** No universal optimizer or automatic authority from latency measurements.

<a id="task-m05"></a>
### task-m05: Qualify client-aware membership under mixed failures

**Prerequisites:** task-m02, task-m03, task-m04, task-58, task-d01.  
**Design:** Sections 4.8, 10.3, 10.5, 21.5–21.6.

**Implement:** Competing operators, coordinator failure each handoff stage, stale/isolated Kine, delayed old completions/effects, stale disks, partial successor install, cert rotation and observer/checkpoint/GC faults. Include a committed key replacement (task-m03) interrupted at each handoff stage, including a coordinator failing after the seal and before activation: the replacement completes or the retired key stays refused, never both keys admitted, and the old disk stays fenced. Leader loss during a handoff needs the election task-d01 wires.

Include the evidence-conditioned handoff recovery branches and the explicit five-voter 2-2-1 whole-region-outage cases in Section 21.5, with fixed-fast-set loss, leader-region loss, a further survivor failure, and eventual authorized repair.

**Acceptance:** No two successors/mixed-epoch majority, lost completed outcome, revision rollback or authority resurrection. Dead client/observer never becomes required ACK. Terminal cut includes latent vote obligations. Report normal/degraded handoff interruption separately from ordinary message-delay bounds.

A surviving three-voter majority progresses only after required leader recovery, and only through a valid available path. Until redundancy is restored it has no further voter-failure margin; observers cannot substitute as voters. Report that interval and degraded latency.

**Review boundary:** No absolute availability when required authority is unavailable; DR is separately declared workflow.

<a id="task-62"></a>
### task-62: Build and run the matched native WAN benchmark matrix

**Prerequisites:** task-29, task-32, task-43, task-53, task-61.  
**Design:** Sections 14.1, 14.3, 22.3.

**Implement:** Reproducible warm/cold, loss/asymmetric RTT, hot writers, transactions, native leases and watch/snapshot driver under named durability. Reuse task-s04 optional fresh fixtures, not deferred storage instrumentation.

**Acceptance:** Publish scheduled/achieved load/errors/path rates/percentiles/samples/CPU/WAN/disk/queues. Isolate codec/transport with equal persistence/quorums. New journal/observer matrices are extended by task-j07, task-o06/task-q01; label reference results accurately. Experimental engines use separate fresh homogeneous clusters/profile.

Include the Section 21.5 five-voter 2-2-1 two-voter-region-loss schedules. Distinguish a live-leader slow path from leader recovery and a subsequently restored fast quorum; report per-region latency, queue growth and time to restore redundancy.

The harness has landed: `crates/coord-wan-bench` offers a seeded workload to a provisioned domain over the real client path with arrivals scheduled against absolute instants, `scripts/bench/wan-topology.sh` imposes the delay, loss, asymmetry and region loss between regions, and `scripts/bench/wan-matrix.sh` runs every row against one standing domain and indexes what it produced, recording a row it could not run as not run with the reason rather than as a zero. A report separates the wait before an operation started from the operation itself and from the whole thing, so a harness that cannot keep up widens a reported distribution instead of shortening the window; every metric it did not read is absent with a reason and never a zero; and `--durability` is required, because a number without one is not a result. How to run a row and how to read it is `docs/operations/wan-benchmarks.md`; the results are `docs/operations/wan-results.md`.

Running it found five defects the certification suite could not, each of which became findable only once the one before it was fixed: a follower that forgot a command the leader was about to name and wedged its domain for good; a leader that discarded every acknowledgement arriving before its own proposal and so lost the fast path under concurrency; a replica that stopped asking for a payload it was waiting on once its domain went idle; a voter's acknowledgement for a peer-learned command handed to the wrong collector, which lost about one operation in two hundred; and -- once that straggler was fixed and the matrix ran eight times faster -- a voter that filled its command table and never emptied it again, refusing every read its own frontend served for the rest of the run. All five are fixed, with a regression test and a verified negative control each, and all five are written up in `docs/archive/tuplesky-alpha-impl-notes.md`.

A sixth was published with the matrix rather than hidden in it and has since been closed, and closing it took two fixes rather than one. The published finding was a replica that fell behind, recovered but not quickly, and lost about three operations in ten of the read-heavy rows to the caller's deadline while it did. The first half of the cause is the catch-up path: a replica repeated its bounded payload ask whenever the count of what it was missing moved, which -- because that count moves when a command arrives by identity as well as when a payload arrives -- is on nearly every turn under load, so the bulk lane the transfer was separated onto filled with answers to asks already superseded and the replica fell further behind for having asked. A replica now asks again when its last batch was answered in full and otherwise on the retry floor.

The second half was not in the catch-up path at all, and only became total once the asks were paced: the drive loop polls the peer plane and the caller's plane in a biased select, peer first, and on a busy domain the peer plane is ready on every poll -- so one voter served 4560 api events and then not one more while its peer arm took another 80000, and every caller bound to that frontend waited out its deadline against a node that was otherwise working. The bias is a budget now. With both, the re-run matrix answers every operation it offers except a handful that meet the ten-second deadline on a saturated domain, where the published run lost 113 to 126 of 400 on every read-heavy row. The impaired rows and the Section 21.5 five-voter 2-2-1 region-loss schedules need `NET_ADMIN` and iproute2, which the environment the published rows were run in does not have; they are recorded as not run, and the runner takes them unchanged on a host that does.

The rows still recorded as not run, and any reference result published again, wait on task-d45 through task-d49 and task-d51 through task-d54, so that the matrix measures the protocol rather than the sync chain and the history scans those tasks remove (the [throughput amendment](archive/tuplesky-alpha-prs-plan.md#amendments)). This cannot be a prerequisite edge: task-c01 and task-c02 came out of this task's first runs, and the throughput tasks build on them (task-d46 depends on task-c02 through task-d06, and task-d49 on task-c01 through task-d07 and task-d03). A result taken before task-d49 merges is labelled with the commit it ran on and is not a reference result. Until task-d51 merges, a node with local checkpoints at their default (`limits.checkpoint_after_records = 4096`) stalls its domain thread for every export, for 1.1 to 2.5 s at a 365,000-record projection and longer as it grows, so a throughput row taken with that default is not reproducible: such a run sets `checkpoint_after_records = 0` and says so.

**Review boundary:** Optimizations are separate measured follow-ups. No nondurable headline or implicit default/migration change.

<a id="task-d04"></a>
### task-d04: Provision a multi-host test domain and write its runbook

**Prerequisites:** task-43, task-48, task-d03.  
**Design:** Sections 10.2, 20.4, 22.1–22.2.

**Implement:** `coordd` itself has no single-host assumption: it binds any address, learns peers from the signed endpoint catalog, which may carry DNS names or IP literals, and verifies identity from certificates. Provisioning does: `coord-harness provision` writes catalog addresses and listeners on `127.0.0.1` with random ports, node, collector, edge and token-service certificates whose only IP SAN is loopback, absolute paths under one run directory, and `up` spawns every voter locally; the harness token service refuses to bind anything but loopback. Add `--hosts n1=host:api_port:peer_port,...` to `provision`, each host an IP literal or a DNS name: catalog entries carry the given addresses; each node's `coordd.toml` listens on the given fixed ports; node and collector certificates carry the host's IP or DNS SAN beside the URI SAN, under the same key so the genesis stays valid; the edge and token-service certificates carry their hosts; and each `nN/` directory is a self-contained bundle whose paths do not require the same absolute location on every host (a documented install prefix is acceptable; the daemon's configuration schema is not changed for this). Give the test-only token service a `--listen` with a matching SAN, keeping it test-only. Add a per-node start (`coord-harness start --node N`, or document running `coordd` directly with `phase=live` as the ready marker). Write `docs/operations/multi-host-test.md`: build, provision on one host, copy the bundles, firewall ports (UDP for the API and peer planes, TCP for the token service and the edge), time sync within the five-second token tolerance, init and start order, the `peers connected=` and `phase=live` markers, running `kine-coord` and the certification suite from another host, killing and restarting a voter, stopping, and the known limits (the leader is the lowest node id until task-d01; no leaf renewal until task-d02; storage growth until history garbage collection is driven by the daemon).

**Acceptance:** A provision with three distinct non-loopback addresses on the local range (for example `127.0.0.2` through `127.0.0.4`, so the test runs on one CI runner while exercising non-default SANs and catalog entries) comes up, serves a request through Kine, and rejoins a killed and restarted voter (task-d03). Provisioning without `--hosts` is byte-for-byte what it was, and the Kubernetes certification workflow still passes. The runbook is followed literally once on three real hosts and the markers it names are recorded in the document. `coord-harness` stays test-only in the production dependency graph.

**Status:** The tooling and runbook merge with the real-hosts run recorded as not done. That run is the maintainer's, on their own test nodes, on a build carrying task-d03's both-lanes re-dial, task-d01's restart rule and task-d05's bounded recovery (or without restarting or losing the leader host); it lands as a follow-up documentation PR on task-d04, and task-d04 stays open until it does.

**Review boundary:** Test tooling and documentation. No production provisioning tool: signed genesis, catalog signing and node issuance for production remain task-42/task-43 and task-65 concerns. No weakening of identity checks or of the token service's test-only status, and no change to `coordd` beyond what a relocatable bundle strictly needs, which is expected to be nothing.

<a id="task-q01"></a>
### task-q01: Produce the combined durable WAN/Kine qualification report

**Prerequisites:** task-j07, task-j08, task-o06, task-m05, task-63, task-64, task-d45, task-d46, task-d47, task-d48, task-d49, task-d51, task-d52, task-d53, task-t08.  
**Design:** Sections 14.3, 21, 23.1.

**Implement:** Fixed/changing membership, realistic Kine object churn, replicated native leases, current/historical reads, observer watches, snapshots and actual auth. Collect complete build/config/source identifiers, raw measurements, model/trace coverage, history checks, limits and supported deployments. Include all upstream-issue schedules and post-completion observer source failover.

**Acceptance:** Both journal profiles meet the combined gate before task-66: the replay-backed profile, the default since task-j06's gate was met, and strict, which stays supported by naming it. Measure real cross-group sync amortization and event offload, not assumed improvement. State exact Kine pin/fork. ReadFence only enabled with its gate. The replay profile is in this report's matrix as the default (task-j06, amended Dec 11; before it, the profile was absent or disabled unless task-j06 was accepted). Retain independent redb/Fjall experimental distinction. Local document checks are not release evidence.

Require the named 2-2-1 region-loss schedules and privileged API-server/Kine edge tests, not only a generic single-node-failure test or successful Kubernetes boot.

**Review boundary:** Evidence/release review, not changing semantics to hide faults, suppressing failing schedules or folding correctness fixes into an omnibus report.

<a id="task-64"></a>
### task-64: Run mixed-fault qualification and automatic minimization

**Prerequisites:** task-09, task-27, task-32, task-40, task-48, task-53, task-57, task-58, task-60, task-d01, task-d03, task-d05, task-d06, task-d07, task-d08, task-d09, task-d10, task-d11, task-d12, task-d14, task-d15, task-d18, task-d19, task-d20, task-d21, task-d22, task-d23, task-d24, task-d25, task-d26, task-d27, task-d28, task-d29, task-d30, task-d31, task-d32, task-d33, task-d34, task-d35, task-d36, task-d37, task-d38, task-d39, task-d40, task-d41, task-d42, task-d43, task-d44, task-d45, task-d46, task-d47, task-d48, task-d49, task-d51, task-d52, task-d53, task-d56.  
**Design:** Sections 12, 21, 23 G6.

**Implement:** Minimize combined storage/network/clock/issuer/queue/format/lease/watch/handoff faults. Retain actual redb reference suite and reusable oracles; composed journal and observer integration is explicitly exercised by later qualification. Leader loss and re-election under every fault class is in the matrix, which is why task-d01 is a prerequisite: before it a leader-region outage is an outage of the domain, and the matrix would measure the absence of an election rather than its safety.

**Acceptance:** Each failure yields replay/minimal regression; all stated invariants hold for declared matrix. Known faulty variants still detected. Scope actual engine/platform/uncontrolled scheduling rather than claiming simulator proof.

**Review boundary:** No retry-until-green, unexplained flaky quarantine or hidden protocol changes. No compulsory Fjall production qualification.

<a id="task-65"></a>
### task-65: Package and qualify supported deployment targets

**Prerequisites:** task-43, task-48, task-59, task-60, task-61, task-d02, task-d04.  
**Design:** Sections 16, 22.1–22.2.

**Implement:** Reproducible Linux x86_64/aarch64 server artifacts, supported CLI stores, locked containers/service units, firewall/secret examples and platform matrix; incorporate declared journal/observer roles/profile readiness in integrated release.

**Acceptance:** Actual filesystem crash/reopen, AWS-LC/TLS, UDP, credential store and install/upgrade smoke tests on claimed targets. Unprivileged runtime and local admin defaults. Production excludes experimental/model/test-crypto linkage. A packaged node renews its own leaf across a service restart and an issuer outage shorter than the renewal window (task-d02); no supported target relies on an operator restart to pick up a renewed leaf.

**Review boundary:** Cross-compilation is not qualification; no implied Windows support or copied local workspace tooling.

<a id="task-66"></a>
### task-66: Close security, supply-chain and production release gates

**Prerequisites:** task-58, task-59, task-60, task-63, task-64, task-65, task-d02, task-q01.  
**Design:** Sections 1.2, 15, 23.

**Implement:** Final threat-model/source-extension evidence index, SBOM/license/advisories, exact conformance scope/WAN results and operator drills with sign-offs. Include the strict shared-journal, observer and client-aware report from task-q01.

**Acceptance:** No unresolved safety-critical finding, unreviewed dependency exception or missing permanent-replacement/floor evidence. Production excludes simulator keys/bypasses. State exact supported profiles/limits; task-j06 replay mode remains off unless separately accepted/included. redb is the production state engine. The three runtime gaps the task PRs recorded have closing evidence, not a note: genesis verified against the admin key at `init` and at start (task-43), every adopted ballot surfaced to the store (task-d01), and a serving node renewing its own leaf (task-d02).

**Review boundary:** Evidence assembly, not omnibus last-minute implementation. No second-engine production approval, migration or unsupported capacity claim.

## Left over from finished tasks

As the archived entries record them. They were not checked against the code again for this list. What the implementation notes left open is in [#488](https://github.com/tuplesky/tuplesky/issues/488).

| Task | What is left |
|---|---|
| [task-d25](design/tuplesky-prs-plan.md#task-d25) | Before a release that promises a rolling upgrade from a catch-up page of 64: put the page size in the ask, or put the page of 125 behind an activation |
| [task-d26](design/tuplesky-prs-plan.md#task-d26) | Two counters need a test through their caller: the bench's classification of a call and the stage's count of a frame |
| [task-d80](design/tuplesky-prs-plan.md#task-d80) | Optional: answer or stop on a proposal for a command pending at COMMIT under other dependencies |
| [task-d82](design/tuplesky-prs-plan.md#task-d82) | A newer boot of a peer displaces its old connection, if the first step leaves a gap worth it |
| [task-d101](design/tuplesky-prs-plan.md#task-d101) | Option 3, followers apply the leader's write set, only if a reading shows it is needed |
| [task-d102](design/tuplesky-prs-plan.md#task-d102) | The batched round across domains |
| [task-d106](design/tuplesky-prs-plan.md#task-d106) | Carry a Sync's dependency at COMMIT, to keep the Sync small |
| [task-d116](design/tuplesky-prs-plan.md#task-d116) | The simulator's fold check, two cases of the equality test, and boot readings at 20,000 and 300,000 commands |
| [task-d120](design/tuplesky-prs-plan.md#task-d120) | Two give-ups at three voters not traced (seeds 880 and 9857 of the targeted schedule) |
