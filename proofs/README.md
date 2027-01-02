# The Verus proofs (task-d137 to task-d140, task-d142, task-d143)

[Verus](https://github.com/verus-lang/verus) proves, for every input and
every order of calls, that a function keeps the contract written on it. This
directory says what is proved, what the proofs take on trust, and which
changes they must reject. The plan entries are
[task-d137](../docs/design/tuplesky-prs-plan.md#task-d137),
[task-d138](../docs/design/tuplesky-prs-plan.md#task-d138),
[task-d139](../docs/design/tuplesky-prs-plan.md#task-d139),
[task-d140](../docs/design/tuplesky-prs-plan.md#task-d140),
[task-d142](../docs/design/tuplesky-prs-plan.md#task-d142) and
[task-d143](../docs/design/tuplesky-prs-plan.md#task-d143); TIP-0002 has the
rest of the programme
([docs/tip-0002-verification.md](../docs/tip-0002-verification.md)). The
bounded checks beside them, with Kani, are in [kani.md](kani.md).

| File | What it is |
| --- | --- |
| [`proofs.toml`](proofs.toml) | The crates proved, and the mutants the proofs must reject. |
| [`trust.toml`](trust.toml) | Every assumption, and every precondition left to code Verus does not check. CI compares it with the sources, their text included. |
| [`retired.toml`](retired.toml) | The tests that a proof replaced, each with its proof, the premises, the tests that remain and a mutant. |
| [`laws.rs`](../crates/coord-types/src/laws.rs) | The laws of a derived `==` and a derived order, as macros for any crate; [`laws/trusted.rs`](../crates/coord-types/src/laws/trusted.rs) is all they assume. |
| [`ids/proof.rs`](../crates/coord-types/src/ids/proof.rs) | Those laws for each identifier, counter and digest. |
| [`capability/proof.rs`](../crates/coord-core/src/capability/proof.rs) | What a sealed result says. |
| [`outbox/proof.rs`](../crates/coord-core/src/outbox/proof.rs) | What the outbox's contracts mean, and the lemmas behind them. |
| [`quorum/proof.rs`](../crates/coord-consensus/src/quorum/proof.rs) | What a quorum is, and that quorums meet. |
| [`phase/proof.rs`](../crates/coord-consensus/src/phase/proof.rs) | What a normal-operation guard establishes. |
| [`vote/proof.rs`](../crates/coord-consensus/src/vote/proof.rs) | What a vote set counts, and what it may learn from it. |
| [`graph/proof.rs`](../crates/coord-consensus/src/graph/proof.rs) | What a path digest is evidence of, the path log, and closures; [`trusted.rs`](../crates/coord-consensus/src/trusted.rs) is what they assume of the hash. |
| [`ballot/proof.rs`](../crates/coord-consensus/src/ballot/proof.rs) | What a replica promised, and what it may still admit. |
| [`recovery/proof.rs`](../crates/coord-consensus/src/recovery/proof.rs) | What an order of a selection's entries is, and that only a cycle has none. |
| [`recovery/selection.rs`](../crates/coord-consensus/src/recovery/selection.rs) | What a selection carries, and that a slow decision survives it. |
| [`recovery/order/proof.rs`](../crates/coord-consensus/src/recovery/order/proof.rs) | What the order check asks of a possible fast decision. |
| [`recovery/fast.rs`](../crates/coord-consensus/src/recovery/fast.rs) | That a fast decision survives a selection, and that no selection makes a cycle. |
| `feature`, `replay`, `speculation` and `learner`, and what `catch_up` keeps since a boot, each with a `proof.rs` | What each decides alone, without the command table. |
| [`commands/proof.rs`](../crates/coord-consensus/src/commands/proof.rs) | What the command table is, what each operation makes of it, and what holds over a run of them; [`index.rs`](../crates/coord-consensus/src/index.rs) is what they assume of its maps. |
| [`summary/proof.rs`](../crates/coord-consensus/src/summary/proof.rs) | What the ledger of durable records says, the batches in flight included, and which record of a command wins. |
| [`forgetting/proof.rs`](../crates/coord-consensus/src/forgetting/proof.rs) | What a machine may drop of a command's history, and when. The leader's and the follower's own parts are in [`leader/history/proof.rs`](../crates/coord-consensus/src/leader/history/proof.rs) and [`follower/history/proof.rs`](../crates/coord-consensus/src/follower/history/proof.rs). |
| [`follower/durability/proof.rs`](../crates/coord-consensus/src/follower/durability/proof.rs) | Which rows an acknowledgement claims, and that they are durable when it leaves. |
| [`submission/proof.rs`](../crates/coord-consensus/src/submission/proof.rs) | What a submission is to a replica, and that a payload held is of its command's facts. |
| [`follower/restart/proof.rs`](../crates/coord-consensus/src/follower/restart/proof.rs) | What a follower rebuilds from its rows is what they say. |
| [`catch_up/proof.rs`](../crates/coord-consensus/src/catch_up/proof.rs) | What is pulled from a donor is bounded, compared, and runs in the donor's order. |
| [`summary/pages/proof.rs`](../crates/coord-consensus/src/summary/pages/proof.rs) | A recovery report cut into pages and put together again is the report that was cut. |
| [`reporting/proof.rs`](../crates/coord-consensus/src/reporting/proof.rs) | What a voter says of each command in its recovery report, and that it keeps what the voter accepted and decided. |
| [`campaign/proof.rs`](../crates/coord-consensus/src/campaign/proof.rs) | Which reports a candidate counts, when it may decide a command as nothing, and that it decides once. |
| [`follower/binding/proof.rs`](../crates/coord-consensus/src/follower/binding/proof.rs) | What a candidate refuses to bind, and that what it binds loses no slow decision. |
| [`system.rs`](../crates/coord-consensus/src/system.rs) | All voters together, on both paths, with their journals: one decision for each command, one order that all execute, reads that miss nothing, and one history for clients. |
| [`frame_log.rs`](../crates/coord-consensus/src/frame_log.rs) | The design of [TIP-0003](../docs/tip-0003-perf2.md), all voters together: one log that every ballot goes on with, no command in it twice, nothing after its configuration's end, and reads that miss nothing. |
| [`frames.rs`](../crates/coord-consensus/src/frames.rs) | TIP-0003's rules as code: the log and its digest, a voter's steps, the vote count and a candidate's selection. Each does a step of `frame_log`'s model, or a digest collided (`frames/refine.rs`). |
| [`link.rs`](../crates/coord-consensus/src/link.rs) | That real reports which say what the model's do meet the premises above, and that what the code selects is a step of the model. |
| [`recovery/premises.rs`](../crates/coord-consensus/src/recovery/premises.rs) | Those premises as functions that the tests and the simulator run on real reports. |
| [`outcome/proof.rs`](../crates/coord-collector/src/outcome/proof.rs) | That all that settles a command at its collector says one outcome; [`trusted.rs`](../crates/coord-collector/src/outcome/trusted.rs) is what it assumes of the answer to a nothing. |
| [`history/layer/proof.rs`](../crates/coord-storage/src/history/layer/proof.rs) | That executed history reads as one table while immutable segments of it are written and its rows leave memory; [`file.rs`](../crates/coord-storage/src/history/file.rs) is what it takes on trust of a segment, [`rows.rs`](../crates/coord-storage/src/history/rows.rs) of an ordered map. |
| [`facts/proof.rs`](../crates/coord-storage/src/facts/proof.rs) | That a command's plan comes back whole from what execution decided; [`trusted.rs`](../crates/coord-storage/src/facts/trusted.rs) is what it assumes of bytes. |
| [`compaction/rule/proof.rs`](../crates/coord-storage/src/compaction/rule/proof.rs) | That compaction keeps each version that a record of facts past the published image replaced. |
| [`reads/rounds/proof.rs`](../crates/coord-daemon/src/reads/rounds/proof.rs), [`reads/wait/proof.rs`](../crates/coord-daemon/src/reads/wait/proof.rs) | That a read the leader answers was confirmed by a slow quorum after it arrived, and at what position it is answered. |

## What is proved of the identifiers

- **Derives.** For the identifiers, counters, `Digest32`, `CommandId`,
  `BootId` and `BarrierId`, the derived `==` is equality, and the derived
  order is total and is that of the bytes, the number or the fields inside.
  For `Ballot` and `PeerId`, `==` is equality. Verus checks the code a derive
  wrote; the one assumption is how the standard library orders an array of
  bytes.
- **Counters.** `new`, `checked_next` and `advance` never pass the maximum,
  never wrap, and leave a counter alone when they refuse.
- **Ballots.** `compare_same_epoch` orders by number, then leader, and never
  across epochs; `successor` is the next number or an error.

Not covered: the encodings (`from_slice`, `to_be_bytes`, `from_be_slice`,
serde), `Debug` and `Display`, and how an identity is hashed.

## What is proved of sealed results

- **Every `EstablishedResult` was sealed.** Its ballot is of its epoch and its
  position is not zero. This is a type invariant: Verus checks it wherever a
  value is made, which is in `establish`, `restore` and `clone`, and the
  fields are private to the module.
- **`establish` refuses exactly what cannot be established**: another epoch's
  ballot, position zero, or a closure that lists the command itself or a
  predecessor twice. What it seals is what the evidence said. `restore` does
  the same for a record, which carries no closure.
- **`ReleasedResult`** holds the result, the response, whether it is
  speculative and the admission it was given, unchanged.

Not covered: that the evidence is true, which is the learner's to prove
(task-d138, V2b), and the admission receipts.

## What is proved of the outbox

- **Durability.** `Durable::seen` is a ghost set: every barrier of the boot
  that received `JournalDurable`, and nothing else (`seen_after`). The lanes'
  floors, the barriers above them and the failed ones they passed answer
  `is_durable` exactly as that set does. A barrier that failed and then
  completed is durable, and its failure still refuses every send that
  requires it (`failed_then_durable`).
- **Release.** `release` and `walk` have one specification, `walked`: check
  every held send in publication order, refuse it if its ballot is obsolete
  or a barrier it requires failed, and release it if every barrier is in the
  ghost set and the journal is durable through the sequence it names.
  `walked` has one answer (`walk_is_one`), so the index releases and refuses
  what the walk does, in the same order.
- **The rest of the interface.** `publish` holds a send of this boot and
  drops one of another; a completion of another boot changes nothing;
  `held_to` counts the sends to a destination. No function panics or
  overflows when called as its contract asks.

Not covered: `BarrierAllocator`, `TimerTable`, `pending`, the counts
`durable_kept` and `stale_completions` (proved not to panic, with no
contract), and every caller of the outbox. The callers are task-d138's and
task-d139's.

## What is proved of quorums

- **Every configuration is valid.** The ballot is of its epoch, its leader
  votes and stands in the fast set, the fast set holds voters only, and under
  C2 it is exactly a majority. This is a type invariant: the constructors and
  the decoder all end in one function that refuses anything else, with the
  error that applies. `c2_default` succeeds whenever the leader votes and the
  ballot is of the epoch.
- **Quorums meet, for any number of voters.** Two majorities share a voter
  (`theorem_majorities_meet`), which the floor and the handoff rest on. Two
  fast quorums of a ballot share a majority (`theorem_fast_quorums_meet`), so
  any majority recovery reads holds a voter that stood in both
  (`theorem_recovery_sees_fast_quorums`). The sizes the code counts to are
  those of the theorems.

## What is proved of the phase guards

A guard passes only when every dependency was read at its phase or a later
one. Otherwise it names a dependency that is unknown, or one that is below the
phase.

## What is proved of votes

- **What is counted.** `add` counts exactly the votes that `refusal` has no
  reason against: of this command, at this ballot, from a voter, under the
  admission counted first, once for each voter and kind, a fast one only from
  who may stand in the fast quorum, and a sequence number from the leader and
  nobody else. A refused vote changes nothing.
- **What is learned** is backed, over any run of votes (`theorem_tally`). On
  the fast path a whole fast quorum, the leader in it, acknowledged the
  leader's path and dependencies (`theorem_fast_certificate`). On the slow path
  a majority adopted its order (`theorem_slow_certificate`), and any majority
  recovery reads holds one of those voters
  (`theorem_recovery_sees_slow_decision`). Neither path learns without a
  proposal, and what is learned is the proposal's dependencies.

Not covered: that a sender says the truth in its vote, which is Ring 2's to
prove; and the counts that explain a slow decision (`missed_fast`,
`FastPathCounts`, `MissedLog`), which decide nothing.

## What is proved of the graph

- **A path digest is evidence.** Two equal digests are of the same commands,
  in the same order, after the same start (`theorem_path_is_evidence`), or
  an input of one path's digest and an input of the other's differ and have
  one BLAKE3 digest (`paths_collide`). No path is the path of a demoted
  record, and a log anchored after a recovered order's tails starts at a digest
  of those tails and nothing else. `combined_path` is
  evidence of each key's path in the same way, and does not depend on the order
  of a list that names each key once.
- **The path log** is a specification, `Log`, and every function does what it
  says: the head is always the path of the suffix after the synchronized
  prefix, a position of the same ballot never goes back, and a command a
  synchronization passed over is set aside. A synchronization that moves the
  log puts its head on the leader's path (`theorem_synchronized_head`).
- **A closure is exact.** What `step` completes with is every command that can
  be reached from the root through the dependencies, and no other, whatever
  budget each step had. It stops at a command that has no record only if that
  command is in the closure. It ends, and does no more than its budget.

Not covered: that `deps_of` answers the same from one step to the next, which
the theorem asks of the table; and `remaining`, a count.

## What is proved of ballots

- **A replica admits only what is above all it promised.** A ballot that is
  not refused is higher than the durable promise, than every promise whose row
  is still in flight, and than every ballot refused as behind
  (`theorem_admitted_is_above`). A replica that is sealed, or is sealing,
  admits none (`theorem_fenced_admits_nothing`).
- **Promises stand.** Rows may complete or fail in any order: the durable
  promise never goes down, and a seal, once durable, stays the one it was
  (`theorem_promises_stand`).
- **What is queued** binds this replica, this boot and the ballot, and says
  "promised" to nobody before its row is durable.

Not covered: the encoded rows and frames, which are the codec's. The proved
functions take them as closures, and `seal`, `on_new_leader`, `refusal` and
`promise_again` pass the real ones.

## What is proved of features, replay, speculation, learning and catch-up

- **Features.** A ledger holds only what a voter of its epoch reported for that
  epoch, and a report that withdraws support is refused. A feature activates
  only with every voter's support, and that support lasts
  (`theorem_active_is_supported`). A binary is admitted exactly when it
  supports all that is active.
- **Replay.** What a replica publishes again is all that may be repeated of what
  it kept, in order, and nothing else: the same bytes, held to the same
  requirements, of the ballot it is in, and from a batch that is durable and did
  not fail. A refusal means that nothing kept may be repeated, and says why the
  first was not. Not covered: which commands `EvidenceStore` keeps, and the
  count of repairs with its refusal, `TooMany`.
- **Speculation.** A request is for the first proposal with no outcome, at the
  position it takes once those before it execute. A release walks the proposals
  it is given and stops only at one that its caller does not call committed or
  that has no outcome, with all before it released; it releases nothing twice,
  in one walk or over several. Each result says that it is speculative, and a
  walk marks just what it returns, so one that fails marks nothing. What was
  released stays, whatever is recorded for the command after, for `reconcile` to
  compare, which refuses another position or digest. A result therefore leaves
  only with its whole prefix committed (`theorem_released_with_its_prefix`), as
  long as the leader keeps its side: the proposals are its unexecuted ones in
  order, from an iterator that keeps the iterator laws, and it calls committed
  only what is. That side is proved below, with the leader's proposals. Not
  covered: that the prefix an outcome was computed on is the one it executes
  after, which is Ring 2's.
- **Learning.** A forced slow path never takes the fast predicate. Results are
  sealed at one position after another, and each says which path learned it.
  What a pass over the command table commits is proved below, with what an
  acknowledgement rests on. Which command executes next, and that a result is
  sealed after all it depends on, are not covered.
- **Catch-up.** `SinceBoot` keeps what a replica executed since it booted only
  if it was restored, and says that something is still to be compared as long as
  it holds anything. Not covered: that a donor confirmed what it lets go. The
  follower decides that, and gives up the comparison when a page has no row it
  can use. Its pages are Ring 2's.

## What is proved of floors

- **One floor at a position.** A voter's promise only moves up, and it is never
  ready for two checkpoints at one position. So two floors that majorities
  certified at one position are the same (`theorem_one_floor`).
- **Recovery finds the highest.** Where a majority answers, and each reader
  that signed a floor still holds that promise or a higher one, `discover`
  returns a position no lower than any certified floor, and at that floor's own
  position its subject is among those found
  (`theorem_discovery_reaches_every_floor`). `certified` names an image only
  with a majority of voters ready for it.
- **A floor held is never lowered**, and a certificate of its epoch for another
  subject at its position is a conflict, not an update.

The theorems are of the promises a voter held one after another, as `record`
returns them. Not covered, and `coord-checkpoint`'s to give: that a promise is
durable before its readiness is sent, that a restarted voter begins from the one
it wrote, and that a recovery has a majority's answers before it calls
`discover`.

## What is proved of handoffs

- **Sealed or cancelled.** Majorities never do both to one transition
  (`theorem_seal_or_cancel`), and never seal a configuration for two
  (`theorem_one_seal`): a voter's stance stands, refusals from before included,
  and a fence is never cleared.
- **One terminal state.** Two terminal certificates of a configuration are of
  one transition and one root (`theorem_one_terminal`), and only voters whose
  seal is in evidence count.
- **Activation** takes a majority of the exact successor the certificate names,
  each with that root installed.
- **Where to resume.** Each stage that `resume` returns is justified by the
  records it read, as `justified` says, and no other stage is
  (`theorem_one_stage`): it is `Activating` once a majority of the successor has
  installed, and `Installing` before. It returns `Stable` or `Preparing` only
  with no fence in them. That no majority had cancelled at `Preparing`, or
  sealed at `Sealing`, holds where every stance about the transition is an old
  voter's: `seal` and `cancel` refuse the records if one is not. `cancel` also
  refuses where any voter fenced, so `resume` never finds a transition both
  sealed and cancelled.

The theorems are of the rows a voter wrote with `record` and
`report_terminal`, one after another, so they hold across a restart only if
`StanceLedger::recovered` is given all of the last one: the stance held, every
transition refused before, and the terminal report. Not covered, and owed by an
old voter's persistence and recovery: that each row is durable before its stance
or report is sent, and is read back whole. Nothing in the workspace does this
yet. `SealRecordV1` has the seal's transition and ballot, and not the refusals
or the report; `coord-checkpoint` keeps the certificate, the installs and the
activation, and a certificate does not tell what one voter reported. Nor is it
covered that the root covers the successor set, which is its caller's.

## What is proved of a selection's order

- **An order, or what stops one.** `entry_order` returns every entry once, each
  after all of its dependencies that are entries. Otherwise it returns entries
  that each wait on another of them, and all the others have an order.
- **Only a cycle stops it** (`theorem_an_order_unless_a_cycle`). With an order,
  no entry waits on itself, through however many others. Without one, some of
  the entries it returned are such a cycle.

Not covered: that the order is the one its comment describes, pass after pass in
identity order: no property needs that, and what is proved holds for any order
of the entries.

## What is proved of a selection

- **What it carries** (`selected`, the contract of `select_counted`, under every
  `SelectionRules` and with `fire` on or off). The reports are of a majority of
  the voters. The source is the highest ballot one of them is synchronized to.
  Each acceptance there, and each commit anywhere, is an entry with the
  dependencies and facts of the copy, at COMMIT if one copy is. An entry with no
  such copy is the candidate's own execution, or a pre-acceptance at the source
  with its payload.
- **What it proposes again** is no entry, and nothing the candidate says it
  executed.
- **What it decides as nothing** is an entry below COMMIT, or a command that is
  no entry and that no COMMIT entry waits on. No report holds a payload of it:
  of an entry, none under its facts, and of the other, none at all. And the
  candidate says that it knows of no decision, execution or payload.
- **A slow decision survives** (`theorem_a_slow_decision_survives`, S2). It is
  not decided as nothing. An entry for the command has the decision's
  dependencies, and never other facts. It names the decision's facts if a copy
  that the selection takes does, whether or not that copy has the payload: a
  Sync can name the facts before the payload arrives. Without an entry, the
  candidate executed the command, or a COMMIT entry waits on it and the
  selection may propose it again. The candidate refuses to bind that one, unless
  it holds the command at COMMIT or later itself
  (`theorem_a_slow_decision_is_bound`, below).

The theorem assumes what the replicas leave in the reports
(`SlowDecision::recorded`, `H(reports)` for one slow decision; design Section
4.9). A majority of the same voters decided it. Each of them that reports is
synchronized to the decision's ballot or a later one. What the selection takes
of the command, a copy at COMMIT or one at ACCEPT from the source ballot, is this
decision of it, and so is what a candidate has that executed it, which then never
denies having decided it. And one of these holds:

1. the candidate executed the command;
2. a report has it at COMMIT;
3. each of its voters among the reporters has its payload, and each reporter
   at the source ballot holds it accepted, if that is a later ballot than the
   decision's or the reporter is one of its voters;
4. a report has a commit that waits on it, and no report at the source has it
   accepted or as a possible fast vote.

[`premises.rs`](../crates/coord-consensus/src/recovery/premises.rs) asks the
same of real reports, and says which of the four it is. Its functions are proved
to say what the specifications do, both of a slow decision and of a fast one,
below. They are run on what the replicas' own code made:

- `tests/protocol_sim.rs` asks it at every selection of every run, of each
  decision that the votes cast in a lower ballot made. With pre-acceptances'
  payloads hidden from the reports, it fails.
- `tests/model.rs` asks it of task-d123's 16,192 selections, which are all the
  third case.
- `tests/activation.rs` asks it of the run behind seed 507
  (`review_507_the_reports_remember_what_was_decided`). With the installer-side
  rule on (task-d147), as voters run now, that run's nine decisions are the third
  case too, and the first for the voter that executed them. With the rule off,
  four are the second case, one is the fourth, and the four decided before that
  one are none of them: the theorem says nothing of those, and
  `selection_gap`'s refusal is all that keeps them from being decided again.

That the premise holds in every history is proved of the whole system's model
(`theorem_a_slow_decision_is_recorded`), below.

Not covered: that the Sync installed is the selection. Nor is anything assumed
of two steps, so that the theorem holds whatever they answer: whether two
entries would follow one gap unordered, and what is counted. `supplied`, which
the candidate also asks before a nothing, is not in the contract.

## What is proved of the possible fast decisions

- **None is missed** (`finds_votes`). Under C2, if every member of the source's
  fast set that reports there holds one vote for a command alike, the command is
  an entry, or a candidate with that vote's dependencies, or the new leader says
  that it decided it. The fast set is the one of the configuration the selection
  read: the one the new leader knows for that ballot and these voters, or else
  the default. Under C1, which no voter runs, only what a candidate is is proved,
  not that all are found.
- **The order check does what `Board` says** (`left_by_order`, the contract of
  `possible_fast_decisions`). `Board::passes` is the check of one candidate
  against the entries and the candidates still kept. A pass drops those that
  fail and follow no other that fails, or all that fail if each follows another.
  Every set of candidates that no pass drops, whatever else is kept beside it
  (`Board::never_drops`), is left.
- **A selection makes no cycle** (`theorem_a_selection_has_no_cycle`, S4). If the
  entries carried from the reports and from the new leader's executions have
  none, neither has the decision, and `entry_order` returns an order.
- **A fast decision survives** (`theorem_a_fast_decision_survives`, S2), with the
  conclusions of the slow one. Besides, an entry that the selection takes from no
  accepted or committed copy names the decision's facts.

The last theorem assumes `FastDecision::recorded`, which is `H(reports)` as for a
slow decision, except that voters at the source may still hold only their votes.
At the source ballot it also assumes that the selection read the configuration
that the decision was made under, that this is C2, and that a fast quorum voted.
And it assumes `in_order`: that no pass of the order check drops the decision,
with the other fast decisions it was made among. So the proof says that the
check loses no decision by the way it goes about it, not that the order in which
members vote always passes the check.

`recorded` and `in_order` hold in every history of the whole system's model
(`theorem_a_fast_decision_is_recorded` and `theorem_a_fast_decision_is_in_order`,
below). [`premises.rs`](../crates/coord-consensus/src/recovery/premises.rs) asks
both of real selections, and that the entries before any candidate have an order.
Its answer for `in_order` is proved to be `Board::never_drops`
(`Orders::never_drops`). `tests/protocol_sim.rs` asks them at every selection.
`tests/model.rs` asks them of task-d123's 16,192 selections, of a second
selection that follows each, and of 16 more scenarios in which a fast decision
was once lost or could have been, one of them over two keys. A check that asks it
of a command that is dropped says so.

Not covered: `unordered_after`, `decided_without_a_payload` and what the check
counts.

## What is proved of the command table

`Table` is what a `CommandTable` says: the records, the commands that executed
and were retired, what the next command on each key depends on, each key's path
log, and the order in which commands executed. Each operation's contract says
which table it leaves, the refusals included, and nothing else of it changes. A
run is any sequence of them: each operation's contract also ensures that it takes
one step of a run (`steps`), so that none is left out, recovery into a full table
included.

- **What is kept beside the records agrees with them.** This is the table's
  invariant, which every operation keeps. The unexecuted count, the commands at
  ACCEPT and the slab's index are what a walk over the records would find. A
  committed command with its payload is ready, or waits on one of its
  dependencies that has not executed. A command is never both a record and
  history.
- **The ready set is exact** (`theorem_ready_is_exact`): it holds the committed
  commands whose dependencies have all executed, and no others. The debug
  assertion in `ready`, which walks the table for the same, stays.
- **What is decided stays decided** (`theorem_decided_stays_decided`). Over any
  run of operations, a command that executed stays executed, also once it is
  retired. A committed one stays committed with the same dependencies, or has
  executed. If every executed command has a place in the order of the executions,
  that stays so too.
- **The chain of a key survives retirement**
  (`theorem_next_on_a_key_depends_on_the_last`). Of two commands initialized on
  one key, the second depends on the first, if no other was initialized on it in
  between, also where a full table retired the first (#99). Two operations end
  that and the theorem excludes them: a release of the first, which hands its own
  dependencies on instead, and `anchor`, by which a new leader sets what the next
  command depends on.
- **S8, the table's part** (`theorem_forgotten_is_durably_past`). A command that
  a bounded table reports as forgotten executed durably, and at least as many
  others as the table has room for executed durably after it, if the command has a
  place in the order of the executions. Every command that executes here has one.
  An executed row that a table is restored from has none until `restore_executed`
  is called for it: before that, it is forgotten as soon as enough others retired,
  durable or not. What counts as durable is what `executions_durable_except` was
  told.
- **Room.** New work is refused only when nothing left in the table has executed
  and the table is full to the room that the work may take. A new record is made
  only if it is not.

The table assumes that a map is a map (`index.rs`): vstd has no contract for
hashbrown's collections, nor for the order of byte strings. Its callers, which
Verus does not check yet, owe it three things, listed in `trust.toml`. A command
that is history is not started again, a command's keys are distinct, and the table
has fewer than 2^32 records. The leader and the follower ask `phase_of` or
`retired` before they start a command, and every command names one key,
`CONSERVATIVE_KEY`. Whoever restores a table owes two more, which no contract can
ask: its rows hold no executed command without a payload, and
`restore_executed` is called for every executed one before any is retired, as
`Follower::restore_execution` does for each executed identity it reads.

Not covered:

- **That a command executes from COMMIT.** `execute` asks only that the
  dependencies executed. That its callers execute what is ready is theirs to
  show.
- **What the machines read to report or to wait**: `records`, `undecided`,
  `waits`, `unordered`, `pending_in_logs`, `committed_records`, and the iterator
  that `ready` returns.
- **The watch sets** of `watch_raises` and `watch_moves`: nothing is said of what
  is in them.
- **The order in which `reclaim` retires** (task-d33). That each retirement puts
  its command last in the recency window is proved; that a reclaim goes in the
  order the commands executed rests on the tests.
- **The debug checks**, `row_failed`'s among them.

## What is proved of the history beside the table

A replica keeps more of a command than its record in the table: its durable
record, its payload, its votes, its retry key's binding, the leader's proposal
or the follower's adoption, and the indexes over those. Each machine has them in
one struct, `History`, and drops them once the table forgets the command (S8).

**The ledger of durable records** (`DurableLedger`). Every operation's contract
says which ledger it leaves, the batches in flight included.

- **The newest record of a command** is what the newest batch in flight that
  writes it stages, or else the durable one, whether or not a batch in flight
  removes it.
- **The latest batch in the journal wins** (`theorem_newest_completion_wins`).
  Completions arrive in any order. Of a run of them, a command's durable record
  is what the batch latest in the journal made of it. The theorem has three
  premises: the newest batch writes or removes the command, every other batch of
  the run that does is at a lower sequence, and so was whatever wrote the
  command's row before the run. A run that forgets the command in between isn't
  covered, because forgetting drops its sequence too: an older batch that
  completed after that would write the record again.
- **A report** has each command whose durable record holds its payload, once, by
  identity, as the record has it, its conflict keys and path digests included.
- **The queue.** A command that the table has not forgotten when the queue is
  over its bound isn't lost: it is owed to a sweep, and a sweep is due once the
  table has forgotten the last one owed.

**Forgetting**, at a leader and at a follower (`forget`):

- **Only a forgotten command's history is dropped.** Of every other command, the
  durable record, the payload, the votes, the proposal or adoption and the
  bindings are unchanged, and so are the batches in flight. With the table's part
  of S8 above, a command's history is dropped only after it executed durably,
  with a capacity of others durable after it, if the command has a place in the
  order of the executions and the machine told the table the truth about what is
  durable.
- **What is kept is bounded.** If something is kept only of executed commands that
  wait in the queue or are owed to a sweep, and of the one that just executed, that
  is so afterwards, without the exception. So it holds from one execution to the
  next, if the machine keeps nothing new of a command that executed before. It also
  asks that each binding is found by its command's payload or by the key noted for
  it (`bindings_found`), and leaves it so.
- **It keeps up.** Each execution takes the forgotten commands off the front of
  the queue, up to the first that isn't forgotten and four at most. If the queue is
  then past its bound, it lets the first ones go, and they are owed to a sweep,
  after those owed already. The rest stays in its order. What is owed stays owed
  until a sweep finds its command forgotten. Afterwards no sweep is due.
- **One command at a time, or all at once.** Dropping one command takes it out of
  every map, and its proposal or adoption out of the indexes over those. Its
  bindings go as `bindings_found` says they are found. A sweep walks the bindings
  themselves, and leaves nothing of any command that the table has forgotten. It
  also drops the marks (`answer_on_release`, `relayed`) of a command that has no
  record in the table, forgotten or not. What becomes of the marks and the indexes
  is said of these two steps, and not of `forget` as a whole.
- **What lacks a payload.** After a sweep, a follower's indexes of the adopted, the
  held and the pending commands without a payload are what a walk over the maps
  would find. When one command is dropped, they are read again for that command.
- **Only what is durable counts.** `executions_durable_through` tells the table
  that what the learner's fence has not passed is not durable, and changes nothing
  else.

Not covered:

- **The rest of the machines.** `leader.rs` and `follower.rs` themselves are not
  proved. That what they do between two calls keeps `bindings_found` and the
  bound, that the `Waiting` that a follower passes is made of its own maps, and
  that the position in the learner's fence is the durable one, is theirs to show.
  The debug check `check_forgetting` samples the first two at run time, every 64
  executions: it walks what is kept, and each binding, for one that breaks them.
- **The walks of a ledger** `records` and `in_flight`.

## What is proved of a restart

A follower starts again from its durable rows: the records, the payloads, the
Sync rows and the executed identities in the order they executed. The functions
in `follower/restart.rs` make its table and its history of them, and each one's
contract says what of.

- **The ledger and the history.** The ledger has the last row read of each
  command. As adopted counts every command at ACCEPT or past it. A payload is
  served, and its retry key is bound to the command that the table holds furthest
  along, or to none if two are equally far.
- **The selection to resume.** The entries that wait to be installed are exactly
  those of the selection of the last Sync whose commands are short of COMMIT, and
  each of them has a record or a placeholder. So a restart between a Sync's marker
  and its last entry doesn't take it for installed. If a promise is not
  synchronized yet, the cut that its Sync is owed is every undecided record.
- **The executions.** Every executed identity is marked, in that order, before any
  is retired. Then each is history, the last of them is the last command executed,
  and one decided as nothing still reads so. Every other command is as it was, and so
  is what the next command on each key depends on (#99). What was adopted keeps its
  sequence number and whether it is durable, and an executed command whose record was
  read is adopted as durable. What the table forgets is swept, and what it doesn't is
  queued in that order, so what is kept stays bounded from the first execution on.
  That asks that every row at EXECUTED has an executed identity.
- **S8 across a restart** (`theorem_restart_forgets_only_past`). A restart forgets a
  command only if at least a capacity of others executed after it. The theorem has
  three premises: the table was made of the rows and nothing else, each command is
  among the executed identities once, and every row at EXECUTED is of one of them.
- **The payloads read last.** Those of forgotten commands, and of commands that the
  table doesn't know, are left out. The keys of the others, and of the payloads they
  replace, are bound again as above. Every other key stays as it was, so reading no
  rows changes nothing (`lemma_no_rows_change_nothing`). A decided nothing doesn't read as lacking its payload.

Not covered:

- **That the rows are what the replica wrote**, that they include every executed
  identity, and what the bounded read of them leaves out (task-d116): coord-storage's.
- **How `Follower` puts these together**: `recover_with_syncs`, `resume_sync` and the
  three `restore_` functions call them, once each and in this order, and set the
  learner to the last executed position.
- **Which retired commands a table keeps longest**: its last retired ones and its
  tombstones are each `retire`'s to say, one command at a time. They only delay when
  a command is forgotten.
- **The promise, the seal and the ballots**: `ballot/proof.rs` has what
  `BallotState::recover_sealed` makes of them.

## What is proved of a page of catch-up

A voter that fell behind asks a peer for what it executed, a page at a time, and
installs what it gets a window at a time (`catch_up.rs`). `CatchUp` holds what is in
hand, and each of its functions has a contract.

- **What is in hand is in order and bounded.** The commands pulled are at one
  position after the other: first the window, then what waits. They are two pages at
  most, each within the bounds in commands and in bytes that a page has here, whatever
  the donor sent. While a page is asked for ahead, there is only one. A window is
  within one page's bounds as well.
- **Which page is taken** (`place`). With nothing in hand, one that starts at the
  frontier or below it, or, after a boot, where the comparison goes on. With a page in
  hand, only one that follows it and answers the last ask. None is taken by a replica
  that stopped or campaigns.
- **How much of it** (`take_page`). As many of its commands as are at the next
  positions and fit a page. Those that this replica executed before are not queued.
- **What a restart ran is compared.** Each execution kept since the boot, of a
  position that the part of the page it takes speaks of, is the donor's command with
  the donor's revision and result, or the replica stops and names both. The comparison
  goes on from where the page stopped, while something waits.
- **What is asked next** (`go_on`). A page that starts below the replica's frontier,
  with nothing left to compare after a boot, is stale. If it doesn't answer the last
  ask either, it neither leads to another ask nor changes the chain. Any other page
  that something was taken of updates the chain, and it closes the chain only if it
  reaches the furthest that any donor said it executed, over the pages that updated
  the chain while it was open.
- **What joins a window** (`judge`). Exactly the command at the next position that was
  answered at the ballot in force, has a decided record, hasn't executed here, isn't
  committed here under other facts, depends only on what executed or is in the window,
  and names the command before it. If the first one doesn't join, the reason given
  is true.
- **A window runs in the donor's order** (`theorem_joining_keeps_the_order`,
  `theorem_executing_keeps_the_order`). The first command of a window is ready to
  execute, and none of the others is until the one before it executed. So a replica
  that restarts with no window in hand runs them in that order too. The premises are
  that each command was installed as `install_decided` says, and that an execution
  changes nothing but the phase of the first command.
- **Installing always works** (`install_decided`). A command that joined is committed
  under the donor's facts, dependencies and paths, or stays as it was committed here.
  One that is new here becomes what the next command on each of its keys depends on.
  Nothing else changes, but that executed commands may be retired to make room. The code had a branch for an installation that fails, which
  can't happen, and it is gone.
- **Stopping.** A replica that found a difference has nothing in hand, asks for
  nothing and compares nothing more. One whose window ended early drops what waits
  and the ask it owed, and keeps what is still to be compared.
- **The window's batch.** Every command of a window joins under the same batch, before
  it is durable. The window is durable only once that batch is, or the one that wrote it
  again after a failure, and only payloads that exist are served.

Not covered:

- **How `Follower` puts these together**: that nothing else executes while a window is
  in hand, that `next_executable` runs only the first command of a durable window, and
  that a page is judged with the replica's own frontier and ballot. A debug assertion
  checks at each page that what is in hand starts right after the frontier.
- **That an entry is whole**: `pulled_entry_is_whole` hashes the payload and compares
  it with the identity. The length of an entry is what `encoded_len` says.
- **What a batch holds**: that the window's first batch, and the one that writes it
  again, have the rows of every command in it. `Follower::pulled_rows` makes them for
  both.
- **The donor's side**, which reads its rows and cuts the page.
- **The counters** of the paths that asks and pages took.

## What is proved of a recovery report

A voter's report is made of its durable rows and of what lies over them
(`reporting.rs`, for a follower and a leader). The pages it is cut into are with the
campaign, below.

- **What is said of every command** (`follower_says`, `leader_says`). The durable row is
  the start, or the row in flight if the command executed and was retired before that row
  was durable (task-d90). A selected entry goes over it. A record with the entry's
  dependencies and a later phase stays. For a follower the entries are those of the Sync it
  is installing and then those of the selection it is synchronized to, and none goes over
  another decision taken here since. For a leader they are the ones it leads from. A
  forgotten command is left out, and an executed one is said to be committed. Each command
  is there once, by identity.
- **An acceptance is reported** (`theorem_an_acceptance_is_reported`). A voter that holds a
  decided command on a durable row at ACCEPT, with its payload's, says so with the
  payload and the decision's facts. That is what the third case above asks of a voter of the
  decision (`SlowDecision::paid_by` and `held_by`). It asks that the voter hasn't forgotten the command
  and that each selected entry of it is of the decision.
- **What is reported of a decided command is the decision**
  (`theorem_a_report_holds_the_decision`), dependencies and facts, if the voter's row and its
  selected entries are. Where an entry names no facts, the row's have to be the decision's.
  A row counts from ACCEPT on, and at any phase once the command executed.
- **A decision stands** (`theorem_a_decision_stands`). No selection changes the dependencies
  that a follower reports of a command it committed or executed, given that its row has them,
  and an executed one is reported as committed.
- **A selected decision is reported whatever the row says**
  (`theorem_a_selected_decision_is_reported`). The row can be of an earlier ballot, and the
  one that installs the selection still in flight, or cut off from the report. An entry at
  COMMIT of the selection that the voter is synchronized to goes over it, and its
  dependencies and facts are what is said. A follower must not have decided the command
  otherwise since.
- **Nothing is made up** (`theorem_nothing_is_made_up`). Dependencies are those of the row or
  of a selected entry. A payload said to be present is one of `served`, under the facts of
  the row that the report starts from. What is said to be committed executed here, or its row
  or an entry says so.

The caller gives `served`. That such a payload is durable, and under the facts of that row,
is a premise, also where the row is one in flight. What is proved of `served` and what isn't
is with the submissions, below.

Not covered:

- **That the row of an executed command has the dependencies that it executed with.** That is
  a premise of two of the theorems above, on the row that the report starts from. It can be
  false. The report reads the row in flight only of a command that is out of the table, and a
  Sync's commit can execute before the row that installs it lands. A promise that asked for
  its cut before the Sync landed doesn't wait for that row. The report then starts from the
  row of the ballot before, and has the decision from the selection laid over it, as
  `a_command_executed_before_its_installation_lands_is_reported_as_selected` checks. That is
  the case of the theorem on a selected decision, which has no such premise. That nothing
  else runs ahead of its row for a command still in the table is not proved. A check
  of every report of the simulators and of the activation tests, before that test was
  written, found no case.
- **A leader's rows in flight.** Its report reads none. It waits for those submitted before
  the promise too, and the same check found nothing.
- **How the machines call it**: that the selection given is the one of the ballot that the
  report names, and when a report is due.
- **All reports together.** `H(reports)` also says which voters report and what those
  synchronized to later ballots hold, which is task-d142's.

## What is proved of a campaign

A candidate asks the voters for promises and reports, selects from a majority of
them, binds the selection durably and publishes it. What it holds is in two structs,
`Answers` and `Choice`, and `pick` selects between them.

- **A report comes as it was cut** (`theorem_the_report_cut_is_the_one_assembled`).
  Pages are held only if they are of one report from one store, within the bound, and
  what their digest says. If the pages held are those a voter cut its report into, the
  report put together has the same entries, in the same order. It counts only if its
  digest is the one that its pages name, and one with a page missing is never put
  together.
- **Whose reports count** (`Answers::reports`). Each is of another voter, which
  promised, and comes from the store that promise came from; the first store a voter
  promises from is the one that stays, and what came from another before the promise is
  dropped. The candidate's own is always among them, once it has one. A report that is
  whole and counts is left out only if its digest is wrong. A voter whose report is past
  the bound has answered only if the store that it promised from said so.
- **Who is asked again.** Every voter that hasn't promised, and every one that has and
  whose report is neither whole nor past the bound: for the pages missing, or for the
  first ones if none came. No other voter is.
- **What is selected from** (`pick`). A majority's reports, none past the limit, the
  candidate's own among them, and nothing before that one is in. So what is proved of a
  selection above holds of it, and its Sync names the stores that its reports came from.
- **When a command may be decided as nothing** (task-d121). Only under the rule, only
  once the wait for the other voters has passed or every voter has answered, and only
  over every report within the limit, none set aside. Every voter has answered
  exactly when as many answers are in as there are voters.
- **A campaign doesn't stall on an answer it has.** Once every voter has answered it
  selects, fails, or waits only for rows that the candidate reads itself: of one command
  at least, each of which it says that it executed and hasn't read the row of. That those
  reads are outstanding, and end, is the runtime's and is assumed here. It doesn't give
  up over a payload that nobody holds while a voter may still answer.
- **One decision per ballot** (`theorem_one_decision`,
  `theorem_published_after_it_is_durable`). From when a decision is submitted for
  binding, it is what the candidate holds for good. It is durable only once the barrier
  it was submitted under is, and it is published only after that.
- **Marking what was executed** (`commit_executed`). An entry goes to COMMIT exactly if
  the candidate executed its command, under the same dependencies and facts, as far as
  it can tell. Nothing else of the entry changes, and nothing at all once the decision is
  submitted.

Not covered:

- **How `Campaign` and `Follower` put these together**: that `Campaign` hands the
  reports it read to the selection, and tries again when one more could be whole; and
  that the follower submits the row under the barrier it names, and publishes what it
  bound.
- **One decision across a restart.** `Choice::resumed` starts from what was bound. That
  the row read is the one written, and that a replica doesn't start another campaign
  for a ballot it promised itself, is not said here.
- **The cached reports.** A selection may use the reports that the count of answers
  read. They are of voters that promised, which is all that the contract asks.
- **The digests**, and the counters of what a selection dropped.

## What is proved of what a candidate binds

Before a candidate binds its selection it reads it against its own table and payloads
(`follower/binding.rs`).

- **No slow decision is lost** (`theorem_a_slow_decision_is_bound`, S2). A selection
  that it doesn't refuse carries the decision as it was made, or the candidate executed
  the command or holds it decided. That closes the case that
  `theorem_a_slow_decision_survives` leaves open: a decision that a COMMIT entry waits
  on and that the selection would propose again. The premises are those of that theorem.
- **Why one is refused** (`refuses`). A dependency of an entry is no entry and isn't
  decided here, and proposing it again stands in for it only if the entry is below
  COMMIT. Or an entry names other facts than its command was decided under here, as far
  as they are still known. Or the entries wait on each other. A selection is refused for
  one of these and for nothing else.
- **What it binds it can propose** (`theorem_what_is_bound_can_be_proposed`). If the
  selection isn't refused and the candidate lacks nothing (`lacks`), then each command of
  the selection executed here, or is a nothing, or has its payload here and a record under
  the facts that the selection names.

Not covered:

- **That what the candidate holds decided is the decision.** Where it binds because it
  holds the command at COMMIT, the theorem says only that: that its record has the
  decision's dependencies and facts is the system proof's (task-d142).
- **How `Follower` puts these together**: that it asks all of this in the step in which
  it binds, except for the order, which rests on the selection alone and is asked once;
  and that a refused campaign binds nothing.
- **That the payload held is of the record's facts**, which is proved with a submission.

## What is proved of a change of leader

The leader that won with a selection proposes what is still to be decided of it
(`leader/takeover.rs`), and every follower installs it (`follower/install.rs`). Both
hold a command as nothing the same way (`nothing.rs`).

The new leader:

- **Everything is proposed, each command once** (`TakeOver::takes`). Those are the
  entries that it hasn't executed, what the selection proposes again, and what it took
  in after it cut its own report. An entry keeps the dependencies it was selected with,
  and every command has the value that the selection gives it.
- **Nothing is proposed before what it depends on.** That holds whether a dependency
  is an entry, proposed again, or brought by another entry.
- **One order** (`theorem_proposes_in_one_order`). Of any two commands proposed that
  haven't executed, the later one depends on the earlier, directly or through others. The
  next proposal depends on all of them, and on what was committed or executed here
  last. The theorem has these premises: the selection has no gap; what the table holds
  as last is decided; every command to be proposed again is here or is given as
  nothing; and those entries that follow the same re-proposed command last, or none, are
  in one order among themselves. Entries that follow different ones may name nothing in
  common, as the selector allows, and the new leader's chain orders them
  (`example_two_that_follow_different_reproposals`). `plan` itself asks that a command
  both selected and to be proposed again is decided here.
- **The value** (`take_order`). A record takes the selected value only together with its
  order. What is proposed is always the selected value: a record held under other facts,
  decided or not, is not proposed from.

The candidate for a domain's first frame ballot
([TIP-0003](../docs/tip-0003-perf2.md), Section 7), whose log starts where it executed to
(`leader/takeover/layout.rs`; nothing calls it yet):

- **The log is the selection without what the start covers**
  (`theorem_holds_the_selection`): each other entry and command to be proposed again
  once, and nothing else. `lay_out` checks that every entry comes after what it was
  selected with, that each command has an admission, and that no commit waits here that
  isn't in the log. If one of them fails, it gives no log.
- **What was decided comes first** (`theorem_decided_comes_first`), if it is taken with
  all that it goes after: a set of entries, each with its dependencies in the set or
  executed. So a command that a voter can execute has in the log the position at which it
  is executed there. A command that a fast quorum chose before the one it depends on is in
  no such set yet, and the theorem says nothing of its place but that it comes after that
  one. The other premises are that the selection has no gap, and that its entries are in
  one order as above. The
  theorem doesn't say which selections meet them. The simulator checks those two on
  the selections of its runs, and that decided entries survive a selection is the system
  proof's (task-d142).

A follower:

- **What becomes of a Sync that arrives** (`standing`). It is new only if it is of the
  ballot promised, from its leader, and has an order, if its marker isn't durable or
  being written, and if no later promise is.
- **No command decided here is left out** (`theorem_carries_every_commit`). What the
  replica holds committed, as a record or as a pending entry, and the selection leaves
  out, is in the Sync that it writes, with what it was decided under. What the selection
  names stays as it names it. So the decision itself is kept
  (`theorem_carries_every_decision`) if the selection gives such a command the
  dependencies and the facts that it was committed with. One that names no facts, where
  they are known here, doesn't. A pending COMMIT entry that the selection has at ACCEPT
  is accepted here again, until the new leader's proposal decides it. What is left out
  to make the Sync fit its row is durable at COMMIT, over dependencies that the marker
  can't take away (`theorem_left_out_is_durable`).
- **What the marker takes back** (`theorem_only_the_selection_is_accepted`). After it, the
  only acceptances left are those that the selection has under the same dependencies,
  and no other record keeps a path. Of what this replica reported and hasn't decided, only
  what the selection names is left. Decided records stay as they are. The theorem's
  premise is that no vote was made after the marker's batch was issued (`no_new_vote`):
  what is a vote now was one then, in the same phase and over the same dependencies. A
  payload that comes meanwhile may still bind it to the facts that its entry names. A
  released command leaves nothing behind, and a retry key bound to another command since
  stays bound to it.
- **What an entry leaves** (`install`). It gives the record the selected value,
  dependencies and path, and commits it if the selection does and its dependencies are
  committed. An entry that can't be installed yet changes nothing, and neither does
  one whose command is decided here under other facts, which the caller stops on.
- **What the selection commits is committed**
  (`theorem_a_commit_is_installed_as_one`), whatever order the payloads come in. A
  COMMIT entry waits for the COMMIT entries it depends on. Before this proof it
  didn't, and one installed too early stayed accepted until catch-up brought its
  decision. The premise is that a COMMIT entry's dependencies are COMMIT entries or
  committed here.
- **Installing goes on** (`theorem_installing_goes_on`). While entries are pending, one of
  them waits for nothing but its own payload or facts. Its premises are that the entries
  have an order, and that a dependency that is no entry is accepted here. It asks
  nothing of a COMMIT entry's dependencies, as the theorem before it does.
- **Who is examined again** (`Waiters`). An entry that has to wait is kept under the
  command it waits for, and comes back when the table notes a change of that command.

Not covered:

- **That a selection meets the premises.** These are the system proof's (task-d142):
  that the entries of an acyclic selection of real reports
  that follow the same re-proposed command last are in one order; that a COMMIT entry's
  dependencies are at COMMIT; and that a selection gives what a replica holds committed
  the dependencies and facts of that decision, and names them. `admission_conflict` compares
  the facts of records committed here, and not the dependencies.
- **How `Leader` and `Follower` put these together**: that the leader makes each
  proposal of the plan in its order; that the follower persists the Sync, the demotions
  and the releases in one batch, calls `take_back` once that is durable, and votes in
  no ballot in between; and that it writes a row for each entry installed.
- **What the table notes** (`take_raised`): that every change that an entry waits for is
  among the commands it returns.
- **What a retired command was executed under**, which `Follower::retired_facts` reads,
  and `retired_otherwise` compares.
- **The rows' sizes**: when a Sync fits its row, and how COMMIT rows are put in batches.

## What is proved of a leader's proposals

What a leader proposed in its ballot, and the indexes over it, are in one struct,
`Proposals` (`leader/proposals.rs`). Every operation's contract says what becomes of
each proposal, of the next number, and of what is held back.

- **One number, one proposal** (`theorem_one_number_is_one_proposal`). Two proposals of a
  ballot under one number, at any two times, are of the same command, after the same
  dependencies and by the same facts. A rejected batch that is presented again changes
  nothing of that. Numbers go up by one from 0, and none is skipped
  (`theorem_no_number_is_skipped`).
- **The commit frontier** (`frontier`) is as far as every proposal kept is durable and its
  command committed or executed, and no less far. What the leader ever proposed below it is
  committed or executed here, whether or not the proposal is still kept
  (`theorem_the_frontier_is_decided`), and the frontier never goes back
  (`theorem_the_frontier_never_goes_back`).
- **Only a forgotten command's proposal is dropped.** Every other one stays, with its
  number.
- **A read waits for what came before it.** One that waits until every proposal below
  the next number of its arrival has executed sees every command proposed by then
  (`theorem_a_read_waits_for_what_came_before`).
- **What each list has.** The unexecuted proposals and those that wait at PRE-ACCEPT are
  all of them, in the leader's order, and the batches awaited are those of all
  proposals that aren't durable.

These theorems are over a run from the start of the ballot, in which each step is one
operation on the proposals or one on the command table.

**The release of results** (`leader/release.rs`) keeps the leader's side of the
speculation above:

- **The walk is over every unexecuted proposal** from where the last one stopped, in the
  leader's order.
- **What is released follows only decided proposals** (`follows_decided`): its own and
  every proposal before it that is kept is committed or executed here.
- **The next walk may start where this one stopped.** Every proposal passed over has
  executed or has had its result released (`starts_at`). That stays so whatever the
  leader does with its proposals and its table in between
  (`theorem_the_next_walk_may_start_there`), if a mark goes only once its command has
  executed. The walk stops at the first proposal that has neither, so nothing that can be
  released is passed over.

Not covered:

- **What `leader.rs` gives.** That a proposal has the number that `next` gave, a command
  with none yet and a batch with a barrier of its own, which a debug build checks; that
  the batch reported as durable is the one its proposal waits on; that a leader
  proposes fewer than 2^64 times; and that it lets a mark go only when it executes
  the command (`reconcile`). A debug build checks before each walk that whatever it
  passes over was released.
- **What is sent.** That the frames, the rows and the answers to a follower that asks are
  made of the proposal kept.
- **When a proposal is sent again**: the pace of `resend_unvoted` and `top_up`, and the
  walks under them (`iter`, `to_resend`, `durable_below`, `held_back_past`), which have no
  contract.

## What is proved of a follower's adoptions

A follower holds each proposal of its leader until it can take the proposal's order as its
own, and commits what it adopted once the leader's frontier covers it. Those decisions are
in `follower/adoption.rs`.

- **What a proposal meets when it arrives** (`arrive`). It is held only where it can be
  adopted later (`theorem_what_is_held_can_be_adopted`): its command isn't retired, and
  what is held under other facts isn't decided. Where this replica decided the command under
  other facts, or acknowledged it under others and the Sync doesn't name the proposal's, the
  proposal is refused (`theorem_other_facts_are_refused`), unless the command is adopted: a
  proposal of that is answered as the adoption was. If one of the two facts is a nothing and
  the command is decided, the replica stops, adopted or not, and retired or not
  (`theorem_a_second_decision_stops`). Where what a retired command was executed under is
  still to be read, the proposal waits for that.
- **When its adoption is tried** (`may_adopt`). A payload of the command is here, the record
  isn't below COMMIT under other facts, and every dependency is accepted here. A nothing
  needs only the dependencies.
- **No proposal is overlooked** (`ready`). Every held proposal that can be adopted now is
  returned, and each other one waits under a command that it needs. The premise is that
  each one is among those to look at, or waits under what it needs or under something that
  the table noted a change of (`attended`), which `ready` leaves so for the next time.
- **What an adoption does** (`adopts_it`). The record has the proposal's facts, dependencies
  and path at ACCEPT, and its place in the order of its keys. A decided command keeps its
  phase and its dependencies. A nothing replaces what was held under facts, and only where
  the adoption then takes. No other record changes, but that executed ones may be retired. A
  proposal that is refused, or that isn't ready, changes nothing.
- **What the frontier commits** (`commit_through`). It commits only commands adopted
  under a number up to the frontier, once the batch of that very adoption is durable, and
  each after what it depends on. When it stops, no command that it covers can commit.
- **The leader had committed it**
  (`theorem_the_frontier_commits_what_the_leader_did`). Over a whole ballot, whatever a
  follower commits up to a frontier that its leader gave, the leader had committed or
  executed when it gave that. The follower commits it after the dependencies and by the
  facts that the leader proposed. This holds in whatever order the proposal, a repeat of it
  and the frontier arrive, and after a restart, which restores adoptions without a number.

The theorem is over a run of the follower's adoptions and command table, and a run of the
leader's proposals and table. Its premises are these. Every proposal adopted is one that the
leader made, with the same number, dependencies and facts, and the frontier is the
leader's. Catch-up installs a command as a whole, in one turn that leaves it committed. No
other step of the follower takes an adopted command that isn't decided back from ACCEPT, to
other facts or to other dependencies (`unsettles`).

Not covered:

- **How `Follower` puts these together**: that it refuses a proposal from another
  replica, of another ballot or without a number; that it votes in no ballot it promised
  away; that it installs, catches up and learns without breaking the last premise; and
  that the Sync names what `named` says.
- **What the table notes** (`take_moved`): that every change that a held proposal waits for
  is among the commands it returns. A debug build checks after each pass that no held
  proposal could be adopted.
- **That the leader committed after the dependencies it proposed.** The theorem says that it
  had committed the command, not under which record.

## What is proved of what an acknowledgement rests on

An acknowledgement claims rows: its command's, and those of everything that they name. A
vote that a crash can take back is no vote, so none of those rows may still be volatile
when it leaves. The follower's side is in `follower/durability.rs`, the leader's in
`leader/voting.rs`, and what a learning pass commits in `learner.rs`.

- **What a vote's batch writes** (`RowsHere::unwritten`, `carries`). Beside its own rows, it
  carries the rows of every command that its dependencies reach, each held here with its
  payload and without a current row, durable or in flight. It carries nothing else. The walk
  goes on through what it carries and stops at a command whose rows are settled or that has
  none to write.
- **What it leaves** (`theorem_a_batch_settles_what_it_names`). The rows of its command and
  of all it carries are settled: the newest dependency row is of the record's dependencies
  and facts, and the payload row is durable or in flight. What was settled before still is.
  If nothing was owed of what the rows here name, nothing is
  (`theorem_a_batch_leaves_nothing_owed`). The premises: the batch's barrier is the newest
  given, and the batch writes the command's payload row, unless one is durable or in flight.
- **What the acknowledgement waits for** (`rests_on`). Every batch in flight: those that write
  or remove dependency rows, those that write payload rows alone, and that of a catch-up
  window.
- **What is durable when it leaves**
  (`theorem_an_acknowledgement_leaves_over_durable_rows`). The outbox lets it go once each of
  those batches is durable (`prerequisites_hold`). For every command that was settled when it
  was published, the durable row is then the newest that was written, and the payload row is
  durable, unless the command is nothing and has none. As long as nothing is owed, that holds
  for its command and all that comes before it by the rows, each held here with its payload
  or as a nothing (`theorem_what_comes_before_is_settled`). A chain ends at a command that
  isn't, so of that one and what only it names, nothing is claimed. The premises are on the
  journal: the batches that write a command go into it in the order of their barriers, none
  in flight removes its row, and nothing written since writes it. A batch still open when the
  acknowledgement was published, as a frame's is, may take other commands' rows after that
  (`lands_as`).
- **What a learning pass commits** (`commit_learned_where`). Only commands at ACCEPT that may
  commit and that the votes counted here have learned, each after its dependencies. When it
  stops, no such command is left of those it was given to look at, which is every command at
  ACCEPT unless its caller lists some. It says which the fast predicate learned.
- **A leader commits nothing over a volatile proposal** (`learn`). Its proposal is its fast
  vote, so what it proposed commits only once the proposal's batch is durable.
- **Which proposals leave early** (`proposal_sends`). A proposal goes to each other voter once
  and waits for its batch, unless early proposals are on, a batch of this leadership was
  durable, the voter holds the activation, and the two make no fast quorum. From such a
  proposal a follower learns nothing by itself: not from it with its own acknowledgement or
  its own adoption (`theorem_an_early_proposal_decides_nothing`).

Not covered:

- **That a learning pass is given every command it could commit.** The leader and the follower
  list the commands at ACCEPT whose votes decide them, and a pass looks at those. One missing
  from the list commits later, at the next pass over every command, and nothing commits that
  should not. Debug builds check at every pass that the list misses none.
- **A batch that fails alone.** A failure can leave rows that name a command whose own rows
  are gone, and `theorem_a_batch_leaves_nothing_owed` says nothing of that. `coordd`'s journal
  fails every batch behind the one that failed. The voter stops if an execution's was among
  them, and goes on otherwise. The next vote that reaches the command then writes its rows
  again, and `carry_stale` does it for a decided one. What `carry_stale` writes is covered
  only as to which records it looks at (`rows_due`).
- **A dependency without its payload here**, or not initialized. A vote names it and carries
  no row of it. Its payload row is written once the payload comes.
- **What `follower.rs` gives**: that the updates of a batch are the rows staged for it; that
  the rows a Sync's installation, a catch-up window and a rebinding write leave nothing owed;
  and that every command whose rows may be older than its record is among `unwritten`.
- **When a vote is counted.** That a follower counts its own vote only once its batch is
  durable, and that it hears no other voter's fast acknowledgement.
- **What is sent again**: a kept acknowledgement goes out under the batches it first waited
  for, and one of a decided command waits for the payload row alone, since its record is
  durable.
- **What a frame of proposals waits for**: every batch of the proposals in it.

## What is proved of a submission

A collector sends a submission to every voter, or again when it hears nothing, and each
presentation has its own admission. What the leader and the followers make of one is in
`submission.rs`, with what they make of a payload sent for a command.

- **What it is here** (`present`, `presented`): new, a duplicate, one under other facts, one
  whose retry key another command has, one whose command was executed and retired, or one of a
  command held or decided as nothing.
- **What `present` says of it is so** (`theorem_what_an_answer_says`). It is a duplicate only
  under the very facts of the payload held. Refused for its facts, its command is held under
  those that the refusal names. Refused as decided as nothing, the table has it decided so.
  The caller hears that another command has the key only once that command's payload row is
  durable, by the set of durable payload rows that the replica gives.
- **What taking it does** (`enter`, `entering`). Taken (`Took`), its record, payload and key
  binding are there together. With no room for it (`Full`) nothing of it is, nor if its record
  is of other facts (`OtherFacts`). A replica that started again can hold the record without
  the payload and the binding. A submission under the record's facts is a duplicate then too
  (`Again`), found by the record alone. It binds the key, noted in the ledger as bound without
  a payload, and the payload is still to come.
- **A command is initialized here once** (`theorem_a_command_is_taken_once`), whatever
  submissions, copies of its proposal and payloads come for it, unless a Sync released it in
  between. Its facts can still change below COMMIT, for a proposal or a selection that names
  others. They are fixed once it is decided.
- **A payload held is of its command's facts** (`theorem_a_payload_is_of_its_facts`): those of
  its record, and those it was decided under, once it is decided here and ever after
  (`theorem_what_is_decided_keeps_its_facts`). So no command is executed here, or given to a
  peer, as a presentation that nobody accepted. The theorem is over every turn that changes a
  record or a payload: submissions, relayed payloads, a payload that comes later or replaces
  another, a command carried as nothing, one that catch-up installs, a release and what is
  forgotten.
- **What becomes of a payload sent for a command** (`transfer`,
  `theorem_a_payload_sent_is_taken_as_sought`). It is held beside a record only under that
  record's facts. It replaces others only below COMMIT, for a selection or a proposal that
  names its facts, and nothing is taken that a selection rules out.

Two premises are on digests: that the digest of a command's facts depends on nothing else
(`trusted.rs`), and that a payload's identity is its command's, which `follower.rs` checks
before it asks.

Not covered:

- **After a restart**, that a payload row read is of the facts of the record read with it. One
  batch writes both, or the payload's comes after the record's.
- **What `Leader` and `Follower` do with the answer**: the refusal that is sent, the evidence
  published again for a duplicate, the proposal or the acknowledgement of a new command, and
  that a turn of theirs is one of those of the theorems.
- **Which payload rows are durable** (`served`), which `Leader` and `Follower` give `present`.
- **What a payload is sought for** (`Follower::sought`), and the room that a command may take
  (`turn_has_come`).
- **A relayed payload kept for want of room**: its bound, and that it goes with its held
  proposal.
- **That a submission is answered at all.** One dropped for a full table, a fence or a seal is
  the collector's to send again.

## What is proved of the journal's frontiers

- **`C <= M <= J`** is a type invariant of a stream's frontiers, and none of
  the three goes back (`theorem_none_goes_back`). They are no longer decoded
  anywhere, since a decoder would pass over the check.
- **What is durable is never reserved again.** A stream has one batch
  outstanding, right after its durable head. While an append's outcome is
  unknown nothing is reserved, and `reconcile` takes only a head at one end of
  the batch or the other. Over any run, the durable head never goes back, and
  what is reserved comes after all that was durable by then
  (`theorem_durable_is_not_reserved_again`).

Each function that changes a head or a set of frontiers ensures that it takes
one step of those runs, or none. Not covered, and the journal's to give: that an
append reported as failed for certain left nothing behind, and that the head
`reconcile` is given is the one on disk. Nor are the stream allocator, the
records and their digests, and `select_recovery_pointer`.

## What is proved of a collector's answers

A command ends at its collector in one of four ways: with the leader's release once the votes
make it learned, with a final release alone, with this node's own record of its execution, or
with a voter's word that it was decided as nothing. What each needs, and what becomes of a
source that contradicts another, is in `outcome.rs` (S5 of
[TIP-0002](../docs/tip-0002-verification.md)).

- **What answers a command** (`Held::ruling`, `Held::rule_on_record`). A release answers it
  once the votes counted here make it learned. Without the votes only a final one does: of a
  command that was submitted to be answered so, under the admission it was submitted with, or
  one that says that the command was decided as nothing. This node's record answers it if the
  release held says the same, if the votes make it learned, or if a voter's refusal, a repeated
  solicit or a change of ballot let the record speak alone.
- **All sources say one outcome** (`theorem_one_outcome`). Take whatever a collector hears of a
  command in one ballot, in any order: votes, releases, its record and voters' words for a
  nothing. Of those it takes, any two that say for certain what was executed agree with each
  other and with what was answered, in position, revision and digest. One that would not is not
  taken (`Said::differs`). The node stops on it, with both sides reported, if it contradicts an
  answer, or if it is this node's record against the release held, or a voter's word for a
  nothing against a final one held. A second release that contradicts the one held for a
  pending command is refused: the first stays held, and the node goes on.
- **So a caller gets the command's outcome** (`theorem_the_answer_is_the_outcome`), if every
  source that was taken says that outcome.

Not covered:

- **That each source says the outcome.** That a release does, a speculative one too, is what
  Ring 2 and the release gate owe (S7), that a node's record does is the applier's, and that a
  voter says "nothing" only of a command decided so is `Follower`'s and `Leader`'s. That there
  is one outcome is the system's proof (task-d142).
- **`Collector`**, which finds what a message is about and carries out what these functions
  say: that it answers when `ruling` says so, that a retry gets the answer that was kept, the
  window that answers are kept in, and what it still owes each voter.
- **The bytes.** An answer too long to be delivered is an error that says so, and a late
  release is compared with the answer that was given. That a digest is of the bytes sent with
  it is not checked here.
- **What isn't compared.** A change of ballot voids a release that was held. A record is not
  read of a command that was answered. And a speculative release that is held doesn't stop a
  voter's word for a nothing, though it contradicts it.
- **That a command is answered at all.**

## What is proved of the leader's reads

A frontend sends a current read to the leader it follows, and a voter asks the leader how far
its state is current. The leader answers either without ordering anything
([Section 6.3](../docs/design/tuplesky-design.md)). Two parts of its
`ReadBarrier` are proved: `reads/rounds.rs`, the rounds that ask the voters whether they still
hold its ballot, and `reads/wait.rs`, what each read or ask waits for.

- **A round confirms with a slow quorum, and only with one** (`Rounds::answered`). The leader
  counts as one voter and its own answer as none, a voter counts once, and an answer counts
  only at the round's ballot. Where the leader alone is a slow quorum the round confirms as it
  starts (`Rounds::start`).
- **What covers a read started after it arrived**
  (`theorem_what_is_covered_was_confirmed_after_it_arrived`). Over any run of rounds that
  start, are answered and are forgotten, at any ballots: if a round covers what arrived at some
  moment, then that round started at a later one, at the read's ballot, and every voter of its
  quorum but the leader answered it after it started.
- **When it is answered, and at what position** (`Wait::advance`,
  `theorem_an_answer_is_current`). A read is due at the first turn at which its round has
  confirmed and everything the leader had proposed when it arrived has executed, and then at
  what the leader had executed at that turn. The position does not move after that. It is
  refused when its ballot is not the one led or it waited too long, whichever turn that is, and
  otherwise it waits.
- **A round starts unless one of the ballot is young** (`Rounds::may_start`), so rounds don't
  hold each other back for longer than the spacing.

With `theorem_a_read_waits_for_what_came_before` of a leader's proposals, a read that is due
has every command that was learned in this ballot before it arrived below its position.

Not covered:

- **What a voter's answer says.** That a voter confirms only the ballot that it promised last,
  with no other promise in flight, is one condition in `Voter`. That no later leader had
  anything decided before the read arrived then is the system's proof
  (`theorem_a_read_misses_nothing`).
- **What earlier ballots decided.** It comes before this ballot's first proposal in the order
  that commands execute in, which that theorem has too. A leader that has proposed nothing
  in its ballot refuses.
- **`ReadBarrier` and `Voter`**, which make the turns of these theorems out of messages: that
  the size they give is a slow quorum's and one and the same for all rounds, that those who
  answer are voters of it, that a held read is given each turn, and that what they send is
  what `advance` said.
- **The store.** That the snapshot a read is planned over has reached its position is one
  comparison in `evaluate`, and that it then has every command below that is the
  materializer's.
- **The negative control** `skip-read-confirmation`, which gives `start` a quorum of one.
- **That a read is answered at all.**

## What is proved of the store a peer speaks from

A voter records the store that each peer voter first spoke from, under each incarnation, and
refuses the promises and reports of a peer that names another one: it was wiped and
initialized again, and must not count as the voter it was
([task-d121](../docs/design/tuplesky-prs-plan.md#task-d121)). `peer_store/rows.rs` has the rows
that were read or written since boot, and the batches that are still in the journal.

- **What is let through** (`StoreRows::known`). A peer is heard under the store that its row
  names, and once the row is durable. While the row is in the journal the message waits for
  its batch, and a message that names another store is refused, durable or not.
- **What waited goes on once its row is durable**
  (`theorem_what_waited_is_heard`). When the batch is durable the peer is known under the
  store it named. When the batch failed, the row is gone and the peer's next message is
  recorded again. Batches are taken in the order they were written, up to the first of which
  nothing is known (`StoreRows::settle`).
- **A peer is heard from one store** (`theorem_a_peer_is_heard_from_one_store`). Take any run
  of rows that are read and written, batches that become durable or fail, and restarts, each
  of which finds the first of the batches in the journal on the disk, any number of them. If a
  peer was heard under one store at one moment and under another at a later one, the two are
  the same store.

Not covered:

- **The disk.** The theorem has a row written only where the disk has none, which `PeerStores`
  reads by key just before, that a batch told as durable is on the disk and one told as failed
  never gets there, and that a restart finds the batches in order. The last three are the
  journal's.
- **That the batches in the journal have barriers of their own**, which `BarrierAllocator` of
  coord-core gives. A batch that lands is found by its barrier alone.
- **`PeerStores` and `HeldFrames`**, which carry out what the rows say: that a message is given
  to the machine only when it passed, the bounds on what is held, and that a held frame goes on
  with its own batch.
- **What records nothing.** A candidate's `NewLeader` and a Sync's leader are refused under
  another store than the row's, and go on without a row. A Sync that counts another store for
  some other voter is installed.
- **What a store says of itself.** That a voter names the store that it runs on, and that two
  stores never have the same name.

## What is proved of what a node counts as journaled

A node executes commands in groups, and reports each as applied before the group is in the
journal. What it may do then rests on where the group is: its voter forgets only commands
whose execution its journal holds, and a result goes out no earlier than that, except where
the domain releases results at execution (S8 and part of S7 of
[TIP-0002](../docs/tip-0002-verification.md)). `coord-storage`'s `apply/flights.rs` has the
batches of each group and which of them were reported `JournalDurable`, and the daemon's
`node/owed.rs` what the groups led to and the node still holds.

- **What is said to be in the journal is there**
  (`theorem_what_is_said_to_be_journaled_is`). Take any run of commands that are executed,
  groups that are handed off, storage facts and commits of the projection. Every command that
  was executed at or below the position that `Flights::journaled` gives is in the journal. A
  read at the barrier is laid over the same groups, those that this position counts.
- **An outcome in doubt changes nothing** (`Batches::note`, `lost`). Only the word that a batch
  is durable counts it as journaled, and only the word that it was definitely not committed as
  lost. A failure of any other class is neither, so the group waits for what a reconcile finds.
- **Nothing goes out early** (`theorem_nothing_goes_out_early`). Over any run of groups that
  close and positions that are reported: a result goes out only once its group was in the
  journal, and everything else only once the projection committed it. What groups led to goes
  out once and in their order, and none of it is lost. A group that submitted nothing goes with
  the last one before it.

Not covered:

- **What the facts say.** That a batch reported `JournalDurable` is in the journal, that what
  the projection has committed is there too, and that a reconcile finds out what became of a
  group in doubt, are `JournaledStore`'s. The arithmetic of the last is `StreamHead::reconcile`,
  proved of the journal's head.
- **`Applier`**, which makes the run out of what it does: that commands execute at rising
  positions, above all that the projection holds, that each goes into the open group with its
  own batch, and that every storage fact of them is noted here.
- **`Node`**, which hands `Owed` a group's position with what the group led to, tells it no
  position but those that the applier gives, and tells its voter of the executions through a
  result's position as that result goes out. That a result's position is not past its group's is
  the applier's.
- **Commands executed outside a group**, on a store that doesn't chain them, and a group that
  is finished rather than handed off, on any store (`finish_group`, which a floor asks for):
  both are in the projection before the node hears their outcomes.
- **That a group's results go out at all.**

## What is proved of what a restart attaches to

A node that starts again has a projection, perhaps the image of a checkpoint, and a journal,
and takes its voter's state out of them. `coord-journal-api`'s `replay.rs` follows the
journal's records one after another, and `coord-storage`'s `journaled/doubt.rs` and
`protocol/payloads.rs` have what becomes of an append whose outcome was unknown, and what the
voter's records come back with.

- **A replay takes a stream's own records, each once and in order**
  (`theorem_a_replay_takes_each_record_once`): all of one cluster, domain, replica and
  stream, none of an incarnation later than the stream serves, and none of an earlier one
  than the record before it.
- **A state is only carried on if it was made of the journal's records**
  (`theorem_what_a_replay_continues_is_the_streams`,
  `theorem_what_a_replay_reaches_is_the_streams`). If the journal has a record after the ones
  a projection's stamp counts, and the replay takes it, then the projection was made of the
  journal's own records from the first one on, or two different records at one sequence have
  the same digest. The same holds of a projection whose digest is the one that a replay of
  the journal's records reaches, whether that starts after a checkpoint's image or, where
  there is none, at the first record.
- **An append in doubt is settled by what the journal holds** (`doubt::settle`,
  `theorem_every_barrier_is_told`). While a node runs, a reconcile reads the journal's durable
  head. If it is the append's last record, each barrier that waits is told that it is durable,
  and if it is where the append began, that it never will be. If it is anything else, nobody
  is told anything and the domain is quarantined.
- **A record that says its payload is held comes back with the payload** (`hand_over`, part of
  S9): the row of its command, which holds that command's payload, or the restart is refused.
  A command decided as nothing comes back only without a row. One that executed below the
  window comes without its payload, and the follower keeps none for it.

With `Frontiers::recovered`, a restart goes on only with `C <= M <= J`.

Not covered:

- **The bytes on the disk.** That the journal gives back what was synced, that its durable head
  is its last whole record, and that a stamp is written in one transaction with the rows of the
  records that it counts, are the engines'.
- **A state with nothing after it to compare.** Where image, projection and journal end at one
  record, only the image's digest and the projection's are compared.
- **The incarnation that a stamp's record was written under**, which a stamp doesn't say. The
  first record that a restart reads is compared with the one the stream serves alone, and each
  later one with the record before it too, across the projection's stamp.
- **What a record's digest covers.** It is derived over all of the record as it is sealed and
  decoded, and the theorems take it as part of the record's place.
- **`JournaledStore::attach_with_image`**, which finds the three frontiers, runs the two
  replays and refuses what they refuse, and what lowering a record does to the projection and to
  the recovery map.
- **`read_protocol_kept`**, which reads only the recent window of the executed commands and
  each key's tails below it: that the follower it builds is the one that the full read builds
  is tested, and not proved. Nor is it proved here that every row of the epoch is read.
- **What the rows say.** That a voter writes the payload's row no later than the record that
  claims it is proved of the follower and the leader, above.

## What is proved of executed history in segments

The rows of what a voter executed are in memory until an immutable file, a *segment*, holds
them, and the files are written beside the commits that go on adding rows and changing them.
`coord-storage`'s `history/layer.rs` has the two parts laid one over the other.

- **A history reads as one table** (`theorem_history_is_one_table`). Over any order of rows
  put, writes of segments begun, given up and taken, and rows let go of, each collection shows
  at each position the last row put there, or none if it was deleted. Only a put changes what
  is shown, and only at its place.
- **A boot reads the same** (`theorem_a_boot_reads_the_same`). A history laid over an image
  that shows the same rows, and given the same rows since, shows what the first one does,
  whatever segments either of them wrote.
- **What each function does.** A row is let go of only when a segment taken holds that same
  row (`settle_one`). A write taken is the one that was begun, its segments follow those there
  are with no gap and no overlap, or replace one by a later generation, and anything else is
  refused with nothing changed (`take`). A reader's next row at or after a position is the
  next one shown: none is left out (`next_held`).

Not covered:

- **The files.** That a segment gives back the rows its draft was given is what the proofs
  take on trust of `history/file.rs`. `publication_crash.rs` cuts the power at each operation
  of a write, `history_segments.rs` damages each byte of one, and the unit tests read rows back.
- **The ordered map in memory**, `imbl`'s, behind `history/rows.rs`.
- **When a file may go.** That the image a crash would boot from keeps its segments' files
  (`Imaged`) is tested, with a negative control.
- **Which rows are put**, from which records of the journal: the lowering's.

## What is proved of a command's facts

A command's rows are made from its plan. What its command doesn't say of the plan is its
*facts* ([TIP-0003, phase F7](../docs/tip-0003-f7-design.md)). `coord-storage`'s `facts.rs`
takes them out of a plan and makes the plan again.

- **The plan comes back whole** (`lemma_comes_back`). For every plan that `facts_of` accepts,
  `plan_of` gives one back from its facts, the command's puts and the versions that its writes
  replaced, and it is the same to the byte: each change, each event and the answer.
- **What facts say** (`facts_of`). Each write is of a put of the command with that very key and
  value. A plan with a lease, a delete or a change of anything else has none. Neither has one
  that replaced a version of its own, which no event row holds yet.
- **Facts that don't go with the command** make no plan (`plan_of`): a put that the command
  doesn't have, or a replaced version that is not there.

Not covered:

- **Which puts a command names** (`puts_of`). Both directions use it, so a put left out makes
  `facts_of` refuse the plan.
- **That the version read is the one replaced.** It is the event row of that key at that
  revision, and an entry never changes after it is written. Debug builds read it there for
  every command and compare the rows, and a voter that journals facts does so for one in 64.
- **The bytes of a record**, which serde makes and reads, and the rows made from a plan
  (`plan_to_batch`): the same comparison, the record's checksum, and tests.

## What is proved of compaction beside them

A start makes the plan of each record of facts past the published image again, so it needs the
versions that they replaced. `coord-storage`'s `compaction/rule.rs` says how far compaction goes
meanwhile.

- **The versions stay** (`what_facts_replaced_stays`). While a record of facts waits for an image,
  compaction deletes no version that its command replaced, whatever the replicated floor is.
- **Each such record waits** until the pointer to an image that has it is published (`Hold::note`,
  `Hold::published`): no other step ends the wait, a record noted twice included.
- **Nothing else changes.** With no such record, the floor is the replicated one (`floor_in_use`).

Not covered:

- **When `note` and `published` are called**: a record before compaction can see its version, and
  an image when its pointer is durable and not when it is written. Two negative controls and the
  crash tests are for that.
- **How soon the wait ends.** A span of up to 256 records ends as one, and the unit tests show it.

## What is proved of the whole system

Everything above is about one call of one function, or one part of one voter.
[`system.rs`](../crates/coord-consensus/src/system.rs) is about all voters
together. It has the protocol, slow and fast, as steps that voters take in any
order, for any number of voters, ballots and commands, and proves what holds in
every state that they can reach. Only Verus reads it. Its header says why the proof works.

- **The steps** ([`model.rs`](../crates/coord-consensus/src/system/model.rs)):
  a leader proposes; a voter pre-accepts a command, which is its vote for a fast
  decision, before the proposal or after it or without one, as may a leader that
  restarted and leads no more; a leader writes down its proposal, which is its
  vote, before it can accept it or at once with that; a voter accepts, learns,
  executes, or takes the next decided record of a peer's executed order; a voter restarts, promises a ballot with its report,
  or promises it too late; a candidate selects from a majority's reports, and
  commits what it executed just as they have it; a
  voter synchronizes to the Sync and installs its entries one by one. They are
  those of [`Recovery.tla`](../spec/tla/README.md) with its `"bag"`, without the
  model's bounds. A message is what a step reads of the state that sent it, and
  it is never taken back, so it may arrive late, twice, out of order or not at
  all.
- **The invariant** ([`invariant.rs`](../crates/coord-consensus/src/system/invariant.rs)):
  `theorem_step_keeps` says that every step keeps it. Its core is `pair_ok`:
  what may still be decided at a ballot, by a majority's acceptances or by the
  fast set's votes, the selection of each later ballot has, as the same, unless
  nothing can be decided at the later one any more. That it also comes at the
  same place follows: in the order of a ballot, each command depends on the one
  before and on nothing after it, so an order of decided commands can go on in
  one way only (`theorem_one_order` in
  [`facts.rs`](../crates/coord-consensus/src/system/facts.rs)).
- **The three hard steps.** [`bind.rs`](../crates/coord-consensus/src/system/bind.rs)
  has why a selection keeps all that may be decided: a majority's reports show
  it, or their voters forgot it, and then the candidate executed it (task-d10).
  [`kept.rs`](../crates/coord-consensus/src/system/kept.rs) has why the order
  check drops no vote for what may have been decided fast at the source, below.
  [`takeover.rs`](../crates/coord-consensus/src/system/takeover.rs) has why a
  new leader's re-proposals go after all that is decided, also if it learned
  some of that after it bound its selection, and with entries that wait on a
  re-proposal placed after it (task-d33, task-d34).
- **The order check** ([`check.rs`](../crates/coord-consensus/src/system/check.rs)).
  The candidate can't tell a command that was decided fast from one that some
  voters had in the same place by chance. The check drops a candidate that what
  the selection has speaks against. The model takes from it what its own
  contract gives (`Board::never_drops` in
  [`recovery/order/proof.rs`](../crates/coord-consensus/src/recovery/order/proof.rs)):
  if no pass of the check may drop one of a set of candidates, whatever others
  are kept, all of the set are in the selection. `lemma_check_keeps` proves that
  a command that may have been decided fast is in such a set, with all
  candidates that are voted for as they are in its leader's order. One of those
  can fail, on account of a candidate that it goes after and that the leader has
  otherwise or not at all. That one then fails too, and the check drops first
  what goes after nothing else that fails. It rests on what a vote says of its
  voter ([`evidence.rs`](../crates/coord-consensus/src/system/evidence.rs)): that
  the voter had a record of all that the vote depends on, so its votes go round
  in no circle; that it had settled what the entries of its Sync depend on,
  as it votes for nothing before it installed them all (task-d150); that
  whoever accepted a proposal settled what that depends on; and that a voter
  votes for nothing that its ballot's selection left out as decided, for which
  it needs the installer's rule of task-d147. An entry that a stale record puts
  elsewhere says nothing (task-d148).
- **The journal** ([`stored.rs`](../crates/coord-consensus/src/system/stored.rs)):
  a voter goes on in memory before its journal has what it did. Its steps wait
  in a queue, in the order in which it wrote them. The others see a step once
  the journal has it, but for a leader's proposal, which leaves as soon as the
  leadership is durable (task-d98). A crash drops the queue. In
  [`memory.rs`](../crates/coord-consensus/src/system/memory.rs),
  `theorem_move_is_a_step` says that what the journals hold goes through the
  steps above and no others.
- **What follows for any run**
  ([`runs.rs`](../crates/coord-consensus/src/system/runs.rs)):
  - two ballots that decide a command decide it alike, with the same
    dependencies and facts (`theorem_two_ballots_decide_alike`);
  - of any two voters, at any two times, the one that executed fewer commands
    executed the first ones of the other's, in the same order
    (`theorem_all_execute_one_order`);
  - what a voter executed was decided, and as it executed it
    (`theorem_what_executes_was_decided`);
  - a selection does not propose again what a lower ballot decided or ever will,
    neither as it was nor as nothing, unless its own ballot decides nothing,
    ever (`theorem_nothing_decided_is_proposed_again`). An entry that is made
    nothing in place is not covered (below);
  - all of it holds of what the journals hold
    (`theorem_journals_run_the_model`), and one order is executed also by voters
    that executed in memory only, whether or not a crash takes it back
    (`theorem_all_execute_one_order_in_memory`).
- **Reads and clients** ([`reads.rs`](../crates/coord-consensus/src/system/reads.rs)):
  - a read that a leader answers after its barrier sees whatever any voter had
    executed when the read came, and more: every order of decided commands that
    could have been executed by then, in which each depends on nothing but those
    before it (`theorem_a_read_misses_nothing`). Of a command decided while one
    that it depends on is not, it says nothing: nobody can have executed it. The
    barrier is what the code waits for: a majority that confirms the leader's
    ballot after the read came, and the leader's execution of all that it had
    proposed by then;
  - clients see one history (`theorem_clients_see_one_history`): there is one
    order of the commands such that each answer, to a command or a read, is what
    that order gives at one place in it, and an operation that starts after
    another was answered has its place after that one's. That is
    linearizability, for operations that were answered. That order may have
    commands that the history doesn't mention. If the history has every call,
    also those without an answer, and no command twice, then each command of the
    order is one of its calls (`theorem_a_history_of_every_call`). That a client
    calls a command only once is a premise: a retry is the same call.
- **The steps can be taken.** `theorem_a_decision_outlives_its_leader` in
  [`witness.rs`](../crates/coord-consensus/src/system/witness.rs) is one run of
  three voters: a command is decided fast, with one acceptance and one vote,
  and only the old leader learns it. The other two carry it over from that vote,
  and a second command is decided and executed after it.
  `theorem_a_crash_loses_executions` is a run where a leader executes a command
  with nothing in its journal, could answer a read with it, and comes back
  without it. In `theorem_a_leader_votes_before_it_accepts` a command is decided
  fast with no acceptance at all, and in
  `theorem_a_candidate_commits_what_it_executed` a selection has as decided what
  every report has as accepted.

84 mutants each take one guard out of a step, or one thing that the order check
gives, and the proof fails for each. The proof holds without six others, which
are there for another reason or say something twice: that a selection keeps no vote for what the
candidate knows is decided, as the candidate's own report has it at COMMIT; that
what is proposed as nothing is among what is proposed again; that no entry at
COMMIT waits on what is proposed again, as what it waits on was decided; that a
Sync keeps a commit that the voter had yet to install; that a voter doesn't
release a command that the Sync names; and that a leader doesn't propose what it
executed or has yet to install, as it proposes nothing that it has a record of.
Nothing here says that a command is decided in the end, which some of them
serve. Two guards serve the fast path alone. The installer's rule of task-d147
keeps a voter from voting for what its ballot left out as decided. The bound of
task-d10 is why nothing gets lost that is forgotten: a voter that executed a
command may have forgotten it, and then the candidate must know it.

Not covered:

- **That the code takes these steps**, but for a selection, below. The contracts
  above say what the parts do, and nothing proves that a machine made of them
  does only what a step here allows. For that the link is the simulator's traces,
  which task-d135 checks against the TLA+ model, and that model's likeness to this
  one, which was checked by reading.
- **What a queue takes for granted.** The journal takes a voter's steps in
  order, each whole, and keeps what it said is durable. Which records make one
  step, and what an append in doubt leaves, is for the link above. A peer hands
  on only executions that its journal has.
- **That a selection fits in one order.** That there is one order of all that a
  selection has, each after what it depends on and after the one before it
  (`in_line` in [`model.rs`](../crates/coord-consensus/src/system/model.rs)), is a
  premise of the model's step. What
  [`recovery/order.rs`](../crates/coord-consensus/src/recovery/order.rs) proves is
  that the check finds an order of what it keeps, which could leave two commands
  that neither waits on the other. `tests/protocol_sim.rs` asks it at every
  selection of every run (`in_one_order`), after what the candidate executed, and
  found none that doesn't fit.
- **What a path says.** Here a vote's path is a digest, whatever it is a digest
  of. The proof takes from it only that the votes which decide a command fast
  have one and the same, and the code's own check asks more: that it is the
  leader's.
- **An entry made nothing in place.** Where nobody reports the payload of an
  entry at ACCEPT or of a candidate kept, `select` may keep the entry and
  replace its facts by those of nothing (`decide_nothing`, task-d121). The model
  has no payloads, and its entries are what was reported. That this changes
  nothing decided rests on the payload's row being durable before a vote or an
  acceptance leaves, on task-d120's wait, and on no report leaving out what its
  voter holds undecided. The model has only the other form: what is proposed
  again as nothing.
- **A read's answer** is the state after the commands that the leader executed.
  That the bytes are what that state says is the state machine's and storage's.
- **An answer's way to the client.** The theorem starts from what an answer
  says: some voter executed the command, or the leader's barrier was met. What
  the collector checks before it answers is in its own contracts. A leader also
  releases a result as soon as the command and all before it are committed, and
  executes it after. The theorem places an answer to a command only once a
  voter executed it.
- **Floors, handoffs, and more than one key's order.** Every command
  conflicts with every other, as under `CONSERVATIVE_KEY`.
- **A voter that comes back without its storage.** Section 5.4 rules it out.

## What links a real selection to the whole system

The theorems on a selection have premises on the reports, and the model has a
step that selects. [`link.rs`](../crates/coord-consensus/src/link.rs) proves
that the two go together. It is about a real candidate and real reports that say
what the model's do: the same voters, ballots and commands under other names, the
same phases, votes, dependencies, paths and facts (`Names::report`,
`Names::knows`). Every vote is on one key, as every command of the model conflicts
with every other.

- **The reports remember what was decided**
  (`theorem_a_slow_decision_is_recorded`, `theorem_a_fast_decision_is_recorded`).
  `H(reports)` holds of every decision that a ballot of the model made, given that
  whoever took part in it and hasn't forgotten the command reports its payload,
  which the model leaves out.
  [`shown.rs`](../crates/coord-consensus/src/system/shown.rs) proves it in the
  model's terms.
- **The order check never drops what was decided fast**
  (`theorem_a_fast_decision_is_in_order` in
  [`order.rs`](../crates/coord-consensus/src/link/order.rs)). Whatever a pass of
  the code's check may find and drop, a pass of the model's may (`lemma_fails`,
  `lemma_drops`), and `lemma_never_dropped` proved that no pass of that drops what
  may have been decided fast. So the premise `in_order` holds.
- **No fast decision is lost** (`theorem_a_selection_keeps_a_fast_decision`). That
  is S2's theorem with these two put in: nothing is left to ask of the history
  behind the reports, or of the order check.
- **What the code selects is a step of the model**
  (`theorem_a_selection_is_a_step` in
  [`step.rs`](../crates/coord-consensus/src/link/step.rs)). A decision that meets
  the contract of `select_counted`, and that the candidate doesn't refuse for a gap
  (`selection_gap`), has the entries, re-proposals and nothings of a selection that
  the model allows. So what is proved of every run of the model holds after it.
- **So is committing what the candidate executed**
  (`theorem_what_ran_is_committed_in_a_step`). Before it binds the selection, the
  candidate marks the commands that it executed (`commit_executed`, above). What
  it binds then is a step of the model too.

Not covered:

- **That real reports say what the model's do.** What is proved of
  `reporting.rs`, above, is one voter's report of its own rows. That those rows are
  what a voter of the model holds is the same question as whether the machines take
  the model's steps.
- **One order**, a premise here as in the model.
- **An entry turned into a nothing** (task-d121). The model has no payloads, so
  that a missing one can end a command is not a step of it. The last theorem is
  about selections that turn none.
- **Commands on several keys**, or on none in common. The check then lets a
  command pass for more reasons than on one key.
- **Fast decisions under C1**, which no voter runs.

## Which tests a proof replaced

[`retired.toml`](retired.toml) lists every test taken out because a proof
covers it (task-d143). A test goes only if all of this is so:

- **A proof covers what it asked**, and says which TIP-0002 property that is.
- **The premises are written down**, and tests that check them remain.
- **Nothing is lost that only it noticed.** Of the changes that the test failed
  on, each is rejected by Verus or fails a test that stays. One of them is a
  mutant of `proofs.toml`, so the job checks that it still is.
- **Success is still asked for.** Where a contract allows a refusal without
  saying when, as that of `handoff::resume` does, tests that stay get each
  success it can return.

Tests of what is listed above as not covered stay, and so do the tests of
progress, budgets and cost, `model.rs`, `differential.rs` and the simulator's
rows. `leader.rs` and `follower.rs` have no contracts, so the tests that drive a
whole replica stay: they check that the machines call what is proved as its
contracts ask.

To take out another, add its entry; `check_proofs.py retired` checks the names,
and that each test that remains is one that always runs.
If a proof or a mutant named there goes, the entry needs another, or the test
comes back.

## How the source is written

The contracts are attributes that only Verus reads
(`#[cfg_attr(verus_keep_ghost, verus_spec(...))]`), and proof steps are
`proof!` blocks under `#[cfg(verus_keep_ghost)]`. No build sets
`verus_keep_ghost`, so rustc compiles the plain Rust that is left, no crate
depends on `vstd` or on Verus's macros, and `cargo xtask check-deps` refuses
them if one ever does.

`proof.rs` and `trusted.rs` are Verus syntax, inside `verus! { }`. rustfmt
leaves those regions alone, and `verusfmt --edition 2024` formats them.

A crate is proved after those it depends on, and reads their contracts, so
nothing proved in one is assumed in another. For a type whose `==` or order a
proof uses, `verus_eq!` or `verus_ord!` states the law and Verus proves the
derive. Verus would try to prove serde's derived code too, so under Verus such a
type has `verus_serde!`'s stand-in instead.

Verus proves what it reads, so it must read what ships. `trust` lists as
`differs` any code that only one of Verus and a build reads, other than ghost
code and the derives of `Debug` and serde.

An assumption goes in a `trusted.rs` or, when it is about one function, on that
function: Verus runs with
`--no-cheating`, which refuses `assume`, `external_body` and the like outside an
item marked `verus::trusted`. It also needs an entry in `trust.toml`, with its reason.
Changing the trusted code, or the `requires` of a function that is not private, fails the
check until `trust.toml` says the same; the failure prints what to put
there.

## Running it

```sh
python3 scripts/ci/install_tools.py --proofs   # verus, verus-z3 and verusfmt into ~/.cargo/bin
rustup toolchain install 1.100.1 --profile minimal
cargo xtask check-tools --proofs
python3 scripts/ci/check_proofs.py              # trust, retired, format, verify, mutants
python3 scripts/ci/check_proofs.py verify       # about 100 seconds on 4 cores
python3 scripts/ci/check_proofs.py measure      # proof lines to the code lines they cover, the slowest functions
```

1.100.1 is the Rust toolchain this Verus is built for
([`tools/manifest.toml`](../tools/manifest.toml)). It checks the proofs and
builds nothing that ships. verusfmt has no Linux aarch64 release; there,
install Verus alone with `--only verus --only z3`.

To move to another Verus: change its version, URLs, checksums and
`toolchain`, and Z3's version and checksums, in one reviewed change with
whatever the proofs then need.
