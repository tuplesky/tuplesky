# Collector contract, revision 4 (task-33, revised by task-c02, task-c01 and task-d133)

The collector is the trusted component that turns an admitted client
request into a SwiftPaxos command, fans it out to the voters and
establishes the result from source-exact evidence (design Sections 3,
3.2, 3.3, 4.3, 4.4). Two implementations share this contract: the Rust
frontend (`crates/coord-collector`) and the authorized Go collector inside
Kine (task-m02). Go implements *collection*, never a second voting state
machine. This revision is frozen; changes are a new revision.

**What revision 2 changed.** Revision 1 assumed that what a voter said
about a command reached the collector that submitted it. It need not: a
voter that learns a command from a peer acknowledges it before any
submission has told the voter's frontend which collector asked, and a
frontend that holds such evidence for a while and then lets it go left
the collector short of that voter's evidence for ever, on a command the
domain had executed. Two things close that. The voters repair it
(task-c02, `coord_consensus::replay`): an exact duplicate submission --
same identity, same admission facts, same acknowledged floor --
publishes the same acknowledgement again, to the frontend only, under
the same gates as the first time. And the collector completes what it
half holds from the durable record of the command's execution on its
own node; see *Release*. Nothing about evidence or learning moved: a
command is established on exactly the evidence it was before, and the
record is never counted as a vote.

**What revision 3 changed.** Revisions 1 and 2 said fan-out was to every
voter at once and said nothing about a destination that could not take it. In
practice the transport dropped that copy and nothing re-offered it, so
a command ran on whatever subset happened to be free while the caller
was told nothing. Delivery is now a stated obligation with a stated
end: see *Dissemination*, and the admission rule it forced in
*Submission and fan-out*. Nothing about evidence, learning or release
moved -- a command is established on exactly the evidence it was
before.

**What revision 4 changed.** No rule, and no code. Revisions 1 to 3 said
less than the code enforced. Their slow predicate counted fast
acknowledgements whose dependencies equal the leader's, and the leader
for its proposal, which the code stopped doing in task-d19. Their fast
predicate compared paths without the dependency set, which the code
added in task-d34. *Evidence* now states the code's rules, each with the
function that enforces it and a test that fails without it (task-d133,
TIP-0002's V0b). It also states two rules the code enforced that no
revision mentioned: one admission per command, and C1's fast quorum.

## Roles and authority

| Role (from `Hello`) | May submit `Submit` to voters | Receives evidence | Votes |
|---|---|---|---|
| `Frontend` | yes, for admitted native clients | `Evidence`, `Release` | never |
| `KineCollector` | yes, for its bound domain | `Evidence`, `Release` for that domain | never |
| `Client` | no (`RoleNotAuthorized`) | no | never |
| `Voter`, `Observer`, `Learner` | no | n/a (peer plane) | voters only, on the peer plane |

Role-scoped collector access never becomes general request or voting
access: a voter admits a `Submit` only from a collector role, and nothing
that arrives on an API-class connection is ever counted as a vote. The
native SDK talks to a frontend because it is not a trusted collector.

## Frames

See `spec/wire-v1.md`, "Collector frames": `Submit` (`0x0103`, collector
to every voter), `Release` (`0x0701`, leader to collector), `Evidence`
(`0x0700`, voter to collector). Evidence is the postcard `ProtocolMessage`
the voter published to its frontend peer identity: `LeaderReply`,
`FastAck` or `SlowAck`. Anything else in an `Evidence` frame is
`NotEvidence` and is not counted.

A frontend with a voter beside it sends a Range without an explicit
revision to the leader of the ballot it follows as `Read` (`0x0107`),
and answers it from that leader's `ReadAnswer` (`0x0702`) only when the
answer is `Served` and comes from that leader; a refusal, an answer from
anyone else or no answer within 1.5 s orders the read as a `Submit`
instead (task-d50). The answer goes through the same output gate as an
ordered result.

A voter's frontend answers from that voter's policy only while it is
fresh (#320). Every half allowance (`[limits]
max_policy_staleness_millis`, 5 s by default), it sends `Freshness`
(`0x0108`) to the leader of the ballot the voter follows, or asks its
own voter when that voter leads. The leader answers `FreshnessAnswer`
(`0x0703`) with how far it had executed once a later round confirmed
its ballot. The voter takes the answer only from the voter it asked,
and once its committed projection has reached that position, the ask's
send time is its stamp: the policy answers while the stamp is within
the allowance. Past it, a bind is refused as unavailable, output is
held as pending and a watch closes as source-lost. A process with no
voter is never fresh, and refuses every bind.

A leader holds a freshness ask at most 1 s and then refuses it
`Expired`. It holds at most 256 asks, and at most 4 from one connection
or from its own voter: only about three of a voter's asks can still
make it fresh (sent now, half an allowance ago, an allowance ago), so
one origin cannot take the places the others need. Past either cap it
refuses `Busy`. After a refusal, or an ask it could not send, the voter
asks again at an eighth of the allowance. The allowance runs on the
voter's monotonic clock, which stops while its host is suspended: a
voter resumed after a freeze answers for at most what was left of one
allowance (#320). A leader built before #320 closes the connection on
`0x0108`, so a voter with the bound under it stays stale: a domain
moves its voters to a build with the bound together.

Beside each ask it sends over a link to its leader, a voter's frontend
sends a progress report (task-d172): `Freshness` at version 2,
`ProgressV1 { replica, ballot, executed }`, how far the voter has
executed. It sends one only where the link was granted capability
`0x0021` (`spec/wire-v1.md`), so a leader of an older build never gets
one, and a lost report is sent again with the next ask. Nothing answers
it. The leader reads a report only while it leads the report's ballot,
and only from a collector whose certificate names the report's
replica at that voter's current incarnation, and keeps a
catch-up reserve from them (`docs/design/tuplesky-design.md` 13.1).

## Admission

A request enters through the admission interface with the connection's
verified caller (role, session, rule generation, scope ceiling). The
request must decode as a canonical `RequestV1` whose logical bytes
re-encode identically; its retry key must name the collector's cluster and
domain and the caller's own session; the session must be below its
pending bound. Admission mints the sealed `AdmissionReceipt` (receipt
identity under the `admission-receipt` hash domain). Raw tokens never
appear on the wire or in traces.

## Submission and fan-out

```text
command_id = H(command-id domain, retry_key, canonical logical bytes)
```

* The first presentation of a retry key binds it to its command; the same
  key with another payload is `RequestIdentityConflict` and is never
  submitted.
* A retry of a pending command re-attaches the caller and sends nothing.
* A retry of a resolved command returns the retained outcome.
* The domain has two admission bounds and **both are reserved before any
  destination is offered anything**: a pending-command bound, and a bound
  on the submission envelope bytes held for commands that still owe a
  destination. The byte bound is sized in whole envelopes -- a request
  at the size limit plus what the envelope carries around it -- so a
  valid request always fits a free pending slot. At either bound a new
  submission is refused with backpressure. Unresolved entries are never evicted, and a cancelled
  entry frees no slot.
* A refusal therefore means *nothing was offered by this attempt*. It is
  not evidence that the same identity was never submitted from
  elsewhere. **Past the point of dispatch no destination's answer may
  become a refusal of the command**: a queue that was full says
  something about that destination and nothing about whether the command
  will be established.
* Fan-out targets are **every voter of the configuration, at once**. The
  leader is one target; no voter relays the submission and no follower
  waits for a leader hop before voting (the fast-set follower's `FastAck`
  leaves on arrival of the `Submit`; a follower outside the fixed fast
  set adopts the leader's order and answers with `SlowAck`, which is the
  source rule, not a relay).

## Dissemination

Delivery, and nothing here is consensus. An enqueue accepted says a
destination's ingress took responsibility for the frame; it is not a
vote, not durability, not application, and a destination that later
fails or makes no progress remains the same-identity retry and recovery
problem it always was.

**All-voter targeting is required; all-voter acceptance is not.** Every
voter is offered the submission, independently and without blocking.
One destination's refusal never delays another's offer and never blocks
the command.

* While a command is unresolved, the collector that accepted it **owns
  re-offering** what could not be queued. A caller does not repair this
  by presenting the request again: a retry of a pending command attaches
  and sends nothing, deliberately, and is not the delivery-retry
  mechanism.
* A repeat is **another delivery attempt for the original submission**:
  the same command identity, retry key, canonical request, admission
  facts and acknowledged sequence floor, from one retained envelope. It
  is never rebuilt from current session state, which would mint fresh
  admission facts for a command already submitted under others.
* A repeat names **only the destinations that still owe an enqueue**.
* Refusals are classified, because they need different treatment. A full
  queue and an absent route are delivery backpressure and are offered
  again on a floor with exponential backoff to a ceiling. A target the
  committed configuration does not name as a voter, and an envelope a
  route can never carry, are **not** on that schedule: repeating them is
  a busy loop with a known answer. They are remembered and reported at
  settlement, and only a reconfiguration revisits them.
* Re-offering is bounded in **memory and rate, never in obligation**.
  There is no attempt limit after which an accepted, unresolved command
  is forgotten. Scheduling is fair across commands and capped per turn,
  so one congested destination starves neither the other destinations
  nor new work, protocol traffic or recovery.
* A due re-offer is carried out **without any other traffic**. The
  collector says when its next re-offer falls due, and the runtime wakes
  for it; a runtime that waited only on its sockets would leave a quiet
  domain's refused submission unoffered until something unrelated
  arrived or the caller retried.
* A caller that times out or disconnects is detached; **the command
  keeps its delivery obligation**. A client deadline is not the lifetime
  of work the domain has accepted.
* **The obligation ends at settlement.** A command may legitimately be
  established by the quorum it needed before a saturated voter ever took
  its submission. At settlement the retry state is retired, its reserved
  capacity is released, and destinations that never took the submission
  are recorded (`Undisseminated`). Closing that gap is the replication
  and recovery path's, not a reason to hold a settled command's capacity
  open for an unreachable minority.
* Release is unchanged and does **not** wait for delivery: the
  collector's learning predicate over counted votes plus the leader's
  release-gate result, exactly as in *Release* below.

A voter that acknowledged a command before the submission naming its
submitter arrived holds that evidence until a submission places it.
That hold must outlast the repeat schedule's ceiling: a duplicate
submission produces no effects, so a repeat landing after the hold has
expired finds a voter with nothing to hand over and the acknowledgement
is lost. The runtime derives its hold from the ceiling for that reason.

## Evidence

Evidence is counted per **voter identity**, never per connection, into
one vote set per command and ballot (`coord_consensus::VoteSet`). The
collector routes each acknowledgement to the vote set of the command it
names (`Collector::on_evidence`). Each rule below names the function
that enforces it and a test that fails without it. Each test was checked
by removing the rule alone and running the workspace's `coord-collector`
and `coord-consensus` tests (task-d133).

**Counting a vote.** `Collector::on_evidence` applies E1 and E2, then
`VoteSet::add` applies the rest. A vote refused by any rule counts
nothing.

| Rule | Enforced by | Fails without it |
|---|---|---|
| E1. Only a link bound under a voter's role carries votes. An observer's or learner's link names a replica too, and may name any (`EvidenceError::NotAVoter`). | `Collector::on_evidence` | `coord-collector` `tests/refusal.rs::a_refusal_on_a_non_voter_link_is_not_counted_whatever_replica_it_names` (a refusal passes the same check before it is read) |
| E2. The replica an acknowledgement claims is the identity bound to the connection it arrived on (`EvidenceError::SenderMismatch`). A `LeaderReply` names no replica and is read as its sender's. | `Collector::on_evidence` | `coord-collector` `tests/composition.rs::voter_identities_are_counted_rather_than_connections` |
| E3. The replica is a voter of the ballot's configuration (`VoteError::NotAVoter`). | `VoteSet::add` | `tests/model.rs::learning_is_order_independent_and_rejects_non_c2_evidence` (`observer-r9-fast`) |
| E4. The vote is for this ballot, epoch included (`VoteError::WrongBallot`). | `VoteSet::add` | same (`r2-wrong-ballot`, `r2-other-epoch`) |
| E5. One command is one set of admission facts. A vote whose admission digest differs from the one already counted is refused (`VoteError::AdmissionConflict`). A `LeaderReply` carries no admission, so it counts under the admission this collector submitted. | `VoteSet::add`; `Collector::on_evidence` for `LeaderReply` | `tests/admission.rs::evidence_under_other_facts_is_not_counted`; `coord-collector` `tests/refusal.rs::a_stray_acknowledgement_under_the_digest_does_not_keep_the_nothing_from_being_answered` |
| E6. The leader's proposal is its fast acknowledgement, with a sequence number. `LeaderReply` is that proposal. The leader's fast acknowledgement without a sequence number is refused (`VoteError::MissingSequence`), and so is anyone else's with one (`VoteError::ForgedProposal`). So a proposal is accepted only from the ballot's leader identity. | `VoteSet::add` | `tests/model.rs::learning_is_order_independent_and_rejects_non_c2_evidence` (`leader-without-seqnum`, `r1-forged-proposal`) |
| E7. A fast acknowledgement counts only from a voter the ballot's fast quorum may hold: the fixed fast set under C2, any voter under C1 (`VoteError::NotInFastSet`). | `VoteSet::add` over `BallotConfiguration::fast_eligible` | same (`r2-fast-outside-fast-set`); `coord-collector` `tests/composition.rs::voter_identities_are_counted_rather_than_connections` |
| E8. One identity contributes at most one fast acknowledgement (the leader's being its proposal) and one adoption acknowledgement per command and ballot. A second of either kind, over the same connection or another, is a duplicate (`VoteError::Duplicate`) and counts nothing. | `VoteSet::add` | `tests/model.rs::learning_is_order_independent_and_rejects_non_c2_evidence` (`leader-redelivered`, `r1-fast-redelivered`, `r2-slow-redelivered`); `coord-collector` `tests/composition.rs::voter_identities_are_counted_rather_than_connections` |

`VoteSet::add` also refuses a vote for another command
(`VoteError::WrongCommand`). The collector cannot hand it one, since it
routes by the command the vote names. With the check removed, no test
fails.

**Learning.** The collector learns a command by `VoteSet::learned` over
the votes counted. A learned command carries the leader's dependencies.
Fast learning is preferred when both predicates hold. Once learned, a
command stays learned: later votes never withdraw it. For a fixed set of
votes under one admission, the final outcome and the learned
dependencies are the same in every arrival order, though which path
learns it first may differ: a slow quorum completed before the last fast
acknowledgement learns slow first, and fast follows
(`tests/model.rs::learning_is_order_independent_and_rejects_non_c2_evidence`
explores every order). Across admissions the order matters: E5 binds the
admission of the first vote counted, so a stray vote under other facts
that arrives first keeps the matching votes from counting, and nothing
is learned from them.

| Rule | Enforced by | Fails without it |
|---|---|---|
| L1. Nothing is learned without the leader's proposal, however many acknowledgements have arrived. | `VoteSet::learned`, `VoteSet::learned_by` | `tests/model.rs::learning_is_order_independent_and_rejects_non_c2_evidence` (`fast-path-with-invalid-evidence`: without the check, r1's and r2's adoptions learn the command in the orders where they arrive before the proposal) |
| L2. **Fast:** the leader's proposal, plus fast acknowledgements from E7's voters whose dependency-path digest equals the proposal's **and** whose dependency set equals the proposal's (`same_set`, compared as sets), number `fast_size` together. That is `fast_size - 1` agreeing acknowledgements beside the leader. `fast_size` is the fast set's size under C2 and `3N/4 + 1` under C1. | `VoteSet::learned_by` | path: same (`slow-path-path-disagreement`) and `tests/model.rs::a_slow_decision_says_why_the_fast_path_missed_it`. Dependency set (task-d34): `tests/model.rs::a_fast_acknowledgement_with_the_leaders_path_and_other_dependencies_decides_nothing`. Count: `tests/model.rs::learning_is_order_independent_and_rejects_non_c2_evidence`, `coord-collector` `tests/composition.rs::the_collector_event_trace_is_frozen_for_go_reuse`. C1's size: `tests/model.rs::quorum_policy_matches_the_design_table` |
| L3. **Slow:** the leader's proposal, plus adoption acknowledgements (`SlowAck`) from any `slow_size` (`N/2 + 1`) voters, which may include the leader. An adoption is a durable ACCEPT copy at the ballot. A fast acknowledgement never counts toward the slow majority, whatever its dependencies (task-d19). Neither does the leader's proposal by itself: the leader counts toward the majority only once its own adoption, published when its acceptance row is durable, has arrived. | `VoteSet::learned_by` over `VoteSet::learned_slow_by` | Fast acknowledgement counted as an adoption: `tests/model.rs::every_learned_decision_is_selected_by_every_recovering_majority`. Proposal counted as the leader's adoption: `tests/model.rs::a_slow_decision_counting_a_fast_ack_survives_recovery`, `coord-collector` `tests/composition.rs::the_leaders_reply_is_not_its_adoption_at_five_voters` and `a_fast_acknowledgement_is_not_counted_as_an_adoption` |

Both predicates are stricter than the source's, and
`spec/swiftpaxos-mapping.md` says why (`[EXT: stricter]`). The source's
fast learning compares paths alone. Here a follower that recorded the
leader's path before its payload arrived acknowledges that path beside
its own local dependencies, and counting it would learn dependencies no
member of the quorum recorded (task-d34). The source's slow learning
counts a fast acknowledgement whose dependencies equal the leader's, and
counts the leader for its proposal. At five voters a decision made that
way is not always visible to recovery: no majority of reports need hold
an ACCEPT copy of it (task-d19).

What no test checks: under C1, a fast acknowledgement from a voter
outside the configuration's `fast_set` (E7); narrowing C1 to the fast set
fails no test. And `VoteSet::learned_slow_by`'s own check for the
proposal, which only learning modes that call it directly rely on: the
collector's `learned` makes L1's check first.

## Release

A result is released to the caller only when **both** hold for the same
epoch, ballot and command:

1. the collector's own learning predicate over counted voter identities;
2. the leader's release-gate result (`Release`), which carries the exact
   response and whether it preceded materialization. Only the ballot's
   leader may send it; a wrong epoch or ballot is refused; a second
   release must carry the same position, digest and response (a final
   release may follow a speculative one).

**Answered on the release alone** (task-d100, step A). While the
collector's node reads `Feature::AnswerOnRelease` active, it submits each
new command as version 2 of `Submit`, which marks it. For a marked
command the leader sends no `LeaderReply`, every voter sends its
acknowledgements to the leader only, and the leader's `Release` (version
2) carries the admission digest of the payload it decided. The
collector answers a marked command on that release alone, once it is
not speculative and its admission digest equals the one the command was
submitted under; the checks of the release's sender, epoch, ballot and
agreement with an earlier release stay. A speculative release, or one
under other admission facts, is held as a release without the predicate
is, and the command settles from the durable record against it or by a
voter's refusal. A marked command that also gathers the predicate is
released by rule 1 and 2 as before. Commands submitted before the switch
keep the rule they were submitted under, so the two mix while the
feature activates. An exact duplicate of a marked command reaching its
leader after execution has the release published again, rebuilt from
the leader's retry record and its table's admission digest.

**Relayed to the leader alone** (task-d102, task-d100's step B). While
the collector's node also reads `Feature::BatchedRound` active, which is
activated only after `AnswerOnRelease`, it submits each new marked
command as version 3 of `Submit` to its ballot's leader alone. The
command is answered as a version-2 one is. The leader proposes it with
its payload (`RelayedProposal`), and each follower adopts it from that
proposal and acknowledges it to the leader only; a grouped leader sends
a turn's proposals to each follower in one `ProposalFrame` (see
`spec/wire-v1.md`). A voter that isn't
leading refuses a version-3 submission with `Refused { NotLeading }`; the
collector then submits the command at once as version 2 to every voter,
and does the same for a relayed command that holds neither half of a
release `RELAY_FALLBACK_MILLIS` after its submission. Until then it is
asked again of its ballot's leader alone, and a ballot change re-targets
it to the new leader. `NotLeading` says nothing about the command: it is
never a reason to settle from the record.

A lone leader reply, an unmarked command's lone release, or a loosely
counted majority never releases tentative data. The response is `ResponseV1 { command_id, Ok {
revision, result } }` with the exact response bytes, or `Err` with the
frozen `RESULT_TOO_LARGE` code when the result does not fit the response
bound.

**Settlement from the durable record** (revision 2). A collector that
holds one of the two -- the predicate without the release, or the
release without the predicate -- may complete the command from the
durable retry record of its execution on the collector's own node,
which is the same committed state that answers a caller's retry before
anything is submitted. The record must name this exact command; when the
release is held, the record must also agree with it on the result digest
and the response bytes, and a disagreement settles nothing and is
reported. With neither half held the record is not consulted: a
collector that answered from local state alone would be a different
component under a different contract. A settlement of this kind is never
counted as a vote and is never speculative. It is recorded in the trace
as `SettledFromRecord` followed by the `Released` it produced, whose
`voters` are the identities actually counted.

## Cancellation, deadlines, resolution

* A caller that goes away (connection closed) is detached; the command
  keeps collecting under the same identity and its outcome is retained.
* A client deadline that passes before establishment answers the caller
  with the `Pending` outcome (unknown, never failed) and detaches it; the
  command keeps collecting.
* `ResolveRequest { retry_key, command_id }` answers: the retained
  outcome; `Pending` while bound and collecting; `Err
  RequestIdentityConflict` when the key is bound to another command;
  `Unknown` for an identity never seen here or beyond the retained window.
  `coordd` asks its durable record first (task-d23): the executed result,
  gated against the request its payload row names; `Err OutputWithheld`
  (`0x0007`) when the caller may not read it; `Err ResultRetired`
  (`0x0008`) at or below the retirement floor, including for a session
  retired or whose trust rule is disabled, whose floor row outlives its
  retry rows. What the record does not
  settle, and a result whose payload row is gone, is the collector's to
  answer as above.

## Ballot changes

When the collector learns a new ballot configuration, evidence and
releases of the old ballot are void: pending commands collect afresh under
the new configuration. Delivery is reconciled with it in the same step: a
replica that is no longer a voter stops being a destination, a replica
that has become one is owed the submission and is due it at once, and a
destination held off the congestion schedule is revisited here. Saturation
never gets a say in either direction -- a busy queue is not a membership
change. Epoch (membership) integration and configuration
refresh are task-m02.

## Golden event trace

Every transition is recorded as a `CollectorEvent` (`Submitted`,
`Attached`, `Retained`, `Refused`, `Evidence`, `Held`, `Released`,
`Cancelled`, `Resolved`, `TimedOut`, `Reconfigured`, `SettledFromRecord`,
`Reoffered`, `Undisseminated`, `VoterRefused`, `Solicited`,
`SolicitedLeader`, `RelayFellBack`) with identities in lowercase hex. The three
added in revisions 2 and 3 appear only when a delivery was lost or did not go
straight through, so the frozen revision-1 scenario produces the same trace it
always did. Its voters are part of the scenario, though: since task-d74 a
follower sends its acknowledgements to the leader and the frontend only, so
evidence arrives in another order, and the fast release counts the two votes
that arrived before it rather than all three. No collector rule changed; the
trace was regenerated then. The Rust reference trace of the frozen scenario is
`crates/coord-collector/fixtures/collector_trace_v1.json` (regenerate
deliberately with `COORD_COLLECTOR_WRITE_FIXTURES=1`). It was regenerated when the leader's acceptance moved into its proposal batch (task-d89): the leader's adoption now rests on the same batch as its reply and reaches the collector just before it, so one hold reads `awaiting-votes` where it read `awaiting-release`. The events are the same, of the same kinds, and no collector rule changed. It was regenerated once more when task-d89 was stacked on task-d74's routing, with both orders in it; again no rule changed. The Go collector
must produce the same trace for the same scenario; differential tests of
loss, duplication, reordering, recovery and configuration change are
task-m02.

## Not claimed

Re-offering is delivery, not a guarantee of it: a destination that
accepts an enqueue may still fail before processing the frame, and
that remains the same-identity retry and recovery problem. This
revision does not claim reliable end-to-end delivery, only that a
submission a destination could not take is offered to it again while
the command is unresolved.

The collector re-derives command-level learning from voter evidence; the
predecessor order, authorization and exact result of a speculative release
are determined by the leader's release gate (task-29), whose output the
collector binds to its own evidence but does not recompute. No production
listener, session binding (task-37) or SDK (task-34) is part of this
revision.

Repair is delivery, not a guarantee of it. A voter repairs what it
retained, and what it retained is bounded by what its command table
remembers -- its live records and the tombstones of the ones it retired
-- and not by any count of unrelated commands. A voter that restarted
repairs nothing, because the sends were the previous boot's. Past both,
the durable record is the path, for the collector as above and for a
caller's retry as before, and this revision claims no more than that.
