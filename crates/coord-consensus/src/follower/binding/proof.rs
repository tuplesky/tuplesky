//! A candidate binds no selection that could lose a decision, contradict one of
//! its own or name what it can't propose (task-d139; design Section 4.9).
#![allow(missing_docs)]

use coord_types::CommandId;
use coord_types::ids::ReplicaId;
use vstd::prelude::*;

pub use super::super::restart::proof::*;
use super::*;
pub use crate::commands::proof::Table;
pub use crate::forgetting::proof::*;
pub use crate::phase::proof::rank;
use crate::quorum::proof::Policy;
pub use crate::recovery::proof::{has_order, is_stuck};
use crate::recovery::selection::{
    SlowDecision, committed, selected, theorem_a_slow_decision_survives,
};
use crate::recovery::{CandidateDecisions, RecoveryReport};
pub use crate::submission::proof::facts_of;

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

pub type Payloads = Map<CommandId, PayloadRecordV1>;

// ---- What it lacks ----
/// The selection carries `c`, or proposes it again.
pub open spec fn is_selected(decision: SyncDecision, c: CommandId) -> bool {
    decision.entries@.contains_key(c) || decision.reproposed@.contains(c)
}

pub open spec fn held_as_nothing(table: Table, c: CommandId) -> bool {
    table.records.contains_key(c) && table.records[c].payload == Some(NOTHING_ADMISSION)
}

pub open spec fn facts_named(decision: SyncDecision, c: CommandId) -> Option<Digest32> {
    if decision.entries@.contains_key(c) {
        decision.entries@[c].admission
    } else {
        None
    }
}

/// The selection has `c` as nothing, or it names no facts and this replica has
/// `c` as nothing.
pub open spec fn wants_no_payload(table: Table, decision: SyncDecision, c: CommandId) -> bool {
    ||| decision.nothing@.contains(c)
    ||| facts_named(decision, c) == Some(NOTHING_ADMISSION)
    ||| facts_named(decision, c) is None && held_as_nothing(table, c)
}

/// `c` is held, not decided, under other facts than the selection's.
pub open spec fn held_otherwise(table: Table, decision: SyncDecision, c: CommandId) -> bool {
    &&& table.initialized(c)
    &&& !table.has_reached(c, Phase::Commit)
    &&& facts_named(decision, c) is Some
    &&& facts_named(decision, c) != Some(NOTHING_ADMISSION)
    &&& facts_named(decision, c) != table.records[c].payload
}

/// This replica needs the payload of `c`: it can propose the selection only
/// from payloads, never from identities.
pub open spec fn lacks(
    table: Table,
    payloads: Payloads,
    decision: SyncDecision,
    c: CommandId,
) -> bool {
    if table.phase_of(c) is None {
        !wants_no_payload(table, decision, c)
    } else {
        ||| !table.executed(c) && !payloads.contains_key(c) && !wants_no_payload(table, decision, c)
        ||| held_otherwise(table, decision, c)
    }
}

// ---- Why it is refused ----
/// The entry of `c` depends on `d`, which the selection does not carry and
/// which is not decided here. A proposal of `d` again does not stand in for it
/// if `c` is decided, since `d` was decided before `c`.
pub open spec fn lacks_link(
    table: Table,
    decision: SyncDecision,
    c: CommandId,
    d: CommandId,
) -> bool {
    &&& decision.entries@.contains_key(c)
    &&& decision.entries@[c].deps@.contains(d)
    &&& !decision.entries@.contains_key(d)
    &&& committed(decision.entries@[c].phase) || !decision.reproposed@.contains(d)
    &&& !table.has_reached(d, Phase::Commit)
}

pub open spec fn is_gap(table: Table, decision: SyncDecision, d: CommandId) -> bool {
    exists|c: CommandId| #[trigger] lacks_link(table, decision, c, d)
}

/// The facts this replica decided `c` under, if it still knows them.
pub open spec fn decided_under(table: Table, payloads: Payloads, c: CommandId) -> Option<Digest32> {
    if !table.has_reached(c, Phase::Commit) {
        None
    } else if table.records.contains_key(c) {
        table.records[c].payload
    } else if payloads.contains_key(c) {
        Some(facts_of(payloads[c]))
    } else {
        None
    }
}

/// The selection names other facts for `c` than it was decided under here.
pub open spec fn conflicts(
    table: Table,
    payloads: Payloads,
    decision: SyncDecision,
    c: CommandId,
    held: Digest32,
    selected: Digest32,
) -> bool {
    &&& facts_named(decision, c) == Some(selected)
    &&& decided_under(table, payloads, c) == Some(held)
    &&& held != selected
}

/// A selection is refused for one of these, and only for one of these.
pub(in crate::follower) open spec fn refuses(
    table: Table,
    payloads: Payloads,
    decision: SyncDecision,
    order: bool,
    refusal: Option<CampaignRefusal>,
) -> bool {
    match refusal {
        Some(CampaignRefusal::Behind(d)) => is_gap(table, decision, d),
        Some(CampaignRefusal::Conflict { command, held, selected }) => conflicts(
            table,
            payloads,
            decision,
            command,
            held,
            selected,
        ),
        Some(CampaignRefusal::Cycle(stuck)) => order && is_stuck(decision.entries@, stuck@),
        None => {
            &&& forall|d: CommandId| !#[trigger] is_gap(table, decision, d)
            &&& forall|c: CommandId, held: Digest32, selected: Digest32|
                !#[trigger] conflicts(table, payloads, decision, c, held, selected)
            &&& order ==> has_order(decision.entries@, decision.entries@.dom())
        },
    }
}

/// What a candidate binds loses no slow decision (S2): the selection carries the
/// decision as it was made, or the candidate executed it or holds it decided. The
/// case that `theorem_a_slow_decision_survives` leaves open, a decision that a
/// COMMIT entry waits on and the selection would propose again, is refused.
pub(in crate::follower) proof fn theorem_a_slow_decision_is_bound<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    decision: SyncDecision,
    slow: SlowDecision,
    table: Table,
    payloads: Payloads,
)
    requires
        selected(who, policy, reports, decision),
        policy.slow_quorum(slow.voted),
        slow.recorded(who, reports, decision.source_ballot),
        refuses(table, payloads, decision, false, None),
    ensures
        !decision.nothing@.contains(slow.command),
        slow.executed_by(who) ==> !decision.reproposed@.contains(slow.command),
        ({
            ||| decision.entries@.contains_key(slow.command) && slow.holds(
                decision.entries@[slow.command].deps@,
                decision.entries@[slow.command].admission,
            )
            ||| slow.executed_by(who)
            ||| table.has_reached(slow.command, Phase::Commit)
        }),
{
    let c = slow.command;
    let entries = decision.entries@;
    theorem_a_slow_decision_survives(who, policy, reports, decision, slow);
    if !entries.contains_key(c) && !slow.executed_by(who) && !table.has_reached(c, Phase::Commit) {
        let waiting = choose|w: CommandId| #[trigger]
            entries.contains_key(w) && committed(entries[w].phase) && entries[w].deps@.contains(c);
        assert(lacks_link(table, decision, waiting, c));
        assert(is_gap(table, decision, c));
    }
}

/// What a candidate binds it can propose. Each command of the selection executed
/// here, or is nothing, or its payload is here, and its record is under the facts
/// that the selection names.
pub(in crate::follower) proof fn theorem_what_is_bound_can_be_proposed(
    table: Table,
    payloads: Payloads,
    decision: SyncDecision,
    c: CommandId,
)
    requires
        is_selected(decision, c),
        !lacks(table, payloads, decision, c),
        refuses(table, payloads, decision, false, None),
    ensures
        table.executed(c) || wants_no_payload(table, decision, c) || {
            &&& payloads.contains_key(c)
            &&& table.initialized(c)
            &&& facts_named(decision, c) is Some ==> table.records[c].payload == facts_named(
                decision,
                c,
            )
        },
{
    if !table.executed(c) && !wants_no_payload(table, decision, c) {
        if facts_named(decision, c) is Some && table.has_reached(c, Phase::Commit) {
            let held = table.records[c].payload->0;
            let selected = facts_named(decision, c)->0;
            assert(!conflicts(table, payloads, decision, c, held, selected));
        }
    }
}

} // verus!
