//! What a candidate checks of its selection before it binds it (design
//! Section 4.9; task-d05, task-d14, task-d21, task-d90, task-d121,
//! task-d125).
#![expect(clippy::collapsible_if, reason = "Verus reads no let chain")]

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::commands::NOTHING_ADMISSION;
use crate::commands::{CommandTable, is_nothing};
use crate::phase::Phase;
use crate::recovery::{SyncDecision, entry_order};
use crate::rows::PayloadRecordV1;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

} // verus!
/// Why a candidate gives its campaign up at binding ([`refusal`]).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum CampaignRefusal {
    /// A dependency the selection does not carry and this replica has
    /// not committed (task-d05).
    Behind(CommandId),
    /// A command this replica decided under other facts (task-d14).
    Conflict {
        /// The command.
        command: CommandId,
        /// What it was decided under here.
        held: Digest32,
        /// What the selection names.
        selected: Digest32,
    },
    /// A dependency cycle among the selected entries (task-d21).
    Cycle(Vec<CommandId>),
}

// ---- What it lacks ----
/// Whether `table` holds `command` as nothing (task-d121).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == held_as_nothing(table@, *command),
))]
pub(super) fn holds_nothing(table: &CommandTable, command: &CommandId) -> bool {
    match table.record(command) {
        Some(record) => record.is_nothing(),
        None => false,
    }
}

/// The facts that an entry of `decision` names for `command`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires btree_map_inv(&decision.entries),
    ensures r == facts_named(*decision, *command),
))]
fn named_facts(decision: &SyncDecision, command: &CommandId) -> Option<Digest32> {
    match decision.entries.get(command) {
        Some(entry) => entry.admission,
        None => None,
    }
}

/// Whether `decision` needs no payload of `command` (task-d121): it
/// carries the command as nothing, as an entry or a re-proposal, or
/// names no facts for it while this replica holds it as nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.nothing),
    ensures
        r == wants_no_payload(table@, *decision, *command),
))]
fn needs_no_payload(table: &CommandTable, decision: &SyncDecision, command: &CommandId) -> bool {
    if decision.nothing.contains(command) {
        return true;
    }
    match named_facts(decision, command) {
        Some(named) => is_nothing(&named),
        None => holds_nothing(table, command),
    }
}

/// Whether `command`, which `decision` names, is something this replica
/// needs before the selection can be bound.
///
/// - It holds nothing of the command. One that the selection carries as
///   nothing, or that this replica holds as nothing where the selection names
///   no facts, has no payload to lack (task-d121).
/// - It holds a record alone, not executed: the payload's batch failed, or the
///   replica crashed while writing it, and came back with the dependency row
///   only. The new leader re-proposes every selected command it has not
///   executed, committed ones included, and re-proposed so, its own vote
///   rested on no payload row (task-d90, point 4; protocol_sim row 21, three
///   voters, seeds 3 and 4, and five voters, seed 35). So the payload is
///   fetched first, from a reporter that holds it, and the proposal batch
///   writes it.
/// - It holds the command below COMMIT under other facts than the selection
///   names. The payload under the named ones is fetched and the record rebound
///   before binding, so the re-proposal carries the facts a quorum accepted
///   (task-d14).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.nothing),
    ensures
        r == lacks(table@, payloads@, *decision, *command),
))]
pub(super) fn is_lacking(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    decision: &SyncDecision,
    command: &CommandId,
) -> bool {
    if table.phase_of(command).is_none() {
        return !needs_no_payload(table, decision, command);
    }
    // Executed and retired.
    let Some(record) = table.record(command) else {
        return false;
    };
    if record.phase < Phase::Executed
        && !payloads.contains_key(command)
        && !needs_no_payload(table, decision, command)
    {
        return true;
    }
    if record.phase >= Phase::Commit {
        return false;
    }
    match (named_facts(decision, command), record.payload) {
        (Some(named), Some(held)) => !is_nothing(&named) && held != named,
        _ => false,
    }
}

/// The commands of `decision` that this replica [lacks](is_lacking).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.reproposed),
        btree_set_inv(&decision.nothing),
    ensures
        btree_set_inv(&r),
        forall|c: CommandId| #[trigger] r@.contains(c)
            <==> is_selected(*decision, c) && lacks(table@, payloads@, *decision, c),
))]
pub(super) fn lacking(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    decision: &SyncDecision,
) -> BTreeSet<CommandId> {
    let mut missing = BTreeSet::new();
    let entries = decision.entries.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(decision.entries@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(decision.entries@, all),
            table.inv(),
            btree_map_inv(payloads),
            btree_map_inv(&decision.entries),
            btree_set_inv(&decision.nothing),
            btree_set_inv(&missing),
            forall|c: CommandId| #[trigger] missing@.contains(c)
                <==> read_of(all, iter.index()).contains(c)
                    && lacks(table@, payloads@, *decision, c),
    ))]
    for (command, _entry) in entries {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(decision.entries@, all, iter.index());
        }
        if is_lacking(table, payloads, decision, command) {
            missing.insert(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(decision.entries@, all);
    }
    let reproposed = decision.reproposed.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost again = reproposed.remaining().unref();
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == again,
            again.to_set() == decision.reproposed@,
            table.inv(),
            btree_map_inv(payloads),
            btree_map_inv(&decision.entries),
            btree_set_inv(&decision.nothing),
            btree_set_inv(&missing),
            forall|c: CommandId| #[trigger] missing@.contains(c)
                <==> (decision.entries@.contains_key(c) || again.take(iter.index()).contains(c))
                    && lacks(table@, payloads@, *decision, c),
    ))]
    for command in reproposed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(again, iter.index());
        }
        if is_lacking(table, payloads, decision, command) {
            missing.insert(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(again);
        assert forall|c: CommandId| #[trigger] decision.reproposed@.contains(c)
            <==> again.contains(c) by {
            assert(again.to_set().contains(c) <==> again.contains(c));
        }
    }
    missing
}

// ---- Why it is refused ----
/// Why a selection cannot be bound, if it cannot: a dependency it
/// does not carry and this replica has not committed (task-d05), a
/// command decided here under other facts (task-d14), or, with
/// `order`, a dependency cycle among its entries (task-d21). The
/// order rests on the decision alone, so it is read once.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.reproposed),
    ensures
        refuses(table@, payloads@, *decision, order, r),
))]
pub(super) fn refusal(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    decision: &SyncDecision,
    order: bool,
) -> Option<CampaignRefusal> {
    if let Some(missing) = selection_gap(table, decision) {
        return Some(CampaignRefusal::Behind(missing));
    }
    if let Some((command, held, selected)) = admission_conflict(table, payloads, decision) {
        return Some(CampaignRefusal::Conflict {
            command,
            held,
            selected,
        });
    }
    if order {
        if let Err(cycle) = entry_order(decision) {
            return Some(CampaignRefusal::Cycle(cycle));
        }
    }
    None
}

/// What this replica decided `command` under, if it knows.
///
/// A command executed and retired here has no record left; its
/// payload row, where it is still kept, is what it was executed under.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
    ensures
        r == decided_under(table@, payloads@, *command),
))]
fn decided_facts(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    command: &CommandId,
) -> Option<Digest32> {
    match table.record(command) {
        Some(record) => {
            if record.phase >= Phase::Commit {
                record.payload
            } else {
                None
            }
        }
        None => {
            table.phase_of(command)?;
            Some(payloads.get(command)?.admission_digest())
        }
    }
}

/// A selected entry this replica committed or executed under other
/// facts than the selection names (task-d14): two decisions of one
/// command, as `(command, held, selected)`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
        btree_map_inv(&decision.entries),
    ensures
        match r {
            Some((c, held, selected)) => conflicts(
                table@, payloads@, *decision, c, held, selected,
            ),
            None => forall|c: CommandId, held: Digest32, selected: Digest32|
                !#[trigger] conflicts(table@, payloads@, *decision, c, held, selected),
        },
))]
fn admission_conflict(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    decision: &SyncDecision,
) -> Option<(CommandId, Digest32, Digest32)> {
    let listed = decision.entries.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(decision.entries@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(decision.entries@, all),
            table.inv(),
            btree_map_inv(payloads),
            forall|c: CommandId, held: Digest32, selected: Digest32|
                read_of(all, iter.index()).contains(c)
                    ==> !#[trigger] conflicts(table@, payloads@, *decision, c, held, selected),
    ))]
    for (command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(decision.entries@, all, iter.index());
        }
        if let (Some(selected), Some(held)) =
            (entry.admission, decided_facts(table, payloads, command))
        {
            if held != selected {
                return Some((*command, held, selected));
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(decision.entries@, all);
    }
    None
}

/// A dependency of a selected entry that the selection does not carry
/// and this replica has not committed (task-d05).
///
/// The premise: a reporter that adopted an entry held its
/// dependencies at ACCEPT or beyond, so a dependency no majority
/// report names is one every such reporter executed and forgot. A
/// replica without it committed cannot get it from this selection,
/// and cannot execute past it.
///
/// A reporter can also hold an entry through a durable Sync it has
/// not finished installing, whose entry waits on a command that Sync
/// re-proposes and this reporter never received (task-d119's way
/// (2), seed 147). Its report names the entry and not the command, so
/// the premise breaks: the dependency may be one no voter executed.
/// The selection is refused all the same, and nothing is bound. That
/// is what keeps a fast decision chained behind such an entry from
/// being re-proposed under other dependencies (the known-gap test in
/// `recovery.rs`); its cost is a stall, since this replica does not
/// campaign again this boot and no catch-up brings a command no
/// voter executed.
///
/// Where task-d121's rule is on, a selection made once task-d120's
/// wait has passed carries such a dependency of an entry below COMMIT
/// as a nothing re-proposal instead, and finds no gap here: design
/// Section 4.9 argues why no ballot decided it. It doesn't where the
/// order check dropped a possible-fast candidate it couldn't rule out
/// (condition 5), which is the case above, so the give-up still keeps
/// that decision. That argument does not hold for a dependency of a
/// COMMIT entry, which was decided with the entry: the rule never
/// decides one as nothing (`decide_nothing`, task-d125), so it reaches
/// this check and is refused here.
///
/// Each link of an entry to a dependency `d` the selection does not
/// carry as an entry (task-d125):
/// - this replica committed or executed `d`: no gap, whatever the
///   entry's phase. `d` keeps the dependencies it was decided with,
///   and the leader does not propose it again;
/// - the entry is below COMMIT (an ACCEPT at or below the source):
///   a re-proposal of `d` stands in for it (task-d33), since the
///   entry is undecided too. Design Section 4.9 keeps one residual
///   here: a `d` decided and forgotten by every reporter that held it
///   committed, named only by such an uncommitted acceptance, is
///   re-proposed and decided a second time;
/// - the entry is at COMMIT: a re-proposal does not stand in. The
///   entry's dependencies were decided with it (`phase.rs`), so a `d`
///   the selection only re-proposes was decided, and executed and
///   forgotten by the reporters that held it: proposed again, it is
///   decided a second time, under whatever dependencies this leader
///   chains it after (seeds 19/3/507 and 19/3/2564). The selection is
///   refused as `Behind` and counted
///   ([`super::Follower::reproposed_commit_dependency_refusals`]); a voter
///   that executed `d` carries it at COMMIT from its row.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.reproposed),
    ensures
        match r {
            Some(d) => is_gap(table@, *decision, d),
            None => forall|d: CommandId| !#[trigger] is_gap(table@, *decision, d),
        },
))]
fn selection_gap(table: &CommandTable, decision: &SyncDecision) -> Option<CommandId> {
    let listed = decision.entries.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(decision.entries@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(decision.entries@, all),
            table.inv(),
            btree_map_inv(&decision.entries),
            btree_set_inv(&decision.reproposed),
            forall|c: CommandId, d: CommandId| read_of(all, iter.index()).contains(c)
                ==> !#[trigger] lacks_link(table@, *decision, c, d),
    ))]
    for (_command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(decision.entries@, all, iter.index());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == entry.deps@,
                table.inv(),
                btree_map_inv(&decision.entries),
                btree_set_inv(&decision.reproposed),
                decision.entries@.contains_key(*_command),
                decision.entries@[*_command] == *entry,
                forall|i: int| 0 <= i < iter.index()
                    ==> !lacks_link(table@, *decision, *_command, #[trigger] entry.deps@[i]),
        ))]
        for d in &entry.deps {
            let decided = match table.phase_of(d) {
                Some(phase) => phase >= Phase::Commit,
                None => false,
            };
            if !decision.entries.contains_key(d)
                && (entry.phase >= Phase::Commit || !decision.reproposed.contains(d))
                && !decided
            {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(entry.deps@.contains(*d));
                    assert(lacks_link(table@, *decision, *_command, *d));
                }
                return Some(*d);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(decision.entries@, all);
    }
    None
}
