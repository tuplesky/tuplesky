//! How a follower installs the selection a new leader sends it (design
//! Section 4.9; task-d11, task-d18, task-d24, task-d80, task-d106,
//! task-d121, task-d147).
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ReplicaId};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::HeldProposal;
use super::history::{History, drop_adoption};
use super::restart::copied_entry;
use crate::ballot::BallotState;
#[cfg(verus_keep_ghost)]
use crate::commands::NOTHING_ADMISSION;
use crate::commands::{
    CommandRecord, CommandTable, add_to, copied_deps, copied_paths, copied_record, is_nothing,
};
use crate::forgetting::unbind;
use crate::graph::demoted_path;
use crate::nothing::take_nothing;
use crate::phase::Phase;
use crate::recovery::{SyncDecision, SyncEntry, entry_order};
use crate::summary::DurableLedger;
use crate::vote::same_set;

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
// ---- Whether to take it ----
/// The ballots a follower reads a Sync against, beside its promises.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub(super) struct Here {
    /// The ballot it votes in.
    pub(super) active: Ballot,
    /// The ballot of the Sync whose marker is being written.
    pub(super) writing: Option<Ballot>,
    /// The ballot of a Sync whose marker failed.
    pub(super) unwritten: Option<Ballot>,
}

/// What becomes of a Sync that arrives.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Standing {
    /// Ahead of this replica's promise: kept, not refused.
    Early,
    /// Of a ballot this replica did not promise, or not from its leader.
    Refused,
    /// This replica cannot order it. A leader of this build halts on such a
    /// selection before binding it, so only another build or a corrupt peer
    /// sends one, and installing its acyclic part would execute what the
    /// rest of the domain may never (task-d21).
    Cyclic(Vec<CommandId>),
    /// The Sync of the ballot this replica votes in, once more. It converges
    /// without change, and is not held behind a promise in flight, which
    /// would only report it superseded later.
    Active,
    /// The same Sync again while its marker is being written: the ballot is
    /// synchronized in memory only, and the marker's durability activates it
    /// (task-d85). Activated here, this replica adopted and acknowledged the
    /// new ballot's held proposals before its row was durable, and the
    /// release at the marker's durability then dropped what it had just
    /// accepted. Its acknowledgement still counted, so a later selection
    /// read a fresh pre-acceptance of a decided command (protocol_sim row
    /// 10, three voters, seed 986).
    Writing,
    /// Behind a promise in flight: held, not installed (task-d18).
    BehindPromise,
    /// Its marker is durable already: a recovered replica takes the ballot
    /// up again.
    Synchronized,
    /// To be installed.
    New,
}

/// Whether some promise in flight is of a later ballot than `ballot`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r == promises_past(ballots@, *ballot),
))]
fn promises_past_it(ballots: &BallotState, ballot: &Ballot) -> bool {
    let promises = ballots.promises_in_flight();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            promises@ == ballots@.in_flight,
            iter.seq().unref() == promises@,
            forall|i: int| 0 <= i < iter.index()
                ==> !higher((#[trigger] promises@[i]).ballot, *ballot),
    ))]
    for promise in promises {
        if is_higher(&promise.ballot, ballot) {
            return true;
        }
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == higher(*a, *b)))]
fn is_higher(a: &Ballot, b: &Ballot) -> bool {
    matches!(a.compare_same_epoch(b), Some(core::cmp::Ordering::Greater))
}

/// What becomes of `decision`, which `from` sent.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
    ensures
        stands(ballots@, here, from, *decision, r),
))]
pub(super) fn standing(
    ballots: &BallotState,
    here: Here,
    from: ReplicaId,
    decision: &SyncDecision,
) -> Standing {
    let ballot = decision.ballot;
    let promised = ballots.promised();
    if from == ballot.leader && is_higher(&ballot, &promised) {
        return Standing::Early;
    }
    if ballot != promised || from != ballot.leader {
        return Standing::Refused;
    }
    if let Err(cycle) = entry_order(decision) {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_stuck_has_no_order(decision.entries@, cycle@);
        }
        return Standing::Cyclic(cycle);
    }
    let unwritten = match here.unwritten {
        Some(unwritten) => unwritten == ballot,
        None => false,
    };
    let synced = ballots.synced() == ballot && !unwritten;
    if synced && here.active == ballot {
        return Standing::Active;
    }
    let writing = match here.writing {
        Some(writing) => writing == ballot,
        None => false,
    };
    if synced && writing {
        return Standing::Writing;
    }
    if promises_past_it(ballots, &ballot) {
        return Standing::BehindPromise;
    }
    if synced {
        Standing::Synchronized
    } else {
        Standing::New
    }
}

/// The first dependency of an entry that `decision` leaves out and that has not
/// reached `phase` here. An entry at ACCEPT may depend on a command that
/// `decision` proposes again: that one is not left out. An entry at COMMIT may
/// not, since what it depends on was decided before it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.reproposed),
        table.inv(),
    ensures
        match r {
            Some(d) => is_left_out(*decision, table@, phase, d),
            None => forall|d: CommandId| !#[trigger] is_left_out(
                *decision, table@, phase, d,
            ),
        },
))]
pub(super) fn left_out(
    decision: &SyncDecision,
    table: &CommandTable,
    phase: Phase,
) -> Option<CommandId> {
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
            btree_map_inv(&decision.entries),
            btree_set_inv(&decision.reproposed),
            table.inv(),
            forall|c: CommandId, d: CommandId| read_of(all, iter.index()).contains(c)
                ==> !#[trigger] names_left_out(*decision, table@, phase, c, d),
    ))]
    for (_command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(decision.entries@, all, iter.index());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == entry.deps@,
                btree_map_inv(&decision.entries),
                btree_set_inv(&decision.reproposed),
                table.inv(),
                decision.entries@.contains_key(*_command),
                decision.entries@[*_command] == *entry,
                forall|i: int| 0 <= i < iter.index()
                    ==> !names_left_out(*decision, table@, phase, *_command, #[trigger] entry.deps@[i]),
        ))]
        for d in &entry.deps {
            if !decision.entries.contains_key(d)
                && (entry.phase >= Phase::Commit || !decision.reproposed.contains(d))
                && !has_reached(table, d, phase)
            {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(entry.deps@.contains(*d));
                    assert(names_left_out(*decision, table@, phase, *_command, *d));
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

/// The first dependency of an entry that `decision` leaves out and that this
/// replica has not executed (task-d147). A decision that is bound proposes no
/// dependency of a COMMIT entry again (`selection_gap`), and waits if it did.
///
/// Until task-d149 only entries at COMMIT were read. What their dependencies
/// name was executed by the candidate, and so was what an entry at ACCEPT
/// depends on and the Sync leaves out.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.reproposed),
        table.inv(),
    ensures
        match r {
            Some(d) => is_left_out(*decision, table@, Phase::Executed, d),
            None => forall|d: CommandId| !#[trigger] is_left_out(
                *decision, table@, Phase::Executed, d,
            ),
        },
))]
pub(super) fn execution_wait(decision: &SyncDecision, table: &CommandTable) -> Option<CommandId> {
    left_out(decision, table, Phase::Executed)
}

// ---- What this replica holds committed ----
/// The entries carried into a Sync ([`carry_commits`]), by where they came
/// from (task-d106).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Carried {
    /// Pending COMMIT entries of the Sync it replaces.
    pub(super) pending: Vec<CommandId>,
    /// Records held at COMMIT and not executed.
    pub(super) held: Vec<CommandId>,
}

/// `decision` with every command this replica holds committed that it
/// leaves out, carried at COMMIT under the facts it was committed with
/// (task-d80): a pending COMMIT entry of the Sync it replaces, or a
/// record committed here and not yet executed.
///
/// A commit is a decision, whichever ballot carried it, and nothing
/// else keeps it here. It is not written as a row, so a restart reads
/// the acceptance back and knows the commit only from the Sync row it
/// resumes; the next Sync replaces that row and its pending entries,
/// and its marker demotes the acceptance it does not carry and
/// releases what it does not name. A Sync leaves such a command out
/// when its majority executed and forgot it, or never held it, and
/// without catch-up nothing serves it here again. Left so, the voter
/// reported a decided command at PRE-ACCEPT, without the one it was
/// decided after, and a later selection from voters as far behind
/// re-proposed it under other dependencies (protocol_sim row 9, three
/// voters, seed 296, with three acknowledgements in four to a
/// follower lost and catch-up off). Carried, it is named, so the
/// marker neither releases it nor demotes an acceptance under the
/// same dependencies; it is written in the Sync row, so a restart
/// resumes it; and it is reported at COMMIT, which every later
/// selection keeps by the source rule's commit exception.
///
/// Only this replica's copy changes. The Sync each voter installs is
/// its own row, and no other voter reads it: a candidate's sources are
/// fast sets, and its selection is from the reports.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
        btree_map_inv(sync_pending),
        table.inv(),
    ensures
        btree_map_inv(&r.0.entries),
        r.0 == (SyncDecision { entries: r.0.entries, ..decision }),
        carries(decision.entries@, sync_pending@, table@, r.1, r.0.entries@),
))]
pub(super) fn carry_commits(
    decision: SyncDecision,
    sync_pending: &BTreeMap<CommandId, SyncEntry>,
    table: &CommandTable,
) -> (SyncDecision, Carried) {
    let mut decision = decision;
    let mut pending: Vec<CommandId> = Vec::new();
    let listed = sync_pending.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
        let ghost given = decision;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(sync_pending@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(sync_pending@, all),
            btree_map_inv(&decision.entries),
            decision == (SyncDecision { entries: decision.entries, ..given }),
            carries_pending(
                given.entries@, sync_pending@, read_of(all, iter.index()), pending@,
                decision.entries@,
            ),
    ))]
    for (command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(sync_pending@, all, iter.index());
            lemma_listed_push(pending@, *command);
        }
        if entry.phase == Phase::Commit && !decision.entries.contains_key(command) {
            decision.entries.insert(*command, copied_entry(entry));
            pending.push(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(sync_pending@, all);
    }
    let committed = table.commands_where(specified!(
        (r: bool => ensures r == (record.payload is Some && record.phase == Phase::Commit))
        |record: &CommandRecord| -> bool {
            record.payload.is_some() && record.phase == Phase::Commit
        }
    ));
    let mut held: Vec<CommandId> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost with_pending = decision.entries@;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == committed@,
            committed@.no_duplicates(),
            table.inv(),
            forall|c: CommandId| #[trigger] committed@.contains(c) ==> table@.committed(c),
            btree_map_inv(&decision.entries),
            decision == (SyncDecision { entries: decision.entries, ..given }),
            carries_held(
                with_pending, table@, committed@.take(iter.index()).to_set(), held@,
                decision.entries@,
            ),
    ))]
    for command in &committed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(committed@, iter.index());
            lemma_listed_push(held@, *command);
        }
        if decision.entries.contains_key(command) {
            continue;
        }
        if let Some(record) = table.record(command) {
            decision
                .entries
                .insert(*command, committed_entry(command, record));
            held.push(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(committed@);
        let ghost all = committed_in(table@);
        assert forall|c: CommandId| #[trigger] all.contains(c) implies committed@.contains(c) by {
            assert(table@.records.contains_key(c));
        }
        assert(committed@.to_set() =~= all);
        assert(carries_pending(
            given.entries@, sync_pending@, sync_pending@.dom(), pending@, with_pending,
        ));
    }
    let carried = Carried { pending, held };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(carries_held(
            with_pending, table@, committed_in(table@), carried.held@, decision.entries@,
        ));
        assert(carries_pending(
            given.entries@, sync_pending@, sync_pending@.dom(), carried.pending@, with_pending,
        ));
    }
    (decision, carried)
}

/// The entry that carries `command`, committed here as `record`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        is_committed_entry(*command, *record, r),
))]
fn committed_entry(command: &CommandId, record: &CommandRecord) -> SyncEntry {
    SyncEntry {
        command: *command,
        phase: Phase::Commit,
        deps: copied_deps(&record.deps),
        path: record.path,
        paths: copied_paths(&record.paths),
        seqnum: record.synced_seq.unwrap_or(0),
        admission: record.payload,
    }
}

/// Whether the row of `command` is durable at COMMIT.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires ledger.inv(),
    ensures r == durably_committed(ledger@, *command),
))]
pub(super) fn durable_commit(ledger: &DurableLedger, command: &CommandId) -> bool {
    match ledger.record(command) {
        Some(record) => record.phase == Phase::Commit,
        None => false,
    }
}

/// Whether a dependency is safe where the Sync does not carry the command
/// that names it: executed, not held here, which the marker cannot release or
/// demote, durable at COMMIT itself, or in the Sync, which names it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        ledger.inv(),
        table.inv(),
        btree_map_inv(entries),
    ensures
        r == is_protected(entries@, table@, ledger@, *d),
))]
fn protected(
    entries: &BTreeMap<CommandId, SyncEntry>,
    table: &CommandTable,
    ledger: &DurableLedger,
    d: &CommandId,
) -> bool {
    let safe = match table.phase_of(d) {
        None => true,
        Some(phase) => phase == Phase::Executed,
    };
    safe || durable_commit(ledger, d) || entries.contains_key(d)
}

/// Leave out of `entries` what was carried of `held` and needs no carrying
/// (task-d106).
///
/// A record held at COMMIT is carried for one reason: its dependency row says
/// ACCEPT, since learning a commit writes no row, so after a restart only the
/// Sync row says it was committed. One whose row is durable at COMMIT needs no
/// carrying: a restart reads the commit from the row, the marker releases only
/// undecided records and demotes only acceptances and pre-acceptances, and the
/// report names it at COMMIT from the table.
///
/// Left out only while every dependency stays protected. A later Sync judges
/// again, and one that fits carries the record. A record durable at COMMIT
/// over a dependency whose commit is in memory only, as a crash between these
/// rows and the marker leaves it, stays carried: left out, nothing named the
/// dependency, and the marker released it under a command durable at COMMIT
/// (Codex review).
///
/// Returns whether any was left out.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        ledger.inv(),
        table.inv(),
        btree_map_inv(old(entries)),
        held@.no_duplicates(),
        forall|c: CommandId| #[trigger] held@.contains(c) ==> table@.committed(c),
    ensures
        btree_map_inv(final(entries)),
        leaves_out(old(entries)@, table@, ledger@, held@, final(entries)@),
        r == exists|c: CommandId| #[trigger] held@.contains(c)
            && needs_no_carrying(old(entries)@, table@, ledger@, c),
))]
pub(super) fn leave_out(
    entries: &mut BTreeMap<CommandId, SyncEntry>,
    held: &[CommandId],
    table: &CommandTable,
    ledger: &DurableLedger,
) -> bool {
    let mut out: Vec<CommandId> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == held@,
            ledger.inv(),
            table.inv(),
            btree_map_inv(entries),
            entries@ == old(entries)@,
            forall|c: CommandId| #[trigger] held@.contains(c) ==> table@.committed(c),
            forall|c: CommandId| #[trigger] out@.contains(c)
                <==> held@.take(iter.index()).contains(c)
                    && needs_no_carrying(entries@, table@, ledger@, c),
    ))]
    for command in held {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(held@, iter.index());
            lemma_listed_push(out@, *command);
        }
        if durable_commit(ledger, command) && let_go(entries, table, ledger, command) {
            out.push(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(held@.take(held@.len() as int) =~= held@);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@.take(0).to_set() =~= Set::empty());
        assert(entries@ =~= entries@.remove_keys(Set::empty()));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == out@,
            btree_map_inv(entries),
            entries@ == old(entries)@.remove_keys(out@.take(iter.index()).to_set()),
    ))]
    for command in &out {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(out@, iter.index());
        }
        entries.remove(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(entries@ =~= old(entries)@.remove_keys(
                out@.take(iter.index() + 1).to_set(),
            ));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(out@);
        lemma_took_all(held@);
        assert(out@.to_set() =~= held@.to_set().filter(
            |c: CommandId| needs_no_carrying(old(entries)@, table@, ledger@, c),
        ));
        if out@.len() > 0 {
            assert(out@.contains(out@[0]));
        }
        assert forall|c: CommandId| #[trigger] held@.contains(c)
            && needs_no_carrying(old(entries)@, table@, ledger@, c) implies out@.len() > 0 by {
            assert(out@.contains(c));
        }
    }
    !out.is_empty()
}

/// Whether each dependency of `command`, committed here, is protected.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        ledger.inv(),
        table.inv(),
        btree_map_inv(entries),
        table@.committed(*command),
    ensures
        r == (forall|d: CommandId| #[trigger] table@.records[*command].deps@.contains(d)
            ==> is_protected(entries@, table@, ledger@, d)),
))]
fn let_go(
    entries: &BTreeMap<CommandId, SyncEntry>,
    table: &CommandTable,
    ledger: &DurableLedger,
    command: &CommandId,
) -> bool {
    let Some(record) = table.record(command) else {
        return false;
    };
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == record.deps@,
            *record == table@.records[*command],
            ledger.inv(),
            table.inv(),
            btree_map_inv(entries),
            forall|i: int| 0 <= i < iter.index()
                ==> is_protected(entries@, table@, ledger@, #[trigger] record.deps@[i]),
    ))]
    for d in &record.deps {
        if !protected(entries, table, ledger, d) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(record.deps@.contains(*d));
            }
            return false;
        }
    }
    true
}

/// Those of `held`, committed here, whose COMMIT row is still to be written
/// and can be (task-d106): the payload row is durable or the payload is held
/// to write beside it, or there is none. A record whose payload this replica
/// holds neither durably nor in memory is not written, since a dependency row
/// naming a payload needs its payload row; it stays carried.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        history.inv(),
        table.inv(),
        held@.no_duplicates(),
    ensures
        r@.no_duplicates(),
        forall|c: CommandId| #[trigger] r@.contains(c)
            <==> held@.contains(c) && has_row_to_write(*history, table@, c),
))]
pub(super) fn rows_to_write(
    held: &[CommandId],
    history: &History,
    table: &CommandTable,
) -> Vec<CommandId> {
    let mut rows: Vec<CommandId> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == held@,
            history.inv(),
            table.inv(),
            held@.no_duplicates(),
            rows@.no_duplicates(),
            forall|c: CommandId| #[trigger] rows@.contains(c)
                <==> held@.take(iter.index()).contains(c)
                    && has_row_to_write(*history, table@, c),
    ))]
    for command in held {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(held@, iter.index());
            lemma_listed_push(rows@, *command);
        }
        let writable = match table.record(command) {
            Some(record) => {
                record.phase == Phase::Commit
                    && (record.facts().is_none()
                        || history.served_payloads.contains(command)
                        || history.payloads.contains_key(command))
            }
            None => false,
        };
        if writable && !durable_commit(&history.ledger, command) {
            rows.push(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(held@.take(held@.len() as int) =~= held@);
    }
    rows
}

// ---- What its marker takes back ----
/// The commands `decision` names: its entries, what they depend on, and what
/// it proposes again.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.reproposed),
    ensures
        btree_set_inv(&r),
        forall|c: CommandId| #[trigger] r@.contains(c) <==> is_named(*decision, c),
))]
fn named(decision: &SyncDecision) -> BTreeSet<CommandId> {
    let mut named: BTreeSet<CommandId> = BTreeSet::new();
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
            btree_set_inv(&named),
            forall|c: CommandId| #[trigger] named@.contains(c) <==> is_named_by(
                decision.entries@, read_of(all, iter.index()), c,
            ),
    ))]
    for (command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = named@;
        }
        named.insert(*command);
        add_to(&entry.deps, &mut named);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(decision.entries@, all, iter.index());
            lemma_named_by_next(
                decision.entries@, read_of(all, iter.index()), *command, before, named@,
            );
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(decision.entries@, all);
    }
    let listed = decision.reproposed.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining().unref();
        let ghost before = named@;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == all,
            all.to_set() == decision.reproposed@,
            btree_set_inv(&named),
            named@ =~= before.union(all.take(iter.index()).to_set()),
    ))]
    for command in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(all, iter.index());
        }
        named.insert(*command);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(all);
    }
    named
}

/// The undecided records that the Sync `decision` releases, of those in
/// `cut`, by identity.
///
/// A record the selection neither selected nor re-proposed, and no selected
/// entry depends on, was decided nowhere (task-d24). The dependency clause is
/// redundant and kept as a guard: a record a kept entry depends on is itself
/// kept, a followed re-proposal, or executed and retired, so it changes no
/// outcome, unless a selection-completeness bug would turn into a lost
/// payload. The selection is taken from a majority's reports and keeps every
/// command a quorum of an earlier ballot could have decided, so a command it
/// leaves out was not decided below this ballot. Kept, it held its slot until
/// the command was decided somewhere, which may be never; with one voter gone
/// for good the table filled with them. It is released in the marker's batch,
/// as the demotions are. A restart resumes the installation from the Sync row,
/// so nothing proposed after it is released this way. A later decision of the
/// command reaches this voter as any command does, through the leader or
/// catch-up. Its payload goes too: kept beside no record, a later proposal of
/// the command would find the payload present and never bind it again.
///
/// Only what this replica's own report for the ballot named, which is `cut`:
/// a command the new leader proposes after its Sync can reach this voter, as
/// a payload, before the Sync does, and it is no record the selection could
/// speak for.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
        btree_set_inv(&decision.reproposed),
        btree_set_inv(cut),
        table.inv(),
    ensures
        r@.no_duplicates(),
        forall|c: CommandId| #[trigger] r@.contains(c)
            <==> is_released(*decision, table@, cut@, c),
))]
pub(super) fn released(
    decision: &SyncDecision,
    cut: &BTreeSet<CommandId>,
    table: &CommandTable,
) -> Vec<CommandId> {
    let named = named(decision);
    let mut released: Vec<CommandId> = Vec::new();
    let listed = cut.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining().unref();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_once(listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == all,
            all.no_duplicates(),
            all.to_set() == cut@,
            btree_set_inv(&named),
            table.inv(),
            forall|c: CommandId| #[trigger] named@.contains(c) <==> is_named(*decision, c),
            released@.no_duplicates(),
            forall|c: CommandId| #[trigger] released@.contains(c)
                <==> all.take(iter.index()).contains(c)
                    && is_released(*decision, table@, cut@, c),
    ))]
    for command in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(all, iter.index());
            lemma_listed_push(released@, *command);
            assert(all.to_set().contains(*command));
        }
        let undecided = match table.record(command) {
            Some(record) => record.phase < Phase::Commit,
            None => false,
        };
        if undecided && !named.contains(command) {
            released.push(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
        assert forall|c: CommandId| #[trigger] cut@.contains(c) implies all.contains(c) by {
            assert(all.to_set().contains(c));
        }
    }
    released
}

/// The records that the Sync `decision` demotes, and what each is then.
///
/// An acceptance of an earlier ballot that the selection does not carry is
/// not this ballot's (task-d11). A report is labelled with the synchronized
/// ballot, so kept at ACCEPT it would read as the new ballot's acceptance:
/// beside a voter that adopted the command again under the new ballot, with
/// other dependencies, every later selection fails as `IncompatibleAccepted`,
/// and without one, a selection installs dependencies no quorum of the new
/// ballot agreed on. The selection re-proposes such a command, or omits it
/// because a majority executed it; either way this replica's acceptance
/// decides nothing more. Demoted to PRE-ACCEPT, it keeps its payload and
/// dependencies, and adoption under the new ballot replaces them. Only at the
/// first installation, since an acceptance written after it is the new
/// ballot's own.
///
/// And every pre-acceptance that is not released: the report after the marker
/// labels them with this ballot, and the next selection must not read their
/// paths as its order (task-d34). Nothing pre-accepted before this ballot is
/// active was a vote in it, and one an earlier ballot's leader never ordered,
/// kept, was adopted as a fast decision of this ballot by a majority that left
/// out its leader (task-d74, found by the protocol simulator once
/// acknowledgements went to the leader only). A carried entry is installed
/// over it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
        table.inv(),
    ensures
        demotes(decision.entries@, table@, released@, r@),
))]
pub(super) fn demoted(
    decision: &SyncDecision,
    released: &[CommandId],
    table: &CommandTable,
) -> Vec<(CommandId, CommandRecord)> {
    let mut gone: BTreeSet<CommandId> = BTreeSet::new();
    add_to(released, &mut gone);
    let undecided = table.commands_where(specified!(
        (r: bool => ensures r == is_vote(*record))
        |record: &CommandRecord| -> bool {
            record.payload.is_some()
                && (record.phase == Phase::Accept
                    || record.phase == Phase::PreAccept && record.path != demoted_path())
        }
    ));
    let mut demoted: Vec<(CommandId, CommandRecord)> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(firsts(demoted@) =~= Seq::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == undecided@,
            undecided@.no_duplicates(),
            btree_map_inv(&decision.entries),
            btree_set_inv(&gone),
            gone@ == released@.to_set(),
            table.inv(),
            forall|c: CommandId| #[trigger] undecided@.contains(c)
                ==> table@.records.contains_key(c) && is_vote(table@.records[c]),
            demotes_of(
                decision.entries@, table@, released@, undecided@.take(iter.index()), demoted@,
            ),
    ))]
    for command in &undecided {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = demoted@;
        }
        if let Some(record) = table.record(command) {
            let carried = match decision.entries.get(command) {
                Some(entry) => record.phase == Phase::Accept && same_set(&entry.deps, &record.deps),
                None => false,
            };
            if !carried && !gone.contains(command) {
                let mut record = copied_record(record);
                record.demote();
                demoted.push((*command, record));
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(demoted@.drop_last() =~= before);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_took_all(released@);
            lemma_take_one(undecided@, iter.index());
            lemma_demotes_next(
                decision.entries@, table@, released@, undecided@, iter.index(), before, demoted@,
            );
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(undecided@.take(undecided@.len() as int) =~= undecided@);
    }
    demoted
}

/// Take back what the Sync whose marker is durable demotes and releases, and
/// return what was released: the rest of what this replica holds of those is
/// its caller's to drop.
///
/// A command decided since the marker's batch was issued stays.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        old(history).inv(),
        released@.no_duplicates(),
    ensures
        final(table).inv(),
        final(history).inv(),
        takes_back(old(table)@, final(table)@, demoted@, released@),
        r@.no_duplicates(),
        forall|c: CommandId| #[trigger] r@.contains(c)
            <==> released@.contains(c) && is_undecided(old(table)@, c),
        *final(history) == (History {
            ledger: final(history).ledger,
            bindings: final(history).bindings,
            payloads: final(history).payloads,
            served_payloads: final(history).served_payloads,
            votes: final(history).votes,
            adopted: final(history).adopted,
            adopted_lacking: final(history).adopted_lacking,
            ..*old(history)
        }),
        final(history).held_of() == dropped_all(old(history).held_of(), r@),
))]
pub(super) fn take_back(
    table: &mut CommandTable,
    history: &mut History,
    demoted: &[CommandId],
    released: &[CommandId],
) -> Vec<CommandId> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(demoted_all(table@.records, demoted@.take(0)) =~= table@.records);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == demoted@,
            table.inv(),
            demotes_all(old(table)@, table@, demoted@.take(iter.index())),
    ))]
    for command in demoted {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(demoted@, iter.index());
        }
        table.demote(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(table@.records =~= demoted_all(
                old(table)@.records, demoted@.take(iter.index() + 1),
            ));
        }
    }
    let mut gone: Vec<CommandId> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost now = table@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(demoted@.take(demoted@.len() as int) =~= demoted@);
        assert(now.records.remove_keys(Set::empty()) =~= now.records);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == released@,
            released@.no_duplicates(),
            table.inv(),
            history.inv(),
            demotes_all(old(table)@, now, demoted@),
            releases_all(now, table@, gone@),
            gone@.no_duplicates(),
            forall|c: CommandId| #[trigger] gone@.contains(c)
                <==> released@.take(iter.index()).contains(c) && is_undecided(old(table)@, c),
            *history == (History {
                ledger: history.ledger,
                bindings: history.bindings,
                payloads: history.payloads,
                served_payloads: history.served_payloads,
                votes: history.votes,
                adopted: history.adopted,
                adopted_lacking: history.adopted_lacking,
                ..*old(history)
            }),
            history.held_of() == dropped_all(old(history).held_of(), gone@),
    ))]
    for command in released {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(released@, iter.index());
            lemma_listed_push(gone@, *command);
            lemma_released_records(now, table@, gone@);
            assert(gone@.push(*command).drop_last() =~= gone@);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost between = table@;
        }
        if table.release(command) {
            drop_undecided(history, *command);
            gone.push(*command);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(releases_all(now, between, gone@.drop_last()));
                assert(releases_one(between, table@, gone@.last()));
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(released@.take(released@.len() as int) =~= released@);
    }
    gone
}

/// Drop what is kept of `command`, which was released: its payload and its
/// binding, its votes and its adoption, as if this replica had never held it.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(history).inv(),
    ensures
        final(history).inv(),
        *final(history) == (History {
            ledger: final(history).ledger,
            bindings: final(history).bindings,
            payloads: final(history).payloads,
            served_payloads: final(history).served_payloads,
            votes: final(history).votes,
            adopted: final(history).adopted,
            adopted_lacking: final(history).adopted_lacking,
            ..*old(history)
        }),
        final(history).held_of() == old(history).held_of().dropped(command),
))]
fn drop_undecided(history: &mut History, command: CommandId) {
    if let Some(payload) = history.payloads.remove(&command) {
        unbind(&mut history.bindings, payload.retry_key, command);
    }
    if let Some(key) = history.ledger.unbind_bare(&command) {
        unbind(&mut history.bindings, key, command);
    }
    history.served_payloads.remove(&command);
    history.votes.remove(&command);
    drop_adoption(&mut history.adopted, &mut history.adopted_lacking, command);
}

// ---- What it leaves to install ----
/// Hold `decision`'s entries for installation, in place of whatever an
/// earlier Sync left pending (task-d20).
///
/// The Sync whose row is durable is the synchronized ballot's selection, and
/// it supersedes every earlier one: a decision of an earlier ballot was
/// accepted by a majority there, which the later selection's reports
/// intersect, so a voter there reports it unless it executed and retired it
/// past its window. An earlier entry the later selection leaves out was
/// therefore never decided, or was executed by a reporter and retired, which
/// catch-up serves; its acceptance, if any, was demoted with the later marker
/// (task-d11). Without catch-up nothing serves it, so an earlier entry this
/// replica holds at COMMIT is not left to this: [`carry_commits`] merged it
/// into `decision` before the marker (task-d80). Kept, the earlier entries
/// went into every report after it, so a voter behind across failed ballots
/// reported more each time, and the Sync selected from its report grew with
/// them.
///
/// What an earlier Sync left uninstalled is not this ballot's, and installing
/// one of its entries would write an acceptance the new selection re-proposed
/// or left out, back over the demotion (task-d34: a restart resumed an older
/// Sync, took a newer one, and the older entry's ACCEPT came back at the new
/// synchronized ballot).
///
/// The placeholders the superseded entries made go with them, unless a
/// proposal held here is waiting on the command: kept, repeated failed ballots
/// with entries whose payloads never came filled the table with slots nothing
/// would ever fill (Codex review).
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(table).inv(),
        btree_map_inv(old(pending)),
        btree_map_inv(&decision.entries),
        btree_map_inv(held),
        old(table)@.records.len() + decision.entries@.len() <= u32::MAX,
    ensures
        final(table).inv(),
        btree_map_inv(final(pending)),
        same_entries(decision.entries@, final(pending)@),
        makes_room(
            old(table)@, final(table)@, old(pending)@.dom(), decision.entries@.dom(), held@.dom(),
        ),
))]
pub(super) fn replace_pending(
    pending: &mut BTreeMap<CommandId, SyncEntry>,
    table: &mut CommandTable,
    decision: &SyncDecision,
    held: &BTreeMap<CommandId, HeldProposal>,
) {
    let listed = pending.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
        let ghost before = table@;
        let ghost entries = decision.entries@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(pending@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(pending@, all),
            before == old(table)@,
            entries == decision.entries@,
            btree_map_inv(&decision.entries),
            btree_map_inv(held),
            table.inv(),
            table@.records.len() <= before.records.len(),
            drops_placeholders(
                before, table@, read_of(all, iter.index()), entries.dom(), held@.dom(),
            ),
    ))]
    for (command, _entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(pending@, all, iter.index());
        }
        if !decision.entries.contains_key(command) && !held.contains_key(command) {
            table.forget_placeholder(command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(pending@, all);
    }
    let mut installing: BTreeMap<CommandId, SyncEntry> = BTreeMap::new();
    let listed = decision.entries.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
        let ghost cleared = table@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(entries, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(entries, all),
            cleared.records.len() + all.len() <= u32::MAX,
            table.inv(),
            table@.records.len() <= cleared.records.len() + iter.index(),
            btree_map_inv(&installing),
            expects(cleared, table@, read_of(all, iter.index())),
            installing@.dom() == read_of(all, iter.index()),
            forall|c: CommandId| #[trigger] installing@.contains_key(c)
                ==> same_entry(entries[c], installing@[c]),
    ))]
    for (command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(entries, all, iter.index());
        }
        if table.phase_of(command).is_none() {
            table.expect_beyond_capacity(*command);
        }
        installing.insert(*command, copied_entry(entry));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(installing@.dom() =~= read_of(all, iter.index() + 1));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(entries, all);
        lemma_makes_room(
            before, cleared, table@, old(pending)@.dom(), entries.dom(), held@.dom(),
        );
    }
    *pending = installing;
}

/// What a retired command was executed under, as far as this replica can tell
/// now (task-d121).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetiredFacts {
    /// Under these facts, or the nothing marker.
    Under(Digest32),
    /// No row kept, so no telling.
    WithoutRow,
    /// Its dependency row is still to be read.
    Unread,
}

/// What a pending entry waits for that is not in the table.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub(super) struct Awaited {
    /// Its command was executed and retired here, and what it was executed
    /// under is still to be read.
    pub(super) row: bool,
    /// Its command is held under other facts than those selected.
    pub(super) facts: bool,
}

/// What the pending Sync entry of `command` waits on before it can be
/// installed, or `None` if it can be installed now: the entry itself while it
/// has no record here or awaits the selected facts, else its first dependency
/// below ACCEPT, else, for a COMMIT entry, its first dependency whose own
/// COMMIT entry is still pending.
///
/// Nothing else would commit it once that dependency is: a leader proposes
/// again what it has not executed, so an entry it executed, installed here at
/// ACCEPT, stayed there until catch-up brought its decision (task-d139).
///
/// A nothing entry (task-d121) waits on neither payload nor facts: it has
/// none to fetch, and it replaces whatever this replica holds below COMMIT.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(pending),
        table.inv(),
    ensures
        waits(pending@, table@, *command, *entry, awaited, r),
))]
pub(super) fn blocker(
    pending: &BTreeMap<CommandId, SyncEntry>,
    table: &CommandTable,
    command: &CommandId,
    entry: &SyncEntry,
    awaited: Awaited,
) -> Option<CommandId> {
    // Retired here, with what it was executed under still to be read: the
    // entry waits for the read, and is checked against it (task-d121).
    if entry.admission.is_some() && awaited.row {
        return Some(*command);
    }
    let decided = match table.phase_of(command) {
        Some(phase) => phase >= Phase::Commit,
        None => false,
    };
    // Committed or executed here under other facts than the entry names: a
    // second decision of one command, which `install` answers. Nothing the
    // entry waits for can change that, and held behind a dependency it never
    // reported while the replica went on executing its own facts (Astra on
    // #327).
    if decided && other_facts(table, command, entry).is_some() {
        return None;
    }
    let nothing = is_nothing_entry(entry);
    if !nothing && (table.phase_of(command).is_none() || awaited.facts) {
        return Some(*command);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == entry.deps@,
            table.inv(),
            waits_on_order(table@, *command, *entry, awaited),
            forall|i: int| 0 <= i < iter.index()
                ==> table@.has_reached(#[trigger] entry.deps@[i], Phase::Accept),
    ))]
    for d in &entry.deps {
        if !has_reached(table, d, Phase::Accept) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(entry.deps@.contains(*d));
            }
            return Some(*d);
        }
    }
    if entry.phase != Phase::Commit || decided {
        return None;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == entry.deps@,
            btree_map_inv(pending),
            table.inv(),
            waits_on_order(table@, *command, *entry, awaited),
            entry.phase == Phase::Commit,
            !table@.has_reached(*command, Phase::Commit),
            table@.all_reached(entry.deps@, Phase::Accept),
            forall|i: int| 0 <= i < iter.index()
                ==> !commits_first(pending@, table@, #[trigger] entry.deps@[i]),
    ))]
    for d in &entry.deps {
        let selected = match pending.get(d) {
            Some(entry) => entry.phase == Phase::Commit,
            None => false,
        };
        if selected && !has_reached(table, d, Phase::Commit) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(entry.deps@.contains(*d));
            }
            return Some(*d);
        }
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == table@.has_reached(*command, phase),
))]
pub(super) fn has_reached(table: &CommandTable, command: &CommandId, phase: Phase) -> bool {
    match table.phase_of(command) {
        Some(reached) => reached >= phase,
        None => false,
    }
}

/// Whether `entry` carries a nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures r == (entry.admission == Some(NOTHING_ADMISSION)),
))]
fn is_nothing_entry(entry: &SyncEntry) -> bool {
    match &entry.admission {
        Some(admission) => is_nothing(admission),
        None => false,
    }
}

/// The facts `command` is held under here, if `entry` names others.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == held_otherwise(table@, *command, *entry),
))]
fn other_facts(table: &CommandTable, command: &CommandId, entry: &SyncEntry) -> Option<Digest32> {
    let held = match table.record(command) {
        Some(record) => record.payload,
        None => None,
    };
    differs(entry.admission, held)
}

/// `held`, if it is known and is not what was `selected`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures r == differing(selected, held),
))]
fn differs(selected: Option<Digest32>, held: Option<Digest32>) -> Option<Digest32> {
    match (selected, held) {
        (Some(selected), Some(held)) if held != selected => Some(held),
        _ => None,
    }
}

/// What a retired command was executed under, if `entry` names something else:
/// a second decision, as for a record (task-d14), and a nothing against facts,
/// either way round, is one too (task-d121).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures r == differing(entry.admission, match facts {
        RetiredFacts::Under(held) => Some(held),
        _ => None,
    }),
))]
pub(super) fn retired_otherwise(entry: &SyncEntry, facts: RetiredFacts) -> Option<Digest32> {
    match facts {
        RetiredFacts::Under(held) => differs(entry.admission, Some(held)),
        RetiredFacts::WithoutRow | RetiredFacts::Unread => None,
    }
}

/// What came of installing an entry.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Installed {
    /// Not taken: the entry is not one that can be installed yet.
    Skipped,
    /// Executed here and already retired: `phase_of` answers EXECUTED from
    /// the tombstone, and there is no record left to install the selection
    /// over or to write a row for. Its place in every key's order is covered
    /// by the log's prefix digest, as for any retired command, and realigning
    /// a log to it would leave an anchor that no append ever claims. A voter
    /// that led, retired what it executed, was killed and came back as a
    /// follower receives exactly these entries in the next leader's Sync, and
    /// installing them was a panic.
    Retired,
    /// Held here under these facts, which are not the entry's. Committed or
    /// executed under them, the entry is a second decision of one command,
    /// which no rebinding may paper over (task-d14).
    Contradicts(Digest32),
    /// Taken.
    Yes {
        /// The entry is a nothing, and what this replica held of the
        /// command's facts is gone.
        replaced: bool,
    },
}

/// Install the selection's `entry` of `command`. `key` is the one a nothing
/// names.
///
/// Installing the selection means installing its whole evidence, not only the
/// combined digest: the per-key logs are realigned to the selected order
/// first, so a later command derives its dependencies from the chosen tail
/// rather than this replica's pre-accept one. The realignment is idempotent
/// and monotone in the sequence number, so it also runs for a record already
/// committed here, whose dependencies are then left alone.
///
/// The selected order replaces a local one that is merely accepted: an ACCEPT
/// record from a lower synchronized ballot may legally disagree with the
/// chosen entry, and keeping it would execute against another dependency graph
/// than the replicas that installed the selection. Committed and executed
/// records keep their dependencies.
///
/// A nothing is taken only where the selection's acceptance then takes, so
/// that it is in memory only with its row (#327 review A3).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        old(table)@.has_room(),
        old(history).inv(),
    ensures
        final(table).inv(),
        final(history).inv(),
        *final(history) == (History {
            payloads: final(history).payloads,
            bindings: final(history).bindings,
            served_payloads: final(history).served_payloads,
            ..*old(history)
        }),
        final(history).attested() == old(history).attested().without(
            command, r == (Installed::Yes { replaced: true }),
        ),
        installs(old(table)@, final(table)@, command, *entry, key@, r),
))]
pub(super) fn install(
    table: &mut CommandTable,
    history: &mut History,
    command: CommandId,
    entry: &SyncEntry,
    key: &[u8],
) -> Installed {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost named = key@;
    }
    let nothing = is_nothing_entry(entry);
    if !nothing && table.phase_of(&command).is_none() || !table.accepts(&command, &entry.deps) {
        return Installed::Skipped;
    }
    let decided = has_reached(table, &command, Phase::Commit);
    if decided && table.record(&command).is_none() {
        return Installed::Retired;
    }
    let otherwise = if decided || !nothing {
        other_facts(table, &command, entry)
    } else {
        None
    };
    if let Some(held) = otherwise {
        return Installed::Contradicts(held);
    }
    let replaced = nothing
        && take_nothing(
            table,
            &mut history.payloads,
            &mut history.bindings,
            &mut history.served_payloads,
            command,
            key,
        );
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost valued = table@;
    }
    table.record_leader_path(command, entry.seqnum, None, &entry.paths);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost ordered = table@;
    }
    if !decided {
        let _adopted = table.adopt(
            command,
            copied_deps(&entry.deps),
            Some(&entry.paths),
            entry.path,
        );
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost adopted = table@;
        }
        if entry.phase == Phase::Commit {
            let _committed = table.commit(command);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_is_installed(
                old(table)@, valued, ordered, adopted, table@, command, *entry, named, replaced,
            );
        }
    }
    Installed::Yes { replaced }
}

// ---- What each entry waits on ----
/// The pending entries that cannot be installed yet, each under the one
/// command it waits on first (task-d26), so that only the entries a change
/// could have made installable are examined.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, Default)]
pub(super) struct Waiters {
    pub(super) under: BTreeMap<CommandId, BTreeSet<CommandId>>,
    /// Examine every pending entry: after a replacement or a restart.
    pub(super) all: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Waiters {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r.inv(), r.examines_none(),
    ))]
    pub(super) fn none() -> Waiters {
        Waiters {
            under: BTreeMap::new(),
            all: false,
        }
    }

    /// Examine every pending entry again.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).inv(), final(self).examines_all(),
    ))]
    pub(super) fn examine_all(&mut self) {
        self.under = BTreeMap::new();
        self.all = true;
    }

    /// `command` cannot be installed before `blocker` moves.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).examines_all() == old(self).examines_all(),
            forall|b: CommandId, c: CommandId| #[trigger] final(self).holds(b, c)
                <==> old(self).holds(b, c) || b == blocker && c == command,
    ))]
    #[expect(
        clippy::manual_unwrap_or_default,
        reason = "vstd has no contract for `unwrap_or_default` of a set"
    )]
    pub(super) fn wait(&mut self, blocker: CommandId, command: CommandId) {
        let mut waiting = match self.under.remove(&blocker) {
            Some(waiting) => waiting,
            None => BTreeSet::new(),
        };
        waiting.insert(command);
        self.under.insert(blocker, waiting);
    }

    /// The pending entries to examine now: every one after a replacement or a
    /// restart, else the ones waiting on a command that the table noted a
    /// change for, and each such command's own entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            btree_map_inv(pending),
            btree_set_inv(&raised),
        ensures
            final(self).inv(),
            !final(self).examines_all(),
            btree_set_inv(&r),
            forall|c: CommandId| #[trigger] r@.contains(c)
                <==> if old(self).examines_all() {
                    pending@.contains_key(c)
                } else {
                    old(self).is_raised(pending@, raised@, c)
                },
            forall|b: CommandId, c: CommandId| #[trigger] final(self).holds(b, c)
                <==> !old(self).examines_all() && old(self).holds(b, c) && !raised@.contains(b),
    ))]
    pub(super) fn take_candidates<V>(
        &mut self,
        pending: &BTreeMap<CommandId, V>,
        raised: BTreeSet<CommandId>,
    ) -> BTreeSet<CommandId> {
        let mut out: BTreeSet<CommandId> = BTreeSet::new();
        if self.all {
            self.all = false;
            self.under = BTreeMap::new();
            let listed = pending.iter();
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost all = listed.remaining();
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_listing(pending@, all);
                lemma_read_none(all);
            }
            #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
                invariant
                    iter.seq() == all,
                    listing(pending@, all),
                    btree_set_inv(&out),
                    out@ == read_of(all, iter.index()),
            ))]
            for (command, _entry) in listed {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_read_next(pending@, all, iter.index());
                }
                out.insert(*command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_all(pending@, all);
            }
            return out;
        }
        let listed = raised.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = listed.remaining().unref();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_once(listed.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == all,
                all.no_duplicates(),
                all.to_set() == raised@,
                btree_map_inv(pending),
                self.inv(),
                !self.examines_all(),
                btree_set_inv(&out),
                forall|c: CommandId| #[trigger] out@.contains(c)
                    <==> old(self).is_raised(pending@, all.take(iter.index()).to_set(), c),
                forall|b: CommandId, c: CommandId| #[trigger] self.holds(b, c)
                    <==> old(self).holds(b, c) && !all.take(iter.index()).to_set().contains(b),
        ))]
        for command in listed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = *self;
                let ghost examined = out@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_one(all, iter.index());
            }
            if let Some(waiting) = self.under.remove(command) {
                add_all(&waiting, &mut out);
            }
            if pending.contains_key(command) {
                out.insert(*command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_raised_next(
                    *old(self), before, *self, pending@, all, iter.index(), examined, out@,
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_took_all(all);
        }
        out
    }

    /// What some entry waits on.
    pub(super) fn blockers(&self) -> impl Iterator<Item = &CommandId> {
        self.under.keys()
    }
}

/// Put all of `from` in `set`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(from),
        btree_set_inv(old(set)),
    ensures
        btree_set_inv(final(set)),
        final(set)@ == old(set)@.union(from@),
))]
pub(super) fn add_all(from: &BTreeSet<CommandId>, set: &mut BTreeSet<CommandId>) {
    let listed = from.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining().unref();
        let ghost before = set@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(before.union(all.take(0).to_set()) =~= before);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == all,
            btree_set_inv(set),
            set@ == before.union(all.take(iter.index()).to_set()),
    ))]
    for command in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(all, iter.index());
            assert(set@.insert(*command) =~= before.union(all.take(iter.index() + 1).to_set()));
        }
        set.insert(*command);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(all);
    }
}
