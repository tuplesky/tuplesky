//! What a new leader proposes of the selection it won with, and in which
//! order (design Section 4.9; task-d12, task-d33, task-d34, task-d121).
#![expect(clippy::collapsible_if, reason = "Verus reads no let chain")]

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::history::History;
#[cfg(verus_keep_ghost)]
use crate::commands::NOTHING_ADMISSION;
use crate::commands::{CommandTable, add_to, copied_deps, is_nothing};
use crate::nothing::take_nothing;
use crate::phase::Phase;
use crate::recovery::{SyncDecision, SyncEntry};
use crate::rows::PayloadRecordV1;

pub(super) mod layout;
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
/// The value a selection gives a command it re-proposes (task-d121, C4):
/// what [`super::Leader::repropose`] proposes, not the value of the record
/// it happens to hold.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Selected {
    /// Nothing: an entry whose admission is the marker, or a re-proposal
    /// the Sync lists among its nothing re-proposals.
    Nothing,
    /// The facts an entry names.
    Facts(Digest32),
    /// What this leader holds: a re-proposal the selection names no value
    /// for, an entry naming no digest, or a command it took in after
    /// cutting its report.
    Held,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Selected {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_map_inv(&decision.entries),
            btree_set_inv(&decision.nothing),
        ensures
            r == selected(*decision, *command),
    ))]
    fn of(decision: &SyncDecision, command: &CommandId) -> Self {
        if decision.nothing.contains(command) {
            return Selected::Nothing;
        }
        match decision.entries.get(command) {
            Some(entry) => match entry.admission {
                Some(d) if is_nothing(&d) => Selected::Nothing,
                Some(d) => Selected::Facts(d),
                None => Selected::Held,
            },
            None => Selected::Held,
        }
    }
}

/// One command a new leader proposes again.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Reproposal {
    pub(super) command: CommandId,
    /// What it is ordered after: an entry's selected dependencies, or the
    /// tails of the order so far.
    pub(super) deps: Vec<CommandId>,
    pub(super) value: Selected,
}

/// What a new leader proposes, in order.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TakeOver {
    /// The entries that follow no re-proposed command, each after the
    /// entries it depends on.
    pub(super) entries: Vec<Reproposal>,
    /// The commands proposed afresh, each after everything before it, and
    /// each entry that follows one, after the last it follows.
    pub(super) chain: Vec<Reproposal>,
    /// What the first command admitted under this ballot follows: the last
    /// of all the above.
    pub(super) tails: Vec<CommandId>,
}

/// Whether `command` is short of COMMIT here.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == !table@.has_reached(*command, Phase::Commit),
))]
pub(super) fn undecided_here(table: &CommandTable, command: &CommandId) -> bool {
    match table.phase_of(command) {
        Some(phase) => phase < Phase::Commit,
        None => true,
    }
}

/// Whether `command` was executed here.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == table@.executed(*command),
))]
pub(super) fn executed_here(table: &CommandTable, command: &CommandId) -> bool {
    match table.phase_of(command) {
        Some(phase) => phase == Phase::Executed,
        None => false,
    }
}

/// Whether `command` is at PRE-ACCEPT here.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == (table@.phase_of(*command) == Some(Phase::PreAccept)),
))]
pub(super) fn preaccepted_here(table: &CommandTable, command: &CommandId) -> bool {
    match table.phase_of(command) {
        Some(phase) => phase == Phase::PreAccept,
        None => false,
    }
}

/// The last of the re-proposed commands that `entry` comes after, given
/// that of each entry before it: a dependency that is proposed again, or
/// that of a dependency that is an entry.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        selection_inv(*decision),
        table.inv(),
        btree_map_inv(after),
    ensures
        comes_after(on(*decision, table@), entry.deps@, after@, r),
))]
fn last_followed(
    decision: &SyncDecision,
    table: &CommandTable,
    after: &BTreeMap<CommandId, CommandId>,
    entry: &SyncEntry,
) -> Option<CommandId> {
    let mut last: Option<CommandId> = None;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == entry.deps@,
            selection_inv(*decision),
            table.inv(),
            btree_map_inv(after),
            comes_after(
                on(*decision, table@), entry.deps@.take(iter.index()), after@, last,
            ),
    ))]
    for d in &entry.deps {
        let followed = if decision.entries.contains_key(d) {
            after.get(d).copied()
        } else if decision.reproposed.contains(d) && undecided_here(table, d) {
            Some(*d)
        } else {
            None
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = last;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if let (Some(a), Some(b)) = (last, followed) {
                lemma_compared(b, a);
            }
        }
        last = match (last, followed) {
            (Some(a), Some(b)) => {
                if b > a {
                    Some(b)
                } else {
                    Some(a)
                }
            }
            (Some(a), None) => Some(a),
            (None, b) => b,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_comes_after_next(
                on(*decision, table@), entry.deps@, iter.index(), after@, before, followed, last,
            );
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entry.deps@.take(entry.deps@.len() as int) =~= entry.deps@);
    }
    last
}

/// A selection's entries, read in their order: those a new leader can
/// propose at once, and those that wait for a command it proposes afresh.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Read {
    pub(super) at_once: Vec<Reproposal>,
    /// The last of `at_once` that is not executed here.
    pub(super) tail: Option<CommandId>,
    /// Under each re-proposed command, the entries it is the last that they
    /// follow.
    pub(super) waiting: BTreeMap<CommandId, Vec<CommandId>>,
}

/// The proposal of `command`, an entry, with its selected dependencies, or
/// nothing if there is nothing left to decide.
///
/// A command selected as committed that this leader executed has nothing
/// left to decide: the Sync carries the commit, and every voter installing
/// it commits the command without a vote. Proposing it again only spent the
/// lanes -- a new leader after a long history proposed hundreds of such
/// commands in one pass, and the lanes refused the ones it had not executed
/// along with them (task-d05).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        selection_inv(*decision),
        table.inv(),
        decision.entries@.contains_key(*command),
    ensures
        match r {
            Some(made) => made.command == *command && on(*decision, table@).gives(made),
            None => on(*decision, table@).is_done(*command),
        },
))]
fn entry_again(
    decision: &SyncDecision,
    table: &CommandTable,
    command: &CommandId,
) -> Option<Reproposal> {
    let entry = decision.entries.get(command)?;
    if entry.phase >= Phase::Commit && executed_here(table, command) {
        return None;
    }
    Some(Reproposal {
        command: *command,
        deps: copied_deps(&entry.deps),
        value: Selected::of(decision, command),
    })
}

/// Read the entries, in `order`.
///
/// An acceptance the selection carries may name a dependency it re-proposes
/// (task-d34, protocol_sim row 10, three voters, seed 58). Such an entry
/// comes after that command's re-proposal, and chaining the re-proposals
/// after it made a cycle; chaining them after the command alone left the
/// entry and the next re-proposal both following it, two branches of one
/// key's order that voters executed in different orders.
///
/// Not one that follows only what this leader committed: that is not
/// proposed again, so nothing would ever re-propose an entry waiting on it
/// or chain after one. The entry was left out of the order while the
/// re-proposals went on after the command it follows: two branches of one
/// key's order, which a voter that joined late executed the other way round
/// (task-d33, protocol_sim row 4, three voters, seed 11).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        selection_inv(*decision),
        table.inv(),
        is_order(decision.entries@, order@),
    ensures
        btree_map_inv(&r.waiting),
        exists|after: Map<CommandId, CommandId>| #[trigger] is_read(on(*decision, table@), after, r),
))]
fn read_entries(decision: &SyncDecision, order: &[CommandId], table: &CommandTable) -> Read {
    let mut after: BTreeMap<CommandId, CommandId> = BTreeMap::new();
    let mut read = Read {
        at_once: Vec::new(),
        tail: None,
        waiting: BTreeMap::new(),
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost to = on(*decision, table@);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(order@.take(0).to_set() =~= Set::empty());
        assert(commands(read.at_once@) =~= Seq::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == order@,
            to == on(*decision, table@),
            selection_inv(*decision),
            table.inv(),
            is_order(decision.entries@, order@),
            btree_map_inv(&after),
            btree_map_inv(&read.waiting),
            is_read_of(to, order@.take(iter.index()).to_set(), after@, read),
    ))]
    for command in order {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost seen = order@.take(iter.index()).to_set();
            let ghost (before, followed) = (read, after@);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_in_order(to, order@, iter.index());
        }
        let Some(entry) = decision.entries.get(command) else {
            continue;
        };
        if let Some(last) = last_followed(decision, table, &after, entry) {
            after.insert(*command, last);
            if let Some(waiting) = read.waiting.get_mut(&last) {
                waiting.push(*command);
            } else {
                read.waiting.insert(last, alloc::vec![*command]);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_waits(to, seen, followed, before, *command, last, read);
            }
        } else {
            if !executed_here(table, command) {
                read.tail = Some(*command);
            }
            if let Some(made) = entry_again(decision, table, command) {
                read.at_once.push(made);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_at_once(to, seen, followed, before, *command, read);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(order@.take(order@.len() as int) =~= order@);
        assert(is_read(to, after@, read));
    }
    read
}

/// Put what each of `commands` depends on as an entry in `depended`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(entries),
        btree_set_inv(old(depended)),
    ensures
        btree_set_inv(final(depended)),
        forall|d: CommandId| #[trigger] final(depended)@.contains(d)
            <==> old(depended)@.contains(d) || is_depended(entries@, commands@, d),
))]
fn add_dependencies(
    entries: &BTreeMap<CommandId, SyncEntry>,
    commands: &[CommandId],
    depended: &mut BTreeSet<CommandId>,
) {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == commands@,
            btree_map_inv(entries),
            btree_set_inv(depended),
            forall|d: CommandId| #[trigger] depended@.contains(d)
                <==> old(depended)@.contains(d)
                    || is_depended(entries@, commands@.take(iter.index()), d),
    ))]
    for command in commands {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_depended_next(entries@, commands@, iter.index());
        }
        if let Some(entry) = entries.get(command) {
            add_to(&entry.deps, depended);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(commands@.take(commands@.len() as int) =~= commands@);
    }
}

/// Add each of `commands` that is not in `depended` to `tails`, once.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(depended),
        old(tails)@.no_duplicates(),
    ensures
        final(tails)@.no_duplicates(),
        forall|c: CommandId| #[trigger] final(tails)@.contains(c)
            <==> old(tails)@.contains(c) || commands@.contains(c) && !depended@.contains(c),
))]
fn add_tails(commands: &[CommandId], depended: &BTreeSet<CommandId>, tails: &mut Vec<CommandId>) {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == commands@,
            btree_set_inv(depended),
            tails@.no_duplicates(),
            forall|c: CommandId| #[trigger] tails@.contains(c)
                <==> old(tails)@.contains(c)
                    || commands@.take(iter.index()).contains(c) && !depended@.contains(c),
    ))]
    for command in commands {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = tails@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(commands@, iter.index());
            lemma_listed_push(before, *command);
        }
        if !depended.contains(command) && !tails.contains(command) {
            tails.push(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(commands@.take(commands@.len() as int) =~= commands@);
    }
}

/// The commands a chain of re-proposals follows once `ready`, entries that
/// were waiting on re-proposed commands, are placed after `last` (task-d34):
/// those of `last` and `ready` that no other of them depends on, over the
/// selected dependencies.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(entries),
    ensures
        are_tails(entries@, last@, ready@, r@),
))]
fn ready_tails(
    entries: &BTreeMap<CommandId, SyncEntry>,
    last: &[CommandId],
    ready: &[CommandId],
) -> Vec<CommandId> {
    let mut depended: BTreeSet<CommandId> = BTreeSet::new();
    add_dependencies(entries, last, &mut depended);
    add_dependencies(entries, ready, &mut depended);
    let mut tails: Vec<CommandId> = Vec::new();
    add_tails(last, &depended, &mut tails);
    add_tails(ready, &depended, &mut tails);
    tails
}

/// What the first command proposed afresh follows.
///
/// The tail of the recovered order, not the largest identity: a command
/// identifier says nothing about execution order, and chaining re-proposals
/// after an arbitrary entry lets a re-proposed command become executable
/// before an earlier one.
///
/// Nor an entry this leader has executed: every voter that could report it
/// may have retired it, so it can sit far behind what this leader executed
/// since.
///
/// Nor any one candidate alone. The last entry this leader has not executed,
/// the last commands it committed and has not executed yet, and the last
/// command it executed are each the tail when the table is right, and each
/// has been wrong: a command that executed with no executed row came back
/// unexecuted after a restart, and a chain after it forked from everything
/// executed since (task-d12, stress run d12-11). Depending on a command that
/// is already behind the tail orders nothing wrongly, so the chain starts
/// after all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
    ensures
        r@.no_duplicates(),
        forall|c: CommandId| #[trigger] r@.contains(c) <==> tail == Some(c)
            || table@.is_committed_tail(key@, c) || table@.last == Some(c),
))]
fn recovered_tails(table: &CommandTable, key: &[u8], tail: Option<CommandId>) -> Vec<CommandId> {
    let nothing = BTreeSet::new();
    let mut last: Vec<CommandId> = Vec::new();
    if let Some(tail) = tail {
        last.push(tail);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listed_push(Seq::empty(), tail);
            assert(last@ =~= Seq::empty().push(tail));
        }
    }
    add_tails(&table.committed_tails(key), &nothing, &mut last);
    if let Some(executed) = table.last_executed() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listed_push(last@, executed);
        }
        if !last.contains(&executed) {
            last.push(executed);
        }
    }
    last
}

/// Propose the entries `ready`, which waited, with what they were selected
/// with.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        selection_inv(*decision),
        table.inv(),
        forall|c: CommandId| #[trigger] ready@.contains(c) ==> decision.entries@.contains_key(c),
    ensures
        adds(on(*decision, table@), old(chain)@, ready@, final(chain)@),
))]
fn add_ready(
    decision: &SyncDecision,
    table: &CommandTable,
    ready: &[CommandId],
    chain: &mut Vec<Reproposal>,
) {
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(Seq::filter);
        assert(commands(chain@).skip(chain@.len() as int) =~= Seq::empty());
        assert(ready@.take(0) =~= Seq::empty());
        assert(chain@.take(chain@.len() as int) =~= chain@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == ready@,
            selection_inv(*decision),
            table.inv(),
            forall|c: CommandId| #[trigger] ready@.contains(c)
                ==> decision.entries@.contains_key(c),
            adds(on(*decision, table@), old(chain)@, ready@.take(iter.index()), chain@),
    ))]
    for command in ready {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = chain@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(ready@, iter.index());
            assert(ready@.contains(*command));
        }
        if let Some(made) = entry_again(decision, table, command) {
            chain.push(made);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_adds_next(
                on(*decision, table@), old(chain)@, ready@, iter.index(), before, chain@,
            );
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ready@.take(ready@.len() as int) =~= ready@);
    }
}

/// `last`, in place of which `command` alone is the last.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r@ == old(last)@,
        final(last)@ =~= seq![command],
))]
fn followed_by(last: &mut Vec<CommandId>, command: CommandId) -> Vec<CommandId> {
    let mut before = alloc::vec![command];
    core::mem::swap(last, &mut before);
    before
}

/// What a new leader proposes of the selection `decision` it won with, in
/// order: every entry with its selected dependencies, and every command
/// selected for re-proposal, in identity order, after all of them.
///
/// `order` is that of the entries, `arrived` what this replica took in
/// after it cut its own report, and `key` the one that every command names.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        selection_inv(*decision),
        btree_set_inv(arrived),
        table.inv(),
        is_order(decision.entries@, order@),
        (Taking {
            decision: *decision, table: table@, key: key@, arrived: arrived@,
        }).apart(),
    ensures
        r.takes(Taking { decision: *decision, table: table@, key: key@, arrived: arrived@ }),
))]
pub(super) fn plan(
    decision: &SyncDecision,
    order: &[CommandId],
    arrived: &BTreeSet<CommandId>,
    table: &CommandTable,
    key: &[u8],
) -> TakeOver {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost to = Taking {
            decision: *decision, table: table@, key: key@, arrived: arrived@,
        };
        let ghost mut fresh: Set<CommandId> = Set::empty();
        let ghost mut settled: Set<CommandId> = Set::empty();
    }
    let read = read_entries(decision, order, table);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost after = choose|after: Map<CommandId, CommandId>| #[trigger]
            is_read(on(*decision, table@), after, read);
    }
    let mut last = recovered_tails(table, key, read.tail);
    let mut chain: Vec<Reproposal> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_on(*decision, table@, to, after, read);
        lemma_chain_starts(to, after, read, last@);
        assert(chain@ =~= Seq::empty());
    }
    let listed = decision.reproposed.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining().unref();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_ascending(listed.remaining());
        assert(all.take(0).to_set() =~= Set::empty());
        lemma_reproposed_none(to);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == all,
            ascending(all),
            all.to_set() == decision.reproposed@,
            to == (Taking {
                decision: *decision, table: table@, key: key@, arrived: arrived@,
            }),
            to.apart(),
            selection_inv(*decision),
            table.inv(),
            btree_map_inv(&read.waiting),
            is_read(to, after, read),
            is_order(decision.entries@, order@),
            settled == all.take(iter.index()).to_set(),
            fresh == to.reproposed_of(settled),
            is_chain(to, after, read, chain@, last@, fresh, settled),
    ))]
    for command in listed {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost (before, was_last) = (chain@, last@);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_next_reproposed(to, all, iter.index());
        }
        // A command this leader committed was decided in an earlier
        // ballot, with the dependencies it has here. A reporter behind the
        // source ballot put it in `reproposed` because the voters that
        // executed it retired it. Chaining it after the tail would give it
        // other dependencies than the ones it was decided with, and
        // anchoring the next proposal after it would fork the order at a
        // command executed long ago. The entries that follow it are
        // proposed with the others.
        //
        // One this leader holds no record of, which the selection doesn't
        // give the value nothing, leaves nothing to propose it from. A
        // nothing re-proposal goes on below, chained after the recovered
        // order like any other (task-d121, C4): it is where a
        // `Behind`-shape dependency lands.
        if undecided_here(table, command)
            && (table.phase_of(command).is_some() || decision.nothing.contains(command))
        {
            chain.push(Reproposal {
                command: *command,
                deps: followed_by(&mut last, *command),
                value: Selected::of(decision, command),
            });
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_chain_fresh(
                    to, after, read, order@, before, was_last, fresh, settled, chain@.last(),
                );
                fresh = fresh.insert(*command);
                assert(last@ =~= seq![*command]);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost (before, was_last) = (chain@, last@);
        }
        // The entries that follow `command` and nothing re-proposed after
        // it: the chain goes on after the last of them, not after
        // `command`.
        if let Some(ready) = read.waiting.get(command) {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_waiting_are_entries(to, after, read, *command);
            }
            last = ready_tails(&decision.entries, &last, ready);
            add_ready(decision, table, ready, &mut chain);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_adds_on(*decision, table@, to, before, ready@, chain@);
                lemma_chain_ready(
                    to, after, read, order@, before, was_last, fresh, settled, *command, chain@,
                    last@,
                );
            }
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_chain_settles(
                    to, after, read, before, was_last, fresh, settled, *command,
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            settled = settled.insert(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
    }
    // What the candidate took in after cutting its own report, which its
    // selection cannot name, is proposed after the recovered order as a
    // fresh command would be (task-d33). This replica acknowledged none of
    // it, and a command a quorum accepted, or a fast quorum could have
    // learned, is in the selection, whose reports intersect every such
    // quorum: what is left was decided nowhere.
    let listed = arrived.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining().unref();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_ascending(listed.remaining());
        assert(all.take(0).to_set() =~= Set::empty());
        lemma_arrived_none(to);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == all,
            ascending(all),
            all.to_set() == arrived@,
            to == (Taking {
                decision: *decision, table: table@, key: key@, arrived: arrived@,
            }),
            to.apart(),
            selection_inv(*decision),
            table.inv(),
            is_read(to, after, read),
            is_order(decision.entries@, order@),
            fresh == to.reproposed_of(decision.reproposed@).union(
                to.arrived_of(all.take(iter.index()).to_set()),
            ),
            is_chain(to, after, read, chain@, last@, fresh, decision.reproposed@),
    ))]
    for command in listed {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost (before, was_last) = (chain@, last@);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_next_arrived(to, all, iter.index());
        }
        if !decision.entries.contains_key(command)
            && !decision.reproposed.contains(command)
            && preaccepted_here(table, command)
        {
            chain.push(Reproposal {
                command: *command,
                deps: followed_by(&mut last, *command),
                value: Selected::of(decision, command),
            });
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_chain_fresh(
                    to, after, read, order@, before, was_last, fresh, decision.reproposed@,
                    chain@.last(),
                );
                fresh = fresh.insert(*command);
                assert(last@ =~= seq![*command]);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
    }
    let made = TakeOver {
        entries: read.at_once,
        chain,
        tails: last,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_takes(to, after, read, made);
    }
    made
}

/// Whether a re-proposal can be made of the record it is made from.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Takes {
    /// The record holds what is proposed.
    Yes,
    /// There is no record to propose from, or it waits for a dependency.
    No,
    /// The selection gives the command another value than it was decided
    /// with here, other facts than it is held under, or facts this leader has
    /// no payload of. The campaign binds no such selection.
    Contradicts,
}

/// Make the record of a command hold the value and the order it is proposed
/// under (task-d121, C4), or leave everything as it is.
///
/// Re-proposal installs the order this ballot chose. A command that is only
/// accepted locally, from a lower synchronized ballot, must take the new
/// dependencies: the proposal carries them, so leaving the table and the
/// durable row on the old ones would make this leader learn from evidence
/// about a different order. Committed and executed records keep theirs.
///
/// - **Nothing.** A record this leader doesn't hold is made, as a nothing
///   on `key`: a `Behind`-shape dependency, or an entry or re-proposal whose
///   payload it never held. One it holds below COMMIT under facts is
///   replaced, its payload dropped as a release drops it, and the proposal's
///   batch deletes the payload row (`nothing_purge`). Proposed under its old
///   digest, it would wait for a payload no voter can supply.
/// - **Facts over a nothing.** A nothing this leader holds below COMMIT,
///   where the selection names facts, is replaced by them, from the payload
///   the campaign fetched. The proposal's batch writes the payload row after
///   the dependency row.
///
/// The replacement is made only where the acceptance then takes
/// ([`CommandTable::accepts`], #327 review A3), so a replaced record is
/// never in memory without the row the proposal's batch writes. A record at
/// COMMIT or executed is a decision and stays: the candidate doesn't bind a
/// selection that contradicts one (`selection_gap`), so a disagreement here
/// is not proposed.
///
/// One executed here and already retired leaves no record to propose from,
/// and nothing to decide. The selection says the command is committed (the
/// candidate marks what it executed), so every voter installing it commits
/// it without a vote.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        old(table)@.has_room(),
        old(history).inv(),
        forall|payload: PayloadRecordV1| #[trigger] admission_of.requires((&payload,)),
    ensures
        final(table).inv(),
        final(history).inv(),
        takes(
            Holding { table: old(table)@, attested: old(history).attested() },
            Holding { table: final(table)@, attested: final(history).attested() },
            *made,
            key@,
            r,
        ),
        *final(history) == (History {
            payloads: final(history).payloads,
            bindings: final(history).bindings,
            served_payloads: final(history).served_payloads,
            ..*old(history)
        }),
        r is Yes && replaces_nothing(old(table)@, *made) ==> has_payload(
            old(history).payloads@, *made, *admission_of,
        ),
))]
pub(super) fn take_order<F: Fn(&PayloadRecordV1) -> Digest32>(
    table: &mut CommandTable,
    history: &mut History,
    made: &Reproposal,
    key: &[u8],
    admission_of: &F,
) -> Takes {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost named = key@;
    }
    let command = made.command;
    let undecided = undecided_here(table, &command);
    let held = match table.record(&command) {
        Some(record) => record.payload,
        None => None,
    };
    let held_as_nothing = match &held {
        Some(held) => is_nothing(held),
        None => false,
    };
    match made.value {
        Selected::Held => {}
        Selected::Nothing => {
            if !undecided {
                let retired = held.is_none() && executed_here(table, &command);
                if !held_as_nothing && !retired {
                    return Takes::Contradicts;
                }
            } else if !held_as_nothing {
                if !table.accepts(&command, &made.deps) {
                    return Takes::No;
                }
                take_nothing(
                    table,
                    &mut history.payloads,
                    &mut history.bindings,
                    &mut history.served_payloads,
                    command,
                    key,
                );
            }
        }
        Selected::Facts(digest) => {
            if undecided && held_as_nothing {
                let fetched = match history.payloads.get(&command) {
                    Some(payload) => admission_of(payload) == digest,
                    None => false,
                };
                if !fetched {
                    return Takes::Contradicts;
                }
                if !table.accepts(&command, &made.deps) {
                    return Takes::No;
                }
                let _done = table.rebind(&command, digest);
            } else if let Some(held) = held {
                if held != digest {
                    return Takes::Contradicts;
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost valued = table@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(undecided ==> takes_value(old(table)@, valued, *made, named));
    }
    if table.phase_of(&command).is_none() || table.record(&command).is_none() {
        return Takes::No;
    }
    if undecided && table.accept(command, copied_deps(&made.deps)).is_err() {
        return Takes::No;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(undecided ==> takes_value(old(table)@, valued, *made, named) && steps(
            valued,
            Step::Accept { c: command, deps: made.deps@, result: Ok(()) },
            table@,
        ));
    }
    Takes::Yes
}
