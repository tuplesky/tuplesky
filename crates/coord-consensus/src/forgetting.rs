//! What the replica machines drop of the commands the table has forgotten
//! (task-d05, task-d110, task-d111's cut (d); design Section 4.5).
//!
//! A leader and a follower keep the same kinds of map about a command: its
//! payload, its votes, the retry key bound to it. Both drop them the same
//! two ways: for a few commands at each execution, in the order they
//! executed, and in a sweep of every map when one is due. Each function
//! here is one step of that for one kind of map, and asks the table alone
//! what is forgotten.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::effect::BarrierId;
use coord_types::ids::ExecutionPosition;
use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::commands::CommandTable;
use crate::index::{CommandMap, keep_in_map, keep_in_set};
use crate::learner::Learner;
#[cfg(debug_assertions)]
use crate::phase::Phase;
use crate::recovery::ReportEntry;
use crate::rows::PayloadRecordV1;
use crate::summary::DurableLedger;
use crate::vote::VoteSet;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// How many times the command table's capacity the durable ledger may
/// hold before the records of forgotten commands are swept.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const HISTORY_SWEEP: usize = 4;

/// Forgotten commands whose history an execution drops at most, from the
/// front of the forget queue (task-d111's cut (d)). More than one, so a
/// queue that fell behind (a burst of retirements late against the
/// executions that let them be forgotten) catches up.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FORGET_PER_EXECUTION: usize = 4;

/// Executions between two debug checks that every forgotten command left
/// in a map keyed by history is still in the forget queue.
#[cfg(debug_assertions)]
pub const FORGET_CHECK_EVERY: u64 = 64;

/// Keep the entries of the commands `table` has not forgotten.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(map)),
        table.inv(),
    ensures
        btree_map_inv(final(map)),
        final(map)@ == unforgotten(table@, old(map)@),
))]
fn keep_unforgotten<V>(map: &mut BTreeMap<CommandId, V>, table: &CommandTable) {
    keep_in_map(
        map,
        specified!((r: bool => ensures r == !table@.is_forgotten(*c))
            |c: &CommandId, _v: &V| -> bool { !table.forgotten(c) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(map@ =~= unforgotten(table@, old(map)@));
    }
}

/// [`keep_unforgotten`], for a map reached through a digest index.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        table.inv(),
    ensures
        final(map)@ == unforgotten(table@, old(map)@),
))]
pub fn keep_unforgotten_indexed<V>(map: &mut CommandMap<V>, table: &CommandTable) {
    map.keep(
        specified!((r: bool => ensures r == !table@.is_forgotten(*c))
            |c: &CommandId, _v: &V| -> bool { !table.forgotten(c) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(map@ =~= unforgotten(table@, old(map)@));
    }
}

/// [`keep_unforgotten`], for a set of commands.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(set)),
        table.inv(),
    ensures
        btree_set_inv(final(set)),
        final(set)@ == unforgotten_set(table@, old(set)@),
))]
fn keep_unforgotten_set(set: &mut BTreeSet<CommandId>, table: &CommandTable) {
    keep_in_set(
        set,
        specified!((r: bool => ensures r == !table@.is_forgotten(*c))
            |c: &CommandId| -> bool { !table.forgotten(c) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(set@ =~= unforgotten_set(table@, old(set)@));
    }
}

/// Keep the retry keys bound to a command `table` has not forgotten.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(bindings)),
        table.inv(),
    ensures
        btree_map_inv(final(bindings)),
        final(bindings)@ == unforgotten_bindings(table@, old(bindings)@),
))]
fn keep_unforgotten_bindings(bindings: &mut BTreeMap<RetryKey, CommandId>, table: &CommandTable) {
    keep_in_map(
        bindings,
        specified!((r: bool => ensures r == !table@.is_forgotten(*c))
            |_key: &RetryKey, c: &CommandId| -> bool { !table.forgotten(c) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bindings@ =~= unforgotten_bindings(table@, old(bindings)@));
    }
}

/// Keep the commands `table` has a record of.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(set)),
        table.inv(),
    ensures
        btree_set_inv(final(set)),
        final(set)@ == old(set)@.intersect(table@.records.dom()),
))]
pub fn keep_recorded(set: &mut BTreeSet<CommandId>, table: &CommandTable) {
    keep_in_set(
        set,
        specified!((r: bool => ensures r == table@.records.contains_key(*c))
            |c: &CommandId| -> bool { table.record(c).is_some() }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(set@ =~= old(set)@.intersect(table@.records.dom()));
    }
}

/// Keep the commands that are in `others` too.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(set)),
        btree_set_inv(others),
    ensures
        btree_set_inv(final(set)),
        final(set)@ == old(set)@.intersect(others@),
))]
pub fn keep_among(set: &mut BTreeSet<CommandId>, others: &BTreeSet<CommandId>) {
    keep_in_set(
        set,
        specified!((r: bool => ensures r == others@.contains(*c))
            |c: &CommandId| -> bool { others.contains(c) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(set@ =~= old(set)@.intersect(others@));
    }
}

/// Keep of an index of `held` by sequence number the entries of what it
/// still holds.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(set)),
    ensures
        btree_set_inv(final(set)),
        final(set)@ == naming(old(set)@, held@.dom()),
))]
pub fn keep_naming<V>(set: &mut BTreeSet<(u64, CommandId)>, held: &CommandMap<V>) {
    keep_in_set(
        set,
        specified!((r: bool => ensures r == held@.contains_key(named.1))
            |named: &(u64, CommandId)| -> bool { held.contains_key(&named.1) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(set@ =~= naming(old(set)@, held@.dom()));
    }
}

/// Keep of an index of `held` by barrier the entries of what it still
/// holds.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(map)),
    ensures
        btree_map_inv(final(map)),
        final(map)@ == barriers_naming(old(map)@, held@.dom()),
))]
pub fn keep_barriers<V>(map: &mut BTreeMap<BarrierId, CommandId>, held: &CommandMap<V>) {
    keep_in_map(
        map,
        specified!((r: bool => ensures r == held@.contains_key(*c))
            |_barrier: &BarrierId, c: &CommandId| -> bool { held.contains_key(c) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(map@ =~= barriers_naming(old(map)@, held@.dom()));
    }
}

/// Keep of what waits on each command the proposals still `held`, and
/// only the commands something waits on.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        sets_inv(old(waiting)),
        btree_map_inv(held),
    ensures
        sets_inv(final(waiting)),
        waiters(final(waiting)@) == still_waiting(waiters(old(waiting)@), held@.dom()),
))]
pub fn keep_waiting<V>(
    waiting: &mut BTreeMap<CommandId, BTreeSet<CommandId>>,
    held: &BTreeMap<CommandId, V>,
) {
    let commands = copied_keys(waiting);
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            sets_inv(waiting),
            btree_map_inv(held),
            iter.seq().unref() == commands@,
            commands@.no_duplicates(),
            commands@.to_set() == old(waiting)@.dom(),
            waiting_so_far(
                old(waiting)@, waiting@, held@.dom(), commands@.take(iter.index()).to_set()),
    ))]
    for command in commands.iter() {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = waiting@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(commands@, iter.index());
        }
        let idle = match waiting.get_mut(command) {
            Some(on) => {
                keep_held(on, held);
                on.is_empty()
            }
            None => false,
        };
        if idle {
            waiting.remove(command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(commands@);
        assert(waiters(waiting@) =~= still_waiting(waiters(old(waiting)@), held@.dom()));
    }
}

/// The keys of `map`, in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(map),
    ensures
        r@.no_duplicates(),
        r@.to_set() == map@.dom(),
))]
fn copied_keys<V>(map: &BTreeMap<CommandId, V>) -> Vec<CommandId> {
    let mut copied = Vec::with_capacity(map.len());
    let keys = map.keys();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost listed = keys.remaining().unref();
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == listed,
            copied@ == listed.take(iter.index()),
    ))]
    for key in keys {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(listed.take(iter.index() + 1) =~= copied@.push(*key));
        }
        copied.push(*key);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(copied@ =~= listed);
    }
    copied
}

/// Keep the commands that are `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(set)),
        btree_map_inv(held),
    ensures
        btree_set_inv(final(set)),
        final(set)@ == old(set)@.intersect(held@.dom()),
))]
fn keep_held<V>(set: &mut BTreeSet<CommandId>, held: &BTreeMap<CommandId, V>) {
    keep_in_set(
        set,
        specified!((r: bool => ensures r == held@.contains_key(*c))
            |c: &CommandId| -> bool { held.contains_key(c) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(set@ =~= old(set)@.intersect(held@.dom()));
    }
}

/// `command` moves no more: what waited on it, and is still `held`, goes
/// to `check`, to be looked at again.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(check)),
        sets_inv(old(waiting)),
        btree_map_inv(held),
    ensures
        btree_set_inv(final(check)),
        sets_inv(final(waiting)),
        final(waiting)@ == old(waiting)@.remove(command),
        final(check)@ == (if old(waiting)@.contains_key(command) {
            old(check)@.union(old(waiting)@[command]@.intersect(held@.dom()))
        } else {
            old(check)@
        }),
))]
pub fn wake_held<V>(
    check: &mut BTreeSet<CommandId>,
    waiting: &mut BTreeMap<CommandId, BTreeSet<CommandId>>,
    held: &BTreeMap<CommandId, V>,
    command: CommandId,
) {
    if let Some(on) = waiting.remove(&command) {
        add_held(check, &on, held);
    }
}

/// Add to `set` the commands of `waiting` that are still `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(set)),
        btree_set_inv(waiting),
        btree_map_inv(held),
    ensures
        btree_set_inv(final(set)),
        final(set)@ == old(set)@.union(waiting@.intersect(held@.dom())),
))]
fn add_held<V>(
    set: &mut BTreeSet<CommandId>,
    waiting: &BTreeSet<CommandId>,
    held: &BTreeMap<CommandId, V>,
) {
    let listed = waiting.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining().unref();
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            btree_set_inv(set),
            btree_map_inv(held),
            iter.seq().unref() == all,
            all.to_set() == waiting@,
            forall|c: CommandId| #[trigger] set@.contains(c) <==> old(set)@.contains(c)
                || held@.contains_key(c) && all.take(iter.index()).contains(c),
    ))]
    for c in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(all, iter.index());
        }
        if held.contains_key(c) {
            set.insert(*c);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(all);
        assert(set@ =~= old(set)@.union(waiting@.intersect(held@.dom())));
    }
}

/// Unbind `key` if it is bound to `command`: it may have been bound to
/// another since.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(bindings)),
        obeys_cmp::<K>(),
        obeys_cmp_concrete_eq::<K>(),
    ensures
        btree_map_inv(final(bindings)),
        final(bindings)@ == unbound(old(bindings)@, key, command),
))]
pub fn unbind<K: Ord>(bindings: &mut BTreeMap<K, CommandId>, key: K, command: CommandId) {
    let bound = match bindings.get(&key) {
        Some(bound) => *bound == command,
        None => false,
    };
    if bound {
        bindings.remove(&key);
    }
}

/// The commands `table` has forgotten since the last call, in the order
/// they executed ([`DurableLedger::take_forgotten`]).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(ledger).inv(),
        table.inv(),
    ensures
        final(ledger).inv(),
        taken(old(ledger)@, table@, r@, final(ledger)@, limit, bound),
))]
pub fn take_forgotten(
    ledger: &mut DurableLedger,
    table: &CommandTable,
    limit: usize,
    bound: usize,
) -> Vec<CommandId> {
    ledger.take_forgotten(
        specified!((r: bool => ensures r == table@.is_forgotten(*c))
            |c: &CommandId| -> bool { table.forgotten(c) }),
        limit,
        bound,
    )
}

/// Drop the durable records of the commands `table` has forgotten.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(ledger).inv(),
        table.inv(),
    ensures
        final(ledger).inv(),
        final(ledger)@ == swept(old(ledger)@, table@),
))]
fn sweep_ledger(ledger: &mut DurableLedger, table: &CommandTable) {
    let keep = specified!((r: bool => ensures r == !table@.is_forgotten(*c))
        |c: &CommandId| -> bool { !table.forgotten(c) });
    ledger.retain(keep);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_passed(
            old(ledger)@.owed, ledger@.owed, keep, |c: CommandId| !table@.is_forgotten(c));
        assert(ledger@.rows =~= unforgotten(table@, old(ledger)@.rows));
        assert(ledger@.bare =~= unforgotten(table@, old(ledger)@.bare));
    }
}

/// Drop what a machine keeps about `command` in the maps both roles have:
/// its durable record, its payload, that the payload was served, its votes
/// and the retry keys bound to it. Its payload, if it was here.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(ledger).inv(),
        btree_map_inv(old(payloads)),
        btree_set_inv(old(served)),
        btree_map_inv(old(bindings)),
    ensures
        final(ledger).inv(),
        btree_map_inv(final(payloads)),
        btree_set_inv(final(served)),
        btree_map_inv(final(bindings)),
        final(ledger)@ == old(ledger)@.forget(command),
        final(payloads)@ == old(payloads)@.remove(command),
        final(served)@ == old(served)@.remove(command),
        final(votes)@ == old(votes)@.remove(command),
        final(bindings)@ == unbound_of(
            old(bindings)@, old(ledger)@.bare, old(payloads)@, command),
        r == old(payloads)@.contains_key(command),
))]
pub fn forget_shared(
    ledger: &mut DurableLedger,
    payloads: &mut BTreeMap<CommandId, PayloadRecordV1>,
    served: &mut BTreeSet<CommandId>,
    votes: &mut CommandMap<VoteSet>,
    bindings: &mut BTreeMap<RetryKey, CommandId>,
    command: CommandId,
) -> bool {
    if let Some(key) = ledger.forget(&command) {
        unbind(bindings, key, command);
    }
    served.remove(&command);
    votes.remove(&command);
    match payloads.remove(&command) {
        Some(payload) => {
            unbind(bindings, payload.retry_key, command);
            true
        }
        None => false,
    }
}

/// Drop from the maps both roles have what they keep about the commands
/// `table` has forgotten, in one walk of each.
///
/// A retry of a forgotten command is refused from the table's executed
/// answer, so its binding is not needed for that, and kept it grew with
/// every key ever submitted -- at boot, with every payload row there is
/// (task-d26).
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(ledger).inv(),
        btree_map_inv(old(payloads)),
        btree_set_inv(old(served)),
        btree_map_inv(old(bindings)),
        table.inv(),
    ensures
        final(ledger).inv(),
        btree_map_inv(final(payloads)),
        btree_set_inv(final(served)),
        btree_map_inv(final(bindings)),
        final(ledger)@ == (Ledger {
            swept_at: final(ledger)@.swept_at,
            executed_since: 0,
            sweeps: final(ledger)@.sweeps,
            ..swept(old(ledger)@, table@)
        }),
        final(ledger)@.swept_at == recorded(final(ledger)@.rows).len(),
        final(payloads)@ == unforgotten(table@, old(payloads)@),
        final(served)@ == unforgotten_set(table@, old(served)@),
        final(votes)@ == unforgotten(table@, old(votes)@),
        final(bindings)@ == unforgotten_bindings(table@, old(bindings)@),
))]
pub fn sweep_shared(
    ledger: &mut DurableLedger,
    payloads: &mut BTreeMap<CommandId, PayloadRecordV1>,
    served: &mut BTreeSet<CommandId>,
    votes: &mut CommandMap<VoteSet>,
    bindings: &mut BTreeMap<RetryKey, CommandId>,
    table: &CommandTable,
) {
    sweep_ledger(ledger, table);
    keep_unforgotten(payloads, table);
    keep_unforgotten_set(served, table);
    keep_unforgotten_indexed(votes, table);
    keep_unforgotten_bindings(bindings, table);
    ledger.swept();
}

/// Put `command` in `index` if it `belongs` there, and take it out if not.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(index)),
    ensures
        btree_set_inv(final(index)),
        final(index)@ == noted(old(index)@, command, belongs),
))]
pub fn note(index: &mut BTreeSet<CommandId>, command: CommandId, belongs: bool) {
    if belongs {
        index.insert(command);
    } else {
        index.remove(&command);
    }
}

/// Whether a sweep of every map is due: the ledger has outgrown
/// `threshold` ([`DurableLedger::sweep_due`]), or the table has forgotten
/// the last command the queue let go unforgotten (#221 review).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(ledger).inv(),
        table.inv(),
    ensures
        final(ledger).inv(),
        final(ledger)@ == (Ledger { swept_at: final(ledger)@.swept_at, ..old(ledger)@ }),
        final(ledger)@.swept_at == old(ledger)@.swept_at
            || final(ledger)@.swept_at == old(ledger)@.kept_last(),
        r == sweep_waits(old(ledger)@, table@, threshold),
))]
pub fn sweep_due(ledger: &mut DurableLedger, table: &CommandTable, threshold: usize) -> bool {
    let owed = match ledger.owed_sweep() {
        Some(command) => table.forgotten(command),
        None => false,
    };
    owed || ledger.sweep_due(threshold)
}

/// A command of which something is kept, and what, that executed and is
/// neither queued nor owed to a sweep: what the proofs show there is none
/// of after a step if there was none before (debug checks). `places` is a
/// leader's proposals, a follower's adoptions.
#[cfg(debug_assertions)]
pub fn stray<P>(
    ledger: &DurableLedger,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    served: &BTreeSet<CommandId>,
    votes: &CommandMap<VoteSet>,
    places: &CommandMap<P>,
    bindings: &BTreeMap<RetryKey, CommandId>,
    table: &CommandTable,
) -> Option<(&'static str, CommandId)> {
    let queued = ledger.forget_queued();
    let stray = |c: &&CommandId| {
        table.phase_of(c) == Some(Phase::Executed) && !queued.contains(*c) && !ledger.sweep_owes(c)
    };
    let ledger = ledger.commands_kept().find(stray);
    let payload = payloads.keys().find(stray);
    [
        ("ledger", ledger),
        ("payload", payload),
        ("served payload", served.iter().find(stray)),
        ("votes", votes.keys().find(stray)),
        ("place", places.keys().find(stray)),
        ("binding", bindings.values().find(stray)),
    ]
    .into_iter()
    .find_map(|(what, c)| c.map(|c| (what, *c)))
}

/// A binding that forgetting its command would not find: neither the
/// command's payload nor the ledger names its key (debug checks).
#[cfg(debug_assertions)]
pub fn unfound(
    ledger: &DurableLedger,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    bindings: &BTreeMap<RetryKey, CommandId>,
) -> Option<(RetryKey, CommandId)> {
    bindings
        .iter()
        .find(|(key, c)| {
            ledger.bare_key(c) != Some(*key) && payloads.get(c).is_none_or(|p| p.retry_key != **key)
        })
        .map(|(key, c)| (*key, *c))
}

/// `entries` without those of the commands `table` has forgotten: a
/// report says nothing of them (task-d05).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r@ == entries@.filter(|e: ReportEntry| !table@.is_forgotten(e.command)),
))]
pub fn leave_out_forgotten(entries: Vec<ReportEntry>, table: &CommandTable) -> Vec<ReportEntry> {
    let mut kept = Vec::with_capacity(entries.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            table.inv(),
            iter.seq() == entries@,
            kept@ == entries@.take(iter.index()).filter(
                |e: ReportEntry| !table@.is_forgotten(e.command)),
    ))]
    for entry in entries {
        #[cfg(verus_keep_ghost)]
        proof! {
            let read = entries@.take(iter.index() + 1);
            assert(read.drop_last() =~= entries@.take(iter.index()));
            reveal(Seq::filter);
        }
        if !table.forgotten(&entry.command) {
            kept.push(entry);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entries@.take(entries@.len() as int) =~= entries@);
    }
    kept
}

/// The journal holds the executions through `position` (task-d90): the
/// table may now forget those, in their turn.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(table).inv(),
    ensures
        final(table).inv(),
        final(table)@ == (Table {
            durable: old(table)@.durable_but(past(learner@.executed_through, position)),
            ..old(table)@
        }),
))]
pub fn executions_durable_through(
    table: &mut CommandTable,
    learner: &Learner,
    position: ExecutionPosition,
) {
    let undurable = learner
        .executed_through()
        .get()
        .saturating_sub(position.get());
    table.executions_durable_except(undurable);
}
