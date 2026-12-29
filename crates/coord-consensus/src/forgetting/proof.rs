//! What a machine may drop of a command's history, and when (task-d139;
//! design Section 4.5, S8).
#![allow(missing_docs)]

use coord_core::effect::BarrierId;
pub use coord_types::laws::lemma_push_to_set;
use coord_types::{CommandId, RetryKey};
pub use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
pub use crate::commands::proof::{Table, last_of};
use crate::recovery::proof::names;
pub use crate::recovery::proof::{lemma_increasing, lemma_push_contains, listing};
pub use crate::summary::proof::{Ledger, Rows, passed, recorded};

verus! {

#[verifier::external_type_specification]
pub struct ExPayloadRecordV1(PayloadRecordV1);

pub broadcast group machine_laws {
    laws,
    coord_core::effect::proof::barrier_id::lemma_ordered,
}

pub broadcast group laws {
    crate::summary::proof::laws,
    coord_types::ids::proof::retry_key::lemma_ordered,
}

/// The entries of the commands that `table` has not forgotten.
pub open spec fn unforgotten<V>(table: Table, map: Map<CommandId, V>) -> Map<CommandId, V> {
    map.restrict(map.dom().filter(|c: CommandId| !table.is_forgotten(c)))
}

pub open spec fn unforgotten_set(table: Table, set: Set<CommandId>) -> Set<CommandId> {
    set.filter(|c: CommandId| !table.is_forgotten(c))
}

pub open spec fn unforgotten_bindings(table: Table, bindings: Map<RetryKey, CommandId>) -> Map<
    RetryKey,
    CommandId,
> {
    bindings.restrict(bindings.dom().filter(|key: RetryKey| !table.is_forgotten(bindings[key])))
}

/// The entries of an index by sequence number that name one of `held`.
pub open spec fn naming(index: Set<(u64, CommandId)>, held: Set<CommandId>) -> Set<
    (u64, CommandId),
> {
    index.filter(|named: (u64, CommandId)| held.contains(named.1))
}

pub open spec fn barriers_naming(index: Map<BarrierId, CommandId>, held: Set<CommandId>) -> Map<
    BarrierId,
    CommandId,
> {
    index.restrict(index.dom().filter(|b: BarrierId| held.contains(index[b])))
}

/// `bindings` without `key`, if that is bound to `c`.
pub open spec fn unbound<K>(bindings: Map<K, CommandId>, key: K, c: CommandId) -> Map<
    K,
    CommandId,
> {
    if bindings.contains_key(key) && bindings[key] == c {
        bindings.remove(key)
    } else {
        bindings
    }
}

/// `gone` is the front of the queue, up to the first command not forgotten or
/// to the limit, and every one of it is forgotten. What the queue then holds
/// past `bound` is owed to a sweep.
pub open spec fn taken(
    before: Ledger,
    table: Table,
    gone: Seq<CommandId>,
    after: Ledger,
    limit: usize,
    bound: usize,
) -> bool {
    let left = before.queue.skip(gone.len() as int);
    let over = if left.len() > bound {
        left.len() - bound
    } else {
        0
    };
    &&& gone.len() <= limit
    &&& gone.len() <= before.queue.len()
    &&& gone == before.queue.take(gone.len() as int)
    &&& forall|i: int| 0 <= i < gone.len() ==> table.is_forgotten(#[trigger] gone[i])
    &&& gone.len() < limit && left.len() > 0 ==> !table.is_forgotten(left[0])
    &&& after == Ledger {
        queue: left.skip(over),
        owed: before.owed + left.take(over),
        skipped: after.skipped,
        ..before
    }
}

pub open spec fn swept(ledger: Ledger, table: Table) -> Ledger {
    Ledger {
        rows: unforgotten(table, ledger.rows),
        bare: unforgotten(table, ledger.bare),
        owed: ledger.owed.filter(|c: CommandId| !table.is_forgotten(c)),
        ..ledger
    }
}

/// The table has forgotten the last command the queue let go before it was.
pub open spec fn sweep_owed(ledger: Ledger, table: Table) -> bool {
    match ledger.owed_sweep() {
        Some(c) => table.is_forgotten(c),
        None => false,
    }
}

/// A sweep is due: the table has forgotten the last command the queue let go,
/// or the ledger has outgrown `threshold`.
pub open spec fn sweep_waits(ledger: Ledger, table: Table, threshold: usize) -> bool {
    sweep_owed(ledger, table) || ledger.is_sweep_due(threshold as nat)
}

/// Past how many records a sweep may be due, and how long the queue may be, for
/// a table of `capacity`.
pub open spec fn history_bound(capacity: usize) -> usize {
    if capacity * HISTORY_SWEEP > usize::MAX {
        usize::MAX
    } else {
        (capacity * HISTORY_SWEEP) as usize
    }
}

/// How many commands at the front of `queue`, `limit` at most, are forgotten:
/// those before the first that isn't.
pub open spec fn front_forgotten(queue: Seq<CommandId>, table: Table, limit: nat) -> nat
    decreases limit,
{
    if limit == 0 || queue.len() == 0 || !table.is_forgotten(queue[0]) {
        0
    } else {
        1 + front_forgotten(queue.skip(1), table, (limit - 1) as nat)
    }
}

/// What is left of `queue`, in its order, once the forgotten ones at its front
/// are taken, `limit` at most, and the first of the rest are let go until it is
/// within `bound`.
pub open spec fn queue_left(queue: Seq<CommandId>, table: Table, limit: usize, bound: usize) -> Seq<
    CommandId,
> {
    last_of(queue.skip(front_forgotten(queue, table, limit as nat) as int), bound as nat)
}

/// What is let go of `queue`, from the front of what isn't taken, so that the
/// rest is within `bound`.
pub open spec fn queue_let_go(
    queue: Seq<CommandId>,
    table: Table,
    limit: usize,
    bound: usize,
) -> Seq<CommandId> {
    let left = queue.skip(front_forgotten(queue, table, limit as nat) as int);
    if left.len() > bound {
        left.take(left.len() - bound)
    } else {
        Seq::empty()
    }
}

/// `after` is what `owed` leaves owed to a sweep: all of it, or, where a sweep
/// has run, those the table has not forgotten.
pub open spec fn stays_owed(owed: Seq<CommandId>, table: Table, after: Seq<CommandId>) -> bool {
    after == owed || after == owed.filter(|c: CommandId| !table.is_forgotten(c))
}

pub proof fn lemma_front_forgotten(queue: Seq<CommandId>, table: Table, limit: nat, count: nat)
    requires
        count <= limit,
        count <= queue.len(),
        forall|i: int| 0 <= i < count ==> table.is_forgotten(#[trigger] queue[i]),
        count < limit && count < queue.len() ==> !table.is_forgotten(queue[count as int]),
    ensures
        front_forgotten(queue, table, limit) == count,
    decreases limit,
{
    if count > 0 {
        assert(table.is_forgotten(queue[0]));
        assert forall|i: int| 0 <= i < count - 1 implies table.is_forgotten(
            #[trigger] queue.skip(1)[i],
        ) by {
            assert(queue.skip(1)[i] == queue[i + 1]);
        }
        lemma_front_forgotten(queue.skip(1), table, (limit - 1) as nat, (count - 1) as nat);
    }
}

/// What `taken` leaves of the queue, and what it adds to what is owed.
pub proof fn lemma_queue_left(
    before: Ledger,
    table: Table,
    gone: Seq<CommandId>,
    after: Ledger,
    limit: usize,
    bound: usize,
)
    requires
        taken(before, table, gone, after, limit, bound),
    ensures
        after.queue == queue_left(before.queue, table, limit, bound),
        after.owed == before.owed + queue_let_go(before.queue, table, limit, bound),
{
    let queue = before.queue;
    let left = queue.skip(gone.len() as int);
    assert forall|i: int| 0 <= i < gone.len() implies table.is_forgotten(#[trigger] queue[i]) by {
        assert(gone[i] == queue[i]);
    }
    if left.len() > 0 {
        assert(left[0] == queue[gone.len() as int]);
    }
    lemma_front_forgotten(queue, table, limit as nat, gone.len());
    assert(left.skip(0) =~= left);
    assert(left.take(0) =~= Seq::empty());
}

/// Once those forgotten are swept, the last one owed isn't forgotten.
pub proof fn lemma_none_owed(table: Table, owed: Seq<CommandId>)
    ensures
        owed.filter(|c: CommandId| !table.is_forgotten(c)).len() > 0 ==> !table.is_forgotten(
            owed.filter(|c: CommandId| !table.is_forgotten(c)).last(),
        ),
{
    let p = |c: CommandId| !table.is_forgotten(c);
    let left = owed.filter(p);
    if left.len() > 0 {
        owed.lemma_filter_pred(p, left.len() - 1);
    }
}

/// `after` drops an entry of `before` only if the table has forgotten its
/// command, and changes none.
pub open spec fn keeps<V>(
    table: Table,
    before: Map<CommandId, V>,
    after: Map<CommandId, V>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) ==> before.contains_key(c) && after[c] == before[c]
    &&& forall|c: CommandId| #[trigger]
        before.contains_key(c) ==> after.contains_key(c) || table.is_forgotten(c)
}

pub open spec fn keeps_set(table: Table, before: Set<CommandId>, after: Set<CommandId>) -> bool {
    &&& after.subset_of(before)
    &&& forall|c: CommandId| #[trigger]
        before.contains(c) ==> after.contains(c) || table.is_forgotten(c)
}

pub open spec fn keeps_bindings(
    table: Table,
    before: Map<RetryKey, CommandId>,
    after: Map<RetryKey, CommandId>,
) -> bool {
    &&& forall|key: RetryKey| #[trigger]
        after.contains_key(key) ==> before.contains_key(key) && after[key] == before[key]
    &&& forall|key: RetryKey| #[trigger]
        before.contains_key(key) ==> after.contains_key(key) || table.is_forgotten(before[key])
}

/// The commands that forgetting has still to look at: those in the queue, and
/// those owed to a sweep.
pub open spec fn awaited(ledger: Ledger) -> Set<CommandId> {
    ledger.queue.to_set().union(ledger.owed.to_set())
}

/// Every command in `held` that executed is in `waiting`.
pub open spec fn waits(table: Table, waiting: Set<CommandId>, held: Set<CommandId>) -> bool {
    forall|c: CommandId| #[trigger] held.contains(c) && table.executed(c) ==> waiting.contains(c)
}

/// The key each binding has is the one its command's payload names, or the one
/// noted for a command with no payload.
pub open spec fn bindings_found(
    bindings: Map<RetryKey, CommandId>,
    bare: Map<CommandId, RetryKey>,
    payloads: Map<CommandId, PayloadRecordV1>,
) -> bool {
    forall|key: RetryKey| #[trigger]
        bindings.contains_key(key) ==> {
            let c = bindings[key];
            ||| bare.contains_key(c) && bare[c] == key
            ||| payloads.contains_key(c) && payloads[c].retry_key == key
        }
}

/// `bindings` without those of `c`, found by its payload and by the key noted
/// for it.
pub open spec fn unbound_of(
    bindings: Map<RetryKey, CommandId>,
    bare: Map<CommandId, RetryKey>,
    payloads: Map<CommandId, PayloadRecordV1>,
    c: CommandId,
) -> Map<RetryKey, CommandId> {
    let noted = if bare.contains_key(c) {
        unbound(bindings, bare[c], c)
    } else {
        bindings
    };
    if payloads.contains_key(c) {
        unbound(noted, payloads[c].retry_key, c)
    } else {
        noted
    }
}

/// What passed a test that is `p` is what `p` filters.
pub proof fn lemma_passed<F: Fn(&CommandId) -> bool>(
    before: Seq<CommandId>,
    after: Seq<CommandId>,
    keep: F,
    p: spec_fn(CommandId) -> bool,
)
    requires
        passed(before, after, keep),
        forall|c: CommandId, kept: bool| #[trigger] keep.ensures((&c,), kept) ==> kept == p(c),
    ensures
        after == before.filter(p),
    decreases before.len(),
{
    reveal(Seq::filter);
    if before.len() == 0 {
        assert(after =~= Seq::empty());
    } else if p(before.last()) {
        lemma_passed(before.drop_last(), after.drop_last(), keep, p);
        assert(after =~= after.drop_last().push(after.last()));
    } else {
        lemma_passed(before.drop_last(), after, keep, p);
    }
}

/// `c` is in `index` if it `belongs`, and the rest of the index is as it was.
pub open spec fn noted(index: Set<CommandId>, c: CommandId, belongs: bool) -> Set<CommandId> {
    if belongs {
        index.insert(c)
    } else {
        index.remove(c)
    }
}

pub open spec fn sets_inv(sets: &BTreeMap<CommandId, BTreeSet<CommandId>>) -> bool {
    &&& btree_map_inv(sets)
    &&& forall|c: CommandId| #[trigger] sets@.contains_key(c) ==> btree_set_inv(&sets@[c])
}

pub open spec fn waiters(sets: Map<CommandId, BTreeSet<CommandId>>) -> Map<
    CommandId,
    Set<CommandId>,
> {
    sets.map_values(|on: BTreeSet<CommandId>| on@)
}

/// Of what waits on each command, the part still held, where any is.
pub open spec fn still_waiting(
    waiting: Map<CommandId, Set<CommandId>>,
    held: Set<CommandId>,
) -> Map<CommandId, Set<CommandId>> {
    waiting.map_values(|on: Set<CommandId>| on.intersect(held)).restrict(
        waiting.dom().filter(|c: CommandId| waiting[c].intersect(held).len() > 0),
    )
}

/// The commands of `done` are looked at, and the others as they were.
pub open spec fn waiting_so_far(
    before: Map<CommandId, BTreeSet<CommandId>>,
    now: Map<CommandId, BTreeSet<CommandId>>,
    held: Set<CommandId>,
    done: Set<CommandId>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        now.contains_key(c) ==> before.contains_key(c) && if done.contains(c) {
            now[c]@ == before[c]@.intersect(held) && now[c]@.len() > 0
        } else {
            now[c] == before[c]
        }
    &&& forall|c: CommandId| #[trigger]
        before.contains_key(c) ==> now.contains_key(c) || done.contains(c) && before[c]@.intersect(
            held,
        ).len() == 0
}

pub proof fn lemma_take_one<T>(all: Seq<T>, i: int)
    requires
        0 <= i < all.len(),
    ensures
        all.contains(all[i]),
        all.take(i + 1).to_set() == all.take(i).to_set().insert(all[i]),
        forall|x: T| #[trigger]
            all.take(i + 1).contains(x) <==> all.take(i).contains(x) || x == all[i],
        all.no_duplicates() ==> !all.take(i).contains(all[i]),
{
    assert(all.take(i + 1) =~= all.take(i).push(all[i]));
    lemma_push_contains(all.take(i), all[i]);
    lemma_push_to_set(all.take(i), all[i]);
}

pub proof fn lemma_took_all<T>(all: Seq<T>)
    ensures
        all.take(all.len() as int) == all,
        forall|x: T| #[trigger] all.to_set().contains(x) <==> all.contains(x),
{
    assert(all.take(all.len() as int) =~= all);
}

/// The commands of the first `count` listed.
pub open spec fn read_of<V>(all: Seq<(&CommandId, &V)>, count: int) -> Set<CommandId> {
    names(all.take(count)).to_set()
}

pub proof fn lemma_read_next<V>(map: Map<CommandId, V>, all: Seq<(&CommandId, &V)>, i: int)
    requires
        listing(map, all),
        0 <= i < all.len(),
    ensures
        read_of(all, i + 1) == read_of(all, i).insert(*all[i].0),
        !read_of(all, i).contains(*all[i].0),
        map.contains_key(*all[i].0),
        map[*all[i].0] == *all[i].1,
        read_of(all, i).subset_of(map.dom()),
        read_of(all, 0) == Set::<CommandId>::empty(),
{
    let order = names(all);
    assert(names(all.take(i)) =~= order.take(i));
    assert(names(all.take(i + 1)) =~= order.take(i + 1));
    assert(names(all.take(0)) =~= Seq::empty());
    assert(order[i] == *all[i].0);
    assert(order.no_duplicates()) by {
        lemma_increasing(order);
    }
    lemma_take_one(order, i);
    assert(order.contains(order[i]));
    assert(order.to_set().contains(order[i]));
    assert forall|c: CommandId| #[trigger] read_of(all, i).contains(c) implies map.contains_key(
        c,
    ) by {
        let k = choose|k: int| 0 <= k < i && order.take(i)[k] == c;
        assert(order[k] == c);
        assert(order.to_set().contains(c));
    }
    assert(read_of(all, 0) =~= Set::empty());
}

pub proof fn lemma_read_all<V>(map: Map<CommandId, V>, all: Seq<(&CommandId, &V)>)
    requires
        listing(map, all),
    ensures
        read_of(all, all.len() as int) == map.dom(),
{
    assert(all.take(all.len() as int) =~= all);
}

pub proof fn lemma_read_none<V>(all: Seq<(&CommandId, &V)>)
    ensures
        read_of(all, 0) == Set::<CommandId>::empty(),
{
    assert(names(all.take(0)) =~= Seq::empty());
    assert(read_of(all, 0) =~= Set::empty());
}

/// Without its first, what is left of a list.
pub proof fn lemma_skip_one<T>(all: Seq<T>, i: int)
    requires
        0 <= i < all.len(),
    ensures
        forall|x: T| #[trigger]
            all.skip(i).to_set().contains(x) ==> x == all[i] || all.skip(i + 1).to_set().contains(
                x,
            ),
{
    let left = all.skip(i);
    let rest = all.skip(i + 1);
    assert forall|x: T| #[trigger] left.to_set().contains(x) implies x == all[i]
        || rest.to_set().contains(x) by {
        let k = choose|k: int| 0 <= k < left.len() && left[k] == x;
        if k > 0 {
            assert(rest[k - 1] == x);
        }
    }
}

// ---- What a machine keeps ----
/// What a machine keeps about commands beside the table: `places` is each
/// proposal at a leader, and the order each command was adopted in at a
/// follower.
pub struct HistoryView<P> {
    pub ledger: Ledger,
    pub payloads: Map<CommandId, PayloadRecordV1>,
    pub served: Set<CommandId>,
    pub votes: Map<CommandId, VoteSet>,
    pub places: Map<CommandId, P>,
    pub bindings: Map<RetryKey, CommandId>,
}

impl<P> HistoryView<P> {
    /// Nothing about `c` is left, and everything about every other command.
    pub open spec fn forget(self, c: CommandId) -> HistoryView<P> {
        HistoryView {
            ledger: self.ledger.forget(c),
            payloads: self.payloads.remove(c),
            served: self.served.remove(c),
            votes: self.votes.remove(c),
            places: self.places.remove(c),
            bindings: unbound_of(self.bindings, self.ledger.bare, self.payloads, c),
        }
    }

    /// Nothing is left about any command that `table` has forgotten, and
    /// everything about every other.
    pub open spec fn sweeps_to(self, table: Table, after: HistoryView<P>) -> bool {
        after == HistoryView {
            ledger: Ledger {
                swept_at: recorded(after.ledger.rows).len(),
                executed_since: 0,
                sweeps: after.ledger.sweeps,
                ..swept(self.ledger, table)
            },
            payloads: unforgotten(table, self.payloads),
            served: unforgotten_set(table, self.served),
            votes: unforgotten(table, self.votes),
            places: unforgotten(table, self.places),
            bindings: unforgotten_bindings(table, self.bindings),
        }
    }

    /// Whatever `after` lacks is about a command that `table` has forgotten,
    /// and no batch in flight is touched.
    #[verifier::opaque]
    pub open spec fn keeps_unforgotten(self, table: Table, after: HistoryView<P>) -> bool {
        &&& keeps(table, self.ledger.rows, after.ledger.rows)
        &&& keeps(table, self.ledger.bare, after.ledger.bare)
        &&& after.ledger.staged == self.ledger.staged
        &&& after.ledger.removals == self.ledger.removals
        &&& keeps(table, self.payloads, after.payloads)
        &&& keeps_set(table, self.served, after.served)
        &&& keeps(table, self.votes, after.votes)
        &&& keeps(table, self.places, after.places)
        &&& keeps_bindings(table, self.bindings, after.bindings)
    }

    /// Everything kept about a command that executed is of one in `waiting`,
    /// which forgetting has still to look at.
    #[verifier::opaque]
    pub open spec fn waits(self, table: Table, waiting: Set<CommandId>) -> bool {
        &&& waits(table, waiting, self.ledger.rows.dom())
        &&& waits(table, waiting, self.ledger.bare.dom())
        &&& waits(table, waiting, self.payloads.dom())
        &&& waits(table, waiting, self.served)
        &&& waits(table, waiting, self.votes.dom())
        &&& waits(table, waiting, self.places.dom())
        &&& bindings_found(self.bindings, self.ledger.bare, self.payloads)
    }

    /// What is kept about commands that executed is bounded: each is in the
    /// queue, or owed to a sweep, until it is forgotten and dropped.
    pub open spec fn bounded(self, table: Table) -> bool {
        self.waits(table, awaited(self.ledger))
    }

    /// Nothing is kept about a command that the table has forgotten.
    #[verifier::opaque]
    pub open spec fn none_forgotten(self, table: Table) -> bool {
        &&& self.ledger.rows == unforgotten(table, self.ledger.rows)
        &&& self.ledger.bare == unforgotten(table, self.ledger.bare)
        &&& self.payloads == unforgotten(table, self.payloads)
        &&& self.served == unforgotten_set(table, self.served)
        &&& self.votes == unforgotten(table, self.votes)
        &&& self.places == unforgotten(table, self.places)
        &&& self.bindings == unforgotten_bindings(table, self.bindings)
    }

    /// Every command that executed and isn't forgotten yet is in the queue, or
    /// owed to a sweep.
    pub open spec fn awaits_executed(self, table: Table) -> bool {
        forall|c: CommandId| #[trigger]
            table.executed(c) && !table.is_forgotten(c) ==> awaited(self.ledger).contains(c)
    }

    pub proof fn lemma_none_forgotten(self, table: Table, after: HistoryView<P>)
        requires
            self.sweeps_to(table, after),
        ensures
            after.none_forgotten(table),
    {
        reveal(HistoryView::none_forgotten);
        assert(after.ledger.rows =~= unforgotten(table, after.ledger.rows));
        assert(after.ledger.bare =~= unforgotten(table, after.ledger.bare));
        assert(after.payloads =~= unforgotten(table, after.payloads));
        assert(after.served =~= unforgotten_set(table, after.served));
        assert(after.votes =~= unforgotten(table, after.votes));
        assert(after.places =~= unforgotten(table, after.places));
        assert(after.bindings =~= unforgotten_bindings(table, after.bindings));
    }

    /// So what is kept is bounded.
    pub proof fn lemma_bounded(self, table: Table)
        requires
            self.none_forgotten(table),
            self.awaits_executed(table),
            bindings_found(self.bindings, self.ledger.bare, self.payloads),
        ensures
            self.bounded(table),
    {
        reveal(HistoryView::none_forgotten);
        reveal(HistoryView::waits);
    }

    pub proof fn lemma_forget(self, table: Table, c: CommandId, waiting: Set<CommandId>)
        requires
            table.is_forgotten(c),
        ensures
            self.keeps_unforgotten(table, self.forget(c)),
            self.waits(table, waiting) ==> self.forget(c).waits(table, waiting.remove(c)),
    {
        reveal(HistoryView::keeps_unforgotten);
        reveal(HistoryView::waits);
    }

    pub proof fn lemma_sweep(self, table: Table, after: HistoryView<P>)
        requires
            self.sweeps_to(table, after),
        ensures
            self.keeps_unforgotten(table, after),
            self.bounded(table) ==> after.bounded(table),
    {
        reveal(HistoryView::keeps_unforgotten);
        reveal(HistoryView::waits);
        let p = |c: CommandId| !table.is_forgotten(c);
        assert forall|c: CommandId| #[trigger]
            awaited(self.ledger).contains(c) && !table.is_forgotten(c) implies awaited(
            after.ledger,
        ).contains(c) by {
            if self.ledger.owed.contains(c) {
                let i = choose|i: int| 0 <= i < self.ledger.owed.len() && self.ledger.owed[i] == c;
                self.ledger.owed.lemma_filter_contains(p, i);
            }
        }
    }

    pub proof fn lemma_keeps_all(self, table: Table, after: HistoryView<P>)
        requires
            after == (HistoryView { ledger: after.ledger, ..self }),
            after.ledger.rows == self.ledger.rows,
            after.ledger.bare == self.ledger.bare,
            after.ledger.staged == self.ledger.staged,
            after.ledger.removals == self.ledger.removals,
        ensures
            self.keeps_unforgotten(table, after),
            forall|waiting: Set<CommandId>| #[trigger]
                self.waits(table, waiting) ==> after.waits(table, waiting),
    {
        reveal(HistoryView::keeps_unforgotten);
        reveal(HistoryView::waits);
    }

    pub proof fn lemma_keeps_on(self, table: Table, then: HistoryView<P>, after: HistoryView<P>)
        requires
            self.keeps_unforgotten(table, then),
            then.keeps_unforgotten(table, after),
        ensures
            self.keeps_unforgotten(table, after),
    {
        reveal(HistoryView::keeps_unforgotten);
    }

    pub proof fn lemma_waits_more(self, table: Table, some: Set<CommandId>, more: Set<CommandId>)
        requires
            self.waits(table, some),
            some.subset_of(more),
        ensures
            self.waits(table, more),
    {
        reveal(HistoryView::waits);
    }
}

/// Every command that waited before some were taken from the queue waits after,
/// or was taken.
pub proof fn lemma_taken_waits(
    before: Ledger,
    table: Table,
    gone: Seq<CommandId>,
    after: Ledger,
    limit: usize,
    bound: usize,
)
    requires
        taken(before, table, gone, after, limit, bound),
    ensures
        awaited(before).subset_of(awaited(after).union(gone.to_set())),
{
    let queue = before.queue;
    let left = queue.skip(gone.len() as int);
    let over = left.len() - after.queue.len();
    assert forall|c: CommandId| #[trigger] awaited(before).contains(c) implies awaited(after).union(
        gone.to_set(),
    ).contains(c) by {
        if before.owed.contains(c) {
            let i = choose|i: int| 0 <= i < before.owed.len() && before.owed[i] == c;
            assert(after.owed[i] == c);
        } else {
            let i = choose|i: int| 0 <= i < before.queue.len() && before.queue[i] == c;
            assert(queue[i] == c);
            if i < gone.len() {
                assert(gone[i] == c);
            } else if i < gone.len() + over {
                assert(after.owed[before.owed.len() + i - gone.len()] == c);
            } else {
                assert(after.queue[i - gone.len() - over] == c);
            }
        }
    }
}

impl<P> HistoryView<P> {
    /// Between this and `after`, history was dropped of forgotten commands
    /// alone, no batch in flight was touched, and what is kept of executed
    /// commands is bounded if it was.
    #[verifier::opaque]
    pub open spec fn only_forgets(self, table: Table, after: HistoryView<P>) -> bool {
        &&& self.keeps_unforgotten(table, after)
        &&& self.bounded(table) ==> after.bounded(table)
    }

    pub proof fn lemma_forgets_on(self, table: Table, then: HistoryView<P>, after: HistoryView<P>)
        requires
            self.only_forgets(table, then),
            then.only_forgets(table, after),
        ensures
            self.only_forgets(table, after),
    {
        reveal(HistoryView::only_forgets);
        self.lemma_keeps_on(table, then, after);
    }

    /// `c` executed since, and nothing else did. History was dropped as
    /// `only_forgets` says, and what is kept of executed commands is bounded
    /// if it was but for `c`.
    #[verifier::opaque]
    pub open spec fn forgets_after(
        self,
        table: Table,
        c: CommandId,
        after: HistoryView<P>,
    ) -> bool {
        &&& self.keeps_unforgotten(table, after)
        &&& self.waits(table, awaited(self.ledger).insert(c)) ==> after.bounded(table)
    }

    /// `c` executed and is queued.
    pub proof fn lemma_executed(
        self,
        table: Table,
        c: CommandId,
        counted: HistoryView<P>,
        after: HistoryView<P>,
    )
        requires
            counted == (HistoryView { ledger: counted.ledger, ..self }),
            counted.ledger == self.ledger.execute(c),
            counted.only_forgets(table, after),
        ensures
            self.forgets_after(table, c, after),
    {
        reveal(HistoryView::only_forgets);
        reveal(HistoryView::forgets_after);
        self.lemma_keeps_all(table, counted);
        self.lemma_keeps_on(table, counted, after);
        lemma_push_to_set(self.ledger.queue, c);
        assert(awaited(counted.ledger) =~= awaited(self.ledger).insert(c));
    }

    /// The ledger counts something, or queues one command more.
    pub proof fn lemma_counted(self, table: Table, after: HistoryView<P>)
        requires
            after == (HistoryView { ledger: after.ledger, ..self }),
            self.ledger.counts_to(after.ledger),
        ensures
            self.only_forgets(table, after),
    {
        reveal(HistoryView::only_forgets);
        self.lemma_keeps_all(table, after);
        if after.ledger.queue != self.ledger.queue {
            let c = choose|c: CommandId| after.ledger.queue == #[trigger] self.ledger.queue.push(c);
            lemma_push_to_set(self.ledger.queue, c);
        }
        if self.bounded(table) {
            after.lemma_waits_more(table, awaited(self.ledger), awaited(after.ledger));
        }
    }

    pub proof fn lemma_swept(self, table: Table, after: HistoryView<P>)
        requires
            self.sweeps_to(table, after),
        ensures
            self.only_forgets(table, after),
    {
        reveal(HistoryView::only_forgets);
        self.lemma_sweep(table, after);
    }

    /// The first `i` of the commands `gone` from the queue are forgotten, and
    /// the rest are still to be.
    #[verifier::opaque]
    pub open spec fn forgetting(
        self,
        table: Table,
        after: HistoryView<P>,
        gone: Seq<CommandId>,
        i: int,
    ) -> bool {
        &&& forall|j: int| 0 <= j < gone.len() ==> table.is_forgotten(#[trigger] gone[j])
        &&& self.keeps_unforgotten(table, after)
        &&& self.bounded(table) ==> after.waits(
            table,
            awaited(after.ledger).union(gone.skip(i).to_set()),
        )
    }

    /// Some forgotten commands are taken from the queue.
    pub proof fn lemma_taken(
        self,
        table: Table,
        after: HistoryView<P>,
        gone: Seq<CommandId>,
        limit: usize,
        bound: usize,
    )
        requires
            after == (HistoryView { ledger: after.ledger, ..self }),
            taken(self.ledger, table, gone, after.ledger, limit, bound),
        ensures
            self.forgetting(table, after, gone, 0),
    {
        reveal(HistoryView::forgetting);
        self.lemma_keeps_all(table, after);
        lemma_taken_waits(self.ledger, table, gone, after.ledger, limit, bound);
        assert(gone.skip(0) =~= gone);
        if self.bounded(table) {
            after.lemma_waits_more(
                table,
                awaited(self.ledger),
                awaited(after.ledger).union(gone.to_set()),
            );
        }
    }

    /// The `i`th of the commands taken is forgotten in turn.
    pub proof fn lemma_forget_next(
        self,
        table: Table,
        before: HistoryView<P>,
        gone: Seq<CommandId>,
        i: int,
    )
        requires
            0 <= i < gone.len(),
            self.forgetting(table, before, gone, i),
        ensures
            self.forgetting(table, before.forget(gone[i]), gone, i + 1),
    {
        reveal(HistoryView::forgetting);
        let c = gone[i];
        let waiting = awaited(before.ledger).union(gone.skip(i).to_set());
        before.lemma_forget(table, c, waiting);
        self.lemma_keeps_on(table, before, before.forget(c));
        lemma_skip_one(gone, i);
        if before.waits(table, waiting) {
            before.forget(c).lemma_waits_more(
                table,
                waiting.remove(c),
                awaited(before.ledger).union(gone.skip(i + 1).to_set()),
            );
        }
    }

    /// Every command taken is forgotten.
    pub proof fn lemma_forgot_all(self, table: Table, after: HistoryView<P>, gone: Seq<CommandId>)
        requires
            self.forgetting(table, after, gone, gone.len() as int),
        ensures
            self.only_forgets(table, after),
    {
        reveal(HistoryView::forgetting);
        reveal(HistoryView::only_forgets);
        assert(gone.skip(gone.len() as int) =~= Seq::empty());
        assert(awaited(after.ledger).union(gone.skip(gone.len() as int).to_set()) =~= awaited(
            after.ledger,
        ));
    }
}

/// How many of the executions are past `position`.
pub open spec fn past(executed_through: ExecutionPosition, position: ExecutionPosition) -> u64 {
    if executed_through@ > position@ {
        (executed_through@ - position@) as u64
    } else {
        0
    }
}

} // verus!
