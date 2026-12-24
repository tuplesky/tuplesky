//! What a follower rebuilds from its rows is what they say (task-d139; design
//! Section 5.2).
#![allow(missing_docs)]

use coord_types::{CommandId, RetryKey};
use vstd::prelude::*;

pub use super::super::history::proof::*;
use super::*;
pub use crate::commands::proof::{is_placeholder, restoring, retiring, same_paths};
pub use crate::recovery::proof::{lemma_increasing, lemma_listing, listing, names};
pub use crate::summary::proof::Ledger;

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

pub type Payloads = Map<CommandId, PayloadRecordV1>;

pub type Entries = Map<CommandId, SyncEntry>;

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

// ---- The bindings ----
/// How far along `c` is: nothing of it, or its phase.
pub open spec fn reached(table: Table, c: CommandId) -> u8 {
    match table.phase_of(c) {
        None => 0,
        Some(phase) => (rank(phase) + 1) as u8,
    }
}

pub open spec fn asked(only: Option<&BTreeSet<RetryKey>>) -> spec_fn(RetryKey) -> bool {
    |key: RetryKey|
        match only {
            Some(only) => only@.contains(key),
            None => true,
        }
}

/// `c` has a payload of `read` under `key`, and is further along than every
/// other that has one.
pub open spec fn furthest_alone(
    table: Table,
    payloads: Payloads,
    read: Set<CommandId>,
    key: RetryKey,
    c: CommandId,
) -> bool {
    &&& read.contains(c)
    &&& payloads[c].retry_key == key
    &&& forall|d: CommandId| #[trigger]
        read.contains(d) && payloads[d].retry_key == key && d != c ==> reached(table, d) < reached(
            table,
            c,
        )
}

/// Each key that `asks` asks for is bound to the command with a payload under
/// it that is furthest along, if that is one command.
pub open spec fn binds_furthest(
    table: Table,
    payloads: Payloads,
    asks: spec_fn(RetryKey) -> bool,
    bindings: Map<RetryKey, CommandId>,
) -> bool {
    binds_of(table, payloads, payloads.dom(), asks, bindings)
}

pub open spec fn binds_of(
    table: Table,
    payloads: Payloads,
    read: Set<CommandId>,
    asks: spec_fn(RetryKey) -> bool,
    bindings: Map<RetryKey, CommandId>,
) -> bool {
    &&& forall|key: RetryKey| #[trigger]
        bindings.contains_key(key) ==> asks(key) && furthest_alone(
            table,
            payloads,
            read,
            key,
            bindings[key],
        )
    &&& forall|key: RetryKey, c: CommandId|
        asks(key) && #[trigger] furthest_alone(table, payloads, read, key, c)
            ==> bindings.contains_key(key)
}

/// `furthest` is how far the furthest command read under each key is.
pub open spec fn furthest_of(
    table: Table,
    payloads: Payloads,
    read: Set<CommandId>,
    asks: spec_fn(RetryKey) -> bool,
    furthest: Map<RetryKey, u8>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        read.contains(c) && asks(payloads[c].retry_key) ==> furthest.contains_key(
            payloads[c].retry_key,
        ) && reached(table, c) <= furthest[payloads[c].retry_key]
    &&& forall|key: RetryKey| #[trigger]
        furthest.contains_key(key) ==> exists|c: CommandId| #[trigger]
            read.contains(c) && payloads[c].retry_key == key && reached(table, c) == furthest[key]
}

#[verifier::opaque]
pub open spec fn binds_so_far(
    table: Table,
    payloads: Payloads,
    read: Set<CommandId>,
    asks: spec_fn(RetryKey) -> bool,
    furthest: Map<RetryKey, u8>,
    bindings: Map<RetryKey, CommandId>,
) -> bool {
    &&& furthest_of(table, payloads, read, asks, furthest)
    &&& binds_of(table, payloads, read, asks, bindings)
}

pub proof fn lemma_no_payload_read(
    table: Table,
    payloads: Payloads,
    asks: spec_fn(RetryKey) -> bool,
)
    ensures
        binds_so_far(table, payloads, Set::empty(), asks, Map::empty(), Map::empty()),
{
    reveal(binds_so_far);
}

/// One payload more is read, of a command `here` far along, under `key`.
pub open spec fn binds_next(
    before: (Map<RetryKey, u8>, Map<RetryKey, CommandId>),
    asked: bool,
    key: RetryKey,
    here: u8,
    c: CommandId,
) -> (Map<RetryKey, u8>, Map<RetryKey, CommandId>) {
    let (furthest, bindings) = before;
    if !asked || furthest.contains_key(key) && furthest[key] > here {
        before
    } else if furthest.contains_key(key) && furthest[key] == here {
        (furthest, bindings.remove(key))
    } else {
        (furthest.insert(key, here), bindings.insert(key, c))
    }
}

pub proof fn lemma_payload_read(
    table: Table,
    payloads: Payloads,
    read: Set<CommandId>,
    c: CommandId,
    asks: spec_fn(RetryKey) -> bool,
    furthest: Map<RetryKey, u8>,
    bindings: Map<RetryKey, CommandId>,
)
    requires
        !read.contains(c),
        binds_so_far(table, payloads, read, asks, furthest, bindings),
    ensures
        ({
            let key = payloads[c].retry_key;
            let next = binds_next((furthest, bindings), asks(key), key, reached(table, c), c);
            binds_so_far(table, payloads, read.insert(c), asks, next.0, next.1)
        }),
{
    reveal(binds_so_far);
    let key = payloads[c].retry_key;
    let here = reached(table, c);
    let (next, bound) = binds_next((furthest, bindings), asks(key), key, here, c);
    let more = read.insert(c);
    assert forall|k: RetryKey| #[trigger] next.contains_key(k) implies exists|d: CommandId|
     #[trigger]
        more.contains(d) && payloads[d].retry_key == k && reached(table, d) == next[k] by {
        if k == key && next[k] == here && asks(key) {
            assert(more.contains(c));
        } else {
            let d = choose|d: CommandId| #[trigger]
                read.contains(d) && payloads[d].retry_key == k && reached(table, d) == furthest[k];
            assert(more.contains(d));
        }
    }
    assert forall|k: RetryKey| #[trigger] bound.contains_key(k) implies asks(k) && furthest_alone(
        table,
        payloads,
        more,
        k,
        bound[k],
    ) by {
        if k == key && bound[k] == c {
            assert forall|d: CommandId| #[trigger]
                more.contains(d) && payloads[d].retry_key == k && d != c implies reached(table, d)
                < here by {
                assert(read.contains(d));
            }
        } else {
            assert(furthest_alone(table, payloads, read, k, bindings[k]));
            if k == key {
                assert(read.contains(bindings[k]));
                let d = choose|d: CommandId| #[trigger]
                    read.contains(d) && payloads[d].retry_key == k && reached(table, d)
                        == furthest[k];
                assert(reached(table, d) <= reached(table, bindings[k]));
            }
        }
    }
    assert forall|k: RetryKey, d: CommandId|
        asks(k) && #[trigger] furthest_alone(
            table,
            payloads,
            more,
            k,
            d,
        ) implies bound.contains_key(k) by {
        if d != c {
            assert(read.contains(d));
            assert forall|e: CommandId| #[trigger]
                read.contains(e) && payloads[e].retry_key == k && e != d implies reached(table, e)
                < reached(table, d) by {
                assert(more.contains(e));
            }
            assert(furthest_alone(table, payloads, read, k, d));
            if k == key {
                assert(more.contains(c));
                assert(here < reached(table, d));
            }
        } else if furthest.contains_key(key) && furthest[key] >= here {
            let e = choose|e: CommandId| #[trigger]
                read.contains(e) && payloads[e].retry_key == k && reached(table, e) == furthest[k];
            assert(more.contains(e));
        }
    }
}

// ---- What is kept of each command ----
impl History {
    /// This is what the rows say, for the commands that `table` was restored
    /// with.
    pub(in crate::follower) open spec fn is_restored(
        self,
        ledger: Ledger,
        payloads: Payloads,
        table: Table,
    ) -> bool {
        &&& self.waits_on_nothing()
        &&& self.ledger@ == ledger
        &&& self.payloads@ == payloads
        &&& self.served_payloads@ == payloads.dom()
        &&& self.adopted@ == (Adopted { held: accepted_adoptions(table), ready: Set::empty() })
        &&& binds_furthest(table, payloads, asked(None), self.bindings@)
        &&& forall|c: CommandId| #[trigger]
            self.adopted_lacking@.contains(c) <==> self.adopted_lacks(table, c)
    }
}

// ---- The selection to resume ----
pub open spec fn same_entry(entry: SyncEntry, copy: SyncEntry) -> bool {
    &&& copy.command == entry.command
    &&& copy.phase == entry.phase
    &&& copy.deps@ == entry.deps@
    &&& copy.path == entry.path
    &&& same_paths(entry.paths@, copy.paths@)
    &&& copy.seqnum == entry.seqnum
    &&& copy.admission == entry.admission
}

/// `facts` is the admission of each entry of `read` that names one.
pub open spec fn facts_named(
    entries: Entries,
    read: Set<CommandId>,
    facts: Map<CommandId, Digest32>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        facts.contains_key(c) <==> read.contains(c) && entries[c].admission is Some
    &&& forall|c: CommandId| #[trigger]
        facts.contains_key(c) ==> entries[c].admission == Some(facts[c])
}

/// Each command of `named` that `before` knew nothing of has a placeholder.
pub open spec fn expects(before: Table, after: Table, named: Set<CommandId>) -> bool {
    &&& after == Table { records: after.records, ..before }
    &&& forall|c: CommandId| #[trigger]
        before.records.contains_key(c) ==> after.records.contains_key(c) && after.records[c]
            == before.records[c]
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) ==> before.records.contains_key(c) || named.contains(c)
            && !before.history.contains(c) && is_placeholder(after.records[c])
    &&& forall|c: CommandId| #[trigger]
        named.contains(c) ==> after.records.contains_key(c) || before.history.contains(c)
}

/// `pending` is each entry of `read` whose command is short of COMMIT.
pub open spec fn still_to_install(
    table: Table,
    entries: Entries,
    read: Set<CommandId>,
    pending: Entries,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        pending.contains_key(c) <==> read.contains(c) && !table.has_reached(c, Phase::Commit)
    &&& forall|c: CommandId| #[trigger]
        pending.contains_key(c) ==> same_entry(entries[c], pending[c])
}

/// Of the entries `before`, those whose command is short of COMMIT.
pub open spec fn undecided_entries(table: Table, before: Entries, after: Entries) -> bool {
    after == before.restrict(
        before.dom().filter(|c: CommandId| !table.has_reached(c, Phase::Commit)),
    )
}

// ---- The executions ----
/// The commands of `executed` are the executions, in that order.
pub open spec fn in_that_order(order: Map<CommandId, u64>, executed: Seq<CommandId>) -> bool {
    &&& order.dom() == executed.to_set()
    &&& order.len() == executed.len()
    &&& forall|i: int| 0 <= i < executed.len() ==> order[#[trigger] executed[i]] == i
}

/// The last command executed, once those of `done` are.
pub open spec fn last_after(before: Table, done: Seq<CommandId>) -> Option<CommandId> {
    if done.len() == 0 {
        before.last
    } else {
        Some(done.last())
    }
}

/// `c`, which executed, was decided as nothing: its record says so, or, if
/// only its identity was read, the history does.
pub open spec fn executed_nothing(before: Table, c: CommandId) -> bool {
    if before.initialized(c) {
        before.records[c].payload == Some(NOTHING_ADMISSION)
    } else {
        before.nothings.contains(c)
    }
}

/// The commands of `done` are marked executed: one that was initialized keeps
/// its record, and one that wasn't is history.
pub open spec fn executes(before: Table, after: Table, done: Seq<CommandId>) -> bool {
    &&& after == Table {
        records: after.records,
        history: after.history,
        order: after.order,
        last: last_after(before, done),
        ..before
    }
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) <==> before.records.contains_key(c) && (!done.contains(c)
            || before.records[c].payload is Some)
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) ==> after.records[c] == if done.contains(c) {
            CommandRecord { phase: Phase::Executed, ..before.records[c] }
        } else {
            before.records[c]
        }
    &&& forall|c: CommandId| #[trigger]
        after.history.contains(c) <==> before.history.contains(c) || done.contains(c)
            && !before.initialized(c)
    &&& after.order.dom() == before.order.dom().union(done.to_set())
    &&& before.order == Map::<CommandId, u64>::empty() && done.no_duplicates() ==> in_that_order(
        after.order,
        done,
    )
}

pub proof fn lemma_executes_none(table: Table)
    ensures
        executes(table, table, Seq::empty()),
{
    assert(Seq::<CommandId>::empty().to_set() =~= Set::empty());
    assert(table.order.dom() =~= table.order.dom().union(Seq::<CommandId>::empty().to_set()));
}

pub proof fn lemma_executes_next(
    first: Table,
    before: Table,
    after: Table,
    executed: Seq<CommandId>,
    i: int,
)
    requires
        0 <= i < executed.len(),
        executed.len() <= u64::MAX,
        first.is_sound(),
        executes(first, before, executed.take(i)),
        restoring(before, after, executed[i]),
    ensures
        executes(first, after, executed.take(i + 1)),
{
    let c = executed[i];
    let done = executed.take(i);
    let next = executed.take(i + 1);
    lemma_take_one(executed, i);
    assert(next =~= done.push(c));
    lemma_push_to_set(done, c);
    assert(next[i] == c);
    assert forall|d: CommandId| #[trigger] next.contains(d) <==> done.contains(d) || d == c by {}
    assert(before.initialized(c) == first.initialized(c)) by {
        assert(before.records.contains_key(c) <==> first.records.contains_key(c) && (!done.contains(
            c,
        ) || first.records[c].payload is Some));
    }
    assert(next.last() == c);
    assert(after.order.dom() =~= first.order.dom().union(next.to_set()));
    if first.order == Map::<CommandId, u64>::empty() && next.no_duplicates() {
        assert(done.no_duplicates()) by {
            assert forall|a: int, b: int| 0 <= a < b < done.len() implies done[a] != done[b] by {
                assert(next[a] != next[b]);
            }
        }
        assert(!done.contains(c)) by {
            if done.contains(c) {
                let k = choose|k: int| 0 <= k < done.len() && done[k] == c;
                assert(next[k] == next[i]);
            }
        }
        assert(!done.to_set().contains(c));
        assert forall|k: int| 0 <= k < next.len() implies after.order[#[trigger] next[k]] == k by {
            if k < i {
                assert(done[k] == next[k]);
            }
        }
        assert(after.order.dom() =~= next.to_set());
    }
}

/// None of the commands of `done` has a record left, and every other is as it
/// was.
pub open spec fn retires(before: Table, after: Table, done: Seq<CommandId>) -> bool {
    forall|c: CommandId| #[trigger]
        after.records.contains_key(c) <==> before.records.contains_key(c) && !done.contains(c)
}

/// Each command of `executed` is history, and executed in that order, the last
/// of them last. One decided as nothing still reads so. Every other is as it
/// was, and so is what the next command on each key depends on.
pub open spec fn executions_restored(
    before: Table,
    after: Table,
    executed: Seq<CommandId>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) <==> before.records.contains_key(c) && !executed.contains(c)
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) ==> after.records[c] == before.records[c]
    &&& forall|c: CommandId| #[trigger]
        after.history.contains(c) <==> before.history.contains(c) || executed.contains(c)
    &&& forall|c: CommandId| #[trigger]
        after.decided_nothing(c) <==> if executed.contains(c) {
            executed_nothing(before, c)
        } else {
            before.decided_nothing(c)
        }
    &&& after.last == last_after(before, executed)
    &&& after.keys.dom() == before.keys.dom()
    &&& forall|key: Seq<u8>| #[trigger] after.tails(key) == before.tails(key)
    &&& after.capacity == before.capacity
    &&& after.durable == before.durable
    &&& after.order.dom() == before.order.dom().union(executed.to_set())
    &&& before.order == Map::<CommandId, u64>::empty() && executed.no_duplicates()
        ==> in_that_order(after.order, executed)
}

pub proof fn lemma_executions_restored(
    before: Table,
    marked: Table,
    after: Table,
    executed: Seq<CommandId>,
)
    requires
        before.is_sound(),
        executes(before, marked, executed),
        retiring(marked, after),
        retires(marked, after, executed),
    ensures
        executions_restored(before, after, executed),
        after.is_sound() ==> forall|c: CommandId| #[trigger]
            after.executed(c) <==> before.executed(c) || executed.contains(c),
{
    assert forall|key: Seq<u8>| #[trigger] after.tails(key) == before.tails(key) by {
        assert(after.tails(key) == marked.tails(key));
    }
    assert forall|c: CommandId| #[trigger]
        after.decided_nothing(c) <==> if executed.contains(c) {
            executed_nothing(before, c)
        } else {
            before.decided_nothing(c)
        } by {
        assert(after.decided_nothing(c) == marked.decided_nothing(c));
        assert(marked.records.contains_key(c) <==> before.records.contains_key(c) && (
        !executed.contains(c) || before.records[c].payload is Some));
    }
    assert forall|c: CommandId| #[trigger]
        after.executed(c) <==> before.executed(c) || executed.contains(c) by {
        assert(after.phase_of(c) == marked.phase_of(c));
    }
}

/// A restart forgets a command only if at least a capacity of others executed
/// after it, all of them durably, as before the restart (S8). The premises: the
/// table comes from the rows, so nothing is history or placed yet; each command
/// is executed once; and every row at EXECUTED is of one of them.
pub proof fn theorem_restart_forgets_only_past(
    before: Table,
    after: Table,
    executed: Seq<CommandId>,
    c: CommandId,
) -> (i: int)
    requires
        executions_restored(before, after, executed),
        before.history == Set::<CommandId>::empty(),
        before.order == Map::<CommandId, u64>::empty(),
        before.durable is None,
        executed.no_duplicates(),
        forall|d: CommandId| #[trigger] before.executed(d) ==> executed.contains(d),
        after.capacity is Some,
        after.is_forgotten(c),
    ensures
        0 <= i < executed.len(),
        executed[i] == c,
        executed.len() - i > after.capacity->0,
{
    assert(executed.contains(c));
    let i = choose|i: int| 0 <= i < executed.len() && executed[i] == c;
    assert(executed.to_set().contains(c));
    assert(after.order.contains_key(c));
    i
}

/// What was adopted, as it was, and each other command of `done` whose record
/// was read, as durable and past every sequence number.
pub open spec fn adopts(before: Map<CommandId, Adoption>, was: Table, done: Seq<CommandId>) -> Map<
    CommandId,
    Adoption,
> {
    Map::new(
        before.dom().union(done.to_set().filter(|c: CommandId| was.initialized(c))),
        |c: CommandId|
            if before.contains_key(c) {
                before[c]
            } else {
                restored()
            },
    )
}

/// The commands of `nothings` that are history were decided as nothing.
pub open spec fn nothings_noted(before: Table, nothings: Seq<CommandId>) -> Table {
    Table {
        nothings: before.nothings.union(
            nothings.to_set().filter(|c: CommandId| before.history.contains(c)),
        ),
        ..before
    }
}

pub proof fn lemma_nothings_none(table: Table, nothings: Seq<CommandId>)
    ensures
        nothings_noted(table, nothings.take(0)) == table,
{
    assert(nothings.take(0) =~= Seq::empty());
    assert(Seq::<CommandId>::empty().to_set() =~= Set::empty());
    assert(nothings_noted(table, nothings.take(0)).nothings =~= table.nothings);
}

impl History {
    /// This is what `before` was, once the commands of `executed` are the
    /// executions and what the table then forgets is dropped.
    pub(in crate::follower) open spec fn restores_executions(
        self,
        before: History,
        was: Table,
        waiting: Waiting,
        executed: Seq<CommandId>,
    ) -> bool {
        let table = waiting.table@;
        let kept = |c: CommandId| !table.is_forgotten(c);
        let adopted = HistoryView {
            places: adopts(before.adopted@.held, was, executed),
            ..before@
        };
        // Nothing is left of what is forgotten, and all of the rest.
        &&& adopted.sweeps_to(
            table,
            HistoryView { ledger: Ledger { queue: before.ledger@.queue, ..self.ledger@ }, ..self@ },
        )
        // The next executions forget the rest in turn.
        &&& self.ledger@.queue == before.ledger@.queue + executed.filter(kept)
        &&& self@.none_forgotten(table)
        &&& (forall|c: CommandId| #[trigger] was.executed(c) ==> executed.contains(c))
            ==> self@.awaits_executed(table)
        &&& before.sweeps_indexes(waiting, self)
    }
}

pub(in crate::follower) proof fn lemma_executions_queued(
    before: History,
    adopted: History,
    swept: History,
    after: History,
    was: Table,
    waiting: Waiting,
    executed: Seq<CommandId>,
)
    requires
        adopted == (History { adopted: adopted.adopted, ..before }),
        adopted.swept_to(waiting, swept),
        after == (History { ledger: after.ledger, ..swept }),
        after.ledger@ == (Ledger {
            queue: swept.ledger@.queue + executed.filter(
                |c: CommandId| !waiting.table@.is_forgotten(c),
            ),
            ..swept.ledger@
        }),
        waiting.table@.is_sound(),
        adopted.adopted@.held == adopts(before.adopted@.held, was, executed),
        adopted.adopted@.ready == before.adopted@.ready,
        forall|c: CommandId| #[trigger]
            waiting.table@.executed(c) <==> was.executed(c) || executed.contains(c),
    ensures
        after.restores_executions(before, was, waiting, executed),
{
    let table = waiting.table@;
    let kept = |c: CommandId| !table.is_forgotten(c);
    adopted@.lemma_sweep(table, swept@);
    adopted@.lemma_none_forgotten(table, swept@);
    swept@.lemma_keeps_all(table, after@);
    reveal(HistoryView::keeps_unforgotten);
    reveal(HistoryView::none_forgotten);
    assert forall|c: CommandId| #[trigger]
        table.executed(c) && executed.contains(c) && !table.is_forgotten(c) implies awaited(
        after.ledger@,
    ).contains(c) by {
        let i = choose|i: int| 0 <= i < executed.len() && executed[i] == c;
        executed.lemma_filter_contains(kept, i);
        let k = choose|k: int|
            0 <= k < executed.filter(kept).len() && executed.filter(kept)[k] == c;
        assert(after.ledger@.queue[swept.ledger@.queue.len() + k] == c);
    }
}

// ---- The payloads ----
/// The table knows `c`, and hasn't forgotten it.
pub open spec fn remembered(table: Table, c: CommandId) -> bool {
    table.phase_of(c) is Some && !table.is_forgotten(c)
}

/// `rows` has a payload of `c`.
pub open spec fn has_row(rows: Seq<(CommandId, PayloadRecordV1)>, c: CommandId) -> bool {
    exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == c
}

/// `key` is that of a payload taken in from `rows`, or of one that such a
/// payload replaces.
pub open spec fn is_replayed(
    table: Table,
    payloads: Payloads,
    rows: Seq<(CommandId, PayloadRecordV1)>,
    key: RetryKey,
) -> bool {
    ||| exists|i: int|
        0 <= i < rows.len() && remembered(table, (#[trigger] rows[i]).0) && rows[i].1.retry_key
            == key
    ||| exists|c: CommandId| #[trigger]
        payloads.contains_key(c) && remembered(table, c) && has_row(rows, c)
            && payloads[c].retry_key == key
}

/// `bindings` binds `key` to what `restored` does, for each key of `done`.
pub open spec fn rebound(
    bindings: Map<RetryKey, CommandId>,
    restored: Map<RetryKey, CommandId>,
    done: Seq<RetryKey>,
) -> Map<RetryKey, CommandId> {
    Map::new(
        bindings.dom().union(restored.dom()).filter(
            |key: RetryKey|
                if done.contains(key) {
                    restored.contains_key(key)
                } else {
                    bindings.contains_key(key)
                },
        ),
        |key: RetryKey|
            if done.contains(key) {
                restored[key]
            } else {
                bindings[key]
            },
    )
}

/// `key` is bound to the command furthest along of those with a payload under
/// it, if that is one command.
pub open spec fn bound_to_furthest(
    table: Table,
    payloads: Payloads,
    bindings: Map<RetryKey, CommandId>,
    key: RetryKey,
) -> bool {
    &&& bindings.contains_key(key) ==> furthest_alone(
        table,
        payloads,
        payloads.dom(),
        key,
        bindings[key],
    )
    &&& forall|c: CommandId| #[trigger]
        furthest_alone(table, payloads, payloads.dom(), key, c) ==> bindings.contains_key(key)
}

impl History {
    /// The payload of each remembered command that has a row is taken in, and
    /// is one of its rows'. Of every other command, what was held is held.
    pub(in crate::follower) open spec fn holds_payloads(
        self,
        before: History,
        table: Table,
        rows: Seq<(CommandId, PayloadRecordV1)>,
    ) -> bool {
        &&& forall|c: CommandId| #[trigger]
            self.payloads@.contains_key(c) <==> before.payloads@.contains_key(c) || remembered(
                table,
                c,
            ) && has_row(rows, c)
        &&& forall|c: CommandId| #[trigger]
            self.payloads@.contains_key(c) ==> if remembered(table, c) && has_row(rows, c) {
                rows.contains((c, self.payloads@[c]))
            } else {
                self.payloads@[c] == before.payloads@[c]
            }
        &&& forall|c: CommandId| #[trigger]
            self.served_payloads@.contains(c) <==> before.served_payloads@.contains(c)
                || remembered(table, c) && has_row(rows, c)
    }

    /// The payloads of `rows` are taken in, and `touched` has the retry key of
    /// each payload taken in or replaced.
    pub(in crate::follower) open spec fn takes_payloads(
        self,
        before: History,
        waiting: Waiting,
        rows: Seq<(CommandId, PayloadRecordV1)>,
        touched: Set<RetryKey>,
    ) -> bool {
        &&& self == History {
            payloads: self.payloads,
            served_payloads: self.served_payloads,
            adopted_lacking: self.adopted_lacking,
            held_lacking: self.held_lacking,
            sync_lacking: self.sync_lacking,
            sync_refacts: self.sync_refacts,
            ..before
        }
        &&& self.holds_payloads(before, waiting.table@, rows)
        &&& before.indexes_lacking(waiting) ==> self.indexes_lacking(waiting)
        &&& forall|c: CommandId| #[trigger]
            before.payloads@.contains_key(c) ==> self.payloads@[c].retry_key
                == before.payloads@[c].retry_key || touched.contains(before.payloads@[c].retry_key)
        &&& forall|c: CommandId| #[trigger]
            remembered(waiting.table@, c) && has_row(rows, c) ==> touched.contains(
                self.payloads@[c].retry_key,
            )
        &&& forall|key: RetryKey| #[trigger]
            touched.contains(key) <==> is_replayed(waiting.table@, before.payloads@, rows, key)
    }

    /// The payloads of `rows` are taken in. The key of each, and of each that
    /// it replaces, is bound again by what is held now. Every other key is
    /// bound as it was, or to nothing if it wasn't.
    pub(in crate::follower) open spec fn restores_payloads(
        self,
        before: History,
        waiting: Waiting,
        rows: Seq<(CommandId, PayloadRecordV1)>,
    ) -> bool {
        let table = waiting.table@;
        let (was, now) = (before.bindings@, self.bindings@);
        &&& self == History {
            payloads: self.payloads,
            served_payloads: self.served_payloads,
            bindings: self.bindings,
            adopted_lacking: self.adopted_lacking,
            held_lacking: self.held_lacking,
            sync_lacking: self.sync_lacking,
            sync_refacts: self.sync_refacts,
            ..before
        }
        &&& self.holds_payloads(before, table, rows)
        &&& before.indexes_lacking(waiting) ==> self.indexes_lacking(waiting)
        &&& forall|key: RetryKey| #[trigger]
            is_replayed(table, before.payloads@, rows, key) ==> bound_to_furthest(
                table,
                self.payloads@,
                now,
                key,
            )
        &&& forall|key: RetryKey|
            #![trigger now.contains_key(key)]
            #![trigger was.contains_key(key)]
            !is_replayed(table, before.payloads@, rows, key) ==> now.contains_key(key)
                == was.contains_key(key) && (now.contains_key(key) ==> now[key]
                == was[key])
            // So what is kept stays bounded.
        &&& before@.none_forgotten(table) ==> self@.none_forgotten(table)
        &&& bindings_found(was, before.ledger@.bare, before.payloads@) ==> bindings_found(
            now,
            self.ledger@.bare,
            self.payloads@,
        )
    }

    pub(in crate::follower) proof fn lemma_payload_taken(
        self,
        before: History,
        waiting: Waiting,
        rows: Seq<(CommandId, PayloadRecordV1)>,
        i: int,
        keys: Set<RetryKey>,
        after: History,
        touched: Set<RetryKey>,
    )
        requires
            0 <= i < rows.len(),
            self.takes_payloads(before, waiting, rows.take(i), keys),
            ({
                let (c, payload) = rows[i];
                if remembered(waiting.table@, c) {
                    let taken = History {
                        payloads: after.payloads,
                        served_payloads: after.served_payloads,
                        ..self
                    };
                    &&& after.payloads@ == self.payloads@.insert(c, payload)
                    &&& after.served_payloads@ == self.served_payloads@.insert(c)
                    &&& taken.notes_lacking(c, waiting, after)
                    &&& touched == if self.payloads@.contains_key(c) {
                        keys.insert(payload.retry_key).insert(self.payloads@[c].retry_key)
                    } else {
                        keys.insert(payload.retry_key)
                    }
                } else {
                    after == self && touched == keys
                }
            }),
        ensures
            after.takes_payloads(before, waiting, rows.take(i + 1), touched),
    {
        let table = waiting.table@;
        let (done, next) = (rows.take(i), rows.take(i + 1));
        let c = rows[i].0;
        assert(next[i] == rows[i]);
        assert forall|d: CommandId| #[trigger] has_row(next, d) <==> has_row(done, d) || d == c by {
            if has_row(done, d) {
                let k = choose|k: int| 0 <= k < done.len() && (#[trigger] done[k]).0 == d;
                assert(next[k] == done[k]);
            }
            if has_row(next, d) {
                let k = choose|k: int| 0 <= k < next.len() && (#[trigger] next[k]).0 == d;
                if k < i {
                    assert(done[k] == next[k]);
                }
            }
        }
        assert forall|row: (CommandId, PayloadRecordV1)| #[trigger]
            done.contains(row) implies next.contains(row) by {
            let k = choose|k: int| 0 <= k < done.len() && done[k] == row;
            assert(next[k] == row);
        }
    }

    pub(in crate::follower) proof fn lemma_payloads_bound(
        self,
        before: History,
        waiting: Waiting,
        rows: Seq<(CommandId, PayloadRecordV1)>,
        touched: Set<RetryKey>,
        restored: Map<RetryKey, CommandId>,
        after: History,
    )
        requires
            self.takes_payloads(before, waiting, rows, touched),
            binds_furthest(
                waiting.table@,
                self.payloads@,
                |key: RetryKey| touched.contains(key),
                restored,
            ),
            after == (History { bindings: after.bindings, ..self }),
            exists|done: Seq<RetryKey>|
                done.to_set() == touched && after.bindings@ == #[trigger] rebound(
                    self.bindings@,
                    restored,
                    done,
                ),
        ensures
            after.restores_payloads(before, waiting, rows),
    {
        let table = waiting.table@;
        let payloads = self.payloads@;
        let done = choose|done: Seq<RetryKey>|
            done.to_set() == touched && after.bindings@ == #[trigger] rebound(
                self.bindings@,
                restored,
                done,
            );
        assert forall|key: RetryKey| #[trigger] done.contains(key) <==> touched.contains(key) by {
            assert(done.to_set().contains(key) == done.contains(key));
        }
        assert forall|key: RetryKey| touched.contains(key) implies #[trigger] bound_to_furthest(
            table,
            payloads,
            after.bindings@,
            key,
        ) by {}
        reveal(HistoryView::none_forgotten);
        if before@.none_forgotten(table) {
            assert(after@.payloads =~= unforgotten(table, after@.payloads));
            assert(after@.served =~= unforgotten_set(table, after@.served));
            assert(after@.bindings =~= unforgotten_bindings(table, after@.bindings));
        }
    }

    /// With no rows, everything a caller held is what it was.
    pub(in crate::follower) proof fn lemma_no_rows_change_nothing(
        self,
        before: History,
        waiting: Waiting,
    )
        requires
            self.restores_payloads(before, waiting, Seq::empty()),
        ensures
            self.payloads@ == before.payloads@,
            self.served_payloads@ == before.served_payloads@,
            self.bindings@ == before.bindings@,
    {
        let none = Seq::<(CommandId, PayloadRecordV1)>::empty();
        assert(forall|c: CommandId| !has_row(none, c));
        assert(self.payloads@ =~= before.payloads@);
        assert(self.served_payloads@ =~= before.served_payloads@);
        assert(self.bindings@ =~= before.bindings@);
    }
}

} // verus!
