//! What an acknowledgement claims of the rows here, and why they are durable
//! when it leaves (task-d139; design Section 4.5, point 4).
#![allow(missing_docs)]

use coord_core::effect::BarrierId;
use coord_types::CommandId;
use vstd::prelude::*;
use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;

pub use super::super::install::proof::lemma_once;
use super::*;
use crate::catch_up::PulledEntry;
use crate::commands::NOTHING_ADMISSION;
pub use crate::commands::proof::{Table, lemma_listed_push, same_record};
pub use crate::forgetting::proof::*;
pub use crate::summary::proof::{
    Batch, held, last_write, newest_staged, stages_newest, walks_keys,
};

pub mod leaving;

verus! {

broadcast use {machine_laws, crate::phase::proof::phase::comparisons};
// ---- The payload rows in flight ----

/// What payload rows each batch in flight writes.
pub type Writing = Map<BarrierId, Seq<CommandId>>;

pub open spec fn writes(writing: Writing, b: BarrierId, c: CommandId) -> bool {
    writing.contains_key(b) && writing[b].contains(c)
}

pub open spec fn in_flight_of(writing: Writing, c: CommandId) -> bool {
    exists|b: BarrierId| #[trigger] writes(writing, b, c)
}

pub open spec fn rows_of(writing: Writing, b: BarrierId) -> Seq<CommandId> {
    if writing.contains_key(b) {
        writing[b]
    } else {
        Seq::empty()
    }
}

pub open spec fn queued(writing: Writing, b: BarrierId, c: CommandId) -> Writing {
    writing.insert(b, rows_of(writing, b).push(c))
}

pub open spec fn queued_all(writing: Writing, b: BarrierId, listed: Seq<CommandId>) -> Writing
    decreases listed.len(),
{
    if listed.len() == 0 {
        writing
    } else {
        queued(queued_all(writing, b, listed.drop_last()), b, listed.last())
    }
}

/// The index is exact, and lists each batch once.
pub open spec fn indexed(writing: Writing, index: Map<CommandId, Vec<BarrierId>>) -> bool {
    &&& forall|c: CommandId| #[trigger]
        index.contains_key(c) ==> index[c]@.len() > 0 && index[c]@.no_duplicates()
    &&& forall|b: BarrierId, c: CommandId| #[trigger]
        writes(writing, b, c) <==> index.contains_key(c) && index[c]@.contains(b)
}

/// The index is exact but for the batch `gone`, which it still lists for the
/// commands that are not `done`.
pub open spec fn indexed_but(
    writing: Writing,
    index: Map<CommandId, Vec<BarrierId>>,
    gone: BarrierId,
    done: Seq<CommandId>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        index.contains_key(c) ==> index[c]@.len() > 0 && index[c]@.no_duplicates()
    &&& forall|b: BarrierId, c: CommandId|
        #![trigger writes(writing, b, c)]
        #![trigger index[c]@.contains(b)]
        writes(writing, b, c) && !(b == gone && done.contains(c)) <==> index.contains_key(c)
            && index[c]@.contains(b)
}

impl PayloadsInFlight {
    pub open(in crate::follower::durability) spec fn inv(self) -> bool {
        &&& btree_map_inv(&self.by_barrier)
        &&& indexed(self@, self.by_command@)
    }
}

impl View for PayloadsInFlight {
    type V = Writing;

    open(in crate::follower::durability) spec fn view(&self) -> Writing {
        self.by_barrier@.map_values(|commands: Vec<CommandId>| commands@)
    }
}

pub(in crate::follower::durability) proof fn lemma_queued(
    writing: Writing,
    b: BarrierId,
    c: CommandId,
)
    ensures
        forall|other: BarrierId, d: CommandId| #[trigger]
            writes(queued(writing, b, c), other, d) <==> writes(writing, other, d) || other == b
                && d == c,
{
    lemma_push_contains(rows_of(writing, b), c);
}

pub(in crate::follower::durability) proof fn lemma_queued_all(
    writing: Writing,
    b: BarrierId,
    listed: Seq<CommandId>,
)
    ensures
        forall|other: BarrierId, d: CommandId| #[trigger]
            writes(queued_all(writing, b, listed), other, d) <==> writes(writing, other, d) || other
                == b && listed.contains(d),
        forall|other: BarrierId| #[trigger]
            queued_all(writing, b, listed).contains_key(other) <==> writing.contains_key(other)
                || other == b && listed.len() > 0,
    decreases listed.len(),
{
    if listed.len() > 0 {
        lemma_queued_all(writing, b, listed.drop_last());
        lemma_queued(queued_all(writing, b, listed.drop_last()), b, listed.last());
        lemma_push_contains(listed.drop_last(), listed.last());
        assert(listed.drop_last().push(listed.last()) =~= listed);
    }
}

pub(in crate::follower::durability) proof fn lemma_indexed_after(
    writing: Writing,
    index: Map<CommandId, Vec<BarrierId>>,
    gone: BarrierId,
)
    requires
        writing.contains_key(gone),
        indexed_but(writing, index, gone, writing[gone]),
    ensures
        indexed(writing.remove(gone), index),
{
    assert forall|b: BarrierId, c: CommandId| #[trigger]
        writes(writing.remove(gone), b, c) <==> index.contains_key(c) && index[c]@.contains(b) by {
        let written = writes(writing, b, c);
        assert(writes(writing.remove(gone), b, c) <==> written && b != gone);
    }
}

/// The index no longer lists `gone` for `c`.
pub(in crate::follower::durability) proof fn lemma_unindexed(
    writing: Writing,
    before: Map<CommandId, Vec<BarrierId>>,
    after: Map<CommandId, Vec<BarrierId>>,
    gone: BarrierId,
    done: Seq<CommandId>,
    c: CommandId,
)
    requires
        indexed_but(writing, before, gone, done),
        forall|d: CommandId| #[trigger]
            after.contains_key(d) && d != c ==> before.contains_key(d) && after[d] == before[d],
        forall|d: CommandId| #[trigger] before.contains_key(d) && d != c ==> after.contains_key(d),
        after.contains_key(c) ==> after[c]@.len() > 0 && after[c]@.no_duplicates(),
        forall|b: BarrierId|
            (after.contains_key(c) && #[trigger] after[c]@.contains(b)) == (before.contains_key(c)
                && before[c]@.contains(b) && b != gone),
    ensures
        indexed_but(writing, after, gone, done.push(c)),
{
    lemma_push_contains(done, c);
    assert forall|b: BarrierId, d: CommandId|
        #![trigger writes(writing, b, d)]
        #![trigger after[d]@.contains(b)]
        writes(writing, b, d) && !(b == gone && done.push(c).contains(d)) <==> after.contains_key(d)
            && after[d]@.contains(b) by {
        let before_it = before.contains_key(d) && before[d]@.contains(b);
        assert(before_it == (writes(writing, b, d) && !(b == gone && done.contains(d))));
        assert(done.push(c).contains(d) <==> done.contains(d) || d == c);
        if d == c {
            let left = after[c]@.contains(b);
            assert((after.contains_key(c) && left) == (before_it && b != gone));
        } else if before.contains_key(d) {
            assert(after.contains_key(d));
        }
    }
}

/// `barriers` are the batches that write the payload row of `c`.
pub(in crate::follower::durability) proof fn lemma_none_in_flight(
    writing: Writing,
    c: CommandId,
    barriers: Seq<BarrierId>,
)
    requires
        forall|b: BarrierId| #[trigger] barriers.contains(b) <==> writes(writing, b, c),
    ensures
        barriers.len() == 0 <==> !in_flight_of(writing, c),
{
    if barriers.len() > 0 {
        assert(barriers.contains(barriers[0]));
    }
    if in_flight_of(writing, c) {
        let b = choose|b: BarrierId| #[trigger] writes(writing, b, c);
        assert(barriers.contains(b));
    }
}

pub(in crate::follower::durability) proof fn lemma_removed_once(barriers: Seq<BarrierId>, at: int)
    requires
        barriers.no_duplicates(),
        0 <= at < barriers.len(),
    ensures
        barriers.remove(at).no_duplicates(),
        forall|b: BarrierId| #[trigger]
            barriers.remove(at).contains(b) <==> barriers.contains(b) && b != barriers[at],
{
    let left = barriers.remove(at);
    assert forall|b: BarrierId| #[trigger]
        left.contains(b) <==> barriers.contains(b) && b != barriers[at] by {
        if left.contains(b) {
            let i = choose|i: int| 0 <= i < left.len() && left[i] == b;
            assert(barriers[if i < at {
                i
            } else {
                i + 1
            }] == b);
        }
        if barriers.contains(b) && b != barriers[at] {
            let i = choose|i: int| 0 <= i < barriers.len() && barriers[i] == b;
            assert(left[if i < at {
                i
            } else {
                i - 1
            }] == b);
        }
    }
}

/// `served` with the commands of `rows` that are held and that no batch of
/// `writing` writes.
pub open spec fn served_of(
    served: Set<CommandId>,
    writing: Writing,
    rows: Seq<CommandId>,
    payloads: Set<CommandId>,
) -> Set<CommandId> {
    served.union(payloads.filter(|c: CommandId| rows.contains(c) && !in_flight_of(writing, c)))
}

/// What can be served once the batch `b` is durable.
pub open spec fn served_after(
    served: Set<CommandId>,
    writing: Writing,
    b: BarrierId,
    payloads: Set<CommandId>,
) -> Set<CommandId> {
    served_of(served, writing.remove(b), rows_of(writing, b), payloads)
}

pub(in crate::follower::durability) proof fn lemma_served_one_more(
    served: Set<CommandId>,
    writing: Writing,
    rows: Seq<CommandId>,
    i: int,
    payloads: Set<CommandId>,
)
    requires
        0 <= i < rows.len(),
    ensures
        served_of(served, writing, rows.take(i + 1), payloads) == if payloads.contains(rows[i])
            && !in_flight_of(writing, rows[i]) {
            served_of(served, writing, rows.take(i), payloads).insert(rows[i])
        } else {
            served_of(served, writing, rows.take(i), payloads)
        },
{
    assert(rows.take(i + 1) =~= rows.take(i).push(rows[i]));
    lemma_push_contains(rows.take(i), rows[i]);
    let after = served_of(served, writing, rows.take(i + 1), payloads);
    let before = served_of(served, writing, rows.take(i), payloads);
    if payloads.contains(rows[i]) && !in_flight_of(writing, rows[i]) {
        assert(after =~= before.insert(rows[i]));
    } else {
        assert(after =~= before);
    }
}

// ---- What is here of each command ----
/// What a follower holds of its commands, and which rows of them are durable
/// or in flight.
pub struct Here {
    pub table: Table,
    pub ledger: Ledger,
    /// The commands whose payloads are held.
    pub payloads: Set<CommandId>,
    /// Those whose payload rows are durable.
    pub served: Set<CommandId>,
    pub writing: Writing,
    /// The batch in flight of a window of catch-up, and its commands.
    pub window: Option<BarrierId>,
    pub pulled: Set<CommandId>,
    /// The batches that failed in this boot.
    pub failed: Set<BarrierId>,
    /// The commands whose rows may be older than their records.
    pub unwritten: Set<CommandId>,
}

/// The newest row written of `c` is of the dependencies and the facts that its
/// record holds, or it has no record.
pub open spec fn is_current(table: Table, ledger: Ledger, c: CommandId) -> bool {
    table.records.contains_key(c) ==> exists|row: CommandRecord| #[trigger]
        ledger.is_newest(c, Some(row)) && holds_as(row, table.records[c])
}

pub open spec fn holds_as(row: CommandRecord, record: CommandRecord) -> bool {
    row.payload == record.payload && row.deps@.to_set() == record.deps@.to_set()
}

impl Here {
    pub open spec fn is_nothing(self, c: CommandId) -> bool {
        self.table.records.contains_key(c) && self.table.records[c].payload == Some(
            NOTHING_ADMISSION,
        )
    }

    /// `b` is in flight and writes the payload row of `c`.
    pub open spec fn writes(self, b: BarrierId, c: CommandId) -> bool {
        !self.failed.contains(b) && (writes(self.writing, b, c) || self.window == Some(b)
            && self.pulled.contains(c))
    }

    /// The payload row of `c` is durable, or `c` has none.
    pub open spec fn payload_stands(self, c: CommandId) -> bool {
        self.served.contains(c) || self.is_nothing(c)
    }

    pub open spec fn has_payload_row(self, c: CommandId) -> bool {
        self.payload_stands(c) || self.payloads.contains(c) && exists|b: BarrierId| #[trigger]
            self.writes(b, c)
    }

    pub open spec fn is_current(self, c: CommandId) -> bool {
        is_current(self.table, self.ledger, c)
    }

    pub open spec fn is_behind(self, c: CommandId) -> bool {
        self.unwritten.contains(c) && !self.is_current(c)
    }

    /// Every row that a vote naming `c` claims of it is durable or in flight.
    pub open spec fn is_settled(self, c: CommandId) -> bool {
        self.ledger.is_written(c) && !self.is_behind(c) && self.has_payload_row(c)
    }

    /// `c` is held initialized, with its payload unless it is nothing.
    pub open spec fn is_writable(self, c: CommandId) -> bool {
        &&& self.table.initialized(c)
        &&& self.payloads.contains(c) || self.is_nothing(c)
    }

    /// Nothing is owed of `c`: its rows are settled, or it has none to write.
    pub open spec fn is_covered(self, c: CommandId) -> bool {
        self.is_settled(c) || !self.is_writable(c)
    }

    /// `b` writes or removes something here, and is neither durable nor failed.
    pub open spec fn in_flight(self, b: BarrierId) -> bool {
        self.ledger.outstanding(b) || self.writing.contains_key(b) || self.window == Some(b)
            && !self.failed.contains(b)
    }
}

impl RowsHere<'_> {
    pub(in crate::follower) open spec fn inv(self) -> bool {
        &&& self.table.inv()
        &&& self.history.inv()
        &&& self.in_flight.inv()
        &&& btree_set_inv(self.unwritten)
        &&& match self.outbox {
            Some(outbox) => outbox.inv(),
            None => true,
        }
    }
}

impl View for RowsHere<'_> {
    type V = Here;

    open(in crate::follower) spec fn view(&self) -> Here {
        Here {
            table: self.table@,
            ledger: self.history.ledger@,
            payloads: self.history.payloads@.dom(),
            served: self.history.served_payloads@,
            writing: self.in_flight@,
            window: self.catch_up.window(),
            pulled: self.pulled(),
            failed: match self.outbox {
                Some(outbox) => outbox.failures().dom(),
                None => Set::empty(),
            },
            unwritten: self.unwritten@,
        }
    }
}

impl RowsHere<'_> {
    pub(in crate::follower) open spec fn pulled(self) -> Set<CommandId> {
        self.catch_up.running@.map_values(|pulled: PulledEntry| pulled.entry.command).to_set()
    }

    pub(in crate::follower::durability) proof fn lemma_pulled(self, c: CommandId)
        ensures
            self.pulled().contains(c) <==> self.catch_up.runs(c),
    {
        let commands = self.catch_up.running@.map_values(
            |pulled: PulledEntry| pulled.entry.command,
        );
        if self.catch_up.runs(c) {
            let i = choose|i: int|
                0 <= i < self.catch_up.running@.len() && (
                #[trigger] self.catch_up.running@[i]).entry.command == c;
            assert(commands[i] == c);
        }
        if commands.contains(c) {
            let i = choose|i: int| 0 <= i < commands.len() && commands[i] == c;
            assert(self.catch_up.running@[i].entry.command == c);
        }
    }
}

/// The ledger's newest row of a command is one record.
pub proof fn lemma_newest_is_one(ledger: Ledger, c: CommandId, newest: Option<CommandRecord>)
    requires
        ledger.is_newest(c, newest),
    ensures
        forall|other: Option<CommandRecord>| #[trigger]
            ledger.is_newest(c, other) ==> other == newest,
{
    assert forall|other: Option<CommandRecord>| #[trigger] ledger.is_newest(c, other) implies other
        == newest by {
        let staged = ledger.staged;
        if newest_staged(staged, c, None) {
            if other is Some && newest_staged(staged, c, other) {
                lemma_staged_one(staged, c, other, None);
            }
            if newest is Some && newest_staged(staged, c, newest) {
                lemma_staged_one(staged, c, newest, None);
            }
        } else {
            lemma_staged_one(staged, c, other, newest);
        }
    }
}

proof fn lemma_staged_one(
    staged: Map<BarrierId, Batch>,
    c: CommandId,
    one: Option<CommandRecord>,
    other: Option<CommandRecord>,
)
    requires
        newest_staged(staged, c, one),
        newest_staged(staged, c, other),
    ensures
        one == other,
{
    if one is Some && other is Some {
        let a = choose|b: BarrierId| #[trigger] stages_newest(staged, c, b, one->Some_0);
        let b = choose|b: BarrierId| #[trigger] stages_newest(staged, c, b, other->Some_0);
        assert(staged.contains_key(a) && staged.contains_key(b));
        assert(a == b || a.cmp_spec(&b) is Less);
        assert(a == b || b.cmp_spec(&a) is Less);
        assert(vstd::laws_cmp::obeys_cmp::<BarrierId>());
        reveal(vstd::laws_cmp::obeys_cmp_ord);
        reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
    } else if one is Some {
        let a = choose|b: BarrierId| #[trigger] stages_newest(staged, c, b, one->Some_0);
        assert(staged.contains_key(a));
    } else if other is Some {
        let b = choose|b: BarrierId| #[trigger] stages_newest(staged, c, b, other->Some_0);
        assert(staged.contains_key(b));
    }
}

// ---- What a batch carries ----
/// `c` is one of `deps`, or a dependency of one of `carried`.
pub open spec fn is_named(
    here: Here,
    deps: Seq<CommandId>,
    carried: Seq<CommandId>,
    c: CommandId,
) -> bool {
    deps.contains(c) || exists|i: int|
        0 <= i < carried.len() && here.table.records[#[trigger] carried[i]].deps@.contains(c)
}

/// `carried` are the commands whose rows the batch of `command`, which depends
/// on `deps`, writes too: each is held here and not settled, `deps` or one
/// carried before it names it, and none that they name is left out.
pub open spec fn carries(
    here: Here,
    command: CommandId,
    deps: Seq<CommandId>,
    carried: Seq<CommandId>,
) -> bool {
    &&& carried.no_duplicates()
    &&& !carried.contains(command)
    &&& forall|i: int|
        0 <= i < carried.len() ==> here.is_writable(#[trigger] carried[i]) && !here.is_settled(
            carried[i],
        ) && is_named(here, deps, carried.take(i), carried[i])
    &&& forall|c: CommandId| #[trigger]
        is_named(here, deps, carried, c) ==> c == command || carried.contains(c) || here.is_covered(
            c,
        )
}

/// The walk so far: `seen` was looked at, and `stack` is to be.
pub open spec fn walked(
    here: Here,
    command: CommandId,
    deps: Seq<CommandId>,
    carried: Seq<CommandId>,
    seen: Set<CommandId>,
    stack: Seq<CommandId>,
) -> bool {
    &&& carried.no_duplicates()
    &&& !carried.contains(command)
    &&& seen.contains(command)
    &&& forall|i: int|
        0 <= i < carried.len() ==> here.is_writable(#[trigger] carried[i]) && !here.is_settled(
            carried[i],
        ) && is_named(here, deps, carried.take(i), carried[i]) && seen.contains(carried[i])
    &&& forall|c: CommandId| #[trigger]
        seen.contains(c) ==> c == command || carried.contains(c) || here.is_covered(c)
    &&& forall|c: CommandId| #[trigger]
        is_named(here, deps, carried, c) ==> seen.contains(c) || stack.contains(c)
    &&& forall|c: CommandId| #[trigger] stack.contains(c) ==> is_named(here, deps, carried, c)
}

pub(in crate::follower::durability) proof fn lemma_walk_begins(
    here: Here,
    command: CommandId,
    deps: Seq<CommandId>,
    seen: Set<CommandId>,
)
    requires
        seen == set![command],
    ensures
        walked(here, command, deps, Seq::empty(), seen, deps),
{
}

pub(in crate::follower::durability) proof fn lemma_walk_skips(
    here: Here,
    command: CommandId,
    deps: Seq<CommandId>,
    carried: Seq<CommandId>,
    seen: Set<CommandId>,
    left: Seq<CommandId>,
    next: CommandId,
)
    requires
        walked(here, command, deps, carried, seen, left.push(next)),
        seen.contains(next) || here.is_covered(next),
    ensures
        walked(here, command, deps, carried, seen.insert(next), left),
{
    lemma_push_contains(left, next);
    let after = seen.insert(next);
    assert forall|c: CommandId| #[trigger] after.contains(c) implies c == command
        || carried.contains(c) || here.is_covered(c) by {
        assert(seen.contains(c) || c == next);
    }
    assert forall|c: CommandId| #[trigger] is_named(here, deps, carried, c) implies after.contains(
        c,
    ) || left.contains(c) by {
        assert(seen.contains(c) || left.push(next).contains(c));
    }
    assert forall|c: CommandId| #[trigger] left.contains(c) implies is_named(
        here,
        deps,
        carried,
        c,
    ) by {
        assert(left.push(next).contains(c));
    }
}

pub(in crate::follower::durability) proof fn lemma_walk_carries(
    here: Here,
    command: CommandId,
    deps: Seq<CommandId>,
    carried: Seq<CommandId>,
    seen: Set<CommandId>,
    left: Seq<CommandId>,
    next: CommandId,
)
    requires
        walked(here, command, deps, carried, seen, left.push(next)),
        !seen.contains(next),
        !here.is_covered(next),
    ensures
        walked(
            here,
            command,
            deps,
            carried.push(next),
            seen.insert(next),
            left + here.table.records[next].deps@,
        ),
        here.table.records.dom().difference(carried.push(next).to_set()).len()
            < here.table.records.dom().difference(carried.to_set()).len(),
{
    let more = carried.push(next);
    let named = here.table.records[next].deps@;
    let stack = left + named;
    lemma_push_contains(left, next);
    lemma_listed_push(carried, next);
    assert(left.push(next).contains(next));
    assert(is_named(here, deps, carried, next));
    assert forall|i: int| 0 <= i < more.len() implies here.is_writable(#[trigger] more[i])
        && !here.is_settled(more[i]) && is_named(here, deps, more.take(i), more[i]) && seen.insert(
        next,
    ).contains(more[i]) by {
        assert(more.take(i) =~= carried.take(i));
        if i == carried.len() {
            assert(carried.take(i) =~= carried);
        } else {
            assert(more[i] == carried[i]);
        }
    }
    assert forall|c: CommandId| #[trigger]
        is_named(here, deps, more, c) <==> is_named(here, deps, carried, c) || named.contains(
            c,
        ) by {
        if is_named(here, deps, carried, c) && !deps.contains(c) {
            let i = choose|i: int|
                0 <= i < carried.len() && here.table.records[#[trigger] carried[i]].deps@.contains(
                    c,
                );
            assert(more[i] == carried[i]);
        }
        if named.contains(c) {
            assert(more[carried.len() as int] == next);
        }
        if is_named(here, deps, more, c) && !deps.contains(c) {
            let i = choose|i: int|
                0 <= i < more.len() && here.table.records[#[trigger] more[i]].deps@.contains(c);
            if i < carried.len() {
                assert(carried[i] == more[i]);
            }
        }
    }
    assert forall|c: CommandId| #[trigger]
        stack.contains(c) <==> left.contains(c) || named.contains(c) by {
        lemma_joined(left, named, c);
    }
    let looked = seen.insert(next);
    assert forall|c: CommandId| #[trigger] looked.contains(c) implies c == command || more.contains(
        c,
    ) || here.is_covered(c) by {
        assert(seen.contains(c) || c == next);
    }
    assert forall|c: CommandId| #[trigger] is_named(here, deps, more, c) implies looked.contains(c)
        || stack.contains(c) by {
        if is_named(here, deps, carried, c) {
            assert(seen.contains(c) || left.push(next).contains(c));
        }
    }
    assert forall|c: CommandId| #[trigger] stack.contains(c) implies is_named(
        here,
        deps,
        more,
        c,
    ) by {
        if left.contains(c) {
            assert(left.push(next).contains(c));
        }
    }
    let all = here.table.records.dom();
    let before = all.difference(carried.to_set());
    assert(all.difference(more.to_set()) =~= before.remove(next));
    assert(before.contains(next));
}

pub proof fn lemma_joined(a: Seq<CommandId>, b: Seq<CommandId>, c: CommandId)
    ensures
        (a + b).contains(c) <==> a.contains(c) || b.contains(c),
{
    if a.contains(c) {
        let i = choose|i: int| 0 <= i < a.len() && a[i] == c;
        assert((a + b)[i] == c);
    }
    if b.contains(c) {
        let i = choose|i: int| 0 <= i < b.len() && b[i] == c;
        assert((a + b)[a.len() + i] == c);
    }
    if (a + b).contains(c) {
        let i = choose|i: int| 0 <= i < (a + b).len() && (a + b)[i] == c;
        assert(if i < a.len() {
            a[i] == c
        } else {
            b[i - a.len()] == c
        });
    }
}

// ---- What a batch stages ----
/// `rows` are the records of `listed`, copied.
pub open spec fn copies(table: Table, listed: Seq<CommandId>, rows: Batch) -> bool {
    &&& rows.len() == listed.len()
    &&& forall|i: int|
        0 <= i < rows.len() ==> (#[trigger] rows[i]).0 == listed[i] && same_record(
            table.records[listed[i]],
            rows[i].1,
        )
}

/// `b` writes `rows` too.
pub open spec fn staged_all(ledger: Ledger, b: BarrierId, rows: Batch) -> Ledger {
    if rows.len() == 0 {
        ledger
    } else {
        Ledger { staged: ledger.staged.insert(b, ledger.batch(b) + rows), ..ledger }
    }
}

/// `b` writes the records of `carried`, and then `own`.
pub open spec fn stages(
    ledger: Ledger,
    b: BarrierId,
    table: Table,
    carried: Seq<CommandId>,
    own: (CommandId, CommandRecord),
    after: Ledger,
) -> bool {
    exists|rows: Batch| #[trigger]
        copies(table, carried, rows) && after == staged_all(ledger, b, rows.push(own))
}

pub(in crate::follower::durability) proof fn lemma_staged_none(ledger: Ledger, b: BarrierId)
    ensures
        staged_all(ledger, b, Seq::empty()) == ledger,
{
}

pub(in crate::follower::durability) proof fn lemma_staged_one_more(
    ledger: Ledger,
    b: BarrierId,
    rows: Batch,
    row: (CommandId, CommandRecord),
)
    ensures
        staged_all(ledger, b, rows).stage(b, row.0, row.1) == staged_all(ledger, b, rows.push(row)),
{
    let after = staged_all(ledger, b, rows).stage(b, row.0, row.1);
    assert(ledger.batch(b) + rows.push(row) =~= (ledger.batch(b) + rows).push(row));
    if rows.len() == 0 {
        assert(ledger.batch(b) + rows =~= ledger.batch(b));
    }
    assert(after.staged =~= staged_all(ledger, b, rows.push(row)).staged);
}

} // verus!
