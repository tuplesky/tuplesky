//! What the durable ledger holds, and what each step does to it (task-d139;
//! design Sections 4.8 and 19.3).
#![allow(missing_docs)]

use coord_types::LocalJournalSeq;
use vstd::laws_cmp::obeys_cmp;
use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_map_inv;
use vstd::std_specs::btree::increasing_seq;
use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;
use vstd::std_specs::slice::{key_le, sorted_by_le};

use super::*;
pub use crate::commands::proof::{rows_held, same_keys, same_paths, same_record};
pub use crate::graph::proof::increasing;
pub use crate::index::sieved;
pub use crate::recovery::proof::{lemma_push_contains, names};
pub use coord_types::laws::lemma_push_to_set;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::local_journal_seq::lemma_ordered,
    coord_types::ids::proof::local_journal_seq::comparisons,
    coord_core::effect::proof::barrier_id::lemma_ordered,
}

/// What the ledger holds of a command: its durable record, if it has one,
/// and the journal sequence it was last written or removed at.
pub struct Row {
    pub record: Option<CommandRecord>,
    pub sequence: Option<LocalJournalSeq>,
}

pub type Rows = Map<CommandId, Row>;

/// What a batch writes, in its order.
pub type Batch = Seq<(CommandId, CommandRecord)>;

/// What a batch writes and removes, in the order it is applied.
pub type Writes = Seq<(CommandId, Option<CommandRecord>)>;

pub open spec fn row(rows: Rows, c: CommandId) -> Row {
    if rows.contains_key(c) {
        rows[c]
    } else {
        Row { record: None, sequence: None }
    }
}

/// `rows` has each command's last record of `read`, by no batch of this boot.
pub open spec fn restores_rows(read: Seq<(CommandId, CommandRecord)>, rows: Rows) -> bool {
    &&& rows.dom() == rows_held(read).dom()
    &&& forall|c: CommandId| #[trigger]
        rows.contains_key(c) ==> rows[c].sequence is None && rows[c].record is Some && same_record(
            rows_held(read)[c],
            rows[c].record->0,
        )
}

/// The commands with a record.
pub open spec fn recorded(rows: Rows) -> Set<CommandId> {
    rows.dom().filter(|c: CommandId| rows[c].record is Some)
}

/// `record` was made durable, or removed, at `sequence`: it is taken unless a
/// later batch wrote the command.
pub open spec fn written(
    rows: Rows,
    c: CommandId,
    record: Option<CommandRecord>,
    sequence: LocalJournalSeq,
) -> Rows {
    match row(rows, c).sequence {
        Some(seen) if seen@ > sequence@ => rows,
        _ => rows.insert(c, Row { record, sequence: Some(sequence) }),
    }
}

pub open spec fn all_written(rows: Rows, writes: Writes, sequence: LocalJournalSeq) -> Rows
    decreases writes.len(),
{
    if writes.len() == 0 {
        rows
    } else {
        written(
            all_written(rows, writes.drop_last(), sequence),
            writes.last().0,
            writes.last().1,
            sequence,
        )
    }
}

pub open spec fn removal_writes(commands: Seq<CommandId>) -> Writes {
    commands.map_values(|c: CommandId| (c, None))
}

pub open spec fn record_writes(batch: Batch) -> Writes {
    batch.map_values(|w: (CommandId, CommandRecord)| (w.0, Some(w.1)))
}

/// The last record `batch` writes for `c`.
pub open spec fn last_write(batch: Batch, c: CommandId) -> Option<CommandRecord>
    decreases batch.len(),
{
    if batch.len() == 0 {
        None
    } else if batch.last().0 == c {
        Some(batch.last().1)
    } else {
        last_write(batch.drop_last(), c)
    }
}

pub open spec fn held(record: Option<&CommandRecord>) -> Option<CommandRecord> {
    match record {
        Some(record) => Some(*record),
        None => None,
    }
}

pub open spec fn held_id(command: Option<&CommandId>) -> Option<CommandId> {
    match command {
        Some(command) => Some(*command),
        None => None,
    }
}

pub open spec fn looked_up(records: Map<CommandId, &CommandRecord>, c: CommandId) -> Option<
    CommandRecord,
> {
    if records.contains_key(c) {
        Some(*records[c])
    } else {
        None
    }
}

pub open spec fn bound_key(bare: Map<CommandId, RetryKey>, c: CommandId) -> Option<RetryKey> {
    if bare.contains_key(c) {
        Some(bare[c])
    } else {
        None
    }
}

/// The batch under `b` is the newest in flight that writes `c`, and `record`
/// is what it writes last.
pub open spec fn stages_newest(
    staged: Map<BarrierId, Batch>,
    c: CommandId,
    b: BarrierId,
    record: CommandRecord,
) -> bool {
    &&& staged.contains_key(b)
    &&& last_write(staged[b], c) == Some(record)
    &&& forall|other: BarrierId| #[trigger]
        staged.contains_key(other) && last_write(staged[other], c) is Some ==> other == b
            || other.cmp_spec(&b) is Less
}

/// `record` is what the newest batch in flight that writes `c` writes.
pub open spec fn newest_staged(
    staged: Map<BarrierId, Batch>,
    c: CommandId,
    record: Option<CommandRecord>,
) -> bool {
    match record {
        Some(record) => exists|b: BarrierId| #[trigger] stages_newest(staged, c, b, record),
        None => forall|b: BarrierId| #[trigger]
            staged.contains_key(b) ==> last_write(staged[b], c) is None,
    }
}

/// A command has one newest record in flight, or none.
pub proof fn lemma_staged_one(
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
    broadcast use laws;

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

/// What the ledger holds, and the batches in flight that will change it.
pub struct Ledger {
    pub rows: Rows,
    /// What each batch in flight writes, by its barrier.
    pub staged: Map<BarrierId, Batch>,
    /// What each batch in flight removes.
    pub removals: Map<BarrierId, Seq<CommandId>>,
    /// The commands executed whose history is not dropped yet, in the order
    /// they executed.
    pub queue: Seq<CommandId>,
    /// Those the queue let go before the table forgot them.
    pub owed: Seq<CommandId>,
    /// The retry keys bound to a command with no payload.
    pub bare: Map<CommandId, RetryKey>,
    pub swept_at: nat,
    pub executed_since: nat,
    pub sweeps: u64,
    pub skipped: u64,
    pub executions: u64,
}

impl Ledger {
    /// Only a count moves, or one command more is queued.
    pub open spec fn counts_to(self, after: Ledger) -> bool {
        &&& after.rows == self.rows
        &&& after.bare == self.bare
        &&& after.staged == self.staged
        &&& after.removals == self.removals
        &&& after.owed == self.owed
        &&& after.queue == self.queue || exists|c: CommandId|
            after.queue == #[trigger] self.queue.push(c)
    }

    pub open spec fn empty() -> Ledger {
        Ledger {
            rows: Map::empty(),
            staged: Map::empty(),
            removals: Map::empty(),
            queue: Seq::empty(),
            owed: Seq::empty(),
            bare: Map::empty(),
            swept_at: 0,
            executed_since: 0,
            sweeps: 0,
            skipped: 0,
            executions: 0,
        }
    }

    pub open spec fn record(self, c: CommandId) -> Option<CommandRecord> {
        row(self.rows, c).record
    }

    pub open spec fn row_of(self, c: CommandId) -> Row {
        row(self.rows, c)
    }

    /// What the batch under `b` writes.
    pub open spec fn batch(self, b: BarrierId) -> Batch {
        if self.staged.contains_key(b) {
            self.staged[b]
        } else {
            Seq::empty()
        }
    }

    pub open spec fn removed(self, b: BarrierId) -> Seq<CommandId> {
        if self.removals.contains_key(b) {
            self.removals[b]
        } else {
            Seq::empty()
        }
    }

    /// What the batch under `b` does to the rows: it removes, then writes.
    pub open spec fn writes(self, b: BarrierId) -> Writes {
        removal_writes(self.removed(b)) + record_writes(self.batch(b))
    }

    pub open spec fn stage(self, b: BarrierId, c: CommandId, record: CommandRecord) -> Ledger {
        Ledger { staged: self.staged.insert(b, self.batch(b).push((c, record))), ..self }
    }

    pub open spec fn stage_removal(self, b: BarrierId, c: CommandId) -> Ledger {
        Ledger { removals: self.removals.insert(b, self.removed(b).push(c)), ..self }
    }

    /// The batch under `b` is durable at `sequence`.
    pub open spec fn complete(self, b: BarrierId, sequence: LocalJournalSeq) -> Ledger {
        Ledger {
            rows: all_written(self.rows, self.writes(b), sequence),
            staged: self.staged.remove(b),
            removals: self.removals.remove(b),
            ..self
        }
    }

    /// The batch under `b` failed: the rows are as they were.
    pub open spec fn fail(self, b: BarrierId) -> Ledger {
        Ledger { staged: self.staged.remove(b), removals: self.removals.remove(b), ..self }
    }

    /// `record` is the newest written of `c`: what the newest batch in flight
    /// that writes it stages, or else the durable one.
    pub open spec fn is_newest(self, c: CommandId, record: Option<CommandRecord>) -> bool {
        ||| record is Some && newest_staged(self.staged, c, record)
        ||| newest_staged(self.staged, c, None) && record == self.record(c)
    }

    pub open spec fn is_staged(self, c: CommandId) -> bool {
        exists|b: BarrierId| #[trigger]
            self.staged.contains_key(b) && last_write(self.staged[b], c) is Some
    }

    pub open spec fn is_written(self, c: CommandId) -> bool {
        self.record(c) is Some || self.is_staged(c)
    }

    pub open spec fn outstanding(self, b: BarrierId) -> bool {
        self.staged.contains_key(b) || self.removals.contains_key(b)
    }

    pub open spec fn execute(self, c: CommandId) -> Ledger {
        Ledger {
            queue: self.queue.push(c),
            executed_since: if self.executed_since < usize::MAX {
                self.executed_since + 1
            } else {
                self.executed_since
            },
            executions: if self.executions < u64::MAX {
                (self.executions + 1) as u64
            } else {
                0
            },
            ..self
        }
    }

    pub open spec fn forget(self, c: CommandId) -> Ledger {
        Ledger { rows: self.rows.remove(c), bare: self.bare.remove(c), ..self }
    }

    pub open spec fn owed_sweep(self) -> Option<CommandId> {
        if self.owed.len() == 0 {
            None
        } else {
            Some(self.owed.last())
        }
    }

    /// How many records the last sweep left, or fewer if some left since.
    pub open spec fn kept_last(self) -> nat {
        if self.swept_at < recorded(self.rows).len() {
            self.swept_at
        } else {
            recorded(self.rows).len()
        }
    }

    pub open spec fn is_sweep_due(self, threshold: nat) -> bool {
        let records = recorded(self.rows).len();
        &&& records > threshold
        &&& records - self.kept_last() + self.executed_since > self.kept_last() / 2
    }

    /// `after` is the ledger with what `keep` keeps, and the batches in flight
    /// as they were.
    #[verifier::prophetic]
    pub open spec fn kept<F: Fn(&CommandId) -> bool>(self, after: Ledger, keep: F) -> bool {
        &&& after == Ledger { rows: after.rows, owed: after.owed, bare: after.bare, ..self }
        &&& kept_rows(self.rows, after.rows, keep)
        &&& kept_rows(self.bare, after.bare, keep)
        &&& passed(self.owed, after.owed, keep)
    }

    /// `gone` is taken from the front of the queue, `after` is what is left:
    /// the commands in front of the first one that isn't forgotten, `limit` of
    /// them at most. Then the queue holds `bound` commands at most, and those
    /// it lets go for that are owed to a sweep.
    #[verifier::prophetic]
    pub open spec fn takes<F: Fn(&CommandId) -> bool>(
        self,
        after: Ledger,
        gone: Seq<CommandId>,
        forgotten: F,
        limit: usize,
        bound: usize,
    ) -> bool {
        let left = self.queue.skip(gone.len() as int);
        let over = if left.len() > bound {
            left.len() - bound
        } else {
            0
        };
        &&& gone.len() <= limit
        &&& gone.len() <= self.queue.len()
        &&& gone == self.queue.take(gone.len() as int)
        &&& forall|i: int| 0 <= i < gone.len() ==> forgotten.ensures((&#[trigger] gone[i],), true)
        &&& gone.len() < limit && left.len() > 0 ==> forgotten.ensures((&left[0],), false)
        &&& after == Ledger {
            queue: left.skip(over),
            owed: self.owed + left.take(over),
            skipped: after.skipped,
            ..self
        }
    }
}

/// `after` is what `keep` keeps of `before`, a map by command.
#[verifier::prophetic]
pub open spec fn kept_rows<V, F: Fn(&CommandId) -> bool>(
    before: Map<CommandId, V>,
    after: Map<CommandId, V>,
    keep: F,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) ==> before.contains_key(c) && after[c] == before[c] && keep.ensures(
            (&c,),
            true,
        )
    &&& forall|c: CommandId| #[trigger]
        before.contains_key(c) ==> after.contains_key(c) || keep.ensures((&c,), false)
}

/// `after` is what `keep` keeps of the list `before`, in its order.
#[verifier::prophetic]
pub open spec fn passed<F: Fn(&CommandId) -> bool>(
    before: Seq<CommandId>,
    after: Seq<CommandId>,
    keep: F,
) -> bool
    decreases before.len(),
{
    if before.len() == 0 {
        after.len() == 0
    } else {
        ||| keep.ensures((&before.last(),), false) && passed(before.drop_last(), after, keep)
        ||| keep.ensures((&before.last(),), true) && after.len() > 0 && after.last()
            == before.last() && passed(before.drop_last(), after.drop_last(), keep)
    }
}

/// The first `done` of `before` are looked at, and what `keep` keeps of them
/// is behind the rest.
#[verifier::prophetic]
pub open spec fn rotated<F: Fn(&CommandId) -> bool>(
    before: Seq<CommandId>,
    now: Seq<CommandId>,
    done: int,
    keep: F,
) -> bool {
    let rest = before.len() - done;
    &&& now.len() >= rest
    &&& now.take(rest) == before.skip(done)
    &&& passed(before.take(done), now.skip(rest), keep)
}

// ---- The slab ----
impl LedgerSlab {
    /// The index is of the slots, and the count is of those with a record.
    pub open(in crate::summary) spec fn inv(self) -> bool {
        &&& slots_hold(self)
        &&& self.records == recorded(self@).len()
    }
}

impl View for LedgerSlab {
    type V = Rows;

    open(in crate::summary) spec fn view(&self) -> Rows {
        Map::new(
            self.index@.dom(),
            |c: CommandId|
                {
                    let slot = self.slots@[self.index@[c] as int];
                    Row { record: slot.record, sequence: slot.sequence }
                },
        )
    }
}

impl DurableLedger {
    pub open(in crate::summary) spec fn inv(self) -> bool {
        &&& self.records.inv()
        &&& btree_map_inv(&self.staged)
        &&& btree_map_inv(&self.removals)
        &&& btree_map_inv(&self.bare_bindings)
    }
}

impl View for DurableLedger {
    type V = Ledger;

    open(in crate::summary) spec fn view(&self) -> Ledger {
        Ledger {
            rows: self.records@,
            staged: self.staged@.map_values(|batch: Vec<(CommandId, CommandRecord)>| batch@),
            removals: self.removals@.map_values(|batch: Vec<CommandId>| batch@),
            queue: self.forget_queue@,
            owed: self.owed@,
            bare: self.bare_bindings@,
            swept_at: self.swept_at as nat,
            executed_since: self.executed_since as nat,
            sweeps: self.sweeps,
            skipped: self.forgets_skipped,
            executions: self.executions,
        }
    }
}

/// Each command is where the index says, and nowhere else.
pub(in crate::summary) open spec fn slots_hold(slab: LedgerSlab) -> bool {
    &&& forall|c: CommandId| #[trigger]
        slab.index@.contains_key(c) ==> slab.index@[c] < slab.slots@.len()
            && slab.slots@[slab.index@[c] as int].command == c
    &&& forall|i: int|
        0 <= i < slab.slots@.len() ==> slab.index@.contains_key((#[trigger] slab.slots@[i]).command)
            && slab.index@[slab.slots@[i].command] == i
}

/// As many commands have a place as there are slots, so at least as many as
/// have a record.
pub(in crate::summary) proof fn lemma_recorded_within(slab: LedgerSlab)
    requires
        slots_hold(slab),
    ensures
        recorded(slab@).len() <= slab.slots@.len(),
{
    let held = slab.slots@.map_values(|slot: LedgerSlot| slot.command);
    assert(held.no_duplicates()) by {
        assert forall|i: int, j: int|
            0 <= i < held.len() && 0 <= j < held.len() && i != j implies held[i] != held[j] by {
            assert(slab.index@[slab.slots@[i].command] == i);
            assert(slab.index@[slab.slots@[j].command] == j);
        }
    }
    assert(recorded(slab@).subset_of(held.to_set())) by {
        assert forall|c: CommandId| #[trigger] recorded(slab@).contains(c) implies held.contains(
            c,
        ) by {
            assert(slab.index@.contains_key(c));
            assert(held[slab.index@[c] as int] == c);
        }
    }
    held.unique_seq_to_set();
    vstd::set_lib::lemma_len_subset(recorded(slab@), held.to_set());
}

pub proof fn lemma_recorded_insert(rows: Rows, c: CommandId, to: Row)
    ensures
        ({
            let before = recorded(rows).len();
            let after = recorded(rows.insert(c, to)).len();
            &&& row(rows, c).record is Some ==> before > 0
            &&& after == before - (if row(rows, c).record is Some {
                1int
            } else {
                0
            }) + (if to.record is Some {
                1int
            } else {
                0
            })
        }),
{
    let others = recorded(rows).remove(c);
    assert(recorded(rows.insert(c, to)) =~= if to.record is Some {
        others.insert(c)
    } else {
        others
    });
}

pub proof fn lemma_recorded_remove(rows: Rows, c: CommandId)
    ensures
        row(rows, c).record is Some ==> recorded(rows).len() > 0,
        recorded(rows.remove(c)).len() == recorded(rows).len() - (if row(rows, c).record is Some {
            1int
        } else {
            0
        }),
{
    assert(recorded(rows.remove(c)) =~= recorded(rows).remove(c));
}

// ---- What the walks list ----
/// `listed` is every command with a record, with it, by identity.
pub open spec fn lists_records(rows: Rows, listed: Seq<(&CommandId, &CommandRecord)>) -> bool {
    &&& increasing(names(listed))
    &&& forall|i: int|
        0 <= i < listed.len() ==> row(rows, *(#[trigger] listed[i]).0).record == Some(*listed[i].1)
    &&& forall|c: CommandId| #[trigger] recorded(rows).contains(c) ==> names(listed).contains(c)
}

pub(in crate::summary) open spec fn collected(slots: Seq<LedgerSlot>) -> Batch
    decreases slots.len(),
{
    if slots.len() == 0 {
        Seq::empty()
    } else {
        match slots.last().record {
            Some(record) => collected(slots.drop_last()).push((slots.last().command, record)),
            None => collected(slots.drop_last()),
        }
    }
}

pub(in crate::summary) open spec fn collects(
    slots: Seq<LedgerSlot>,
    listed: Seq<(&CommandId, &CommandRecord)>,
) -> bool {
    listed.unref() == collected(slots)
}

pub(in crate::summary) proof fn lemma_collects_one(slots: Seq<LedgerSlot>, i: int)
    requires
        0 <= i < slots.len(),
    ensures
        collected(slots.take(i + 1)) == (match slots[i].record {
            Some(record) => collected(slots.take(i)).push((slots[i].command, record)),
            None => collected(slots.take(i)),
        }),
{
    assert(slots.take(i + 1).drop_last() =~= slots.take(i));
}

/// What is collected of slots of different commands: each with its record, once.
pub(in crate::summary) proof fn lemma_collected(slots: Seq<LedgerSlot>)
    requires
        forall|i: int, j: int|
            0 <= i < j < slots.len() ==> (#[trigger] slots[i]).command != (
            #[trigger] slots[j]).command,
    ensures
        forall|c: CommandId, r: CommandRecord| #[trigger]
            collected(slots).contains((c, r)) <==> exists|i: int|
                0 <= i < slots.len() && (#[trigger] slots[i]).command == c && slots[i].record
                    == Some(r),
        forall|i: int, j: int|
            0 <= i < j < collected(slots).len() ==> (#[trigger] collected(slots)[i]).0 != (
            #[trigger] collected(slots)[j]).0,
    decreases slots.len(),
{
    if slots.len() > 0 {
        let before = slots.drop_last();
        let last = slots.last();
        lemma_collected(before);
        assert forall|c: CommandId, r: CommandRecord| #[trigger]
            collected(slots).contains((c, r)) <==> exists|i: int|
                0 <= i < slots.len() && (#[trigger] slots[i]).command == c && slots[i].record
                    == Some(r) by {
            if last.record is Some {
                lemma_push_to_set(collected(before), (last.command, last.record->0));
                assert(collected(slots).to_set().contains((c, r)) == collected(slots).contains(
                    (c, r),
                ));
                assert(collected(before).to_set().contains((c, r)) == collected(before).contains(
                    (c, r),
                ));
            }
            if exists|i: int|
                0 <= i < slots.len() && (#[trigger] slots[i]).command == c && slots[i].record
                    == Some(r) {
                let i = choose|i: int|
                    0 <= i < slots.len() && (#[trigger] slots[i]).command == c && slots[i].record
                        == Some(r);
                if i < before.len() {
                    assert(before[i] == slots[i]);
                }
            }
            if exists|i: int|
                0 <= i < before.len() && (#[trigger] before[i]).command == c && before[i].record
                    == Some(r) {
                let i = choose|i: int|
                    0 <= i < before.len() && (#[trigger] before[i]).command == c && before[i].record
                        == Some(r);
                assert(slots[i] == before[i]);
            }
            if last.command == c && last.record == Some(r) {
                assert(slots[slots.len() - 1] == last);
            }
        }
        if last.record is Some {
            assert forall|i: int| 0 <= i < collected(before).len() implies (#[trigger] collected(
                before,
            )[i]).0 != last.command by {
                let w = collected(before)[i];
                assert(collected(before).contains((w.0, w.1)));
                let at = choose|at: int|
                    0 <= at < before.len() && (#[trigger] before[at]).command == w.0
                        && before[at].record == Some(w.1);
                assert(slots[at] == before[at]);
                assert(slots[slots.len() - 1] == last);
            }
        }
    }
}

/// What is collected of the slab, sorted, is what `lists_records` says.
pub(in crate::summary) proof fn lemma_collected_records<
    F: Fn(&(&CommandId, &CommandRecord)) -> CommandId,
>(
    slab: LedgerSlab,
    unsorted: Seq<(&CommandId, &CommandRecord)>,
    sorted: Seq<(&CommandId, &CommandRecord)>,
    key: F,
)
    requires
        slots_hold(slab),
        collects(slab.slots@, unsorted),
        sorted.to_multiset() == unsorted.to_multiset(),
        sorted.len() == unsorted.len(),
        sorted_by_le(
            sorted,
            |a: (&CommandId, &CommandRecord), b: (&CommandId, &CommandRecord)| key_le(key, a, b),
        ),
        forall|e: (&CommandId, &CommandRecord), c: CommandId| #[trigger]
            key.ensures((&e,), c) <==> c == *e.0,
    ensures
        lists_records(slab@, sorted),
{
    broadcast use laws;

    let slots = slab.slots@;
    assert forall|i: int, j: int| 0 <= i < j < slots.len() implies (#[trigger] slots[i]).command
        != (#[trigger] slots[j]).command by {
        assert(slab.index@[slots[i].command] == i);
        assert(slab.index@[slots[j].command] == j);
    }
    lemma_collected(slots);
    let list = collected(slots);
    assert forall|e: (&CommandId, &CommandRecord)| #[trigger]
        sorted.contains(e) <==> list.contains((*e.0, *e.1)) by {
        sorted.to_multiset_ensures();
        unsorted.to_multiset_ensures();
        assert(sorted.contains(e) <==> sorted.to_multiset().count(e) > 0);
        assert(unsorted.contains(e) <==> unsorted.to_multiset().count(e) > 0);
        if unsorted.contains(e) {
            let i = choose|i: int| 0 <= i < unsorted.len() && unsorted[i] == e;
            assert(unsorted.unref()[i] == (*e.0, *e.1));
        }
        if list.contains((*e.0, *e.1)) {
            let i = choose|i: int| 0 <= i < list.len() && list[i] == (*e.0, *e.1);
            assert(unsorted.unref()[i] == (*e.0, *e.1));
            assert(unsorted[i] == e);
        }
    }
    assert forall|i: int| 0 <= i < sorted.len() implies row(slab@, *(#[trigger] sorted[i]).0).record
        == Some(*sorted[i].1) by {
        let e = sorted[i];
        assert(sorted.contains(e));
        let at = choose|at: int|
            0 <= at < slots.len() && (#[trigger] slots[at]).command == *e.0 && slots[at].record
                == Some(*e.1);
        assert(slab.index@[*e.0] == at);
    }
    assert forall|c: CommandId| #[trigger] recorded(slab@).contains(c) implies names(
        sorted,
    ).contains(c) by {
        let at = slab.index@[c] as int;
        let r = slots[at].record->0;
        assert(slots[at].command == c);
        assert(list.contains((c, r)));
        assert(sorted.contains((&c, &r)));
        let i = choose|i: int| 0 <= i < sorted.len() && sorted[i] == (&c, &r);
        assert(names(sorted)[i] == c);
    }
    assert(sorted.no_duplicates()) by {
        assert(unsorted.no_duplicates()) by {
            assert forall|i: int, j: int|
                0 <= i < unsorted.len() && 0 <= j < unsorted.len() && i != j implies unsorted[i]
                != unsorted[j] by {
                assert(unsorted.unref()[i] == list[i]);
                assert(unsorted.unref()[j] == list[j]);
            }
        }
        unsorted.lemma_multiset_has_no_duplicates();
        sorted.lemma_multiset_has_no_duplicates_conv();
    }
    assert forall|i: int, j: int|
        #![trigger names(sorted)[i], names(sorted)[j]]
        0 <= i < j < sorted.len() implies names(sorted)[i].cmp_spec(&names(sorted)[j]) is Less by {
        let (a, b) = (sorted[i], sorted[j]);
        assert(key_le(key, a, b));
        assert(key.ensures((&a,), *a.0));
        assert(key.ensures((&b,), *b.0));
        if *a.0 == *b.0 {
            assert(row(slab@, *a.0).record == Some(*a.1));
            assert(row(slab@, *b.0).record == Some(*b.1));
            assert(a == b);
        }
        lemma_not_greater(*a.0, *b.0);
    }
}

/// Of two commands in order, the first is less unless they are one.
pub proof fn lemma_not_greater(a: CommandId, b: CommandId)
    requires
        a.cmp_spec(&b) != core::cmp::Ordering::Greater,
        a != b,
    ensures
        a.cmp_spec(&b) is Less,
{
    broadcast use laws;

    assert(obeys_cmp::<CommandId>());
    assert(vstd::laws_cmp::obeys_cmp_concrete_eq::<CommandId>());
    reveal(vstd::laws_cmp::obeys_cmp_ord);
}

/// What an entry of a report says of a command's record.
pub open spec fn entry_of(record: CommandRecord, entry: ReportEntry) -> bool {
    &&& entry.phase == record.phase
    &&& entry.deps@ == record.deps@
    &&& entry.path == record.path
    &&& same_paths(record.paths@, entry.paths@)
    &&& same_keys(record.keys@, entry.keys@)
    &&& entry.seqnum == (match record.synced_seq {
        Some(seqnum) => seqnum,
        None => 0,
    })
    &&& entry.payload_present
    &&& entry.admission == record.payload
}

pub open spec fn reportable(rows: Rows, c: CommandId) -> bool {
    match row(rows, c).record {
        Some(record) => record.payload is Some,
        None => false,
    }
}

pub open spec fn reported(entries: Seq<ReportEntry>) -> Seq<CommandId> {
    entries.map_values(|e: ReportEntry| e.command)
}

/// `entries` is every command with a durable record that holds its payload,
/// each once and by identity, as that record has it.
pub open spec fn reports_rows(rows: Rows, entries: Seq<ReportEntry>) -> bool {
    &&& increasing(reported(entries))
    &&& forall|i: int|
        0 <= i < entries.len() ==> reportable(rows, (#[trigger] entries[i]).command) && entry_of(
            row(rows, entries[i].command).record->0,
            entries[i],
        )
    &&& forall|c: CommandId| #[trigger] reportable(rows, c) ==> reported(entries).contains(c)
}

/// `entries` is what the first `listed` of the records say.
pub open spec fn reports_listed(
    listed: Seq<(&CommandId, &CommandRecord)>,
    entries: Seq<ReportEntry>,
) -> bool
    decreases listed.len(),
{
    if listed.len() == 0 {
        entries.len() == 0
    } else if listed.last().1.payload is Some {
        &&& entries.len() > 0
        &&& entries.last().command == *listed.last().0
        &&& entry_of(*listed.last().1, entries.last())
        &&& reports_listed(listed.drop_last(), entries.drop_last())
    } else {
        reports_listed(listed.drop_last(), entries)
    }
}

// ---- A batch and its completion ----
/// The first command the batch under `b` writes.
pub open spec fn first_of(ledger: Ledger, b: BarrierId) -> Option<CommandId> {
    if ledger.batch(b).len() == 0 {
        None
    } else {
        Some(ledger.batch(b)[0].0)
    }
}

pub proof fn lemma_one_more_written(rows: Rows, writes: Writes, i: int, sequence: LocalJournalSeq)
    requires
        0 <= i < writes.len(),
    ensures
        all_written(rows, writes.take(i + 1), sequence) == written(
            all_written(rows, writes.take(i), sequence),
            writes[i].0,
            writes[i].1,
            sequence,
        ),
{
    assert(writes.take(i + 1).drop_last() =~= writes.take(i));
}

pub proof fn lemma_written_in_turn(rows: Rows, a: Writes, b: Writes, sequence: LocalJournalSeq)
    ensures
        all_written(rows, a + b, sequence) == all_written(
            all_written(rows, a, sequence),
            b,
            sequence,
        ),
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
    } else {
        assert((a + b).drop_last() =~= a + b.drop_last());
        lemma_written_in_turn(rows, a, b.drop_last(), sequence);
    }
}

// ---- The newest write in flight ----
/// `listed` is each batch of `map` with its barrier, in the barriers' order.
pub open spec fn walks<V>(map: Map<BarrierId, V>, listed: Seq<(&BarrierId, &V)>) -> bool {
    &&& forall|i: int, j: int|
        0 <= i < j < listed.len() ==> (#[trigger] listed[i]).0.cmp_spec(
            (#[trigger] listed[j]).0,
        ) is Less
    &&& forall|i: int|
        0 <= i < listed.len() ==> map.contains_key(*(#[trigger] listed[i]).0) && map[*listed[i].0]
            == *listed[i].1
    &&& forall|b: BarrierId| #[trigger]
        map.contains_key(b) ==> exists|i: int|
            0 <= i < listed.len() && *(#[trigger] listed[i]).0 == b
}

pub proof fn lemma_walks<V>(map: Map<BarrierId, V>, listed: Seq<(&BarrierId, &V)>)
    requires
        forall|i: int|
            0 <= i < listed.len() ==> map.contains_key(*(#[trigger] listed[i]).0)
                && map[*listed[i].0] == *listed[i].1,
        forall|b: BarrierId| #[trigger] map.contains_key(b) ==> listed.contains((&b, &map[b])),
        increasing_seq(listed.map_values(|kv: (&BarrierId, &V)| *kv.0)),
    ensures
        walks(map, listed),
{
    broadcast use laws;
    broadcast use vstd::std_specs::btree::axiom_increasing_seq_meaning;

    let order = listed.map_values(|kv: (&BarrierId, &V)| *kv.0);
    assert(obeys_cmp::<BarrierId>());
    assert forall|i: int, j: int| 0 <= i < j < listed.len() implies (
    #[trigger] listed[i]).0.cmp_spec((#[trigger] listed[j]).0) is Less by {
        assert(order[i].cmp_spec(&order[j]) is Less);
    }
    assert forall|b: BarrierId| #[trigger] map.contains_key(b) implies exists|i: int|
        0 <= i < listed.len() && *(#[trigger] listed[i]).0 == b by {
        let i = choose|i: int| 0 <= i < listed.len() && listed[i] == (&b, &map[b]);
        assert(*listed[i].0 == b);
    }
}

/// `record` is what the newest of the first `count` batches that write `c`
/// writes, and `at` is that batch.
pub open spec fn newest_before(
    listed: Seq<(&BarrierId, &Vec<(CommandId, CommandRecord)>)>,
    count: int,
    c: CommandId,
    at: int,
    record: Option<CommandRecord>,
) -> bool {
    match record {
        Some(record) => {
            &&& 0 <= at < count
            &&& last_write(listed[at].1@, c) == Some(record)
            &&& forall|i: int| at < i < count ==> last_write((#[trigger] listed[i]).1@, c) is None
        },
        None => forall|i: int| 0 <= i < count ==> last_write((#[trigger] listed[i]).1@, c) is None,
    }
}

pub(in crate::summary) proof fn lemma_walk_finds_newest(
    ledger: DurableLedger,
    listed: Seq<(&BarrierId, &Vec<(CommandId, CommandRecord)>)>,
    c: CommandId,
    at: int,
    record: Option<CommandRecord>,
)
    requires
        walks(ledger.staged@, listed),
        newest_before(listed, listed.len() as int, c, at, record),
    ensures
        newest_staged(ledger@.staged, c, record),
        record is Some <==> ledger@.is_staged(c),
{
    let staged = ledger@.staged;
    match record {
        Some(record) => {
            let b = *listed[at].0;
            assert(staged.contains_key(b));
            assert(staged[b] == listed[at].1@);
            assert forall|other: BarrierId| #[trigger]
                staged.contains_key(other) && last_write(staged[other], c) is Some implies other
                == b || other.cmp_spec(&b) is Less by {
                let i = choose|i: int| 0 <= i < listed.len() && *(#[trigger] listed[i]).0 == other;
                assert(staged[other] == listed[i].1@);
            }
            assert(stages_newest(staged, c, b, record));
        },
        None => {
            assert forall|b: BarrierId| #[trigger] staged.contains_key(b) implies last_write(
                staged[b],
                c,
            ) is None by {
                let i = choose|i: int| 0 <= i < listed.len() && *(#[trigger] listed[i]).0 == b;
                assert(staged[b] == listed[i].1@);
            }
        },
    }
}

pub open spec fn walks_keys<V>(map: Map<BarrierId, V>, listed: Seq<&BarrierId>) -> bool {
    &&& listed.unref().no_duplicates()
    &&& listed.unref().to_set() == map.dom()
}

/// `out` is each barrier of `first` or `second`, once.
pub open spec fn either_once(
    out: Seq<BarrierId>,
    first: Seq<BarrierId>,
    second: Seq<BarrierId>,
) -> bool {
    &&& out.no_duplicates()
    &&& forall|b: BarrierId| #[trigger] out.contains(b) <==> first.contains(b) || second.contains(b)
}

pub proof fn lemma_either_one_more(
    out: Seq<BarrierId>,
    first: Seq<BarrierId>,
    second: Seq<BarrierId>,
    i: int,
)
    requires
        0 <= i < second.len(),
        second.no_duplicates(),
        either_once(out, first, second.take(i)),
    ensures
        first.contains(second[i]) ==> either_once(out, first, second.take(i + 1)),
        !first.contains(second[i]) ==> either_once(out.push(second[i]), first, second.take(i + 1)),
{
    let b = second[i];
    assert(second.take(i + 1) =~= second.take(i).push(b));
    assert forall|other: BarrierId| #[trigger]
        second.take(i + 1).contains(other) <==> second.take(i).contains(other) || other == b by {
        lemma_push_contains(second.take(i), b);
    }
    assert(!second.take(i).contains(b));
    lemma_push_contains(out, b);
    if !first.contains(b) {
        assert(!out.contains(b));
        assert forall|i: int, j: int|
            0 <= i < out.len() + 1 && 0 <= j < out.len() + 1 && i != j implies out.push(b)[i]
            != out.push(b)[j] by {
            if i < out.len() {
                assert(out.contains(out[i]));
            }
            if j < out.len() {
                assert(out.contains(out[j]));
            }
        }
    }
}

/// One more of `before` is looked at.
pub proof fn lemma_rotated_one<F: Fn(&CommandId) -> bool>(
    before: Seq<CommandId>,
    now: Seq<CommandId>,
    done: int,
    keep: F,
    kept: bool,
)
    requires
        0 <= done < before.len(),
        rotated(before, now, done, keep),
        keep.ensures((&now[0],), kept),
    ensures
        rotated(
            before,
            if kept {
                now.drop_first().push(now[0])
            } else {
                now.drop_first()
            },
            done + 1,
            keep,
        ),
{
    let rest = before.len() - done;
    let after = if kept {
        now.drop_first().push(now[0])
    } else {
        now.drop_first()
    };
    assert(now.take(rest)[0] == before.skip(done)[0]);
    assert(after.take(rest - 1) =~= now.take(rest).drop_first());
    assert(before.skip(done + 1) =~= before.skip(done).drop_first());
    assert(before.take(done + 1).drop_last() =~= before.take(done));
    if kept {
        assert(after.skip(rest - 1).drop_last() =~= now.skip(rest));
    } else {
        assert(after.skip(rest - 1) =~= now.skip(rest));
    }
}

/// The entry `e` says the `i`th record listed, which holds its payload.
pub open spec fn says(listed: Seq<(&CommandId, &CommandRecord)>, i: int, e: ReportEntry) -> bool {
    &&& 0 <= i < listed.len()
    &&& *listed[i].0 == e.command
    &&& listed[i].1.payload is Some
    &&& entry_of(*listed[i].1, e)
}

/// Each entry says a listed record that holds its payload, at the place `at`
/// has for it, and each of those records has its entry.
pub open spec fn matched(
    listed: Seq<(&CommandId, &CommandRecord)>,
    entries: Seq<ReportEntry>,
    at: Seq<int>,
) -> bool {
    &&& at.len() == entries.len()
    &&& forall|j: int| 0 <= j < entries.len() ==> says(listed, #[trigger] at[j], entries[j])
    &&& forall|j: int, k: int|
        0 <= j < k < entries.len() ==> (#[trigger] at[j]) < (#[trigger] at[k])
    &&& forall|i: int|
        0 <= i < listed.len() && (#[trigger] listed[i]).1.payload is Some ==> at.contains(i)
}

pub proof fn lemma_matched(
    listed: Seq<(&CommandId, &CommandRecord)>,
    entries: Seq<ReportEntry>,
) -> (at: Seq<int>)
    requires
        reports_listed(listed, entries),
    ensures
        matched(listed, entries, at),
    decreases listed.len(),
{
    if listed.len() == 0 {
        Seq::empty()
    } else {
        let before = listed.drop_last();
        let n = before.len() as int;
        if listed.last().1.payload is Some {
            let said = entries.drop_last();
            let earlier = lemma_matched(before, said);
            let at = earlier.push(n);
            assert forall|j: int| 0 <= j < entries.len() implies says(
                listed,
                #[trigger] at[j],
                entries[j],
            ) by {
                if j < said.len() {
                    assert(says(before, earlier[j], said[j]));
                }
            }
            assert forall|j: int, k: int| 0 <= j < k < entries.len() implies (#[trigger] at[j]) < (
            #[trigger] at[k]) by {
                assert(says(before, earlier[j], said[j]));
                if k < said.len() {
                    assert(earlier[j] < earlier[k]);
                }
            }
            lemma_push_contains(earlier, n);
            assert forall|i: int|
                0 <= i < listed.len() && (
                #[trigger] listed[i]).1.payload is Some implies at.contains(i) by {
                if i < n {
                    assert(before[i] == listed[i]);
                }
            }
            at
        } else {
            let at = lemma_matched(before, entries);
            assert forall|j: int| 0 <= j < entries.len() implies says(
                listed,
                #[trigger] at[j],
                entries[j],
            ) by {
                assert(says(before, at[j], entries[j]));
            }
            assert forall|i: int|
                0 <= i < listed.len() && (
                #[trigger] listed[i]).1.payload is Some implies at.contains(i) by {
                assert(before[i] == listed[i]);
            }
            at
        }
    }
}

/// The entries said of every record are those of the rows.
pub proof fn lemma_reports_listed(
    rows: Rows,
    listed: Seq<(&CommandId, &CommandRecord)>,
    entries: Seq<ReportEntry>,
)
    requires
        lists_records(rows, listed),
        reports_listed(listed, entries),
    ensures
        reports_rows(rows, entries),
{
    let at = lemma_matched(listed, entries);
    assert forall|i: int, j: int|
        #![trigger reported(entries)[i], reported(entries)[j]]
        0 <= i < j < entries.len() implies reported(entries)[i].cmp_spec(
        &reported(entries)[j],
    ) is Less by {
        assert(at[i] < at[j]);
        assert(says(listed, at[i], entries[i]));
        assert(says(listed, at[j], entries[j]));
        assert(names(listed)[at[i]] == entries[i].command);
        assert(names(listed)[at[j]] == entries[j].command);
    }
    assert forall|i: int| 0 <= i < entries.len() implies reportable(
        rows,
        (#[trigger] entries[i]).command,
    ) && entry_of(row(rows, entries[i].command).record->0, entries[i]) by {
        assert(says(listed, at[i], entries[i]));
    }
    assert forall|c: CommandId| #[trigger] reportable(rows, c) implies reported(entries).contains(
        c,
    ) by {
        assert(recorded(rows).contains(c));
        let i = choose|i: int| 0 <= i < names(listed).len() && names(listed)[i] == c;
        assert(*listed[i].0 == c);
        let j = choose|j: int| 0 <= j < at.len() && at[j] == i;
        assert(says(listed, at[j], entries[j]));
        assert(reported(entries)[j] == c);
    }
}

// ---- What the ledger says after completions in any order ----
/// What `writes` leaves of `c`'s record, if it writes or removes it.
pub open spec fn last_of(writes: Writes, c: CommandId) -> Option<Option<CommandRecord>>
    decreases writes.len(),
{
    if writes.len() == 0 {
        None
    } else if writes.last().0 == c {
        Some(writes.last().1)
    } else {
        last_of(writes.drop_last(), c)
    }
}

pub proof fn lemma_all_written(rows: Rows, writes: Writes, sequence: LocalJournalSeq, c: CommandId)
    ensures
        row(all_written(rows, writes, sequence), c) == match last_of(writes, c) {
            Some(record) if !later(row(rows, c), sequence) => Row {
                record,
                sequence: Some(sequence),
            },
            _ => row(rows, c),
        },
    decreases writes.len(),
{
    if writes.len() > 0 {
        lemma_all_written(rows, writes.drop_last(), sequence, c);
    }
}

/// `row` was written by a batch later than `sequence`.
pub open spec fn later(row: Row, sequence: LocalJournalSeq) -> bool {
    match row.sequence {
        Some(seen) => seen@ > sequence@,
        None => false,
    }
}

/// A batch that became durable, and where in the journal.
pub struct Completion {
    pub writes: Writes,
    pub sequence: LocalJournalSeq,
}

impl Completion {
    pub open spec fn writes_to(self, c: CommandId) -> bool {
        last_of(self.writes, c) is Some
    }
}

/// `run` is a ledger over time, for `c`: at each step a batch completed
/// ([`Ledger::complete`]), or `c`'s row is as it was.
pub open spec fn completes(run: Seq<Ledger>, steps: Seq<Option<Completion>>, c: CommandId) -> bool {
    &&& run.len() == steps.len() + 1
    &&& forall|i: int| 0 <= i < steps.len() ==> #[trigger] step_completes(run, steps, i, c)
}

pub open spec fn step_completes(
    run: Seq<Ledger>,
    steps: Seq<Option<Completion>>,
    i: int,
    c: CommandId,
) -> bool {
    match steps[i] {
        Some(done) => run[i + 1].rows == all_written(run[i].rows, done.writes, done.sequence),
        None => row(run[i + 1].rows, c) == row(run[i].rows, c),
    }
}

/// `done` is the step's completion, and it writes or removes `c`.
pub open spec fn step_writes(steps: Seq<Option<Completion>>, i: int, c: CommandId) -> bool {
    match steps[i] {
        Some(done) => done.writes_to(c),
        None => false,
    }
}

/// Completions arrive in any order, and each command's record is what the batch
/// latest in the journal made of it. The premises: `newest` writes or removes
/// `c`, every other batch of the run that does is at a lower sequence, and so
/// was whatever wrote `c`'s row before the run. A step that forgets `c` isn't
/// one of [`completes`]'s: forgetting drops the sequence too.
pub proof fn theorem_newest_completion_wins(
    run: Seq<Ledger>,
    steps: Seq<Option<Completion>>,
    c: CommandId,
    newest: int,
)
    requires
        completes(run, steps, c),
        0 <= newest < steps.len(),
        step_writes(steps, newest, c),
        !later(run[0].row_of(c), steps[newest]->Some_0.sequence),
        forall|i: int|
            0 <= i < steps.len() && i != newest && #[trigger] step_writes(steps, i, c)
                ==> steps[i]->Some_0.sequence@ < steps[newest]->Some_0.sequence@,
    ensures
        run.last().row_of(c) == (Row {
            record: last_of(steps[newest]->Some_0.writes, c)->Some_0,
            sequence: Some(steps[newest]->Some_0.sequence),
        }),
{
    lemma_newest_so_far(run, steps, c, newest, steps.len() as int);
}

proof fn lemma_newest_so_far(
    run: Seq<Ledger>,
    steps: Seq<Option<Completion>>,
    c: CommandId,
    newest: int,
    n: int,
)
    requires
        completes(run, steps, c),
        0 <= newest < steps.len(),
        step_writes(steps, newest, c),
        !later(run[0].row_of(c), steps[newest]->Some_0.sequence),
        forall|i: int|
            0 <= i < steps.len() && i != newest && #[trigger] step_writes(steps, i, c)
                ==> steps[i]->Some_0.sequence@ < steps[newest]->Some_0.sequence@,
        0 <= n <= steps.len(),
    ensures
        n <= newest ==> !later(run[n].row_of(c), steps[newest]->Some_0.sequence),
        n > newest ==> run[n].row_of(c) == (Row {
            record: last_of(steps[newest]->Some_0.writes, c)->Some_0,
            sequence: Some(steps[newest]->Some_0.sequence),
        }),
    decreases n,
{
    if n > 0 {
        lemma_newest_so_far(run, steps, c, newest, n - 1);
        assert(step_completes(run, steps, n - 1, c));
        match steps[n - 1] {
            Some(done) => {
                lemma_all_written(run[n - 1].rows, done.writes, done.sequence, c);
                if step_writes(steps, n - 1, c) {
                    assert(run[n].row_of(c) == run[n - 1].row_of(c) || run[n].row_of(c) == Row {
                        record: last_of(done.writes, c)->Some_0,
                        sequence: Some(done.sequence),
                    });
                    if n - 1 == newest {
                        assert(!later(run[n - 1].row_of(c), done.sequence));
                    }
                } else {
                    assert(run[n].row_of(c) == run[n - 1].row_of(c));
                }
            },
            None => {
                assert(run[n].row_of(c) == run[n - 1].row_of(c));
            },
        }
    }
}

} // verus!
