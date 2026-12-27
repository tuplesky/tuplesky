//! Durable recovery summaries and bounded transfer (task-25; design
//! Sections 4.8-4.9, 5.1, 19.3; prototype `fillNewLeaderAckN`).
//!
//! A replica's report for a new ballot is built from its *durable ledger*:
//! the command records whose batches completed `JournalDurable`, never
//! from in-memory phases or from a projection that may lag behind the
//! journal. A vote whose batch has not completed is not a stable vote and
//! is absent from the report; a placeholder without payload is never a
//! report entry. The report travels in bounded pages that bind the
//! transfer (replica, ballot), the page number, the total and a digest;
//! an assembler counts a report only when every page arrived intact, and
//! refuses advertised totals beyond the bound.
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;

use coord_core::effect::BarrierId;
use coord_types::ids::{Ballot, LocalJournalSeq, ReplicaId};
use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::commands::{CommandRecord, copied_keys, copied_paths, copied_record};
use crate::index::{CommandMap, keep_in_map};
use crate::recovery::{RecoveryReport, ReportEntry};

pub(crate) mod pages;
#[cfg(verus_keep_ghost)]
pub mod proof;
pub use pages::{
    MAX_PAGE_ASK, MAX_PAGE_ENTRIES, MAX_REPORT_PAGES, PageError, ReportAssembler, ReportPage,
    ServedReport, paginate,
};
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// The durable ledger's records and the journal sequence each was last
/// written at, in one vector reached through a digest index (task-d128,
/// TIP-0001 P2a). A slot holds a command's sequence while its record is
/// removed, as the two ordered maps this replaces did, until the ledger
/// forgets the command. The vector is kept dense: forgetting moves the
/// last slot into the hole and re-points its index entry, so a sweep
/// walks what the ledger holds now, never the largest backlog it has
/// held (#403 review). Positions are local, as [`crate::commands`]'s
/// are: none leaves the slab or outlives the call that read it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
struct LedgerSlab {
    index: CommandMap<usize>,
    slots: Vec<LedgerSlot>,
    /// How many slots hold a record (the rest hold only a sequence).
    records: usize,
}

/// One command's place in the ledger: its durable record, if it has one,
/// and the journal sequence it was last written or removed at, if any.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
struct LedgerSlot {
    command: CommandId,
    record: Option<CommandRecord>,
    sequence: Option<LocalJournalSeq>,
}

impl Default for LedgerSlab {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LedgerSlab {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Rows::empty(),
    ))]
    fn new() -> Self {
        let slab = Self {
            index: CommandMap::new(),
            slots: Vec::new(),
            records: 0,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(slab@ =~= Rows::empty());
            assert(recorded(slab@) =~= Set::empty());
        }
        slab
    }

    /// Give `command` its place in the ledger, or change what is there.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.insert(command, Row { record, sequence }),
    ))]
    fn place(
        &mut self,
        command: CommandId,
        record: Option<CommandRecord>,
        sequence: Option<LocalJournalSeq>,
    ) {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_recorded_insert(self@, command, Row { record, sequence });
        }
        let held = record.is_some();
        match self.index.get(&command) {
            Some(&slot) => {
                if self.slots[slot].record.is_some() {
                    self.records -= 1;
                }
                self.slots[slot] = LedgerSlot {
                    command,
                    record,
                    sequence,
                };
            }
            None => {
                self.index.insert(command, self.slots.len());
                self.slots.push(LedgerSlot {
                    command,
                    record,
                    sequence,
                });
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.insert(command, Row { record, sequence }));
            lemma_recorded_within(*self);
            assert(self.slots@.len() == self.slots.len());
        }
        if held {
            self.records += 1;
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            match r {
                Some(record) => row(self@, *command).record == Some(*record),
                None => row(self@, *command).record is None,
            },
    ))]
    fn get(&self, command: &CommandId) -> Option<&CommandRecord> {
        let &slot = self.index.get(command)?;
        self.slots[slot].record.as_ref()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == (row(self@, *command).record is Some),
    ))]
    fn contains_key(&self, command: &CommandId) -> bool {
        self.get(command).is_some()
    }

    /// The journal sequence `command` was last written or removed at.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == row(self@, *command).sequence,
    ))]
    fn sequence(&self, command: &CommandId) -> Option<LocalJournalSeq> {
        let &slot = self.index.get(command)?;
        self.slots[slot].sequence
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == recorded(self@).len(),
    ))]
    fn len(&self) -> usize {
        self.records
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == (recorded(self@).len() == 0),
    ))]
    fn is_empty(&self) -> bool {
        self.records == 0
    }

    /// Every durable record in identity order, as the ordered map this
    /// slab replaced gave them (task-d128): a recovery report's entries
    /// and every other walk a caller sees. A cold path's cost: one sort.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures lists_records(self@, r@),
    ))]
    fn sorted(&self) -> Vec<(&CommandId, &CommandRecord)> {
        let mut sorted: Vec<(&CommandId, &CommandRecord)> = Vec::with_capacity(self.records);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(sorted@.unref() =~= collected(self.slots@.take(0)));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq().unref() == self.slots@,
                collects(self.slots@.take(iter.index()), sorted@),
        ))]
        for slot in self.slots.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_collects_one(self.slots@, iter.index());
            }
            if let Some(record) = slot.record.as_ref() {
                sorted.push((&slot.command, record));
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(sorted@.unref() =~= collected(self.slots@.take(iter.index() + 1)));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost unsorted = sorted@;
        }
        let key = specified!((c: CommandId => ensures c == *entry.0)
            |entry: &(&CommandId, &CommandRecord)| -> CommandId { *entry.0 });
        sorted.sort_unstable_by_key(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.slots@.take(self.slots@.len() as int) =~= self.slots@);
            lemma_collected_records(*self, unsorted, sorted@, key);
        }
        sorted
    }

    /// Set `command`'s record, leaving its sequence as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.insert(command, Row {
                record: Some(record),
                sequence: row(old(self)@, command).sequence,
            }),
    ))]
    fn set_record(&mut self, command: CommandId, record: CommandRecord) {
        let sequence = self.sequence(&command);
        self.place(command, Some(record), sequence);
    }

    /// A batch at `journal_seq` made `record` (or its removal, `None`)
    /// durable: taken unless a later batch already wrote the command.
    /// Distinct batches never share a sequence. A removal keeps the
    /// sequence, so an older completion arriving later is still ignored.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == written(old(self)@, command, record, journal_seq),
    ))]
    fn apply_durable(
        &mut self,
        command: CommandId,
        journal_seq: LocalJournalSeq,
        record: Option<CommandRecord>,
    ) {
        let later = match self.sequence(&command) {
            Some(seen) => seen > journal_seq,
            None => false,
        };
        if later {
            return;
        }
        self.place(command, record, Some(journal_seq));
    }

    /// Forget the slot at `slot`: the last slot takes its place.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            slot < old(self).slots@.len(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.remove(old(self).slots@[slot as int].command),
            final(self).slots@ == old(self).slots@.update(
                slot as int,
                old(self).slots@.last(),
            ).drop_last(),
    ))]
    fn remove_at(&mut self, slot: usize) {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_recorded_remove(self@, self.slots@[slot as int].command);
        }
        let gone = self.slots.swap_remove(slot);
        self.index.remove(&gone.command);
        if gone.record.is_some() {
            self.records -= 1;
        }
        if let Some(moved) = self.slots.get(slot) {
            self.index.insert(moved.command, slot);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.remove(gone.command));
        }
    }

    /// Forget `command`: its record and its sequence.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.remove(*command),
    ))]
    fn remove(&mut self, command: &CommandId) {
        if let Some(&slot) = self.index.get(command) {
            self.remove_at(slot);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.remove(*command));
        }
    }

    /// Forget every command `keep` does not keep, in one walk of what the
    /// ledger holds. `keep` is a predicate on the command alone, so the
    /// slots' order changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            forall|c: CommandId| #[trigger] old(self)@.contains_key(c) ==> keep.requires((&c,)),
        ensures
            final(self).inv(),
            forall|c: CommandId| #[trigger] final(self)@.contains_key(c)
                ==> old(self)@.contains_key(c) && final(self)@[c] == old(self)@[c]
                    && keep.ensures((&c,), true),
            forall|c: CommandId| #[trigger] old(self)@.contains_key(c)
                ==> final(self)@.contains_key(c) || keep.ensures((&c,), false),
    ))]
    fn retain<F: Fn(&CommandId) -> bool>(&mut self, keep: &F) {
        let mut slot = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                slot <= self.slots@.len(),
                forall|c: CommandId| #[trigger] old(self)@.contains_key(c)
                    ==> keep.requires((&c,)),
                forall|c: CommandId| #[trigger] self@.contains_key(c)
                    ==> old(self)@.contains_key(c) && self@[c] == old(self)@[c],
                forall|i: int| 0 <= i < slot
                    ==> keep.ensures((&(#[trigger] self.slots@[i]).command,), true),
                forall|c: CommandId| #[trigger] old(self)@.contains_key(c)
                    ==> self@.contains_key(c) || keep.ensures((&c,), false),
            decreases self.slots@.len() - slot,
        ))]
        while slot < self.slots.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@.contains_key(self.slots@[slot as int].command));
            }
            if keep(&self.slots[slot].command) {
                slot += 1;
            } else {
                // The last slot moves here, and is looked at next.
                self.remove_at(slot);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: CommandId| #[trigger] self@.contains_key(c)
                implies keep.ensures((&c,), true) by {
                assert(self.slots@[self.index@[c] as int].command == c);
            }
        }
    }

    /// How many slots the ledger holds, records and sequences alike:
    /// what a sweep walks.
    #[cfg(test)]
    fn slots(&self) -> usize {
        self.slots.len()
    }
}

/// The command whose record a batch wrote first.
#[cfg_attr(verus_keep_ghost, verus_verify, verus_spec(r =>
    ensures r == (if batch@.len() == 0 { None } else { Some(batch@[0].0) }),
))]
fn first_command(batch: &[(CommandId, CommandRecord)]) -> Option<CommandId> {
    if batch.is_empty() {
        None
    } else {
        Some(batch[0].0)
    }
}

/// Command records as they are durable, tracked by the actor itself.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct DurableLedger {
    records: LedgerSlab,
    /// Records a batch in flight writes, by its barrier: usually one, and
    /// several for a Sync that demotes what it leaves out (task-d11).
    staged: BTreeMap<BarrierId, Vec<(CommandId, CommandRecord)>>,
    /// Records a batch in flight deletes, by its barrier (task-d24).
    removals: BTreeMap<BarrierId, Vec<CommandId>>,
    /// How many durable records the last history sweep left, lowered as
    /// records leave otherwise: what the next sweep is measured from
    /// (task-d110).
    swept_at: usize,
    /// History sweeps run since this ledger was restored (task-d110).
    sweeps: u64,
    /// Executions since the last history sweep (task-d110): each may have
    /// made a kept record forgettable.
    executed_since: usize,
    /// The commands executed here, in the order they executed, whose
    /// history the owner has not dropped yet (task-d111's cut (d)). The
    /// table forgets in that order: a command is forgotten once enough
    /// executions are durable past it and it has left the window of
    /// recent retirements. So the owner drops a forgotten command's
    /// entries from the front of this queue, one at a time, as it
    /// executes others, and a history sweep walks every map only as a
    /// backstop.
    forget_queue: VecDeque<CommandId>,
    /// Commands that left `forget_queue` unforgotten, to keep it
    /// bounded: only a history sweep drops their history, once the table
    /// forgets them.
    forgets_skipped: u64,
    /// The commands the queue let go unforgotten that no sweep has
    /// dropped yet, in the order it let them go: their history is a
    /// sweep's to drop, and without one owed, a ledger kept small by
    /// forgetting in order might never come due again (#221 review).
    /// Once the table forgets the last of them, a history sweep is due,
    /// whatever the ledger's size. The table mostly forgets in execution
    /// order, so that sweep drops the earlier ones too. It doesn't
    /// always: catch-up retires a pulled command as soon as it executes,
    /// while one executed before it in the usual way waits for the
    /// table's reclaim. An earlier one the sweep keeps stays here, and
    /// the last of those is owed the next sweep.
    owed: VecDeque<CommandId>,
    /// Retry keys bound to a command with no payload here to find them by
    /// (an exact duplicate presented after an earlier boot's rows, or a
    /// transferred payload whose binding was not kept): dropped with the
    /// command's history in order, as its payload's key would be (#221
    /// review). Only those, so it stays small.
    bare_bindings: BTreeMap<CommandId, RetryKey>,
    /// Executions noted since this ledger was made, for the owner's debug
    /// checks of its forgetting.
    executions: u64,
}

impl Default for DurableLedger {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DurableLedger {
    /// Empty ledger.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Ledger::empty(),
    ))]
    pub fn new() -> Self {
        let ledger = DurableLedger {
            records: LedgerSlab::new(),
            staged: BTreeMap::new(),
            removals: BTreeMap::new(),
            swept_at: 0,
            sweeps: 0,
            executed_since: 0,
            forget_queue: VecDeque::new(),
            forgets_skipped: 0,
            owed: VecDeque::new(),
            bare_bindings: BTreeMap::new(),
            executions: 0,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ledger@.staged =~= Map::empty());
            assert(ledger@.removals =~= Map::empty());
        }
        ledger
    }

    /// A ledger of the durable rows `rows`, the last one of each command.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == (Ledger { rows: r@.rows, ..Ledger::empty() }),
            restores_rows(rows@, r@.rows),
    ))]
    pub(crate) fn restored(rows: &[(CommandId, CommandRecord)]) -> Self {
        let mut ledger = DurableLedger::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == rows@,
                ledger.inv(),
                ledger@ == (Ledger { rows: ledger@.rows, ..Ledger::empty() }),
                restores_rows(rows@.take(iter.index()), ledger@.rows),
        ))]
        for (command, record) in rows {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rows@.take(iter.index() + 1).drop_last() =~= rows@.take(iter.index()));
            }
            ledger.restore_row(*command, copied_record(record));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rows@.take(rows@.len() as int) =~= rows@);
        }
        ledger
    }

    /// `record` is `command`'s durable row, read after a crash.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Ledger {
                rows: old(self)@.rows.insert(command, Row {
                    record: Some(record),
                    sequence: row(old(self)@.rows, command).sequence,
                }),
                ..old(self)@
            }),
    ))]
    fn restore_row(&mut self, command: CommandId, record: CommandRecord) {
        self.records.set_record(command, record);
    }

    /// A batch writing `record` for `command` was submitted under `barrier`.
    /// A batch that writes several records stages each.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.stage(barrier, command, record),
    ))]
    pub fn stage(&mut self, barrier: BarrierId, command: CommandId, record: CommandRecord) {
        match self.staged.get_mut(&barrier) {
            Some(batch) => batch.push((command, record)),
            None => {
                self.staged.insert(barrier, alloc::vec![(command, record)]);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.staged =~~= old(self)@.stage(barrier, command, record).staged);
        }
    }

    /// The batch under `barrier` is durable at `journal_seq`: its record is
    /// now a fact. Completions may arrive in any order, so an older one
    /// never replaces what a newer batch already wrote; the journal
    /// sequence, not the callback order, says which record is newer.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.complete(barrier, journal_seq),
            r == first_of(old(self)@, barrier),
    ))]
    pub fn durable(
        &mut self,
        barrier: BarrierId,
        journal_seq: LocalJournalSeq,
    ) -> Option<CommandId> {
        let removed = self.removals.remove(&barrier).unwrap_or_default();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(removed@ =~= old(self)@.removed(barrier));
            assert(self@.removals =~= old(self)@.removals.remove(barrier));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq().unref() == removed@,
                removed@ == old(self)@.removed(barrier),
                self@ == (Ledger {
                    removals: old(self)@.removals.remove(barrier),
                    rows: all_written(
                        old(self)@.rows,
                        removal_writes(removed@).take(iter.index()),
                        journal_seq,
                    ),
                    ..old(self)@
                }),
        ))]
        for command in removed.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_one_more_written(
                    old(self)@.rows, removal_writes(removed@), iter.index(), journal_seq);
            }
            self.records.apply_durable(*command, journal_seq, None);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost after_removals = self@.rows;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let writes = removal_writes(removed@);
            assert(writes.take(writes.len() as int) =~= writes);
            lemma_written_in_turn(
                old(self)@.rows,
                writes,
                record_writes(old(self)@.batch(barrier)),
                journal_seq,
            );
            assert(old(self)@.writes(barrier)
                =~= writes + record_writes(old(self)@.batch(barrier)));
        }
        let staged = match self.staged.remove(&barrier) {
            Some(staged) => staged,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self@.staged =~= old(self)@.staged.remove(barrier));
                }
                return None;
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(staged@ =~= old(self)@.batch(barrier));
            assert(self@.staged =~= old(self)@.staged.remove(barrier));
        }
        let first = first_command(&staged);
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq() == old(self)@.batch(barrier),
                self@ == (Ledger {
                    removals: old(self)@.removals.remove(barrier),
                    staged: old(self)@.staged.remove(barrier),
                    rows: all_written(
                        after_removals,
                        record_writes(iter.seq()).take(iter.index()),
                        journal_seq,
                    ),
                    ..old(self)@
                }),
        ))]
        for (command, record) in staged {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_one_more_written(
                    after_removals, record_writes(iter.seq()), iter.index(), journal_seq);
            }
            self.records
                .apply_durable(command, journal_seq, Some(record));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let writes = record_writes(old(self)@.batch(barrier));
            assert(writes.take(writes.len() as int) =~= writes);
        }
        first
    }

    /// The batch under `barrier` failed: nothing became durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.fail(barrier),
            r == first_of(old(self)@, barrier),
    ))]
    pub fn failed(&mut self, barrier: BarrierId) -> Option<CommandId> {
        first_command(&self.failed_rows(barrier))
    }

    /// [`DurableLedger::failed`], giving back the records the batch
    /// staged, in order: a batch presented again unchanged under a new
    /// barrier stages them again there (`Leader::retry_proposal`).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.fail(barrier),
            r@ == old(self)@.batch(barrier),
    ))]
    pub fn failed_rows(&mut self, barrier: BarrierId) -> Vec<(CommandId, CommandRecord)> {
        self.removals.remove(&barrier);
        let rows = self.staged.remove(&barrier).unwrap_or_default();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.removals =~= old(self)@.removals.remove(barrier));
            assert(self@.staged =~= old(self)@.staged.remove(barrier));
            assert(rows@ =~= old(self)@.batch(barrier));
        }
        rows
    }

    /// [`DurableLedger::durable`], first clearing task-d124's note of an
    /// execution over a failed row for each command the batch writes
    /// again ([`CommandTable::row_written`]). The leader's storage arm and
    /// the follower's both come here (#349 follow-up), so a note made in
    /// one role is cleared in the other.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(table).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.complete(barrier, journal_seq),
            r == first_of(old(self)@, barrier),
            final(table).inv(),
            final(table)@ == old(table)@,
    ))]
    pub fn durable_noting(
        &mut self,
        barrier: BarrierId,
        journal_seq: LocalJournalSeq,
        table: &mut crate::commands::CommandTable,
    ) -> Option<CommandId> {
        if table.executed_over_failed_any() {
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    table.inv(),
                    table@ == old(table)@,
            ))]
            for c in self.staged_commands(&barrier) {
                table.row_written(&c);
            }
        }
        self.durable(barrier, journal_seq)
    }

    /// [`DurableLedger::failed_rows`], noting for task-d124's check each
    /// command whose newest row the failed batch held
    /// ([`CommandTable::row_failed`]): an execution of it not yet durable
    /// is over a row the journal will not hold. The leader's storage arm
    /// and the follower's both come here (#349 follow-up).
    ///
    /// The test is on the rows, not on the table's record, which an
    /// executed command may no longer have (protocol_sim row 22, five
    /// voters, seed 391). The rows are read only with debug assertions,
    /// where the check is kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(table).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.fail(barrier),
            r@ == old(self)@.batch(barrier),
            final(table).inv(),
            final(table)@ == old(table)@,
    ))]
    pub fn failed_noting(
        &mut self,
        barrier: BarrierId,
        table: &mut crate::commands::CommandTable,
    ) -> Vec<(CommandId, CommandRecord)> {
        let newest: Vec<Option<CommandRecord>> = if cfg!(debug_assertions) {
            self.newest_of_batch(&barrier)
        } else {
            Vec::new()
        };
        let rows = self.failed_rows(barrier);
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                table.inv(),
                table@ == old(table)@,
        ))]
        for ((c, _), was) in rows.iter().zip(newest.iter()) {
            let same = match (was, self.newest(c)) {
                (Some(a), Some(b)) => {
                    a.payload == b.payload && crate::vote::same_set(&a.deps, &b.deps)
                }
                (None, None) => true,
                _ => false,
            };
            if !same {
                table.row_failed(*c);
            }
        }
        rows
    }

    /// The newest record of each command the batch under `barrier` writes,
    /// in the batch's order.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.inv(),
    ))]
    fn newest_of_batch(&self, barrier: &BarrierId) -> Vec<Option<CommandRecord>> {
        let mut newest = Vec::new();
        if let Some(batch) = self.staged.get(barrier) {
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant self.inv(),
            ))]
            for (c, _) in batch.iter() {
                newest.push(self.newest(c).cloned());
            }
        }
        newest
    }

    /// The commands the batch under `barrier` writes, while it is in
    /// flight.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r@ == self@.batch(*barrier).map_values(|w: (CommandId, CommandRecord)| w.0),
    ))]
    pub fn staged_commands(&self, barrier: &BarrierId) -> Vec<CommandId> {
        let mut commands = Vec::new();
        if let Some(batch) = self.staged.get(barrier) {
            #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
                invariant
                    commands@ == batch@.take(iter.index()).map_values(
                        |w: (CommandId, CommandRecord)| w.0),
            ))]
            for (command, _) in batch.iter() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(batch@.take(iter.index() + 1)
                        =~= batch@.take(iter.index()).push(batch@[iter.index()]));
                }
                commands.push(*command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(batch@.take(batch@.len() as int) =~= batch@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(commands@ =~= self@.batch(*barrier).map_values(
                |w: (CommandId, CommandRecord)| w.0));
        }
        commands
    }

    /// The newest record written of `command`: the one the newest batch
    /// in flight stages, else the durable one. Barriers are allocated in
    /// order within a boot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures self@.is_newest(*command, held(r)),
    ))]
    pub fn newest(&self, command: &CommandId) -> Option<&CommandRecord> {
        match self.staged_newest(command) {
            Some(record) => Some(record),
            None => self.records.get(command),
        }
    }

    /// The record the newest batch in flight that writes `command` stages.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures newest_staged(self@.staged, *command, held(r)),
    ))]
    fn staged_newest(&self, command: &CommandId) -> Option<&CommandRecord> {
        let mut newest: Option<&CommandRecord> = None;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost mut at: int = 0;
        }
        let listed = self.staged.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost walk = listed.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_walks(self.staged@, walk);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq() == walk,
                walks(self.staged@, walk),
                newest_before(iter.seq(), iter.index(), *command, at, held(newest)),
        ))]
        for (_, batch) in listed {
            if let Some(record) = last_write_of(batch, command) {
                newest = Some(record);
                #[cfg(verus_keep_ghost)]
                proof! {
                    at = iter.index();
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_walk_finds_newest(*self, walk, *command, at, held(newest));
        }
        newest
    }

    /// Durable record of a command.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures held(r) == self@.record(*command),
    ))]
    pub fn record(&self, command: &CommandId) -> Option<&CommandRecord> {
        self.records.get(command)
    }

    /// The record the newest batch in flight writes for each command it
    /// stages: what the ledger holds of it once those batches are durable
    /// (task-d90). Barriers are allocated in order within a boot, and a
    /// restart starts the ledger again from the durable rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            btree_map_inv(&r),
            forall|c: CommandId| #[trigger] newest_staged(self@.staged, c, looked_up(r@, c)),
    ))]
    pub fn in_flight_records(&self) -> BTreeMap<CommandId, &CommandRecord> {
        let mut out = BTreeMap::new();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost mut at: spec_fn(CommandId) -> int = |c: CommandId| 0;
        }
        let listed = self.staged.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost walk = listed.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_walks(self.staged@, walk);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                btree_map_inv(&out),
                iter.seq() == walk,
                walks(self.staged@, walk),
                forall|c: CommandId| #[trigger] newest_before(
                    iter.seq(), iter.index(), c, at(c), looked_up(out@, c)),
        ))]
        for (_, batch) in listed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost earlier = out@;
                let ghost earlier_at = at;
            }
            #[cfg_attr(verus_keep_ghost, verus_spec(writes =>
                invariant
                    btree_map_inv(&out),
                    writes.seq().unref() == batch@,
                    forall|c: CommandId| #[trigger] looked_up(out@, c) == (match last_write(
                        batch@.take(writes.index()), c) {
                        Some(record) => Some(record),
                        None => looked_up(earlier, c),
                    }),
            ))]
            for (command, record) in batch.iter() {
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost before = out@;
                }
                out.insert(*command, record);
                #[cfg(verus_keep_ghost)]
                proof! {
                    let read = batch@.take(writes.index() + 1);
                    assert(read.drop_last() =~= batch@.take(writes.index()));
                    assert(writes.seq().unref()[writes.index()] == (*command, *record));
                    assert forall|c: CommandId| #[trigger] looked_up(out@, c) == (match last_write(
                        read, c) {
                        Some(record) => Some(record),
                        None => looked_up(earlier, c),
                    }) by {
                        assert(looked_up(before, c) == looked_up(before, c));
                    }
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(batch@.take(batch@.len() as int) =~= batch@);
                at = |c: CommandId| if last_write(batch@, c) is Some {
                    iter.index()
                } else {
                    earlier_at(c)
                };
                assert forall|c: CommandId| #[trigger] newest_before(
                    walk, iter.index() + 1, c, at(c), looked_up(out@, c)) by {
                    assert(newest_before(
                        walk, iter.index(), c, earlier_at(c), looked_up(earlier, c)));
                    assert(*walk[iter.index()].1 == *batch);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: CommandId| #[trigger] newest_staged(
                self@.staged, c, looked_up(out@, c)) by {
                lemma_walk_finds_newest(*self, walk, c, at(c), looked_up(out@, c));
            }
        }
        out
    }

    /// Whether `command` has a durable record or one in a batch still in
    /// flight: a deletion has to follow either (task-d33).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.is_written(*command),
    ))]
    pub fn written(&self, command: &CommandId) -> bool {
        self.records.contains_key(command) || self.staged_newest(command).is_some()
    }

    /// How many durable records the ledger holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == recorded(self@.rows).len(),
    ))]
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// Whether the ledger holds no durable record.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == (recorded(self@.rows).len() == 0),
    ))]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Keep only the durable records of the commands `keep` names. Staged
    /// batches are untouched: what is not durable yet is not the ledger's
    /// to forget.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            forall|c: CommandId| #[trigger] keep.requires((&c,)),
        ensures
            final(self).inv(),
            old(self)@.kept(final(self)@, keep),
    ))]
    pub fn retain<F: Fn(&CommandId) -> bool>(&mut self, keep: F) {
        self.records.retain(&keep);
        // Each owed command in turn, back in its place if it is kept.
        let owed = self.owed.len();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost walked = *self;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.owed@.skip(0) =~= self.owed@);
            assert(self.owed@.take(0) =~= Seq::empty());
            assert(self.owed@.take(self.owed@.len() as int) =~= self.owed@);
            assert(self.owed@.skip(self.owed@.len() as int) =~= Seq::empty());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                owed == walked.owed@.len(),
                iter.seq().len() == owed,
                forall|c: CommandId| #[trigger] keep.requires((&c,)),
                rotated(walked.owed@, self.owed@, iter.index(), keep),
                *self == (DurableLedger { owed: self.owed, ..walked }),
        ))]
        for _ in 0..owed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost now = self.owed@;
            }
            if let Some(command) = self.owed.pop_front() {
                let kept = keep(&command);
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_rotated_one(walked.owed@, now, iter.index(), keep, kept);
                }
                if kept {
                    self.owed.push_back(command);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(walked.owed@.take(owed as int) =~= walked.owed@);
            assert(self.owed@.skip(0) =~= self.owed@);
        }
        keep_in_map(
            &mut self.bare_bindings,
            specified!((kept: bool => requires keep.requires((command,)), ensures keep.ensures((command,), kept))
                |command: &CommandId, _key: &RetryKey| -> bool { keep(command) }),
        );
    }

    /// `command` was executed: what a sweep could forget may have grown
    /// though the ledger did not (task-d110), and its history is dropped
    /// once the table forgets it ([`DurableLedger::take_forgotten`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.execute(command),
    ))]
    pub fn executed(&mut self, command: CommandId) {
        self.executed_since = self.executed_since.saturating_add(1);
        self.executions = self.executions.wrapping_add(1);
        self.forget_queue.push_back(command);
    }

    /// Executions noted since this ledger was made.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.executions))]
    pub const fn executions(&self) -> u64 {
        self.executions
    }

    /// Queue `command`, executed before the owner was built, for its
    /// history to be dropped once the table forgets it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Ledger { queue: old(self)@.queue.push(command), ..old(self)@ }),
    ))]
    pub(crate) fn queue(&mut self, command: CommandId) {
        self.forget_queue.push_back(command);
    }

    /// The commands at the front of the forget queue that `forgotten`
    /// says the table has forgotten, at most `limit` of them, in the order
    /// they executed; the owner drops their history ([`DurableLedger::forget`]
    /// and its own maps). Each is taken once.
    ///
    /// The queue holds at most `bound` commands: past it the oldest
    /// leaves whether or not it is forgotten yet, and then only a history
    /// sweep drops what it named ([`DurableLedger::forgets_skipped`]). A
    /// table that never forgets, an unbounded one, so costs nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            forall|c: CommandId| #[trigger] forgotten.requires((&c,)),
        ensures
            final(self).inv(),
            old(self)@.takes(final(self)@, r@, forgotten, limit, bound),
    ))]
    pub fn take_forgotten<F: Fn(&CommandId) -> bool>(
        &mut self,
        forgotten: F,
        limit: usize,
        bound: usize,
    ) -> Vec<CommandId> {
        let mut gone = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                forall|c: CommandId| #[trigger] forgotten.requires((&c,)),
                *self == (DurableLedger { forget_queue: self.forget_queue, ..*old(self) }),
                gone@.len() <= limit,
                gone@ + self.forget_queue@ == old(self).forget_queue@,
                forall|i: int| 0 <= i < gone@.len()
                    ==> forgotten.ensures((&#[trigger] gone@[i],), true),
            ensures
                gone@.len() < limit && self.forget_queue@.len() > 0
                    ==> forgotten.ensures((&self.forget_queue@[0],), false),
            decreases limit - gone@.len(),
        ))]
        while gone.len() < limit {
            let queued = self.forget_queue.len();
            if queued == 0 || !forgotten(&self.forget_queue[0]) {
                break;
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost queue = self.forget_queue@;
                let ghost before = gone@;
            }
            if let Some(command) = self.forget_queue.pop_front() {
                gone.push(command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before.push(queue[0]) + queue.drop_first() =~= before + queue);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost left = self.forget_queue@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(gone@ =~= old(self).forget_queue@.take(gone@.len() as int));
            assert(left =~= old(self).forget_queue@.skip(gone@.len() as int));
            assert(left.skip(0) =~= left);
            assert(self.owed@ + left.take(0) =~= self.owed@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                *self == (DurableLedger {
                    forget_queue: self.forget_queue,
                    owed: self.owed,
                    forgets_skipped: self.forgets_skipped,
                    ..*old(self)
                }),
                left.len() >= self.forget_queue@.len(),
                self.forget_queue@ == left.skip(left.len() - self.forget_queue@.len()),
                self.owed@ == old(self).owed@
                    + left.take(left.len() - self.forget_queue@.len()),
                left.len() > bound ==> self.forget_queue@.len() >= bound,
                left.len() <= bound ==> self.forget_queue@ == left,
            decreases self.forget_queue@.len(),
        ))]
        while self.forget_queue.len() > bound {
            #[cfg(verus_keep_ghost)]
            proof! {
                let over = left.len() - self.forget_queue@.len();
                assert(left.take(over + 1) =~= left.take(over).push(left[over]));
                assert(left.skip(over + 1) =~= left.skip(over).drop_first());
                assert(self.owed@.push(left[over]) =~= old(self).owed@ + left.take(over + 1));
            }
            if let Some(command) = self.forget_queue.pop_front() {
                self.forgets_skipped = self.forgets_skipped.saturating_add(1);
                self.owed.push_back(command);
            }
        }
        gone
    }

    /// How many commands left the forget queue unforgotten, their history
    /// left to a sweep.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.skipped))]
    pub const fn forgets_skipped(&self) -> u64 {
        self.forgets_skipped
    }

    /// The last command the forget queue let go unforgotten that no sweep
    /// has dropped yet: a sweep is due once the table forgets it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures held_id(r) == self@.owed_sweep(),
    ))]
    pub fn owed_sweep(&self) -> Option<&CommandId> {
        match self.owed.len() {
            0 => None,
            owed => Some(&self.owed[owed - 1]),
        }
    }

    /// Drop the durable record of one forgotten command, as
    /// [`DurableLedger::retain`] would: and the retry key bound to it
    /// with no payload here, if any, for the owner to unbind.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.forget(*command),
            r == bound_key(old(self)@.bare, *command),
    ))]
    pub fn forget(&mut self, command: &CommandId) -> Option<RetryKey> {
        self.records.remove(command);
        self.bare_bindings.remove(command)
    }

    /// `key` was bound to `command`, which has no payload here to find
    /// the binding by when its history is dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Ledger { bare: old(self)@.bare.insert(command, key), ..old(self)@ }),
    ))]
    pub fn bound_bare(&mut self, command: CommandId, key: RetryKey) {
        self.bare_bindings.insert(command, key);
    }

    /// The retry key bound to `command` with no payload here, which no
    /// longer names it: the command was released, not executed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Ledger { bare: old(self)@.bare.remove(*command), ..old(self)@ }),
            r == bound_key(old(self)@.bare, *command),
    ))]
    pub fn unbind_bare(&mut self, command: &CommandId) -> Option<RetryKey> {
        self.bare_bindings.remove(command)
    }

    /// The retry keys bound with no payload, for the owner's counts.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.bare.len(),
    ))]
    pub fn bare_bindings(&self) -> usize {
        self.bare_bindings.len()
    }

    /// Whether a history sweep is due, at `threshold` records
    /// (task-d110): once the ledger holds more than the threshold, and the
    /// records added and the commands executed since the last sweep come
    /// to more than half of what it kept.
    ///
    /// A sweep forgets only what the command table forgets, executed
    /// history. Records the table keeps, such as committed commands a
    /// voter behind has not executed, stay through every sweep. Due at
    /// the threshold alone, the sweep then ran on every execution once
    /// those passed it, each a walk over all of them that removed
    /// nothing. Now:
    /// - A sweep that kept at most two thirds of the threshold is due at
    ///   the threshold, as before: the ledger is past it only by more
    ///   than half of what was kept.
    /// - One that kept more is due once half of what it kept has been
    ///   added or executed since, so its walk is paid for by those, and
    ///   the ledger holds at most half again what the last sweep kept.
    /// - Executions count, so a backlog that drains is reclaimed as it
    ///   becomes forgettable, without waiting for the ledger to grow.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Ledger { swept_at: old(self)@.kept_last(), ..old(self)@ }),
            r == old(self)@.is_sweep_due(threshold as nat),
    ))]
    pub fn sweep_due(&mut self, threshold: usize) -> bool {
        let len = self.records.len();
        self.swept_at = self.swept_at();
        len > threshold
            && (len - self.swept_at).saturating_add(self.executed_since) > self.swept_at / 2
    }

    /// A history sweep has just run: the next is measured from what it
    /// left.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Ledger {
                swept_at: recorded(old(self)@.rows).len(),
                executed_since: 0,
                sweeps: final(self)@.sweeps,
                ..old(self)@
            }),
    ))]
    pub fn swept(&mut self) {
        self.swept_at = self.records.len();
        self.executed_since = 0;
        self.sweeps = self.sweeps.saturating_add(1);
    }

    /// What the last history sweep left, lowered as records left
    /// otherwise (task-d110): what [`DurableLedger::sweep_due`] measures
    /// the growth and the executions since against.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.kept_last(),
    ))]
    pub fn swept_at(&self) -> usize {
        if self.swept_at < self.records.len() {
            self.swept_at
        } else {
            self.records.len()
        }
    }

    /// History sweeps run since this ledger was restored (task-d110).
    pub const fn sweeps(&self) -> u64 {
        self.sweeps
    }

    /// Stage the deletion of `command`'s record under `barrier`: it leaves
    /// the ledger when that batch is durable, and stays if it fails
    /// (task-d24).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.stage_removal(barrier, command),
    ))]
    pub fn stage_removal(&mut self, barrier: BarrierId, command: CommandId) {
        match self.removals.get_mut(&barrier) {
            Some(batch) => batch.push(command),
            None => {
                self.removals.insert(barrier, alloc::vec![command]);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.removals =~~= old(self)@.stage_removal(barrier, command).removals);
        }
    }

    /// Whether a batch under `barrier` is in flight.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.outstanding(*barrier),
    ))]
    pub fn is_outstanding(&self, barrier: &BarrierId) -> bool {
        self.staged.contains_key(barrier) || self.removals.contains_key(barrier)
    }

    /// Barriers still outstanding (the cut must wait for them).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r@.no_duplicates(), forall|b: BarrierId| #[trigger] r@.contains(b) <==> self@.outstanding(b),
    ))]
    pub fn outstanding(&self) -> Vec<BarrierId> {
        let mut out: Vec<BarrierId> = Vec::new();
        let writes = self.staged.keys();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost listed = writes.remaining();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq() == listed,
                walks_keys(self.staged@, listed),
                out@ == iter.seq().unref().take(iter.index()),
        ))]
        for b in writes {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(iter.seq().unref().take(iter.index() + 1) =~= out@.push(*b));
            }
            out.push(*b);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost writing = out@;
        }
        let removes = self.removals.keys();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost removing = removes.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(writing =~= listed.unref());
            assert(removing.unref().take(removing.len() as int) =~= removing.unref());
            assert forall|b: BarrierId| #[trigger] writing.contains(b)
                == self.staged@.contains_key(b) by {
                assert(writing.to_set().contains(b) == writing.contains(b));
            }
            assert forall|b: BarrierId| #[trigger] removing.unref().contains(b)
                == self.removals@.contains_key(b) by {
                assert(removing.unref().to_set().contains(b) == removing.unref().contains(b));
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                writing.to_set() == self.staged@.dom(),
                iter.seq() == removing,
                walks_keys(self.removals@, removing),
                either_once(out@, writing, iter.seq().unref().take(iter.index())),
        ))]
        for b in removes {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_either_one_more(out@, writing, iter.seq().unref(), iter.index());
                assert(writing.to_set().contains(*b) == writing.contains(*b));
            }
            if !self.staged.contains_key(b) {
                out.push(*b);
            }
        }
        out
    }

    /// The report for `ballot` from durable state only.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r.replica == replica,
            r.ballot == ballot,
            r.committed_ballot == committed_ballot,
            reports_rows(self@.rows, r.entries@),
    ))]
    pub fn report(
        &self,
        replica: ReplicaId,
        ballot: Ballot,
        committed_ballot: Ballot,
    ) -> RecoveryReport {
        let rows = self.records.sorted();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost listed = rows@;
        }
        let mut entries = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == listed,
                lists_records(self@.rows, listed),
                reports_listed(listed.take(iter.index()), entries@),
        ))]
        for (command, record) in rows {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(listed.take(iter.index() + 1).drop_last()
                    =~= listed.take(iter.index()));
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = entries@;
            }
            if record.payload.is_some() {
                entries.push(ReportEntry {
                    command: *command,
                    phase: record.phase,
                    deps: record.deps.clone(),
                    path: record.path,
                    paths: copied_paths(&record.paths),
                    seqnum: record.synced_seq.unwrap_or(0),
                    keys: copied_keys(&record.keys),
                    payload_present: true,
                    admission: record.payload,
                });
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(entries@.drop_last() =~= before);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(listed.take(listed.len() as int) =~= listed);
            lemma_reports_listed(self@.rows, listed, entries@);
        }
        RecoveryReport {
            replica,
            ballot,
            committed_ballot,
            entries,
        }
    }
}

impl DurableLedger {
    /// A ledger seeded from durable rows (after a crash).
    pub fn restore(rows: impl IntoIterator<Item = (CommandId, CommandRecord)>) -> Self {
        let rows: Vec<(CommandId, CommandRecord)> = rows.into_iter().collect();
        DurableLedger::restored(&rows)
    }

    /// The barriers of the batches still in flight.
    pub fn in_flight(&self) -> impl Iterator<Item = BarrierId> + '_ {
        self.staged.keys().copied()
    }

    /// Every durable record.
    pub fn records(&self) -> impl Iterator<Item = (&CommandId, &CommandRecord)> {
        self.records.sorted().into_iter()
    }

    /// Every command the ledger has something of beside the queue: a
    /// record, the sequence a removal left, or a retry key bound to it
    /// with no payload here (debug checks).
    #[cfg(debug_assertions)]
    pub fn commands_kept(&self) -> impl Iterator<Item = &CommandId> {
        let slots = self.records.slots.iter().map(|slot| &slot.command);
        slots.chain(self.bare_bindings.keys())
    }

    /// The retry key bound to `command` with no payload here (debug
    /// checks).
    #[cfg(debug_assertions)]
    pub fn bare_key(&self, command: &CommandId) -> Option<&RetryKey> {
        self.bare_bindings.get(command)
    }

    /// Whether `command` left the forget queue unforgotten and no sweep
    /// has dropped it yet, so that an entry of it left in a map is an
    /// owed sweep's to drop (debug checks).
    #[cfg(debug_assertions)]
    pub fn sweep_owes(&self, command: &CommandId) -> bool {
        self.owed.contains(command)
    }

    /// The commands waiting in the forget queue (debug checks).
    pub fn forget_queued(&self) -> BTreeSet<CommandId> {
        self.forget_queue.iter().copied().collect()
    }
}

/// The last record `batch` writes for `command`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures held(r) == last_write(batch@, *command),
))]
fn last_write_of<'a>(
    batch: &'a [(CommandId, CommandRecord)],
    command: &CommandId,
) -> Option<&'a CommandRecord> {
    let mut at = batch.len();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(batch@.take(batch@.len() as int) =~= batch@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= batch@.len(),
            last_write(batch@.take(at as int), *command) == last_write(batch@, *command),
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(batch@.take(at + 1).drop_last() =~= batch@.take(at as int));
        }
        if batch[at].0 == *command {
            return Some(&batch[at].1);
        }
    }
    None
}

/// How many entries each map keyed by command holds that forgetting
/// drops (task-d111's cut (d), #221 review): what a voter keeps of its
/// history beside the ledger's records. A leader holds no adoptions or
/// held waiters, a follower no proposals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HistoryMaps {
    /// Payloads.
    pub payloads: usize,
    /// Payloads this replica serves.
    pub served_payloads: usize,
    /// Vote sets.
    pub votes: usize,
    /// Adoption order.
    pub adopted: usize,
    /// Durable adoptions by sequence number, for the commit frontier
    /// (lever 2, step 1).
    pub frontier_ready: usize,
    /// Retry-key bindings.
    pub bindings: usize,
    /// Bindings with no payload here (the ledger's own).
    pub bare_bindings: usize,
    /// Commands to answer on release.
    pub answer_on_release: usize,
    /// Commands whose proposals carry their payload (task-d102).
    pub relayed: usize,
    /// Held proposals' waits, by the command each waits on.
    pub held_waiters: usize,
    /// The leader's proposals.
    pub proposals: usize,
}

impl HistoryMaps {
    /// Every entry counted.
    pub const fn total(&self) -> usize {
        self.payloads
            + self.served_payloads
            + self.votes
            + self.adopted
            + self.frontier_ready
            + self.bindings
            + self.bare_bindings
            + self.answer_on_release
            + self.relayed
            + self.held_waiters
            + self.proposals
    }

    /// The largest of the maps.
    pub fn largest(&self) -> usize {
        [
            self.payloads,
            self.served_payloads,
            self.votes,
            self.adopted,
            self.frontier_ready,
            self.bindings,
            self.bare_bindings,
            self.answer_on_release,
            self.relayed,
            self.held_waiters,
            self.proposals,
        ]
        .into_iter()
        .max()
        .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::pages::{page_digest, report_digest};
    use super::*;
    use crate::Phase;
    use coord_types::identity::Digest32;
    use coord_types::ids::StoreInstanceId;

    fn rows(from: u64, to: u64) -> Vec<(CommandId, CommandRecord)> {
        (from..to)
            .map(|n| {
                let mut d = [0u8; 32];
                d[..8].copy_from_slice(&n.to_be_bytes());
                (
                    CommandId(Digest32(d)),
                    CommandRecord {
                        phase: Phase::Commit,
                        deps: Vec::new(),
                        keys: Vec::new(),
                        payload: None,
                        paths: Vec::new(),
                        synced_seq: None,
                        path: Digest32([3; 32]),
                    },
                )
            })
            .collect()
    }

    /// A command the bounded forget queue lets go before the table forgets
    /// it stays the sweep's to drop, past any sweep that runs before it is
    /// forgotten (#221 review): a sweep that keeps it doesn't clear it,
    /// and one that drops it does.
    #[cfg(debug_assertions)]
    #[test]
    fn a_command_the_queue_let_go_unforgotten_stays_skipped_until_a_sweep_drops_it() {
        let mut ledger = DurableLedger::restore(rows(0, 3));
        let ids: Vec<CommandId> = rows(0, 3).into_iter().map(|(c, _)| c).collect();
        for c in &ids {
            ledger.executed(*c);
        }
        // Nothing forgotten, a queue of two: the oldest leaves.
        assert!(ledger.take_forgotten(|_| false, 4, 2).is_empty());
        assert_eq!(ledger.forgets_skipped(), 1);
        assert!(ledger.sweep_owes(&ids[0]));
        assert_eq!(ledger.owed_sweep(), Some(&ids[0]));
        // A sweep before the table forgets it keeps its record.
        ledger.retain(|_| true);
        ledger.swept();
        assert!(ledger.sweep_owes(&ids[0]), "a sweep that kept it");
        assert_eq!(ledger.owed_sweep(), Some(&ids[0]), "and is still owed");
        // Forgotten now: in-order forgetting takes the queued ones only,
        // and the next sweep drops it.
        let gone = ledger.take_forgotten(|_| true, 4, 2);
        assert_eq!(gone, ids[1..].to_vec());
        for c in &gone {
            ledger.forget(c);
            assert!(!ledger.sweep_owes(c), "dropped in order");
        }
        ledger.retain(|c| *c != ids[0]);
        ledger.swept();
        assert!(!ledger.sweep_owes(&ids[0]), "the sweep that dropped it");
        assert_eq!(ledger.owed_sweep(), None, "owes nothing more");
        assert_eq!(ledger.forgets_skipped(), 1);
    }

    /// The table doesn't always forget in execution order: catch-up
    /// retires a pulled command as soon as it executes, while one executed
    /// before it in the usual way waits for the table's reclaim (#221
    /// review). Two commands the queue let go, the later forgotten first:
    /// the sweep owed for it drops it and keeps the earlier one, which is
    /// still owed one, and the next sweep that drops it owes nothing more.
    #[test]
    fn a_command_let_go_stays_owed_when_a_later_one_is_forgotten_first() {
        let ids: Vec<CommandId> = rows(0, 4).into_iter().map(|(c, _)| c).collect();
        let mut ledger = DurableLedger::restore(rows(0, 4));
        for c in &ids {
            ledger.executed(*c);
        }
        // Nothing forgotten, a queue of two: the two oldest leave.
        assert!(ledger.take_forgotten(|_| false, 4, 2).is_empty());
        assert_eq!(ledger.forgets_skipped(), 2);
        assert_eq!(ledger.owed_sweep(), Some(&ids[1]));
        // The table forgets ids[1] (retired at once) before ids[0]: the
        // owed sweep drops ids[1] and keeps ids[0].
        ledger.retain(|c| *c != ids[1]);
        ledger.swept();
        assert_eq!(
            ledger.owed_sweep(),
            Some(&ids[0]),
            "the earlier one the queue let go is still owed a sweep"
        );
        ledger.retain(|c| *c != ids[0] && *c != ids[1]);
        ledger.swept();
        assert_eq!(ledger.owed_sweep(), None, "owes nothing more");
    }

    fn add(ledger: &mut DurableLedger, rows: Vec<(CommandId, CommandRecord)>) {
        for (command, record) in rows {
            ledger.restore_row(command, record);
        }
    }

    /// task-d110: a sweep is due past the threshold once the records added
    /// and the commands executed since the last come to more than half of
    /// what it kept: at the threshold after one that kept little, and
    /// after half again otherwise, growth or executions alike. Records
    /// leaving without a sweep lower the mark.
    #[test]
    fn a_sweep_is_due_once_growth_and_executions_pass_half_what_the_last_kept() {
        let mut ledger = DurableLedger::restore(rows(0, 40));
        assert!(!ledger.sweep_due(40), "40 is not past 40");
        add(&mut ledger, rows(40, 41));
        assert!(ledger.sweep_due(40));
        // A sweep that kept 20 of 41: due past the threshold, as before.
        ledger.retain(|c| c.0.0[7] >= 21);
        ledger.swept();
        assert!(!ledger.sweep_due(40));
        add(&mut ledger, rows(41, 61));
        assert!(!ledger.sweep_due(40), "40 records");
        add(&mut ledger, rows(61, 62));
        assert!(ledger.sweep_due(40));
        // A sweep that forgot nothing of 100 (a voter behind): not due
        // again until half of 100 is added or executed.
        add(&mut ledger, rows(62, 121));
        assert_eq!(ledger.len(), 100);
        ledger.swept();
        assert!(!ledger.sweep_due(40));
        add(&mut ledger, rows(121, 151));
        for _ in 0..20 {
            ledger.executed(rows(0, 1)[0].0);
        }
        assert!(!ledger.sweep_due(40), "30 added and 20 executed");
        ledger.executed(rows(0, 1)[0].0);
        assert!(ledger.sweep_due(40), "30 added and 21 executed");
        // A backlog that drains: nothing added, executions alone.
        ledger.swept();
        for _ in 0..65 {
            ledger.executed(rows(0, 1)[0].0);
        }
        assert!(!ledger.sweep_due(40), "65 executed of 130 kept");
        ledger.executed(rows(0, 1)[0].0);
        assert!(ledger.sweep_due(40), "66 executed of 130 kept");
        // Records leaving without a sweep lower the mark: 39 left of the
        // 130 kept, under the threshold.
        ledger.swept();
        ledger.retain(|c| c.0.0[7] >= 112);
        assert_eq!(ledger.len(), 39);
        assert!(!ledger.sweep_due(40));
        add(&mut ledger, rows(151, 153));
        assert!(!ledger.sweep_due(40), "2 added since 39");
        add(&mut ledger, rows(153, 171));
        assert!(ledger.sweep_due(40), "20 added since 39");
    }

    fn number(c: &CommandId) -> u64 {
        u64::from_be_bytes(c.0.0[..8].try_into().unwrap())
    }

    /// task-d110 (#217 review, point 1): a ledger that forgets nothing,
    /// grown tenfold one record at a time. It is swept a few times, each
    /// sweep paid for by the growth since the last (at most three records
    /// looked at per record added), and it never holds more than half
    /// again what the last sweep kept, or the threshold, past the record
    /// that makes a sweep due.
    #[test]
    fn a_ledger_that_grows_is_swept_at_a_bounded_cost_per_record() {
        const THRESHOLD: usize = 32;
        for start in [500u64, 2_000] {
            let mut ledger = DurableLedger::restore(rows(0, start));
            ledger.swept();
            let (mut sweeps, mut looked) = (0u64, 0u64);
            for n in start..10 * start {
                add(&mut ledger, rows(n, n + 1));
                let bound = THRESHOLD.max(ledger.swept_at() + ledger.swept_at() / 2) + 1;
                assert!(
                    ledger.len() <= bound,
                    "{} held, bound {bound}",
                    ledger.len()
                );
                if ledger.sweep_due(THRESHOLD) {
                    sweeps += 1;
                    // A sweep walks every slot, sequence-only ones and
                    // all, so that is what it is charged (#403 review).
                    looked += ledger.records.slots() as u64;
                    ledger.swept();
                }
            }
            let added = 9 * start;
            assert!((4..=6).contains(&sweeps), "{sweeps} sweeps from {start}");
            assert!(looked <= 3 * added, "{looked} looked at for {added} added");
        }
    }

    /// task-d110 (#217 review, point 2): a voter 2,000 behind at capacity
    /// 8 executes its backlog, with nothing new arriving. Each command
    /// becomes forgettable once eight later executions are past it, and a
    /// sweep takes what is forgettable. The executions alone bring the
    /// sweeps, each paid for by the executions since the last, and once
    /// the backlog has drained the ledger is back under the threshold.
    /// Counting growth alone, the ledger held all 2,000 for good.
    /// task-d128 (#403 review): the ledger's slab against the two
    /// ordered maps it replaced, over random completions, removals,
    /// forgets and sweeps. After every step its records, their order,
    /// its count and each command's sequence agree, every slot is
    /// reached through the index, and no slot is a hole.
    #[test]
    fn the_ledger_slab_answers_as_the_two_maps_did_and_stays_dense() {
        use alloc::collections::BTreeMap;
        let all = rows(0, 48);
        let mut slab = LedgerSlab::new();
        let mut records: BTreeMap<CommandId, CommandRecord> = BTreeMap::new();
        let mut sequences: BTreeMap<CommandId, LocalJournalSeq> = BTreeMap::new();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for step in 0..20_000u64 {
            let (c, r) = all[(next() % 48) as usize].clone();
            let seq = LocalJournalSeq::new(1 + next() % 4_000).unwrap();
            match next() % 8 {
                0..=3 => {
                    let record = (next() % 3 != 0).then_some(r);
                    if sequences.get(&c).is_none_or(|seen| *seen <= seq) {
                        sequences.insert(c, seq);
                        match &record {
                            Some(r) => records.insert(c, r.clone()),
                            None => records.remove(&c),
                        };
                    }
                    slab.apply_durable(c, seq, record);
                }
                4 => {
                    records.insert(c, r.clone());
                    slab.set_record(c, r);
                }
                5 | 6 => {
                    records.remove(&c);
                    sequences.remove(&c);
                    slab.remove(&c);
                }
                _ => {
                    let cut = next() % 48;
                    records.retain(|c, _| number(c) >= cut);
                    sequences.retain(|c, _| number(c) >= cut);
                    slab.retain(&|c: &CommandId| number(c) >= cut);
                }
            }
            assert!(
                slab.sorted()
                    .into_iter()
                    .map(|(c, r)| (*c, r.clone()))
                    .eq(records.clone()),
                "step {step}: records"
            );
            assert_eq!(slab.len(), records.len(), "step {step}");
            let held: alloc::collections::BTreeSet<CommandId> =
                records.keys().chain(sequences.keys()).copied().collect();
            assert_eq!(
                slab.slots(),
                held.len(),
                "step {step}: a hole or a stray slot"
            );
            for c in &held {
                let &at = slab.index.get(c).expect("indexed");
                let slot = &slab.slots[at];
                assert_eq!(slot.command, *c, "step {step}: index");
                assert_eq!(slot.sequence, sequences.get(c).copied(), "step {step}");
            }
        }
    }

    #[test]
    fn a_drained_backlog_is_reclaimed_by_its_executions() {
        const CAPACITY: u64 = 8;
        const THRESHOLD: usize = 4 * CAPACITY as usize;
        const BEHIND: u64 = 2_000;
        let mut ledger = DurableLedger::restore(rows(0, BEHIND));
        let (mut sweeps, mut looked) = (0u64, 0u64);
        for executed in 1..=BEHIND {
            ledger.executed(rows(0, 1)[0].0);
            if ledger.sweep_due(THRESHOLD) {
                sweeps += 1;
                // A sweep walks every slot, sequence-only ones and
                // all, so that is what it is charged (#403 review).
                looked += ledger.records.slots() as u64;
                let forgotten = executed.saturating_sub(CAPACITY);
                ledger.retain(|c| number(c) >= forgotten);
                ledger.swept();
            }
        }
        assert!(
            ledger.len() <= THRESHOLD,
            "{} held once drained",
            ledger.len()
        );
        assert!((5..=8).contains(&sweeps), "{sweeps} sweeps");
        assert!(looked <= 3 * BEHIND, "{looked} looked at for {BEHIND}");
    }

    /// A two-page report from replica 2 under the store `store`, for a
    /// ballot of replica 0's. The store is never the replica's id, so a
    /// check that read one for the other would show.
    fn two_pages(store: StoreInstanceId) -> (RecoveryReport, Vec<ReportPage>) {
        let ballot = |number, leader: u8| Ballot {
            epoch: coord_types::ids::ConfigurationEpoch::new(1).unwrap(),
            number,
            leader: ReplicaId([leader; 16]),
        };
        let entry = |n: u8| ReportEntry {
            command: CommandId(Digest32([n; 32])),
            phase: Phase::Accept,
            deps: Vec::new(),
            path: Digest32([0; 32]),
            paths: Vec::new(),
            seqnum: 0,
            keys: Vec::new(),
            payload_present: true,
            admission: None,
        };
        let report = RecoveryReport {
            replica: ReplicaId([2; 16]),
            ballot: ballot(3, 0),
            committed_ballot: ballot(1, 0),
            entries: alloc::vec![entry(1), entry(2)],
        };
        let pages = paginate(&report, store, 1);
        assert_eq!(pages.len(), 2);
        (report, pages)
    }

    const STORE_A: StoreInstanceId = StoreInstanceId([0xa1; 16]);
    const STORE_B: StoreInstanceId = StoreInstanceId([0xb2; 16]);

    /// Pages of one report from two stores are refused as inconsistent,
    /// even with the report's own digest and each page's digest intact
    /// (task-d121, C1; review on #326): the store is one of the things
    /// every page of a transfer must agree on.
    #[test]
    fn pages_of_one_report_from_two_stores_are_inconsistent() {
        let (_, pages) = two_pages(STORE_A);
        // The second page as another store would send it, with the same
        // snapshot and a digest that verifies.
        let mut moved = pages[1].clone();
        moved.store = STORE_B;
        moved.digest = page_digest(
            &moved.replica,
            &moved.store,
            &moved.ballot,
            &moved.committed_ballot,
            moved.page,
            moved.total,
            &moved.snapshot,
            &moved.entries,
        );
        let mut assembler = ReportAssembler::new(pages[0].ballot);
        assert_eq!(assembler.accept(pages[0].clone()), Ok(()));
        assert_eq!(assembler.accept(moved), Err(PageError::Inconsistent));
        // The control: the page as its store sent it completes the report.
        assert_eq!(assembler.accept(pages[1].clone()), Ok(()));
        assert_eq!(assembler.complete().len(), 1);
    }

    /// The store is bound into the digests (task-d121, C1; review on
    /// #326): a page relabelled with another store fails its digest, and
    /// the same report from two stores has two snapshots.
    #[test]
    fn the_digests_bind_the_store() {
        let (report, pages) = two_pages(STORE_A);
        let mut relabelled = pages[0].clone();
        relabelled.store = STORE_B;
        let mut assembler = ReportAssembler::new(pages[0].ballot);
        assert_eq!(assembler.accept(relabelled), Err(PageError::Corrupt));
        assert_ne!(
            report_digest(&report, &STORE_A),
            report_digest(&report, &STORE_B)
        );
        let (_, other) = two_pages(STORE_B);
        assert_ne!(pages[0].snapshot, other[0].snapshot);
        assert_ne!(pages[0].digest, other[0].digest);
    }
}
