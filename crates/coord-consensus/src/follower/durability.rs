//! What is durable here, or on its way: the rows a follower's
//! acknowledgement claims, and the batches it waits for (design Section
//! 4.5, point 4; task-d90).
#![expect(clippy::collapsible_if, reason = "Verus reads no let chain")]

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::effect::BarrierId;
use coord_core::outbox::Outbox;
use coord_types::CommandId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::history::History;
use crate::catch_up::CatchUp;
use crate::commands::{CommandRecord, CommandTable, copied_record};
use crate::index::{CommandMap, keep_in_set};
use crate::phase::Phase;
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
// ---- The payload rows in flight ----
/// The payload rows in flight: the batches writing them, each with the
/// commands whose rows it holds, and an index from a command to those
/// batches (step 2b). A frame's batch holds up to a frame's payload
/// rows, and each adoption asks whether its command's row is being
/// written; the index answers that without a scan of every batch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub(super) struct PayloadsInFlight {
    by_barrier: BTreeMap<BarrierId, Vec<CommandId>>,
    /// Each command's batches, without repeats, in the order they were
    /// queued.
    by_command: CommandMap<Vec<BarrierId>>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PayloadsInFlight {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Map::<BarrierId, Seq<CommandId>>::empty(),
    ))]
    pub(super) fn new() -> Self {
        let none = Self {
            by_barrier: BTreeMap::new(),
            by_command: CommandMap::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(none@ =~= Map::empty());
        }
        none
    }

    /// `barrier`'s batch holds `command`'s payload row.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == queued(old(self)@, barrier, command),
    ))]
    pub(super) fn push(&mut self, barrier: BarrierId, command: CommandId) {
        match self.by_barrier.get_mut(&barrier) {
            Some(commands) => commands.push(command),
            None => {
                self.by_barrier.insert(barrier, alloc::vec![command]);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~~= queued(old(self)@, barrier, command));
            lemma_queued(old(self)@, barrier, command);
        }
        let new = match self.by_command.get_mut(&command) {
            Some(barriers) => {
                if !lists(barriers, &barrier) {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        lemma_push_contains(barriers@, barrier);
                    }
                    barriers.push(barrier);
                }
                false
            }
            None => true,
        };
        if new {
            self.by_command.insert(command, alloc::vec![barrier]);
        }
    }

    /// `barrier`'s batch is durable or failed: its rows are no longer in
    /// flight. Returns the commands whose rows it held.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.remove(*barrier),
            match r {
                Some(written) => old(self)@.contains_key(*barrier)
                    && written@ == old(self)@[*barrier],
                None => !old(self)@.contains_key(*barrier),
            },
    ))]
    pub(super) fn remove(&mut self, barrier: &BarrierId) -> Option<Vec<CommandId>> {
        let removed = self.by_barrier.remove(barrier);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.remove(*barrier));
        }
        let written = removed?;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(written@.take(0) =~= Seq::empty());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == written@,
                old(self).inv(),
                old(self)@.contains_key(*barrier),
                written@ == old(self)@[*barrier],
                self.by_barrier@ == old(self).by_barrier@.remove(*barrier),
                btree_map_inv(&self.by_barrier),
                self@ == old(self)@.remove(*barrier),
                indexed_but(
                    old(self)@, self.by_command@, *barrier, written@.take(iter.index()),
                ),
        ))]
        for command in &written {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self.by_command@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_push_contains(written@.take(iter.index()), *command);
                assert(written@.take(iter.index() + 1)
                    =~= written@.take(iter.index()).push(*command));
            }
            let emptied = match self.by_command.get_mut(command) {
                Some(barriers) => {
                    drop_from(barriers, barrier);
                    barriers.is_empty()
                }
                None => false,
            };
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost dropped = self.by_command@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|b: BarrierId|
                    (dropped.contains_key(*command)
                        && #[trigger] dropped[*command]@.contains(b)) == (
                        before.contains_key(*command) && before[*command]@.contains(b)
                            && b != *barrier) by {}
                if emptied {
                    assert forall|b: BarrierId| !#[trigger] before[*command]@.contains(b)
                        || b == *barrier by {
                        assert(!dropped[*command]@.contains(b));
                    }
                }
            }
            if emptied {
                self.by_command.remove(command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_unindexed(
                    old(self)@, before, self.by_command@, *barrier,
                    written@.take(iter.index()), *command,
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(written@.take(written@.len() as int) =~= written@);
            lemma_indexed_after(old(self)@, self.by_command@, *barrier);
        }
        Some(written)
    }

    /// The batches writing `command`'s payload row.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r@.no_duplicates(),
            forall|b: BarrierId| #[trigger] r@.contains(b) <==> writes(self@, b, *command),
    ))]
    pub(super) fn writing(&self, command: &CommandId) -> &[BarrierId] {
        match self.by_command.get(command) {
            Some(barriers) => barriers.as_slice(),
            None => &[],
        }
    }
}

/// Whether `barriers` has `barrier`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == barriers@.contains(*barrier)))]
fn lists(barriers: &[BarrierId], barrier: &BarrierId) -> bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == barriers@,
            forall|i: int| 0 <= i < iter.index() ==> #[trigger] barriers@[i] != *barrier,
    ))]
    for listed in barriers {
        if *listed == *barrier {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(barriers@[iter.index()] == *barrier);
            }
            return true;
        }
    }
    false
}

/// Take `barrier` out of `barriers`, which has it once at most.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(barriers)@.no_duplicates(),
    ensures
        final(barriers)@.no_duplicates(),
        forall|b: BarrierId| #[trigger] final(barriers)@.contains(b)
            <==> old(barriers)@.contains(b) && b != *barrier,
))]
fn drop_from(barriers: &mut Vec<BarrierId>, barrier: &BarrierId) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= barriers@.len(),
            barriers@ == old(barriers)@,
            old(barriers)@.no_duplicates(),
            forall|i: int| 0 <= i < at ==> #[trigger] barriers@[i] != *barrier,
        decreases barriers@.len() - at,
    ))]
    while at < barriers.len() {
        if barriers[at] == *barrier {
            barriers.remove(at);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_removed_once(old(barriers)@, at as int);
            }
            return;
        }
        at += 1;
    }
}

/// The batch `barrier` is durable or failed: its payload rows are no longer
/// in flight. A durable one can be served, once no other batch writes the
/// command's row again. Returns the commands whose rows the batch held.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(in_flight).inv(),
        old(history).inv(),
    ensures
        final(in_flight).inv(),
        final(history).inv(),
        *final(history) == (History {
            served_payloads: final(history).served_payloads,
            ..*old(history)
        }),
        final(in_flight)@ == old(in_flight)@.remove(barrier),
        final(history).served_payloads@ == if durable {
            served_after(
                old(history).served_payloads@,
                old(in_flight)@,
                barrier,
                old(history).payloads@.dom(),
            )
        } else {
            old(history).served_payloads@
        },
        r@ == rows_of(old(in_flight)@, barrier),
))]
pub(super) fn land(
    in_flight: &mut PayloadsInFlight,
    history: &mut History,
    barrier: BarrierId,
    durable: bool,
) -> Vec<CommandId> {
    let written = in_flight.remove(&barrier).unwrap_or_default();
    if durable {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(served_of(
                old(history).served_payloads@, in_flight@, written@.take(0),
                history.payloads@.dom(),
            ) =~= old(history).served_payloads@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == written@,
                in_flight.inv(),
                old(history).inv(),
                *history == (History {
                    served_payloads: history.served_payloads,
                    ..*old(history)
                }),
                btree_set_inv(&history.served_payloads),
                history.served_payloads@ == served_of(
                    old(history).served_payloads@, in_flight@, written@.take(iter.index()),
                    history.payloads@.dom(),
                ),
        ))]
        for command in &written {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = history.served_payloads@;
            }
            let again = in_flight.writing(command);
            if history.payloads.contains_key(command) && again.is_empty() {
                history.served_payloads.insert(*command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_served_one_more(
                    old(history).served_payloads@, in_flight@, written@, iter.index(),
                    history.payloads@.dom(),
                );
                lemma_none_in_flight(in_flight@, *command, again@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(written@.take(written@.len() as int) =~= written@);
            assert(history.served_payloads@ =~= served_after(
                old(history).served_payloads@, old(in_flight)@, barrier, history.payloads@.dom(),
            ));
        }
    }
    written
}

// ---- What is here of each command ----
/// What a follower's rows are read from: its table, the rows it wrote of the
/// commands it holds, and the batches in flight.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(super) struct RowsHere<'a> {
    pub(super) table: &'a CommandTable,
    pub(super) history: &'a History,
    pub(super) in_flight: &'a PayloadsInFlight,
    pub(super) catch_up: &'a CatchUp,
    pub(super) outbox: Option<&'a Outbox>,
    /// The commands whose records may be ahead of their rows, since a batch
    /// that wrote them failed.
    pub(super) unwritten: &'a BTreeSet<CommandId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowsHere<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.failed.contains(*barrier),
    ))]
    fn is_failed(&self, barrier: &BarrierId) -> bool {
        match self.outbox {
            Some(outbox) => outbox.is_failed(barrier),
            None => false,
        }
    }

    /// Whether `command` is held as nothing (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.is_nothing(*command),
    ))]
    fn is_nothing(&self, command: &CommandId) -> bool {
        match self.table.record(command) {
            Some(record) => record.is_nothing(),
            None => false,
        }
    }

    /// What a vote for `command` waits on for its payload row here
    /// (task-d90, design Section 4.5, point 4): nothing once the row is
    /// durable, the batches writing it while they are in flight, and
    /// `None` when no row is durable or being written, such as a record
    /// a Sync installed, or a dependency row restored without its payload
    /// row.
    ///
    /// Recovery re-executes a decided command, so every vote that counts
    /// toward a decision has to rest on the command's payload at the
    /// voter, not only on its admission digest: else a crash of every
    /// voter can leave a released command's payload durable nowhere.
    ///
    /// A nothing (task-d121) has no payload row to wait on: what makes its
    /// acknowledgement safe is its dependency row, which the batch the
    /// acknowledgement follows writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            match r {
                Some(waits) => self@.has_payload_row(*command)
                    && forall|b: BarrierId| #[trigger] waits@.contains(b)
                        <==> !self@.payload_stands(*command) && self@.writes(b, *command),
                None => !self@.has_payload_row(*command),
            },
    ))]
    pub(super) fn payload_row(&self, command: &CommandId) -> Option<Vec<BarrierId>> {
        if self.history.served_payloads.contains(command) || self.is_nothing(command) {
            return Some(Vec::new());
        }
        if !self.history.payloads.contains_key(command) {
            return None;
        }
        let queued = self.in_flight.writing(command);
        let mut writing: Vec<BarrierId> = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq().unref() == queued@,
                forall|b: BarrierId| #[trigger] writing@.contains(b)
                    <==> queued@.take(iter.index()).contains(b) && !self@.failed.contains(b),
        ))]
        for barrier in queued {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_push_contains(queued@.take(iter.index()), *barrier);
                lemma_push_contains(writing@, *barrier);
                assert(queued@.take(iter.index() + 1)
                    =~= queued@.take(iter.index()).push(*barrier));
            }
            if !self.is_failed(barrier) {
                writing.push(*barrier);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(queued@.take(queued@.len() as int) =~= queued@);
        }
        if let Some(batch) = self.catch_up.writing() {
            if !self.is_failed(&batch) && self.catch_up.is_running(command) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_push_contains(writing@, batch);
                }
                writing.push(batch);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_pulled(*command);
            if writing@.len() > 0 {
                assert(writing@.contains(writing@[0]));
            }
            assert forall|b: BarrierId| #[trigger] writing@.contains(b)
                <==> self@.writes(b, *command) by {
                assert(queued@.contains(b) <==> writes(self@.writing, b, *command));
            }
            assert(self@.has_payload_row(*command) <==> writing@.len() > 0) by {
                if self@.has_payload_row(*command) {
                    let b = choose|b: BarrierId| #[trigger] self@.writes(b, *command);
                    assert(writing@.contains(b));
                }
            }
        }
        if writing.is_empty() {
            None
        } else {
            Some(writing)
        }
    }

    /// Whether the newest row written here of `command`, durable or in
    /// flight, holds what its record does: its dependencies and its
    /// payload. A commit is not a row of its own, so the phase may be
    /// ahead. A command without a record has nothing to write.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.is_current(*command),
    ))]
    pub(super) fn is_current(&self, command: &CommandId) -> bool {
        row_current(self.table, &self.history.ledger, command)
    }

    /// Whether `command`'s record is ahead of its rows because the batch
    /// that wrote it failed, and is not yet written again.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.is_behind(*command),
    ))]
    pub(super) fn is_behind(&self, command: &CommandId) -> bool {
        self.unwritten.contains(command) && !self.is_current(command)
    }

    /// Whether every row a vote that names `command` claims of it is
    /// durable or in flight: its dependency row, of the record held now, and
    /// its payload row.
    ///
    /// Its payload row too: a later vote's batch can write the
    /// dependency row alone, waiting on the payload row in an
    /// earlier batch that then fails (task-d90). Named by a vote
    /// with the dependency row alone, a command whose payload no
    /// voter held durably was one a selection had to re-propose
    /// for that vote's sake, and the candidate waited on its
    /// payload for ever (protocol_sim row 21 with its queue
    /// failed, five voters, seed 378).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.is_settled(*command),
    ))]
    fn is_settled(&self, command: &CommandId) -> bool {
        self.history.ledger.written(command)
            && !self.is_behind(command)
            && self.payload_row(command).is_some()
    }

    /// Whether this replica has rows of `command` to write: it holds the
    /// command initialized, with its payload unless it is nothing, whose
    /// row is its dependency row alone (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.is_writable(*command),
    ))]
    fn is_writable(&self, command: &CommandId) -> bool {
        match self.table.record(command) {
            Some(record) => {
                record.payload.is_some()
                    && (record.is_nothing() || self.history.payloads.contains_key(command))
            }
            None => false,
        }
    }

    /// The commands that a batch of `command`, which depends on `deps`, has
    /// to write the rows of too: every one that `deps` reach that this
    /// replica holds with its payload and has no row of, durable or
    /// in flight (task-d90). Such a record is one whose own batch failed:
    /// it stays in the table, and every later batch on its keys names it.
    /// Written with the batch that names it, it is durable with that
    /// batch or fails with it, so no durable row here names a command
    /// this replica holds no row of. Before, a restart lost it while the
    /// later vote's row kept naming it, the member's records stopped short
    /// of what the leader had ordered before that vote, and a recovery
    /// re-proposed under other dependencies a command a fast quorum had
    /// decided (protocol_sim row 21, five voters, seed 608).
    ///
    /// Nothing is written at the failure itself: a fenced queue refuses
    /// every batch, and a write there would be refused and written again
    /// for ever (#197 review). Keyed on the record, not on the batch that
    /// failed, it covers a vote batch failed and then an adoption batch,
    /// in the order a journal failure fails a queue.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            carries(self@, command, deps@, r@),
    ))]
    pub(super) fn unwritten(&self, command: CommandId, deps: &[CommandId]) -> Vec<CommandId> {
        let mut carried: Vec<CommandId> = Vec::new();
        let mut seen: BTreeSet<CommandId> = BTreeSet::new();
        seen.insert(command);
        let mut stack = crate::commands::copied_deps(deps);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(seen@ =~= set![command]);
            lemma_walk_begins(self@, command, deps@, seen@);
            assert(carried@ =~= Seq::empty());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                btree_set_inv(&seen),
                walked(self@, command, deps@, carried@, seen@, stack@),
            decreases
                self@.table.records.dom().difference(carried@.to_set()).len(), stack@.len(),
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost known = seen@;
                let ghost whole = stack@;
            }
            let next = match stack.pop() {
                Some(next) => next,
                None => return carried,
            };
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost left = stack@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(left.push(next) =~= whole);
                self.lemma_pulled(next);
            }
            if !seen.insert(next) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(seen@ =~= known);
                    assert(known.insert(next) =~= known);
                    lemma_walk_skips(self@, command, deps@, carried@, known, left, next);
                }
                continue;
            }
            if self.is_settled(&next) || !self.is_writable(&next) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_walk_skips(self@, command, deps@, carried@, known, left, next);
                }
                continue;
            }
            if let Some(record) = self.table.record(&next) {
                stack.extend_from_slice(&record.deps);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(stack@ =~= left + record.deps@);
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_walk_carries(self@, command, deps@, carried@, known, left, next);
            }
            carried.push(next);
        }
    }

    /// The batches an acknowledgement published now waits for: every one in
    /// flight. The rows of the command and of what comes before it are all
    /// part of what the acknowledgement claims, so none of them may still be
    /// volatile when it leaves. The outbox drops a send when one of them
    /// fails.
    ///
    /// The batches that write payload rows alone are among them: a payload
    /// sent for a record already initialized is written in a batch of its
    /// own (task-d90), and a command that names the record claims that row
    /// too.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            forall|b: BarrierId| #[trigger] r@.contains(b) <==> self@.in_flight(b),
    ))]
    pub(super) fn rests_on(&self) -> Vec<BarrierId> {
        let ledger = &self.history.ledger;
        let mut waits = ledger.outstanding();
        let queued = self.in_flight.by_barrier.keys();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost listed = queued.remaining();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                *ledger == self.history.ledger,
                iter.seq() == listed,
                walks_keys(self.in_flight.by_barrier@, listed),
                forall|b: BarrierId| #[trigger] waits@.contains(b)
                    <==> self@.ledger.outstanding(b)
                        || listed.unref().take(iter.index()).contains(b),
        ))]
        for barrier in queued {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_push_contains(listed.unref().take(iter.index()), *barrier);
                lemma_push_contains(waits@, *barrier);
                assert(listed.unref().take(iter.index() + 1)
                    =~= listed.unref().take(iter.index()).push(*barrier));
            }
            if !ledger.is_outstanding(barrier) {
                waits.push(*barrier);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(listed.unref().take(listed.len() as int) =~= listed.unref());
            assert forall|b: BarrierId| #[trigger] waits@.contains(b)
                <==> self@.ledger.outstanding(b) || self@.writing.contains_key(b) by {
                assert(listed.unref().to_set().contains(b) == listed.unref().contains(b));
            }
        }
        if let Some(batch) = self.catch_up.writing() {
            if !self.is_failed(&batch) && !lists(&waits, &batch) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_push_contains(waits@, batch);
                }
                waits.push(batch);
            }
        }
        waits
    }
}

/// [`RowsHere::is_current`], over the table and the ledger alone.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        ledger.inv(),
    ensures
        r == is_current(table@, ledger@, *command),
))]
fn row_current(table: &CommandTable, ledger: &DurableLedger, command: &CommandId) -> bool {
    let record = match table.record(command) {
        Some(record) => record,
        None => return true,
    };
    let newest = ledger.newest(command);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_newest_is_one(ledger@, *command, held(newest));
    }
    match newest {
        Some(row) => row.payload == record.payload && same_set(&row.deps, &record.deps),
        None => false,
    }
}

// ---- What a vote's batch writes ----
/// The record that a batch submitted now writes of `command`: the table's,
/// demoted if it is one of `demoting`, what the Sync marker in flight takes
/// back.
///
/// The marker's batch wrote it demoted, and the table follows once that batch
/// is durable. Written from the table meanwhile, the earlier ballot's
/// acceptance landed after the marker and undid the demotion: the next report
/// named it at the new ballot, beside a voter that had accepted the command
/// there with other dependencies, and every selection that read both stopped
/// as `IncompatibleAccepted` (protocol_sim row 10 with answers on release,
/// five voters, seed 949). A command decided since stays as it is, as
/// [`super::install::take_back`] leaves it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_set_inv(demoting),
    ensures
        r is Some <==> table@.records.contains_key(*command),
        r matches Some(row) ==> written_as(table@, demoting@, *command, row),
))]
pub(super) fn as_written(
    table: &CommandTable,
    demoting: &BTreeSet<CommandId>,
    command: &CommandId,
) -> Option<CommandRecord> {
    let held = table.record(command)?;
    let mut row = copied_record(held);
    if demoting.contains(command)
        && row.payload.is_some()
        && (row.phase == Phase::PreAccept || row.phase == Phase::Accept)
    {
        row.demote();
    }
    Some(row)
}

/// The batch `barrier` writes the dependency row of `command` as `record`,
/// its payload row if `with_payload`, and both rows of each command it
/// carries, each as [`as_written`] has it.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        table.inv(),
        old(ledger).inv(),
        old(in_flight).inv(),
        btree_set_inv(demoting),
        forall|i: int| 0 <= i < carried@.len()
            ==> table@.records.contains_key(#[trigger] carried@[i]),
    ensures
        final(ledger).inv(),
        final(in_flight).inv(),
        stages(
            old(ledger)@, barrier, table@, demoting@, carried@, (command, record),
            final(ledger)@,
        ),
        final(in_flight)@ == queued_all(
            old(in_flight)@,
            barrier,
            if with_payload { carried@.push(command) } else { carried@ },
        ),
))]
pub(super) fn stage(
    table: &CommandTable,
    demoting: &BTreeSet<CommandId>,
    ledger: &mut DurableLedger,
    in_flight: &mut PayloadsInFlight,
    barrier: BarrierId,
    (command, record, with_payload): (CommandId, CommandRecord, bool),
    carried: &[CommandId],
) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost mut rows: Batch = Seq::empty();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(carried@.take(0) =~= Seq::empty());
        lemma_staged_none(ledger@, barrier);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == carried@,
            table.inv(),
            ledger.inv(),
            in_flight.inv(),
            btree_set_inv(demoting),
            forall|i: int| 0 <= i < carried@.len()
                ==> table@.records.contains_key(#[trigger] carried@[i]),
            copies(table@, demoting@, carried@.take(iter.index()), rows),
            ledger@ == staged_all(old(ledger)@, barrier, rows),
            in_flight@ == queued_all(old(in_flight)@, barrier, carried@.take(iter.index())),
    ))]
    for named in carried {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(carried@[iter.index()] == *named);
            assert(carried@.take(iter.index() + 1) =~= carried@.take(iter.index()).push(*named));
            assert(carried@.take(iter.index() + 1).drop_last() =~= carried@.take(iter.index()));
        }
        if let Some(copy) = as_written(table, demoting, named) {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_staged_one_more(old(ledger)@, barrier, rows, (*named, copy));
                rows = rows.push((*named, copy));
            }
            ledger.stage(barrier, *named, copy);
        }
        in_flight.push(barrier, *named);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(carried@.take(carried@.len() as int) =~= carried@);
        lemma_staged_one_more(old(ledger)@, barrier, rows, (command, record));
        assert(carried@.push(command).drop_last() =~= carried@);
    }
    ledger.stage(barrier, command, record);
    if with_payload {
        in_flight.push(barrier, command);
    }
}

// ---- What is written again after a failure ----
/// Keep the commands of `unwritten` whose records are still ahead of their
/// rows, and return those of them decided here, in identity order: the
/// others are left to the vote that names them.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        ledger.inv(),
        btree_set_inv(old(unwritten)),
    ensures
        btree_set_inv(final(unwritten)),
        final(unwritten)@ == old(unwritten)@.filter(
            |c: CommandId| table@.records.contains_key(c) && !is_current(table@, ledger@, c)),
        r@.no_duplicates(),
        forall|c: CommandId| #[trigger] r@.contains(c)
            <==> final(unwritten)@.contains(c) && table@.has_reached(c, Phase::Commit),
))]
pub(super) fn rows_due(
    table: &CommandTable,
    ledger: &DurableLedger,
    unwritten: &mut BTreeSet<CommandId>,
) -> Vec<CommandId> {
    keep_in_set(
        unwritten,
        #[cfg_attr(verus_keep_ghost, verus_spec(r: bool =>
            requires table.inv(), ledger.inv(),
            ensures r == (table@.records.contains_key(*c) && !is_current(table@, ledger@, *c)),
        ))]
        |c: &CommandId| table.record(c).is_some() && !row_current(table, ledger, c),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(unwritten@ =~= old(unwritten)@.filter(
            |c: CommandId| table@.records.contains_key(c) && !is_current(table@, ledger@, c)));
    }
    let mut due: Vec<CommandId> = Vec::new();
    let listed = unwritten.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_once(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            table.inv(),
            iter.seq() == all,
            all.unref().no_duplicates(),
            due@.no_duplicates(),
            forall|c: CommandId| #[trigger] due@.contains(c)
                <==> all.unref().take(iter.index()).contains(c)
                    && table@.has_reached(c, Phase::Commit),
    ))]
    for command in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            let past = all.unref().take(iter.index());
            assert(all.unref().take(iter.index() + 1) =~= past.push(*command));
            assert(all.unref()[iter.index()] == *command);
            assert(!past.contains(*command));
            lemma_listed_push(past, *command);
            lemma_listed_push(due@, *command);
        }
        let decided = match table.phase_of(command) {
            Some(phase) => phase >= Phase::Commit,
            None => false,
        };
        if decided {
            due.push(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.unref().take(all.len() as int) =~= all.unref());
        assert forall|c: CommandId| #[trigger] unwritten@.contains(c)
            <==> all.unref().contains(c) by {
            assert(all.unref().to_set().contains(c) == all.unref().contains(c));
        }
    }
    due
}
