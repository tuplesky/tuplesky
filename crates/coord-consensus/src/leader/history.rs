//! What a leader keeps of each command beside its record in the table, and
//! when it drops it (design Section 4.5, S8).
use alloc::collections::{BTreeMap, BTreeSet};

use coord_core::effect::BarrierId;
use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Proposal;
use crate::commands::CommandTable;
#[cfg(debug_assertions)]
use crate::forgetting::{FORGET_CHECK_EVERY, stray, unfound};
use crate::forgetting::{
    FORGET_PER_EXECUTION, HISTORY_SWEEP, forget_shared, keep_among, keep_barriers, keep_naming,
    keep_recorded, keep_unforgotten_indexed, sweep_due, sweep_shared, take_forgotten, unbind,
};
use crate::index::CommandMap;
use crate::rows::PayloadRecordV1;
use crate::summary::DurableLedger;
use crate::vote::VoteSet;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use machine_laws;

} // verus!
/// What a leader keeps of each command beside its record in the table.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub(super) struct History {
    pub(super) ledger: DurableLedger,
    pub(super) bindings: BTreeMap<RetryKey, CommandId>,
    pub(super) payloads: BTreeMap<CommandId, PayloadRecordV1>,
    /// Payloads this replica knows to be durable without having proposed
    /// them in this ballot: what it recovered, or made durable as a
    /// follower. A leader that serves only its own durable proposals
    /// cannot serve the payload of a recovered command it has no reason
    /// to propose again -- one it already executed -- and a voter that
    /// lacks it would ask for ever (task-d05).
    pub(super) served_payloads: BTreeSet<CommandId>,
    pub(super) votes: CommandMap<VoteSet>,
    pub(super) proposals: CommandMap<Proposal>,
    /// The proposals not yet both durable and executed, by sequence
    /// number (task-d46): what the per-vote and per-event passes read,
    /// instead of every proposal, which `proposals` keeps until the
    /// history sweep. Kept exact by `Leader::put_proposal`,
    /// `Leader::settle` and the sweep.
    pub(super) unsettled: BTreeSet<(u64, CommandId)>,
    /// Each proposal's current batch (task-d46): what a storage event is
    /// matched with, instead of a pass over every proposal.
    pub(super) by_barrier: BTreeMap<BarrierId, CommandId>,
    /// The durable proposals by sequence number (task-d59), entered as
    /// each becomes durable and left as it is replaced or swept: what
    /// `Leader::resend_unvoted` walks past each voter's highest
    /// adoption, instead of sorting every proposal `proposals` keeps
    /// until the history sweep.
    pub(super) durable: BTreeSet<(u64, CommandId)>,
    /// Re-proposals held back from a new leader's first batch
    /// (`REPROPOSE_BATCH`), by sequence number, until every voter has had
    /// its first send of them. Empty but after a takeover.
    pub(super) held_back: BTreeSet<(u64, CommandId)>,
    /// The commands whose collector answers on the release alone
    /// (task-d100, step A), marked by the voter before each submission
    /// of one is stepped: no reply and no copy of this leader's own
    /// acknowledgement goes to the frontend for them, and their release
    /// carries the decided payload's admission digest.
    pub(super) answer_on_release: BTreeSet<CommandId>,
    /// The marked commands whose submission was relayed to this leader
    /// alone (task-d102): every proposal of one carries its payload
    /// ([`ProtocolMessage::RelayedProposal`]), since the followers never
    /// got the submission. A subset of `answer_on_release`, let go with
    /// it.
    pub(super) relayed: BTreeSet<CommandId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl History {
    /// Drop the durable records, payloads, proposals and votes of
    /// forgotten commands, as a follower does (task-d05). A forgotten
    /// command executed long ago: nothing is decided, released or served
    /// for it any more.
    ///
    /// Due as a follower's is (task-d110): past a multiple of the table,
    /// once the records added and the commands executed since the last
    /// sweep come to more than half of what it kept.
    ///
    /// Each execution first drops the history of what the table has
    /// forgotten since, in the order it executed (task-d111's cut (d)),
    /// so the sweep below is a backstop, as at a follower.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            table.inv(),
        ensures
            final(self).inv(),
            old(self)@.only_forgets(table@, final(self)@),
            !sweep_waits(final(self).ledger@, table@, history_bound(capacity)),
            final(self).ledger@.queue == queue_left(
                old(self).ledger@.queue.push(executed),
                table@,
                FORGET_PER_EXECUTION,
                history_bound(capacity),
            ),
            stays_owed(
                old(self).ledger@.owed + queue_let_go(
                    old(self).ledger@.queue.push(executed),
                    table@,
                    FORGET_PER_EXECUTION,
                    history_bound(capacity),
                ),
                table@,
                final(self).ledger@.owed,
            ),
    ))]
    pub(super) fn forget(&mut self, executed: CommandId, table: &CommandTable, capacity: usize) {
        let threshold = capacity.saturating_mul(HISTORY_SWEEP);
        self.ledger.executed(executed);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost counted = *self;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(counted.ledger@.queue == old(self).ledger@.queue.push(executed));
            old(self)@.lemma_counted(table@, counted@);
        }
        self.forget_in_order(table, threshold);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost in_order = *self;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            old(self)@.lemma_forgets_on(table@, counted@, in_order@);
        }
        #[cfg(all(debug_assertions, not(verus_keep_ghost)))]
        if self.ledger.executions().is_multiple_of(FORGET_CHECK_EVERY) {
            self.check_forgetting(table);
        }
        let due = sweep_due(&mut self.ledger, table, threshold);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost asked = *self;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            in_order@.lemma_counted(table@, asked@);
            old(self)@.lemma_forgets_on(table@, in_order@, asked@);
        }
        if due {
            self.sweep(table);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_none_owed(table@, asked.ledger@.owed);
                asked@.lemma_swept(table@, self@);
                old(self)@.lemma_forgets_on(table@, asked@, self@);
            }
        }
    }

    /// Drop the history of the commands at the front of the forget queue
    /// that the table has forgotten (task-d111's cut (d)).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            table.inv(),
        ensures
            final(self).inv(),
            old(self)@.only_forgets(table@, final(self)@),
            final(self).ledger@.queue == queue_left(
                old(self).ledger@.queue,
                table@,
                FORGET_PER_EXECUTION,
                threshold,
            ),
            final(self).ledger@.owed == old(self).ledger@.owed + queue_let_go(
                old(self).ledger@.queue,
                table@,
                FORGET_PER_EXECUTION,
                threshold,
            ),
    ))]
    fn forget_in_order(&mut self, table: &CommandTable, threshold: usize) {
        let gone = take_forgotten(&mut self.ledger, table, FORGET_PER_EXECUTION, threshold);
        #[cfg(verus_keep_ghost)]
        proof! {
            old(self)@.lemma_taken(table@, self@, gone@, FORGET_PER_EXECUTION, threshold);
            lemma_queue_left(
                old(self).ledger@, table@, gone@, self.ledger@, FORGET_PER_EXECUTION, threshold,
            );
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost queue = self.ledger@.queue;
            let ghost owed = self.ledger@.owed;
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == gone@,
                self.inv(),
                table.inv(),
                old(self)@.forgetting(table@, self@, gone@, iter.index()),
                self.ledger@.queue == queue,
                self.ledger@.owed == owed,
        ))]
        for c in gone {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = *self;
            }
            self.forget_one(c);
            #[cfg(verus_keep_ghost)]
            proof! {
                old(self)@.lemma_forget_next(table@, before@, gone@, iter.index());
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            old(self)@.lemma_forgot_all(table@, self@, gone@);
        }
    }

    /// The sweep itself, whatever the ledger's size.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            table.inv(),
        ensures
            final(self).inv(),
            old(self).swept_to(table@, *final(self)),
    ))]
    fn sweep(&mut self, table: &CommandTable) {
        sweep_shared(
            &mut self.ledger,
            &mut self.payloads,
            &mut self.served_payloads,
            &mut self.votes,
            &mut self.bindings,
            table,
        );
        keep_unforgotten_indexed(&mut self.proposals, table);
        keep_recorded(&mut self.answer_on_release, table);
        keep_among(&mut self.relayed, &self.answer_on_release);
        keep_naming(&mut self.unsettled, &self.proposals);
        keep_naming(&mut self.durable, &self.proposals);
        keep_naming(&mut self.held_back, &self.proposals);
        keep_barriers(&mut self.by_barrier, &self.proposals);
    }

    /// Drop what this leader keeps about `command`, which the table has
    /// forgotten, from every map [`History::sweep`] walks, with the
    /// indexes over its proposal (task-d111's cut (d)).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).forgot(command, *final(self)),
    ))]
    fn forget_one(&mut self, command: CommandId) {
        forget_shared(
            &mut self.ledger,
            &mut self.payloads,
            &mut self.served_payloads,
            &mut self.votes,
            &mut self.bindings,
            command,
        );
        if let Some(proposal) = self.proposals.remove(&command) {
            self.unsettled.remove(&(proposal.seqnum, command));
            self.durable.remove(&(proposal.seqnum, command));
            self.held_back.remove(&(proposal.seqnum, command));
            unbind(&mut self.by_barrier, proposal.barrier, command);
        }
        self.answer_on_release.remove(&command);
        self.relayed.remove(&command);
    }
}

impl History {
    /// Nothing is kept yet.
    pub(super) fn new() -> Self {
        History {
            ledger: DurableLedger::new(),
            bindings: BTreeMap::new(),
            payloads: BTreeMap::new(),
            served_payloads: BTreeSet::new(),
            votes: CommandMap::new(),
            proposals: CommandMap::new(),
            unsettled: BTreeSet::new(),
            by_barrier: BTreeMap::new(),
            durable: BTreeSet::new(),
            held_back: BTreeSet::new(),
            answer_on_release: BTreeSet::new(),
            relayed: BTreeSet::new(),
        }
    }

    /// Debug check of cut (d) against the sweep it replaces, as a
    /// follower's (`Follower::check_forgetting`).
    #[cfg(debug_assertions)]
    fn check_forgetting(&self, table: &CommandTable) {
        let stray = stray(
            &self.ledger,
            &self.payloads,
            &self.served_payloads,
            &self.votes,
            &self.proposals,
            &self.bindings,
            table,
        );
        debug_assert!(
            stray.is_none(),
            "a forgotten command's history was kept and is not in the forget queue: {stray:?}"
        );
        let unfound = unfound(&self.ledger, &self.payloads, &self.bindings);
        debug_assert!(
            unfound.is_none(),
            "a binding names a command that names another key: {unfound:?}"
        );
        debug_assert!(
            self.held_back
                .iter()
                .all(|(_, c)| self.proposals.contains_key(c)),
            "a held-back re-proposal outlived its proposal"
        );
    }
}
