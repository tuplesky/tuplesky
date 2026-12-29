//! What a leader keeps of each command beside its record in the table, and
//! when it drops it (design Section 4.5, S8).
use alloc::collections::{BTreeMap, BTreeSet};

use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::proposals::Proposals;
use crate::commands::CommandTable;
#[cfg(debug_assertions)]
use crate::forgetting::{FORGET_CHECK_EVERY, stray, unfound};
use crate::forgetting::{
    FORGET_PER_EXECUTION, HISTORY_SWEEP, forget_shared, keep_among, keep_recorded, sweep_due,
    sweep_shared, take_forgotten,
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
    pub(super) proposals: Proposals,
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
            old(self)@.forgets_after(table@, executed, final(self)@),
            old(self).proposals@.drops(table@, final(self).proposals@),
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
            assert(counted@ == (HistoryView { ledger: counted.ledger@, ..old(self)@ }));
        }
        self.forget_in_order(table, threshold);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost in_order = *self;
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
            counted@.lemma_forgets_on(table@, in_order@, asked@);
        }
        if due {
            self.sweep(table);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_none_owed(table@, asked.ledger@.owed);
                asked@.lemma_swept(table@, self@);
                old(self).proposals@.lemma_sweep_drops(table@, asked.proposals@);
                counted@.lemma_forgets_on(table@, asked@, self@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            old(self)@.lemma_executed(table@, executed, counted@, self@);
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
            old(self).proposals@.drops(table@, final(self).proposals@),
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
            old(self).proposals.lemma_numbered();
            old(self).proposals@.lemma_drops_none(table@);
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
                old(self).proposals@.drops(table@, self.proposals@),
                forall|i: int| 0 <= i < gone@.len() ==> table@.is_forgotten(#[trigger] gone@[i]),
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
                old(self).proposals@.lemma_forget_drops(
                    table@, before.proposals@, gone@[iter.index()]);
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
        self.proposals.sweep(table);
        keep_recorded(&mut self.answer_on_release, table);
        keep_among(&mut self.relayed, &self.answer_on_release);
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
        self.proposals.forget(command);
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
            proposals: Proposals::new(),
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
            self.proposals.by_command(),
            &self.bindings,
            table,
        );
        debug_assert!(
            stray.is_none(),
            "an executed command's history is kept and it is not in the forget queue: {stray:?}"
        );
        let unfound = unfound(&self.ledger, &self.payloads, &self.bindings);
        debug_assert!(
            unfound.is_none(),
            "a binding names a command that names another key: {unfound:?}"
        );
    }
}
