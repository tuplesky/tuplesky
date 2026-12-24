//! What a follower keeps of each command beside its record in the table, and
//! when it drops it (design Section 4.5, S8).
use alloc::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use core::cell::Cell;

use coord_types::identity::Digest32;
use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::HeldProposal;
use crate::commands::{CommandRecord, CommandTable, is_nothing};
#[cfg(debug_assertions)]
use crate::forgetting::{FORGET_CHECK_EVERY, stray, unfound};
use crate::forgetting::{
    FORGET_PER_EXECUTION, HISTORY_SWEEP, forget_shared, keep_recorded, keep_unforgotten_indexed,
    keep_waiting, note, sweep_due, sweep_shared, take_forgotten, wake_held,
};
use crate::index::{CommandMap, keep_in_set};
use crate::phase::Phase;
use crate::recovery::SyncEntry;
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
/// What a follower keeps of each command beside its record in the table.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub(super) struct History {
    pub(super) ledger: DurableLedger,
    pub(super) bindings: BTreeMap<RetryKey, CommandId>,
    pub(super) payloads: BTreeMap<CommandId, PayloadRecordV1>,
    pub(super) served_payloads: BTreeSet<CommandId>,
    pub(super) votes: CommandMap<VoteSet>,
    /// Adopted commands: leader sequence number and whether durable.
    pub(super) adopted: CommandMap<(u64, bool)>,
    /// The adopted commands with no payload here (task-d46): the part of
    /// `Follower::missing_payloads` that `adopted` contributes, kept as
    /// the two maps change. `adopted` keeps executed commands until the
    /// history sweep, so reading it whole each turn cost the history.
    pub(super) adopted_lacking: BTreeSet<CommandId>,
    /// The held proposals with no payload here, kept like
    /// `adopted_lacking` (task-d46). A replica that falls behind holds up
    /// to `HELD_PROPOSAL_SLACK` tables of proposals, and reading them all
    /// on every turn kept it behind.
    pub(super) held_lacking: BTreeSet<CommandId>,
    /// The commands pending a Sync's installation with no payload here
    /// (task-d109): the part of `Follower::missing_payloads` that
    /// `sync_pending` contributes, kept as it and `payloads` change. Read
    /// by walking `sync_pending` whole, twice a call and twice a turn, it
    /// held a restarted voter's loop at a full core (#98, run
    /// 42933821595).
    pub(super) sync_lacking: BTreeSet<CommandId>,
    /// Every command pending a Sync's installation that this replica
    /// holds below COMMIT under other facts than the last Sync named
    /// (`Follower::awaits_named_facts`), and perhaps some that no
    /// longer do (task-d109). It starts to only when the Sync names its
    /// facts, when it is pending again, or when its record's payload is
    /// bound, and each of those notes it; the set is filtered when read,
    /// as `rebinds` is.
    pub(super) sync_refacts: BTreeSet<CommandId>,
    /// The held proposals to examine at the next `advance_pending`: the
    /// ones held since, and the ones whose blocker the table noted a
    /// change for (task-d46). Every held proposal that can be adopted is
    /// here or in `held_waiters` under a command whose change is noted.
    pub(super) held_check: BTreeSet<CommandId>,
    /// The held proposals that cannot be adopted yet, under the one
    /// command each waits on first (`held_blocker`), as task-d26 keeps
    /// pending Sync entries: adopting no longer reads every held proposal
    /// on every event, which kept a replica that had fallen behind there.
    /// An entry may name a proposal no longer held; it is dropped when
    /// read, and at the history sweep.
    pub(super) held_waiters: BTreeMap<CommandId, BTreeSet<CommandId>>,
    /// The commands whose collector answers on the leader's release
    /// alone (task-d100, step A), marked by the voter before each
    /// submission of one is stepped: this replica's acknowledgements of
    /// them go to the leader only, and it keeps nothing to repair.
    pub(super) answer_on_release: BTreeSet<CommandId>,
    /// Durable adoptions with a sequence number of their ballot, by that
    /// number: what `Follower::commit_through_leader` reads instead of
    /// every accepted command (lever 2, step 1). An entry names its
    /// command's adoption as `adopted` holds it: it goes when the frontier
    /// passes its command committed, and with the adoption, wherever
    /// `adopted` drops or replaces it (forgetting, the sweep, a release, a
    /// proposal taken again), whether or not a frontier comes (Codex on
    /// #269). One whose command is below ACCEPT stays. So it is never
    /// larger than `adopted`, which forgetting bounds.
    pub(super) frontier_ready: BTreeSet<(u64, CommandId)>,
    /// Entries the history sweep looked at, for the test that measures
    /// it (audit on #98, item 1).
    #[cfg(test)]
    pub(super) swept: Cell<u64>,
}

/// What the indexes of a [`History`] are read against: the table, and
/// what waits for a payload or for a Sync's installation.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub(super) struct Waiting<'a> {
    pub(super) table: &'a CommandTable,
    pub(super) held: &'a BTreeMap<CommandId, HeldProposal>,
    pub(super) kept: &'a BTreeMap<CommandId, (u64, PayloadRecordV1)>,
    pub(super) sync_pending: &'a BTreeMap<CommandId, SyncEntry>,
    pub(super) named_facts: &'a BTreeMap<CommandId, Digest32>,
}

/// Whether an adopted `command` has no payload to lack as a nothing
/// (task-d121): its record a nothing, or the record retired as one. A
/// nothing executed and retired stays adopted until the table forgets
/// it, and the index of adopted commands lacking a payload must not take
/// it back in the meantime.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == was_nothing(table@, *command),
))]
pub(super) fn adopted_as_nothing(table: &CommandTable, command: &CommandId) -> bool {
    match table.record(command) {
        Some(record) => record.is_nothing(),
        None => table.decided_nothing(command),
    }
}

/// Whether a held proposal is of a nothing (task-d121).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires btree_map_inv(held),
    ensures r == (held@.contains_key(*command)
        && held@[*command].proposal.admission == NOTHING_ADMISSION),
))]
pub(super) fn proposes_nothing(
    held: &BTreeMap<CommandId, HeldProposal>,
    command: &CommandId,
) -> bool {
    match held.get(command) {
        Some(held) => is_nothing(&held.proposal.admission),
        None => false,
    }
}

/// Whether a pending Sync entry carries a nothing (task-d121).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires btree_map_inv(pending),
    ensures r == (pending@.contains_key(*command)
        && pending@[*command].admission == Some(NOTHING_ADMISSION)),
))]
pub(super) fn carries_nothing(
    pending: &BTreeMap<CommandId, SyncEntry>,
    command: &CommandId,
) -> bool {
    match pending.get(command) {
        Some(entry) => match &entry.admission {
            Some(admission) => is_nothing(admission),
            None => false,
        },
        None => false,
    }
}

/// Whether `adopted` holds `command`'s durable adoption under `seqnum`:
/// what an entry of the commit frontier's index names (Codex on #269).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures r == adoption_named(adopted@, (seqnum, *command)),
))]
pub(super) fn names_adoption(
    adopted: &CommandMap<(u64, bool)>,
    seqnum: u64,
    command: &CommandId,
) -> bool {
    match adopted.get(command) {
        Some((adopted_at, durable)) => *durable && *adopted_at == seqnum,
        None => false,
    }
}

/// Whether `table` holds `command` below COMMIT under other facts than
/// the last Sync installed named (task-d14, task-d109): the part of
/// `Follower::awaits_selected_facts` a selection the campaign has not
/// bound does not override.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(), btree_map_inv(named_facts),
    ensures r == facts_awaited(table@, named_facts@, *command),
))]
pub(super) fn awaits_named_facts(
    table: &CommandTable,
    named_facts: &BTreeMap<CommandId, Digest32>,
    command: &CommandId,
) -> bool {
    let named = match named_facts.get(command) {
        Some(named) => named,
        None => return false,
    };
    if is_nothing(named) {
        return false;
    }
    match table.record(command) {
        Some(record) if record.phase < Phase::Commit => match &record.payload {
            Some(payload) => *payload != *named,
            None => false,
        },
        _ => false,
    }
}

/// The payload of `command` went: a proposal held for it lacks one again,
/// unless its own is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(lacking)),
        btree_map_inv(held),
        btree_map_inv(kept),
    ensures
        btree_set_inv(final(lacking)),
        final(lacking)@ == (if held@.contains_key(command) && !kept@.contains_key(command) {
            old(lacking)@.insert(command)
        } else {
            old(lacking)@
        }),
))]
fn lack_held<H, K>(
    lacking: &mut BTreeSet<CommandId>,
    held: &BTreeMap<CommandId, H>,
    kept: &BTreeMap<CommandId, K>,
    command: CommandId,
) {
    if held.contains_key(&command) && !kept.contains_key(&command) {
        lacking.insert(command);
    }
}

/// Drop `command`'s adoption, with what the indexes over the adoptions
/// hold of it.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(lacking)),
        btree_set_inv(old(ready)),
    ensures
        btree_set_inv(final(lacking)),
        btree_set_inv(final(ready)),
        final(adopted)@ == old(adopted)@.remove(command),
        final(lacking)@ == (if old(adopted)@.contains_key(command) {
            old(lacking)@.remove(command)
        } else {
            old(lacking)@
        }),
        final(ready)@ == (if old(adopted)@.contains_key(command) {
            old(ready)@.remove((old(adopted)@[command].0, command))
        } else {
            old(ready)@
        }),
))]
pub(super) fn drop_adoption(
    adopted: &mut CommandMap<(u64, bool)>,
    lacking: &mut BTreeSet<CommandId>,
    ready: &mut BTreeSet<(u64, CommandId)>,
    command: CommandId,
) {
    if let Some((seqnum, _)) = adopted.remove(&command) {
        lacking.remove(&command);
        ready.remove(&(seqnum, command));
    }
}

/// Keep of the commit frontier's index what names an adoption that
/// `adopted` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(ready)),
    ensures
        btree_set_inv(final(ready)),
        final(ready)@ == adoptions_named(adopted@, old(ready)@),
))]
fn keep_adopted(ready: &mut BTreeSet<(u64, CommandId)>, adopted: &CommandMap<(u64, bool)>) {
    keep_in_set(
        ready,
        specified!((r: bool => ensures r == adoption_named(adopted@, *named))
            |named: &(u64, CommandId)| -> bool { names_adoption(adopted, named.0, &named.1) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ready@ =~= adoptions_named(adopted@, old(ready)@));
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl History {
    /// Drop the durable records and payloads of commands this replica
    /// keeps nothing else about ([`CommandTable::forgotten`]), once there
    /// are enough of them to be worth a pass (task-d05).
    ///
    /// Neither is reported or served for such a command any more, so
    /// keeping them made the memory of a long-running voter grow with its
    /// history. The sweep runs when the ledger has outgrown a multiple of
    /// the table, and the records added and the commands executed since
    /// the last sweep come to more than half of what it kept
    /// ([`DurableLedger::sweep_due`]). So it is amortized over the work
    /// that made it necessary, also at a voter behind, whose ledger holds
    /// more than that the table does not forget (task-d110).
    ///
    /// Each execution first drops the history of what the table has
    /// forgotten since, in the order it executed (task-d111's cut (d)):
    /// the entries of a few commands, not a walk of every map. In steady
    /// state that keeps the ledger under the sweep's threshold, so the
    /// sweep is a backstop, for what the queue let go unforgotten.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            waiting.inv(),
        ensures
            final(self).inv(),
            old(self)@.forgets_after(waiting.table@, executed, final(self)@),
            !sweep_waits(final(self).ledger@, waiting.table@, history_bound(capacity)),
            final(self).ledger@.queue == queue_left(
                old(self).ledger@.queue.push(executed),
                waiting.table@,
                FORGET_PER_EXECUTION,
                history_bound(capacity),
            ),
            stays_owed(
                old(self).ledger@.owed + queue_let_go(
                    old(self).ledger@.queue.push(executed),
                    waiting.table@,
                    FORGET_PER_EXECUTION,
                    history_bound(capacity),
                ),
                waiting.table@,
                final(self).ledger@.owed,
            ),
    ))]
    pub(super) fn forget(&mut self, executed: CommandId, waiting: &Waiting, capacity: usize) {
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
        self.forget_in_order(waiting, threshold);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost in_order = *self;
        }
        #[cfg(all(debug_assertions, not(verus_keep_ghost)))]
        if self.ledger.executions().is_multiple_of(FORGET_CHECK_EVERY) {
            self.check_forgetting(waiting.table);
        }
        let due = sweep_due(&mut self.ledger, waiting.table, threshold);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost asked = *self;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            in_order@.lemma_counted(waiting.table@, asked@);
            counted@.lemma_forgets_on(waiting.table@, in_order@, asked@);
        }
        if due {
            self.sweep(waiting);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_none_owed(waiting.table@, asked.ledger@.owed);
                asked@.lemma_swept(waiting.table@, self@);
                counted@.lemma_forgets_on(waiting.table@, asked@, self@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            old(self)@.lemma_executed(waiting.table@, executed, counted@, self@);
        }
    }

    /// Drop the history of the commands at the front of the forget queue
    /// that the table has forgotten (task-d111's cut (d)).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            waiting.inv(),
        ensures
            final(self).inv(),
            old(self)@.only_forgets(waiting.table@, final(self)@),
            final(self).ledger@.queue == queue_left(
                old(self).ledger@.queue,
                waiting.table@,
                FORGET_PER_EXECUTION,
                threshold,
            ),
            final(self).ledger@.owed == old(self).ledger@.owed + queue_let_go(
                old(self).ledger@.queue,
                waiting.table@,
                FORGET_PER_EXECUTION,
                threshold,
            ),
    ))]
    fn forget_in_order(&mut self, waiting: &Waiting, threshold: usize) {
        let gone = take_forgotten(
            &mut self.ledger,
            waiting.table,
            FORGET_PER_EXECUTION,
            threshold,
        );
        #[cfg(verus_keep_ghost)]
        proof! {
            old(self)@.lemma_taken(waiting.table@, self@, gone@, FORGET_PER_EXECUTION, threshold);
            lemma_queue_left(
                old(self).ledger@, waiting.table@, gone@, self.ledger@, FORGET_PER_EXECUTION, threshold,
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
                waiting.inv(),
                old(self)@.forgetting(waiting.table@, self@, gone@, iter.index()),
                self.ledger@.queue == queue,
                self.ledger@.owed == owed,
        ))]
        for c in gone {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = *self;
            }
            self.forget_one(c, waiting);
            #[cfg(verus_keep_ghost)]
            proof! {
                old(self)@.lemma_forget_next(waiting.table@, before@, gone@, iter.index());
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            old(self)@.lemma_forgot_all(waiting.table@, self@, gone@);
        }
    }

    /// Drop what this replica keeps about `command`, which the table has
    /// forgotten, from every map the sweep walks: what
    /// [`History::sweep`] does for it, and the indexes kept with
    /// those maps updated for it alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            waiting.inv(),
        ensures
            final(self).inv(),
            old(self).forgot(command, *waiting, *final(self)),
    ))]
    fn forget_one(&mut self, command: CommandId, waiting: &Waiting) {
        let had_payload = forget_shared(
            &mut self.ledger,
            &mut self.payloads,
            &mut self.served_payloads,
            &mut self.votes,
            &mut self.bindings,
            command,
        );
        self.answer_on_release.remove(&command);
        drop_adoption(
            &mut self.adopted,
            &mut self.adopted_lacking,
            &mut self.frontier_ready,
            command,
        );
        self.look_again(command, had_payload, waiting);
    }

    /// `command` is forgotten, and its payload, if `had_payload`, with it:
    /// what waited on either is to be looked at again.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            waiting.inv(),
        ensures
            final(self).inv(),
            old(self).looks_again(command, had_payload, *waiting, *final(self)),
    ))]
    fn look_again(&mut self, command: CommandId, had_payload: bool, waiting: &Waiting) {
        if had_payload {
            lack_held(&mut self.held_lacking, waiting.held, waiting.kept, command);
        }
        // Held proposals waiting on a command forgotten here wait on
        // nothing that will move again: looked at again at the next
        // adoption, as the sweep's pruning would leave them.
        wake_held(
            &mut self.held_check,
            &mut self.held_waiters,
            waiting.held,
            command,
        );
        self.note_sync(command, waiting);
    }

    /// The sweep itself, whatever the ledger's size.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            waiting.inv(),
        ensures
            final(self).inv(),
            old(self).swept_to(*waiting, *final(self)),
    ))]
    pub(super) fn sweep(&mut self, waiting: &Waiting) {
        #[cfg(test)]
        self.swept.set(
            self.swept.get()
                + (self.ledger.len()
                    + self.payloads.len()
                    + self.votes.len()
                    + self.adopted.len()
                    + self.bindings.len()) as u64,
        );
        let table = waiting.table;
        sweep_shared(
            &mut self.ledger,
            &mut self.payloads,
            &mut self.served_payloads,
            &mut self.votes,
            &mut self.bindings,
            table,
        );
        keep_recorded(&mut self.answer_on_release, table);
        // The adoption order of a forgotten command decides nothing more,
        // and kept without its payload it would read as a payload still
        // missing.
        keep_unforgotten_indexed(&mut self.adopted, table);
        keep_adopted(&mut self.frontier_ready, &self.adopted);
        self.adopted_lacking = self.adopted_without_payload(waiting.table);
        self.held_lacking = self.held_without_payload(waiting);
        self.note_sync_all(waiting);
        keep_waiting(&mut self.held_waiters, waiting.held);
    }

    /// The adopted commands with no payload here, but for those held as
    /// nothing, which have none to lack (task-d46, task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            table.inv(),
        ensures
            btree_set_inv(&r),
            forall|c: CommandId| #[trigger] r@.contains(c) <==> self.adopted_lacks(table@, c),
    ))]
    pub(super) fn adopted_without_payload(&self, table: &CommandTable) -> BTreeSet<CommandId> {
        let mut lacking = BTreeSet::new();
        let adopted = self.adopted.commands();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                table.inv(),
                btree_set_inv(&lacking),
                iter.seq().unref() == adopted@,
                adopted@.to_set() == self.adopted@.dom(),
                forall|c: CommandId| #[trigger] lacking@.contains(c)
                    <==> self.adopted_lacks(table@, c) && adopted@.take(iter.index()).contains(c),
        ))]
        for c in adopted.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_one(adopted@, iter.index());
            }
            if !self.payloads.contains_key(c) && !adopted_as_nothing(table, c) {
                lacking.insert(*c);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_took_all(adopted@);
        }
        lacking
    }

    /// The held proposals with no payload here, neither recorded nor kept
    /// beside them, but for those of a nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            waiting.inv(),
        ensures
            btree_set_inv(&r),
            forall|c: CommandId| #[trigger] r@.contains(c) <==> self.held_lacks(*waiting, c),
    ))]
    fn held_without_payload(&self, waiting: &Waiting) -> BTreeSet<CommandId> {
        let mut lacking = BTreeSet::new();
        let held = waiting.held.keys();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost listed = held.remaining().unref();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                waiting.inv(),
                btree_set_inv(&lacking),
                iter.seq().unref() == listed,
                listed.to_set() == waiting.held@.dom(),
                forall|c: CommandId| #[trigger] lacking@.contains(c)
                    <==> self.held_lacks(*waiting, c) && listed.take(iter.index()).contains(c),
        ))]
        for c in held {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_one(listed, iter.index());
            }
            if !waiting.kept.contains_key(c)
                && !self.payloads.contains_key(c)
                && !proposes_nothing(waiting.held, c)
            {
                lacking.insert(*c);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_took_all(listed);
        }
        lacking
    }

    /// Re-read whether `command`, pending a Sync's installation, has no
    /// payload here or is held under other facts than the Sync named,
    /// after `sync_pending`, `payloads` or its record's payload changed
    /// for it (task-d109).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            waiting.inv(),
        ensures
            final(self).inv(),
            *final(self) == (History {
                sync_lacking: final(self).sync_lacking,
                sync_refacts: final(self).sync_refacts,
                ..*old(self)
            }),
            final(self).sync_lacking@ == noted(
                old(self).sync_lacking@, command, old(self).sync_lacks(*waiting, command)),
            final(self).sync_refacts@ == noted(
                old(self).sync_refacts@, command, waiting.sync_waits_facts(command)),
    ))]
    pub(super) fn note_sync(&mut self, command: CommandId, waiting: &Waiting) {
        let (lacks, refacts) = self.sync_waits(&command, waiting);
        note(&mut self.sync_lacking, command, lacks);
        note(&mut self.sync_refacts, command, refacts);
    }

    /// Whether `command`, pending a Sync's installation, has no payload
    /// here, and whether it is held under other facts than the Sync named.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            waiting.inv(),
        ensures
            r.0 == self.sync_lacks(*waiting, *command),
            r.1 == waiting.sync_waits_facts(*command),
    ))]
    fn sync_waits(&self, command: &CommandId, waiting: &Waiting) -> (bool, bool) {
        let pending = waiting.sync_pending.contains_key(command);
        let lacks = pending
            && !self.payloads.contains_key(command)
            && !carries_nothing(waiting.sync_pending, command);
        (
            lacks,
            pending && awaits_named_facts(waiting.table, waiting.named_facts, command),
        )
    }

    /// [`History::note_sync`] for every command pending a Sync's
    /// installation, after `sync_pending` or the named facts were
    /// replaced whole: a Sync's installation, or a sweep of `payloads`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            waiting.inv(),
        ensures
            final(self).inv(),
            *final(self) == (History {
                sync_lacking: final(self).sync_lacking,
                sync_refacts: final(self).sync_refacts,
                ..*old(self)
            }),
            forall|c: CommandId| #[trigger] final(self).sync_lacking@.contains(c)
                <==> old(self).sync_lacks(*waiting, c),
            forall|c: CommandId| #[trigger] final(self).sync_refacts@.contains(c)
                <==> waiting.sync_waits_facts(c),
    ))]
    pub(super) fn note_sync_all(&mut self, waiting: &Waiting) {
        let mut lacking = BTreeSet::new();
        let mut refacts = BTreeSet::new();
        let pending = waiting.sync_pending.keys();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost listed = pending.remaining().unref();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                waiting.inv(),
                *self == *old(self),
                btree_set_inv(&lacking),
                btree_set_inv(&refacts),
                iter.seq().unref() == listed,
                listed.to_set() == waiting.sync_pending@.dom(),
                forall|c: CommandId| #[trigger] lacking@.contains(c)
                    <==> self.sync_lacks(*waiting, c) && listed.take(iter.index()).contains(c),
                forall|c: CommandId| #[trigger] refacts@.contains(c)
                    <==> waiting.sync_waits_facts(c) && listed.take(iter.index()).contains(c),
        ))]
        for c in pending {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_one(listed, iter.index());
            }
            if !self.payloads.contains_key(c) && !carries_nothing(waiting.sync_pending, c) {
                lacking.insert(*c);
            }
            if awaits_named_facts(waiting.table, waiting.named_facts, c) {
                refacts.insert(*c);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_took_all(listed);
        }
        self.sync_lacking = lacking;
        self.sync_refacts = refacts;
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl History {
    /// Nothing is kept yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r.waits_on_nothing(),
            r.ledger@ == Ledger::empty(),
            r.bindings@ == Map::<RetryKey, CommandId>::empty(),
            r.payloads@ == Map::<CommandId, PayloadRecordV1>::empty(),
            r.served_payloads@ == Set::<CommandId>::empty(),
            r.adopted@ == Map::<CommandId, (u64, bool)>::empty(),
            r.adopted_lacking@ == Set::<CommandId>::empty(),
    ))]
    pub(super) fn new() -> Self {
        History {
            ledger: DurableLedger::new(),
            bindings: BTreeMap::new(),
            payloads: BTreeMap::new(),
            served_payloads: BTreeSet::new(),
            votes: CommandMap::new(),
            adopted: CommandMap::new(),
            adopted_lacking: BTreeSet::new(),
            held_lacking: BTreeSet::new(),
            sync_lacking: BTreeSet::new(),
            sync_refacts: BTreeSet::new(),
            held_check: BTreeSet::new(),
            held_waiters: BTreeMap::new(),
            answer_on_release: BTreeSet::new(),
            frontier_ready: BTreeSet::new(),
            #[cfg(test)]
            swept: Cell::new(0),
        }
    }

    /// Every payload held is durable, and served to who asks for it: what
    /// a restart reads from its rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            *final(self) == (History {
                served_payloads: final(self).served_payloads,
                ..*old(self)
            }),
            final(self).served_payloads@ == old(self).payloads@.dom(),
    ))]
    pub(super) fn serve_payloads(&mut self) {
        let mut served = BTreeSet::new();
        let held = self.payloads.keys();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost listed = held.remaining().unref();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                btree_set_inv(&served),
                iter.seq().unref() == listed,
                served@ == listed.take(iter.index()).to_set(),
        ))]
        for command in held {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_one(listed, iter.index());
            }
            served.insert(*command);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_took_all(listed);
        }
        self.served_payloads = served;
    }

    /// As adopted, every command that `table` holds at ACCEPT or past it,
    /// durable and with no order of a ballot's: what a restart reads from
    /// its rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            table.inv(),
            old(self).adopted@ == Map::<CommandId, (u64, bool)>::empty(),
        ensures
            final(self).inv(),
            *final(self) == (History { adopted: final(self).adopted, ..*old(self) }),
            final(self).adopted@ == accepted_adoptions(table@),
    ))]
    pub(super) fn adopt_accepted(&mut self, table: &CommandTable) {
        let accepted = table.commands_where(specified!(
            (r: bool => ensures r == (record.payload is Some
                && rank(record.phase) >= rank(Phase::Accept)))
            |record: &CommandRecord| -> bool {
                record.payload.is_some() && record.phase >= Phase::Accept
            }
        ));
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == accepted@,
                self.inv(),
                *self == (History { adopted: self.adopted, ..*old(self) }),
                self.adopted@.dom() == accepted@.take(iter.index()).to_set(),
                forall|c: CommandId| #[trigger] self.adopted@.contains_key(c)
                    ==> self.adopted@[c] == (u64::MAX, true),
        ))]
        for command in &accepted {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_one(accepted@, iter.index());
            }
            self.adopted.insert(*command, (u64::MAX, true));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_took_all(accepted@);
            assert(self.adopted@ =~= accepted_adoptions(table@));
        }
    }

    /// Re-read whether `command` is adopted or held here with no payload,
    /// and whether it waits for a Sync's installation, after `adopted`,
    /// `held`, `payloads` or its record's payload changed for it
    /// (task-d46).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            waiting.inv(),
        ensures
            final(self).inv(),
            old(self).notes_lacking(command, *waiting, *final(self)),
    ))]
    pub(super) fn note_lacking(&mut self, command: CommandId, waiting: &Waiting) {
        let lacks = !self.payloads.contains_key(&command);
        let adopted = lacks
            && self.adopted.contains_key(&command)
            && !adopted_as_nothing(waiting.table, &command);
        note(&mut self.adopted_lacking, command, adopted);
        let held = lacks
            && waiting.held.contains_key(&command)
            && !waiting.kept.contains_key(&command)
            && !proposes_nothing(waiting.held, &command);
        note(&mut self.held_lacking, command, held);
        self.note_sync(command, waiting);
    }
}

impl History {
    /// Debug check of cut (d) against the sweep it replaces: every entry
    /// the sweep would drop now is of a command still in the forget queue,
    /// or one the queue let go unforgotten that no sweep has dropped yet,
    /// so that a sweep is still owed (#221 review). One left out of both
    /// would be left to the threshold's sweep alone.
    #[cfg(debug_assertions)]
    fn check_forgetting(&self, table: &CommandTable) {
        let stray = stray(
            &self.ledger,
            &self.payloads,
            &self.served_payloads,
            &self.votes,
            &self.adopted,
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
        // The commit frontier's index names only adoptions `adopted`
        // holds, so forgetting bounds it as it bounds `adopted` (Codex on
        // #269).
        let unnamed = self
            .frontier_ready
            .iter()
            .find(|(seqnum, c)| !names_adoption(&self.adopted, *seqnum, c));
        debug_assert!(
            unnamed.is_none(),
            "the commit frontier's index names an adoption not held: {unnamed:?}"
        );
    }
}
