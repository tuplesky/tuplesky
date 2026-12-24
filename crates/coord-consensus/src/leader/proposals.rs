//! The proposals of a leader's ballot: the number each one has, what became
//! of its batch, and how far they are committed (design Sections 4.7 and 4.8).
#![expect(clippy::collapsible_if, reason = "Verus reads no let chain")]

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
#[cfg(test)]
use core::cell::Cell;
use core::ops::Bound;

use coord_core::effect::BarrierId;
use coord_types::CommandId;
use coord_types::identity::Digest32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Proposal;
use super::takeover::{executed_here, preaccepted_here, undecided_here};
use crate::commands::CommandTable;
use crate::forgetting::{keep_barriers, keep_naming, keep_unforgotten_indexed, unbind};
use crate::index::{CommandMap, first_from};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use super::release::proof::*;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use machine_laws;

} // verus!
/// What a leader proposed in its ballot, until the table forgets it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub(super) struct Proposals {
    by_command: CommandMap<Proposal>,
    /// The number of the next proposal: every one below it was given to a
    /// proposal of this ballot, and to one only.
    next: u64,
    /// The proposals not yet both durable and executed, by sequence
    /// number (task-d46): what the per-vote and per-event passes read,
    /// instead of every proposal, which `by_command` keeps until the
    /// history sweep.
    unsettled: BTreeSet<(u64, CommandId)>,
    /// Each proposal's current batch (task-d46): what a storage event is
    /// matched with, instead of a pass over every proposal.
    by_barrier: BTreeMap<BarrierId, CommandId>,
    /// The durable proposals by sequence number (task-d59): what
    /// `Leader::resend_unvoted` walks past each voter's highest
    /// adoption, instead of sorting every proposal `by_command` keeps
    /// until the history sweep.
    durable: BTreeSet<(u64, CommandId)>,
    /// Re-proposals held back from a new leader's first batch
    /// (`REPROPOSE_BATCH`), by sequence number, until every voter has had
    /// its first send of them. Empty but after a takeover.
    held_back: BTreeSet<(u64, CommandId)>,
    /// Entries that [`Proposals::next_unexecuted`] read (task-d111's cut
    /// (e)), for the test that bounds them.
    #[cfg(test)]
    pub(super) walked: Cell<u64>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Proposals {
    /// Nothing is proposed yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Proposed::none(),
    ))]
    pub(super) fn new() -> Self {
        let none = Proposals {
            by_command: CommandMap::new(),
            next: 0,
            unsettled: BTreeSet::new(),
            by_barrier: BTreeMap::new(),
            durable: BTreeSet::new(),
            held_back: BTreeSet::new(),
            #[cfg(test)]
            walked: Cell::new(0),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(none@.held_back =~= Set::empty());
        }
        none
    }

    /// The number the next proposal has.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.next))]
    pub(super) const fn next(&self) -> u64 {
        self.next
    }

    /// The proposal of `command`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == (if self@.held.contains_key(*command) {
                Some(&self@.held[*command])
            } else {
                None
            }),
    ))]
    pub(super) fn get(&self, command: &CommandId) -> Option<&Proposal> {
        self.by_command.get(command)
    }

    /// Whether `command` has a proposal.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.held.contains_key(*command)))]
    pub(super) fn contains(&self, command: &CommandId) -> bool {
        self.by_command.contains_key(command)
    }

    /// How many commands have a proposal.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.held.len()))]
    pub(super) fn len(&self) -> usize {
        self.by_command.len()
    }

    /// The command whose proposal `barrier` writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            match r {
                Some(c) => self@.held.contains_key(c) && self@.held[c].barrier == *barrier,
                None => !self@.writes(*barrier),
            },
    ))]
    pub(super) fn at_barrier(&self, barrier: &BarrierId) -> Option<CommandId> {
        self.by_barrier.get(barrier).copied()
    }

    /// Enter `proposal`, the next of the ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self)@.takes(proposal),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.put(proposal),
    ))]
    pub(super) fn put(&mut self, proposal: Proposal) {
        #[cfg(not(verus_keep_ghost))]
        debug_assert!(
            proposal.seqnum == self.next
                && !proposal.durable
                && !proposal.executed
                && !self.contains(&proposal.command)
                && !self.by_barrier.contains_key(&proposal.barrier),
            "a proposal out of its turn: {proposal:?}"
        );
        let command = proposal.command;
        let key = (proposal.seqnum, command);
        self.next = proposal.seqnum + 1;
        self.unsettled.insert(key);
        if !proposal.published {
            self.held_back.insert(key);
        }
        self.by_barrier.insert(proposal.barrier, command);
        self.by_command.insert(command, proposal);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.put(proposal).held);
            assert(self@.held_back =~= old(self)@.put(proposal).held_back);
        }
    }

    /// The batch of `command`'s proposal is durable. Its first send was
    /// released with it, in the re-send call `call`, if it was published.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.written(command, call),
    ))]
    pub(super) fn written(&mut self, command: CommandId, call: u64) {
        let Some(p) = self.by_command.get_mut(&command) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@ =~= old(self)@);
            }
            return;
        };
        p.durable = true;
        if p.published && p.sent.is_none() {
            p.sent = Some(call);
        }
        let key = (p.seqnum, command);
        let executed = p.executed;
        self.durable.insert(key);
        if executed {
            self.unsettled.remove(&key);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.written(command, call).held);
            assert(self@.held_back =~= old(self)@.written(command, call).held_back);
        }
    }

    /// `command` executed, as `table` says.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            table@.executed(command),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.executed(command),
    ))]
    pub(super) fn executed(&mut self, command: CommandId, table: &CommandTable) {
        #[cfg(not(verus_keep_ghost))]
        debug_assert!(
            executed_here(table, &command),
            "a proposal is marked executed whose command did not: {command:?}"
        );
        let Some(p) = self.by_command.get_mut(&command) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@ =~= old(self)@);
            }
            return;
        };
        p.executed = true;
        if p.durable {
            let key = (p.seqnum, command);
            self.unsettled.remove(&key);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.executed(command).held);
            assert(self@.held_back =~= old(self)@.executed(command).held_back);
        }
    }

    /// The batch of `command`'s proposal was rejected, and goes again,
    /// unchanged, under `barrier`, with the proposal to every voter: one
    /// held back has its first send now.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            !old(self)@.writes(barrier),
            old(self)@.held.contains_key(command)
                ==> old(self)@.held[command].attempts < u32::MAX,
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.retried(command, barrier),
    ))]
    pub(super) fn retried(&mut self, command: CommandId, barrier: BarrierId) {
        let Some(p) = self.by_command.get_mut(&command) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@.held_back.remove(command) =~= self@.held_back);
            }
            return;
        };
        let before = p.barrier;
        p.barrier = barrier;
        p.attempts += 1;
        p.published = true;
        let key = (p.seqnum, command);
        self.held_back.remove(&key);
        self.by_barrier.remove(&before);
        self.by_barrier.insert(barrier, command);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.retried(command, barrier).held);
            assert(self@.held_back =~= old(self)@.retried(command, barrier).held_back);
        }
    }

    /// `command`'s proposal went out in the re-send call `call`, for the
    /// first time if no send of it is known.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.sent(command, call),
    ))]
    pub(super) fn sent(&mut self, command: CommandId, call: u64) {
        if let Some(p) = self.by_command.get_mut(&command) {
            if p.sent.is_none() {
                p.sent = Some(call);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.sent(command, call).held);
            assert(self@.held_back =~= old(self)@.sent(command, call).held_back);
        }
    }

    /// Whether anything is held back.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == (self@.held_back == Set::<CommandId>::empty()),
    ))]
    pub(super) fn none_held_back(&self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_none_held_back();
        }
        self.held_back.is_empty()
    }

    /// Whether `command`'s proposal is held back.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == self@.held_back.contains(command),
    ))]
    pub(super) fn is_held_back(&self, command: CommandId) -> bool {
        match self.by_command.get(&command) {
            Some(p) => self.held_back.contains(&(p.seqnum, command)),
            None => false,
        }
    }

    /// Every voter has had its first send of the proposals up to
    /// `through`: they are held back no longer.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.sent_to_all(through),
    ))]
    pub(super) fn sent_to_all(&mut self, through: u64) {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant_except_break
                self.inv(),
                old(self).inv(),
                self@.next == old(self)@.next,
                self@.held == old(self)@.held,
                old(self).lets_go(*self, through),
            ensures
                self.inv(),
                self@ == old(self)@.sent_to_all(through),
            decreases self.held_back@.len(),
        ))]
        loop {
            let mut listed = self.held_back.iter();
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost all = listed.remaining();
            }
            let Some(first) = listed.next().copied() else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    old(self).lemma_let_go(*self, all, through);
                }
                break;
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                self.lemma_first_held_back(all);
            }
            if first.0 > through {
                #[cfg(verus_keep_ghost)]
                proof! {
                    old(self).lemma_let_go(*self, all, through);
                }
                break;
            }
            self.held_back.remove(&first);
        }
    }

    /// The highest sequence number of this ballot whose whole prefix is
    /// committed here with its batch durable, if any (task-d09).
    ///
    /// Every sequence number below `next` went to a proposal of this
    /// ballot. One that is no longer here was forgotten, which only
    /// happens to a command executed long ago. So the prefix ends just
    /// before the lowest proposal that is either not durable or not
    /// committed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            table.inv(),
        ensures
            self@.stops_at(table@, past(r)),
    ))]
    pub(super) fn frontier(&self, table: &CommandTable) -> Option<u64> {
        // A settled proposal is durable and executed, so the first open
        // one is unsettled (task-d46), and `unsettled` is in sequence
        // order, so the first open one found is the lowest.
        let unsettled = self.unsettled.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = unsettled.remaining().unref();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_in_order(unsettled.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                table.inv(),
                iter.seq().unref() == all,
                self.in_order(all),
                forall|i: int| 0 <= i < iter.index()
                    ==> self@.is_done(table@, (#[trigger] all[i]).1),
        ))]
        for (seqnum, c) in unsettled {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all.contains(all[iter.index()]));
            }
            let Some(p) = self.by_command.get(c) else {
                continue;
            };
            if !(p.durable && (p.executed || !undecided_here(table, c))) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    self.lemma_first_open(table@, all, iter.index());
                }
                return seqnum.checked_sub(1);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_none_open(table@, all);
        }
        self.next.checked_sub(1)
    }

    /// Whether every proposal of this ballot below `index` has executed
    /// here (task-d50). A proposal no longer held executed long ago.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            table.inv(),
        ensures
            r == self@.executed_below(table@, index as int),
    ))]
    pub(super) fn executed_below(&self, index: u64, table: &CommandTable) -> bool {
        // The unsettled set is in sequence order, and a settled proposal
        // is executed (task-d46).
        let unsettled = self.unsettled.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = unsettled.remaining().unref();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_in_order(unsettled.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                table.inv(),
                iter.seq().unref() == all,
                self.in_order(all),
                forall|i: int| 0 <= i < iter.index()
                    ==> self@.has_executed(table@, (#[trigger] all[i]).1),
        ))]
        for (seqnum, c) in unsettled {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all.contains(all[iter.index()]));
            }
            if *seqnum >= index {
                #[cfg(verus_keep_ghost)]
                proof! {
                    self.lemma_executed_below(table@, all, iter.index(), index as int);
                }
                return true;
            }
            let Some(p) = self.by_command.get(c) else {
                continue;
            };
            if !(p.executed || executed_here(table, c)) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self@.held.contains_key(*c) && !self@.has_executed(table@, *c));
                }
                return false;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_executed_below(table@, all, all.len() as int, index as int);
        }
        true
    }

    /// The first proposal numbered `from` or later whose command hasn't
    /// executed, with its number.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            table.inv(),
        ensures
            match r {
                Some((n, c)) => from <= n < self@.next
                    && self@.is_open_at(table@, n as int, c)
                    && self@.executed_between(table@, from as int, n as int),
                None => self@.executed_between(table@, from as int, self@.next as int),
            },
    ))]
    pub(super) fn next_unexecuted(
        &self,
        from: u64,
        table: &CommandTable,
    ) -> Option<(u64, CommandId)> {
        let mut at = from;
        // An unexecuted proposal is unsettled (task-d46).
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                table.inv(),
                from <= at,
                self@.executed_between(table@, from as int, at as int),
            decreases self@.next - at,
        ))]
        loop {
            #[cfg(test)]
            self.walked.set(self.walked.get() + 1);
            let (seqnum, c) = match first_from(&self.unsettled, at) {
                Some(first) => *first,
                None => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        self.lemma_all_executed(table@, at as int, self.next as int);
                    }
                    return None;
                }
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                self.lemma_all_executed(table@, at as int, seqnum as int);
                assert(self.unsettled@.contains((seqnum, c)));
            }
            let executed = match self.by_command.get(&c) {
                Some(p) => p.executed || executed_here(table, &c),
                None => true,
            };
            if !executed {
                return Some((seqnum, c));
            }
            at = seqnum + 1;
        }
    }

    /// The proposals not yet executed, in the leader's order. An
    /// unexecuted proposal is unsettled, and the set is in sequence order
    /// already (task-d46).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            table.inv(),
        ensures
            self@.lists(r@, self@.unexecuted(table@)),
    ))]
    pub(super) fn unexecuted(&self, table: &CommandTable) -> Vec<CommandId> {
        let mut unexecuted = Vec::new();
        let unsettled = self.unsettled.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = unsettled.remaining().unref();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_in_order(unsettled.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                table.inv(),
                iter.seq().unref() == all,
                self.in_order(all),
                self.lists_so_far(all.take(iter.index()), unexecuted@, self@.unexecuted(table@)),
        ))]
        for (_, c) in unsettled {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = unexecuted@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all.contains(all[iter.index()]));
            }
            let Some(p) = self.by_command.get(c) else {
                continue;
            };
            if !p.executed && !executed_here(table, c) {
                unexecuted.push(*c);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                self.lemma_lists_next(
                    all, iter.index(), before, unexecuted@, self@.unexecuted(table@));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_lists_all(all, unexecuted@, self@.unexecuted(table@));
        }
        unexecuted
    }

    /// The proposals whose batch is durable and whose command this leader
    /// has not accepted, in the leader's order: those it may accept now,
    /// once their dependencies allow it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            table.inv(),
        ensures
            self@.lists(r@, self@.unaccepted(table@)),
    ))]
    pub(super) fn unaccepted(&self, table: &CommandTable) -> Vec<CommandId> {
        let mut unaccepted = Vec::new();
        let unsettled = self.unsettled.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = unsettled.remaining().unref();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_in_order(unsettled.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                table.inv(),
                iter.seq().unref() == all,
                self.in_order(all),
                self.lists_so_far(all.take(iter.index()), unaccepted@, self@.unaccepted(table@)),
        ))]
        for (_, c) in unsettled {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = unaccepted@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all.contains(all[iter.index()]));
            }
            let Some(p) = self.by_command.get(c) else {
                continue;
            };
            if p.durable && preaccepted_here(table, c) {
                unaccepted.push(*c);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                self.lemma_lists_next(
                    all, iter.index(), before, unaccepted@, self@.unaccepted(table@));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_lists_all(all, unaccepted@, self@.unaccepted(table@));
        }
        unaccepted
    }

    /// The batches of the proposals that aren't durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            forall|b: BarrierId| #[trigger] r@.contains(b) <==> self@.awaits(b),
    ))]
    pub(super) fn unwritten(&self) -> Vec<BarrierId> {
        let mut unwritten = Vec::new();
        let unsettled = self.unsettled.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = unsettled.remaining().unref();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_in_order(unsettled.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq().unref() == all,
                self.in_order(all),
                forall|b: BarrierId| #[trigger] unwritten@.contains(b)
                    <==> self@.awaits_among(all.take(iter.index()), b),
        ))]
        for (_, c) in unsettled {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = unwritten@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all.contains(all[iter.index()]));
            }
            let Some(p) = self.by_command.get(c) else {
                continue;
            };
            if !p.durable {
                unwritten.push(p.barrier);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                self@.lemma_awaits_next(all, iter.index(), before, unwritten@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_awaits_all(all);
        }
        unwritten
    }

    /// Drop the proposal of `command`, which the table has forgotten.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.forget(command),
    ))]
    pub(super) fn forget(&mut self, command: CommandId) {
        if let Some(proposal) = self.by_command.remove(&command) {
            let key = (proposal.seqnum, command);
            self.unsettled.remove(&key);
            self.durable.remove(&key);
            self.held_back.remove(&key);
            unbind(&mut self.by_barrier, proposal.barrier, command);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.forget(command).held);
            assert(self@.held_back =~= old(self)@.forget(command).held_back);
        }
    }

    /// Drop the proposals of every command that `table` has forgotten.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            table.inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.sweep(table@),
    ))]
    pub(super) fn sweep(&mut self, table: &CommandTable) {
        keep_unforgotten_indexed(&mut self.by_command, table);
        keep_naming(&mut self.unsettled, &self.by_command);
        keep_naming(&mut self.durable, &self.by_command);
        keep_naming(&mut self.held_back, &self.by_command);
        keep_barriers(&mut self.by_barrier, &self.by_command);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.sweep(table@).held);
            assert(self@.held_back =~= old(self)@.sweep(table@).held_back);
        }
    }
}

/// The walks of the re-sends and of the release gate, which no proof reads:
/// they change nothing here.
impl Proposals {
    /// The proposals by command, for the checks of what is kept.
    pub(super) const fn by_command(&self) -> &CommandMap<Proposal> {
        &self.by_command
    }

    /// Every proposal, in no order that means anything.
    pub(super) fn iter(&self) -> impl Iterator<Item = &Proposal> {
        self.by_command.values()
    }

    /// The unsettled proposals, in the leader's order, from the number
    /// `from` on.
    pub(super) fn unsettled_from(&self, from: u64) -> impl Iterator<Item = (u64, &Proposal)> {
        self.unsettled
            .range((from, CommandId(Digest32([0; 32])))..)
            .map(|(seqnum, c)| (*seqnum, &self.by_command[c]))
    }

    /// The unsettled proposals up to `top`, and then every durable one
    /// past it, in the leader's order: every durable one, without a `top`.
    pub(super) fn to_resend(
        &self,
        top: Option<(u64, CommandId)>,
    ) -> impl Iterator<Item = (u64, &Proposal)> {
        let below = top
            .map(|top| self.unsettled.range(..=top))
            .into_iter()
            .flatten();
        let past = self.durable.range((
            top.map_or(Bound::Unbounded, Bound::Excluded),
            Bound::Unbounded,
        ));
        below
            .chain(past)
            .map(|(seqnum, c)| (*seqnum, &self.by_command[c]))
    }

    /// Whether the batch of `command`'s proposal, number `seqnum`, is
    /// durable.
    pub(super) fn is_durable(&self, key: &(u64, CommandId)) -> bool {
        self.durable.contains(key)
    }

    /// The durable proposals below `top`, the latest first.
    pub(super) fn durable_below(
        &self,
        top: (u64, CommandId),
    ) -> impl Iterator<Item = &(u64, CommandId)> {
        self.durable.range(..top).rev()
    }

    /// The proposals held back, in the leader's order, past the number
    /// `through`.
    pub(super) fn held_back_past(
        &self,
        through: Option<u64>,
    ) -> impl Iterator<Item = (u64, &Proposal)> {
        let start = match through {
            Some(t) => Bound::Excluded((t, CommandId(Digest32([0xff; 32])))),
            None => Bound::Unbounded,
        };
        self.held_back
            .range((start, Bound::Unbounded))
            .map(|(seqnum, c)| (*seqnum, &self.by_command[c]))
    }

    /// Whether the indexes say what a pass over every proposal would;
    /// checked in debug builds.
    pub(super) fn indexes_agree(&self) -> bool {
        let unsettled: BTreeSet<(u64, CommandId)> = self
            .iter()
            .filter(|p| !(p.durable && p.executed))
            .map(|p| (p.seqnum, p.command))
            .collect();
        let by_barrier: BTreeMap<BarrierId, CommandId> =
            self.iter().map(|p| (p.barrier, p.command)).collect();
        let durable: BTreeSet<(u64, CommandId)> = self
            .iter()
            .filter(|p| p.durable)
            .map(|p| (p.seqnum, p.command))
            .collect();
        unsettled == self.unsettled
            && by_barrier == self.by_barrier
            && durable == self.durable
            && self
                .held_back
                .iter()
                .all(|(_, c)| self.by_command.contains_key(c))
    }
}
