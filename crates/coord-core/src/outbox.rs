//! The actor-owned logical outbox (design Section 4.8).
//!
//! Immutable eligible evidence is *published* logically here and only
//! *transmitted* once every durable prerequisite holds. Releasing is gated
//! on four independent facts, each holding for every send released:
//!
//! 1. every required barrier completed with `JournalDurable` (a two-barrier
//!    effect cannot release after one), and the journal is durable through
//!    the sequence the effect's context names (`required_journal_seq`): a
//!    completion that reports a lower sequence, or an effect that names no
//!    barrier at all, waits for the durable frontier to reach it;
//! 2. every completion belongs to the current boot (a wrong-boot completion
//!    is recorded as stale bookkeeping and never authorizes);
//! 3. no required barrier failed (a failed effect is dropped, not retried);
//! 4. the effect's ballot is not obsolete relative to the current promise (a
//!    late callback may complete bookkeeping without authorizing an
//!    obsolete vote).
//!
//! Duplicate completions are idempotent.
#[cfg(not(kani))]
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
#[cfg(not(kani))]
use core::cmp::Ord as Key;

use coord_types::ids::{Ballot, LocalJournalSeq};

#[cfg(kani)]
use crate::bounded::{BTreeMap, BTreeSet, First as Key};
use crate::effect::{BarrierId, BootId, Effect, EffectContext, PeerId};
use crate::event::{StorageError, StorageEvent};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// A pending send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingSend {
    /// Binding context.
    pub context: EffectContext,
    /// Required barriers.
    pub requires: Vec<BarrierId>,
    /// Destination.
    pub to: PeerId,
    /// Frame bytes.
    pub frame: Vec<u8>,
}

/// Why a pending send was dropped rather than released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseError {
    /// A required barrier failed.
    BarrierFailed(StorageError),
    /// The effect's ballot is older than the current promise.
    ObsoleteBallot,
    /// The effect was produced by a different boot than the current one.
    WrongBoot,
}

/// The logical outbox of one domain actor.
///
/// A held send is filed under the one fact it still waits for, so a
/// completion visits the sends it can release and no others (task-d69):
/// the newest required barrier not yet durable, or, once every barrier
/// is, the journal sequence it names. The ballot and failure gates are
/// checked where they can change: every held send when the ballot moves
/// or a barrier fails, and otherwise only the sends published since the
/// last release.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub struct Outbox {
    boot: Option<BootId>,
    durable: Durable,
    /// Highest journal sequence any current-boot `JournalDurable` reported.
    /// Journal durability is prefix-ordered, so this is the durable cut.
    durable_through: LocalJournalSeq,
    failed: BTreeMap<BarrierId, StorageError>,
    /// Completions from other boots: bookkeeping only.
    stale_completions: u64,
    /// Every send still held, by publication order.
    held: BTreeMap<u64, Held>,
    /// The order the next published send takes.
    next: u64,
    /// Held sends waiting on a barrier, by that barrier.
    on_barrier: BTreeSet<(BarrierId, u64)>,
    /// Held sends whose barriers are durable, waiting on the cut.
    on_cut: BTreeSet<(LocalJournalSeq, u64)>,
    /// Held sends whose prerequisites hold, released at the next release.
    ready: BTreeSet<u64>,
    /// Sends published since the last release, not yet checked against
    /// its ballot or the failed barriers.
    fresh: Vec<u64>,
    /// The ballot of the last release: every send held across it was
    /// checked against it.
    ballot: Option<Ballot>,
    /// A barrier failed since the last release.
    newly_failed: bool,
    /// Held sends by destination.
    held_to: Vec<(PeerId, usize)>,
    dropped: Vec<(PendingSend, ReleaseError)>,
    /// Held sends looked at by a completion or a release.
    #[cfg(test)]
    visits: u64,
}

/// A held send and where it is filed.
#[derive(Debug)]
struct Held {
    send: PendingSend,
    filed: Filed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Filed {
    Barrier(BarrierId),
    Cut(LocalJournalSeq),
    Ready,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Outbox {
    /// Empty outbox for `boot`. Everything from earlier boots is forgotten:
    /// old sends are never replayed after restart.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r.current_boot() == Some(boot),
            r.seen() == Set::<BarrierId>::empty(),
            r.failures() == Map::<BarrierId, StorageError>::empty(),
            r.sends() == Map::<u64, PendingSend>::empty(),
            r.drops() == Seq::<(PendingSend, ReleaseError)>::empty(),
    ))]
    pub fn new(boot: BootId) -> Self {
        let outbox = Outbox {
            boot: Some(boot),
            durable: Durable::new(boot),
            durable_through: LocalJournalSeq::ZERO,
            failed: BTreeMap::new(),
            stale_completions: 0,
            held: BTreeMap::new(),
            next: 0,
            on_barrier: BTreeSet::new(),
            on_cut: BTreeSet::new(),
            ready: BTreeSet::new(),
            fresh: Vec::new(),
            ballot: None,
            newly_failed: false,
            held_to: Vec::new(),
            dropped: Vec::new(),
            #[cfg(test)]
            visits: 0,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(outbox.sends() =~= Map::empty());
        }
        outbox
    }

    /// Current boot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == self.current_boot(),
    ))]
    pub fn boot(&self) -> Option<BootId> {
        self.boot
    }

    /// Enqueue a send effect. Effects from another boot are dropped at once.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self).next_order() < u64::MAX,
        ensures
            final(self).inv(),
            final(self).same_facts(*old(self)),
            final(self).next_order() <= old(self).next_order() + 1,
            old(self).current_boot() == Some(send.context.boot_id) ==> {
                &&& final(self).sends() == old(self).sends().insert(old(self).next_order(), send)
                &&& final(self).drops() == old(self).drops()
            },
            old(self).current_boot() != Some(send.context.boot_id) ==> {
                &&& final(self).sends() == old(self).sends()
                &&& final(self).drops() == old(self).drops().push((send, ReleaseError::WrongBoot))
            },
    ))]
    pub fn publish(&mut self, send: PendingSend) {
        if self.boot != Some(send.context.boot_id) {
            self.dropped.push((send, ReleaseError::WrongBoot));
            return;
        }
        let order = self.next;
        self.next += 1;
        let to = send.to;
        let filed = self.filing(&send);
        self.file(order, filed);
        self.held.insert(order, Held { send, filed });
        self.fresh.push(order);
        let index = self.destination(&to);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.held.len() == self.held@.len());
            counted_insert(old(self).held@, self.held@, old(self).held_to@, order, index as int);
        }
        if index < self.held_to.len() {
            self.held_to[index].1 += 1;
        } else {
            self.held_to.push((to, 1));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            publish_keeps(*old(self), *self, order, send);
        }
    }

    /// Where `to` is counted in `held_to`, or its length when no send to
    /// it is held.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r <= self.held_to.len(),
            r < self.held_to.len() ==> self.held_to[r as int].0 == *to,
            r == self.held_to.len() ==> forall|i: int|
                0 <= i < r ==> (#[trigger] self.held_to[i]).0 != *to,
    ))]
    fn destination(&self, to: &PeerId) -> usize {
        let mut index = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                index <= self.held_to.len(),
                forall|i: int| 0 <= i < index ==> (#[trigger] self.held_to[i]).0 != *to,
            decreases self.held_to.len() - index,
        ))]
        while index < self.held_to.len() && self.held_to[index].0 != *to {
            index += 1;
        }
        index
    }

    /// Where a send waits: on its newest barrier not yet durable, then on
    /// the cut. Barriers become durable in order, so a send filed under
    /// its newest one finds the rest durable when that one is.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.durable.inv(self.failed@),
        ensures
            r == filing(*send, self.durable.seen@, self.durable_through),
    ))]
    fn filing(&self, send: &PendingSend) -> Filed {
        let mut index = send.requires.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.durable.inv(self.failed@),
                index <= send.requires.len(),
                newest_waiting(send.requires@, self.durable.seen@, send.requires.len() as int)
                    == newest_waiting(send.requires@, self.durable.seen@, index as int),
            decreases index,
        ))]
        while index > 0 {
            index -= 1;
            if !self.durable.contains(&send.requires[index]) {
                return Filed::Barrier(send.requires[index]);
            }
        }
        if send.context.required_journal_seq > self.durable_through {
            return Filed::Cut(send.context.required_journal_seq);
        }
        Filed::Ready
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).index_wf(),
        ensures
            final(self).index_wf(),
            final(self).same_but_index(*old(self)),
            final(self).on_barrier@ == match filed {
                Filed::Barrier(barrier) => old(self).on_barrier@.insert((barrier, order)),
                _ => old(self).on_barrier@,
            },
            final(self).on_cut@ == match filed {
                Filed::Cut(seq) => old(self).on_cut@.insert((seq, order)),
                _ => old(self).on_cut@,
            },
            final(self).ready@ == match filed {
                Filed::Ready => old(self).ready@.insert(order),
                _ => old(self).ready@,
            },
    ))]
    fn file(&mut self, order: u64, filed: Filed) {
        #[cfg(verus_keep_ghost)]
        proof! {
            index_keys_ordered();
        }
        match filed {
            Filed::Barrier(barrier) => self.on_barrier.insert((barrier, order)),
            Filed::Cut(seq) => self.on_cut.insert((seq, order)),
            Filed::Ready => self.ready.insert(order),
        };
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).index_wf(),
        ensures
            final(self).index_wf(),
            final(self).same_but_index(*old(self)),
            final(self).on_barrier@ == match filed {
                Filed::Barrier(barrier) => old(self).on_barrier@.remove((barrier, order)),
                _ => old(self).on_barrier@,
            },
            final(self).on_cut@ == match filed {
                Filed::Cut(seq) => old(self).on_cut@.remove((seq, order)),
                _ => old(self).on_cut@,
            },
            final(self).ready@ == match filed {
                Filed::Ready => old(self).ready@.remove(order),
                _ => old(self).ready@,
            },
    ))]
    fn unfile(&mut self, order: u64, filed: Filed) {
        #[cfg(verus_keep_ghost)]
        proof! {
            index_keys_ordered();
        }
        match filed {
            Filed::Barrier(barrier) => self.on_barrier.remove(&(barrier, order)),
            Filed::Cut(seq) => self.on_cut.remove(&(seq, order)),
            Filed::Ready => self.ready.remove(&order),
        };
    }

    /// File again the held sends in `orders`, whose filing just became
    /// true.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).filed_but(orders@.to_set()),
            orders@.no_duplicates(),
            forall|o: u64| #[trigger] orders@.contains(o) ==> old(self).held@.contains_key(o),
        ensures
            final(self).filed_but(Set::empty()),
            final(self).same_sends(*old(self)),
            old(self).cut_ahead() ==> final(self).cut_ahead(),
    ))]
    fn refile(&mut self, orders: Vec<u64>) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(orders@.skip(0) =~= orders@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == orders@,
                orders@.no_duplicates(),
                forall|o: u64| #[trigger] orders@.contains(o) ==> old(self).held@.contains_key(o),
                self.filed_but(orders@.skip(iter.index()).to_set()),
                self.same_sends(*old(self)),
                old(self).cut_ahead() ==> self.cut_ahead(),
        ))]
        for order in orders {
            #[cfg(test)]
            {
                self.visits += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = *self;
                let ghost out = orders@.skip(iter.index()).to_set();
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                skip_first(orders@, iter.index());
                assert(before.held@.dom().contains(order));
            }
            let Some(held) = self.held.get(&order) else {
                continue;
            };
            let filed = self.filing(&held.send);
            self.file(order, filed);
            if let Some(held) = self.held.get_mut(&order) {
                held.filed = filed;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                refiled(before, *self, out, order, filed);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(orders@.skip(orders@.len() as int).to_set() =~= Set::empty());
        }
    }

    /// Record a storage fact. Returns whether it changed current-boot
    /// bookkeeping (a duplicate or wrong-boot completion returns `false`).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).current_boot() == old(self).current_boot(),
            final(self).seen() == seen_after(old(self).seen(), old(self).current_boot(), *event),
            final(self).failures()
                == failures_after(old(self).failures(), old(self).current_boot(), *event),
            final(self).through()
                == through_after(old(self).through(), old(self).current_boot(), *event),
            final(self).sends() == old(self).sends(),
            final(self).drops() == old(self).drops(),
            final(self).next_order() == old(self).next_order(),
    ))]
    pub fn observe(&mut self, event: &StorageEvent) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            index_keys_ordered();
        }
        let Some(barrier) = event.barrier() else {
            return false;
        };
        if self.boot != Some(barrier.boot_id) {
            self.stale_completions = self.stale_completions.saturating_add(1);
            return false;
        }
        match event {
            StorageEvent::JournalDurable { journal_seq, .. } => {
                let advanced = *journal_seq > self.durable_through;
                if advanced {
                    self.durable_through = *journal_seq;
                }
                let inserted = self.durable.insert(barrier, &self.failed);
                if inserted {
                    let waiting = waiting_on(&self.on_barrier, barrier);
                    #[cfg(verus_keep_ghost)]
                    proof_decl! {
                        let ghost unfiled = *self;
                    }
                    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
                        invariant
                            iter.seq().unref() == waiting@,
                            self.index_wf(),
                            self.same_but_index(unfiled),
                            self.on_cut == unfiled.on_cut,
                            self.ready == unfiled.ready,
                            forall|key: (BarrierId, u64)| #[trigger] self.on_barrier@.contains(key)
                                <==> unfiled.on_barrier@.contains(key) && !(key.0 == barrier
                                && waiting@.take(iter.index()).contains(key.1)),
                    ))]
                    for order in &waiting {
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            index_keys_ordered();
                            take_more(waiting@, iter.index());
                        }
                        self.on_barrier.remove(&(barrier, *order));
                    }
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(waiting@.take(waiting@.len() as int) =~= waiting@);
                        completion_unfiles(*old(self), *self, barrier, waiting@);
                    }
                    self.refile(waiting);
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    if !inserted {
                        none_waits_on_durable(*old(self), barrier);
                        completion_unfiles(*old(self), *self, barrier, Seq::empty());
                        assert(Seq::<u64>::empty().to_set() =~= Set::empty());
                    }
                }
                if advanced {
                    let mut reached = Vec::new();
                    #[cfg(verus_keep_ghost)]
                    proof_decl! {
                        let ghost lagging = *self;
                    }
                    #[cfg_attr(verus_keep_ghost, verus_spec(
                        invariant
                            self.index_wf(),
                            self.same_but_index(lagging),
                            self.on_barrier == lagging.on_barrier,
                            self.ready == lagging.ready,
                            one_seq_each(lagging.on_cut@),
                            popped(lagging.on_cut@, self.on_cut@, reached@),
                        ensures
                            self.cut_ahead(),
                        decreases self.on_cut@.len(),
                    ))]
                    while let Some((seq, order)) = self.first_on_cut() {
                        if seq > self.durable_through {
                            break;
                        }
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            index_keys_ordered();
                            pop_reached(lagging.on_cut@, self.on_cut@, reached@, seq, order);
                        }
                        self.on_cut.remove(&(seq, order));
                        reached.push(order);
                    }
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        cut_unfiles(lagging, *self, reached@);
                    }
                    self.refile(reached);
                }
                inserted || advanced
            }
            StorageEvent::Materialized { .. } => false,
            StorageEvent::Failed { error, .. } => {
                if self.failed.contains_key(&barrier) {
                    return false;
                }
                self.failed.insert(barrier, *error);
                self.durable.settled(barrier, &self.failed);
                self.newly_failed = true;
                true
            }
            StorageEvent::LocalCheckpointPublished { .. } => false,
        }
    }

    /// The least key of `on_cut`: the next the cut reaches.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.index_wf(),
        ensures
            match r {
                Some(first) => self.on_cut@.contains(first)
                    && forall|key: (LocalJournalSeq, u64)| #[trigger]
                        self.on_cut@.contains(key) ==> first.0@ <= key.0@,
                None => forall|key: (LocalJournalSeq, u64)| !#[trigger] self.on_cut@.contains(key),
            },
    ))]
    fn first_on_cut(&self) -> Option<(LocalJournalSeq, u64)> {
        let mut keys = self.on_cut.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = keys.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            index_keys_ordered();
            if all.len() > 0 {
                first_is_least(self.on_cut@, all);
            }
        }
        keys.next().copied()
    }

    /// Whether a barrier is durable in this boot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self.seen().contains(*barrier),
    ))]
    pub fn is_durable(&self, barrier: &BarrierId) -> bool {
        self.durable.contains(barrier)
    }

    /// Whether a barrier of this boot failed. A send requiring it was
    /// dropped and will never release; neither would a repeat of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self.failures().contains_key(*barrier),
    ))]
    pub fn is_failed(&self, barrier: &BarrierId) -> bool {
        self.failed.contains_key(barrier)
    }

    /// Durable barriers kept one by one rather than under a lane's floor:
    /// those that completed ahead of an earlier one of their lane, and
    /// failed ones the floor passed. In a boot whose barriers complete in
    /// order it stays small however many complete (task-d130).
    pub fn durable_kept(&self) -> usize {
        self.durable.kept()
    }

    /// Journal sequence the current boot has been reported durable through.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == self.through(),
    ))]
    pub fn durable_through(&self) -> LocalJournalSeq {
        self.durable_through
    }

    /// Number of completions ignored because they belonged to another boot.
    pub fn stale_completions(&self) -> u64 {
        self.stale_completions
    }

    /// Why `send` is dropped at a release under `current_ballot`, if it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_map_wf(&self.failed),
        ensures
            r == refusal(*send, self.failed@, *current_ballot),
    ))]
    fn refusal(&self, send: &PendingSend, current_ballot: &Ballot) -> Option<ReleaseError> {
        let obsolete = match send.context.ballot.compare_same_epoch(current_ballot) {
            Some(core::cmp::Ordering::Less) => true,
            Some(_) => false,
            None => send.context.ballot.epoch < current_ballot.epoch,
        };
        if obsolete {
            return Some(ReleaseError::ObsoleteBallot);
        }
        if self.failed.is_empty() {
            #[cfg(verus_keep_ghost)]
            proof! {
                none_failed(send.requires@, self.failed@, 0);
            }
            return None;
        }
        let mut index = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                btree_map_wf(&self.failed),
                !is_obsolete(send.context.ballot, *current_ballot),
                index <= send.requires.len(),
                first_failed(send.requires@, self.failed@, 0)
                    == first_failed(send.requires@, self.failed@, index as int),
            decreases send.requires.len() - index,
        ))]
        while index < send.requires.len() {
            if let Some(error) = self.failed.get(&send.requires[index]) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self.failed@.contains_key(send.requires@[index as int]));
                }
                return Some(ReleaseError::BarrierFailed(*error));
            }
            index += 1;
        }
        None
    }

    /// Release every send whose prerequisites hold under the current ballot.
    /// Sends with a failed barrier or an obsolete ballot are dropped and
    /// reported through [`Outbox::take_dropped`].
    ///
    /// What is released, what is dropped and why, and the order of both
    /// (publication order) are those of checking every held send: a debug
    /// build checks that on every call, and the proof shows it (task-d137).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).same_facts(*old(self)),
            final(self).next_order() == old(self).next_order(),
            exists|orders: Seq<u64>, refused: Seq<(u64, ReleaseError)>|
                {
                    &&& #[trigger] old(self).walked(*current_ballot, orders, refused)
                    &&& r@ == effects(old(self).sends(), orders)
                    &&& final(self).drops() == old(self).drops() + drops_of(old(self).sends(), refused)
                    &&& left(final(self).sends(), old(self).sends(), orders, refused)
                },
    ))]
    pub fn release(&mut self, current_ballot: &Ballot) -> Vec<Effect> {
        #[cfg(all(debug_assertions, not(verus_keep_ghost)))]
        let expected = self.walk(current_ballot);
        // Whether a send is refused depends on the ballot and on the
        // failed barriers alone, and a send held across a release was
        // checked against both: only a new ballot or a new failure makes
        // it worth checking again.
        let sweep = self.ballot != Some(*current_ballot) || self.newly_failed;
        let mut candidates = Vec::new();
        core::mem::swap(&mut candidates, &mut self.fresh);
        if sweep {
            candidates = self.orders();
        }
        self.ballot = Some(*current_ballot);
        self.newly_failed = false;
        #[cfg(all(debug_assertions, not(verus_keep_ghost)))]
        let mut refused = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost mut refused: Seq<(u64, ReleaseError)> = Seq::empty();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(refusing(*old(self), *self, *current_ballot, candidates@, 0, refused));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == candidates@,
                refusing(*old(self), *self, *current_ballot, candidates@, iter.index(), refused),
        ))]
        for order in candidates {
            #[cfg(test)]
            {
                self.visits += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = *self;
                let ghost index = iter.index();
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(candidates@.contains(order));
                assert(before.sends().contains_key(order));
            }
            let Some(held) = self.held.get(&order) else {
                continue;
            };
            if let Some(reason) = self.refusal(&held.send, current_ballot) {
                let send = self.take(order);
                #[cfg(verus_keep_ghost)]
                proof! {
                    taken_filed(before, *self, order);
                }
                #[cfg(all(debug_assertions, not(verus_keep_ghost)))]
                refused.push((order, reason));
                self.dropped.push((send, reason));
                #[cfg(verus_keep_ghost)]
                proof! {
                    refusing_refuses(
                        *old(self), before, *self, *current_ballot, candidates@, index, refused, reason,
                    );
                    refused = refused.push((order, reason));
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost checked = *self;
        }
        let mut ready = BTreeSet::new();
        core::mem::swap(&mut ready, &mut self.ready);
        let mut released = Vec::with_capacity(ready.len());
        let ready_orders = ready.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost orders = ready_orders.remaining().unref();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            keys_increase(ready_orders.remaining());
            assert(orders.take(0) =~= Seq::empty());
            assert(released@ =~= effects(checked.sends(), orders.take(0)));
            assert forall|o: u64| #[trigger] orders.contains(o) <==> checked.ready@.contains(o) by {
                assert(orders.to_set().contains(o) <==> checked.ready@.contains(o));
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == orders,
                releasing(checked, *self, orders, iter.index(), released@),
        ))]
        for order in ready_orders {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = *self;
                let ghost sent = released@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*order == orders[iter.index()]);
                assert(orders.contains(*order));
                assert(!orders.take(iter.index()).contains(*order));
            }
            let send = self.take(*order);
            released.push(effect(send));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before.held@.contains_key(*order));
                assert(checked.held@.contains_key(*order));
                assert(checked.sends()[*order] == before.held@[*order].send);
                releasing_releases(checked, before, *self, orders, iter.index(), sent);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            release_ends(
                *old(self), checked, *self, *current_ballot, candidates@, refused, orders, released@,
            );
        }
        #[cfg(all(debug_assertions, not(verus_keep_ghost)))]
        assert!(
            ready.iter().eq(&expected.0) && refused == expected.1,
            "the indexed release differs from the full walk: {ready:?} released and {refused:?} refused, not {expected:?}"
        );
        released
    }

    /// Every held send's order.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_map_wf(&self.held),
        ensures
            increasing(r@),
            forall|o: u64| #[trigger] r@.contains(o) <==> self.held@.contains_key(o),
    ))]
    fn orders(&self) -> Vec<u64> {
        let mut orders = Vec::with_capacity(self.held.len());
        let keys = self.held.keys();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = keys.remaining();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all,
                orders@ =~= all.take(iter.index()).unref(),
        ))]
        for order in keys {
            orders.push(*order);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(all.len() as int) =~= all);
            keys_increase(all);
            assert forall|o: u64| #[trigger] orders@.contains(o) <==> self.held@.contains_key(o) by {
                assert(all.unref().to_set().contains(o) <==> self.held@.dom().contains(o));
            }
        }
        orders
    }

    /// Remove a held send from the outbox and from where it is filed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).index_wf(),
            btree_map_wf(&old(self).held),
            old(self).held@.contains_key(order),
            counted(destinations(old(self).held@), old(self).held_to@),
        ensures
            r == old(self).held@[order].send,
            final(self).taken(*old(self), order),
    ))]
    fn take(&mut self, order: u64) -> PendingSend {
        let held = self.held.remove(&order).expect("a held send");
        self.unfile(order, held.filed);
        let index = self.destination(&held.send.to);
        #[cfg(verus_keep_ghost)]
        proof! {
            counted_remove(old(self).held@, self.held_to@, order, index as int);
        }
        if index < self.held_to.len() {
            self.held_to[index].1 -= 1;
            if self.held_to[index].1 == 0 {
                self.held_to.swap_remove(index);
            }
        }
        held.send
    }

    /// What checking every held send in order releases and refuses: the
    /// rule the index keeps, checked against it in debug builds.
    #[cfg(any(debug_assertions, verus_keep_ghost))]
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            self.walked(*current_ballot, r.0@, r.1@),
    ))]
    fn walk(&self, current_ballot: &Ballot) -> (Vec<u64>, Vec<(u64, ReleaseError)>) {
        let mut released = Vec::new();
        let mut refused = Vec::new();
        let entries = self.held.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = entries.remaining();
            let ghost orders = orders_of(all);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            entries_in_order(self.held@, all);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq() == all,
                orders == orders_of(all),
                forall|i: int| 0 <= i < all.len() ==> self.held@.contains_key(*(#[trigger] all[i]).0)
                    && self.held@[*all[i].0] == *all[i].1,
                self.walked_to(*current_ballot, orders, iter.index(), released@, refused@),
        ))]
        for (order, held) in entries {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost was_released = released@;
                let ghost was_refused = refused@;
            }
            let send = &held.send;
            if let Some(reason) = self.refusal(send, current_ballot) {
                refused.push((*order, reason));
                #[cfg(verus_keep_ghost)]
                proof! {
                    walk_steps(
                        *self, *current_ballot, orders, iter.index(), was_released, was_refused,
                        released@, refused@,
                    );
                }
                continue;
            }
            let cut_durable = send.context.required_journal_seq <= self.durable_through;
            if self.all_durable(&send.requires) && cut_durable {
                released.push(*order);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                walk_steps(
                    *self, *current_ballot, orders, iter.index(), was_released, was_refused,
                    released@, refused@,
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            walk_ends(*self, *current_ballot, orders, released@, refused@);
        }
        (released, refused)
    }

    /// Whether every barrier is durable. Newest first, as the walk before
    /// the index did: a send still waiting costs one lookup.
    #[cfg(any(debug_assertions, verus_keep_ghost))]
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == all_seen(barriers@, self.seen()),
    ))]
    fn all_durable(&self, barriers: &[BarrierId]) -> bool {
        let mut index = barriers.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                index <= barriers.len(),
                forall|i: int| index <= i < barriers.len() ==>
                    self.seen().contains(#[trigger] barriers@[i]),
            decreases index,
        ))]
        while index > 0 {
            index -= 1;
            if !self.durable.contains(&barriers[index]) {
                return false;
            }
        }
        true
    }

    /// Number of sends still waiting.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == self.sends().dom().len(),
    ))]
    pub fn held(&self) -> usize {
        self.held.len()
    }

    /// Number of sends to `to` still waiting.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == sends_to(self.sends(), *to).len(),
    ))]
    pub fn held_to(&self, to: &PeerId) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            counts_sends(*self, *to);
        }
        let index = self.destination(to);
        if index < self.held_to.len() {
            self.held_to[index].1
        } else {
            0
        }
    }

    /// Sends still waiting, in publication order.
    #[cfg_attr(verus_keep_ghost, verifier::external)]
    pub fn pending(&self) -> impl Iterator<Item = &PendingSend> {
        self.held.values().map(|held| &held.send)
    }

    /// Take the sends dropped since the last call, with reasons.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            r@ == old(self).drops(),
            final(self).drops() == Seq::<(PendingSend, ReleaseError)>::empty(),
            final(self).inv(),
            final(self).same_facts(*old(self)),
            final(self).sends() == old(self).sends(),
            final(self).next_order() == old(self).next_order(),
    ))]
    pub fn take_dropped(&mut self) -> Vec<(PendingSend, ReleaseError)> {
        let mut dropped = Vec::new();
        core::mem::swap(&mut dropped, &mut self.dropped);
        dropped
    }
}

/// The effect that sends `send`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == effect_of(send)))]
fn effect(send: PendingSend) -> Effect {
    Effect::SendWhenDurable {
        context: send.context,
        requires: send.requires,
        to: send.to,
        frame: send.frame,
    }
}

/// The held sends filed under `barrier`, in publication order. A `Key` is
/// what the set has a range of: any `Ord`, or for Kani's set a `First`.
#[cfg_attr(verus_keep_ghost, verus::trusted, verifier::external_body, verus_spec(r =>
    requires
        btree_set_inv(on_barrier),
        vstd::laws_cmp::obeys_cmp::<K>(),
        vstd::laws_cmp::obeys_cmp_concrete_eq::<K>(),
    ensures
        r@.no_duplicates(),
        forall|order: u64| #[trigger] r@.contains(order) <==> on_barrier@.contains((barrier, order)),
))]
fn waiting_on<K: Key + Copy>(on_barrier: &BTreeSet<(K, u64)>, barrier: K) -> Vec<u64> {
    on_barrier
        .range((barrier, 0)..=(barrier, u64::MAX))
        .map(|(_, order)| *order)
        .collect()
}

/// The durable barriers of one boot, kept as a floor for each lane of
/// sequences and a set above it (task-d130).
///
/// A set of every barrier durable in the boot grew by one entry a batch
/// for as long as the boot ran: about 100 bytes an operation at a leader.
/// Each allocator issues its lane's sequences in order from the lane's
/// first ([`BarrierAllocator`]), and a lane's barriers settle (durable or
/// failed) nearly in that order, so each lane keeps the first sequence
/// not settled yet, and only what settled past it is kept one by one.
///
/// It answers as the set did, for every barrier and every order of
/// completions: below a lane's floor a barrier is durable unless the
/// floor passed it as failed and no durable completion came since, which
/// `passed_failed` keeps; at or above the floor, or of another
/// incarnation, or below a lane's first sequence, `above` answers.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
struct Durable {
    boot: Option<BootId>,
    /// The incarnation the floors are of: the first one a completion of
    /// this boot names.
    generation: Option<coord_types::ids::ReplicaIncarnation>,
    /// For each lane ([`lane`]), the first sequence not settled yet.
    floors: [u64; LANES],
    /// Durable barriers the floors do not cover.
    above: BTreeSet<BarrierId>,
    /// Failed barriers a floor passed that are not durable.
    passed_failed: BTreeSet<BarrierId>,
    /// Every barrier this boot reported durable: what the rest answers
    /// for (task-d137). Proofs only; no build holds it.
    #[cfg(verus_keep_ghost)]
    seen: Ghost<Set<BarrierId>>,
}

/// The lanes of a boot's barrier sequences, by their first sequence: the
/// protocol's, the runtime's floor, its peer stores', its features' and
/// the application's.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const LANES: usize = 5;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const LANE_STARTS: [u64; LANES] = [
    1,
    RUNTIME_BARRIERS,
    PEER_STORE_BARRIERS,
    FEATURE_BARRIERS,
    APPLICATION_BARRIERS,
];

/// The lane a sequence is in.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures r == lane_of(sequence),
))]
fn lane(sequence: u64) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! {
        lane_bounds();
    }
    let mut lane = LANES - 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            lane < LANES,
            lane < 4 ==> sequence < lane_start(lane + 1),
        decreases lane,
    ))]
    while lane > 0 && sequence < LANE_STARTS[lane] {
        lane -= 1;
    }
    lane
}

/// The first sequence past a lane: the next lane's first.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires lane < LANES,
    ensures r == lane_end(lane as int),
))]
fn end_of(lane: usize) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        lane_bounds();
    }
    if lane + 1 < LANES {
        LANE_STARTS[lane + 1]
    } else {
        u64::MAX
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Durable {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(Map::empty()),
            r.boot == Some(boot),
            r.seen@ == Set::<BarrierId>::empty(),
    ))]
    fn new(boot: BootId) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            lane_bounds();
        }
        Durable {
            boot: Some(boot),
            generation: None,
            floors: LANE_STARTS,
            above: BTreeSet::new(),
            passed_failed: BTreeSet::new(),
            #[cfg(verus_keep_ghost)]
            seen: nothing_seen(),
        }
    }

    /// Take the incarnation of the boot's first settled barrier as the
    /// floors'.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).boot == Some(barrier.boot_id),
        ensures
            final(self).generation is Some,
            old(self).generation is Some ==> final(self).generation == old(self).generation,
            final(self).boot == old(self).boot,
            final(self).floors == old(self).floors,
            final(self).above == old(self).above,
            final(self).passed_failed == old(self).passed_failed,
            final(self).seen == old(self).seen,
    ))]
    fn adopt(&mut self, barrier: &BarrierId) {
        if self.generation.is_none() && Some(barrier.boot_id) == self.boot {
            self.generation = Some(barrier.node_generation);
        }
    }

    /// Whether the floors answer for `barrier`: its lane's floor is past
    /// it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == self.under(*barrier),
    ))]
    fn under_floor(&self, barrier: &BarrierId) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            lane_bounds();
        }
        if Some(barrier.boot_id) != self.boot || Some(barrier.node_generation) != self.generation {
            return false;
        }
        let lane = lane(barrier.sequence);
        barrier.sequence >= LANE_STARTS[lane] && barrier.sequence < self.floors[lane]
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            exists|failed: Map<BarrierId, StorageError>| self.inv(failed),
        ensures
            r == self.seen@.contains(*barrier),
    ))]
    fn contains(&self, barrier: &BarrierId) -> bool {
        if self.under_floor(barrier) {
            !self.passed_failed.contains(barrier)
        } else {
            self.above.contains(barrier)
        }
    }

    /// Record `barrier` durable. Returns whether it was not before.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(failed@),
            btree_map_wf(failed),
            old(self).boot == Some(barrier.boot_id),
        ensures
            final(self).inv(failed@),
            final(self).boot == old(self).boot,
            final(self).seen@ == old(self).seen@.insert(barrier),
            r == !old(self).seen@.contains(barrier),
    ))]
    fn insert(&mut self, barrier: BarrierId, failed: &BTreeMap<BarrierId, StorageError>) -> bool {
        self.adopt(&barrier);
        #[cfg(verus_keep_ghost)]
        proof! {
            self.seen@ = self.seen@.insert(barrier);
        }
        if self.under_floor(&barrier) {
            return self.passed_failed.remove(&barrier);
        }
        let inserted = self.above.insert(barrier);
        if inserted {
            self.settled(barrier, failed);
        }
        inserted
    }

    /// `barrier` settled, durable or failed: move its lane's floor past
    /// every settled sequence from the floor on.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(failed@),
            btree_map_wf(failed),
            old(self).boot == Some(barrier.boot_id),
        ensures
            final(self).inv(failed@),
            final(self).boot == old(self).boot,
            final(self).seen@ == old(self).seen@,
    ))]
    fn settled(&mut self, barrier: BarrierId, failed: &BTreeMap<BarrierId, StorageError>) {
        #[cfg(verus_keep_ghost)]
        proof! {
            lane_bounds();
        }
        self.adopt(&barrier);
        if Some(barrier.boot_id) != self.boot || Some(barrier.node_generation) != self.generation {
            return;
        }
        let lane = lane(barrier.sequence);
        if barrier.sequence != self.floors[lane] {
            return;
        }
        let end = end_of(lane);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(failed@),
                btree_map_wf(failed),
                lane < LANES,
                end == lane_end(lane as int),
                self.boot == old(self).boot,
                self.boot == Some(barrier.boot_id),
                self.generation == Some(barrier.node_generation),
                self.seen@ == old(self).seen@,
            decreases end - self.floors[lane as int],
        ))]
        while self.floors[lane] < end {
            let next = BarrierId {
                sequence: self.floors[lane],
                ..barrier
            };
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = *self;
            }
            let durable = self.above.remove(&next);
            if !durable {
                if !failed.contains_key(&next) {
                    break;
                }
                self.passed_failed.insert(next);
            }
            self.floors[lane] += 1;
            #[cfg(verus_keep_ghost)]
            proof! {
                lane_bounds();
                assert(lane_of(next.sequence) == lane);
                assert(self.floors@ =~= before.floors@.update(lane as int, (next.sequence + 1) as u64));
                floor_passes(before, *self, next, failed@);
            }
        }
    }

    fn kept(&self) -> usize {
        self.above.len().saturating_add(self.passed_failed.len())
    }
}

/// The first sequence of the application's barriers.
///
/// A replica's protocol machine and its applier each allocate barriers
/// for the same boot and hand them to the same store, and a barrier is
/// told apart from another only by its sequence. Both counting from one
/// made them the same barrier: the applier took a protocol batch's
/// `Materialized` as its own command's, and reported the command applied
/// while its own batch was still queued. So the sequences are split in
/// two, and the upper half is the applier's.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const APPLICATION_BARRIERS: u64 = 1 << 63;

/// The first sequence of the runtime's own barriers: batches a replica's
/// runtime persists for itself, beside its protocol machine and its
/// applier, such as a forgetting floor's readiness (task-d27). Below
/// [`APPLICATION_BARRIERS`], so the applier hands their facts on.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const RUNTIME_BARRIERS: u64 = 1 << 62;

/// The first sequence of the runtime's feature batches (task-d99): the
/// upper half of the runtime's sequences, so they never meet a floor's,
/// which a runtime allocates from [`RUNTIME_BARRIERS`] in the same boot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FEATURE_BARRIERS: u64 = RUNTIME_BARRIERS | (1 << 61);

/// The first sequence of the runtime's peer store batches (task-d121): the
/// upper half of the runtime's lower half, so they never meet a floor's,
/// which counts up from [`RUNTIME_BARRIERS`], or a feature batch's.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PEER_STORE_BARRIERS: u64 = RUNTIME_BARRIERS | (1 << 60);

/// Whether `barrier` was allocated by an applier ([`BarrierAllocator::for_application`]).
pub const fn is_application(barrier: &BarrierId) -> bool {
    barrier.sequence >= APPLICATION_BARRIERS
}

/// Allocator of per-boot barrier sequences.
#[derive(Debug)]
pub struct BarrierAllocator {
    node_generation: coord_types::ids::ReplicaIncarnation,
    boot_id: BootId,
    next: u64,
    /// The first sequence this allocator may not issue.
    end: u64,
}

impl BarrierAllocator {
    /// New allocator for this boot, below [`RUNTIME_BARRIERS`].
    pub const fn new(
        node_generation: coord_types::ids::ReplicaIncarnation,
        boot_id: BootId,
    ) -> Self {
        BarrierAllocator {
            node_generation,
            boot_id,
            next: 1,
            end: RUNTIME_BARRIERS,
        }
    }

    /// The same allocator moved to the runtime's own sequences, between
    /// the protocol's and the application's, below the peer store and
    /// feature batches'.
    #[must_use]
    pub const fn for_runtime(mut self) -> Self {
        if self.next < RUNTIME_BARRIERS {
            self.next = RUNTIME_BARRIERS;
        }
        self.end = PEER_STORE_BARRIERS;
        self
    }

    /// The same allocator moved to the runtime's peer store batches
    /// (task-d121), between the floor's and the feature batches'.
    #[must_use]
    pub const fn for_peer_stores(mut self) -> Self {
        if self.next < PEER_STORE_BARRIERS {
            self.next = PEER_STORE_BARRIERS;
        }
        self.end = FEATURE_BARRIERS;
        self
    }

    /// The same allocator moved to the runtime's feature batches
    /// (task-d99), the top of the runtime's sequences.
    #[must_use]
    pub const fn for_features(mut self) -> Self {
        if self.next < FEATURE_BARRIERS {
            self.next = FEATURE_BARRIERS;
        }
        self.end = APPLICATION_BARRIERS;
        self
    }

    /// The same allocator moved to the application's half of the
    /// sequences, which no protocol allocator of the boot reaches.
    #[must_use]
    pub const fn for_application(mut self) -> Self {
        if self.next < APPLICATION_BARRIERS {
            self.next = APPLICATION_BARRIERS;
        }
        self.end = u64::MAX;
        self
    }

    /// Next barrier; sequences never repeat within a boot.
    pub fn allocate(&mut self) -> BarrierId {
        let sequence = self.next;
        assert!(sequence < self.end, "barrier sequence exhausted");
        self.next = self
            .next
            .checked_add(1)
            .expect("barrier sequence exhausted");
        BarrierId {
            node_generation: self.node_generation,
            boot_id: self.boot_id,
            sequence,
        }
    }
}

/// Timer bookkeeping with logical generations (design Section 18.2).
#[derive(Debug, Default)]
pub struct TimerTable {
    generations: alloc::collections::BTreeMap<u32, u64>,
}

impl TimerTable {
    /// Arm (or re-arm) a timer; returns the effect to emit. The previous
    /// generation becomes obsolete.
    pub fn arm(&mut self, name: u32, after_ticks: u64) -> Effect {
        let generation = self.generations.entry(name).or_insert(0);
        *generation += 1;
        Effect::ArmTimer {
            id: crate::effect::TimerId {
                name,
                generation: *generation,
            },
            after_ticks,
        }
    }

    /// Cancel a timer; later fires of any existing generation are ignored.
    pub fn cancel(&mut self, name: u32) -> Effect {
        let generation = self.generations.entry(name).or_insert(0);
        *generation += 1;
        Effect::CancelTimer {
            id: crate::effect::TimerId {
                name,
                generation: *generation,
            },
        }
    }

    /// Whether a fired timer is current. Obsolete generations return `false`.
    pub fn accept(&self, id: crate::effect::TimerId) -> bool {
        self.generations
            .get(&id.name)
            .is_some_and(|g| *g == id.generation)
    }
}

#[cfg(kani)]
mod harnesses;

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;
    use coord_types::ids::{ConfigurationEpoch, DomainId, ReplicaId, ReplicaIncarnation};

    const BOOT: BootId = BootId([7; 16]);

    fn ballot(number: u64) -> Ballot {
        Ballot {
            epoch: ConfigurationEpoch::new(1).unwrap(),
            number,
            leader: ReplicaId([1; 16]),
        }
    }

    fn send(requires: Vec<BarrierId>) -> PendingSend {
        PendingSend {
            context: EffectContext {
                domain: DomainId([2; 16]),
                replica_incarnation: ReplicaIncarnation::new(1).unwrap(),
                boot_id: BOOT,
                configuration: ConfigurationEpoch::new(1).unwrap(),
                ballot: ballot(1),
                required_journal_seq: LocalJournalSeq::ZERO,
            },
            requires,
            to: PeerId {
                replica: ReplicaId([3; 16]),
                incarnation: ReplicaIncarnation::new(1).unwrap(),
            },
            frame: Vec::new(),
        }
    }

    fn durable(barrier: BarrierId, seq: u64) -> StorageEvent {
        StorageEvent::JournalDurable {
            barrier_id: barrier,
            journal_seq: LocalJournalSeq::new(seq).unwrap(),
        }
    }

    #[test]
    fn a_completion_visits_only_the_sends_it_releases() {
        let mut barriers = BarrierAllocator::new(ReplicaIncarnation::new(1).unwrap(), BOOT);
        let near = barriers.allocate();
        let far = barriers.allocate();
        let mut outbox = Outbox::new(BOOT);
        for _ in 0..5_000 {
            outbox.publish(send(vec![near, far]));
        }
        outbox.publish(send(vec![near]));
        // The first release checks every send against its ballot.
        assert!(outbox.release(&ballot(1)).is_empty());
        assert_eq!(outbox.held(), 5_001);

        outbox.visits = 0;
        assert!(outbox.observe(&durable(near, 1)));
        let released = outbox.release(&ballot(1));
        assert_eq!(released.len(), 1);
        assert_eq!(outbox.visits, 1, "one completion, one send looked at");
        assert_eq!(outbox.held(), 5_000);

        // Nothing new: a release looks at nothing.
        outbox.visits = 0;
        assert!(outbox.release(&ballot(1)).is_empty());
        assert_eq!(outbox.visits, 0);

        // The far barrier releases the rest, in publication order.
        assert!(outbox.observe(&durable(far, 2)));
        assert_eq!(outbox.release(&ballot(1)).len(), 5_000);
        assert_eq!(outbox.held(), 0);
        assert_eq!(outbox.held_to(&send(vec![]).to), 0);
    }

    #[test]
    fn a_new_ballot_or_failure_checks_every_held_send() {
        let mut barriers = BarrierAllocator::new(ReplicaIncarnation::new(1).unwrap(), BOOT);
        let (a, b) = (barriers.allocate(), barriers.allocate());
        let mut outbox = Outbox::new(BOOT);
        outbox.publish(send(vec![a]));
        outbox.publish(send(vec![a, b]));
        assert!(outbox.release(&ballot(1)).is_empty());
        // A failure of the older barrier drops the send filed under the
        // newer one, by the first failed barrier it requires.
        assert!(outbox.observe(&StorageEvent::Failed {
            barrier_id: a,
            error: StorageError::DefinitelyNotCommitted,
        }));
        assert!(outbox.release(&ballot(1)).is_empty());
        let dropped = outbox.take_dropped();
        assert_eq!(dropped.len(), 2);
        assert!(dropped.iter().all(|(_, reason)| *reason
            == ReleaseError::BarrierFailed(StorageError::DefinitelyNotCommitted)));
        // A send that is ready is still dropped when the ballot moved past it.
        outbox.publish(send(vec![]));
        assert!(outbox.release(&ballot(2)).is_empty());
        assert_eq!(outbox.take_dropped()[0].1, ReleaseError::ObsoleteBallot);
        assert_eq!(outbox.held(), 0);
    }

    /// task-d130: the floors answer as a set of every durable barrier
    /// would, whatever order barriers settle in, across lanes, failures,
    /// repeats, another incarnation and a sequence below a lane's first.
    #[test]
    fn the_durable_floors_answer_as_the_set_of_every_durable_barrier() {
        let generation = ReplicaIncarnation::new(1).unwrap();
        let other = ReplicaIncarnation::new(2).unwrap();
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        for round in 0..200 {
            let mut outbox = Outbox::new(BOOT);
            let mut reference = BTreeSet::new();
            let mut failed = BTreeSet::new();
            let mut universe = Vec::new();
            for lane in [0, 1, 4] {
                for offset in 0..24 {
                    let start = LANE_STARTS[lane];
                    let sequence = if lane == 0 && offset == 23 {
                        0
                    } else {
                        start + offset
                    };
                    let node_generation = if offset == 22 { other } else { generation };
                    universe.push(BarrierId {
                        node_generation,
                        boot_id: BOOT,
                        sequence,
                    });
                }
            }
            for step in 0..400 {
                let barrier = universe[next(universe.len() as u64) as usize];
                // Mostly near-ordered: a lane's low sequences settle first.
                if round % 2 == 0 && barrier.sequence % 32 > step / 8 {
                    continue;
                }
                // One journal sequence for every completion: past the
                // first, the cut never advances, so `observe` returns
                // only whether the completion was new (#380 review).
                if next(10) == 0 {
                    let fresh = failed.insert(barrier);
                    let changed = outbox.observe(&StorageEvent::Failed {
                        barrier_id: barrier,
                        error: StorageError::DefinitelyNotCommitted,
                    });
                    assert_eq!(changed, fresh, "round {round} step {step}: {barrier:?}");
                } else {
                    let fresh = reference.insert(barrier);
                    let before = outbox.is_durable(&barrier);
                    let changed = outbox.observe(&durable(barrier, 1));
                    assert_eq!(!before, fresh, "round {round} step {step}: {barrier:?}");
                    assert_eq!(changed, fresh, "round {round} step {step}: {barrier:?}");
                }
                for b in &universe {
                    assert_eq!(
                        outbox.is_durable(b),
                        reference.contains(b),
                        "round {round} step {step}: {b:?}"
                    );
                }
            }
        }
    }

    /// task-d130: a boot whose barriers complete in order keeps none of
    /// them one by one, and one whose completions arrive a few out of
    /// order keeps at most those few.
    #[test]
    fn durable_barriers_completed_in_order_are_not_kept_one_by_one() {
        let generation = ReplicaIncarnation::new(1).unwrap();
        let mut protocol = BarrierAllocator::new(generation, BOOT);
        let mut application = BarrierAllocator::new(generation, BOOT).for_application();
        let mut outbox = Outbox::new(BOOT);
        let mut seq = 0;
        for _ in 0..12_500 {
            let mut window: Vec<BarrierId> = (0..8)
                .flat_map(|_| [protocol.allocate(), application.allocate()])
                .collect();
            window.reverse();
            for barrier in window {
                seq += 1;
                assert!(outbox.observe(&durable(barrier, seq)));
                assert!(outbox.durable_kept() <= 16);
            }
            assert_eq!(outbox.durable_kept(), 0);
        }
        let failed = protocol.allocate();
        let after = protocol.allocate();
        assert!(outbox.observe(&durable(after, seq + 1)));
        assert_eq!(outbox.durable_kept(), 1);
        assert!(outbox.observe(&StorageEvent::Failed {
            barrier_id: failed,
            error: StorageError::DefinitelyNotCommitted,
        }));
        assert!(!outbox.is_durable(&failed));
        assert!(outbox.is_durable(&after));
        assert_eq!(outbox.durable_kept(), 1, "only the failed barrier is kept");
        // The failed barrier the floor passed, then durable at a cut
        // already reached: new the first time, not the second (#380
        // review).
        assert!(outbox.observe(&durable(failed, 1)));
        assert!(outbox.is_durable(&failed));
        assert_eq!(outbox.durable_kept(), 0);
        assert!(!outbox.observe(&durable(failed, 1)));
    }
}
