//! Which store each peer voter spoke from, by the rows on disk and those in
//! the journal still (task-d121, C1).
//!
//! A row is written once for a peer and incarnation, and never replaced. So
//! a peer that was once heard under a store is not heard under another one,
//! across any number of restarts.
use std::collections::{BTreeMap, VecDeque};

use coord_core::effect::BarrierId;
use coord_types::ids::{ReplicaId, ReplicaIncarnation, StoreInstanceId};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// A peer voter, and the incarnation it speaks under.
pub type Peer = (ReplicaId, ReplicaIncarnation);

/// The rows read or written since boot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, Default)]
pub struct StoreRows {
    /// Each row, and the batch it is in while that is not yet durable.
    rows: BTreeMap<Peer, (StoreInstanceId, Option<BarrierId>)>,
    /// Those batches in the order they were written, each with its peer.
    unsettled: VecDeque<(BarrierId, Peer)>,
}

/// What a peer's row says of the store it names now.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Known {
    /// Its row names this store, and is durable.
    Same,
    /// Its row names this store, and is in the journal under this barrier.
    SameOnce(BarrierId),
    /// Its row names another store, this one.
    Other(StoreInstanceId),
    /// It has no row here.
    Unknown,
}

/// What became of the row batches, in order.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Settled {
    /// Batches now durable: what they held may go on.
    pub durable: Vec<BarrierId>,
    /// Batches that failed: what they held is dropped.
    pub failed: Vec<BarrierId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StoreRows {
    /// No row read or written yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r.inv(), r@ == Book::empty()))]
    pub fn new() -> Self {
        let rows = StoreRows {
            rows: BTreeMap::new(),
            unsettled: VecDeque::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rows@.waiting =~= Seq::empty());
        }
        rows
    }

    /// The store that `peer`'s row names, if it was read or written since
    /// boot, durable or not.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.store_of(*peer),
    ))]
    pub fn store(&self, peer: &Peer) -> Option<StoreInstanceId> {
        let (store, _) = self.rows.get(peer)?;
        Some(*store)
    }

    /// What `peer`'s row says of `store`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.known(*peer, store),
    ))]
    pub fn known(&self, peer: &Peer, store: StoreInstanceId) -> Known {
        match self.rows.get(peer) {
            Some((recorded, _)) if *recorded != store => Known::Other(*recorded),
            Some((_, Some(barrier))) => Known::SameOnce(*barrier),
            Some((_, None)) => Known::Same,
            None => Known::Unknown,
        }
    }

    /// Keep the row that was read from the disk for `peer`, which had none
    /// here.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self)@.store_of(peer) is None,
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.reads(peer, store),
    ))]
    pub fn read(&mut self, peer: Peer, store: StoreInstanceId) {
        self.rows.insert(peer, (store, None));
    }

    /// `peer`, which has no row here or on the disk, has one from now on, in
    /// the batch under `barrier`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self)@.store_of(peer) is None,
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.writes(peer, store, barrier),
    ))]
    pub fn write(&mut self, peer: Peer, store: StoreInstanceId, barrier: BarrierId) {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_writes_match(self@, peer, store, barrier);
        }
        self.rows.insert(peer, (store, Some(barrier)));
        self.unsettled.push_back((barrier, peer));
    }

    /// Take what became of the batches, in the order they were written, up
    /// to the first of which nothing is known. A failed batch's row is
    /// forgotten, so the peer's next message is recorded again.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            forall|b: &BarrierId| #[trigger] is_durable.requires((b,)),
            forall|b: &BarrierId| #[trigger] is_failed.requires((b,)),
        ensures
            final(self).inv(),
            settles(old(self)@, final(self)@, r, is_durable, is_failed),
    ))]
    pub fn settle<D: Fn(&BarrierId) -> bool, F: Fn(&BarrierId) -> bool>(
        &mut self,
        is_durable: D,
        is_failed: F,
    ) -> Settled {
        let mut settled = Settled {
            durable: Vec::new(),
            failed: Vec::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self@;
            let ghost mut fates: Seq<bool> = Seq::empty();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before.waiting.skip(0) =~= before.waiting);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                self@ == before.after(fates),
                settled_by(before, fates, settled, is_durable, is_failed),
                forall|b: &BarrierId| #[trigger] is_durable.requires((b,)),
                forall|b: &BarrierId| #[trigger] is_failed.requires((b,)),
            ensures
                stops(self@, is_durable, is_failed),
            decreases self@.waiting.len(),
        ))]
        while let Some((barrier, peer)) = self.unsettled.pop_front() {
            #[cfg(verus_keep_ghost)]
            proof! {
                let now = before.after(fates);
                lemma_after_waits(before, fates);
                assert(now.waiting[0] == (barrier, peer));
                assert(now.waiting.skip(1) =~= self.unsettled@);
                lemma_settles_match(now, true);
                lemma_settles_match(now, false);
            }
            let failed = is_failed(&barrier);
            if !failed && !is_durable(&barrier) {
                self.unsettled.push_front((barrier, peer));
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self.unsettled@ =~= before.after(fates).waiting);
                }
                break;
            }
            if failed {
                self.rows.remove(&peer);
                settled.failed.push(barrier);
            } else {
                if let Some((store, _)) = self.rows.get(&peer) {
                    let store = *store;
                    self.rows.insert(peer, (store, None));
                }
                settled.durable.push(barrier);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_one_more_fate(before, fates, failed);
                fates = fates.push(failed);
            }
        }
        settled
    }

    /// Whether a row batch is still waiting on the journal.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (self@.waiting.len() > 0)))]
    #[expect(
        clippy::len_zero,
        reason = "Verus has no contract for `VecDeque::is_empty`"
    )]
    pub fn unsettled(&self) -> bool {
        self.unsettled.len() > 0
    }
}
