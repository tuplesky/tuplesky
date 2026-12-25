//! That a peer once heard under a store is not heard under another one
//! (task-d140).
#![allow(missing_docs)]

use coord_core::effect::BarrierId;
use coord_types::ids::StoreInstanceId;
use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_map_inv;

use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
    coord_types::ids::proof::replica_incarnation::lemma_ordered,
}

/// The rows read or written since boot, and the batches in the journal.
pub ghost struct Book {
    pub rows: Map<Peer, (StoreInstanceId, Option<BarrierId>)>,
    pub waiting: Seq<(BarrierId, Peer)>,
}

impl View for StoreRows {
    type V = Book;

    open(in crate::peer_store::rows) spec fn view(&self) -> Book {
        Book { rows: self.rows@, waiting: self.unsettled@ }
    }
}

impl StoreRows {
    pub open(in crate::peer_store::rows) spec fn inv(self) -> bool {
        &&& btree_map_inv(&self.rows)
        &&& self@.matches_up()
    }
}

impl Book {
    pub open spec fn empty() -> Book {
        Book { rows: Map::empty(), waiting: Seq::empty() }
    }

    /// Each batch in the journal is that of its peer's row, and each row that
    /// isn't durable has one.
    pub open spec fn matches_up(self) -> bool {
        &&& forall|i: int|
            0 <= i < self.waiting.len() ==> self.rows.contains_key((#[trigger] self.waiting[i]).1)
                && self.rows[self.waiting[i].1].1 == Some(self.waiting[i].0)
        &&& forall|i: int, j: int|
            0 <= i < j < self.waiting.len() ==> (#[trigger] self.waiting[i]).1 != (
            #[trigger] self.waiting[j]).1
        &&& forall|peer: Peer| #[trigger]
            self.rows.contains_key(peer) && self.rows[peer].1 is Some ==> exists|i: int|
                0 <= i < self.waiting.len() && (#[trigger] self.waiting[i]).1 == peer
    }

    pub open spec fn store_of(self, peer: Peer) -> Option<StoreInstanceId> {
        if self.rows.contains_key(peer) {
            Some(self.rows[peer].0)
        } else {
            None
        }
    }

    pub open spec fn known(self, peer: Peer, store: StoreInstanceId) -> Known {
        if !self.rows.contains_key(peer) {
            Known::Unknown
        } else {
            let (recorded, batch) = self.rows[peer];
            if recorded != store {
                Known::Other(recorded)
            } else {
                match batch {
                    Some(barrier) => Known::SameOnce(barrier),
                    None => Known::Same,
                }
            }
        }
    }

    pub open spec fn reads(self, peer: Peer, store: StoreInstanceId) -> Book {
        Book { rows: self.rows.insert(peer, (store, None)), ..self }
    }

    pub open spec fn writes(self, peer: Peer, store: StoreInstanceId, barrier: BarrierId) -> Book {
        Book {
            rows: self.rows.insert(peer, (store, Some(barrier))),
            waiting: self.waiting.push((barrier, peer)),
        }
    }

    /// The first batch failed, or is durable.
    pub open spec fn settles_one(self, failed: bool) -> Book
        recommends
            self.waiting.len() > 0,
    {
        let peer = self.waiting[0].1;
        Book {
            rows: if failed {
                self.rows.remove(peer)
            } else {
                self.rows.insert(peer, (self.rows[peer].0, None))
            },
            waiting: self.waiting.skip(1),
        }
    }

    /// After as many batches as `fates` has, each failed or not.
    pub open spec fn after(self, fates: Seq<bool>) -> Book
        decreases fates.len(),
    {
        if fates.len() == 0 {
            self
        } else {
            self.after(fates.drop_last()).settles_one(fates.last())
        }
    }
}

/// `settled` lists, in order, the batches of `before` that `fates` tells of,
/// each as `is_durable` and `is_failed` say.
#[verifier::prophetic]
pub open spec fn settled_by<D: Fn(&BarrierId) -> bool, F: Fn(&BarrierId) -> bool>(
    before: Book,
    fates: Seq<bool>,
    settled: Settled,
    is_durable: D,
    is_failed: F,
) -> bool {
    &&& fates.len() <= before.waiting.len()
    &&& settled.failed@ == told(before.waiting, fates, true)
    &&& settled.durable@ == told(before.waiting, fates, false)
    &&& forall|i: int|
        0 <= i < fates.len() ==> if #[trigger] fates[i] {
            is_failed.ensures((&before.waiting[i].0,), true)
        } else {
            is_durable.ensures((&before.waiting[i].0,), true) && is_failed.ensures(
                (&before.waiting[i].0,),
                false,
            )
        }
}

/// The barriers of the batches that failed, or of those that are durable.
pub open spec fn told(waiting: Seq<(BarrierId, Peer)>, fates: Seq<bool>, failed: bool) -> Seq<
    BarrierId,
>
    decreases fates.len(),
{
    if fates.len() == 0 {
        Seq::empty()
    } else {
        let before = told(waiting, fates.drop_last(), failed);
        if fates.last() == failed {
            before.push(waiting[fates.len() - 1].0)
        } else {
            before
        }
    }
}

/// Nothing is known of the first batch left, if one is.
#[verifier::prophetic]
pub open spec fn stops<D: Fn(&BarrierId) -> bool, F: Fn(&BarrierId) -> bool>(
    book: Book,
    is_durable: D,
    is_failed: F,
) -> bool {
    book.waiting.len() > 0 ==> is_failed.ensures((&book.waiting[0].0,), false)
        && is_durable.ensures((&book.waiting[0].0,), false)
}

#[verifier::prophetic]
pub open spec fn settles<D: Fn(&BarrierId) -> bool, F: Fn(&BarrierId) -> bool>(
    before: Book,
    after: Book,
    settled: Settled,
    is_durable: D,
    is_failed: F,
) -> bool {
    &&& exists|fates: Seq<bool>| #[trigger]
        settled_by(before, fates, settled, is_durable, is_failed) && after == before.after(fates)
    &&& stops(after, is_durable, is_failed)
}

pub proof fn lemma_after_waits(before: Book, fates: Seq<bool>)
    requires
        fates.len() <= before.waiting.len(),
    ensures
        before.after(fates).waiting == before.waiting.skip(fates.len() as int),
    decreases fates.len(),
{
    if fates.len() == 0 {
        assert(before.waiting.skip(0) =~= before.waiting);
    } else {
        lemma_after_waits(before, fates.drop_last());
        assert(before.waiting.skip(fates.len() - 1).skip(1) =~= before.waiting.skip(
            fates.len() as int,
        ));
    }
}

pub proof fn lemma_one_more_fate(before: Book, fates: Seq<bool>, failed: bool)
    requires
        fates.len() < before.waiting.len(),
    ensures
        before.after(fates.push(failed)) == before.after(fates).settles_one(failed),
        before.after(fates).waiting[0] == before.waiting[fates.len() as int],
        forall|which: bool| #[trigger]
            told(before.waiting, fates.push(failed), which) == if which == failed {
                told(before.waiting, fates, which).push(before.waiting[fates.len() as int].0)
            } else {
                told(before.waiting, fates, which)
            },
{
    lemma_after_waits(before, fates);
    assert(fates.push(failed).drop_last() =~= fates);
}

pub proof fn lemma_writes_match(book: Book, peer: Peer, store: StoreInstanceId, barrier: BarrierId)
    requires
        book.matches_up(),
        !book.rows.contains_key(peer),
    ensures
        book.writes(peer, store, barrier).matches_up(),
{
    let after = book.writes(peer, store, barrier);
    let last = book.waiting.len() as int;
    assert forall|i: int| 0 <= i < last implies #[trigger] after.waiting[i] == book.waiting[i]
        && book.waiting[i].1 != peer by {}
    assert(after.waiting[last] == (barrier, peer));
    assert forall|other: Peer| #[trigger]
        after.rows.contains_key(other) && after.rows[other].1 is Some implies exists|i: int|
        0 <= i < after.waiting.len() && (#[trigger] after.waiting[i]).1 == other by {
        if other != peer {
            assert(book.rows.contains_key(other));
            let i = choose|i: int|
                0 <= i < book.waiting.len() && (#[trigger] book.waiting[i]).1 == other;
            assert(after.waiting[i].1 == other);
        }
    }
}

pub proof fn lemma_settles_match(book: Book, failed: bool)
    requires
        book.matches_up(),
        book.waiting.len() > 0,
    ensures
        book.settles_one(failed).matches_up(),
        book.rows.contains_key(book.waiting[0].1),
{
    let after = book.settles_one(failed);
    let peer = book.waiting[0].1;
    assert forall|i: int| 0 <= i < after.waiting.len() implies #[trigger] after.waiting[i]
        == book.waiting[i + 1] && after.waiting[i].1 != peer by {}
    assert forall|other: Peer| #[trigger]
        after.rows.contains_key(other) && after.rows[other].1 is Some implies exists|i: int|
        0 <= i < after.waiting.len() && (#[trigger] after.waiting[i]).1 == other by {
        assert(book.rows.contains_key(other));
        let i = choose|i: int|
            0 <= i < book.waiting.len() && (#[trigger] book.waiting[i]).1 == other;
        assert(i != 0);
        assert(after.waiting[i - 1].1 == other);
    }
}

// ---- Across restarts ----
/// A voter's rows here and on its disk.
pub ghost struct Voter {
    pub book: Book,
    pub disk: Map<Peer, StoreInstanceId>,
}

/// What a voter does with its rows.
pub ghost enum Move {
    /// It reads `peer`'s row, of which nothing is known here.
    Read(Peer),
    /// It writes a row for `peer`, which has none here or on the disk.
    Write { peer: Peer, store: StoreInstanceId, barrier: BarrierId },
    /// The first batch failed, or is durable.
    Settle { failed: bool },
    /// It starts again, and its disk has the first `kept` batches of those
    /// in the journal.
    Restart { kept: int },
}

/// The rows of the first `kept` batches are on the disk.
pub open spec fn landed(voter: Voter, kept: int) -> Map<Peer, StoreInstanceId>
    decreases kept,
{
    if kept <= 0 {
        voter.disk
    } else {
        let peer = voter.book.waiting[kept - 1].1;
        landed(voter, kept - 1).insert(peer, voter.book.rows[peer].0)
    }
}

impl Voter {
    pub open spec fn empty() -> Voter {
        Voter { book: Book::empty(), disk: Map::empty() }
    }

    pub open spec fn may(self, m: Move) -> bool {
        match m {
            Move::Read(peer) => !self.book.rows.contains_key(peer) && self.disk.contains_key(peer),
            Move::Write { peer, .. } => !self.book.rows.contains_key(peer)
                && !self.disk.contains_key(peer),
            Move::Settle { .. } => self.book.waiting.len() > 0,
            Move::Restart { kept } => 0 <= kept <= self.book.waiting.len(),
        }
    }

    pub open spec fn moved(self, m: Move) -> Voter {
        match m {
            Move::Read(peer) => Voter { book: self.book.reads(peer, self.disk[peer]), ..self },
            Move::Write { peer, store, barrier } => Voter {
                book: self.book.writes(peer, store, barrier),
                ..self
            },
            Move::Settle { failed } => Voter {
                book: self.book.settles_one(failed),
                disk: if failed {
                    self.disk
                } else {
                    landed(self, 1)
                },
            },
            Move::Restart { kept } => Voter { book: Book::empty(), disk: landed(self, kept) },
        }
    }

    /// A message of `peer` that names `store` goes on to the machine now.
    pub open spec fn hears(self, peer: Peer, store: StoreInstanceId) -> bool {
        self.book.known(peer, store) is Same
    }

    /// What is durable here is so on the disk, and what is in the journal
    /// has no row on the disk yet.
    pub open spec fn holds(self) -> bool {
        &&& self.book.matches_up()
        &&& forall|peer: Peer| #[trigger]
            self.book.rows.contains_key(peer) ==> if self.book.rows[peer].1 is None {
                self.disk.contains_key(peer) && self.disk[peer] == self.book.rows[peer].0
            } else {
                !self.disk.contains_key(peer)
            }
    }
}

/// Where `voter` is after `moves`, if each was allowed.
pub open spec fn run(voter: Voter, moves: Seq<Move>) -> Option<Voter>
    decreases moves.len(),
{
    if moves.len() == 0 {
        Some(voter)
    } else {
        match run(voter, moves.drop_last()) {
            Some(now) if now.may(moves.last()) => Some(now.moved(moves.last())),
            _ => None,
        }
    }
}

/// What waited for a batch that is durable now goes on: its peer is known
/// under the store it named. Two batches don't share a barrier.
pub proof fn theorem_what_waited_is_heard<D: Fn(&BarrierId) -> bool, F: Fn(&BarrierId) -> bool>(
    before: Book,
    after: Book,
    settled: Settled,
    is_durable: D,
    is_failed: F,
    peer: Peer,
    store: StoreInstanceId,
    barrier: BarrierId,
)
    requires
        before.matches_up(),
        settles(before, after, settled, is_durable, is_failed),
        before.known(peer, store) == Known::SameOnce(barrier),
        forall|i: int, j: int|
            0 <= i < j < before.waiting.len() ==> (#[trigger] before.waiting[i]).0 != (
            #[trigger] before.waiting[j]).0,
    ensures
        settled.durable@.contains(barrier) ==> after.known(peer, store) == Known::Same,
        settled.failed@.contains(barrier) ==> after.known(peer, store) == Known::Unknown,
        !settled.durable@.contains(barrier) && !settled.failed@.contains(barrier) ==> after.known(
            peer,
            store,
        ) == Known::SameOnce(barrier),
{
    let fates = choose|fates: Seq<bool>| #[trigger]
        settled_by(before, fates, settled, is_durable, is_failed) && after == before.after(fates);
    let i = choose|i: int|
        0 <= i < before.waiting.len() && (#[trigger] before.waiting[i]).1 == peer;
    lemma_fate_of(before, fates, i);
    lemma_told(before.waiting, fates, i, true);
    lemma_told(before.waiting, fates, i, false);
}

/// What `fates` does to the row of the batch at `i`.
proof fn lemma_fate_of(before: Book, fates: Seq<bool>, i: int)
    requires
        before.matches_up(),
        fates.len() <= before.waiting.len(),
        0 <= i < before.waiting.len(),
    ensures
        ({
            let peer = before.waiting[i].1;
            let row = before.rows[peer];
            let after = before.after(fates).rows;
            if i >= fates.len() {
                after.contains_key(peer) && after[peer] == row
            } else if fates[i] {
                !after.contains_key(peer)
            } else {
                after.contains_key(peer) && after[peer] == (row.0, None::<BarrierId>)
            }
        }),
    decreases fates.len(),
{
    if fates.len() > 0 {
        lemma_fate_of(before, fates.drop_last(), i);
        lemma_after_waits(before, fates.drop_last());
        let last = fates.len() - 1;
        assert(before.after(fates.drop_last()).waiting[0] == before.waiting[last]);
        if i < last {
            assert(fates.drop_last()[i] == fates[i]);
        }
    }
}

/// The barrier at `i` is listed as `fates` tells of it, and nowhere else.
proof fn lemma_told(waiting: Seq<(BarrierId, Peer)>, fates: Seq<bool>, i: int, failed: bool)
    requires
        fates.len() <= waiting.len(),
        0 <= i < waiting.len(),
        forall|i: int, j: int|
            0 <= i < j < waiting.len() ==> (#[trigger] waiting[i]).0 != (#[trigger] waiting[j]).0,
    ensures
        told(waiting, fates, failed).contains(waiting[i].0) <==> i < fates.len() && fates[i]
            == failed,
    decreases fates.len(),
{
    if fates.len() > 0 {
        let last = fates.len() - 1;
        let earlier = told(waiting, fates.drop_last(), failed);
        lemma_told(waiting, fates.drop_last(), i, failed);
        if fates.last() == failed {
            let all = earlier.push(waiting[last].0);
            assert(all[earlier.len() as int] == waiting[last].0);
            assert forall|k: int| 0 <= k < earlier.len() implies all[k] == earlier[k] by {}
            if earlier.contains(waiting[i].0) {
                let k = choose|k: int| 0 <= k < earlier.len() && earlier[k] == waiting[i].0;
                assert(all[k] == waiting[i].0);
            }
        }
        if i < last {
            assert(fates.drop_last()[i] == fates[i]);
        }
    }
}

proof fn lemma_landed(voter: Voter, kept: int)
    requires
        voter.holds(),
        0 <= kept <= voter.book.waiting.len(),
    ensures
        forall|peer: Peer| #[trigger]
            voter.disk.contains_key(peer) ==> landed(voter, kept).contains_key(peer) && landed(
                voter,
                kept,
            )[peer] == voter.disk[peer],
        forall|i: int|
            kept <= i < voter.book.waiting.len() ==> !landed(voter, kept).contains_key(
                (#[trigger] voter.book.waiting[i]).1,
            ),
        forall|peer: Peer| #[trigger]
            landed(voter, kept).contains_key(peer) ==> voter.disk.contains_key(peer) || exists|
                i: int,
            |
                0 <= i < kept && (#[trigger] voter.book.waiting[i]).1 == peer,
    decreases kept,
{
    if kept > 0 {
        lemma_landed(voter, kept - 1);
        let peer = voter.book.waiting[kept - 1].1;
        assert(voter.book.rows.contains_key(peer));
        assert(!voter.disk.contains_key(peer));
    }
}

proof fn lemma_holds(voter: Voter, m: Move)
    requires
        voter.holds(),
        voter.may(m),
    ensures
        voter.moved(m).holds(),
        forall|peer: Peer| #[trigger]
            voter.disk.contains_key(peer) ==> voter.moved(m).disk.contains_key(peer) && voter.moved(
                m,
            ).disk[peer] == voter.disk[peer],
{
    match m {
        Move::Read(_) => {
            let after = voter.moved(m);
            assert(after.book.waiting == voter.book.waiting);
            assert forall|i: int|
                0 <= i < voter.book.waiting.len() implies voter.book.rows.contains_key(
                (#[trigger] voter.book.waiting[i]).1,
            ) by {}
            assert(after.book.matches_up());
        },
        Move::Write { peer, store, barrier } => {
            lemma_writes_match(voter.book, peer, store, barrier);
        },
        Move::Settle { failed } => {
            lemma_settles_match(voter.book, failed);
            lemma_landed(voter, 1);
            assert(landed(voter, 0) == voter.disk);
        },
        Move::Restart { kept } => {
            lemma_landed(voter, kept);
        },
    }
}

proof fn lemma_run(voter: Voter, moves: Seq<Move>)
    requires
        voter.holds(),
        run(voter, moves) is Some,
    ensures
        run(voter, moves)->0.holds(),
        forall|peer: Peer| #[trigger]
            voter.disk.contains_key(peer) ==> run(voter, moves)->0.disk.contains_key(peer) && run(
                voter,
                moves,
            )->0.disk[peer] == voter.disk[peer],
    decreases moves.len(),
{
    if moves.len() > 0 {
        lemma_run(voter, moves.drop_last());
        lemma_holds(run(voter, moves.drop_last())->0, moves.last());
    }
}

/// A peer that this voter once heard under one store is not heard under
/// another, whatever happens in between: batches that fail, and any number of
/// restarts. A voter that lost its store and was initialized again under its
/// identity doesn't count as the one it was.
pub proof fn theorem_a_peer_is_heard_from_one_store(
    first: Seq<Move>,
    then: Seq<Move>,
    peer: Peer,
    before: StoreInstanceId,
    after: StoreInstanceId,
)
    requires
        run(Voter::empty(), first) is Some,
        run(Voter::empty(), first)->0.hears(peer, before),
        run(run(Voter::empty(), first)->0, then) is Some,
        run(run(Voter::empty(), first)->0, then)->0.hears(peer, after),
    ensures
        before == after,
{
    assert(Voter::empty().holds());
    lemma_run(Voter::empty(), first);
    lemma_run(run(Voter::empty(), first)->0, then);
}

} // verus!
