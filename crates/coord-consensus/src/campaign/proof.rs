//! What a candidate counts, when it may decide a command as nothing, and that
//! it decides once (task-d139; design Sections 4.8-4.9).
#![allow(missing_docs)]

pub use vstd::laws_cmp::obeys_cmp;
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
pub use vstd::std_specs::iter::IteratorSpec;

use super::answers::Answers;
use super::*;
pub use crate::quorum::proof::{Policy, is_majority, majority_of};
pub use crate::summary::pages::proof::{
    copies, holds_one_more, is_held, lacks, same_transfers,
};
use crate::summary::MAX_PAGE_ASK;
use crate::summary::pages::Transfer;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
}

broadcast use laws;

// ---- What the voters answered ----
/// `copy` says what `report` does.
pub open spec fn same_report(report: RecoveryReport, copy: RecoveryReport) -> bool {
    &&& copy.replica == report.replica
    &&& copy.ballot == report.ballot
    &&& copy.committed_ballot == report.committed_ballot
    &&& copies(report.entries@, copy.entries@)
}

/// One of `reports` is `replica`'s.
pub open spec fn reported(reports: Seq<RecoveryReport>, replica: ReplicaId) -> bool {
    exists|i: int| 0 <= i < reports.len() && (#[trigger] reports[i]).replica == replica
}

/// Each of `reports` is another voter's.
pub open spec fn of_different_voters(reports: Seq<RecoveryReport>) -> bool {
    forall|i: int, j: int|
        0 <= i < j < reports.len() ==> (#[trigger] reports[i]).replica != (
        #[trigger] reports[j]).replica
}

/// `kept` are the first of `all`, as many as one ask names.
pub open spec fn first_of(all: Seq<u32>, kept: Seq<u32>) -> bool {
    kept == if all.len() <= MAX_PAGE_ASK {
        all
    } else {
        all.take(MAX_PAGE_ASK as int)
    }
}

/// Nothing but the pages held may differ.
pub(super) open spec fn same_promises(before: Answers, after: Answers) -> bool {
    &&& after.config == before.config
    &&& after.promised == before.promised
    &&& after.stores == before.stores
    &&& after.incarnations == before.incarnations
    &&& after.own_store == before.own_store
    &&& after.own == before.own
}

/// Nothing but the candidate's own report and promise may differ.
pub(super) open spec fn same_but_own(before: Answers, after: Answers) -> bool {
    &&& after.config == before.config
    &&& after.stores == before.stores
    &&& after.incarnations == before.incarnations
    &&& after.own_store == before.own_store
    &&& after.assembler == before.assembler
}

/// `replica` promised from `store`. The first store a voter promises from is
/// the one that counts.
pub(super) open spec fn promises(
    before: Answers,
    after: Answers,
    replica: ReplicaId,
    store: StoreInstanceId,
) -> bool {
    &&& after.config == before.config
    &&& after.own_store == before.own_store
    &&& after.own == before.own
    &&& after.assembler == before.assembler
    &&& if before.config@.voters.contains(replica) && (before.stores@.contains_key(replica)
        ==> before.stores@[replica] == store) {
        &&& after.promised@ == before.promised@.insert(replica)
        &&& after.stores@ == before.stores@.insert(replica, store)
    } else {
        &&& after.promised@ == before.promised@
        &&& after.stores@ == before.stores@
    }
}

/// The first incarnation that promises from the store that counts is kept.
pub(super) open spec fn names_incarnation(
    before: Answers,
    after: Answers,
    peer: PeerId,
    store: StoreInstanceId,
) -> bool {
    after.incarnations@ == if after.stores@.contains_key(peer.replica)
        && after.stores@[peer.replica] == store && !before.incarnations@.contains_key(
        peer.replica,
    ) {
        before.incarnations@.insert(peer.replica, peer.incarnation)
    } else {
        before.incarnations@
    }
}

impl Answers {
    pub(super) open spec fn leader(self) -> ReplicaId {
        self.config@.ballot.leader
    }

    pub(super) open spec fn inv(self) -> bool {
        &&& btree_set_inv(&self.promised)
        &&& btree_map_inv(&self.stores)
        &&& btree_map_inv(&self.incarnations)
        &&& self.assembler.inv()
        &&& self.assembler.of_ballot() == self.config@.ballot
        &&& self.config@.valid()
        &&& self.promised@.subset_of(self.config@.voters)
        &&& forall|r: ReplicaId| #[trigger]
            self.stores@.contains_key(r) ==> self.promised@.contains(r)
        &&& forall|r: ReplicaId| #[trigger]
            self.promised@.contains(r) && r != self.leader() ==> self.stores@.contains_key(r)
        &&& forall|r: ReplicaId| #[trigger]
            self.incarnations@.contains_key(r) ==> self.stores@.contains_key(r)
        &&& self.own matches Some(own) ==> own.replica == self.leader()
            && self.promised@.contains(self.leader())
        &&& !self.assembler.transfers().contains_key(self.leader())
        &&& !self.assembler.beyond().contains_key(self.leader())
    }

    /// A page of `replica`'s report may come from `store`.
    pub(super) open spec fn may_send(self, replica: ReplicaId, store: StoreInstanceId) -> bool {
        &&& replica != self.leader()
        &&& self.stores@.contains_key(replica) ==> self.stores@[replica] == store
    }

    /// Every page of `replica`'s report is held.
    pub(super) open spec fn whole(self, replica: ReplicaId) -> bool {
        self.assembler.transfers().contains_key(replica) && is_held(
            self.assembler.transfers()[replica],
        )
    }

    /// `replica` promised, from the store its pages came from.
    pub(super) open spec fn counts(self, replica: ReplicaId) -> bool {
        &&& self.promised@.contains(replica)
        &&& self.stores@.contains_key(replica)
        &&& self.assembler.transfers().contains_key(replica)
        &&& self.stores@[replica] == self.assembler.transfers()[replica].store
    }

    pub(super) open spec fn could_answer(self) -> nat {
        self.promised@.filter(|r: ReplicaId| self.whole(r)).len() + self.promised@.filter(
            |r: ReplicaId| self.assembler.beyond().contains_key(r),
        ).len() + if self.own is Some {
            1nat
        } else {
            0
        }
    }

    // ---- The pages asked for again ----
    /// `replica` is asked for pages again: it promised, and its report is
    /// neither whole nor past the bound.
    pub(super) open spec fn is_asked(self, replica: ReplicaId) -> bool {
        &&& replica != self.leader()
        &&& !self.assembler.beyond().contains_key(replica)
        &&& !self.whole(replica)
    }

    /// `ask` is for the first of the pages missing, or for the first pages
    /// where none has arrived.
    pub(super) open spec fn is_ask(self, ask: (ReplicaId, Vec<u32>)) -> bool {
        let transfers = self.assembler.transfers();
        &&& self.is_asked(ask.0)
        &&& if transfers.contains_key(ask.0) {
            exists|missing: Seq<u32>| #[trigger]
                lacks(transfers[ask.0], missing) && first_of(missing, ask.1@)
        } else {
            ask.1@ == Seq::<u32>::empty()
        }
    }

    pub(super) open spec fn asks_of(
        self,
        replicas: Seq<ReplicaId>,
        asks: Seq<(ReplicaId, Vec<u32>)>,
    ) -> bool {
        &&& forall|k: int|
            0 <= k < asks.len() ==> self.is_ask(#[trigger] asks[k]) && replicas.contains(asks[k].0)
        &&& forall|r: ReplicaId| #[trigger]
            replicas.contains(r) && self.is_asked(r) ==> exists|k: int|
                0 <= k < asks.len() && (#[trigger] asks[k]).0 == r
    }

    /// Each voter that promised and whose report is neither whole nor past
    /// the bound is asked, and no other.
    pub(super) open spec fn asks_for(self, asks: Seq<(ReplicaId, Vec<u32>)>) -> bool {
        &&& forall|k: int|
            0 <= k < asks.len() ==> self.is_ask(#[trigger] asks[k]) && self.promised@.contains(
                asks[k].0,
            )
        &&& forall|r: ReplicaId| #[trigger]
            self.promised@.contains(r) && self.is_asked(r) ==> exists|k: int|
                0 <= k < asks.len() && (#[trigger] asks[k]).0 == r
    }

    // ---- The reports that count ----
    /// `kept` are those of `all` that count.
    pub(super) open spec fn keeps(
        self,
        all: Seq<RecoveryReport>,
        kept: Seq<RecoveryReport>,
    ) -> bool {
        kept == all.filter(|r: RecoveryReport| self.counts(r.replica))
    }

    /// `report` is the candidate's own, or what the pages of a voter that
    /// counts join to and claim to be.
    #[verifier::prophetic]
    pub(super) open spec fn may_read<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        self,
        digest: D,
        report: RecoveryReport,
    ) -> bool {
        ||| self.own is Some && same_report(self.own->0, report)
        ||| self.counts(report.replica) && self.assembler.assembled_as(digest, report, true)
    }

    /// `out` is the candidate's own report, if it has one, and that of each
    /// voter that counts whose report is whole and what its pages claim.
    #[verifier::prophetic]
    pub(super) open spec fn reads<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        self,
        digest: D,
        out: Seq<RecoveryReport>,
    ) -> bool {
        &&& forall|k: int| 0 <= k < out.len() ==> self.may_read(digest, #[trigger] out[k])
        &&& of_different_voters(out)
        &&& self.own is Some <==> reported(out, self.leader())
        &&& forall|r: ReplicaId| #[trigger]
            self.counts(r) && self.whole(r) ==> reported(out, r) || exists|report: RecoveryReport|
                report.replica == r && #[trigger] self.assembler.assembled_as(
                    digest,
                    report,
                    false,
                )
    }

    /// `past` are those of `replicas` whose report is past the bound and is
    /// none of `reports`.
    pub(super) open spec fn refuses_of(
        self,
        replicas: Seq<ReplicaId>,
        reports: Seq<RecoveryReport>,
        past: Seq<(ReplicaId, u32)>,
    ) -> bool {
        &&& forall|k: int|
            0 <= k < past.len() ==> replicas.contains((#[trigger] past[k]).0) && !reported(
                reports,
                past[k].0,
            ) && self.assembler.beyond().contains_key(past[k].0)
                && self.assembler.beyond()[past[k].0] == past[k].1
        &&& forall|j: int, k: int|
            0 <= j < k < past.len() ==> (#[trigger] past[j]).0 != (#[trigger] past[k]).0
        &&& forall|r: ReplicaId| #[trigger]
            replicas.contains(r) && self.assembler.beyond().contains_key(r) && !reported(reports, r)
                ==> exists|k: int| 0 <= k < past.len() && (#[trigger] past[k]).0 == r
    }

    pub(super) open spec fn refuses(
        self,
        reports: Seq<RecoveryReport>,
        past: Seq<(ReplicaId, u32)>,
    ) -> bool {
        &&& forall|k: int|
            0 <= k < past.len() ==> self.promised@.contains((#[trigger] past[k]).0) && !reported(
                reports,
                past[k].0,
            ) && self.assembler.beyond().contains_key(past[k].0)
                && self.assembler.beyond()[past[k].0] == past[k].1
        &&& forall|j: int, k: int|
            0 <= j < k < past.len() ==> (#[trigger] past[j]).0 != (#[trigger] past[k]).0
        &&& forall|r: ReplicaId| #[trigger]
            self.promised@.contains(r) && self.assembler.beyond().contains_key(r) && !reported(
                reports,
                r,
            ) ==> exists|k: int| 0 <= k < past.len() && (#[trigger] past[k]).0 == r
    }

    /// The store that `replica`'s report counts from, under the incarnation
    /// that promised it.
    pub(super) open spec fn store_named(self, replica: ReplicaId) -> Option<CountedStore> {
        if replica == self.leader() {
            self.own_store
        } else if self.incarnations@.contains_key(replica) && self.stores@.contains_key(replica) {
            Some(
                CountedStore {
                    incarnation: self.incarnations@[replica],
                    store: self.stores@[replica],
                },
            )
        } else {
            None
        }
    }

    pub(super) proof fn lemma_asks_one(
        self,
        all: Seq<ReplicaId>,
        i: int,
        before: Seq<(ReplicaId, Vec<u32>)>,
        after: Seq<(ReplicaId, Vec<u32>)>,
    )
        requires
            0 <= i < all.len(),
            self.asks_of(all.take(i), before),
            after == before && !self.is_asked(all[i]) || after == before.push(after.last())
                && after.last().0 == all[i] && self.is_ask(after.last()),
        ensures
            self.asks_of(all.take(i + 1), after),
    {
        lemma_take_contains(all, i);
        assert forall|k: int| 0 <= k < after.len() implies self.is_ask(#[trigger] after[k])
            && all.take(i + 1).contains(after[k].0) by {
            if k < before.len() {
                assert(after[k] == before[k]);
            }
        }
        assert forall|r: ReplicaId| #[trigger]
            all.take(i + 1).contains(r) && self.is_asked(r) implies exists|k: int|
            0 <= k < after.len() && (#[trigger] after[k]).0 == r by {
            if all.take(i).contains(r) {
                let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).0 == r;
                assert(after[k] == before[k]);
            } else {
                assert(after[after.len() - 1].0 == r);
            }
        }
    }

    pub(super) proof fn lemma_asks_all(self, asks: Seq<(ReplicaId, Vec<u32>)>, all: Seq<ReplicaId>)
        requires
            all.to_set() == self.promised@,
            self.asks_of(all.take(all.len() as int), asks),
        ensures
            self.asks_for(asks),
    {
        assert(all.take(all.len() as int) =~= all);
        assert forall|r: ReplicaId| all.contains(r) == #[trigger] self.promised@.contains(r) by {
            assert(all.to_set().contains(r) == all.contains(r));
        }
        assert forall|k: int| 0 <= k < asks.len() implies self.is_ask(#[trigger] asks[k])
            && self.promised@.contains(asks[k].0) by {
            assert(all.contains(asks[k].0));
        }
    }

    pub(super) proof fn lemma_refuses_one(
        self,
        all: Seq<ReplicaId>,
        i: int,
        reports: Seq<RecoveryReport>,
        before: Seq<(ReplicaId, u32)>,
        after: Seq<(ReplicaId, u32)>,
    )
        requires
            0 <= i < all.len(),
            all.no_duplicates(),
            self.refuses_of(all.take(i), reports, before),
            after == if self.assembler.beyond().contains_key(all[i]) && !reported(reports, all[i]) {
                before.push((all[i], self.assembler.beyond()[all[i]]))
            } else {
                before
            },
        ensures
            self.refuses_of(all.take(i + 1), reports, after),
    {
        lemma_take_contains(all, i);
        assert(!all.take(i).contains(all[i]));
        assert forall|r: ReplicaId| #[trigger]
            all.take(i + 1).contains(r) && self.assembler.beyond().contains_key(r) && !reported(
                reports,
                r,
            ) implies exists|k: int| 0 <= k < after.len() && (#[trigger] after[k]).0 == r by {
            if all.take(i).contains(r) {
                let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).0 == r;
                assert(after[k] == before[k]);
            } else {
                assert(after[after.len() - 1].0 == r);
            }
        }
        assert forall|j: int, k: int| 0 <= j < k < after.len() implies (#[trigger] after[j]).0 != (
        #[trigger] after[k]).0 by {
            assert(after[j] == before[j]);
            assert(all.take(i).contains(before[j].0));
            if k < before.len() {
                assert(after[k] == before[k]);
            }
        }
    }

    pub(super) proof fn lemma_refuses_all(
        self,
        all: Seq<ReplicaId>,
        reports: Seq<RecoveryReport>,
        past: Seq<(ReplicaId, u32)>,
    )
        requires
            all.to_set() == self.promised@,
            self.refuses_of(all.take(all.len() as int), reports, past),
        ensures
            self.refuses(reports, past),
    {
        assert(all.take(all.len() as int) =~= all);
        assert forall|r: ReplicaId| all.contains(r) == #[trigger] self.promised@.contains(r) by {
            assert(all.to_set().contains(r) == all.contains(r));
        }
        assert forall|k: int| 0 <= k < past.len() implies self.promised@.contains(
            (#[trigger] past[k]).0,
        ) by {
            assert(all.contains(past[k].0));
        }
    }

    pub(super) proof fn lemma_reads<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        self,
        digest: D,
        all: Seq<RecoveryReport>,
        others: Seq<RecoveryReport>,
        out: Seq<RecoveryReport>,
    )
        requires
            self.inv(),
            self.assembler.assembles(digest, all),
            self.keeps(all, others),
            match self.own {
                Some(own) => out == others.push(out.last()) && same_report(own, out.last()),
                None => out == others,
            },
        ensures
            self.reads(digest, out),
    {
        let counts = |r: RecoveryReport| self.counts(r.replica);
        lemma_filter_of(all, counts);
        assert(others == all.filter(counts));
        lemma_filter_different(all, counts);
        assert forall|k: int| 0 <= k < out.len() implies self.may_read(digest, #[trigger] out[k])
            && (k < others.len() ==> out[k].replica != self.leader()) by {
            if k < others.len() {
                assert(out[k] == others[k]);
                assert(others.contains(others[k]));
                let i = choose|i: int| 0 <= i < all.len() && #[trigger] all[i] == others[k];
                assert(self.assembler.assembled_as(digest, all[i], true));
            }
        }
        assert forall|i: int, j: int| 0 <= i < j < out.len() implies (#[trigger] out[i]).replica
            != (#[trigger] out[j]).replica by {
            assert(out[i] == others[i]);
            if j < others.len() {
                assert(out[j] == others[j]);
            }
        }
        if self.own is Some {
            assert(out[out.len() - 1].replica == self.leader());
        }
        assert forall|r: ReplicaId| #[trigger]
            self.counts(r) && self.whole(r) && !reported(out, r) implies exists|
            report: RecoveryReport,
        |
            report.replica == r && #[trigger] self.assembler.assembled_as(digest, report, false) by {
            if exists|k: int| 0 <= k < all.len() && (#[trigger] all[k]).replica == r {
                let k = choose|k: int| 0 <= k < all.len() && (#[trigger] all[k]).replica == r;
                assert(others.contains(all[k]));
                let j = choose|j: int| 0 <= j < others.len() && others[j] == all[k];
                assert(out[j].replica == r);
            }
        }
    }
}

pub proof fn lemma_unref_distinct(all: Seq<&ReplicaId>)
    requires
        all.no_duplicates(),
    ensures
        all.unref().no_duplicates(),
{
    assert forall|i: int, j: int| 0 <= i < all.len() && 0 <= j < all.len() && i != j implies
        all.unref()[i] != all.unref()[j] by {
        assert(all[i] != all[j]);
    }
}

pub proof fn lemma_pushed<T>(all: Seq<T>, next: T)
    ensures
        forall|t: T| #[trigger] all.push(next).contains(t) <==> all.contains(t) || t == next,
{
    assert forall|t: T| #[trigger] all.push(next).contains(t) <==> all.contains(t) || t
        == next by {
        crate::commands::proof::lemma_push_contains(all, next, t);
    }
}

/// A count that stops at the largest number there is.
pub open spec fn at_most(n: nat) -> nat {
    if n <= usize::MAX {
        n
    } else {
        usize::MAX as nat
    }
}

/// What a longer prefix holds.
pub proof fn lemma_take_contains<T>(all: Seq<T>, i: int)
    requires
        0 <= i < all.len(),
    ensures
        forall|t: T| #[trigger] all.take(i + 1).contains(t) <==> all.take(i).contains(t) || t
            == all[i],
{
    assert(all.take(i + 1) =~= all.take(i).push(all[i]));
    assert forall|t: T| #[trigger] all.take(i + 1).contains(t) <==> all.take(i).contains(t) || t
        == all[i] by {
        lemma_pushed(all.take(i), all[i]);
    }
}

pub proof fn lemma_one_more_of(all: Seq<ReplicaId>, i: int, of: spec_fn(ReplicaId) -> bool)
    requires
        0 <= i < all.len(),
        all.no_duplicates(),
    ensures
        all.take(i + 1).to_set().filter(of).len() == all.take(i).to_set().filter(of).len() + if of(
            all[i],
        ) {
            1nat
        } else {
            0
        },
{
    let before = all.take(i).to_set();
    let after = all.take(i + 1).to_set();
    lemma_take_contains(all, i);
    assert forall|r: ReplicaId| after.contains(r) == #[trigger] before.insert(all[i]).contains(
        r,
    ) by {
        assert(after.contains(r) == all.take(i + 1).contains(r));
        assert(before.contains(r) == all.take(i).contains(r));
    }
    assert(after =~= before.insert(all[i]));
    assert(!before.contains(all[i]));
    if of(all[i]) {
        assert(after.filter(of) =~= before.filter(of).insert(all[i]));
    } else {
        assert(after.filter(of) =~= before.filter(of));
    }
}

pub proof fn lemma_filter_none<T>(of: spec_fn(T) -> bool)
    ensures
        Seq::<T>::empty().filter(of) == Seq::<T>::empty(),
{
    reveal(Seq::filter);
}

pub proof fn lemma_filter_next<T>(all: Seq<T>, i: int, of: spec_fn(T) -> bool)
    requires
        0 <= i < all.len(),
    ensures
        all.take(i + 1).filter(of) == if of(all[i]) {
            all.take(i).filter(of).push(all[i])
        } else {
            all.take(i).filter(of)
        },
{
    reveal(Seq::filter);
    assert(all.take(i + 1).drop_last() =~= all.take(i));
    assert(all.take(i + 1).last() == all[i]);
}

/// A filter keeps what passes, in its order.
pub proof fn lemma_filter_of<T>(all: Seq<T>, of: spec_fn(T) -> bool)
    ensures
        forall|t: T| #[trigger] all.filter(of).contains(t) <==> all.contains(t) && of(t),
    decreases all.len(),
{
    reveal(Seq::filter);
    if all.len() > 0 {
        let before = all.drop_last();
        lemma_filter_of(before, of);
        assert(all =~= before.push(all.last()));
        lemma_pushed(before, all.last());
        lemma_pushed(before.filter(of), all.last());
    }
}

pub proof fn lemma_filter_different(
    all: Seq<RecoveryReport>,
    of: spec_fn(RecoveryReport) -> bool,
)
    requires
        of_different_voters(all),
    ensures
        of_different_voters(all.filter(of)),
    decreases all.len(),
{
    reveal(Seq::filter);
    if all.len() > 0 {
        let before = all.drop_last();
        lemma_filter_different(before, of);
        lemma_filter_of(before, of);
        let kept = before.filter(of);
        assert forall|i: int| 0 <= i < kept.len() implies (#[trigger] kept[i]).replica
            != all.last().replica by {
            assert(kept.contains(kept[i]));
            let k = choose|k: int| 0 <= k < before.len() && before[k] == kept[i];
            assert(all[k] == before[k]);
        }
    }
}

pub proof fn lemma_none_of(of: spec_fn(ReplicaId) -> bool)
    ensures
        forall|all: Seq<ReplicaId>|
            all.len() == 0 ==> (#[trigger] all.to_set()).filter(of).len() == 0,
{
    assert forall|all: Seq<ReplicaId>| all.len() == 0 implies (#[trigger] all.to_set()).filter(
        of,
    ).len() == 0 by {
        assert(all.to_set().filter(of) =~= Set::empty());
    }
}

/// A report is whole where no page is missing, and only there.
pub proof fn lemma_lacking(transfer: Transfer, missing: Seq<u32>)
    requires
        lacks(transfer, missing),
    ensures
        missing.len() == 0 <==> is_held(transfer),
{
    if missing.len() > 0 {
        assert(missing.contains(missing[0]));
    } else {
        assert forall|i: u32| i < transfer.total implies #[trigger] transfer.pages@.contains_key(
            i,
        ) by {
            assert(!missing.contains(i));
        }
    }
}

pub proof fn lemma_reported_one(reports: Seq<RecoveryReport>, i: int)
    requires
        0 <= i < reports.len(),
    ensures
        forall|r: ReplicaId| #[trigger]
            reported(reports.take(i + 1), r) <==> reported(reports.take(i), r) || r
                == reports[i].replica,
{
    assert forall|r: ReplicaId| #[trigger]
        reported(reports.take(i + 1), r) <==> reported(reports.take(i), r) || r
            == reports[i].replica by {
        let after = reports.take(i + 1);
        let before = reports.take(i);
        if reported(before, r) {
            let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).replica == r;
            assert(after[k] == before[k]);
        }
        assert(after[i] == reports[i]);
        if reported(after, r) && r != reports[i].replica {
            let k = choose|k: int| 0 <= k < after.len() && (#[trigger] after[k]).replica == r;
            assert(before[k] == after[k]);
        }
    }
}

} // verus!
