//! What a candidate counts, when it may decide a command as nothing, and that
//! it decides once (task-d139; design Sections 4.8-4.9).
#![allow(missing_docs)]

pub use vstd::laws_cmp::obeys_cmp;
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;

use super::answers::Answers;
use super::choice::{Choice, Ran};
use super::picking::{Picked, Terms};
use super::*;
use crate::link::Names;
use crate::link::step::commits_what_ran;
use crate::phase::Phase;
pub use crate::phase::proof::rank;
pub use crate::quorum::proof::{Policy, is_majority, majority_of};
use crate::recovery::SelectionRules;
use crate::recovery::SyncEntry;
use crate::recovery::fast::FastRule;
pub use crate::recovery::proof::{Entries, listing};
pub use crate::recovery::selection::{
    all_unread, decides_no_nothing, reporters, selected, selects,
};
use crate::summary::MAX_PAGE_ASK;
pub use crate::summary::pages::Transfer;
pub use crate::summary::pages::proof::{
    admitted_pages, copies, holds_one_more, is_held, kept_from, lacks, same_transfers,
};
use crate::system::model::{Reading, runs};

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
    coord_types::ids::proof::command_id::lemma_ordered,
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
/// the one that counts, and what came from another is dropped.
pub(super) open spec fn promises(
    before: Answers,
    after: Answers,
    replica: ReplicaId,
    store: StoreInstanceId,
) -> bool {
    &&& after.config == before.config
    &&& after.own_store == before.own_store
    &&& after.own == before.own
    &&& if before.config@.voters.contains(replica) && (before.stores@.contains_key(replica)
        ==> before.stores@[replica] == store) {
        &&& after.promised@ == before.promised@.insert(replica)
        &&& after.stores@ == before.stores@.insert(replica, store)
        &&& kept_from(before.assembler, after.assembler, replica, store)
    } else {
        &&& after.promised@ == before.promised@
        &&& after.stores@ == before.stores@
        &&& after.assembler == before.assembler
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
        &&& forall|r: ReplicaId| #[trigger]
            self.stores@.contains_key(r) ==> self.sent_from(r, self.stores@[r])
        &&& self.own matches Some(own) ==> own.replica == self.leader() && self.promised@.contains(
            self.leader(),
        )
        &&& !self.assembler.transfers().contains_key(self.leader())
        &&& !self.assembler.beyond().contains_key(self.leader())
    }

    /// Whatever is held of `replica`, its pages or that it is past the bound,
    /// came from `store`.
    pub(super) open spec fn sent_from(self, replica: ReplicaId, store: StoreInstanceId) -> bool {
        &&& self.assembler.transfers().contains_key(replica)
            ==> self.assembler.transfers()[replica].store == store
        &&& self.assembler.beyond().contains_key(replica) ==> self.assembler.beyond_from()[replica]
            == store
    }

    /// `replica` promised, and announced a report past the bound from the
    /// store that it promised from.
    pub(super) open spec fn is_past(self, replica: ReplicaId) -> bool {
        &&& self.promised@.contains(replica)
        &&& self.stores@.contains_key(replica)
        &&& self.assembler.beyond().contains_key(replica)
        &&& self.assembler.beyond_from()[replica] == self.stores@[replica]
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
                report.replica == r && #[trigger] self.assembler.assembled_as(digest, report, false)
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

    // ---- What is selected ----
    /// `reports` are of different voters that promised, the candidate's own
    /// among them if it has one: what `reads` says of the reports read, and
    /// what stays so of them.
    pub(super) open spec fn may_have_read(self, reports: Seq<RecoveryReport>) -> bool {
        &&& of_different_voters(reports)
        &&& forall|k: int|
            0 <= k < reports.len() ==> self.promised@.contains((#[trigger] reports[k]).replica)
    }

    /// Every voter gave one of `reports`, or announced a report past the bound.
    pub(super) open spec fn everyone_answered(self, reports: Seq<RecoveryReport>) -> bool {
        forall|v: ReplicaId| #[trigger]
            self.config@.voters.contains(v) ==> reported(reports, v) || self.is_past(v)
    }

    #[verifier::prophetic]
    pub(super) open spec fn selects<D: CandidateDecisions>(
        self,
        who: &D,
        terms: Terms,
        reports: Seq<RecoveryReport>,
        picked: Picked,
        passed: bool,
    ) -> bool {
        &&& picks(
            who,
            self.config@,
            terms,
            self.everyone_answered(reports),
            reports,
            picked,
            passed,
        )
        &&& passed <==> terms.waited_out || passed && self.everyone_answered(reports) && is_ruled(
            terms.rules,
        )
        &&& picked matches Picked::Selected(decision, from) ==> {
            &&& forall|v: ReplicaId| #[trigger]
                decision.counted@.contains_key(v) <==> reported(from@, v) && self.store_named(
                    v,
                ) is Some
            &&& forall|v: ReplicaId| #[trigger]
                decision.counted@.contains_key(v) ==> Some(decision.counted@[v])
                    == self.store_named(v)
        }
    }

    /// As many answers as voters are every voter's.
    pub(super) proof fn lemma_answered(
        self,
        reports: Seq<RecoveryReport>,
        past: Seq<(ReplicaId, u32)>,
    )
        requires
            self.inv(),
            self.may_have_read(reports),
            self.refuses(reports, past),
        ensures
            reports.len() + past.len() >= self.config@.voters.len() <==> self.everyone_answered(
                reports,
            ),
            reports.len() + past.len() <= self.config@.voters.len(),
            self.config@.voters.len() >= majority_of(self.config@.voters),
    {
        let voters = self.config@.voters;
        let named = Seq::new(
            reports.len() + past.len(),
            |k: int|
                if k < reports.len() {
                    reports[k].replica
                } else {
                    past[k - reports.len()].0
                },
        );
        assert forall|j: int, k: int| 0 <= j < k < named.len() implies named[j] != named[k] by {
            if k < reports.len() {
                assert(reports[j].replica != reports[k].replica);
            } else if j < reports.len() {
                let p = past[k - reports.len()];
                assert(!reported(reports, p.0));
                assert(reports[j].replica != p.0);
            } else {
                assert(past[j - reports.len()].0 != past[k - reports.len()].0);
            }
        }
        assert(named.no_duplicates());
        named.unique_seq_to_set();
        assert forall|v: ReplicaId| #[trigger] named.to_set().contains(v) implies voters.contains(
            v,
        ) by {
            let k = choose|k: int| 0 <= k < named.len() && named[k] == v;
            if k < reports.len() {
                assert(self.promised@.contains(reports[k].replica));
            } else {
                assert(self.promised@.contains(past[k - reports.len()].0));
            }
        }
        assert forall|v: ReplicaId| #[trigger]
            named.to_set().contains(v) <==> reported(reports, v) || self.promised@.contains(v)
                && self.assembler.beyond().contains_key(v) by {
            if named.to_set().contains(v) {
                let k = choose|k: int| 0 <= k < named.len() && named[k] == v;
                if k < reports.len() {
                    assert(reports[k].replica == v);
                } else {
                    assert(past[k - reports.len()].0 == v);
                }
            }
            if reported(reports, v) {
                let k = choose|k: int|
                    0 <= k < reports.len() && (#[trigger] reports[k]).replica == v;
                assert(named[k] == v);
            } else if self.promised@.contains(v) && self.assembler.beyond().contains_key(v) {
                let k = choose|k: int| 0 <= k < past.len() && (#[trigger] past[k]).0 == v;
                assert(named[k + reports.len()] == v);
            }
        }
        vstd::set_lib::lemma_len_subset(named.to_set(), voters);
        if named.len() >= voters.len() {
            vstd::set_lib::lemma_subset_equality(named.to_set(), voters);
        }
        if self.everyone_answered(reports) {
            assert forall|v: ReplicaId| #[trigger]
                voters.contains(v) implies named.to_set().contains(v) by {}
            vstd::set_lib::lemma_len_subset(voters, named.to_set());
        }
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
            report.replica == r && #[trigger] self.assembler.assembled_as(
                digest,
                report,
                false,
            ) by {
            if exists|k: int| 0 <= k < all.len() && (#[trigger] all[k]).replica == r {
                let k = choose|k: int| 0 <= k < all.len() && (#[trigger] all[k]).replica == r;
                assert(others.contains(all[k]));
                let j = choose|j: int| 0 <= j < others.len() && others[j] == all[k];
                assert(out[j].replica == r);
            }
        }
    }
}

// ---- What a selection is made from ----
pub open spec fn fits(limit: usize) -> spec_fn(RecoveryReport) -> bool {
    |r: RecoveryReport| r.entries@.len() <= limit
}

/// task-d121's rule applies.
pub open spec fn is_ruled(rules: SelectionRules) -> bool {
    rules.decide_nothing && rules.leave_out_unheld
}

/// `error` names a report of `reports` past `limit`, of `of` if that is one.
pub open spec fn is_oversize(
    error: RecoveryError,
    reports: Seq<RecoveryReport>,
    limit: usize,
    of: Option<ReplicaId>,
) -> bool {
    match error {
        RecoveryError::ReportTooLarge { replica, entries, limit: most } => {
            &&& most == limit
            &&& of is Some ==> replica == of->0
            &&& entries > limit
            &&& exists|i: int|
                0 <= i < reports.len() && (#[trigger] reports[i]).replica == replica
                    && reports[i].entries@.len() == entries
        },
        _ => false,
    }
}

/// `leader`'s own report is past `limit`.
pub open spec fn own_oversize(
    reports: Seq<RecoveryReport>,
    leader: ReplicaId,
    limit: usize,
) -> bool {
    exists|i: int|
        0 <= i < reports.len() && (#[trigger] reports[i]).replica == leader
            && reports[i].entries@.len() > limit
}

/// The reports there were before those `aside` were set aside, the last first.
pub open spec fn put_back(held: Seq<RecoveryReport>, aside: Seq<(usize, RecoveryReport)>) -> Seq<
    RecoveryReport,
>
    decreases aside.len(),
{
    if aside.len() == 0 {
        held
    } else {
        put_back(held.insert(aside.last().0 as int, aside.last().1), aside.drop_last())
    }
}

pub open spec fn were_at(held: Seq<RecoveryReport>, aside: Seq<(usize, RecoveryReport)>) -> bool
    decreases aside.len(),
{
    aside.len() > 0 ==> {
        &&& aside.last().0 <= held.len()
        &&& were_at(held.insert(aside.last().0 as int, aside.last().1), aside.drop_last())
    }
}

/// None of `aside` is `leader`'s.
pub open spec fn none_of(aside: Seq<(usize, RecoveryReport)>, leader: ReplicaId) -> bool {
    forall|k: int| 0 <= k < aside.len() ==> (#[trigger] aside[k]).1.replica != leader
}

/// What `picked` says of the reports `given`, `everyone` having answered or
/// not, once the wait for the others has `passed` or not.
#[verifier::prophetic]
pub(super) open spec fn picks<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    terms: Terms,
    everyone: bool,
    given: Seq<RecoveryReport>,
    picked: Picked,
    passed: bool,
) -> bool {
    let leader = policy.ballot.leader;
    let all = given.filter(fits(terms.limit));
    &&& !reported(given, leader) ==> picked is NotYet
    &&& own_oversize(given, leader, terms.limit) ==> picked is Refused
    &&& reported(given, leader) && !own_oversize(given, leader, terms.limit) && all.len()
        < majority_of(policy.voters) ==> {
        if everyone {
            picked is Refused
        } else {
            picked is NotYet
        }
    }
    &&& match picked {
        Picked::Selected(decision, from) => {
            &&& selected(who, policy, from@, decision)
            &&& forall|k: int| 0 <= k < from@.len() ==> all.contains(#[trigger] from@[k])
            &&& reported(from@, leader)
            &&& decides_no_nothing(who, policy, from@, decision) || is_ruled(terms.rules) && passed
                && from@ == all
        },
        Picked::Unread(commands) => commands@.len() > 0 && all_unread(who, commands@),
        Picked::Waits(_) => is_ruled(terms.rules) && !passed && !everyone,
        Picked::NotYet => !everyone,
        Picked::Refused(error) => error is HalfInitialized ==> everyone,
    }
}

/// Which stores are counted is no part of what is selected.
pub proof fn lemma_counted<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    before: SyncDecision,
    after: SyncDecision,
)
    requires
        selected(who, policy, reports, before),
        after == (SyncDecision { counted: after.counted, ..before }),
    ensures
        selected(who, policy, reports, after),
        decides_no_nothing(who, policy, reports, before) ==> decides_no_nothing(
            who,
            policy,
            reports,
            after,
        ),
{
    let (carried, rule, entries) = choose|carried: Entries, rule: FastRule<'_>, entries: Entries|
        selects(who, policy, reports, carried, rule, entries, before);
    assert(selects(who, policy, reports, carried, rule, entries, after));
    if decides_no_nothing(who, policy, reports, before) {
        let (carried, rule) = choose|carried: Entries, rule: FastRule<'_>| #[trigger]
            selects(who, policy, reports, carried, rule, before.entries@, before);
        assert(selects(who, policy, reports, carried, rule, after.entries@, after));
    }
}

pub proof fn lemma_all_fit(given: Seq<RecoveryReport>, limit: usize)
    requires
        forall|i: int| 0 <= i < given.len() ==> (#[trigger] given[i]).entries@.len() <= limit,
    ensures
        given.filter(fits(limit)) == given,
    decreases given.len(),
{
    reveal(Seq::filter);
    if given.len() > 0 {
        assert forall|i: int| 0 <= i < given.len() - 1 implies (
        #[trigger] given.drop_last()[i]).entries@.len() <= limit by {
            assert(given.drop_last()[i] == given[i]);
        }
        lemma_all_fit(given.drop_last(), limit);
        assert(given.last() == given[given.len() - 1]);
        assert(given.drop_last().push(given.last()) =~= given);
    } else {
        assert(given =~= Seq::empty());
    }
}

/// Setting the report at `at` aside changes nothing of what there was.
pub proof fn lemma_set_aside(
    held: Seq<RecoveryReport>,
    aside: Seq<(usize, RecoveryReport)>,
    at: usize,
    leader: ReplicaId,
)
    requires
        at < held.len(),
        were_at(held, aside),
        none_of(aside, leader),
        held[at as int].replica != leader,
    ensures
        ({
            let after = aside.push((at, held[at as int]));
            &&& were_at(held.remove(at as int), after)
            &&& put_back(held.remove(at as int), after) == put_back(held, aside)
            &&& none_of(after, leader)
        }),
{
    let after = aside.push((at, held[at as int]));
    assert(after.drop_last() =~= aside);
    assert(held.remove(at as int).insert(at as int, held[at as int]) =~= held);
}

/// What is held was there, and what was there of `leader` is held.
pub proof fn lemma_kept(
    held: Seq<RecoveryReport>,
    aside: Seq<(usize, RecoveryReport)>,
    leader: ReplicaId,
)
    requires
        were_at(held, aside),
        none_of(aside, leader),
    ensures
        put_back(held, aside).len() == held.len() + aside.len(),
        forall|k: int| 0 <= k < held.len() ==> put_back(held, aside).contains(#[trigger] held[k]),
        forall|r: RecoveryReport| #[trigger]
            put_back(held, aside).contains(r) && r.replica == leader ==> held.contains(r),
    decreases aside.len(),
{
    if aside.len() > 0 {
        let (at, report) = aside.last();
        let more = held.insert(at as int, report);
        assert(aside[aside.len() - 1].1.replica != leader);
        assert forall|k: int| 0 <= k < aside.drop_last().len() implies (
        #[trigger] aside.drop_last()[k]).1.replica != leader by {
            assert(aside.drop_last()[k] == aside[k]);
        }
        lemma_kept(more, aside.drop_last(), leader);
        assert forall|k: int| 0 <= k < held.len() implies put_back(held, aside).contains(
            #[trigger] held[k],
        ) by {
            if k < at {
                assert(more[k] == held[k]);
            } else {
                assert(more[k + 1] == held[k]);
            }
        }
        assert forall|r: RecoveryReport| #[trigger]
            put_back(held, aside).contains(r) && r.replica == leader implies held.contains(r) by {
            let k = choose|k: int| 0 <= k < more.len() && more[k] == r;
            if k < at {
                assert(held[k] == r);
            } else {
                assert(held[k - 1] == r);
            }
        }
    }
}

// ---- One decision per ballot ----
impl Choice {
    /// The decision is submitted for binding, or was bound before a crash.
    pub(super) open spec fn is_settled(self) -> bool {
        self.bound is Some || self.durable
    }

    pub(super) open spec fn inv(self) -> bool {
        &&& self.is_settled() ==> self.decision is Some && self.report_wait is None
        &&& self.published ==> self.durable
    }

    /// What may become of a choice: once settled the decision stays, it is
    /// durable only once the barrier it was submitted under is, and it is
    /// published only once it is durable. The wait for the other voters ends
    /// once.
    pub(super) open spec fn leads_to(self, after: Choice) -> bool {
        &&& self.is_settled() ==> after.decision == self.decision
        &&& self.bound is Some ==> after.bound == self.bound
        &&& self.durable ==> after.durable
        &&& after.durable && !self.durable ==> self.bound is Some
        &&& self.published ==> after.published
        &&& after.published && !self.published ==> self.durable
        &&& self.report_wait_over ==> after.report_wait_over
        &&& self.waited ==> after.waited
    }

    /// Nothing but what is counted of the supply may differ.
    pub(super) open spec fn same_but_supply(self, before: Choice) -> bool {
        self == Choice {
            supply_moved: self.supply_moved,
            supply_moves: self.supply_moves,
            ..before
        }
    }
}

/// One more than `n`, or the most a count holds.
pub(super) open spec fn one_more(n: u64) -> u64 {
    if n < u64::MAX {
        (n + 1) as u64
    } else {
        u64::MAX
    }
}

/// Nothing is decided, and nothing waited for.
pub(super) open spec fn undecided() -> Choice {
    Choice {
        decision: None,
        bound: None,
        durable: false,
        published: false,
        awaited: None,
        report_wait: None,
        report_wait_over: false,
        waited: false,
        supply_moved: false,
        supply_moves: 0,
    }
}

/// Every step of `run` is one of a choice's.
pub(super) open spec fn is_run(run: Seq<Choice>) -> bool {
    &&& forall|i: int| 0 <= i < run.len() ==> (#[trigger] run[i]).inv()
    &&& forall|i: int, j: int|
        0 <= i && j == i + 1 && j < run.len() ==> (#[trigger] run[i]).leads_to(#[trigger] run[j])
}

/// A candidate decides once: what it submits for binding is what it holds at
/// every later time, and what it publishes.
pub(super) proof fn theorem_one_decision(run: Seq<Choice>, i: int, j: int)
    requires
        is_run(run),
        0 <= i <= j < run.len(),
        run[i].is_settled(),
    ensures
        run[j].is_settled(),
        run[j].decision == run[i].decision,
    decreases j - i,
{
    if i < j {
        theorem_one_decision(run, i, j - 1);
        assert(run[j - 1].leads_to(run[j]));
    }
}

/// Of a decision published by a choice that began with none, there was a time
/// before when it was submitted for binding, and one between when that was
/// durable.
pub(super) proof fn theorem_published_after_it_is_durable(run: Seq<Choice>, j: int) -> (at: (
    int,
    int,
))
    requires
        is_run(run),
        0 <= j < run.len(),
        !run[0].is_settled(),
        run[j].published,
    ensures
        0 < at.0 < at.1 < j,
        run[at.0].bound is Some && !run[at.0].durable,
        run[at.1].durable && !run[at.1].published,
        run[at.0].decision == run[j].decision,
        run[at.1].decision == run[j].decision,
    decreases j,
{
    assert(run[0].inv());
    assert(run[j - 1].leads_to(run[j]));
    if run[j - 1].published {
        let at = theorem_published_after_it_is_durable(run, j - 1);
        theorem_one_decision(run, at.0, j);
        theorem_one_decision(run, at.1, j);
        at
    } else {
        let bound = lemma_durable_after_it_is_bound(run, j - 1);
        theorem_one_decision(run, bound, j);
        theorem_one_decision(run, j - 1, j);
        (bound, j - 1)
    }
}

pub(super) proof fn lemma_durable_after_it_is_bound(run: Seq<Choice>, j: int) -> (at: int)
    requires
        is_run(run),
        0 <= j < run.len(),
        !run[0].is_settled(),
        run[j].durable,
    ensures
        0 < at < j,
        run[at].bound is Some && !run[at].durable,
    decreases j,
{
    assert(run[j - 1].leads_to(run[j]));
    if run[j - 1].durable {
        lemma_durable_after_it_is_bound(run, j - 1)
    } else {
        j - 1
    }
}

/// Whether a command that ran so ran as `entry` has it.
pub open spec fn ran_as(ran: Ran, entry: SyncEntry) -> bool {
    &&& ran.0@.to_set() == entry.deps@.to_set()
    &&& entry.admission matches Some(named) ==> ran.1 == named
}

/// `answer` is what `executed` said of `command`, and `says` whether that
/// commits `entry`: the candidate executed the command, and as the entry has
/// it.
#[verifier::prophetic]
pub open spec fn says_so<E: Fn(&CommandId) -> Option<Ran>>(
    executed: E,
    command: CommandId,
    entry: SyncEntry,
    answer: Option<Ran>,
    says: bool,
) -> bool {
    &&& executed.ensures((&command,), answer)
    &&& says == match answer {
        Some(ran) => ran_as(ran, entry),
        None => false,
    }
}

/// Whether `entry` is to be committed is `yes`.
#[verifier::prophetic]
pub open spec fn is_chosen<E: Fn(&CommandId) -> Option<Ran>>(
    executed: E,
    command: CommandId,
    entry: SyncEntry,
    yes: bool,
) -> bool {
    if rank(entry.phase) < rank(Phase::Commit) {
        exists|answer: Option<Ran>| #[trigger] says_so(executed, command, entry, answer, yes)
    } else {
        !yes
    }
}

/// `commit` names those of `listed` to be committed.
#[verifier::prophetic]
pub open spec fn chosen<E: Fn(&CommandId) -> Option<Ran>>(
    executed: E,
    listed: Seq<(&CommandId, &SyncEntry)>,
    commit: Seq<CommandId>,
) -> bool {
    &&& forall|i: int|
        0 <= i < listed.len() ==> is_chosen(
            executed,
            *(#[trigger] listed[i]).0,
            *listed[i].1,
            commit.contains(*listed[i].0),
        )
    &&& forall|c: CommandId| #[trigger]
        commit.contains(c) ==> exists|i: int|
            0 <= i < listed.len() && *(#[trigger] listed[i]).0 == c
}

/// `after` is `before` with the entries that `commit` names at COMMIT.
pub open spec fn raised(
    before: Map<CommandId, SyncEntry>,
    commit: Seq<CommandId>,
    after: Map<CommandId, SyncEntry>,
) -> bool {
    &&& after.dom() == before.dom()
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) ==> after[c] == if commit.contains(c) {
            SyncEntry { phase: Phase::Commit, ..before[c] }
        } else {
            before[c]
        }
}

/// `after` is `before` with every entry below COMMIT that the candidate
/// executed as the entry has it at COMMIT.
#[verifier::prophetic]
pub open spec fn commits_executed<E: Fn(&CommandId) -> Option<Ran>>(
    executed: E,
    before: SyncDecision,
    after: SyncDecision,
) -> bool {
    &&& after == SyncDecision { entries: after.entries, ..before }
    &&& after.entries@.dom() == before.entries@.dom()
    &&& forall|c: CommandId| #[trigger]
        after.entries@.contains_key(c) ==> {
            ||| after.entries@[c] == before.entries@[c] && is_chosen(
                executed,
                c,
                before.entries@[c],
                false,
            )
            ||| after.entries@[c] == SyncEntry { phase: Phase::Commit, ..before.entries@[c] }
                && is_chosen(executed, c, before.entries@[c], true)
        }
}

/// Each entry is listed once, and each listed is one.
pub proof fn lemma_listed(entries: Map<CommandId, SyncEntry>, all: Seq<(&CommandId, &SyncEntry)>)
    requires
        listing(entries, all),
    ensures
        forall|i: int|
            0 <= i < all.len() ==> entries.contains_key(*(#[trigger] all[i]).0)
                && entries[*all[i].0] == *all[i].1,
        forall|i: int, j: int|
            0 <= i < j < all.len() ==> *(#[trigger] all[i]).0 != *(#[trigger] all[j]).0,
        forall|c: CommandId| #[trigger]
            entries.contains_key(c) ==> exists|i: int|
                0 <= i < all.len() && *(#[trigger] all[i]).0 == c,
{
    let order = crate::recovery::proof::names(all);
    crate::recovery::proof::lemma_increasing(order);
    assert forall|i: int| 0 <= i < all.len() implies entries.contains_key(
        *(#[trigger] all[i]).0,
    ) by {
        assert(order[i] == *all[i].0);
        assert(order.to_set().contains(order[i]));
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies *(#[trigger] all[i]).0 != *(
    #[trigger] all[j]).0 by {
        assert(order[i] == *all[i].0 && order[j] == *all[j].0);
    }
    assert forall|c: CommandId| #[trigger] entries.contains_key(c) implies exists|i: int|
        0 <= i < all.len() && *(#[trigger] all[i]).0 == c by {
        assert(order.to_set().contains(c));
        let i = choose|i: int| 0 <= i < order.len() && order[i] == c;
        assert(*all[i].0 == c);
    }
}

pub proof fn lemma_chosen_next<E: Fn(&CommandId) -> Option<Ran>>(
    executed: E,
    entries: Map<CommandId, SyncEntry>,
    all: Seq<(&CommandId, &SyncEntry)>,
    i: int,
    before: Seq<CommandId>,
    after: Seq<CommandId>,
)
    requires
        listing(entries, all),
        0 <= i < all.len(),
        chosen(executed, all.take(i), before),
        after == before && is_chosen(executed, *all[i].0, *all[i].1, false) || after == before.push(
            *all[i].0,
        ) && is_chosen(executed, *all[i].0, *all[i].1, true),
    ensures
        chosen(executed, all.take(i + 1), after),
{
    let (was, now) = (all.take(i), all.take(i + 1));
    lemma_listed(entries, all);
    lemma_pushed(before, *all[i].0);
    assert(!before.contains(*all[i].0)) by {
        if before.contains(*all[i].0) {
            let k = choose|k: int| 0 <= k < was.len() && *(#[trigger] was[k]).0 == *all[i].0;
            assert(all[k] == was[k]);
        }
    }
    assert forall|k: int| 0 <= k < now.len() implies is_chosen(
        executed,
        *(#[trigger] now[k]).0,
        *now[k].1,
        after.contains(*now[k].0),
    ) by {
        assert(now[k] == all[k]);
        if k < i {
            assert(was[k] == all[k]);
        }
    }
    assert forall|c: CommandId| #[trigger] after.contains(c) implies exists|k: int|
        0 <= k < now.len() && *(#[trigger] now[k]).0 == c by {
        if before.contains(c) {
            let k = choose|k: int| 0 <= k < was.len() && *(#[trigger] was[k]).0 == c;
            assert(now[k] == was[k]);
        } else {
            assert(now[i] == all[i]);
        }
    }
}

pub proof fn lemma_raised_next<E: Fn(&CommandId) -> Option<Ran>>(
    executed: E,
    first: Map<CommandId, SyncEntry>,
    all: Seq<(&CommandId, &SyncEntry)>,
    commit: Seq<CommandId>,
    i: int,
    before: Map<CommandId, SyncEntry>,
    after: Map<CommandId, SyncEntry>,
)
    requires
        listing(first, all),
        chosen(executed, all, commit),
        0 <= i < commit.len(),
        raised(first, commit.take(i), before),
        before.contains_key(commit[i]) ==> after == before.insert(
            commit[i],
            SyncEntry { phase: Phase::Commit, ..before[commit[i]] },
        ),
    ensures
        raised(first, commit.take(i + 1), after),
{
    let c = commit[i];
    lemma_take_contains(commit, i);
    lemma_listed(first, all);
    assert(commit.contains(c));
    let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == c;
    assert(first.contains_key(c));
    assert(after.dom() =~= first.dom());
}

pub proof fn lemma_commits<E: Fn(&CommandId) -> Option<Ran>>(
    executed: E,
    before: SyncDecision,
    all: Seq<(&CommandId, &SyncEntry)>,
    commit: Seq<CommandId>,
    after: SyncDecision,
)
    requires
        listing(before.entries@, all),
        chosen(executed, all, commit),
        raised(before.entries@, commit, after.entries@),
        after == (SyncDecision { entries: after.entries, ..before }),
    ensures
        commits_executed(executed, before, after),
{
    lemma_listed(before.entries@, all);
    assert forall|c: CommandId| #[trigger] after.entries@.contains_key(c) implies {
        ||| after.entries@[c] == before.entries@[c] && is_chosen(
            executed,
            c,
            before.entries@[c],
            false,
        )
        ||| after.entries@[c] == SyncEntry { phase: Phase::Commit, ..before.entries@[c] }
            && is_chosen(executed, c, before.entries@[c], true)
    } by {
        assert(before.entries@.contains_key(c));
        let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == c;
        assert(is_chosen(executed, *all[k].0, *all[k].1, commit.contains(*all[k].0)));
    }
}

pub proof fn lemma_unref_distinct(all: Seq<&ReplicaId>)
    requires
        all.no_duplicates(),
    ensures
        all.unref().no_duplicates(),
{
    assert forall|i: int, j: int|
        0 <= i < all.len() && 0 <= j < all.len() && i != j implies all.unref()[i]
        != all.unref()[j] by {
        assert(all[i] != all[j]);
    }
}

pub proof fn lemma_pushed<T>(all: Seq<T>, next: T)
    ensures
        forall|t: T| #[trigger] all.push(next).contains(t) <==> all.contains(t) || t == next,
{
    assert forall|t: T| #[trigger] all.push(next).contains(t) <==> all.contains(t) || t == next by {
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
        forall|t: T| #[trigger]
            all.take(i + 1).contains(t) <==> all.take(i).contains(t) || t == all[i],
{
    assert(all.take(i + 1) =~= all.take(i).push(all[i]));
    assert forall|t: T| #[trigger]
        all.take(i + 1).contains(t) <==> all.take(i).contains(t) || t == all[i] by {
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
    assert forall|r: ReplicaId|
        after.contains(r) == #[trigger] before.insert(all[i]).contains(r) by {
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

pub proof fn lemma_filter_different(all: Seq<RecoveryReport>, of: spec_fn(RecoveryReport) -> bool)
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

/// What a candidate commits before it binds is what the link to the model asks
/// of it, if `executed` answers for no command but those it executed.
pub proof fn lemma_commits_what_ran<E: Fn(&CommandId) -> Option<Ran>>(
    n: Names,
    r: Reading,
    executed: E,
    before: SyncDecision,
    after: SyncDecision,
)
    requires
        commits_executed(executed, before, after),
        forall|c: CommandId, ran: Ran| #[trigger]
            executed.ensures((&c,), Some(ran)) ==> runs(r.who.exec, (n.command)(c)),
    ensures
        commits_what_ran(n, r, before, after),
{
    assert forall|c: CommandId| #[trigger]
        after.entries@.contains_key(c) && after.entries@[c] != before.entries@[c] implies runs(
        r.who.exec,
        (n.command)(c),
    ) by {
        let entry = before.entries@[c];
        assert(is_chosen(executed, c, entry, true));
        let answer = choose|answer: Option<Ran>| #[trigger]
            says_so(executed, c, entry, answer, true);
        assert(executed.ensures((&c,), Some(answer->Some_0)));
    }
}

} // verus!
