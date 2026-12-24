//! What the voters answered a candidate: their promises, the stores those
//! came from, and their reports (task-26, task-d121).
//!
//! A report counts only if its voter promised, and only from the store that
//! promise came from.
#![expect(clippy::collapsible_if, reason = "Verus reads no let chain")]
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::effect::PeerId;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ReplicaId, ReplicaIncarnation, StoreInstanceId};

use super::picking::{Picked, Terms, pick};
#[cfg(verus_keep_ghost)]
use super::proof::*;
use crate::quorum::BallotConfiguration;
use crate::recovery::{CandidateDecisions, Checks, CountedStore, RecoveryReport};
use crate::summary::pages::copy_entries;
use crate::summary::{MAX_PAGE_ASK, PageError, ReportAssembler, ReportPage};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// The promises and reports of one ballot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub(super) struct Answers {
    /// The new ballot's configuration.
    pub(super) config: BallotConfiguration,
    /// The voters that promised, the candidate among them once it has.
    pub(super) promised: BTreeSet<ReplicaId>,
    /// The store each promise came from (task-d121): a voter's report
    /// counts only from that store.
    pub(super) stores: BTreeMap<ReplicaId, StoreInstanceId>,
    /// The incarnation each of those promises came from, where the
    /// transport named it: what the Sync's counted stores are keyed by
    /// at the voters that install it (task-d121).
    pub(super) incarnations: BTreeMap<ReplicaId, ReplicaIncarnation>,
    /// The candidate's own store, counted with its own report.
    pub(super) own_store: Option<CountedStore>,
    /// The candidate's own report.
    pub(super) own: Option<RecoveryReport>,
    /// The pages of the others' reports.
    pub(super) assembler: ReportAssembler,
}

/// A report that says what `report` does.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures same_report(*report, r)))]
fn copy_of(report: &RecoveryReport) -> RecoveryReport {
    let mut entries = Vec::with_capacity(report.entries.len());
    copy_entries(&report.entries, 0, report.entries.len(), &mut entries);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entries@.skip(0) =~= entries@);
        assert(report.entries@.subrange(0, report.entries@.len() as int) =~= report.entries@);
    }
    RecoveryReport {
        replica: report.replica,
        ballot: report.ballot,
        committed_ballot: report.committed_ballot,
        entries,
    }
}

/// Whether one of `reports` is `replica`'s.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r == reported(reports@, replica),
))]
fn is_reported(reports: &[RecoveryReport], replica: ReplicaId) -> bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            forall|i: int| 0 <= i < iter.index() ==> (#[trigger] reports@[i]).replica != replica,
    ))]
    for report in reports {
        if report.replica == replica {
            return true;
        }
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Answers {
    /// No answer yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r.config@ == config@,
            r.promised@ == Set::<ReplicaId>::empty(),
            r.stores@ == Map::<ReplicaId, StoreInstanceId>::empty(),
            r.incarnations@ == Map::<ReplicaId, ReplicaIncarnation>::empty(),
            r.own_store is None,
            r.own is None,
            r.assembler.transfers() == Map::<ReplicaId, Transfer>::empty(),
            r.assembler.beyond() == Map::<ReplicaId, u32>::empty(),
            r.assembler.beyond_from() == Map::<ReplicaId, StoreInstanceId>::empty(),
    ))]
    pub(super) const fn new(config: BallotConfiguration) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            config.lemma_valid();
        }
        let ballot = config.ballot();
        Answers {
            config,
            promised: BTreeSet::new(),
            stores: BTreeMap::new(),
            incarnations: BTreeMap::new(),
            own_store: None,
            own: None,
            assembler: ReportAssembler::new(ballot),
        }
    }

    /// Hold no report larger than `limit` entries, and a page more. The
    /// pages that came under another bound are dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            old(self).inv() ==> final(self).inv(),
            same_promises(*old(self), *final(self)),
            final(self).assembler.most_pages() == admitted_pages(limit as int),
            if final(self).assembler.most_pages() == old(self).assembler.most_pages() {
                final(self).assembler == old(self).assembler
            } else {
                &&& final(self).assembler.transfers() == Map::<ReplicaId, Transfer>::empty()
                &&& final(self).assembler.beyond() == Map::<ReplicaId, u32>::empty()
            },
    ))]
    pub(super) fn bound_entries(&mut self, limit: usize) {
        self.assembler.bound_entries(limit);
    }

    /// A voter promised from the store `store`. A second promise of the
    /// same voter from another store changes nothing: the first one's
    /// store is the one its report must come from (task-d121). What came
    /// from another before the promise is dropped, to be asked for again.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            promises(*old(self), *final(self), replica, store),
            final(self).incarnations == old(self).incarnations,
    ))]
    pub(super) fn promise(&mut self, replica: ReplicaId, store: StoreInstanceId) {
        if !self.config.is_voter(&replica) {
            return;
        }
        if let Some(known) = self.stores.get(&replica) {
            if *known != store {
                return;
            }
        }
        self.promised.insert(replica);
        self.stores.insert(replica, store);
        self.assembler.keep_from(&replica, &store);
    }

    /// A voter promised as `peer`: [`Answers::promise`], keeping the
    /// incarnation for the Sync's counted stores (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            promises(*old(self), *final(self), peer.replica, store),
            names_incarnation(*old(self), *final(self), peer, store),
    ))]
    pub(super) fn promise_from(&mut self, peer: PeerId, store: StoreInstanceId) {
        self.promise(peer.replica, store);
        let from_it = match self.stores.get(&peer.replica) {
            Some(known) => *known == store,
            None => false,
        };
        if from_it && !self.incarnations.contains_key(&peer.replica) {
            self.incarnations.insert(peer.replica, peer.incarnation);
        }
    }

    /// The candidate's own store and incarnation, counted with its own
    /// report in the Sync (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            *final(self) == (Answers { own_store: Some(own), ..*old(self) }),
    ))]
    pub(super) const fn own_store(&mut self, own: CountedStore) {
        self.own_store = Some(own);
    }

    /// The candidate's own report (its promise to itself).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            report.replica == old(self).config@.ballot.leader,
        ensures
            final(self).inv(),
            final(self).own == Some(report),
            final(self).promised@ == old(self).promised@.insert(report.replica),
            same_but_own(*old(self), *final(self)),
    ))]
    pub(super) fn own_report(&mut self, report: RecoveryReport) {
        self.promised.insert(report.replica);
        self.own = Some(report);
    }

    /// Take a report page from a voter. The candidate's own report comes
    /// in no page, and a page from another store than the voter's promise
    /// names another report (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            verifies.requires((&page,)),
        ensures
            final(self).inv(),
            same_promises(*old(self), *final(self)),
            r is Ok ==> {
                &&& verifies.ensures((&page,), true)
                &&& old(self).may_send(page.replica, page.store)
                &&& old(self).assembler.takes(page)
                &&& holds_one_more(
                    old(self).assembler.transfers(), final(self).assembler.transfers(), page)
            },
            r is Err ==> same_transfers(
                old(self).assembler.transfers(), final(self).assembler.transfers()),
            r matches Err(e) && !(e is PastBound) && old(self).may_send(page.replica, page.store)
                ==> !old(self).assembler.takes(page) || verifies.ensures((&page,), false),
            r == Err::<(), _>(PageError::PastBound) ==> verifies.ensures((&page,), true)
                && old(self).may_send(page.replica, page.store)
                && page.total > old(self).assembler.most_pages(),
            final(self).assembler.most_pages() == old(self).assembler.most_pages(),
            final(self).assembler.beyond() == if r == Err::<(), _>(PageError::PastBound) {
                old(self).assembler.beyond().insert(page.replica, page.total)
            } else {
                old(self).assembler.beyond()
            },
            final(self).assembler.beyond_from() == if r == Err::<(), _>(PageError::PastBound) {
                old(self).assembler.beyond_from().insert(page.replica, page.store)
            } else {
                old(self).assembler.beyond_from()
            },
    ))]
    pub(super) fn page<V: Fn(&ReportPage) -> bool>(
        &mut self,
        page: ReportPage,
        verifies: V,
    ) -> Result<(), PageError> {
        if page.replica == self.config.leader() {
            return Err(PageError::Inconsistent);
        }
        if let Some(store) = self.stores.get(&page.replica) {
            if *store != page.store {
                return Err(PageError::Inconsistent);
            }
        }
        self.assembler.take(page, verifies)
    }

    /// The report pages to ask each promising voter for again (task-d28):
    /// those still missing from a report some page of which arrived, or
    /// an empty list -- the first pages -- for one of which none did. The
    /// candidate's own report is never asked for.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            self.asks_for(r@),
    ))]
    pub(super) fn missing_pages(&self) -> Vec<(ReplicaId, Vec<u32>)> {
        let me = self.config.leader();
        let past = self.assembler.past_bound();
        let mut asks: Vec<(ReplicaId, Vec<u32>)> = Vec::new();
        let listed = self.promised.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost asked = listed.remaining().unref();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                me == self.config@.ballot.leader,
                btree_map_inv(past),
                past@ == self.assembler.beyond(),
                iter.seq().unref() == asked,
                asked.to_set() == self.promised@,
                self.asks_of(asked.take(iter.index()), asks@),
        ))]
        for replica in listed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = asks@;
            }
            if *replica != me && !past.contains_key(replica) {
                match self.assembler.missing(replica) {
                    None => asks.push((*replica, Vec::new())),
                    Some(mut missing) => {
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            lemma_lacking(
                                self.assembler.transfers()[*replica], missing@);
                        }
                        if !missing.is_empty() {
                            #[cfg(verus_keep_ghost)]
                            proof_decl! {
                                let ghost all = missing@;
                            }
                            missing.truncate(MAX_PAGE_ASK);
                            #[cfg(verus_keep_ghost)]
                            proof! {
                                assert(missing@ =~= if all.len() <= MAX_PAGE_ASK {
                                    all
                                } else {
                                    all.take(MAX_PAGE_ASK as int)
                                });
                                assert(first_of(all, missing@));
                            }
                            asks.push((*replica, missing));
                        }
                    }
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(iter.seq().unref()[iter.index()] == *replica);
                self.lemma_asks_one(asked, iter.index(), before, asks@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_asks_all(asks@, asked);
        }
        asks
    }

    /// The voters to ask for their promise again (task-d82): every voter
    /// of the ballot whose promise has not arrived, the candidate
    /// excluded, once its own report is taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            forall|v: ReplicaId| #[trigger] r@.contains(v) <==> self.own is Some
                && self.config@.voters.contains(v) && v != self.config@.ballot.leader
                && !self.promised@.contains(v),
    ))]
    pub(super) fn unpromised(&self) -> Vec<ReplicaId> {
        let mut asks: Vec<ReplicaId> = Vec::new();
        if self.own.is_none() {
            return asks;
        }
        let me = self.config.leader();
        let voters = self.config.voters();
        let listed = voters.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost asked = listed.remaining().unref();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                btree_set_inv(&self.promised),
                me == self.config@.ballot.leader,
                iter.seq().unref() == asked,
                asked.to_set() == self.config@.voters,
                forall|v: ReplicaId| #[trigger] asks@.contains(v) <==>
                    asked.take(iter.index()).contains(v) && v != me
                        && !self.promised@.contains(v),
        ))]
        for voter in listed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = asks@;
            }
            if *voter != me && !self.promised.contains(voter) {
                asks.push(*voter);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                let all = iter.seq().unref();
                assert(all[iter.index()] == *voter);
                lemma_take_contains(all, iter.index());
                lemma_pushed(before, *voter);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(asked.take(asked.len() as int) =~= asked);
            assert forall|v: ReplicaId| asked.contains(v)
                == #[trigger] self.config@.voters.contains(v) by {
                assert(asked.to_set().contains(v) == asked.contains(v));
            }
        }
        asks
    }

    /// The promised voters whose report is complete or past the page
    /// bound, the candidate's own included: those that could have
    /// answered, before the reports are read.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == at_most(self.could_answer()),
    ))]
    pub(super) fn could_be_complete(&self) -> usize {
        let held = self.assembler.held_whole();
        let past = self.assembler.past_bound();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_none_of(|r: ReplicaId| self.whole(r));
            lemma_none_of(|r: ReplicaId| self.assembler.beyond().contains_key(r));
        }
        let mut whole: usize = 0;
        let mut beyond: usize = 0;
        let listed = self.promised.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost asked = listed.remaining().unref();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                btree_set_inv(&held),
                btree_map_inv(past),
                past@ == self.assembler.beyond(),
                forall|r: ReplicaId| #[trigger] held@.contains(r) <==> self.whole(r),
                iter.seq().no_duplicates(),
                iter.seq().unref() == asked,
                asked.to_set() == self.promised@,
                whole == at_most(asked.take(iter.index()).to_set()
                    .filter(|r: ReplicaId| self.whole(r)).len()),
                beyond == at_most(asked.take(iter.index()).to_set()
                    .filter(|r: ReplicaId| self.assembler.beyond().contains_key(r)).len()),
        ))]
        for replica in listed {
            #[cfg(verus_keep_ghost)]
            proof! {
                let all = iter.seq().unref();
                assert(all[iter.index()] == *replica);
                lemma_unref_distinct(iter.seq());
                lemma_one_more_of(all, iter.index(), |r: ReplicaId| self.whole(r));
                lemma_one_more_of(
                    all, iter.index(), |r: ReplicaId| self.assembler.beyond().contains_key(r));
            }
            if held.contains(replica) {
                whole = whole.saturating_add(1);
            }
            if past.contains_key(replica) {
                beyond = beyond.saturating_add(1);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(asked.take(asked.len() as int) =~= asked);
        }
        whole
            .saturating_add(beyond)
            .saturating_add(if self.own.is_some() { 1 } else { 0 })
    }

    /// The reports that count: the complete ones of the voters that
    /// promised, where `digest` of each is the one its pages claimed, and
    /// the candidate's own.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            forall|report: &RecoveryReport, store: &StoreInstanceId|
                #[trigger] digest.requires((report, store)),
        ensures
            self.reads(digest, r@),
    ))]
    pub(super) fn reports<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        &self,
        digest: D,
    ) -> Vec<RecoveryReport> {
        let assembled = self.assembler.assembled(digest);
        let mut out: Vec<RecoveryReport> = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = assembled@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(0) =~= Seq::empty());
            lemma_filter_none(|r: RecoveryReport| self.counts(r.replica));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq() == all,
                self.assembler.assembles(digest, all),
                self.keeps(all.take(iter.index()), out@),
        ))]
        for report in assembled {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all[iter.index()] == report);
                assert(self.assembler.assembled_as(digest, all[iter.index()], true));
                lemma_filter_next(
                    all, iter.index(), |r: RecoveryReport| self.counts(r.replica));
            }
            // Its pages came from the store it promised from.
            if self.stores.contains_key(&report.replica) {
                out.push(report);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost others = out@;
        }
        if let Some(own) = &self.own {
            out.push(copy_of(own));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(all.len() as int) =~= all);
            self.lemma_reads(digest, all, others, out@);
        }
        out
    }

    /// The voters that promised a report past the page bound, and gave none
    /// of `reports`: with how many pages each announced.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            self.refuses(reports@, r@),
    ))]
    pub(super) fn past_bound(&self, reports: &[RecoveryReport]) -> Vec<(ReplicaId, u32)> {
        let past = self.assembler.past_bound();
        let mut out: Vec<(ReplicaId, u32)> = Vec::new();
        let listed = self.promised.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost asked = listed.remaining().unref();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                btree_map_inv(past),
                past@ == self.assembler.beyond(),
                iter.seq().no_duplicates(),
                iter.seq().unref() == asked,
                asked.to_set() == self.promised@,
                self.refuses_of(asked.take(iter.index()), reports@, out@),
        ))]
        for replica in listed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = out@;
            }
            if let Some(pages) = past.get(replica) {
                if !is_reported(reports, *replica) {
                    out.push((*replica, *pages));
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(iter.seq().unref()[iter.index()] == *replica);
                lemma_unref_distinct(iter.seq());
                self.lemma_refuses_one(iter.seq().unref(), iter.index(), reports@, before, out@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_refuses_all(asked, reports@, out@);
        }
        out
    }

    /// Select from `reports` ([`pick`]): what came of it, whether the wait
    /// for the other voters has passed since, and how many voters
    /// answered. A voter whose report announced more pages than the bound
    /// answered too: its report is past the bound, as one too large is.
    #[expect(
        clippy::too_many_arguments,
        reason = "the selection's inputs, and what it counts"
    )]
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            self.may_have_read(reports@),
            forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
            forall|b: &Ballot| #[trigger] source.requires((b,)),
            fresh.requires(()),
            forall|c: C| #[trigger] done.requires((c,)),
        ensures
            self.selects(decided, terms, reports@, r.0, r.1),
            r.2 >= self.config@.voters.len() <==> self.everyone_answered(reports@),
    ))]
    pub(super) fn select<D, S, B, C, N, K>(
        &self,
        reports: Vec<RecoveryReport>,
        terms: Terms,
        supplied: &S,
        source: &B,
        decided: &D,
        fresh: N,
        done: K,
    ) -> (Picked, bool, usize)
    where
        D: CandidateDecisions,
        S: Fn(&CommandId, Option<Digest32>) -> bool,
        B: Fn(&Ballot) -> Option<BallotConfiguration>,
        C: Checks,
        N: Fn() -> C,
        K: Fn(C),
    {
        let past = self.past_bound(&reports);
        let answered = reports.len().saturating_add(past.len());
        let everyone = answered >= self.config.voter_count();
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_answered(reports@, past@);
        }
        let (picked, waited_out) = pick(
            &self.config,
            terms,
            everyone,
            reports,
            &past,
            self.assembler.max_pages(),
            supplied,
            source,
            decided,
            fresh,
            done,
        );
        let picked = match picked {
            Picked::Selected(mut decision, from) => {
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost before = decision;
                }
                // The stores whose reports it was selected from (task-d121).
                decision.counted = self.counted_stores(&from);
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_counted(decided, self.config@, from@, before, decision);
                }
                Picked::Selected(decision, from)
            }
            picked => picked,
        };
        (picked, waited_out, answered)
    }

    /// The stores `reports` came from, each under the incarnation that
    /// promised it (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            btree_map_inv(&r),
            forall|v: ReplicaId| #[trigger] r@.contains_key(v) <==> reported(reports@, v)
                && self.store_named(v) is Some,
            forall|v: ReplicaId| #[trigger] r@.contains_key(v) ==>
                Some(r@[v]) == self.store_named(v),
    ))]
    fn counted_stores(&self, reports: &[RecoveryReport]) -> BTreeMap<ReplicaId, CountedStore> {
        let mut counted = BTreeMap::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                btree_map_inv(&counted),
                iter.seq().unref() =~= reports@,
                forall|v: ReplicaId| #[trigger] counted@.contains_key(v) <==>
                    reported(reports@.take(iter.index()), v) && self.store_named(v) is Some,
                forall|v: ReplicaId| #[trigger] counted@.contains_key(v) ==>
                    Some(counted@[v]) == self.store_named(v),
        ))]
        for report in reports {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(iter.seq().unref()[iter.index()] == *report);
                lemma_reported_one(reports@, iter.index());
            }
            if let Some(store) = self.counted_store(&report.replica) {
                counted.insert(report.replica, store);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(reports@.take(reports@.len() as int) =~= reports@);
        }
        counted
    }

    /// The store `replica`'s report came from.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == self.store_named(*replica),
    ))]
    fn counted_store(&self, replica: &ReplicaId) -> Option<CountedStore> {
        if *replica == self.config.leader() {
            return self.own_store;
        }
        match (self.incarnations.get(replica), self.stores.get(replica)) {
            (Some(incarnation), Some(store)) => Some(CountedStore {
                incarnation: *incarnation,
                store: *store,
            }),
            _ => None,
        }
    }
}
