//! The bounded pages a recovery report travels in, and the assembler that
//! counts a report only when every page of it arrived intact (task-25,
//! task-d28).
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::effect::PeerId;
use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::{Ballot, ReplicaId, StoreInstanceId};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::commands::{copied_deps, copied_keys, copied_paths};
use crate::recovery::{RecoveryReport, ReportEntry};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// Maximum pages one report may announce.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_REPORT_PAGES: u32 = 4096;
/// Maximum entries per page.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_PAGE_ENTRIES: usize = 256;
/// Most report pages one request asks for, and one answer carries
/// (task-d28): an answer is a burst on the lane that drops when full.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_PAGE_ASK: usize = 16;

/// The pages of the report this replica last sent a candidate (task-d28).
///
/// A page is published once on a lane that drops when full, so one lost
/// page used to cost the whole ballot: nothing asked for it, and a
/// regenerated report of the same ballot is another snapshot, which the
/// candidate's assembler refuses as inconsistent. The pages are kept, one
/// report at a time, and a page the candidate asks for again comes from
/// the same version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServedReport {
    /// The candidate, at the incarnation it asked from.
    pub to: PeerId,
    /// The pages, in order.
    pub pages: Vec<ReportPage>,
}

impl ServedReport {
    /// Keep the pages of `report`, sent to `to` from the store `store`.
    pub fn new(to: PeerId, report: &RecoveryReport, store: StoreInstanceId) -> Self {
        ServedReport {
            to,
            pages: paginate(report, store, MAX_PAGE_ENTRIES),
        }
    }

    /// The ballot the report is for.
    pub fn ballot(&self) -> Option<Ballot> {
        self.pages.first().map(|p| p.ballot)
    }

    /// The pages `from` asks for under `ballot`: nothing unless it is the
    /// candidate this report went to, for that ballot; the first
    /// [`MAX_PAGE_ASK`] for an empty list; otherwise those named that
    /// exist, at most [`MAX_PAGE_ASK`].
    pub fn answer(&self, from: ReplicaId, ballot: Ballot, asked: &[u32]) -> Vec<ReportPage> {
        if from != self.to.replica || self.ballot() != Some(ballot) {
            return Vec::new();
        }
        if asked.is_empty() {
            return self.pages.iter().take(MAX_PAGE_ASK).cloned().collect();
        }
        let wanted: BTreeSet<u32> = asked.iter().copied().take(MAX_PAGE_ASK).collect();
        self.pages
            .iter()
            .filter(|p| wanted.contains(&p.page))
            .cloned()
            .collect()
    }
}

/// One page of a report transfer.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ReportPage {
    /// Reporting replica.
    pub replica: ReplicaId,
    /// The reporting replica's store (task-d121): a candidate counts the
    /// report only under the store its promise came from.
    pub store: StoreInstanceId,
    /// New ballot.
    pub ballot: Ballot,
    /// Synchronized ballot.
    pub committed_ballot: Ballot,
    /// Page number (0-based).
    pub page: u32,
    /// Total pages.
    pub total: u32,
    /// Entries of this page.
    pub entries: Vec<ReportEntry>,
    /// Digest of the whole report this page belongs to. Pages of one
    /// transfer all carry it, so a delayed page of an earlier report of
    /// the same ballot cannot be assembled together with pages of a later
    /// one into a report the replica never produced.
    pub snapshot: Digest32,
    /// Digest binding replica, store, ballots, page, total, snapshot and
    /// entries.
    pub digest: Digest32,
}

/// Digest of a complete report from the store `store`: what every one of
/// its pages carries.
pub(crate) fn report_digest(report: &RecoveryReport, store: &StoreInstanceId) -> Digest32 {
    let body = postcard::to_allocvec(&(
        &report.replica,
        store,
        &report.ballot,
        &report.committed_ballot,
        &report.entries,
    ))
    .expect("bounded");
    HashDomain::JournalBatch.digest(&[b"recovery-report", &body])
}

#[expect(
    clippy::too_many_arguments,
    reason = "every field is one the digest binds"
)]
pub(crate) fn page_digest(
    replica: &ReplicaId,
    store: &StoreInstanceId,
    ballot: &Ballot,
    committed: &Ballot,
    page: u32,
    total: u32,
    snapshot: &Digest32,
    entries: &[ReportEntry],
) -> Digest32 {
    let body = postcard::to_allocvec(&(
        replica, store, ballot, committed, page, total, snapshot, entries,
    ))
    .expect("bounded");
    HashDomain::JournalBatch.digest(&[b"recovery-page", &body])
}

/// Why a page was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageError {
    /// The digest does not match the page contents.
    Corrupt,
    /// The total exceeds the bound, or the page number is beyond it.
    OutOfBounds,
    /// Pages of one transfer disagree on the total or the ballots.
    Inconsistent,
    /// Page for another ballot.
    WrongBallot,
    /// A verified page of a report announcing more pages than the bound
    /// (task-d24 review): its reporter is recorded as past the bound, and
    /// nothing of it is held.
    PastBound,
}

/// Split a report from the store `store` into verified pages.
pub fn paginate(
    report: &RecoveryReport,
    store: StoreInstanceId,
    per_page: usize,
) -> Vec<ReportPage> {
    let snapshot = report_digest(report, &store);
    pages_of(report, store, per_page, snapshot, |page, total, entries| {
        page_digest(
            &report.replica,
            &store,
            &report.ballot,
            &report.committed_ballot,
            page,
            total,
            &snapshot,
            entries,
        )
    })
}

/// A copy of `entry`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures same_entry(*entry, r)))]
fn copied_entry(entry: &ReportEntry) -> ReportEntry {
    ReportEntry {
        command: entry.command,
        phase: entry.phase,
        deps: copied_deps(&entry.deps),
        path: entry.path,
        paths: copied_paths(&entry.paths),
        seqnum: entry.seqnum,
        keys: copied_keys(&entry.keys),
        payload_present: entry.payload_present,
        admission: entry.admission,
    }
}

/// The entries from `from` on and before `to`, copied after `into`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        from <= to <= entries@.len(),
    ensures
        final(into)@.len() == old(into)@.len() + (to - from),
        final(into)@.take(old(into)@.len() as int) == old(into)@,
        copies(entries@.subrange(from as int, to as int), final(into)@.skip(old(into)@.len() as int)),
))]
pub(crate) fn copy_entries(
    entries: &[ReportEntry],
    from: usize,
    to: usize,
    into: &mut Vec<ReportEntry>,
) {
    let mut i = from;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(into@.take(into@.len() as int) =~= into@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= i <= to <= entries@.len(),
            into@.len() == old(into)@.len() + (i - from),
            into@.take(old(into)@.len() as int) == old(into)@,
            forall|j: int| 0 <= j < i - from
                ==> same_entry(entries@[from + j], #[trigger] into@[old(into)@.len() + j]),
        decreases to - i,
    ))]
    while i < to {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = into@;
        }
        into.push(copied_entry(&entries[i]));
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(into@.take(old(into)@.len() as int) =~= before.take(old(into)@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let ghost added = into@.skip(old(into)@.len() as int);
        let ghost asked = entries@.subrange(from as int, to as int);
        assert forall|j: int| 0 <= j < asked.len()
            implies same_entry(asked[j], #[trigger] added[j]) by {
            assert(added[j] == into@[old(into)@.len() + j]);
        }
    }
}

/// The pages of `report`, each with at most `per_page` entries and
/// [`MAX_PAGE_ENTRIES`]: its entries in order, `digest` over each page, and
/// one empty page for a report of nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        report.entries@.len() < u32::MAX,
        forall|page: u32, total: u32, entries: &[ReportEntry]|
            #[trigger] digest.requires((page, total, entries)),
    ensures
        cuts_report(*report, store, snapshot, r@),
))]
fn pages_of<D: Fn(u32, u32, &[ReportEntry]) -> Digest32>(
    report: &RecoveryReport,
    store: StoreInstanceId,
    per_page: usize,
    snapshot: Digest32,
    digest: D,
) -> Vec<ReportPage> {
    let per_page = if per_page == 0 {
        1
    } else if per_page > MAX_PAGE_ENTRIES {
        MAX_PAGE_ENTRIES
    } else {
        per_page
    };
    let len = report.entries.len();
    let total = if len == 0 {
        1
    } else {
        (len - 1) / per_page + 1
    };
    let mut pages: Vec<ReportPage> = Vec::with_capacity(total);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_page_count(len as int, per_page as int);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < per_page <= MAX_PAGE_ENTRIES,
            len == report.entries@.len(),
            len < u32::MAX,
            total == page_count(len as int, per_page as int),
            0 < total <= u32::MAX,
            pages@.len() <= total,
            forall|page: u32, total: u32, entries: &[ReportEntry]|
                #[trigger] digest.requires((page, total, entries)),
            cuts_so_far(*report, store, snapshot, per_page as int, total as int, pages@),
        decreases total - pages@.len(),
    ))]
    while pages.len() < total {
        let page = pages.len();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_page_within(len as int, per_page as int, page as int);
        }
        let from = page * per_page;
        let to = if len - from > per_page {
            from + per_page
        } else {
            len
        };
        let mut entries = Vec::with_capacity(to - from);
        copy_entries(&report.entries, from, to, &mut entries);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(entries@.skip(0) =~= entries@);
        }
        let digest = digest(page as u32, total as u32, &entries);
        pages.push(ReportPage {
            replica: report.replica,
            store,
            ballot: report.ballot,
            committed_ballot: report.committed_ballot,
            page: page as u32,
            total: total as u32,
            entries,
            snapshot,
            digest,
        });
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_pages_cut(*report, store, snapshot, per_page as int, pages@);
    }
    pages
}

/// Whether `page` is what its digest says.
pub(crate) fn verifies(page: &ReportPage) -> bool {
    page.digest
        == page_digest(
            &page.replica,
            &page.store,
            &page.ballot,
            &page.committed_ballot,
            page.page,
            page.total,
            &page.snapshot,
            &page.entries,
        )
}

/// What has arrived of one replica's report.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct Transfer {
    /// How many pages it has.
    pub total: u32,
    /// The synchronized ballot it names.
    pub committed: Ballot,
    /// The digest of the whole report.
    pub snapshot: Digest32,
    /// The store its pages came from (task-d121).
    pub store: StoreInstanceId,
    /// The pages that arrived, by number: one at least.
    pub pages: BTreeMap<u32, ReportPage>,
}

/// Per-replica page collector for one new ballot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct ReportAssembler {
    ballot: Ballot,
    /// The most pages a report may announce (task-d28).
    max_pages: u32,
    transfers: BTreeMap<ReplicaId, Transfer>,
    /// Replicas whose report announced more than `max_pages` pages, with
    /// the total announced (task-d24 review).
    past_bound: BTreeMap<ReplicaId, u32>,
    /// The store each of those announced it from (task-d121).
    past_from: BTreeMap<ReplicaId, StoreInstanceId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReportAssembler {
    /// Collect pages for `ballot`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r.of_ballot() == ballot,
            r.transfers() == Map::<ReplicaId, Transfer>::empty(),
            r.beyond() == Map::<ReplicaId, u32>::empty(),
            r.beyond_from() == Map::<ReplicaId, StoreInstanceId>::empty(),
            r.most_pages() == MAX_REPORT_PAGES,
    ))]
    pub const fn new(ballot: Ballot) -> Self {
        ReportAssembler {
            ballot,
            max_pages: MAX_REPORT_PAGES,
            transfers: BTreeMap::new(),
            past_bound: BTreeMap::new(),
            past_from: BTreeMap::new(),
        }
    }

    /// Refuse a report announcing more than the pages `entries` entries
    /// take, and one page more (task-d28). The page more is slack, not
    /// what lets a report just past the bound assemble: at 2,000 entries
    /// and 256 a page, 8 pages already hold 2,048. What the bound admits
    /// is up to one full page past the pages `entries` take, 2,304
    /// entries at the default, and the campaign then refuses what is past
    /// `entries` by name (task-d20); nothing larger is held.
    ///
    /// What came under another bound is dropped, to be asked for again.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            old(self).inv() ==> final(self).inv(),
            final(self).of_ballot() == old(self).of_ballot(),
            final(self).most_pages() == admitted_pages(entries as int),
            if final(self).most_pages() == old(self).most_pages() {
                *final(self) == *old(self)
            } else {
                &&& final(self).transfers() == Map::<ReplicaId, Transfer>::empty()
                &&& final(self).beyond() == Map::<ReplicaId, u32>::empty()
                &&& final(self).beyond_from() == Map::<ReplicaId, StoreInstanceId>::empty()
            },
    ))]
    pub fn bound_entries(&mut self, entries: usize) {
        let pages = if entries == 0 {
            1
        } else {
            (entries - 1) / MAX_PAGE_ENTRIES + 2
        };
        let max_pages = if pages < MAX_REPORT_PAGES as usize {
            pages as u32
        } else {
            MAX_REPORT_PAGES
        };
        if max_pages != self.max_pages {
            self.max_pages = max_pages;
            self.transfers = BTreeMap::new();
            self.past_bound = BTreeMap::new();
            self.past_from = BTreeMap::new();
        }
    }

    /// Keep of what `replica` sent only what came from `store`: drop its
    /// pages, and a report it announced past the bound, if they came from
    /// another (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            kept_from(*old(self), *final(self), *replica, *store),
    ))]
    pub(crate) fn keep_from(&mut self, replica: &ReplicaId, store: &StoreInstanceId) {
        let other = match self.transfers.get(replica) {
            Some(transfer) => transfer.store != *store,
            None => false,
        };
        if other {
            self.transfers.remove(replica);
        }
        let other = match self.past_from.get(replica) {
            Some(from) => *from != *store,
            None => false,
        };
        if other {
            self.past_bound.remove(replica);
            self.past_from.remove(replica);
        }
    }

    /// The pages of `replica`'s report still missing: `None` when none has
    /// arrived, so its total is unknown; empty when it is complete.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r is Some <==> self.transfers().contains_key(*replica),
            r is Some ==> lacks(self.transfers()[*replica], r->0@),
    ))]
    pub fn missing(&self, replica: &ReplicaId) -> Option<Vec<u32>> {
        let transfer = self.transfers.get(replica)?;
        let mut missing: Vec<u32> = Vec::new();
        let mut page = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                page <= transfer.total,
                btree_map_inv(&transfer.pages),
                lacks_below(*transfer, page as int, missing@),
            decreases transfer.total - page,
        ))]
        while page < transfer.total {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = missing@;
            }
            if !transfer.pages.contains_key(&page) {
                missing.push(page);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_lacks_next(*transfer, page, before, missing@);
            }
            page += 1;
        }
        Some(missing)
    }

    /// The replicas whose report announced more pages than the bound, and
    /// the total each announced.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == self.beyond(),
            self.inv() ==> btree_map_inv(r),
    ))]
    pub const fn past_bound(&self) -> &BTreeMap<ReplicaId, u32> {
        &self.past_bound
    }

    /// The most pages a report may announce.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self.most_pages()))]
    pub const fn max_pages(&self) -> u32 {
        self.max_pages
    }

    /// Take `page` if it is within the bounds, `verifies`, and is of the
    /// same report as the pages already held of its replica.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            verifies.requires((&page,)),
        ensures
            final(self).inv(),
            final(self).of_ballot() == old(self).of_ballot(),
            final(self).most_pages() == old(self).most_pages(),
            match r {
                Ok(()) => {
                    &&& verifies.ensures((&page,), true)
                    &&& old(self).takes(page)
                    &&& final(self).beyond() == old(self).beyond()
                    &&& final(self).beyond_from() == old(self).beyond_from()
                    &&& holds_one_more(old(self).transfers(), final(self).transfers(), page)
                },
                Err(error) => {
                    &&& same_transfers(old(self).transfers(), final(self).transfers())
                    &&& if error is PastBound {
                        &&& verifies.ensures((&page,), true)
                        &&& page.ballot == old(self).of_ballot()
                        &&& page.total > old(self).most_pages()
                        &&& final(self).beyond() == old(self).beyond().insert(
                            page.replica, page.total)
                        &&& final(self).beyond_from() == old(self).beyond_from().insert(
                            page.replica, page.store)
                    } else {
                        &&& final(self).beyond() == old(self).beyond()
                        &&& final(self).beyond_from() == old(self).beyond_from()
                        &&& !old(self).takes(page) || verifies.ensures((&page,), false)
                    }
                },
            },
    ))]
    pub(crate) fn take<V: Fn(&ReportPage) -> bool>(
        &mut self,
        page: ReportPage,
        verifies: V,
    ) -> Result<(), PageError> {
        if page.ballot != self.ballot {
            return Err(PageError::WrongBallot);
        }
        if page.total == 0 || page.page >= page.total || page.entries.len() > MAX_PAGE_ENTRIES {
            return Err(PageError::OutOfBounds);
        }
        let verified = verifies(&page);
        if page.total > self.max_pages {
            // A report past the bound however its pages come out: named,
            // so the campaign sets it aside or fails on it rather than
            // waiting for pages it will never hold. A page that does not
            // verify says nothing about its reporter.
            if !verified {
                return Err(PageError::OutOfBounds);
            }
            self.past_bound.insert(page.replica, page.total);
            self.past_from.insert(page.replica, page.store);
            return Err(PageError::PastBound);
        }
        if !verified {
            return Err(PageError::Corrupt);
        }
        let replica = page.replica;
        let mut transfer = match self.transfers.remove(&replica) {
            Some(transfer) => transfer,
            None => Transfer {
                total: page.total,
                committed: page.committed_ballot,
                snapshot: page.snapshot,
                store: page.store,
                pages: BTreeMap::new(),
            },
        };
        // Every page of one replica's transfer must name the same report.
        let mut fits = transfer.total == page.total
            && transfer.committed == page.committed_ballot
            && transfer.snapshot == page.snapshot
            && transfer.store == page.store;
        if fits {
            // A duplicate is idempotent only if it is the same page; two
            // different pages with the same number are a conflict, never an
            // arrival-order decision. Both verified, so they are the same
            // where their digests are.
            fits = match transfer.pages.get(&page.page) {
                Some(held) => held.digest == page.digest,
                None => {
                    transfer.pages.insert(page.page, page);
                    true
                }
            };
        }
        self.transfers.insert(replica, transfer);
        #[cfg(verus_keep_ghost)]
        proof! {
            let ghost before = old(self).transfers();
            let ghost after = self.transfers();
            assert(after.dom() =~= before.dom().insert(replica));
            if fits {
                assert(holds_one_more(before, after, page));
                assert(old(self).takes(page));
            } else {
                assert(before.contains_key(replica));
                assert(transfer == before[replica]);
                assert(after =~= before);
                assert(!old(self).takes(page));
            }
        }
        if fits {
            Ok(())
        } else {
            Err(PageError::Inconsistent)
        }
    }

    /// The replicas every page of whose report is held
    /// ([`ReportAssembler::all_pages_held`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            btree_set_inv(&r),
            forall|replica: ReplicaId| #[trigger] r@.contains(replica)
                <==> self.transfers().contains_key(replica)
                    && is_held(self.transfers()[replica]),
    ))]
    pub(crate) fn held_whole(&self) -> BTreeSet<ReplicaId> {
        let mut held = BTreeSet::new();
        let listed = self.transfers.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = listed.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_lists(self.transfers(), all);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq() == all,
                lists(self.transfers(), all),
                btree_set_inv(&held),
                forall|replica: ReplicaId| #[trigger] held@.contains(replica)
                    <==> exists|i: int| 0 <= i < iter.index() && *(#[trigger] all[i]).0 == replica
                        && is_held(*all[i].1),
        ))]
        for (replica, transfer) in listed {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all[iter.index()] == (replica, transfer));
                lemma_transfer_held(*transfer, self.of_ballot(), self.most_pages(), *replica);
            }
            if transfer.pages.len() == transfer.total as usize {
                held.insert(*replica);
            }
        }
        held
    }

    /// The reports of the replicas every page of whose report is held,
    /// where `digest` of it is the one its pages claimed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            forall|report: &RecoveryReport, store: &StoreInstanceId|
                #[trigger] digest.requires((report, store)),
        ensures
            self.assembles(digest, r@),
    ))]
    pub(crate) fn assembled<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        &self,
        digest: D,
    ) -> Vec<RecoveryReport> {
        let mut out: Vec<RecoveryReport> = Vec::new();
        let listed = self.transfers.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = listed.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_lists(self.transfers(), all);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq() == all,
                lists(self.transfers(), all),
                forall|report: &RecoveryReport, store: &StoreInstanceId|
                    #[trigger] digest.requires((report, store)),
                self.assembles_from(digest, all, iter.index(), out@),
        ))]
        for (replica, transfer) in listed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = out@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all[iter.index()] == (replica, transfer));
                lemma_transfer_held(*transfer, self.of_ballot(), self.most_pages(), *replica);
            }
            if transfer.pages.len() == transfer.total as usize {
                let report = RecoveryReport {
                    replica: *replica,
                    ballot: self.ballot,
                    committed_ballot: transfer.committed,
                    entries: joined_entries(transfer),
                };
                // The assembled report is the one the pages claimed.
                let claimed = digest(&report, &transfer.store) == transfer.snapshot;
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self.assembled_as(digest, report, claimed));
                }
                if claimed {
                    out.push(report);
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                self.lemma_assembles_one(digest, all, iter.index(), before, out@);
            }
        }
        out
    }

    /// The store `replica`'s pages came from, once one of them verified
    /// (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r is Some <==> self.transfers().contains_key(*replica),
            r is Some ==> r->0 == self.transfers()[*replica].store,
    ))]
    pub fn store_of(&self, replica: &ReplicaId) -> Option<StoreInstanceId> {
        let transfer = self.transfers.get(replica)?;
        Some(transfer.store)
    }
}

impl ReportAssembler {
    /// Accept a page after verification. Duplicates are idempotent.
    pub fn accept(&mut self, page: ReportPage) -> Result<(), PageError> {
        self.take(page, verifies)
    }

    /// The complete, verified reports; a replica with any page missing is
    /// absent and never counts. Each call assembles every complete report
    /// afresh, a copy of every entry held: a caller asks only once enough
    /// of them could be complete to act on (task-d26).
    pub fn complete(&self) -> Vec<RecoveryReport> {
        self.assembled(report_digest)
    }

    /// The replicas every page of whose report is held, not yet verified
    /// against the report digest: what [`ReportAssembler::complete`] can
    /// at most return, found without assembling anything (task-d26).
    pub fn all_pages_held(&self) -> impl Iterator<Item = &ReplicaId> {
        self.transfers
            .iter()
            .filter(|(_, t)| t.pages.len() == t.total as usize)
            .map(|(r, _)| r)
    }

    /// Pages held, across every replica.
    pub fn pages_held(&self) -> usize {
        self.transfers.values().map(|t| t.pages.len()).sum()
    }

    /// Replicas with at least one page but not all.
    pub fn incomplete(&self) -> Vec<ReplicaId> {
        self.transfers
            .iter()
            .filter(|(_, t)| t.pages.len() != t.total as usize)
            .map(|(r, _)| *r)
            .collect()
    }
}

/// The entries of the pages of `transfer`, which holds them all, in order.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&transfer.pages),
        is_held(*transfer),
    ensures
        copies(joined(transfer.pages@, transfer.total as nat), r@),
))]
fn joined_entries(transfer: &Transfer) -> Vec<ReportEntry> {
    let mut entries: Vec<ReportEntry> = Vec::new();
    let mut page = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            page <= transfer.total,
            btree_map_inv(&transfer.pages),
            is_held(*transfer),
            copies(joined(transfer.pages@, page as nat), entries@),
        decreases transfer.total - page,
    ))]
    while page < transfer.total {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = entries@;
        }
        if let Some(held) = transfer.pages.get(&page) {
            copy_entries(&held.entries, 0, held.entries.len(), &mut entries);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_copies_join(
                    joined(transfer.pages@, page as nat), before, held.entries@, entries@,
                );
            }
        }
        page += 1;
    }
    entries
}
