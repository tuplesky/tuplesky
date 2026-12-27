//! A recovery report cut into pages and put together again is the report
//! that was cut (task-d139; design Section 5.1).
#![allow(missing_docs)]

use vstd::prelude::*;
use vstd::std_specs::btree::increasing_seq;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
pub use crate::commands::proof::{same_keys, same_paths};

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
}

#[verifier::external_type_specification]
pub struct ExReportPage(ReportPage);

#[verifier::external_type_specification]
pub struct ExPageError(PageError);

broadcast use laws;

/// `copy` says of a command what `entry` does.
pub open spec fn same_entry(entry: ReportEntry, copy: ReportEntry) -> bool {
    &&& copy.command == entry.command
    &&& copy.phase == entry.phase
    &&& copy.deps@ == entry.deps@
    &&& copy.path == entry.path
    &&& same_paths(entry.paths@, copy.paths@)
    &&& copy.seqnum == entry.seqnum
    &&& same_keys(entry.keys@, copy.keys@)
    &&& copy.payload_present == entry.payload_present
    &&& copy.admission == entry.admission
}

pub open spec fn copies(entries: Seq<ReportEntry>, copied: Seq<ReportEntry>) -> bool {
    &&& copied.len() == entries.len()
    &&& forall|i: int| 0 <= i < entries.len() ==> same_entry(entries[i], #[trigger] copied[i])
}

/// How many pages of `per_page` entries `len` take: one for none.
pub open spec fn page_count(len: int, per_page: int) -> int {
    if len == 0 {
        1
    } else {
        (len - 1) / per_page + 1
    }
}

/// The pages of a report that is admitted under a bound of `entries`: what
/// that many take and one more, within the most a report may have.
pub open spec fn admitted_pages(entries: int) -> int {
    let pages = if entries == 0 {
        1
    } else {
        page_count(entries, MAX_PAGE_ENTRIES as int) + 1
    };
    least(pages, MAX_REPORT_PAGES as int)
}

pub open spec fn least(a: int, b: int) -> int {
    if a <= b {
        a
    } else {
        b
    }
}

/// The entries of page `page` of a report of `entries`.
pub open spec fn page_of(entries: Seq<ReportEntry>, per_page: int, page: int) -> Seq<ReportEntry> {
    entries.subrange(page * per_page, least(page * per_page + per_page, entries.len() as int))
}

/// `page` is page `i` of `total` of `report`, sent from `store`.
pub open spec fn is_page(
    report: RecoveryReport,
    store: StoreInstanceId,
    snapshot: Digest32,
    total: int,
    i: int,
    page: ReportPage,
) -> bool {
    &&& page.replica == report.replica
    &&& page.store == store
    &&& page.ballot == report.ballot
    &&& page.committed_ballot == report.committed_ballot
    &&& page.page == i
    &&& page.total == total
    &&& page.snapshot == snapshot
    &&& page.entries@.len() <= MAX_PAGE_ENTRIES
}

pub open spec fn cuts_so_far(
    report: RecoveryReport,
    store: StoreInstanceId,
    snapshot: Digest32,
    per_page: int,
    total: int,
    pages: Seq<ReportPage>,
) -> bool {
    forall|i: int|
        0 <= i < pages.len() ==> is_page(report, store, snapshot, total, i, #[trigger] pages[i])
            && copies(page_of(report.entries@, per_page, i), pages[i].entries@)
}

/// The entries of the first `count` of `pages`, one page after the other.
pub open spec fn joined(pages: Map<u32, ReportPage>, count: nat) -> Seq<ReportEntry>
    decreases count,
{
    if count == 0 {
        Seq::empty()
    } else {
        joined(pages, (count - 1) as nat) + pages[(count - 1) as u32].entries@
    }
}

/// `pages` are all the pages of `report`, numbered in order, and hold its
/// entries, each once and in order.
pub open spec fn cuts_report(
    report: RecoveryReport,
    store: StoreInstanceId,
    snapshot: Digest32,
    pages: Seq<ReportPage>,
) -> bool {
    &&& 0 < pages.len() <= u32::MAX
    &&& forall|i: int|
        0 <= i < pages.len() ==> is_page(
            report,
            store,
            snapshot,
            pages.len() as int,
            i,
            #[trigger] pages[i],
        )
    &&& forall|held: Map<u32, ReportPage>|
        (forall|i: u32| i < pages.len() ==> #[trigger] held[i] == pages[i as int]) ==> copies(
            report.entries@,
            #[trigger] joined(held, pages.len()),
        )
}

pub proof fn lemma_page_count(len: int, per_page: int)
    requires
        0 <= len,
        0 < per_page,
    ensures
        0 < page_count(len, per_page) <= len + 1,
        len > 0 ==> page_count(len, per_page) <= len,
        page_count(len, per_page) * per_page >= len,
{
    if len > 0 {
        assert(0 <= (len - 1) / per_page <= len - 1) by (nonlinear_arith)
            requires
                0 < len,
                0 < per_page,
        ;
        assert(((len - 1) / per_page + 1) * per_page >= len) by (nonlinear_arith)
            requires
                0 < len,
                0 < per_page,
        ;
    }
}

pub proof fn lemma_page_within(len: int, per_page: int, page: int)
    requires
        0 <= len,
        0 < per_page,
        0 <= page < page_count(len, per_page),
    ensures
        0 <= page * per_page <= len,
        page + 1 == page_count(len, per_page) ==> page * per_page + per_page >= len,
        page + 1 < page_count(len, per_page) ==> page * per_page + per_page <= len,
        (page + 1) * per_page == page * per_page + per_page,
{
    assert((page + 1) * per_page == page * per_page + per_page) by (nonlinear_arith);
    if len == 0 {
        assert(page == 0);
        assert(page * per_page == 0) by (nonlinear_arith)
            requires
                page == 0,
        ;
    }
    if len > 0 {
        assert(page * per_page <= len - 1) by (nonlinear_arith)
            requires
                0 <= page <= (len - 1) / per_page,
                0 < per_page,
                0 < len,
        ;
        assert(0 <= page * per_page) by (nonlinear_arith)
            requires
                0 <= page,
                0 < per_page,
        ;
        if page + 1 < page_count(len, per_page) {
            assert((page + 1) * per_page <= len - 1) by (nonlinear_arith)
                requires
                    0 <= page + 1 <= (len - 1) / per_page,
                    0 < per_page,
                    0 < len,
            ;
        } else {
            lemma_page_count(len, per_page);
        }
    }
}

/// The first `count` pages hold what they were cut of.
proof fn lemma_joined(
    report: RecoveryReport,
    store: StoreInstanceId,
    snapshot: Digest32,
    per_page: int,
    pages: Seq<ReportPage>,
    held: Map<u32, ReportPage>,
    count: nat,
)
    requires
        0 < per_page,
        pages.len() == page_count(report.entries@.len() as int, per_page),
        pages.len() <= u32::MAX,
        count <= pages.len(),
        cuts_so_far(report, store, snapshot, per_page, pages.len() as int, pages),
        forall|i: u32| i < pages.len() ==> #[trigger] held[i] == pages[i as int],
    ensures
        copies(
            report.entries@.take(least(count * per_page, report.entries@.len() as int)),
            joined(held, count),
        ),
    decreases count,
{
    let entries = report.entries@;
    if count == 0 {
        assert(count * per_page == 0) by (nonlinear_arith)
            requires
                count == 0,
        ;
        assert(entries.take(0) =~= Seq::empty());
    }
    if count > 0 {
        let page = count - 1;
        lemma_joined(report, store, snapshot, per_page, pages, held, page as nat);
        lemma_page_within(entries.len() as int, per_page, page);
        let before = joined(held, page as nat);
        assert(held[page as u32] == pages[page]);
        let here = pages[page].entries@;
        let upto = least(count * per_page, entries.len() as int);
        assert(copies(page_of(entries, per_page, page), here));
        assert forall|i: int| 0 <= i < upto implies same_entry(
            entries.take(upto)[i],
            #[trigger] (before + here)[i],
        ) by {
            if i < page * per_page {
                assert(same_entry(entries.take(page * per_page)[i], before[i]));
            } else {
                assert(same_entry(
                    page_of(entries, per_page, page)[i - page * per_page],
                    here[i - page * per_page],
                ));
            }
        }
    }
}

pub proof fn lemma_pages_cut(
    report: RecoveryReport,
    store: StoreInstanceId,
    snapshot: Digest32,
    per_page: int,
    pages: Seq<ReportPage>,
)
    requires
        0 < per_page,
        pages.len() == page_count(report.entries@.len() as int, per_page),
        pages.len() <= u32::MAX,
        cuts_so_far(report, store, snapshot, per_page, pages.len() as int, pages),
    ensures
        cuts_report(report, store, snapshot, pages),
{
    let entries = report.entries@;
    lemma_page_count(entries.len() as int, per_page);
    assert forall|held: Map<u32, ReportPage>|
        (forall|i: u32| i < pages.len() ==> #[trigger] held[i] == pages[i as int]) implies copies(
        entries,
        #[trigger] joined(held, pages.len()),
    ) by {
        lemma_joined(report, store, snapshot, per_page, pages, held, pages.len());
        assert(entries.take(entries.len() as int) =~= entries);
    }
}

pub proof fn lemma_copies_join(
    entries: Seq<ReportEntry>,
    copied: Seq<ReportEntry>,
    more: Seq<ReportEntry>,
    all: Seq<ReportEntry>,
)
    requires
        copies(entries, copied),
        all.len() == copied.len() + more.len(),
        all.take(copied.len() as int) == copied,
        copies(more.subrange(0, more.len() as int), all.skip(copied.len() as int)),
    ensures
        copies(entries + more, all),
{
    assert forall|i: int| 0 <= i < all.len() implies same_entry(
        (entries + more)[i],
        #[trigger] all[i],
    ) by {
        if i < copied.len() {
            assert(all.take(copied.len() as int)[i] == all[i]);
        } else {
            let j = i - copied.len();
            assert(more.subrange(0, more.len() as int)[j] == more[j]);
            assert(all.skip(copied.len() as int)[j] == all[i]);
        }
    }
}

/// Every page of the report is here.
pub open spec fn is_held(transfer: Transfer) -> bool {
    forall|i: u32| i < transfer.total ==> #[trigger] transfer.pages@.contains_key(i)
}

/// `missing` are the pages before `below` that have not arrived, in order.
pub open spec fn lacks_below(transfer: Transfer, below: int, missing: Seq<u32>) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < missing.len() ==> missing[i] < missing[j]
    &&& forall|page: u32| #[trigger]
        missing.contains(page) <==> page < below && !transfer.pages@.contains_key(page)
}

pub open spec fn lacks(transfer: Transfer, missing: Seq<u32>) -> bool {
    lacks_below(transfer, transfer.total as int, missing)
}

/// `page` is of the report that `transfer` brings.
pub open spec fn is_of(page: ReportPage, transfer: Transfer) -> bool {
    &&& page.total == transfer.total
    &&& page.committed_ballot == transfer.committed
    &&& page.snapshot == transfer.snapshot
    &&& page.store == transfer.store
}

/// What is held of the report of `replica`: pages of one report, each at its
/// number.
pub open spec fn is_transfer(
    transfer: Transfer,
    ballot: Ballot,
    most: u32,
    replica: ReplicaId,
) -> bool {
    &&& btree_map_inv(&transfer.pages)
    &&& 0 < transfer.total <= most
    &&& forall|i: u32| #[trigger]
        transfer.pages@.contains_key(i) ==> {
            let page = transfer.pages@[i];
            &&& i < transfer.total
            &&& page.page == i
            &&& page.replica == replica
            &&& page.ballot == ballot
            &&& page.entries@.len() <= MAX_PAGE_ENTRIES
            &&& is_of(page, transfer)
        }
}

pub proof fn lemma_transfer_held(transfer: Transfer, ballot: Ballot, most: u32, replica: ReplicaId)
    requires
        is_transfer(transfer, ballot, most, replica),
    ensures
        transfer.pages@.dom().len() == transfer.total <==> is_held(transfer),
        transfer.pages@.dom().len() <= transfer.total,
{
    let numbers = below(transfer.total);
    lemma_below(transfer.total);
    let held = transfer.pages@.dom();
    assert(held.subset_of(numbers));
    vstd::set_lib::lemma_len_subset(held, numbers);
    if held.len() == transfer.total {
        assert(held =~= numbers) by {
            vstd::set_lib::lemma_subset_equality(held, numbers);
        }
    }
    if is_held(transfer) {
        assert(held =~= numbers);
    }
}

/// The numbers below `n`.
spec fn below(n: u32) -> Set<u32>
    decreases n,
{
    if n == 0 {
        Set::empty()
    } else {
        below((n - 1) as u32).insert((n - 1) as u32)
    }
}

proof fn lemma_below(n: u32)
    ensures
        below(n).len() == n,
        forall|i: u32| #[trigger] below(n).contains(i) <==> i < n,
    decreases n,
{
    if n > 0 {
        lemma_below((n - 1) as u32);
    }
}

/// `after` is `before` with `page`, or the one like it that was there.
pub open spec fn holds_one_more(
    before: Map<ReplicaId, Transfer>,
    after: Map<ReplicaId, Transfer>,
    page: ReportPage,
) -> bool {
    let transfer = after[page.replica];
    &&& after.dom() == before.dom().insert(page.replica)
    &&& forall|r: ReplicaId| #[trigger]
        before.contains_key(r) && r != page.replica ==> after[r] == before[r]
    &&& is_of(page, transfer)
    &&& if before.contains_key(page.replica) && before[page.replica].pages@.contains_key(
        page.page,
    ) {
        transfer.pages@ == before[page.replica].pages@
            && before[page.replica].pages@[page.page].digest == page.digest
    } else if before.contains_key(page.replica) {
        transfer.pages@ == before[page.replica].pages@.insert(page.page, page)
    } else {
        transfer.pages@ == Map::<u32, ReportPage>::empty().insert(page.page, page)
    }
}

/// `after` keeps of what `replica` sent `before` only what came from `store`,
/// and all that the others sent.
pub open spec fn kept_from(
    before: ReportAssembler,
    after: ReportAssembler,
    replica: ReplicaId,
    store: StoreInstanceId,
) -> bool {
    &&& after.of_ballot() == before.of_ballot()
    &&& after.most_pages() == before.most_pages()
    &&& after.transfers() == if before.transfers().contains_key(replica)
        && before.transfers()[replica].store != store {
        before.transfers().remove(replica)
    } else {
        before.transfers()
    }
    &&& if before.beyond().contains_key(replica) && before.beyond_from()[replica] != store {
        &&& after.beyond() == before.beyond().remove(replica)
        &&& after.beyond_from() == before.beyond_from().remove(replica)
    } else {
        &&& after.beyond() == before.beyond()
        &&& after.beyond_from() == before.beyond_from()
    }
}

/// The same pages are held of the same reports.
pub open spec fn same_transfers(
    before: Map<ReplicaId, Transfer>,
    after: Map<ReplicaId, Transfer>,
) -> bool {
    after =~= before
}

pub proof fn lemma_lists(transfers: Map<ReplicaId, Transfer>, listed: Seq<(&ReplicaId, &Transfer)>)
    requires
        forall|i: int|
            0 <= i < listed.len() ==> transfers.contains_key(*(#[trigger] listed[i]).0)
                && transfers[*listed[i].0] == *listed[i].1,
        forall|r: ReplicaId| #[trigger]
            transfers.contains_key(r) ==> listed.contains((&r, &transfers[r])),
        increasing_seq(listed.map_values(|kv: (&ReplicaId, &Transfer)| *kv.0)),
    ensures
        lists(transfers, listed),
{
    broadcast use vstd::std_specs::btree::axiom_increasing_seq_meaning;

    let order = listed.map_values(|kv: (&ReplicaId, &Transfer)| *kv.0);
    assert(vstd::laws_cmp::obeys_cmp::<ReplicaId>());
    assert forall|i: int, j: int| 0 <= i < j < listed.len() implies *(#[trigger] listed[i]).0 != *(
    #[trigger] listed[j]).0 by {
        assert(order[i] == *listed[i].0);
        assert(order[j] == *listed[j].0);
        assert(order[i].cmp_spec(&order[j]) is Less);
    }
    assert forall|r: ReplicaId| #[trigger] transfers.contains_key(r) implies exists|i: int|
        0 <= i < listed.len() && *(#[trigger] listed[i]).0 == r by {
        let i = choose|i: int| 0 <= i < listed.len() && listed[i] == (&r, &transfers[r]);
        assert(*listed[i].0 == r);
    }
}

pub proof fn lemma_lacks_next(transfer: Transfer, page: u32, before: Seq<u32>, after: Seq<u32>)
    requires
        lacks_below(transfer, page as int, before),
        after == if transfer.pages@.contains_key(page) {
            before
        } else {
            before.push(page)
        },
    ensures
        lacks_below(transfer, page + 1, after),
{
    if !transfer.pages@.contains_key(page) {
        assert forall|p: u32| #[trigger]
            after.contains(p) <==> p < page + 1 && !transfer.pages@.contains_key(p) by {
            if before.contains(p) {
                let i = choose|i: int| 0 <= i < before.len() && before[i] == p;
                assert(after[i] == p);
            }
            assert(after[before.len() as int] == page);
            if after.contains(p) && p != page {
                let i = choose|i: int| 0 <= i < after.len() && after[i] == p;
                assert(before[i] == p);
            }
        }
        assert forall|i: int, j: int| 0 <= i < j < after.len() implies after[i] < after[j] by {
            assert(before.contains(before[i]));
            assert(after[i] == before[i]);
        }
    }
}

/// What a walk of the transfers reads.
pub open spec fn lists(
    transfers: Map<ReplicaId, Transfer>,
    listed: Seq<(&ReplicaId, &Transfer)>,
) -> bool {
    &&& forall|i: int|
        0 <= i < listed.len() ==> transfers.contains_key(*(#[trigger] listed[i]).0)
            && transfers[*listed[i].0] == *listed[i].1
    &&& forall|r: ReplicaId| #[trigger]
        transfers.contains_key(r) ==> exists|i: int|
            0 <= i < listed.len() && *(#[trigger] listed[i]).0 == r
    &&& forall|i: int, j: int|
        0 <= i < j < listed.len() ==> *(#[trigger] listed[i]).0 != *(#[trigger] listed[j]).0
}

impl ReportAssembler {
    pub open(in crate::summary::pages) spec fn of_ballot(self) -> Ballot {
        self.ballot
    }

    pub open(in crate::summary::pages) spec fn most_pages(self) -> u32 {
        self.max_pages
    }

    pub open(in crate::summary::pages) spec fn transfers(self) -> Map<ReplicaId, Transfer> {
        self.transfers@
    }

    pub open(in crate::summary::pages) spec fn beyond(self) -> Map<ReplicaId, u32> {
        self.past_bound@
    }

    /// The store that each of those past the bound announced its report from.
    pub open(in crate::summary::pages) spec fn beyond_from(self) -> Map<
        ReplicaId,
        StoreInstanceId,
    > {
        self.past_from@
    }

    pub open(in crate::summary::pages) spec fn inv(self) -> bool {
        &&& btree_map_inv(&self.transfers)
        &&& btree_map_inv(&self.past_bound)
        &&& btree_map_inv(&self.past_from)
        &&& self.past_from@.dom() == self.past_bound@.dom()
        &&& forall|r: ReplicaId| #[trigger]
            self.transfers@.contains_key(r) ==> is_transfer(
                self.transfers@[r],
                self.ballot,
                self.max_pages,
                r,
            )
    }

    /// `page` is within the bounds, and of the same report as what is held
    /// of its replica: another page of it, or the one held once more.
    pub open spec fn takes(self, page: ReportPage) -> bool {
        &&& page.ballot == self.of_ballot()
        &&& page.page < page.total <= self.most_pages()
        &&& page.entries@.len() <= MAX_PAGE_ENTRIES
        &&& self.transfers().contains_key(page.replica) ==> {
            let transfer = self.transfers()[page.replica];
            &&& is_of(page, transfer)
            &&& transfer.pages@.contains_key(page.page) ==> transfer.pages@[page.page].digest
                == page.digest
        }
    }

    /// `report` is what the pages held of its replica join to, and whether
    /// `digest` of it is the one that they claim is `claimed`.
    #[verifier::prophetic]
    pub open spec fn assembled_as<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        self,
        digest: D,
        report: RecoveryReport,
        claimed: bool,
    ) -> bool {
        let transfer = self.transfers()[report.replica];
        &&& self.transfers().contains_key(report.replica)
        &&& is_held(transfer)
        &&& report.ballot == self.of_ballot()
        &&& report.committed_ballot == transfer.committed
        &&& copies(joined(transfer.pages@, transfer.total as nat), report.entries@)
        &&& exists|d: Digest32| #[trigger]
            digest.ensures((&report, &transfer.store), d) && claimed == (d == transfer.snapshot)
    }

    #[verifier::prophetic]
    pub open spec fn assembles_from<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        self,
        digest: D,
        listed: Seq<(&ReplicaId, &Transfer)>,
        read: int,
        out: Seq<RecoveryReport>,
    ) -> bool {
        &&& forall|k: int|
            0 <= k < out.len() ==> self.assembled_as(digest, #[trigger] out[k], true) && exists|
                i: int,
            |
                0 <= i < read && *(#[trigger] listed[i]).0 == out[k].replica
        &&& forall|j: int, k: int|
            0 <= j < k < out.len() ==> (#[trigger] out[j]).replica != (#[trigger] out[k]).replica
        &&& forall|i: int|
            0 <= i < read && is_held(*(#[trigger] listed[i]).1) ==> {
                ||| exists|k: int| 0 <= k < out.len() && (#[trigger] out[k]).replica == *listed[i].0
                ||| exists|report: RecoveryReport|
                    report.replica == *listed[i].0 && #[trigger] self.assembled_as(
                        digest,
                        report,
                        false,
                    )
            }
    }

    /// `out` is the report of each replica every page of whose report is
    /// held, once, but for those that aren't what their pages claim.
    #[verifier::prophetic]
    pub open spec fn assembles<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        self,
        digest: D,
        out: Seq<RecoveryReport>,
    ) -> bool {
        &&& forall|k: int| 0 <= k < out.len() ==> self.assembled_as(digest, #[trigger] out[k], true)
        &&& forall|j: int, k: int|
            0 <= j < k < out.len() ==> (#[trigger] out[j]).replica != (#[trigger] out[k]).replica
        &&& forall|r: ReplicaId| #[trigger]
            self.transfers().contains_key(r) && is_held(self.transfers()[r]) ==> {
                ||| exists|k: int| 0 <= k < out.len() && (#[trigger] out[k]).replica == r
                ||| exists|report: RecoveryReport|
                    report.replica == r && #[trigger] self.assembled_as(digest, report, false)
            }
    }

    pub proof fn lemma_assembles_one<D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32>(
        self,
        digest: D,
        listed: Seq<(&ReplicaId, &Transfer)>,
        i: int,
        before: Seq<RecoveryReport>,
        after: Seq<RecoveryReport>,
    )
        requires
            lists(self.transfers(), listed),
            0 <= i < listed.len(),
            self.assembles_from(digest, listed, i, before),
            after == before && (is_held(*listed[i].1) ==> exists|report: RecoveryReport|
                report.replica == *listed[i].0 && #[trigger] self.assembled_as(
                    digest,
                    report,
                    false,
                )) || after == before.push(after.last()) && after.last().replica == *listed[i].0
                && self.assembled_as(digest, after.last(), true),
        ensures
            self.assembles_from(digest, listed, i + 1, after),
    {
        assert forall|k: int| 0 <= k < after.len() implies self.assembled_as(
            digest,
            #[trigger] after[k],
            true,
        ) && exists|j: int| 0 <= j < i + 1 && *(#[trigger] listed[j]).0 == after[k].replica by {
            if k < before.len() {
                assert(after[k] == before[k]);
                let j = choose|j: int| 0 <= j < i && *(#[trigger] listed[j]).0 == before[k].replica;
                assert(*listed[j].0 == after[k].replica);
            } else {
                assert(*listed[i].0 == after[k].replica);
            }
        }
        assert forall|j: int, k: int| 0 <= j < k < after.len() implies (#[trigger] after[j]).replica
            != (#[trigger] after[k]).replica by {
            assert(after[j] == before[j]);
            if k < before.len() {
                assert(after[k] == before[k]);
            } else {
                let at = choose|at: int|
                    0 <= at < i && *(#[trigger] listed[at]).0 == before[j].replica;
                assert(*listed[at].0 != *listed[i].0);
            }
        }
        assert forall|j: int| 0 <= j < i + 1 && is_held(*(#[trigger] listed[j]).1) implies {
            ||| exists|k: int| 0 <= k < after.len() && (#[trigger] after[k]).replica == *listed[j].0
            ||| exists|report: RecoveryReport|
                report.replica == *listed[j].0 && #[trigger] self.assembled_as(
                    digest,
                    report,
                    false,
                )
        } by {
            if j < i {
                if exists|k: int|
                    0 <= k < before.len() && (#[trigger] before[k]).replica == *listed[j].0 {
                    let k = choose|k: int|
                        0 <= k < before.len() && (#[trigger] before[k]).replica == *listed[j].0;
                    assert(after[k] == before[k]);
                }
            } else if after != before {
                assert(after[after.len() - 1].replica == *listed[i].0);
            }
        }
    }

    /// The report a replica cut into pages is the one put together again
    /// from them, if they are what is held of it.
    pub proof fn theorem_the_report_cut_is_the_one_assembled<
        D: Fn(&RecoveryReport, &StoreInstanceId) -> Digest32,
    >(
        self,
        digest: D,
        cut: RecoveryReport,
        store: StoreInstanceId,
        snapshot: Digest32,
        pages: Seq<ReportPage>,
        assembled: RecoveryReport,
        claimed: bool,
    )
        requires
            self.inv(),
            cuts_report(cut, store, snapshot, pages),
            assembled.replica == cut.replica,
            self.assembled_as(digest, assembled, claimed),
            forall|i: u32| #[trigger]
                self.transfers()[cut.replica].pages@.contains_key(i) ==> i < pages.len()
                    && self.transfers()[cut.replica].pages@[i] == pages[i as int],
        ensures
            assembled.committed_ballot == cut.committed_ballot,
            assembled.ballot == cut.ballot,
            assembled.entries@.len() == cut.entries@.len(),
            forall|i: int|
                0 <= i < cut.entries@.len() ==> same_entry(
                    cut.entries@[i],
                    #[trigger] assembled.entries@[i],
                ),
    {
        let transfer = self.transfers()[cut.replica];
        let held = transfer.pages@;
        assert(held.contains_key(0));
        assert(held[0] == pages[0]);
        assert(transfer.total == pages.len());
        assert forall|i: u32| i < pages.len() implies #[trigger] held[i] == pages[i as int] by {
            assert(held.contains_key(i));
        }
        let whole = joined(held, pages.len());
        assert(copies(cut.entries@, whole));
        assert forall|i: int| 0 <= i < cut.entries@.len() implies same_entry(
            cut.entries@[i],
            #[trigger] assembled.entries@[i],
        ) by {
            assert(same_entry(cut.entries@[i], whole[i]));
            assert(same_entry(whole[i], assembled.entries@[i]));
        }
    }
}

} // verus!
