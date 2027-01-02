//! That compaction keeps what a record of facts needs (TIP-0003, phase F7).
#![allow(missing_docs)]

use coord_types::ids::{KvRevision, LocalJournalSeq};
use vstd::prelude::*;

use super::*;

verus! {

pub broadcast group laws {
    KvRevision::lemma_number,
    LocalJournalSeq::lemma_number,
}

broadcast use laws;

/// Whether `span` has the record at `seq`, which wrote `revision`.
pub(in crate::compaction::rule) open(in crate::compaction::rule) spec fn covers(
    span: Span,
    seq: LocalJournalSeq,
    revision: KvRevision,
) -> bool {
    span.before@ < revision@ && seq@ <= span.through@
}

impl Hold {
    /// The spans are in the order of their first revisions.
    pub open(in crate::compaction::rule) spec fn inv(self) -> bool {
        forall|i: int, j: int|
            0 <= i < j < self.spans@.len() ==> (#[trigger] self.spans@[i]).before@ <= (
            #[trigger] self.spans@[j]).before@
    }

    /// Whether compaction waits for the record at `seq`, which has facts and
    /// wrote `revision`: an image has to have it first.
    pub open(in crate::compaction::rule) spec fn waits_for(
        self,
        seq: LocalJournalSeq,
        revision: KvRevision,
    ) -> bool {
        exists|i: int|
            0 <= i < self.spans@.len() && covers(#[trigger] self.spans@[i], seq, revision)
    }
}

/// `with` has the spans of `without`, and `last` after them.
pub(in crate::compaction::rule) proof fn one_more(without: Hold, with: Hold, last: Span)
    requires
        with.spans@ == without.spans@.push(last),
    ensures
        forall|s: LocalJournalSeq, r: KvRevision| #[trigger]
            with.waits_for(s, r) == (without.waits_for(s, r) || covers(last, s, r)),
{
    assert forall|s: LocalJournalSeq, r: KvRevision| #[trigger]
        with.waits_for(s, r) == (without.waits_for(s, r) || covers(last, s, r)) by {
        assert(with.spans@[without.spans@.len() as int] == last);
        if without.waits_for(s, r) {
            let i = choose|i: int|
                0 <= i < without.spans@.len() && covers(#[trigger] without.spans@[i], s, r);
            assert(with.spans@[i] == without.spans@[i]);
        }
        if with.waits_for(s, r) && !covers(last, s, r) {
            let i = choose|i: int|
                0 <= i < with.spans@.len() && covers(#[trigger] with.spans@[i], s, r);
            assert(with.spans@[i] == without.spans@[i]);
        }
    }
}

/// `after` has the spans of `before` without the first `gone`, which have
/// nothing past `at`.
pub(in crate::compaction::rule) proof fn without_the_first(
    before: Hold,
    after: Hold,
    gone: int,
    at: LocalJournalSeq,
)
    requires
        0 <= gone <= before.spans@.len(),
        after.spans@ == before.spans@.subrange(gone, before.spans@.len() as int),
        forall|i: int| 0 <= i < gone ==> (#[trigger] before.spans@[i]).through@ <= at@,
    ensures
        forall|s: LocalJournalSeq, r: KvRevision|
            s@ > at@ && #[trigger] before.waits_for(s, r) ==> after.waits_for(s, r),
{
    assert forall|s: LocalJournalSeq, r: KvRevision|
        s@ > at@ && #[trigger] before.waits_for(s, r) implies after.waits_for(s, r) by {
        let i = choose|i: int|
            0 <= i < before.spans@.len() && covers(#[trigger] before.spans@[i], s, r);
        assert(after.spans@[i - gone] == before.spans@[i]);
    }
}

/// Whether a version goes under `floor`, given the revision of the next one.
pub open spec fn is_superseded(next: Option<KvRevision>, floor: KvRevision) -> bool {
    next matches Some(next) && next@ <= floor@
}

/// **The rule.** A record of facts at `seq`, which compaction waits for, wrote
/// `revision` in place of a version. So the key's next version after that one
/// is of `revision`, or is not there yet. Compaction keeps the version, whatever
/// the replicated floor is.
pub proof fn what_facts_replaced_stays(
    hold: Hold,
    held: Option<KvRevision>,
    used: KvRevision,
    seq: LocalJournalSeq,
    revision: KvRevision,
    next: Option<KvRevision>,
)
    requires
        hold.waits_for(seq, revision),
        // What `Hold::held` gives.
        forall|s: LocalJournalSeq, w: KvRevision| #[trigger]
            hold.waits_for(s, w) ==> held is Some && held->0@ < w@,
        // What `floor_in_use` gives.
        held matches Some(held) ==> used@ <= held@,
        next matches Some(next) ==> next@ >= revision@,
    ensures
        !is_superseded(next, used),
{
}

} // verus!
