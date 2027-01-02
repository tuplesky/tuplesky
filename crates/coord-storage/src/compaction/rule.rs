//! What compaction leaves for a start to read (TIP-0003, phase F7).
//!
//! A journal record of facts has no copy of the version that its command
//! replaced. A start reads that version, and it reads every record after the
//! published image. So while there is such a record, compaction goes no
//! further than the revision before the first of them wrote. `rule/proof.rs`
//! shows that this keeps each version that one of them replaced.
use coord_types::ids::{KvRevision, LocalJournalSeq};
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
/// Most records in a [`Span`]: so many at once stop holding compaction.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const SPAN: u32 = 256;

/// Records of facts that wrote, one after another.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
struct Span {
    /// The revision before the first one's.
    before: KvRevision,
    /// The last one.
    through: LocalJournalSeq,
    /// How many there are.
    records: u32,
}

/// The records of facts after the published image, as far as compaction waits
/// for them.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub(crate) struct Hold {
    spans: Vec<Span>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Hold {
    /// None.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r.inv()))]
    pub(crate) const fn new() -> Self {
        Hold { spans: Vec::new() }
    }

    /// The record at `seq` has facts and wrote `revision`. Records come in the
    /// journal's order, and some again if their commit failed.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            revision@ > 0 ==> final(self).waits_for(seq, revision),
            forall|s: LocalJournalSeq, r: KvRevision| #[trigger]
                old(self).waits_for(s, r) ==> final(self).waits_for(s, r),
    ))]
    pub(crate) fn note(&mut self, seq: LocalJournalSeq, revision: KvRevision) {
        let mut span = Span {
            before: match KvRevision::new(revision.get().saturating_sub(1)) {
                Ok(before) => before,
                Err(_) => KvRevision::ZERO,
            },
            through: seq,
            records: 1,
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *self;
        }
        // Those of a commit that failed are noted again, and go into one.
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                before.inv(),
                revision@ > 0 ==> covers(span, seq, revision),
                forall|s: LocalJournalSeq, r: KvRevision| #[trigger]
                    before.waits_for(s, r) ==> self.waits_for(s, r) || covers(span, s, r),
            decreases self.spans@.len(),
        ))]
        while !self.spans.is_empty()
            && self.spans[self.spans.len() - 1].before.get() > span.before.get()
        {
            self.take_last(&mut span);
        }
        if !self.spans.is_empty() && self.spans[self.spans.len() - 1].records < SPAN {
            self.take_last(&mut span);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost taken = *self;
        }
        self.spans.push(span);
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more(taken, *self, span);
        }
    }

    /// Take the last span into `span`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self).spans@.len() > 0,
        ensures
            final(self).inv(),
            final(self).spans@ == old(self).spans@.drop_last(),
            final(span).before@ <= old(span).before@,
            final(span).before@ <= old(self).spans@.last().before@,
            final(span).before@ == old(span).before@
                || final(span).before@ == old(self).spans@.last().before@,
            forall|s: LocalJournalSeq, r: KvRevision| #[trigger]
                covers(*old(span), s, r) ==> covers(*final(span), s, r),
            forall|s: LocalJournalSeq, r: KvRevision| #[trigger]
                old(self).waits_for(s, r) ==> final(self).waits_for(s, r)
                    || covers(*final(span), s, r),
    ))]
    fn take_last(&mut self, span: &mut Span) {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *self;
        }
        let Some(last) = self.spans.pop() else {
            return;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before.spans@ =~= self.spans@.push(last));
            one_more(*self, before, last);
        }
        if last.before.get() < span.before.get() {
            span.before = last.before;
        }
        if last.through.get() > span.through.get() {
            span.through = last.through;
        }
        span.records = span.records.saturating_add(last.records);
    }

    /// The pointer to an image of everything through `at` is durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            forall|s: LocalJournalSeq, r: KvRevision| s@ > at@ && #[trigger]
                old(self).waits_for(s, r) ==> final(self).waits_for(s, r),
    ))]
    pub(crate) fn published(&mut self, at: LocalJournalSeq) {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *self;
        }
        let mut gone = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                *self == before,
                gone <= self.spans@.len(),
                forall|i: int| 0 <= i < gone ==> (#[trigger] self.spans@[i]).through@ <= at@,
            decreases self.spans@.len() - gone,
        ))]
        while gone < self.spans.len() && self.spans[gone].through.get() <= at.get() {
            gone += 1;
        }
        self.spans = self.spans.split_off(gone);
        #[cfg(verus_keep_ghost)]
        proof! {
            without_the_first(before, *self, gone as int, at);
        }
    }

    /// The revision that compaction is to go no further than, if it waits for
    /// any of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            forall|s: LocalJournalSeq, w: KvRevision| #[trigger]
                self.waits_for(s, w) ==> r is Some && r->0@ < w@,
    ))]
    pub(crate) fn held(&self) -> Option<KvRevision> {
        if self.spans.is_empty() {
            None
        } else {
            Some(self.spans[0].before)
        }
    }
}

impl Default for Hold {
    fn default() -> Self {
        Hold::new()
    }
}

/// The floor that compaction uses: `floor` is the replicated one, and it goes
/// no further than `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r@ <= floor@,
        held matches Some(held) ==> r@ <= held@,
        r@ == floor@ || held == Some(r),
))]
pub(crate) fn floor_in_use(floor: KvRevision, held: Option<KvRevision>) -> KvRevision {
    match held {
        Some(held) if held.get() < floor.get() => held,
        _ => floor,
    }
}

/// Whether compaction under `floor` lets go of a version of a key, given the
/// revision of the key's next version, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == is_superseded(next, floor)))]
pub(crate) fn superseded(next: Option<KvRevision>, floor: KvRevision) -> bool {
    match next {
        Some(next) => next.get() <= floor.get(),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seq(n: u64) -> LocalJournalSeq {
        LocalJournalSeq::new(n).unwrap()
    }

    fn rev(n: u64) -> KvRevision {
        KvRevision::new(n).unwrap()
    }

    /// The revision before the first record after the image, or one before that
    /// of a record less than a span away.
    #[test]
    fn it_holds_below_the_first_record_past_the_image() {
        let mut hold = Hold::new();
        assert_eq!(hold.held(), None);
        // Every third record has facts, and writes the next revision.
        for n in 1..=10_000 {
            hold.note(seq(3 * n), rev(100 + n));
        }
        assert_eq!(hold.held(), Some(rev(100)));
        for at in (0..30_100).step_by(7) {
            hold.published(seq(at));
            let first = at / 3 + 1;
            if first > 10_000 {
                assert_eq!(hold.held(), None, "at {at}");
                continue;
            }
            let held = hold.held().expect("a record past the image").get();
            assert!(held < 100 + first, "at {at}: {held}");
            assert!(held + u64::from(SPAN) >= 100 + first, "at {at}: {held}");
        }
    }

    /// A commit that failed has its records noted again.
    #[test]
    fn a_record_noted_again_is_held_once() {
        let mut hold = Hold::new();
        for n in 1..=1000 {
            hold.note(seq(n), rev(n));
        }
        for n in 900..=1000 {
            hold.note(seq(n), rev(n));
        }
        hold.published(seq(899));
        assert!(hold.held().is_some_and(|held| held < rev(900)));
        hold.published(seq(1000));
        assert_eq!(hold.held(), None);
    }
}
