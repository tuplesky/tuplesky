//! Executed history as rows in memory over segments (task-d117, step 4):
//! what a reader sees, and that writing segments never changes it.
//!
//! A row the memory has is the row, and one it doesn't have is the
//! segments'. The proofs are about *what is shown*: the row of each
//! collection at each position. A row put changes what is shown at its own
//! place, to itself; everything else here, a write begun, given up or
//! taken, and rows let go of, changes nothing that is shown
//! ([`proof::theorem_history_is_one_table`]). So a node that wrote its
//! segments and one that never did, or that crashed at any point and laid
//! the same rows over an earlier image, read the same history.
//!
//! What lies before a position can be forgotten, for a reader that asks
//! for nothing there ([`super::events`]): the same holds from it on.
use std::collections::VecDeque;
use std::sync::Arc;

use coord_store_api::engine::EngineError;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::file::{COLUMNS, Draft, Segment, SegmentName, SegmentStore};
#[cfg(verus_keep_ghost)]
use super::rows::told;
use super::rows::{Positions, Row, bytes, copied, one_row, one_thing};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

/// The segments of a domain's history, at one commit's stamp: a run of
/// positions with no gap, from the first executed one it keeps.
///
/// Cloning it copies a pointer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, Default)]
pub struct Segments {
    pub(super) store: Option<Arc<SegmentStore>>,
    /// Each segment, by its first position.
    pub(super) by_first: Positions<Arc<Segment>>,
}

/// A segment that is no part of the run: it leaves a gap or an overlap, or
/// was written before the one held.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Misfit;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Segments {
    /// None, those to come kept in `store`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r.inv(), forall|c: int, p: u64| #[trigger] r.shown(c, p) is None,
    ))]
    pub(super) fn none(store: Option<Arc<SegmentStore>>) -> Self {
        Segments {
            store,
            by_first: Positions::new(),
        }
    }

    /// The same segments, held twice.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r.by_first@ == self.by_first@,
    ))]
    pub(super) fn again(&self) -> Self {
        Segments {
            store: self.store.clone(),
            by_first: self.by_first.again(),
        }
    }

    /// The last position they hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures self.ends_at(r),
    ))]
    pub fn last(&self) -> Option<u64> {
        let (_, segment) = self.by_first.at_or_before(u64::MAX)?;
        Some(segment.name().last)
    }

    /// The segment that holds `position`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            match r {
                Some(segment) => held_by(self.by_first@, segment.named().first, position)
                    && self.by_first@[segment.named().first] == *segment,
                None => forall|f: u64| !#[trigger] held_by(self.by_first@, f, position),
            },
    ))]
    pub(super) fn holding(&self, position: u64) -> Option<&Arc<Segment>> {
        match self.by_first.at_or_before(position) {
            Some((_, segment)) if position <= segment.name().last => Some(segment),
            _ => None,
        }
    }

    /// The row of `column` at `position`, if they hold one.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(), column < COLUMNS,
        ensures r matches Ok(row) ==> told(row) == self.shown(column as int, position),
    ))]
    pub(super) fn row(&self, column: usize, position: u64) -> Result<Option<Vec<u8>>, EngineError> {
        match self.holding(position) {
            Some(segment) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    self.lemma_one_holds(segment.named().first, position);
                }
                segment.row(column, position)
            }
            None => Ok(None),
        }
    }

    /// The first position at or past `position` that they hold, or going
    /// `back` the first at or before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            next_of(r, position, back),
            forall|c: int, p: u64| passed(r, position, back, p) ==> #[trigger] self.shown(c, p) is None,
    ))]
    pub(super) fn next_held(&self, position: u64, back: bool) -> Option<u64> {
        if self.holding(position).is_some() {
            return Some(position);
        }
        let next = if back {
            self.by_first.at_or_before(position)
        } else {
            self.by_first.at_or_after(position)
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_gap(position, back, match next {
                Some((first, _)) => Some(first),
                None => None,
            });
        }
        match next {
            Some((_, segment)) if back => Some(segment.name().last),
            Some((first, _)) => Some(first),
            None => None,
        }
    }

    /// Take `segment`, which is durable: past the last, or the next writing
    /// of one held, whose file goes when nothing names it. Anything else is
    /// refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            segment.named().first <= segment.named().last,
        ensures
            final(self).inv(),
            match r {
                Ok(()) => forall|c: int, p: u64| #![trigger final(self).shown(c, p)]
                    final(self).shown(c, p) == (if segment.named().covers(p) {
                        segment.holds(c, p)
                    } else {
                        old(self).shown(c, p)
                    }),
                Err(_) => final(self).by_first@ == old(self).by_first@,
            },
    ))]
    pub(super) fn take(&mut self, segment: Arc<Segment>) -> Result<(), Misfit> {
        let name = segment.name();
        let fits = match self.by_first.get(name.first) {
            Some(held) => {
                let held = held.name();
                held.last == name.last && held.generation < name.generation
            }
            None => match self.last() {
                Some(last) => last < name.first && name.first - last == 1,
                None => true,
            },
        };
        if !fits {
            return Err(Misfit);
        }
        let before = self.by_first.insert(name.first, segment);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_taken(*old(self), *self, segment);
        }
        if let Some(before) = before {
            before.supersede();
        }
        Ok(())
    }

    /// Let go of every segment that ends before `before`, whose file goes
    /// when nothing names it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            forall|c: int, p: u64| #![trigger final(self).shown(c, p)]
                p >= before ==> final(self).shown(c, p) == old(self).shown(c, p),
    ))]
    fn forget(&mut self, before: u64) {
        let mut at = self.forget_next(0, before);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                old(self).inv(),
                at matches Some(from) ==> from <= before,
                left_from(old(self).by_first@, self.by_first@, before),
            decreases (match at { Some(from) => before - from + 1, None => 0 }),
        ))]
        while let Some(from) = at {
            at = self.forget_next(from, before);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_left_shows_the_same(*old(self), *self, before);
        }
    }

    /// Let go of the first segment from `at` on if it ends before `before`.
    /// Returns where the next may begin, if it did.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self).inv(),
        ensures
            final(self).inv(),
            left_from(old(self).by_first@, final(self).by_first@, before),
            r matches Some(next) ==> at < next <= before,
    ))]
    fn forget_next(&mut self, at: u64, before: u64) -> Option<u64> {
        let (first, last) = match self.by_first.at_or_after(at) {
            Some((first, segment)) => (first, segment.name().last),
            None => return None,
        };
        if last >= before {
            return None;
        }
        if let Some(segment) = self.by_first.remove(first) {
            segment.supersede();
        }
        Some(last + 1)
    }
}

/// A map of one collection's rows by position. `None` is a tombstone: the
/// segments may hold a row there, and there is none.
pub type Tail = Positions<Row>;

/// Rows in memory over segments.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, Default)]
pub struct Layer {
    pub(super) segments: Segments,
    pub(super) tail: [Tail; COLUMNS],
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Layer {
    /// No row in memory, over `segments`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires segments.inv(),
        ensures r.inv(), forall|c: int, p: u64| 0 <= c < COLUMNS ==> #[trigger] r.shown(c, p) == segments.shown(c, p),
    ))]
    pub(super) fn over(segments: Segments) -> Self {
        Layer {
            segments,
            tail: [Tail::new(), Tail::new(), Tail::new()],
        }
    }

    /// The same rows over the same segments, held twice.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.segments.by_first@ == self.segments.by_first@,
            forall|c: int| 0 <= c < COLUMNS ==> (#[trigger] r.tail@[c])@ == self.tail@[c]@,
    ))]
    fn again(&self) -> Self {
        Layer {
            segments: self.segments.again(),
            tail: [
                self.tail[0].again(),
                self.tail[1].again(),
                self.tail[2].again(),
            ],
        }
    }

    /// The row of `column` at `position`: the memory's word if it has one,
    /// or the segments'.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(), column < COLUMNS,
        ensures r matches Ok(row) ==> told(row) == self.shown(column as int, position),
    ))]
    pub(super) fn row(&self, column: usize, position: u64) -> Result<Option<Vec<u8>>, EngineError> {
        match self.tail[column].get(position) {
            Some(Some(row)) => Ok(Some(copied(row))),
            Some(None) => Ok(None),
            None => self.segments.row(column, position),
        }
    }

    /// The first position at or past `position` that the memory or a
    /// segment has a word on, or going `back` the first at or before it. It
    /// may have no row, and none of those passed over has one.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(), column < COLUMNS,
        ensures
            next_of(r, position, back),
            forall|p: u64| passed(r, position, back, p) ==> #[trigger] self.shown(column as int, p) is None,
    ))]
    pub(super) fn next_held(&self, column: usize, position: u64, back: bool) -> Option<u64> {
        let under = self.segments.next_held(position, back);
        let over = if back {
            self.tail[column].at_or_before(position)
        } else {
            self.tail[column].at_or_after(position)
        };
        match (over, under) {
            (Some((over, _)), Some(under)) => {
                if (over < under) == back {
                    Some(under)
                } else {
                    Some(over)
                }
            }
            (Some((over, _)), None) => Some(over),
            (None, under) => under,
        }
    }

    /// Segment `name`, of the rows at its positions.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(), name.first <= name.last,
        ensures r matches Ok(draft) ==> draft.named() == name && drafted(draft, *self, name.last + 1),
    ))]
    fn draft(&self, name: SegmentName) -> Result<Draft, EngineError> {
        let mut draft = Draft::new(name);
        let mut position = name.first;
        self.draft_at(&mut draft, position)?;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                name.first <= position <= name.last,
                draft.named() == name,
                drafted(draft, *self, position + 1),
            decreases name.last - position,
        ))]
        while position < name.last {
            position += 1;
            self.draft_at(&mut draft, position)?;
        }
        Ok(draft)
    }

    /// Give `draft` the rows at `position`, which is its next.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            old(draft).named().first <= position,
            drafted(*old(draft), *self, position as int),
        ensures
            r is Ok ==> final(draft).named() == old(draft).named()
                && drafted(*final(draft), *self, position + 1),
    ))]
    fn draft_at(&self, draft: &mut Draft, position: u64) -> Result<(), EngineError> {
        let mut column = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                column <= COLUMNS,
                draft.named() == old(draft).named(),
                forall|c: int| column <= c < COLUMNS ==> #[trigger] draft.rows(c) == old(draft).rows(c),
                forall|c: int| 0 <= c < column ==> #[trigger] draft.rows(c)
                    == old(draft).rows(c).push(self.shown(c, position)),
            decreases COLUMNS - column,
        ))]
        while column < COLUMNS {
            draft.push(column, self.row(column, position)?)?;
            column += 1;
        }
        Ok(())
    }

    /// Put `row` at `position`, or a tombstone. Returns the bytes of the
    /// row it takes the place of in memory.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self).inv(), column < COLUMNS,
        ensures
            final(self).inv(),
            final(self).segments.by_first@ == old(self).segments.by_first@,
            final(self).keeps(*old(self)),
            forall|c: int, p: u64| #![trigger final(self).shown(c, p)]
                0 <= c < COLUMNS ==> final(self).shown(c, p) == (if c == column && p == position {
                    seen(row)
                } else {
                    old(self).shown(c, p)
                }),
    ))]
    fn put(&mut self, column: usize, position: u64, row: Row) -> usize {
        match self.tail[column].insert(position, row) {
            Some(old) => bytes(&old),
            None => 0,
        }
    }

    /// Let go of the row of `column` at `position` if it is the very one
    /// that `written` has there: a segment holds it. Returns its bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            column < COLUMNS,
            written.tail@[column as int]@.contains_key(position)
                ==> old(self).segments.shown(column as int, position)
                    == seen(written.tail@[column as int]@[position]),
        ensures
            final(self).inv(),
            final(self).segments.by_first@ == old(self).segments.by_first@,
            alike(*final(self), *old(self)),
    ))]
    fn let_go(&mut self, column: usize, position: u64, written: &Layer) -> usize {
        let written_too = match (
            self.tail[column].get(position),
            written.tail[column].get(position),
        ) {
            (Some(now), Some(then)) => one_row(now, then),
            _ => false,
        };
        if !written_too {
            return 0;
        }
        match self.tail[column].remove(position) {
            Some(row) => bytes(&row),
            None => 0,
        }
    }

    /// Let go of the segments that end before `before`, and of the rows in
    /// memory at every position before it: what is shown there is nobody's
    /// to read any more. Returns the rows' bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures final(self).inv(), alike_from(*final(self), *old(self), before),
    ))]
    fn forget(&mut self, before: u64) -> usize {
        self.segments.forget(before);
        let mut gone = 0;
        let mut column = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                column <= COLUMNS,
                self.inv(),
                alike_from(*self, *old(self), before),
            decreases COLUMNS - column,
        ))]
        while column < COLUMNS {
            gone = self.forget_rows(column, before, gone);
            column += 1;
        }
        gone
    }

    /// Let go of the rows in memory of `column` before `before`. Returns
    /// their bytes and `gone`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(), column < COLUMNS,
        ensures final(self).inv(), alike_from(*final(self), *old(self), before),
    ))]
    fn forget_rows(&mut self, column: usize, before: u64, gone: usize) -> usize {
        let mut gone = gone;
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                column < COLUMNS,
                at <= before,
                self.inv(),
                alike_from(*self, *old(self), before),
            decreases before - at,
        ))]
        while at < before {
            let position = match self.tail[column].at_or_after(at) {
                Some((position, _)) if position < before => position,
                _ => return gone,
            };
            if let Some(row) = self.tail[column].remove(position) {
                gone = gone.saturating_add(bytes(&row));
            }
            at = position + 1;
        }
        gone
    }
}

/// Segments taken, and the rows they were written from: what the memory
/// still has of them is let go of a few positions at a time.
#[cfg_attr(
    verus_keep_ghost,
    verus_verify,
    verifier::allow(autoderive_clone_without_spec)
)]
#[derive(Clone, Debug)]
pub struct Settling {
    pub(super) written: Arc<Layer>,
    /// The positions left, as runs of a first and a last.
    pub(super) runs: VecDeque<(u64, u64)>,
}

/// A domain's executed history at one commit's stamp: the rows no segment
/// holds yet, or that changed since one was written, over the segments.
///
/// Cloning it copies a pointer a table.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, Default)]
pub struct History {
    pub(super) now: Layer,
    /// Bytes of the rows in memory.
    pub(super) bytes: usize,
    /// What the segments being written are written from. While it is here,
    /// no row leaves the memory.
    pub(super) writing: Option<Arc<Layer>>,
    pub(super) settling: Option<Settling>,
}

/// Segments written, each durable, and what they were written from.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub struct HistoryWritten {
    pub(super) from: Arc<Layer>,
    pub(super) segments: Vec<Arc<Segment>>,
}

/// Why segments written are not taken.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// They were written for no write that is out here: for another attach,
    /// or one given up.
    NotAsked,
    /// They don't fit the segments held.
    Misfit,
}

/// Write each of `runs` of `from`'s rows as a segment, durably: a first
/// writing, or the next generation of one held.
#[cfg_attr(verus_keep_ghost, verus_verify, verus_spec(r =>
    requires
        from.inv(),
        forall|i: int| 0 <= i < runs@.len() ==> (#[trigger] runs@[i]).0 <= runs@[i].1,
    ensures
        r matches Ok(written) ==> written.inv(),
))]
pub(super) fn write(
    store: &Arc<SegmentStore>,
    from: Arc<Layer>,
    runs: &[(u64, u64)],
) -> Result<HistoryWritten, EngineError> {
    let mut segments = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from.inv(),
            i <= runs@.len(),
            forall|i: int| 0 <= i < runs@.len() ==> (#[trigger] runs@[i]).0 <= runs@[i].1,
            forall|k: int| 0 <= k < segments@.len() ==> is_of(*#[trigger] segments@[k], *from),
        decreases runs@.len() - i,
    ))]
    while i < runs.len() {
        let (first, last) = runs[i];
        let generation = match from.segments.by_first.get(first) {
            Some(held) => held.name().generation.saturating_add(1),
            None => 0,
        };
        let name = SegmentName {
            first,
            last,
            generation,
        };
        segments.push(store.write(from.draft(name)?)?);
        i += 1;
    }
    Ok(HistoryWritten { from, segments })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl History {
    /// No row yet, over `segments`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires segments.inv(),
        ensures r.inv(), forall|c: int, p: u64| 0 <= c < COLUMNS ==> #[trigger] r.reads().shown(c, p) == segments.shown(c, p),
    ))]
    pub fn over(segments: Segments) -> Self {
        History {
            now: Layer::over(segments),
            bytes: 0,
            writing: None,
            settling: None,
        }
    }

    /// Put `row` at `position`, or a tombstone: a segment written or being
    /// written may hold a row there, which only a row over it hides.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(), column < COLUMNS,
        ensures
            final(self).inv(),
            stepped(old(self).reads(), final(self).reads(), Step::Put(column as int, position, seen(row))),
    ))]
    pub(super) fn put_row(&mut self, column: usize, position: u64, row: Row) {
        let added = bytes(&row);
        let gone = self.now.put(column, position, row);
        self.bytes = self.bytes.saturating_add(added).saturating_sub(gone);
    }

    /// Whether a write is out, or rows of the last are still being let go
    /// of: what they read must stay as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (self.writing is Some || self.settling is Some),
    ))]
    fn at_work(&self) -> bool {
        self.writing.is_some() || self.settling.is_some()
    }

    /// Begin a write of segments from the rows as they are: `None` while one
    /// is out, or the rows of the last are still being let go of.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self).inv(),
        ensures
            final(self).inv(),
            stepped(old(self).reads(), final(self).reads(), Step::Inside),
            r matches Some(from) ==> from.inv(),
    ))]
    pub(super) fn begin(&mut self) -> Option<Arc<Layer>> {
        if self.at_work() {
            return None;
        }
        let from = Arc::new(self.now.again());
        self.writing = Some(from.clone());
        Some(from)
    }

    /// The write that is out failed: its rows are still in memory.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures final(self).inv(), stepped(old(self).reads(), final(self).reads(), Step::Inside),
    ))]
    pub fn give_up(&mut self) {
        self.writing = None;
    }

    /// Let go of what lies before `before`: nobody reads there any more.
    /// What is not yet out of the way of a write, or of rows being let go
    /// of, stays, and a later call takes it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures final(self).inv(), stepped(old(self).reads(), final(self).reads(), Step::Forget(before)),
    ))]
    pub(super) fn forget(&mut self, before: u64) {
        if self.at_work() {
            return;
        }
        let gone = self.now.forget(before);
        self.bytes = self.bytes.saturating_sub(gone);
    }

    /// Take what the write that is out wrote: its segments go under the
    /// rows in memory, which are let go of as commits come
    /// ([`Self::settle`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(), written.inv(),
        ensures final(self).inv(), stepped(old(self).reads(), final(self).reads(), Step::Inside),
    ))]
    pub(super) fn take(&mut self, written: HistoryWritten) -> Result<(), Refused> {
        let ours = match &self.writing {
            Some(from) => one_thing(from, &written.from),
            None => false,
        };
        if !ours {
            return Err(Refused::NotAsked);
        }
        self.writing = None;
        let HistoryWritten { from, segments } = written;
        let mut runs: VecDeque<(u64, u64)> = VecDeque::new();
        let mut taken = Ok(());
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= segments@.len(),
                self.now.inv(),
                from.inv(),
                self.writing is None,
                self.settling is None,
                self.now.tail == old(self).now.tail,
                self.now.keeps(*from),
                alike(self.now, old(self).now),
                alike_under(self.now, *from),
                forall|k: int| 0 <= k < segments@.len() ==> is_of(*#[trigger] segments@[k], *from),
                forall|k: int| 0 <= k < runs@.len() ==> settles(self.now, *from, #[trigger] runs@[k]),
            decreases segments@.len() - i,
        ))]
        while i < segments.len() {
            let segment = &segments[i];
            let name = segment.name();
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self.now;
            }
            if self.now.segments.take(segment.clone()).is_err() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_same_segments(before, self.now);
                }
                taken = Err(Refused::Misfit);
                break;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_under(before, self.now, &from, segment);
            }
            runs.push_back((name.first, name.last));
            i += 1;
        }
        self.settling = Some(Settling {
            written: from,
            runs,
        });
        taken
    }

    /// Let go of the rows of up to `positions` positions that a segment
    /// holds just as the memory does. A row put since the segment's were
    /// read stays, over it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures final(self).inv(), stepped(old(self).reads(), final(self).reads(), Step::Inside),
    ))]
    pub fn settle(&mut self, positions: usize) {
        let mut left = positions;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant self.inv(), alike(self.now, old(self).now),
            decreases left,
        ))]
        while left > 0 && self.settle_one() {
            left -= 1;
        }
    }

    /// [`Self::settle`] of the next position. Returns whether there was one.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures final(self).inv(), alike(final(self).now, old(self).now),
    ))]
    fn settle_one(&mut self) -> bool {
        let Some(settling) = self.settling.take() else {
            return false;
        };
        let Settling { written, mut runs } = settling;
        let Some((position, last)) = runs.pop_front() else {
            return false;
        };
        let mut column = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                column <= COLUMNS,
                self.now.inv(),
                written.inv(),
                self.writing is None,
                self.settling is None,
                self.now.segments.by_first@ == old(self).now.segments.by_first@,
                alike(self.now, old(self).now),
                settles(old(self).now, *written, (position, last)),
            decreases COLUMNS - column,
        ))]
        while column < COLUMNS {
            let gone = self.now.let_go(column, position, &written);
            self.bytes = self.bytes.saturating_sub(gone);
            column += 1;
        }
        if position < last {
            runs.push_front((position + 1, last));
        }
        let left = runs.len();
        if position < last || left > 0 {
            self.settling = Some(Settling { written, runs });
        }
        true
    }
}
