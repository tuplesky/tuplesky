//! That a history kept in memory and segments reads as one table (task-d117,
//! step 4).
#![allow(missing_docs)]

use std::sync::Arc;

use vstd::prelude::*;

use super::super::file::{COLUMNS, Draft, Segment, SegmentName};
use super::super::rows::{Row, told};
use super::*;

verus! {

/// What a row in memory tells a reader.
pub open spec fn seen(row: Row) -> Option<Seq<u8>> {
    match row {
        Some(row) => Some(row@),
        None => None,
    }
}

impl SegmentName {
    pub open spec fn covers(self, position: u64) -> bool {
        self.first <= position <= self.last
    }
}

/// `segment` holds, at each of its positions, what `layer` shows there.
pub open spec fn copies(segment: Segment, layer: Layer) -> bool {
    forall|c: int, p: u64|
        #![trigger segment.holds(c, p)]
        0 <= c < COLUMNS && segment.named().covers(p) ==> segment.holds(c, p) == layer.shown(c, p)
}

/// `draft` was given what `layer` shows at each position before `end`.
pub open spec fn drafted(draft: Draft, layer: Layer, end: int) -> bool {
    forall|c: int|
        #![trigger draft.rows(c)]
        0 <= c < COLUMNS ==> {
            &&& draft.rows(c).len() == end - draft.named().first
            &&& forall|i: int|
                #![trigger draft.rows(c)[i]]
                0 <= i < draft.rows(c).len() ==> draft.rows(c)[i] == layer.shown(
                    c,
                    (draft.named().first + i) as u64,
                )
        }
}

/// `segment` was written of `layer`.
pub open spec fn is_of(segment: Segment, layer: Layer) -> bool {
    segment.named().first <= segment.named().last && copies(segment, layer)
}

/// The segment of `by_first` from `first` holds `position`.
pub open spec fn held_by(by_first: Map<u64, Arc<Segment>>, first: u64, position: u64) -> bool {
    by_first.contains_key(first) && by_first[first].named().covers(position)
}

/// The row of `column` that the segments `by_first` show at `position`.
pub open spec fn row_in(by_first: Map<u64, Arc<Segment>>, column: int, position: u64) -> Option<
    Seq<u8>,
> {
    if exists|f: u64| #[trigger] held_by(by_first, f, position) {
        by_first[choose|f: u64| #[trigger] held_by(by_first, f, position)].holds(column, position)
    } else {
        None
    }
}

impl Segments {
    /// Each is under its first position, and each ends before the next
    /// begins.
    pub open(in crate::history) spec fn inv(self) -> bool {
        &&& forall|f: u64| #[trigger]
            self.by_first@.contains_key(f) ==> {
                &&& self.by_first@[f].named().first == f
                &&& f <= self.by_first@[f].named().last
            }
        &&& forall|f: u64, g: u64|
            #![trigger self.by_first@.contains_key(f), self.by_first@.contains_key(g)]
            self.by_first@.contains_key(f) && self.by_first@.contains_key(g) && f < g
                ==> self.by_first@[f].named().last < g
    }

    /// The row of `column` they show at `position`.
    pub open(in crate::history) spec fn shown(self, column: int, position: u64) -> Option<Seq<u8>> {
        row_in(self.by_first@, column, position)
    }

    /// `last` is the last position they hold.
    pub open(in crate::history) spec fn ends_at(self, last: Option<u64>) -> bool {
        match last {
            Some(last) => {
                &&& exists|f: u64| #[trigger] self.by_first@.contains_key(f)
                &&& forall|f: u64| #[trigger]
                    self.by_first@.contains_key(f) ==> self.by_first@[f].named().last <= last
            },
            None => forall|f: u64| !#[trigger] self.by_first@.contains_key(f),
        }
    }

    /// Between two segments next to each other, or past the last, none has
    /// a row.
    pub(super) proof fn lemma_gap(self, position: u64, back: bool, next: Option<u64>)
        requires
            self.inv(),
            forall|f: u64| !#[trigger] held_by(self.by_first@, f, position),
            match next {
                Some(first) => self.by_first@.contains_key(first) && if back {
                    first <= position && forall|x: u64|
                        first < x <= position ==> !#[trigger] self.by_first@.contains_key(x)
                } else {
                    first >= position && forall|x: u64|
                        position <= x < first ==> !#[trigger] self.by_first@.contains_key(x)
                },
                None => if back {
                    forall|x: u64| x <= position ==> !#[trigger] self.by_first@.contains_key(x)
                } else {
                    forall|x: u64| position <= x ==> !#[trigger] self.by_first@.contains_key(x)
                },
            },
        ensures
            ({
                let r = match next {
                    Some(first) if back => Some(self.by_first@[first].named().last),
                    _ => next,
                };
                &&& next_of(r, position, back)
                &&& forall|c: int, p: u64| #[trigger]
                    self.shown(c, p) is None || !passed(r, position, back, p)
            }),
    {
        let r = match next {
            Some(first) if back => Some(self.by_first@[first].named().last),
            _ => next,
        };
        if next is Some {
            assert(!held_by(self.by_first@, next->0, position));
        }
        assert forall|c: int, p: u64| passed(r, position, back, p) implies #[trigger] self.shown(
            c,
            p,
        ) is None by {
            assert forall|f: u64| !#[trigger] held_by(self.by_first@, f, p) by {
                if held_by(self.by_first@, f, p) {
                    assert(!held_by(self.by_first@, f, position));
                    if next is Some {
                        assert(self.by_first@.contains_key(next->0));
                    }
                }
            }
        }
    }

    /// One segment at most holds a position.
    pub(super) proof fn lemma_one_holds(self, first: u64, position: u64)
        requires
            self.inv(),
            held_by(self.by_first@, first, position),
        ensures
            forall|f: u64| #[trigger] held_by(self.by_first@, f, position) ==> f == first,
            forall|c: int|
                #![trigger self.shown(c, position)]
                self.shown(c, position) == self.by_first@[first].holds(c, position),
    {
    }
}

/// A segment laid over, or past, those there were.
pub(super) proof fn lemma_taken(before: Segments, after: Segments, segment: Arc<Segment>)
    requires
        before.inv(),
        after.inv(),
        after.by_first@ == before.by_first@.insert(segment.named().first, segment),
        before.by_first@.contains_key(segment.named().first)
            ==> before.by_first@[segment.named().first].named().last == segment.named().last,
    ensures
        forall|c: int, p: u64|
            #![trigger after.shown(c, p)]
            after.shown(c, p) == (if segment.named().covers(p) {
                segment.holds(c, p)
            } else {
                before.shown(c, p)
            }),
{
    let first = segment.named().first;
    assert forall|c: int, p: u64|
        #![trigger after.shown(c, p)]
        after.shown(c, p) == (if segment.named().covers(p) {
            segment.holds(c, p)
        } else {
            before.shown(c, p)
        }) by {
        if segment.named().covers(p) {
            assert(held_by(after.by_first@, first, p));
            after.lemma_one_holds(first, p);
        } else {
            assert forall|f: u64|
                held_by(before.by_first@, f, p) == #[trigger] held_by(after.by_first@, f, p) by {}
            if exists|f: u64| held_by(before.by_first@, f, p) {
                let f = choose|f: u64| held_by(before.by_first@, f, p);
                before.lemma_one_holds(f, p);
                assert(held_by(after.by_first@, f, p));
                after.lemma_one_holds(f, p);
            }
        }
    }
}

/// `after` is what is left of `before` with some segments gone, each of
/// which ends before `end`.
pub open spec fn left_from(
    before: Map<u64, Arc<Segment>>,
    after: Map<u64, Arc<Segment>>,
    end: u64,
) -> bool {
    &&& forall|f: u64| #[trigger]
        after.contains_key(f) ==> before.contains_key(f) && after[f] == before[f]
    &&& forall|f: u64| #[trigger]
        before.contains_key(f) && !after.contains_key(f) ==> before[f].named().last < end
}

/// From `end` on, what is left shows what there was.
pub(super) proof fn lemma_left_shows_the_same(before: Segments, after: Segments, end: u64)
    requires
        before.inv(),
        after.inv(),
        left_from(before.by_first@, after.by_first@, end),
    ensures
        forall|c: int, p: u64|
            #![trigger after.shown(c, p)]
            p >= end ==> after.shown(c, p) == before.shown(c, p),
{
    assert forall|c: int, p: u64| #![trigger after.shown(c, p)] p >= end implies after.shown(c, p)
        == before.shown(c, p) by {
        assert forall|f: u64|
            held_by(before.by_first@, f, p) == #[trigger] held_by(after.by_first@, f, p) by {
            if held_by(before.by_first@, f, p) {
                assert(before.by_first@.contains_key(f));
            }
        }
        if exists|f: u64| held_by(before.by_first@, f, p) {
            let f = choose|f: u64| held_by(before.by_first@, f, p);
            before.lemma_one_holds(f, p);
            assert(held_by(after.by_first@, f, p));
            after.lemma_one_holds(f, p);
        }
    }
}

/// `r` is `position` or past it, on the side a walk goes to.
pub open spec fn next_of(r: Option<u64>, position: u64, back: bool) -> bool {
    r matches Some(at) ==> if back {
        at <= position
    } else {
        at >= position
    }
}

/// A walk from `position` to `r` passes over `p`.
pub open spec fn passed(r: Option<u64>, position: u64, back: bool, p: u64) -> bool {
    if back {
        p <= position && (r matches Some(at) ==> at < p)
    } else {
        p >= position && (r matches Some(at) ==> p < at)
    }
}

impl Layer {
    pub open(in crate::history) spec fn inv(self) -> bool {
        self.segments.inv()
    }

    /// The row of `column` a reader sees at `position`.
    pub open(in crate::history) spec fn shown(self, column: int, position: u64) -> Option<Seq<u8>> {
        if self.tail@[column]@.contains_key(position) {
            seen(self.tail@[column]@[position])
        } else {
            self.segments.shown(column, position)
        }
    }

    /// It has a word on every row that `earlier` has one on.
    pub open(in crate::history) spec fn keeps(self, earlier: Layer) -> bool {
        forall|c: int, p: u64|
            #![trigger self.tail@[c]@.contains_key(p)]
            #![trigger earlier.tail@[c]@.contains_key(p)]
            0 <= c < COLUMNS && earlier.tail@[c]@.contains_key(p) ==> self.tail@[c]@.contains_key(p)
    }
}

/// A reader sees the same in both.
pub open spec fn alike(a: Layer, b: Layer) -> bool {
    forall|c: int, p: u64|
        #![trigger a.shown(c, p)]
        #![trigger b.shown(c, p)]
        0 <= c < COLUMNS ==> a.shown(c, p) == b.shown(c, p)
}

/// A reader that asks for nothing before `first` sees the same in both.
pub open spec fn alike_from(a: Layer, b: Layer, first: u64) -> bool {
    forall|c: int, p: u64|
        #![trigger a.shown(c, p)]
        #![trigger b.shown(c, p)]
        0 <= c < COLUMNS && p >= first ==> a.shown(c, p) == b.shown(c, p)
}

/// Where `now` has no word, it shows what `from` does.
pub open(in crate::history) spec fn alike_under(now: Layer, from: Layer) -> bool {
    forall|c: int, p: u64|
        #![trigger now.segments.shown(c, p)]
        0 <= c < COLUMNS && !now.tail@[c]@.contains_key(p) ==> now.segments.shown(c, p)
            == from.shown(c, p)
}

/// At each position of `run`, what `from` had in memory `now`'s segments
/// show.
pub open(in crate::history) spec fn settles(now: Layer, from: Layer, run: (u64, u64)) -> bool {
    run.0 <= run.1 && forall|c: int, p: u64|
        #![trigger from.tail@[c]@.contains_key(p)]
        0 <= c < COLUMNS && run.0 <= p <= run.1 && from.tail@[c]@.contains_key(p)
            ==> now.segments.shown(c, p) == seen(from.tail@[c]@[p])
}

/// Nothing changed but the pointers.
pub(super) proof fn lemma_same_segments(before: Layer, after: Layer)
    requires
        after.tail == before.tail,
        after.segments.by_first@ == before.segments.by_first@,
    ensures
        alike(after, before),
        forall|c: int, p: u64| #[trigger] after.segments.shown(c, p) == before.segments.shown(c, p),
        forall|from: Layer| #[trigger] alike_under(before, from) ==> alike_under(after, from),
        forall|from: Layer, run: (u64, u64)| #[trigger]
            settles(before, from, run) ==> settles(after, from, run),
{
    assert forall|from: Layer| #[trigger] alike_under(before, from) implies alike_under(
        after,
        from,
    ) by {
        assert forall|c: int, p: u64|
            #![trigger after.segments.shown(c, p)]
            0 <= c < COLUMNS && !after.tail@[c]@.contains_key(p) implies after.segments.shown(c, p)
            == from.shown(c, p) by {
            assert(before.segments.shown(c, p) == from.shown(c, p));
        }
    }
}

/// A segment written of `from`, taken: nothing shown changes, and its rows
/// may be let go of.
pub(super) proof fn lemma_under(before: Layer, after: Layer, from: &Layer, segment: &Segment)
    requires
        is_of(*segment, *from),
        before.keeps(*from),
        alike_under(before, *from),
        after.tail == before.tail,
        forall|c: int, p: u64|
            #![trigger after.segments.shown(c, p)]
            after.segments.shown(c, p) == (if segment.named().covers(p) {
                segment.holds(c, p)
            } else {
                before.segments.shown(c, p)
            }),
    ensures
        alike(after, before),
        alike_under(after, *from),
        settles(after, *from, (segment.named().first, segment.named().last)),
        forall|run: (u64, u64)| #[trigger]
            settles(before, *from, run) ==> settles(after, *from, run),
{
    assert forall|c: int, p: u64| 0 <= c < COLUMNS implies #[trigger] after.shown(c, p)
        == before.shown(c, p) by {
        if segment.named().covers(p) {
            assert(segment.holds(c, p) == from.shown(c, p));
        }
    }
}

impl Settling {
    pub open(in crate::history) spec fn inv(self, now: Layer) -> bool {
        forall|k: int|
            0 <= k < self.runs@.len() ==> settles(now, *self.written, #[trigger] self.runs@[k])
    }
}

impl HistoryWritten {
    /// Each segment was written of the rows it says.
    pub open(in crate::history) spec fn inv(self) -> bool {
        &&& self.from.inv()
        &&& forall|k: int|
            0 <= k < self.segments@.len() ==> is_of(*#[trigger] self.segments@[k], *self.from)
    }
}

impl History {
    /// What it reads as.
    pub open(in crate::history) spec fn reads(self) -> Layer {
        self.now
    }

    /// While segments are being written, every row they are written from is
    /// in memory still, and the segments under it are the same.
    pub open(in crate::history) spec fn inv(self) -> bool {
        &&& self.now.inv()
        &&& self.writing matches Some(from) ==> {
            &&& from.inv()
            &&& self.settling is None
            &&& self.now.keeps(*from)
            &&& self.now.segments.by_first@ == from.segments.by_first@
        }
        &&& self.settling matches Some(settling) ==> {
            &&& settling.written.inv()
            &&& settling.inv(self.now)
        }
    }
}

/// What can happen to a history.
pub ghost enum Step {
    /// A row of a column is put at a position, or a tombstone.
    Put(int, u64, Option<Seq<u8>>),
    /// A write of segments begins, fails or is taken, or rows are let go of.
    Inside,
    /// What lies before a position is forgotten: nobody asks for it again.
    Forget(u64),
}

/// What a reader sees after `step`: nothing `Inside` shows, and nothing
/// from its position on does of `Forget`.
pub open spec fn stepped(before: Layer, after: Layer, step: Step) -> bool {
    match step {
        Step::Put(column, position, row) => forall|c: int, p: u64|
            #![trigger after.shown(c, p)]
            0 <= c < COLUMNS ==> after.shown(c, p) == (if c == column && p == position {
                row
            } else {
                before.shown(c, p)
            }),
        Step::Inside => alike(after, before),
        Step::Forget(first) => alike_from(after, before, first),
    }
}

/// The position before which something was forgotten: nothing, at zero.
pub open spec fn forgotten(steps: Seq<Step>) -> u64
    decreases steps.len(),
{
    if steps.len() == 0 {
        0
    } else {
        let before = forgotten(steps.drop_last());
        match steps.last() {
            Step::Forget(first) if first > before => first,
            _ => before,
        }
    }
}

/// The table that `steps` make of the rows `start`: only what is put
/// changes it.
pub open spec fn table(start: spec_fn(int, u64) -> Option<Seq<u8>>, steps: Seq<Step>) -> spec_fn(
    int,
    u64,
) -> Option<Seq<u8>>
    decreases steps.len(),
{
    if steps.len() == 0 {
        start
    } else {
        let before = table(start, steps.drop_last());
        match steps.last() {
            Step::Put(column, position, row) => |c: int, p: u64|
                if c == column && p == position {
                    row
                } else {
                    before(c, p)
                },
            Step::Inside | Step::Forget(_) => before,
        }
    }
}

/// What is put, in order.
pub open spec fn puts(steps: Seq<Step>) -> Seq<Step>
    decreases steps.len(),
{
    if steps.len() == 0 {
        steps
    } else if steps.last() is Put {
        puts(steps.drop_last()).push(steps.last())
    } else {
        puts(steps.drop_last())
    }
}

/// `states` is a run of a history through `steps`.
pub open spec fn runs_through(states: Seq<Layer>, steps: Seq<Step>) -> bool {
    &&& states.len() == steps.len() + 1
    &&& forall|i: int|
        0 <= i < steps.len() ==> stepped(states[i], states[i + 1], #[trigger] steps[i])
}

/// A history reads as the one table its puts make, whatever was written,
/// taken and let go of between them, from where nothing was forgotten on.
pub proof fn theorem_history_is_one_table(states: Seq<Layer>, steps: Seq<Step>)
    requires
        runs_through(states, steps),
    ensures
        forall|c: int, p: u64|
            #![trigger states.last().shown(c, p)]
            0 <= c < COLUMNS && p >= forgotten(steps) ==> states.last().shown(c, p) == table(
                |c: int, p: u64| states[0].shown(c, p),
                steps,
            )(c, p),
    decreases steps.len(),
{
    if steps.len() > 0 {
        let (earlier, last) = (states.drop_last(), steps.len() - 1);
        assert forall|i: int| 0 <= i < steps.drop_last().len() implies stepped(
            earlier[i],
            earlier[i + 1],
            #[trigger] steps.drop_last()[i],
        ) by {
            assert(steps.drop_last()[i] == steps[i]);
        }
        theorem_history_is_one_table(earlier, steps.drop_last());
        assert(stepped(states[last], states[last + 1], steps[last]));
    }
}

proof fn lemma_only_puts_count(start: spec_fn(int, u64) -> Option<Seq<u8>>, steps: Seq<Step>)
    ensures
        table(start, steps) == table(start, puts(steps)),
    decreases steps.len(),
{
    if steps.len() > 0 {
        lemma_only_puts_count(start, steps.drop_last());
        if steps.last() is Put {
            assert(puts(steps).drop_last() =~= puts(steps.drop_last()));
        }
    }
}

/// A boot reads what the node it follows did: a history laid from an image
/// that shows the same, and given the same rows from the journal, whatever
/// either wrote to segments meanwhile, from where neither forgot anything
/// on.
pub proof fn theorem_a_boot_reads_the_same(
    lived: Seq<Layer>,
    lived_steps: Seq<Step>,
    booted: Seq<Layer>,
    booted_steps: Seq<Step>,
)
    requires
        runs_through(lived, lived_steps),
        runs_through(booted, booted_steps),
        alike(lived[0], booted[0]),
        puts(lived_steps) == puts(booted_steps),
    ensures
        alike_from(
            lived.last(),
            booted.last(),
            if forgotten(lived_steps) > forgotten(booted_steps) {
                forgotten(lived_steps)
            } else {
                forgotten(booted_steps)
            },
        ),
{
    theorem_history_is_one_table(lived, lived_steps);
    theorem_history_is_one_table(booted, booted_steps);
    lemma_only_puts_count(|c: int, p: u64| lived[0].shown(c, p), lived_steps);
    lemma_only_puts_count(|c: int, p: u64| booted[0].shown(c, p), booted_steps);
    lemma_same_start(
        |c: int, p: u64| lived[0].shown(c, p),
        |c: int, p: u64| booted[0].shown(c, p),
        puts(lived_steps),
    );
}

proof fn lemma_same_start(
    a: spec_fn(int, u64) -> Option<Seq<u8>>,
    b: spec_fn(int, u64) -> Option<Seq<u8>>,
    steps: Seq<Step>,
)
    requires
        forall|c: int, p: u64| 0 <= c < COLUMNS ==> #[trigger] a(c, p) == b(c, p),
    ensures
        forall|c: int, p: u64|
            0 <= c < COLUMNS ==> #[trigger] table(a, steps)(c, p) == table(b, steps)(c, p),
    decreases steps.len(),
{
    if steps.len() > 0 {
        lemma_same_start(a, b, steps.drop_last());
        let (before_a, before_b) = (table(a, steps.drop_last()), table(b, steps.drop_last()));
        assert forall|c: int, p: u64| 0 <= c < COLUMNS implies #[trigger] table(a, steps)(c, p)
            == table(b, steps)(c, p) by {
            assert(before_a(c, p) == before_b(c, p));
        }
    }
}

} // verus!
