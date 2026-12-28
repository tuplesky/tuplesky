//! That what is said to be in the journal is there (task-d140; S8 of
//! TIP-0002).
#![allow(missing_docs)]

use coord_core::effect::BarrierId;
use coord_core::event::{StorageError, StorageEvent};
use coord_types::ids::ExecutionPosition;
use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_set_inv;

use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_core::effect::proof::barrier_id::lemma_ordered,
}

broadcast use laws;

/// The batches of a group.
pub ghost struct Barriers {
    pub all: Set<BarrierId>,
    pub unjournaled: Set<BarrierId>,
}

/// A group handed off, whose last command is at `position`.
pub ghost struct Group {
    pub position: u64,
    pub batches: Barriers,
    pub released: bool,
}

impl Barriers {
    pub open spec fn empty() -> Barriers {
        Barriers { all: Set::empty(), unjournaled: Set::empty() }
    }

    pub open spec fn submits(self, barrier: BarrierId) -> Barriers {
        Barriers { all: self.all.insert(barrier), unjournaled: self.unjournaled.insert(barrier) }
    }

    /// Only the word that a batch is in the journal changes anything: a
    /// failure, whatever its class, doesn't.
    pub open spec fn notes(self, event: StorageEvent) -> Barriers {
        match event {
            StorageEvent::JournalDurable { barrier_id, .. } => Barriers {
                unjournaled: self.unjournaled.remove(barrier_id),
                ..self
            },
            _ => self,
        }
    }

    pub open spec fn journaled(self) -> bool {
        self.unjournaled == Set::<BarrierId>::empty()
    }
}

impl Group {
    pub open spec fn notes(self, event: StorageEvent) -> Group {
        Group { batches: self.batches.notes(event), ..self }
    }
}

impl View for Batches {
    type V = Barriers;

    open(in crate::apply::flights) spec fn view(&self) -> Barriers {
        Barriers { all: self.all@, unjournaled: self.unjournaled@ }
    }
}

impl Batches {
    pub open(in crate::apply::flights) spec fn inv(self) -> bool {
        &&& btree_set_inv(&self.all)
        &&& btree_set_inv(&self.unjournaled)
    }
}

impl<W> View for Flight<W> {
    type V = Group;

    open(in crate::apply::flights) spec fn view(&self) -> Group {
        Group { position: self.position@, batches: self.batches@, released: self.released }
    }
}

impl<W> View for Flights<W> {
    type V = Seq<Group>;

    open(in crate::apply::flights) spec fn view(&self) -> Seq<Group> {
        self.flights@.map_values(|flight: Flight<W>| flight@)
    }
}

impl<W> Flights<W> {
    pub open(in crate::apply::flights) spec fn inv(self) -> bool {
        forall|i: int| 0 <= i < self.flights@.len() ==> (#[trigger] self.flights@[i]).batches.inv()
    }

    pub open(in crate::apply::flights) spec fn work_of(self, i: int) -> W {
        self.flights@[i].work
    }
}

pub open spec fn loses(event: StorageEvent, barriers: Set<BarrierId>) -> bool {
    match event {
        StorageEvent::Failed { barrier_id, error } => error is DefinitelyNotCommitted
            && barriers.contains(barrier_id),
        _ => false,
    }
}

pub open spec fn noted(groups: Seq<Group>, event: StorageEvent) -> Seq<Group> {
    groups.map_values(|group: Group| group.notes(event))
}

pub open spec fn number(position: Option<ExecutionPosition>) -> Option<u64> {
    match position {
        Some(position) => Some(position@),
        None => None,
    }
}

pub open spec fn at_most(position: u64, through: Option<u64>) -> bool {
    match through {
        Some(through) => position <= through,
        None => false,
    }
}

/// How many of `groups`, the first `from` of which count, are in the journal
/// one after another.
pub open spec fn journaled(groups: Seq<Group>, committed: Option<u64>, from: int) -> int
    decreases groups.len() - from,
{
    if 0 <= from < groups.len() && (at_most(groups[from].position, committed)
        || groups[from].batches.journaled()) {
        journaled(groups, committed, from + 1)
    } else {
        from
    }
}

/// This group's rows are visible to a confirmed read. The release
/// bit is immaterial to every journal and landing predicate.
pub open spec fn eligible(g: Group, committed: Option<u64>) -> bool {
    at_most(g.position, committed) || g.batches.journaled() || g.released
}

pub open spec fn readable(groups: Seq<Group>, committed: Option<u64>, from: int) -> int
    decreases groups.len() - from,
{
    if 0 <= from < groups.len() && eligible(groups[from], committed) {
        readable(groups, committed, from + 1)
    } else {
        from
    }
}

/// The position that the first `n` of `groups` reach.
pub open spec fn reached(groups: Seq<Group>, committed: Option<u64>, n: int) -> Option<u64>
    decreases n,
{
    if n <= 0 {
        committed
    } else {
        let before = reached(groups, committed, n - 1);
        if at_most(groups[n - 1].position, before) {
            before
        } else {
            Some(groups[n - 1].position)
        }
    }
}

proof fn lemma_reached(groups: Seq<Group>, committed: Option<u64>, n: int)
    requires
        0 <= n <= groups.len(),
        in_order(groups),
    ensures
        n == 0 ==> reached(groups, committed, n) == committed,
        forall|position: u64| #[trigger]
            at_most(position, reached(groups, committed, n)) ==> at_most(position, committed) || (n
                > 0 && position <= groups[n - 1].position),
    decreases n,
{
    if n > 0 {
        lemma_reached(groups, committed, n - 1);
    }
}

proof fn lemma_journaled(groups: Seq<Group>, committed: Option<u64>, from: int)
    requires
        0 <= from <= groups.len(),
    ensures
        from <= journaled(groups, committed, from) <= groups.len(),
        forall|i: int|
            from <= i < journaled(groups, committed, from) ==> at_most(
                (#[trigger] groups[i]).position,
                committed,
            ) || groups[i].batches.journaled(),
    decreases groups.len() - from,
{
    if from < groups.len() && (at_most(groups[from].position, committed)
        || groups[from].batches.journaled()) {
        lemma_journaled(groups, committed, from + 1);
    }
}

pub open spec fn in_order(groups: Seq<Group>) -> bool {
    forall|i: int, j: int|
        0 <= i < j < groups.len() ==> (#[trigger] groups[i]).position < (
        #[trigger] groups[j]).position
}

// ---- A run of the applier ----
/// A command that was executed at `position`, in the batch under `barrier`.
pub ghost struct Execution {
    pub position: u64,
    pub barrier: BarrierId,
}

/// What an applier has executed, and what it knows of it.
pub ghost struct Applied {
    pub log: Seq<Execution>,
    /// The batches that are in the journal, whether the applier knows or not.
    pub journal: Set<BarrierId>,
    /// The open group, and the position of its last command.
    pub open: Barriers,
    pub last: Option<u64>,
    pub groups: Seq<Group>,
    pub committed: Option<u64>,
}

pub ghost enum Move {
    /// The next command is executed in the open group.
    Execute(Execution),
    /// The open group is handed off.
    HandOff(bool),
    /// A batch gets into the journal.
    Append(BarrierId),
    /// The applier hears a storage fact.
    Note(StorageEvent),
    /// It sees that the projection has committed through a position.
    Commit(u64),
    /// The oldest group handed off is committed, and forgotten.
    Land,
}

impl Applied {
    pub open spec fn begins(committed: Option<u64>) -> Applied {
        Applied {
            log: Seq::empty(),
            journal: Set::empty(),
            open: Barriers::empty(),
            last: None,
            groups: Seq::empty(),
            committed,
        }
    }

    pub open spec fn may(self, m: Move) -> bool {
        match m {
            Move::Execute(new) => {
                &&& !at_most(new.position, self.committed)
                &&& forall|i: int|
                    0 <= i < self.log.len() ==> (#[trigger] self.log[i]).position < new.position
            },
            Move::HandOff(_) => self.last is Some,
            Move::Append(_) => true,
            Move::Note(StorageEvent::JournalDurable { barrier_id, .. }) => self.journal.contains(
                barrier_id,
            ),
            Move::Note(_) => true,
            Move::Commit(through) => forall|i: int|
                0 <= i < self.log.len() && (#[trigger] self.log[i]).position <= through
                    ==> self.journal.contains(self.log[i].barrier),
            Move::Land => self.groups.len() > 0 && at_most(self.groups[0].position, self.committed),
        }
    }

    pub open spec fn moved(self, m: Move) -> Applied {
        match m {
            Move::Execute(new) => Applied {
                log: self.log.push(new),
                open: self.open.submits(new.barrier),
                last: Some(new.position),
                ..self
            },
            Move::HandOff(released) => Applied {
                groups: self.groups.push(
                    Group { position: self.last->0, batches: self.open, released },
                ),
                open: Barriers::empty(),
                last: None,
                ..self
            },
            Move::Append(barrier) => Applied { journal: self.journal.insert(barrier), ..self },
            Move::Note(event) => Applied {
                open: self.open.notes(event),
                groups: noted(self.groups, event),
                ..self
            },
            Move::Commit(through) => Applied {
                committed: if at_most(through, self.committed) {
                    self.committed
                } else {
                    Some(through)
                },
                ..self
            },
            Move::Land => Applied { groups: self.groups.skip(1), ..self },
        }
    }

    /// Group `g` awaits the batch of the execution at `i`.
    pub open spec fn awaits(self, i: int, g: int) -> bool {
        &&& 0 <= g < self.groups.len()
        &&& self.groups[g].batches.unjournaled.contains(self.log[i].barrier)
        &&& self.log[i].position <= self.groups[g].position
        &&& g > 0 ==> self.groups[g - 1].position < self.log[i].position
    }

    /// The open group awaits the batch of the execution at `i`.
    pub open spec fn open_awaits(self, i: int) -> bool {
        &&& self.open.unjournaled.contains(self.log[i].barrier)
        &&& self.last is Some
        &&& self.groups.len() > 0 ==> self.groups.last().position < self.log[i].position
    }

    pub open spec fn accounted(self, i: int) -> bool {
        ||| self.journal.contains(self.log[i].barrier)
        ||| !at_most(self.log[i].position, self.committed) && (self.open_awaits(i) || exists|g: int|
         #[trigger]
            self.awaits(i, g))
    }

    /// Group `g` ends with a command that was executed.
    pub open spec fn ends(self, g: int) -> bool {
        exists|i: int|
            0 <= i < self.log.len() && (#[trigger] self.log[i]).position == self.groups[g].position
    }

    pub open spec fn holds(self) -> bool {
        &&& in_order(self.groups)
        &&& forall|i: int| 0 <= i < self.log.len() ==> #[trigger] self.accounted(i)
        &&& forall|i: int, j: int|
            0 <= i < j < self.log.len() ==> (#[trigger] self.log[i]).position < (
            #[trigger] self.log[j]).position
        &&& forall|g: int| 0 <= g < self.groups.len() ==> #[trigger] self.ends(g)
        &&& self.last is Some ==> self.log.len() > 0 && self.log.last().position == self.last->0
            && (self.groups.len() > 0 ==> self.groups.last().position < self.last->0)
    }

    /// The position that every group handed off up to is in the journal.
    pub open spec fn journaled_through(self) -> Option<u64> {
        reached(self.groups, self.committed, journaled(self.groups, self.committed, 0))
    }
}

pub open spec fn run(begin: Applied, moves: Seq<Move>) -> Option<Applied>
    decreases moves.len(),
{
    if moves.len() == 0 {
        Some(begin)
    } else {
        match run(begin, moves.drop_last()) {
            Some(now) if now.may(moves.last()) => Some(now.moved(moves.last())),
            _ => None,
        }
    }
}

/// The last group ends before whatever is executed next.
proof fn lemma_ends_before(now: Applied, new: Execution)
    requires
        now.holds(),
        now.may(Move::Execute(new)),
        now.groups.len() > 0,
    ensures
        now.groups.last().position < new.position,
{
    let g = now.groups.len() - 1;
    assert(now.ends(g));
    let k = choose|k: int|
        0 <= k < now.log.len() && (#[trigger] now.log[k]).position == now.groups[g].position;
    assert(now.log[k].position < new.position);
}

/// What was accounted for still is.
proof fn lemma_stays_accounted(now: Applied, m: Move, i: int)
    requires
        now.holds(),
        now.may(m),
        0 <= i < now.log.len(),
    ensures
        now.moved(m).accounted(i),
{
    let next = now.moved(m);
    assert(now.accounted(i));
    assert(next.log[i] == now.log[i]);
    if !now.journal.contains(now.log[i].barrier) {
        if now.open_awaits(i) {
            match m {
                Move::HandOff(_) => {
                    assert(now.log[i].position <= now.log.last().position);
                    assert(next.awaits(i, now.groups.len() as int));
                },
                _ => {
                    assert(next.open_awaits(i) || next.journal.contains(next.log[i].barrier));
                },
            }
        } else {
            let g = choose|g: int| #[trigger] now.awaits(i, g);
            match m {
                Move::Land => {
                    assert(g > 0);
                    assert(next.awaits(i, g - 1));
                },
                _ => {
                    assert(next.awaits(i, g) || next.journal.contains(next.log[i].barrier));
                },
            }
        }
    }
}

/// Each group still ends with a command that was executed.
proof fn lemma_still_ends(now: Applied, m: Move, g: int)
    requires
        now.holds(),
        now.may(m),
        0 <= g < now.moved(m).groups.len(),
    ensures
        now.moved(m).ends(g),
{
    let next = now.moved(m);
    if m is HandOff && g == now.groups.len() {
        assert(next.log[next.log.len() - 1].position == next.groups[g].position);
    } else {
        let old = if m is Land {
            g + 1
        } else {
            g
        };
        assert(now.ends(old));
        let i = choose|i: int|
            0 <= i < now.log.len() && (#[trigger] now.log[i]).position == now.groups[old].position;
        assert(next.log[i].position == next.groups[g].position);
    }
}

proof fn lemma_moved(now: Applied, m: Move)
    requires
        now.holds(),
        now.may(m),
    ensures
        now.moved(m).holds(),
{
    let next = now.moved(m);
    if let Move::Execute(new) = m {
        if now.groups.len() > 0 {
            lemma_ends_before(now, new);
        }
        assert(next.open_awaits(now.log.len() as int));
    }
    assert forall|i: int| 0 <= i < next.log.len() implies #[trigger] next.accounted(i) by {
        if i < now.log.len() {
            lemma_stays_accounted(now, m, i);
        }
    }
    assert forall|g: int| 0 <= g < next.groups.len() implies #[trigger] next.ends(g) by {
        lemma_still_ends(now, m, g);
    }
}

proof fn lemma_run(committed: Option<u64>, moves: Seq<Move>)
    requires
        run(Applied::begins(committed), moves) is Some,
    ensures
        run(Applied::begins(committed), moves)->0.holds(),
    decreases moves.len(),
{
    if moves.len() > 0 {
        lemma_run(committed, moves.drop_last());
        lemma_moved(run(Applied::begins(committed), moves.drop_last())->0, moves.last());
    }
}

/// Every command that was executed at or below the position that
/// `Flights::journaled` gives is in the journal, whatever happened since the
/// applier began: groups that were handed off, storage facts in any order,
/// failures among them, and commits of the projection.
pub proof fn theorem_what_is_said_to_be_journaled_is(
    committed: Option<u64>,
    moves: Seq<Move>,
    i: int,
)
    requires
        run(Applied::begins(committed), moves) is Some,
    ensures
        ({
            let now = run(Applied::begins(committed), moves)->0;
            0 <= i < now.log.len() && at_most(now.log[i].position, now.journaled_through())
                ==> now.journal.contains(now.log[i].barrier)
        }),
{
    let now = run(Applied::begins(committed), moves)->0;
    lemma_run(committed, moves);
    let n = journaled(now.groups, now.committed, 0);
    lemma_journaled(now.groups, now.committed, 0);
    lemma_reached(now.groups, now.committed, n);
    if 0 <= i < now.log.len() && at_most(now.log[i].position, now.journaled_through())
        && !now.journal.contains(now.log[i].barrier) {
        assert(now.accounted(i));
        if !now.open_awaits(i) {
            let g = choose|g: int| #[trigger] now.awaits(i, g);
            assert(g >= n);
        }
    }
}

proof fn lemma_readable(groups: Seq<Group>, committed: Option<u64>, from: int)
    requires
        0 <= from <= groups.len(),
    ensures
        from <= readable(groups, committed, from) <= groups.len(),
        forall|i: int|
            from <= i < readable(groups, committed, from) ==> eligible(
                #[trigger] groups[i],
                committed,
            ),
    decreases groups.len() - from,
{
    if from < groups.len() && eligible(groups[from], committed) {
        lemma_readable(groups, committed, from + 1);
    }
}

/// Through a confirmed read's frontier, every execution not in the
/// journal belongs to a closed group with final releases. An open group,
/// a later released group beyond a gap, or a failed append alone cannot
/// provide this justification. The separate journal theorem above holds
/// for either value of the release flag on every hand-off.
pub proof fn theorem_readable_execution_has_evidence(
    committed: Option<u64>,
    moves: Seq<Move>,
    i: int,
)
    requires
        run(Applied::begins(committed), moves) is Some,
    ensures
        ({
            let now = run(Applied::begins(committed), moves)->0;
            let n = readable(now.groups, now.committed, 0);
            0 <= i < now.log.len() && at_most(
                now.log[i].position,
                reached(now.groups, now.committed, n),
            ) ==> now.journal.contains(now.log[i].barrier) || exists|g: int|
                0 <= g < n && #[trigger] now.awaits(i, g) && now.groups[g].released
        }),
{
    let now = run(Applied::begins(committed), moves)->0;
    lemma_run(committed, moves);
    let n = readable(now.groups, now.committed, 0);
    lemma_readable(now.groups, now.committed, 0);
    lemma_reached(now.groups, now.committed, n);
    if 0 <= i < now.log.len() && at_most(now.log[i].position, reached(now.groups, now.committed, n))
        && !now.journal.contains(now.log[i].barrier) {
        assert(now.accounted(i));
        assert(!now.open_awaits(i));
        let g = choose|g: int| #[trigger] now.awaits(i, g);
        assert(g < n);
        assert(eligible(now.groups[g], now.committed));
        assert(now.groups[g].released);
    }
}

} // verus!
