//! Which execution groups are in the journal (task-d63, task-d90 point 2).
//!
//! The commands of a group were reported applied before their batches were
//! journaled. What they led to goes out by what is known of the group here:
//! its results once every batch of it is in the journal, and the rest once
//! the projection holds it.
use std::collections::{BTreeSet, VecDeque};

use coord_core::effect::BarrierId;
use coord_core::event::{StorageError, StorageEvent};
use coord_types::ids::ExecutionPosition;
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
/// Whether `event` says that one of `barriers` will never be journaled.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires btree_set_inv(barriers),
    ensures r == loses(*event, barriers@),
))]
pub fn lost(event: &StorageEvent, barriers: &BTreeSet<BarrierId>) -> bool {
    match event {
        StorageEvent::Failed {
            barrier_id,
            error: StorageError::DefinitelyNotCommitted,
        } => barriers.contains(barrier_id),
        _ => false,
    }
}

/// The batches of one execution group.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub struct Batches {
    all: BTreeSet<BarrierId>,
    /// Those not yet reported `JournalDurable`.
    unjournaled: BTreeSet<BarrierId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Batches {
    /// None yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r.inv(), r@ == Barriers::empty()))]
    pub fn new() -> Self {
        Batches {
            all: BTreeSet::new(),
            unjournaled: BTreeSet::new(),
        }
    }

    /// The group's next batch was submitted under `barrier`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures final(self).inv(), final(self)@ == old(self)@.submits(barrier),
    ))]
    pub fn submit(&mut self, barrier: BarrierId) {
        self.all.insert(barrier);
        self.unjournaled.insert(barrier);
    }

    /// The barriers of all of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures btree_set_inv(r), r@ == self@.all,
    ))]
    pub const fn all(&self) -> &BTreeSet<BarrierId> {
        &self.all
    }

    /// Whether each of them is in the journal.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.journaled(),
    ))]
    pub fn journaled(&self) -> bool {
        self.unjournaled.is_empty()
    }

    /// Take a storage fact, of these batches or of others.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures final(self).inv(), final(self)@ == old(self)@.notes(*event),
    ))]
    pub fn note(&mut self, event: &StorageEvent) {
        if let StorageEvent::JournalDurable { barrier_id, .. } = event {
            self.unjournaled.remove(barrier_id);
        }
    }
}

/// A group handed off to the store's materializer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Flight<W> {
    /// The position of its last command.
    position: ExecutionPosition,
    batches: Batches,
    /// Every application in this group had its final release, and none
    /// changed authorization.
    released: bool,
    /// What the applier keeps of it.
    pub work: W,
}

/// The groups handed off and not yet known to have materialized, oldest
/// first.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Flights<W> {
    flights: VecDeque<Flight<W>>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<W> Flights<W> {
    /// None.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r.inv(), r@ == Seq::<Group>::empty()))]
    pub fn new() -> Self {
        let r = Flights {
            flights: VecDeque::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(r@ =~= Seq::empty());
        }
        r
    }

    /// How many there are.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.len()))]
    pub fn len(&self) -> usize {
        self.flights.len()
    }

    /// A group whose last command is at `position` is handed off, after
    /// every group here.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            batches.inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.push(Group { position: position@, batches: batches@, released }),
    ))]
    pub fn hand_off(
        &mut self,
        position: ExecutionPosition,
        batches: Batches,
        released: bool,
        work: W,
    ) {
        self.flights.push_back(Flight {
            position,
            batches,
            released,
            work,
        });
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.push(Group { position: position@, batches: batches@, released }));
        }
    }

    /// Whether `event` says that a batch of one of them will never be
    /// journaled.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == exists|i: int|
            0 <= i < self@.len() && loses(*event, #[trigger] self@[i].batches.all),
    ))]
    pub fn lose(&self, event: &StorageEvent) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                i <= self@.len(),
                forall|k: int| 0 <= k < i ==> !loses(*event, #[trigger] self@[k].batches.all),
            decreases self@.len() - i,
        ))]
        while i < self.flights.len() {
            if lost(event, &self.flights[i].batches.all) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(loses(*event, self@[i as int].batches.all));
                }
                return true;
            }
            i += 1;
        }
        false
    }

    /// Take a storage fact, of their batches or of others.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures final(self).inv(), final(self)@ == noted(old(self)@, *event),
    ))]
    pub fn note(&mut self, event: &StorageEvent) {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                i <= self@.len(),
                self@.len() == old(self)@.len(),
                forall|k: int| 0 <= k < i ==> #[trigger] self@[k] == old(self)@[k].notes(*event),
                forall|k: int| i <= k < self@.len() ==> #[trigger] self@[k] == old(self)@[k],
            decreases self@.len() - i,
        ))]
        while i < self.flights.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self.flights@;
                let ghost was = self@;
            }
            self.flights[i].batches.note(event);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|k: int| 0 <= k < before.len() && k != i implies #[trigger]
                    self.flights@[k] == before[k] by {}
                assert(self@[i as int] == before[i as int]@.notes(*event));
                assert(self@ =~= was.update(i as int, was[i as int].notes(*event)));
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= noted(old(self)@, *event));
        }
    }

    /// How many of the oldest are in the journal, if the projection has
    /// committed through `committed`, and the position they reach: the last
    /// one's, or `committed`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            r.0 == journaled(self@, number(committed), 0),
            r.0 <= self@.len(),
            number(r.1) == reached(self@, number(committed), r.0 as int),
    ))]
    pub fn journaled(
        &self,
        committed: Option<ExecutionPosition>,
    ) -> (usize, Option<ExecutionPosition>) {
        let mut through = committed;
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                i <= self@.len(),
                journaled(self@, number(committed), i as int) == journaled(
                    self@,
                    number(committed),
                    0,
                ),
                number(through) == reached(self@, number(committed), i as int),
            ensures
                i == journaled(self@, number(committed), 0),
            decreases self@.len() - i,
        ))]
        while i < self.flights.len() {
            let flight = &self.flights[i];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@[i as int] == flight@);
            }
            let position = flight.position;
            if !landed(committed, position) && !flight.batches.journaled() {
                break;
            }
            if !landed(through, position) {
                through = Some(position);
            }
            i += 1;
        }
        (i, through)
    }

    /// For a confirmed read and its output authorization. Stop at the first gap, even if
    /// later groups have already been released. A release is never used
    /// as evidence of persistence by `journaled`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            r.0 == readable(self@, number(committed)),
            number(r.1) == reached(self@, number(committed), r.0 as int),
            r.0 <= self@.len(),
            forall|i: int| journaled(self@, number(committed), 0) <= i < r.0 ==> (#[trigger] self@[i]).released,
    ))]
    pub fn readable(
        &self,
        committed: Option<ExecutionPosition>,
    ) -> (usize, Option<ExecutionPosition>) {
        let (mut n, mut through) = self.journaled(committed);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                0 <= journaled(self@, number(committed), 0) <= n <= self@.len(),
                released_end(self@, n as int) == readable(self@, number(committed)),
                number(through) == reached(self@, number(committed), n as int),
                forall|i: int| journaled(self@, number(committed), 0) <= i < n ==> (#[trigger] self@[i]).released,
            ensures
                n == readable(self@, number(committed)),
            decreases self@.len() - n,
        ))]
        while n < self.flights.len() {
            let group = &self.flights[n];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@[n as int] == group@);
            }
            if !group.released {
                break;
            }
            if !landed(through, group.position) {
                through = Some(group.position);
            }
            n += 1;
        }
        (n, through)
    }

    /// Take the oldest, if the projection has committed `through` it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self).inv(),
        ensures
            final(self).inv(),
            if old(self)@.len() > 0 && old(self)@[0].position <= through@ {
                r == Some(old(self).work_of(0)) && final(self)@ == old(self)@.skip(1)
            } else {
                r is None && final(self)@ == old(self)@
            },
    ))]
    pub fn land(&mut self, through: ExecutionPosition) -> Option<W> {
        #[cfg(verus_keep_ghost)]
        proof! {
            if self@.len() > 0 {
                assert(self@[0] == self.flights@[0]@);
            }
        }
        if self.len() == 0 || self.flights[0].position.get() > through.get() {
            return None;
        }
        let first = self.flights.pop_front();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.skip(1));
        }
        match first {
            Some(flight) => Some(flight.work),
            None => None,
        }
    }
}

/// Whether what the projection committed through reaches `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == at_most(position@, number(committed))))]
fn landed(committed: Option<ExecutionPosition>, position: ExecutionPosition) -> bool {
    match committed {
        Some(committed) => position.get() <= committed.get(),
        None => false,
    }
}

impl<W> Flight<W> {
    /// The position of its last command.
    pub const fn position(&self) -> ExecutionPosition {
        self.position
    }
}

impl<W> Flights<W> {
    /// Each, oldest first.
    pub fn iter(&self) -> impl Iterator<Item = &Flight<W>> {
        self.flights.iter()
    }

    /// The one handed off last.
    pub fn last_mut(&mut self) -> Option<(ExecutionPosition, &mut W)> {
        self.flights
            .back_mut()
            .map(|flight| (flight.position, &mut flight.work))
    }
}
