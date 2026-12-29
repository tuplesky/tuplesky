//! The confirmation rounds of a leader's read barrier (task-d50, task-d58).
//!
//! A round asks the voters whether they still hold the leader's ballot. It
//! confirms once a slow quorum does, the leader counted as one of them.
use std::collections::{BTreeMap, BTreeSet};

use coord_collector::MonotonicMillis;
use coord_types::ids::{Ballot, ReplicaId};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use coord_consensus::keep_in_map;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// A confirmation round in flight.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
struct Round {
    ballot: Ballot,
    started: MonotonicMillis,
    confirmed_by: BTreeSet<ReplicaId>,
}

/// The rounds of a leader, and the last one that confirmed.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub struct Rounds {
    /// The number the next round takes. Rounds are numbered across
    /// ballots, so an answer to a round of another ballot never matches.
    next: u64,
    out: BTreeMap<u64, Round>,
    /// The highest round confirmed, and its ballot.
    confirmed: Option<(Ballot, u64)>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Rounds {
    /// No round yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r.inv(), r@ == Board::empty(),
    ))]
    fn default() -> Self {
        let rounds = Rounds {
            next: 0,
            out: BTreeMap::new(),
            confirmed: None,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rounds@.out =~= Map::empty());
        }
        rounds
    }
}

/// A round just started.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Started {
    /// Its number, which the voters answer it by.
    pub round: u64,
    /// Whether it confirmed as it started.
    pub confirmed: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Rounds {
    /// The number of the next round. What arrives now is covered by a round
    /// numbered so or higher.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.next))]
    pub fn next(&self) -> u64 {
        self.next
    }

    /// Whether a round of `ballot` numbered `after` or higher confirmed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.covers(ballot, after)))]
    pub fn covers(&self, ballot: Ballot, after: u64) -> bool {
        match self.confirmed {
            Some((of, round)) => of == ballot && round >= after,
            None => false,
        }
    }

    /// Start a round of `ballot`, unless one started within `spacing`
    /// milliseconds is out.
    ///
    /// Where the leader alone is a slow quorum (`slow_size` one, a
    /// single voter), the round confirms as it starts: nothing else's
    /// promise is needed, and none will come.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            r is None ==> final(self)@ == old(self)@ && (old(self)@.next == u64::MAX
                || !old(self)@.may_start(ballot, now@, spacing)),
            r matches Some(started) ==> {
                &&& old(self)@.may_start(ballot, now@, spacing)
                &&& started.round == old(self)@.next
                &&& started.confirmed == (slow_size <= 1)
                &&& final(self)@ == old(self)@.started(ballot, slow_size, now@)
            },
    ))]
    pub fn start(
        &mut self,
        ballot: Ballot,
        slow_size: usize,
        now: MonotonicMillis,
        spacing: u64,
    ) -> Option<Started> {
        if self.started_within(ballot, now, spacing) {
            return None;
        }
        let round = self.next;
        self.next = round.checked_add(1)?;
        let confirmed = slow_size <= 1;
        if confirmed {
            self.confirmed = Some((ballot, round));
        } else {
            self.out.insert(
                round,
                Round {
                    ballot,
                    started: now,
                    confirmed_by: BTreeSet::new(),
                },
            );
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.out =~= old(self)@.started(ballot, slow_size, now@).out);
        }
        Some(Started { round, confirmed })
    }

    /// Whether a round of `ballot` started within `spacing` is out.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == !self@.may_start(ballot, now@, spacing),
    ))]
    fn started_within(&self, ballot: Ballot, now: MonotonicMillis, spacing: u64) -> bool {
        let listed = self.out.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = listed.remaining();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all,
                lists(self.out@, all),
                forall|i: int| 0 <= i < iter.index() ==> !(#[trigger] all[i]).1@.is_recent(
                    ballot, now@, spacing),
        ))]
        for (_, round) in listed {
            if round.ballot == ballot && now.get().saturating_sub(round.started.get()) < spacing {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let n = *all[iter.index()].0;
                    assert(self@.out.contains_key(n));
                    assert(self@.out[n].is_recent(ballot, now@, spacing));
                }
                return true;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: u64| #[trigger] self@.out.contains_key(n)
                implies !self@.out[n].is_recent(ballot, now@, spacing) by {
                let i = choose|i: int| 0 <= i < all.len() && *(#[trigger] all[i]).0 == n;
                assert(!all[i].1@.is_recent(ballot, now@, spacing));
            }
        }
        false
    }

    /// When the youngest round of `ballot` that is out started.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures self@.youngest(ballot, r),
    ))]
    pub fn youngest(&self, ballot: Ballot) -> Option<MonotonicMillis> {
        let listed = self.out.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = listed.remaining();
        }
        let mut youngest: Option<MonotonicMillis> = None;
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all,
                lists(self.out@, all),
                forall|i: int| 0 <= i < iter.index() && (#[trigger] all[i]).1@.ballot == ballot
                    ==> no_later(all[i].1@.started, youngest),
                youngest matches Some(at) ==> exists|n: u64| self@.out.contains_key(n)
                    && (#[trigger] self@.out[n]).ballot == ballot && self@.out[n].started == at@,
        ))]
        for (_, round) in listed {
            if round.ballot != ballot {
                continue;
            }
            let later = match youngest {
                Some(at) => round.started.get() > at.get(),
                None => true,
            };
            if later {
                youngest = Some(round.started);
                #[cfg(verus_keep_ghost)]
                proof! {
                    let n = *all[iter.index()].0;
                    assert(self@.out.contains_key(n));
                    assert(self@.out[n].started == round.started@);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: u64| #[trigger] self@.out.contains_key(n)
                && self@.out[n].ballot == ballot implies no_later(self@.out[n].started, youngest) by {
                let i = choose|i: int| 0 <= i < all.len() && *(#[trigger] all[i]).0 == n;
                assert(all[i].1@.ballot == ballot);
            }
        }
        youngest
    }

    /// `from` confirmed `round` at `ballot`. The round confirms once
    /// `slow_size` voters have, the leader counted as one of them. Whether
    /// it is the highest confirmed now.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.answered(from, ballot, round, slow_size),
            r ==> final(self)@.confirmed == Some((ballot, round)),
            !r ==> final(self)@.confirmed == old(self)@.confirmed,
    ))]
    pub fn answered(
        &mut self,
        from: ReplicaId,
        ballot: Ballot,
        round: u64,
        slow_size: usize,
    ) -> bool {
        let Some(mut answered) = self.out.remove(&round) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.out@ =~= old(self).out@);
            }
            return false;
        };
        if answered.ballot != ballot || from == ballot.leader {
            self.out.insert(round, answered);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.out@ =~= old(self).out@);
            }
            return false;
        }
        answered.confirmed_by.insert(from);
        if answered.confirmed_by.len() < slow_size.saturating_sub(1) {
            self.out.insert(round, answered);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@.out =~= old(self)@.answered(from, ballot, round, slow_size).out);
            }
            return false;
        }
        // A later round confirming covers every read an earlier one
        // would have.
        keep_in_map(
            &mut self.out,
            specified!((r: bool => ensures r == (*n > round))
                |n: &u64, _asked: &Round| -> bool { *n > round }),
        );
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.out =~= old(self)@.answered(from, ballot, round, slow_size).out);
        }
        let highest = match self.confirmed {
            Some((of, at)) => of != ballot || at < round,
            None => true,
        };
        if highest {
            self.confirmed = Some((ballot, round));
        }
        highest
    }

    /// Forget the rounds of a ballot not led any more, and those older than
    /// `wait` milliseconds: one older than any read's wait is not going to
    /// answer one.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.aged(leads, now@, wait),
    ))]
    pub fn forget(&mut self, leads: Option<Ballot>, now: MonotonicMillis, wait: u64) {
        keep_in_map(
            &mut self.out,
            specified!((r: bool => ensures r == asked@.stays(leads, now@, wait))
            |_n: &u64, asked: &Round| -> bool {
                let led = match leads {
                    Some(ballot) => asked.ballot == ballot,
                    None => false,
                };
                led && now.get().saturating_sub(asked.started.get()) <= wait
            }),
        );
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.out =~= old(self)@.aged(leads, now@, wait).out);
        }
    }
}
