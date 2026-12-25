//! What a read or a freshness ask waits for at the leader (task-d50, #320).
//!
//! Both are due on the same two conditions, each seen at one of the leader's
//! pumps: a round started after they arrived has confirmed, and after that
//! everything the leader had proposed when they arrived has executed. The
//! position they are answered at is what the leader had executed then.
use coord_collector::MonotonicMillis;
use coord_types::ids::{Ballot, ExecutionPosition};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::rounds::Rounds;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

/// What a read or an ask the leader holds waits for.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub struct Wait {
    ballot: Ballot,
    /// Its read index.
    index: u64,
    /// The first round that started after it arrived.
    after_round: u64,
    arrived: MonotonicMillis,
    /// When a round started after it arrived was first seen confirmed.
    confirmed_at: Option<MonotonicMillis>,
    /// When everything below its index had also executed.
    due_at: Option<MonotonicMillis>,
    /// What the leader had executed then.
    required: Option<ExecutionPosition>,
}

/// Where a [`Wait`] stands at a pump.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// It is to be answered at this position, or later.
    Due(ExecutionPosition),
    /// It waits still.
    Waits,
    /// It can't be answered any more.
    Lapsed(Lapse),
}

/// Why a [`Wait`] can't be answered any more.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lapse {
    /// The leader leads its ballot no more.
    NotLeading,
    /// It waited too long.
    Expired,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Wait {
    /// What arrives at the leader of `ballot` now waits for: a round not
    /// started yet, and `index`, the leader's read index.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r@ == Ticket::new(ballot, index, rounds@.next, now@),
    ))]
    pub fn new(ballot: Ballot, index: u64, rounds: &Rounds, now: MonotonicMillis) -> Self {
        Wait {
            ballot,
            index,
            after_round: rounds.next(),
            arrived: now,
            confirmed_at: None,
            due_at: None,
            required: None,
        }
    }

    /// Whether it is of `ballot` and arrived after the last round started,
    /// so that it needs one of its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (self@.ballot == ballot && self@.after_round >= rounds@.next),
    ))]
    pub fn needs_a_round(&self, ballot: Ballot, rounds: &Rounds) -> bool {
        self.ballot == ballot && self.after_round >= rounds.next()
    }

    /// Whether, and why, it can't be answered any more: its ballot is not
    /// the one led, or it waited longer than `limit` milliseconds.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == self@.lapses(leads, now@, limit),
    ))]
    fn lapse(&self, leads: Option<Ballot>, now: MonotonicMillis, limit: u64) -> Option<Lapse> {
        let led = match leads {
            Some(ballot) => ballot == self.ballot,
            None => false,
        };
        if !led {
            Some(Lapse::NotLeading)
        } else if now.get().saturating_sub(self.arrived.get()) > limit {
            Some(Lapse::Expired)
        } else {
            None
        }
    }

    /// Move it along at a pump of the leader of `leads`, and say where it
    /// stands. `executed_below` says whether everything the leader proposed
    /// below an index has executed, and `executed_through` how far it has
    /// executed. The position is fixed the first time both conditions hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            executed_below.requires((old(self)@.index,)),
        ensures
            exists|executed: bool| #[trigger] old(self)@.advanced(
                rounds@,
                Pump { leads, now: now@, limit, executed, through: executed_through },
                executed_below,
                final(self)@,
                r,
            ),
    ))]
    pub fn advance<F: Fn(u64) -> bool>(
        &mut self,
        leads: Option<Ballot>,
        rounds: &Rounds,
        now: MonotonicMillis,
        limit: u64,
        executed_below: F,
        executed_through: ExecutionPosition,
    ) -> Standing {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost asked = |executed: bool| Pump {
                leads, now: now@, limit, executed, through: executed_through,
            };
        }
        if let Some(lapse) = self.lapse(leads, now, limit) {
            let lapsed = Standing::Lapsed(lapse);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(old(self)@.advanced(rounds@, asked(false), executed_below, self@, lapsed));
            }
            return lapsed;
        }
        if self.confirmed_at.is_none() && rounds.covers(self.ballot, self.after_round) {
            self.confirmed_at = Some(now);
        }
        if let Some(at) = self.required {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(old(self)@.advanced(rounds@, asked(false), executed_below, self@,
                    Standing::Due(at)));
            }
            return Standing::Due(at);
        }
        if self.confirmed_at.is_some() && executed_below(self.index) {
            self.required = Some(executed_through);
            self.due_at = Some(now);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(old(self)@.advanced(rounds@, asked(true), executed_below, self@,
                    Standing::Due(executed_through)));
            }
            return Standing::Due(executed_through);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(old(self)@.advanced(rounds@, asked(false), executed_below, self@,
                Standing::Waits));
        }
        Standing::Waits
    }

    /// The position to answer it at, or later, once it is due.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.required))]
    pub fn required(&self) -> Option<ExecutionPosition> {
        self.required
    }

    /// When it arrived.
    #[cfg(test)]
    pub fn arrived(&self) -> MonotonicMillis {
        self.arrived
    }

    /// Its ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.ballot))]
    pub fn ballot(&self) -> Ballot {
        self.ballot
    }

    /// The milliseconds from its arrival until its round was seen
    /// confirmed, until it was due, and until `now`; none for what has not
    /// happened.
    pub fn waited(&self, now: MonotonicMillis) -> [u64; 3] {
        let since = |at: Option<MonotonicMillis>| match at {
            Some(at) => at.get().saturating_sub(self.arrived.get()),
            None => 0,
        };
        [
            since(self.confirmed_at),
            since(self.due_at),
            since(Some(now)),
        ]
    }
}
