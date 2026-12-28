//! The catch-up reserve (task-d172): a leader slows the domain while a
//! voter that can reach it lags, so that the voter closes its lag, for a
//! bounded time.
//!
//! Each voter reports how far it has executed beside its freshness ask,
//! every half allowance (`ProgressV1`). The leader keeps, for each voter
//! that reports:
//!
//! - **behind**: since when it has been more than [`ReserveLimits::lag`]
//!   commands short of the leader's own executed position;
//! - **its catch-up rate**: the commands it executed a second between two
//!   reports while behind, smoothed;
//! - **the reserve**: once it has been behind for
//!   [`ReserveLimits::behind_for`], the domain's admission rate is lowered
//!   to [`ReserveLimits::share`] of that catch-up rate, never below
//!   [`ReserveLimits::floor`] of the rate the domain runs at otherwise:
//!   the configured domain rate, or with none, the rate the leader
//!   proposed at while the voter fell behind;
//! - **the bound**: a reserve that has run [`ReserveLimits::bound`]
//!   without the voter closing its lag ends, and that voter takes no
//!   reserve again until it is back within the lag. The domain goes back
//!   to full speed one fault short, as it would have run without the
//!   reserve, and says so.
//!
//! A voter that stops reporting, cut off by a partition or stopped, is
//! forgotten after [`ReserveLimits::stale`]: its reserve lifts, and it
//! starts over once it reports again, so the reserve runs only while the
//! voter can actually catch up. Every number here is a first guess, to be
//! set from the partition cell's runs.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use coord_types::ids::ReplicaId;

/// The reserve's numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReserveLimits {
    /// Commands a voter may be behind the leader before it counts as
    /// lagging: one command table.
    pub lag: u64,
    /// How long a voter is behind before the reserve starts.
    pub behind_for: Duration,
    /// The domain's rate under the reserve, in percent of the lagging
    /// voter's catch-up rate.
    pub share: u32,
    /// The least the reserve lowers the domain's rate to, in percent of
    /// the rate it runs at otherwise.
    pub floor: u32,
    /// The longest one voter's reserve runs.
    pub bound: Duration,
    /// How long without a report before a voter is forgotten.
    pub stale: Duration,
}

impl ReserveLimits {
    /// The design notes' first guesses (#390 row B): one table of `lag`
    /// commands for 30 s, 80% of the catch-up rate, a floor of 25%, at
    /// most 10 minutes, and a voter forgotten after 10 s without a report
    /// (four of its asks at the default allowance).
    pub const fn with_table(lag: u64) -> Self {
        ReserveLimits {
            lag,
            behind_for: Duration::from_secs(30),
            share: 80,
            floor: 25,
            bound: Duration::from_secs(600),
            stale: Duration::from_secs(10),
        }
    }
}

/// What a report changed, for the leader's log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReserveChange {
    /// A reserve started for `voter`, `behind` commands short.
    Started {
        /// The lagging voter.
        voter: ReplicaId,
        /// Commands it was behind.
        behind: u64,
    },
    /// `voter` closed its lag; its reserve, if it had one, lifted.
    Closed {
        /// The voter.
        voter: ReplicaId,
    },
    /// `voter`'s reserve ran its bound with the voter still `behind`.
    Expired {
        /// The voter.
        voter: ReplicaId,
        /// Commands it was still behind.
        behind: u64,
    },
}

#[derive(Clone, Copy, Debug)]
struct Track {
    /// The last report: when, and how far the voter had executed.
    last: (Instant, u64),
    /// Since when it has been behind, and the leader's proposals then.
    behind: Option<(Instant, u64)>,
    /// Commands a second it executed while behind, smoothed.
    catch_up: Option<f64>,
    /// When its reserve started, if one runs.
    reserve: Option<Instant>,
    /// Its reserve ran out; none again until it closes its lag.
    expired: bool,
    /// Commands it is behind now.
    lag: u64,
    /// The rate the domain ran at while it fell behind, at the reserve's
    /// start, where no domain rate is configured.
    measured: Option<f64>,
}

/// The leader's catch-up reserve.
#[derive(Clone, Debug)]
pub struct CatchUpReserve {
    limits: ReserveLimits,
    voters: BTreeMap<ReplicaId, Track>,
    started: u64,
    expired: u64,
}

impl CatchUpReserve {
    /// A reserve with `limits` and nobody tracked.
    pub const fn new(limits: ReserveLimits) -> Self {
        CatchUpReserve {
            limits,
            voters: BTreeMap::new(),
            started: 0,
            expired: 0,
        }
    }

    /// The reserve's numbers.
    pub const fn limits(&self) -> &ReserveLimits {
        &self.limits
    }

    /// Reserves started since the voter started.
    pub const fn started(&self) -> u64 {
        self.started
    }

    /// Reserves that ran their bound since the voter started.
    pub const fn expired(&self) -> u64 {
        self.expired
    }

    /// Forget every voter: this replica stopped leading, or leads a new
    /// ballot.
    pub fn clear(&mut self) {
        self.voters.clear();
    }

    /// The voters a reserve now runs for, each with its lag.
    pub fn lagging(&self, now: Instant) -> Vec<(ReplicaId, u64)> {
        self.voters
            .iter()
            .filter(|(_, t)| t.reserve.is_some() && !self.stale(t, now))
            .map(|(v, t)| (*v, t.lag))
            .collect()
    }

    fn stale(&self, t: &Track, now: Instant) -> bool {
        now.saturating_duration_since(t.last.0) > self.limits.stale
    }

    /// `voter` reports it has executed through `executed` at `now`, with
    /// this leader at `leader_executed` and `entered` commands proposed
    /// from submissions since it began leading.
    pub fn report(
        &mut self,
        voter: ReplicaId,
        executed: u64,
        leader_executed: u64,
        entered: u64,
        now: Instant,
    ) -> Option<ReserveChange> {
        let lag = leader_executed.saturating_sub(executed);
        let limits = self.limits;
        let stale_before = self.voters.get(&voter).is_some_and(|t| self.stale(t, now));
        let fresh = Track {
            last: (now, executed),
            behind: None,
            catch_up: None,
            reserve: None,
            expired: false,
            lag,
            measured: None,
        };
        let t = self.voters.entry(voter).or_insert(fresh);
        if stale_before {
            // Back from a partition: it starts over.
            *t = fresh;
        }
        let (at, was) = t.last;
        t.last = (now, executed);
        t.lag = lag;
        if lag <= limits.lag {
            let had = t.behind.is_some() || t.expired;
            t.behind = None;
            t.catch_up = None;
            t.reserve = None;
            t.expired = false;
            t.measured = None;
            return had.then_some(ReserveChange::Closed { voter });
        }
        let Some((since, entered_then)) = t.behind else {
            t.behind = Some((now, entered));
            return None;
        };
        let elapsed = now.saturating_duration_since(at).as_secs_f64();
        if elapsed > 0.0 {
            let rate = executed.saturating_sub(was) as f64 / elapsed;
            t.catch_up = Some(t.catch_up.map_or(rate, |r| 0.75 * r + 0.25 * rate));
        }
        if t.expired {
            return None;
        }
        match t.reserve {
            None if now.saturating_duration_since(since) >= limits.behind_for => {
                t.reserve = Some(now);
                let over = now.saturating_duration_since(since).as_secs_f64();
                t.measured =
                    (over > 0.0).then(|| entered.saturating_sub(entered_then) as f64 / over);
                self.started += 1;
                Some(ReserveChange::Started { voter, behind: lag })
            }
            Some(start) if now.saturating_duration_since(start) >= limits.bound => {
                t.reserve = None;
                t.expired = true;
                self.expired += 1;
                Some(ReserveChange::Expired { voter, behind: lag })
            }
            _ => None,
        }
    }

    /// The domain's admission rate under the reserve at `now`, if one
    /// runs: for each voter under it, its share of that voter's catch-up
    /// rate, at least the floor of `base` (the configured domain rate, or
    /// with none, the rate measured as it fell behind), and the least of
    /// those. `None` where no reserve runs, so the domain runs at `base`.
    pub fn rate(&self, base: Option<u32>, now: Instant) -> Option<u32> {
        let limits = self.limits;
        self.voters
            .values()
            .filter(|t| t.reserve.is_some() && !self.stale(t, now))
            .filter_map(|t| {
                let otherwise = base.map(f64::from).or(t.measured)?;
                let floor = otherwise * f64::from(limits.floor) / 100.0;
                let share = t.catch_up.unwrap_or(0.0) * f64::from(limits.share) / 100.0;
                let rate = share.max(floor).min(otherwise).max(1.0);
                Some(rate.round() as u32)
            })
            .min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(i: u8) -> ReplicaId {
        ReplicaId([i; 16])
    }

    fn limits() -> ReserveLimits {
        ReserveLimits::with_table(1000)
    }

    /// A voter 5,000 behind that executes 800 a second, against a domain
    /// rate of 1,000: the reserve starts after 30 s behind, at 80% of 800,
    /// and lifts once the voter is back within a table.
    #[test]
    fn a_lagging_voter_slows_the_domain_until_it_is_back() {
        let t0 = Instant::now();
        let mut reserve = CatchUpReserve::new(limits());
        let at = |s: u64| t0 + Duration::from_secs(s);
        assert_eq!(reserve.report(r(2), 0, 5000, 0, at(0)), None);
        let mut executed = 0;
        let mut change = None;
        for s in (5..=30).step_by(5) {
            executed += 4000;
            change = reserve.report(r(2), executed, executed + 5000, 0, at(s));
            if s < 30 {
                assert_eq!(change, None, "at {s} s");
                assert_eq!(reserve.rate(Some(1000), at(s)), None);
            }
        }
        assert_eq!(
            change,
            Some(ReserveChange::Started {
                voter: r(2),
                behind: 5000
            })
        );
        assert_eq!(reserve.rate(Some(1000), at(30)), Some(640));
        assert_eq!(reserve.lagging(at(30)), vec![(r(2), 5000)]);
        // Back within a table: the reserve lifts.
        assert_eq!(
            reserve.report(r(2), executed + 4500, executed + 5000, 0, at(35)),
            Some(ReserveChange::Closed { voter: r(2) })
        );
        assert_eq!(reserve.rate(Some(1000), at(35)), None);
        assert_eq!(reserve.started(), 1);
    }

    /// The reserve never lowers the domain below the floor, a quarter of
    /// its rate, however slowly the voter catches up; with no domain rate
    /// configured, the floor is a quarter of what the leader proposed as
    /// the voter fell behind.
    #[test]
    fn the_floor_holds_and_falls_back_to_the_measured_rate() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut reserve = CatchUpReserve::new(limits());
        for s in (0..30).step_by(5) {
            reserve.report(r(1), 0, 9000, s * 2000, at(s));
        }
        // 30 s behind, nothing executed; 60,000 proposed meanwhile, 2,000/s.
        reserve.report(r(1), 0, 9000, 60_000, at(30));
        assert_eq!(reserve.rate(Some(1000), at(30)), Some(250));
        assert_eq!(reserve.rate(None, at(30)), Some(500));
    }

    /// A reserve runs at most its bound; the voter then takes none again
    /// until it closes its lag.
    #[test]
    fn a_reserve_ends_at_its_bound() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut reserve = CatchUpReserve::new(limits());
        let mut change = None;
        for s in (0..=640).step_by(5) {
            let c = reserve.report(r(3), 0, 5000, 0, at(s));
            if c.is_some() {
                change = c;
            }
            if s == 30 {
                assert!(matches!(change, Some(ReserveChange::Started { .. })));
            }
        }
        assert_eq!(
            change,
            Some(ReserveChange::Expired {
                voter: r(3),
                behind: 5000
            })
        );
        assert_eq!(reserve.rate(Some(1000), at(640)), None);
        assert_eq!((reserve.started(), reserve.expired()), (1, 1));
        // Back within a table, and behind again: a new reserve can run.
        assert_eq!(
            reserve.report(r(3), 5000, 5000, 0, at(645)),
            Some(ReserveChange::Closed { voter: r(3) })
        );
    }

    /// A voter that stops reporting, partitioned, lifts its reserve after
    /// the stale bound, and starts over when it reports again.
    #[test]
    fn a_voter_that_stops_reporting_lifts_its_reserve() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut reserve = CatchUpReserve::new(limits());
        for s in (0..=30).step_by(5) {
            reserve.report(r(4), 0, 5000, 0, at(s));
        }
        assert_eq!(reserve.rate(Some(1000), at(30)), Some(250));
        assert_eq!(reserve.rate(Some(1000), at(41)), None, "stale");
        // Back: behind again from now, so no reserve for 30 s.
        assert_eq!(reserve.report(r(4), 0, 5000, 0, at(60)), None);
        assert_eq!(reserve.rate(Some(1000), at(60)), None);
    }
}
