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
    /// What it executed while behind and over how long, each smoothed
    /// with the same weights: their quotient is its catch-up rate. Kept
    /// apart so two reports a moment apart weigh as the moment they
    /// cover, not as a quarter of the rate (#476 review).
    catch_up: Option<(f64, f64)>,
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

/// A voter marked for replacement (task-d173): its reserve ran its bound
/// without it closing its lag.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replace {
    /// When its reserve ran out, by the leader's clock.
    pub since: Instant,
    /// Commands it was behind at its last report.
    pub behind: u64,
}

/// The leader's catch-up reserve.
#[derive(Clone, Debug)]
pub struct CatchUpReserve {
    limits: ReserveLimits,
    voters: BTreeMap<ReplicaId, Track>,
    /// Voters marked for replacement (task-d173). Kept while this replica
    /// leads the ballot, through a voter's silence, until it closes its
    /// lag.
    replace: BTreeMap<ReplicaId, Replace>,
    /// Ends found by a report rather than a tick, handed out by the next
    /// [`Self::tick`].
    ended: Vec<ReserveChange>,
    started: u64,
    expired: u64,
}

impl CatchUpReserve {
    /// A reserve with `limits` and nobody tracked.
    pub const fn new(limits: ReserveLimits) -> Self {
        CatchUpReserve {
            limits,
            voters: BTreeMap::new(),
            replace: BTreeMap::new(),
            ended: Vec::new(),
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
        self.replace.clear();
        self.ended.clear();
    }

    /// The voters marked for replacement (task-d173): each ran its
    /// reserve out without closing its lag, and has not closed it since.
    /// A voter behind what its peers can still send it (task-d32's case)
    /// makes no progress under its reserve, so it is marked the same way,
    /// at the reserve's bound.
    pub const fn replace(&self) -> &BTreeMap<ReplicaId, Replace> {
        &self.replace
    }

    /// The voters a reserve now runs for, each with its lag.
    pub fn lagging(&self, now: Instant) -> Vec<(ReplicaId, u64)> {
        self.voters
            .iter()
            .filter(|(_, t)| self.active(t, now))
            .map(|(v, t)| (*v, t.lag))
            .collect()
    }

    fn stale(&self, t: &Track, now: Instant) -> bool {
        now.saturating_duration_since(t.last.0) > self.limits.stale
    }

    /// Whether `t`'s reserve holds the domain at `now`: started, within
    /// its bound by the leader's clock, and its voter still reporting.
    /// [`Self::rate`] and [`Self::lagging`] read only this (#476 review).
    fn active(&self, t: &Track, now: Instant) -> bool {
        t.reserve
            .is_some_and(|start| now.saturating_duration_since(start) < self.limits.bound)
            && !self.stale(t, now)
    }

    /// Move the reserves on to `now` by the leader's clock: end each that
    /// has run its bound, once, whether or not its voter reported since,
    /// and forget each voter that stopped reporting. Returns the ends,
    /// for the log, with those a report found since the last tick.
    pub fn tick(&mut self, now: Instant) -> Vec<ReserveChange> {
        let mut ended = std::mem::take(&mut self.ended);
        let voters: Vec<ReplicaId> = self.voters.keys().copied().collect();
        ended.extend(voters.into_iter().filter_map(|v| self.end(v, now)));
        let stale = self.limits.stale;
        self.voters
            .retain(|_, t| now.saturating_duration_since(t.last.0) <= stale);
        ended
    }

    /// End `voter`'s reserve if it ran its bound by `now`, and mark the
    /// voter for replacement (task-d173): the one place a reserve ends,
    /// for the tick and for a report alike.
    ///
    /// Expiry and silence are settled in the order of their deadlines
    /// (#479 review): a reserve whose bound came while its voter still
    /// reported ended there, though the voter went silent after and the
    /// first look comes later; one whose voter went silent before its
    /// bound is only forgotten, unmarked.
    fn end(&mut self, voter: ReplicaId, now: Instant) -> Option<ReserveChange> {
        let limits = self.limits;
        let t = self.voters.get_mut(&voter)?;
        let bound_at = t.reserve?.checked_add(limits.bound)?;
        if now < bound_at || bound_at.saturating_duration_since(t.last.0) > limits.stale {
            return None;
        }
        t.reserve = None;
        t.expired = true;
        self.expired += 1;
        self.replace.insert(
            voter,
            Replace {
                since: bound_at,
                behind: t.lag,
            },
        );
        Some(ReserveChange::Expired {
            voter,
            behind: t.lag,
        })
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
        if stale_before {
            // A reserve that ran its bound before the silence ended there:
            // settle it before the track starts over (#479 review).
            if let Some(change) = self.end(voter, now) {
                self.ended.push(change);
            }
        }
        let fresh = Track {
            last: (now, executed),
            behind: None,
            catch_up: None,
            reserve: None,
            expired: false,
            lag,
            measured: None,
        };
        // A voter marked for replacement takes no reserve again until it
        // closes its lag, silent in between or not (task-d173).
        let fresh = Track {
            expired: self.replace.contains_key(&voter),
            ..fresh
        };
        let t = self.voters.entry(voter).or_insert(fresh);
        if stale_before {
            // Back from a partition: it starts over.
            *t = fresh;
        }
        let (at, was) = t.last;
        // Reports come on concurrent streams and can arrive out of order.
        // One behind the last read says nothing new: it moves neither the
        // baseline nor its freshness, or the next report would count work
        // twice over a moment and lift the reserve (#476 review).
        if executed < was {
            return None;
        }
        t.last = (now, executed);
        t.lag = lag;
        if let Some(mark) = self.replace.get_mut(&voter) {
            mark.behind = lag;
        }
        if lag <= limits.lag {
            self.replace.remove(&voter);
            // Closed only where a reserve ran: a voter back before its
            // reserve started changed nothing in the domain (#476 review).
            let had = t.reserve.is_some() || t.expired;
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
            let done = executed.saturating_sub(was) as f64;
            t.catch_up = Some(t.catch_up.map_or((done, elapsed), |(d, e)| {
                (0.75 * d + 0.25 * done, 0.75 * e + 0.25 * elapsed)
            }));
        }
        if t.expired {
            return None;
        }
        if t.reserve.is_some() {
            return self.end(voter, now);
        }
        if now.saturating_duration_since(since) < limits.behind_for {
            return None;
        }
        t.reserve = Some(now);
        let over = now.saturating_duration_since(since).as_secs_f64();
        t.measured = (over > 0.0).then(|| entered.saturating_sub(entered_then) as f64 / over);
        self.started += 1;
        Some(ReserveChange::Started { voter, behind: lag })
    }

    /// The domain's admission rate under the reserve at `now`, if one
    /// runs: for each voter under it, its share of that voter's catch-up
    /// rate, at least the floor of what the domain runs at otherwise (the
    /// configured domain rate `base`, or with none, the rate measured as
    /// the voter fell behind), never above `base`, and the least of those.
    /// A measured rate is a floor only, never a ceiling: a leader idle
    /// while a voter fell behind measured nothing, and its returning
    /// traffic still gets the voter's share (#476 review). `None` where no
    /// reserve runs, or none comes to a whole command a second.
    pub fn rate(&self, base: Option<u32>, now: Instant) -> Option<u32> {
        let limits = self.limits;
        self.voters
            .values()
            .filter(|t| self.active(t, now))
            .filter_map(|t| {
                let otherwise = base.map(f64::from).or(t.measured).unwrap_or(0.0);
                let floor = otherwise * f64::from(limits.floor) / 100.0;
                let catch_up = t.catch_up.map_or(0.0, |(done, over)| done / over);
                let share = catch_up * f64::from(limits.share) / 100.0;
                let mut rate = share.max(floor);
                if let Some(base) = base {
                    rate = rate.min(f64::from(base));
                }
                (rate >= 1.0).then(|| rate.round() as u32)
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

    /// A leader idle while a voter fell behind measured nothing: with no
    /// domain rate set, the measurement is a floor of nothing, never a
    /// ceiling, and returning traffic gets 80% of the voter's catch-up
    /// rate, not one command a second (#476 review).
    #[test]
    fn an_idle_measurement_is_no_ceiling() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut reserve = CatchUpReserve::new(limits());
        let mut executed = 0;
        reserve.report(r(5), executed, 50_000, 0, at(0));
        for s in (5..=30).step_by(5) {
            executed += 4000;
            reserve.report(r(5), executed, 50_000 + executed, 0, at(s));
        }
        assert_eq!(reserve.started(), 1);
        assert_eq!(reserve.rate(None, at(30)), Some(640));
        // A domain rate still caps it.
        assert_eq!(reserve.rate(Some(500), at(30)), Some(500));
    }

    /// The bound holds by the leader's clock between reports: past it, no
    /// rate is kept before the next report, the end is counted once, and
    /// the next report starts no second reserve (#476 review).
    #[test]
    fn a_reserve_ends_at_its_bound_between_reports() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut reserve = CatchUpReserve::new(limits());
        for s in (0..=625).step_by(5) {
            reserve.report(r(6), 0, 5000, 0, at(s));
        }
        reserve.report(r(6), 0, 5000, 0, at(629));
        assert_eq!(reserve.rate(Some(1000), at(629)), Some(250));
        assert_eq!(reserve.rate(Some(1000), at(631)), None, "past the bound");
        assert!(reserve.lagging(at(631)).is_empty());
        assert_eq!(
            reserve.tick(at(631)),
            vec![ReserveChange::Expired {
                voter: r(6),
                behind: 5000
            }]
        );
        assert!(reserve.tick(at(632)).is_empty(), "counted once");
        assert_eq!(reserve.report(r(6), 0, 5000, 0, at(634)), None);
        assert_eq!(reserve.rate(Some(1000), at(634)), None);
        assert_eq!((reserve.started(), reserve.expired()), (1, 1));
    }

    /// With two voters under a reserve, one coming back leaves the other's
    /// rate on the domain; a voter back before its reserve started closes
    /// nothing; and one that stops reporting is forgotten at the next tick.
    #[test]
    fn one_voter_back_leaves_the_others_reserve() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut reserve = CatchUpReserve::new(limits());
        let (mut fast, mut slow) = (0, 0);
        for s in (0..=30).step_by(5) {
            reserve.report(r(7), fast, 50_000, 0, at(s));
            reserve.report(r(8), slow, 50_000, 0, at(s));
            fast += 5000;
            slow += 2500;
        }
        // 1,000 and 500 a second: 800 and 400, the least holds.
        assert_eq!(reserve.rate(None, at(30)), Some(400));
        assert_eq!(
            reserve.report(r(8), 50_000, 50_000, 0, at(35)),
            Some(ReserveChange::Closed { voter: r(8) })
        );
        assert_eq!(reserve.rate(None, at(35)), Some(800), "the other's stands");
        // A third, behind for 5 s and back: nothing ran, nothing closes.
        assert_eq!(reserve.report(r(9), 0, 50_000, 0, at(30)), None);
        assert_eq!(reserve.report(r(9), 50_000, 50_000, 0, at(35)), None);
        // Nobody reports: the reserve lifts, and the tick forgets them.
        assert_eq!(reserve.rate(None, at(50)), None);
        assert!(reserve.tick(at(50)).is_empty());
        assert!(reserve.lagging(at(35)).is_empty(), "forgotten");
    }

    /// A report delayed behind a later one is not read: the catch-up rate
    /// stays the voter's own, and the reserve holds (#476 review, its
    /// numbers: 800 a second, reports every 2.5 s, a domain of 2,000).
    #[test]
    fn a_report_out_of_order_is_not_read() {
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        let mut reserve = CatchUpReserve::new(limits());
        let mut executed = 0;
        for ms in (0..=27_500).step_by(2500) {
            reserve.report(r(10), executed, executed + 50_000, 0, at(ms));
            executed += 2000;
        }
        // 22,000 read at 27.5 s; 20,000 arrives late at 29.999 s.
        assert_eq!(reserve.report(r(10), 20_000, 70_000, 0, at(29_999)), None);
        assert!(matches!(
            reserve.report(r(10), 24_000, 74_000, 0, at(30_000)),
            Some(ReserveChange::Started { .. })
        ));
        assert_eq!(reserve.rate(Some(2000), at(30_000)), Some(640));
        assert_eq!(reserve.lagging(at(30_000)), vec![(r(10), 50_000)]);
    }

    /// A voter whose reserve runs out is marked for replacement (task-d173):
    /// the mark stays through its silence, takes it no new reserve when it
    /// comes back still behind, follows its lag, and goes once it closes
    /// its lag; a new ballot drops it.
    #[test]
    fn a_reserve_run_out_marks_its_voter_for_replacement() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut reserve = CatchUpReserve::new(limits());
        for s in (0..=625).step_by(5) {
            reserve.report(r(11), 0, 5000, 0, at(s));
        }
        assert!(reserve.replace().is_empty(), "not before the bound");
        assert_eq!(reserve.tick(at(631)).len(), 1);
        assert_eq!(
            reserve.replace().get(&r(11)),
            Some(&Replace {
                since: at(630),
                behind: 5000
            }),
            "marked at its bound"
        );
        // Silent for a minute: forgotten by the reserve, still marked.
        assert!(reserve.tick(at(700)).is_empty());
        assert!(reserve.replace().contains_key(&r(11)));
        // Back, further behind: no new reserve however long, the mark
        // follows its lag.
        for s in (700..=760).step_by(5) {
            assert_eq!(reserve.report(r(11), 0, 9000, 0, at(s)), None);
        }
        assert_eq!(reserve.started(), 1);
        assert_eq!(reserve.replace()[&r(11)].behind, 9000);
        // Caught up: the mark goes.
        assert_eq!(
            reserve.report(r(11), 9000, 9000, 0, at(765)),
            Some(ReserveChange::Closed { voter: r(11) })
        );
        assert!(reserve.replace().is_empty());
        // Marked again, then a new ballot: nothing is kept.
        for s in (800..=1430).step_by(5) {
            reserve.report(r(12), 0, 5000, 0, at(s));
        }
        assert!(reserve.replace().contains_key(&r(12)));
        reserve.clear();
        assert!(reserve.replace().is_empty());
    }

    /// The first look after a bound can come once the voter went silent:
    /// what came first decides (#479 review, its numbers). Reports every
    /// 5 s to 625 s, the reserve from 30 s, bound at 630 s, silence from
    /// 635 s.
    #[test]
    fn a_reserve_bound_before_silence_marks_however_late_it_is_seen() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let lagging_to = |last: u64| {
            let mut reserve = CatchUpReserve::new(limits());
            for s in (0..=last).step_by(5) {
                reserve.report(r(13), 0, 5000, 0, at(s));
            }
            reserve
        };
        let marked = |reserve: &CatchUpReserve, since: u64| {
            reserve.replace().get(&r(13))
                == Some(&Replace {
                    since: at(since),
                    behind: 5000,
                })
        };
        // The first tick at 636 s, silent since 625 s: marked at 630 s, and
        // forgotten.
        let mut reserve = lagging_to(625);
        assert_eq!(
            reserve.tick(at(636)),
            vec![ReserveChange::Expired {
                voter: r(13),
                behind: 5000
            }]
        );
        assert!(marked(&reserve, 630));
        assert!(reserve.lagging(at(636)).is_empty());
        assert_eq!(reserve.expired(), 1);
        // No tick, and the voter back at 700 s still behind: the report
        // settles the bound first, so it takes no second reserve, and the
        // next tick hands out the end.
        let mut reserve = lagging_to(625);
        for s in (700..=760).step_by(5) {
            assert_eq!(reserve.report(r(13), 0, 5000, 0, at(s)), None);
        }
        assert!(marked(&reserve, 630));
        assert_eq!((reserve.started(), reserve.expired()), (1, 1));
        assert_eq!(reserve.tick(at(760)).len(), 1);
        assert!(reserve.tick(at(761)).is_empty(), "once");
        // Back and caught up: ended, then closed, in that order.
        let mut reserve = lagging_to(625);
        assert_eq!(
            reserve.report(r(13), 5000, 5000, 0, at(700)),
            Some(ReserveChange::Closed { voter: r(13) })
        );
        assert!(reserve.replace().is_empty());
        assert_eq!(reserve.expired(), 1);
        // Silent from 615 s, before the bound: forgotten, not marked.
        let mut reserve = lagging_to(615);
        assert!(reserve.tick(at(640)).is_empty());
        assert!(reserve.replace().is_empty());
        assert_eq!(reserve.expired(), 0);
        let mut reserve = lagging_to(615);
        assert_eq!(reserve.report(r(13), 0, 5000, 0, at(700)), None);
        assert!(reserve.tick(at(700)).is_empty());
        assert!(reserve.replace().is_empty());
    }
}
