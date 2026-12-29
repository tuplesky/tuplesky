//! The domain's admission rate, kept by its leader (task-d170).
//!
//! Each frontend bounds what it admits (`max_admitted_per_second`,
//! task-d26), so a domain served by several admits their sum. The leader
//! is where every new command of the domain is proposed, so a bound kept
//! there is one number for the whole domain: one token for each command
//! the leader proposes from a submission. With none left, the leader
//! drops a submission of a command it doesn't hold, as it drops one its
//! full table has no room for: the caller retries it. A retry of a
//! command it already holds still reaches the machine, which answers or
//! repairs its evidence, and takes no token.
//!
//! The bucket holds a second's worth, as the frontend's does. Below the
//! rate it refuses nothing, and with no rate set it is not consulted.

use std::time::Instant;

/// A token bucket of new commands a second, in thousandths of a token so
/// that a refill a millisecond at a time loses nothing.
#[derive(Clone, Debug)]
pub struct DomainRate {
    per_second: u32,
    tokens: u64,
    counted_at: Option<Instant>,
    refused: u64,
}

impl DomainRate {
    /// A bucket of `per_second` new commands a second, full to start
    /// with.
    pub const fn new(per_second: u32) -> Self {
        DomainRate {
            per_second,
            tokens: 0,
            counted_at: None,
            refused: 0,
        }
    }

    /// The bound, in new commands a second.
    pub const fn per_second(&self) -> u32 {
        self.per_second
    }

    /// Change the bound to `per_second`, keeping the tokens held up to a
    /// second's worth of the new bound (task-d172's reserve moves it).
    pub fn set_per_second(&mut self, per_second: u32) {
        self.per_second = per_second;
        self.tokens = self.tokens.min(u64::from(per_second) * 1000);
    }

    /// Submissions dropped at this bound since the voter started.
    pub const fn refused(&self) -> u64 {
        self.refused
    }

    fn refill(&mut self, now: Instant) {
        let full = u64::from(self.per_second) * 1000;
        self.tokens = match self.counted_at {
            None => full,
            Some(at) => {
                let millis = u64::try_from(now.saturating_duration_since(at).as_millis())
                    .unwrap_or(u64::MAX);
                self.tokens
                    .saturating_add(millis.saturating_mul(u64::from(self.per_second)))
                    .min(full)
            }
        };
        // Moved on only by whole milliseconds, so time below one isn't
        // lost between two submissions that come closer than that.
        self.counted_at = Some(match self.counted_at {
            None => now,
            Some(at) => {
                let whole = now.saturating_duration_since(at).as_millis();
                at + std::time::Duration::from_millis(u64::try_from(whole).unwrap_or(u64::MAX))
            }
        });
    }

    /// Whether a new command may be proposed at `now`: a token is left.
    /// Takes none; [`DomainRate::take`] does, once one was proposed.
    pub fn allows(&mut self, now: Instant) -> bool {
        self.refill(now);
        self.tokens >= 1000
    }

    /// Take a token for each of `proposed` commands just proposed.
    pub fn take(&mut self, proposed: u64) {
        self.tokens = self.tokens.saturating_sub(proposed.saturating_mul(1000));
    }

    /// Count a submission dropped at this bound.
    pub fn refuse(&mut self) {
        self.refused += 1;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn a_second_s_worth_then_the_rate() {
        let start = Instant::now();
        let mut rate = DomainRate::new(10);
        for _ in 0..10 {
            assert!(rate.allows(start));
            rate.take(1);
        }
        assert!(!rate.allows(start), "a second's worth is spent");
        // 99 ms gives 0.99 of a token: still none.
        assert!(!rate.allows(start + Duration::from_millis(99)));
        assert!(rate.allows(start + Duration::from_millis(100)));
        rate.take(1);
        assert!(!rate.allows(start + Duration::from_millis(100)));
        // Never more than a second's worth, however long it waits.
        let later = start + Duration::from_secs(60);
        assert!(rate.allows(later));
        rate.take(10);
        assert!(!rate.allows(later));
    }

    #[test]
    fn time_below_a_millisecond_is_kept() {
        let start = Instant::now();
        let mut rate = DomainRate::new(1000);
        rate.allows(start);
        rate.take(1000);
        // Ten readings 0.5 ms apart make 5 ms: five tokens.
        let mut granted = 0;
        for i in 1..=10u64 {
            if rate.allows(start + Duration::from_micros(500 * i)) {
                rate.take(1);
                granted += 1;
            }
        }
        assert_eq!(granted, 5);
    }
}
