//! A leader may handle more queued control events without waiting again.
//! An event consumed this way still spends both of the loop's budgets.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many *additional* peer events fit after the event just taken.
/// If either budget is spent, the next event must go through the full
/// loop, even when a counter has saturated. Queue, deadline and health
/// checks can stop a run sooner.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r == 0 <==> streak >= api_limit || events >= flush_limit,
        r > 0 ==> streak + r <= api_limit && events + r <= flush_limit,
        r > 0 ==> streak + r == api_limit || events + r == flush_limit,
))]
pub fn remaining(streak: u32, events: u32, api_limit: u32, flush_limit: u32) -> u32 {
    api_limit
        .saturating_sub(streak)
        .min(flush_limit.saturating_sub(events))
}
