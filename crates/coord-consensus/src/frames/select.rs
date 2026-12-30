//! What a candidate selects from the reports it holds (TIP-0003, rule 8).
use coord_types::identity::Digest32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::voter::{Report, is_above};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use super::proof::laws;

} // verus!
/// A voter, by its place in the configuration, and what it reported with its
/// promise of the candidate's ballot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct Said {
    /// Who.
    pub voter: usize,
    /// What.
    pub report: Report,
}

/// The log a candidate selects: the first `end` of what a reporter holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Selection {
    /// Whose log it is, by its place among the reports. Others may hold it too.
    pub holder: usize,
    /// How many entries it has.
    pub end: usize,
    /// Its digest there.
    pub digest: Digest32,
}

/// Whether the reports are of a majority of `voters`, one from each.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == majority(said@, voters as nat)))]
fn is_majority(said: &[Said], voters: usize) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= said@.len(),
            forall|a: int| 0 <= a < i ==> (#[trigger] said@[a]).voter < voters,
            forall|a: int, b: int| 0 <= a < b < i ==> (#[trigger] said@[a]).voter != (#[trigger] said@[b]).voter,
        decreases
            said@.len() - i,
    ))]
    while i < said.len() {
        if said[i].voter >= voters {
            return false;
        }
        let mut j = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                j <= i < said@.len(),
                forall|a: int| 0 <= a < j ==> (#[trigger] said@[a]).voter != said@[i as int].voter,
            decreases
                i - j,
        ))]
        while j < i {
            if said[j].voter == said[i].voter {
                return false;
            }
            j += 1;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_no_more(said@, voters as nat);
    }
    said.len() > voters - said.len()
}

/// The report whose accepted log is the longest of the newest label. Nothing if
/// the reports are not of a majority, or are of more epochs than one, whose
/// ballots have no order. Its label's fast set is what [`select`] asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r is Some == (majority(said@, voters as nat) && one_epoch(said@)),
        r is Some ==> newest_longest(said@, r->0 as int),
))]
pub fn top(said: &[Said], voters: usize) -> Option<usize> {
    if !is_majority(said, voters) {
        return None;
    }
    let mut best = 0;
    let mut i = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            majority(said@, voters as nat),
            best < i <= said@.len(),
            forall|a: int| 0 <= a < i ==> (#[trigger] said@[a]).report.label.epoch == said@[0].report.label.epoch,
            forall|a: int| 0 <= a < i ==> not_past(#[trigger] said@[a], said@[best as int]),
        decreases
            said@.len() - i,
    ))]
    while i < said.len() {
        let (this, that) = (&said[i].report, &said[best].report);
        if this.label.epoch != that.label.epoch {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(said@[i as int].report.label.epoch != said@[0].report.label.epoch);
            }
            return None;
        }
        let newer = is_above(&this.label, &that.label);
        if newer || (this.label == that.label && this.accepted > that.accepted) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|a: int| 0 <= a < i implies not_past(#[trigger] said@[a], said@[i as int]) by {
                    lemma_not_past(said@[a], said@[best as int], said@[i as int]);
                }
            }
            best = i;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_one_order(this.label, that.label);
            }
        }
        i += 1;
    }
    Some(best)
}

/// Rule 8, from the reports, which of them is [`top`], and the fast set of its
/// label: its accepted log, or what a member of that set holds beyond it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        top < said@.len(),
    ensures
        selected(said@, top as int, fast@, r),
))]
pub fn select(said: &[Said], top: usize, fast: &[bool]) -> Selection {
    let log = &said[top].report;
    let mut found = Selection {
        holder: top,
        end: log.accepted,
        digest: log.digest,
    };
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            top < said@.len(),
            i <= said@.len(),
            *log == said@[top as int].report,
            found.end >= log.accepted,
            found.end > log.accepted ==> goes_on(said@, top as int, fast@, found.holder as int)
                && holds_whole(said@[found.holder as int].report, found),
            found.end == log.accepted ==> found.holder == top && found.digest == log.digest,
            forall|a: int| 0 <= a < i && #[trigger] goes_on(said@, top as int, fast@, a) ==>
                length(said@[a].report) <= found.end,
        decreases
            said@.len() - i,
    ))]
    while i < said.len() {
        let voter = said[i].voter;
        let report = &said[i].report;
        // Where the longest accepted log ends, in this one's tail.
        if voter < fast.len()
            && fast[voter]
            && report.label == log.label
            && report.accepted <= log.accepted
            && log.accepted - report.accepted < report.tail.len()
        {
            let at = log.accepted - report.accepted;
            let there = if at == 0 {
                report.digest
            } else {
                report.tail[at - 1]
            };
            // How many entries it has past there.
            let more = report.tail.len() - at;
            if there == log.digest
                && more > found.end - log.accepted
                && more <= usize::MAX - log.accepted
            {
                found = Selection {
                    holder: i,
                    end: log.accepted + more,
                    digest: report.tail[report.tail.len() - 1],
                };
            }
        }
        i += 1;
    }
    found
}
