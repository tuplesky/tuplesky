//! The premises that the proofs of a selection leave to the replicas, asked
//! of real reports (task-d142; design Section 4.9).
//!
//! What a selection keeps is proved of any reports that meet `H(reports)`:
//! `SlowDecision::recorded`, `FastDecision::recorded` and
//! `Board::never_drops`. That the reports of real replicas meet them is what
//! `system.rs` proves of the steps the replicas take, and what the tests and
//! the simulator check here in the states they reach. Each function is proved
//! to say what the premise it is named for does.
//!
//! No machine calls this.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use core::cell::Cell;
use core::cmp::Ordering;

use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ReplicaId};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::order::Orders;
use super::{
    CandidateDecisions, Checks, ExecutedFacts, RecoveryReport, ReportEntry, SelectionCounts,
    SelectionRules, SyncDecision, SyncEntry, entry_order, fast_evidence, select_counted,
};
use crate::commands::is_nothing;
use crate::phase::Phase;
use crate::quorum::BallotConfiguration;
use crate::vote::same_set;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use super::order::proof::*;
#[cfg(verus_keep_ghost)]
use super::proof::*;
#[cfg(verus_keep_ghost)]
use super::selection::*;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// A decision that the voters of some history made: `SlowDecision`, and with
/// a `path`, `FastDecision`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Decision {
    /// The command.
    pub command: CommandId,
    /// What it was decided after.
    pub deps: Vec<CommandId>,
    /// The facts it was decided under.
    pub facts: Digest32,
    /// The ballot that decided it.
    pub ballot: Ballot,
    /// The quorum: who accepted it, or of a fast decision, who pre-accepted
    /// it alike, with the leader.
    pub voted: BTreeSet<ReplicaId>,
    /// The path that a fast quorum voted for it by; none of a slow decision.
    pub path: Option<Digest32>,
}

/// Which way the reports remember a decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Recorded {
    /// The candidate executed it.
    Executed,
    /// A report has it at COMMIT.
    Committed,
    /// The reports of its voters show it.
    Shown,
    /// The source ballot's Sync left it out, and a commit waits on it.
    LeftOut,
}

/// What one report says of a decision: that one of its entries does.
#[cfg_attr(verus_keep_ghost, verus_verify)]
struct Seen {
    /// Holds the command at ACCEPT or COMMIT.
    held: bool,
    /// Names the decision's facts, on a payload row, or as nothing.
    backed: bool,
    /// Holds it at COMMIT.
    committed: bool,
    /// Holds it as something else than was decided.
    differs: bool,
    /// Is committed after it.
    waited_on: bool,
    /// Accepts it, or may have voted for it, and doesn't have it committed.
    stays: bool,
    /// Has the payload that a fast vote rests on.
    paid: bool,
    /// Is of the command.
    listed: bool,
    /// Is of the command, and neither the vote nor an acceptance.
    strays: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Decision {
    /// Whether `e` has the decision's own dependencies, and its facts if any.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == self.slow().holds(e.deps@, e.admission),
    ))]
    fn holds(&self, e: &ReportEntry) -> bool {
        let facts = match e.admission {
            Some(admission) => admission == self.facts,
            None => true,
        };
        facts && same_set(&e.deps, &self.deps)
    }

    /// Whether `e` is the vote that a fast decision counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self.is_vote(*e)))]
    fn is_the_vote(&self, e: &ReportEntry) -> bool {
        match self.path {
            Some(path) => {
                e.command == self.command
                    && fast_evidence(e)
                    && same_set(&e.deps, &self.deps)
                    && e.admission == Some(self.facts)
                    && e.path == path
            }
            None => false,
        }
    }

    /// What the report `r` says of the decision; `at_source` if its voter is
    /// synchronized to the source ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(seen =>
        ensures self.seen_in(seen, r.entries@, at_source)))]
    fn seen(&self, r: &RecoveryReport, at_source: bool) -> Seen {
        let mut seen = Seen {
            held: false,
            backed: false,
            committed: false,
            differs: false,
            waited_on: false,
            stays: false,
            paid: false,
            listed: false,
            strays: false,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_none(r.entries@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == r.entries@,
                self.seen_in(seen, r.entries@.take(iter.index()), at_source),
                iter.index() == iter.seq().len() ==> self.seen_in(seen, r.entries@, at_source),
        ))]
        for e in &r.entries {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*e == r.entries@[iter.index()]);
                self.lemma_seen_next(r.entries@, iter.index(), at_source);
            }
            let committed = e.phase >= Phase::Commit;
            let accepted = e.phase >= Phase::Accept;
            if committed && e.deps.contains(&self.command) {
                seen.waited_on = true;
            }
            if e.command != self.command {
                continue;
            }
            let of_its_facts = e.admission == Some(self.facts);
            seen.listed = true;
            seen.held |= accepted;
            seen.backed |= of_its_facts && (e.payload_present || is_nothing(&self.facts));
            seen.committed |= committed;
            seen.differs |= (committed || accepted && at_source) && !self.holds(e);
            seen.stays |= !committed && (accepted || fast_evidence(e));
            seen.paid |= e.payload_present && of_its_facts;
            seen.strays |= !accepted && !self.is_the_vote(e);
        }
        seen
    }

    /// Whether the reports show it no more: one that should hold it doesn't.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.seen_in(*seen, report.entries@, report.committed_ballot == *source),
            voter == self.voted@.contains(report.replica),
        ensures
            r == self.unshown_by(*report, *source),
    ))]
    fn unshown(&self, report: &RecoveryReport, source: &Ballot, seen: &Seen, voter: bool) -> bool {
        match self.path {
            None => {
                voter && !seen.backed
                    || report.committed_ballot == *source
                        && (self.ballot != *source || voter)
                        && !seen.held
            }
            Some(_) => {
                let voted = seen.listed && !seen.strays;
                voter && !(seen.paid && (self.ballot != *source || voted))
                    || self.ballot != *source && report.committed_ballot == *source && !seen.held
            }
        }
    }

    /// `SlowDecision::recorded`, or `FastDecision::recorded` of one with a
    /// path: `H(reports)` for this decision, where `who` is what the
    /// candidate knows and `source` the reports' source ballot. None if the
    /// reports don't meet it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_set_inv(&self.voted),
            one_word(who),
        ensures
            r is Some <==> self.is_recorded(who, reports@, *source),
            r == Some(Recorded::Executed) ==> self.slow().executed_by(who),
            r == Some(Recorded::Committed) ==> self.slow().committed_in(reports@),
            r == Some(Recorded::Shown) ==> self.is_shown(reports@, *source),
            r == Some(Recorded::LeftOut) ==> self.slow().left_out(reports@, *source),
    ))]
    pub fn recorded(
        &self,
        who: &impl CandidateDecisions,
        reports: &[RecoveryReport],
        source: &Ballot,
    ) -> Option<Recorded> {
        let (mut late, mut differs, mut committed) = (false, false, false);
        let (mut waited_on, mut stays, mut unshown) = (false, false, false);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_none(reports@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == reports@,
                btree_set_inv(&self.voted),
                self.told(reports@.take(iter.index()), *source,
                    (late, differs, committed, waited_on, stays, unshown)),
                iter.index() == iter.seq().len() ==> self.told(reports@, *source,
                    (late, differs, committed, waited_on, stays, unshown)),
        ))]
        for r in reports {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*r == reports@[iter.index()]);
                self.lemma_told_next(reports@, iter.index(), *source);
            }
            let from = match self.ballot.compare_same_epoch(&r.committed_ballot) {
                Some(Ordering::Less) => true,
                _ => self.ballot == r.committed_ballot,
            };
            let voter = self.voted.contains(&r.replica);
            let at_source = r.committed_ballot == *source;
            let seen = self.seen(r, at_source);
            late |= voter && !from;
            differs |= seen.differs;
            committed |= seen.committed;
            waited_on |= seen.waited_on;
            stays |= at_source && seen.stays;
            unshown |= self.unshown(r, source, &seen, voter);
        }
        let answer = who.executed(&self.command);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(says(who, self.command, told(answer)));
        }
        let executed = match answer {
            ExecutedFacts::No => false,
            ExecutedFacts::With(row) => {
                if row.payload != Some(self.facts) || !same_set(&row.deps, &self.deps) {
                    return None;
                }
                true
            }
            ExecutedFacts::Unread | ExecutedFacts::WithoutRow => true,
        };
        let decided = who.decided(&self.command);
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_recorded(who, reports@, *source);
        }
        if late || differs || executed && !decided {
            return None;
        }
        if executed {
            return Some(Recorded::Executed);
        }
        if committed {
            return Some(Recorded::Committed);
        }
        if decided && self.path.is_some() {
            return None;
        }
        if !unshown {
            Some(Recorded::Shown)
        } else if waited_on && !stays {
            Some(Recorded::LeftOut)
        } else {
            None
        }
    }
}

/// What a selection was made from: kept by a debug build, for a test that
/// knows what was decided. What the candidate knows is not in it.
#[derive(Clone, Debug)]
pub struct Asked {
    config: BallotConfiguration,
    sources: Vec<BallotConfiguration>,
    rules: SelectionRules,
    reports: Vec<RecoveryReport>,
}

impl Asked {
    /// A selection from `reports` under `config`.
    pub fn new(
        config: &BallotConfiguration,
        sources: &[BallotConfiguration],
        rules: SelectionRules,
        reports: &[RecoveryReport],
    ) -> Self {
        Asked {
            config: config.clone(),
            sources: sources.to_vec(),
            rules,
            reports: reports.to_vec(),
        }
    }

    /// The reports.
    pub fn reports(&self) -> &[RecoveryReport] {
        &self.reports
    }

    /// The ballot that the reports are read at.
    pub fn source(&self) -> Option<Ballot> {
        super::source_ballot(&self.reports).ok().flatten()
    }

    /// [`Decision::recorded`] of a decision that a lower ballot made.
    pub fn recorded(&self, who: &impl CandidateDecisions, decision: &Decision) -> Option<Recorded> {
        decision.recorded(who, &self.reports, &self.source()?)
    }

    /// What the order check read, held to the premises of the theorems on it.
    /// `decided` are the commands decided fast at the source ballot. None if
    /// the selection made no such check, as no member of that ballot's fast
    /// set reported.
    pub fn order(
        &self,
        who: &impl CandidateDecisions,
        decided: &BTreeSet<CommandId>,
        most: usize,
    ) -> Option<Order> {
        let asks = Asks {
            counts: SelectionCounts::default(),
            ballot: self.config.ballot(),
            decided,
            most,
            order: Cell::new(None),
        };
        // Refused or not, the check comes first.
        let _ = select_counted(
            &self.config,
            &self.reports,
            &|_, _| true,
            &|b: &Ballot| self.sources.iter().find(|c| c.ballot() == *b).cloned(),
            who,
            self.rules,
            false,
            &asks,
        );
        asks.order.get()
    }
}

/// What the order check of one selection read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    /// The entries have an order before the possible fast decisions: the
    /// premise of `theorem_a_selection_has_no_cycle`.
    pub entries_have_one: bool,
    /// `Board::never_drops`, the premise `in_order` of
    /// `theorem_a_fast_decision_survives`: no pass drops one of the commands
    /// decided, those that are candidates, while it keeps them all. None if
    /// more than `most` other candidates would have to be tried with them.
    pub never_drops: Option<bool>,
}

/// Asks the order check of a selection whether it can drop `decided`.
struct Asks<'a> {
    counts: SelectionCounts,
    ballot: Ballot,
    decided: &'a BTreeSet<CommandId>,
    most: usize,
    order: Cell<Option<Order>>,
}

impl Checks for Asks<'_> {
    fn step(&self) {}

    fn undecided(&self) -> u64 {
        self.counts.undecided()
    }

    fn kept(&self) {}

    fn nothings(&self, _: usize, _: usize, _: usize) {}

    fn dropped(&self, unreported: bool, undecided: bool) {
        self.counts.dropped(unreported, undecided);
    }

    fn ordered<D: CandidateDecisions>(&self, orders: &Orders<'_>, decided: &D) {
        let (wanted, others) = orders.candidates_of(self.decided);
        let never = || orders.never_drops(&wanted, decided, &self.counts);
        let entries_alone = SyncDecision {
            ballot: self.ballot,
            source_ballot: self.ballot,
            entries: orders.entries().clone(),
            reproposed: BTreeSet::new(),
            counted: BTreeMap::new(),
            nothing: BTreeSet::new(),
        };
        self.order.set(Some(Order {
            entries_have_one: entry_order(&entries_alone).is_ok(),
            never_drops: (others <= self.most).then(never),
        }));
    }

    fn unordered(
        &self,
        _: &BTreeMap<CommandId, SyncEntry>,
        _: &BTreeSet<CommandId>,
        _: &[CommandId],
    ) -> bool {
        false
    }

    fn no_payload_lost<S, D>(
        &self,
        _: &BTreeMap<CommandId, SyncEntry>,
        _: &BTreeSet<CommandId>,
        _: &S,
        _: &D,
    ) where
        S: Fn(&CommandId, Option<Digest32>) -> bool,
        D: CandidateDecisions,
    {
    }
}
