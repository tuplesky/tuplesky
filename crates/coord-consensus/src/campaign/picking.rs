//! What a candidate selects from the reports it has read, and which of them it
//! sets aside for it (task-12, task-20, task-d121).
#![expect(
    clippy::collapsible_if,
    clippy::while_let_loop,
    reason = "Verus reads no let chain, and keeps a loop's `ensures` only for a `break`"
)]
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ReplicaId};

#[cfg(verus_keep_ghost)]
use super::proof::*;
use crate::quorum::BallotConfiguration;
use crate::recovery::{
    CandidateDecisions, Checks, RecoveryError, RecoveryReport, SelectionRules, SyncDecision,
    select_counted,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// What came of selecting from the reports read.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub(super) enum Picked {
    /// This, from these reports.
    Selected(SyncDecision, Vec<RecoveryReport>),
    /// Nothing before the runtime reads the rows of these commands, which
    /// the candidate executed and forgot (task-d77).
    Unread(Vec<CommandId>),
    /// Nothing before the wait for the other voters ends: this command's
    /// payload is held by none that answered (task-d121).
    Waits(CommandId),
    /// Nothing before another voter answers.
    NotYet,
    /// Nothing ever: the campaign fails.
    Refused(RecoveryError),
}

/// What a selection is made under.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub(super) struct Terms {
    /// The most entries a report may carry (task-d20).
    pub(super) limit: usize,
    /// The wait for the other voters has passed (task-d120).
    pub(super) waited_out: bool,
    /// The rules it applies.
    pub(super) rules: SelectionRules,
}

/// The reports of `reports` that carry at most `limit` entries, in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r@ == reports@.filter(fits(limit)),
))]
fn within(reports: Vec<RecoveryReport>, limit: usize) -> Vec<RecoveryReport> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = reports@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(0) =~= Seq::empty());
        lemma_filter_none(fits(limit));
    }
    let mut kept = Vec::with_capacity(reports.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            kept@ == all.take(iter.index()).filter(fits(limit)),
    ))]
    for report in reports {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all[iter.index()] == report);
            lemma_filter_next(all, iter.index(), fits(limit));
        }
        if report.entries.len() <= limit {
            kept.push(report);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
    }
    kept
}

/// The first of `reports` past `limit`, among those of `of` if one is named.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Some(error) ==> is_oversize(error, reports@, limit, of),
        r is None ==> forall|i: int| 0 <= i < reports@.len()
            && (of is Some ==> reports@[i].replica == of->0)
            ==> (#[trigger] reports@[i]).entries@.len() <= limit,
))]
fn oversize(
    reports: &[RecoveryReport],
    limit: usize,
    of: Option<ReplicaId>,
) -> Option<RecoveryError> {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() =~= reports@,
            forall|i: int| 0 <= i < iter.index()
                && (of is Some ==> reports@[i].replica == of->0)
                ==> (#[trigger] reports@[i]).entries@.len() <= limit,
    ))]
    for report in reports {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(iter.seq().unref()[iter.index()] == *report);
        }
        let named = match of {
            Some(replica) => report.replica == replica,
            None => true,
        };
        if named && report.entries.len() > limit {
            return Some(RecoveryError::ReportTooLarge {
                replica: report.replica,
                entries: report.entries.len(),
                limit,
            });
        }
    }
    None
}

/// Where `replica`'s report is in `reports`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Some(at) ==> at < reports@.len() && reports@[at as int].replica == replica,
        r is None ==> !reported(reports@, replica),
))]
fn place_of(reports: &[RecoveryReport], replica: ReplicaId) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= reports@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] reports@[i]).replica != replica,
        decreases reports@.len() - at,
    ))]
    while at < reports.len() {
        if reports[at].replica == replica {
            return Some(at);
        }
        at += 1;
    }
    None
}

/// Put back what was set aside, each where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        were_at(old(reports)@, old(aside)@),
    ensures
        final(aside)@ == Seq::<(usize, RecoveryReport)>::empty(),
        final(reports)@ == put_back(old(reports)@, old(aside)@),
))]
fn restore(reports: &mut Vec<RecoveryReport>, aside: &mut Vec<(usize, RecoveryReport)>) {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            were_at(reports@, aside@),
            put_back(reports@, aside@) == put_back(old(reports)@, old(aside)@),
        ensures
            aside@.len() == 0,
        decreases aside@.len(),
    ))]
    loop {
        match aside.pop() {
            Some((at, report)) => reports.insert(at, report),
            None => break,
        }
    }
}

/// Select from `reports`, which are a majority's or more, or say why not.
/// `everyone` says that every voter answered: no other report can come. `past`
/// names the voters whose report announced more pages than
/// `most_pages`. Nothing is selected before the candidate's own report is one
/// of them.
///
/// A report that shows an acceptance whose payload none of them holds is set
/// aside while a majority remains without it, and never the candidate's
/// own. task-d121's rule decides a command as nothing only once task-d120's wait
/// has passed: its bound, or every voter answered. Until then the
/// selection is made without it, a half-initialized report set aside
/// where that alone gives a selection, and otherwise waits the bound. After
/// it, the rule applies to a selection over every report read, none set
/// aside; where that selection still fails, the set-aside, without the
/// rule, and task-d79's give-up are the fallback.
///
/// Each selection counts what it does in a `fresh` count, `done` with once
/// it returns. Whether the wait has passed since is the second answer.
#[expect(
    clippy::too_many_arguments,
    reason = "the selection's inputs, and what the campaign makes of its result"
)]
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
        forall|b: &Ballot| #[trigger] source.requires((b,)),
        fresh.requires(()),
        forall|c: C| #[trigger] done.requires((c,)),
        everyone ==> reports@.len() + past@.len() >= majority_of(config@.voters),
        everyone ==> reported(reports@, config@.ballot.leader),
    ensures
        r.1 == (terms.waited_out || r.1 && everyone && is_ruled(terms.rules)),
        picks(decided, config@, terms, everyone, reports@, r.0, r.1),
))]
pub(super) fn pick<D, S, B, C, N, K>(
    config: &BallotConfiguration,
    terms: Terms,
    everyone: bool,
    reports: Vec<RecoveryReport>,
    past: &[(ReplicaId, u32)],
    most_pages: u32,
    supplied: &S,
    source: &B,
    decided: &D,
    fresh: N,
    done: K,
) -> (Picked, bool)
where
    D: CandidateDecisions,
    S: Fn(&CommandId, Option<Digest32>) -> bool,
    B: Fn(&Ballot) -> Option<BallotConfiguration>,
    C: Checks,
    N: Fn() -> C,
    K: Fn(C),
{
    let leader = config.leader();
    let need = config.slow_size();
    if place_of(&reports, leader).is_none() {
        return (Picked::NotYet, terms.waited_out);
    }
    if let Some(error) = oversize(&reports, terms.limit, Some(leader)) {
        return (Picked::Refused(error), terms.waited_out);
    }
    let first_oversize = match oversize(&reports, terms.limit, None) {
        Some(error) => Some(error),
        None if past.is_empty() => None,
        None => Some(RecoveryError::ReportPastPages {
            replica: past[0].0,
            pages: past[0].1,
            limit: most_pages,
        }),
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost given = reports@;
        let ghost all = given.filter(fits(terms.limit));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_filter_of(given, fits(terms.limit));
        if first_oversize is None {
            lemma_all_fit(given, terms.limit);
        }
    }
    let mut held = within(reports, terms.limit);
    if held.len() < need {
        return match first_oversize {
            Some(error) if everyone => (Picked::Refused(error), terms.waited_out),
            _ => (Picked::NotYet, terms.waited_out),
        };
    }
    let ruled = terms.rules.ruled();
    let mut waited_out = terms.waited_out;
    let mut aside: Vec<(usize, RecoveryReport)> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            leader == config@.ballot.leader,
            need == majority_of(config@.voters),
            ruled == is_ruled(terms.rules),
            forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
            forall|b: &Ballot| #[trigger] source.requires((b,)),
            fresh.requires(()),
            forall|c: C| #[trigger] done.requires((c,)),
            given == reports@,
            all == given.filter(fits(terms.limit)),
            !own_oversize(given, leader, terms.limit),
            all.len() >= need,
            reported(given, leader),
            held@.len() >= need,
            waited_out == (terms.waited_out || waited_out && everyone && ruled),
            were_at(held@, aside@),
            put_back(held@, aside@) == all,
            none_of(aside@, leader),
        decreases (if waited_out { 0int } else { 1int }), held@.len(),
    ))]
    loop {
        let fire = ruled && waited_out && aside.is_empty();
        let counts = fresh();
        let selected = select_counted(
            config,
            &held,
            supplied,
            source,
            decided,
            terms.rules,
            fire,
            &counts,
        );
        done(counts);
        let error = match selected {
            Ok(decision) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_kept(held@, aside@, leader);
                    lemma_filter_of(given, fits(terms.limit));
                    let i = choose|i: int| 0 <= i < given.len()
                        && (#[trigger] given[i]).replica == leader;
                    assert(all.contains(given[i]));
                    assert(held@.contains(given[i]));
                    let j = choose|j: int| 0 <= j < held@.len() && held@[j] == given[i];
                    assert(held@[j].replica == leader);
                }
                return (Picked::Selected(decision, held), waited_out);
            }
            Err(error) => error,
        };
        let (replica, command) = match error {
            // Rows the runtime reads for the candidate: waited for, as
            // a payload is (task-d77).
            RecoveryError::ExecutedRowsUnread { commands } => {
                return (Picked::Unread(commands), waited_out);
            }
            RecoveryError::HalfInitialized { replica, command } => (replica, command),
            error => return (Picked::Refused(error), waited_out),
        };
        if replica != leader && held.len() > need {
            if let Some(at) = place_of(&held, replica) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_set_aside(held@, aside@, at, leader);
                }
                let report = held.remove(at);
                aside.push((at, report));
                continue;
            }
        }
        if ruled && !waited_out {
            if !everyone {
                return (Picked::Waits(command), waited_out);
            }
            // Every voter answered: nothing is left to wait for, and the
            // wait has passed.
            waited_out = true;
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_kept(held@, aside@, leader);
            }
            restore(&mut held, &mut aside);
            continue;
        }
        return if everyone {
            (
                Picked::Refused(RecoveryError::HalfInitialized { replica, command }),
                waited_out,
            )
        } else {
            (Picked::NotYet, waited_out)
        };
    }
}
