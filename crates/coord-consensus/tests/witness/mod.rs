//! The premises that the proofs of a selection leave to the replicas
//! (`SlowDecision` in `src/recovery/selection.rs`), asked of real reports.

use std::collections::{BTreeMap, BTreeSet};

use coord_consensus::{CandidateDecisions, ExecutedFacts, Phase, RecoveryReport};
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ReplicaId};

/// A decision of the slow path, as `SlowDecision` of
/// `recovery/selection.rs` says it to Verus.
pub struct SlowDecision {
    pub command: CommandId,
    pub deps: Vec<CommandId>,
    pub facts: Digest32,
    pub ballot: Ballot,
    pub voted: BTreeSet<ReplicaId>,
}

/// Which way the reports remember a slow decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recorded {
    Executed,
    Committed,
    Shown,
    LeftOut,
}

impl SlowDecision {
    /// The report has the command at ACCEPT or COMMIT, and `with_payload`
    /// under the decision's own facts and with the payload.
    pub fn held_in(&self, r: &RecoveryReport, with_payload: bool) -> bool {
        r.entries.iter().any(|e| {
            e.command == self.command
                && e.phase >= Phase::Accept
                && (!with_payload
                    || e.admission == Some(self.facts)
                        && (e.payload_present || self.facts == coord_consensus::NOTHING_ADMISSION))
        })
    }

    /// `SlowDecision::recorded`, the premise of
    /// `theorem_a_slow_decision_survives`, asked of real reports: `None` if
    /// they don't meet it.
    pub fn recorded(
        &self,
        who: &impl CandidateDecisions,
        reports: &[RecoveryReport],
    ) -> Option<Recorded> {
        let shown = reports.iter().all(|r| {
            let later = self.ballot.compare_same_epoch(&r.committed_ballot)
                == Some(core::cmp::Ordering::Less);
            (!self.voted.contains(&r.replica) || self.held_in(r, true))
                && (!later || self.held_in(r, false))
        });
        self.remembered(who, reports, shown)
    }

    /// Which way the reports remember the decision, where `shown` says
    /// whether its voters' own do.
    pub fn remembered(
        &self,
        who: &impl CandidateDecisions,
        reports: &[RecoveryReport],
        shown: bool,
    ) -> Option<Recorded> {
        let set = |deps: &[CommandId]| deps.iter().copied().collect::<BTreeSet<_>>();
        let holds = |deps: &[CommandId], admission: Option<Digest32>| {
            set(deps) == set(&self.deps) && admission.is_none_or(|a| a == self.facts)
        };
        let source = reports
            .iter()
            .map(|r| r.committed_ballot)
            .max_by(|a, b| a.compare_same_epoch(b).expect("one epoch"))?;
        let from = |r: &RecoveryReport| {
            self.ballot == r.committed_ballot
                || self.ballot.compare_same_epoch(&r.committed_ballot)
                    == Some(core::cmp::Ordering::Less)
        };
        let copies = || {
            reports
                .iter()
                .flat_map(|r| r.entries.iter().map(move |e| (r, e)))
        };
        let of_it = || copies().filter(|(_, e)| e.command == self.command);
        let voters_synchronized = reports
            .iter()
            .all(|r| !self.voted.contains(&r.replica) || from(r));
        let copies_agree = of_it().all(|(r, e)| {
            e.phase < Phase::Accept
                || (e.phase < Phase::Commit && !from(r))
                || holds(&e.deps, e.admission)
        });
        let executed = match who.executed(&self.command) {
            ExecutedFacts::No => false,
            ExecutedFacts::With(row) => {
                if set(&row.deps) != set(&self.deps) || row.payload != Some(self.facts) {
                    return None;
                }
                true
            }
            ExecutedFacts::Unread | ExecutedFacts::WithoutRow => true,
        };
        if !voters_synchronized || !copies_agree || executed && !who.decided(&self.command) {
            return None;
        }
        let left_out = copies()
            .any(|(_, e)| e.phase >= Phase::Commit && e.deps.contains(&self.command))
            && of_it().all(|(r, e)| {
                r.committed_ballot != source
                    || e.phase >= Phase::Commit
                    || e.phase < Phase::Accept
                        && !(e.phase == Phase::PreAccept
                            && e.payload_present
                            && e.path != coord_consensus::graph::demoted_path())
            });
        if executed {
            Some(Recorded::Executed)
        } else if of_it().any(|(_, e)| e.phase >= Phase::Commit) {
            Some(Recorded::Committed)
        } else if shown {
            Some(Recorded::Shown)
        } else if left_out {
            Some(Recorded::LeftOut)
        } else {
            None
        }
    }
}

/// What the candidate executed, and what it holds of each (task-d77).
pub struct ExecutedAs(pub BTreeMap<CommandId, ExecutedFacts>);

impl CandidateDecisions for ExecutedAs {
    fn decided(&self, command: &CommandId) -> bool {
        self.0.contains_key(command)
    }

    fn executed(&self, command: &CommandId) -> ExecutedFacts {
        self.0.get(command).cloned().unwrap_or(ExecutedFacts::No)
    }
}
