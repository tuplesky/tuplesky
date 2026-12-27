//! The premises that the proofs of a selection leave to the replicas
//! (`src/recovery/premises.rs`), asked of the reports of a test.

use std::collections::BTreeMap;

pub use coord_consensus::recovery::premises::{Decision, Recorded};
use coord_consensus::{CandidateDecisions, ExecutedFacts, RecoveryReport};
use coord_types::CommandId;

/// [`Decision::recorded`] at the source ballot of `reports`: the highest that
/// one of them is synchronized to.
pub fn recorded(
    decision: &Decision,
    who: &impl CandidateDecisions,
    reports: &[RecoveryReport],
) -> Option<Recorded> {
    let source = reports
        .iter()
        .map(|r| r.committed_ballot)
        .max_by(|a, b| a.compare_same_epoch(b).expect("one epoch"))?;
    decision.recorded(who, reports, &source)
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
