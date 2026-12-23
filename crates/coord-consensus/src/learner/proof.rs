//! What the learner keeps of its own (task-d138; design Sections 4.3-4.5):
//! which predicate learned a command, and that results are sealed at one
//! position after another.
#![allow(missing_docs)]

pub use coord_core::capability::proof::{closes, sealed};
use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_set_inv;

use super::*;
use crate::vote::proof::Count;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::execution_position::lemma_ordered,
    ExecutionPosition::lemma_number,
}

#[verifier::external_type_specification]
pub struct ExLearningMode(LearningMode);

#[verifier::external_type_specification]
pub struct ExAppliedOutcome(AppliedOutcome);

#[verifier::external_type_specification]
pub struct ExLearnError(LearnError);

/// What learned a command: a forced slow path never says fast.
pub open spec fn learned_in(mode: LearningMode, votes: Count) -> Option<LearnedBy> {
    match mode {
        LearningMode::Full => votes.learned(),
        LearningMode::SlowOnly => if votes.learned_slow() {
            Some(LearnedBy::Slow)
        } else {
            None
        },
    }
}

/// The execution frontier, and the commands the fast predicate learned that
/// have not executed.
pub struct Learning {
    pub executed_through: ExecutionPosition,
    pub mode: LearningMode,
    pub fast: Set<CommandId>,
}

impl Learning {
    pub open spec fn from(executed_through: ExecutionPosition, mode: LearningMode) -> Learning {
        Learning { executed_through, mode, fast: Set::empty() }
    }

    pub open spec fn is_next(self, position: ExecutionPosition) -> bool {
        position@ == self.executed_through@ + 1
    }

    pub open spec fn executing(self, command: CommandId, position: ExecutionPosition) -> Learning {
        Learning { executed_through: position, fast: self.fast.remove(command), ..self }
    }
}

impl Learner {
    pub open(in crate::learner) spec fn inv(self) -> bool {
        btree_set_inv(&self.fast)
    }
}

impl View for Learner {
    type V = Learning;

    open(in crate::learner) spec fn view(&self) -> Learning {
        Learning { executed_through: self.executed_through, mode: self.mode, fast: self.fast@ }
    }
}

} // verus!
