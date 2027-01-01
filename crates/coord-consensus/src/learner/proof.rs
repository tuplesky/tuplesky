//! What the learner keeps of its own (task-d138; design Sections 4.3-4.5):
//! which predicate learned a command, and that results are sealed at one
//! position after another.
#![allow(missing_docs)]

pub use coord_core::capability::proof::{closes, sealed};
use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_set_inv;

use super::*;
use crate::commands::proof::{Step, steps};
pub use crate::commands::proof::{Table, commits_all, commits_one, lemma_push_contains};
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

// ---- What the learner commits ----
/// The commands at ACCEPT.
pub open spec fn accepted(table: Table) -> Set<CommandId> {
    table.records.dom().filter(|c: CommandId| table.records[c].phase == Phase::Accept)
}

pub type Votes = Map<CommandId, VoteSet>;

pub open spec fn are_sets(votes: Votes) -> bool {
    forall|c: CommandId| #[trigger] votes.contains_key(c) ==> votes[c].inv()
}

/// What learned `c` by the votes counted for it, if anything did.
pub open spec fn learned_as(mode: LearningMode, votes: Votes, c: CommandId) -> Option<LearnedBy> {
    if votes.contains_key(c) {
        learned_in(mode, votes[c]@)
    } else {
        None
    }
}

/// A pass looked at `c`: it was listed, or every accepted command was.
pub open spec fn looked_at(among: Option<&[CommandId]>, c: CommandId) -> bool {
    match among {
        Some(listed) => listed@.contains(c),
        None => true,
    }
}

/// `fast` is what it was, with those of `committed` that the fast predicate
/// learned.
pub open spec fn notes_fast(
    before: Learning,
    votes: Votes,
    committed: Seq<CommandId>,
    fast: Set<CommandId>,
) -> bool {
    forall|c: CommandId| #[trigger]
        fast.contains(c) <==> before.fast.contains(c) || committed.contains(c) && learned_as(
            before.mode,
            votes,
            c,
        ) == Some(LearnedBy::Fast)
}

pub(in crate::learner) proof fn lemma_commits_one_more(
    first: Table,
    before: Table,
    after: Table,
    gone: Seq<CommandId>,
    c: CommandId,
)
    requires
        commits_all(first, before, gone),
        commits_one(before, after, c),
    ensures
        commits_all(first, after, gone.push(c)),
        accepted(after).len() < accepted(before).len(),
        accepted(after).subset_of(accepted(before)),
{
    let more = gone.push(c);
    assert(more.drop_last() =~= gone);
    assert(more.last() == c);
    assert(steps(before, Step::Commit { c, result: Ok(()) }, after));
    assert(accepted(after) =~= accepted(before).remove(c));
    assert(accepted(before).contains(c));
}

pub(in crate::learner) proof fn lemma_notes_one_more(
    before: Learning,
    votes: Votes,
    committed: Seq<CommandId>,
    fast: Set<CommandId>,
    c: CommandId,
    after: Set<CommandId>,
)
    requires
        notes_fast(before, votes, committed, fast),
        after == if learned_as(before.mode, votes, c) == Some(LearnedBy::Fast) {
            fast.insert(c)
        } else {
            fast
        },
    ensures
        notes_fast(before, votes, committed.push(c), after),
{
    assert forall|d: CommandId| #[trigger]
        after.contains(d) <==> before.fast.contains(d) || committed.push(c).contains(d)
            && learned_as(before.mode, votes, d) == Some(LearnedBy::Fast) by {
        lemma_push_contains(committed, c, d);
    }
}

} // verus!
