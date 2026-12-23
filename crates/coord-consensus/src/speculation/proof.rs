//! A tentative result is released only with its whole prefix committed
//! (task-d138; design Sections 4.3, 4.5).
#![allow(missing_docs)]

pub use coord_core::capability::proof::sealed;
pub use coord_types::laws::{lemma_push_to_set, lemma_take_push};
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::digest32::lemma_ordered,
    coord_types::ids::proof::execution_position::lemma_ordered,
}

#[verifier::external_type_specification]
pub struct ExSpeculationRequest(SpeculationRequest);

#[verifier::external_type_specification]
pub struct ExTentativeOutcome(TentativeOutcome);

#[verifier::external_type_specification]
pub struct ExSpeculationMismatch(SpeculationMismatch);

/// The tentative outcomes of one leader ballot.
pub struct Tentative {
    pub outcomes: Map<CommandId, TentativeOutcome>,
    pub declined: Set<CommandId>,
    pub released: Set<CommandId>,
    pub bound: usize,
}

impl Tentative {
    pub open spec fn none(bound: usize) -> Tentative {
        Tentative { outcomes: Map::empty(), declined: Set::empty(), released: Set::empty(), bound }
    }

    /// What was released stays as it was.
    pub open spec fn recording(self, outcome: TentativeOutcome) -> Tentative {
        if self.released.contains(outcome.command) {
            self
        } else {
            Tentative {
                outcomes: self.outcomes.insert(outcome.command, outcome),
                declined: self.declined.remove(outcome.command),
                ..self
            }
        }
    }

    pub open spec fn forgetting(self, command: CommandId) -> Tentative {
        Tentative {
            outcomes: self.outcomes.remove(command),
            declined: self.declined.remove(command),
            released: self.released.remove(command),
            ..self
        }
    }

    /// The proposals before `at` all have an outcome, and the one there may
    /// be asked for.
    pub open spec fn may_ask_at(
        self,
        proposals: Seq<CommandId>,
        executed: ExecutionPosition,
        at: int,
    ) -> bool {
        &&& 0 <= at < proposals.len()
        &&& at < self.bound
        &&& forall|i: int| 0 <= i < at ==> self.outcomes.contains_key(#[trigger] proposals[i])
        &&& !self.outcomes.contains_key(proposals[at])
        &&& !self.declined.contains(proposals[at])
        &&& executed@ + at + 1 <= u64::MAX
    }

    pub open spec fn may_ask(self, proposals: Seq<CommandId>, executed: ExecutionPosition) -> bool {
        exists|at: int| self.may_ask_at(proposals, executed, at)
    }

    /// `request` is for the first proposal with no outcome, after all those
    /// before it, at the position it takes once they have executed.
    pub open spec fn asks(
        self,
        proposals: Seq<CommandId>,
        executed: ExecutionPosition,
        request: SpeculationRequest,
    ) -> bool {
        let at = request.prefix@.len() as int;
        &&& self.may_ask_at(proposals, executed, at)
        &&& request.command == proposals[at]
        &&& request.prefix@ == proposals.take(at)
        &&& request.position@ == executed@ + at + 1
    }

    /// What was released for `command` is not what it came to.
    pub open spec fn contradicts(
        self,
        command: CommandId,
        position: ExecutionPosition,
        result_digest: Digest32,
    ) -> bool {
        &&& self.released.contains(command)
        &&& self.outcomes.contains_key(command)
        &&& self.outcomes[command].position != position || self.outcomes[command].result_digest
            != result_digest
    }
}

impl Speculation {
    /// Each outcome is of the command it is kept for, and each command that
    /// was released has one.
    pub open(in crate::speculation) spec fn inv(self) -> bool {
        &&& btree_map_inv(&self.outcomes)
        &&& btree_set_inv(&self.declined)
        &&& btree_set_inv(&self.released)
        &&& forall|c: CommandId| #[trigger]
            self@.outcomes.contains_key(c) ==> self@.outcomes[c].command == c
        &&& self@.released.subset_of(self@.outcomes.dom())
    }
}

impl View for Speculation {
    type V = Tentative;

    open(in crate::speculation) spec fn view(&self) -> Tentative {
        Tentative {
            outcomes: self.outcomes@,
            declined: self.declined@,
            released: self.released@,
            bound: self.bound,
        }
    }
}

/// `result` is the tentative outcome of its command, sealed under `ballot`,
/// and says that it is speculative.
pub open spec fn is_outcome(
    result: ReleasedResult,
    outcome: TentativeOutcome,
    ballot: (ConfigurationEpoch, Ballot),
) -> bool {
    let record = result@.established@;
    &&& record.command == outcome.command
    &&& record.epoch == ballot.0
    &&& record.ballot == ballot.1
    &&& record.position == outcome.position
    &&& record.result_digest == outcome.result_digest
    &&& record.revision == outcome.revision
    &&& result@.response == outcome.response@
    &&& result@.speculative
}

/// The commands that `out` has results of.
pub open spec fn commands(out: Seq<ReleasedResult>) -> Seq<CommandId> {
    out.map_values(|result: ReleasedResult| result@.established@.command)
}

/// Everything in `out` is the outcome of a command the walk went through and
/// that was not released before.
pub open spec fn all_released(
    before: Tentative,
    ballot: (ConfigurationEpoch, Ballot),
    walked: Seq<CommandId>,
    out: Seq<ReleasedResult>,
) -> bool {
    forall|i: int|
        0 <= i < out.len() ==> {
            let command = (#[trigger] out[i])@.established@.command;
            &&& walked.contains(command)
            &&& before.outcomes.contains_key(command)
            &&& !before.released.contains(command)
            &&& is_outcome(out[i], before.outcomes[command], ballot)
        }
}

/// Everything in `out` is marked as released, for `reconcile` to check once it
/// executes, on top of what was marked before, and nothing else changed.
pub open spec fn marked(before: Tentative, after: Tentative, out: Seq<ReleasedResult>) -> bool {
    after == (Tentative { released: before.released.union(commands(out).to_set()), ..before })
}

pub proof fn lemma_no_commands(out: Seq<ReleasedResult>)
    requires
        out.len() == 0,
    ensures
        commands(out).to_set() == Set::<CommandId>::empty(),
{
    assert(commands(out).to_set() =~= Set::<CommandId>::empty());
}

pub proof fn lemma_commands_next(out: Seq<ReleasedResult>, i: int)
    requires
        0 <= i < out.len(),
    ensures
        commands(out.take(i + 1)).to_set() == commands(out.take(i)).to_set().insert(
            out[i]@.established@.command,
        ),
{
    let next = out[i]@.established@.command;
    assert(commands(out.take(i + 1)) =~= commands(out.take(i)).push(next));
    lemma_push_to_set(commands(out.take(i)), next);
}

/// Marking the next result as well.
pub proof fn lemma_marked_next(
    before: Tentative,
    now: Tentative,
    out: Seq<ReleasedResult>,
    next: ReleasedResult,
)
    requires
        marked(before, now, out),
    ensures
        marked(
            before,
            Tentative { released: now.released.insert(next@.established@.command), ..now },
            out.push(next),
        ),
{
    let command = next@.established@.command;
    assert(commands(out.push(next)) =~= commands(out).push(command));
    lemma_push_to_set(commands(out), command);
    assert(now.released.insert(command) =~= before.released.union(
        commands(out.push(next)).to_set(),
    ));
}

/// Without the marks of `out`, those from before are left, since none of
/// `out` was released before.
pub proof fn lemma_unmarked(
    before: Tentative,
    ballot: (ConfigurationEpoch, Ballot),
    walked: Seq<CommandId>,
    out: Seq<ReleasedResult>,
)
    requires
        all_released(before, ballot, walked, out),
    ensures
        before.released.union(commands(out).to_set()).difference(commands(out).to_set())
            == before.released,
{
    let gone = commands(out).to_set();
    assert forall|c: CommandId| #[trigger] gone.contains(c) implies !before.released.contains(
        c,
    ) by {
        let i = choose|i: int| 0 <= i < commands(out).len() && commands(out)[i] == c;
        assert(out[i]@.established@.command == c);
    }
    assert(before.released.union(gone).difference(gone) =~= before.released);
}

/// No command's result is in `out` twice.
pub open spec fn each_once(out: Seq<ReleasedResult>) -> bool {
    commands(out).no_duplicates()
}

/// The next result is of a command that none before it is of.
pub proof fn lemma_once_more(
    before: Tentative,
    now: Tentative,
    out: Seq<ReleasedResult>,
    next: ReleasedResult,
)
    requires
        each_once(out),
        marked(before, now, out),
        !now.released.contains(next@.established@.command),
    ensures
        each_once(out.push(next)),
{
    assert(commands(out.push(next)) =~= commands(out).push(next@.established@.command));
}

/// Every call of `committed` for a command of `walked` said yes. What a yes
/// means is `committed`'s to say.
#[verifier::prophetic]
pub open spec fn all_committed<C: Fn(&CommandId) -> bool>(
    committed: C,
    walked: Seq<CommandId>,
) -> bool {
    forall|i: int| 0 <= i < walked.len() ==> said_yes(committed, #[trigger] walked[i])
}

#[verifier::prophetic]
pub open spec fn said_yes<C: Fn(&CommandId) -> bool>(committed: C, command: CommandId) -> bool {
    committed.ensures((&command,), true)
}

pub proof fn lemma_all_committed<C: Fn(&CommandId) -> bool>(
    committed: C,
    walked: Seq<CommandId>,
    next: CommandId,
)
    requires
        all_committed(committed, walked),
        said_yes(committed, next),
    ensures
        all_committed(committed, walked.push(next)),
{
}

/// One more command walked keeps what was released.
pub proof fn lemma_walked(
    before: Tentative,
    ballot: (ConfigurationEpoch, Ballot),
    walked: Seq<CommandId>,
    next: CommandId,
    out: Seq<ReleasedResult>,
)
    requires
        all_released(before, ballot, walked, out),
    ensures
        all_released(before, ballot, walked.push(next), out),
{
    let now = walked.push(next);
    assert forall|c: CommandId| walked.contains(c) implies #[trigger] now.contains(c) by {
        let i = choose|i: int| 0 <= i < walked.len() && walked[i] == c;
        assert(now[i] == c);
    }
}

/// `committed` said no to `proposals[at]`, or it has no outcome. Past the last
/// one there is nothing left to ask.
#[verifier::prophetic]
pub open spec fn stops_at<C: Fn(&CommandId) -> bool>(
    committed: C,
    before: Tentative,
    proposals: Seq<CommandId>,
    at: int,
) -> bool {
    at < proposals.len() ==> {
        ||| committed.ensures((&proposals[at],), false)
        ||| !before.outcomes.contains_key(proposals[at])
    }
}

/// All of `walked` is marked as released, by this walk or one before.
pub open spec fn all_marked(after: Tentative, walked: Seq<CommandId>) -> bool {
    forall|i: int| 0 <= i < walked.len() ==> after.released.contains(#[trigger] walked[i])
}

/// `out` was released by a walk of `proposals` that went as far as it could:
/// `committed` said yes to all it went through, all of that is marked, and
/// nothing else was released.
#[verifier::prophetic]
pub open spec fn went<I: Iterator<Item = CommandId>, C: Fn(&CommandId) -> bool>(
    proposals: I,
    committed: C,
    before: Tentative,
    after: Tentative,
    ballot: (ConfigurationEpoch, Ballot),
    out: Seq<ReleasedResult>,
) -> bool {
    exists|walked: Seq<CommandId>|
        {
            &&& all_committed(committed, walked)
            &&& #[trigger] all_released(before, ballot, walked, out)
            &&& all_marked(after, walked)
            &&& stops_at(committed, before, proposals.remaining(), walked.len() as int)
            &&& walked.len() <= proposals.remaining().len()
            &&& walked == proposals.remaining().take(walked.len() as int)
        }
}

/// `result` is of one of `proposals`, and it and all before it are
/// `committed`.
pub open spec fn whole_prefix_committed(
    result: ReleasedResult,
    proposals: Seq<CommandId>,
    committed: Set<CommandId>,
) -> bool {
    exists|at: int|
        {
            &&& 0 <= at < proposals.len()
            &&& #[trigger] proposals[at] == result@.established@.command
            &&& forall|i: int| 0 <= i <= at ==> committed.contains(#[trigger] proposals[i])
        }
}

/// A result is released only with its whole prefix committed, if its caller
/// gives what this asks: `proposals` is the leader's order, and `says` answers
/// yes only for what is `committed`. Both are the leader's, for Ring 2 to
/// prove (task-d139).
pub proof fn theorem_released_with_its_prefix<
    I: Iterator<Item = CommandId>,
    C: Fn(&CommandId) -> bool,
>(
    proposals: I,
    says: C,
    committed: Set<CommandId>,
    before: Tentative,
    after: Tentative,
    ballot: (ConfigurationEpoch, Ballot),
    out: Seq<ReleasedResult>,
)
    requires
        went(proposals, says, before, after, ballot, out),
        forall|c: CommandId| #[trigger] said_yes(says, c) ==> committed.contains(c),
    ensures
        forall|i: int|
            0 <= i < out.len() ==> whole_prefix_committed(
                #[trigger] out[i],
                proposals.remaining(),
                committed,
            ),
{
    let all = proposals.remaining();
    let walked = choose|walked: Seq<CommandId>|
        {
            &&& all_committed(says, walked)
            &&& #[trigger] all_released(before, ballot, walked, out)
            &&& walked.len() <= all.len()
            &&& walked == all.take(walked.len() as int)
        };
    assert forall|i: int| 0 <= i < out.len() implies whole_prefix_committed(
        #[trigger] out[i],
        all,
        committed,
    ) by {
        let command = out[i]@.established@.command;
        assert(walked.contains(command));
        let at = choose|at: int| 0 <= at < walked.len() && walked[at] == command;
        assert(all[at] == command);
        assert forall|j: int| 0 <= j <= at implies committed.contains(#[trigger] all[j]) by {
            assert(walked[j] == all[j]);
        }
    }
}

} // verus!
