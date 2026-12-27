//! What the normal-operation guards establish (task-d138; design Section
//! 4.7).
#![allow(missing_docs)]

use vstd::prelude::*;

use super::*;

coord_types::verus_serde!(Phase);
coord_types::verus_ord!(Phase, phase, |phase| -> u8 { rank(phase) }, []);

verus! {

#[verifier::external_type_specification]
pub struct ExGuardViolation(GuardViolation);

pub open spec fn rank(phase: Phase) -> u8 {
    match phase {
        Phase::Start => 0,
        Phase::PreAccept => 1,
        Phase::Accept => 2,
        Phase::Commit => 3,
        Phase::Executed => 4,
    }
}

/// The phase of a dependency can be asked for.
#[verifier::prophetic]
pub open spec fn readable<F: Fn(&CommandId) -> Option<Phase>>(
    deps: Seq<CommandId>,
    phase_of: F,
) -> bool {
    forall|i: int| #![trigger deps[i]] 0 <= i < deps.len() ==> phase_of.requires((&deps[i],))
}

/// `dep` was read at `minimum` or a later phase.
#[verifier::prophetic]
pub open spec fn reached<F: Fn(&CommandId) -> Option<Phase>>(
    dep: CommandId,
    phase_of: F,
    minimum: Phase,
) -> bool {
    exists|phase: Phase| #[trigger]
        phase_of.ensures((&dep,), Some(phase)) && rank(phase) >= rank(minimum)
}

/// `dep` was read below `minimum`.
#[verifier::prophetic]
pub open spec fn short_of<F: Fn(&CommandId) -> Option<Phase>>(
    dep: CommandId,
    phase_of: F,
    minimum: Phase,
) -> bool {
    exists|phase: Phase| #[trigger]
        phase_of.ensures((&dep,), Some(phase)) && rank(phase) < rank(minimum)
}

/// What a guard that asks for `minimum` calls a known `dep` below it.
pub open spec fn missed(minimum: Phase, dep: CommandId) -> GuardViolation {
    match minimum {
        Phase::Commit => GuardViolation::DependencyNotCommitted { dep },
        Phase::Executed => GuardViolation::DependencyNotExecuted { dep },
        _ => GuardViolation::DependencyNotAccepted { dep },
    }
}

/// The guard's answer: every dependency has reached `minimum`, or the one
/// named has not, for the reason given.
#[verifier::prophetic]
pub open spec fn guarded<F: Fn(&CommandId) -> Option<Phase>>(
    deps: Seq<CommandId>,
    phase_of: F,
    minimum: Phase,
    result: Result<(), GuardViolation>,
) -> bool {
    match result {
        Ok(()) => forall|i: int|
            0 <= i < deps.len() ==> reached(#[trigger] deps[i], phase_of, minimum),
        Err(GuardViolation::DependencyUnknown { dep }) => deps.contains(dep) && phase_of.ensures(
            (&dep,),
            None,
        ),
        Err(error) => exists|i: int|
            0 <= i < deps.len() && error == missed(minimum, #[trigger] deps[i]) && short_of(
                deps[i],
                phase_of,
                minimum,
            ),
    }
}

} // verus!
