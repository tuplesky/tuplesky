//! Command phases and the source normal-operation guards (design Section
//! 4.7; prototype phase constants and the unenforced `TODO` in
//! `swift/swift.go` `fastAckFromLeader`).
use coord_types::CommandId;
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use proof::phase::comparisons;

} // verus!
/// Phase of a command at one replica.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Phase {
    /// Known by identity only (a descriptor exists, no payload yet).
    Start,
    /// Payload and local dependencies recorded; fast acknowledgement sent.
    PreAccept,
    /// The leader's order adopted.
    Accept,
    /// Learned (fast or slow quorum).
    Commit,
    /// Executed at its position.
    Executed,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Phase {
    /// The violation of a guard that asks for this phase, by a dependency
    /// that is known and has not reached it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == missed(self, dep)))]
    const fn missed_by(self, dep: CommandId) -> GuardViolation {
        match self {
            Phase::Start | Phase::PreAccept | Phase::Accept => {
                GuardViolation::DependencyNotAccepted { dep }
            }
            Phase::Commit => GuardViolation::DependencyNotCommitted { dep },
            Phase::Executed => GuardViolation::DependencyNotExecuted { dep },
        }
    }
}

/// A normal-operation guard did not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum GuardViolation {
    /// A direct dependency is not known at all (a half-initialized or
    /// pending-ingress placeholder cannot satisfy a guard).
    DependencyUnknown {
        /// Dependency.
        dep: CommandId,
    },
    /// A direct dependency is below ACCEPT.
    DependencyNotAccepted {
        /// Dependency.
        dep: CommandId,
    },
    /// A dependency is below COMMIT.
    DependencyNotCommitted {
        /// Dependency.
        dep: CommandId,
    },
    /// A dependency has not executed.
    DependencyNotExecuted {
        /// Dependency.
        dep: CommandId,
    },
}

#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        readable(deps@, phase_of),
    ensures
        guarded(deps@, phase_of, minimum, r),
))]
fn check(
    deps: &[CommandId],
    phase_of: impl Fn(&CommandId) -> Option<Phase>,
    minimum: Phase,
) -> Result<(), GuardViolation> {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == deps@,
            readable(deps@, phase_of),
            forall|i: int|
                0 <= i < iter.index() ==> reached(#[trigger] deps@[i], phase_of, minimum),
    ))]
    for dep in deps {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(deps@[iter.index()] == *dep);
        }
        match phase_of(dep) {
            None => return Err(GuardViolation::DependencyUnknown { dep: *dep }),
            Some(p) if p < minimum => return Err(minimum.missed_by(*dep)),
            Some(_) => {}
        }
    }
    Ok(())
}

/// Entering ACCEPT requires every direct dependency in ACCEPT or COMMIT.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        readable(deps@, phase_of),
    ensures
        guarded(deps@, phase_of, Phase::Accept, r),
))]
pub fn guard_accept(
    deps: &[CommandId],
    phase_of: impl Fn(&CommandId) -> Option<Phase>,
) -> Result<(), GuardViolation> {
    check(deps, phase_of, Phase::Accept)
}

/// Entering COMMIT requires every dependency committed.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        readable(deps@, phase_of),
    ensures
        guarded(deps@, phase_of, Phase::Commit, r),
))]
pub fn guard_commit(
    deps: &[CommandId],
    phase_of: impl Fn(&CommandId) -> Option<Phase>,
) -> Result<(), GuardViolation> {
    check(deps, phase_of, Phase::Commit)
}

/// Finalized execution requires every dependency executed.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        readable(deps@, phase_of),
    ensures
        guarded(deps@, phase_of, Phase::Executed, r),
))]
pub fn guard_execute(
    deps: &[CommandId],
    phase_of: impl Fn(&CommandId) -> Option<Phase>,
) -> Result<(), GuardViolation> {
    check(deps, phase_of, Phase::Executed)
}
