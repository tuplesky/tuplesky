//! Eligibility for a leader's read overlay. A missed release disqualifies
//! the whole group, even if subsequent commands are released.
use coord_core::capability::ReleasedResult;
use coord_types::ids::{ExecutionPosition, KvRevision};
use coord_types::{CommandId, Digest32};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::digest32::lemma_ordered,
};

} // verus!
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Coverage {
    /// No batch is missing a final release.
    Complete,
    /// The latest batch still needs its own release.
    Pending,
    /// A prior batch missed its release. Only journal durability can help.
    Blocked,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Coverage {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == if self == Self::Complete { Self::Pending } else { Self::Blocked },
    ))]
    pub(super) fn submit(self) -> Self {
        match self {
            Self::Complete => Self::Pending,
            _ => Self::Blocked,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == if self == Self::Pending
            && !released@.speculative
            && released@.established@.command == command
            && released@.established@.position == position
            && released@.established@.result_digest == digest
            && released@.established@.revision == revision {
            Self::Complete
        } else { self },
    ))]
    pub(super) fn release(
        self,
        command: CommandId,
        position: ExecutionPosition,
        digest: Digest32,
        revision: Option<KvRevision>,
        released: &ReleasedResult,
    ) -> Self {
        let result = released.established();
        let matching = result.command() == command
            && result.position() == position
            && result.result_digest() == digest
            && result.revision() == revision;
        let speculative = released.speculative();
        match self {
            Self::Pending if matching && !speculative => Self::Complete,
            _ => self,
        }
    }
}
