//! Eligibility for a leader's read overlay. A missed release disqualifies
//! the whole group, even if subsequent commands are released.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Coverage {
    Complete,
    Pending,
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
        ensures r == if self == Self::Pending && matching && !speculative {
            Self::Complete
        } else { self },
    ))]
    pub(super) fn release(self, matching: bool, speculative: bool) -> Self {
        match self {
            Self::Pending if matching && !speculative => Self::Complete,
            _ => self,
        }
    }
}
