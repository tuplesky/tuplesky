//! What the proofs of [`outcome`](super) take on trust of the answer to a
//! command that was decided as nothing.
#![allow(missing_docs)]
#![verus::trusted]

use coord_storage::retry::{decided_nothing_digest, decided_nothing_response};
use coord_types::identity::Digest32;
use vstd::prelude::*;

verus! {

/// The one response to a command decided as nothing.
pub uninterp spec fn nothing_response() -> Seq<u8>;

/// The digest of it.
pub uninterp spec fn nothing_digest() -> Digest32;

pub assume_specification[ decided_nothing_response ]() -> (r: Vec<u8>)
    ensures
        r@ == nothing_response(),
;

pub assume_specification[ decided_nothing_digest ]() -> (r: Digest32)
    ensures
        r == nothing_digest(),
;

} // verus!
