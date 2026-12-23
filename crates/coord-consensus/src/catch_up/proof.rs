//! What a replica executed since it booted and no donor has confirmed is kept
//! until one does (task-d138, task-d25).
#![allow(missing_docs)]

use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};

use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::execution_position::lemma_ordered,
}

#[verifier::external_type_specification]
pub struct ExOwnExecution(OwnExecution);

#[verifier::external_type_specification]
pub(crate) struct ExSinceBoot(SinceBoot);

/// Its set and its map are ones the standard library made.
pub(crate) open spec fn is_whole(since: SinceBoot) -> bool {
    btree_set_inv(&since.expected) && btree_map_inv(&since.outcomes)
}

} // verus!
