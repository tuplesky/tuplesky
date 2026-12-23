//! The laws of a transition (task-d138).
#![allow(missing_docs)]

use coord_types::ids::proof::configuration_epoch;
use coord_types::ids::proof::digest32;
use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::prelude::*;

use super::*;

coord_types::verus_serde!(Transition);
coord_types::verus_ord!(
    Transition,
    transition,
    |transition| -> (ConfigurationEpoch, ConfigurationEpoch, Digest32) {
        (transition.from, transition.to, transition.subject)
    },
    [
        broadcast use {configuration_epoch::lemma_ordered, digest32::lemma_ordered};
        lemma_transition_key();
    ]
);

verus! {

/// The order of a transition's fields tells two transitions apart.
proof fn lemma_transition_key()
    ensures
        obeys_cmp_concrete_eq::<(ConfigurationEpoch, ConfigurationEpoch, Digest32)>(),
{
    broadcast use {configuration_epoch::lemma_ordered, digest32::lemma_ordered};

    assert(obeys_cmp::<ConfigurationEpoch>());
    assert(obeys_cmp::<Digest32>());
}

} // verus!
