//! The laws of the barriers and the peers, and the effects as they are
//! declared.
#![allow(missing_docs)]

use coord_types::ids::ReplicaIncarnation;
use coord_types::ids::proof::replica_incarnation;
use coord_types::laws::trusted::axiom_bytes_ordered;
use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::prelude::*;

use super::*;

coord_types::verus_serde!(BootId);
coord_types::verus_serde!(BarrierId);
coord_types::verus_serde!(PeerId);

coord_types::verus_ord!(BootId, boot_id, |boot| -> [u8; 16] { boot.0 }, [broadcast use axiom_bytes_ordered;]);
coord_types::verus_ord!(
    BarrierId,
    barrier_id,
    |barrier| -> (ReplicaIncarnation, [u8; 16], u64) {
        (barrier.node_generation, barrier.boot_id.0, barrier.sequence)
    },
    [
        broadcast use {replica_incarnation::lemma_ordered, axiom_bytes_ordered};
        lemma_barrier_key();
    ]
);
coord_types::verus_eq!(PeerId);

verus! {

/// The order of a barrier's fields tells two barriers apart.
proof fn lemma_barrier_key()
    ensures
        obeys_cmp_concrete_eq::<(ReplicaIncarnation, [u8; 16], u64)>(),
{
    broadcast use {replica_incarnation::lemma_ordered, axiom_bytes_ordered};

    assert(obeys_cmp::<ReplicaIncarnation>());
    assert(obeys_cmp::<[u8; 16]>());
}

#[verifier::external_type_specification]
pub struct ExEffectContext(EffectContext);

#[verifier::external_type_specification]
pub struct ExCollectionId(CollectionId);

#[verifier::external_type_specification]
pub struct ExStoreUpdate(StoreUpdate);

#[verifier::external_type_specification]
pub struct ExApplyBase(ApplyBase);

#[verifier::external_type_specification]
pub struct ExPersistBatch(PersistBatch);

#[verifier::external_type_specification]
pub struct ExReadViewRequest(ReadViewRequest);

#[verifier::external_type_specification]
pub struct ExTimerId(TimerId);

#[verifier::external_type_specification]
pub struct ExEffect(Effect);

} // verus!
