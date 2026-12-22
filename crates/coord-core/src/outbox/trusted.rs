//! What the outbox's proofs take on trust.
#![verus::trusted]
use core::cmp::Ordering;

use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ConfigurationEpoch, DomainId, LocalJournalSeq, ReplicaId, ReplicaIncarnation,
};
use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::prelude::*;
use vstd::std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec};

use super::PendingSend;
use crate::effect::{BarrierId, BootId, Effect, EffectContext, PeerId};

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExReplicaIncarnation(ReplicaIncarnation);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExLocalJournalSeq(LocalJournalSeq);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExConfigurationEpoch(ConfigurationEpoch);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDigest32(Digest32);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDomainId(DomainId);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExReplicaId(ReplicaId);

#[verifier::external_type_specification]
pub struct ExBallot(Ballot);

#[verifier::external_type_specification]
pub struct ExBootId(BootId);

#[verifier::external_type_specification]
pub struct ExBarrierId(BarrierId);

#[verifier::external_type_specification]
pub struct ExPeerId(PeerId);

#[verifier::external_type_specification]
pub struct ExEffectContext(EffectContext);

#[verifier::external_type_specification]
pub struct ExPendingSend(PendingSend);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExEffect(Effect);

/// The `SendWhenDurable` holding a send's four parts.
pub uninterp spec fn effect_of(send: PendingSend) -> Effect;

/// The derived order of a barrier is total, and its equality is `==`.
pub broadcast axiom fn axiom_barrier_id_ord()
    ensures
        #[trigger] obeys_cmp::<BarrierId>(),
        obeys_cmp_concrete_eq::<BarrierId>(),
;

/// The number a journal sequence holds.
pub uninterp spec fn number(seq: LocalJournalSeq) -> nat;

/// The derived order of a journal sequence is total, and its equality is
/// `==`.
pub broadcast axiom fn axiom_journal_seq_ord()
    ensures
        #[trigger] obeys_cmp::<LocalJournalSeq>(),
        obeys_cmp_concrete_eq::<LocalJournalSeq>(),
;

pub broadcast axiom fn axiom_journal_seq_obeys_partial_cmp()
    ensures
        #[trigger] LocalJournalSeq::obeys_partial_cmp_spec(),
;

pub open spec fn number_order(a: LocalJournalSeq, b: LocalJournalSeq) -> Ordering {
    if number(a) < number(b) {
        Ordering::Less
    } else if number(a) == number(b) {
        Ordering::Equal
    } else {
        Ordering::Greater
    }
}

/// The derived order of a journal sequence is its number's.
pub broadcast axiom fn axiom_journal_seq_partial_cmp(a: LocalJournalSeq, b: LocalJournalSeq)
    ensures
        #[trigger] a.partial_cmp_spec(&b) == Some(number_order(a, b)),
;

pub broadcast axiom fn axiom_journal_seq_cmp(a: LocalJournalSeq, b: LocalJournalSeq)
    ensures
        #[trigger] a.cmp_spec(&b) == number_order(a, b),
;

/// `<` on epochs is their derived order's.
pub broadcast axiom fn axiom_epoch_obeys_partial_cmp()
    ensures
        #[trigger] ConfigurationEpoch::obeys_partial_cmp_spec(),
;

pub broadcast axiom fn axiom_boot_id_obeys_eq()
    ensures
        #[trigger] BootId::obeys_eq_spec(),
;

/// The derived `==` of a boot is equality.
pub broadcast axiom fn axiom_boot_id_eq(x: BootId, y: BootId)
    ensures
        #[trigger] x.eq_spec(&y) <==> x == y,
;

pub broadcast axiom fn axiom_replica_incarnation_obeys_eq()
    ensures
        #[trigger] ReplicaIncarnation::obeys_eq_spec(),
;

/// The derived `==` of an incarnation is equality.
pub broadcast axiom fn axiom_replica_incarnation_eq(x: ReplicaIncarnation, y: ReplicaIncarnation)
    ensures
        #[trigger] x.eq_spec(&y) <==> x == y,
;

pub broadcast axiom fn axiom_peer_id_obeys_eq()
    ensures
        #[trigger] PeerId::obeys_eq_spec(),
;

/// The derived `==` of a peer is equality.
pub broadcast axiom fn axiom_peer_id_eq(x: PeerId, y: PeerId)
    ensures
        #[trigger] x.eq_spec(&y) <==> x == y,
;

pub broadcast axiom fn axiom_ballot_obeys_eq()
    ensures
        #[trigger] Ballot::obeys_eq_spec(),
;

/// The derived `==` of a ballot is equality.
pub broadcast axiom fn axiom_ballot_eq(x: Ballot, y: Ballot)
    ensures
        #[trigger] x.eq_spec(&y) <==> x == y,
;

/// `Ballot::compare_same_epoch`, as `coord-types` writes it.
pub open spec fn same_epoch_order(a: Ballot, b: Ballot) -> Option<Ordering> {
    if a.epoch != b.epoch {
        None
    } else {
        match a.number.cmp_spec(&b.number) {
            Ordering::Equal => Some(a.leader.cmp_spec(&b.leader)),
            order => Some(order),
        }
    }
}

pub assume_specification[ LocalJournalSeq::ZERO ] -> (r: LocalJournalSeq)
    ensures
        number(r) == 0,
;

pub assume_specification[ Ballot::compare_same_epoch ](a: &Ballot, b: &Ballot) -> (r: Option<
    Ordering,
>)
    ensures
        r == same_epoch_order(*a, *b),
;

pub broadcast group trusted {
    axiom_barrier_id_ord,
    axiom_journal_seq_ord,
    axiom_journal_seq_obeys_partial_cmp,
    axiom_journal_seq_partial_cmp,
    axiom_journal_seq_cmp,
    axiom_epoch_obeys_partial_cmp,
    axiom_boot_id_obeys_eq,
    axiom_boot_id_eq,
    axiom_replica_incarnation_obeys_eq,
    axiom_replica_incarnation_eq,
    axiom_peer_id_obeys_eq,
    axiom_peer_id_eq,
    axiom_ballot_obeys_eq,
    axiom_ballot_eq,
}

} // verus!
