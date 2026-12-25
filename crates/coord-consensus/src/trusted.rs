//! What the proofs assume of a digest (task-d138): that it is a function of
//! its domain and its parts, and nothing more. That it has no collisions
//! would be false, so a theorem that needs a digest to tell its inputs apart
//! has a collision as its other case. And that there are such things as the
//! facts a verifier attested, which no proof reads.
#![allow(missing_docs)]
#![verus::trusted]

use alloc::vec::Vec;

use coord_core::capability::AdmissionFacts;
use coord_types::identity::{Digest32, HashDomain};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
pub struct ExHashDomain(HashDomain);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExAdmissionFacts(AdmissionFacts);

/// The digest of `parts` under `domain`: BLAKE3 of the parts, each after its
/// length, with the domain's key.
pub uninterp spec fn hash(domain: HashDomain, parts: Seq<Seq<u8>>) -> Digest32;

pub assume_specification[ HashDomain::digest ](domain: HashDomain, parts: &[&[u8]]) -> (r: Digest32)
    ensures
        r == hash(domain, parts@.map_values(|part: &[u8]| part@)),
;

/// The digest of the facts a command is submitted under: what the verifier
/// attested, if it did, and the floor its client acknowledged.
pub uninterp spec fn admitted_under(
    admission: Option<AdmissionFacts>,
    ack_through: u64,
) -> Digest32;

pub assume_specification[ coord_core::capability::admission_digest ](
    facts: Option<&AdmissionFacts>,
    ack_through: u64,
) -> (r: Digest32)
    ensures
        r == admitted_under(
            match facts {
                Some(facts) => Some(*facts),
                None => None,
            },
            ack_through,
        ),
;

/// `listed` is `paths` in another order.
pub open spec fn reordered<D>(paths: Seq<(Vec<u8>, D)>, listed: Seq<(Vec<u8>, D)>) -> bool {
    listed.to_multiset() == paths.to_multiset()
}

pub open spec fn distinct_keys<D>(paths: Seq<(Vec<u8>, D)>) -> bool {
    forall|i: int, j: int|
        0 <= i < j < paths.len() ==> (#[trigger] paths[i]).0@ != (#[trigger] paths[j]).0@
}

/// The order of what a list holds by its keys, which is one order when the
/// keys are distinct.
pub uninterp spec fn in_key_order<D>(paths: Multiset<(Vec<u8>, D)>) -> Seq<(Vec<u8>, D)>;

/// `listed` is `paths` sorted by key.
pub open spec fn listed_by_key<D>(paths: Seq<(Vec<u8>, D)>, listed: Seq<(Vec<u8>, D)>) -> bool {
    &&& reordered(paths, listed)
    &&& distinct_keys(paths) ==> listed == in_key_order(paths.to_multiset())
}

} // verus!
