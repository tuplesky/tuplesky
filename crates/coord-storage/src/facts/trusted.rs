//! What the proof of [`facts`](super) takes on trust: two calls of the
//! standard library's, and that five records are records. A plan that holds
//! one of them has no facts, so no proof reads it.
#![cfg_attr(verus_keep_ghost, verus::trusted)]

#[cfg(verus_keep_ghost)]
use coord_state::{GrantRecord, LeaseRecord, PolicyRule, SessionRecord, TrustRule};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExLeaseRecord(LeaseRecord);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSessionRecord(SessionRecord);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExGrantRecord(GrantRecord);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExPolicyRule(PolicyRule);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExTrustRule(TrustRule);

} // verus!
/// Whether `a` and `b` are the same bytes.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body, verus_spec(r =>
    ensures r == (a@ == b@),
))]
pub(super) fn same(a: &[u8], b: &[u8]) -> bool {
    a == b
}

/// The same bytes, to keep.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body, verus_spec(r => ensures r@ == bytes@))]
pub(super) fn copy(bytes: &[u8]) -> Vec<u8> {
    bytes.to_vec()
}
