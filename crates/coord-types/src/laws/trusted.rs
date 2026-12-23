//! What the laws of the identifiers take on trust: how the standard library
//! orders arrays, which vstd does not say.
#![verus::trusted]
use core::cmp::Ordering;

use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::prelude::*;

verus! {

pub assume_specification<T: Ord, const N: usize>[ <[T; N] as Ord>::cmp ](
    a: &[T; N],
    b: &[T; N],
) -> Ordering
;

/// The order of byte arrays is total, and its equality is `==`.
pub broadcast axiom fn axiom_bytes_ordered<const N: usize>()
    ensures
        #[trigger] obeys_cmp::<[u8; N]>(),
        obeys_cmp_concrete_eq::<[u8; N]>(),
;

} // verus!
