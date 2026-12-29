//! A map by position, and a row of bytes held by many (task-d117, step 4).
//!
//! Each function is one call of `imbl`'s or of the standard library's, for
//! which Verus has no contract: what is assumed here is that a map is a map,
//! ordered by position, that a clone of it holds the same, and that two
//! pointers to one row read the same bytes.
#![cfg_attr(verus_keep_ghost, verus::trusted)]

use std::fmt;
use std::sync::Arc;

use imbl::OrdMap;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A row's bytes, or that there is none.
pub type Row = Option<Arc<[u8]>>;

/// A map by position. Cloning it copies a pointer.
#[cfg_attr(
    verus_keep_ghost,
    verus_verify,
    verifier::external_body,
    verifier::accept_recursive_types(V)
)]
pub struct Positions<V: Clone>(OrdMap<u64, V>);

#[cfg(verus_keep_ghost)]
verus! {

impl<V: Clone> View for Positions<V> {
    type V = Map<u64, V>;

    uninterp spec fn view(&self) -> Map<u64, V>;
}

/// What a reader is told: a row's bytes, or that there is none.
pub open spec fn told(row: Option<Vec<u8>>) -> Option<Seq<u8>> {
    match row {
        Some(row) => Some(row@),
        None => None,
    }
}

} // verus!
impl<V: Clone> Clone for Positions<V> {
    fn clone(&self) -> Self {
        self.again()
    }
}

impl<V: Clone> Default for Positions<V> {
    fn default() -> Self {
        Positions::new()
    }
}

impl<V: Clone + PartialEq> PartialEq for Positions<V> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl<V: Clone + fmt::Debug> fmt::Debug for Positions<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<V: Clone> Positions<V> {
    /// An empty map.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r@ == Map::<u64, V>::empty(),
    ))]
    pub fn new() -> Self {
        Positions(OrdMap::new())
    }

    /// The same map, held twice.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r => ensures r@ == self@))]
    pub fn again(&self) -> Self {
        Positions(self.0.clone())
    }

    /// The value at `position`.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r == (if self@.contains_key(position) { Some(&self@[position]) } else { None }),
    ))]
    pub fn get(&self, position: u64) -> Option<&V> {
        self.0.get(&position)
    }

    /// The first position with a value at or past `position`, and its value.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            match r {
                Some((at, value)) => at >= position && self@.contains_key(at) && self@[at] == *value
                    && forall|x: u64| position <= x < at ==> !#[trigger] self@.contains_key(x),
                None => forall|x: u64| position <= x ==> !#[trigger] self@.contains_key(x),
            },
    ))]
    pub fn at_or_after(&self, position: u64) -> Option<(u64, &V)> {
        self.0.get_next(&position).map(|(at, value)| (*at, value))
    }

    /// The last position with a value at or before `position`, and its value.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            match r {
                Some((at, value)) => at <= position && self@.contains_key(at) && self@[at] == *value
                    && forall|x: u64| at < x <= position ==> !#[trigger] self@.contains_key(x),
                None => forall|x: u64| x <= position ==> !#[trigger] self@.contains_key(x),
            },
    ))]
    pub fn at_or_before(&self, position: u64) -> Option<(u64, &V)> {
        self.0.get_prev(&position).map(|(at, value)| (*at, value))
    }

    /// Set the value at `position`, and return the one it had.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            final(self)@ == old(self)@.insert(position, value),
            r == (if old(self)@.contains_key(position) { Some(old(self)@[position]) } else { None }),
    ))]
    pub fn insert(&mut self, position: u64, value: V) -> Option<V> {
        self.0.insert(position, value)
    }

    /// Take the value at `position` out.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            final(self)@ == old(self)@.remove(position),
            r == (if old(self)@.contains_key(position) { Some(old(self)@[position]) } else { None }),
    ))]
    pub fn remove(&mut self, position: u64) -> Option<V> {
        self.0.remove(&position)
    }
}

/// What no proof reads.
impl<V: Clone> Positions<V> {
    /// Values held.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every value with its position, in order.
    pub fn iter(&self) -> impl Iterator<Item = (u64, &V)> {
        self.0.iter().map(|(position, value)| (*position, value))
    }

    /// The first position with a value.
    pub fn first(&self) -> Option<u64> {
        self.0.get_min().map(|(position, _)| *position)
    }

    /// The last.
    pub fn last(&self) -> Option<u64> {
        self.0.get_max().map(|(position, _)| *position)
    }
}

/// Whether `a` and `b` are one row held twice, or both say there is none.
/// Rows of the same bytes that were put apart are not.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body, verus_spec(r =>
    ensures r ==> *a == *b,
))]
pub fn one_row(a: &Row, b: &Row) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

/// Whether `a` and `b` are one thing held twice.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body, verus_spec(r =>
    ensures r ==> *a == *b,
))]
pub fn one_thing<T>(a: &Arc<T>, b: &Arc<T>) -> bool {
    Arc::ptr_eq(a, b)
}

/// A row's bytes, to keep.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body, verus_spec(r =>
    ensures r@ == row@,
))]
pub fn copied(row: &Arc<[u8]>) -> Vec<u8> {
    row.to_vec()
}

/// How many bytes a row has.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body)]
pub fn bytes(row: &Row) -> usize {
    row.as_ref().map_or(0, |row| row.len())
}
