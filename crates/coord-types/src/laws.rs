//! The laws a derived `==` and a derived order keep, for the proofs of every
//! crate (task-d138). Only Verus compiles this module.
//!
//! Verus proves a derive's code against what these macros state, so that `==`
//! is equality and the order is total are theorems of each type, not
//! assumptions about it.
#![allow(missing_docs)]

pub mod trusted;

use vstd::laws_cmp::{
    obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord,
    obeys_partial_cmp_spec_properties,
};
use vstd::laws_eq::obeys_eq_spec_properties;
use vstd::prelude::*;
use vstd::std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec};

verus! {

/// `==` of byte arrays is equality.
pub broadcast proof fn lemma_bytes_eq<const N: usize>(a: [u8; N], b: [u8; N])
    ensures
        #[trigger] a.eq_spec(&b) <==> a == b,
{
    if a.eq_spec(&b) {
        assert(a =~= b);
    }
}

/// `cmp` of byte arrays is their `cmp_spec`.
pub broadcast proof fn lemma_bytes_cmp<const N: usize>()
    ensures
        #[trigger] <[u8; N] as OrdSpec>::obeys_cmp_spec(),
{
    broadcast use trusted::axiom_bytes_ordered;

    assert(obeys_cmp::<[u8; N]>());
    reveal(obeys_cmp_ord);
}

pub broadcast group group_bytes {
    lemma_bytes_eq,
    lemma_bytes_cmp,
}

/// A type whose `==` is equality, and which `key` orders and tells apart, is
/// ordered as its key is.
pub proof fn lemma_ordered_by<T: Ord, K: Ord>(key: spec_fn(T) -> K)
    requires
        obeys_cmp::<K>(),
        obeys_cmp_concrete_eq::<K>(),
        T::obeys_eq_spec(),
        T::obeys_partial_cmp_spec(),
        T::obeys_cmp_spec(),
        forall|a: T, b: T| #[trigger] a.eq_spec(&b) <==> a == b,
        forall|a: T, b: T| #[trigger] a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)),
        forall|a: T, b: T| #[trigger] a.cmp_spec(&b) == key(a).cmp_spec(&key(b)),
        forall|a: T, b: T| #[trigger] key(a) == #[trigger] key(b) ==> a == b,
    ensures
        obeys_cmp::<T>(),
        obeys_cmp_concrete_eq::<T>(),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    reveal(obeys_partial_cmp_spec_properties);
    assert forall|a: T, b: T| #[trigger] a.cmp_spec(&b) is Equal <==> a == b by {
        assert(key(a).cmp_spec(&key(b)) is Equal <==> key(a) == key(b));
    }
}

/// One more read of a sequence.
pub proof fn lemma_take_push<T>(all: Seq<T>, read: int)
    requires
        0 <= read < all.len(),
    ensures
        all.take(read + 1) == all.take(read).push(all[read]),
        read + 1 == all.len() ==> all.take(read + 1) == all,
{
    assert(all.take(read + 1) =~= all.take(read).push(all[read]));
    if read + 1 == all.len() {
        assert(all.take(read + 1) =~= all);
    }
}

/// One more in a sequence is one more in its set.
pub proof fn lemma_push_to_set<T>(all: Seq<T>, next: T)
    ensures
        all.push(next).to_set() == all.to_set().insert(next),
{
    let after = all.push(next);
    assert(after.to_set() =~= all.to_set().insert(next)) by {
        assert(after[all.len() as int] == next);
        assert forall|x: T| all.contains(x) implies #[trigger] after.contains(x) by {
            let i = choose|i: int| 0 <= i < all.len() && all[i] == x;
            assert(after[i] == x);
        }
    }
}

/// One more read of a sequence, as the set of what is read.
pub proof fn lemma_take_next<T>(all: Seq<T>, read: int)
    requires
        0 <= read < all.len(),
    ensures
        all.take(read + 1).to_set() == all.take(read).to_set().insert(all[read]),
        read + 1 == all.len() ==> all.take(read + 1) == all,
{
    lemma_take_push(all, read);
    lemma_push_to_set(all.take(read), all[read]);
}

} // verus!
/// serde's traits without their derive, whose code Verus would try to prove.
#[doc(hidden)]
#[macro_export]
macro_rules! verus_serde {
    ($type:ty) => {
        $crate::verus_serde!($type, Serialize);
        $crate::verus_serde!($type, Deserialize);
    };
    ($type:ty, Serialize) => {
        impl serde::Serialize for $type {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                unimplemented!()
            }
        }
    };
    ($type:ty, Deserialize) => {
        impl<'de> serde::Deserialize<'de> for $type {
            fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
                unimplemented!()
            }
        }
    };
}

/// `Debug` without its derive, for a type with a ghost field, which has none.
#[doc(hidden)]
#[macro_export]
macro_rules! verus_debug {
    ($type:ty) => {
        impl core::fmt::Debug for $type {
            fn fmt(&self, _: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                unimplemented!()
            }
        }
    };
}

/// `==` without its derive, for a type with a field whose `==` Verus has no
/// contract of: no proved code can compare two.
#[doc(hidden)]
#[macro_export]
macro_rules! verus_partial_eq {
    ($type:ty) => {
        impl PartialEq for $type {
            fn eq(&self, _: &Self) -> bool {
                unimplemented!()
            }
        }

        impl Eq for $type {}
    };
}

/// `==` is equality.
#[doc(hidden)]
#[macro_export]
macro_rules! verus_eq {
    ($type:ident) => {
        verus! {

        impl vstd::std_specs::cmp::PartialEqSpecImpl for $type {
            open spec fn obeys_eq_spec() -> bool {
                true
            }

            open spec fn eq_spec(&self, other: &Self) -> bool {
                *self == *other
            }
        }

        } // verus!
    };
}

/// `==` is equality, and the order is total and is `$key`'s. `$module` holds
/// the theorem, `lemma_ordered`, which rests on `$lemma`, the key's own.
#[doc(hidden)]
#[macro_export]
macro_rules! verus_ord {
    ($type:ident, $module:ident, |$x:ident| -> $value:ty { $key:expr }, [$($lemma:tt)*]) => {
        $crate::verus_eq!($type);

        verus! {

        impl $type {
            /// What the order compares.
            pub open spec fn order_key(self) -> $value {
                let $x = self;
                $key
            }
        }

        impl vstd::std_specs::cmp::PartialOrdSpecImpl for $type {
            open spec fn obeys_partial_cmp_spec() -> bool {
                true
            }

            open spec fn partial_cmp_spec(&self, other: &Self) -> Option<core::cmp::Ordering> {
                Some(vstd::std_specs::cmp::OrdSpec::cmp_spec(&self.order_key(), &other.order_key()))
            }
        }

        impl vstd::std_specs::cmp::OrdSpecImpl for $type {
            open spec fn obeys_cmp_spec() -> bool {
                true
            }

            open spec fn cmp_spec(&self, other: &Self) -> core::cmp::Ordering {
                vstd::std_specs::cmp::OrdSpec::cmp_spec(&self.order_key(), &other.order_key())
            }
        }

        pub mod $module {
            use super::*;

            pub broadcast proof fn lemma_ordered()
                ensures
                    #[trigger] vstd::laws_cmp::obeys_cmp::<$type>(),
                    vstd::laws_cmp::obeys_cmp_concrete_eq::<$type>(),
            {
                $($lemma)*
                assert(vstd::laws_cmp::obeys_cmp::<$value>());
                $crate::laws::lemma_ordered_by(|x: $type| x.order_key());
            }

            pub broadcast proof fn lemma_eq(a: $type, b: $type)
                ensures
                    #[trigger] vstd::std_specs::cmp::PartialEqSpec::eq_spec(&a, &b) == (a == b),
            {
            }

            pub broadcast proof fn lemma_cmp(a: $type, b: $type)
                ensures
                    #[trigger] vstd::std_specs::cmp::OrdSpec::cmp_spec(&a, &b)
                        == vstd::std_specs::cmp::OrdSpec::cmp_spec(&a.order_key(), &b.order_key()),
            {
            }

            pub broadcast proof fn lemma_partial_cmp(a: $type, b: $type)
                ensures
                    #[trigger] vstd::std_specs::cmp::PartialOrdSpec::partial_cmp_spec(&a, &b)
                        == Some(vstd::std_specs::cmp::OrdSpec::cmp_spec(&a.order_key(), &b.order_key())),
            {
            }

            pub broadcast proof fn lemma_obeys_cmp()
                ensures
                    #[trigger] <$type as vstd::std_specs::cmp::OrdSpec>::obeys_cmp_spec(),
            {
            }

            /// What the comparisons say, for the module of the type: Verus
            /// may otherwise reach the derived code before their definitions.
            pub broadcast group comparisons {
                lemma_eq,
                lemma_cmp,
                lemma_partial_cmp,
                lemma_obeys_cmp,
            }
        }

        } // verus!
    };
}
