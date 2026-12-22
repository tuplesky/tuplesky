//! Kani harnesses of the crate's panic sites (task-d136). Run by
//! `scripts/ci/check_kani.py`.

use core::hash::Hasher;

use alloc::vec::Vec;

use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::StoreInstanceId;
use serde::de::{
    self, Deserialize, DeserializeSeed, Deserializer, EnumAccess, IntoDeserializer, MapAccess,
    SeqAccess, VariantAccess, Visitor,
};
use serde::{Serialize, forward_to_deserialize_any};

use crate::digest::{DigestHasher, DigestState};
use crate::messages::ProtocolMessage;
use crate::recovery::RecoveryReport;

/// `DigestHasher::write`'s two `expect`s: a write of any bytes, shorter or
/// longer than the sixteen it takes.
#[kani::proof]
#[kani::unwind(18)]
fn a_digest_write_takes_any_length() {
    let bytes: [u8; 17] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= bytes.len());
    let mut hasher: DigestHasher = core::hash::BuildHasher::build_hasher(&DigestState::new());
    hasher.write(&bytes[..len]);
}

/// A deserializer that reads any value of the type asked for: every
/// wider integer, both cases of an option, and `elements` elements in every
/// sequence, map and byte string. What a type's own `Deserialize` refuses is no value of it.
#[derive(Clone, Copy)]
struct Any {
    /// The variant of the next enum, where the harness names it.
    variant: Option<u32>,
    /// A number the solver knows: with one it doesn't, it follows every
    /// loop over a sequence to the harness's bound.
    elements: usize,
}

impl Any {
    /// The same for what is inside.
    fn inner(self) -> Self {
        Any {
            variant: None,
            ..self
        }
    }

    fn sequence(self, left: usize) -> Elements {
        Elements {
            left,
            of: self.inner(),
        }
    }
}

/// A refusal, with nothing in it to format.
#[derive(Debug)]
struct Refused;

impl core::fmt::Display for Refused {
    fn fmt(&self, _: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        Ok(())
    }
}

impl core::error::Error for Refused {}

impl de::Error for Refused {
    fn custom<T: core::fmt::Display>(_: T) -> Self {
        Refused
    }
    fn invalid_value(_: de::Unexpected<'_>, _: &dyn de::Expected) -> Self {
        Refused
    }
    fn invalid_length(_: usize, _: &dyn de::Expected) -> Self {
        Refused
    }
}

macro_rules! integers {
    ($($method:ident $visit:ident),*) => {
        $(fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
            visitor.$visit(kani::any())
        })*
    };
}

impl<'de> Deserializer<'de> for Any {
    type Error = Refused;

    integers!(
        deserialize_bool visit_bool,
        deserialize_u16 visit_u16,
        deserialize_u32 visit_u32,
        deserialize_u64 visit_u64
    );

    /// A byte is encoded as itself, whichever it is, and a digest has 32.
    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
        visitor.visit_u8(0)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
        if kani::any() {
            visitor.visit_some(self.inner())
        } else {
            visitor.visit_none()
        }
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
        visitor.visit_byte_buf(alloc::vec![0; self.elements])
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
        visitor.visit_seq(self.sequence(self.elements))
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
        visitor.visit_map(self.sequence(self.elements))
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Refused> {
        visitor.visit_seq(self.sequence(len))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Refused> {
        visitor.visit_seq(self.sequence(fields.len()))
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Refused> {
        visitor.visit_newtype_struct(self.inner())
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Refused> {
        let variant = self.variant.unwrap_or_else(kani::any);
        kani::assume((variant as usize) < variants.len());
        visitor.visit_enum(Variant {
            index: variant,
            of: self.inner(),
        })
    }

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Refused> {
        unreachable!("a type this deserializer has no values of")
    }

    forward_to_deserialize_any! {
        i8 i16 i32 i64 f32 f64 char str string bytes unit unit_struct
        tuple_struct identifier ignored_any
    }
}

/// As many elements as `left` counts.
struct Elements {
    left: usize,
    of: Any,
}

impl<'de> SeqAccess<'de> for Elements {
    type Error = Refused;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Refused> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        seed.deserialize(self.of).map(Some)
    }
}

impl<'de> MapAccess<'de> for Elements {
    type Error = Refused;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Refused> {
        self.next_element_seed(seed)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Refused> {
        seed.deserialize(self.of)
    }
}

/// The variant it numbers.
struct Variant {
    index: u32,
    of: Any,
}

impl<'de> EnumAccess<'de> for Variant {
    type Error = Refused;
    type Variant = Any;

    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Any), Refused> {
        let index: de::value::U32Deserializer<Refused> = self.index.into_deserializer();
        Ok((seed.deserialize(index)?, self.of))
    }
}

impl<'de> VariantAccess<'de> for Any {
    type Error = Refused;

    fn unit_variant(self) -> Result<(), Refused> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, Refused> {
        seed.deserialize(self)
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Refused> {
        visitor.visit_seq(self.sequence(len))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Refused> {
        visitor.visit_seq(self.sequence(fields.len()))
    }
}

/// A flavor that takes every byte and keeps none.
struct Sink;

impl postcard::ser_flavors::Flavor for Sink {
    type Output = ();

    fn try_push(&mut self, _: u8) -> postcard::Result<()> {
        Ok(())
    }

    fn try_extend(&mut self, _: &[u8]) -> postcard::Result<()> {
        Ok(())
    }

    fn finalize(self) -> postcard::Result<()> {
        Ok(())
    }
}

/// `postcard::to_allocvec` without the vector, which the solver would grow
/// a byte at a time: the same serializer over the same `Serialize`, so it
/// fails where they do. The vector itself refuses nothing
/// (`a_vector_refuses_no_byte`).
fn to_sink<T: Serialize + ?Sized>(value: &T) -> postcard::Result<Vec<u8>> {
    postcard::serialize_with_flavor(value, Sink).map(|()| Vec::new())
}

#[kani::proof]
#[kani::unwind(12)]
fn a_vector_refuses_no_byte() {
    assert!(postcard::to_allocvec(&kani::any::<u64>()).is_ok());
}

/// A digest, without the hashing.
fn no_digest(_: HashDomain, _: &[&[u8]]) -> Digest32 {
    Digest32([0; 32])
}

/// `ProtocolMessage::encode`'s `expect`, one harness a variant.
macro_rules! encodes {
    ($($name:ident $variant:literal)*) => {
        $(#[kani::proof]
        #[kani::unwind(34)]
        #[kani::stub(postcard::to_allocvec, to_sink)]
        fn $name() {
            for elements in [0, 1] {
                let any = Any { variant: Some($variant), elements };
                if let Ok(message) = ProtocolMessage::deserialize(any) {
                    message.encode();
                    core::mem::forget(message);
                }
            }
        })*

        /// The harnesses name every variant.
        #[kani::proof]
        #[kani::unwind(2)]
        fn every_message_is_encoded() {
            struct Count;
            impl<'de> Deserializer<'de> for Count {
                type Error = Refused;
                fn deserialize_enum<V: Visitor<'de>>(
                    self,
                    _: &'static str,
                    variants: &'static [&'static str],
                    _: V,
                ) -> Result<V::Value, Refused> {
                    assert!(variants.len() == [$($variant),*].len());
                    Err(Refused)
                }
                fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Refused> {
                    unreachable!()
                }
                forward_to_deserialize_any! {
                    bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str string bytes byte_buf
                    option unit unit_struct newtype_struct seq tuple tuple_struct map struct
                    identifier ignored_any
                }
            }
            assert!(ProtocolMessage::deserialize(Count).is_err());
        }
    };
}

encodes! {
    a_new_leader_encodes 0
    a_promise_encodes 1
    a_proposal_encodes 2
    a_report_page_encodes 6
    a_sync_encodes 9
}

/// The `expect`s of a report's digest and a page's: any report of at most
/// one entry.
#[kani::proof]
#[kani::unwind(34)]
#[kani::stub(postcard::to_allocvec, to_sink)]
#[kani::stub(HashDomain::digest, no_digest)]
fn a_report_paginates() {
    for elements in [0, 1] {
        let any = Any {
            variant: None,
            elements,
        };
        if let Ok(report) = RecoveryReport::deserialize(any) {
            let pages = crate::summary::paginate(&report, StoreInstanceId([0; 16]), kani::any());
            assert!(pages.len() == 1);
            core::mem::forget((report, pages));
        }
    }
}
