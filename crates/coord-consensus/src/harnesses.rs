//! Kani harnesses of the crate's panic sites (task-d136). Run by
//! `scripts/ci/check_kani.py`.

use core::any::type_name;
use core::hash::Hasher;

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::{Ballot, ReplicaId, StoreInstanceId};
use serde::de::{
    self, Deserialize, DeserializeSeed, Deserializer, EnumAccess, IntoDeserializer, MapAccess,
    SeqAccess, VariantAccess, Visitor,
};
use serde::forward_to_deserialize_any;
use serde::ser::{self, Serialize, Serializer};

use crate::commands::CommandRecord;
use crate::digest::{DigestHasher, DigestState};
use crate::frames::wire::{FrameMessage, LogEntry, LogReport, Place};
use crate::handoff::Transition;
use crate::messages::{
    CatchUpEntry, FeatureRecord, FramedProposal, ProtocolMessage, SubmissionRefusal,
};
use crate::recovery::{CountedStore, RecoveryReport, ReportEntry, SyncDecision, SyncEntry};
use crate::rows::PayloadRecordV1;
use crate::summary::pages::{ReportPage, page_digest, report_digest};
use crate::vote::{FastAck, SlowAck};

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

/// A deserializer that reads any value of the type asked for: every wider
/// integer, both cases of an option, and `elements` elements in every
/// sequence, map and byte string. What a type's own `Deserialize` refuses
/// is no value of it.
#[derive(Clone, Copy)]
struct Any {
    /// A number the solver knows: with one it doesn't, it follows every
    /// loop over a sequence to the harness's bound.
    elements: usize,
    /// Whether one value will do, whichever it is.
    one: bool,
}

impl Any {
    /// For a part of type `T`: one value will do if [`Encoder`] passes it
    /// over.
    fn part<T>(self) -> Self {
        if const { has_harness(type_name::<T>()) } {
            Any {
                elements: 0,
                one: true,
            }
        } else {
            self
        }
    }

    /// Whether to take the first of two ways.
    fn either(self) -> bool {
        !self.one && kani::any()
    }

    /// Runs `check` on any value whose sequences are all empty, and on any
    /// whose sequences all have one element.
    fn values<T: for<'de> Deserialize<'de>>(check: impl Fn(&T)) {
        for elements in [0, 1] {
            let any = Any {
                elements,
                one: false,
            };
            let value = any.value();
            check(&value);
            core::mem::forget(value);
        }
    }

    /// Any field of a message.
    fn field<T: for<'de> Deserialize<'de>>() -> T {
        let any = Any {
            elements: 1,
            one: false,
        };
        any.part::<T>().value()
    }

    fn value<T: for<'de> Deserialize<'de>>(self) -> T {
        match T::deserialize(self) {
            Ok(value) => value,
            Err(Refused) => unreachable!("a refusal ends the path"),
        }
    }

    fn sequence(self, left: usize) -> Elements {
        Elements { left, of: self }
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

impl ser::Error for Refused {
    fn custom<T: core::fmt::Display>(_: T) -> Self {
        Refused
    }
}

/// What a type's `Deserialize` refuses is no value of it. The path ends
/// here, or the solver would go on with one that might have been refused.
fn no_value() -> Refused {
    kani::assume(false);
    Refused
}

impl de::Error for Refused {
    fn custom<T: core::fmt::Display>(_: T) -> Self {
        no_value()
    }
    fn invalid_value(_: de::Unexpected<'_>, _: &dyn de::Expected) -> Self {
        no_value()
    }
    fn invalid_length(_: usize, _: &dyn de::Expected) -> Self {
        no_value()
    }
}

macro_rules! integers {
    ($($method:ident $visit:ident),*) => {
        $(fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
            visitor.$visit(if self.one { Default::default() } else { kani::any() })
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

    /// As postcard says of itself.
    fn is_human_readable(&self) -> bool {
        false
    }

    /// A byte is encoded as itself, whichever it is, and a digest has 32.
    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
        visitor.visit_u8(0)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Refused> {
        if self.either() {
            visitor.visit_some(self)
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
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Refused> {
        let variant = if self.one { 0 } else { kani::any() };
        kani::assume((variant as usize) < variants.len());
        visitor.visit_enum(Variant {
            index: variant,
            of: self,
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
        seed.deserialize(self.of.part::<T::Value>()).map(Some)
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
        seed.deserialize(self.of.part::<V::Value>())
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
        seed.deserialize(self.part::<T::Value>())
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

/// Postcard's serializer as far as it refuses: a sequence or map that does
/// not say its length first, which its format has no place for, and what a
/// type's own `Serialize` refuses. Every other call it answers by pushing
/// bytes, which a vector takes (`a_vector_refuses_no_byte`), and pushing
/// them one at a time is what the solver can't afford.
#[derive(Clone, Copy)]
struct Encoder;

impl Encoder {
    /// What is inside of a value: passed over if a harness of its own shows
    /// that its type refuses nothing, or the solver would look at it again
    /// in every value that holds one.
    fn part<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Refused> {
        if const { has_harness(type_name::<T>()) } {
            return Ok(());
        }
        value.serialize(self)
    }
}

/// Whether the two are the same text.
const fn same(one: &str, other: &str) -> bool {
    let (one, other) = (one.as_bytes(), other.as_bytes());
    let mut at = 0;
    while at < one.len() && at < other.len() && one[at] == other[at] {
        at += 1;
    }
    at == one.len() && at == other.len()
}

macro_rules! pushes {
    ($($method:ident($($argument:ty),*))*) => {
        $(fn $method(self, $(_: $argument),*) -> Result<(), Refused> {
            Ok(())
        })*
    };
}

impl Serializer for Encoder {
    type Ok = ();
    type Error = Refused;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    pushes! {
        serialize_bool(bool)
        serialize_i8(i8)
        serialize_i16(i16)
        serialize_i32(i32)
        serialize_i64(i64)
        serialize_u8(u8)
        serialize_u16(u16)
        serialize_u32(u32)
        serialize_u64(u64)
        serialize_f32(f32)
        serialize_f64(f64)
        serialize_char(char)
        serialize_str(&str)
        serialize_bytes(&[u8])
        serialize_none()
        serialize_unit()
        serialize_unit_struct(&'static str)
        serialize_unit_variant(&'static str, u32, &'static str)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Refused> {
        self.part(value)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Refused> {
        self.part(value)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        value: &T,
    ) -> Result<(), Refused> {
        self.part(value)
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self, Refused> {
        len.map(|_| self).ok_or(Refused)
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self, Refused> {
        len.map(|_| self).ok_or(Refused)
    }

    fn serialize_tuple(self, _: usize) -> Result<Self, Refused> {
        Ok(self)
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, Refused> {
        Ok(self)
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self, Refused> {
        Ok(self)
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, Refused> {
        Ok(self)
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self, Refused> {
        Ok(self)
    }

    /// The elements one by one, as serde's own does, but no further than
    /// [`Any`] gives: a length read back from a vector is no number the
    /// solver knows, and it would follow the loop to the harness's bound.
    fn collect_seq<I>(self, elements: I) -> Result<(), Refused>
    where
        I: IntoIterator<Item: Serialize>,
    {
        let mut elements = elements.into_iter();
        self.serialize_seq(length(&elements))?;
        if let Some(element) = elements.next() {
            self.part(&element)?;
            assert!(elements.next().is_none());
        }
        Ok(())
    }

    fn collect_map<K, V, I>(self, entries: I) -> Result<(), Refused>
    where
        K: Serialize,
        V: Serialize,
        I: IntoIterator<Item = (K, V)>,
    {
        let mut entries = entries.into_iter();
        self.serialize_map(length(&entries))?;
        if let Some((key, value)) = entries.next() {
            self.part(&key)?;
            self.part(&value)?;
            assert!(entries.next().is_none());
        }
        Ok(())
    }

    /// As postcard says of itself.
    fn is_human_readable(&self) -> bool {
        false
    }

    fn collect_str<T: core::fmt::Display + ?Sized>(self, _: &T) -> Result<(), Refused> {
        Err(Refused)
    }
}

/// The length an iterator says it has, if it says one.
fn length(iter: &impl Iterator) -> Option<usize> {
    match iter.size_hint() {
        (low, Some(high)) if low == high => Some(low),
        _ => None,
    }
}

macro_rules! parts {
    ($($kind:ident $method:ident($($name:ty)?))*) => {
        $(impl ser::$kind for Encoder {
            type Ok = ();
            type Error = Refused;

            fn $method<T: Serialize + ?Sized>(
                &mut self,
                $(_: $name,)?
                value: &T,
            ) -> Result<(), Refused> {
                self.part(value)
            }

            fn end(self) -> Result<(), Refused> {
                Ok(())
            }
        })*
    };
}

parts! {
    SerializeSeq serialize_element()
    SerializeTuple serialize_element()
    SerializeTupleStruct serialize_field()
    SerializeTupleVariant serialize_field()
    SerializeStruct serialize_field(&'static str)
    SerializeStructVariant serialize_field(&'static str)
}

impl ser::SerializeMap for Encoder {
    type Ok = ();
    type Error = Refused;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Refused> {
        self.part(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Refused> {
        self.part(value)
    }

    fn end(self) -> Result<(), Refused> {
        Ok(())
    }
}

/// `postcard::to_allocvec` through [`Encoder`]: it fails where that does,
/// and what it encodes to is empty.
fn refusing<T: Serialize + ?Sized>(value: &T) -> postcard::Result<Vec<u8>> {
    match value.serialize(Encoder) {
        Ok(()) => Ok(Vec::new()),
        Err(Refused) => Err(postcard::Error::SerdeSerCustom),
    }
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

/// One harness a type: no value of it is refused, if none of its parts is.
macro_rules! encodes {
    ($($name:ident $type:ty)*) => {
        /// Whether `name` is a type with a harness here.
        const fn has_harness(name: &str) -> bool {
            same(name, type_name::<[u8; 16]>())
                || same(name, type_name::<[u8; 32]>())
                $(|| same(name, type_name::<$type>()))*
        }

        $(#[kani::proof]
        #[kani::unwind(3)]
        fn $name() {
            Any::values(|value: &$type| assert!(value.serialize(Encoder).is_ok()));
        })*
    };
}

encodes! {
    a_ballot_encodes Ballot
    a_command_encodes CommandId
    a_key_encodes Vec<u8>
    features_encode Vec<u16>
    pages_encode Vec<u32>
    dependencies_encode Vec<CommandId>
    paths_encode Vec<(Vec<u8>, Digest32)>
    keys_encode Vec<Vec<u8>>
    a_vote_encodes FastAck
    a_slow_vote_encodes SlowAck
    a_payload_encodes PayloadRecordV1
    a_payload_or_none_encodes Option<PayloadRecordV1>
    a_framed_proposal_encodes FramedProposal
    framed_proposals_encode Vec<FramedProposal>
    a_report_entry_encodes ReportEntry
    report_entries_encode Vec<ReportEntry>
    a_report_encodes RecoveryReport
    a_report_page_encodes ReportPage
    a_synchronized_entry_encodes SyncEntry
    a_counted_store_encodes CountedStore
    synchronized_entries_encode BTreeMap<CommandId, SyncEntry>
    commands_encode BTreeSet<CommandId>
    counted_stores_encode BTreeMap<ReplicaId, CountedStore>
    a_decision_encodes SyncDecision
    a_command_record_encodes CommandRecord
    a_command_record_or_none_encodes Option<CommandRecord>
    a_caught_up_entry_encodes CatchUpEntry
    caught_up_entries_encode Vec<CatchUpEntry>
    a_transition_encodes Transition
    a_feature_record_encodes FeatureRecord
    a_refusal_encodes SubmissionRefusal
    a_place_encodes Place
    digests_encode Vec<Digest32>
    a_log_entry_encodes LogEntry
    log_entries_encode Vec<LogEntry>
    a_log_report_encodes LogReport
    a_log_report_or_none_encodes Option<LogReport>
    a_frame_message_encodes FrameMessage
}

/// The bytes of an identity and of a digest.
#[kani::proof]
#[kani::unwind(33)]
fn an_array_encodes() {
    assert!([0u8; 16].serialize(Encoder).is_ok());
    assert!([0u8; 32].serialize(Encoder).is_ok());
}

/// `ProtocolMessage::encode`'s `expect`: a message of each variant, made of
/// any parts. In shares, which the solver can take side by side.
macro_rules! messages {
    ($($name:ident { $($variant:ident { $($field:tt),* })* })*) => {
        $(#[kani::proof]
        #[kani::unwind(3)]
        #[kani::stub(postcard::to_allocvec, refusing)]
        fn $name() {
            $({
                let message = ProtocolMessage::$variant { $($field: Any::field()),* };
                message.encode();
                core::mem::forget(message);
            })*
        })*

        #[expect(dead_code, reason = "it fails to compile without one of the variants")]
        const fn every_variant(message: &ProtocolMessage) {
            match message {
                $($(ProtocolMessage::$variant { .. } => (),)*)*
            }
        }
    };
}

messages! {
    a_message_encodes_1 {
        NewLeader { ballot, executed, store }
        SlowAck { 0 }
        PayloadResponse { command, payload }
        Committed { ballot, through }
        CatchUpPage { ballot, after, through, entries }
        ReadConfirm { ballot, round }
        FeaturePrepared { feature, epoch, features }
        ProposalFrame { replica, ballot, proposals }
    }
    a_message_encodes_2 {
        Promise { ballot, synced, replica, store }
        LeaderReply { ballot, command, seqnum, deps, path }
        Sync { 0 }
        ProposalRequest { ballot, commands }
        ReportPageRequest { ballot, pages }
        ReadConfirmed { ballot, round, replica }
        FeatureActivated { feature, record }
    }
    a_message_encodes_3 {
        Proposal { 0 }
        ReportPage { 0 }
        SealRequest { transition }
        PromiseRefused { ballot, replica, executed }
        Refused { ballot, command, refusal }
        FeatureSupport { epoch, features }
        FeatureHeld { record }
        FrameLog { 0 }
    }
    a_message_encodes_4 {
        FastAck { 0 }
        PayloadRequest { commands }
        Sealed { transition, at, replica }
        CatchUpRequest { ballot, after }
        FloorReadiness { readiness }
        FeaturePrepare { feature, epoch }
        RelayedProposal { vote, payload }
    }
}

/// The `expect` of a report's digest, whose entries' own harness shows
/// that they encode.
#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(postcard::to_allocvec, refusing)]
#[kani::stub(HashDomain::digest, no_digest)]
fn a_report_has_a_digest() {
    Any::values(|report: &RecoveryReport| {
        report_digest(report, &StoreInstanceId([0; 16]));
    });
}

/// The `expect` of a page's digest.
#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(postcard::to_allocvec, refusing)]
#[kani::stub(HashDomain::digest, no_digest)]
fn a_page_has_a_digest() {
    Any::values(|page: &ReportPage| {
        page_digest(
            &page.replica,
            &page.store,
            &page.ballot,
            &page.committed_ballot,
            page.page,
            page.total,
            &page.snapshot,
            &page.entries,
        );
    });
}
