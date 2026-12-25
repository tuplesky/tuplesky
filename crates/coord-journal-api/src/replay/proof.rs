//! That a replay takes a stream's own records, each once and in order
//! (task-d140; design Section 17.17).
#![allow(missing_docs)]

use coord_types::identity::Digest32;
use coord_types::ids::proof::{
    cluster_id, digest32, domain_id, local_journal_seq, replica_id, replica_incarnation,
};
use coord_types::ids::{LocalJournalSeq, ReplicaIncarnation};
use vstd::prelude::*;

use super::*;
use crate::stream::StorageStreamId;

coord_types::verus_eq!(StorageStreamId);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    cluster_id::lemma_ordered,
    domain_id::lemma_ordered,
    replica_id::lemma_ordered,
    replica_incarnation::lemma_ordered,
    digest32::lemma_ordered,
    local_journal_seq::lemma_ordered,
    LocalJournalSeq::lemma_number,
    ReplicaIncarnation::lemma_number,
}

#[verifier::external_type_specification]
pub struct ExRecordOrigin(RecordOrigin);

#[verifier::external_type_specification]
pub struct ExRecordExpectation(RecordExpectation);

#[verifier::external_type_specification]
pub struct ExRecordError(RecordError);

/// `place` is the one that `expect` names.
pub open spec fn met(expect: RecordExpectation, place: Place) -> bool {
    &&& place.origin == expect.origin
    &&& place.seq == expect.seq
    &&& place.predecessor == expect.predecessor
}

/// What a replay goes on from.
pub ghost struct Follows {
    /// The stream's, at the incarnation it serves.
    pub origin: RecordOrigin,
    /// The last record's sequence, digest and incarnation.
    pub seq: int,
    pub digest: Digest32,
    pub accepted: u64,
}

/// `origin`, whatever its incarnation.
pub open spec fn same_stream(a: RecordOrigin, b: RecordOrigin) -> bool {
    &&& a.cluster == b.cluster
    &&& a.domain == b.domain
    &&& a.replica == b.replica
    &&& a.stream == b.stream
}

impl Follows {
    pub open spec fn from(origin: RecordOrigin, seq: u64, digest: Digest32) -> Follows {
        Follows { origin, seq: seq as int, digest, accepted: 0 }
    }

    pub open spec fn admits(self, place: Place) -> bool {
        &&& same_stream(place.origin, self.origin)
        &&& self.accepted <= place.origin.incarnation@ <= self.origin.incarnation@
        &&& place.seq@ == self.seq + 1
        &&& place.predecessor == self.digest
    }

    pub open spec fn takes(self, place: Place) -> Follows {
        Follows {
            seq: place.seq@ as int,
            digest: place.digest,
            accepted: place.origin.incarnation@,
            ..self
        }
    }
}

impl View for Replay {
    type V = Follows;

    open(in crate::replay) spec fn view(&self) -> Follows {
        Follows {
            origin: RecordOrigin { incarnation: self.serves, ..self.expect.origin },
            seq: self.expect.seq@ - 1,
            digest: self.expect.predecessor,
            accepted: self.accepted@,
        }
    }
}

// ---- What a replay shows ----
/// Where a replay stands after `places`, if it took each of them.
pub open spec fn followed(from: Follows, places: Seq<Place>) -> Option<Follows>
    decreases places.len(),
{
    if places.len() == 0 {
        Some(from)
    } else {
        match followed(from, places.drop_last()) {
            Some(now) if now.admits(places.last()) => Some(now.takes(places.last())),
            _ => None,
        }
    }
}

/// `places` are the records of one stream from its first on, each naming the
/// one before.
pub open spec fn history(places: Seq<Place>) -> bool {
    &&& forall|i: int| 0 <= i < places.len() ==> (#[trigger] places[i]).seq@ == i + 1
    &&& forall|i: int, j: int|
        0 <= i && j == i + 1 && j < places.len() ==> (#[trigger] places[j]).predecessor == (
        #[trigger] places[i]).digest
}

/// The digest of the last of the first `n` of `places`.
pub open spec fn stamp(places: Seq<Place>, n: int) -> Digest32 {
    places[n - 1].digest
}

/// `a` and `b` are two records with one digest.
pub open spec fn collide(a: Place, b: Place) -> bool {
    a.digest == b.digest && a != b
}

/// Two histories hold two records with one digest, at the same sequence.
pub open spec fn some_collide(a: Seq<Place>, b: Seq<Place>) -> bool {
    exists|i: int| 0 <= i < a.len() && i < b.len() && collide(#[trigger] a[i], #[trigger] b[i])
}

proof fn lemma_followed(from: Follows, places: Seq<Place>, i: int)
    requires
        followed(from, places) is Some,
        0 <= i < places.len(),
    ensures
        places[i].seq@ == from.seq + 1 + i,
        places[i].predecessor == if i == 0 {
            from.digest
        } else {
            places[i - 1].digest
        },
        same_stream(places[i].origin, from.origin),
        places[i].origin.incarnation@ <= from.origin.incarnation@,
        followed(from, places)->0.seq == from.seq + places.len(),
        followed(from, places)->0.digest == places.last().digest,
        followed(from, places)->0.origin == from.origin,
    decreases places.len(),
{
    let before = places.drop_last();
    if before.len() > 0 {
        lemma_followed(
            from,
            before,
            if i < before.len() {
                i
            } else {
                i - 1
            },
        );
        if i == before.len() {
            assert(before.last() == places[i - 1]);
        } else {
            assert(before[i] == places[i]);
            if i > 0 {
                assert(before[i - 1] == places[i - 1]);
            }
        }
    } else {
        assert(followed(from, before) == Some(from));
    }
}

/// Two histories whose records at `n` have one digest are the same through
/// `n`, or two different records of them have one digest.
pub proof fn theorem_one_digest_one_history(a: Seq<Place>, b: Seq<Place>, n: int)
    requires
        history(a),
        history(b),
        0 < n <= a.len(),
        n <= b.len(),
        stamp(a, n) == stamp(b, n),
    ensures
        a.take(n) == b.take(n) || some_collide(a, b),
    decreases n,
{
    if !some_collide(a, b) {
        assert(!collide(a[n - 1], b[n - 1]));
        if n > 1 {
            assert(a[n - 1].predecessor == a[n - 2].digest);
            assert(b[n - 1].predecessor == b[n - 2].digest);
            theorem_one_digest_one_history(a, b, n - 1);
            assert forall|i: int| 0 <= i < n - 1 implies a[i] == b[i] by {
                assert(a.take(n - 1)[i] == b.take(n - 1)[i]);
            }
        }
        assert(a.take(n) =~= b.take(n));
    }
}

/// What a restart relies on. `stream` is what the journal holds, and
/// `applied` what a state was made of, a projection or a checkpoint's image:
/// both histories of records from the first one on. If the state's digest
/// lets a replay take the records of the stream after it, as many as one,
/// then the state was made of the stream's own records through there.
pub proof fn theorem_what_a_replay_continues_is_the_streams(
    stream: Seq<Place>,
    applied: Seq<Place>,
    origin: RecordOrigin,
    places: Seq<Place>,
)
    requires
        history(stream),
        history(applied),
        0 < applied.len() < u64::MAX,
        applied.len() + places.len() <= stream.len(),
        places.len() > 0,
        places == stream.subrange(applied.len() as int, (applied.len() + places.len()) as int),
        followed(
            Follows::from(origin, applied.len() as u64, stamp(applied, applied.len() as int)),
            places,
        ) is Some,
    ensures
        applied == stream.take(applied.len() as int) || some_collide(applied, stream),
{
    let n = applied.len() as int;
    lemma_followed(Follows::from(origin, n as u64, stamp(applied, n)), places, 0);
    assert(places[0] == stream[n]);
    assert(stream[n].predecessor == stream[n - 1].digest);
    theorem_one_digest_one_history(applied, stream, n);
    assert(applied.take(n) =~= applied);
}

/// The other end: if a replay from a state of the stream's own records
/// reaches a digest that another state has at the same sequence, that state
/// is of the stream's own records too.
pub proof fn theorem_what_a_replay_reaches_is_the_streams(
    stream: Seq<Place>,
    applied: Seq<Place>,
    origin: RecordOrigin,
    from: int,
    places: Seq<Place>,
)
    requires
        history(stream),
        history(applied),
        0 < from < applied.len() <= stream.len(),
        from < u64::MAX,
        places == stream.subrange(from, applied.len() as int),
        followed(Follows::from(origin, from as u64, stamp(stream, from)), places) is Some,
        followed(Follows::from(origin, from as u64, stamp(stream, from)), places)->0.digest
            == stamp(applied, applied.len() as int),
    ensures
        applied == stream.take(applied.len() as int) || some_collide(applied, stream),
{
    let n = applied.len() as int;
    lemma_followed(Follows::from(origin, from as u64, stamp(stream, from)), places, 0);
    assert(places.last() == stream[n - 1]);
    theorem_one_digest_one_history(applied, stream, n);
    assert(applied.take(n) =~= applied);
}

/// A replay takes the records after `from`, each once and in order, all of
/// one stream, and none of a later incarnation than the stream serves or of
/// an earlier one than the record before it.
pub proof fn theorem_a_replay_takes_each_record_once(from: Follows, places: Seq<Place>)
    requires
        followed(from, places) is Some,
    ensures
        forall|i: int|
            0 <= i < places.len() ==> {
                &&& (#[trigger] places[i]).seq@ == from.seq + 1 + i
                &&& same_stream(places[i].origin, from.origin)
                &&& places[i].origin.incarnation@ <= from.origin.incarnation@
            },
        forall|i: int, j: int|
            0 <= i <= j < places.len() ==> (#[trigger] places[i]).origin.incarnation@ <= (
            #[trigger] places[j]).origin.incarnation@,
        places.len() > 0 ==> from.accepted <= places[0].origin.incarnation@ && followed(
            from,
            places,
        )->0.accepted == places.last().origin.incarnation@,
    decreases places.len(),
{
    assert forall|i: int| 0 <= i < places.len() implies {
        &&& (#[trigger] places[i]).seq@ == from.seq + 1 + i
        &&& same_stream(places[i].origin, from.origin)
        &&& places[i].origin.incarnation@ <= from.origin.incarnation@
    } by {
        lemma_followed(from, places, i);
    }
    if places.len() > 0 {
        let before = places.drop_last();
        theorem_a_replay_takes_each_record_once(from, before);
        assert forall|i: int, j: int| 0 <= i <= j < places.len() implies (
        #[trigger] places[i]).origin.incarnation@ <= (#[trigger] places[j]).origin.incarnation@ by {
            if j < before.len() {
                assert(before[i] == places[i] && before[j] == places[j]);
            } else if i < before.len() {
                assert(before[i] == places[i] && before[before.len() - 1] == before.last());
            }
        }
        if before.len() > 0 {
            assert(before[0] == places[0]);
        }
    }
}

} // verus!
