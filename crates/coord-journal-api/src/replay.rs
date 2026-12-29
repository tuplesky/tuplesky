//! Following the records of a stream, each after the one before (design
//! Sections 17.3.2 and 17.17).
use coord_types::identity::Digest32;
use coord_types::ids::{LocalJournalSeq, ReplicaIncarnation};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::record::{RecordError, RecordExpectation, RecordOrigin};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// Where a record stands in its stream.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub struct Place {
    /// The replica and the stream that wrote it.
    pub origin: RecordOrigin,
    /// Its sequence.
    pub seq: LocalJournalSeq,
    /// The digest of the record before it.
    pub predecessor: Digest32,
    /// Its own digest, of all it holds, `predecessor` included.
    pub digest: Digest32,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RecordExpectation {
    /// Whether the record at `place` is the one expected.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures (r is Ok) == met(*self, *place),
    ))]
    pub fn met_by(&self, place: &Place) -> Result<(), RecordError> {
        if place.origin.cluster != self.origin.cluster {
            return Err(RecordError::ClusterMismatch);
        }
        if place.origin.domain != self.origin.domain {
            return Err(RecordError::DomainMismatch);
        }
        if place.origin.replica != self.origin.replica {
            return Err(RecordError::ReplicaMismatch);
        }
        if place.origin.incarnation != self.origin.incarnation {
            return Err(RecordError::IncarnationMismatch);
        }
        if place.origin.stream != self.origin.stream {
            return Err(RecordError::StreamMismatch);
        }
        if place.seq != self.seq {
            return Err(RecordError::IndexMismatch {
                expected: self.seq,
                found: place.seq,
            });
        }
        if place.predecessor != self.predecessor {
            return Err(RecordError::PredecessorMismatch);
        }
        Ok(())
    }
}

/// The records a replay has read, one after another.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub struct Replay {
    /// The next record's place, but for the incarnation.
    expect: RecordExpectation,
    /// The incarnation that the last record was written under. Nothing is
    /// known of the first one's, so it may carry any up to `serves`.
    accepted: ReplicaIncarnation,
    /// The incarnation that the stream serves now.
    serves: ReplicaIncarnation,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Replay {
    /// The records of `origin`'s stream that follow the one at `seq`, whose
    /// digest is `digest`. An error if none can.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            (r is Ok) == (seq@ < u64::MAX),
            r matches Ok(replay) ==> replay@ == Follows::from(origin, seq@, digest),
    ))]
    pub fn after(
        origin: RecordOrigin,
        seq: LocalJournalSeq,
        digest: Digest32,
    ) -> Result<Self, RecordError> {
        match seq.checked_next() {
            Ok(next) => Ok(Replay {
                expect: RecordExpectation {
                    origin,
                    seq: next,
                    predecessor: digest,
                },
                accepted: ReplicaIncarnation::ZERO,
                serves: origin.incarnation,
            }),
            Err(_) => Err(RecordError::Malformed),
        }
    }

    /// As [`Replay::after`], where the record at `seq` was written under the
    /// incarnation that the stream serves now, and so every later one was.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            (r is Ok) == (seq@ < u64::MAX),
            r matches Ok(replay) ==> replay@ == (Follows {
                accepted: origin.incarnation@,
                ..Follows::from(origin, seq@, digest)
            }),
    ))]
    pub fn after_own(
        origin: RecordOrigin,
        seq: LocalJournalSeq,
        digest: Digest32,
    ) -> Result<Self, RecordError> {
        let mut replay = Replay::after(origin, seq, digest)?;
        replay.accepted = origin.incarnation;
        Ok(replay)
    }

    /// Take the record at `place` as the next one, if it is.
    ///
    /// A prefix written by an earlier incarnation of this same replica is
    /// this node's own history (task-58): an authorized key replacement
    /// carries the stream forward, so the records below the cut carry the
    /// incarnation that wrote them. Never a *later* one than the stream
    /// serves, which would be a stream that has moved past this node, and
    /// never an *earlier* one than the record before it: an incarnation
    /// only ever advances, so a record that went back would be one that a
    /// fenced incarnation wrote after its replacement, which is what the
    /// fence is for.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r is Ok ==> old(self)@.admits(*place) && final(self)@ == old(self)@.takes(*place),
            r is Err ==> !old(self)@.admits(*place) || place.seq@ == u64::MAX,
    ))]
    pub fn take(&mut self, place: &Place) -> Result<(), RecordError> {
        let written_at = place.origin.incarnation;
        let mut expect = self.expect;
        // The nearest one it may carry: its own, if that is one.
        expect.origin.incarnation = if written_at.get() < self.accepted.get() {
            self.accepted
        } else if written_at.get() > self.serves.get() {
            self.serves
        } else {
            written_at
        };
        expect.met_by(place)?;
        let Ok(next) = place.seq.checked_next() else {
            return Err(RecordError::Malformed);
        };
        expect.seq = next;
        expect.predecessor = place.digest;
        self.expect = expect;
        self.accepted = written_at;
        Ok(())
    }
}
