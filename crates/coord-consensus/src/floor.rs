//! Quorum-certified checkpoint floors (task-52; design Sections 5.3,
//! 23 G5).
//!
//! Task-51 trims protocol state only when *every* configured voter has
//! durably acknowledged the same checkpoint. That is the conservative
//! reference increment, and its cost is stated plainly: one permanently
//! absent voter stops forgetting for ever. This module is the vocabulary
//! and the predicates of the protocol that removes that cost without
//! removing the safety, and task-53 is its durable implementation.
//!
//! The shape is deliberately close to the one consensus already has,
//! because it rests on the same argument:
//!
//! 1. **Prepare.** Somebody proposes a [`FloorCandidate`]: a
//!    configuration epoch, an executed prefix, and a subject digest that
//!    binds cluster, domain, configuration, boundary, state root and
//!    checkpoint format. Two candidates that differ in any of those are
//!    different floors, however close their positions.
//! 2. **Readiness.** A voter records [`Readiness`] only when it durably
//!    holds the complete checkpoint the subject names. Recording it is
//!    a promise, and the promise is what the protocol rests on: this
//!    voter will never again vote from a baseline below that position.
//!    A [`ReadinessLedger`] is one voter's durable row; it moves up, it
//!    never moves down, and it never holds two subjects at one position.
//! 3. **Activation.** A majority of the epoch's voters with readiness
//!    for the *same* candidate is an [`ActivatedFloor`]. The certificate
//!    names its signers, and it is durable before anything is deleted.
//! 4. **Discovery.** Every permitted recovery reads reports from a
//!    majority of the same voter set. Two majorities of one set
//!    intersect, so a recovery always sees at least one signer of the
//!    highest activated floor: [`discover`] returns its position, and a
//!    replica below it installs that state before it votes. Which image
//!    to install is identified when the read allows it
//!    ([`Discovered::subject`], [`Discovered::certified`]); a majority
//!    read can also leave it open, and resolving it is the caller's
//!    (task-53).
//! 5. **Fence.** Once a floor is durable here, a delayed message about
//!    state at or below it is answered from the retained common outcome
//!    ([`FenceVerdict::Retained`]) and never by re-creating the protocol
//!    rows trimming removed.
//!
//! Two things this is careful *not* to be.
//!
//! **A floor is not a ballot artifact.** It belongs to a configuration
//! and outlives every term in it, so nothing here consults a ballot or
//! its leader -- which is why the voters come as an [`EpochVoters`] and
//! not a [`BallotConfiguration`]. Requiring the leader would bind a
//! durable cross-ballot fact to a leadership that changes underneath
//! it, and it would buy nothing: the intersection that makes discovery
//! work is between two majorities of the *same voter set*, and those
//! intersect whoever leads.
//!
//! [`BallotConfiguration`]: crate::quorum::BallotConfiguration
//!
//! **Copying a snapshot to a majority is not activation.** What is
//! counted is the durable promise, not possession. A voter that holds
//! the bytes and has recorded nothing can crash, come back with its old
//! baseline, and vote from history the cluster has agreed to forget --
//! which is exactly the counterexample the bounded model freezes.
//!
//! The module is pure: no I/O, no clock, no row encoding. What a
//! subject digest is computed over, where a readiness row lives and how
//! a floor is published are task-53's.
use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use crate::quorum::EpochVoters;
use coord_types::identity::Digest32;
use coord_types::ids::{ConfigurationEpoch, ExecutionPosition, ReplicaId};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {laws, configuration_epoch::comparisons, floor_candidate::comparisons};

} // verus!
/// What one floor names.
///
/// `subject` is the whole identity of the checkpoint: cluster, domain,
/// configuration, boundary, state root and format, bound together by
/// whoever computes it. It is carried as a digest here because this
/// module decides nothing about the bytes -- only that signers agree on
/// them exactly. A floor whose signers agreed on a position but not on
/// a subject would be a majority certifying two different states at one
/// executed prefix.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FloorCandidate {
    /// Configuration the floor belongs to.
    pub epoch: ConfigurationEpoch,
    /// Executed prefix the checkpoint covers, and at or below which
    /// protocol state may be forgotten.
    pub position: ExecutionPosition,
    /// Digest binding everything else about the checkpoint.
    pub subject: Digest32,
}

/// One voter's durable readiness for a candidate.
///
/// Evidence of a promise, never of possession. A voter records it only
/// once the complete checkpoint the subject names is durably its own,
/// and recording it binds the voter never to vote again from a baseline
/// below the candidate's position.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Readiness {
    /// The voter that promised.
    pub voter: ReplicaId,
    /// What it promised about.
    pub candidate: FloorCandidate,
}

/// Why a voter could not record readiness.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum ReadinessError {
    /// The candidate belongs to another configuration.
    EpochMismatch,
    /// This replica does not vote in the epoch. An observer holds
    /// catch-up state, not obligations, and certifies nothing.
    NotAVoter,
    /// The candidate is below what this voter already promised.
    /// Promises only move up: a voter that could lower its own would
    /// undo the fence that makes the floor safe.
    Regression {
        /// What it already holds.
        held: FloorCandidate,
    },
    /// Another subject at the position this voter is already ready for.
    ///
    /// Refused here, once, rather than left for activation to catch:
    /// this is the only rule that stops two majorities certifying
    /// different state at one executed prefix, because a voter that
    /// could be ready for both would be in both of them.
    Competing {
        /// What it already holds.
        held: FloorCandidate,
    },
}

/// One voter's durable readiness row.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadinessLedger {
    voter: ReplicaId,
    epoch: ConfigurationEpoch,
    held: Option<FloorCandidate>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadinessLedger {
    /// An empty ledger for `voter` in `epoch`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r@ == (Promise { voter, epoch, held: None }),
    ))]
    pub const fn new(voter: ReplicaId, epoch: ConfigurationEpoch) -> Self {
        ReadinessLedger {
            voter,
            epoch,
            held: None,
        }
    }

    /// Rebuild from a durable row.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r@ == (Promise { voter, epoch, held }),
    ))]
    pub const fn recovered(
        voter: ReplicaId,
        epoch: ConfigurationEpoch,
        held: Option<FloorCandidate>,
    ) -> Self {
        ReadinessLedger { voter, epoch, held }
    }

    /// What this voter has promised, if anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.held))]
    pub const fn held(&self) -> Option<FloorCandidate> {
        self.held
    }

    /// The baseline this voter may not vote from below.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.floor()))]
    pub fn floor(&self) -> ExecutionPosition {
        match self.held {
            Some(candidate) => candidate.position,
            None => ExecutionPosition::ZERO,
        }
    }

    /// Record readiness for `candidate`, returning the evidence a
    /// certificate counts.
    ///
    /// Repeating the candidate already held succeeds and changes
    /// nothing: readiness is a promise, and promising the same thing
    /// twice is the same promise. That is what makes a retry after a
    /// lost reply safe.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            old(self)@.keeps(final(self)@),
            match r {
                Ok(readiness) => {
                    &&& readiness == (Readiness { voter: old(self)@.voter, candidate })
                    &&& candidate.epoch == old(self)@.epoch
                    &&& voters.of_epoch() == old(self)@.epoch
                    &&& voters@.contains(old(self)@.voter)
                    &&& final(self)@.held == Some(candidate)
                },
                Err(why) => {
                    &&& final(self)@ == old(self)@
                    &&& match why {
                        ReadinessError::EpochMismatch => candidate.epoch != old(self)@.epoch
                            || voters.of_epoch() != old(self)@.epoch,
                        ReadinessError::NotAVoter => !voters@.contains(old(self)@.voter),
                        ReadinessError::Regression { held } => old(self)@.held == Some(held)
                            && candidate.position@ < held.position@,
                        ReadinessError::Competing { held } => old(self)@.held == Some(held)
                            && candidate.position == held.position && candidate != held,
                    }
                },
            },
    ))]
    pub fn record(
        &mut self,
        voters: &EpochVoters,
        candidate: FloorCandidate,
    ) -> Result<Readiness, ReadinessError> {
        if candidate.epoch != self.epoch || voters.epoch() != self.epoch {
            return Err(ReadinessError::EpochMismatch);
        }
        if !voters.is_voter(&self.voter) {
            return Err(ReadinessError::NotAVoter);
        }
        if let Some(held) = self.held {
            if candidate == held {
                return Ok(Readiness {
                    voter: self.voter,
                    candidate,
                });
            }
            if candidate.position < held.position {
                return Err(ReadinessError::Regression { held });
            }
            if candidate.position == held.position {
                return Err(ReadinessError::Competing { held });
            }
        }
        self.held = Some(candidate);
        Ok(Readiness {
            voter: self.voter,
            candidate,
        })
    }
}

/// Why readiness did not certify a floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum ActivationError {
    /// Nothing was offered.
    Empty,
    /// A candidate belongs to another configuration.
    EpochMismatch,
    /// A signature came from a replica that does not vote here.
    NotAVoter {
        /// The sender.
        replica: ReplicaId,
    },
    /// The readiness offered is not all for one candidate. A
    /// certificate is evidence about one floor; merging two would
    /// certify a position no majority ever agreed on.
    Divided,
    /// Fewer than a majority of the epoch's voters are ready.
    NoQuorum {
        /// Distinct voters offered.
        have: usize,
        /// Signatures a certificate needs.
        need: usize,
    },
}

/// A floor a majority of the configuration's voters has certified.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Clone, Debug)]
pub struct ActivatedFloor {
    candidate: FloorCandidate,
    signers: BTreeSet<ReplicaId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ActivatedFloor {
    /// What was certified.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.candidate))]
    pub const fn candidate(&self) -> FloorCandidate {
        self.candidate
    }

    /// The executed prefix at or below which protocol state may be
    /// forgotten.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.candidate.position))]
    pub const fn position(&self) -> ExecutionPosition {
        self.candidate.position
    }

    /// The checkpoint identity every signer agreed on.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.candidate.subject))]
    pub const fn subject(&self) -> Digest32 {
        self.candidate.subject
    }

    /// The configuration this floor belongs to.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.candidate.epoch))]
    pub const fn epoch(&self) -> ConfigurationEpoch {
        self.candidate.epoch
    }

    /// The voters that promised. Retained in the certificate because a
    /// floor's authority is the promises behind it, and an operator
    /// reading one has to be able to see whose they were.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.signers))]
    pub const fn signers(&self) -> &BTreeSet<ReplicaId> {
        &self.signers
    }

    /// Whether a replica whose durable baseline is `baseline` may vote
    /// under this floor.
    ///
    /// Below it the replica holds history the cluster has agreed to
    /// forget, so its votes would be cast from a discarded baseline. It
    /// obtains the floor's state first; nothing about the floor makes
    /// it eligible in the meantime.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (baseline@ >= self@.candidate.position@),
    ))]
    pub fn admits_voter(&self, baseline: ExecutionPosition) -> bool {
        baseline >= self.position()
    }

    /// What a message about `position` may do.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r is Retained <==> position@ <= self@.candidate.position@,
    ))]
    pub fn verdict(&self, position: ExecutionPosition) -> FenceVerdict {
        if position <= self.position() {
            FenceVerdict::Retained
        } else {
            FenceVerdict::Ordinary
        }
    }
}

/// What a delayed message about some execution position may do under an
/// activated floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum FenceVerdict {
    /// Above the floor: handled as any other message.
    Ordinary,
    /// At or below the floor: answered from the retained common
    /// outcome. The protocol rows trimming removed are never
    /// re-created, whatever the message asks for -- a pre-floor message
    /// that could rebuild them is exactly how forgotten state comes
    /// back.
    Retained,
}

/// Certify `ready` as a floor of `voters`.
///
/// Every offered readiness must name one candidate of this epoch and
/// come from a voter of it; duplicates from one voter count once. A
/// majority certifies.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures match r {
        Ok(floor) => {
            &&& floor@.candidate.epoch == voters.of_epoch()
            &&& is_majority(voters@, floor@.signers)
            &&& forall|signer: ReplicaId| #[trigger] floor@.signers.contains(signer)
                <==> ready@.contains(Readiness { voter: signer, candidate: floor@.candidate })
            &&& forall|i: int| 0 <= i < ready.len()
                ==> (#[trigger] ready[i]).candidate == floor@.candidate
        },
        Err(ActivationError::Empty) => ready.len() == 0,
        Err(ActivationError::EpochMismatch) => exists|i: int| 0 <= i < ready.len()
            && (#[trigger] ready[i]).candidate.epoch != voters.of_epoch(),
        Err(ActivationError::Divided) => exists|i: int| 0 <= i < ready.len()
            && (#[trigger] ready[i]).candidate != ready[0].candidate,
        Err(ActivationError::NotAVoter { replica }) => !voters@.contains(replica)
            && exists|i: int| 0 <= i < ready.len() && (#[trigger] ready[i]).voter == replica,
        Err(ActivationError::NoQuorum { have, need }) => {
            &&& have < need
            &&& need == majority_of(voters@)
            &&& have == signers_of(ready@).len()
        },
    },
))]
pub fn activate(
    voters: &EpochVoters,
    ready: &[Readiness],
) -> Result<ActivatedFloor, ActivationError> {
    let Some(first) = ready.first() else {
        return Err(ActivationError::Empty);
    };
    let candidate = first.candidate;
    if candidate.epoch != voters.epoch() {
        return Err(ActivationError::EpochMismatch);
    }
    let mut signers = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == ready@,
            ready.len() > 0,
            candidate == ready[0].candidate,
            candidate.epoch == voters.of_epoch(),
            btree_set_inv(&signers),
            signers@ == signers_of(ready@.take(iter.index())),
            signers@.subset_of(voters@),
            forall|i: int| 0 <= i < iter.index() ==> (#[trigger] ready[i]).candidate == candidate,
    ))]
    for offered in ready {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ready@[iter.index()] == *offered);
            lemma_signers_next(ready@, iter.index());
        }
        if offered.candidate.epoch != voters.epoch() {
            return Err(ActivationError::EpochMismatch);
        }
        if offered.candidate != candidate {
            return Err(ActivationError::Divided);
        }
        if !voters.is_voter(&offered.voter) {
            return Err(ActivationError::NotAVoter {
                replica: offered.voter,
            });
        }
        signers.insert(offered.voter);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ready@.take(ready.len() as int) =~= ready@);
        lemma_signed(ready@, candidate);
    }
    let need = voters.majority();
    if signers.len() < need {
        return Err(ActivationError::NoQuorum {
            have: signers.len(),
            need,
        });
    }
    Ok(ActivatedFloor { candidate, signers })
}

/// Two activated floors of one configuration disagreed at one position.
///
/// Impossible while readiness is recorded through [`ReadinessLedger`]:
/// a voter refuses a second subject at a position it is already ready
/// for, so two majorities cannot form. It is a typed outcome rather
/// than a panic because discovery reads what other replicas report, and
/// what another replica reports is evidence to check, not a fact.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct FloorConflict {
    /// The contested position.
    pub position: ExecutionPosition,
    /// One subject certified there.
    pub left: Digest32,
    /// The other.
    pub right: Digest32,
}

/// What a recovery learned from the readiness a majority reported.
///
/// The `position` is the binding part: it is what the recovering
/// replica may not vote from below, and the intersection argument gives
/// it unconditionally. The image is a weaker matter. At most one subject
/// at a position can ever be certified: two certificates would need two
/// majorities, which intersect in a voter that would have had to sign
/// both, and [`ReadinessLedger::record`] refuses that. But voters that
/// never signed may still be ready for a competing subject at the same
/// position, so `subjects` can hold more than one entry *even when one
/// of them is certified*. With three voters, 0 and 2 ready for A certify
/// it, 1 is ready for B, and a majority read of {0, 1} sees one report
/// for each: the position is right and the image is not identified by
/// this read. [`Discovered::certified`] names the image whenever the
/// read itself holds a majority for one subject; otherwise the caller
/// must resolve it with more evidence (the certificate, or a wider
/// read) before installing anything. That resolution is task-53's.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Clone, Debug)]
pub struct Discovered {
    /// Highest position any report is ready for.
    pub position: ExecutionPosition,
    /// The distinct subjects reported at that position.
    pub subjects: BTreeSet<Digest32>,
    /// Every report at that position, as read: the per-subject evidence
    /// that [`Discovered::certified`] counts.
    pub evidence: Vec<Readiness>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Discovered {
    /// The one subject, when the reports agree on it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires btree_set_inv(&self.subjects),
        ensures match r {
            Some(subject) => self.subjects@ == set![subject],
            None => self.subjects@.len() != 1,
        },
    ))]
    pub fn subject(&self) -> Option<Digest32> {
        if self.subjects.len() != 1 {
            return None;
        }
        let mut subjects = self.subjects.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = subjects.remaining().unref();
        }
        let subject = subjects.next();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_only_member(self.subjects@, all);
        }
        subject.copied()
    }

    /// The distinct voters of the read that reported readiness for
    /// `subject` at the discovered position.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            btree_set_inv(&r),
            r@ == ready_among(self.evidence@, subject),
    ))]
    pub fn ready_for(&self, subject: Digest32) -> BTreeSet<ReplicaId> {
        let mut ready = BTreeSet::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.evidence@,
                btree_set_inv(&ready),
                ready@ == ready_among(self.evidence@.take(iter.index()), subject),
        ))]
        for report in &self.evidence {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.evidence@[iter.index()] == *report);
                lemma_ready_next(self.evidence@, iter.index(), subject);
            }
            if report.candidate.subject == subject {
                ready.insert(report.voter);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.evidence@.take(self.evidence@.len() as int) =~= self.evidence@);
        }
        ready
    }

    /// The subject a majority of `voters` in this read is ready for, if
    /// any.
    ///
    /// Sound whenever it answers: a majority of one voter set ready for
    /// one candidate is enough to certify it, and uniqueness leaves no
    /// other subject certifiable at that position. It answers `None`
    /// when no subject reaches a majority within the read, which is not
    /// evidence that nothing was certified -- only that this read
    /// cannot tell which.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires btree_set_inv(&self.subjects),
        ensures match r {
            Some(subject) => {
                &&& self.subjects@.contains(subject)
                &&& is_majority(voters@, ready_among(self.evidence@, subject).intersect(voters@))
            },
            None => forall|subject: Digest32| #[trigger] self.subjects@.contains(subject)
                ==> !is_majority(
                    voters@,
                    ready_among(self.evidence@, subject).intersect(voters@),
                ),
        },
    ))]
    pub fn certified(&self, voters: &EpochVoters) -> Option<Digest32> {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == self.subjects@,
                forall|i: int| 0 <= i < iter.index() ==> !is_majority(
                    voters@,
                    ready_among(self.evidence@, #[trigger] iter.seq().unref()[i])
                        .intersect(voters@),
                ),
        ))]
        for subject in self.subjects.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(iter.seq().unref()[iter.index()] == *subject);
            }
            if ready_voters(&self.ready_for(*subject), voters) >= voters.majority() {
                return Some(*subject);
            }
        }
        None
    }
}

/// How many of `ready` vote.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires btree_set_inv(ready),
    ensures r == ready@.intersect(voters@).len(),
))]
fn ready_voters(ready: &BTreeSet<ReplicaId>, voters: &EpochVoters) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_none_votes(voters@);
    }
    let mut voting = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref().to_set() == ready@,
            iter.seq().unref().no_duplicates(),
            voting <= iter.index(),
            iter.seq().len() == ready.len(),
            voting == voters_in(iter.seq().unref(), iter.index(), voters@),
            iter.index() == iter.seq().len() ==> voting == ready@.intersect(voters@).len(),
    ))]
    for voter in ready.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_one_more_votes(iter.seq().unref(), iter.index(), voters@);
        }
        if voters.is_voter(voter) {
            voting += 1;
        }
    }
    voting
}

/// The floor a recovery discovers from the readiness a majority
/// reported.
///
/// This is the whole of discovery, and the reason it is sound is the
/// reason a recovery reads a majority in the first place: certifying a
/// floor needed readiness from a majority of the same voter set, two
/// majorities of one set intersect, so at least one report here comes
/// from a voter whose promise is at or above the highest certified
/// floor. Reading fewer reports is not a faster discovery, it is a
/// discovery that can miss -- and a replica that missed would vote from
/// a baseline the cluster has agreed to forget.
///
/// Readiness is what is read, not certificates. A signer promised
/// before any certificate existed and keeps the promise whether or not
/// it ever saw one, so the promises are the evidence that is actually
/// guaranteed to be there.
///
/// The majority is the caller's obligation, and this function cannot
/// check it: `reports` holds only the promises that were read, not who
/// answered, so an empty slice from a majority that promised nothing and
/// an empty slice from a read that reached nobody are the same value,
/// and both return `None`. The caller counts distinct responding voters
/// of the epoch -- whether or not they promised -- and refuses to
/// proceed below a majority before it calls this; in this repository
/// that is `coord-checkpoint`'s `recovery_obligation` (task-53), which
/// answers a short read with `TrimError::NoQuorum`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures match r {
        Some(found) => btree_set_inv(&found.subjects) && found.is_of(reports@),
        None => reports.len() == 0,
    },
))]
pub fn discover(reports: &[Readiness]) -> Option<Discovered> {
    let mut position = reports.first()?.candidate.position;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            exists|i: int| 0 <= i < reports.len()
                && (#[trigger] reports[i]).candidate.position == position,
            forall|i: int| 0 <= i < iter.index()
                ==> (#[trigger] reports[i]).candidate.position@ <= position@,
    ))]
    for report in reports {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(reports@[iter.index()] == *report);
        }
        if report.candidate.position > position {
            position = report.candidate.position;
        }
    }
    let mut found = Discovered {
        position,
        subjects: BTreeSet::new(),
        evidence: Vec::new(),
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_found_none(found, reports@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            found.position == position,
            btree_set_inv(&found.subjects),
            found.holds(reports@.take(iter.index())),
    ))]
    for report in reports {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(reports@[iter.index()] == *report);
            lemma_found_next(found, reports@, iter.index());
        }
        if report.candidate.position == position {
            found.subjects.insert(report.candidate.subject);
            found.evidence.push(*report);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(reports@.take(reports.len() as int) =~= reports@);
    }
    Some(found)
}

/// What installing a floor did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum FloorInstall {
    /// The held floor advanced.
    Advanced,
    /// Already at or above it. A late certificate for an older floor is
    /// ordinary traffic, not an error -- and it never lowers what is
    /// held, which is the point.
    AlreadyCovered,
}

/// The activated floor one replica holds. Never lowered.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Clone, Debug)]
pub struct FloorLedger {
    epoch: ConfigurationEpoch,
    held: Option<ActivatedFloor>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FloorLedger {
    /// An empty ledger for `epoch`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r@ == (Held { epoch, floor: None }),
    ))]
    pub const fn new(epoch: ConfigurationEpoch) -> Self {
        FloorLedger { epoch, held: None }
    }

    /// Rebuild from a durable certificate.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r@ == (Held { epoch, floor: held }),
    ))]
    pub const fn recovered(epoch: ConfigurationEpoch, held: Option<ActivatedFloor>) -> Self {
        FloorLedger { epoch, held }
    }

    /// The floor held, if any.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures match r {
            Some(floor) => self@.floor == Some(*floor),
            None => self@.floor is None,
        },
    ))]
    pub const fn held(&self) -> Option<&ActivatedFloor> {
        self.held.as_ref()
    }

    /// The executed prefix this replica may forget at or below.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.position()))]
    pub fn position(&self) -> ExecutionPosition {
        match &self.held {
            Some(floor) => floor.position(),
            None => ExecutionPosition::ZERO,
        }
    }

    /// Install `floor`, keeping the higher of the two.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            final(self)@.epoch == old(self)@.epoch,
            match r {
                Ok(FloorInstall::Advanced) => {
                    &&& final(self)@.floor == Some(floor)
                    &&& floor@.candidate.epoch == old(self)@.epoch
                    &&& old(self)@.floor matches Some(held)
                        ==> held@.candidate.position@ < floor@.candidate.position@
                },
                Ok(FloorInstall::AlreadyCovered) => {
                    &&& final(self)@ == old(self)@
                    &&& floor@.candidate.epoch == old(self)@.epoch ==> {
                        &&& old(self)@.floor matches Some(held)
                        &&& floor@.candidate.position@ <= held@.candidate.position@
                        &&& floor@.candidate.position == held@.candidate.position
                            ==> floor@.candidate.subject == held@.candidate.subject
                    }
                },
                Err(conflict) => {
                    &&& final(self)@ == old(self)@
                    &&& old(self)@.floor matches Some(held)
                    &&& conflict.position == held@.candidate.position
                    &&& conflict.position == floor@.candidate.position
                    &&& conflict.left == held@.candidate.subject
                    &&& conflict.right == floor@.candidate.subject
                    &&& conflict.left != conflict.right
                },
            },
    ))]
    pub fn install(&mut self, floor: ActivatedFloor) -> Result<FloorInstall, FloorConflict> {
        if floor.epoch() != self.epoch {
            return Ok(FloorInstall::AlreadyCovered);
        }
        match &self.held {
            Some(held) if held.position() > floor.position() => Ok(FloorInstall::AlreadyCovered),
            Some(held) if held.position() == floor.position() => {
                if held.subject() == floor.subject() {
                    Ok(FloorInstall::AlreadyCovered)
                } else {
                    Err(FloorConflict {
                        position: held.position(),
                        left: held.subject(),
                        right: floor.subject(),
                    })
                }
            }
            _ => {
                self.held = Some(floor);
                Ok(FloorInstall::Advanced)
            }
        }
    }
}
