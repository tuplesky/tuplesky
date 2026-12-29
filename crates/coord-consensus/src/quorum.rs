//! Quorum policy (design Section 4.2; prototype `replica/quorum.go`).
//!
//! Every fast and slow quorum includes the ballot's leader. Slow quorums
//! are majorities. C2 uses one fixed majority-sized fast set bound to the
//! ballot (prototype `QuorumSet.AQ(ballot)`, `fixedMajority`); C1 uses any
//! set of more than three quarters of the voters (prototype
//! `ThreeQuarters`). A different fast set needs a higher ballot.
use alloc::collections::BTreeSet;
use alloc::sync::Arc;

use coord_types::ids::{Ballot, ConfigurationEpoch, ReplicaId};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// The voters of one configuration epoch, and what a majority of them is.
///
/// Deliberately not a [`BallotConfiguration`]. That type describes one
/// term -- it has a ballot, a leader and a fast set -- and the facts
/// this one serves are durable across terms: a checkpoint floor
/// (task-52) and a membership handoff (task-54) belong to a
/// configuration and outlive every leadership in it. Sharing the ballot
/// type would invite a rule that depended on who happened to be leading
/// when a certificate was gathered, and would buy nothing: the
/// intersection those protocols rest on is between two majorities of
/// the same voter set, and majorities of a set intersect whoever leads.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Debug)]
pub struct EpochVoters {
    epoch: ConfigurationEpoch,
    voters: BTreeSet<ReplicaId>,
}

/// Written out, and not derived, so that Verus can see that the copy keeps
/// what the original was made with.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Clone for EpochVoters {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r@ == self@, r.of_epoch() == self.of_epoch(),
    ))]
    fn clone(&self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        EpochVoters {
            epoch: self.epoch,
            voters: self.voters.clone(),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EpochVoters {
    /// The voters of `epoch`. Refused when empty: a certificate signed
    /// by nobody is not a weaker certificate, it is none.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires btree_set_inv(&voters),
        ensures
            (r is None) == voters@.is_empty(),
            r is Some ==> r->0@ == voters@ && r->0.of_epoch() == epoch,
    ))]
    pub fn new(epoch: ConfigurationEpoch, voters: BTreeSet<ReplicaId>) -> Option<Self> {
        if voters.is_empty() {
            return None;
        }
        Some(EpochVoters { epoch, voters })
    }

    /// The configuration epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self.of_epoch()))]
    pub const fn epoch(&self) -> ConfigurationEpoch {
        self.epoch
    }

    /// The exact voters.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == self@,
            btree_set_inv(r),
    ))]
    pub const fn voters(&self) -> &BTreeSet<ReplicaId> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        &self.voters
    }

    /// Whether `replica` votes in this epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.contains(*replica)))]
    pub fn is_voter(&self, replica: &ReplicaId) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        self.voters.contains(replica)
    }

    /// Signatures a certificate needs: a majority (`N/2 + 1`).
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == majority_of(self@)))]
    pub fn majority(&self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        self.voters.len() / 2 + 1
    }
}

/// Which fast-quorum class a ballot uses.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FastQuorumClass {
    /// Any fast quorum of more than three quarters of the voters.
    C1,
    /// One fixed fast set of majority size, immutable within the ballot.
    C2,
}

/// Why a ballot configuration is invalid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigurationError {
    /// No voters.
    NoVoters,
    /// The ballot's leader is not a voter.
    LeaderNotVoter,
    /// The ballot's epoch differs from the configuration epoch.
    EpochMismatch,
    /// The fast set names a non-voter.
    FastSetNotVoters,
    /// The fast set does not include the leader.
    FastSetExcludesLeader,
    /// The C2 fast set is not exactly a majority.
    FastSetNotMajority,
}

/// The quorum policy of one ballot in one configuration epoch.
///
/// Only [`BallotConfiguration::c2`] and [`BallotConfiguration::c1`]
/// construct one, and decoding goes through the same validation, so every
/// value in existence satisfies the quorum invariants (the leader is a
/// voter in every fast set; a C2 fast set is exactly a majority).
///
/// The voter sets are shared, never changed after construction, so a
/// clone (one per command's vote set, on every voter and in the
/// collector) is two reference counts rather than two trees (task-d60).
/// The encoding is the sets', unchanged.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Debug)]
pub struct BallotConfiguration {
    /// Configuration epoch (exact voter identities).
    epoch: ConfigurationEpoch,
    /// Ballot; its leader leads every quorum.
    ballot: Ballot,
    /// Exact voters of the epoch.
    #[cfg_attr(not(verus_keep_ghost), serde(serialize_with = "shared_set"))]
    voters: Arc<BTreeSet<ReplicaId>>,
    /// C2: the fixed fast set. C1: every voter is eligible.
    #[cfg_attr(not(verus_keep_ghost), serde(serialize_with = "shared_set"))]
    fast_set: Arc<BTreeSet<ReplicaId>>,
    /// Fast-quorum class.
    class: FastQuorumClass,
}

/// A shared set encodes as the set itself.
#[cfg(not(verus_keep_ghost))]
fn shared_set<S: serde::Serializer>(
    set: &Arc<BTreeSet<ReplicaId>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    set.as_ref().serialize(serializer)
}

/// The encoded shape of a configuration; validated before it becomes one.
#[derive(Deserialize)]
struct RawConfiguration {
    epoch: ConfigurationEpoch,
    ballot: Ballot,
    voters: BTreeSet<ReplicaId>,
    fast_set: BTreeSet<ReplicaId>,
    class: FastQuorumClass,
}

impl<'de> Deserialize<'de> for BallotConfiguration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = RawConfiguration::deserialize(deserializer)?;
        BallotConfiguration::checked(raw.epoch, raw.ballot, raw.voters, raw.fast_set, raw.class)
            .map_err(|e| serde::de::Error::custom(alloc::format!("{e:?}")))
    }
}

/// Written out, and not derived, so that Verus can see that the copy keeps
/// what the original was validated for.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Clone for BallotConfiguration {
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == *self))]
    fn clone(&self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        BallotConfiguration {
            epoch: self.epoch,
            ballot: self.ballot,
            voters: self.voters.clone(),
            fast_set: self.fast_set.clone(),
            class: self.class,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BallotConfiguration {
    /// Configuration epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.epoch))]
    pub const fn epoch(&self) -> ConfigurationEpoch {
        self.epoch
    }

    /// The ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.ballot))]
    pub const fn ballot(&self) -> Ballot {
        self.ballot
    }

    /// Exact voters of the epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == self@.voters,
            btree_set_inv(r),
    ))]
    pub fn voters(&self) -> &BTreeSet<ReplicaId> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        &self.voters
    }

    /// The fast set (every voter for C1).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == self@.fast_set,
            btree_set_inv(r),
    ))]
    pub fn fast_set(&self) -> &BTreeSet<ReplicaId> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        &self.fast_set
    }

    /// Fast-quorum class.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.class))]
    pub const fn class(&self) -> FastQuorumClass {
        self.class
    }

    /// A C2 configuration with a fixed fast set (majority-sized, including
    /// the leader).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_set_inv(&voters),
            btree_set_inv(&fast_set),
        ensures
            made(r, Policy {
                epoch, ballot, voters: voters@, fast_set: fast_set@, class: FastQuorumClass::C2,
            }),
    ))]
    pub fn c2(
        epoch: ConfigurationEpoch,
        ballot: Ballot,
        voters: BTreeSet<ReplicaId>,
        fast_set: BTreeSet<ReplicaId>,
    ) -> Result<Self, ConfigurationError> {
        Self::checked(epoch, ballot, voters, fast_set, FastQuorumClass::C2)
    }

    /// The default C2 fast set of a ballot until an operator quorum table
    /// (task-m01) supplies one: the leader plus the next `N/2` voters in
    /// identity order, wrapping. Deterministic on every replica.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_set_inv(&voters),
        ensures
            (r is Ok) == (voters@.contains(ballot.leader) && ballot.epoch == epoch),
            r is Ok ==> {
                let policy = r->Ok_0@;
                &&& policy.valid()
                &&& policy.epoch == epoch
                &&& policy.ballot == ballot
                &&& policy.voters == voters@
                &&& policy.class == FastQuorumClass::C2
            },
    ))]
    pub fn c2_default(
        epoch: ConfigurationEpoch,
        ballot: Ballot,
        voters: BTreeSet<ReplicaId>,
    ) -> Result<Self, ConfigurationError> {
        let mut ordered: alloc::vec::Vec<ReplicaId> = alloc::vec::Vec::with_capacity(voters.len());
        let mut leader_at = None;
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == voters@,
                iter.seq().no_duplicates(),
                read_so_far(iter.seq(), iter.index(), ordered@),
                match leader_at {
                    Some(at) => at < ordered@.len() && ordered@[at as int] == ballot.leader,
                    None => !ordered@.contains(ballot.leader),
                },
        ))]
        for replica in voters.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_next(iter.seq(), iter.index(), ordered@);
            }
            if *replica == ballot.leader {
                leader_at = Some(ordered.len());
            }
            ordered.push(*replica);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ordered@.to_set().contains(ballot.leader) == ordered@.contains(ballot.leader));
        }
        let Some(start) = leader_at else {
            return Err(ConfigurationError::LeaderNotVoter);
        };
        let mut fast_set = BTreeSet::new();
        let mut at = start;
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                start < ordered@.len(),
                ordered@.no_duplicates(),
                at == wrapped(start as int, iter.index(), ordered@.len() as int),
                btree_set_inv(&fast_set),
                fast_set@.len() == iter.index(),
                fast_set@ == window(ordered@, start as int, iter.index()),
        ))]
        for _ in 0..ordered.len() / 2 + 1 {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_window_grows(ordered@, start as int, iter.index());
            }
            fast_set.insert(ordered[at]);
            at = if at + 1 == ordered.len() { 0 } else { at + 1 };
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_window_within(ordered@, start as int, ordered@.len() as int / 2 + 1);
        }
        Self::c2(epoch, ballot, voters, fast_set)
    }

    /// A C1 configuration: any more-than-three-quarters set that includes
    /// the leader is a fast quorum.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_set_inv(&voters),
        ensures
            made(r, Policy {
                epoch, ballot, voters: voters@, fast_set: voters@, class: FastQuorumClass::C1,
            }),
    ))]
    pub fn c1(
        epoch: ConfigurationEpoch,
        ballot: Ballot,
        voters: BTreeSet<ReplicaId>,
    ) -> Result<Self, ConfigurationError> {
        let fast_set = voters.clone();
        Self::checked(epoch, ballot, voters, fast_set, FastQuorumClass::C1)
    }

    /// The configuration, once it keeps the quorum rules. Every other
    /// constructor and the decoder end here.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_set_inv(&voters),
            btree_set_inv(&fast_set),
        ensures
            made(r, Policy { epoch, ballot, voters: voters@, fast_set: fast_set@, class }),
    ))]
    fn checked(
        epoch: ConfigurationEpoch,
        ballot: Ballot,
        voters: BTreeSet<ReplicaId>,
        fast_set: BTreeSet<ReplicaId>,
        class: FastQuorumClass,
    ) -> Result<Self, ConfigurationError> {
        if voters.is_empty() {
            return Err(ConfigurationError::NoVoters);
        }
        if ballot.epoch != epoch {
            return Err(ConfigurationError::EpochMismatch);
        }
        if !voters.contains(&ballot.leader) {
            return Err(ConfigurationError::LeaderNotVoter);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == fast_set@,
                btree_set_inv(&voters),
                voters@.contains(ballot.leader),
                ballot.epoch == epoch,
                forall|i: int| 0 <= i < iter.index() ==> voters@.contains(*#[trigger] iter.seq()[i]),
        ))]
        for replica in fast_set.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(iter.seq().unref()[iter.index()] == *replica);
                assert(fast_set@.contains(*replica));
            }
            if !voters.contains(replica) {
                return Err(ConfigurationError::FastSetNotVoters);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(fast_set@.subset_of(voters@));
        }
        if !fast_set.contains(&ballot.leader) {
            return Err(ConfigurationError::FastSetExcludesLeader);
        }
        if class == FastQuorumClass::C2 && fast_set.len() != voters.len() / 2 + 1 {
            return Err(ConfigurationError::FastSetNotMajority);
        }
        Ok(BallotConfiguration {
            epoch,
            ballot,
            voters: Arc::new(voters),
            fast_set: Arc::new(fast_set),
            class,
        })
    }

    /// Number of voters.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.voters.len()))]
    pub fn voter_count(&self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        self.voters.len()
    }

    /// The ballot's leader.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.ballot.leader))]
    pub const fn leader(&self) -> ReplicaId {
        self.ballot.leader
    }

    /// Slow quorum size: a majority (`N/2 + 1`).
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == majority_of(self@.voters)))]
    pub fn slow_size(&self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        self.voters.len() / 2 + 1
    }

    /// Fast quorum size: the fixed set for C2, `3N/4 + 1` for C1, which is
    /// every voter but fewer than a quarter of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.fast_size()))]
    pub fn fast_size(&self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        match self.class {
            FastQuorumClass::C2 => self.fast_set.len(),
            FastQuorumClass::C1 => self.voters.len() - (self.voters.len() - 1) / 4,
        }
    }

    /// Whether `replica` votes in this epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.voters.contains(*replica)))]
    pub fn is_voter(&self, replica: &ReplicaId) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        self.voters.contains(replica)
    }

    /// Whether a fast acknowledgement from `replica` can count toward the
    /// fast path of this ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.eligible().contains(*replica)))]
    pub fn fast_eligible(&self, replica: &ReplicaId) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        match self.class {
            FastQuorumClass::C2 => self.fast_set.contains(replica),
            FastQuorumClass::C1 => self.is_voter(replica),
        }
    }

    /// The paper's requirement that any two fast quorums intersect in a
    /// majority. C2 has one fast set, so it holds trivially; C1 holds when
    /// `2 * fast_size - N >= slow_size`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r))]
    pub fn fast_quorums_intersect_in_majority(&self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        match self.class {
            FastQuorumClass::C2 => true,
            FastQuorumClass::C1 => {
                let excluded = self.voters.len() - self.fast_size();
                self.fast_size() - excluded >= self.slow_size()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(i: u8) -> ReplicaId {
        ReplicaId([i; 16])
    }

    /// The encoded shape before the sets were shared (task-d60).
    #[derive(Serialize)]
    struct Owned {
        epoch: ConfigurationEpoch,
        ballot: Ballot,
        voters: BTreeSet<ReplicaId>,
        fast_set: BTreeSet<ReplicaId>,
        class: FastQuorumClass,
    }

    /// A clone shares the voter sets rather than copying them, and the
    /// encoding is byte for byte what it was with owned sets; it decodes
    /// back to an equal configuration.
    #[test]
    fn a_clone_shares_the_sets_and_the_encoding_is_unchanged() {
        let epoch = ConfigurationEpoch::new(3).unwrap();
        let ballot = Ballot {
            epoch,
            number: 7,
            leader: r(2),
        };
        let voters: BTreeSet<ReplicaId> = (1..=5).map(r).collect();
        for config in [
            BallotConfiguration::c2_default(epoch, ballot, voters.clone()).unwrap(),
            BallotConfiguration::c1(epoch, ballot, voters.clone()).unwrap(),
        ] {
            let clone = config.clone();
            assert!(Arc::ptr_eq(&config.voters, &clone.voters));
            assert!(Arc::ptr_eq(&config.fast_set, &clone.fast_set));
            let owned = Owned {
                epoch,
                ballot,
                voters: voters.clone(),
                fast_set: config.fast_set().clone(),
                class: config.class(),
            };
            let bytes = postcard::to_allocvec(&config).unwrap();
            assert_eq!(bytes, postcard::to_allocvec(&owned).unwrap());
            let back: BallotConfiguration = postcard::from_bytes(&bytes).unwrap();
            assert_eq!(back, config);
        }
    }
}
