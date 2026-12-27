//! What a quorum is, and that quorums meet (task-d138; design Section 4.2).
//!
//! [`Policy`] says it with sets, apart from how the code counts. Each
//! [`BallotConfiguration`] keeps [`Policy::valid`], whichever constructor or
//! decoder made it, and for a valid policy the theorems below are the facts
//! recovery and the checkpoint floor rest on.
#![allow(missing_docs)]

use vstd::prelude::*;
use vstd::set_lib::{lemma_len_subset, lemma_set_intersect_union_lens, lemma_subset_equality};
use vstd::std_specs::btree::increasing_seq;
pub use vstd::std_specs::btree::{btree_set_inv, btree_set_wf};
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;

coord_types::verus_serde!(EpochVoters, Serialize);
coord_types::verus_serde!(BallotConfiguration, Serialize);
coord_types::verus_serde!(FastQuorumClass);
coord_types::verus_eq!(FastQuorumClass);
coord_types::verus_partial_eq!(EpochVoters);
coord_types::verus_partial_eq!(BallotConfiguration);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
    lemma_read_none,
}

#[verifier::external_type_specification]
pub struct ExConfigurationError(ConfigurationError);

/// The voters of an epoch, the fast set of a ballot and its class.
pub struct Policy {
    pub epoch: ConfigurationEpoch,
    pub ballot: Ballot,
    pub voters: Set<ReplicaId>,
    pub fast_set: Set<ReplicaId>,
    pub class: FastQuorumClass,
}

/// `N/2 + 1`.
pub open spec fn majority_of(voters: Set<ReplicaId>) -> nat {
    voters.len() / 2 + 1
}

/// A majority of the voters.
pub open spec fn is_majority(voters: Set<ReplicaId>, quorum: Set<ReplicaId>) -> bool {
    quorum.subset_of(voters) && quorum.len() >= majority_of(voters)
}

impl Policy {
    /// Why the policy is refused, if it is.
    pub open spec fn refusal(self) -> Option<ConfigurationError> {
        if self.voters.is_empty() {
            Some(ConfigurationError::NoVoters)
        } else if self.ballot.epoch != self.epoch {
            Some(ConfigurationError::EpochMismatch)
        } else if !self.voters.contains(self.ballot.leader) {
            Some(ConfigurationError::LeaderNotVoter)
        } else if !self.fast_set.subset_of(self.voters) {
            Some(ConfigurationError::FastSetNotVoters)
        } else if !self.fast_set.contains(self.ballot.leader) {
            Some(ConfigurationError::FastSetExcludesLeader)
        } else if self.class == FastQuorumClass::C2 && self.fast_set.len() != majority_of(
            self.voters,
        ) {
            Some(ConfigurationError::FastSetNotMajority)
        } else {
            None
        }
    }

    pub open spec fn valid(self) -> bool {
        self.refusal() is None
    }

    /// More than three quarters of the voters, or the whole fixed set.
    pub open spec fn fast_size(self) -> nat {
        match self.class {
            FastQuorumClass::C1 => 3 * self.voters.len() / 4 + 1,
            FastQuorumClass::C2 => self.fast_set.len(),
        }
    }

    /// Who may stand in a fast quorum.
    pub open spec fn eligible(self) -> Set<ReplicaId> {
        match self.class {
            FastQuorumClass::C1 => self.voters,
            FastQuorumClass::C2 => self.fast_set,
        }
    }

    pub open spec fn slow_quorum(self, quorum: Set<ReplicaId>) -> bool {
        is_majority(self.voters, quorum)
    }

    pub open spec fn fast_quorum(self, quorum: Set<ReplicaId>) -> bool {
        &&& quorum.subset_of(self.eligible())
        &&& quorum.contains(self.ballot.leader)
        &&& quorum.len() >= self.fast_size()
    }
}

/// Where `steps` after `start` is on a ring of `length` places.
pub open spec fn wrapped(start: int, steps: int, length: int) -> int {
    if start + steps < length {
        start + steps
    } else {
        start + steps - length
    }
}

/// The `size` members of a ring from `start` on.
pub open spec fn window(ring: Seq<ReplicaId>, start: int, size: int) -> Set<ReplicaId> {
    Seq::new(size as nat, |i: int| ring[wrapped(start, i, ring.len() as int)]).to_set()
}

/// `read` is the first `count` members, and all of them at the end.
#[verifier::prophetic]
pub open spec fn read_so_far(members: Seq<&ReplicaId>, count: int, read: Seq<ReplicaId>) -> bool {
    &&& read == members.unref().take(count)
    &&& count == members.len() ==> read == members.unref()
}

pub broadcast proof fn lemma_read_none(members: Seq<&ReplicaId>, read: Seq<ReplicaId>)
    requires
        read.len() == 0,
    ensures
        #[trigger] read_so_far(members, 0, read),
{
    assert(read =~= members.unref().take(0));
    if members.len() == 0 {
        assert(read =~= members.unref());
    }
}

pub proof fn lemma_read_next(members: Seq<&ReplicaId>, count: int, read: Seq<ReplicaId>)
    requires
        0 <= count < members.len(),
        read_so_far(members, count, read),
    ensures
        read_so_far(members, count + 1, read.push(*members[count])),
{
    assert(members.unref().take(count + 1) =~= read.push(*members[count]));
    if count + 1 == members.len() {
        assert(members.unref().take(count + 1) =~= members.unref());
    }
}

/// The next member of the ring is new, until the ring is through.
pub proof fn lemma_window_grows(ring: Seq<ReplicaId>, start: int, size: int)
    requires
        ring.no_duplicates(),
        0 <= start < ring.len(),
        0 <= size < ring.len(),
    ensures
        !window(ring, start, size).contains(ring[wrapped(start, size, ring.len() as int)]),
        window(ring, start, size + 1) == window(ring, start, size).insert(
            ring[wrapped(start, size, ring.len() as int)],
        ),
{
    let n = ring.len() as int;
    let at = |i: int| ring[wrapped(start, i, n)];
    let now = Seq::new(size as nat, at);
    let next = Seq::new((size + 1) as nat, at);
    assert(next =~= now.push(at(size)));
    assert(next.to_set() =~= now.to_set().insert(at(size))) by {
        assert(next[size] == at(size));
        assert forall|r: ReplicaId| now.contains(r) implies next.contains(r) by {
            let i = choose|i: int| 0 <= i < now.len() && now[i] == r;
            assert(next[i] == r);
        }
    }
}

/// A window has members of the ring only, its start among them.
pub proof fn lemma_window_within(ring: Seq<ReplicaId>, start: int, size: int)
    requires
        0 <= start < ring.len(),
        0 < size <= ring.len(),
    ensures
        window(ring, start, size).subset_of(ring.to_set()),
        window(ring, start, size).contains(ring[start]),
{
    let members = Seq::new(size as nat, |i: int| ring[wrapped(start, i, ring.len() as int)]);
    assert(members[0] == ring[start]);
}

/// A constructor's answer: the policy asked for, or why it is refused.
pub open spec fn made(
    result: Result<BallotConfiguration, ConfigurationError>,
    policy: Policy,
) -> bool {
    match result {
        Ok(config) => policy.valid() && config@ == policy,
        Err(error) => policy.refusal() == Some(error),
    }
}

/// Two sets of voters share at least what their sizes force them to.
pub proof fn lemma_overlap(voters: Set<ReplicaId>, a: Set<ReplicaId>, b: Set<ReplicaId>)
    requires
        a.subset_of(voters),
        b.subset_of(voters),
    ensures
        a.intersect(b).len() + voters.len() >= a.len() + b.len(),
{
    lemma_set_intersect_union_lens(a, b);
    lemma_len_subset(a.union(b), voters);
}

/// Two majorities of one voter set share a voter, whoever led when each was
/// gathered: the floor (task-52), the handoff (task-54) and the choice of a
/// slow decision in recovery rest on it.
pub proof fn theorem_majorities_meet(
    voters: Set<ReplicaId>,
    a: Set<ReplicaId>,
    b: Set<ReplicaId>,
) -> (shared: ReplicaId)
    requires
        is_majority(voters, a),
        is_majority(voters, b),
    ensures
        a.contains(shared),
        b.contains(shared),
{
    lemma_overlap(voters, a, b);
    let both = a.intersect(b);
    if both.is_empty() {
        assert(both =~= Set::empty());
    }
    both.choose()
}

/// Two fast quorums of a ballot share a majority of the voters.
pub proof fn theorem_fast_quorums_meet(policy: Policy, a: Set<ReplicaId>, b: Set<ReplicaId>)
    requires
        policy.valid(),
        policy.fast_quorum(a),
        policy.fast_quorum(b),
    ensures
        is_majority(policy.voters, a.intersect(b)),
{
    match policy.class {
        FastQuorumClass::C1 => lemma_overlap(policy.voters, a, b),
        FastQuorumClass::C2 => {
            lemma_len_subset(a, policy.fast_set);
            lemma_len_subset(b, policy.fast_set);
            lemma_subset_equality(a, policy.fast_set);
            lemma_subset_equality(b, policy.fast_set);
            assert(a.intersect(b) =~= policy.fast_set);
        },
    }
}

/// Any majority a recovery reads holds a voter that stood in both of two fast
/// quorums (and so, taking one twice, in each fast quorum).
pub proof fn theorem_recovery_sees_fast_quorums(
    policy: Policy,
    a: Set<ReplicaId>,
    b: Set<ReplicaId>,
    reports: Set<ReplicaId>,
) -> (shared: ReplicaId)
    requires
        policy.valid(),
        policy.fast_quorum(a),
        policy.fast_quorum(b),
        policy.slow_quorum(reports),
    ensures
        a.contains(shared),
        b.contains(shared),
        reports.contains(shared),
{
    theorem_fast_quorums_meet(policy, a, b);
    theorem_majorities_meet(policy.voters, a.intersect(b), reports)
}

/// Every quorum can be met: all the voters are a slow quorum, and all that
/// are eligible a fast one.
pub proof fn theorem_quorums_exist(policy: Policy)
    requires
        policy.valid(),
    ensures
        policy.slow_quorum(policy.voters),
        policy.fast_quorum(policy.eligible()),
{
    lemma_len_subset(set![policy.ballot.leader], policy.voters);
}

impl View for EpochVoters {
    type V = Set<ReplicaId>;

    open(in crate::quorum) spec fn view(&self) -> Set<ReplicaId> {
        self.voters@
    }
}

impl EpochVoters {
    #[verifier::type_invariant]
    pub open(in crate::quorum) spec fn inv(self) -> bool {
        btree_set_inv(&self.voters) && !self.voters@.is_empty()
    }

    pub open(in crate::quorum) spec fn of_epoch(self) -> ConfigurationEpoch {
        self.epoch
    }
}

impl View for BallotConfiguration {
    type V = Policy;

    open(in crate::quorum) spec fn view(&self) -> Policy {
        Policy {
            epoch: self.epoch,
            ballot: self.ballot,
            voters: self.voters@,
            fast_set: self.fast_set@,
            class: self.class,
        }
    }
}

impl BallotConfiguration {
    #[verifier::type_invariant]
    pub open(in crate::quorum) spec fn inv(self) -> bool {
        btree_set_inv(&*self.voters) && btree_set_inv(&*self.fast_set) && self@.valid()
    }

    /// Every configuration there is keeps the quorum rules.
    pub proof fn lemma_valid(tracked &self)
        ensures
            self@.valid(),
    {
        use_type_invariant(self);
    }
}

} // verus!
