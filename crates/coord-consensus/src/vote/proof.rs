//! What a vote set counts, and what it may learn from it (task-d138; design
//! Sections 4.1 and 4.3).
//!
//! [`Count`] is a vote set as data. [`counted`] says what one vote adds to it
//! and [`refusal`] why it adds nothing, and the code does both exactly. The
//! theorems are about any run of votes, not about the code: what is learned
//! from it is backed by votes that a whole quorum sent, for this command, at
//! this ballot, under one admission.
#![allow(missing_docs)]

pub use coord_types::laws::lemma_take_next;
use vstd::prelude::*;
use vstd::set_lib::lemma_len_subset;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
use crate::quorum::proof::{Policy, majority_of, theorem_majorities_meet};

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::digest32::lemma_ordered,
    lemma_counts_none,
}

#[verifier::external_type_specification]
pub struct ExFastAck(FastAck);

#[verifier::external_type_specification]
pub struct ExSlowAck(SlowAck);

#[verifier::external_type_specification]
pub struct ExVote(Vote);

#[verifier::external_type_specification]
pub struct ExVoteError(VoteError);

#[verifier::external_type_specification]
pub struct ExLearnedBy(LearnedBy);

#[verifier::external_type_specification]
pub struct ExLearned(Learned);

/// Who sent `vote`.
pub open spec fn sender(vote: Vote) -> ReplicaId {
    match vote {
        Vote::Fast(ack) => ack.replica,
        Vote::Slow(ack) => ack.replica,
    }
}

pub open spec fn ballot_of(vote: Vote) -> Ballot {
    match vote {
        Vote::Fast(ack) => ack.ballot,
        Vote::Slow(ack) => ack.ballot,
    }
}

pub open spec fn command_of(vote: Vote) -> CommandId {
    match vote {
        Vote::Fast(ack) => ack.command,
        Vote::Slow(ack) => ack.command,
    }
}

pub open spec fn admission_of(vote: Vote) -> Digest32 {
    match vote {
        Vote::Fast(ack) => ack.admission,
        Vote::Slow(ack) => ack.admission,
    }
}

/// The votes counted for one command at one ballot.
pub struct Count {
    pub policy: Policy,
    pub command: CommandId,
    /// The leader's proposal.
    pub proposal: Option<FastAck>,
    /// The other voters' fast acknowledgements.
    pub acked: Map<ReplicaId, FastAck>,
    /// The voters that adopted the leader's order.
    pub adopted: Set<ReplicaId>,
    pub admission: Option<Digest32>,
}

/// Nothing is counted yet.
pub open spec fn empty(policy: Policy, command: CommandId) -> Count {
    Count {
        policy,
        command,
        proposal: None,
        acked: Map::empty(),
        adopted: Set::empty(),
        admission: None,
    }
}

/// Why `vote` is not counted, if it is not.
pub open spec fn refusal(count: Count, vote: Vote) -> Option<VoteError> {
    let from_leader = sender(vote) == count.policy.ballot.leader;
    if command_of(vote) != count.command {
        Some(VoteError::WrongCommand)
    } else if ballot_of(vote) != count.policy.ballot {
        Some(VoteError::WrongBallot)
    } else if !count.policy.voters.contains(sender(vote)) {
        Some(VoteError::NotAVoter)
    } else if count.admission is Some && count.admission->0 != admission_of(vote) {
        Some(VoteError::AdmissionConflict { counted: count.admission->0 })
    } else {
        match vote {
            Vote::Fast(ack) => if from_leader {
                if ack.seqnum is None {
                    Some(VoteError::MissingSequence)
                } else if count.proposal is Some {
                    Some(VoteError::Duplicate)
                } else {
                    None
                }
            } else if ack.seqnum is Some {
                Some(VoteError::ForgedProposal)
            } else if !count.policy.eligible().contains(ack.replica) {
                Some(VoteError::NotInFastSet)
            } else if count.acked.contains_key(ack.replica) {
                Some(VoteError::Duplicate)
            } else {
                None
            },
            Vote::Slow(ack) => if count.adopted.contains(ack.replica) {
                Some(VoteError::Duplicate)
            } else {
                None
            },
        }
    }
}

/// `count` with `vote` added.
pub open spec fn counted(count: Count, vote: Vote) -> Count {
    let admission = Some(admission_of(vote));
    match vote {
        Vote::Fast(ack) => if ack.replica == count.policy.ballot.leader {
            Count { proposal: Some(ack), admission, ..count }
        } else {
            Count { acked: count.acked.insert(ack.replica, ack), admission, ..count }
        },
        Vote::Slow(ack) => Count { adopted: count.adopted.insert(ack.replica), admission, ..count },
    }
}

/// `count` after `vote`, counted or not.
pub open spec fn after(count: Count, vote: Vote) -> Count {
    if refusal(count, vote) is None {
        counted(count, vote)
    } else {
        count
    }
}

/// What is counted of `votes`, in their order.
pub open spec fn tally(policy: Policy, command: CommandId, votes: Seq<Vote>) -> Count
    decreases votes.len(),
{
    if votes.len() == 0 {
        empty(policy, command)
    } else {
        after(tally(policy, command, votes.drop_last()), votes.last())
    }
}

/// An acknowledgement of the leader's path and of its dependencies, whatever
/// their order.
pub open spec fn agrees(ack: FastAck, proposal: FastAck) -> bool {
    ack.path == proposal.path && ack.deps@.to_set() == proposal.deps@.to_set()
}

impl Count {
    /// The voters, but for the leader, whose fast acknowledgement agrees with
    /// its proposal.
    pub open spec fn agreeing(self) -> Set<ReplicaId> {
        self.acked.dom().filter(|r: ReplicaId| agrees(self.acked[r], self.proposal->0))
    }

    pub open spec fn learned_slow(self) -> bool {
        self.proposal is Some && self.adopted.len() >= majority_of(self.policy.voters)
    }

    pub open spec fn learned_fast(self) -> bool {
        self.proposal is Some && self.agreeing().len() + 1 >= self.policy.fast_size()
    }

    /// The path a command is learned by, the fast one first.
    pub open spec fn learned(self) -> Option<LearnedBy> {
        if self.learned_fast() {
            Some(LearnedBy::Fast)
        } else if self.learned_slow() {
            Some(LearnedBy::Slow)
        } else {
            None
        }
    }

    /// What every count keeps: each voter counted once in each part, the
    /// leader only by its proposal among the fast ones.
    pub open spec fn valid(self) -> bool {
        &&& self.policy.valid()
        &&& self.adopted.subset_of(self.policy.voters)
        &&& self.acked.dom().subset_of(self.policy.eligible())
        &&& !self.acked.contains_key(self.policy.ballot.leader)
        &&& forall|r: ReplicaId| #[trigger]
            self.acked.contains_key(r) ==> self.acked[r].replica == r
        &&& self.proposal is Some ==> self.proposal->0.replica == self.policy.ballot.leader
    }
}

/// `vote` is for this command, at this ballot, under the admission counted.
pub open spec fn fits(count: Count, vote: Vote) -> bool {
    &&& command_of(vote) == count.command
    &&& ballot_of(vote) == count.policy.ballot
    &&& count.admission == Some(admission_of(vote))
}

/// Everything counted was sent, and fits.
pub open spec fn backed(count: Count, votes: Set<Vote>) -> bool {
    &&& count.proposal is Some ==> {
        let vote = Vote::Fast(count.proposal->0);
        votes.contains(vote) && fits(count, vote) && count.proposal->0.seqnum is Some
    }
    &&& forall|r: ReplicaId| #[trigger]
        count.acked.contains_key(r) ==> votes.contains(Vote::Fast(count.acked[r])) && fits(
            count,
            Vote::Fast(count.acked[r]),
        )
    &&& forall|r: ReplicaId| #[trigger] count.adopted.contains(r) ==> adopted_in(count, votes, r)
}

/// `replica` sent an adoption that fits.
pub open spec fn adopted_in(count: Count, votes: Set<Vote>, replica: ReplicaId) -> bool {
    exists|ack: SlowAck| #[trigger]
        votes.contains(Vote::Slow(ack)) && ack.replica == replica && fits(count, Vote::Slow(ack))
}

pub proof fn lemma_counted_valid(count: Count, vote: Vote)
    requires
        count.valid(),
        refusal(count, vote) is None,
    ensures
        counted(count, vote).valid(),
{
}

pub proof fn lemma_counted_backed(count: Count, votes: Set<Vote>, vote: Vote)
    requires
        backed(count, votes),
        refusal(count, vote) is None,
    ensures
        backed(counted(count, vote), votes.insert(vote)),
{
    let next = counted(count, vote);
    assert forall|r: ReplicaId| #[trigger] next.adopted.contains(r) implies adopted_in(
        next,
        votes.insert(vote),
        r,
    ) by {
        if count.adopted.contains(r) {
            let ack = choose|ack: SlowAck| #[trigger]
                votes.contains(Vote::Slow(ack)) && ack.replica == r && fits(count, Vote::Slow(ack));
            assert(votes.insert(vote).contains(Vote::Slow(ack)));
        } else {
            assert(votes.insert(vote).contains(vote));
        }
    }
}

pub proof fn lemma_backed_by_more(count: Count, votes: Set<Vote>, vote: Vote)
    requires
        backed(count, votes),
    ensures
        backed(count, votes.insert(vote)),
{
    assert forall|r: ReplicaId| #[trigger] count.adopted.contains(r) implies adopted_in(
        count,
        votes.insert(vote),
        r,
    ) by {
        let ack = choose|ack: SlowAck| #[trigger]
            votes.contains(Vote::Slow(ack)) && ack.replica == r && fits(count, Vote::Slow(ack));
        assert(votes.insert(vote).contains(Vote::Slow(ack)));
    }
}

/// What is counted of any run of votes is valid, and backed by the votes.
pub proof fn theorem_tally(policy: Policy, command: CommandId, votes: Seq<Vote>)
    requires
        policy.valid(),
    ensures
        tally(policy, command, votes).valid(),
        backed(tally(policy, command, votes), votes.to_set()),
        tally(policy, command, votes).policy == policy,
        tally(policy, command, votes).command == command,
    decreases votes.len(),
{
    if votes.len() > 0 {
        let before = votes.drop_last();
        let vote = votes.last();
        theorem_tally(policy, command, before);
        assert(votes =~= before.push(vote));
        assert(votes.to_set() =~= before.to_set().insert(vote));
        if refusal(tally(policy, command, before), vote) is None {
            lemma_counted_valid(tally(policy, command, before), vote);
            lemma_counted_backed(tally(policy, command, before), before.to_set(), vote);
        } else {
            lemma_backed_by_more(tally(policy, command, before), before.to_set(), vote);
        }
    }
}

/// A command learned on the fast path has a fast quorum of voters, the leader
/// among them, whose acknowledgements agree with the proposal.
pub proof fn theorem_fast_certificate(count: Count)
    requires
        count.valid(),
        count.learned() == Some(LearnedBy::Fast),
    ensures
        count.policy.fast_quorum(count.agreeing().insert(count.policy.ballot.leader)),
{
}

/// A command learned on the slow path has a majority of voters that adopted
/// the leader's order.
pub proof fn theorem_slow_certificate(count: Count)
    requires
        count.valid(),
        count.learned_slow(),
    ensures
        count.policy.slow_quorum(count.adopted),
{
}

/// A slow decision made on any run of votes shows in any majority recovery
/// reads: one of its voters sent an adoption of this command at this ballot.
pub proof fn theorem_recovery_sees_slow_decision(
    policy: Policy,
    command: CommandId,
    votes: Seq<Vote>,
    reports: Set<ReplicaId>,
) -> (witness: SlowAck)
    requires
        policy.valid(),
        tally(policy, command, votes).learned_slow(),
        policy.slow_quorum(reports),
    ensures
        votes.contains(Vote::Slow(witness)),
        reports.contains(witness.replica),
        witness.ballot == policy.ballot,
        witness.command == command,
{
    let count = tally(policy, command, votes);
    theorem_tally(policy, command, votes);
    theorem_slow_certificate(count);
    let shared = theorem_majorities_meet(policy.voters, count.adopted, reports);
    assert(adopted_in(count, votes.to_set(), shared));
    choose|ack: SlowAck| #[trigger]
        votes.to_set().contains(Vote::Slow(ack)) && ack.replica == shared && fits(
            count,
            Vote::Slow(ack),
        )
}

/// The leader stands in the fast set.
pub proof fn lemma_fast_size(policy: Policy)
    requires
        policy.valid(),
    ensures
        policy.fast_size() >= 1,
{
    lemma_len_subset(set![policy.ballot.leader], policy.fast_set);
}

/// The dependencies learned.
pub open spec fn deps_of(learned: Learned) -> Vec<CommandId> {
    match learned {
        Learned::Fast { deps } => deps,
        Learned::Slow { deps } => deps,
    }
}

/// `pairs` lists `acked`, each voter once.
#[verifier::prophetic]
pub open spec fn lists(acked: Map<ReplicaId, FastAck>, pairs: Seq<(&ReplicaId, &FastAck)>) -> bool {
    &&& pairs.no_duplicates()
    &&& forall|i: int|
        #![trigger pairs[i]]
        0 <= i < pairs.len() ==> acked.contains_key(*pairs[i].0) && acked[*pairs[i].0]
            == *pairs[i].1
    &&& forall|r: ReplicaId| #[trigger] acked.contains_key(r) ==> pairs.contains((&r, &acked[r]))
}

/// The voters of the first `read` pairs whose acknowledgement agrees.
pub open spec fn agreeing_among(count: Count, pairs: Seq<(&ReplicaId, &FastAck)>, read: int) -> Set<
    ReplicaId,
> {
    count.agreeing().filter(
        |r: ReplicaId| exists|i: int| 0 <= i < read && *#[trigger] pairs[i].0 == r,
    )
}

/// `agreeing` is how many of the first `read` pairs agree, and of all of them
/// at the end.
#[verifier::prophetic]
pub open spec fn counts(
    count: Count,
    pairs: Seq<(&ReplicaId, &FastAck)>,
    read: int,
    agreeing: int,
) -> bool {
    &&& lists(count.acked, pairs)
    &&& agreeing <= read
    &&& agreeing == agreeing_among(count, pairs, read).len()
    &&& read == pairs.len() ==> agreeing == count.agreeing().len()
}

pub proof fn lemma_counts_all(count: Count, pairs: Seq<(&ReplicaId, &FastAck)>)
    requires
        lists(count.acked, pairs),
    ensures
        agreeing_among(count, pairs, pairs.len() as int) == count.agreeing(),
{
    let all = agreeing_among(count, pairs, pairs.len() as int);
    assert forall|r: ReplicaId| count.agreeing().contains(r) implies #[trigger] all.contains(r) by {
        assert(pairs.contains((&r, &count.acked[r])));
        let i = choose|i: int| 0 <= i < pairs.len() && pairs[i] == (&r, &count.acked[r]);
        assert(*pairs[i].0 == r);
    }
    assert(all =~= count.agreeing());
}

pub broadcast proof fn lemma_counts_none(count: Count, pairs: Seq<(&ReplicaId, &FastAck)>)
    requires
        lists(count.acked, pairs),
    ensures
        #[trigger] counts(count, pairs, 0, 0),
{
    assert(agreeing_among(count, pairs, 0) =~= Set::empty());
    lemma_counts_all(count, pairs);
}

pub proof fn lemma_counts_next(
    count: Count,
    pairs: Seq<(&ReplicaId, &FastAck)>,
    read: int,
    agreeing: int,
)
    requires
        0 <= read < pairs.len(),
        counts(count, pairs, read, agreeing),
    ensures
        counts(
            count,
            pairs,
            read + 1,
            agreeing + if agrees(*pairs[read].1, count.proposal->0) {
                1int
            } else {
                0
            },
        ),
{
    let now = agreeing_among(count, pairs, read);
    let next = agreeing_among(count, pairs, read + 1);
    let voter = *pairs[read].0;
    assert(!now.contains(voter)) by {
        if now.contains(voter) {
            let i = choose|i: int| 0 <= i < read && *#[trigger] pairs[i].0 == voter;
            assert(pairs[i] == pairs[read]);
        }
    }
    if agrees(*pairs[read].1, count.proposal->0) {
        assert(next =~= now.insert(voter));
    } else {
        assert(next =~= now);
    }
    lemma_counts_all(count, pairs);
}

impl View for VoteSet {
    type V = Count;

    open(in crate::vote) spec fn view(&self) -> Count {
        Count {
            policy: self.config@,
            command: self.command,
            proposal: self.leader,
            acked: self.fast@,
            adopted: self.slow@,
            admission: self.admission,
        }
    }
}

impl VoteSet {
    /// What `new` establishes and `add` keeps.
    pub open(in crate::vote) spec fn inv(self) -> bool {
        btree_map_inv(&self.fast) && btree_set_inv(&self.slow) && self@.valid()
    }

    pub proof fn lemma_valid(self)
        requires
            self.inv(),
        ensures
            self@.valid(),
    {
    }
}

} // verus!
