//! What a leader's own vote rests on (task-d139; design Sections 4.3 and 4.8).
#![allow(missing_docs)]

use coord_core::effect::BarrierId;
use coord_types::CommandId;
use coord_types::ids::ReplicaId;
use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_set_inv;
pub use vstd::std_specs::iter::IteratorSpec;

pub use super::super::proposals::proof::{Proposed, machine_laws};
use super::*;
pub use crate::commands::proof::{Table, commits_all};
pub use crate::learner::proof::{Learning, learned_as, looked_at, notes_fast};
use crate::quorum::proof::{Policy, majority_of};
use crate::recovery::proof::lemma_push_contains;
use crate::vote::proof::Count;

verus! {

broadcast use {machine_laws, crate::quorum::proof::laws};

impl Early<'_> {
    pub(in crate::leader) open spec fn inv(self) -> bool {
        match self.holders {
            Some(holders) => btree_set_inv(holders),
            None => true,
        }
    }
}

/// The proposal may go to `voter` before its batch is durable: that is on, and
/// the leader and `voter` make no fast quorum.
pub(in crate::leader) open spec fn goes_early(
    policy: Policy,
    early: Early,
    voter: ReplicaId,
) -> bool {
    &&& early.ready
    &&& match early.holders {
        Some(holders) => holders@.contains(voter),
        None => true,
    }
    &&& voter != policy.ballot.leader
    &&& policy.fast_size() > if policy.eligible().contains(voter) {
        2int
    } else {
        1int
    }
}

/// What a send waits on: the batch, unless it may go early.
pub(in crate::leader) open spec fn waits_on(
    policy: Policy,
    early: Early,
    barrier: BarrierId,
    send: (ReplicaId, Vec<BarrierId>),
) -> bool {
    send.1@ == if goes_early(policy, early, send.0) {
        Seq::empty()
    } else {
        seq![barrier]
    }
}

pub open spec fn receivers(sends: Seq<(ReplicaId, Vec<BarrierId>)>) -> Seq<ReplicaId> {
    sends.map_values(|send: (ReplicaId, Vec<BarrierId>)| send.0)
}

pub open spec fn others(voters: Seq<ReplicaId>, me: ReplicaId) -> Seq<ReplicaId>
    decreases voters.len(),
{
    if voters.len() == 0 {
        Seq::empty()
    } else if voters.last() == me {
        others(voters.drop_last(), me)
    } else {
        others(voters.drop_last(), me).push(voters.last())
    }
}

/// A proposal goes to every voter but the leader, once, and waits on its batch
/// unless it may go early.
pub(in crate::leader) open spec fn sends_to(
    policy: Policy,
    voters: Set<ReplicaId>,
    early: Early,
    barrier: BarrierId,
    sends: Seq<(ReplicaId, Vec<BarrierId>)>,
) -> bool {
    &&& receivers(sends).no_duplicates()
    &&& receivers(sends).to_set() == voters.remove(policy.ballot.leader)
    &&& forall|i: int|
        0 <= i < sends.len() ==> waits_on(policy, early, barrier, #[trigger] sends[i])
}

pub(in crate::leader::voting) proof fn lemma_one_more_receiver(
    voters: Seq<ReplicaId>,
    i: int,
    me: ReplicaId,
    before: Seq<(ReplicaId, Vec<BarrierId>)>,
    after: Seq<(ReplicaId, Vec<BarrierId>)>,
)
    requires
        0 <= i < voters.len(),
        receivers(before) == others(voters.take(i), me),
        voters[i] == me ==> after == before,
        voters[i] != me ==> after.len() == before.len() + 1 && after.drop_last() == before
            && after.last().0 == voters[i],
    ensures
        receivers(after) == others(voters.take(i + 1), me),
{
    assert(voters.take(i + 1).drop_last() =~= voters.take(i));
    if voters[i] != me {
        assert(receivers(after) =~= receivers(before).push(voters[i]));
    }
}

proof fn lemma_others(voters: Seq<ReplicaId>, me: ReplicaId)
    requires
        voters.no_duplicates(),
    ensures
        others(voters, me).no_duplicates(),
        forall|r: ReplicaId| #[trigger]
            others(voters, me).contains(r) <==> voters.contains(r) && r != me,
    decreases voters.len(),
{
    if voters.len() > 0 {
        let rest = voters.drop_last();
        lemma_others(rest, me);
        lemma_push_contains(others(rest, me), voters.last());
        lemma_push_contains(rest, voters.last());
        assert(rest.push(voters.last()) =~= voters);
        assert(!rest.contains(voters.last()));
        let all = others(voters, me);
        assert forall|i: int, j: int|
            0 <= i < all.len() && 0 <= j < all.len() && i != j implies all[i] != all[j] by {
            assert(i < others(rest, me).len() ==> others(rest, me).contains(all[i]));
            assert(j < others(rest, me).len() ==> others(rest, me).contains(all[j]));
        }
    }
}

pub(in crate::leader::voting) proof fn lemma_sends_to_all(
    listed: Seq<&ReplicaId>,
    voters: Set<ReplicaId>,
    me: ReplicaId,
    sends: Seq<(ReplicaId, Vec<BarrierId>)>,
)
    requires
        listed.no_duplicates(),
        listed.unref().to_set() == voters,
        receivers(sends) == others(listed.unref().take(listed.len() as int), me),
    ensures
        receivers(sends).no_duplicates(),
        receivers(sends).to_set() == voters.remove(me),
{
    let all = listed.unref();
    assert(all.take(listed.len() as int) =~= all);
    assert forall|i: int, j: int| 0 <= i < all.len() && 0 <= j < all.len() && i != j implies all[i]
        != all[j] by {
        assert(*listed[i] == all[i] && *listed[j] == all[j]);
        assert(listed[i] != listed[j]);
    }
    lemma_others(all, me);
    assert(receivers(sends).to_set() =~= voters.remove(me)) by {
        assert forall|r: ReplicaId| #[trigger]
            receivers(sends).to_set().contains(r) <==> voters.remove(me).contains(r) by {
            assert(all.to_set().contains(r) <==> all.contains(r));
        }
    }
}

/// `c` was not proposed by this leadership, or its proposal is durable.
pub(in crate::leader) open spec fn stands(proposed: Proposed, c: CommandId) -> bool {
    proposed.held.contains_key(c) ==> proposed.held[c].durable
}

/// A follower that got the proposal before its batch was durable learns the
/// command from nothing it counts: it counts the proposal, its own fast
/// acknowledgement or its own adoption, and no other voter's, which only the
/// leader and the frontend are sent.
pub(in crate::leader) proof fn theorem_an_early_proposal_decides_nothing(
    count: Count,
    early: Early,
    voter: ReplicaId,
)
    requires
        count.valid(),
        goes_early(count.policy, early, voter),
        count.policy.voters.contains(voter),
        count.acked.dom().subset_of(set![voter]),
        count.adopted.subset_of(set![voter]),
    ensures
        count.learned() is None,
{
    let policy = count.policy;
    let one = set![voter];
    vstd::set_lib::lemma_len_subset(count.adopted, one);
    assert(policy.voters.contains(policy.ballot.leader));
    let two = one.insert(policy.ballot.leader);
    vstd::set_lib::lemma_len_subset(two, policy.voters);
    assert(majority_of(policy.voters) >= 2);
    let agreeing = count.agreeing();
    assert(agreeing.subset_of(one));
    vstd::set_lib::lemma_len_subset(agreeing, one);
    if !policy.eligible().contains(voter) {
        assert(agreeing =~= Set::empty()) by {
            assert forall|r: ReplicaId| !#[trigger] agreeing.contains(r) by {
                assert(agreeing.contains(r) ==> count.acked.contains_key(r));
            }
        }
    }
}

} // verus!
