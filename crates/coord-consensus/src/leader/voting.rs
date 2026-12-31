//! What a leader's own vote rests on: whom it sends a proposal to before its
//! batch is durable, and that it commits nothing over one that isn't (design
//! Sections 4.3 and 4.8; task-d89, task-d98).
use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use coord_core::effect::BarrierId;
use coord_types::CommandId;
use coord_types::ids::ReplicaId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::proposals::Proposals;
use crate::commands::CommandTable;
use crate::index::CommandMap;
use crate::learner::Learner;
use crate::quorum::BallotConfiguration;
use crate::vote::VoteSet;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {machine_laws, crate::quorum::proof::laws};

} // verus!
/// The followers a proposal of this leadership may go to before its batch is
/// durable, if any.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(super) struct Early<'a> {
    /// Early proposals are on, and a proposal batch of this leadership is
    /// durable.
    pub(super) ready: bool,
    /// The followers known to hold the activation, or every one.
    pub(super) holders: Option<&'a BTreeSet<ReplicaId>>,
}

/// Whether the leader's proposal may go to `voter` before its batch
/// is durable (design Sections 4.3 and 4.8).
///
/// Only to a follower that cannot make a fast quorum from it: the
/// proposal is the leader's fast vote, and a follower counts it with
/// its own fast acknowledgement, if it is in the fast set, and nothing
/// else, since acknowledgements reach only the leader and the frontend
/// (task-d74). Where those two make a fast quorum -- the fast-set
/// follower at three voters under C2 -- an early proposal would let
/// that follower commit over a vote this leader may yet lose, so it
/// waits for the batch, as every copy did before. That is every
/// follower at five voters under C2, and every one under C1.
///
/// And only once a proposal batch of this leadership is durable (see
/// `Leader::early_ready`).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires early.inv(),
    ensures r == goes_early(quorum@, early, *voter),
))]
fn sends_early_to(quorum: &BallotConfiguration, early: Early<'_>, voter: &ReplicaId) -> bool {
    let holds = match early.holders {
        Some(holders) => holders.contains(voter),
        None => true,
    };
    let own = if quorum.fast_eligible(voter) { 1 } else { 0 };
    early.ready && holds && *voter != quorum.leader() && 1 + own < quorum.fast_size()
}

/// Each other voter a proposal on `barrier` goes to, with what its
/// send waits on: nothing when it may leave early, the batch
/// otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        early.inv(),
        btree_set_inv(voters),
    ensures
        sends_to(quorum@, voters@, early, barrier, r@),
))]
pub(super) fn proposal_sends(
    quorum: &BallotConfiguration,
    voters: &BTreeSet<ReplicaId>,
    early: Early<'_>,
    barrier: BarrierId,
) -> Vec<(ReplicaId, Vec<BarrierId>)> {
    let mut sends: Vec<(ReplicaId, Vec<BarrierId>)> = Vec::new();
    let me = quorum.leader();
    let listed = voters.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(receivers(sends@) =~= others(all.unref().take(0), quorum@.ballot.leader));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            me == quorum@.ballot.leader,
            early.inv(),
            all.no_duplicates(),
            all.unref().to_set() == voters@,
            receivers(sends@) == others(all.unref().take(iter.index()), me),
            forall|i: int| 0 <= i < sends@.len()
                ==> waits_on(quorum@, early, barrier, #[trigger] sends@[i]),
    ))]
    for voter in listed {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = sends@;
        }
        if *voter != me {
            let waits = if sends_early_to(quorum, early, voter) {
                Vec::new()
            } else {
                alloc::vec![barrier]
            };
            sends.push((*voter, waits));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if *voter != me {
                assert(sends@.drop_last() =~= before);
                assert(sends@.last().1@ =~= if goes_early(quorum@, early, *voter) {
                    Seq::empty()
                } else {
                    seq![barrier]
                });
                assert forall|i: int| 0 <= i < sends@.len() implies waits_on(
                    quorum@, early, barrier, #[trigger] sends@[i]) by {
                    if i < before.len() {
                        assert(sends@[i] == before[i]);
                    }
                }
            }
            assert(all.unref()[iter.index()] == *voter);
            lemma_one_more_receiver(all.unref(), iter.index(), me, before, sends@);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_sends_to_all(all, voters@, me, sends@);
    }
    sends
}

/// Commit what the votes counted here have learned, and return it.
///
/// A fresh proposal is ACCEPT here as soon as it is proposed when
/// its guard passes (task-d89), but the leader's fast vote is the
/// proposal itself: a follower that saw the submission first can
/// acknowledge before the proposal batch is durable, and a fast
/// quorum counted over a volatile proposal is one a restarted
/// leader's report would deny. So nothing this leader proposed is
/// committed until its batch is durable, as it was when the
/// acceptance waited for that batch. The same holds for the
/// adoptions an early proposal brings back before the batch is
/// durable (task-d98): they are counted, and nothing is committed
/// over them until the batch is.
///
/// It looks at the commands of `among`, or at every accepted one
/// ([`Learner::commit_learned_where`]).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(learner).inv(),
        old(table).inv(),
        crate::learner::proof::are_sets(votes@),
    ensures
        final(learner).inv(),
        final(table).inv(),
        commits_all(old(table)@, final(table)@, r@),
        final(learner)@ == (Learning { fast: final(learner)@.fast, ..old(learner)@ }),
        notes_fast(old(learner)@, votes@, r@, final(learner)@.fast),
        forall|i: int| 0 <= i < r@.len()
            ==> stands(proposals@, #[trigger] r@[i])
                && learned_as(old(learner)@.mode, votes@, r@[i]) is Some,
        forall|c: CommandId| #[trigger] final(table)@.committable(c) && stands(proposals@, c)
            && looked_at(among, c) ==> learned_as(old(learner)@.mode, votes@, c) is None,
))]
pub(super) fn learn(
    learner: &mut Learner,
    table: &mut CommandTable,
    votes: &CommandMap<VoteSet>,
    proposals: &Proposals,
    among: Option<&[CommandId]>,
) -> Vec<CommandId> {
    learner.commit_learned_where(
        table,
        votes,
        #[cfg_attr(verus_keep_ghost, verus_spec(r: bool => ensures r == stands(proposals@, *c)))]
        |c: &CommandId| match proposals.get(c) {
            Some(proposal) => proposal.durable,
            None => true,
        },
        among,
    )
}
