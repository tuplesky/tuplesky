//! What a replica publishes again is what it published (task-d138).
#![allow(missing_docs)]

use vstd::prelude::*;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_core::effect::proof::barrier_id::lemma_ordered,
}

#[verifier::external_type_specification]
pub struct ExReplayRefusal(ReplayRefusal);

#[verifier::external_type_specification]
pub(crate) struct ExRetainedEvidence(RetainedEvidence);

/// `evidence` is of `ballot`, and its batch is durable and did not fail.
pub(crate) open spec fn may_repeat(
    evidence: RetainedEvidence,
    outbox: &Outbox,
    ballot: Ballot,
) -> bool {
    &&& evidence.ballot == ballot
    &&& outbox.seen().contains(evidence.barrier)
    &&& !outbox.failures().contains_key(evidence.barrier)
}

/// `send` is `evidence` to `frontend`: the same bytes, held to the same.
pub(crate) open spec fn repeats(
    send: PendingSend,
    evidence: RetainedEvidence,
    frontend: PeerId,
) -> bool {
    &&& send.context == evidence.context
    &&& send.requires@ == evidence.requires@
    &&& send.frame@ == evidence.frame@
    &&& send.to == frontend
}

/// What of `kept` may be repeated, in order.
pub(crate) open spec fn repeatable(
    kept: Seq<RetainedEvidence>,
    outbox: &Outbox,
    ballot: Ballot,
) -> Seq<RetainedEvidence> {
    kept.filter(|evidence: RetainedEvidence| may_repeat(evidence, outbox, ballot))
}

/// `sends` is each of `evidence` again, in order, and nothing else.
pub(crate) open spec fn repeat_all(
    sends: Seq<PendingSend>,
    evidence: Seq<RetainedEvidence>,
    frontend: PeerId,
) -> bool {
    &&& sends.len() == evidence.len()
    &&& forall|i: int| 0 <= i < sends.len() ==> repeats(#[trigger] sends[i], evidence[i], frontend)
}

/// Why `evidence`, which may not be repeated, is refused.
pub(crate) open spec fn refusal(
    evidence: RetainedEvidence,
    outbox: &Outbox,
    ballot: Ballot,
) -> ReplayRefusal {
    if evidence.ballot != ballot {
        ReplayRefusal::BallotMoved
    } else if outbox.failures().contains_key(evidence.barrier) {
        ReplayRefusal::BatchFailed
    } else {
        ReplayRefusal::NotYetDurable
    }
}

pub(crate) proof fn lemma_repeatable_next(
    kept: Seq<RetainedEvidence>,
    at: int,
    outbox: &Outbox,
    ballot: Ballot,
)
    requires
        0 <= at < kept.len(),
    ensures
        repeatable(kept.take(at + 1), outbox, ballot) == if may_repeat(kept[at], outbox, ballot) {
            repeatable(kept.take(at), outbox, ballot).push(kept[at])
        } else {
            repeatable(kept.take(at), outbox, ballot)
        },
{
    reveal(Seq::filter);
    assert(kept.take(at + 1).drop_last() =~= kept.take(at));
    assert(kept.take(at + 1).last() == kept[at]);
}

pub(crate) proof fn lemma_kept(kept: Seq<RetainedEvidence>, evidence: RetainedEvidence)
    ensures
        ({
            let all = kept.push(evidence);
            &&& all.contains(evidence)
            &&& forall|e: RetainedEvidence| #[trigger]
                all.contains(e) ==> e == evidence || kept.contains(e)
            &&& kept.len() > 0 ==> {
                &&& all.remove(0).contains(evidence)
                &&& forall|e: RetainedEvidence| #[trigger]
                    all.remove(0).contains(e) ==> e == evidence || kept.contains(e)
            }
        }),
{
    let all = kept.push(evidence);
    assert(all[kept.len() as int] == evidence);
    if kept.len() > 0 {
        assert(all.remove(0)[kept.len() - 1] == evidence);
    }
}

} // verus!
