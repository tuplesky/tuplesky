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

/// `send` is one of `kept` again, and one that may be.
pub(crate) open spec fn of_kept(
    send: PendingSend,
    kept: Seq<RetainedEvidence>,
    outbox: &Outbox,
    ballot: Ballot,
    frontend: PeerId,
) -> bool {
    exists|k: int|
        0 <= k < kept.len() && may_repeat(#[trigger] kept[k], outbox, ballot) && repeats(
            send,
            kept[k],
            frontend,
        )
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
