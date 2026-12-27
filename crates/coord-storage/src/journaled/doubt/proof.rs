//! That an append in doubt is settled by what the journal holds, and only by
//! it (task-d140).
#![allow(missing_docs)]

use coord_journal_api::head::HeadState;
use coord_journal_api::head::proof::Head;
use vstd::prelude::*;

use super::*;

verus! {

/// `recovered` tells what became of the append in doubt at `head`.
pub open spec fn told_by(head: Head, recovered: LocalJournalSeq) -> bool {
    match head.state {
        HeadState::Uncertain(batch) => recovered == batch.last || recovered@ == head.durable,
        _ => false,
    }
}

/// What each barrier that waits for a record of `written` is told: once the
/// append landed, that the record is durable, and if it didn't, that it never
/// will be.
pub open spec fn tell(written: Seq<Written>, landed: bool) -> Seq<StorageEvent>
    decreases written.len(),
{
    if written.len() == 0 {
        Seq::empty()
    } else {
        let before = tell(written.drop_last(), landed);
        match written.last().0 {
            Some(barrier_id) => before.push(
                if landed {
                    StorageEvent::JournalDurable { barrier_id, journal_seq: written.last().1 }
                } else {
                    StorageEvent::Failed { barrier_id, error: StorageError::DefinitelyNotCommitted }
                },
            ),
            None => before,
        }
    }
}

pub open spec fn settled(
    before: Head,
    after: Head,
    recovered: LocalJournalSeq,
    written: Seq<Written>,
    landed: bool,
    events: Seq<StorageEvent>,
) -> bool {
    &&& after == (Head { durable: recovered@, state: HeadState::Idle, ..before })
    &&& match before.state {
        HeadState::Uncertain(batch) => if landed {
            recovered == batch.last
        } else {
            recovered@ == before.durable
        },
        _ => false,
    }
    &&& events == tell(written, landed)
}

/// Each barrier that waits for the append is told, and told the same: durable
/// if its last record is the journal's head, and otherwise lost.
pub proof fn theorem_every_barrier_is_told(written: Seq<Written>, landed: bool, i: int)
    requires
        0 <= i < written.len(),
        written[i].0 is Some,
    ensures
        exists|k: int|
            0 <= k < tell(written, landed).len() && (#[trigger] tell(written, landed)[k]) == tell(
                seq![written[i]],
                landed,
            )[0],
        tell(written, landed).len() <= written.len(),
    decreases written.len(),
{
    let before = tell(written.drop_last(), landed);
    assert(seq![written[i]].drop_last() =~= Seq::empty());
    assert(tell(seq![written[i]].drop_last(), landed) == Seq::<StorageEvent>::empty());
    if i == written.len() - 1 {
        assert(tell(written, landed)[before.len() as int] == tell(seq![written[i]], landed)[0]);
        if written.len() > 1 {
            lemma_no_more(written.drop_last(), landed);
        }
    } else {
        theorem_every_barrier_is_told(written.drop_last(), landed, i);
        let k = choose|k: int|
            0 <= k < before.len() && (#[trigger] before[k]) == tell(seq![written[i]], landed)[0];
        assert(tell(written, landed)[k] == before[k]);
    }
}

proof fn lemma_no_more(written: Seq<Written>, landed: bool)
    ensures
        tell(written, landed).len() <= written.len(),
    decreases written.len(),
{
    if written.len() > 0 {
        lemma_no_more(written.drop_last(), landed);
    }
}

} // verus!
