//! That each sequence of a stream is occupied once, whatever an append came
//! to (task-d138; design Sections 17.3.2, 17.16.2).
#![allow(missing_docs)]

use coord_core::effect::proof::barrier_id;
pub use coord_types::ids::proof::local_journal_seq;
use vstd::prelude::*;
pub use vstd::std_specs::nonzero::axiom_nonzero_is_not_zero;

use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    barrier_id::lemma_ordered,
    local_journal_seq::lemma_ordered,
    LocalJournalSeq::lemma_number,
}

#[verifier::external_type_specification]
pub struct ExPendingBatch(PendingBatch);

#[verifier::external_type_specification]
pub struct ExHeadState(HeadState);

#[verifier::external_type_specification]
pub struct ExReconciled(Reconciled);

#[verifier::external_type_specification]
pub struct ExHeadError(HeadError);

/// The last durable sequence of a stream, and the batch after it.
pub struct Head {
    pub stream: StorageStreamId,
    pub durable: u64,
    pub state: HeadState,
}

impl Head {
    /// The batch submitted and not settled.
    pub open spec fn batch(self) -> Option<PendingBatch> {
        match self.state {
            HeadState::Idle => None,
            HeadState::Pending(batch) => Some(batch),
            HeadState::Uncertain(batch) => Some(batch),
        }
    }

    /// A completion of `barrier` is awaited.
    pub open spec fn awaits(self, barrier: BarrierId) -> bool {
        self.state matches HeadState::Pending(batch) && batch.barrier == barrier
    }

    /// The batch starts right after the durable head.
    pub open spec fn follows(self) -> bool {
        self.batch() matches Some(batch) ==> self.durable + 1 == batch.first@ && batch.first@
            <= batch.last@
    }
}

impl StreamHead {
    #[verifier::type_invariant]
    pub open(in crate::head) spec fn follows(self) -> bool {
        self@.follows()
    }
}

impl View for StreamHead {
    type V = Head;

    open(in crate::head) spec fn view(&self) -> Head {
        Head { stream: self.stream, durable: self.durable@, state: self.state }
    }
}

/// One step of a [`StreamHead`].
pub open spec fn moves(was: Head, now: Head) -> bool {
    &&& now.stream == was.stream
    &&& now.follows()
    &&& match was.state {
        HeadState::Idle => now.durable == was.durable,
        HeadState::Pending(batch) => {
            ||| now == (Head { durable: batch.last@, state: HeadState::Idle, ..was })
            ||| now == (Head { state: HeadState::Idle, ..was })
            ||| now == (Head { state: HeadState::Uncertain(batch), ..was })
        },
        HeadState::Uncertain(batch) => {
            ||| now == (Head { durable: batch.last@, state: HeadState::Idle, ..was })
            ||| now == (Head { state: HeadState::Idle, ..was })
        },
    }
}

/// Step `i` of a run.
pub open spec fn moved(run: Seq<Head>, i: int) -> bool {
    moves(run[i], run[i + 1])
}

/// Over any run, the head never goes back, and whatever is reserved is after
/// all that was durable by then: a sequence that a durable record took is never
/// given to another.
pub proof fn theorem_durable_is_not_reserved_again(run: Seq<Head>)
    requires
        run.len() > 0,
        run[0].follows(),
        forall|i: int| 0 <= i < run.len() - 1 ==> #[trigger] moved(run, i),
    ensures
        forall|i: int, j: int|
            0 <= i <= j < run.len() ==> {
                &&& (#[trigger] run[i]).durable <= (#[trigger] run[j]).durable
                &&& run[j].batch() matches Some(batch) ==> batch.first@ > run[i].durable
            },
{
    assert forall|i: int, j: int| 0 <= i <= j < run.len() implies {
        &&& (#[trigger] run[i]).durable <= (#[trigger] run[j]).durable
        &&& run[j].batch() matches Some(batch) ==> batch.first@ > run[i].durable
    } by {
        lemma_between(run, i, j);
    }
}

proof fn lemma_between(run: Seq<Head>, i: int, j: int)
    requires
        0 <= i <= j < run.len(),
        run[0].follows(),
        forall|k: int| 0 <= k < run.len() - 1 ==> #[trigger] moved(run, k),
    ensures
        run[j].follows(),
        run[i].durable <= run[j].durable,
        run[j].batch() matches Some(batch) ==> batch.first@ > run[i].durable,
    decreases j,
{
    if j > 0 {
        assert(moved(run, j - 1));
        if i < j {
            lemma_between(run, i, j - 1);
        } else {
            lemma_between(run, j - 1, j - 1);
        }
    }
}

} // verus!
