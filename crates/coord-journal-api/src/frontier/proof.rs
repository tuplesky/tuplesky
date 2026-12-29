//! That `C <= M <= J` holds of every stream, and that none of the three goes
//! back (task-d138; design Section 17.16.4).
#![allow(missing_docs)]

pub use coord_types::ids::proof::local_journal_seq;
use vstd::prelude::*;

use super::*;

coord_types::verus_serde!(Frontiers, Serialize);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    local_journal_seq::lemma_ordered,
    LocalJournalSeq::lemma_number,
}

#[verifier::external_type_specification]
pub struct ExFrontierError(FrontierError);

/// The numbers of the three frontiers.
pub struct Marks {
    pub durable: u64,
    pub materialized: u64,
    pub checkpoint: u64,
}

impl Marks {
    pub open spec fn none() -> Marks {
        Marks { durable: 0, materialized: 0, checkpoint: 0 }
    }

    /// `C <= M <= J`.
    pub open spec fn in_order(self) -> bool {
        self.checkpoint <= self.materialized <= self.durable
    }

    /// None of the three goes back.
    pub open spec fn stands(self, now: Marks) -> bool {
        &&& self.durable <= now.durable
        &&& self.materialized <= now.materialized
        &&& self.checkpoint <= now.checkpoint
    }
}

impl Frontiers {
    #[verifier::type_invariant]
    pub open(in crate::frontier) spec fn in_order(self) -> bool {
        self@.in_order()
    }
}

impl View for Frontiers {
    type V = Marks;

    open(in crate::frontier) spec fn view(&self) -> Marks {
        Marks {
            durable: self.durable@,
            materialized: self.materialized@,
            checkpoint: self.checkpoint@,
        }
    }
}

/// Every stream's frontiers are in order: what a checkpoint lets the journal
/// drop has been materialized, and what is materialized is durable.
pub proof fn theorem_in_order(tracked frontiers: &Frontiers)
    ensures
        frontiers@.in_order(),
{
    use_type_invariant(frontiers);
}

/// One step of [`Frontiers`]: a function that moves one of the three.
pub open spec fn moves(was: Marks, now: Marks) -> bool {
    &&& now.in_order()
    &&& {
        ||| now == (Marks { durable: now.durable, ..was }) && was.durable < now.durable
        ||| now == (Marks { materialized: now.materialized, ..was }) && was.materialized
            < now.materialized
        ||| now == (Marks { checkpoint: now.checkpoint, ..was }) && was.checkpoint <= now.checkpoint
    }
}

/// Over any run of them, no frontier goes back.
pub proof fn theorem_none_goes_back(run: Seq<Marks>)
    requires
        run.len() > 0,
        forall|i: int| 0 <= i < run.len() - 1 ==> moves(#[trigger] run[i], run[i + 1]),
    ensures
        run[0].stands(run.last()),
    decreases run.len(),
{
    if run.len() > 1 {
        let before = run.drop_last();
        assert forall|i: int| 0 <= i < before.len() - 1 implies moves(
            #[trigger] before[i],
            before[i + 1],
        ) by {
            assert(moves(run[i], run[i + 1]));
        }
        theorem_none_goes_back(before);
        assert(moves(run[run.len() - 2], run[run.len() - 2 + 1]));
    }
}

} // verus!
