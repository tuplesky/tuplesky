//! What a sealed result says of itself (task-d138): each value of
//! [`EstablishedResult`] was sealed by `establish` or `restore`, so its ballot
//! is of its epoch and its position is not zero, and what it says is what the
//! evidence said.
#![allow(missing_docs)]

use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_set_inv;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;

coord_types::verus_serde!(EstablishedResult, Serialize);
coord_types::verus_serde!(ReleasedResult);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    ExecutionPosition::lemma_number,
}

#[verifier::external_type_specification]
pub struct ExEstablishmentEvidence(EstablishmentEvidence);

#[verifier::external_type_specification]
pub struct ExEstablishError(EstablishError);

#[verifier::external_type_specification]
pub struct ExEstablishedRecord(EstablishedRecord);

impl View for EstablishedResult {
    type V = EstablishedRecord;

    open(in crate::capability) spec fn view(&self) -> EstablishedRecord {
        EstablishedRecord {
            command: self.command,
            epoch: self.epoch,
            ballot: self.ballot,
            position: self.position,
            result_digest: self.result_digest,
            revision: self.revision,
            fast_path: self.fast_path,
        }
    }
}

impl EstablishedResult {
    #[verifier::type_invariant]
    pub open spec fn inv(self) -> bool {
        sealed(self@)
    }
}

/// What every sealed record keeps, whichever constructor made it.
pub open spec fn sealed(record: EstablishedRecord) -> bool {
    record.ballot.epoch == record.epoch && record.position@ != 0
}

/// Why a record cannot be sealed, if it cannot.
pub open spec fn refusal(record: EstablishedRecord) -> Option<EstablishError> {
    if record.ballot.epoch != record.epoch {
        Some(EstablishError::EpochMismatch)
    } else if record.position@ == 0 {
        Some(EstablishError::ZeroPosition)
    } else {
        None
    }
}

/// What the evidence says, but for the closure.
pub open spec fn claimed(evidence: EstablishmentEvidence) -> EstablishedRecord {
    EstablishedRecord {
        command: evidence.command,
        epoch: evidence.epoch,
        ballot: evidence.ballot,
        position: evidence.position,
        result_digest: evidence.result_digest,
        revision: evidence.revision,
        fast_path: evidence.fast_path,
    }
}

/// A closure of `command` lists neither it nor another command twice.
pub open spec fn closes(command: CommandId, predecessors: Seq<CommandId>) -> bool {
    !predecessors.contains(command) && predecessors.no_duplicates()
}

/// One more predecessor keeps the closure if it is neither the command nor
/// one before it, and otherwise the whole list is no closure.
pub proof fn next_predecessor(command: CommandId, all: Seq<CommandId>, index: int)
    requires
        0 <= index < all.len(),
        closes(command, all.take(index)),
    ensures
        closes(command, all.take(index + 1)) <==> all[index] != command && !all.take(
            index,
        ).contains(all[index]),
        !closes(command, all.take(index + 1)) ==> !closes(command, all),
        forall|p: CommandId| #[trigger]
            all.take(index + 1).contains(p) <==> all.take(index).contains(p) || p == all[index],
{
    let before = all.take(index);
    let after = all.take(index + 1);
    assert(after =~= before.push(all[index]));
    assert(after[index] == all[index]);
    assert forall|p: CommandId| #[trigger] after.contains(p) implies all.contains(p) by {
        let at = choose|at: int| 0 <= at < after.len() && after[at] == p;
        assert(all[at] == p);
    }
    assert forall|p: CommandId| before.contains(p) implies #[trigger] after.contains(p) by {
        let at = choose|at: int| 0 <= at < before.len() && before[at] == p;
        assert(after[at] == p);
    }
    if before.contains(all[index]) {
        let at = choose|at: int| 0 <= at < before.len() && before[at] == all[index];
        assert(after[at] == after[index] && all[at] == all[index]);
    }
}

/// A released result with its fields named.
pub struct Release {
    pub established: EstablishedResult,
    pub response: Seq<u8>,
    pub speculative: bool,
    pub admission: Option<Digest32>,
}

impl View for ReleasedResult {
    type V = Release;

    open(in crate::capability) spec fn view(&self) -> Release {
        Release {
            established: self.established,
            response: self.response@,
            speculative: self.speculative,
            admission: self.admission,
        }
    }
}

} // verus!
