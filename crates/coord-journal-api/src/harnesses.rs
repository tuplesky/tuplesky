//! Kani harnesses of the crate's panic sites (task-d136). Run by
//! `scripts/ci/check_kani.py`.

use coord_types::ids::{ClusterId, DomainId, ReplicaId, ReplicaIncarnation};

use crate::engine::ReadBudget;
use crate::record::{RecordExpectation, RecordOrigin};
use crate::stream::StorageStreamId;

/// `ReadBudget::new`'s two `expect`s: a budget of any numbers.
#[kani::proof]
fn a_read_budget_is_never_zero() {
    let (records, bytes): (u32, u32) = (kani::any(), kani::any());
    let budget = ReadBudget::new(records, bytes);
    assert!(budget.max_records.get() == records.max(1));
    assert!(budget.max_bytes.get() == bytes.max(1));
}

/// `RecordExpectation::genesis`'s `panic!`: every stream has a first
/// sequence.
#[kani::proof]
fn a_stream_has_a_first_sequence() {
    let incarnation = ReplicaIncarnation::new(kani::any());
    kani::assume(incarnation.is_ok());
    let Ok(incarnation) = incarnation else {
        return;
    };
    let genesis = RecordExpectation::genesis(RecordOrigin {
        cluster: ClusterId(kani::any()),
        domain: DomainId(kani::any()),
        replica: ReplicaId(kani::any()),
        incarnation,
        stream: StorageStreamId::FIRST,
    });
    assert!(genesis.seq.get() == 1);
}
