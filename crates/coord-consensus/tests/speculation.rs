//! What left the replica is what a command's execution is compared with.

use coord_consensus::{ReleaseGate, Speculation, TentativeOutcome};
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition, ReplicaId};

fn outcome(command: CommandId, result: u8) -> TentativeOutcome {
    TentativeOutcome {
        command,
        position: ExecutionPosition::new(1).unwrap(),
        revision: None,
        result_digest: Digest32([result; 32]),
        response: vec![result],
        prefix: Vec::new(),
    }
}

/// #435 review: an outcome recorded after the release took the released
/// one's place, so a result that differed from it reconciled.
#[test]
fn a_released_outcome_is_not_replaced() {
    let epoch = ConfigurationEpoch::new(1).unwrap();
    let c = CommandId(Digest32([7; 32]));
    let mut speculation = Speculation::new();
    speculation.record(outcome(c, 1));
    // Not released yet: the newer outcome is the one kept.
    speculation.record(outcome(c, 2));
    let gate = ReleaseGate {
        epoch,
        ballot: Ballot {
            epoch,
            number: 1,
            leader: ReplicaId([1; 16]),
        },
        committed: &|_| true,
        fast: &|_| false,
    };
    let released = gate.release(&mut speculation, [c, c]).unwrap();
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].response(), [2]);

    speculation.record(outcome(c, 3));
    assert_eq!(speculation.outcome(&c), Some(&outcome(c, 2)));
    let position = ExecutionPosition::new(1).unwrap();
    let mismatch = speculation
        .clone()
        .reconcile(c, position, Digest32([3; 32]))
        .unwrap_err();
    assert_eq!(mismatch.tentative, (position, Digest32([2; 32])));
    assert_eq!(
        speculation.reconcile(c, position, Digest32([2; 32])),
        Ok(())
    );
}
