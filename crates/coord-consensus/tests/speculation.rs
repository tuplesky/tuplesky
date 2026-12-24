//! What left the replica is what a command's execution is compared with.

use coord_consensus::{Speculation, TentativeOutcome, release_prefix};
use coord_core::EstablishError;
use coord_core::capability::ReleasedResult;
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

fn release(
    speculation: &mut Speculation,
    ballot: Ballot,
    proposals: &[CommandId],
) -> Result<Vec<ReleasedResult>, EstablishError> {
    release_prefix(
        speculation,
        (ballot.epoch, ballot),
        proposals.iter().copied(),
        |_| true,
        |_| false,
    )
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
    let ballot = Ballot {
        epoch,
        number: 1,
        leader: ReplicaId([1; 16]),
    };
    let released = release(&mut speculation, ballot, &[c, c]).unwrap();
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

/// #435 review: a walk that failed at its second result dropped the first
/// one and left it marked, so it was never released.
#[test]
fn a_failed_release_marks_nothing() {
    let epoch = ConfigurationEpoch::new(1).unwrap();
    let [first, a, b] = [1, 2, 3].map(|n| CommandId(Digest32([n; 32])));
    let ballot = Ballot {
        epoch,
        number: 1,
        leader: ReplicaId([1; 16]),
    };
    let mut speculation = Speculation::new();
    speculation.record(outcome(first, 1));
    assert_eq!(
        release(&mut speculation, ballot, &[first]).unwrap().len(),
        1
    );

    speculation.record(outcome(a, 2));
    speculation.record(TentativeOutcome {
        prefix: vec![b],
        ..outcome(b, 3)
    });
    assert_eq!(
        release(&mut speculation, ballot, &[first, a, b]),
        Err(EstablishError::InconsistentClosure)
    );
    assert_eq!(
        [first, a, b].map(|c| speculation.released(&c)),
        [true, false, false],
        "only the mark of the earlier call is left"
    );

    speculation.record(outcome(b, 3));
    let released = release(&mut speculation, ballot, &[first, a, b]).unwrap();
    let commands: Vec<_> = released.iter().map(|r| r.established().command()).collect();
    assert_eq!(commands, [a, b]);
    assert!(released.iter().all(|r| r.speculative()));
}
