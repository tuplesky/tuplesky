//! What one voter's stance ledger does in a sealed membership handoff
//! (task-54; design Sections 4.8, 10.3.2, 23 G5), its recovery included.
//!
//! That a seal and a cancellation never both certify, that there is one
//! terminal state, and where a replacement coordinator resumes are proved
//! for every run (`proofs/README.md`, "What is proved of handoffs");
//! `proofs/retired.toml` lists the tests that checked them here. The whole
//! transition over its durable rows is `coord-checkpoint`'s
//! `tests/handoff.rs`.

use coord_consensus::handoff::{
    HandoffError, Stance, StanceError, StanceLedger, StanceRecord, Transition, seal, stances_of,
};
use coord_consensus::quorum::EpochVoters;
use coord_types::identity::Digest32;
use coord_types::ids::{ConfigurationEpoch, ReplicaId};

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn epoch(n: u64) -> ConfigurationEpoch {
    ConfigurationEpoch::new(n).unwrap()
}

const OLD: u64 = 4;
const NEW: u64 = 5;

/// The old voters: replicas 0, 1, 2.
fn old_voters() -> EpochVoters {
    EpochVoters::new(epoch(OLD), (0..3).map(r).collect()).unwrap()
}

fn transition(subject: u8) -> Transition {
    Transition {
        from: epoch(OLD),
        to: epoch(NEW),
        subject: Digest32([subject; 32]),
    }
}

/// The transition under test, and a competing one an operator started
/// instead.
const THIS: u8 = 0xa1;
const OTHER: u8 = 0xb2;

fn root(n: u8) -> Digest32 {
    Digest32([n; 32])
}

/// A sealed voter is not available for another transition, and a stale
/// attempt is a different transition rather than an older version of
/// this one.
#[test]
fn a_sealed_voter_finishes_the_transition_it_sealed() {
    let old = old_voters();
    let mut ledger = StanceLedger::new(r(0), epoch(OLD));
    ledger
        .record(&old, transition(THIS), Stance::Sealed)
        .unwrap();
    assert_eq!(
        ledger.record(&old, transition(OTHER), Stance::Sealed),
        Err(StanceError::Sealed {
            held: transition(THIS)
        })
    );
    assert!(ledger.fenced());

    // A cancelled transition releases the domain: another one may
    // start. The cancellation is kept, so a late seal for it is still a
    // reversal and a repeated refusal is still the same refusal.
    let mut released = StanceLedger::new(r(1), epoch(OLD));
    released
        .record(&old, transition(THIS), Stance::Cancelled)
        .unwrap();
    released
        .record(&old, transition(OTHER), Stance::Sealed)
        .expect("a cancelled transition frees the domain");
    assert!(released.fenced());
    assert_eq!(released.cancelled(), &[transition(THIS)].into());
    assert_eq!(
        released.record(&old, transition(THIS), Stance::Cancelled),
        Ok(StanceRecord {
            voter: r(1),
            transition: transition(THIS),
            stance: Stance::Cancelled,
        })
    );
    assert_eq!(
        released.record(&old, transition(THIS), Stance::Sealed),
        Err(StanceError::Reversal {
            held: Stance::Cancelled
        })
    );
    assert_eq!(
        stances_of(std::slice::from_ref(&released)),
        vec![
            StanceRecord {
                voter: r(1),
                transition: transition(THIS),
                stance: Stance::Cancelled,
            },
            StanceRecord {
                voter: r(1),
                transition: transition(OTHER),
                stance: Stance::Sealed,
            },
        ]
    );
    // The row survives recovery with its tombstones and its report.
    let report = released
        .report_terminal(transition(OTHER), root(0x77))
        .unwrap();
    let recovered = StanceLedger::recovered(
        r(1),
        epoch(OLD),
        released.held(),
        released.cancelled().clone(),
        released.terminal(),
    );
    assert_eq!(recovered, released);
    assert_eq!(recovered.terminal(), Some(report));

    // Evidence about another transition is not evidence about this one.
    let stray = [StanceRecord {
        voter: r(0),
        transition: transition(OTHER),
        stance: Stance::Sealed,
    }];
    assert_eq!(
        seal(&old, transition(THIS), &stray),
        Err(HandoffError::WrongTransition)
    );

    // And an observer seals nothing.
    let mut observer = StanceLedger::new(r(9), epoch(OLD));
    assert_eq!(
        observer.record(&old, transition(THIS), Stance::Sealed),
        Err(StanceError::NotAVoter)
    );
    assert_eq!(
        seal(
            &old,
            transition(THIS),
            &[StanceRecord {
                voter: r(9),
                transition: transition(THIS),
                stance: Stance::Sealed
            }]
        ),
        Err(HandoffError::NotAVoter { replica: r(9) })
    );
}
