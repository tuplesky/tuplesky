//! The certified checkpoint floor (task-52; design Sections 5.3, 23 G5)
//! where a voter is gone for good.
//!
//! That two floors at one position are the same, that a majority read
//! finds every certified floor, and that a floor held is never lowered are
//! proved for every configuration (`proofs/README.md`, "What is proved of
//! floors"); `proofs/retired.toml` lists the tests that checked them here.

use std::collections::BTreeSet;

use coord_consensus::floor::{FloorCandidate, Readiness, ReadinessLedger, activate, discover};
use coord_consensus::quorum::EpochVoters;
use coord_types::identity::Digest32;
use coord_types::ids::{ConfigurationEpoch, ExecutionPosition, ReplicaId};

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(7).unwrap()
}

fn at(position: u64, subject: u8) -> FloorCandidate {
    FloorCandidate {
        epoch: epoch(),
        position: ExecutionPosition::new(position).unwrap(),
        subject: Digest32([subject; 32]),
    }
}

fn voters(n: u8) -> EpochVoters {
    EpochVoters::new(epoch(), (0..n).map(r).collect()).unwrap()
}

const HIGH: u64 = 9;

/// Every subset of `items`, as index sets.
fn subsets<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    let mut out: Vec<Vec<T>> = vec![Vec::new()];
    for item in items {
        let mut next = out.clone();
        for subset in &mut next {
            subset.push(item.clone());
        }
        out.extend(next);
    }
    out
}

/// Every majority of `n` voters.
fn majorities(n: u8) -> Vec<BTreeSet<ReplicaId>> {
    let all: Vec<ReplicaId> = (0..n).map(r).collect();
    let need = all.len() / 2 + 1;
    subsets(&all)
        .into_iter()
        .filter(|s| s.len() >= need)
        .map(|s| s.into_iter().collect())
        .collect()
}

/// A permanently absent voter no longer stops forgetting.
///
/// This is the availability the whole task buys, and it is worth a test
/// of its own because it is the one thing task-51's all-voter rule
/// cannot do: with one of three voters gone for ever, the other two
/// certify, discover and fence exactly as if it were there.
#[test]
fn a_permanently_absent_voter_does_not_stop_the_floor() {
    let three = voters(3);
    let high = at(HIGH, 0xc3);
    let present: Vec<Readiness> = (0..2)
        .map(|i| {
            let mut ledger = ReadinessLedger::new(r(i), epoch());
            ledger.record(&three, high).expect("ready")
        })
        .collect();
    let floor = activate(&three, &present).expect("two of three");
    assert_eq!(floor.signers().len(), 2);
    assert!(!floor.signers().contains(&r(2)));

    // Every majority that could ever be read contains a signer, so the
    // absent voter's own return -- whenever it happens -- discovers the
    // floor rather than voting under it.
    for majority in majorities(3) {
        let reports: Vec<Readiness> = present
            .iter()
            .filter(|p| majority.contains(&p.voter))
            .copied()
            .collect();
        let discovered = discover(&reports).expect("a signer is in every majority");
        assert_eq!(discovered.position, floor.position());
        assert_eq!(discovered.subject(), Some(floor.subject()));
    }
}
