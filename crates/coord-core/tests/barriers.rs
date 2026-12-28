//! Boot fencing, timer generations and sealed capabilities. What a send
//! waits for is proved (`proofs/README.md`, "What is proved of the
//! outbox"); `proofs/retired.toml` lists the tests that checked it here.

use coord_core::capability::{EstablishError, EstablishedRecord, EstablishedResult};
use coord_core::effect::{BarrierId, BootId, Effect, EffectContext, PeerId, TimerId};
use coord_core::event::StorageEvent;
use coord_core::machine::ClockSnapshot;
use coord_core::outbox::{BarrierAllocator, Outbox, PendingSend, ReleaseError, TimerTable};
use coord_core::ports::{ClockSource, EntropySource};
use coord_sim::ports::{CountingEntropy, ManualClock};
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::*;

const BOOT_A: BootId = BootId([0xa; 16]);
const BOOT_B: BootId = BootId([0xb; 16]);

fn incarnation() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn ballot(epoch: u64, number: u64) -> Ballot {
    Ballot {
        epoch: ConfigurationEpoch::new(epoch).unwrap(),
        number,
        leader: ReplicaId([1; 16]),
    }
}

fn context(boot: BootId, ballot: Ballot) -> EffectContext {
    EffectContext {
        domain: DomainId([2; 16]),
        replica_incarnation: incarnation(),
        boot_id: boot,
        configuration: ballot.epoch,
        ballot,
        required_journal_seq: LocalJournalSeq::new(5).unwrap(),
    }
}

fn send(boot: BootId, ballot: Ballot, requires: Vec<BarrierId>) -> PendingSend {
    PendingSend {
        context: context(boot, ballot),
        requires,
        to: PeerId {
            replica: ReplicaId([3; 16]),
            incarnation: incarnation(),
        },
        frame: vec![1, 2, 3],
    }
}

/// A completion whose reported sequence covers the cut `context` requires.
fn durable(barrier: BarrierId) -> StorageEvent {
    StorageEvent::JournalDurable {
        barrier_id: barrier,
        journal_seq: LocalJournalSeq::new(5 + barrier.sequence).unwrap(),
    }
}

#[test]
fn established_result_deserialization_revalidates() {
    let record = EstablishedRecord {
        command: CommandId(Digest32([1; 32])),
        epoch: ConfigurationEpoch::new(1).unwrap(),
        ballot: ballot(1, 3),
        position: ExecutionPosition::new(9).unwrap(),
        result_digest: Digest32([7; 32]),
        revision: None,
        fast_path: false,
    };
    let bytes = postcard::to_allocvec(&record).unwrap();
    let restored: EstablishedResult = postcard::from_bytes(&bytes).unwrap();
    assert_eq!(restored.record(), record);
    assert_eq!(postcard::to_allocvec(&restored).unwrap(), bytes);
    let mut bad = record.clone();
    bad.epoch = ConfigurationEpoch::new(2).unwrap();
    let bytes = postcard::to_allocvec(&bad).unwrap();
    assert!(postcard::from_bytes::<EstablishedResult>(&bytes).is_err());
    assert_eq!(
        EstablishedResult::restore(bad).unwrap_err(),
        EstablishError::EpochMismatch
    );
    let mut bad = record;
    bad.position = ExecutionPosition::ZERO;
    let bytes = postcard::to_allocvec(&bad).unwrap();
    assert!(postcard::from_bytes::<EstablishedResult>(&bytes).is_err());
}

#[test]
fn wrong_boot_completion_never_authorizes() {
    let mut old = BarrierAllocator::new(incarnation(), BOOT_A);
    let stale_barrier = old.allocate();
    let mut outbox = Outbox::new(BOOT_B);
    let mut alloc = BarrierAllocator::new(incarnation(), BOOT_B);
    let b = alloc.allocate();
    assert_eq!(
        b.sequence, stale_barrier.sequence,
        "same sequence number, different boot"
    );
    outbox.publish(send(BOOT_B, ballot(1, 1), vec![b]));
    // A completion carrying the old boot's barrier is bookkeeping only.
    assert!(!outbox.observe(&durable(stale_barrier)));
    assert_eq!(outbox.stale_completions(), 1);
    assert!(!outbox.is_durable(&b));
    assert!(outbox.release(&ballot(1, 1)).is_empty());
    // An effect produced by another boot is dropped at publication.
    outbox.publish(send(BOOT_A, ballot(1, 1), vec![]));
    let dropped = outbox.take_dropped();
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].1, ReleaseError::WrongBoot);
    // The current boot's completion works.
    assert!(outbox.observe(&durable(b)));
    assert_eq!(outbox.release(&ballot(1, 1)).len(), 1);
}

#[test]
fn timer_generations_ignore_obsolete_fires() {
    let mut timers = TimerTable::default();
    let Effect::ArmTimer { id: first, .. } = timers.arm(7, 10) else {
        panic!()
    };
    assert!(timers.accept(first));
    let Effect::ArmTimer { id: second, .. } = timers.arm(7, 10) else {
        panic!()
    };
    assert!(
        !timers.accept(first),
        "re-arming obsoletes the earlier generation"
    );
    assert!(timers.accept(second));
    timers.cancel(7);
    assert!(!timers.accept(second));
    assert!(
        !timers.accept(TimerId {
            name: 8,
            generation: 1
        }),
        "unknown timer"
    );
}

#[test]
fn test_ports_are_deterministic() {
    let mut e1 = CountingEntropy::default();
    let mut e2 = CountingEntropy::default();
    let (mut a, mut b) = ([0u8; 20], [0u8; 20]);
    e1.fill(&mut a);
    e2.fill(&mut b);
    assert_eq!(a, b);
    let mut c = [0u8; 20];
    e1.fill(&mut c);
    assert_ne!(a, c);

    let mut clock = ManualClock::new(1_000);
    assert_eq!(
        clock.now(),
        ClockSnapshot {
            monotonic_ticks: 0,
            wall_lower_ms: 1_000,
            wall_upper_ms: 1_000,
            healthy: true
        }
    );
    clock.advance(5, 50);
    assert_eq!(clock.now().monotonic_ticks, 5);
    assert!(clock.now().usable());
    clock.set_healthy(false);
    assert!(!clock.now().usable());
}
