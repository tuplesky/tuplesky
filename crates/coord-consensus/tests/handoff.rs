//! What one voter's stance ledger does in a sealed membership handoff
//! (task-54; design Sections 4.8, 10.3.2, 23 G5), its recovery included,
//! and that a coordinator gets a stage to resume at wherever the records
//! justify one: the proof says that a stage it gets is justified, and
//! allows a refusal.
//!
//! That a seal and a cancellation never both certify, that there is one
//! terminal state, and where a replacement coordinator resumes are proved
//! for every run (`proofs/README.md`, "What is proved of handoffs");
//! `proofs/retired.toml` lists the tests that checked them here. The whole
//! transition over its durable rows is `coord-checkpoint`'s
//! `tests/handoff.rs`.

use coord_consensus::handoff::{
    Evidence, HandoffError, InstallRecord, Stage, Stance, StanceError, StanceLedger, StanceRecord,
    TerminalCertificate, TerminalReport, TerminalReportError, Transition, activate, cancel, resume,
    seal, select_terminal, stances_of,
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

/// The successor: replicas 2, 3, 4 -- one shared with the old set,
/// because a handoff that only ever replaced everybody would never
/// exercise a replica holding two roles.
fn successor() -> EpochVoters {
    EpochVoters::new(epoch(NEW), [r(2), r(3), r(4)].into()).unwrap()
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

/// Evidence only accumulates, and the stage it justifies only moves
/// forward.
#[test]
fn accumulating_evidence_never_moves_the_stage_backwards() {
    let old = old_voters();
    let new = successor();
    let order = [
        Stage::Stable,
        Stage::Preparing,
        Stage::Sealing,
        Stage::TerminalRecovery,
        Stage::Installing,
        Stage::Activating,
        Stage::Served,
    ];
    let rank = |stage: Stage| order.iter().position(|s| *s == stage).unwrap();

    // One old voter seals at a time, then the coordinator makes each
    // later stage durable. Every step is a superset of the one before.
    let mut ledgers: Vec<StanceLedger> = (0..3)
        .map(|i| StanceLedger::new(r(i), epoch(OLD)))
        .collect();
    let mut seen = rank(Stage::Stable);
    let mut stances = Vec::new();
    let mut reports: Vec<TerminalReport> = Vec::new();
    let mut terminal: Option<TerminalCertificate> = None;
    let mut installs: Vec<InstallRecord> = Vec::new();
    let mut activation = None;

    let observe = |stage: Stage, seen: &mut usize| {
        assert!(
            rank(stage) >= *seen,
            "the stage went backwards to {stage:?} from rank {seen}"
        );
        *seen = rank(stage);
    };

    observe(
        resume(
            &old,
            &new,
            transition(THIS),
            Evidence {
                authorized: true,
                stances: &stances,
                reports: &reports,
                terminal: terminal.as_ref(),
                installs: &installs,
                activation: activation.as_ref(),
            },
        )
        .unwrap(),
        &mut seen,
    );

    for i in 0..3u8 {
        stances.push(
            ledgers[i as usize]
                .record(&old, transition(THIS), Stance::Sealed)
                .unwrap(),
        );
        reports.push(
            ledgers[i as usize]
                .report_terminal(transition(THIS), root(0x77))
                .unwrap(),
        );
        observe(
            resume(
                &old,
                &new,
                transition(THIS),
                Evidence {
                    authorized: true,
                    stances: &stances,
                    reports: &reports,
                    terminal: terminal.as_ref(),
                    installs: &installs,
                    activation: activation.as_ref(),
                },
            )
            .unwrap(),
            &mut seen,
        );
    }

    let sealed = seal(&old, transition(THIS), &stances).unwrap();
    terminal = Some(select_terminal(&old, &sealed, new.voters(), &reports).unwrap());
    observe(
        resume(
            &old,
            &new,
            transition(THIS),
            Evidence {
                authorized: true,
                stances: &stances,
                reports: &reports,
                terminal: terminal.as_ref(),
                installs: &installs,
                activation: activation.as_ref(),
            },
        )
        .unwrap(),
        &mut seen,
    );

    let certificate = terminal.clone().unwrap();
    for replica in new.voters() {
        installs.push(InstallRecord {
            replica: *replica,
            transition: transition(THIS),
            terminal_root: certificate.terminal_root(),
        });
        observe(
            resume(
                &old,
                &new,
                transition(THIS),
                Evidence {
                    authorized: true,
                    stances: &stances,
                    reports: &reports,
                    terminal: terminal.as_ref(),
                    installs: &installs,
                    activation: activation.as_ref(),
                },
            )
            .unwrap(),
            &mut seen,
        );
    }

    activation = Some(activate(&new, &certificate, &installs).unwrap());
    let served = resume(
        &old,
        &new,
        transition(THIS),
        Evidence {
            authorized: true,
            stances: &stances,
            reports: &reports,
            terminal: terminal.as_ref(),
            installs: &installs,
            activation: activation.as_ref(),
        },
    )
    .unwrap();
    observe(served, &mut seen);
    assert_eq!(served, Stage::Served);
    assert_eq!(seen, rank(Stage::Served));
}

/// A cancellation is a pre-seal outcome: one voter's fence refuses it
/// however many of the others cancelled.
#[test]
fn a_single_fence_refuses_a_cancellation() {
    let old = old_voters();
    let mut ledgers: Vec<StanceLedger> = (0..3)
        .map(|i| StanceLedger::new(r(i), epoch(OLD)))
        .collect();
    ledgers[0]
        .record(&old, transition(THIS), Stance::Sealed)
        .unwrap();
    ledgers[1]
        .record(&old, transition(THIS), Stance::Cancelled)
        .unwrap();
    ledgers[2]
        .record(&old, transition(THIS), Stance::Cancelled)
        .unwrap();
    let stances = stances_of(&ledgers);
    assert_eq!(
        cancel(&old, transition(THIS), &stances),
        Err(HandoffError::Fenced { by: r(0) })
    );
    // A fence left by another transition is not this one's business
    // here; `resume` reports it as such.
    let elsewhere = [StanceRecord {
        voter: r(0),
        transition: transition(OTHER),
        stance: Stance::Sealed,
    }];
    assert_eq!(
        cancel(&old, transition(THIS), &elsewhere),
        Err(HandoffError::WrongTransition)
    );
    // The cancelled majority does not send the configuration back to
    // `Stable`: the sealed voter continues, or blocks.
    assert_eq!(
        resume(
            &old,
            &successor(),
            transition(THIS),
            Evidence {
                authorized: true,
                stances: &stances,
                reports: &[],
                terminal: None,
                installs: &[],
                activation: None,
            }
        ),
        Ok(Stage::Sealing)
    );
}

/// A transition that the old voters refused, or that nobody authorized,
/// leaves the configuration `Stable`: a coordinator is told so, and is not
/// refused.
#[test]
fn a_transition_refused_or_not_authorized_resumes_at_stable() {
    let stage = |authorized, stances: &[StanceRecord]| {
        resume(
            &old_voters(),
            &successor(),
            transition(THIS),
            Evidence {
                authorized,
                stances,
                reports: &[],
                terminal: None,
                installs: &[],
                activation: None,
            },
        )
    };
    let cancelled = [r(0), r(1)].map(|voter| StanceRecord {
        voter,
        transition: transition(THIS),
        stance: Stance::Cancelled,
    });
    assert_eq!(stage(true, &cancelled), Ok(Stage::Stable));
    assert_eq!(stage(false, &[]), Ok(Stage::Stable));
    assert_eq!(stage(true, &cancelled[..1]), Ok(Stage::Preparing));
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
