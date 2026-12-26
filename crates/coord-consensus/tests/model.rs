//! Bounded models (task-19; design Sections 4.7-4.9, 21.6): every
//! interleaving of a small vote set, every order of recovery reports, and
//! the normal-operation guards with and without enforcement. Results are
//! frozen as fixtures under `fixtures/counterexamples` (regenerate with
//! `COORD_CONSENSUS_WRITE_FIXTURES=1`), including the counterexamples the
//! oracle finds when a guard is removed or the wrong selection rule is used.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

mod witness;

use coord_consensus::{
    BallotConfiguration, CommandRecord, ExecutedFacts, FastAck, GuardViolation, Learned,
    MissedFast, Phase, RecoveryError, RecoveryReport, ReportEntry, SlowAck, Vote, VoteError,
    VoteSet, guard_accept, guard_commit,
};
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::{CommandId, RetryKey};
use serde::Serialize;
use witness::{ExecutedAs, Recorded, SlowDecision};

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn cmd(i: u8) -> CommandId {
    let key = RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        session_id: SessionId([3; 16]),
        client_instance_id: ClientInstanceId([4; 16]),
        request_sequence: RequestSequence::new(u64::from(i) + 1).unwrap(),
    };
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: vec![i],
            value: vec![],
            lease: None,
            prev_kv: false,
        }),
    );
    CommandId::derive(&key, &request).unwrap()
}

fn ballot(number: u64, leader: u8) -> Ballot {
    Ballot {
        epoch: ConfigurationEpoch::new(1).unwrap(),
        number,
        leader: r(leader),
    }
}

fn config(n: u8, leader: u8, fast: &[u8], number: u64) -> BallotConfiguration {
    BallotConfiguration::c2(
        ConfigurationEpoch::new(1).unwrap(),
        ballot(number, leader),
        (0..n).map(r).collect(),
        fast.iter().map(|i| r(*i)).collect(),
    )
    .unwrap()
}

fn fast(
    replica: u8,
    b: Ballot,
    c: CommandId,
    deps: &[CommandId],
    path: u8,
    seq: Option<u64>,
) -> Vote {
    Vote::Fast(FastAck {
        replica: r(replica),
        ballot: b,
        command: c,
        deps: deps.to_vec(),
        paths: alloc_paths(path),
        path: Digest32([path; 32]),
        admission: coord_core::capability::admission_digest(None, 0),
        seqnum: seq,
    })
}

/// The single conservative key's anchor behind a combined digest.
fn alloc_paths(path: u8) -> Vec<(Vec<u8>, Digest32)> {
    vec![(
        coord_consensus::CONSERVATIVE_KEY.to_vec(),
        Digest32([path; 32]),
    )]
}

fn slow(replica: u8, b: Ballot, c: CommandId) -> Vote {
    Vote::Slow(SlowAck {
        replica: r(replica),
        ballot: b,
        command: c,
        admission: coord_core::capability::admission_digest(None, 0),
    })
}

fn permutations<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut out = Vec::new();
    for i in 0..items.len() {
        let mut rest = items.to_vec();
        let head = rest.remove(i);
        for mut tail in permutations(&rest) {
            tail.insert(0, head.clone());
            out.push(tail);
        }
    }
    out
}

fn fixture(name: &str, value: &impl Serialize) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/counterexamples")
        .join(name);
    let mut json = serde_json::to_string_pretty(value).unwrap();
    json.push('\n');
    if std::env::var_os("COORD_CONSENSUS_WRITE_FIXTURES").is_some() {
        std::fs::write(&path, &json).unwrap();
    }
    let frozen = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("missing frozen fixture {}: {e}", path.display()));
    assert_eq!(frozen, json, "frozen fixture {} differs", path.display());
}

#[derive(Serialize)]
struct LearningScenario {
    name: &'static str,
    permutations: usize,
    /// The decision once every vote arrived (order-independent).
    learned: Option<Learned>,
    /// The distinct decisions first authorized by some prefix of the
    /// deliveries: the point at which a quorum first learns depends on the
    /// order, and a slow decision may precede the fast one for the same
    /// dependencies. Empty when nothing is ever learned.
    first_learned: Vec<Learned>,
    rejected: BTreeMap<String, VoteError>,
}

/// Apply every permutation of `votes`; the counted/rejected sets and the
/// final learned decision must not depend on delivery order. After each
/// accepted vote the learning predicate is queried and the first decision
/// latched, so the frozen model exposes what each order authorizes first.
fn explore(
    name: &'static str,
    cfg: &BallotConfiguration,
    c: CommandId,
    votes: &[(&'static str, Vote)],
) -> LearningScenario {
    let mut result: Option<(Option<Learned>, BTreeMap<String, VoteError>)> = None;
    let mut first_learned: Vec<Learned> = Vec::new();
    let perms = permutations(votes);
    for perm in &perms {
        let mut set = VoteSet::new(cfg.clone(), c);
        let mut rejected = BTreeMap::new();
        let mut latched: Option<Learned> = None;
        for (label, v) in perm {
            match set.add(v.clone()) {
                Ok(()) => {
                    if latched.is_none() {
                        latched = set.learned();
                    }
                }
                Err(e) => {
                    // Which redelivered copy is "second" is a delivery
                    // artifact; record duplicates by replica and kind
                    // instead of label.
                    let key = if e == VoteError::Duplicate {
                        let kind = match v {
                            Vote::Fast(_) => "fast",
                            Vote::Slow(_) => "slow",
                        };
                        format!("duplicate-{kind}-from-{:?}", v.replica())
                    } else {
                        (*label).to_owned()
                    };
                    rejected.insert(key, e);
                }
            }
        }
        let learned = set.learned();
        // Once learned, a decision is never withdrawn by later votes and
        // every decision carries the leader's dependencies.
        if let Some(first) = &latched {
            assert!(
                learned.is_some(),
                "{name}: a learned decision was withdrawn"
            );
            if !first_learned.contains(first) {
                first_learned.push(first.clone());
            }
        } else {
            assert!(learned.is_none(), "{name}: learned without a latch");
        }
        let outcome = (learned, rejected);
        match &result {
            None => result = Some(outcome),
            Some(first) => assert_eq!(first, &outcome, "{name}: order-dependent outcome"),
        }
    }
    first_learned.sort_by_key(|l| format!("{l:?}"));
    let (learned, rejected) = result.unwrap();
    LearningScenario {
        name,
        permutations: perms.len(),
        learned,
        first_learned,
        rejected,
    }
}

#[test]
fn learning_is_order_independent_and_rejects_non_c2_evidence() {
    // Three voters, leader r0, fixed fast set {r0, r1}.
    let cfg = config(3, 0, &[0, 1], 1);
    assert_eq!(cfg.slow_size(), 2);
    assert_eq!(cfg.fast_size(), 2);
    assert!(cfg.fast_quorums_intersect_in_majority());
    let b = ballot(1, 0);
    let c1 = cmd(1);
    let deps = [cmd(0)];

    // Fast path: the leader proposal and r1's matching path, with every
    // kind of invalid evidence interleaved.
    let fast_path = explore(
        "fast-path-with-invalid-evidence",
        &cfg,
        c1,
        &[
            ("leader-proposal", fast(0, b, c1, &deps, 7, Some(0))),
            ("r1-fast-same-path", fast(1, b, c1, &deps, 7, None)),
            ("r2-slow", slow(2, b, c1)),
            ("observer-r9-fast", fast(9, b, c1, &deps, 7, None)),
            ("r1-slow-adoption", slow(1, b, c1)),
            ("r1-fast-redelivered", fast(1, b, c1, &deps, 7, None)),
            ("r2-fast-outside-fast-set", fast(2, b, c1, &deps, 7, None)),
            ("r2-wrong-ballot", slow(2, ballot(2, 0), c1)),
            (
                "r2-other-epoch",
                slow(
                    2,
                    Ballot {
                        epoch: ConfigurationEpoch::new(2).unwrap(),
                        number: 1,
                        leader: r(0),
                    },
                    c1,
                ),
            ),
        ],
    );
    // Forged proposals and redelivered adoptions, in every order.
    let forged = explore(
        "forged-proposal-and-redelivered-adoption",
        &cfg,
        c1,
        &[
            ("leader-proposal", fast(0, b, c1, &deps, 7, Some(0))),
            ("r1-forged-proposal", fast(1, b, c1, &deps, 7, Some(3))),
            ("r2-slow", slow(2, b, c1)),
            ("r2-slow-redelivered", slow(2, b, c1)),
            // The leader's proposal is not its adoption: its acceptance
            // row is durable only once this arrives (task-d19).
            ("leader-adoption", slow(0, b, c1)),
            ("leader-redelivered", fast(0, b, c1, &deps, 7, Some(0))),
            ("leader-without-seqnum", fast(0, b, c1, &deps, 7, None)),
        ],
    );
    assert_eq!(
        forged.rejected["r1-forged-proposal"],
        VoteError::ForgedProposal
    );
    assert_eq!(
        forged.rejected["leader-without-seqnum"],
        VoteError::MissingSequence,
        "the leader assigns the order; a proposal without it never counts"
    );
    assert_eq!(
        forged.rejected[&format!("duplicate-slow-from-{:?}", r(2))],
        VoteError::Duplicate
    );
    assert_eq!(
        forged.rejected[&format!("duplicate-fast-from-{:?}", r(0))],
        VoteError::Duplicate
    );
    assert_eq!(
        forged.learned,
        Some(Learned::Slow {
            deps: deps.to_vec()
        })
    );
    assert_eq!(
        fast_path.learned,
        Some(Learned::Fast {
            deps: deps.to_vec()
        })
    );
    // Order-dependent first learning: when r2's adoption arrives before
    // r1's fast acknowledgement the slow quorum decides first, with the
    // same dependencies; the fast decision follows in the other orders.
    assert_eq!(
        fast_path.first_learned,
        vec![
            Learned::Fast {
                deps: deps.to_vec()
            },
            Learned::Slow {
                deps: deps.to_vec()
            },
        ]
    );
    assert_eq!(
        forged.first_learned,
        vec![Learned::Slow {
            deps: deps.to_vec()
        }]
    );
    assert_eq!(fast_path.rejected["observer-r9-fast"], VoteError::NotAVoter);
    assert_eq!(
        fast_path.rejected["r2-fast-outside-fast-set"],
        VoteError::NotInFastSet
    );
    assert_eq!(
        fast_path.rejected["r2-wrong-ballot"],
        VoteError::WrongBallot
    );
    assert_eq!(
        fast_path.rejected["r2-other-epoch"],
        VoteError::WrongBallot,
        "a ballot of another epoch never counts"
    );
    // Redelivered copies are duplicates whichever arrives second; a
    // replica's fast acknowledgement and its adoption both count once.
    assert_eq!(
        fast_path.rejected[&format!("duplicate-fast-from-{:?}", r(1))],
        VoteError::Duplicate
    );
    assert!(!fast_path.rejected.contains_key("r1-slow-adoption"));

    // Differing dependency path: no fast learning; the leader order is
    // adopted by r2 and by the leader itself once its acceptance row is
    // durable (task-d19) -> slow path.
    let slow_path = explore(
        "slow-path-path-disagreement",
        &cfg,
        c1,
        &[
            ("leader-proposal", fast(0, b, c1, &deps, 7, Some(0))),
            ("r1-fast-other-path", fast(1, b, c1, &deps, 8, None)),
            ("r2-slow", slow(2, b, c1)),
            ("leader-adoption", slow(0, b, c1)),
        ],
    );
    assert_eq!(
        slow_path.learned,
        Some(Learned::Slow {
            deps: deps.to_vec()
        })
    );

    // An arbitrary fastest majority {r0, r2} is not C2: r2's fast ack is
    // rejected and nothing is learned until an adoption arrives.
    let fastest = explore(
        "arbitrary-fastest-majority-is-not-c2",
        &cfg,
        c1,
        &[
            ("leader-proposal", fast(0, b, c1, &deps, 7, Some(0))),
            ("r2-fast-outside-fast-set", fast(2, b, c1, &deps, 7, None)),
        ],
    );
    assert_eq!(fastest.learned, None);

    // Without the leader proposal nothing is learned, however many acks.
    let no_leader = explore(
        "no-leader-proposal",
        &cfg,
        c1,
        &[
            ("r1-fast", fast(1, b, c1, &deps, 7, None)),
            ("r2-slow", slow(2, b, c1)),
        ],
    );
    assert_eq!(no_leader.learned, None);
    assert!(fastest.first_learned.is_empty() && no_leader.first_learned.is_empty());

    fixture(
        "learning_scenarios.json",
        &vec![fast_path, forged, slow_path, fastest, no_leader],
    );
}

/// JSON-friendly view of a decision (object keys must be strings).
#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
struct SyncSummary {
    ballot: Ballot,
    source_ballot: Ballot,
    entries: Vec<coord_consensus::SyncEntry>,
    reproposed: Vec<CommandId>,
}

fn summarize(d: &coord_consensus::SyncDecision) -> SyncSummary {
    SyncSummary {
        ballot: d.ballot,
        source_ballot: d.source_ballot,
        entries: d.entries.values().cloned().collect(),
        reproposed: d.reproposed.iter().copied().collect(),
    }
}

#[derive(Serialize)]
struct RecoveryScenario {
    name: &'static str,
    permutations: usize,
    /// Selection over every report (order-independent).
    outcome: Result<SyncSummary, RecoveryError>,
    /// The distinct selections made when the first majority of reports
    /// arrived, over every arrival order: recovery proceeds on the first
    /// majority, so a report arriving later than that majority never
    /// takes part in it.
    at_first_majority: Vec<Result<SyncSummary, RecoveryError>>,
    /// What a highest-phase-wins merge across all reports would have
    /// chosen (never used; recorded as the counterexample).
    highest_phase_wins: BTreeMap<String, (Phase, Vec<CommandId>)>,
}

/// Synthetic path evidence: a function of the command and its
/// dependency order, so equal local orders give equal paths and different
/// orders differ (what the per-key hash chains of task-21 guarantee).
fn path_of(c: CommandId, deps: &[CommandId]) -> Digest32 {
    let mut d = [0u8; 32];
    d[0] = c.0.0[0];
    for (i, dep) in deps.iter().enumerate() {
        d[1 + (i % 31)] ^= dep.0.0[0].wrapping_add(i as u8 + 1);
    }
    Digest32(d)
}

fn entry(c: CommandId, phase: Phase, deps: &[CommandId]) -> ReportEntry {
    ReportEntry {
        command: c,
        phase,
        deps: deps.to_vec(),
        path: path_of(c, deps),
        paths: vec![(b"*".to_vec(), path_of(c, deps))],
        seqnum: 0,
        keys: vec![b"*".to_vec()],
        payload_present: true,
        admission: None,
    }
}

fn report(replica: u8, cballot: u64, entries: Vec<ReportEntry>) -> RecoveryReport {
    RecoveryReport {
        replica: r(replica),
        ballot: ballot(2, 1),
        committed_ballot: ballot(cballot, 0),
        entries,
    }
}

/// A report for a new ballot other than the five-voter default.
fn report_for(
    replica: u8,
    new_ballot: Ballot,
    cballot: u64,
    entries: Vec<ReportEntry>,
) -> RecoveryReport {
    RecoveryReport {
        replica: r(replica),
        ballot: new_ballot,
        committed_ballot: ballot(cballot, 0),
        entries,
    }
}

fn naive_merge(reports: &[RecoveryReport]) -> BTreeMap<String, (Phase, Vec<CommandId>)> {
    let mut out: BTreeMap<CommandId, (Phase, Vec<CommandId>)> = BTreeMap::new();
    for rep in reports {
        for e in &rep.entries {
            if e.phase < Phase::Accept {
                continue;
            }
            match out.get(&e.command) {
                Some((p, _)) if *p >= e.phase => {}
                _ => {
                    out.insert(e.command, (e.phase, e.deps.clone()));
                }
            }
        }
    }
    out.into_iter()
        .map(|(c, v)| (format!("{c:?}"), v))
        .collect()
}

fn explore_recovery(
    name: &'static str,
    cfg: &BallotConfiguration,
    reports: &[RecoveryReport],
) -> RecoveryScenario {
    let perms = permutations(reports);
    let first = select(cfg, &perms[0]);
    let mut at_first_majority: Vec<Result<SyncSummary, RecoveryError>> = Vec::new();
    for p in &perms {
        assert_eq!(select(cfg, p), first, "{name}: order-dependent selection");
        // What a recovering leader decides the moment its first majority
        // of reports is complete (the schedule the protocol actually runs).
        let majority = &p[..cfg.slow_size().min(p.len())];
        let decided = select(cfg, majority)
            .as_ref()
            .map(summarize)
            .map_err(Clone::clone);
        if !at_first_majority.contains(&decided) {
            at_first_majority.push(decided);
        }
    }
    at_first_majority.sort_by_key(|d| format!("{d:?}"));
    RecoveryScenario {
        name,
        permutations: perms.len(),
        outcome: first.as_ref().map(summarize).map_err(Clone::clone),
        at_first_majority,
        highest_phase_wins: naive_merge(reports),
    }
}

#[test]
fn recovery_selection_is_source_defined_and_order_independent() {
    // Five voters; the new ballot 2 is led by r1 with fast set {r1, r2, r3}.
    let cfg = config(5, 1, &[1, 2, 3], 2);
    let (c1, c2, c3, c4) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let reports = vec![
        report(
            1,
            1,
            vec![
                entry(c1, Phase::Commit, &[]),
                entry(c2, Phase::Accept, &[c1]),
            ],
        ),
        report(
            2,
            1,
            vec![
                entry(c2, Phase::Accept, &[c1]),
                entry(c3, Phase::PreAccept, &[]),
            ],
        ),
        // A lower synchronized ballot: its acceptances are stale state,
        // never candidates -- c3, which only the source pre-accepted, and
        // c4, which the source does not hold.
        report(
            3,
            0,
            vec![
                entry(c3, Phase::Accept, &[c4]),
                entry(c4, Phase::Accept, &[]),
            ],
        ),
    ];
    let scenario = explore_recovery("legitimate-phase-differences", &cfg, &reports);
    let decision = select(&cfg, &reports).unwrap();
    assert_eq!(decision.source_ballot, ballot(1, 0));
    assert_eq!(decision.entries[&c1].phase, Phase::Commit);
    assert_eq!(decision.entries[&c2].phase, Phase::Accept);
    assert_eq!(decision.entries[&c2].deps, vec![c1]);
    assert!(
        !decision.entries.contains_key(&c3),
        "pre-accepted only: re-proposed"
    );
    assert!(
        !decision.entries.contains_key(&c4),
        "lower ballot: re-proposed"
    );
    assert_eq!(decision.reproposed, BTreeSet::from([c3, c4]));
    assert_eq!(scenario.outcome.as_ref().unwrap(), &summarize(&decision));
    // The wrong rule would have adopted c3 with the stale dependencies.
    assert_eq!(
        scenario.highest_phase_wins[&format!("{c3:?}")],
        (Phase::Accept, vec![c4]),
        "the recorded counterexample of highest-phase-wins"
    );

    // A commit is final whatever ballot it was reached in (task-d12): a
    // lower synchronized ballot's COMMIT is selected, and one under other
    // dependencies than the source's acceptance is the alarm it should be.
    let mut committed_below = reports.clone();
    committed_below[2]
        .entries
        .push(entry(c1, Phase::Commit, &[]));
    let decision_below = select(&cfg, &committed_below).unwrap();
    assert_eq!(decision_below.entries[&c1].phase, Phase::Commit);
    let mut disagreeing = reports.clone();
    disagreeing[2].entries.push(entry(c2, Phase::Commit, &[]));
    let below = explore_recovery("below-source-commit-disagrees", &cfg, &disagreeing);
    assert!(matches!(
        below.outcome,
        Err(RecoveryError::IncompatibleAccepted { command, .. }) if command == c2
    ));

    // Incompatible accepted candidates at the source ballot stop recovery
    // with the evidence whenever the conflicting report is among the
    // reports considered. Recovery runs on the first majority: in the
    // orders where r4's report arrives after r1, r2 and r3 completed the
    // majority, the selection has already been made from a consistent
    // majority and r4 is a late report, never part of it.
    let mut incompatible = reports.clone();
    incompatible.push(report(4, 1, vec![entry(c2, Phase::Accept, &[])]));
    let bad = explore_recovery("incompatible-accepted-candidates", &cfg, &incompatible);
    assert!(matches!(
        bad.outcome,
        Err(RecoveryError::IncompatibleAccepted { command, .. }) if command == c2
    ));
    assert_eq!(
        bad.at_first_majority.len(),
        2,
        "{:?}",
        bad.at_first_majority
    );
    assert!(bad.at_first_majority.iter().any(|d| matches!(
        d,
        Err(RecoveryError::IncompatibleAccepted { command, .. }) if *command == c2
    )));
    assert!(
        bad.at_first_majority
            .iter()
            .any(|d| d.as_ref() == Ok(&summarize(&decision))),
        "a consistent first majority selects as without the late report"
    );
    assert_eq!(scenario.at_first_majority, vec![Ok(summarize(&decision))]);

    // A half-initialized entry (accepted without a durable payload) is
    // rejected rather than adopted as a no-op.
    let mut half = reports.clone();
    half.push(RecoveryReport {
        replica: r(4),
        ballot: ballot(2, 1),
        committed_ballot: ballot(1, 0),
        entries: vec![ReportEntry {
            command: cmd(5),
            phase: Phase::Accept,
            deps: vec![],
            path: path_of(cmd(5), &[]),
            paths: vec![(b"*".to_vec(), path_of(cmd(5), &[]))],
            seqnum: 0,
            keys: vec![b"*".to_vec()],
            payload_present: false,
            admission: None,
        }],
    });
    let half = explore_recovery("half-initialized-entry", &cfg, &half);
    assert!(matches!(
        half.outcome,
        Err(RecoveryError::HalfInitialized { command, .. }) if command == cmd(5)
    ));

    // Fewer than a majority, a duplicate reporter and an observer's report.
    assert_eq!(
        select(&cfg, &reports[..2]),
        Err(RecoveryError::InsufficientReports { have: 2, need: 3 })
    );
    let mut dup = reports.clone();
    dup.push(reports[0].clone());
    assert_eq!(
        select(&cfg, &dup),
        Err(RecoveryError::DuplicateReport { replica: r(1) })
    );
    let mut observer = reports.clone();
    observer.push(report(9, 1, vec![]));
    assert_eq!(
        select(&cfg, &observer),
        Err(RecoveryError::NotAVoter { replica: r(9) })
    );
    let mut wrong = reports.clone();
    wrong[0].ballot = ballot(3, 1);
    assert_eq!(
        select(&cfg, &wrong),
        Err(RecoveryError::WrongBallot { replica: r(1) })
    );

    fixture("recovery_scenarios.json", &vec![scenario, bad, half, below]);
}

#[test]
fn possible_fast_decisions_are_recovered_from_the_fixed_fast_set() {
    // Three voters; the source ballot 0 is led by r0, whose default fast
    // set is {r0, r1}; ballot 1 is led by r2 and hears from r1 and itself.
    let cfg = config(3, 2, &[2, 0], 1);
    let (c1, c2, c3) = (cmd(1), cmd(2), cmd(3));
    // r1 pre-accepted c1 then c2 in what may be the leader's order (the
    // leader may have replied fast to both); r2 saw them the other way
    // round. The member's order is adopted, in every delivery order.
    let agreed = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(c1, Phase::PreAccept, &[]),
                entry(c2, Phase::PreAccept, &[c1]),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![
                entry(c2, Phase::PreAccept, &[]),
                entry(c1, Phase::PreAccept, &[c2]),
            ],
        ),
    ];
    let scenario = explore_recovery("possible-fast-decision-adopted", &cfg, &agreed);
    let decision = select(&cfg, &agreed).unwrap();
    assert_eq!(decision.entries[&c1].phase, Phase::Accept);
    assert_eq!(decision.entries[&c1].deps, vec![]);
    assert_eq!(decision.entries[&c2].phase, Phase::Accept);
    assert_eq!(decision.entries[&c2].deps, vec![c1]);
    assert!(decision.reproposed.is_empty());
    assert_eq!(scenario.outcome.as_ref().unwrap(), &summarize(&decision));
    // The naive merge keeps no pre-accepted command: it would re-propose
    // both, possibly in r2's order (the recorded counterexample).
    assert!(
        scenario
            .highest_phase_wins
            .get(&format!("{c1:?}"))
            .is_none_or(|(p, _)| *p == Phase::PreAccept)
    );

    // The source leader among the reports: its rows are authoritative and
    // a command it never proposed is re-proposed, whatever r1 holds.
    let with_leader = vec![
        report_for(0, ballot(1, 2), 0, vec![entry(c1, Phase::Accept, &[])]),
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(c1, Phase::Accept, &[]),
                entry(c2, Phase::PreAccept, &[c1]),
            ],
        ),
    ];
    let leader_present = explore_recovery("source-leader-present", &cfg, &with_leader);
    let decision = select(&cfg, &with_leader).unwrap();
    assert_eq!(
        decision.entries.keys().copied().collect::<Vec<_>>(),
        vec![c1]
    );
    assert_eq!(decision.reproposed, BTreeSet::from([c2]));
    assert_eq!(
        leader_present.outcome.as_ref().unwrap(),
        &summarize(&decision)
    );

    // What the member's own record of an adopted command names behind it
    // is not what the leader ordered before the candidate after it: c3,
    // which c1, adopted and conflicting, does not follow, is re-proposed,
    // and c2, which may have been decided fast after c1, is kept
    // (task-d148).
    let inconsistent = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(c3, Phase::PreAccept, &[]),
                entry(c1, Phase::PreAccept, &[c3]),
                entry(c2, Phase::PreAccept, &[c1]),
            ],
        ),
        report_for(2, ballot(1, 2), 0, vec![entry(c1, Phase::Accept, &[])]),
    ];
    let inconsistent_scenario =
        explore_recovery("member-order-differs-from-the-leader", &cfg, &inconsistent);
    let decision = select(&cfg, &inconsistent).unwrap();
    assert_eq!(
        decision.entries.keys().copied().collect::<Vec<_>>(),
        vec![c1, c2]
    );
    assert_eq!(decision.entries[&c1].deps, vec![]);
    assert_eq!(decision.entries[&c2].deps, vec![c1]);
    assert_eq!(decision.reproposed, BTreeSet::from([c3]));
    assert_eq!(
        inconsistent_scenario.outcome.as_ref().unwrap(),
        &summarize(&decision)
    );

    // Five voters: the source fast set is {r0, r1, r2}; ballot 1 is led by
    // r3 and hears from r1, r2 and r3. Members disagreeing on a path, or
    // one never having seen the command, prove no fast decision.
    let cfg5 = config(5, 3, &[3, 4, 0], 1);
    let disagreeing = vec![
        report_for(
            1,
            ballot(1, 3),
            0,
            vec![
                entry(c1, Phase::PreAccept, &[]),
                entry(c2, Phase::PreAccept, &[c1]),
            ],
        ),
        report_for(
            2,
            ballot(1, 3),
            0,
            vec![
                entry(c3, Phase::PreAccept, &[]),
                entry(c1, Phase::PreAccept, &[c3]),
            ],
        ),
        report_for(3, ballot(1, 3), 0, vec![]),
    ];
    let disagreeing_scenario = explore_recovery("fast-set-members-disagree", &cfg5, &disagreeing);
    let decision = select(&cfg5, &disagreeing).unwrap();
    assert!(decision.entries.is_empty());
    assert_eq!(decision.reproposed, BTreeSet::from([c1, c2, c3]));
    assert_eq!(
        disagreeing_scenario.outcome.as_ref().unwrap(),
        &summarize(&decision)
    );
    let partial = vec![
        report_for(
            1,
            ballot(1, 3),
            0,
            vec![
                entry(c1, Phase::PreAccept, &[]),
                entry(c2, Phase::PreAccept, &[c1]),
            ],
        ),
        report_for(2, ballot(1, 3), 0, vec![entry(c1, Phase::PreAccept, &[])]),
        report_for(3, ballot(1, 3), 0, vec![]),
    ];
    let decision = select(&cfg5, &partial).unwrap();
    assert_eq!(
        decision.entries.keys().copied().collect::<Vec<_>>(),
        vec![c1]
    );
    assert_eq!(decision.reproposed, BTreeSet::from([c2]));

    fixture(
        "possible_fast_scenarios.json",
        &vec![
            scenario,
            leader_present,
            inconsistent_scenario,
            disagreeing_scenario,
        ],
    );
}

/// A minimal replica model for the guard schedule of Section 21.6: phases
/// of commands at one replica, stepping through leader evidence with the
/// guards enforced or deliberately removed.
#[derive(Serialize)]
struct GuardTrace {
    name: &'static str,
    guards_enforced: bool,
    steps: Vec<String>,
    violation_at_step: Option<usize>,
    oracle_finding: Option<String>,
}

fn run_guard_schedule(enforce: bool) -> GuardTrace {
    let (c1, c2) = (cmd(1), cmd(2));
    let mut phases: BTreeMap<CommandId, Phase> = BTreeMap::new();
    let mut trace = GuardTrace {
        name: "leader-evidence-before-dependency-readiness",
        guards_enforced: enforce,
        steps: Vec::new(),
        violation_at_step: None,
        oracle_finding: None,
    };
    // Step 1: c1's initialization is paused: a descriptor exists, no
    // payload (Start). Step 2: c2 (conflicting, depends on c1) is
    // pre-accepted. Step 3: the leader's proposal for c2 arrives with
    // deps [c1] -> ACCEPT requires c1 in ACCEPT/COMMIT. Step 4: quorum
    // for c2 -> COMMIT requires c1 committed.
    phases.insert(c1, Phase::Start);
    trace
        .steps
        .push("c1 descriptor without payload (Start)".into());
    phases.insert(c2, Phase::PreAccept);
    trace.steps.push("c2 pre-accepted with deps [c1]".into());
    let phase_of = |m: &BTreeMap<CommandId, Phase>, c: &CommandId| m.get(c).copied();
    let accept = guard_accept(&[c1], |c| phase_of(&phases, c));
    trace.steps.push(format!(
        "leader proposal for c2: guard_accept -> {accept:?}"
    ));
    if enforce {
        if accept.is_err() {
            trace.violation_at_step = Some(3);
            return trace;
        }
    } else {
        phases.insert(c2, Phase::Accept);
        trace.steps.push("guard removed: c2 -> Accept".into());
    }
    let commit = guard_commit(&[c1], |c| phase_of(&phases, c));
    trace
        .steps
        .push(format!("quorum for c2: guard_commit -> {commit:?}"));
    if !enforce {
        phases.insert(c2, Phase::Commit);
        trace.steps.push("guard removed: c2 -> Commit".into());
    }
    // The oracle: no command may be COMMIT while a direct dependency is
    // below ACCEPT at this replica.
    for (c, p) in &phases {
        if *p >= Phase::Commit {
            let deps = if *c == c2 { vec![c1] } else { vec![] };
            for d in deps {
                if phases.get(&d).copied().unwrap_or(Phase::Start) < Phase::Accept {
                    trace.oracle_finding = Some(format!(
                        "{c:?} committed while dependency {d:?} is {:?}",
                        phases[&d]
                    ));
                }
            }
        }
    }
    trace
}

#[test]
fn guards_reject_premature_phases_and_the_oracle_detects_their_removal() {
    let enforced = run_guard_schedule(true);
    assert_eq!(enforced.violation_at_step, Some(3));
    assert!(enforced.oracle_finding.is_none());
    let removed = run_guard_schedule(false);
    assert_eq!(removed.violation_at_step, None);
    assert!(
        removed.oracle_finding.is_some(),
        "the oracle must detect the removed guard"
    );
    // Unknown dependency (a pending-ingress placeholder that was never
    // registered) is a distinct violation.
    assert_eq!(
        guard_accept(&[cmd(7)], |_| None),
        Err(GuardViolation::DependencyUnknown { dep: cmd(7) })
    );
    fixture(
        "guard_removed_counterexample.json",
        &vec![enforced, removed],
    );
}

#[test]
fn quorum_policy_matches_the_design_table() {
    // 3 voters: slow 2, C2 fast 2, C1 fast 3. 5 voters: 3, 3, 4.
    for (n, slow, c2, c1) in [(3u8, 2usize, 2usize, 3usize), (5, 3, 3, 4)] {
        let fast: Vec<u8> = (0..c2 as u8).collect();
        let cfg = config(n, 0, &fast, 1);
        assert_eq!(cfg.slow_size(), slow);
        assert_eq!(cfg.fast_size(), c2);
        let c1cfg = BallotConfiguration::c1(
            ConfigurationEpoch::new(1).unwrap(),
            ballot(1, 0),
            (0..n).map(r).collect(),
        )
        .unwrap();
        assert_eq!(c1cfg.fast_size(), c1);
        assert!(c1cfg.fast_quorums_intersect_in_majority());
    }
    // A fast set without the leader, of the wrong size, or with a
    // non-voter is refused; so is a leader outside the voters.
    let epoch = ConfigurationEpoch::new(1).unwrap();
    let voters: BTreeSet<ReplicaId> = (0..3).map(r).collect();
    assert_eq!(
        BallotConfiguration::c2(epoch, ballot(1, 0), voters.clone(), [r(1), r(2)].into()),
        Err(coord_consensus::ConfigurationError::FastSetExcludesLeader)
    );
    assert_eq!(
        BallotConfiguration::c2(
            epoch,
            ballot(1, 0),
            voters.clone(),
            [r(0), r(1), r(2)].into()
        ),
        Err(coord_consensus::ConfigurationError::FastSetNotMajority)
    );
    assert_eq!(
        BallotConfiguration::c2(epoch, ballot(1, 0), voters.clone(), [r(0), r(9)].into()),
        Err(coord_consensus::ConfigurationError::FastSetNotVoters)
    );
    assert_eq!(
        BallotConfiguration::c2(epoch, ballot(1, 9), voters, [r(9), r(0)].into()),
        Err(coord_consensus::ConfigurationError::LeaderNotVoter)
    );
}

#[test]
fn publication_obligations_follow_the_durability_table() {
    use coord_consensus::{DurableRecord, Publication};
    assert!(
        Publication::FastAck
            .requires()
            .contains(&DurableRecord::Vote)
    );
    assert!(
        Publication::FastAck
            .requires()
            .contains(&DurableRecord::PathEvidence)
    );
    assert!(
        Publication::PromiseOrRecoveryResponse
            .requires()
            .contains(&DurableRecord::RecoveryStateAtCut)
    );
    assert!(
        Publication::SlowAck
            .requires()
            .contains(&DurableRecord::AdoptedLeaderOrder)
    );
    assert!(
        Publication::FinalizedResult
            .requires()
            .contains(&DurableRecord::ApplicationOutcome)
    );
    assert!(
        Publication::CheckpointReady
            .requires()
            .contains(&DurableRecord::RecoveryFloor)
    );
    assert_eq!(
        Publication::LeaderReply.requires(),
        &[DurableRecord::ProposalState]
    );
}

#[test]
fn decoded_configurations_are_validated_like_constructed_ones() {
    // A five-voter C2 configuration whose fast set is the leader alone
    // would make a single acknowledgement a fast quorum; the constructor
    // rejects it and so does decoding the same shape.
    let voters: BTreeSet<ReplicaId> = (0..5).map(r).collect();
    let leader_only: BTreeSet<ReplicaId> = BTreeSet::from([r(0)]);
    assert_eq!(
        BallotConfiguration::c2(
            ConfigurationEpoch::new(1).unwrap(),
            ballot(1, 0),
            voters.clone(),
            leader_only.clone(),
        )
        .unwrap_err(),
        coord_consensus::ConfigurationError::FastSetNotMajority
    );
    let good = config(5, 0, &[0, 1, 2], 1);
    let encoded = serde_json::to_value(&good).unwrap();
    let decoded: BallotConfiguration = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(decoded, good);
    let mut forged = encoded;
    forged["fast_set"] = serde_json::to_value(&leader_only).unwrap();
    let err = serde_json::from_value::<BallotConfiguration>(forged).unwrap_err();
    assert!(err.to_string().contains("FastSetNotMajority"), "{err}");
    let mut stranger = serde_json::to_value(&good).unwrap();
    stranger["fast_set"] = serde_json::to_value(BTreeSet::from([r(0), r(1), r(9)])).unwrap();
    assert!(serde_json::from_value::<BallotConfiguration>(stranger).is_err());
}

/// Checklist P5/P6 (task-d19): a fast-set member's fast acknowledgement
/// does not count toward the slow majority, and a slow decision made of
/// adoptions survives any recovering majority with its dependencies.
///
/// Five voters, fast set {r0, r1, r2}. Counting r1's fast acknowledgement
/// as an adoption made x learned from r0, r1 and r3; then r2, recovering
/// from r1, r2 and r4, held only r1's PRE-ACCEPT and re-proposed x with
/// new dependencies, although the collector may already have released it.
#[test]
fn a_slow_decision_counting_a_fast_ack_survives_recovery() {
    let src = BallotConfiguration::c2_default(
        ConfigurationEpoch::new(1).unwrap(),
        ballot(0, 0),
        (0..5).map(r).collect(),
    )
    .unwrap();
    // Fast set of ballot 0 is {r0, r1, r2}.
    let b0 = ballot(0, 0);
    let (y, x) = (cmd(0), cmd(1));
    let mut set = VoteSet::new(src.clone(), x);
    set.add(fast(0, b0, x, &[y], 7, Some(1))).unwrap();
    // r1, a fast-set member, pre-accepted x with the leader's dependencies
    // but another path: no fast decision, and no adoption either.
    set.add(fast(1, b0, x, &[y], 9, None)).unwrap();
    set.add(slow(3, b0, x)).unwrap();
    assert_eq!(
        set.learned(),
        None,
        "a fast acknowledgement counted as an adoption"
    );
    assert_eq!(set.learned_slow(), None);
    // r1 adopts, and r1 holds x at ACCEPT; with the leader's own adoption,
    // its acceptance row durable, x is learned (task-d19).
    set.add(slow(1, b0, x)).unwrap();
    assert_eq!(set.learned(), None, "the leader's proposal counted");
    set.add(slow(0, b0, x)).unwrap();
    assert_eq!(set.learned(), Some(Learned::Slow { deps: vec![y] }));
    // r0 and r3 are gone. r2 leads ballot 1 and hears r1, r2 and r4: the
    // one member of the deciding quorum it hears is r1, at ACCEPT.
    let cfg = BallotConfiguration::c2_default(
        ConfigurationEpoch::new(1).unwrap(),
        ballot(1, 2),
        (0..5).map(r).collect(),
    )
    .unwrap();
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![entry(y, Phase::Accept, &[]), entry(x, Phase::Accept, &[y])],
        ),
        report_for(2, ballot(1, 2), 0, vec![entry(y, Phase::Accept, &[])]),
        report_for(4, ballot(1, 2), 0, vec![entry(y, Phase::Accept, &[])]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    let kept = decision.entries.get(&x);
    assert!(
        kept.is_some_and(|e| e.deps == vec![y]),
        "x was learned with deps [y] but recovery selected {kept:?}, reproposed {:?}",
        decision.reproposed
    );
}

/// What one non-leader voter of the source ballot did with x.
#[derive(Clone, Copy, Debug)]
enum XState {
    /// Nothing reached it.
    None,
    /// Pre-accepted x with the leader's dependencies (`true`) or others.
    Pre(bool),
    /// Adopted the leader's proposal, after a fast acknowledgement with
    /// the leader's dependencies, with others, or none.
    Adopted(Option<bool>),
}

const X_STATES: [XState; 6] = [
    XState::None,
    XState::Pre(true),
    XState::Pre(false),
    XState::Adopted(None),
    XState::Adopted(Some(true)),
    XState::Adopted(Some(false)),
];

/// task-d19's bounded model, joining learning with selection at three and
/// five voters: every combination of what the non-leaders did with one
/// command x, whose leader ordered it after y, and of whether the leader's
/// own acceptance row became durable; for every combination whose vote
/// set learns x, every majority of reports, under every new leader among
/// them, selects x with the learned dependencies.
///
/// A leader whose acceptance row is not durable reports x at PRE-ACCEPT,
/// as a restarted leader does when a crash lost that batch: its proposal
/// row is all it holds. Counting the proposal toward the slow majority
/// fails here (the Codex case on #116).
#[test]
fn every_learned_decision_is_selected_by_every_recovering_majority() {
    let (y, x) = (cmd(0), cmd(1));
    let leader_deps = vec![y];
    let other_deps: Vec<CommandId> = Vec::new();
    let mut checked = 0u32;
    for n in [3u8, 5] {
        let src = BallotConfiguration::c2_default(
            ConfigurationEpoch::new(1).unwrap(),
            ballot(0, 0),
            (0..n).map(r).collect(),
        )
        .unwrap();
        let others = usize::from(n - 1);
        let combos = X_STATES.len().pow(others as u32);
        for (code, leader_adopted) in
            (0..combos).flat_map(|code| [false, true].map(|adopted| (code, adopted)))
        {
            let mut states = Vec::new();
            let mut c = code;
            for _ in 0..others {
                states.push(X_STATES[c % X_STATES.len()]);
                c /= X_STATES.len();
            }
            let b0 = ballot(0, 0);
            let mut set = VoteSet::new(src.clone(), x);
            set.add(fast(0, b0, x, &leader_deps, 7, Some(1))).unwrap();
            if leader_adopted {
                set.add(slow(0, b0, x)).unwrap();
            }
            for (i, s) in states.iter().enumerate() {
                let replica = (i + 1) as u8;
                let fast_eligible = src.fast_eligible(&r(replica));
                let pre = match s {
                    XState::Pre(same) | XState::Adopted(Some(same)) => Some(*same),
                    _ => None,
                };
                if let (Some(same), true) = (pre, fast_eligible) {
                    let (deps, path) = if same {
                        (&leader_deps, 7)
                    } else {
                        (&other_deps, 9)
                    };
                    set.add(fast(replica, b0, x, deps, path, None)).unwrap();
                }
                if matches!(s, XState::Adopted(_)) {
                    set.add(slow(replica, b0, x)).unwrap();
                }
            }
            let Some(learned) = set.learned() else {
                continue;
            };
            let entry_of = |replica: u8| -> Option<ReportEntry> {
                if replica == 0 {
                    let phase = if leader_adopted {
                        Phase::Accept
                    } else {
                        Phase::PreAccept
                    };
                    return Some(entry(x, phase, &leader_deps));
                }
                match states[usize::from(replica) - 1] {
                    XState::None => None,
                    XState::Pre(true) => Some(entry(x, Phase::PreAccept, &leader_deps)),
                    XState::Pre(false) => Some(entry(x, Phase::PreAccept, &other_deps)),
                    XState::Adopted(_) => Some(entry(x, Phase::Accept, &leader_deps)),
                }
            };
            for mask in 0u32..(1 << n) {
                let members: Vec<u8> = (0..n).filter(|i| mask & (1 << i) != 0).collect();
                if members.len() < src.slow_size() {
                    continue;
                }
                for &new_leader in &members {
                    let cfg = BallotConfiguration::c2_default(
                        ConfigurationEpoch::new(1).unwrap(),
                        ballot(1, new_leader),
                        (0..n).map(r).collect(),
                    )
                    .unwrap();
                    let reports: Vec<RecoveryReport> = members
                        .iter()
                        .map(|&m| {
                            let mut entries = vec![entry(y, Phase::Accept, &[])];
                            entries.extend(entry_of(m));
                            report_for(m, ballot(1, new_leader), 0, entries)
                        })
                        .collect();
                    let decision = select(&cfg, &reports).unwrap_or_else(|e| {
                        panic!(
                            "n={n} leader_adopted={leader_adopted} states={states:?} \
                             members={members:?}: {e:?}"
                        )
                    });
                    if matches!(learned, Learned::Fast { .. }) {
                        assert_never_dropped(
                            &cfg,
                            &reports,
                            &Executed(Vec::new()),
                            &decision,
                            &[x],
                        );
                    }
                    let kept = decision.entries.get(&x);
                    assert!(
                        kept.is_some_and(|e| e.deps == learned.deps()),
                        "n={n} leader_adopted={leader_adopted} states={states:?} learned \
                         {learned:?}, members {members:?} under r{new_leader} selected {kept:?}"
                    );
                    checked += 1;
                }
            }
        }
    }
    assert!(checked > 1000, "{checked}");
}

/// A pre-accept as a reporter holds it: `path` is set apart from `deps`,
/// as a follower's may be once the leader's path was recorded for it.
fn pre_accept_with(c: CommandId, deps: &[CommandId], path: u8) -> ReportEntry {
    ReportEntry {
        path: Digest32([path; 32]),
        paths: vec![(b"*".to_vec(), Digest32([path; 32]))],
        ..entry(c, Phase::PreAccept, deps)
    }
}

/// task-d34 (found by the protocol simulator): a fast acknowledgement with
/// the leader's path but other dependencies decides nothing fast.
///
/// A follower that received the leader's proposal before the payload has
/// the leader's digests in its logs; when the payload arrives, its fast
/// acknowledgement carries the leader's path and its own local
/// dependencies. Counting the path alone learned the command fast with the
/// leader's dependencies, which no member of the fast quorum recorded.
#[test]
fn a_fast_acknowledgement_with_the_leaders_path_and_other_dependencies_decides_nothing() {
    let cfg = config(3, 0, &[0, 1], 0);
    let b0 = ballot(0, 0);
    let (x, y, z) = (cmd(1), cmd(2), cmd(3));
    let mut set = VoteSet::new(cfg, x);
    set.add(fast(0, b0, x, &[y], 7, Some(1))).unwrap();
    set.add(fast(1, b0, x, &[z], 7, None)).unwrap();
    assert_eq!(set.learned(), None);
    // With the leader's dependencies too, it is a fast decision.
    let mut set = VoteSet::new(config(3, 0, &[0, 1], 0), x);
    set.add(fast(0, b0, x, &[y], 7, Some(1))).unwrap();
    set.add(fast(1, b0, x, &[y], 7, None)).unwrap();
    assert_eq!(set.learned(), Some(Learned::Fast { deps: vec![y] }));
}

/// task-d62: a command decided on the slow path is classified by what the
/// fast path lacked when it is read. Five voters, the fast set the leader
/// and voters 1 and 2, the slow quorum three adoptions.
#[test]
fn a_slow_decision_says_why_the_fast_path_missed_it() {
    let b0 = ballot(0, 0);
    let (x, y, z) = (cmd(1), cmd(2), cmd(3));
    let decided = |acks: &[Vote]| {
        let mut set = VoteSet::new(config(5, 0, &[0, 1, 2], 0), x);
        set.add(fast(0, b0, x, &[y], 7, Some(1))).unwrap();
        for replica in [0, 3, 4] {
            set.add(slow(replica, b0, x)).unwrap();
        }
        for ack in acks {
            set.add(ack.clone()).unwrap();
        }
        set
    };
    // Nothing from the fast set: the acknowledgements it needed are
    // missing, and one alone that agrees still leaves one missing.
    assert_eq!(decided(&[]).missed_fast(), Some(MissedFast::Missing));
    let agrees = fast(1, b0, x, &[y], 7, None);
    assert_eq!(
        decided(core::slice::from_ref(&agrees)).missed_fast(),
        Some(MissedFast::Missing)
    );
    // One that disagrees leaves too few to make up the quorum: its path,
    // or with the path, its dependencies, decided it.
    let other_path = fast(2, b0, x, &[y], 8, None);
    assert_eq!(
        decided(&[agrees.clone(), other_path.clone()]).missed_fast(),
        Some(MissedFast::Path)
    );
    let other_deps = fast(2, b0, x, &[z], 7, None);
    assert_eq!(
        decided(&[agrees.clone(), other_deps]).missed_fast(),
        Some(MissedFast::Deps)
    );
    // A path that disagrees is named before dependencies that do.
    assert_eq!(
        decided(&[fast(1, b0, x, &[z], 7, None), other_path]).missed_fast(),
        Some(MissedFast::Path)
    );
    // Both agreed, after the slow quorum: the slow path completed first.
    let set = decided(&[agrees, fast(2, b0, x, &[y], 7, None)]);
    assert_eq!(set.learned(), Some(Learned::Fast { deps: vec![y] }));
    assert_eq!(set.missed_fast(), Some(MissedFast::SlowFirst));
    // No leader proposal: nothing to compare with.
    let set = VoteSet::new(config(5, 0, &[0, 1, 2], 0), x);
    assert_eq!(set.missed_fast(), None);
}

/// task-d34 (found by the protocol simulator): the source leader's own
/// report is one of the fast-set members' for the possible-fast rule.
///
/// The leader's reply to the frontend waits for its proposal batch, which
/// records the command at PRE-ACCEPT; its own ACCEPT row is a later batch.
/// A leader that crashed between the two reported the command at
/// PRE-ACCEPT, and a selection that heard it skipped the possible-fast
/// rule altogether, re-proposing a command the collector had learned fast.
#[test]
fn a_fast_decision_survives_a_leader_that_crashed_before_its_accept_row() {
    let cfg = config(3, 1, &[1, 2], 1);
    let x = cmd(1);
    let reports = vec![
        report_for(0, ballot(1, 1), 0, vec![pre_accept_with(x, &[], 7)]),
        report_for(1, ballot(1, 1), 0, vec![pre_accept_with(x, &[], 7)]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&x).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![])),
        "reproposed {:?}",
        decision.reproposed
    );
}

/// task-d34 (found by the protocol simulator): fast-set members that agree
/// on a path but not on the dependencies make no possible-fast candidate.
#[test]
fn members_agreeing_on_a_path_but_not_on_dependencies_decide_nothing_fast() {
    let cfg = config(5, 3, &[3, 4, 0], 1);
    let (x, y, z) = (cmd(1), cmd(2), cmd(3));
    // Ballot 0's fast set is {r0, r1, r2}. r1 and r2 pre-accepted x with
    // one path and different dependencies; nothing else distinguishes
    // them. The rule used to take the first member's order.
    let reports = vec![
        report_for(
            1,
            ballot(1, 3),
            0,
            vec![entry(y, Phase::Accept, &[]), pre_accept_with(x, &[y], 9)],
        ),
        report_for(2, ballot(1, 3), 0, vec![pre_accept_with(x, &[z], 9)]),
        report_for(3, ballot(1, 3), 0, vec![entry(y, Phase::Accept, &[])]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(
        !decision.entries.contains_key(&x),
        "{:?}",
        decision.entries.get(&x)
    );
    assert!(decision.reproposed.contains(&x));
}

/// task-d34 (found by the protocol simulator): a candidate is not kept
/// when a conflicting command accepted at the source ballot, and not
/// ordered after it, is absent from the member's records.
///
/// The member's order never placed that command, so its path for the
/// candidate cannot be the leader's. The check used to look the command's
/// keys up in the member's own records, found none, and let the candidate
/// through with the member's dependencies, ahead of a decided command.
#[test]
fn a_candidate_its_member_ordered_without_an_accepted_command_is_not_kept() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (a, f, x) = (cmd(1), cmd(2), cmd(3));
    let reports = vec![
        // r1, in ballot 0's fast set, pre-accepted x after a and never
        // held f.
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![entry(a, Phase::Commit, &[]), pre_accept_with(x, &[a], 5)],
        ),
        // r2 committed f after a at the source ballot.
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![entry(a, Phase::Commit, &[]), entry(f, Phase::Commit, &[a])],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(
        !decision.entries.contains_key(&x),
        "{:?}",
        decision.entries.get(&x)
    );
    assert!(decision.reproposed.contains(&x));
}

/// Nor for a command accepted at the source ballot that its member
/// executed and forgot, where its own order put that command before the
/// candidate (task-d34, #118 item 5).
///
/// r1 executed a, then f, and retired both; x, pre-accepted after f,
/// names f. Its records hold neither, but x's dependencies place f before
/// x, and the selection decided a before f. Dropping x here would
/// re-propose a command that may have been decided fast, which is the
/// unsafe direction.
#[test]
fn a_candidate_whose_member_forgot_an_at_source_command_it_ordered_first_is_kept() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (a, f, x) = (cmd(1), cmd(2), cmd(3));
    let reports = vec![
        // r1, in ballot 0's fast set, executed and retired a and f.
        report_for(1, ballot(1, 2), 0, vec![pre_accept_with(x, &[f], 5)]),
        // r2 committed f after a at the source ballot.
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![entry(a, Phase::Commit, &[]), entry(f, Phase::Commit, &[a])],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![f]),
        "reproposed {:?}",
        decision.reproposed
    );
    // A command the member no longer holds is evidence only for what the
    // selection decided before it: f after a says nothing of g.
    let g = cmd(4);
    let reports = vec![
        report_for(1, ballot(1, 2), 0, vec![pre_accept_with(x, &[f], 5)]),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![
                entry(a, Phase::Commit, &[]),
                entry(f, Phase::Commit, &[a]),
                entry(g, Phase::Commit, &[a]),
            ],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(!decision.entries.contains_key(&x));
    assert!(decision.reproposed.contains(&x));
}

/// A command adopted after a candidate that follows another candidate is
/// ordered after both by the selection (#130 review). The selection's
/// order was read through the adopted entries alone: a, adopted after y,
/// was not seen to follow x through y, so x was judged against a as if
/// the selection placed a before it, and dropped with y after it.
///
/// r1, in ballot 0's fast set, pre-accepted x after w and y after x; r2
/// accepted a after y.
#[test]
fn a_command_adopted_after_a_candidate_follows_what_that_candidate_follows() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (w, x, y, a) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(w, Phase::Commit, &[]),
                pre_accept_with(x, &[w], 5),
                pre_accept_with(y, &[x], 6),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![entry(w, Phase::Commit, &[]), entry(a, Phase::Accept, &[y])],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![w]),
        "reproposed {:?}",
        decision.reproposed
    );
    assert_eq!(
        decision.entries.get(&y).map(|e| e.deps.clone()),
        Some(vec![x]),
        "reproposed {:?}",
        decision.reproposed
    );
    assert!(decision.reproposed.is_empty(), "{:?}", decision.reproposed);
}

/// A member's order is read through what the selection decided, not
/// through the member's stale record of it (task-d33, protocol_sim row 10,
/// five voters, seed 67).
///
/// r1, in ballot 0's fast set, pre-accepted d after a, a after w, and c
/// after d. r2 holds d committed after w, and a accepted after d. Read
/// over r1's records, c's closure reached a through d, so a passed as
/// ordered before c. But d executes after w, not after a: the selection
/// kept c after d beside a after d, two commands of one key that neither
/// orders, and the voters executed them in different orders.
#[test]
fn a_candidate_is_not_ordered_after_an_adopted_command_through_a_stale_record() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (w, d, a, c) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(w, Phase::Commit, &[]),
                pre_accept_with(d, &[a], 5),
                pre_accept_with(a, &[w], 6),
                pre_accept_with(c, &[d], 7),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![
                entry(w, Phase::Commit, &[]),
                entry(d, Phase::Commit, &[w]),
                entry(a, Phase::Accept, &[d]),
            ],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    let after_d: Vec<CommandId> = decision
        .entries
        .values()
        .filter(|e| e.deps == vec![d])
        .map(|e| e.command)
        .collect();
    assert!(
        after_d.len() <= 1,
        "two commands follow d unordered: {after_d:?}, reproposed {:?}",
        decision.reproposed
    );
    assert!(
        decision.reproposed.contains(&c),
        "{:?}",
        decision.entries.get(&c)
    );
}

/// The same check does not drop a candidate for a decision of an earlier
/// ballot its member executed and forgot (task-d34).
#[test]
fn a_candidate_whose_member_forgot_an_earlier_ballots_decision_is_kept() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (b, a, x) = (cmd(1), cmd(2), cmd(3));
    let reports = vec![
        // r1 synchronized ballot 1 (led by r0; fast set {r0, r1}), forgot
        // b, committed a, and pre-accepted x after a.
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![entry(a, Phase::Commit, &[b]), pre_accept_with(x, &[a], 5)],
        ),
        // r2 is behind at ballot 0 and reports b committed there.
        report_for(2, ballot(2, 2), 0, vec![entry(b, Phase::Commit, &[])]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![a]),
        "reproposed {:?}",
        decision.reproposed
    );
}

/// Recovery reads the source ballot's fast set from its configuration
/// where it is known (task-d31). Ballot 0 ran with the fast set {r0, r2},
/// not the default {r0, r1}: r2's pre-acceptance may be a fast decision,
/// which the default rule, looking at r1 instead, would re-propose.
#[test]
fn possible_fast_decisions_follow_the_source_ballots_own_fast_set() {
    let cfg = config(3, 1, &[1, 0], 1);
    let source = config(3, 0, &[0, 2], 0);
    let c1 = cmd(1);
    let reports = vec![
        report_for(1, ballot(1, 1), 0, vec![]),
        report_for(2, ballot(1, 1), 0, vec![entry(c1, Phase::PreAccept, &[])]),
    ];
    let known = coord_consensus::select_from(
        &cfg,
        &reports,
        |_, _| false,
        |b| (*b == source.ballot()).then(|| source.clone()),
    )
    .unwrap();
    assert_eq!(
        known.entries.get(&c1).map(|e| e.phase),
        Some(Phase::Accept),
        "a possible fast decision of the source ballot was not kept: {known:?}"
    );
    assert!(known.reproposed.is_empty());
    // Under the default fast set r1 is the member heard, and it holds
    // nothing: the command is re-proposed.
    let default = select(&cfg, &reports).unwrap();
    assert!(!default.entries.contains_key(&c1));
    assert_eq!(default.reproposed, BTreeSet::from([c1]));
    // A configuration of another ballot, epoch or voter set is not taken
    // for the source's.
    let other = config(3, 0, &[0, 2], 7);
    let ignored =
        coord_consensus::select_from(&cfg, &reports, |_, _| false, |_| Some(other.clone()))
            .unwrap();
    assert_eq!(ignored, default);
}

/// Under C1 a fast quorum is any `fast_size` voters with the leader, not a
/// fixed set (task-d31, Codex review on #127). With five voters it is any
/// four with r0. Reports from r0, r1 and r2 where r0 and r1 pre-accepted x
/// alike and r2 holds nothing: {r0, r1, r3, r4} may have decided x fast,
/// and r2 was simply outside that quorum. Requiring every reporting
/// member to agree re-proposed a command that may have been learned.
#[test]
fn a_c1_candidate_needs_only_the_members_a_fast_quorum_could_not_miss() {
    let cfg = config(5, 1, &[1, 0, 2], 1);
    let source = BallotConfiguration::c1(
        ConfigurationEpoch::new(1).unwrap(),
        ballot(0, 0),
        (0..5).map(r).collect(),
    )
    .unwrap();
    let under_c1 = |reports: &[RecoveryReport]| {
        coord_consensus::select_from(
            &cfg,
            reports,
            |_, _| false,
            |b| (*b == source.ballot()).then(|| source.clone()),
        )
        .unwrap()
    };
    let x = cmd(1);
    let held = |replica| report_for(replica, ballot(1, 1), 0, vec![pre_accept_with(x, &[], 5)]);
    let empty = |replica| report_for(replica, ballot(1, 1), 0, vec![]);

    // Two of three reporters agree, one of them the leader: kept.
    let decision = under_c1(&[held(0), held(1), empty(2)]);
    assert_eq!(
        decision.entries.get(&x).map(|e| e.phase),
        Some(Phase::Accept),
        "{decision:?}"
    );
    // Without the leader's report, two agreeing members still fit a fast
    // quorum with the two that did not report.
    let decision = under_c1(&[held(1), held(2), empty(3)]);
    assert!(decision.entries.contains_key(&x), "{decision:?}");
    // The leader is in every fast quorum: its report without x rules a
    // fast decision out.
    let decision = under_c1(&[empty(0), held(1), held(2)]);
    assert!(!decision.entries.contains_key(&x));
    assert!(decision.reproposed.contains(&x));
    // One agreeing member of three reports cannot be a fast quorum's share.
    let decision = under_c1(&[held(1), empty(2), empty(3)]);
    assert!(!decision.entries.contains_key(&x));
    assert!(decision.reproposed.contains(&x));
}

/// task-d33 (found by the protocol simulator's row 14): a member's own
/// path for an ancestor is no evidence against its path for the
/// candidate.
///
/// r1, in ballot 0's fast set, pre-accepted a with a path of its own; the
/// leader ordered a otherwise and a was accepted slowly. A leader
/// synchronization then re-based r1's log, so r1's pre-acceptance of x
/// after a carried the leader's path, and r0 and r1 decided x fast. r1's
/// record of a still holds the path it was pre-accepted with. Requiring
/// it to equal the selected path re-proposed x, and the new ballot
/// executed x after another dependency: two decisions of one command.
#[test]
fn a_candidate_is_kept_when_its_member_pre_accepted_an_ancestor_on_its_own_path() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (a, x) = (cmd(1), cmd(2));
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                pre_accept_with(a, &[], 0x11),
                pre_accept_with(x, &[a], 0x33),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![entry(a, Phase::Accept, &[]), pre_accept_with(x, &[a], 0x33)],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![a]),
        "reproposed {:?}",
        decision.reproposed
    );
    // The order is still checked: a member that did not order a before x
    // cannot have decided x fast with the leader, which ordered a.
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![pre_accept_with(a, &[], 0x11), pre_accept_with(x, &[], 0x33)],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![entry(a, Phase::Accept, &[]), pre_accept_with(x, &[], 0x33)],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(decision.reproposed.contains(&x));
}

/// task-d33 (protocol_sim row 14, three voters, seed 79): a member's
/// closure of a candidate stops at a command it executed and retired, so
/// a conflicting command it still holds, which the selection orders
/// before that one, is in neither the closure nor after the candidate. It
/// was executed there before the retired command, so before the
/// candidate: no evidence against the member's path.
#[test]
fn a_candidate_is_kept_when_a_held_command_precedes_one_its_member_retired() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (y, f, x) = (cmd(1), cmd(2), cmd(3));
    let reports = vec![
        // r1, in ballot 0's fast set, executed y then f and retired f; it
        // still holds y.
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![entry(y, Phase::Commit, &[]), pre_accept_with(x, &[f], 5)],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![entry(y, Phase::Commit, &[]), entry(f, Phase::Commit, &[y])],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![f]),
        "reproposed {:?}",
        decision.reproposed
    );
    // Held and ordered by nothing before x: still evidence against it.
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![entry(y, Phase::Commit, &[]), pre_accept_with(x, &[f], 5)],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![entry(y, Phase::Commit, &[]), entry(f, Phase::Commit, &[])],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(decision.reproposed.contains(&x));
}

/// task-d33 (protocol_sim row 4, three voters, seed 85): the source
/// leader re-proposed f, which no quorum accepted, and x was decided fast
/// after it. The member holds f as its Sync demoted it; that is no
/// evidence against x, which is kept with f as its dependency while f is
/// re-proposed.
#[test]
fn a_candidate_is_kept_over_a_dependency_a_sync_demoted() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (f, x) = (cmd(1), cmd(2));
    let demoted = ReportEntry {
        path: coord_consensus::demoted_path(),
        paths: vec![],
        ..entry(f, Phase::PreAccept, &[])
    };
    let reports = vec![
        // r1 synchronized ballot 1 (led by r0; fast set {r0, r1}).
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![demoted.clone(), pre_accept_with(x, &[f], 5)],
        ),
        report_for(2, ballot(2, 2), 0, vec![]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![f]),
        "reproposed {:?}",
        decision.reproposed
    );
    assert!(decision.reproposed.contains(&f));
    // So is a dependency the member holds with its own path, which no
    // one decided (protocol_sim row 10, three voters, seed 31): the
    // leader proposes x with the dependencies it knows, decided or not.
    let undecided = ReportEntry {
        payload_present: false,
        ..pre_accept_with(f, &[], 9)
    };
    let reports = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![undecided, pre_accept_with(x, &[f], 5)],
        ),
        report_for(2, ballot(2, 2), 0, vec![]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![f])
    );
    assert!(decision.reproposed.contains(&f));
}

/// task-d33 (protocol_sim row 10, three voters, seed 31): x was decided
/// fast after d, which no ballot decided; the source leader accepted d
/// after an adopted command a, but the member still holds its own
/// pre-acceptance of d, which names nothing. Walked over the member's
/// records, x's closure missed a, and x was dropped and re-proposed under
/// other dependencies than the ones it was learned with. d is re-proposed
/// after the recovered order, a among it, and x after d: x follows a
/// whatever the member's stale record of d says.
///
/// d is a candidate too, and is dropped: its record says nothing orders it
/// after a. Judged while d was still a candidate, x failed as well; the
/// outcome must not depend on which of the two identities sorts first.
#[test]
fn a_candidate_after_an_undecided_command_is_kept_over_the_members_stale_record() {
    let cfg = config(3, 2, &[2, 0], 2);
    for (a, d, x) in [(cmd(1), cmd(2), cmd(3)), (cmd(1), cmd(3), cmd(2))] {
        let reports = vec![
            // r1 synchronized ballot 1 (led by r0; fast set {r0, r1}).
            report_for(
                1,
                ballot(2, 2),
                1,
                vec![
                    entry(a, Phase::Commit, &[]),
                    pre_accept_with(d, &[], 9),
                    pre_accept_with(x, &[d], 5),
                ],
            ),
            report_for(2, ballot(2, 2), 0, vec![entry(a, Phase::Commit, &[])]),
        ];
        let decision = select(&cfg, &reports).unwrap();
        assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
        assert_eq!(
            decision.entries.get(&x).map(|e| e.deps.clone()),
            Some(vec![d]),
            "reproposed {:?}",
            decision.reproposed
        );
        assert!(decision.reproposed.contains(&d));
        assert!(decision.entries.contains_key(&a));
    }
}

/// task-d33 (protocol_sim row 2, three voters, seed 3): a candidate that
/// follows a command the selection re-proposes is ordered after an
/// adopted command only when that command follows no re-proposal itself.
/// Here a, accepted at the source ballot, waits on d's re-proposal as x
/// does: both go after d, and nothing orders one after the other. The
/// member's own records do not put a before x either, so x is no fast
/// decision and is re-proposed.
#[test]
fn a_candidate_is_not_ordered_after_an_adopted_command_that_waits_on_the_same_reproposal() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (a, d, x) = (cmd(1), cmd(2), cmd(3));
    let undecided = ReportEntry {
        payload_present: false,
        ..pre_accept_with(d, &[], 9)
    };
    let reports = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![
                entry(a, Phase::Accept, &[d]),
                undecided,
                pre_accept_with(x, &[d], 5),
            ],
        ),
        report_for(2, ballot(2, 2), 0, vec![]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(decision.entries.contains_key(&a));
    assert!(
        decision.reproposed.contains(&x),
        "kept {:?}",
        decision.entries.get(&x)
    );
    // Nor when the member's record of d names a (row 3, seed 70): that
    // order runs through d, which is re-proposed under other
    // dependencies, and says nothing of a against x.
    let undecided = ReportEntry {
        payload_present: false,
        ..pre_accept_with(d, &[a], 9)
    };
    let reports = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![
                entry(a, Phase::Accept, &[d]),
                undecided,
                pre_accept_with(x, &[d], 5),
            ],
        ),
        report_for(2, ballot(2, 2), 0, vec![]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(
        decision.reproposed.contains(&x),
        "kept {:?}",
        decision.entries.get(&x)
    );
}

/// task-d71 (protocol_sim row 5, three voters, seed 822): a candidate and
/// an adopted command that wait last on different re-proposals are both
/// kept. x was decided fast after e, which no ballot decided, and a,
/// accepted at the source ballot, waits on d's re-proposal. The new
/// leader re-proposes d and e one after the other in identity order and
/// each entry right after the last one it waits on, so the re-proposal
/// between them chains a and x whichever sorts first, and neither can
/// have executed anywhere. Dropped, x was re-proposed under other
/// dependencies than the ones the frontend learned it with.
#[test]
fn a_candidate_is_kept_beside_an_adopted_command_that_waits_on_another_reproposal() {
    let cfg = config(3, 2, &[2, 0], 2);
    for (a, d, e, x) in [
        (cmd(1), cmd(2), cmd(3), cmd(4)),
        (cmd(1), cmd(3), cmd(2), cmd(4)),
    ] {
        let undecided = |c: CommandId, deps: &[CommandId]| ReportEntry {
            payload_present: false,
            ..pre_accept_with(c, deps, 9)
        };
        let reports = vec![
            report_for(
                1,
                ballot(2, 2),
                1,
                vec![
                    entry(a, Phase::Accept, &[d]),
                    undecided(d, &[]),
                    undecided(e, &[a]),
                    pre_accept_with(x, &[e], 5),
                ],
            ),
            report_for(2, ballot(2, 2), 0, vec![]),
        ];
        let decision = select(&cfg, &reports).unwrap();
        assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
        assert!(decision.entries.contains_key(&a));
        assert_eq!(
            decision.entries.get(&x).map(|e| e.deps.clone()),
            Some(vec![e]),
            "reproposed {:?}",
            decision.reproposed
        );
        assert!(decision.reproposed.contains(&d) && decision.reproposed.contains(&e));
    }
}

/// task-d71 (protocol_sim row 12, three voters, seed 387, without
/// catch-up): x follows d in the member's records, and the member, behind,
/// still holds its own pre-acceptance of d, which the candidate executed
/// long ago and forgot. No report holds d decided, so the selection
/// re-proposes d; but the new leader does not chain a command it executed
/// after the recovered order, and x went out with d alone behind it, on no
/// order against a, which the candidate executed after d. A command the
/// candidate decided is no re-proposal x waits on: x is judged as any
/// candidate is, and a, which conflicts and which the member's order does
/// not put before x, rules it out.
#[test]
fn a_candidate_after_a_command_the_candidate_decided_is_not_ordered_by_its_reproposal() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (a, d, x) = (cmd(1), cmd(2), cmd(3));
    let reports = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![
                entry(a, Phase::Commit, &[]),
                pre_accept_with(d, &[], 9),
                pre_accept_with(x, &[d], 5),
            ],
        ),
        report_for(2, ballot(2, 2), 0, vec![entry(a, Phase::Commit, &[])]),
    ];
    let decided = |c: &CommandId| *c == d;
    let decision =
        coord_consensus::select_decided(&cfg, &reports, |_, _| false, |_| None, &decided).unwrap();
    assert!(decision.entries.contains_key(&a));
    assert!(
        decision.reproposed.contains(&x),
        "kept {:?}",
        decision.entries.get(&x)
    );
}

/// A decision of the fast path, as `FastDecision` of `recovery/fast.rs` says
/// it to Verus: `carried_on` by the later ballots, and voted for by `path`.
struct FastDecision {
    carried_on: SlowDecision,
    path: Digest32,
}

impl FastDecision {
    /// `FastDecision::recorded`, a premise of
    /// `theorem_a_fast_decision_survives`, asked of real reports: `None` if
    /// they don't meet it.
    fn recorded(
        &self,
        who: &impl coord_consensus::CandidateDecisions,
        reports: &[RecoveryReport],
        source: Ballot,
    ) -> Option<Recorded> {
        let slow = &self.carried_on;
        let set = |deps: &[CommandId]| deps.iter().copied().collect::<BTreeSet<_>>();
        let is_vote = |e: &ReportEntry| {
            e.phase == Phase::PreAccept
                && e.payload_present
                && e.path == self.path
                && e.path != coord_consensus::graph::demoted_path()
                && set(&e.deps) == set(&slow.deps)
                && e.admission == Some(slow.facts)
        };
        let shown = reports.iter().all(|r| {
            let of_it = || r.entries.iter().filter(|e| e.command == slow.command);
            let paid = of_it().any(|e| e.payload_present && e.admission == Some(slow.facts));
            let voted_in = of_it().all(|e| is_vote(e) || e.phase >= Phase::Accept);
            (!slow.voted.contains(&r.replica) || paid && (slow.ballot != source || voted_in))
                && (slow.ballot == source || r.committed_ballot != source || slow.held_in(r, false))
        });
        let recorded = slow.remembered(who, reports, shown)?;
        let known = matches!(recorded, Recorded::Executed | Recorded::Committed);
        (known || !who.decided(&slow.command)).then_some(recorded)
    }
}

/// What the order check of the possible fast decisions reads, as `Board` of
/// `recovery/order/proof.rs` says it to Verus, taken from the reports, the
/// candidate and the selection made of them.
struct Board<'a> {
    entries: BTreeMap<CommandId, &'a coord_consensus::SyncEntry>,
    from_below: BTreeSet<CommandId>,
    records: Vec<BTreeMap<CommandId, &'a ReportEntry>>,
    candidates: BTreeMap<CommandId, (&'a ReportEntry, usize)>,
    undecided: BTreeSet<CommandId>,
}

type Kept = BTreeSet<CommandId>;

impl<'a> Board<'a> {
    /// The board of the selection `decision` from `reports`, whose source
    /// ballot ran under its default configuration.
    fn of(
        config: &BallotConfiguration,
        reports: &'a [RecoveryReport],
        who: &impl coord_consensus::CandidateDecisions,
        decision: &'a coord_consensus::SyncDecision,
    ) -> Self {
        let source = decision.source_ballot;
        let voters = config.voters().clone();
        let ran_under = BallotConfiguration::c2_default(config.epoch(), source, voters).unwrap();
        let at_source = |r: &RecoveryReport| r.committed_ballot == source;
        let taken = |c: &CommandId, below: bool| {
            reports.iter().any(|r| {
                (below || at_source(r))
                    && r.entries.iter().any(|e| {
                        e.command == *c
                            && (e.phase >= Phase::Commit
                                || at_source(r) && e.phase >= Phase::Accept)
                    })
            })
        };
        let executed = |c: &CommandId| who.executed(c) != ExecutedFacts::No;
        let entries: BTreeMap<_, _> = decision
            .entries
            .iter()
            .filter(|(c, _)| taken(c, true) || executed(c))
            .map(|(c, e)| (*c, e))
            .collect();
        let from_below = entries
            .keys()
            .filter(|c| !taken(c, false))
            .copied()
            .collect();
        let mut records = Vec::new();
        for r in reports {
            let mut first = BTreeMap::new();
            for e in &r.entries {
                first.entry(e.command).or_insert(e);
            }
            records.push(first);
        }
        let members: Vec<usize> = (0..reports.len())
            .filter(|i| {
                at_source(&reports[*i]) && ran_under.fast_set().contains(&reports[*i].replica)
            })
            .collect();
        let deps = |e: &ReportEntry| e.deps.iter().copied().collect::<BTreeSet<_>>();
        let mut candidates = BTreeMap::new();
        if let Some(first) = members.first() {
            for (c, e) in &records[*first] {
                let votes = members.iter().all(|m| {
                    records[*m].get(c).is_some_and(|o| {
                        o.phase == Phase::PreAccept
                            && o.payload_present
                            && o.path == e.path
                            && o.admission == e.admission
                            && deps(o) == deps(e)
                    })
                });
                if votes
                    && e.path != coord_consensus::graph::demoted_path()
                    && !entries.contains_key(c)
                    && !who.decided(c)
                {
                    candidates.insert(*c, (*e, *first));
                }
            }
        }
        let undecided = records
            .iter()
            .flat_map(|records| records.keys())
            .filter(|c| !who.decided(c))
            .copied()
            .collect();
        Self {
            entries,
            from_below,
            records,
            candidates,
            undecided,
        }
    }

    fn held(&self, c: &CommandId) -> bool {
        self.undecided.contains(c)
            && self
                .records
                .iter()
                .any(|records| records.get(c).is_some_and(|e| e.phase < Phase::Commit))
    }

    fn reproposes(&self, m: usize, c: &CommandId) -> bool {
        self.undecided.contains(c)
            && self.records[m]
                .get(c)
                .map_or_else(|| self.held(c), |e| e.phase < Phase::Commit)
    }

    fn selection(&self, kept: &Kept, c: &CommandId) -> Option<Vec<CommandId>> {
        let entry = self.entries.get(c).map(|e| e.deps.clone());
        entry.or_else(|| {
            let (e, _) = self.candidates.get(c).filter(|_| kept.contains(c))?;
            Some(e.deps.clone())
        })
    }

    fn executed(&self, kept: &Kept, m: usize, c: &CommandId) -> Option<Vec<CommandId>> {
        if let Some(e) = self.entries.get(c) {
            return Some(e.deps.clone());
        }
        let own = self.records[m].get(c)?;
        (own.phase >= Phase::Accept || kept.contains(c) || self.undecided.contains(c))
            .then(|| own.deps.clone())
    }

    fn awaited(&self, kept: &Kept, m: usize, c: &CommandId) -> Option<Vec<CommandId>> {
        self.selection(kept, c).or_else(|| {
            let own = self.records[m].get(c)?;
            self.reproposes(m, c).then(|| own.deps.clone())
        })
    }

    /// What `from` reaches over `next`, found by adding until nothing is new.
    fn reach(
        from: &[CommandId],
        next: impl Fn(&CommandId) -> Option<Vec<CommandId>>,
    ) -> BTreeSet<CommandId> {
        let mut reached: BTreeSet<CommandId> = from.iter().copied().collect();
        loop {
            let more: BTreeSet<CommandId> = reached.iter().filter_map(&next).flatten().collect();
            if more.is_subset(&reached) {
                return reached;
            }
            reached.extend(more);
        }
    }

    /// What the selection orders before `x`.
    fn before(&self, kept: &Kept, x: &CommandId) -> BTreeSet<CommandId> {
        let from = self.selection(kept, x).unwrap_or_default();
        Self::reach(&from, |c| self.selection(kept, c))
    }

    /// The last command proposed again that `x` waits on.
    fn waits_last(&self, kept: &Kept, x: &CommandId) -> Option<CommandId> {
        self.before(kept, x)
            .into_iter()
            .rfind(|d| self.selection(kept, d).is_none() && self.held(d))
    }

    /// `Board::passes`. Every key is the one key here, so no two commands are
    /// without a conflict.
    fn passes(
        &self,
        who: &impl coord_consensus::CandidateDecisions,
        kept: &Kept,
        c: &CommandId,
    ) -> bool {
        let (e, m) = self.candidates[c];
        let before = self.before(kept, c);
        let selected = |d: &CommandId| self.selection(kept, d).is_some();
        let awaits: BTreeSet<CommandId> = Self::reach(&e.deps, |d| self.awaited(kept, m, d))
            .into_iter()
            .filter(|d| !selected(d) && self.reproposes(m, d))
            .collect();
        let order = Self::reach(&e.deps, |d| self.executed(kept, m, d));
        let put_before = |a: &CommandId| {
            order.iter().any(|d| {
                d == a
                    || who.executed_before(a, d)
                    || !self.records[m].contains_key(d)
                        && self.entries.contains_key(d)
                        && self.before(kept, d).contains(a)
            })
        };
        let agrees = |a: &CommandId| {
            self.before(kept, a).contains(c)
                || if awaits.is_empty() {
                    self.from_below.contains(a) && !self.records[m].contains_key(a) || put_before(a)
                } else {
                    let last = self.waits_last(kept, a);
                    before.contains(a) || last.is_none() || last != self.waits_last(kept, c)
                }
        };
        !before.contains(c) && self.entries.keys().all(agrees)
    }

    /// `Board::drops`: what a pass over `kept` drops.
    fn drops(&self, who: &impl coord_consensus::CandidateDecisions, kept: &Kept) -> Kept {
        let failing: Kept = kept
            .iter()
            .filter(|c| !self.passes(who, kept, c))
            .copied()
            .collect();
        let settled: Kept = failing
            .iter()
            .filter(|c| {
                let before = self.before(kept, c);
                !failing.iter().any(|x| x != *c && before.contains(x))
            })
            .copied()
            .collect();
        if settled.is_empty() { failing } else { settled }
    }

    /// `Board::never_drops`: no pass drops one of `decided` that keeps them
    /// all, whatever other candidates it keeps.
    fn never_drops(&self, who: &impl coord_consensus::CandidateDecisions, decided: &Kept) -> bool {
        let others: Vec<CommandId> = self
            .candidates
            .keys()
            .filter(|c| !decided.contains(c))
            .copied()
            .collect();
        assert!(others.len() < 10, "{} other candidates", others.len());
        decided.iter().all(|c| self.candidates.contains_key(c))
            && (0..1u32 << others.len()).all(|mask| {
                let with = (0..others.len()).filter(|i| mask & (1 << i) != 0);
                let kept: Kept = decided
                    .iter()
                    .copied()
                    .chain(with.map(|i| others[i]))
                    .collect();
                self.drops(who, &kept).is_disjoint(decided)
            })
    }

    /// The premise of `theorem_a_selection_has_no_cycle`: the entries have an
    /// order before the possible fast decisions.
    fn has_order(&self) -> bool {
        self.entries.keys().all(|c| {
            !Self::reach(&self.entries[c].deps, |d| {
                self.entries.get(d).map(|e| e.deps.clone())
            })
            .contains(c)
        })
    }
}

/// The board of a selection. Asserts the premise of
/// `theorem_a_selection_has_no_cycle`, and that the board says what the check
/// does: its passes, from every candidate, leave the ones the selection kept.
fn board_of<'a>(
    config: &BallotConfiguration,
    reports: &'a [RecoveryReport],
    who: &impl coord_consensus::CandidateDecisions,
    decision: &'a coord_consensus::SyncDecision,
) -> Board<'a> {
    let board = Board::of(config, reports, who, decision);
    assert!(board.has_order(), "{reports:?}");
    let mut kept: Kept = board.candidates.keys().copied().collect();
    loop {
        let dropped = board.drops(who, &kept);
        if dropped.is_empty() {
            break;
        }
        kept.retain(|c| !dropped.contains(c));
    }
    let selected: Kept = decision.entries.keys().copied().collect();
    let entries: Kept = board.entries.keys().copied().collect();
    assert_eq!(
        kept,
        &selected - &entries,
        "of {reports:?}, selected {decision:?}"
    );
    board
}

/// [`coord_consensus::select`], with the selection held against its board.
/// The board reads every command as on the one key.
fn select(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
) -> Result<coord_consensus::SyncDecision, RecoveryError> {
    let decision = coord_consensus::select(config, reports)?;
    board_of(config, reports, &Executed(Vec::new()), &decision);
    Ok(decision)
}

/// Asserts the premise `in_order` of `theorem_a_fast_decision_survives` of a
/// selection from `reports`, where `decided` was decided fast at its source
/// ballot and `who` is what the candidate knows: no pass of the order check
/// would drop one of them.
fn assert_never_dropped(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
    who: &impl coord_consensus::CandidateDecisions,
    decision: &coord_consensus::SyncDecision,
    decided: &[CommandId],
) {
    let board = board_of(config, reports, who, decision);
    let voted = decided
        .iter()
        .filter(|c| !board.entries.contains_key(c))
        .copied()
        .collect();
    assert!(
        board.never_drops(who, &voted),
        "{voted:?} of {reports:?}, selected {decision:?}"
    );
}

/// The candidate's own decisions, with the order it executed them in.
struct Executed(Vec<CommandId>);

impl coord_consensus::CandidateDecisions for Executed {
    fn decided(&self, command: &CommandId) -> bool {
        self.0.contains(command)
    }

    fn executed_before(&self, first: &CommandId, then: &CommandId) -> bool {
        let at = |c: &CommandId| self.0.iter().position(|e| e == c);
        matches!((at(first), at(then)), (Some(a), Some(b)) if a < b)
    }
}

/// The durable row of a command executed under `deps`: a commit is not
/// written as a row, so it says ACCEPT.
fn executed_row(c: CommandId, deps: &[CommandId]) -> CommandRecord {
    CommandRecord {
        phase: Phase::Accept,
        deps: deps.to_vec(),
        keys: vec![b"*".to_vec()],
        payload: Some(Digest32([7; 32])),
        paths: vec![(b"*".to_vec(), path_of(c, deps))],
        synced_seq: Some(4),
        path: path_of(c, deps),
    }
}

/// task-d77 (protocol_sim row 9, three voters, seeds 362, 550, 633 and
/// 863, with peer acknowledgements lost): the candidate executed x after a
/// long ago and forgot it, so its report leaves x out, and the one voter
/// behind that reports x holds it at an ACCEPT below the source ballot, or
/// at PRE-ACCEPT, under other dependencies. Re-proposed, x was decided
/// again under them and executed there in another order. The candidate's
/// execution is x's commit: the Sync carries x at COMMIT under the
/// dependencies and facts of the candidate's row, and re-proposes nothing
/// of it. Without the row's facts, nothing is re-proposed either: the
/// selection waits for the row, or is refused when there is none.
#[test]
fn a_command_the_candidate_executed_and_forgot_is_carried_at_commit_not_re_proposed() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (a, x, y) = (cmd(1), cmd(2), cmd(3));
    for behind in [
        // An ACCEPT below the source ballot (seed 362).
        report_for(1, ballot(2, 2), 0, vec![entry(x, Phase::Accept, &[y])]),
        // A pre-acceptance at the source ballot (seeds 550 and 633).
        report_for(1, ballot(2, 2), 1, vec![pre_accept_with(x, &[y], 5)]),
    ] {
        let reports = vec![
            behind,
            report_for(2, ballot(2, 2), 1, vec![entry(a, Phase::Commit, &[])]),
        ];
        let select_knowing = |x_facts: ExecutedFacts| {
            coord_consensus::select_decided(
                &cfg,
                &reports,
                |_, _| false,
                |_| None,
                &ExecutedAs(BTreeMap::from([(x, x_facts)])),
            )
        };
        let decision = select_knowing(ExecutedFacts::With(executed_row(x, &[a]))).unwrap();
        let carried = decision.entries.get(&x).expect("carried");
        assert_eq!(carried.phase, Phase::Commit);
        assert_eq!(carried.deps, vec![a]);
        assert_eq!(carried.admission, Some(Digest32([7; 32])));
        assert_eq!(carried.seqnum, 4);
        assert!(!decision.reproposed.contains(&x));
        assert_eq!(
            select_knowing(ExecutedFacts::Unread),
            Err(RecoveryError::ExecutedRowsUnread { commands: vec![x] })
        );
        assert_eq!(
            select_knowing(ExecutedFacts::WithoutRow),
            Err(RecoveryError::ExecutedWithoutRow { command: x })
        );
        // Not executed here, it is re-proposed, as before.
        let decision = select_knowing(ExecutedFacts::No).unwrap();
        assert!(
            decision.reproposed.contains(&x)
                || decision.entries.get(&x).is_some_and(|e| e.deps == vec![y]),
            "neither re-proposed nor kept as reported: {:?}",
            decision.entries.get(&x)
        );
    }
}

/// task-d151: a report has x as accepted at the source ballot, and the
/// candidate executed x and forgot how. It commits the entry only if it ran
/// x just so, so the selection waits until the row that says how is read.
#[test]
fn an_acceptance_of_what_the_candidate_forgot_waits_for_the_row_that_it_is_compared_with() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (a, x) = (cmd(1), cmd(2));
    let reports = vec![
        report_for(1, ballot(2, 2), 1, vec![entry(x, Phase::Accept, &[a])]),
        report_for(2, ballot(2, 2), 1, vec![entry(a, Phase::Commit, &[])]),
    ];
    let select_knowing = |x_facts: ExecutedFacts| {
        coord_consensus::select_decided(
            &cfg,
            &reports,
            |_, _| false,
            |_| None,
            &ExecutedAs(BTreeMap::from([(x, x_facts)])),
        )
    };
    assert_eq!(
        select_knowing(ExecutedFacts::Unread),
        Err(RecoveryError::ExecutedRowsUnread { commands: vec![x] })
    );
    // Whatever the row says, the entry stays as reported here. The campaign
    // commits it before it binds it, if it agrees with the row.
    for known in [
        ExecutedFacts::No,
        ExecutedFacts::WithoutRow,
        ExecutedFacts::With(executed_row(x, &[a])),
        ExecutedFacts::With(executed_row(x, &[])),
    ] {
        let decision = select_knowing(known).unwrap();
        assert_eq!(decision.entries[&x].phase, Phase::Accept);
        assert_eq!(decision.entries[&x].deps, vec![a]);
    }
}

/// task-d77 (#169 review): an entry the selection carries for what the
/// candidate executed is a decision of an earlier ballot, as a
/// below-source report's is. The candidate executed x and has not decided
/// c, and execution is one order at every voter, so x precedes c wherever
/// c executes; the fast-set member that executed x forgot it, as such a
/// member does. Read as the source ballot's, x conflicted with c, which
/// names nothing that places it, and dropped a fast decision of c.
#[test]
fn a_command_the_candidate_executed_is_before_every_possible_fast_decision() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (x, c) = (cmd(1), cmd(2));
    let reports = vec![
        // r0 is behind at ballot 0 and holds x accepted there.
        report_for(0, ballot(2, 2), 0, vec![entry(x, Phase::Accept, &[])]),
        // r1, the fast set's other member, executed x and forgot it, and
        // pre-accepted c at the source ballot.
        report_for(1, ballot(2, 2), 1, vec![pre_accept_with(c, &[], 5)]),
        // r2, the candidate, executed x and forgot it too.
        report_for(2, ballot(2, 2), 1, vec![]),
    ];
    let decision = coord_consensus::select_decided(
        &cfg,
        &reports,
        |_, _| false,
        |_| None,
        &ExecutedAs(BTreeMap::from([(
            x,
            ExecutedFacts::With(executed_row(x, &[])),
        )])),
    )
    .unwrap();
    assert_eq!(
        decision.entries.get(&x).map(|e| e.phase),
        Some(Phase::Commit)
    );
    assert_eq!(
        decision.entries.get(&c).map(|e| e.deps.clone()),
        Some(vec![]),
        "reproposed {:?}",
        decision.reproposed
    );
}

/// task-d78 (protocol_sim row 4, three voters, seed 720, with half the
/// acknowledgements to followers lost and catch-up on): x was decided
/// fast after f by {r0, r1}, and r0 executed it. r2 committed f after b,
/// which a leader synchronization gave it, and r1 still holds its own
/// pre-acceptance of f, after e, which no ballot decided. The member's
/// closure of x, the evidence of its path, went through that record to
/// e, so x was dropped and re-proposed after the re-proposal of e, and r2
/// executed another command where r0 had executed x. A member's record of
/// a command the selection holds decided is not the order the selection
/// executes, and what it names behind it was never in the leader's order
/// before x: the walk stops there.
#[test]
fn a_fast_decision_after_a_command_committed_past_its_members_record_is_kept() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (b, e, f, x) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                pre_accept_with(e, &[b], 5),
                pre_accept_with(f, &[e], 6),
                pre_accept_with(x, &[f], 7),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                ReportEntry {
                    path: Digest32([6; 32]),
                    paths: vec![(b"*".to_vec(), Digest32([6; 32]))],
                    ..entry(f, Phase::Commit, &[b])
                },
            ],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&f).map(|e| e.deps.clone()),
        Some(vec![b])
    );
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![f]),
        "reproposed {:?}",
        decision.reproposed
    );
    assert!(decision.reproposed.contains(&e));
}

/// task-d123 (protocol_sim row 5, three voters, seed 771, with every
/// acknowledgement to followers lost and task-d121's rule on): x was
/// decided fast after f by the source leader and r1. The leader then
/// accepted f after b, and r1, whose fast acknowledgement of f had named
/// e, still holds that pre-acceptance. r1's pre-acceptance of e is a
/// candidate the order check drops, since f, adopted and conflicting, is
/// not before it. The member's closure of x went through r1's record of
/// f to e, so x was dropped after it and re-proposed under other
/// dependencies than the ones it was learned with. What r1's record of f
/// names behind it is r1's own, and no evidence of what the leader ordered
/// before x: x is kept, whichever path that record carries. A record under
/// another path can be of an earlier proposal of f, by a leader before
/// this one, and x decided fast after f all the same (task-d148).
#[test]
fn a_fast_decision_after_a_command_accepted_past_its_members_record_is_kept() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (b, e, f, x) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                pre_accept_with(e, &[b], 5),
                pre_accept_with(f, &[e], 6),
                pre_accept_with(x, &[f], 7),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                ReportEntry {
                    path: Digest32([6; 32]),
                    paths: vec![(b"*".to_vec(), Digest32([6; 32]))],
                    ..entry(f, Phase::Accept, &[b])
                },
            ],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&f).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![b]))
    );
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![f]),
        "reproposed {:?}",
        decision.reproposed
    );
    assert!(decision.reproposed.contains(&e));

    let mut other_path = reports;
    other_path[1].entries[1].path = Digest32([8; 32]);
    let decision = select(&cfg, &other_path).unwrap();
    assert_never_dropped(&cfg, &other_path, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&f).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![b]))
    );
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![f]),
        "reproposed {:?}",
        decision.reproposed
    );
}

/// task-d123, the relayed-latest shape (#312 verdict, test 1): r1's
/// record of f carries the path the leader accepted f under, with its
/// own dependency z, a record a Sync demoted, which names u, a
/// pre-acceptance no ballot decided. The order check drops u, which f,
/// adopted and conflicting, is not before. Reading r1's record of f, the
/// selection reached u through z and dropped x, which the leader decided
/// fast after f.
#[test]
fn a_fast_decision_after_an_acceptance_whose_record_names_a_demoted_command_is_kept() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (b, u, z, f, x) = (cmd(1), cmd(2), cmd(3), cmd(4), cmd(5));
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                pre_accept_with(u, &[b], 4),
                ReportEntry {
                    path: coord_consensus::demoted_path(),
                    paths: vec![(b"*".to_vec(), coord_consensus::demoted_path())],
                    ..entry(z, Phase::PreAccept, &[u])
                },
                pre_accept_with(f, &[z], 6),
                pre_accept_with(x, &[f], 7),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                ReportEntry {
                    path: Digest32([6; 32]),
                    paths: vec![(b"*".to_vec(), Digest32([6; 32]))],
                    ..entry(f, Phase::Accept, &[b])
                },
            ],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&x).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![f])),
        "reproposed {:?}",
        decision.reproposed
    );
    assert!(decision.reproposed.contains(&u));
}

/// task-d123 review: an acceptance and the member's record of it that
/// both carry the demoted path. x, after the acceptance, is kept; e, which
/// only the member's demoted record names, is re-proposed. So it is with
/// the acceptance under a path of its own (task-d148): that a Sync demoted
/// the record says that it is of an earlier ballot.
#[test]
fn a_fast_decision_after_an_acceptance_whose_record_is_demoted_is_kept() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (b, e, f, x) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let demoted = coord_consensus::demoted_path();
    let run = |accepted_path: Digest32| {
        let reports = vec![
            report_for(
                1,
                ballot(1, 2),
                0,
                vec![
                    entry(b, Phase::Commit, &[]),
                    pre_accept_with(e, &[b], 5),
                    ReportEntry {
                        path: demoted,
                        paths: vec![(b"*".to_vec(), demoted)],
                        ..entry(f, Phase::PreAccept, &[e])
                    },
                    pre_accept_with(x, &[f], 7),
                ],
            ),
            report_for(
                2,
                ballot(1, 2),
                0,
                vec![
                    entry(b, Phase::Commit, &[]),
                    ReportEntry {
                        path: accepted_path,
                        paths: vec![(b"*".to_vec(), accepted_path)],
                        ..entry(f, Phase::Accept, &[b])
                    },
                ],
            ),
        ];
        let decision = select(&cfg, &reports).unwrap();
        assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
        decision
    };
    for path in [demoted, Digest32([6; 32])] {
        let decision = run(path);
        assert_eq!(
            decision.entries.get(&x).map(|e| (e.phase, e.deps.clone())),
            Some((Phase::Accept, vec![f])),
            "reproposed {:?}",
            decision.reproposed
        );
        assert!(
            decision.reproposed.contains(&e),
            "{:?}",
            decision.reproposed
        );
    }
}

/// task-d123's still-drops control (#312 verdict, test 2): the seed 771
/// shape, with g, a conflicting command the source leader accepted,
/// that r1 never held and x's dependencies don't reach. The leader
/// would have ordered g before x had g come first, and g names nothing
/// of x, so no fast quorum decided x with these dependencies: the order
/// check drops it.
#[test]
fn a_candidate_behind_an_adopted_command_it_does_not_follow_is_still_reproposed() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (b, e, f, x, g) = (cmd(1), cmd(2), cmd(3), cmd(4), cmd(5));
    let accepted = |c: CommandId, path: u8| ReportEntry {
        path: Digest32([path; 32]),
        paths: vec![(b"*".to_vec(), Digest32([path; 32]))],
        ..entry(c, Phase::Accept, &[b])
    };
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                pre_accept_with(e, &[b], 5),
                pre_accept_with(f, &[e], 6),
                pre_accept_with(x, &[f], 7),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![entry(b, Phase::Commit, &[]), accepted(f, 6), accepted(g, 9)],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_eq!(
        decision.entries.get(&f).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![b]))
    );
    assert!(
        decision.reproposed.contains(&x),
        "kept {:?}",
        decision.entries.get(&x)
    );
}

/// task-d123, the question-1 shape (#312 verdict, test 3): r1's record of
/// f, under the path the leader accepted f with, names e, its own
/// dependency, and the leader ordered e between f and x: x was decided
/// fast after e. e is an entry the selection holds, a candidate it keeps,
/// or a re-proposal x waits on. x is kept after e in each.
#[test]
fn a_fast_decision_after_a_command_the_member_named_before_the_acceptance_is_kept() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (b, e, f, x) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let f_accepted = ReportEntry {
        path: Digest32([6; 32]),
        paths: vec![(b"*".to_vec(), Digest32([6; 32]))],
        ..entry(f, Phase::Accept, &[b])
    };
    let member = |e_record: ReportEntry| {
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                e_record,
                pre_accept_with(f, &[e], 6),
                pre_accept_with(x, &[e], 7),
            ],
        )
    };
    let kept_after_e = |reports: &[RecoveryReport], how: &str| {
        let decision = select(&cfg, reports).unwrap();
        assert_never_dropped(&cfg, reports, &Executed(Vec::new()), &decision, &[x]);
        assert_eq!(
            decision.entries.get(&x).map(|e| (e.phase, e.deps.clone())),
            Some((Phase::Accept, vec![e])),
            "{how}: reproposed {:?}",
            decision.reproposed
        );
        decision
    };

    // e an entry: the leader accepted it after f; r1 still holds its own
    // pre-acceptance of e, from before f.
    let as_entry = vec![
        member(pre_accept_with(e, &[b], 4)),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![
                entry(b, Phase::Commit, &[]),
                f_accepted.clone(),
                ReportEntry {
                    path: Digest32([5; 32]),
                    paths: vec![(b"*".to_vec(), Digest32([5; 32]))],
                    ..entry(e, Phase::Accept, &[f])
                },
            ],
        ),
    ];
    let decision = kept_after_e(&as_entry, "entry");
    assert_eq!(
        decision.entries.get(&e).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![f]))
    );

    // e a candidate: r1 took the leader's proposal of e after f.
    let r2 = report_for(
        2,
        ballot(1, 2),
        0,
        vec![entry(b, Phase::Commit, &[]), f_accepted],
    );
    let as_candidate = vec![member(pre_accept_with(e, &[f], 5)), r2.clone()];
    let decision = kept_after_e(&as_candidate, "candidate");
    assert_eq!(
        decision.entries.get(&e).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![f]))
    );

    // e a re-proposal: r1 holds the leader's proposal of e after f without
    // its payload, so it is no candidate; x waits on it.
    let as_reproposal = vec![
        member(ReportEntry {
            payload_present: false,
            ..pre_accept_with(e, &[f], 5)
        }),
        r2,
    ];
    let decision = kept_after_e(&as_reproposal, "re-proposal");
    assert!(decision.reproposed.contains(&e));
}

/// Two conflict keys (#312 verdict, test 7): x writes key a alone, and f
/// both a and k. r1 pre-accepted o, on k alone, before f, so its record of
/// f names o and carries a path that differs from the acceptance's on k,
/// while its chain on a, the only key x's path digests, is the leader's:
/// the leader decided x fast after f. The selection read r1's record of f
/// to o, which the order check drops, and dropped x after it, until it
/// stopped asking what such a record names (task-d148).
#[test]
fn a_fast_decision_after_an_acceptance_another_key_re_based_is_kept() {
    let cfg = config(3, 2, &[2, 0], 1);
    let (b, o, f, x) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let keyed =
        |c: CommandId, phase: Phase, deps: &[CommandId], paths: &[(&[u8], u8)], path: u8| {
            ReportEntry {
                path: Digest32([path; 32]),
                paths: paths
                    .iter()
                    .map(|(k, p)| (k.to_vec(), Digest32([*p; 32])))
                    .collect(),
                keys: paths.iter().map(|(k, _)| k.to_vec()).collect(),
                ..entry(c, phase, deps)
            }
        };
    let b_committed = keyed(b, Phase::Commit, &[], &[(b"a", 1), (b"k", 1)], 1);
    let reports = vec![
        report_for(
            1,
            ballot(1, 2),
            0,
            vec![
                b_committed.clone(),
                keyed(o, Phase::PreAccept, &[b], &[(b"k", 4)], 4),
                keyed(f, Phase::PreAccept, &[o], &[(b"a", 6), (b"k", 8)], 8),
                keyed(x, Phase::PreAccept, &[f], &[(b"a", 7)], 7),
            ],
        ),
        report_for(
            2,
            ballot(1, 2),
            0,
            vec![
                b_committed,
                keyed(f, Phase::Accept, &[b], &[(b"a", 6), (b"k", 6)], 6),
            ],
        ),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&f).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![b]))
    );
    assert!(decision.reproposed.contains(&o));
    assert_eq!(
        decision.entries.get(&x).map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![f])),
        "reproposed {:?}",
        decision.reproposed
    );
}

/// task-d71 (protocol_sim row 14, three voters, seed 11, on task-d67's
/// branch): c was decided fast after x, which follows d, and the member
/// executed and retired d while it still holds a, which it executed
/// before d: reclaim retires in executed order, but skips a record it may
/// not retire yet. No report holds d, so the member's closure of c stops
/// there, and a, adopted and conflicting, was not seen before c: c was
/// re-proposed under other dependencies than the ones it was learned
/// with. Execution is one order at every voter, so the candidate's own
/// says a ran before d, and c, which follows d, after it. Executed the
/// other way, nothing orders a before c, and c is still re-proposed.
#[test]
fn a_candidate_after_a_command_executed_after_an_adopted_one_is_kept() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (a, d, x, c) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let reports = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![
                entry(a, Phase::Commit, &[]),
                entry(x, Phase::Commit, &[d]),
                pre_accept_with(c, &[x], 5),
            ],
        ),
        report_for(2, ballot(2, 2), 0, vec![]),
    ];
    let select_after = |order: Vec<CommandId>| {
        coord_consensus::select_decided(&cfg, &reports, |_, _| false, |_| None, &Executed(order))
            .unwrap()
    };
    let decision = select_after(vec![a, d]);
    assert_never_dropped(&cfg, &reports, &Executed(vec![a, d]), &decision, &[c]);
    assert!(decision.entries.contains_key(&a));
    assert_eq!(
        decision.entries.get(&c).map(|e| e.deps.clone()),
        Some(vec![x]),
        "reproposed {:?}",
        decision.reproposed
    );
    let decision = select_after(vec![d, a]);
    assert!(
        decision.reproposed.contains(&c),
        "kept {:?}",
        decision.entries.get(&c)
    );
    let decision = select(&cfg, &reports).unwrap();
    assert!(
        decision.reproposed.contains(&c),
        "nothing known, nothing kept"
    );
}

/// task-d71 (#158 review): the member's closure is read through its
/// records only where they are an order the selection executes. Here e
/// was committed elsewhere after p, which the candidate decided, executed
/// and forgot, and the member still holds its own pre-acceptance of p,
/// after d. That record is no decision: d is reached through it alone,
/// and the candidate's running a before d says nothing about a before c,
/// which follows p, which ran before a. Read through it, c was kept with
/// a, adopted and conflicting, unordered against it.
#[test]
fn a_stale_pre_acceptance_orders_nothing_before_a_candidate() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (a, d, e, p, c) = (cmd(1), cmd(2), cmd(3), cmd(4), cmd(5));
    let reports = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![
                entry(a, Phase::Commit, &[]),
                pre_accept_with(e, &[], 5),
                pre_accept_with(p, &[d], 5),
                pre_accept_with(c, &[e], 5),
            ],
        ),
        report_for(2, ballot(2, 2), 0, vec![entry(e, Phase::Commit, &[p])]),
    ];
    let decision = coord_consensus::select_decided(
        &cfg,
        &reports,
        |_, _| false,
        |_| None,
        &Executed(vec![p, e, a, d]),
    )
    .unwrap();
    assert!(decision.entries.contains_key(&a));
    assert!(
        !decision.entries.contains_key(&c),
        "kept {:?}",
        decision.entries.get(&c)
    );
}

/// task-d71 (protocol_sim row 10, three voters, seed 884, without
/// catch-up): the candidate executed c long ago and forgot it, and a
/// member behind still holds its own pre-acceptance of c, under other
/// dependencies than c was decided with. c is no possible fast decision:
/// it was decided, and the member's record is not that decision.
#[test]
fn a_command_the_candidate_decided_is_no_possible_fast_decision() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (b, c) = (cmd(1), cmd(2));
    let reports = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![entry(b, Phase::Commit, &[]), pre_accept_with(c, &[b], 5)],
        ),
        report_for(2, ballot(2, 2), 0, vec![entry(b, Phase::Commit, &[])]),
    ];
    let kept = select(&cfg, &reports).unwrap();
    assert_eq!(kept.entries.get(&c).map(|e| e.deps.clone()), Some(vec![b]));
    let decision =
        coord_consensus::select_decided(&cfg, &reports, |_, _| false, |_| None, &Executed(vec![c]))
            .unwrap();
    assert!(
        !decision.entries.contains_key(&c),
        "kept {:?}",
        decision.entries.get(&c)
    );
}

/// task-d71 (the same seed): a candidate whose own dependencies, through
/// the selection, reach a command the selection orders after it closes a
/// cycle, so it was not decided with them. Here x was committed after c,
/// and the member's stale pre-acceptance of c follows b, which follows x.
#[test]
fn a_candidate_whose_dependencies_come_back_to_it_is_not_kept() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (b, c, x) = (cmd(1), cmd(2), cmd(3));
    let reports = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![
                entry(b, Phase::Commit, &[x]),
                entry(x, Phase::Commit, &[c]),
                pre_accept_with(c, &[b], 5),
            ],
        ),
        report_for(2, ballot(2, 2), 0, vec![]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(
        !decision.entries.contains_key(&c),
        "kept {:?}",
        decision.entries.get(&c)
    );
    assert!(coord_consensus::entry_order(&decision).is_ok());
}

/// task-d33 (protocol_sim row 12, three voters, seed 9): x was decided
/// fast after f, which the member executed and retired past the window
/// its report names, so no report holds f. A member at the source ballot
/// releases nothing, and a pre-acceptance names only commands it held, so
/// f is history there, before x. The rule that x's closure be decided
/// dropped x and re-proposed it under other dependencies.
#[test]
fn a_candidate_after_a_command_its_member_retired_past_the_window_is_kept() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (f, x) = (cmd(1), cmd(2));
    let reports = vec![
        report_for(1, ballot(2, 2), 1, vec![pre_accept_with(x, &[f], 5)]),
        report_for(2, ballot(2, 2), 0, vec![]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert_never_dropped(&cfg, &reports, &Executed(Vec::new()), &decision, &[x]);
    assert_eq!(
        decision.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![f]),
        "reproposed {:?}",
        decision.reproposed
    );
    assert!(!decision.reproposed.contains(&f));
}

/// task-d90, point 4 (protocol_sim row 21, five voters, seed 2): a
/// voter's batch of a payload row and its dependency row failed, and a
/// later batch wrote the dependency row alone, so it reports its
/// pre-acceptance without a payload. No other reporter holds the command
/// and no entry waits on it: it was never decided, and is left out.
/// Re-proposed, the candidate waited for a payload no voter it asks has.
/// It is re-proposed as before when a reporter holds its payload row or
/// an entry waits on it. A candidate holding its record is no supplier:
/// re-proposed, the leader's own vote rested on no payload row (row 21,
/// three voters, seed 4); its own report says whether its row is durable.
#[test]
fn a_pre_acceptance_no_reporter_holds_a_payload_row_for_is_left_out() {
    let cfg = config(3, 2, &[2, 0], 2);
    let rules = coord_consensus::SelectionRules {
        leave_out_unheld: true,
        decide_nothing: false,
    };
    let select = |cfg: &coord_consensus::BallotConfiguration, reports: &[RecoveryReport]| {
        coord_consensus::select_ruled(
            cfg,
            reports,
            |_, _| false,
            |_| None,
            &|_: &CommandId| false,
            rules,
        )
    };
    let (f, a) = (cmd(1), cmd(2));
    let without = ReportEntry {
        payload_present: false,
        ..pre_accept_with(f, &[], 9)
    };
    let reports = vec![
        report_for(1, ballot(2, 2), 1, vec![without.clone()]),
        report_for(2, ballot(2, 2), 1, vec![]),
    ];
    let decision = select(&cfg, &reports).unwrap();
    assert!(
        !decision.reproposed.contains(&f) && !decision.entries.contains_key(&f),
        "{decision:?}"
    );
    // A reporter holds its payload row.
    let with = vec![
        report_for(1, ballot(2, 2), 1, vec![without.clone()]),
        report_for(2, ballot(2, 2), 0, vec![pre_accept_with(f, &[], 9)]),
    ];
    assert!(select(&cfg, &with).unwrap().reproposed.contains(&f));
    // The candidate holds its record.
    let held = coord_consensus::select_ruled(
        &cfg,
        &reports,
        |c, _| *c == f,
        |_| None,
        &|_: &CommandId| false,
        rules,
    )
    .unwrap();
    assert!(!held.reproposed.contains(&f));
    // An accepted entry waits on it.
    let waited = vec![
        report_for(
            1,
            ballot(2, 2),
            1,
            vec![without, entry(a, Phase::Accept, &[f])],
        ),
        report_for(2, ballot(2, 2), 1, vec![]),
    ];
    let decision = select(&cfg, &waited).unwrap();
    assert!(decision.entries.contains_key(&a) && decision.reproposed.contains(&f));
}

/// Without the rule, a domain's selection before task-d90 (#197 review):
/// a pre-acceptance no reporter holds a payload row for is re-proposed, so
/// the campaign waits for a supplier rather than drop a command an older
/// voter may have acknowledged without its payload row.
#[test]
fn without_the_rule_a_pre_acceptance_no_reporter_holds_a_payload_for_is_reproposed() {
    let cfg = config(3, 2, &[2, 0], 2);
    let f = cmd(1);
    let without = ReportEntry {
        payload_present: false,
        ..pre_accept_with(f, &[], 9)
    };
    let reports = vec![
        report_for(1, ballot(2, 2), 1, vec![without]),
        report_for(2, ballot(2, 2), 1, vec![]),
    ];
    assert_eq!(
        coord_consensus::SelectionRules::default(),
        coord_consensus::SelectionRules {
            leave_out_unheld: false,
            decide_nothing: false,
        }
    );
    let decision = select(&cfg, &reports).unwrap();
    assert!(decision.reproposed.contains(&f), "{decision:?}");
    let decision = coord_consensus::select_ruled(
        &cfg,
        &reports,
        |_, _| false,
        |_| None,
        &|_: &CommandId| false,
        coord_consensus::SelectionRules::default(),
    )
    .unwrap();
    assert!(decision.reproposed.contains(&f), "{decision:?}");
}

/// task-d125 (protocol_sim row 19, three voters, seeds 507 and 2564): the
/// source ballot's Sync carried `y4` at COMMIT after `y3`, and left `y3`
/// out: the voter that executed `y3` had forgotten it. A voter below the
/// source holds `y3` only at PRE-ACCEPT. The selection re-proposes `y3`
/// beside `y4` at COMMIT, the shape a candidate that did not commit `y3`
/// refuses as `Behind` (`Follower::selection_gap`; the follower's unit
/// test and the activation tests `review_507_*`). task-d121's rule does
/// not decide `y3` as nothing, though no reporter holds its payload: it
/// was decided with `y4`. A candidate that executed `y3` carries it at
/// COMMIT from its row, as task-d77 does.
#[test]
fn a_commit_entrys_dependency_held_only_below_the_source_is_never_decided_again() {
    let cfg = config(3, 2, &[2, 0], 2);
    let (y2, y3, y4) = (cmd(1), cmd(2), cmd(3));
    let below = ReportEntry {
        payload_present: false,
        ..pre_accept_with(y3, &[y2], 5)
    };
    let reports = vec![
        report_for(1, ballot(2, 2), 0, vec![below]),
        report_for(2, ballot(2, 2), 1, vec![entry(y4, Phase::Commit, &[y3])]),
    ];
    let rules = [
        coord_consensus::SelectionRules::default(),
        coord_consensus::SelectionRules {
            leave_out_unheld: true,
            decide_nothing: true,
        },
    ];
    for rules in rules {
        let decision = coord_consensus::select_ruled(
            &cfg,
            &reports,
            |_, _| false,
            |_| None,
            &ExecutedAs(BTreeMap::new()),
            rules,
        )
        .unwrap();
        let kept = &decision.entries[&y4];
        assert_eq!((kept.phase, kept.deps.clone()), (Phase::Commit, vec![y3]));
        assert!(decision.reproposed.contains(&y3), "{rules:?}: {decision:?}");
        assert!(!decision.nothing.contains(&y3), "{rules:?}: {decision:?}");
        assert!(!decision.entries.contains_key(&y3), "{rules:?}");
        // The candidate executed y3: carried at COMMIT under y2.
        let decision = coord_consensus::select_ruled(
            &cfg,
            &reports,
            |_, _| false,
            |_| None,
            &ExecutedAs(BTreeMap::from([(
                y3,
                ExecutedFacts::With(executed_row(y3, &[y2])),
            )])),
            rules,
        )
        .unwrap();
        let carried = &decision.entries[&y3];
        assert_eq!(
            (carried.phase, carried.deps.clone()),
            (Phase::Commit, vec![y2])
        );
        assert!(!decision.reproposed.contains(&y3), "{rules:?}");
    }
}

/// The selection carries the facts that a copy at COMMIT names, whichever
/// report has it and whether or not the payload arrived there, and none
/// where no copy names any. So a decision is carried under its own facts if
/// anyone names them, and under no others.
#[test]
fn a_commit_is_carried_under_the_facts_that_a_copy_names() {
    let cfg = config(3, 2, &[2, 0], 2);
    let x = cmd(1);
    let facts = Digest32([7; 32]);
    let copy = |(admission, payload_present)| ReportEntry {
        admission,
        payload_present,
        ..entry(x, Phase::Commit, &[])
    };
    let decided = |facts| SlowDecision {
        command: x,
        deps: vec![],
        facts,
        ballot: ballot(1, 0),
        voted: BTreeSet::from([r(0), r(1), r(2)]),
    };
    // What a Sync left that named no facts, one that named them before the
    // payload arrived, and a copy with its payload.
    let (unnamed, named) = ((None, false), (Some(facts), false));
    let held = (Some(facts), true);
    let copies = [unnamed, named, held];
    for (one, two) in copies.iter().flat_map(|a| copies.map(|b| (*a, b))) {
        let carried = one.0.or(two.0);
        let reports = vec![
            report_for(1, ballot(2, 2), 1, vec![copy(one)]),
            report_for(2, ballot(2, 2), 1, vec![copy(two)]),
        ];
        // The selection doesn't look for a payload of what it can supply.
        let decision = coord_consensus::select_with(&cfg, &reports, |_, _| true).unwrap();
        assert_eq!(decision.entries[&x].admission, carried, "{one:?}, {two:?}");
        let who = |_: &CommandId| false;
        assert_eq!(
            decided(facts).recorded(&who, &reports),
            Some(Recorded::Committed)
        );
        // Under other facts it is no decision that a copy names.
        assert_eq!(
            decided(Digest32([8; 32])).recorded(&who, &reports),
            carried.is_none().then_some(Recorded::Committed)
        );
    }
}

/// A voter's recovery report read off its table, as `Follower::report`
/// reads its ledger: every initialized record, with its phase,
/// dependencies and path evidence.
fn table_report(
    replica: u8,
    new_ballot: Ballot,
    table: &coord_consensus::CommandTable,
) -> RecoveryReport {
    let entries = table
        .records()
        .filter(|(_, rec)| rec.payload.is_some())
        .map(|(c, rec)| ReportEntry {
            command: *c,
            phase: rec.phase,
            deps: rec.deps.clone(),
            path: rec.path,
            paths: rec.paths.clone(),
            seqnum: rec.synced_seq.unwrap_or(0),
            keys: rec.keys.clone(),
            payload_present: true,
            admission: rec.payload,
        })
        .collect();
    report_for(replica, new_ballot, 0, entries)
}

/// Every order of every subset of `items`.
fn arrangements<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    let mut out = vec![Vec::new()];
    for i in 0..items.len() {
        let mut rest = items.to_vec();
        let head = rest.remove(i);
        for mut tail in arrangements(&rest) {
            tail.insert(0, head.clone());
            out.push(tail);
        }
    }
    out
}

/// task-d123's bounded model (#312 verdict 7372818224, test 6), through
/// the real `CommandTable`. Three voters: r0 led b0 with r1 in its fast
/// set and is lost; r2 campaigns for b1 on r1's and r2's reports. Three
/// commands share one key.
/// - r0 proposes any order of any subset of them.
/// - r1 takes, in any order, any subset of the payloads (a pre-acceptance,
///   whose fast acknowledgement is the record's dependencies and path as
///   initialized) and of r0's proposals (adopted once its dependencies
///   are accepted here; one that arrives before its payload is relayed,
///   task-d102).
/// - r2 adopts any prefix of r0's order.
///
/// A command is decided where r0 learned it: fast, from r1's fast
/// acknowledgement with r0's dependencies and path, or slow, from an
/// adoption at r1 or r2. Every selection made from such reports keeps
/// every decided command with r0's dependencies. Some of these states are
/// task-d123's: a fast decision kept through a command r2 holds accepted
/// whose record at r1 has r0's path and other dependencies. Read through
/// r1's own record of such a command, the first of them failed:
/// r0 orders c0, c1, c2; r1 takes c2's proposal, relayed, then c0's and
/// c1's payloads, so it pre-accepts c0 after c2 under r0's path, and c1
/// after c0, which r0 learns fast; r2 adopts c0. c1 is re-proposed.
///
/// Each decision is also asked for the premises of the theorems on what
/// survives a selection, `recorded` and, of the fast ones, that no pass of
/// the order check drops it. A second selection, for b2, then reads the
/// first one's Sync and r0's own records.
///
/// Bounded at three commands (16,192 selections): four are past a unit
/// test's budget, at about 3 million member schedules and 14 million
/// selections before the duplicate payloads are pruned.
#[test]
fn task_d123_every_decision_a_bounded_member_log_allows_is_kept() {
    use coord_consensus::{CommandTable, RelayRoom};
    #[derive(Clone, Copy, Debug)]
    enum Ev {
        Payload(usize),
        Proposal(usize),
    }
    let key = coord_consensus::CONSERVATIVE_KEY.to_vec();
    let payload = coord_core::capability::admission_digest(None, 0);
    let b0 = ballot(0, 0);
    let b1 = ballot(1, 2);
    let cfg = config(3, 2, &[2, 0], 1);
    let cmds = [cmd(1), cmd(2), cmd(3)];
    let set = |deps: &[CommandId]| deps.iter().copied().collect::<BTreeSet<_>>();
    let (mut checked, mut refused, mut fast_only, mut through_acceptance) =
        (0u64, 0u64, 0u64, 0u64);
    let (mut witnessed, mut recorded_fast) = (0u64, 0u64);
    for order in arrangements(&[0usize, 1, 2]) {
        // r0's proposals: (seqnum, dependencies, paths, path).
        let mut leader = CommandTable::new();
        let mut proposed = BTreeMap::new();
        for (seq, &i) in order.iter().enumerate() {
            let init = leader
                .initialize(cmds[i], payload, vec![key.clone()])
                .unwrap();
            leader.synchronize_own(cmds[i], b0, seq as u64);
            proposed.insert(i, (seq as u64, init.deps, init.paths, init.path));
        }
        let events: Vec<Ev> = (0..cmds.len())
            .map(Ev::Payload)
            .chain(order.iter().map(|&i| Ev::Proposal(i)))
            .collect();
        'member: for schedule in arrangements(&events) {
            let mut member = CommandTable::new();
            let mut held = BTreeSet::new();
            let mut acks: BTreeMap<usize, (Vec<CommandId>, Digest32)> = BTreeMap::new();
            for ev in &schedule {
                match *ev {
                    Ev::Payload(i) => {
                        // A relayed command's payload is already here.
                        if member.is_initialized(&cmds[i]) {
                            continue 'member;
                        }
                        let init = member
                            .initialize(cmds[i], payload, vec![key.clone()])
                            .unwrap();
                        acks.insert(i, (init.deps, init.path));
                    }
                    Ev::Proposal(i) => {
                        if !member.is_initialized(&cmds[i]) {
                            member
                                .initialize_relayed(
                                    cmds[i],
                                    payload,
                                    vec![key.clone()],
                                    RelayRoom::Admission,
                                )
                                .unwrap();
                        }
                        held.insert(i);
                    }
                }
                // Adopt what is held once its dependencies are accepted
                // here, as the follower's `advance_pending` does.
                while let Some(i) = held
                    .iter()
                    .copied()
                    .find(|i| member.accepts(&cmds[*i], &proposed[i].1))
                {
                    held.remove(&i);
                    let (seq, deps, paths, path) = &proposed[&i];
                    member.record_leader_path(cmds[i], *seq, Some(b0), paths);
                    member
                        .adopt(cmds[i], deps.clone(), Some(paths), *path)
                        .unwrap();
                }
            }
            for adopted_at_r2 in 0..=order.len() {
                let mut third = CommandTable::new();
                for &i in &order[..adopted_at_r2] {
                    let (seq, deps, paths, path) = &proposed[&i];
                    third
                        .initialize_relayed(
                            cmds[i],
                            payload,
                            vec![key.clone()],
                            RelayRoom::Admission,
                        )
                        .unwrap();
                    third.record_leader_path(cmds[i], *seq, Some(b0), paths);
                    third
                        .adopt(cmds[i], deps.clone(), Some(paths), *path)
                        .unwrap();
                }
                let reports = vec![table_report(1, b1, &member), table_report(2, b1, &third)];
                let decision = match select(&cfg, &reports) {
                    Ok(d) => d,
                    Err(_) => {
                        refused += 1;
                        continue;
                    }
                };
                checked += 1;
                let learned_fast: Vec<CommandId> = order
                    .iter()
                    .filter(|i| {
                        let (_, deps, _, path) = &proposed[i];
                        acks.get(i)
                            .is_some_and(|(d, p)| set(d) == set(deps) && p == path)
                    })
                    .map(|i| cmds[*i])
                    .collect();
                assert_never_dropped(
                    &cfg,
                    &reports,
                    &Executed(Vec::new()),
                    &decision,
                    &learned_fast,
                );
                // r2 leads b1, installs the selection and is all that r0 finds
                // when it comes back and campaigns for b2.
                let installed = decision
                    .entries
                    .values()
                    .map(|e| ReportEntry {
                        command: e.command,
                        phase: e.phase,
                        deps: e.deps.clone(),
                        path: e.path,
                        paths: e.paths.clone(),
                        seqnum: e.seqnum,
                        keys: vec![key.clone()],
                        payload_present: true,
                        admission: e.admission,
                    })
                    .collect();
                let b2 = ballot(2, 0);
                let mut synchronized = report_for(2, b2, 1, installed);
                synchronized.committed_ballot = b1;
                let later = vec![table_report(0, b2, &leader), synchronized];
                let next = select(&config(3, 0, &[0, 1], 2), &later).unwrap();
                for c in &learned_fast {
                    let i = cmds.iter().position(|x| x == c).unwrap();
                    let (_, deps, _, path) = &proposed[&i];
                    let decided = FastDecision {
                        carried_on: SlowDecision {
                            command: *c,
                            deps: deps.clone(),
                            facts: payload,
                            ballot: b0,
                            voted: BTreeSet::from([r(0), r(1)]),
                        },
                        path: *path,
                    };
                    let who = Executed(Vec::new());
                    for (reports, source) in [(&reports, b0), (&later, b1)] {
                        assert_eq!(
                            decided.recorded(&who, reports, source),
                            Some(Recorded::Shown),
                            "{c:?} of {reports:?}"
                        );
                    }
                    let kept = next.entries.get(c).map(|e| set(&e.deps));
                    assert_eq!(kept, Some(set(deps)), "{c:?} of {later:?}");
                    assert_eq!(next.entries[c].admission, Some(payload), "{c:?}");
                    recorded_fast += 1;
                }
                for (pos, &i) in order.iter().enumerate() {
                    let (_, deps, _, path) = &proposed[&i];
                    let fast = acks
                        .get(&i)
                        .is_some_and(|(d, p)| set(d) == set(deps) && p == path);
                    let slow =
                        pos < adopted_at_r2 || member.phase_of(&cmds[i]) == Some(Phase::Accept);
                    if !fast && !slow {
                        continue;
                    }
                    let kept = decision.entries.get(&cmds[i]).map(|e| set(&e.deps));
                    assert_eq!(
                        kept,
                        Some(set(deps)),
                        "decided {i} (fast {fast}, slow {slow}) not kept: order {order:?}, \
                         r1 {schedule:?}, r2 adopted {adopted_at_r2}, reproposed {:?}",
                        decision.reproposed
                    );
                    assert_eq!(decision.entries[&cmds[i]].admission, Some(payload));
                    if slow {
                        // r0 adopted its own proposal, and with it whichever
                        // of the two holds the command at ACCEPT.
                        let mut voted = BTreeSet::from([r(0)]);
                        if member.phase_of(&cmds[i]) == Some(Phase::Accept) {
                            voted.insert(r(1));
                        }
                        if pos < adopted_at_r2 {
                            voted.insert(r(2));
                        }
                        let decided = SlowDecision {
                            command: cmds[i],
                            deps: deps.clone(),
                            facts: payload,
                            ballot: b0,
                            voted,
                        };
                        assert_eq!(
                            decided.recorded(&Executed(Vec::new()), &reports),
                            Some(Recorded::Shown),
                            "decided {i}: order {order:?}, r1 {schedule:?}, r2 {adopted_at_r2}"
                        );
                        witnessed += 1;
                        continue;
                    }
                    fast_only += 1;
                    // Kept through a command r2 holds accepted whose record
                    // at r1 is under r0's path with other dependencies.
                    if deps.iter().any(|d| {
                        let at_r1 = member.record(d);
                        let j = cmds.iter().position(|c| c == d).unwrap();
                        let (_, d_deps, _, d_path) = &proposed[&j];
                        let pos_d = order.iter().position(|k| *k == j).unwrap();
                        pos_d < adopted_at_r2
                            && at_r1.is_some_and(|r| {
                                r.phase == Phase::PreAccept
                                    && r.path == *d_path
                                    && set(&r.deps) != set(d_deps)
                            })
                    }) {
                        through_acceptance += 1;
                    }
                }
            }
        }
    }
    eprintln!(
        "selections {checked}, refused {refused}, fast-only decisions kept {fast_only}, \
         through an acceptance past the member's record {through_acceptance}"
    );
    assert!(checked > 10_000, "{checked}");
    assert!(witnessed > 10_000, "{witnessed}");
    assert!(recorded_fast > 5_000, "{recorded_fast}");
    assert!(through_acceptance > 0);
}
