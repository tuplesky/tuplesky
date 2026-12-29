//! task-25 acceptance: reports come from durable state at the cut, not
//! from in-memory phases or a lagging projection; incomplete or corrupt
//! pages never count; a missing payload is fetched and rehashed, never
//! fabricated; old-ballot work is held across recovery and required state
//! survives a crash; legal phase differences select, incompatible
//! candidates are diagnosed from real reports.

use std::collections::BTreeSet;

use coord_consensus::{
    BallotConfiguration, CONSERVATIVE_KEY, CommandRecord, CommandTable, ConfigurationIdentity,
    FastAck, Follower, FollowerConfig, FollowerRejection, Leader, LeaderConfig, PageError, Phase,
    ProtocolMessage, RecoveryError, ReplicaRole, ReportAssembler, ReportPage, decode_dependency,
    paginate, select,
};
use coord_core::capability::{AdmissionReceipt, AttestedAdmission, VerifierToken};
use coord_core::effect::{BootId, Effect, PeerId};
use coord_core::event::{
    AdmittedRequest, AuthenticatedPeerMessage, Event, PeerProvenance, StorageEvent,
};
use coord_core::machine::DeterministicMachine;
use coord_sim::storage::StorageModel;
use coord_store_api::registry::Collection;
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::wire_v1::{MessageV1, RequestV1};
use coord_types::{CommandId, RetryKey};

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

fn ballot(number: u64, leader: u8) -> Ballot {
    Ballot {
        epoch: epoch(),
        number,
        leader: r(leader),
    }
}

const FRONTEND: PeerId = PeerId {
    replica: ReplicaId([0xf0; 16]),
    incarnation: ReplicaIncarnation::ZERO,
};

fn identity(me: u8) -> ConfigurationIdentity {
    ConfigurationIdentity {
        cluster: ClusterId([1; 16]),
        domain: DomainId([2; 16]),
        epoch: epoch(),
        voters: (0..3).map(r).collect(),
        replica: r(me),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
        store: coord_types::ids::StoreInstanceId(r(me).0),
        role: ReplicaRole::Voter,
    }
}

fn quorum() -> BallotConfiguration {
    BallotConfiguration::c2(
        epoch(),
        ballot(0, 0),
        (0..3).map(r).collect(),
        [r(0), r(1)].into(),
    )
    .unwrap()
}

fn boot_event() -> Event {
    Event::Boot {
        boot_id: BootId([1; 16]),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
    }
}

fn follower(me: u8) -> Follower {
    follower_with(me, 16)
}

fn follower_with(me: u8, capacity: usize) -> Follower {
    let mut f = Follower::new(FollowerConfig {
        identity: identity(me),
        quorum: quorum(),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity,
    });
    f.step(boot_event());
    f
}

fn leader() -> Leader {
    leader_with(16)
}

fn leader_with(capacity: usize) -> Leader {
    let mut l = Leader::new(
        LeaderConfig {
            identity: identity(0),
            quorum: quorum(),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity,
        },
        None,
        ExecutionPosition::ZERO,
    );
    l.step(boot_event());
    l
}

fn retry_key(seq: u64) -> RetryKey {
    RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        session_id: SessionId([3; 16]),
        client_instance_id: ClientInstanceId([4; 16]),
        request_sequence: RequestSequence::new(seq).unwrap(),
    }
}

fn admitted(seq: u64, key: u8) -> (Event, CommandId) {
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: vec![key],
            value: vec![key],
            lease: None,
            prev_kv: false,
        }),
    );
    let command = CommandId::derive(&retry_key(seq), &request).unwrap();
    let frame = MessageV1::Request(RequestV1::new(retry_key(seq), &request, 0, 0).unwrap())
        .encode()
        .unwrap();
    let receipt = AdmissionReceipt::submitting(
        VerifierToken::for_boundary(),
        AttestedAdmission {
            cluster: ClusterId([1; 16]),
            domain: DomainId([2; 16]),
            session: SessionId([3; 16]),
            rule_generation: 1,
            scope_ceiling: u32::MAX,
            receipt_id: Digest32([9; 32]),
            admitted_at_ticks: 0,
        },
    );
    (Event::Admitted(AdmittedRequest { receipt, frame }), command)
}

fn peer(from: u8, message: ProtocolMessage) -> Event {
    Event::Peer(AuthenticatedPeerMessage::new(
        PeerProvenance::from_transport(
            r(from),
            ReplicaIncarnation::new(1).unwrap(),
            coord_types::wire_v1::PeerRole::Voter,
            1,
        ),
        message.encode(),
    ))
}

fn durable_of(effects: &[Effect]) -> Vec<Event> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Persist(b) => Some(Event::Storage(StorageEvent::JournalDurable {
                barrier_id: b.barrier,
                journal_seq: LocalJournalSeq::new(1).unwrap(),
            })),
            _ => None,
        })
        .collect()
}

fn sends(effects: &[Effect]) -> Vec<(ReplicaId, ProtocolMessage)> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::SendWhenDurable { to, frame, .. } => {
                Some((to.replica, ProtocolMessage::decode(frame).unwrap()))
            }
            _ => None,
        })
        .collect()
}

/// The admission every request these tests admit is submitted under.
fn admitted_under() -> Digest32 {
    coord_core::capability::admission_digest(
        Some(&coord_core::capability::AdmissionFacts {
            attested: AttestedAdmission {
                cluster: ClusterId([1; 16]),
                domain: DomainId([2; 16]),
                session: SessionId([3; 16]),
                rule_generation: 1,
                scope_ceiling: u32::MAX,
                receipt_id: Digest32([9; 32]),
                admitted_at_ticks: 0,
            },
            establishing: None,
        }),
        0,
    )
}

fn proposal_from(table: &CommandTable, c: CommandId, seqnum: u64) -> ProtocolMessage {
    let rec = table.record(&c).unwrap();
    ProtocolMessage::Proposal(FastAck {
        replica: r(0),
        ballot: ballot(0, 0),
        command: c,
        deps: rec.deps.clone(),
        paths: rec.paths.clone(),
        path: rec.path,
        admission: rec.payload.expect("initialized"),
        seqnum: Some(seqnum),
    })
}

#[test]
fn reports_come_from_durable_state_at_the_cut_not_in_memory_phases() {
    let mut f = follower(1);
    let (e1, c1) = admitted(1, 1);
    let (e2, c2) = admitted(2, 2);
    let (e3, c3) = admitted(3, 3);
    // The leader saw c3 first: its proposal for c3 has no dependencies.
    let mut leader_view = CommandTable::new();
    leader_view
        .initialize(c3, admitted_under(), vec![CONSERVATIVE_KEY.to_vec()])
        .unwrap();
    // c1: vote durable. c2: vote batch pending. c3: vote durable, adoption
    // of the leader order pending.
    let eff1 = f.step(e1);
    f.step(durable_of(&eff1).remove(0));
    let _eff2 = f.step(e2);
    let eff3 = f.step(e3);
    f.step(durable_of(&eff3).remove(0));
    let adopt = f.step(peer(0, proposal_from(&leader_view, c3, 0)));
    assert_eq!(
        adopt.len(),
        1,
        "adoption batch submitted, not yet durable: {:?}",
        f.take_rejections()
    );
    assert!(
        f.table().phase_of(&c3) >= Some(Phase::Accept),
        "in memory the adoption (and slow learning) already happened"
    );
    let report = f.report(ballot(1, 2));
    let entries: Vec<(CommandId, Phase)> = report
        .entries
        .iter()
        .map(|e| (e.command, e.phase))
        .collect();
    assert!(entries.contains(&(c1, Phase::PreAccept)));
    assert!(
        !entries.iter().any(|(c, _)| *c == c2),
        "an undurable vote is not stable"
    );
    assert!(
        entries.contains(&(c3, Phase::PreAccept)),
        "the durable phase, not the pending adoption"
    );
    assert!(report.entries.iter().all(|e| e.payload_present));
    assert_eq!(report.committed_ballot, ballot(0, 0));
    // Once the adoption is durable the report reflects it.
    f.step(durable_of(&adopt).remove(0));
    let report = f.report(ballot(1, 2));
    assert!(
        report
            .entries
            .iter()
            .any(|e| e.command == c3 && e.phase == Phase::Accept)
    );
    // The leader's report likewise comes from its durable proposals.
    let mut l = leader();
    let (e1, c1) = admitted(1, 1);
    let eff = l.step(e1);
    assert!(
        l.report(ballot(1, 2)).entries.is_empty(),
        "pending proposal is not reported"
    );
    // The proposal batch carries the leader's acceptance, since nothing
    // precedes c1 (task-d89): once it is durable the report says ACCEPT.
    l.step(durable_of(&eff).remove(0));
    let entries = l.report(ballot(1, 2)).entries;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].command, c1);
    assert_eq!(entries[0].phase, Phase::Accept);
}

/// What an assembler says of the pages it holds, and that a bound set after
/// some arrived drops them, to be asked for again (#448 review).
#[test]
fn a_bound_set_late_drops_the_pages_that_came_before_it() {
    let store = coord_types::ids::StoreInstanceId(r(1).0);
    let mut f = follower(1);
    for i in 1..=3u8 {
        let (e, _) = admitted(u64::from(i), i);
        let eff = f.step(e);
        f.step(durable_of(&eff).remove(0));
    }
    let report = f.report(ballot(1, 2));
    let pages = paginate(&report, store, 1);
    assert_eq!(pages.len(), 3);
    let mut asm = ReportAssembler::new(ballot(1, 2));
    asm.accept(pages[0].clone()).unwrap();
    assert_eq!(asm.all_pages_held().count(), 0);
    asm.accept(pages[1].clone()).unwrap();
    asm.accept(pages[2].clone()).unwrap();
    assert_eq!(asm.all_pages_held().copied().collect::<Vec<_>>(), [r(1)]);
    // The bound there was already: nothing changes.
    asm.bound_entries(usize::MAX);
    assert_eq!(asm.complete(), vec![report.clone()]);
    // Two pages at most: the report is past it, as its pages say again.
    asm.bound_entries(1);
    assert_eq!(asm.max_pages(), 2);
    assert_eq!(asm.pages_held(), 0);
    assert_eq!(asm.missing(&r(1)), None);
    assert_eq!(asm.accept(pages[0].clone()), Err(PageError::PastBound));
    assert_eq!(asm.past_bound().get(&r(1)), Some(&3));
    // And within the next one, it is no longer.
    asm.bound_entries(2 * coord_consensus::MAX_PAGE_ENTRIES);
    assert!(asm.past_bound().is_empty());
    for page in pages {
        asm.accept(page).unwrap();
    }
    assert_eq!(asm.complete(), vec![report]);
}

#[test]
fn pages_assemble_only_when_complete_and_verified() {
    let mut f = follower(1);
    let mut commands = Vec::new();
    for i in 1..=7u8 {
        let (e, c) = admitted(u64::from(i), i);
        let eff = f.step(e);
        f.step(durable_of(&eff).remove(0));
        commands.push(c);
    }
    let report = f.report(ballot(1, 2));
    let pages = paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        3,
    );
    assert_eq!(pages.len(), 3);
    assert!(pages.iter().all(|p| p.total == 3));
    // Delivered out of order, with a duplicate: assembled exactly once.
    let mut asm = ReportAssembler::new(ballot(1, 2));
    asm.accept(pages[2].clone()).unwrap();
    assert!(asm.complete().is_empty());
    assert_eq!(asm.incomplete(), vec![r(1)]);
    asm.accept(pages[0].clone()).unwrap();
    asm.accept(pages[0].clone()).unwrap();
    assert!(
        asm.complete().is_empty(),
        "one page still missing never counts"
    );
    asm.accept(pages[1].clone()).unwrap();
    let complete = asm.complete();
    assert_eq!(complete, vec![report.clone()]);
    assert!(asm.incomplete().is_empty());
    // A corrupt page is refused; a page beyond the bound is refused; a page
    // of another ballot is refused; inconsistent totals are refused.
    let mut corrupt = pages[1].clone();
    corrupt.entries.pop();
    assert_eq!(asm.accept(corrupt), Err(PageError::Corrupt));
    let mut huge = pages[0].clone();
    huge.total = coord_consensus::MAX_REPORT_PAGES + 1;
    assert_eq!(asm.accept(huge), Err(PageError::OutOfBounds));
    let mut other = pages[0].clone();
    other.ballot = ballot(2, 2);
    assert_eq!(asm.accept(other), Err(PageError::WrongBallot));
    let mut asm2 = ReportAssembler::new(ballot(1, 2));
    asm2.accept(pages[0].clone()).unwrap();
    let mut inconsistent = paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        2,
    )[1]
    .clone();
    inconsistent.page = 1;
    assert_eq!(asm2.accept(inconsistent), Err(PageError::Inconsistent));
    // Selection never sees an incomplete report: with only one complete
    // report of three voters there are not enough.
    let cfg = BallotConfiguration::c2(
        epoch(),
        ballot(1, 2),
        (0..3).map(r).collect(),
        [r(2), r(0)].into(),
    )
    .unwrap();
    assert_eq!(
        select(&cfg, &asm.complete()),
        Err(RecoveryError::InsufficientReports { have: 1, need: 2 })
    );
    let _ = ReportPage {
        replica: r(9),
        store: coord_types::ids::StoreInstanceId(r(9).0),
        ballot: ballot(1, 2),
        committed_ballot: ballot(0, 0),
        page: 0,
        total: 1,
        entries: vec![],
        snapshot: Digest32([0; 32]),
        digest: Digest32([0; 32]),
    };
}

#[test]
fn a_missing_payload_is_fetched_and_rehashed_never_fabricated() {
    let mut l = leader();
    let mut f = follower(2);
    let (e1, c1) = admitted(1, 1);
    let eff = l.step(e1);
    let released = l.step(durable_of(&eff).remove(0));
    let (_, proposal) = sends(&released)
        .into_iter()
        .find(|(to, m)| *to == r(2) && matches!(m, ProtocolMessage::Proposal(_)))
        .unwrap();
    // The proposal reaches r2 but the client's request never does.
    assert!(f.step(peer(0, proposal)).is_empty());
    assert_eq!(f.missing_payloads(), vec![c1]);
    assert!(
        f.report(ballot(1, 2)).entries.is_empty(),
        "no fabricated entry"
    );
    // r2 fetches; the request needs no durable prerequisite.
    let req = f.request_payloads(r(0));
    let sent = sends(&req);
    assert_eq!(sent.len(), 1);
    assert!(
        matches!(&sent[0].1, ProtocolMessage::PayloadRequest { commands } if commands == &vec![c1])
    );
    let response = l.step(peer(2, sent[0].1.clone()));
    let responses = sends(&response);
    assert_eq!(responses.len(), 1);
    let ProtocolMessage::PayloadResponse { command, payload } = responses[0].1.clone() else {
        panic!()
    };
    assert_eq!(command, c1);
    // A tampered payload does not rehash to the identity: refused, still
    // missing.
    let mut tampered = payload.clone();
    tampered.retry_key = retry_key(9);
    assert!(
        f.step(peer(
            0,
            ProtocolMessage::PayloadResponse {
                command,
                payload: tampered
            }
        ))
        .is_empty()
    );
    assert_eq!(
        f.take_rejections(),
        vec![FollowerRejection::PayloadIdentityMismatch(c1)]
    );
    assert_eq!(f.missing_payloads(), vec![c1]);
    // The genuine payload initializes the command like an admitted
    // request; the held proposal is adopted after the batch, and the
    // report now carries it.
    let effects = f.step(peer(
        0,
        ProtocolMessage::PayloadResponse { command, payload },
    ));
    assert!(f.missing_payloads().is_empty());
    assert!(!effects.is_empty());
    let mut all = effects;
    loop {
        let d = durable_of(&all);
        if d.is_empty() {
            break;
        }
        all = Vec::new();
        for e in d {
            all.extend(f.step(e));
        }
    }
    assert_eq!(
        f.table().phase_of(&c1).map(|p| p >= Phase::Accept),
        Some(true)
    );
    assert!(
        f.report(ballot(1, 2))
            .entries
            .iter()
            .any(|e| e.command == c1)
    );
    // An undurable payload is never served: a fresh leader with a pending
    // proposal answers nothing.
    let mut l2 = leader();
    let (e2, c2) = admitted(2, 2);
    l2.step(e2);
    assert!(
        sends(&l2.step(peer(
            2,
            ProtocolMessage::PayloadRequest { commands: vec![c2] }
        )))
        .is_empty()
    );
}

#[test]
fn old_ballot_work_is_held_across_recovery_and_required_state_survives_a_crash() {
    let mut f = follower(1);
    let mut storage = StorageModel::default();
    let (e1, c1) = admitted(1, 1);
    let eff = f.step(e1);
    let Effect::Persist(batch) = eff[0].clone() else {
        panic!()
    };
    storage.submit(batch);
    storage
        .complete(match &eff[0] {
            Effect::Persist(b) => b.barrier,
            _ => panic!(),
        })
        .unwrap();
    f.step(durable_of(&eff).remove(0));
    // A promise for ballot 1 (r2) is made and persisted.
    let promise = f.step(peer(
        2,
        ProtocolMessage::NewLeader {
            ballot: ballot(1, 2),
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    let Effect::Persist(pb) = promise[0].clone() else {
        panic!()
    };
    storage.submit(pb.clone());
    storage.complete(pb.barrier).unwrap();
    f.step(durable_of(&promise).remove(0));
    assert_eq!(f.ballots().promised(), ballot(1, 2));
    // A late proposal of ballot 0 is refused: no adoption, no slow ack.
    let mut leader_view = CommandTable::new();
    leader_view
        .initialize(c1, admitted_under(), vec![CONSERVATIVE_KEY.to_vec()])
        .unwrap();
    assert!(
        f.step(peer(0, proposal_from(&leader_view, c1, 0)))
            .is_empty()
    );
    assert_eq!(
        f.take_rejections(),
        vec![FollowerRejection::FencedByPromise {
            promised: ballot(1, 2)
        }]
    );
    assert_eq!(f.table().phase_of(&c1), Some(Phase::PreAccept));
    let before = f.report(ballot(1, 2));
    // Crash: recover from the durable rows; the report is identical and
    // the promise still bounds old messages.
    storage.crash();
    let rows: Vec<(CommandId, CommandRecord)> = storage
        .durable_rows()
        .into_iter()
        .filter(|(c, k, _)| *c == Collection::ProtocolV1.id().0 && k.len() == 41 && k[8] == 0x01)
        .map(|(_, k, v)| {
            (
                CommandId(Digest32(k[9..].try_into().unwrap())),
                decode_dependency(&v).unwrap(),
            )
        })
        .collect();
    let promise_row = storage
        .durable_rows()
        .into_iter()
        .find(|(c, k, _)| *c == Collection::ProtocolV1.id().0 && k.len() == 9)
        .map(|(_, _, v)| coord_consensus::decode_promise(&v).unwrap());
    let mut recovered = Follower::recover(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: 16,
        },
        promise_row,
        rows,
        // The durable payload rows this replica may still serve.
        payload_rows(&storage),
        ExecutionPosition::ZERO,
    );
    recovered.step(Event::Boot {
        boot_id: BootId([2; 16]),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
    });
    assert_eq!(recovered.report(ballot(1, 2)), before);
    assert_eq!(recovered.ballots().promised(), ballot(1, 2));
    assert!(
        recovered
            .step(peer(
                0,
                ProtocolMessage::NewLeader {
                    ballot: ballot(0, 0),
                    executed: coord_types::ids::ExecutionPosition::ZERO,
                    store: coord_types::ids::StoreInstanceId([0; 16]),
                }
            ))
            .is_empty()
    );
    assert!(
        recovered
            .step(peer(0, proposal_from(&leader_view, c1, 0)))
            .is_empty()
    );
    assert_eq!(
        recovered.take_rejections(),
        vec![
            FollowerRejection::Promise(coord_consensus::PromiseRejection::NotHigher {
                promised: ballot(1, 2)
            }),
            FollowerRejection::FencedByPromise {
                promised: ballot(1, 2)
            }
        ]
    );
}

#[test]
fn legal_phase_differences_select_and_incompatible_candidates_are_diagnosed() {
    let (e1, c1) = admitted(1, 1);
    let mut leader_view = CommandTable::new();
    leader_view
        .initialize(c1, admitted_under(), vec![CONSERVATIVE_KEY.to_vec()])
        .unwrap();
    // r1 adopted the leader's order for c1; r2 only voted (PreAccept).
    let mut f1 = follower(1);
    let mut f2 = follower(2);
    for f in [&mut f1, &mut f2] {
        let eff = f.step(e1.clone());
        f.step(durable_of(&eff).remove(0));
    }
    let adopt = f1.step(peer(0, proposal_from(&leader_view, c1, 0)));
    assert_eq!(adopt.len(), 1, "{:?}", f1.take_rejections());
    f1.step(durable_of(&adopt).remove(0));
    let cfg = BallotConfiguration::c2(
        epoch(),
        ballot(1, 2),
        (0..3).map(r).collect(),
        [r(2), r(0)].into(),
    )
    .unwrap();
    let reports = vec![f1.report(ballot(1, 2)), f2.report(ballot(1, 2))];
    let decision = select(&cfg, &reports).unwrap();
    assert_eq!(decision.entries[&c1].phase, Phase::Accept);
    assert_eq!(decision.entries[&c1].deps, vec![]);
    assert!(decision.reproposed.is_empty());
    // Two replicas that adopted different orders for the same command
    // under the same synchronized ballot: diagnosed, never merged.
    let (e2, c2) = admitted(2, 2);
    let mut g1 = follower(1);
    let mut g2 = follower(2);
    for g in [&mut g1, &mut g2] {
        for e in [e1.clone(), e2.clone()] {
            let eff = g.step(e);
            g.step(durable_of(&eff).remove(0));
        }
        // Both adopt c1 first, so c2's proposals can be adopted.
        let a = g.step(peer(0, proposal_from(&leader_view, c1, 0)));
        g.step(durable_of(&a).remove(0));
    }
    let honest = FastAck {
        replica: r(0),
        ballot: ballot(0, 0),
        command: c2,
        deps: vec![c1],
        paths: vec![],
        path: Digest32([1; 32]),
        admission: admitted_under(),
        seqnum: Some(1),
    };
    let mut conflicting = honest.clone();
    conflicting.deps = vec![];
    let a1 = g1.step(peer(0, ProtocolMessage::Proposal(honest)));
    g1.step(durable_of(&a1).remove(0));
    let a2 = g2.step(peer(0, ProtocolMessage::Proposal(conflicting)));
    g2.step(durable_of(&a2).remove(0));
    let reports = vec![g1.report(ballot(1, 2)), g2.report(ballot(1, 2))];
    assert!(matches!(
        select(&cfg, &reports),
        Err(RecoveryError::IncompatibleAccepted { command, .. }) if command == c2
    ));
    let _ = BTreeSet::<u8>::new();
}

/// Durable payload rows of a storage model, as recovery consumes them.
fn payload_rows(storage: &StorageModel) -> Vec<(CommandId, coord_consensus::PayloadRecordV1)> {
    storage
        .durable_rows()
        .into_iter()
        .filter(|(c, _, _)| *c == Collection::PayloadV1.id().0)
        .map(|(_, k, v)| {
            (
                CommandId(coord_types::identity::Digest32(k[..].try_into().unwrap())),
                coord_consensus::decode_payload(&v).unwrap(),
            )
        })
        .collect()
}

/// A replica that is missing many payloads asks for a bounded batch, and
/// a peer answers with a bounded batch, however many were asked for.
///
/// This is not a tidiness rule. The ask repeats on a timer until the
/// content arrives, and every peer frame of a domain shares one bounded
/// lane. Unbounded, the ask answers itself: a replica missing a tableful
/// of payloads asks for all of them several times a second, the peer
/// answers with that many frames each time, the lane fills, and what it
/// drops includes the proposals and acknowledgements that would have let
/// the replica catch up. It then falls further behind and asks for more,
/// and it never returns -- which is exactly what a benchmark caught one
/// voter of three doing, with every read that voter's frontend served
/// refused for the rest of the run.
#[test]
fn payload_transfer_is_bounded_in_both_directions_and_still_covers_everything() {
    let bound = coord_consensus::MAX_PAYLOAD_TRANSFER;
    // Room for twice the bound within new admission, which stops short
    // of the capacity by the recovery reserve (task-d24).
    let mut l = leader_with(32);
    let mut f = follower_with(2, 32);
    // More than the bound and inside the leader's own table capacity, so
    // every one of them really is proposed.
    let wanted = bound * 2;

    // The leader proposes `wanted` commands; every proposal reaches the
    // follower, and not one of the submissions does.
    let mut commands = BTreeSet::new();
    for seq in 1..=wanted as u64 {
        let (event, command) = admitted(seq, 1);
        commands.insert(command);
        let effects = l.step(event);
        for durable in durable_of(&effects) {
            let released = l.step(durable);
            for (to, message) in sends(&released) {
                if to == r(2) && matches!(message, ProtocolMessage::Proposal(_)) {
                    f.step(peer(0, message));
                }
            }
        }
    }
    assert_eq!(
        f.missing_payloads().len(),
        wanted,
        "the follower should be missing every payload it has a proposal for"
    );

    // Each ask is bounded, and successive asks walk the whole set: a
    // bound that always took the same prefix would leave the rest
    // unasked for ever, which is a wedge with a bound on it rather than
    // a fix.
    let mut asked_for = BTreeSet::new();
    for _ in 0..4 {
        let sent = sends(&f.request_payloads(r(0)));
        assert_eq!(sent.len(), 1, "one request frame per ask");
        let ProtocolMessage::PayloadRequest { commands: asked } = &sent[0].1 else {
            panic!("not a payload request: {:?}", sent[0].1);
        };
        assert!(
            asked.len() <= bound,
            "asked for {} payloads, bound is {bound}",
            asked.len()
        );
        asked_for.extend(asked.iter().copied());

        // However many are asked for, the peer answers with at most the
        // same bound.
        let answered = sends(&l.step(peer(2, sent[0].1.clone())));
        assert!(
            answered.len() <= bound,
            "answered with {} payloads, bound is {bound}",
            answered.len()
        );
    }
    assert_eq!(
        asked_for, commands,
        "every missing payload is asked for within a few rounds"
    );

    // And a peer cannot make this leader flood by asking for more than
    // the protocol's own bound.
    let greedy = ProtocolMessage::PayloadRequest {
        commands: commands.iter().copied().collect(),
    };
    let answered = sends(&l.step(peer(2, greedy)));
    assert!(
        answered.len() <= bound,
        "a request for {} payloads was answered with {}",
        commands.len(),
        answered.len()
    );
}

/// A payload answer counts only when it answers the outstanding ask, and
/// once.
///
/// The count paces a replica catching up: its next ask goes the moment
/// the last one was answered in full. Counted on arrival, a late or
/// duplicated answer -- to an ask the retry floor repeated before the
/// first answers landed, or to one a later ask superseded -- satisfied
/// the next ask's threshold, so two asks were in flight instead of one
/// and the bulk lane carried about twice what one ask puts on it. The
/// late answers are still taken; they are only not counted.
#[test]
fn a_late_or_duplicated_payload_answer_does_not_count_as_answering_the_ask() {
    let bound = coord_consensus::MAX_PAYLOAD_TRANSFER;
    // Room for twice the bound within new admission, which stops short
    // of the capacity by the recovery reserve (task-d24).
    let mut l = leader_with(32);
    let mut f = follower_with(2, 32);
    let wanted = bound * 2;
    for seq in 1..=wanted as u64 {
        let (event, _) = admitted(seq, 1);
        let effects = l.step(event);
        for durable in durable_of(&effects) {
            let released = l.step(durable);
            for (to, message) in sends(&released) {
                if to == r(2) && matches!(message, ProtocolMessage::Proposal(_)) {
                    f.step(peer(0, message));
                }
            }
        }
    }
    assert_eq!(f.missing_payloads().len(), wanted);
    let answers = |l: &mut Leader, ask: &ProtocolMessage| {
        sends(&l.step(peer(2, ask.clone())))
            .into_iter()
            .map(|(_, m)| m)
            .collect::<Vec<_>>()
    };
    let ask = |f: &mut Follower| {
        let sent = sends(&f.request_payloads(r(0)));
        assert_eq!(sent.len(), 1, "one request frame per ask");
        sent[0].1.clone()
    };

    // Batch A is asked for, and before its answers land the retry floor
    // asks again -- for batch B, the next part of the missing set.
    let first = ask(&mut f);
    let late = answers(&mut l, &first);
    assert_eq!(late.len(), bound);
    let second = ask(&mut f);
    let ProtocolMessage::PayloadRequest { commands: b } = &second else {
        panic!("not a payload request: {second:?}");
    };
    let current = answers(&mut l, &second);
    assert_eq!(current.len(), b.len());

    // A's answers arrive late. They are taken -- the payloads are no
    // longer missing -- and they do not answer B, except for a command B
    // asked for as well: the one whose turn has come leads every ask
    // until its payload arrives (task-d09), and its late answer is an
    // answer to B too.
    let both = late
        .iter()
        .filter(|m| {
            matches!(m, ProtocolMessage::PayloadResponse { command, .. } if b.contains(command))
        })
        .count() as u64;
    assert!(both <= 1, "{both} commands in both asks");
    for m in &late {
        f.step(peer(0, m.clone()));
    }
    assert_eq!(f.missing_payloads().len(), wanted - bound);
    assert_eq!(
        f.payloads_answered(),
        both,
        "late answers to a superseded ask counted as answering the current one"
    );

    // B's own answers count, one each.
    for m in &current {
        f.step(peer(0, m.clone()));
    }
    assert_eq!(f.payloads_answered(), b.len() as u64);

    // And duplicates of them -- the answers to a repeated ask -- do not
    // count again.
    for m in &current {
        f.step(peer(0, m.clone()));
    }
    assert_eq!(
        f.payloads_answered(),
        b.len() as u64,
        "a duplicated answer counted twice"
    );
}

/// The two payload-transfer messages are recognized from the byte the
/// encoder writes, and nothing else is.
///
/// The routing that sends catch-up traffic down the bulk lane reads this
/// byte rather than decoding the frame, so a variant added above them in
/// the enum has to fail here rather than quietly send proposals to the
/// bulk lane or payloads to the control one.
#[test]
fn payload_transfer_is_recognized_from_the_encoded_discriminant() {
    let command = CommandId(Digest32([1; 32]));
    let request = ProtocolMessage::PayloadRequest {
        commands: vec![command],
    };
    let response = ProtocolMessage::PayloadResponse {
        command,
        payload: coord_consensus::PayloadRecordV1 {
            ack_through: 0,
            retry_key: retry_key(1),
            logical: vec![1, 2, 3],
            admission: None,
        },
    };
    // A catch-up exchange is bulk transfer too (task-d08): a page can be
    // a megabyte, and must not hold up a vote behind it.
    let catch_up = ProtocolMessage::CatchUpRequest {
        ballot: ballot(1, 0),
        after: coord_types::ids::ExecutionPosition::ZERO,
    };
    let page = ProtocolMessage::CatchUpPage {
        ballot: ballot(1, 0),
        after: coord_types::ids::ExecutionPosition::ZERO,
        through: coord_types::ids::ExecutionPosition::ZERO,
        entries: vec![],
    };
    for message in [&request, &response, &catch_up, &page] {
        assert!(
            coord_consensus::is_payload_transfer(&message.encode()),
            "payload transfer not recognized: {message:?}"
        );
    }
    let not_transfer = [
        ProtocolMessage::NewLeader {
            ballot: ballot(1, 0),
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
        ProtocolMessage::Promise {
            ballot: ballot(1, 0),
            synced: ballot(0, 0),
            replica: r(1),
            store: coord_types::ids::StoreInstanceId(r(1).0),
        },
        ProtocolMessage::LeaderReply {
            ballot: ballot(0, 0),
            command,
            seqnum: 1,
            deps: vec![],
            path: Digest32([3; 32]),
        },
    ];
    for message in &not_transfer {
        assert!(
            !coord_consensus::is_payload_transfer(&message.encode()),
            "not payload transfer, but recognized as it: {message:?}"
        );
    }
}

/// The order a Sync's entries are re-proposed in, as it was first
/// written: one scan of the entries left, in identity order, per pass,
/// placing each whose entry dependencies are placed.
fn entry_order_by_passes(
    decision: &coord_consensus::SyncDecision,
) -> Result<Vec<CommandId>, Vec<CommandId>> {
    let mut order = Vec::new();
    let mut placed = BTreeSet::new();
    let mut remaining: Vec<CommandId> = decision.entries.keys().copied().collect();
    while !remaining.is_empty() {
        let before = remaining.len();
        remaining.retain(|c| {
            let ready = decision.entries[c]
                .deps
                .iter()
                .all(|d| !decision.entries.contains_key(d) || placed.contains(d));
            if ready {
                order.push(*c);
                placed.insert(*c);
            }
            !ready
        });
        if remaining.len() == before {
            return Err(remaining);
        }
    }
    Ok(order)
}

/// task-d24 review: `entry_order` walks the dependency graph once instead
/// of scanning every entry per pass, and gives the same order, and the
/// same commands on a cycle, as the scan did: over random graphs with
/// dependencies on both sides of identity order, outside the entries,
/// repeated, on the entry itself, and in cycles.
#[test]
fn entry_order_is_the_order_of_placing_by_passes() {
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut rand = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let id = |n: u64| {
        let mut d = [0u8; 32];
        d[..8].copy_from_slice(&n.to_be_bytes());
        CommandId(Digest32(d))
    };
    for round in 0..500 {
        let n = 1 + rand() % 40;
        let cyclic = round % 4 == 0;
        let mut entries = std::collections::BTreeMap::new();
        for i in 0..n {
            let mut deps = Vec::new();
            for _ in 0..rand() % 4 {
                // Mostly earlier commands, so most rounds are acyclic;
                // outside the entries (n..2n) now and then.
                let d = match rand() % 8 {
                    0 => n + rand() % n,
                    1 if cyclic => rand() % n,
                    _ if i > 0 => rand() % i,
                    _ => n,
                };
                deps.push(if d < n { id(d * 7919 % n) } else { id(d) });
            }
            // Identity order is not dependency order: the command's
            // identity is a permutation of its creation index.
            let c = id(i * 7919 % n);
            entries.insert(
                c,
                coord_consensus::SyncEntry {
                    command: c,
                    phase: Phase::Accept,
                    deps,
                    path: Digest32([0; 32]),
                    paths: vec![],
                    seqnum: 1,
                    admission: None,
                },
            );
        }
        let decision = coord_consensus::SyncDecision {
            ballot: ballot(1, 1),
            source_ballot: ballot(0, 0),
            entries,
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        assert_eq!(
            coord_consensus::entry_order(&decision),
            entry_order_by_passes(&decision),
            "round {round}"
        );
    }
}

// ---------------------------------------------------------------------
// task-d121, C5b: the fast case, directed (the plan's re-review schedule).
// ---------------------------------------------------------------------

/// Voter `me` among `n`.
fn identity_among(me: u8, n: u8) -> ConfigurationIdentity {
    ConfigurationIdentity {
        voters: (0..n).map(r).collect(),
        ..identity(me)
    }
}

/// An outside command on the conservative key, its payload as the
/// client's frontend wrote it.
fn chained(seq: u64) -> (CommandId, coord_consensus::PayloadRecordV1) {
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: vec![7],
            value: seq.to_be_bytes().to_vec(),
            lease: None,
            prev_kv: false,
        }),
    );
    let rk = RetryKey {
        session_id: SessionId([9; 16]),
        ..retry_key(seq)
    };
    let command = CommandId::derive(&rk, &request).unwrap();
    let payload = coord_consensus::PayloadRecordV1 {
        retry_key: rk,
        logical: postcard::to_allocvec(&request).unwrap(),
        admission: None,
        ack_through: 0,
    };
    (command, payload)
}

/// `c` held at `phase` naming `deps`, under `payload`'s digest.
fn held(
    phase: Phase,
    deps: Vec<CommandId>,
    payload: &coord_consensus::PayloadRecordV1,
) -> CommandRecord {
    CommandRecord {
        phase,
        deps,
        keys: vec![CONSERVATIVE_KEY.to_vec()],
        payload: Some(payload.admission_digest()),
        paths: Vec::new(),
        synced_seq: Some(1),
        path: coord_consensus::empty_path(),
    }
}

fn sync_entry(
    c: CommandId,
    deps: Vec<CommandId>,
    payload: &coord_consensus::PayloadRecordV1,
) -> coord_consensus::SyncEntry {
    coord_consensus::SyncEntry {
        command: c,
        phase: Phase::Accept,
        deps,
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 1,
        admission: Some(payload.admission_digest()),
    }
}

/// Settle `effects` of voter `from` among `voters`: every send to one of
/// them is delivered, and what each makes durable is settled, until
/// nothing more is sent among them.
fn pump(voters: &mut [(u8, &mut Follower)], from: u8, effects: Vec<Effect>) {
    let mut queue: std::collections::VecDeque<(u8, Effect)> =
        effects.into_iter().map(|e| (from, e)).collect();
    let mut steps = 0;
    while let Some((at, effect)) = queue.pop_front() {
        steps += 1;
        assert!(steps < 10_000, "did not settle");
        let (to, event) = match &effect {
            Effect::Persist(_) => {
                let Some(event) = durable_of(core::slice::from_ref(&effect)).pop() else {
                    continue;
                };
                (at, event)
            }
            Effect::SendWhenDurable { to, frame, .. } => {
                let Ok(message) = ProtocolMessage::decode(frame) else {
                    continue;
                };
                let Some(i) = voters.iter().position(|(v, _)| r(*v) == to.replica) else {
                    continue;
                };
                (voters[i].0, peer(at, message))
            }
            _ => continue,
        };
        let i = voters.iter().position(|(v, _)| *v == to).unwrap();
        let out = voters[i].1.step(event);
        queue.extend(out.into_iter().map(|e| (to, e)));
    }
}

/// The re-review's fast case (task-d121, C5b; the plan's "Why no fast
/// decision stands behind `D`"), set up at `b7` among `n` voters: `r0`
/// leads `b7`, and its Sync keeps `A` and `X` at ACCEPT, `X` naming `D`,
/// and re-proposes `D`, which names `A`: every command is on the
/// conservative key, so the order is `A`, `D`, `X`, then `C`. Only `r0` holds `D`'s payload. Each other
/// fast-set member refused `D`'s re-proposal and took the Sync, so `X`
/// waits uninstalled there, unless [`MemberD`] says it holds `D`. The
/// voters outside the fast set hold no `D`.
struct FastCase {
    voters: Vec<Follower>,
    d: CommandId,
    x: CommandId,
}

/// What each fast-set member other than `r0` holds of `D`.
#[derive(Clone, Copy, PartialEq)]
enum MemberD {
    /// Nothing: the `Behind` shape.
    Absent,
    /// `D`'s record at ACCEPT without its payload: the payload shape.
    Record,
    /// `D`'s record at ACCEPT with its payload: the payload shape's
    /// comparison, where a report supplies it.
    WithPayload,
}

/// The fast-set members of `b7` among `n` voters, `r0` first.
fn fast_set_of(n: u8) -> BTreeSet<ReplicaId> {
    BallotConfiguration::c2_default(epoch(), ballot(7, 0), (0..n).map(r).collect())
        .unwrap()
        .fast_set()
        .clone()
}

fn fast_case(n: u8, member_d: MemberD) -> FastCase {
    let b7 = ballot(7, 0);
    let promise = coord_consensus::PromiseRecordV1 {
        promised: b7,
        synced: b7,
    };
    FastCase {
        voters: (0..n)
            .map(|me| fast_case_voter(n, me, member_d, promise.clone(), None))
            .collect(),
        d: chained(2).0,
        x: chained(3).0,
    }
}

/// Voter `me` of [`fast_case`], booted from its durable state under
/// `promise`: as set up, or restarted later, holding `besides` (a
/// command, its payload and record) as well.
fn fast_case_voter(
    n: u8,
    me: u8,
    member_d: MemberD,
    promise: coord_consensus::PromiseRecordV1,
    besides: Option<(CommandId, coord_consensus::PayloadRecordV1, CommandRecord)>,
) -> Follower {
    let b6 = ballot(6, 0);
    let b7 = ballot(7, 0);
    let (a, pa) = chained(1);
    let (d, pd) = chained(2);
    let (x, px) = chained(3);
    let sync7 = coord_consensus::SyncDecision {
        ballot: b7,
        source_ballot: b6,
        entries: [
            (a, sync_entry(a, vec![], &pa)),
            (x, sync_entry(x, vec![d], &px)),
        ]
        .into(),
        reproposed: [d].into(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let mut rows = vec![
        (a, held(Phase::Accept, vec![], &pa)),
        (x, held(Phase::Accept, vec![d], &px)),
    ];
    let mut payloads = vec![(a, pa), (x, px)];
    if me == 0 {
        rows.push((d, held(Phase::Accept, vec![a], &pd)));
        payloads.push((d, pd));
    } else if member_d != MemberD::Absent && fast_set_of(n).contains(&r(me)) {
        rows.push((d, held(Phase::Accept, vec![a], &pd)));
        if member_d == MemberD::WithPayload {
            payloads.push((d, pd));
        }
    }
    if let Some((c, pc, record)) = besides {
        rows.push((c, record));
        payloads.push((c, pc));
    }
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity_among(me, n),
            quorum: BallotConfiguration::c2_default(epoch(), b7, (0..n).map(r).collect()).unwrap(),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: 16,
        },
        Some(promise),
        None,
        rows,
        payloads,
        [(b7, sync7)],
        ExecutionPosition::ZERO,
    );
    f.step(boot_event());
    f
}

/// `C`, submitted to voter `me` in `b7`'s fast path: its durable
/// pre-acceptance, and whether it sent `r0` a fast acknowledgement of it.
fn pre_accepted(
    f: &mut Follower,
    me: u8,
    submission: Event,
    c: CommandId,
) -> (CommandRecord, bool) {
    let out = f.step(submission);
    let mut sent = Vec::new();
    for e in durable_of(&out) {
        sent.extend(sends(&f.step(e)));
    }
    let Some(record) = f.table().record(&c).cloned() else {
        panic!("voter {me} holds no C: {:?}", f.take_rejections());
    };
    assert_eq!(record.phase, Phase::PreAccept);
    let voted = sent.into_iter().any(
        |(to, m)| matches!(m, ProtocolMessage::FastAck(ack) if to == r(0) && ack.command == c),
    );
    (record, voted)
}

/// The rule on, as a domain that activated `decided-nothing` runs it.
fn ruled(f: &mut Follower) {
    f.set_selection_rules(coord_consensus::SelectionRules {
        leave_out_unheld: true,
        decide_nothing: true,
    });
}

/// `o` campaigns for `b` and hears only from `heard`: every message
/// among them is delivered, and none to or from another voter. Then the
/// wait for the reports it hasn't read ends, as task-d120's bound
/// passes, and the exchange runs on.
fn campaign_among(voters: &mut [Follower], o: u8, b: Ballot, heard: &[u8]) {
    let mut among: Vec<(u8, &mut Follower)> = voters
        .iter_mut()
        .enumerate()
        .filter(|(i, _)| *i as u8 == o || heard.contains(&(*i as u8)))
        .map(|(i, f)| (i as u8, f))
        .collect();
    let at = among.iter().position(|(i, _)| *i == o).unwrap();
    let out = among[at].1.campaign(b);
    pump(&mut among, o, out);
    let at = among.iter().position(|(i, _)| *i == o).unwrap();
    let out = among[at].1.end_report_wait();
    pump(&mut among, o, out);
}

/// Each fast-set member holds `C` as its fast vote with `{X}`, a fast
/// quorum, so `C` is decided at `b7`.
///
/// No voter casts such a vote any more: `b7`'s Sync isn't installed whole at
/// any of them, so what they pre-accept isn't one (task-d150). But a voter
/// that ran a version from before that rule can hold one in its store, and a
/// selection still reads it. So each restarts on the row that such a version
/// wrote: the same, on one path.
///
/// No `Leader` is built and no acknowledgement
/// is delivered: `r0` stands in for `b7`'s leader by its own fast vote,
/// and the caller decides what it learned. Then `r0` is lost, and `o`,
/// the first voter outside the fast set, campaigns for `b8` with the rule
/// on, hearing a majority: the members but `r0`, and `o`. Returns `C`,
/// its payload as `r0` holds it, `o` and the voters `o` heard.
fn decide_fast_and_lose_r0(
    n: u8,
    voters: &mut [Follower],
    member_d: MemberD,
    x: CommandId,
) -> (CommandId, coord_consensus::PayloadRecordV1, u8, Vec<u8>) {
    let fast = fast_set_of(n);
    let (submission, c) = admitted(1, 7);
    for v in &fast {
        let i = v.0[0];
        let f = &mut voters[usize::from(i)];
        let (mut record, voted) = pre_accepted(f, i, submission.clone(), c);
        assert_eq!(record.deps, vec![x], "member {i} holds C with {{X}}");
        assert!(!voted, "member {i} voted before b7's Sync was installed");
        record.path = Digest32([0x7c; 32]);
        let payload = f.payload(&c).cloned().expect("it holds C's payload");
        let b7 = ballot(7, 0);
        let promise = coord_consensus::PromiseRecordV1 {
            promised: b7,
            synced: b7,
        };
        *f = fast_case_voter(n, i, member_d, promise, Some((c, payload, record)));
    }
    let c_payload = voters[0]
        .payload(&c)
        .cloned()
        .expect("r0 holds C's payload");
    let members: Vec<u8> = fast.iter().map(|v| v.0[0]).filter(|i| *i != 0).collect();
    let outside: Vec<u8> = (0..n).filter(|i| !fast.contains(&r(*i))).collect();
    let o = outside[0];
    // `c2_default`'s fast set is a majority, so the members but `r0` and
    // `o` make one (Gemini on #340).
    assert_eq!(members.len() + 1, usize::from(n) / 2 + 1);
    let heard = members;
    for f in voters.iter_mut() {
        ruled(f);
    }
    campaign_among(voters, o, ballot(8, o), &heard);
    (c, c_payload, o, heard)
}

/// The fast case at `n` voters, in the `Behind` shape (the plan's
/// acceptance, C5b). When `r0_learned`, `r0` comes back holding `C` at
/// COMMIT, as `b7`'s leader would once it counted the fast quorum: the
/// test restarts it on that record, since no `Leader` is built. Or else
/// it comes back holding only its own fast vote, at PRE-ACCEPT, its
/// commit row never durable, and the selection carries `C` by the
/// possible-fast rule (Gemini on #340).
fn the_fast_case_at(n: u8, r0_learned: bool) {
    let FastCase {
        mut voters, d, x, ..
    } = fast_case(n, MemberD::Absent);
    // The fast set decides C with `{X}`; `r0` is lost, and `o` campaigns.
    let (c, c_payload, o, heard) = decide_fast_and_lose_r0(n, &mut voters, MemberD::Absent, x);
    let b8 = ballot(8, o);
    let candidate = &mut voters[usize::from(o)];
    // The order check drops C behind D, which no report holds and `o`
    // doesn't hold decided, so condition 5 keeps the rule off: D is not
    // decided as nothing, C is bound under no other dependencies, and the
    // campaign gives up as `Behind` on D.
    let rejections = candidate.take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::Behind { missing: d }),
        "{rejections:?}"
    );
    assert!(candidate.won().is_none(), "no selection was bound");
    assert_eq!(candidate.nothing_kept_by_drop(), 1);
    assert_eq!(candidate.report_waits(), 1, "it waited for r0's report");
    for v in &heard {
        let f = &voters[usize::from(*v)];
        assert!(
            f.table().record(&c).is_none_or(|rec| rec.deps == vec![x]),
            "voter {v} holds C under {{X}} or not at all"
        );
        assert!(
            f.table().record(&d).is_none_or(|rec| !rec.is_nothing()),
            "voter {v} holds D as nothing"
        );
    }
    // With `r0` back, the selection carries C with `{X}`, and D and X
    // from `r0`'s ACCEPT, and the domain leads. `o` gave its campaign up for this boot, so it
    // restarts from its durable state first.
    voters[usize::from(o)] = fast_case_voter(
        n,
        o,
        MemberD::Absent,
        coord_consensus::PromiseRecordV1 {
            promised: b8,
            synced: ballot(7, 0),
        },
        None,
    );
    ruled(&mut voters[usize::from(o)]);
    if r0_learned {
        voters[0] = fast_case_voter(
            n,
            0,
            MemberD::Absent,
            coord_consensus::PromiseRecordV1 {
                promised: ballot(7, 0),
                synced: ballot(7, 0),
            },
            Some((
                c,
                c_payload.clone(),
                held(Phase::Commit, vec![x], &c_payload),
            )),
        );
        ruled(&mut voters[0]);
    } else {
        assert_eq!(
            voters[0].table().record(&c).map(|rec| rec.phase),
            Some(Phase::PreAccept),
            "r0 holds its own fast vote"
        );
    }
    let b9 = ballot(9, o);
    let mut all: Vec<u8> = (0..n).filter(|i| *i != o).collect();
    all.sort_unstable();
    campaign_among(&mut voters, o, b9, &all);
    let candidate = &mut voters[usize::from(o)];
    let Some(won) = candidate.won().cloned() else {
        panic!("o did not lead: {:?}", candidate.take_rejections());
    };
    assert_eq!(won.ballot, b9);
    // Nothing decided as nothing, as a re-proposal or a marked entry.
    assert!(won.nothing.is_empty(), "{won:?}");
    assert!(
        !won.entries.values().any(|e| e
            .admission
            .as_ref()
            .is_some_and(coord_consensus::is_nothing)),
        "{won:?}"
    );
    assert_eq!(
        won.entries.get(&c).map(|e| e.deps.clone()),
        Some(vec![x]),
        "C carried with {{X}}"
    );
    assert!(!won.reproposed.contains(&c), "C not re-proposed");
    assert_eq!(
        won.entries.get(&d).map(|e| e.deps.clone()),
        Some(vec![chained(1).0]),
        "D carried from r0's ACCEPT, naming A"
    );
    assert_eq!(
        won.entries.get(&x).map(|e| e.deps.clone()),
        Some(vec![d]),
        "X carried naming D"
    );
}

/// The fast case, directed at three voters (task-d121, C5b; the plan's
/// "Why no fast decision stands behind `D`", #315's re-review, seed 147
/// with seed 905's reports): `r0` leads `b7`, `m` refuses `D` and `X`
/// waits uninstalled, `{r0, m}` decide `C` fast, `r0` is lost, and `o`
/// reads `{o, m}`. No seed reaches it, so real machines are driven
/// message by message. With the rule on, the order check counts the
/// drop, condition 5 keeps the rule off, and the campaign gives up as
/// `Behind`; with `r0` back, the selection carries C with `{X}`, whether
/// `r0` holds C committed or only its own fast vote.
///
/// **Control:** with condition 5 off (`recovery::decide_nothing` not
/// returning on `found && dropped`), `o`'s selection decides D as
/// nothing and re-proposes C, which the fast quorum decided with `{X}`:
/// `o` binds that selection, and both this test and the five-voter one
/// fail at the `Behind` give-up. The payload-shape tests pass either way,
/// as their selections count no drop.
#[test]
fn the_fast_case_behind_a_dependency_no_report_holds_gives_up_and_leads_once_r0_is_back() {
    the_fast_case_at(3, true);
    the_fast_case_at(3, false);
}

/// [`the_fast_case_behind_a_dependency_no_report_holds_gives_up_and_leads_once_r0_is_back`]
/// at five voters: a third fast-set member beside `m`, and a second
/// voter beside `o`. `{r0, m, m'}` decide C fast, and `o` reads
/// `{o, m, m'}`.
#[test]
fn the_fast_case_at_five_voters_gives_up_and_leads_once_r0_is_back() {
    the_fast_case_at(5, true);
    the_fast_case_at(5, false);
}

/// The fast case in the payload shape at `n` voters (the plan's
/// acceptance, C5b): each fast-set member other than `r0` holds `D`'s
/// record without its payload and voted for `C` with `{X}`. After
/// `r0`, `D`'s only payload holder, is lost, `o`'s selection with the
/// rule on keeps `C` as the same selection keeps it where a report
/// supplies `D`'s payload, and `C`'s decided value, `{X}`, is unchanged.
fn the_fast_case_in_the_payload_shape_at(n: u8) {
    let selected = |member_d| {
        let FastCase { mut voters, d, x } = fast_case(n, member_d);
        let (c, _, o, _) = decide_fast_and_lose_r0(n, &mut voters, member_d, x);
        let candidate = &mut voters[usize::from(o)];
        let Some(won) = candidate.won().cloned() else {
            panic!("o did not lead: {:?}", candidate.take_rejections());
        };
        assert_eq!(candidate.nothing_kept_by_drop(), 0);
        (won, c, d, x)
    };
    let (shape, c, d, x) = selected(MemberD::Record);
    let (supplied, ..) = selected(MemberD::WithPayload);
    assert_eq!(
        shape.entries.get(&c).map(|e| e.deps.clone()),
        Some(vec![x]),
        "C kept with {{X}}"
    );
    assert!(!shape.reproposed.contains(&c), "C not re-proposed");
    assert_eq!(
        shape.entries.keys().collect::<Vec<_>>(),
        supplied.entries.keys().collect::<Vec<_>>(),
        "the same entries as with D's payload supplied"
    );
    for (k, e) in &shape.entries {
        let s = &supplied.entries[k];
        assert_eq!((e.phase, &e.deps), (s.phase, &s.deps), "entry {k:?}");
    }
    assert_eq!(shape.reproposed, supplied.reproposed);
    // The rule fired: D stays an entry, decided as nothing, where the
    // comparison carries it with its payload's admission.
    assert_eq!(
        shape.entries.get(&d).and_then(|e| e.admission),
        Some(coord_consensus::NOTHING_ADMISSION),
        "D stays an entry, as nothing"
    );
    assert_ne!(
        supplied.entries.get(&d).and_then(|e| e.admission),
        Some(coord_consensus::NOTHING_ADMISSION)
    );
}

#[test]
fn the_fast_case_in_the_payload_shape_keeps_c_as_with_ds_payload() {
    the_fast_case_in_the_payload_shape_at(3);
}

#[test]
fn the_fast_case_in_the_payload_shape_at_five_voters_keeps_c_as_with_ds_payload() {
    the_fast_case_in_the_payload_shape_at(5);
}
