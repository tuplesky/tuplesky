//! task-d22: every collector entry the voters refuse ends.
//!
//! A voter answered three refusals with no effect at all -- a request
//! under other admission facts, another payload under a bound retry key,
//! a duplicate whose payload it had forgotten -- and the collector
//! removed an entry only when it settled, so each such entry held one of
//! the domain's pending slots for good. A voter now says why it refused,
//! and the collector settles on it: a retry key bound to another request
//! is a conflict, and the other two are answered from the durable record.
//! An entry holding neither half of a release is asked for again, and so
//! is every entry after a ballot change.

use std::collections::BTreeSet;

use coord_collector::{
    Collector, CollectorConfig, CollectorEvent, EvidenceError, HoldReason, MismatchCheck,
    MonotonicMillis, OfferOutcome, Offered, Progress, RELAY_FALLBACK_MILLIS, SOLICIT_AFTER_MILLIS,
    SettleError, SubmitRefusal, Submitted,
};
use coord_consensus::{BallotConfiguration, ProtocolMessage, SubmissionRefusal};
use coord_core::capability::{AdmissionReceipt, AttestedAdmission, VerifierToken};
use coord_core::event::{AdmittedRequest, PeerProvenance};
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::*;
use coord_types::wire_v1::{MessageV1, OutcomeV1, PeerRole, RequestV1, codes};
use coord_types::{CommandId, RetryKey};

const NS: NamespaceId = NamespaceId([5; 16]);
const SESSION: SessionId = SessionId([3; 16]);
const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);
const CLIENT: ClientInstanceId = ClientInstanceId([4; 16]);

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

fn quorum(b: Ballot) -> BallotConfiguration {
    let fast: BTreeSet<ReplicaId> = (0..2).map(r).collect();
    BallotConfiguration::c2(epoch(), b, (0..3).map(r).collect(), fast).unwrap()
}

fn admitted(seq: u64) -> (CommandId, AdmittedRequest) {
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::Put(PutOp {
            key: b"k".to_vec(),
            value: seq.to_be_bytes().to_vec(),
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();
    let key = RetryKey {
        cluster_id: CLUSTER,
        domain_id: DOMAIN,
        session_id: SESSION,
        client_instance_id: CLIENT,
        request_sequence: RequestSequence::new(seq).unwrap(),
    };
    let command = CommandId::derive(&key, &logical).unwrap();
    (
        command,
        AdmittedRequest {
            receipt: AdmissionReceipt::submitting(
                VerifierToken::for_boundary(),
                AttestedAdmission {
                    cluster: CLUSTER,
                    domain: DOMAIN,
                    session: SESSION,
                    rule_generation: 1,
                    scope_ceiling: u32::MAX,
                    receipt_id: Digest32([7; 32]),
                    admitted_at_ticks: 0,
                },
            ),
            frame: MessageV1::Request(RequestV1::new(key, &logical, 0, 0).unwrap())
                .encode()
                .unwrap(),
        },
    )
}

fn collector(max_pending: usize) -> Collector {
    Collector::traced(CollectorConfig {
        quorum: quorum(ballot(0, 0)),
        max_pending,
        max_resolved: max_pending,
        max_undelivered_bytes: usize::MAX,
    })
}

fn submit(c: &mut Collector, seq: u64) -> CommandId {
    let (command, request) = admitted(seq);
    assert!(matches!(
        c.submit(MonotonicMillis::ZERO, &request),
        Ok(Submitted::FanOut(_))
    ));
    command
}

fn from(i: u8) -> PeerProvenance {
    PeerProvenance::from_transport(
        r(i),
        ReplicaIncarnation::new(1).unwrap(),
        PeerRole::Voter,
        1,
    )
}

fn refused(command: CommandId, refusal: SubmissionRefusal) -> ProtocolMessage {
    ProtocolMessage::Refused {
        ballot: ballot(0, 0),
        command,
        refusal,
    }
}

/// A session sends 256 retries the voters refuse, one per pending slot:
/// the domain is full, each refusal ends its entry, and the domain serves
/// new work again.
#[test]
fn refused_retries_free_every_pending_slot() {
    let mut c = collector(256);
    let commands: Vec<CommandId> = (1..=256).map(|seq| submit(&mut c, seq)).collect();
    let (_, next) = admitted(1000);
    assert!(
        matches!(
            c.submit(MonotonicMillis::ZERO, &next),
            Err(SubmitRefusal::Backpressure { pending: 256 })
        ),
        "every slot is held"
    );
    for (i, command) in commands.iter().enumerate() {
        let refusal = if i % 2 == 0 {
            SubmissionRefusal::OtherCommand {
                bound: CommandId(Digest32([9; 32])),
            }
        } else {
            SubmissionRefusal::OtherFacts {
                accepted: Digest32([8; 32]),
            }
        };
        let progress = c.on_evidence(from(1), refused(*command, refusal)).unwrap();
        assert_eq!(progress, Progress::Held(HoldReason::AwaitingRecord));
        // This node's record of the key answers it: the other command it
        // binds, or this command's execution.
        let settled = match refusal {
            SubmissionRefusal::OtherCommand { bound } => {
                c.settle_conflict_from_record(*command, bound).unwrap()
            }
            _ => c
                .settle_from_record(
                    *command,
                    Digest32([1; 32]),
                    ExecutionPosition::new(i as u64 + 1).unwrap(),
                    None,
                    b"done",
                )
                .unwrap(),
        };
        assert!(matches!(settled, Progress::Released(_)), "{settled:?}");
    }
    assert_eq!(c.pending(), 0);
    assert!(matches!(
        c.submit(MonotonicMillis::ZERO, &next),
        Ok(Submitted::FanOut(_))
    ));
}

/// A retry key a voter holds bound to another request holds the entry
/// for the record; this node's record of the key, bound to the other
/// request, ends it with a conflict. The answer is not kept for the key:
/// a later release of the command is not compared with it.
#[test]
fn a_key_bound_to_another_request_ends_the_entry_with_a_conflict() {
    let mut c = collector(4);
    let command = submit(&mut c, 1);
    let bound = CommandId(Digest32([9; 32]));
    let progress = c
        .on_evidence(
            from(2),
            refused(command, SubmissionRefusal::OtherCommand { bound }),
        )
        .unwrap();
    assert_eq!(progress, Progress::Held(HoldReason::AwaitingRecord));
    // A record naming the command itself is not a conflict.
    assert!(c.settle_conflict_from_record(command, command).is_err());
    let progress = c.settle_conflict_from_record(command, bound).unwrap();
    let Progress::Released(release) = progress else {
        panic!("{progress:?}");
    };
    assert_eq!(release.command, command);
    assert!(!release.speculative && !release.fast);
    assert!(matches!(
        release.response.outcome,
        OutcomeV1::Err { code, .. } if code == codes::REQUEST_IDENTITY_CONFLICT
    ));
    assert!(!c.is_pending(&command));
    // Another voter's refusal of the same command changes nothing.
    assert_eq!(
        c.on_evidence(
            from(1),
            refused(command, SubmissionRefusal::OtherCommand { bound })
        ),
        Err(EvidenceError::UnknownCommand)
    );
    assert!(c.trace().iter().any(|e| matches!(
        e,
        CollectorEvent::VoterRefused { reason, .. } if reason == "other-command"
    )));
}

/// One voter's refusal is not the domain's decision (Codex review): a
/// minority voter that saw another presentation of the key first refuses
/// the command, while a quorum accepts and executes it. The entry is held,
/// and settles from the votes and the leader's release as any other.
#[test]
fn a_minority_voter_bound_to_another_request_does_not_end_the_entry() {
    let mut c = collector(4);
    let command = submit(&mut c, 1);
    let bound = CommandId(Digest32([9; 32]));
    assert_eq!(
        c.on_evidence(
            from(2),
            refused(command, SubmissionRefusal::OtherCommand { bound })
        ),
        Ok(Progress::Held(HoldReason::AwaitingRecord))
    );
    assert!(
        c.is_pending(&command),
        "the entry was ended on one voter's word"
    );
    // Nothing without a record settles it either.
    assert!(c.half_established().iter().any(|(k, _)| *k == command));
}

/// A command a voter holds under other admission facts, or executed so
/// long ago it forgot the payload, is answered from this node's durable
/// record: with nothing of the collector's own to corroborate it. A
/// command answered on the release alone (task-d100, step A) takes the
/// same path, though it counted nothing to begin with (#204 review).
#[test]
fn other_facts_and_a_forgotten_duplicate_are_answered_from_the_record() {
    for (marked, refusal) in [false, true].into_iter().flat_map(|marked| {
        [
            SubmissionRefusal::OtherFacts {
                accepted: Digest32([8; 32]),
            },
            SubmissionRefusal::Forgotten,
        ]
        .map(|refusal| (marked, refusal))
    }) {
        let mut c = collector(4);
        c.set_answer_on_release(marked);
        let command = submit(&mut c, 1);
        // Before the refusal the record alone settles nothing.
        assert_eq!(
            c.settle_from_record(
                command,
                Digest32([1; 32]),
                ExecutionPosition::new(1).unwrap(),
                None,
                b"done"
            ),
            Err(SettleError::Uncorroborated)
        );
        assert!(c.half_established().is_empty());
        assert_eq!(
            c.on_evidence(from(0), refused(command, refusal)).unwrap(),
            Progress::Held(HoldReason::AwaitingRecord)
        );
        assert_eq!(c.half_established().len(), 1);
        let Progress::Released(release) = c
            .settle_from_record(
                command,
                Digest32([1; 32]),
                ExecutionPosition::new(1).unwrap(),
                None,
                b"done",
            )
            .unwrap()
        else {
            panic!("not released");
        };
        assert!(matches!(release.response.outcome, OutcomeV1::Ok { .. }));
        assert!(c.trace().iter().any(|e| matches!(
            e,
            CollectorEvent::SettledFromRecord { corroborated, .. } if corroborated == "record"
        )));
    }
}

/// A refusal from a replica that is not a voter is not counted.
#[test]
fn a_refusal_from_a_stranger_is_not_counted() {
    let mut c = collector(4);
    let command = submit(&mut c, 1);
    assert_eq!(
        c.on_evidence(from(9), refused(command, SubmissionRefusal::Forgotten)),
        Err(EvidenceError::NotAVoter { sender: r(9) })
    );
    assert!(c.half_established().is_empty());
}

/// A refusal on an observer's or learner's link is not counted, though
/// the replica it names is a voter (design Section 10.1): only a link
/// bound as a voter's carries a voter's word. The same refusal on the
/// voter's own link is counted.
#[test]
fn a_refusal_on_a_non_voter_link_is_not_counted_whatever_replica_it_names() {
    for role in [PeerRole::Observer, PeerRole::Learner] {
        let mut c = collector(4);
        let command = submit(&mut c, 1);
        let posing =
            PeerProvenance::from_transport(r(0), ReplicaIncarnation::new(1).unwrap(), role, 1);
        assert_eq!(
            c.on_evidence(posing, refused(command, SubmissionRefusal::Forgotten)),
            Err(EvidenceError::NotAVoter { sender: r(0) }),
            "{role:?}"
        );
        assert!(c.half_established().is_empty());
        assert_eq!(
            c.on_evidence(from(0), refused(command, SubmissionRefusal::Forgotten)),
            Ok(Progress::Held(HoldReason::AwaitingRecord))
        );
        assert_eq!(c.half_established().len(), 1);
    }
}

/// An entry that holds neither half of a release is submitted to every
/// voter again after `SOLICIT_AFTER_MILLIS`, and from the second time on
/// the record may settle it. One that holds a half is not asked for.
#[test]
fn an_entry_holding_nothing_is_asked_for_again_then_settled_from_the_record() {
    let mut c = collector(4);
    let command = submit(&mut c, 1);
    assert_eq!(
        c.next_solicit(),
        Some(MonotonicMillis::new(SOLICIT_AFTER_MILLIS))
    );
    assert!(
        c.due_solicits(MonotonicMillis::new(SOLICIT_AFTER_MILLIS - 1), 16)
            .is_empty()
    );
    let first = c.due_solicits(MonotonicMillis::new(SOLICIT_AFTER_MILLIS), 16);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].command, command);
    assert_eq!(first[0].targets, (0..3).map(r).collect::<Vec<_>>());
    assert!(
        c.half_established().is_empty(),
        "asked for once, not yet the record's"
    );
    let second = c.due_solicits(MonotonicMillis::new(2 * SOLICIT_AFTER_MILLIS), 16);
    assert_eq!(second.len(), 1);
    assert_eq!(c.half_established(), vec![(command, first[0].retry_key)]);
    assert!(
        c.trace()
            .iter()
            .any(|e| matches!(e, CollectorEvent::Solicited { times: 2, .. }))
    );
}

/// A ballot change voids what an entry held and nothing sends it again:
/// every entry is asked for again at once and may be settled from the
/// record.
#[test]
fn a_ballot_change_asks_for_every_entry_again() {
    let mut c = collector(4);
    let a = submit(&mut c, 1);
    let b = submit(&mut c, 2);
    c.reconfigure(quorum(ballot(1, 1)));
    let asked = c.due_solicits(MonotonicMillis::new(1), 16);
    let commands: BTreeSet<CommandId> = asked.iter().map(|f| f.command).collect();
    assert_eq!(commands, BTreeSet::from([a, b]));
    assert_eq!(c.half_established().len(), 2);
}

fn version(bytes: &[u8]) -> u16 {
    let mut reader = coord_types::wire_v1::FrameReader::new();
    reader.push(bytes).expect("bounded");
    reader
        .next_frame()
        .expect("well formed")
        .expect("complete")
        .version
}

/// task-d102: a relayed entry goes to its ballot's leader alone, and a
/// ballot change re-targets it to the new leader, asked at once with the
/// relayed frame; an entry not relayed is asked of every voter as before.
#[test]
fn a_ballot_change_re_targets_a_relayed_entry_to_the_new_leader() {
    let mut c = collector(4);
    c.set_answer_on_release(true);
    c.set_relay(true);
    let (a, request) = admitted(1);
    let Ok(Submitted::FanOut(fan_out)) = c.submit(MonotonicMillis::ZERO, &request) else {
        panic!("not new work");
    };
    assert_eq!(fan_out.targets, vec![r(0)]);
    assert_eq!(version(&fan_out.frame), coord_collector::VERSION_RELAYED);
    c.set_relay(false);
    let b = submit(&mut c, 2);
    c.reconfigure(quorum(ballot(1, 1)));
    let asked = c.due_solicits(MonotonicMillis::new(1), 16);
    let relayed = asked.iter().find(|f| f.command == a).expect("asked");
    assert_eq!(relayed.targets, vec![r(1)]);
    assert_eq!(version(&relayed.frame), coord_collector::VERSION_RELAYED);
    let fanned = asked.iter().find(|f| f.command == b).expect("asked");
    assert_eq!(fanned.targets, (0..3).map(r).collect::<Vec<_>>());
}

/// task-d102: `NotLeading` says nothing about the command. A relayed
/// entry falls back to fan-out at once; any other waits as it was, and
/// neither is settled from the record on it.
#[test]
fn not_leading_falls_back_a_relayed_entry_and_settles_nothing() {
    let mut c = collector(4);
    c.set_answer_on_release(true);
    let unrelayed = submit(&mut c, 1);
    c.set_relay(true);
    let relayed = submit(&mut c, 2);
    for command in [unrelayed, relayed] {
        assert_eq!(
            c.on_evidence(from(1), refused(command, SubmissionRefusal::NotLeading)),
            Ok(Progress::Held(HoldReason::AwaitingRelease))
        );
    }
    assert_eq!(c.not_leading(), 1, "counted for the relayed entry only");
    assert!(
        c.half_established().is_empty(),
        "nothing is settled from the record"
    );
    let due = c.due_solicits(MonotonicMillis::ZERO, 16);
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].command, relayed);
    assert_eq!(due[0].targets, (0..3).map(r).collect::<Vec<_>>());
    assert_eq!(
        version(&due[0].frame),
        coord_collector::VERSION_ANSWER_ON_RELEASE
    );
    assert_eq!(c.relay_fallbacks(), 1);
    assert!(
        c.trace()
            .iter()
            .any(|e| matches!(e, CollectorEvent::RelayFellBack { .. }))
    );
}

/// Storm fix 3: a relayed entry its leader took and hasn't answered by
/// the bound is asked of that leader alone again, once, with the relayed
/// frame as it was submitted. Only a bound later is it fanned out, to the
/// voters that didn't take it.
#[test]
fn a_relayed_entry_its_leader_took_is_asked_of_the_leader_again_before_it_falls_back() {
    let mut c = collector(4);
    c.set_answer_on_release(true);
    c.set_relay(true);
    let (command, request) = admitted(1);
    let Ok(Submitted::FanOut(relayed)) = c.submit(MonotonicMillis::ZERO, &request) else {
        panic!("not new work");
    };
    assert_eq!(relayed.targets, vec![r(0)]);
    c.offered(
        MonotonicMillis::ZERO,
        &Offered {
            command,
            outcomes: vec![(r(0), OfferOutcome::Queued)],
        },
    );

    let bound = MonotonicMillis::new(RELAY_FALLBACK_MILLIS);
    assert_eq!(c.next_solicit(), Some(bound));
    let before = MonotonicMillis::new(RELAY_FALLBACK_MILLIS - 1);
    assert!(c.due_solicits(before, 16).is_empty());
    let asked = c.due_solicits(bound, 16);
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].command, command);
    assert_eq!(asked[0].targets, vec![r(0)], "the leader alone");
    assert_eq!(asked[0].frame, relayed.frame, "the relayed frame");
    assert_eq!((c.relay_leader_asks(), c.relay_fallbacks()), (1, 0));

    // Once: a bound later it is fanned out.
    let next = MonotonicMillis::new(2 * RELAY_FALLBACK_MILLIS);
    assert_eq!(c.next_solicit(), Some(next));
    let before = MonotonicMillis::new(2 * RELAY_FALLBACK_MILLIS - 1);
    assert!(c.due_solicits(before, 16).is_empty());
    let fanned = c.due_solicits(next, 16);
    assert_eq!(fanned.len(), 1);
    assert_eq!(
        fanned[0].targets,
        vec![r(1), r(2)],
        "the voters that didn't take it"
    );
    assert_eq!(
        version(&fanned[0].frame),
        coord_collector::VERSION_ANSWER_ON_RELEASE
    );
    assert_eq!((c.relay_leader_asks(), c.relay_fallbacks()), (1, 1));
    let steps: Vec<&str> = c
        .trace()
        .iter()
        .filter_map(|e| match e {
            CollectorEvent::RelayAskedLeader { .. } => Some("asked the leader"),
            CollectorEvent::RelayFellBack { .. } => Some("fell back"),
            _ => None,
        })
        .collect();
    assert_eq!(steps, ["asked the leader", "fell back"]);
}

/// Storm fix 3 asks again only a leader that took the relayed frame and
/// may still be leading. One whose link refused the frame up to the bound
/// is fanned out at the bound, and one that said it isn't leading at
/// once, both as before and without asking it again.
#[test]
fn a_relayed_entry_its_leader_never_took_or_refused_is_fanned_out_without_asking_it_again() {
    let mut c = collector(4);
    c.set_answer_on_release(true);
    c.set_relay(true);
    let refused_by_link = submit(&mut c, 1);
    let not_leading = submit(&mut c, 2);
    c.offered(
        MonotonicMillis::ZERO,
        &Offered {
            command: refused_by_link,
            outcomes: vec![(r(0), OfferOutcome::Saturated)],
        },
    );
    c.offered(
        MonotonicMillis::ZERO,
        &Offered {
            command: not_leading,
            outcomes: vec![(r(0), OfferOutcome::Queued)],
        },
    );
    assert_eq!(
        c.on_evidence(from(0), refused(not_leading, SubmissionRefusal::NotLeading)),
        Ok(Progress::Held(HoldReason::AwaitingRelease))
    );
    let now = c.due_solicits(MonotonicMillis::ZERO, 16);
    assert_eq!(now.len(), 1);
    assert_eq!(now[0].command, not_leading);
    assert_eq!(now[0].targets, vec![r(1), r(2)]);

    // (The one fanned out at once is also due its step-A early solicit
    // at this bound, as any step-A entry is.)
    let at_bound = c.due_solicits(MonotonicMillis::new(RELAY_FALLBACK_MILLIS), 16);
    let fanned = at_bound
        .iter()
        .find(|f| f.command == refused_by_link)
        .expect("fanned out at the bound");
    assert_eq!(fanned.targets, (0..3).map(r).collect::<Vec<_>>());
    assert_eq!(
        version(&fanned.frame),
        coord_collector::VERSION_ANSWER_ON_RELEASE
    );
    assert_eq!((c.relay_leader_asks(), c.relay_fallbacks()), (0, 2));
}

/// task-d102: the relay only applies to marked submissions: with answer
/// on release off, a collector set to relay still fans out version 1.
#[test]
fn the_relay_needs_answer_on_release() {
    let mut c = collector(4);
    c.set_relay(true);
    assert!(!c.relays());
    let (_, request) = admitted(1);
    let Ok(Submitted::FanOut(fan_out)) = c.submit(MonotonicMillis::ZERO, &request) else {
        panic!("not new work");
    };
    assert_eq!(fan_out.targets, (0..3).map(r).collect::<Vec<_>>());
    assert_eq!(version(&fan_out.frame), coord_collector::wire::VERSION);
}

/// The golden trace is kept only by a collector made to keep it: the
/// daemon's collector never reads its trace, so one made with `new`
/// records nothing however many transitions it makes (task-d60), and
/// the same transitions on a traced collector are all recorded.
#[test]
fn only_a_traced_collector_keeps_its_trace() {
    let run = |mut c: Collector| {
        let command = submit(&mut c, 1);
        let bound = CommandId(Digest32([9; 32]));
        c.on_evidence(
            from(2),
            refused(command, SubmissionRefusal::OtherCommand { bound }),
        )
        .unwrap();
        c.settle_conflict_from_record(command, bound).unwrap();
        assert!(!c.is_pending(&command));
        c
    };
    let config = || CollectorConfig {
        quorum: quorum(ballot(0, 0)),
        max_pending: 4,
        max_resolved: 4,
        max_undelivered_bytes: usize::MAX,
    };
    let mut plain = run(Collector::new(config()));
    assert!(plain.trace().is_empty());
    assert!(plain.take_trace().is_empty());
    let mut traced = run(Collector::traced(config()));
    assert!(matches!(
        traced.trace(),
        [
            CollectorEvent::Submitted { .. },
            CollectorEvent::VoterRefused { .. },
            ..
        ]
    ));
    let taken = traced.take_trace();
    assert!(taken.len() >= 3, "{taken:?}");
    assert!(traced.trace().is_empty());
}

/// task-d121 (#325): a voter's answer from a decided nothing settles the
/// entry at once, from that one voter, marked or not. It is the one
/// refusal that does: a voter gives it only from a decision. The caller
/// gets the nothing's canonical refusal, what a release of it would have
/// handed over, and the entry no longer waits on a record an executed
/// nothing never writes under its key.
#[test]
fn a_decided_nothing_from_one_voter_ends_the_entry_with_the_canonical_refusal() {
    for marked in [false, true] {
        let mut c = collector(4);
        c.set_answer_on_release(marked);
        let command = submit(&mut c, 1);
        let Progress::Released(release) = c
            .on_evidence(from(2), refused(command, SubmissionRefusal::DecidedNothing))
            .unwrap()
        else {
            panic!("not settled");
        };
        assert_eq!(release.command, command);
        assert!(!release.speculative && !release.fast);
        match &release.response.outcome {
            OutcomeV1::Ok {
                revision: None,
                result,
            } => assert_eq!(
                result.as_slice(),
                coord_storage::retry::decided_nothing_response().as_slice()
            ),
            other => panic!("{other:?}"),
        }
        assert!(c.half_established().is_empty());
        assert!(c.trace().iter().any(|e| matches!(
            e,
            CollectorEvent::SettledFromRecord { corroborated, .. } if corroborated == "decided-nothing"
        )));
        // Another voter's answer finds the command answered.
        assert!(matches!(
            c.on_evidence(from(0), refused(command, SubmissionRefusal::DecidedNothing)),
            Ok(Progress::Settled)
        ));
    }
}

/// The answer one voter's `DecidedNothing` settles is kept for the
/// caller (Astra on #328): a caller whose reply was lost resolves the
/// same invocation, or sends it again, and gets the canonical refusal,
/// not `Unknown` or new work. The leader's late release of the nothing
/// agrees with it whatever position it names, since the refusal names
/// none; a late release of anything else does not.
#[test]
fn a_decided_nothing_from_one_voter_is_kept_for_resolution() {
    use coord_collector::Resolution;
    use coord_types::wire_v1::ResolveRequestV1;
    let nothing = coord_storage::retry::decided_nothing_response();
    let digest = coord_storage::retry::decided_nothing_digest();
    for marked in [false, true] {
        let mut c = collector(4);
        c.set_answer_on_release(marked);
        let (command, request) = admitted(1);
        assert!(matches!(
            c.submit(MonotonicMillis::ZERO, &request),
            Ok(Submitted::FanOut(_))
        ));
        let Progress::Released(answer) = c
            .on_evidence(from(2), refused(command, SubmissionRefusal::DecidedNothing))
            .unwrap()
        else {
            panic!("not settled");
        };
        let resolve = ResolveRequestV1 {
            retry_key: answer.retry_key,
            command_id: command,
        };
        match c.resolve(&resolve) {
            Resolution::Outcome(response) => assert_eq!(response, answer.response),
            other => panic!("marked {marked}: {other:?}"),
        }
        match c.submit(MonotonicMillis::ZERO, &request) {
            Ok(Submitted::Resolved(response)) => assert_eq!(response, answer.response),
            other => panic!("marked {marked}: {other:?}"),
        }
        assert!(matches!(
            release(&mut c, command, digest, nothing.clone()),
            Ok(Progress::Settled)
        ));
        assert!(matches!(
            release(&mut c, command, Digest32([9; 32]), vec![0xaa]),
            Err(EvidenceError::AnsweredOtherwise(_))
        ));
        // The first final release fixed the position (Astra on #328): the
        // same refusal at another position is another execution.
        assert!(matches!(
            release_at(&mut c, command, digest, nothing.clone(), 2),
            Err(EvidenceError::AnsweredOtherwise(_))
        ));
        assert!(matches!(
            release(&mut c, command, digest, nothing.clone()),
            Ok(Progress::Settled)
        ));
    }
}

/// The leader releases `command` at position one with `digest` and
/// `response`, final.
fn release(
    c: &mut Collector,
    command: CommandId,
    digest: Digest32,
    response: Vec<u8>,
) -> Result<Progress, EvidenceError> {
    release_at(c, command, digest, response, 1)
}

/// The leader releases `command` at `position` with `digest` and
/// `response`, final.
fn release_at(
    c: &mut Collector,
    command: CommandId,
    digest: Digest32,
    response: Vec<u8>,
    position: u64,
) -> Result<Progress, EvidenceError> {
    c.on_release(
        from(0),
        final_release(command, digest, response, position, None),
    )
}

/// The leader's final release of `command`, as these.
fn final_release(
    command: CommandId,
    digest: Digest32,
    response: Vec<u8>,
    position: u64,
    revision: Option<KvRevision>,
) -> coord_core::capability::ReleasedResult {
    use coord_core::capability::{EstablishedResult, EstablishmentEvidence, ReleasedResult};
    ReleasedResult::from_gate(
        EstablishedResult::establish(EstablishmentEvidence {
            command,
            epoch: epoch(),
            ballot: ballot(0, 0),
            position: ExecutionPosition::new(position).unwrap(),
            closed_predecessors: vec![],
            result_digest: digest,
            revision,
            fast_path: false,
        })
        .unwrap(),
        response,
        false,
    )
}

/// task-d121 (#325): a submission voters held while its command was a
/// nothing below COMMIT is answered by the release. No voter voted for
/// it, and a marked entry's release names the marker, not the admission
/// it was submitted under, so neither release rule held it answerable:
/// it waited for the caller to retry into a voter's `DecidedNothing`. The
/// leader's final release of the canonical refusal now settles it, marked
/// or not. A release of anything else, without votes, still waits.
#[test]
fn a_decided_nothings_release_answers_an_entry_no_voter_voted_for() {
    let nothing = coord_storage::retry::decided_nothing_response();
    let digest = coord_storage::retry::decided_nothing_digest();
    for marked in [false, true] {
        let mut c = collector(4);
        c.set_answer_on_release(marked);
        let command = submit(&mut c, 1);
        let Progress::Released(answer) = release(&mut c, command, digest, nothing.clone()).unwrap()
        else {
            panic!("not settled, marked {marked}");
        };
        assert_eq!(answer.command, command);
        assert!(!answer.speculative);
        match &answer.response.outcome {
            OutcomeV1::Ok {
                revision: None,
                result,
            } => assert_eq!(result.as_slice(), nothing.as_slice()),
            other => panic!("{other:?}"),
        }
        // A voter's `DecidedNothing` after it agrees with the answer.
        assert_eq!(
            c.on_evidence(from(2), refused(command, SubmissionRefusal::DecidedNothing)),
            Ok(Progress::Settled)
        );

        // The control: another execution's release, with no votes.
        let other = submit(&mut c, 2);
        let held = release(&mut c, other, Digest32([9; 32]), vec![0xaa]).unwrap();
        assert!(
            matches!(held, Progress::Held(_)),
            "marked {marked}: {held:?}"
        );
        // Each half of the clause alone (#328 review): the canonical
        // digest with other bytes, and other digest with the canonical
        // bytes, are held as any release without votes.
        let half = submit(&mut c, 3);
        let held = release(&mut c, half, digest, vec![0xaa]).unwrap();
        assert!(
            matches!(held, Progress::Held(_)),
            "marked {marked}: {held:?}"
        );
        let half = submit(&mut c, 4);
        let held = release(&mut c, half, Digest32([9; 32]), nothing.clone()).unwrap();
        assert!(
            matches!(held, Progress::Held(_)),
            "marked {marked}: {held:?}"
        );
        // Both under a revision, which a nothing has none of, are held too,
        // and a voter's `DecidedNothing` contradicts them (#460 review).
        let written = submit(&mut c, 5);
        let revision = KvRevision::new(2).ok();
        let held = c
            .on_release(
                from(0),
                final_release(written, digest, nothing.clone(), 1, revision),
            )
            .unwrap();
        assert!(
            matches!(held, Progress::Held(_)),
            "marked {marked}: {held:?}"
        );
        assert!(matches!(
            c.on_evidence(from(2), refused(written, SubmissionRefusal::DecidedNothing)),
            Err(EvidenceError::AnsweredOtherwise(_))
        ));
    }
}

/// task-d121, C5b: a stray fast acknowledgement of the command under its
/// digest, from a retry a voter admitted before the nothing's proposal
/// reached it, reaches the collector before any of the nothing's votes.
/// The entry's set counts it and refuses the nothing's votes, which come
/// under the marker; the entry learns the nothing from the leader's
/// final release of the canonical refusal instead, and a voter's
/// `DecidedNothing` after it agrees.
#[test]
fn a_stray_acknowledgement_under_the_digest_does_not_keep_the_nothing_from_being_answered() {
    let nothing = coord_storage::retry::decided_nothing_response();
    let digest = coord_storage::retry::decided_nothing_digest();
    for marked in [false, true] {
        let mut c = collector(4);
        c.set_answer_on_release(marked);
        let command = submit(&mut c, 1);
        let fast = |replica: u8, admission: Digest32| {
            ProtocolMessage::FastAck(coord_consensus::FastAck {
                replica: r(replica),
                ballot: ballot(0, 0),
                command,
                deps: Vec::new(),
                paths: Vec::new(),
                path: coord_consensus::empty_path(),
                admission,
                seqnum: None,
            })
        };
        let under_digest = c.admission(&command).expect("outstanding");
        let stray = c.on_evidence(from(1), fast(1, under_digest));
        assert!(
            matches!(stray, Ok(Progress::Held(_))),
            "marked {marked}: {stray:?}"
        );
        let vote = c.on_evidence(from(0), fast(0, coord_consensus::NOTHING_ADMISSION));
        assert!(
            matches!(
                vote,
                Err(EvidenceError::Vote(
                    coord_consensus::VoteError::AdmissionConflict { .. }
                ))
            ),
            "marked {marked}: {vote:?}"
        );
        let Progress::Released(answer) = release(&mut c, command, digest, nothing.clone()).unwrap()
        else {
            panic!("not answered, marked {marked}");
        };
        assert_eq!(answer.command, command);
        assert!(!answer.speculative);
        match &answer.response.outcome {
            OutcomeV1::Ok {
                revision: None,
                result,
            } => assert_eq!(result.as_slice(), nothing.as_slice()),
            other => panic!("{other:?}"),
        }
        assert_eq!(
            c.on_evidence(from(2), refused(command, SubmissionRefusal::DecidedNothing)),
            Ok(Progress::Settled)
        );
    }
}

/// A voter's `DecidedNothing` against a final release of other facts the
/// entry holds is a divergence, not an answer (#328 reviews): the stop a
/// release gives when it comes second, and the entry stays pending.
#[test]
fn a_decided_nothing_against_a_held_release_of_facts_is_refused() {
    use coord_collector::Resolution;
    use coord_types::wire_v1::ResolveRequestV1;
    let (command, request) = admitted(1);
    let mut c = collector(4);
    assert!(matches!(
        c.submit(MonotonicMillis::ZERO, &request),
        Ok(Submitted::FanOut(_))
    ));
    let held = release(&mut c, command, Digest32([9; 32]), vec![0xaa]).unwrap();
    assert!(matches!(held, Progress::Held(_)), "{held:?}");
    match c.on_evidence(from(2), refused(command, SubmissionRefusal::DecidedNothing)) {
        Err(EvidenceError::AnsweredOtherwise(mismatch)) => {
            assert_eq!(mismatch.check, MismatchCheck::DecidedNothingAgainstRelease);
            assert_eq!(mismatch.command, command);
            assert!(mismatch.differs.result_digest && mismatch.differs.response);
        }
        other => panic!("{other:?}"),
    }
    let resolve = ResolveRequestV1 {
        retry_key: RetryKey {
            cluster_id: CLUSTER,
            domain_id: DOMAIN,
            session_id: SESSION,
            client_instance_id: CLIENT,
            request_sequence: RequestSequence::new(1).unwrap(),
        },
        command_id: command,
    };
    assert!(matches!(c.resolve(&resolve), Resolution::Pending));
}

/// A speculative release that says the same doesn't take the place of the
/// final one held, which a voter's `DecidedNothing` is compared with
/// (task-d140). One that names another revision is refused.
#[test]
fn a_speculative_release_does_not_replace_the_final_one_held() {
    use coord_core::capability::{EstablishedResult, EstablishmentEvidence, ReleasedResult};
    let mut c = collector(4);
    let command = submit(&mut c, 1);
    let sent = |revision, speculative| {
        let established = EstablishedResult::establish(EstablishmentEvidence {
            command,
            epoch: epoch(),
            ballot: ballot(0, 0),
            position: ExecutionPosition::new(4).unwrap(),
            closed_predecessors: Vec::new(),
            result_digest: Digest32([9; 32]),
            revision: KvRevision::new(revision).ok(),
            fast_path: false,
        })
        .unwrap();
        ReleasedResult::from_gate(established, vec![0xaa], speculative)
    };
    for (revision, speculative) in [(3, false), (3, true)] {
        assert!(matches!(
            c.on_release(from(0), sent(revision, speculative)),
            Ok(Progress::Held(HoldReason::AwaitingVotes))
        ));
    }
    assert_eq!(
        c.on_release(from(0), sent(2, false)),
        Err(EvidenceError::ReleaseMismatch)
    );
    assert!(matches!(
        c.on_evidence(from(2), refused(command, SubmissionRefusal::DecidedNothing)),
        Err(EvidenceError::AnsweredOtherwise(_))
    ));
}

/// A voter's `DecidedNothing` after this collector answered from a
/// record of other facts is the same divergence (Astra on #328): before,
/// the answered command read as settled and nothing was compared. A
/// voter's `DecidedNothing` before the release is compared by the late
/// release, in `a_decided_nothing_from_one_voter_is_kept_for_resolution`.
#[test]
fn a_decided_nothing_after_an_answer_of_facts_is_a_divergence() {
    for marked in [false, true] {
        let mut c = collector(4);
        c.set_answer_on_release(marked);
        let command = submit(&mut c, 1);
        assert_eq!(
            c.on_evidence(from(0), refused(command, SubmissionRefusal::Forgotten))
                .unwrap(),
            Progress::Held(HoldReason::AwaitingRecord)
        );
        assert!(matches!(
            c.settle_from_record(
                command,
                Digest32([1; 32]),
                ExecutionPosition::new(1).unwrap(),
                None,
                b"done",
            ),
            Ok(Progress::Released(_))
        ));
        match c.on_evidence(from(2), refused(command, SubmissionRefusal::DecidedNothing)) {
            Err(EvidenceError::AnsweredOtherwise(mismatch)) => {
                assert_eq!(mismatch.check, MismatchCheck::DecidedNothingAgainstRelease);
                assert!(mismatch.differs.result_digest, "marked {marked}");
            }
            other => panic!("marked {marked}: {other:?}"),
        }
    }
}

/// What the voter beside a collector executed as a follower that counts votes answers a
/// marked command, under the same rule as the leader's release: at the ballot, and under
/// the admission it was submitted with. The leader's release then says the same, or the
/// node stops.
#[test]
fn a_followers_own_result_answers_and_is_compared_with_the_leaders() {
    let answered = || {
        let mut c = collector(4);
        c.set_answer_on_release(true);
        let (command, request) = admitted(1);
        let admission = coord_core::capability::admission_digest(Some(&request.receipt.facts()), 0);
        assert!(matches!(
            c.submit(MonotonicMillis::ZERO, &request),
            Ok(Submitted::FanOut(_))
        ));
        let result = move |digest: u8, admission: Digest32| {
            final_release(command, Digest32([digest; 32]), vec![digest], 4, None)
                .with_admission(admission)
        };
        // Another's command is nothing to this collector.
        let (other, _) = admitted(2);
        let others = final_release(other, Digest32([9; 32]), vec![9], 3, None);
        assert_eq!(c.on_own_result(r(1), others), Ok(Progress::Settled));
        let Ok(Progress::Released(release)) = c.on_own_result(r(1), result(9, admission)) else {
            panic!("it answers");
        };
        assert_eq!((release.command, release.speculative), (command, false));
        (c, result, admission)
    };
    let (mut c, result, admission) = answered();
    let late = c.on_release(from(0), result(9, admission));
    assert_eq!(late, Ok(Progress::Settled));
    let (mut c, result, admission) = answered();
    match c.on_release(from(0), result(8, admission)) {
        Err(EvidenceError::AnsweredOtherwise(mismatch)) => {
            assert_eq!(mismatch.check, MismatchCheck::LateReleaseAgainstAnswer);
        }
        other => panic!("{other:?}"),
    }

    // Under other facts it waits, and so it does after a change of ballot.
    let mut c = collector(4);
    c.set_answer_on_release(true);
    let command = submit(&mut c, 1);
    let result = || final_release(command, Digest32([9; 32]), vec![9], 4, None);
    assert!(matches!(
        c.on_own_result(r(1), result().with_admission(Digest32([1; 32]))),
        Ok(Progress::Held(HoldReason::ReleaseNotAnswerable))
    ));
    let mut c = collector(4);
    c.set_answer_on_release(true);
    submit(&mut c, 1);
    c.reconfigure(quorum(ballot(1, 1)));
    assert!(matches!(
        c.on_own_result(r(1), result()),
        Ok(Progress::Held(HoldReason::AwaitingRelease))
    ));
    assert!(c.is_pending(&command));
}
