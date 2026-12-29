//! task-d58: the reads due in one pump are served from one snapshot, end
//! to end in one process.
//!
//! Three voters over the reference store, driven through the real voter
//! door: a put executes, two reads arrive at the leader, a round started
//! after both confirms, and one pump serves both. What is counted is the
//! snapshots the leader pinned for them.

use std::collections::BTreeSet;

use coord_collector::wire::{ReadV1, decode_read_answer, decode_release, read_frame};
use coord_collector::{Collector, CollectorConfig, MonotonicMillis, ReadOutcomeV1, Submitted};
use coord_consensus::{
    BallotConfiguration, ConfigurationIdentity, Follower, FollowerConfig, Leader, LeaderConfig,
    LearningMode, ReplicaRole,
};
use coord_core::capability::{AdmissionReceipt, AttestedAdmission, VerifierToken};
use coord_core::effect::{BootId, PeerId};
use coord_core::event::{AdmittedRequest, PeerProvenance};
use coord_core::outbox::BarrierAllocator;
use coord_daemon::mailbox::{Ingress, IngressBudget};
use coord_daemon::node::{Machine, Node, Outbound};
use coord_daemon::reads::ROUND_SPACING_MILLIS;
use coord_daemon::voter::{Origin, Voter};
use coord_membership::genesis::{GenesisManifest, VoterSeed};
use coord_membership::membership::Membership;
use coord_state::policy::{Action as PolicyAction, KeyInterval, PolicyRule};
use coord_storage::policy::{bootstrap_session, rule_update};
use coord_storage::{Applier, GroupLimits, StoreWorker};
use coord_store_testkit::model::ModelEngine;
use coord_types::RetryKey;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, NamespaceId, PolicyRuleId,
    PrincipalId, ReplicaId, ReplicaIncarnation, RequestSequence, SessionId,
};
use coord_types::logical_v1::{
    BranchOp, CanonicalOperation, KeyRange, LogicalRequest, PutOp, RangeOp, TxnOp,
};
use coord_types::wire_v1::{Frame, MessageV1, PeerRole, RequestV1};

const NS: NamespaceId = NamespaceId([5; 16]);
const SESSION: SessionId = SessionId([3; 16]);
const ALICE: PrincipalId = PrincipalId([0xa; 16]);
const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);
const FRONTEND: PeerId = PeerId {
    replica: ReplicaId([0xf0; 16]),
    incarnation: ReplicaIncarnation::ZERO,
};

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

fn ballot() -> Ballot {
    Ballot {
        epoch: epoch(),
        number: 0,
        leader: r(0),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn b64url(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(A[((n >> (18 - 6 * i)) & 0x3f) as usize] as char);
            }
        }
    }
    out
}

fn membership() -> Membership {
    let manifest = GenesisManifest {
        cluster: hex(&CLUSTER.0),
        domain: hex(&DOMAIN.0),
        epoch: 1,
        voters: (0u8..3)
            .map(|n| VoterSeed {
                node: hex(&[n; 16]),
                incarnation: 1,
                public_key: b64url(&[n + 1; 32]),
            })
            .collect(),
        issuer_roots: vec![b64url(&[0xca; 8])],
        wif_rules: vec![serde_json::json!({ "issuer": "test" })],
        admin: hex(&[0xa; 16]),
        protocol_version: 1,
        features: Vec::new(),
        restores: None,
    };
    Membership::from_genesis(&manifest).expect("membership")
}

fn identity(me: u8) -> ConfigurationIdentity {
    ConfigurationIdentity {
        cluster: CLUSTER,
        domain: DOMAIN,
        epoch: epoch(),
        voters: (0..3).map(r).collect(),
        replica: r(me),
        incarnation: inc(),
        store: coord_types::ids::StoreInstanceId(r(me).0),
        role: ReplicaRole::Voter,
    }
}

/// Three voters, fast set {0, 1}: the fast path needs the leader and
/// follower 1, so follower 1's acknowledgement is one the caller's
/// completion depends on.
fn quorum() -> BallotConfiguration {
    let fast: BTreeSet<ReplicaId> = (0..2).map(r).collect();
    BallotConfiguration::c2(epoch(), ballot(), (0..3).map(r).collect(), fast).unwrap()
}

fn bootstrap_updates() -> Vec<coord_core::effect::StoreUpdate> {
    let mut updates = bootstrap_session(&SESSION, ALICE, 64, true).unwrap();
    for (i, action) in PolicyAction::ALL.iter().enumerate() {
        updates.push(
            rule_update(
                &PolicyRuleId([i as u8 + 1; 16]),
                &PolicyRule {
                    principal: ALICE,
                    action: *action,
                    namespace: NS,
                    interval: KeyInterval {
                        lower: vec![],
                        upper: Some(b"z".to_vec()),
                    },
                },
            )
            .unwrap(),
        );
    }
    updates
}

fn store(boot: BootId) -> Applier<StoreWorker<ModelEngine>> {
    let mut worker =
        StoreWorker::open(ModelEngine::new(), boot, inc(), GroupLimits::default()).unwrap();
    let mut alloc = BarrierAllocator::new(inc(), boot);
    let base = worker.application_base();
    worker
        .submit(coord_core::effect::PersistBatch {
            barrier: alloc.allocate(),
            base: Some(base),
            updates: bootstrap_updates(),
        })
        .unwrap();
    worker.flush().unwrap();
    Applier::new(worker, alloc).unwrap()
}

/// Voter `me`, booted, with the ingress a co-located collector may
/// deliver through. Replica 0 leads the ballot.
fn voter(me: u8) -> Voter<StoreWorker<ModelEngine>> {
    let capacity = 64;
    let boot = BootId([me + 1; 16]);
    let applier = store(boot);
    let bootstrapped = applier.store().application_base().execution_position;
    let machine = if me == 0 {
        let mut machine = Leader::new(
            LeaderConfig {
                identity: identity(0),
                quorum: quorum(),
                genesis: ballot(),
                frontend: FRONTEND,
                capacity,
            },
            None,
            bootstrapped,
        );
        machine.set_learning(LearningMode::Full);
        Machine::Leader(Box::new(machine))
    } else {
        let mut machine = Follower::new(FollowerConfig {
            identity: identity(me),
            quorum: quorum(),
            genesis: ballot(),
            frontend: FRONTEND,
            capacity,
        })
        .restore_execution(bootstrapped, []);
        machine.set_learning(LearningMode::Full);
        Machine::Follower(Box::new(machine))
    };
    let node = Node::new(machine, applier, FRONTEND);
    let ingress = Ingress::new(
        &membership(),
        r(me),
        PeerRole::Frontend,
        IngressBudget::default(),
    )
    .expect("a committed voter");
    let mut voter = Voter::new(node, ingress, (CLUSTER, DOMAIN), ballot());
    voter.boot(boot, inc()).expect("boot");
    voter
}

fn retry_key(sequence: u64) -> RetryKey {
    RetryKey {
        cluster_id: CLUSTER,
        domain_id: DOMAIN,
        session_id: SESSION,
        client_instance_id: ClientInstanceId([4; 16]),
        request_sequence: RequestSequence::new(sequence).unwrap(),
    }
}

fn logical(sequence: u64) -> LogicalRequest {
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::Put(PutOp {
            key: format!("k{sequence}").into_bytes(),
            value: b"v".to_vec(),
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();
    logical
}

/// One admitted client request, as the collector's admission gate
/// hands it to the collector.
fn admitted(sequence: u64) -> AdmittedRequest {
    admitted_request(RequestV1::new(retry_key(sequence), &logical(sequence), 0, 0).unwrap())
}

/// `request`, admitted as the collector's admission gate hands it on.
fn admitted_request(request: RequestV1) -> AdmittedRequest {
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
        frame: MessageV1::Request(request).encode().unwrap(),
    }
}

fn frame(bytes: &[u8]) -> Frame {
    let mut reader = coord_types::wire_v1::FrameReader::new();
    reader.push(bytes).expect("bounded");
    reader.next_frame().expect("well formed").expect("complete")
}

/// A current read of `k1`, as a collector sends it to the leader.
fn read(sequence: u64) -> Frame {
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::Range(RangeOp {
            range: KeyRange {
                key: b"k1".to_vec(),
                range_end: None,
            },
            revision: None,
            limit: 1,
            keys_only: false,
            count_only: false,
        }),
    );
    logical.canonicalize();
    let request = RequestV1::new(retry_key(sequence), &logical, 0, 0).unwrap();
    frame(
        &read_frame(&ReadV1 {
            ballot: ballot(),
            request,
        })
        .expect("a read frame"),
    )
}

/// A current read of `k1` and `k2` in one transaction, as the Jepsen
/// client's read of more than one key is (task-d83).
fn txn_logical() -> LogicalRequest {
    let range = |key: &[u8]| {
        BranchOp::Range(RangeOp {
            range: KeyRange {
                key: key.to_vec(),
                range_end: None,
            },
            revision: None,
            limit: 1,
            keys_only: false,
            count_only: false,
        })
    };
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::Txn(TxnOp {
            compares: Vec::new(),
            success: vec![range(b"k1"), range(b"k2")],
            failure: Vec::new(),
        }),
    );
    logical.canonicalize();
    logical
}

/// [`txn_logical`] as a read for the leader's barrier.
fn txn_read(sequence: u64) -> Frame {
    let request = RequestV1::new(retry_key(sequence), &txn_logical(), 0, 0).unwrap();
    frame(
        &read_frame(&ReadV1 {
            ballot: ballot(),
            request,
        })
        .expect("a read frame"),
    )
}

struct Cluster {
    voters: Vec<Voter<StoreWorker<ModelEngine>>>,
    collector: Collector,
    peers: std::collections::VecDeque<(usize, PeerProvenance, Vec<u8>)>,
    sequence: u64,
    /// The response bytes of every result a voter released to the
    /// collector, in order: what the ordered path hands the client.
    released: Vec<Vec<u8>>,
}

impl Cluster {
    fn new() -> Self {
        Cluster {
            voters: (0..3).map(voter).collect(),
            collector: Collector::new(CollectorConfig {
                quorum: quorum(),
                max_pending: 1 << 16,
                max_resolved: 16,
                max_undelivered_bytes: usize::MAX,
            }),
            peers: std::collections::VecDeque::new(),
            sequence: 0,
            released: Vec::new(),
        }
    }

    fn carry(&mut self, from: usize, out: Outbound) {
        for bytes in &out.frontend {
            if let Ok(release) = decode_release(&frame(bytes)) {
                self.released.push(release.response().to_vec());
            }
        }
        for (to, frame) in out.peer {
            let prov = self.voters[from].provenance();
            self.peers
                .push_back((usize::from(to.replica.0[0]), prov, frame));
        }
    }

    /// One put, submitted to every voter.
    fn submit(&mut self) {
        self.sequence += 1;
        self.submit_admitted(&admitted(self.sequence));
    }

    /// `request` as an ordered command, submitted to every voter.
    fn submit_admitted(&mut self, request: &AdmittedRequest) {
        let Submitted::FanOut(fan_out) = self
            .collector
            .submit(MonotonicMillis::ZERO, request)
            .expect("submitted")
        else {
            panic!("not new work")
        };
        let submit = frame(&fan_out.frame);
        for to in 0..3 {
            let out = self.voters[to]
                .on_submission(PeerRole::Frontend, &submit, Origin::Connection(7))
                .expect("driven")
                .expect("admitted");
            self.carry(to, out);
        }
    }

    /// The peer plane and execution until nothing moves. Reads are not
    /// pumped here: the test pumps them itself.
    fn settle(&mut self) {
        loop {
            let mut moved = false;
            while let Some((to, prov, bytes)) = self.peers.pop_front() {
                let out = self.voters[to].on_peer(prov, bytes).expect("driven");
                self.carry(to, out);
                moved = true;
            }
            for i in 0..3 {
                let out = self.voters[i].execute().expect("executed");
                if !out.is_empty() {
                    moved = true;
                }
                self.carry(i, out);
            }
            if !moved {
                break;
            }
        }
    }
}

/// Two reads due in one pump are served from one snapshot (task-d58).
///
/// The second read arrives once the first one's round has been out for
/// [`ROUND_SPACING_MILLIS`], so it starts a round of its own, and that
/// round covers both. Once it confirms, one pump finds both due:
/// one snapshot is pinned and both are served from it, where each used to
/// pin its own.
#[test]
fn the_reads_due_in_one_pump_are_served_from_one_snapshot() {
    let mut cluster = Cluster::new();
    cluster.submit();
    cluster.settle();
    let t0 = MonotonicMillis::ZERO;
    let later = t0.plus(ROUND_SPACING_MILLIS);

    let out = cluster.voters[0].on_read(&read(2), Origin::Connection(9), t0);
    assert!(out.reads.is_empty(), "the first read is held, not answered");
    assert!(!out.peer.is_empty(), "the first read starts a round");
    cluster.carry(0, out);
    let out = cluster.voters[0].on_read(&read(3), Origin::Connection(9), later);
    assert!(
        out.reads.is_empty(),
        "the second read is held, not answered"
    );
    assert!(!out.peer.is_empty(), "the second read starts a round");
    cluster.carry(0, out);
    cluster.settle();
    assert_eq!(cluster.voters[0].read_counts().snapshots, 0);

    let out = cluster.voters[0].pump_reads(later);
    let counts = cluster.voters[0].read_counts();
    assert_eq!(counts.rounds, 2);
    assert_eq!(counts.served, 2, "both reads are served in the one pump");
    assert_eq!(counts.snapshots, 1, "from one snapshot");
    assert_eq!(counts.behind, 0);
    assert_eq!(out.reads.len(), 2);
    for (_, bytes) in &out.reads {
        let answer = decode_read_answer(&frame(bytes)).expect("a read answer");
        assert!(
            matches!(answer.outcome, ReadOutcomeV1::Served { .. }),
            "{answer:?}"
        );
    }

    // Nothing is held, so the next pump pins nothing.
    let out = cluster.voters[0].pump_reads(later);
    assert!(out.reads.is_empty());
    assert_eq!(cluster.voters[0].read_counts().snapshots, 1);
}

/// task-d83: a read-only transaction of current ranges is served at the
/// barrier, both of its reads from the one snapshot, with the outcome the
/// ordered path would record: the success branch's ranges, in order.
#[test]
fn a_read_only_transaction_is_served_at_the_barrier() {
    let mut cluster = Cluster::new();
    cluster.submit();
    cluster.settle();
    let t0 = MonotonicMillis::ZERO;

    let out = cluster.voters[0].on_read(&txn_read(2), Origin::Connection(9), t0);
    assert!(out.reads.is_empty(), "the read is held, not answered");
    assert!(!out.peer.is_empty(), "the read starts a round");
    cluster.carry(0, out);
    cluster.settle();

    let out = cluster.voters[0].pump_reads(t0.plus(ROUND_SPACING_MILLIS));
    let counts = cluster.voters[0].read_counts();
    assert_eq!(counts.served, 1, "{counts:?}");
    assert_eq!(counts.refused, 0, "{counts:?}");
    let [(_, bytes)] = &out.reads[..] else {
        panic!("one answer: {:?}", out.reads.len());
    };
    let answer_bytes = bytes.clone();
    let answer = decode_read_answer(&frame(bytes)).expect("a read answer");
    let ReadOutcomeV1::Served { response } = answer.outcome else {
        panic!("{answer:?}");
    };
    let response: coord_state::Response = postcard::from_bytes(&response).expect("a response");
    let coord_state::Outcome::Txn { succeeded, results } = response.outcome else {
        panic!("{response:?}");
    };
    assert!(succeeded);
    let keys: Vec<Vec<Vec<u8>>> = results
        .iter()
        .map(|r| match r {
            coord_state::Outcome::Range { items, .. } => {
                items.iter().map(|i| i.key.clone()).collect()
            }
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(keys, vec![vec![b"k1".to_vec()], Vec::new()]);

    // The same transaction as an ordered command, with nothing in
    // between, is answered with the same bytes: revision, each branch's
    // items, count and `more` (review, task-d83's acceptance).
    let served = response_bytes(&answer_bytes);
    let before = cluster.released.len();
    let request = RequestV1::new(retry_key(3), &txn_logical(), 0, 0).unwrap();
    cluster.submit_admitted(&admitted_request(request));
    cluster.settle();
    let ordered = &cluster.released[before..];
    assert_eq!(ordered.len(), 1, "one release for the ordered transaction");
    assert_eq!(
        ordered[0], served,
        "the barrier's bytes are the ordered path's"
    );
}

/// The `Response` bytes a served read answer carries.
fn response_bytes(answer: &[u8]) -> Vec<u8> {
    let answer = decode_read_answer(&frame(answer)).expect("a read answer");
    let ReadOutcomeV1::Served { response } = answer.outcome else {
        panic!("{answer:?}");
    };
    response
}

/// The journal-first store coordd runs (task-d52).
type Journaled =
    coord_storage::JournaledDomain<coord_store_testkit::journal::ModelJournal, ModelEngine>;

/// A lone leader -- the only voter of its ballot, so a read needs no
/// peer's confirmation -- over the journal-first store, lowering in
/// groups, its projection commits lent to a manual materializer under the
/// replay profile with a commit hold no test reaches (task-d86): what it
/// journals is held until something asks for the commit.
fn held_lone_leader() -> (Voter<Journaled>, coord_storage::ManualHandle<ModelEngine>) {
    use coord_storage::Persistence as _;
    use coord_storage::journaled::{
        CommitHold, DurableCadence, JournalLimits, JournaledStore, Submission, TransitionKind,
    };
    let boot = BootId([1; 16]);
    let mut store = JournaledStore::open(
        coord_store_testkit::journal::ModelJournal::new(),
        CLUSTER,
        r(0),
        inc(),
        boot,
        JournalLimits::default(),
    )
    .unwrap();
    store
        .attach(
            DOMAIN,
            coord_journal_api::stream::ShardId::new(0).unwrap(),
            ModelEngine::new(),
        )
        .unwrap();
    let mut alloc = BarrierAllocator::new(inc(), boot);
    let base = store.application_base(DOMAIN).unwrap();
    let genesis = Ballot {
        epoch: base.configuration,
        number: 0,
        leader: r(0),
    };
    store
        .submit(Submission {
            domain: DOMAIN,
            ballot: genesis,
            kind: TransitionKind::Application {
                position: base.execution_position.checked_next().unwrap(),
                revision: None,
                result_digest: Digest32([0; 32]),
            },
            batch: coord_core::effect::PersistBatch {
                barrier: alloc.allocate(),
                base: Some(base),
                updates: bootstrap_updates(),
            },
        })
        .unwrap();
    store.flush().unwrap();
    store
        .replay_projection(DurableCadence {
            commits: std::num::NonZeroU32::MAX,
            records: std::num::NonZeroU32::MAX,
        })
        .expect("the model engine has working state");
    store
        .hold_projection_commits(CommitHold {
            records: std::num::NonZeroU32::MAX,
            wait: std::time::Duration::from_secs(3600),
        })
        .expect("the replay profile");
    let (materializer, handle) = coord_storage::ManualMaterializer::new();
    store
        .pipeline(Box::new(materializer))
        .expect("nothing out yet");
    let domain = coord_storage::JournaledDomain::new(store, DOMAIN, genesis).expect("attached");
    let applier = Applier::new(domain, alloc).unwrap();
    let bootstrapped = applier.store().application_base().execution_position;
    let alone = ConfigurationIdentity {
        voters: [r(0)].into_iter().collect(),
        ..identity(0)
    };
    let mut machine = Leader::new(
        LeaderConfig {
            identity: alone,
            quorum: BallotConfiguration::c2(
                epoch(),
                ballot(),
                [r(0)].into_iter().collect(),
                [r(0)].into_iter().collect(),
            )
            .unwrap(),
            genesis: ballot(),
            frontend: FRONTEND,
            capacity: 64,
        },
        None,
        bootstrapped,
    );
    machine.set_learning(LearningMode::Full);
    let mut node = Node::new(Machine::Leader(Box::new(machine)), applier, FRONTEND);
    node.lower_in_groups();
    let ingress = Ingress::new(
        &membership(),
        r(0),
        PeerRole::Frontend,
        IngressBudget::default(),
    )
    .expect("a committed voter");
    let mut voter = Voter::new(node, ingress, (CLUSTER, DOMAIN), ballot());
    voter.boot(boot, inc()).expect("boot");
    (voter, handle)
}

/// Submit the put of `k1` to `voter` as a collector would.
fn submit_put(voter: &mut Voter<Journaled>) {
    let mut collector = Collector::new(CollectorConfig {
        quorum: quorum(),
        max_pending: 16,
        max_resolved: 16,
        max_undelivered_bytes: usize::MAX,
    });
    let Submitted::FanOut(fan_out) = collector
        .submit(MonotonicMillis::ZERO, &admitted(1))
        .expect("submitted")
    else {
        panic!("not new work")
    };
    voter
        .on_submission(
            PeerRole::Frontend,
            &frame(&fan_out.frame),
            Origin::Connection(7),
        )
        .expect("driven")
        .expect("admitted");
}

/// The one answer `out` carries, as the `Response` bytes of a served
/// read whose range holds exactly `k1`.
fn served_k1(out: &Outbound) -> Vec<u8> {
    let [(_, bytes)] = &out.reads[..] else {
        panic!("one answer: {:?}", out.reads.len());
    };
    let response = response_bytes(bytes);
    let decoded: coord_state::Response = postcard::from_bytes(&response).expect("a response");
    let coord_state::Outcome::Range { items, .. } = &decoded.outcome else {
        panic!("{decoded:?}");
    };
    let keys: Vec<&[u8]> = items.iter().map(|i| i.key.as_slice()).collect();
    assert_eq!(keys, vec![b"k1".as_slice()], "the put is read");
    response
}

/// A read held at the barrier is served over the groups in flight
/// (#185, lead 17:43): once its index has executed and is in the
/// journal, it is answered at once, with the put's group still held from
/// the projection, and it asks for no commit. The same read once the
/// projection has committed the put is answered with the same bytes.
/// Before, the read waited for the projection and asked for its commit,
/// which cut the held commit short (task-d86).
#[test]
fn a_read_held_at_the_barrier_is_served_over_the_held_commit_without_asking_for_it() {
    use coord_storage::Persistence as _;
    let (mut voter, handle) = held_lone_leader();
    let base = voter
        .node()
        .applier()
        .store()
        .materialized_through()
        .unwrap();
    submit_put(&mut voter);
    for _ in 0..8 {
        if voter.node().executed == 1 {
            break;
        }
        voter.flush().expect("journaled");
    }
    assert_eq!(voter.node().executed, 1);
    voter.finish().expect("handed off");
    voter.settle().expect("settled");
    assert_eq!(handle.waiting(), 0, "the group's commit is held");

    let t0 = MonotonicMillis::ZERO;
    let out = voter.on_read(&read(2), Origin::Connection(9), t0);
    let served = served_k1(&out);
    voter.settle().expect("settled");
    assert_eq!(handle.waiting(), 0, "the read asked for no commit");
    assert_eq!(
        voter
            .node()
            .applier()
            .store()
            .materialized_through()
            .unwrap(),
        base,
        "the projection holds none of the put"
    );

    // The projection commits the put; the same read is answered over it
    // alone with the same bytes.
    voter
        .node_mut()
        .applier_mut()
        .store_mut()
        .request_projection_commit();
    voter.settle().expect("settled");
    assert!(handle.run());
    voter.settle().expect("settled");
    assert!(
        voter
            .node()
            .applier()
            .store()
            .materialized_through()
            .unwrap()
            > base
    );
    assert_eq!(voter.node().applier().in_flight(), 0);
    let out = voter.on_read(&read(3), Origin::Connection(9), t0);
    assert_eq!(
        served_k1(&out),
        served,
        "over the groups in flight, the bytes the projection gives"
    );
}

/// What a read is served over is what a release has disclosed: a group
/// whose journal append is still out is not laid over the projection
/// (#185, lead 17:43). The read waits for the append, and is served once
/// it is back, with the projection still holding none of the put and no
/// commit asked for.
#[test]
fn a_read_whose_group_is_still_being_journaled_waits_for_the_append_and_not_the_commit() {
    use coord_storage::Persistence as _;
    let (mut voter, handle) = held_lone_leader();
    let (appender, appends) = coord_storage::ManualAppender::new();
    voter
        .node_mut()
        .applier_mut()
        .store_mut()
        .store_mut()
        .pipeline_journal(Box::new(appender))
        .expect("nothing out yet");
    let base = voter
        .node()
        .applier()
        .store()
        .materialized_through()
        .unwrap();
    submit_put(&mut voter);
    // The put's record is journaled and taken back, so the leader learns
    // it; then it executes, and its group is handed off with its own
    // append out.
    for _ in 0..8 {
        if voter.node().can_execute() {
            break;
        }
        voter.flush().expect("flushed");
        while appends.run() {
            voter.settle().expect("settled");
        }
    }
    assert!(voter.node().can_execute(), "the put is learned");
    assert_eq!(voter.node().executed, 0);
    voter.flush().expect("staged and journaled");
    voter.finish().expect("handed off");
    assert_eq!(voter.node().executed, 1);
    assert!(
        voter.node().applier().store().appending(),
        "the group's append is still out"
    );

    let t0 = MonotonicMillis::ZERO;
    let out = voter.on_read(&read(2), Origin::Connection(9), t0);
    assert!(
        out.reads.is_empty(),
        "a read is not served over a group the journal does not hold yet"
    );

    while appends.run() {
        voter.settle().expect("settled");
    }
    let out = voter.pump_reads(t0);
    served_k1(&out);
    voter.settle().expect("settled");
    assert_eq!(handle.waiting(), 0, "the read asked for no commit");
    assert_eq!(
        voter
            .node()
            .applier()
            .store()
            .materialized_through()
            .unwrap(),
        base,
        "the projection holds none of the put"
    );
}

/// When [`a_put_executed_and_not_journaled`] turns the release rule on:
/// before the put is submitted, once it is learned and not executed, or
/// once it is executed and its group is open.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum TurnedOn {
    First,
    Learned,
    Staged,
}

/// The leader of [`held_lone_leader`] with a manual appender, its put
/// executed and handed off, and the group not in the journal: its append
/// is out, or held for a larger one. `release` says when the release rule
/// (task-d90) was turned on, if it was.
fn a_put_executed_and_not_journaled(
    release: Option<TurnedOn>,
) -> (
    Voter<Journaled>,
    coord_storage::ManualHandle<ModelEngine>,
    coord_storage::ManualAppendHandle<coord_store_testkit::journal::ModelJournal>,
) {
    let (mut voter, handle) = held_lone_leader();
    let (appender, appends) = coord_storage::ManualAppender::new();
    let store = voter.node_mut().applier_mut().store_mut().store_mut();
    store
        .pipeline_journal(Box::new(appender))
        .expect("nothing out yet");
    store.hold_appends(coord_storage::AppendHold {
        records: std::num::NonZeroU32::new(8).unwrap(),
        wait: std::time::Duration::from_secs(3600),
    });
    if release == Some(TurnedOn::First) {
        voter.node_mut().set_release_at_execution(true);
    }
    submit_put(&mut voter);
    for _ in 0..8 {
        if voter.node().can_execute() {
            break;
        }
        voter.flush().expect("flushed");
        while appends.run() {
            voter.settle().expect("settled");
        }
    }
    assert!(voter.node().can_execute(), "the put is learned");
    if release == Some(TurnedOn::Learned) {
        voter.node_mut().set_release_at_execution(true);
    }
    voter.flush().expect("staged");
    if release == Some(TurnedOn::Staged) {
        voter.node_mut().set_release_at_execution(true);
    }
    voter.finish().expect("handed off");
    assert_eq!(voter.node().executed, 1);
    (voter, handle, appends)
}

/// Where the domain releases a result as its command executes (task-d90),
/// a read sees the command from then too: what it is served over is what
/// a release has disclosed. The put's record is not in the journal, nor on
/// its way there: nothing waits for it, so its append waits for the next
/// acceptance's. The read asks for neither.
#[test]
fn with_the_release_rule_a_read_sees_an_execution_before_it_is_journaled() {
    use coord_storage::Persistence as _;
    let (mut voter, handle, appends) = a_put_executed_and_not_journaled(Some(TurnedOn::First));
    let store = voter.node().applier().store();
    assert!(!store.appending(), "nothing waits for the put's record");
    assert!(voter.append_due().is_some(), "it waits for a larger append");
    assert!(!voter.owes_flush(), "and the runtime owes it nothing");

    let t0 = MonotonicMillis::ZERO;
    let served = served_k1(&voter.on_read(&read(2), Origin::Connection(9), t0));
    voter.settle().expect("settled");
    assert!(voter.append_due().is_some(), "the read asked for no append");
    assert_eq!(handle.waiting(), 0, "and for no commit");

    // Journaled, and then committed, the same read has the same bytes.
    voter
        .node_mut()
        .applier_mut()
        .store_mut()
        .request_projection_commit();
    assert!(voter.owes_flush(), "an ask ends the hold");
    voter.flush().expect("lent");
    assert!(appends.run());
    voter.settle().expect("taken back");
    let out = voter.on_read(&read(3), Origin::Connection(9), t0);
    assert_eq!(served_k1(&out), served, "journaled");
    while handle.run() {
        voter.settle().expect("settled");
    }
    assert_eq!(voter.node().applier().in_flight(), 0);
    let out = voter.on_read(&read(4), Origin::Connection(9), t0);
    assert_eq!(served_k1(&out), served, "committed");
}

/// A command this node held unexecuted when the rule was switched on keeps
/// its group's release, and so does one executed whose group was still open
/// then. So its record is not held, and no read sees it before the journal
/// has it.
#[test]
fn a_command_kept_to_its_groups_release_is_kept_from_reads_too() {
    for when in [TurnedOn::Learned, TurnedOn::Staged] {
        a_command_is_kept_from_reads(when);
    }
}

fn a_command_is_kept_from_reads(when: TurnedOn) {
    let (mut voter, _handle, appends) = a_put_executed_and_not_journaled(Some(when));
    assert_eq!(
        voter.append_due(),
        None,
        "{when:?}: its result waits for its record"
    );
    let t0 = MonotonicMillis::ZERO;
    let out = voter.on_read(&read(2), Origin::Connection(9), t0);
    assert!(out.reads.is_empty(), "a read saw what no release disclosed");
    for _ in 0..4 {
        voter.flush().expect("flushed");
        while appends.run() {
            voter.settle().expect("settled");
        }
    }
    served_k1(&voter.pump_reads(t0));
}

/// Before the rule is on nothing is held: the put's own append goes out,
/// and a read waits for it.
#[test]
fn without_the_release_rule_an_execution_is_journaled_at_once() {
    use coord_storage::Persistence as _;
    let (mut voter, _handle, _appends) = a_put_executed_and_not_journaled(None);
    assert!(voter.node().applier().store().appending());
    let out = voter.on_read(&read(2), Origin::Connection(9), MonotonicMillis::ZERO);
    assert!(out.reads.is_empty());
}
