//! Duplicate evidence repair, end to end and in one process (task-c02).
//!
//! The failure this covers: a voter learns a command from its peers
//! before the collector's submission reaches it, acknowledges it, and
//! holds the acknowledgement for a submitter it does not know yet. The
//! hold is bounded -- in time and in depth -- and what it lets go was the
//! caller's only copy of that voter's vote. Before task-c02 the late
//! submission was an exact duplicate with no effects, and the caller
//! waited until its deadline.
//!
//! These tests run the real machines over real (model-engine) stores,
//! the real voter door, the real parked-evidence bookkeeping and the real
//! collector, with time as an input rather than something waited for.
//! They hold that:
//!
//! * the hold expiring, or the depth crowding out, loses the evidence
//!   and the collector holds the release for want of votes;
//! * the duplicate submission afterwards has each voter publish its
//!   acknowledgement again -- to the collector alone, with no peer
//!   retransmission and no second execution -- and the collector then
//!   learns and releases;
//! * that repaired evidence is *necessary*: the same schedule with the
//!   repair's output discarded leaves the caller waiting, which is what
//!   the tests above would show if the repair were reverted;
//! * when the voter's retained evidence cannot be replayed (the bound
//!   on repairs is spent), the refusal is explicit and the collector's
//!   fallback -- this node's own durable record of the execution --
//!   completes the caller's request with the same outcome the leader
//!   released; and the same fallback closes the other half, a lost
//!   release, from the votes the collector did count.

use std::collections::{BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use coord_collector::{
    Collector, CollectorConfig, CollectorEvent, Differs, EvidenceError, HoldReason, KIND_EVIDENCE,
    KIND_RELEASE, MismatchCheck, MonotonicMillis, Progress, Release, SettleError, Submitted,
    decode_evidence, decode_release,
};
use coord_consensus::{
    BallotConfiguration, ConfigurationIdentity, Follower, FollowerConfig, Leader, LeaderConfig,
    LearningMode, MAX_EVIDENCE_REPAIRS, ProtocolMessage, ReplicaRole,
};
use coord_core::capability::{AdmissionReceipt, AttestedAdmission, VerifierToken};
use coord_core::effect::{BootId, PeerId};
use coord_core::event::{AdmittedRequest, PeerProvenance};
use coord_core::outbox::BarrierAllocator;
use coord_daemon::mailbox::{Ingress, IngressBudget};
use coord_daemon::node::{Machine, Node, Outbound};
use coord_daemon::parked::Parked;
use coord_daemon::settle::{
    NEAR_POSITIONS, RecordReads, Settled, conflicts_for, executed_near, offer, records_for,
};
use coord_daemon::voter::{Origin, Voter};
use coord_journal_api::stream::ShardId;
use coord_membership::genesis::{GenesisManifest, VoterSeed};
use coord_membership::membership::Membership;
use coord_state::policy::{Action as PolicyAction, KeyInterval, PolicyRule};
use coord_storage::journaled::{JournalLimits, JournaledStore};
use coord_storage::policy::{bootstrap_session, rule_update};
use coord_storage::{Applier, GroupLimits, JournaledDomain, Persistence, StoreWorker};
use coord_store_testkit::journal::ModelJournal;
use coord_store_testkit::model::ModelEngine;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition,
    KvRevision, NamespaceId, PolicyRuleId, PrincipalId, ReplicaId, ReplicaIncarnation,
    RequestSequence, SessionId,
};
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::wire_v1::{Frame, MessageV1, PeerRole, RequestV1};
use coord_types::{CommandId, RetryKey};

const NS: NamespaceId = NamespaceId([5; 16]);
const SESSION: SessionId = SessionId([3; 16]);
const ALICE: PrincipalId = PrincipalId([0xa; 16]);
const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);
const FRONTEND: PeerId = PeerId {
    replica: ReplicaId([0xf0; 16]),
    incarnation: ReplicaIncarnation::ZERO,
};
/// The API-class connection the collector submits over.
const COLLECTOR: Origin = Origin::Connection(7);
/// The hold on parked evidence: what coordd uses, so the schedule is
/// the daemon's and not a shorter one.
const HOLD: Duration = Duration::from_secs(1);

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
    let boot = BootId([me + 1; 16]);
    voter_on(me, boot, store(boot))
}

/// The journal-first store coordd runs (task-d47, task-d52).
type Journaled = JournaledDomain<ModelJournal, ModelEngine>;

/// [`voter`], persisting through the journal.
fn journaled_voter(me: u8) -> Voter<Journaled> {
    let boot = BootId([me + 1; 16]);
    voter_on(me, boot, journaled_store(boot, r(me)))
}

/// A bootstrapped journal-first store for replica `me`.
fn journaled_store(boot: BootId, me: ReplicaId) -> Applier<Journaled> {
    let mut store = JournaledStore::open(
        ModelJournal::new(),
        CLUSTER,
        me,
        inc(),
        boot,
        JournalLimits::default(),
    )
    .unwrap();
    store
        .attach(DOMAIN, ShardId::new(0).unwrap(), ModelEngine::new())
        .unwrap();
    let mut alloc = BarrierAllocator::new(inc(), boot);
    let base = store.application_base(DOMAIN).unwrap();
    let genesis = Ballot {
        epoch: base.configuration,
        number: 0,
        leader: r(0),
    };
    store
        .submit(coord_storage::journaled::Submission {
            domain: DOMAIN,
            ballot: genesis,
            kind: coord_storage::journaled::TransitionKind::Application {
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
    let domain = JournaledDomain::new(store, DOMAIN, genesis).expect("attached");
    Applier::new(domain, alloc).unwrap()
}

/// Voter `me` over `applier`, booted.
fn voter_on<P: Persistence>(me: u8, boot: BootId, applier: Applier<P>) -> Voter<P> {
    let bootstrapped = applier.store().application_base().execution_position;
    let machine = if me == 0 {
        let mut machine = Leader::new(
            LeaderConfig {
                identity: identity(0),
                quorum: quorum(),
                genesis: ballot(),
                frontend: FRONTEND,
                capacity: 64,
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
            capacity: 64,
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
    admitted_as(sequence, &logical(sequence), 7)
}

/// `sequence`'s retry key over `logical`, under the admission receipt
/// `receipt`.
fn admitted_as(sequence: u64, logical: &LogicalRequest, receipt: u8) -> AdmittedRequest {
    let request = RequestV1::new(retry_key(sequence), logical, 0, 0).unwrap();
    AdmittedRequest {
        receipt: AdmissionReceipt::submitting(
            VerifierToken::for_boundary(),
            AttestedAdmission {
                cluster: CLUSTER,
                domain: DOMAIN,
                session: SESSION,
                rule_generation: 1,
                scope_ceiling: u32::MAX,
                receipt_id: Digest32([receipt; 32]),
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

/// The command a frontend frame is about, read from the frame itself --
/// exactly as coordd reads it.
fn command_of_frame(frame: &Frame) -> Option<CommandId> {
    match frame.kind {
        KIND_EVIDENCE => ProtocolMessage::decode(&frame.payload).ok()?.command(),
        KIND_RELEASE => decode_release(frame)
            .ok()
            .map(|r| r.established().command()),
        _ => None,
    }
}

/// Which of a voter's outbound frames to lose on the way to the
/// collector, standing in for the frontend that stopped holding them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lose {
    Nothing,
    /// Every release the leader publishes.
    Releases,
    /// Every frame, evidence and releases alike: what a frontend whose
    /// connections all closed would have missed.
    Everything,
}

/// Three voters, the collector that submitted to them, and the frontend
/// bookkeeping in between: each voter's parked evidence, routed the way
/// coordd routes it.
struct Cluster<P: Persistence = StoreWorker<ModelEngine>> {
    voters: Vec<Voter<P>>,
    parked: Vec<Parked>,
    collector: Collector,
    now: Instant,
    peers: VecDeque<(usize, PeerProvenance, Vec<u8>)>,
    lose: Lose,
    /// What the collector said to each frame it was handed.
    progress: Vec<(u8, Progress)>,
    rejected: Vec<(u8, EvidenceError)>,
    releases: Vec<Release>,
    /// Releases lost on the way, from which voter, in the order the
    /// voters published them: a test may deliver them late.
    lost: Vec<(usize, Frame)>,
    /// Frames that reached the collector, per voter, by kind.
    counted: Vec<(u8, u16)>,
    /// How many frames each voter parked since the count was last
    /// reset -- what it published for a submitter it did not know, and
    /// so what a repair has to publish again.
    published: Vec<usize>,
    /// A voter that has stopped: nothing reaches it and it does nothing.
    down: Option<usize>,
}

impl Cluster {
    fn new(depth: usize) -> Self {
        Cluster::of((0..3).map(voter).collect(), depth)
    }
}

impl Cluster<Journaled> {
    /// The same cluster persisting through the journal, its leader
    /// lowering in groups as coordd does: a group's projection commit
    /// comes after its execution, and a test may step between them.
    fn journaled(depth: usize) -> Self {
        let mut voters: Vec<Voter<Journaled>> = (0..3).map(journaled_voter).collect();
        voters[0].node_mut().lower_in_groups();
        Cluster::of(voters, depth)
    }
}

impl<P: Persistence> Cluster<P> {
    fn of(voters: Vec<Voter<P>>, depth: usize) -> Self {
        Cluster {
            voters,
            parked: (0..3).map(|_| Parked::new(HOLD, depth)).collect(),
            collector: Collector::traced(CollectorConfig {
                quorum: quorum(),
                max_pending: 16,
                max_resolved: 16,
                max_undelivered_bytes: usize::MAX,
            }),
            now: Instant::now(),
            peers: VecDeque::new(),
            lose: Lose::Nothing,
            progress: Vec::new(),
            rejected: Vec::new(),
            releases: Vec::new(),
            lost: Vec::new(),
            counted: Vec::new(),
            published: vec![0; 3],
            down: None,
        }
    }

    fn command(&self, sequence: u64) -> CommandId {
        CommandId::derive(&retry_key(sequence), &logical(sequence)).unwrap()
    }

    /// The collector submits `sequence`; returns the `Submit` frame it
    /// fans out, which the test delivers on its own schedule.
    fn submit(&mut self, sequence: u64) -> Vec<u8> {
        match self
            .collector
            .submit(MonotonicMillis::ZERO, &admitted(sequence))
            .expect("submitted")
        {
            Submitted::FanOut(fan_out) => {
                assert_eq!(fan_out.command, self.command(sequence));
                assert_eq!(fan_out.targets, (0..3).map(r).collect::<Vec<_>>());
                fan_out.frame.to_vec()
            }
            other => panic!("not new work: {other:?}"),
        }
    }

    /// The collector submits `sequence`; returns where it sends the
    /// frame and the frame, for a submission that need not go to every
    /// voter (a relayed one, task-d102).
    fn submit_to(&mut self, sequence: u64) -> (Vec<ReplicaId>, Vec<u8>) {
        match self
            .collector
            .submit(MonotonicMillis::ZERO, &admitted(sequence))
            .expect("submitted")
        {
            Submitted::FanOut(fan_out) => (fan_out.targets, fan_out.frame.to_vec()),
            other => panic!("not new work: {other:?}"),
        }
    }

    /// The submission reaches voter `to`, over the collector's
    /// connection. Returns the round it produced, after routing it.
    fn deliver_submission(&mut self, to: usize, submit: &[u8]) -> RoundShape {
        let out = self.voters[to]
            .on_submission(PeerRole::Frontend, &frame(submit), COLLECTOR)
            .expect("driven")
            .expect("admitted");
        let shape = RoundShape {
            peer: out.peer.len(),
            frontend: out.frontend.len(),
        };
        self.carry(to, out);
        shape
    }

    /// Everything a voter's round asked the runtime to do: frontend
    /// frames to the collector that asked (or parked, when this voter
    /// cannot say which), peer frames to the peer plane.
    fn carry(&mut self, from: usize, out: Outbound) {
        for bytes in out.frontend {
            self.route_frontend(from, bytes);
        }
        for (to, frame) in out.peer {
            let prov = self.voters[from].provenance();
            self.peers
                .push_back((usize::from(to.replica.0[0]), prov, frame));
        }
    }

    /// coordd's `hand_to_collector`: to the collector the submission
    /// came from, where this voter knows it, and parked otherwise.
    fn route_frontend(&mut self, from: usize, bytes: Vec<u8>) {
        let f = frame(&bytes);
        let command = command_of_frame(&f).expect("a frame about a command");
        match self.voters[from].origin_of(&command) {
            Some(COLLECTOR) => self.hand_to_collector(from, &f),
            Some(other) => panic!("owed to a collector this test never used: {other:?}"),
            None => {
                let prov = self.voters[from].provenance();
                self.parked[from].park(command, prov, bytes, self.now);
                self.published[from] += 1;
            }
        }
    }

    /// One frame reaches the collector under the voter's committed
    /// identity.
    fn hand_to_collector(&mut self, from: usize, f: &Frame) {
        if self.lose == Lose::Everything {
            return;
        }
        let prov = self.voters[from].provenance();
        let result = match f.kind {
            KIND_EVIDENCE => self
                .collector
                .on_evidence(prov, decode_evidence(f).expect("evidence")),
            KIND_RELEASE => {
                if self.lose == Lose::Releases {
                    self.lost.push((from, f.clone()));
                    return;
                }
                self.collector
                    .on_release(prov, decode_release(f).expect("release"))
            }
            other => panic!("not a frontend frame kind: {other}"),
        };
        self.counted.push((from as u8, f.kind));
        match result {
            Ok(progress) => {
                if let Progress::Released(release) = &progress {
                    self.releases.push(release.clone());
                }
                self.progress.push((from as u8, progress));
            }
            Err(e) => self.rejected.push((from as u8, e)),
        }
    }

    /// coordd's `route_parked`, at the cluster's current instant.
    fn route_parked(&mut self) -> usize {
        let mut unclaimed = 0;
        for i in 0..3 {
            let routed = self.parked[i].route(self.now, |c| self.voters[i].origin_of(c));
            unclaimed += routed.unclaimed;
            for (origin, _, bytes) in routed.ready {
                assert_eq!(origin, COLLECTOR);
                self.hand_to_collector(i, &frame(&bytes));
            }
        }
        unclaimed
    }

    /// Run the peer plane and execution until nothing moves: every peer
    /// frame delivered, every executable command applied, every missing
    /// payload asked for and answered. Time does not pass.
    fn settle(&mut self) {
        loop {
            let mut moved = false;
            while let Some((to, prov, bytes)) = self.peers.pop_front() {
                if self.down == Some(to) {
                    continue;
                }
                let out = self.voters[to].on_peer(prov, bytes).expect("driven");
                self.carry(to, out);
                moved = true;
            }
            for i in 0..3 {
                if self.down == Some(i) {
                    continue;
                }
                let out = self.voters[i].execute().expect("executed");
                if !out.is_empty() {
                    moved = true;
                }
                self.carry(i, out);
                if self.voters[i].awaiting().is_some() || self.voters[i].missing_payloads() > 0 {
                    let out = self.voters[i].request_payloads().expect("asked");
                    if !out.is_empty() {
                        moved = true;
                    }
                    self.carry(i, out);
                }
            }
            self.route_parked();
            if !moved {
                return;
            }
        }
    }

    fn executed(&self) -> Vec<u64> {
        self.voters.iter().map(|v| v.node().executed).collect()
    }

    fn rejections(&mut self) -> Vec<String> {
        self.voters
            .iter_mut()
            .flat_map(Voter::take_rejections)
            .collect()
    }

    /// The failure schedule these tests share: the collector submits,
    /// the submission reaches the leader at once and the followers not
    /// yet; the followers learn the command from the leader, acknowledge
    /// it, and park the acknowledgement for a submitter they do not
    /// know. The leader learns from the peer plane, executes and
    /// releases; the collector holds the release for want of votes.
    fn run_to_half_held(&mut self, sequence: u64) -> Vec<u8> {
        self.published = vec![0; 3];
        let submit = self.submit(sequence);
        let command = self.command(sequence);
        let shape = self.deliver_submission(0, &submit);
        assert!(shape.peer > 0, "the leader proposed to its voters");
        self.settle();

        assert_eq!(self.executed(), [1, 1, 1], "every voter executed it once");
        assert!(
            self.collector.is_pending(&command),
            "the collector is still collecting"
        );
        assert!(self.releases.is_empty());
        assert_eq!(
            self.progress
                .iter()
                .filter(|(from, _)| *from == 0)
                .map(|(_, p)| p.clone())
                .collect::<Vec<_>>(),
            vec![
                Progress::Held(HoldReason::AwaitingVotes),
                Progress::Held(HoldReason::AwaitingVotes),
                Progress::Held(HoldReason::AwaitingVotes),
            ],
            "the leader's reply, its own adoption (task-d19) and its release all reached \
             the collector, and it holds them: {:?}",
            self.progress
        );
        for i in 1..3 {
            assert!(
                self.parked[i].commands().all(|c| *c == command),
                "follower {i} parked evidence for another command"
            );
            // A follower that held the proposal until the payload came
            // adopts it on the slow path as well: what it parked, and
            // what a repair must publish again, is every frame it
            // published for the command, one or two.
            assert!(
                (1..=2).contains(&self.published[i]),
                "follower {i} parked {} frames",
                self.published[i]
            );
        }
        submit
    }
}

#[derive(Debug)]
struct RoundShape {
    peer: usize,
    frontend: usize,
}

/// The core regression. The parked evidence expires, the duplicate
/// arrives afterwards, and the collector learns and releases from the
/// evidence the duplicate had the voters publish again -- with no peer
/// retransmission and no second execution.
#[test]
fn a_duplicate_after_the_hold_expired_repairs_the_callers_evidence() {
    let mut w = Cluster::new(256);
    let submit = w.run_to_half_held(1);
    let command = w.command(1);

    // The hold runs out with no submission to say where the evidence
    // goes: the followers let it go. Nothing reaches the collector.
    w.now += HOLD;
    let published = w.published.clone();
    assert_eq!(
        w.route_parked(),
        published[1] + published[2],
        "both followers let all their evidence go"
    );
    assert!(w.parked.iter().all(Parked::is_empty));
    assert!(w.collector.is_pending(&command));
    assert!(w.releases.is_empty());
    let counted_before = w.counted.len();

    // The submission finally reaches the followers. It is an exact
    // duplicate of what they learned from the leader, and each one
    // publishes its acknowledgement again: to the collector alone.
    for (i, &parked) in published.iter().enumerate().skip(1) {
        let shape = w.deliver_submission(i, &submit);
        assert_eq!(
            shape.peer, 0,
            "follower {i} retransmitted to its peers on a duplicate"
        );
        assert_eq!(
            shape.frontend, parked,
            "follower {i} published exactly what it had parked, once more"
        );
        assert_eq!(w.voters[i].origin_of(&command), Some(COLLECTOR));
    }
    w.settle();

    assert_eq!(w.executed(), [1, 1, 1], "nothing executed a second time");
    assert!(w.parked.iter().all(Parked::is_empty));
    assert_eq!(
        w.counted.len() - counted_before,
        published[1] + published[2],
        "exactly the repaired acknowledgements reached the collector"
    );
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
    assert_eq!(w.releases.len(), 1, "{:?}", w.progress);
    let release = &w.releases[0];
    assert_eq!(release.command, command);
    assert!(release.fast, "the fast set {{0, 1}} was complete");
    assert!(!release.speculative);
    assert!(!w.collector.is_pending(&command));
    assert!(
        w.rejections()
            .iter()
            .all(|why| !why.contains("ReplayRefused")),
        "a repair was refused"
    );
    assert_eq!(
        w.voters[1].node().held(),
        0,
        "nothing left waiting in the outbox"
    );
}

/// The same, with the evidence crowded out by depth rather than let go
/// by time: a second command's acknowledgement pushes the first's out
/// with no time having passed.
#[test]
fn a_duplicate_after_the_depth_crowded_it_out_repairs_the_callers_evidence() {
    // Room for one frame per follower: the second command's evidence
    // takes the first's place.
    let mut w = Cluster::new(1);
    let first = w.run_to_half_held(1);
    let c1 = w.command(1);
    let published = w.published.clone();

    let second = w.submit(2);
    w.deliver_submission(0, &second);
    w.settle();
    let c2 = w.command(2);
    for i in 1..3 {
        assert!(
            w.parked[i].commands().all(|c| *c == c2) && !w.parked[i].is_empty(),
            "follower {i} holds the second command's evidence and crowded out the first's"
        );
    }
    assert!(w.collector.is_pending(&c1));
    assert!(w.collector.is_pending(&c2));
    assert!(w.releases.is_empty());
    assert_eq!(
        w.route_parked(),
        0,
        "no time passed: nothing expired, the first's evidence was crowded out"
    );

    // The first's submission arrives too late for the park and repairs
    // instead; the second is still waiting for its own.
    for (i, &parked) in published.iter().enumerate().skip(1) {
        let shape = w.deliver_submission(i, &first);
        assert_eq!((shape.peer, shape.frontend), (0, parked));
    }
    w.settle();
    assert_eq!(w.releases.len(), 1, "{:?}", w.progress);
    assert_eq!(w.releases[0].command, c1);
    assert!(w.collector.is_pending(&c2));
    assert_eq!(w.executed(), [2, 2, 2]);
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
}

/// The negative control. The same schedule with the duplicate's output
/// thrown away is exactly what the code before task-c02 did -- a
/// duplicate had no effects -- and the caller never completes. This is
/// what the tests above turn into if the repair is reverted.
#[test]
fn without_the_repaired_evidence_the_caller_waits_for_ever() {
    let mut w = Cluster::new(256);
    let submit = w.run_to_half_held(1);
    let command = w.command(1);
    w.now += HOLD;
    w.route_parked();

    for i in 1..3 {
        let out = w.voters[i]
            .on_submission(PeerRole::Frontend, &frame(&submit), COLLECTOR)
            .expect("driven")
            .expect("admitted");
        // What a no-effects duplicate would have produced.
        drop(out);
    }
    w.now += HOLD * 10;
    w.settle();

    assert!(
        w.collector.is_pending(&command),
        "the collector released without the followers' evidence"
    );
    assert!(w.releases.is_empty());
    assert!(
        w.collector
            .half_established()
            .iter()
            .any(|(c, _)| *c == command),
        "the collector holds the release and not the votes"
    );
}

/// When the voter's retained evidence cannot be replayed, the refusal is
/// explicit and the fallback is this node's durable record: the
/// collector completes the request from what the node itself executed,
/// corroborated by the release it holds. The bound on repairs is the
/// cheapest way to reach a refusal on a real cluster; `Forgotten` and
/// `NothingToReplay` take the same path.
/// The turn's read of the half-held commands (task-d75) finds what
/// `records_for` and `conflicts_for` find, and a command it found with no
/// record is found once the projection has committed its execution: not
/// looking it up again until the completed frontier moves loses nothing.
#[test]
fn the_turns_read_finds_a_record_once_the_projection_has_committed_it() {
    let mut w = Cluster::new(256);
    let mut reads = RecordReads::default();
    let half = vec![(w.command(1), retry_key(1))];
    // Not executed anywhere yet: no record, twice over.
    for _ in 0..2 {
        let read = reads.read(w.voters[0].node().applier(), half.clone());
        assert!(read.records.is_empty() && read.conflicts.is_empty());
    }
    let before = w.voters[0].node().applier().store().reader().completed();

    w.run_to_half_held(1);
    let applier = w.voters[0].node().applier();
    assert!(
        applier.store().reader().completed() > before,
        "the execution's projection commit moved the frontier"
    );
    let read = reads.read(applier, half.clone());
    assert_eq!(read.records, records_for(applier, half.clone()));
    assert_eq!(read.records.len(), 1, "found once committed");
    assert_eq!(read.conflicts, conflicts_for(applier, half.clone()));
    // A command with a record is read every turn.
    assert_eq!(reads.read(applier, half).records.len(), 1);
}

/// task-d121 (#325): a key with no record is read by command id for a
/// decided nothing's executed row, and only such a row is taken. An
/// ordinary execution's row, looked up under a key that holds no record
/// of it, settles nothing: its digest is not the nothing's.
#[test]
fn the_turns_read_takes_no_ordinary_execution_as_a_nothing() {
    let mut w = Cluster::new(256);
    w.run_to_half_held(1);
    let applier = w.voters[0].node().applier();
    let command = w.command(1);
    assert_eq!(
        RecordReads::default()
            .read(applier, [(command, retry_key(1))])
            .records
            .len(),
        1,
        "executed here, with its record under its own key"
    );
    let read = RecordReads::default().read(applier, [(command, retry_key(9))]);
    assert!(
        read.records.is_empty() && read.conflicts.is_empty(),
        "an ordinary execution was settled as a nothing: {read:?}"
    );
}

/// What the turn's read remembers is bounded by what is still half held
/// (Codex review of #168). Over a store that commits nothing, as a
/// frontend-only node's, the completed frontier never moves, so without
/// the bound every command half held there for a turn stayed remembered
/// for the life of the process.
#[test]
fn the_turns_read_remembers_only_what_is_still_half_held() {
    let w = Cluster::new(256);
    let applier = w.voters[0].node().applier();
    let completed = applier.store().reader().completed();
    let mut reads = RecordReads::default();
    let mut most = 0;
    for turn in 0..64u64 {
        // A turn's window: sixteen commands this store has no record of,
        // each half held for this turn only.
        let half: Vec<(CommandId, RetryKey)> = (0..16)
            .map(|i| {
                let sequence = 1_000 + turn * 16 + i;
                (w.command(sequence), retry_key(sequence))
            })
            .collect();
        reads.retain(half.iter().map(|(command, _)| *command));
        let read = reads.read(applier, half);
        assert!(read.records.is_empty() && read.conflicts.is_empty());
        most = most.max(reads.remembered());
    }
    assert_eq!(
        applier.store().reader().completed(),
        completed,
        "nothing committed: the frontier never moved"
    );
    assert_eq!(most, 16, "no more than one turn's commands remembered");
    // Nothing half held: nothing remembered.
    reads.retain(std::iter::empty());
    assert_eq!(reads.remembered(), 0);
}

#[test]
fn a_refused_repair_falls_back_to_the_durable_record() {
    let mut w = Cluster::new(256);
    let submit = w.run_to_half_held(1);
    let command = w.command(1);
    w.now += HOLD;
    w.route_parked();

    // Nothing to settle from before the record exists is not this
    // test's case -- every voter executed -- but a key nobody has a
    // record for is left out rather than invented.
    let none = records_for(w.voters[0].node().applier(), [(command, retry_key(9))]);
    assert!(
        none.is_empty(),
        "a record was invented for a key never executed"
    );

    // The repairs are spent: each duplicate publishes the evidence
    // again and each time it is lost on the way (thrown away here).
    for _ in 0..MAX_EVIDENCE_REPAIRS {
        let out = w.voters[1]
            .on_submission(PeerRole::Frontend, &frame(&submit), COLLECTOR)
            .expect("driven")
            .expect("admitted");
        assert_eq!(out.frontend.len(), w.published[1]);
        assert!(out.peer.is_empty());
    }
    let shape = w.deliver_submission(1, &submit);
    assert_eq!(
        (shape.peer, shape.frontend),
        (0, 0),
        "past the bound the duplicate publishes nothing"
    );
    let refusals: Vec<String> = w
        .rejections()
        .into_iter()
        .filter(|why| why.contains("ReplayRefused"))
        .collect();
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(refusals[0].contains("TooMany"), "{refusals:?}");
    assert!(w.collector.is_pending(&command));

    // The consumer of that refusal: the collector's half-held commands,
    // looked up in this node's own store. The record is under the
    // command's identity, and it says what the leader released.
    let half = w.collector.half_established();
    assert_eq!(half, vec![(command, retry_key(1))]);
    let records = records_for(w.voters[0].node().applier(), half.clone());
    assert_eq!(records.len(), 1);
    let (found, record) = &records[0];
    assert_eq!(*found, command);
    // A follower that executed the same command holds the same record:
    // whichever node the collector runs on answers the same way.
    let on_follower = records_for(w.voters[2].node().applier(), half);
    assert_eq!(on_follower[0].1.result_digest, record.result_digest);
    assert_eq!(on_follower[0].1.response, record.response);

    let progress = w
        .collector
        .settle_from_record(
            command,
            record.result_digest,
            record.position,
            record.revision,
            &record.response,
        )
        .expect("settled");
    let Progress::Released(release) = progress else {
        panic!("not released: {progress:?}");
    };
    assert_eq!(release.command, command);
    assert!(!release.fast, "no fast quorum was ever counted");
    assert!(!release.speculative);
    assert!(!w.collector.is_pending(&command));
    assert!(w.collector.trace().iter().any(|e| matches!(
        e,
        CollectorEvent::SettledFromRecord { corroborated, .. } if corroborated == "release"
    )));
    // Settled once; a second look finds nothing half held.
    assert!(w.collector.half_established().is_empty());
    assert_eq!(
        w.collector.settle_from_record(
            command,
            record.result_digest,
            record.position,
            record.revision,
            &record.response
        ),
        Ok(Progress::Settled)
    );
    assert_eq!(w.executed(), [1, 1, 1]);
}

/// The other half. The votes arrived and the release did not: the
/// collector has learned and cannot answer, and no voter's duplicate
/// path can help, because a release is not evidence and is not
/// replayed. The durable record closes this half too, corroborated by
/// the votes.
#[test]
fn a_lost_release_is_settled_from_the_durable_record() {
    let mut w = Cluster::new(256);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();

    assert_eq!(w.executed(), [1, 1, 1]);
    assert!(w.releases.is_empty());
    assert!(
        w.progress
            .iter()
            .any(|(_, p)| matches!(p, Progress::Held(HoldReason::AwaitingRelease)))
    );
    let half = w.collector.half_established();
    assert_eq!(half, vec![(command, retry_key(1))]);

    let records = records_for(w.voters[0].node().applier(), half);
    let (_, record) = &records[0];
    let progress = w
        .collector
        .settle_from_record(
            command,
            record.result_digest,
            record.position,
            record.revision,
            &record.response,
        )
        .expect("settled");
    let Progress::Released(release) = progress else {
        panic!("not released: {progress:?}");
    };
    assert_eq!(release.command, command);
    assert!(
        release.fast,
        "the fast set was counted before the release was lost"
    );
    assert!(w.collector.trace().iter().any(|e| matches!(
        e,
        CollectorEvent::SettledFromRecord { corroborated, .. } if corroborated == "votes"
    )));
}

/// A command the collector counted nothing of its own for is not
/// settled from the record: that is a caller's retry, answered before
/// anything is submitted, and not this path.
#[test]
fn the_record_alone_settles_nothing() {
    let mut w = Cluster::new(256);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    // Only the leader hears of it; it cannot learn alone, so the
    // collector holds nothing of its own.
    w.deliver_submission(0, &submit);
    // No settle: the followers never answer, the leader never executes.
    assert!(w.collector.half_established().is_empty());
    assert_eq!(
        w.collector.settle_from_record(
            command,
            Digest32([0; 32]),
            ExecutionPosition::ZERO,
            None,
            b""
        ),
        Err(SettleError::Uncorroborated)
    );
    assert!(w.collector.is_pending(&command));
}

/// A record the leader's release contradicts stops the turn (task-d06).
///
/// The collector holds the leader's release, and this node's own record
/// of the command says something else: the node executed the domain's
/// commands in another order than the leader. The turn ends there with
/// what was compared (task-d17), and nothing is settled from the record.
/// The same record, read correctly, settles the command, so it is the
/// contradiction and not the path that stops it.
#[test]
fn a_record_the_release_contradicts_stops_the_turn() {
    let mut w = Cluster::new(256);
    w.run_to_half_held(1);
    let command = w.command(1);
    let records = records_for(w.voters[0].node().applier(), [(command, retry_key(1))]);
    assert_eq!(records.len(), 1);
    let mut forked = records[0].1.clone();
    forked.response.push(0xff);
    let mut offered = 0;
    let turn = offer(
        [(command, forked.clone()), (command, forked.clone())],
        |c, r| {
            offered += 1;
            w.collector
                .settle_from_record(c, r.result_digest, r.position, r.revision, &r.response)
                .map(Some)
        },
    );
    let Settled::Diverged(mismatch) = turn else {
        panic!("the turn did not stop: {turn:?}");
    };
    assert_eq!(mismatch.command, command);
    assert_eq!(mismatch.check, MismatchCheck::HeldReleaseAgainstRecord);
    // This node's side is its record, which nobody released; the other
    // is the leader's release, under the ballot this collector counts.
    assert_eq!(mismatch.own.release, None);
    assert_eq!(mismatch.own.position, forked.position);
    assert_eq!(mismatch.own.result_digest, forked.result_digest);
    assert_eq!(mismatch.own.response_len, forked.response.len());
    let origin = mismatch.release.release.expect("the release's origin");
    assert_eq!(origin.sender, w.voters[0].provenance().from());
    assert_eq!(origin.ballot, w.collector.quorum().ballot());
    assert_eq!(mismatch.release.position, records[0].1.position);
    assert_eq!(mismatch.release.response_len, records[0].1.response.len());
    assert_eq!(
        mismatch.differs,
        Differs {
            response: true,
            ..Differs::default()
        },
        "only the bytes were forked"
    );
    // What the stop shows of this node's own execution around the two
    // positions: here, the command itself where this node executed it.
    let rows = executed_near(w.voters[0].node().applier(), &mismatch);
    assert!(
        rows.iter()
            .any(|(c, r)| *c == command && r.position == forked.position),
        "{rows:?}"
    );
    assert!(rows.iter().all(|(_, r)| {
        [mismatch.own.position, mismatch.release.position]
            .iter()
            .any(|p| p.get().abs_diff(r.position.get()) <= NEAR_POSITIONS)
    }));
    assert_eq!(offered, 1, "nothing is offered after the mismatch");
    assert!(w.collector.is_pending(&command), "nothing was settled");
    let turn = offer(records, |c, r| {
        w.collector
            .settle_from_record(c, r.result_digest, r.position, r.revision, &r.response)
            .map(Some)
    });
    let Settled::Offered {
        settled: 1,
        deliveries,
    } = turn
    else {
        panic!("the true record did not settle: {turn:?}");
    };
    assert!(matches!(deliveries[..], [Progress::Released(_)]));
    assert!(!w.collector.is_pending(&command));
}

/// A release that arrives after the command was answered from this node's
/// record, and says something else, is refused by name (task-d12).
///
/// The votes arrived and the release did not, so the collector answered
/// the caller from this node's own record. When this node executed the
/// command where the leader did, the late release agrees and settles
/// nothing further. When it did not -- here, a record with another response,
/// then one with the same response under another result digest, at
/// another position, or with another revision -- the caller was told
/// something the domain did not decide, and the release is refused with
/// what was compared so the node can stop on it and say so (task-d17):
/// both sides, and exactly the fields the fork changed.
#[test]
fn a_late_release_that_contradicts_the_answer_is_refused() {
    let digest_of = |w: &Cluster| {
        let (_, f) = w.lost.last().expect("the release was lost");
        decode_release(f)
            .expect("release")
            .established()
            .result_digest()
    };
    for fork in [0, 1, 2, 3, 4] {
        let mut w = Cluster::new(256);
        w.lose = Lose::Releases;
        let submit = w.submit(1);
        let command = w.command(1);
        for i in 0..3 {
            w.deliver_submission(i, &submit);
        }
        w.settle();
        assert_eq!(w.executed(), [1, 1, 1]);
        assert!(!w.lost.is_empty(), "the leader released and it was lost");
        let half = w.collector.half_established();
        assert_eq!(half, vec![(command, retry_key(1))]);
        let mut record = records_for(w.voters[0].node().applier(), half)
            .pop()
            .expect("a record")
            .1;
        assert_eq!(record.result_digest, digest_of(&w));
        match fork {
            1 => record.response.push(0xff),
            2 => record.result_digest.0[0] ^= 1,
            3 => record.position = ExecutionPosition::new(record.position.get() + 1).unwrap(),
            4 => {
                record.revision =
                    Some(KvRevision::new(record.revision.map_or(1, |r| r.get() + 1)).unwrap());
            }
            _ => {}
        }
        let progress = w
            .collector
            .settle_from_record(
                command,
                record.result_digest,
                record.position,
                record.revision,
                &record.response,
            )
            .expect("settled from the votes and the record");
        assert!(matches!(progress, Progress::Released(_)), "{progress:?}");

        w.lose = Lose::Nothing;
        let late: Vec<(usize, Frame)> = std::mem::take(&mut w.lost);
        let answers: Vec<_> = late
            .iter()
            .map(|(from, f)| {
                let prov = w.voters[*from].provenance();
                w.collector
                    .on_release(prov, decode_release(f).expect("release"))
            })
            .collect();
        // The revision is part of the answer a caller is handed, so a
        // fork of the revision is a fork of the response too.
        let differs = match fork {
            0 => {
                assert!(
                    answers.iter().all(|a| *a == Ok(Progress::Settled)),
                    "{answers:?}"
                );
                continue;
            }
            1 => Differs {
                response: true,
                ..Differs::default()
            },
            2 => Differs {
                result_digest: true,
                ..Differs::default()
            },
            3 => Differs {
                position: true,
                ..Differs::default()
            },
            _ => Differs {
                revision: true,
                response: true,
                ..Differs::default()
            },
        };
        assert!(!answers.is_empty());
        for (answer, (from, frame)) in answers.iter().zip(&late) {
            let Err(EvidenceError::AnsweredOtherwise(mismatch)) = answer else {
                panic!("fork {fork}: {answer:?}");
            };
            assert_eq!(mismatch.command, command);
            assert_eq!(mismatch.check, MismatchCheck::LateReleaseAgainstAnswer);
            assert_eq!(mismatch.differs, differs, "fork {fork}");
            // The answer was given from the record, which nobody released.
            assert_eq!(mismatch.own.release, None);
            assert_eq!(mismatch.own.position, record.position);
            assert_eq!(mismatch.own.revision, record.revision);
            assert_eq!(mismatch.own.result_digest, record.result_digest);
            assert_eq!(mismatch.own.response_len, record.response.len());
            let origin = mismatch.release.release.expect("the release's origin");
            assert_eq!(origin.sender, w.voters[*from].provenance().from());
            assert_eq!(origin.ballot, w.collector.quorum().ballot());
            let released = decode_release(frame).expect("release");
            assert_eq!(
                mismatch.release.result_digest,
                released.established().result_digest()
            );
            assert_eq!(mismatch.release.position, released.established().position());
            assert_eq!(mismatch.release.response_len, released.response().len());
            assert_eq!(origin.speculative, released.speculative());
        }
    }
}

/// A follower that campaigns while the leader is away leads the next
/// ballot, the other survivor follows it, and the domain establishes a
/// command under it with the two that are left (task-d01).
///
/// Everything here but the decision to campaign is coordd's: the ballot
/// the voter moves to before its promise is recorded, the role change
/// when the campaign is won, the collector counting under the new ballot.
/// What was established under the old leader is kept -- the new leader's
/// Sync carries it -- and nothing is executed twice.
#[test]
fn a_follower_that_campaigns_leads_and_the_domain_serves_under_its_ballot() {
    let mut w = Cluster::new(256);
    let first = w.submit(1);
    for i in 0..3 {
        w.deliver_submission(i, &first);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1]);
    assert_eq!(w.releases.len(), 1, "the first command was established");

    // The leader stops.
    w.down = Some(0);
    let (campaigned, out) = w.voters[1]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    w.carry(1, out);
    w.settle();
    assert!(
        w.voters[1].leads(),
        "the candidate did not win with a majority: {:?}",
        w.rejections()
    );
    assert_eq!(w.voters[1].ballot(), campaigned);
    assert_eq!(w.voters[2].ballot(), campaigned);
    assert!(!w.voters[2].leads());
    assert_eq!(w.voters[1].node().machine().active(), campaigned);
    assert_eq!(w.voters[2].node().machine().active(), campaigned);

    // The collector counts under the new ballot, as coordd has it do when
    // its voter moves.
    w.collector.reconfigure(
        BallotConfiguration::c2_default(epoch(), campaigned, (0..3).map(r).collect()).unwrap(),
    );
    let second = w.submit(2);
    for i in 1..3 {
        w.deliver_submission(i, &second);
    }
    w.settle();
    let command = w.command(2);
    assert!(
        w.releases.iter().any(|r| r.command == command),
        "the second command was not established under the new ballot: {:?} {:?}",
        w.progress,
        w.rejected
    );
    assert_eq!(
        &w.executed()[1..],
        [2, 2],
        "each survivor executed each command once"
    );
}

/// Two survivors that campaign at the same moment end with one leader,
/// and the domain serves under its ballot with no divergence (task-d01).
///
/// Each candidate's `NewLeader` reaches the other. The higher of the two
/// ballots is promised and the lower refused, so the one whose ballot
/// lost follows the other rather than both leading.
#[test]
fn two_candidates_at_once_end_with_one_leader() {
    let mut w = Cluster::new(256);
    let first = w.submit(1);
    for i in 0..3 {
        w.deliver_submission(i, &first);
    }
    w.settle();
    w.down = Some(0);
    let (b1, out1) = w.voters[1].campaign().expect("stepped").expect("campaigns");
    let (b2, out2) = w.voters[2].campaign().expect("stepped").expect("campaigns");
    assert_ne!(b1, b2);
    w.carry(1, out1);
    w.carry(2, out2);
    w.settle();
    let leaders: Vec<usize> = (1..3).filter(|i| w.voters[*i].leads()).collect();
    assert_eq!(leaders.len(), 1, "{leaders:?}: {:?}", w.rejections());
    let winner = leaders[0];
    let ballot = w.voters[winner].ballot();
    assert_eq!(w.voters[1].ballot(), ballot);
    assert_eq!(w.voters[2].ballot(), ballot);
    assert_eq!(
        ballot,
        if b1.compare_same_epoch(&b2) == Some(core::cmp::Ordering::Greater) {
            b1
        } else {
            b2
        }
    );

    w.collector.reconfigure(
        BallotConfiguration::c2_default(epoch(), ballot, (0..3).map(r).collect()).unwrap(),
    );
    let second = w.submit(2);
    for i in 1..3 {
        w.deliver_submission(i, &second);
    }
    w.settle();
    let command = w.command(2);
    assert!(w.releases.iter().any(|r| r.command == command));
    assert_eq!(&w.executed()[1..], [2, 2]);
}

/// A leader that never heard the election goes on proposing under the
/// old ballot, and nothing it says authorizes anything: the survivors do
/// not vote for it and the collector, counting under the new ballot,
/// establishes nothing on its word (Section 4.8, task-d01).
#[test]
fn a_leader_that_missed_the_election_authorizes_nothing() {
    let mut w = Cluster::new(256);
    let first = w.submit(1);
    for i in 0..3 {
        w.deliver_submission(i, &first);
    }
    w.settle();
    w.down = Some(0);
    let (campaigned, out) = w.voters[1].campaign().expect("stepped").expect("campaigns");
    w.carry(1, out);
    w.settle();
    assert!(w.voters[1].leads());
    w.collector.reconfigure(
        BallotConfiguration::c2_default(epoch(), campaigned, (0..3).map(r).collect()).unwrap(),
    );

    // The old leader is cut off, not stopped: it takes the next
    // submission and proposes it under the genesis ballot, and what it
    // sends still reaches the others.
    assert!(w.voters[0].leads());
    let second = w.submit(2);
    let command = w.command(2);
    w.deliver_submission(0, &second);
    w.settle();
    assert!(
        !w.releases.iter().any(|r| r.command == command),
        "the old ballot's leader had a command established"
    );
    assert_eq!(
        &w.executed()[1..],
        [1, 1],
        "a survivor executed the old ballot's proposal"
    );

    // The new ballot's leader and its follower establish it.
    for i in 1..3 {
        w.deliver_submission(i, &second);
    }
    w.settle();
    assert!(w.releases.iter().any(|r| r.command == command));
    assert_eq!(&w.executed()[1..], [2, 2]);
}

/// A command that executed under a ballot that changed before any of its
/// evidence reached the collector settles under the new one (task-d22).
///
/// Everything the voters published for the command was lost, the leader
/// stopped and a follower won the next ballot. The new ballot produces no
/// evidence for a command already executed, and a duplicate of the
/// submission replays none across the ballot change, so nothing was ever
/// going to arrive. The ballot change asks for the entry again at once and
/// lets this node's durable record settle it.
#[test]
fn a_command_executed_under_a_changed_ballot_settles_under_the_new_one() {
    let mut w = Cluster::new(256);
    w.lose = Lose::Everything;
    let submit = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1]);
    assert!(w.collector.is_pending(&command));
    assert!(w.collector.half_established().is_empty());

    // The leader stops and a follower wins the next ballot.
    w.down = Some(0);
    let (campaigned, out) = w.voters[1]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    w.carry(1, out);
    w.settle();
    assert!(w.voters[1].leads());
    w.lose = Lose::Nothing;
    w.collector.reconfigure(
        BallotConfiguration::c2_default(epoch(), campaigned, (0..3).map(r).collect()).unwrap(),
    );

    // Asked for again at once: the survivors answer the duplicate, and
    // nothing they can say settles it.
    let asked = w.collector.due_solicits(MonotonicMillis::new(1), 16);
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].command, command);
    for i in 1..3 {
        w.deliver_submission(i, &asked[0].frame);
    }
    w.settle();
    assert!(w.collector.is_pending(&command));

    // The record settles it, under the new ballot.
    let half = w.collector.half_established();
    assert_eq!(half, vec![(command, retry_key(1))]);
    let records = records_for(w.voters[1].node().applier(), half);
    let (_, record) = &records[0];
    let progress = w
        .collector
        .settle_from_record(
            command,
            record.result_digest,
            record.position,
            record.revision,
            &record.response,
        )
        .expect("settled");
    assert!(matches!(progress, Progress::Released(_)), "{progress:?}");
    assert!(!w.collector.is_pending(&command));
}

/// A retry under other admission facts, through a frontend that no longer
/// holds the first answer: every voter refuses it and says so, and the
/// entry is answered from the durable record of the command (task-d22).
/// Before, the refusal produced nothing, and the entry held its slot for
/// good.
#[test]
fn a_retry_under_other_facts_is_answered_from_the_record() {
    let mut w = Cluster::new(256);
    let first = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &first);
    }
    w.settle();
    assert_eq!(w.releases.len(), 1);

    // A frontend that restarted: nothing of the first answer is left.
    w.collector = Collector::traced(CollectorConfig {
        quorum: quorum(),
        max_pending: 16,
        max_resolved: 16,
        max_undelivered_bytes: usize::MAX,
    });
    let Submitted::FanOut(retry) = w
        .collector
        .submit(MonotonicMillis::ZERO, &admitted_as(1, &logical(1), 8))
        .expect("submitted")
    else {
        panic!("new work here");
    };
    assert_eq!(retry.command, command);
    w.progress.clear();
    for i in 0..3 {
        w.deliver_submission(i, &retry.frame);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1], "nothing executed twice");
    assert!(
        w.progress
            .iter()
            .any(|(_, p)| *p == Progress::Held(HoldReason::AwaitingRecord)),
        "no voter said why: {:?} {:?}",
        w.progress,
        w.rejected
    );
    let half = w.collector.half_established();
    assert_eq!(half, vec![(command, retry_key(1))]);
    let records = records_for(w.voters[0].node().applier(), half);
    let (_, record) = &records[0];
    let progress = w
        .collector
        .settle_from_record(
            command,
            record.result_digest,
            record.position,
            record.revision,
            &record.response,
        )
        .expect("settled");
    let Progress::Released(release) = progress else {
        panic!("{progress:?}");
    };
    assert_eq!(release.response, w.releases[0].response, "the same answer");
}

/// Another request under a retry key the voters hold bound: every voter
/// refuses it and says so, and the entry ends with a conflict rather than
/// holding its slot (task-d22).
#[test]
fn another_request_under_a_bound_key_ends_with_a_conflict() {
    let mut w = Cluster::new(256);
    let first = w.submit(1);
    for i in 0..3 {
        w.deliver_submission(i, &first);
    }
    w.settle();
    assert_eq!(w.releases.len(), 1);

    w.collector = Collector::traced(CollectorConfig {
        quorum: quorum(),
        max_pending: 16,
        max_resolved: 16,
        max_undelivered_bytes: usize::MAX,
    });
    // The same key over other bytes: another command.
    let other = logical(2);
    let Submitted::FanOut(retry) = w
        .collector
        .submit(MonotonicMillis::ZERO, &admitted_as(1, &other, 7))
        .expect("submitted")
    else {
        panic!("new work here");
    };
    assert_ne!(retry.command, w.command(1));
    w.releases.clear();
    for i in 0..3 {
        w.deliver_submission(i, &retry.frame);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1], "nothing executed");
    // Every voter refused it; one voter's word ends nothing (Codex
    // review), so the entry waits for this node's record of the key.
    assert!(w.releases.is_empty(), "{:?}", w.releases);
    assert!(w.collector.is_pending(&retry.command));
    let half = w.collector.half_established();
    assert!(
        records_for(w.voters[0].node().applier(), half.clone()).is_empty(),
        "no record of this command"
    );
    let conflicts = conflicts_for(w.voters[0].node().applier(), half.clone());
    assert_eq!(conflicts, vec![(retry.command, w.command(1))]);
    // The turn's read (task-d75) finds the same, every turn.
    let mut reads = RecordReads::default();
    for _ in 0..2 {
        let read = reads.read(w.voters[0].node().applier(), half.clone());
        assert!(read.records.is_empty());
        assert_eq!(read.conflicts, conflicts);
    }
    let (command, bound) = conflicts[0];
    let Progress::Released(release) = w
        .collector
        .settle_conflict_from_record(command, bound)
        .expect("settled")
    else {
        panic!("released");
    };
    assert!(matches!(
        release.response.outcome,
        coord_types::wire_v1::OutcomeV1::Err { code, .. }
            if code == coord_types::wire_v1::codes::REQUEST_IDENTITY_CONFLICT
    ));
    assert_eq!(w.collector.pending(), 0);
}

// ---------------------------------------------------------------------
// task-d100, step A: a command answered on the leader's release alone.
// ---------------------------------------------------------------------

/// The release the leader published for `command`, decoded from what was
/// lost on the way to the collector.
fn lost_release<P: Persistence>(
    w: &Cluster<P>,
    command: CommandId,
) -> coord_core::capability::ReleasedResult {
    w.lost
        .iter()
        .map(|(_, f)| decode_release(f).expect("release"))
        .find(|r| r.established().command() == command)
        .expect("the leader released it")
}

/// A marked command is answered on the leader's final release alone: the
/// leader sends no reply, every voter sends its acknowledgements to the
/// leader only, nothing is parked, and the release carries the admission
/// the collector submitted under.
#[test]
fn a_marked_command_is_answered_on_the_release_alone() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    let submit = w.submit(1);
    assert_eq!(
        frame(&submit).version,
        coord_collector::VERSION_ANSWER_ON_RELEASE,
        "the submission is the mark"
    );
    let command = w.command(1);
    let admission = w.collector.admission(&command).expect("pending");
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();

    assert_eq!(w.executed(), [1, 1, 1]);
    assert_eq!(
        w.counted,
        vec![(0, KIND_RELEASE)],
        "the release is the only frame back"
    );
    assert_eq!(w.published, [0, 0, 0], "nothing was parked");
    assert_eq!(w.releases.len(), 1);
    let release = &w.releases[0];
    assert_eq!(release.command, command);
    assert!(!release.speculative);
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
    assert!(!w.collector.is_pending(&command));
    assert_eq!(w.collector.evidence_for_marked(), 0);
    // The release named the admission the collector submitted under.
    let mut again = Cluster::new(256);
    again.collector.set_answer_on_release(true);
    again.lose = Lose::Releases;
    let submit = again.submit(1);
    for i in 0..3 {
        again.deliver_submission(i, &submit);
    }
    again.settle();
    let lost = lost_release(&again, command);
    assert_eq!(lost.admission(), Some(admission));
    // Framed from a borrowed result (#204 review), the bytes are the
    // owned `ReleaseV2`'s.
    let owned = coord_collector::wire::ReleaseV2 {
        released: lost.clone(),
        admission,
    };
    assert_eq!(
        again.lost[0].1.payload,
        postcard::to_allocvec(&owned).unwrap(),
        "the borrowed form encodes as the owned one"
    );
}

/// Marked and unmarked commands mix while the feature activates: one
/// submitted before the switch keeps the collector's own count and its
/// evidence, the one after it the release alone, and neither waits for
/// evidence nobody sends.
#[test]
fn marked_and_unmarked_commands_mix() {
    let mut w = Cluster::new(256);
    let first = w.submit(1);
    w.collector.set_answer_on_release(true);
    let second = w.submit(2);
    assert_eq!(frame(&first).version, coord_collector::wire::VERSION);
    assert_eq!(
        frame(&second).version,
        coord_collector::VERSION_ANSWER_ON_RELEASE
    );
    for i in 0..3 {
        w.deliver_submission(i, &first);
        w.deliver_submission(i, &second);
    }
    w.settle();

    assert_eq!(w.executed(), [2, 2, 2]);
    let released: BTreeSet<CommandId> = w.releases.iter().map(|r| r.command).collect();
    assert_eq!(released, BTreeSet::from([w.command(1), w.command(2)]));
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
    let evidence = w
        .counted
        .iter()
        .filter(|(_, k)| *k == KIND_EVIDENCE)
        .count();
    assert!(
        evidence >= 3,
        "the unmarked command was counted from its evidence: {:?}",
        w.counted
    );
}

/// A speculative release of a marked command is held, and the final one
/// answers it; a release naming another admission is held, and the
/// command settles from this node's record against it.
#[test]
fn a_marked_command_holds_a_speculative_release_or_one_under_other_facts() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    let admission = w.collector.admission(&command).expect("pending");
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    assert!(w.releases.is_empty());
    assert_eq!(w.counted, Vec::<(u8, u16)>::new(), "nothing came back");
    let final_release = lost_release(&w, command);
    let leader = w.voters[0].provenance();

    // Speculative: held.
    let speculative = coord_core::capability::ReleasedResult::from_gate(
        final_release.established().clone(),
        final_release.response().to_vec(),
        true,
    )
    .with_admission(admission);
    assert_eq!(
        w.collector.on_release(leader, speculative),
        Ok(Progress::Held(HoldReason::ReleaseNotAnswerable))
    );
    // Under other facts: held as well, and listed for the record.
    let other = coord_core::capability::ReleasedResult::from_gate(
        final_release.established().clone(),
        final_release.response().to_vec(),
        false,
    )
    .with_admission(Digest32([0x99; 32]));
    assert_eq!(
        w.collector.on_release(leader, other),
        Ok(Progress::Held(HoldReason::ReleaseNotAnswerable))
    );
    assert!(w.collector.is_pending(&command));
    let half = w.collector.half_established();
    assert_eq!(half, vec![(command, retry_key(1))]);
    let records = records_for(w.voters[0].node().applier(), half);
    let (_, record) = &records[0];
    let progress = w
        .collector
        .settle_from_record(
            command,
            record.result_digest,
            record.position,
            record.revision,
            &record.response,
        )
        .expect("settled from the record against the held release");
    let Progress::Released(release) = progress else {
        panic!("not released: {progress:?}");
    };
    assert_eq!(release.command, command);
    assert!(w.collector.trace().iter().any(|e| matches!(
        e,
        CollectorEvent::SettledFromRecord { corroborated, .. } if corroborated == "release"
    )));

    // The final release under the submitted admission answers at once.
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    let final_release = lost_release(&w, command);
    let leader = w.voters[0].provenance();
    let speculative = coord_core::capability::ReleasedResult::from_gate(
        final_release.established().clone(),
        final_release.response().to_vec(),
        true,
    )
    .with_admission(admission);
    assert_eq!(
        w.collector.on_release(leader, speculative),
        Ok(Progress::Held(HoldReason::ReleaseNotAnswerable))
    );
    let progress = w
        .collector
        .on_release(leader, final_release)
        .expect("accepted");
    assert!(
        matches!(&progress, Progress::Released(r) if r.command == command && !r.speculative),
        "{progress:?}"
    );
}

/// A lost release, with the leader still leading: the collector's
/// submission sent again reaches the leader as an exact duplicate, and
/// the leader's voter publishes the release again, rebuilt from its
/// retry record and its table's admission. What it rebuilds is what was
/// lost, and the collector answers on it.
#[test]
fn a_lost_release_of_a_marked_command_is_published_again() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    assert!(w.collector.is_pending(&command));
    let lost = lost_release(&w, command);

    w.lose = Lose::Nothing;
    let shape = w.deliver_submission(0, &submit);
    assert_eq!(shape.peer, 0, "nothing goes to the peers");
    assert_eq!(shape.frontend, 1, "the release, published again");
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1], "and nothing executes again");
    assert_eq!(w.releases.len(), 1);
    assert!(!w.collector.is_pending(&command));
    assert_eq!(w.lost.len(), 1, "only the first release was lost");
    // Rebuilt from the record: the same execution, bytes and admission.
    let answered = &w.releases[0];
    assert_eq!(answered.command, command);
    let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &answered.response.outcome else {
        panic!("not an established result: {:?}", answered.response);
    };
    assert_eq!(result.as_slice(), lost.response());
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);

    // A follower sent the same duplicate repairs nothing for it.
    let shape = w.deliver_submission(1, &submit);
    assert_eq!(shape.frontend, 0);
}

/// A duplicate that reaches the leader before the release exists waits
/// for it: nothing is published for it, nothing is refused, and the
/// release, once there, answers the collector once.
#[test]
fn a_duplicate_ahead_of_the_release_waits_for_it() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    let submit = w.submit(1);
    let command = w.command(1);
    w.deliver_submission(0, &submit);
    let shape = w.deliver_submission(0, &submit);
    assert_eq!(shape.frontend, 0, "nothing to publish yet");
    for i in 1..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    assert_eq!(w.releases.len(), 1);
    assert_eq!(w.releases[0].command, command);
    assert_eq!(w.counted, vec![(0, KIND_RELEASE)]);
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
}

/// A marked submission the machine refuses before initializing its
/// command -- here a follower's table past its unreserved part -- leaves
/// no mark behind (#204 review): only the commands its table holds stay
/// marked, so marks cannot outgrow the table under sustained overload.
#[test]
fn a_marked_submission_refused_before_initialization_leaves_no_mark() {
    let mut w = Cluster::new(256);
    let mut held = 0;
    let mut refused = 0;
    for sequence in 1..=96u64 {
        let admitted = admitted(sequence);
        let request = RequestV1::new(retry_key(sequence), &logical(sequence), 0, 0).unwrap();
        let submit = coord_collector::submit_frame_answer_on_release(&coord_collector::SubmitV1 {
            receipt: admitted.receipt.facts(),
            request,
        })
        .unwrap();
        // Only the follower hears of it: it pre-accepts until its table
        // keeps the rest for recovery, and refuses the others.
        w.voters[1]
            .on_submission(PeerRole::Frontend, &frame(&submit), COLLECTOR)
            .expect("driven")
            .expect("admitted at the door");
        let command = w.command(sequence);
        let machine = w.voters[1].node().machine();
        let in_table = match machine {
            Machine::Follower(f) => f.table().record(&command).is_some(),
            Machine::Leader(_) => unreachable!("replica 1 follows"),
        };
        assert_eq!(
            machine.answers_on_release(&command),
            in_table,
            "command {sequence}: marked exactly while the table holds it"
        );
        if in_table {
            held += 1;
        } else {
            refused += 1;
        }
    }
    assert!(held > 0 && refused > 0, "held {held}, refused {refused}");
}

/// Every voter's step until nothing moves on the peer plane, with
/// nothing executed: the commands are decided and wait for their turn.
fn settle_peers<P: Persistence>(w: &mut Cluster<P>) {
    while let Some((to, prov, bytes)) = w.peers.pop_front() {
        if w.down == Some(to) {
            continue;
        }
        let out = w.voters[to].on_peer(prov, bytes).expect("driven");
        w.carry(to, out);
    }
}

/// A marked command the domain refused at admission -- its sequence far
/// past the retry window -- records nothing under its key (#204 review,
/// point 1). A duplicate after its release was lost publishes nothing,
/// and the leader's entry for it goes at once rather than waiting for a
/// record that never comes, with no snapshot pinned for it afterwards.
#[test]
fn a_refused_marked_command_leaves_no_release_waiting() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let sequence = 1_000_000;
    let submit = w.submit(sequence);
    let command = w.command(sequence);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1], "executed, as a refusal");
    assert_eq!(w.lost.len(), 1, "its release was lost");
    assert!(
        records_for(
            w.voters[0].node().applier(),
            [(command, retry_key(sequence))]
        )
        .is_empty(),
        "and nothing is recorded under the key"
    );

    w.lose = Lose::Nothing;
    let shape = w.deliver_submission(0, &submit);
    assert_eq!(shape.frontend, 0, "nothing to publish again");
    assert_eq!(w.voters[0].releases_waiting(), 0, "and nothing waits");
    let looked = w.voters[0].release_lookups();
    w.settle();
    for _ in 0..4 {
        let out = w.voters[0].pump_reads(MonotonicMillis::ZERO);
        w.carry(0, out);
    }
    assert_eq!(
        w.voters[0].release_lookups(),
        looked,
        "no snapshot is pinned once nothing waits"
    );
    assert!(w.releases.is_empty());
}

/// Duplicates of a marked command are counted against the same bound as
/// an unmarked command's repairs (#204 review): past
/// `MAX_EVIDENCE_REPAIRS` the leader refuses one and publishes nothing.
#[test]
fn a_marked_command_is_published_again_a_bounded_number_of_times() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    for _ in 0..MAX_EVIDENCE_REPAIRS {
        let shape = w.deliver_submission(0, &submit);
        assert_eq!(shape.frontend, 1, "published again, and lost again");
    }
    let shape = w.deliver_submission(0, &submit);
    assert_eq!(shape.frontend, 0, "past the bound nothing is published");
    let refusals: Vec<String> = w
        .rejections()
        .into_iter()
        .filter(|why| why.contains("ReplayRefused"))
        .collect();
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(refusals[0].contains("TooMany"), "{refusals:?}");
    assert_eq!(w.voters[0].releases_waiting(), 0);
}

/// A marked retry under other admission facts: every voter refuses it
/// and says so, and a release of the first presentation that reaches the
/// new collector late answers nothing, because it names the first
/// admission (#204 review, point 5). This is the negative control for the
/// admission comparison: without it, the late release would answer a
/// request admitted under other facts. The entry is settled from the
/// record.
#[test]
fn a_marked_retry_under_other_facts_is_not_answered_by_a_late_release() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let first = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &first);
    }
    w.settle();
    let late = lost_release(&w, command);

    // A frontend that restarted, marking as the domain does.
    w.collector = Collector::traced(CollectorConfig {
        quorum: quorum(),
        max_pending: 16,
        max_resolved: 16,
        max_undelivered_bytes: usize::MAX,
    });
    w.collector.set_answer_on_release(true);
    let Submitted::FanOut(retry) = w
        .collector
        .submit(MonotonicMillis::ZERO, &admitted_as(1, &logical(1), 8))
        .expect("submitted")
    else {
        panic!("new work here");
    };
    assert_eq!(retry.command, command);
    assert_ne!(w.collector.admission(&command), late.admission());
    w.lose = Lose::Nothing;
    w.progress.clear();
    for i in 0..3 {
        w.deliver_submission(i, &retry.frame);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1], "nothing executed twice");
    assert!(w.releases.is_empty(), "nothing published for other facts");
    assert!(
        w.progress
            .iter()
            .any(|(_, p)| *p == Progress::Held(HoldReason::AwaitingRecord)),
        "no voter said why: {:?} {:?}",
        w.progress,
        w.rejected
    );

    // The late release of the first presentation: held, not answered.
    let leader = w.voters[0].provenance();
    assert_eq!(
        w.collector.on_release(leader, late),
        Ok(Progress::Held(HoldReason::ReleaseNotAnswerable))
    );
    assert!(w.collector.is_pending(&command));

    let half = w.collector.half_established();
    assert_eq!(half, vec![(command, retry_key(1))]);
    let records = records_for(w.voters[0].node().applier(), half);
    let (_, record) = &records[0];
    let progress = w
        .collector
        .settle_from_record(
            command,
            record.result_digest,
            record.position,
            record.revision,
            &record.response,
        )
        .expect("settled");
    assert!(matches!(progress, Progress::Released(_)), "{progress:?}");
}

/// A marked command whose release was lost, and whose leader then
/// stopped: the follower that wins the next ballot publishes the release
/// again, at its own ballot, for the duplicate the ballot change has the
/// collector send (#204 review, point 5).
#[test]
fn a_marked_command_is_released_again_across_a_ballot_change() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1]);
    assert!(w.collector.is_pending(&command));
    let lost = lost_release(&w, command);

    w.down = Some(0);
    let (campaigned, out) = w.voters[1]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    w.carry(1, out);
    w.settle();
    assert!(w.voters[1].leads());
    w.lose = Lose::Nothing;
    w.collector.reconfigure(
        BallotConfiguration::c2_default(epoch(), campaigned, (0..3).map(r).collect()).unwrap(),
    );

    let asked = w.collector.due_solicits(MonotonicMillis::new(1), 16);
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].command, command);
    assert_eq!(
        frame(&asked[0].frame).version,
        coord_collector::VERSION_ANSWER_ON_RELEASE,
        "asked for again under the mark"
    );
    for i in 1..3 {
        w.deliver_submission(i, &asked[0].frame);
    }
    w.settle();
    let out = w.voters[1].pump_reads(MonotonicMillis::ZERO);
    w.carry(1, out);
    assert!(!w.collector.is_pending(&command), "{:?}", w.progress);
    assert_eq!(w.releases.len(), 1);
    let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &w.releases[0].response.outcome else {
        panic!("not an established result: {:?}", w.releases[0].response);
    };
    assert_eq!(result.as_slice(), lost.response(), "the same answer");
    assert_eq!(w.executed()[1..], [1, 1], "nothing executed again");
}

/// A duplicate that reaches the leader after it executed the command
/// and before its projection holds the record (#204 review, point 5):
/// the release waits for the projection commit, and goes out on the
/// first pass after it.
#[test]
fn a_duplicate_ahead_of_the_projection_waits_for_its_commit() {
    let mut w = Cluster::journaled(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    // The leader journals its proposal, learns from the votes, then
    // stages the command's execution and journals it: the release goes
    // out (and is lost), and the group's projection commit has not
    // happened.
    for _ in 0..8 {
        settle_peers(&mut w);
        if w.voters[0].node().executed == 1 {
            break;
        }
        let out = w.voters[0].flush().expect("journaled");
        w.carry(0, out);
    }
    assert_eq!(w.voters[0].node().executed, 1);
    assert!(
        records_for(w.voters[0].node().applier(), [(command, retry_key(1))]).is_empty(),
        "the projection does not hold the record yet"
    );
    w.lose = Lose::Nothing;
    let shape = w.deliver_submission(0, &submit);
    assert_eq!(shape.frontend, 0, "nothing to publish yet");
    assert_eq!(w.voters[0].releases_waiting(), 1, "it waits");
    // Passes without a projection commit look nothing up again.
    let looked = w.voters[0].release_lookups();
    for _ in 0..3 {
        let out = w.voters[0].pump_reads(MonotonicMillis::ZERO);
        w.carry(0, out);
    }
    assert_eq!(w.voters[0].release_lookups(), looked);

    let out = w.voters[0].finish().expect("materialized");
    w.carry(0, out);
    let out = w.voters[0].pump_reads(MonotonicMillis::ZERO);
    w.carry(0, out);
    assert_eq!(w.voters[0].releases_waiting(), 0);
    assert_eq!(w.releases.len(), 1);
    assert_eq!(w.releases[0].command, command);
    assert!(!w.collector.is_pending(&command));
}

/// [`a_duplicate_ahead_of_the_projection_waits_for_its_commit`] with the
/// leader's projection commits lent to a manual materializer and held for
/// larger ones under a hold no test reaches (task-d86): the release
/// waiting to be published again asks for the commit its record is in,
/// and the next hand-off lends it. Nothing else asks, so without that ask
/// the record would wait the hold's hour and the release with it.
#[test]
fn a_release_waiting_to_be_published_again_asks_for_the_held_commit() {
    let mut w = Cluster::journaled(256);
    let handle = {
        use coord_storage::journaled::{CommitHold, DurableCadence};
        let store = w.voters[0].node_mut().applier_mut().store_mut().store_mut();
        store
            .replay_projection(DurableCadence {
                commits: std::num::NonZeroU32::MAX,
                records: std::num::NonZeroU32::MAX,
            })
            .expect("the model engine has working state");
        store
            .hold_projection_commits(CommitHold {
                records: std::num::NonZeroU32::MAX,
                wait: Duration::from_secs(3600),
            })
            .expect("the replay profile");
        let (materializer, handle) = coord_storage::ManualMaterializer::new();
        store
            .pipeline(Box::new(materializer))
            .expect("nothing out yet");
        handle
    };
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    for _ in 0..8 {
        settle_peers(&mut w);
        if w.voters[0].node().executed == 1 {
            break;
        }
        let out = w.voters[0].flush().expect("journaled");
        w.carry(0, out);
    }
    assert_eq!(w.voters[0].node().executed, 1);
    // The group is handed off, and its commit held.
    let out = w.voters[0].finish().expect("handed off");
    w.carry(0, out);
    let out = w.voters[0].settle().expect("settled");
    w.carry(0, out);
    assert_eq!(handle.waiting(), 0, "the group's commit is held");
    assert!(
        records_for(w.voters[0].node().applier(), [(command, retry_key(1))]).is_empty(),
        "the projection does not hold the record yet"
    );

    w.lose = Lose::Nothing;
    let shape = w.deliver_submission(0, &submit);
    assert_eq!(shape.frontend, 0, "nothing to publish yet");
    assert_eq!(w.voters[0].releases_waiting(), 1, "it waits");
    let out = w.voters[0].settle().expect("settled");
    w.carry(0, out);
    assert_eq!(
        handle.waiting(),
        1,
        "the waiting release's ask lends the held commit at the next hand-off"
    );
    assert!(handle.run());
    let out = w.voters[0].settle().expect("settled");
    w.carry(0, out);
    let out = w.voters[0].pump_reads(MonotonicMillis::ZERO);
    w.carry(0, out);
    assert_eq!(w.voters[0].releases_waiting(), 0);
    assert_eq!(w.releases.len(), 1);
    assert_eq!(w.releases[0].command, command);
    assert!(!w.collector.is_pending(&command));
}

/// A follower that learns a marked command from the leader's proposal
/// before its own copy of the submission arrives sends today's evidence
/// for it: the mark rides the submission, not the proposal (#204 review,
/// point 4). Here the release is lost, so the entry is still pending
/// when that evidence reaches the collector: it is counted, answers
/// nothing, and the release, delivered late, answers the entry.
#[test]
fn evidence_from_a_follower_that_learned_from_the_proposal_is_counted() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    w.deliver_submission(0, &submit);
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1]);
    assert!(
        w.published[1] + w.published[2] > 0,
        "the followers published evidence for a submitter they did not know"
    );
    assert_eq!(w.collector.evidence_for_marked(), 0);
    // Their own copies arrive: what they parked is routed to the
    // collector, which counts it and is not answered by it.
    for i in 1..3 {
        w.deliver_submission(i, &submit);
    }
    assert!(w.collector.evidence_for_marked() > 0, "{:?}", w.counted);
    assert!(w.collector.is_pending(&command), "{:?}", w.progress);
    assert!(w.releases.is_empty());
    // The release, late, answers it.
    let lost = lost_release(&w, command);
    let leader = w.voters[0].provenance();
    let progress = w.collector.on_release(leader, lost).expect("accepted");
    assert!(
        matches!(&progress, Progress::Released(r) if r.command == command),
        "{progress:?}"
    );
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
}

/// A lost release of a marked command, with the leader unchanged, is
/// asked for again at one offer ceiling, from the leader alone, once
/// (#204 review, point 3). Nothing goes to a follower before the
/// all-voter solicit at `SOLICIT_AFTER_MILLIS`, and the early one leaves
/// that schedule and the count toward the record as they are.
#[test]
fn a_lost_release_of_a_marked_command_is_asked_of_the_leader_early() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    assert!(w.collector.is_pending(&command));
    w.lose = Lose::Nothing;

    let early = MonotonicMillis::new(coord_collector::SOLICIT_LEADER_AFTER_MILLIS);
    assert_eq!(w.collector.next_solicit(), Some(early));
    let before = MonotonicMillis::new(coord_collector::SOLICIT_LEADER_AFTER_MILLIS - 1);
    assert!(w.collector.due_solicits(before, 16).is_empty());
    assert_eq!(w.collector.early_solicits(), 0);
    let asked = w.collector.due_solicits(early, 16);
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].targets, vec![r(0)], "to the leader alone");
    assert_eq!(
        w.collector.early_solicits(),
        1,
        "counted for the metrics line"
    );
    assert!(
        w.collector.half_established().is_empty(),
        "the early solicit doesn't open the record"
    );
    let shape = w.deliver_submission(0, &asked[0].frame);
    assert_eq!(shape.frontend, 1, "the release, published again");
    assert!(!w.collector.is_pending(&command), "answered at about 1 s");
    assert_eq!(w.releases.len(), 1);
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
    assert!(
        !w.collector
            .trace()
            .iter()
            .any(|e| matches!(e, CollectorEvent::Solicited { .. })),
        "nothing went to every voter"
    );
}

/// The early solicit reaching a voter that isn't leading -- the
/// collector's view of the leader is stale -- changes nothing: it is
/// sent once, the all-voter solicit still comes at `SOLICIT_AFTER_MILLIS`,
/// and the entry ends as it would without it (#204 review, point 3).
#[test]
fn an_early_solicit_to_a_voter_not_leading_changes_nothing() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.lose = Lose::Releases;
    let submit = w.submit(1);
    let command = w.command(1);
    for i in 0..3 {
        w.deliver_submission(i, &submit);
    }
    w.settle();
    w.lose = Lose::Nothing;

    let early = MonotonicMillis::new(coord_collector::SOLICIT_LEADER_AFTER_MILLIS);
    let asked = w.collector.due_solicits(early, 16);
    assert_eq!(asked.len(), 1);
    // It reaches a follower instead.
    let shape = w.deliver_submission(1, &asked[0].frame);
    assert_eq!(
        (shape.peer, shape.frontend),
        (0, 0),
        "nothing from a follower"
    );
    w.settle();
    assert!(w.collector.is_pending(&command));
    // Once only.
    let later = MonotonicMillis::new(coord_collector::SOLICIT_AFTER_MILLIS - 1);
    assert!(w.collector.due_solicits(later, 16).is_empty());
    assert_eq!(
        w.collector.next_solicit(),
        Some(MonotonicMillis::new(coord_collector::SOLICIT_AFTER_MILLIS))
    );
    // The all-voter solicit at 5 s, as without it, counted once.
    let all = w.collector.due_solicits(
        MonotonicMillis::new(coord_collector::SOLICIT_AFTER_MILLIS),
        16,
    );
    assert_eq!(all.len(), 1);
    assert_eq!(
        w.collector.early_solicits(),
        1,
        "the early solicit is counted once; the all-voter one isn't early"
    );
    assert_eq!(all[0].targets, (0..3).map(r).collect::<Vec<_>>());
    assert!(
        w.collector
            .trace()
            .iter()
            .any(|e| matches!(e, CollectorEvent::Solicited { times: 1, .. }))
    );
    for i in 0..3 {
        w.deliver_submission(i, &all[0].frame);
    }
    w.settle();
    assert!(!w.collector.is_pending(&command));
    assert_eq!(w.releases.len(), 1);
}

// ---------------------------------------------------------------------
// task-d102, task-d100's step B: a command relayed to the leader alone.
// ---------------------------------------------------------------------

/// How many relayed proposals' payloads voter `i` took.
fn relayed_taken<P: Persistence>(w: &Cluster<P>, i: usize) -> u64 {
    match w.voters[i].node().machine() {
        Machine::Follower(f) => f.relayed_taken(),
        Machine::Leader(_) => 0,
    }
}

/// A relayed command reaches the leader alone, whose proposal carries
/// its payload: every follower adopts it from that proposal without
/// pre-accepting it or asking for the payload, acknowledges it to the
/// leader only, and the collector is answered on the release alone.
#[test]
fn a_relayed_command_is_adopted_from_the_proposal_and_answered_on_the_release() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.collector.set_relay(true);
    assert!(w.collector.relays());
    let (targets, submit) = w.submit_to(1);
    assert_eq!(targets, vec![w.collector.quorum().leader()]);
    assert_eq!(frame(&submit).version, coord_collector::VERSION_RELAYED);
    let command = w.command(1);
    let leader = usize::from(targets[0].0[0]);
    w.deliver_submission(leader, &submit);
    w.settle();

    assert_eq!(w.executed(), [1, 1, 1]);
    assert_eq!(
        w.counted,
        vec![(leader as u8, KIND_RELEASE)],
        "the release is the only frame back"
    );
    assert_eq!(w.published, [0, 0, 0], "nothing was parked");
    assert_eq!(w.releases.len(), 1);
    assert_eq!(w.releases[0].command, command);
    assert!(!w.releases[0].speculative);
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
    assert!(!w.collector.is_pending(&command));
    for i in (0..3).filter(|i| *i != leader) {
        assert_eq!(relayed_taken(&w, i), 1, "voter {i} took the payload");
    }
    assert_eq!(w.collector.relay_fallbacks(), 0);
}

/// A relayed submission that reaches a voter that isn't leading is
/// refused as `NotLeading`; the collector fans the command out at once as
/// a step-A submission, and it is answered on the release.
#[test]
fn a_relayed_submission_at_a_follower_is_refused_and_falls_back() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.collector.set_relay(true);
    let (targets, submit) = w.submit_to(1);
    let command = w.command(1);
    let leader = usize::from(targets[0].0[0]);
    let follower = (leader + 1) % 3;
    // A stale view of the leader: the relayed frame reaches a follower.
    w.deliver_submission(follower, &submit);
    w.settle();
    assert_eq!(w.executed(), [0, 0, 0], "the follower took nothing");
    assert_eq!(w.collector.not_leading(), 1);
    assert_eq!(w.counted, vec![(follower as u8, KIND_EVIDENCE)]);
    let fall_back = w.collector.due_solicits(MonotonicMillis::ZERO, 16);
    assert_eq!(fall_back.len(), 1);
    assert_eq!(fall_back[0].command, command);
    assert_eq!(fall_back[0].targets, (0..3).map(r).collect::<Vec<_>>());
    let step_a = fall_back[0].frame.to_vec();
    assert_eq!(
        frame(&step_a).version,
        coord_collector::VERSION_ANSWER_ON_RELEASE
    );
    for i in 0..3 {
        w.deliver_submission(i, &step_a);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1]);
    assert_eq!(w.releases.len(), 1);
    assert!(!w.collector.is_pending(&command));
    assert_eq!(w.collector.relay_fallbacks(), 1);
}

/// A relayed entry its leader never took falls back to every voter at the
/// bound, and not before: no offer of it was reported taken, so there is
/// no leader to ask again (storm fix 3 asks only one that took it).
#[test]
fn a_relayed_entry_falls_back_at_its_bound() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.collector.set_relay(true);
    let (_, submit) = w.submit_to(1);
    let command = w.command(1);
    assert!(
        w.collector
            .due_solicits(MonotonicMillis::ZERO, 16)
            .is_empty(),
        "nothing is due before the bound"
    );
    assert_eq!(
        w.collector.next_solicit(),
        Some(MonotonicMillis::ZERO.plus(coord_collector::RELAY_FALLBACK_MILLIS))
    );
    let due = w.collector.due_solicits(
        MonotonicMillis::ZERO.plus(coord_collector::RELAY_FALLBACK_MILLIS),
        16,
    );
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].targets, (0..3).map(r).collect::<Vec<_>>());
    assert_eq!(
        frame(&due[0].frame).version,
        coord_collector::VERSION_ANSWER_ON_RELEASE
    );
    // The relayed frame reached the leader after all: the step-A one is
    // a duplicate there, and the command is answered once.
    let leader = usize::from(w.collector.quorum().leader().0[0]);
    w.deliver_submission(leader, &submit);
    let step_a = due[0].frame.to_vec();
    for i in 0..3 {
        w.deliver_submission(i, &step_a);
    }
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1]);
    assert_eq!(w.releases.len(), 1);
    assert!(!w.collector.is_pending(&command));
}

/// Storm fix 3: a relayed command whose release was lost is asked of its
/// leader alone again at the bound, with the relayed frame. The leader,
/// which executed it, publishes the release again, and the command is
/// answered without a frame to any follower.
#[test]
fn a_relayed_command_whose_release_was_lost_is_answered_by_its_leader_at_the_bound() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.collector.set_relay(true);
    w.lose = Lose::Releases;
    let (targets, submit) = w.submit_to(1);
    let command = w.command(1);
    let leader = usize::from(targets[0].0[0]);
    w.collector.offered(
        MonotonicMillis::ZERO,
        &coord_collector::Offered {
            command,
            outcomes: vec![(targets[0], coord_collector::OfferOutcome::Queued)],
        },
    );
    w.deliver_submission(leader, &submit);
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1]);
    assert!(w.collector.is_pending(&command), "the release was lost");
    w.lose = Lose::Nothing;

    let bound = MonotonicMillis::new(coord_collector::RELAY_FALLBACK_MILLIS);
    let asked = w.collector.due_solicits(bound, 16);
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].targets, targets, "the leader alone");
    assert_eq!(
        frame(&asked[0].frame).version,
        coord_collector::VERSION_RELAYED
    );
    let shape = w.deliver_submission(leader, &asked[0].frame);
    assert_eq!(shape.frontend, 1, "the release, published again");
    assert!(!w.collector.is_pending(&command), "answered at the bound");
    assert_eq!(w.releases.len(), 1);
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
    assert_eq!(
        (
            w.collector.relay_leader_asks(),
            w.collector.relay_fallbacks()
        ),
        (1, 0),
        "nothing was fanned out"
    );
    assert_eq!(w.executed(), [1, 1, 1], "executed once");
}

/// Voter 0, the leader, stops; voter 1 campaigns and wins with voter 2,
/// and the collector counts under the new ballot, as coordd has it do.
/// Then whatever the collector asks again at once is delivered.
fn voter_1_takes_over<P: Persistence>(w: &mut Cluster<P>) {
    w.down = Some(0);
    let (campaigned, out) = w.voters[1]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    w.carry(1, out);
    w.settle();
    assert!(w.voters[1].leads(), "voter 1 won: {:?}", w.rejections());
    w.collector.reconfigure(
        BallotConfiguration::c2_default(epoch(), campaigned, (0..3).map(r).collect()).unwrap(),
    );
}

/// What the collector asks again at once after the ballot moved,
/// delivered where it says. Returns the versions and targets it sent.
fn deliver_due<P: Persistence>(w: &mut Cluster<P>) -> Vec<(u16, Vec<ReplicaId>)> {
    let due = w.collector.due_solicits(MonotonicMillis::ZERO, 16);
    let mut sent = Vec::new();
    for solicit in due {
        let bytes = solicit.frame.to_vec();
        for target in &solicit.targets {
            let to = usize::from(target.0[0]);
            if w.down != Some(to) {
                w.deliver_submission(to, &bytes);
            }
        }
        sent.push((frame(&bytes).version, solicit.targets.clone()));
    }
    w.settle();
    sent
}

/// task-d102, step B's acceptance, leader change (a): a relayed command
/// the old leader never proposed -- its submission lost on the way, or
/// its proposal written but never sent. The collector asks the new leader
/// alone with the relayed frame, the new leader proposes it, and the
/// other survivor takes the payload from that proposal. It executes once
/// and is answered on the release, with no fallback (#224 review).
#[test]
fn a_relayed_command_never_proposed_is_proposed_by_the_next_leader() {
    for written in [false, true] {
        let mut w = Cluster::new(256);
        w.collector.set_answer_on_release(true);
        w.collector.set_relay(true);
        let (targets, submit) = w.submit_to(1);
        assert_eq!(targets, vec![r(0)]);
        let command = w.command(1);
        if written {
            // The leader proposed it, and the proposals never left.
            w.deliver_submission(0, &submit);
            w.peers.clear();
        }
        voter_1_takes_over(&mut w);
        assert_eq!(&w.executed()[1..], [0, 0], "written={written}");
        let sent = deliver_due(&mut w);
        assert_eq!(
            sent,
            vec![(coord_collector::VERSION_RELAYED, vec![r(1)])],
            "written={written}: asked of the new leader alone, relayed"
        );
        assert_eq!(&w.executed()[1..], [1, 1], "written={written}");
        assert_eq!(
            relayed_taken(&w, 2),
            1,
            "written={written}: from the proposal"
        );
        assert_eq!(w.releases.len(), 1, "written={written}");
        assert!(!w.collector.is_pending(&command), "written={written}");
        assert_eq!(w.collector.relay_fallbacks(), 0, "written={written}");
        assert!(w.rejected.is_empty(), "written={written}: {:?}", w.rejected);
    }
}

/// Leader change (b): a relayed command one follower adopted from the
/// proposal, whose acknowledgement the leader never heard, and the other
/// follower never saw. The new leader -- the follower that adopted it --
/// recovers it from its own ACCEPT row, the other survivor gets the
/// payload from it, both execute it once, and the submission the
/// collector sends again is released. The payload the new leader took as
/// a follower stays counted through its change of role (#224 review).
#[test]
fn a_relayed_command_adopted_below_a_slow_quorum_is_recovered_once() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.collector.set_relay(true);
    let (_, submit) = w.submit_to(1);
    let command = w.command(1);
    w.deliver_submission(0, &submit);
    // Voter 1 alone receives the proposal; what it sends back is lost.
    let to_1: Vec<_> = w.peers.drain(..).filter(|(to, _, _)| *to == 1).collect();
    assert!(!to_1.is_empty());
    for (to, prov, bytes) in to_1 {
        let out = w.voters[to].on_peer(prov, bytes).expect("driven");
        w.carry(to, out);
    }
    w.peers.clear();
    assert_eq!(
        relayed_taken(&w, 1),
        1,
        "voter 1 adopted it from the proposal"
    );
    assert_eq!(w.executed(), [0, 0, 0]);

    voter_1_takes_over(&mut w);
    deliver_due(&mut w);
    assert_eq!(&w.executed()[1..], [1, 1], "each survivor executed it once");
    assert_eq!(w.releases.len(), 1);
    assert!(!w.collector.is_pending(&command));
    assert_eq!(w.collector.relay_fallbacks(), 0);
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
    assert_eq!(
        w.voters[1].node().relay_taken_since_start().taken,
        1,
        "the count survives voter 1's change of role"
    );
}

/// Leader change (c): a relayed command decided and executed everywhere
/// whose release was lost. The new leader publishes the release again
/// when the collector asks, nothing executes twice, and nothing falls
/// back (#224 review).
#[test]
fn a_decided_relayed_command_whose_release_was_lost_is_released_again() {
    let mut w = Cluster::new(256);
    w.collector.set_answer_on_release(true);
    w.collector.set_relay(true);
    w.lose = Lose::Releases;
    let (_, submit) = w.submit_to(1);
    let command = w.command(1);
    w.deliver_submission(0, &submit);
    w.settle();
    assert_eq!(w.executed(), [1, 1, 1]);
    assert!(w.releases.is_empty(), "the release was lost");
    assert!(w.collector.is_pending(&command));
    w.lose = Lose::Nothing;

    voter_1_takes_over(&mut w);
    let sent = deliver_due(&mut w);
    assert_eq!(sent.len(), 1, "asked again once: {sent:?}");
    assert_eq!(&w.executed()[1..], [1, 1], "nothing executed twice");
    assert_eq!(w.releases.len(), 1, "released again");
    assert!(!w.collector.is_pending(&command));
    assert_eq!(w.collector.relay_fallbacks(), 0);
    assert!(w.rejected.is_empty(), "{:?}", w.rejected);
}

/// task-d102: a grouped leader with `BatchedRound` holds a turn's
/// relayed proposals until it flushes, then sends each follower one
/// frame carrying them all with their payloads. Every follower adopts
/// them from that frame, each command is answered on its release, and
/// nothing is parked.
#[test]
fn a_turns_relayed_proposals_leave_in_one_frame_at_the_flush() {
    let mut w = Cluster::journaled(256);
    w.voters[0].node_mut().set_batched_round(true);
    assert!(w.voters[0].node().batch_frames());
    w.collector.set_answer_on_release(true);
    w.collector.set_relay(true);
    for sequence in 1..=3 {
        let (targets, submit) = w.submit_to(sequence);
        assert_eq!(targets, vec![r(0)], "relayed to the leader alone");
        let shape = w.deliver_submission(0, &submit);
        assert_eq!(shape.peer, 0, "nothing leaves before the flush");
    }
    assert!(w.peers.is_empty());
    assert!(w.voters[0].owes_flush(), "the queued frames are owed one");
    for _ in 0..16 {
        if w.executed() == [3, 3, 3] && w.releases.len() == 3 {
            break;
        }
        let out = w.voters[0].flush().expect("journaled");
        w.carry(0, out);
        let out = w.voters[0].finish().expect("materialized");
        w.carry(0, out);
        settle_peers(&mut w);
        for i in 1..3 {
            let out = w.voters[i].execute().expect("executed");
            w.carry(i, out);
        }
        settle_peers(&mut w);
    }
    assert_eq!(w.executed(), [3, 3, 3]);
    assert_eq!(w.releases.len(), 3);
    assert_eq!(w.published, [0, 0, 0], "nothing was parked");
    let sent = w.voters[0].node().sent_bytes();
    assert_eq!(sent.frames, 2, "one frame to each follower: {sent:?}");
    assert_eq!(sent.framed, 6);
    assert!(sent.payload_bytes > 0);
    for i in 1..3 {
        let Machine::Follower(f) = w.voters[i].node().machine() else {
            panic!("voter {i} leads");
        };
        assert_eq!(f.frames_taken(), 1, "voter {i} took one frame");
        assert_eq!(f.relayed_taken(), 3);
        // What the metrics line reads (#224 review).
        assert_eq!(
            w.voters[i].node().relay_taken_since_start(),
            coord_consensus::RelayTaken {
                frames: 1,
                taken: 3,
                known: 0,
                not_taken: 0,
                kept: 0,
                kept_taken: 0,
                // Its three adoptions in one batch (step 2b).
                frame_batches: 1,
                frame_adoptions: 3,
            }
        );
    }
    for sequence in 1..=3 {
        assert!(!w.collector.is_pending(&w.command(sequence)));
    }
    assert_eq!(w.collector.relay_fallbacks(), 0);
}

/// A leader made by an election holds its frontier for the turn's end as
/// the one the cluster starts with does (#246 review): the role change
/// is the other place the node sets it (`Node::change_role`).
/// Voter 1 lowers in groups, voter 0 stops, and voter 1 campaigns and
/// wins. Under it no peer event sends a `Committed` frame, each flush
/// sends each follower at most one and leaves nothing owed, and the
/// follower learns every command from those frontiers.
#[test]
fn an_elected_leader_announces_its_frontier_once_a_turn() {
    let mut voters: Vec<Voter<Journaled>> = (0..3).map(journaled_voter).collect();
    voters[1].node_mut().lower_in_groups();
    let mut w = Cluster::of(voters, 256);
    w.down = Some(0);
    let (campaigned, out) = w.voters[1]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    w.carry(1, out);
    // Each survivor runs coordd's loop: lowering in groups, the
    // candidate journals its Sync in a flush and wins there, and the role
    // changes where the loop follows the machine on its next pass; the
    // follower's Sync activates once its marker is durable.
    for _ in 0..16 {
        w.settle();
        for i in 1..3 {
            let out = w.voters[i].flush().expect("journaled");
            w.carry(i, out);
            let out = w.voters[i].finish().expect("materialized");
            w.carry(i, out);
            let out = w.voters[i].settle().expect("settled");
            w.carry(i, out);
            let out = w.voters[i].follow_machine().expect("followed");
            w.carry(i, out);
        }
        if w.voters[1].leads() && w.peers.is_empty() {
            break;
        }
    }
    assert!(
        w.voters[1].leads(),
        "the candidate did not win: {:?}",
        w.rejections()
    );
    w.collector.reconfigure(
        BallotConfiguration::c2_default(epoch(), campaigned, (0..3).map(r).collect()).unwrap(),
    );
    for sequence in 1..=4 {
        let submit = w.submit(sequence);
        for i in 1..3 {
            w.deliver_submission(i, &submit);
        }
    }
    let frontiers = |w: &Cluster<Journaled>| w.voters[1].node().sent_bytes().frontiers;
    let executed = |w: &Cluster<Journaled>| w.executed()[1..].to_vec();
    for _ in 0..16 {
        if executed(&w) == [4, 4] {
            break;
        }
        let before = frontiers(&w);
        settle_peers(&mut w);
        assert_eq!(frontiers(&w), before, "a peer event announced the frontier");
        if w.voters[1].node().machine().frontier_owed() {
            assert!(w.voters[1].owes_flush(), "an owed frontier is owed a flush");
        }
        let before = frontiers(&w);
        let out = w.voters[1].flush().expect("journaled");
        w.carry(1, out);
        assert!(
            frontiers(&w) - before <= 2,
            "one flush sent {} frontiers to two followers",
            frontiers(&w) - before
        );
        assert!(
            !w.voters[1].node().machine().frontier_owed(),
            "the flush left the frontier unannounced"
        );
        let out = w.voters[1].finish().expect("materialized");
        w.carry(1, out);
        settle_peers(&mut w);
        let out = w.voters[2].execute().expect("executed");
        w.carry(2, out);
    }
    assert_eq!(executed(&w), [4, 4]);
    assert!(frontiers(&w) > 0, "no frontier was announced");
}

/// A leader lowering in groups announces its commit frontier once a
/// turn, where it flushes, not in each step that moves it (the follow-up
/// to #242). Here every command commits inside a flush, as the leader's
/// own batches are lowered there: announced in each step, one flush sent
/// the two followers 8 frontiers. Now no peer event sends one, each flush
/// sends each follower at most one and leaves nothing owed, and a
/// frontier left owed is owed a flush. The followers learn every command
/// from those frontiers and execute it.
#[test]
fn a_grouped_leader_announces_its_frontier_once_a_turn() {
    let mut w = Cluster::journaled(256);
    for sequence in 1..=4 {
        let submit = w.submit(sequence);
        for i in 0..3 {
            w.deliver_submission(i, &submit);
        }
    }
    let frontiers = |w: &Cluster<Journaled>| w.voters[0].node().sent_bytes().frontiers;
    for _ in 0..16 {
        if w.executed() == [4, 4, 4] {
            break;
        }
        let before = frontiers(&w);
        settle_peers(&mut w);
        assert_eq!(frontiers(&w), before, "a peer event announced the frontier");
        if w.voters[0].node().machine().frontier_owed() {
            assert!(w.voters[0].owes_flush(), "an owed frontier is owed a flush");
        }
        let before = frontiers(&w);
        let out = w.voters[0].flush().expect("journaled");
        w.carry(0, out);
        assert!(
            frontiers(&w) - before <= 2,
            "one flush sent {} frontiers to two followers",
            frontiers(&w) - before
        );
        assert!(
            !w.voters[0].node().machine().frontier_owed(),
            "the flush left the frontier unannounced"
        );
        let out = w.voters[0].finish().expect("materialized");
        w.carry(0, out);
        settle_peers(&mut w);
        for i in 1..3 {
            let out = w.voters[i].execute().expect("executed");
            w.carry(i, out);
        }
    }
    assert_eq!(w.executed(), [4, 4, 4]);
    assert!(frontiers(&w) > 0, "no frontier was announced");
}

/// A protocol batch of `updates` on `applier`'s store, under a barrier
/// from the runtime's sequences, which the applier's allocator never
/// reaches.
fn protocol_batch<P: Persistence>(
    applier: &mut Applier<P>,
    updates: Vec<coord_core::effect::StoreUpdate>,
) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(coord_core::outbox::RUNTIME_BARRIERS);
    let store = applier.store_mut();
    let barrier = coord_core::effect::BarrierId {
        node_generation: inc(),
        boot_id: store.boot(),
        sequence: NEXT.fetch_add(1, Ordering::Relaxed),
    };
    store
        .submit(
            coord_core::effect::PersistBatch {
                barrier,
                base: None,
                updates,
            },
            coord_storage::TransitionKind::Protocol,
        )
        .unwrap();
}

/// An applier over `engine` as it is, opened by a new boot: what a node
/// reads its records from after a restart.
fn reopened(engine: ModelEngine, boot: BootId) -> Applier<StoreWorker<ModelEngine>> {
    let worker = StoreWorker::open(engine, boot, inc(), GroupLimits::default()).unwrap();
    Applier::new(worker, BarrierAllocator::new(inc(), boot)).unwrap()
}

/// For a caller held at ACCEPT whose release is lost, the node's
/// settling read finds the refusal in its own executed nothing, by
/// command id, with no retry record under the key (task-d121, #328's
/// item 7; the plan's "How the refusal reaches a caller whose release is
/// lost"). This tests the read, `RecordReads::read`, which hands the
/// collector the record it settles from, not the collector. The node
/// reads it as it runs, after its store is reopened, and after the same
/// backup is restored to two successor voters: the executed row and its
/// canonical digest are what it reads, through the index a store rebuilds
/// when it opens, not memory.
///
/// **Negative control:** a command executed as an ordinary refusal
/// (`AdmissionMismatch`), with no retry record and its release lost. Its
/// row names the command but holds another digest, so the read finds no
/// record for it, as it runs, after the reopen, or after the restore.
///
/// **Control:** with the read by key alone (`RecordReads::read` not
/// falling back to `nothing_record`), the nothing reads as absent and the
/// test fails as the node runs, before any reopen.
#[test]
fn a_nothing_executed_here_is_read_for_its_caller_after_a_reopen_and_a_restore() {
    use coord_checkpoint::export::{CheckpointOrigin, ExportLimits, export_shared};
    use coord_checkpoint::install::{ChunkSet, InstallLimits};
    use coord_checkpoint::restore::{
        Artifact, BackupManifestV1, FencingAttestationV1, plan_restore, restore_shared,
    };
    use coord_consensus::commands::NOTHING_ADMISSION;
    use coord_store_api::engine::{LocalEngine as _, SnapshotSource as _, WriteTxn as _};
    use coord_store_api::registry::{Collection, meta_fields};

    let mut applier = store(BootId([1; 16]));
    // `D`, decided as nothing: its record at COMMIT under the marker, and
    // no payload. Its caller's key, `retry_key(1)`, holds no record.
    let nothing = CommandId::derive(&retry_key(1), &logical(1)).unwrap();
    let decided = coord_consensus::CommandRecord {
        phase: coord_consensus::Phase::Commit,
        deps: Vec::new(),
        keys: Vec::new(),
        payload: Some(NOTHING_ADMISSION),
        paths: Vec::new(),
        synced_seq: None,
        path: coord_consensus::empty_path(),
    };
    protocol_batch(
        &mut applier,
        vec![coord_consensus::rows::dependency_update(epoch(), &nothing, &decided).unwrap()],
    );
    let executed = applier.apply_nothing(nothing).unwrap();
    assert_eq!(
        executed.result_digest,
        coord_storage::retry::decided_nothing_digest()
    );
    // An ordinary refusal: an establishing operation with no admission,
    // refused as `AdmissionMismatch`. It too writes no retry record.
    let refusal = LogicalRequest::new(NS, CanonicalOperation::ConsumeAdmission);
    let refused = CommandId::derive(&retry_key(2), &refusal).unwrap();
    let payload = coord_consensus::PayloadRecordV1 {
        ack_through: 0,
        retry_key: retry_key(2),
        logical: postcard::to_allocvec(&refusal).unwrap(),
        admission: None,
    };
    protocol_batch(
        &mut applier,
        vec![coord_consensus::rows::payload_update(&refused, &payload).unwrap()],
    );
    let ordinary = applier.apply(refused, &payload).unwrap();
    assert_eq!(ordinary.revision, None);
    assert!(
        matches!(
            postcard::from_bytes::<coord_state::Response>(&ordinary.response)
                .unwrap()
                .outcome,
            coord_state::Outcome::ErrRejected {
                reason: coord_state::RejectionReason::AdmissionMismatch
            }
        ),
        "refused as AdmissionMismatch"
    );
    assert_ne!(
        ordinary.result_digest,
        coord_storage::retry::decided_nothing_digest()
    );
    applier.store_mut().flush().unwrap();

    // What the node's settling turn reads for the two half-held entries.
    let settles = |applier: &Applier<StoreWorker<ModelEngine>>, when: &str| {
        let read = RecordReads::default()
            .read(applier, [(nothing, retry_key(1)), (refused, retry_key(2))]);
        assert!(read.conflicts.is_empty(), "{when}: {read:?}");
        let [(settled, record)] = read.records.as_slice() else {
            panic!("{when}: {read:?}");
        };
        assert_eq!((*settled, record.command_id), (nothing, nothing), "{when}");
        assert_eq!(record.position, executed.position, "{when}");
        assert_eq!(record.revision, None, "{when}");
        assert_eq!(
            record.response,
            coord_storage::retry::decided_nothing_response(),
            "{when}"
        );
        assert_eq!(
            record.result_digest,
            coord_storage::retry::decided_nothing_digest(),
            "{when}"
        );
        // The refusal's row is there, naming its command: it is its digest
        // that settles nothing.
        let gated = applier.store().reader().snapshot().unwrap();
        // Neither has a retry record: what settles the nothing is its
        // executed row (Gemini on #340).
        for key in [retry_key(1), retry_key(2)] {
            assert!(
                coord_storage::retry::lookup(gated.view(), &key)
                    .unwrap()
                    .is_none(),
                "{when}: a retry record under {key:?}"
            );
        }
        let row = coord_storage::protocol::executed_record(&gated, &refused)
            .unwrap()
            .unwrap_or_else(|| panic!("{when}: the refusal's row"));
        assert_eq!(row.position, ordinary.position, "{when}");
        assert!(
            coord_daemon::settle::nothing_record(&gated, &refused).is_none(),
            "{when}"
        );
    };
    settles(&applier, "as it runs");

    // The store reopened.
    let engine = applier.into_store().into_engine();
    let applier = reopened(engine, BootId([2; 16]));
    settles(&applier, "after a reopen");

    // The same backup, restored to two successor voters.
    let engine = applier.into_store().into_engine();
    let checkpoint = export_shared(
        &engine.reader().snapshot().unwrap(),
        CheckpointOrigin {
            cluster: CLUSTER,
            domain: DOMAIN,
        },
        &ExportLimits::default(),
    )
    .unwrap();
    let successor = ClusterId([0xc5; 16]);
    let backup = BackupManifestV1::of(&checkpoint.manifest, 1_700_000_000);
    let fencing = FencingAttestationV1 {
        abandoned: backup.source,
        successor,
        backup: backup.root,
        action: "revoked the old cluster's node certificates".into(),
        at: 1_700_000_600,
    };
    let plan = plan_restore(
        &backup,
        Artifact::Shared,
        successor,
        epoch(),
        Some(&fencing),
    )
    .expect("an attested restore into a new cluster");
    for me in [0x5e, 0x5f] {
        let mut target = ModelEngine::new();
        let mut tx = target.begin_write().unwrap();
        let meta = Collection::MetaV1.id();
        tx.put(meta, meta_fields::CLUSTER_ID, successor.as_bytes())
            .unwrap();
        tx.put(meta, meta_fields::DOMAIN_ID, DOMAIN.as_bytes())
            .unwrap();
        tx.put(
            meta,
            meta_fields::REPLICA_ID,
            ReplicaId([me; 16]).as_bytes(),
        )
        .unwrap();
        tx.commit_durable().unwrap();
        let mut chunks = ChunkSet::for_manifest(&checkpoint.manifest).unwrap();
        for chunk in &checkpoint.chunks {
            chunks
                .accept(&checkpoint.manifest, chunk.encode().unwrap())
                .unwrap();
        }
        restore_shared(
            &mut target,
            &checkpoint.manifest,
            chunks,
            &plan,
            &fencing,
            &InstallLimits {
                rows_per_commit: 4,
                bytes_per_commit: 4096,
            },
        )
        .expect("the restore");
        let restored = reopened(target, BootId([me; 16]));
        settles(&restored, &format!("restored to {me:#x}"));
    }
}
