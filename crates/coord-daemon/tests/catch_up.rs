//! task-d08: a voter behind by more than a table is brought up from a
//! peer's executed history, end to end in one process.
//!
//! The real machines, over real (model-engine) stores, driven through the
//! real voter door: the donor answers from its durable rows
//! (`Node::serve_catch_up`), and the lagging voter asks on the real
//! pacer, with time as an input. A voter is cut off for thirty seconds of
//! twenty operations a second with a table of eight, then healed under
//! the same load; it is to be serving -- executed as far as the leader,
//! its table drained, refusing nothing for backpressure -- within ten
//! seconds, and its `executed_v1` rows are to be the leader's.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use coord_collector::{Collector, CollectorConfig, MonotonicMillis, Submitted};
use coord_consensus::{
    BallotConfiguration, ConfigurationIdentity, Follower, FollowerConfig, Leader, LeaderConfig,
    LearningMode, MAX_CATCH_UP_BYTES, MAX_CATCH_UP_COMMANDS, ReplicaRole,
};
use coord_core::capability::{AdmissionReceipt, AttestedAdmission, VerifierToken};
use coord_core::effect::{BootId, PeerId};
use coord_core::event::{AdmittedRequest, PeerProvenance};
use coord_core::outbox::BarrierAllocator;
use coord_daemon::catch_up::{LEVEL_CHECK, PROBE_RETRY, Pacer};
use coord_daemon::mailbox::{Ingress, IngressBudget};
use coord_daemon::node::{Machine, Node, Outbound};
use coord_daemon::voter::{Origin, Voter};
use coord_membership::genesis::{GenesisManifest, VoterSeed};
use coord_membership::membership::Membership;
use coord_state::policy::{Action as PolicyAction, KeyInterval, PolicyRule};
use coord_storage::policy::{bootstrap_session, rule_update};
use coord_storage::{Applier, GroupLimits, StoreWorker};
use coord_store_testkit::model::ModelEngine;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition,
    NamespaceId, PolicyRuleId, PrincipalId, ReplicaId, ReplicaIncarnation, RequestSequence,
    SessionId,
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
    identity_on(me, coord_types::ids::StoreInstanceId(r(me).0))
}

/// [`identity`], on the store `store`.
fn identity_on(me: u8, store: coord_types::ids::StoreInstanceId) -> ConfigurationIdentity {
    ConfigurationIdentity {
        cluster: CLUSTER,
        domain: DOMAIN,
        epoch: epoch(),
        voters: (0..3).map(r).collect(),
        replica: r(me),
        incarnation: inc(),
        store,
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
fn voter(me: u8, capacity: usize) -> Voter<StoreWorker<ModelEngine>> {
    voter_on(me, capacity, coord_types::ids::StoreInstanceId(r(me).0))
}

/// [`voter`], on an empty store `store`.
fn voter_on(
    me: u8,
    capacity: usize,
    instance: coord_types::ids::StoreInstanceId,
) -> Voter<StoreWorker<ModelEngine>> {
    let boot = BootId([me + 1; 16]);
    let applier = store(boot);
    let bootstrapped = applier.store().application_base().execution_position;
    let machine = if me == 0 {
        let mut machine = Leader::new(
            LeaderConfig {
                identity: identity_on(0, instance),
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
            identity: identity_on(me, instance),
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

fn logical(sequence: u64, value_len: usize) -> LogicalRequest {
    put_of(format!("k{sequence}").as_bytes(), value_len)
}

/// A put of `key`.
fn put_of(key: &[u8], value_len: usize) -> LogicalRequest {
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::Put(PutOp {
            key: key.to_vec(),
            value: vec![b'v'; value_len],
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();
    logical
}

/// One admitted client request, as the collector's admission gate
/// hands it to the collector.
fn admitted(sequence: u64, value_len: usize) -> AdmittedRequest {
    admitted_as(sequence, &logical(sequence, value_len))
}

/// [`admitted`], of `logical`.
fn admitted_as(sequence: u64, logical: &LogicalRequest) -> AdmittedRequest {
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

/// The voters' table capacity: small, so thirty seconds of load is many
/// tables' worth.
const CAPACITY: usize = 8;

/// Operations a simulated second.
const RATE: u64 = 20;

struct Cluster {
    voters: Vec<Voter<StoreWorker<ModelEngine>>>,
    collector: Collector,
    peers: std::collections::VecDeque<(usize, PeerProvenance, Vec<u8>)>,
    /// Voters cut off: nothing reaches them and nothing they send leaves.
    down: Vec<usize>,
    pacers: Vec<Pacer>,
    now: Instant,
    sequence: u64,
    /// The length of each put's value: 1 unless a test says otherwise.
    value_len: usize,
    backpressure: Vec<usize>,
    /// The next catch-up ask voter `.0` sends to voter `.1` is lost, or
    /// with `.2`, the next catch-up page.
    lose: Option<(usize, usize, bool)>,
    /// How many of those to let through before the one lost.
    lose_after: usize,
    /// Every frame voter `.0` sends to voter `.1` but catch-up's is lost:
    /// a leader with nothing for that voter to adopt.
    mute: Option<(usize, usize)>,
    /// Every catch-up ask from voter `.0` and every page to it is lost,
    /// once `.1` more of them have gone through: a voter cut off from
    /// every donor's catch-up for a while.
    cut: Option<(usize, usize)>,
    /// Every frame to voter `.0` but a `NewLeader` or a Sync is lost: a
    /// voter that promises and installs a leader's Sync and hears nothing
    /// else from it, a proposal or a payload included.
    syncs_only: Option<usize>,
}

impl Cluster {
    fn new() -> Self {
        Cluster {
            voters: (0..3).map(|me| voter(me, CAPACITY)).collect(),
            collector: Collector::new(CollectorConfig {
                quorum: quorum(),
                max_pending: 1 << 16,
                max_resolved: 16,
                max_undelivered_bytes: usize::MAX,
            }),
            peers: std::collections::VecDeque::new(),
            down: Vec::new(),
            pacers: vec![Pacer::default(), Pacer::default(), Pacer::default()],
            now: Instant::now(),
            sequence: 0,
            value_len: 1,
            backpressure: vec![0; 3],
            lose: None,
            lose_after: 0,
            mute: None,
            cut: None,
            syncs_only: None,
        }
    }

    fn carry(&mut self, from: usize, out: Outbound) {
        // The collector is not what this is about: what the voters tell
        // it is dropped.
        for (to, frame) in out.peer {
            let to = usize::from(to.replica.0[0]);
            if let Some((lose_from, lose_to, page)) = self.lose
                && lose_from == from
                && lose_to == to
                && matches!(
                    (page, coord_consensus::ProtocolMessage::decode(&frame)),
                    (
                        false,
                        Ok(coord_consensus::ProtocolMessage::CatchUpRequest { .. })
                    ) | (
                        true,
                        Ok(coord_consensus::ProtocolMessage::CatchUpPage { .. })
                    )
                )
            {
                if self.lose_after == 0 {
                    self.lose = None;
                    continue;
                }
                self.lose_after -= 1;
            }
            if let Some((cut, through)) = self.cut.as_mut()
                && (*cut == from || *cut == to)
                && matches!(
                    coord_consensus::ProtocolMessage::decode(&frame),
                    Ok(coord_consensus::ProtocolMessage::CatchUpRequest { .. }
                        | coord_consensus::ProtocolMessage::CatchUpPage { .. })
                )
            {
                if *through == 0 {
                    continue;
                }
                *through -= 1;
            }
            if self.syncs_only == Some(to)
                && !matches!(
                    coord_consensus::ProtocolMessage::decode(&frame),
                    Ok(coord_consensus::ProtocolMessage::NewLeader { .. }
                        | coord_consensus::ProtocolMessage::Sync(_))
                )
            {
                continue;
            }
            if self.mute == Some((from, to))
                && !matches!(
                    coord_consensus::ProtocolMessage::decode(&frame),
                    Ok(coord_consensus::ProtocolMessage::CatchUpRequest { .. }
                        | coord_consensus::ProtocolMessage::CatchUpPage { .. })
                )
            {
                continue;
            }
            let prov = self.voters[from].provenance();
            self.peers.push_back((to, prov, frame));
        }
    }

    /// One client request, submitted to every voter that is up.
    fn submit(&mut self) {
        let request = logical(self.sequence + 1, self.value_len);
        self.submit_request(&request, &[0, 1, 2]);
    }

    /// A put of `key` as the next client request, submitted to each voter
    /// of `to` that is up. Returns its command, and its submission for a
    /// voter it reaches later.
    fn submit_put(&mut self, key: &[u8], to: &[usize]) -> (CommandId, Frame) {
        let put = put_of(key, self.value_len);
        let submit = self.submit_request(&put, to);
        let command = CommandId::derive(&retry_key(self.sequence), &put).unwrap();
        (command, submit)
    }

    /// `request` as the next client request, through the collector, and
    /// submitted to each voter of `to` that is up. Returns its submission.
    fn submit_request(&mut self, request: &LogicalRequest, to: &[usize]) -> Frame {
        self.sequence += 1;
        let Submitted::FanOut(fan_out) = self
            .collector
            .submit(MonotonicMillis::ZERO, &admitted_as(self.sequence, request))
            .expect("submitted")
        else {
            panic!("not new work")
        };
        let submit = frame(&fan_out.frame);
        for &i in to {
            if self.down.contains(&i) {
                continue;
            }
            let out = self.voters[i]
                .on_submission(PeerRole::Frontend, &submit, Origin::Connection(7))
                .expect("driven")
                .expect("admitted");
            self.carry(i, out);
        }
        submit
    }

    /// The peer plane and execution until nothing moves.
    fn settle(&mut self) {
        loop {
            let mut moved = false;
            while let Some((to, prov, bytes)) = self.peers.pop_front() {
                let from = usize::from(prov.from().0[0]);
                if self.down.contains(&to) || self.down.contains(&from) {
                    continue;
                }
                let out = self.voters[to].on_peer(prov, bytes).expect("driven");
                self.carry(to, out);
                moved = true;
            }
            for i in 0..3 {
                if self.down.contains(&i) {
                    continue;
                }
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
        for i in 0..3 {
            let refused = self.voters[i].take_rejections();
            self.backpressure[i] += refused
                .iter()
                .filter(|r| r.contains("Backpressure"))
                .count();
        }
    }

    /// What coordd's serve loop does on its own schedule, for one
    /// simulated second: the leader's re-send and frontier, a payload
    /// ask, and the catch-up pacer.
    fn tick(&mut self) {
        self.now += Duration::from_secs(1);
        for i in 0..3 {
            if self.down.contains(&i) {
                continue;
            }
            let out = self.voters[i].resend_proposals().expect("resent");
            self.carry(i, out);
            if self.voters[i].awaiting().is_some() || self.voters[i].missing_payloads() > 0 {
                let out = self.voters[i].request_payloads().expect("asked");
                self.carry(i, out);
            }
            let now = self.now;
            let mut pacer = std::mem::take(&mut self.pacers[i]);
            let out = self.voters[i].catch_up(&mut pacer, now).expect("asked");
            self.pacers[i] = pacer;
            self.carry(i, out);
            self.settle();
        }
    }

    /// `step` of simulated time for voter `i`'s catch-up pacer alone, as
    /// `coordd`'s loop gives it a turn between seconds.
    fn pace(&mut self, i: usize, step: Duration) {
        self.now += step;
        let now = self.now;
        let mut pacer = std::mem::take(&mut self.pacers[i]);
        let out = self.voters[i].catch_up(&mut pacer, now).expect("asked");
        self.pacers[i] = pacer;
        self.carry(i, out);
        self.settle();
    }

    /// One simulated second of load.
    fn second(&mut self) {
        for _ in 0..RATE {
            self.submit();
            self.settle();
        }
        self.tick();
    }

    /// Whether voter `i`'s pacer has nothing to wake for before its next
    /// level check (#312 finding 3): a level voter holding nothing asks
    /// once every `LEVEL_CHECK`, and nothing sooner.
    fn waits_for_the_level_check(&self, i: usize) -> bool {
        self.pacers[i]
            .next_deadline()
            .is_some_and(|at| at > self.now && at <= self.now + LEVEL_CHECK)
    }

    fn executed_through(&self, i: usize) -> u64 {
        self.voters[i].node().machine().executed_through().get()
    }

    /// Voter `i`'s `executed_v1` rows, in position order.
    fn executed_rows(&self, i: usize) -> Vec<(u64, CommandId, Digest32)> {
        let applier = self.voters[i].node().applier();
        let gated = applier.store().reader().snapshot().expect("snapshot");
        let order = coord_storage::protocol::executed_order(
            gated.view(),
            coord_storage::views::ViewBudget::default(),
        )
        .expect("read");
        order
            .into_iter()
            .map(|(position, command)| {
                let entry = coord_storage::protocol::catch_up_entry(&gated, epoch(), &command)
                    .expect("read")
                    .expect("executed and held");
                (position.get(), command, entry.result_digest)
            })
            .collect()
    }
}

/// A follower cut off for thirty seconds at twenty operations a second,
/// with a table of eight, is serving again within ten seconds of the
/// heal, under the same load (task-d08).
#[test]
fn a_follower_cut_off_for_thirty_seconds_serves_within_ten_of_the_heal() {
    let mut cluster = Cluster::new();
    for _ in 0..3 {
        cluster.second();
    }
    cluster.down = vec![2];
    for _ in 0..30 {
        cluster.second();
    }
    let behind = cluster.executed_through(0) - cluster.executed_through(2);
    assert!(
        behind >= 30 * RATE,
        "r2 is only {behind} behind: the partition did not hold"
    );
    cluster.down.clear();
    let mut healed_after = None;
    for second in 1..=10 {
        cluster.second();
        let caught_up = cluster.executed_through(2) == cluster.executed_through(0)
            && !cluster.voters[2].node().machine().holds_unexecuted();
        if caught_up && healed_after.is_none() {
            healed_after = Some(second);
        }
    }
    let healed_after = healed_after.unwrap_or_else(|| {
        panic!(
            "r2 did not catch up within ten seconds: at {} of {}",
            cluster.executed_through(2),
            cluster.executed_through(0)
        )
    });
    let (pages, pulled) = cluster.voters[2].node().machine().catch_up_counts();
    assert!(
        pages > 0 && pulled >= behind,
        "{pages} pages, {pulled} pulled"
    );
    assert!(cluster.voters[0].node().pages_served > 0);
    // Each page answered an ask r2 published (task-d106 step 0).
    let paths = cluster.voters[2].node().machine().catch_up_paths();
    assert!(paths.asked >= pages, "{paths:?}");
    // A donor counts what it answers with nothing, by why: of itself or
    // a stranger, at another epoch's ballot, and past its own frontier.
    let donor = cluster.voters[0].node_mut();
    let through = donor.machine().executed_through();
    let other = Ballot {
        epoch: ConfigurationEpoch::new(2).unwrap(),
        ..ballot()
    };
    let before = donor.unserved;
    for (from, at) in [(r(0), ballot()), (r(9), ballot()), (r(2), other)] {
        let out = donor.serve_catch_up(from, at, ExecutionPosition::ZERO);
        assert!(out.peer.is_empty(), "{from:?} {at:?}");
    }
    // Nothing past its frontier: answered with no command and that
    // frontier (#312 finding 3), where it was silence.
    let level = donor.serve_catch_up(r(2), ballot(), through).peer;
    assert_eq!(level.len(), 1, "a donor level with the ask said nothing");
    assert_eq!(level[0].0.replica, r(2));
    assert_eq!(
        coord_consensus::ProtocolMessage::decode(&level[0].1).expect("decoded"),
        coord_consensus::ProtocolMessage::CatchUpPage {
            ballot: ballot(),
            after: through,
            through,
            entries: Vec::new(),
        }
    );
    let after = donor.unserved;
    assert_eq!(
        (
            after.sender - before.sender,
            after.ballot - before.ballot,
            after.nothing_after - before.nothing_after,
            after.stopped - before.stopped,
            after.no_order - before.no_order,
            after.order_above - before.order_above,
            after.no_snapshot - before.no_snapshot,
            after.first_row - before.first_row,
        ),
        (2, 1, 1, 0, 0, 0, 0, 0),
        "{before:?} {after:?}"
    );
    // Serving: executed as far as the leader, table drained, and new work
    // taken without backpressure once caught up.
    let refused_before = cluster.backpressure[2];
    for _ in 0..3 {
        cluster.second();
    }
    assert_eq!(cluster.executed_through(2), cluster.executed_through(0));
    assert_eq!(
        cluster.backpressure[2], refused_before,
        "r2 refused work for backpressure after it caught up (healed after {healed_after}s)"
    );
    // Its history is the leader's, row for row: the same commands at the
    // same positions with the same results.
    assert_eq!(cluster.executed_rows(2), cluster.executed_rows(0));

    // A role change keeps what the metrics line counts (#98, 6807495802,
    // a voter's line read 0 after a heal): r2 campaigns and leads, and its
    // node still counts the pages it took as a follower.
    let before = cluster.voters[2].node().catch_up_since_start();
    assert!(before.0 > 0, "r2 took no pages: the test shows nothing");
    let (_, out) = cluster.voters[2]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    cluster.carry(2, out);
    cluster.settle();
    assert!(cluster.voters[2].leads(), "r2 did not win its campaign");
    assert_eq!(
        cluster.voters[2].node().machine().catch_up_counts(),
        (0, 0),
        "a leader's machine counts no catch-up: the test shows nothing"
    );
    assert_eq!(cluster.voters[2].node().catch_up_since_start(), before);
}

/// A voter that restarts behind holding nothing asks, whatever it holds,
/// since nothing else would make it ask (task-d08). When that ask, or
/// the page that answers it, is lost in a quiet cluster, it asks again
/// until a page arrives; level, it stops once a donor says it has nothing
/// past it (#98, Codex on the carry's `catch_up.rs`; #312 finding 3).
///
/// Two cases each. With the leader's traffic, the leader re-sends what
/// the voter has not adopted, which gives it work to ask for. Muted, the
/// leader has nothing for it, as one holding nothing the voter has not
/// adopted: there the probe is the only ask. Before, the probe counted as
/// made the moment it went, and a muted voter whose probe was lost never
/// asked again.
#[test]
fn a_voter_restarted_behind_whose_first_ask_is_lost_still_catches_up_in_a_quiet_cluster() {
    for muted in [false, true] {
        for (lose_from, lose_to, page, what) in [(2, 0, false, "the ask"), (0, 2, true, "its page")]
        {
            let what = format!("{what}, muted {muted}");
            let mut cluster = Cluster::new();
            for _ in 0..2 {
                cluster.second();
            }
            cluster.down = vec![2];
            for _ in 0..5 {
                cluster.second();
            }
            // The load stops; r2 comes back holding nothing, with the
            // pacer a restart gives it, and the first catch-up ask it
            // sends the leader, or the first page the leader sends it, is
            // lost.
            cluster.down.clear();
            cluster.pacers[2] = Pacer::default();
            assert!(
                !cluster.voters[2].node().machine().holds_unexecuted(),
                "r2 holds work: this is not the quiet case"
            );
            let behind = cluster.executed_through(0) - cluster.executed_through(2);
            assert!(behind >= 5 * RATE, "r2 is only {behind} behind");
            cluster.lose = Some((lose_from, lose_to, page));
            cluster.mute = muted.then_some((0, 2));
            for _ in 0..10 {
                cluster.tick();
            }
            assert!(cluster.lose.is_none(), "{what}: nothing was lost");
            assert_eq!(
                cluster.executed_through(2),
                cluster.executed_through(0),
                "{what} lost: r2 never asked again ({:?})",
                cluster.voters[2].node().machine().catch_up_paths()
            );
            // Level now, with nothing past it anywhere: it stops asking
            // once every voter has been asked, and the loop has no
            // deadline for it.
            let asked = cluster.voters[2].node().machine().catch_up_paths().asked;
            for _ in 0..10 {
                cluster.tick();
            }
            assert_eq!(
                cluster.voters[2].node().machine().catch_up_paths().asked,
                asked,
                "{what}: a level voter kept asking"
            );
            assert!(cluster.waits_for_the_level_check(2), "{what}");
        }
    }
}

/// #312 finding 3: a voter restarted behind, holding nothing, whose every
/// catch-up ask and page is lost for longer than a round of every voter
/// -- the leader's other frames still flowing, or muted -- and then heals
/// in a quiet domain with no new writes. A round with no answer used to
/// end the probe, and with nothing held and no chain open the voter had
/// no deadline and never asked again. Now silence slows the probe to one
/// ask every `PROBE_RETRY` and never ends it, so the voter reaches the
/// leader's frontier within that period of the heal, and asks a bounded
/// number of times while cut off.
#[test]
fn a_voter_whose_every_ask_is_lost_for_rounds_catches_up_once_they_flow() {
    for muted in [true, false] {
        for lost_for in [8u32, 25] {
            let what = format!("lost for {lost_for} ticks, muted {muted}");
            let mut cluster = Cluster::new();
            for _ in 0..2 {
                cluster.second();
            }
            cluster.down = vec![2];
            for _ in 0..5 {
                cluster.second();
            }
            cluster.down.clear();
            cluster.pacers[2] = Pacer::default();
            assert!(
                !cluster.voters[2].node().machine().holds_unexecuted(),
                "{what}: r2 holds work, so this is not the quiet case"
            );
            let behind = cluster.executed_through(0) - cluster.executed_through(2);
            assert!(behind >= 5 * RATE, "{what}: r2 is only {behind} behind");
            cluster.cut = Some((2, 0));
            cluster.mute = muted.then_some((0, 2));
            for _ in 0..lost_for {
                cluster.tick();
            }
            let asked = cluster.voters[2].node().machine().catch_up_paths().asked;
            // Holding nothing (muted): a round of four a second apart,
            // then one every `PROBE_RETRY`. With the leader's traffic it
            // holds what the leader re-sends, and asks as a voter holding
            // work does, once a second.
            let lost_for = u64::from(lost_for);
            let bound = if muted {
                4 + lost_for / PROBE_RETRY.as_secs() + 1
            } else {
                lost_for + 1
            };
            assert!(
                (4..=bound).contains(&asked),
                "{what}: {asked} asks while cut off, bound {bound}"
            );
            assert!(
                cluster.executed_through(2) < cluster.executed_through(0),
                "{what}: r2 caught up while cut off"
            );
            cluster.cut = None;
            for _ in 0..PROBE_RETRY.as_secs() + 2 {
                cluster.tick();
            }
            assert_eq!(
                cluster.executed_through(2),
                cluster.executed_through(0),
                "{what}: r2 stayed behind after the heal ({:?}, deadline {:?})",
                cluster.voters[2].node().machine().catch_up_paths(),
                cluster.pacers[2].next_deadline()
            );
            // Level, and told so: no more asks until the level check.
            let asked = cluster.voters[2].node().machine().catch_up_paths().asked;
            for _ in 0..20 {
                cluster.tick();
            }
            assert_eq!(
                cluster.voters[2].node().machine().catch_up_paths().asked,
                asked,
                "{what}: a level voter kept asking"
            );
            assert!(cluster.waits_for_the_level_check(2), "{what}");
        }
    }
}

/// #312 finding 3, asking again when a link comes back: a voter level
/// with the others is cut off while the domain goes on, and heals into a
/// quiet domain where the leader has nothing left for it to adopt. It
/// holds nothing, so nothing showed it was behind: it stayed there until
/// a write came. Told its links came back, it probes, and is level
/// within a few seconds; told nothing, the level check finds it within a
/// minute.
#[test]
fn a_voter_healed_into_a_quiet_domain_asks_again_when_its_links_return() {
    for reconnect in [true, false] {
        let what = format!("reconnect told {reconnect}");
        let mut cluster = Cluster::new();
        for _ in 0..2 {
            cluster.second();
        }
        // r2 level, its probe answered.
        for _ in 0..5 {
            cluster.tick();
        }
        assert_eq!(cluster.executed_through(2), cluster.executed_through(0));
        assert!(cluster.waits_for_the_level_check(2), "{what}");
        cluster.down = vec![2];
        for _ in 0..5 {
            cluster.second();
        }
        cluster.down.clear();
        cluster.mute = Some((0, 2));
        assert!(
            !cluster.voters[2].node().machine().holds_unexecuted(),
            "{what}: r2 holds work, so this is not the quiet case"
        );
        assert!(cluster.executed_through(2) < cluster.executed_through(0));
        if reconnect {
            let now = cluster.now;
            cluster.pacers[2].reconnected(now);
        }
        for _ in 0..3 {
            cluster.tick();
        }
        assert_eq!(
            cluster.executed_through(2) == cluster.executed_through(0),
            reconnect,
            "{what}: {} of {}",
            cluster.executed_through(2),
            cluster.executed_through(0)
        );
        for _ in 0..LEVEL_CHECK.as_secs() {
            cluster.tick();
        }
        assert_eq!(
            cluster.executed_through(2),
            cluster.executed_through(0),
            "{what}: the level check did not find r2 behind"
        );
    }
}

/// Astra on #409: links that keep coming back must never hold an ask
/// off. The same quiet heal, the leader muted, with a peer's links coming
/// back every half second and the voter's loop turning every quarter: r2
/// asks within a second and a quarter of the heal and is level within
/// five. Before, each return started its one-second window over, and
/// after 70 simulated seconds it had asked nothing and stood at 41 of
/// 141.
#[test]
fn a_voter_whose_links_keep_coming_back_still_asks_on_time() {
    let mut cluster = Cluster::new();
    for _ in 0..2 {
        cluster.second();
    }
    for _ in 0..5 {
        cluster.tick();
    }
    cluster.down = vec![2];
    for _ in 0..5 {
        cluster.second();
    }
    cluster.down.clear();
    cluster.mute = Some((0, 2));
    assert!(cluster.executed_through(2) < cluster.executed_through(0));
    let asked = cluster.voters[2].node().machine().catch_up_paths().asked;
    let quarter = Duration::from_millis(250);
    let mut first = None;
    for i in 0..20u32 {
        if i % 2 == 0 {
            let now = cluster.now;
            cluster.pacers[2].reconnected(now);
        }
        cluster.pace(2, quarter);
        let now_asked = cluster.voters[2].node().machine().catch_up_paths().asked;
        if first.is_none() && now_asked > asked {
            first = Some(quarter * (i + 1));
        }
    }
    let first = first.expect("r2 never asked while its links kept coming back");
    assert!(first <= quarter * 5, "r2 first asked after {first:?}");
    assert_eq!(
        cluster.executed_through(2),
        cluster.executed_through(0),
        "r2 not level after 5 s of returns ({:?})",
        cluster.voters[2].node().machine().catch_up_paths()
    );
}

/// A chain's later ask or page lost in a quiet domain (#226 review): the
/// probe used to end at the first page, after which the asks were the
/// chain's alone, so a voter holding nothing whose second ask or page was
/// lost never asked again (review's case: r2 at 105 of 141 for 30 ticks).
/// Each ask and each page of a chain of several pages is lost in turn,
/// with the leader muted and with its traffic: r2 must end level, and then
/// stop asking.
#[test]
fn a_voter_whose_chain_loses_any_ask_or_page_still_catches_up_in_a_quiet_cluster() {
    for muted in [true, false] {
        for nth in 0..4 {
            for (lose_from, lose_to, page, what) in [(2, 0, false, "ask"), (0, 2, true, "page")] {
                let what = format!("{what} {nth}, muted {muted}");
                let mut cluster = Cluster::new();
                for _ in 0..2 {
                    cluster.second();
                }
                cluster.down = vec![2];
                for _ in 0..25 {
                    cluster.second();
                }
                cluster.down.clear();
                cluster.pacers[2] = Pacer::default();
                assert!(
                    !cluster.voters[2].node().machine().holds_unexecuted(),
                    "{what}: r2 holds work, so this is not the quiet case"
                );
                let behind = cluster.executed_through(0) - cluster.executed_through(2);
                assert!(
                    behind > 3 * MAX_CATCH_UP_COMMANDS as u64,
                    "{what}: r2 is only {behind} behind, a chain of under four pages"
                );
                cluster.lose = Some((lose_from, lose_to, page));
                cluster.lose_after = nth;
                cluster.mute = muted.then_some((0, 2));
                for _ in 0..30 {
                    cluster.tick();
                }
                assert!(cluster.lose.is_none(), "{what}: nothing was lost");
                assert_eq!(
                    cluster.executed_through(2),
                    cluster.executed_through(0),
                    "{what} lost: r2 stopped short ({:?})",
                    cluster.voters[2].node().machine().catch_up_paths()
                );
                let asked = cluster.voters[2].node().machine().catch_up_paths().asked;
                for _ in 0..10 {
                    cluster.tick();
                }
                assert_eq!(
                    cluster.voters[2].node().machine().catch_up_paths().asked,
                    asked,
                    "{what}: a level voter kept asking"
                );
                assert!(cluster.waits_for_the_level_check(2), "{what}");
            }
        }
    }
}

/// An open chain whose every ask and page is lost for a round of every
/// voter, in a quiet domain (task-d25 review): r2 takes its first page,
/// and then no catch-up frame reaches it or leaves it for longer than a
/// round, four asks with three voters. A donor with nothing past an ask
/// answers nothing, so the round read as nobody having more, and the voter
/// gave its chain up: muted, it stayed at 166 of 541 with no ask and no
/// deadline. Now it asks on every `CHAIN_RETRY` while its chain is open,
/// so once the frames flow again it ends level, and then stops asking.
#[test]
fn a_voter_whose_chain_loses_every_answer_for_a_round_still_catches_up_in_a_quiet_cluster() {
    for muted in [true, false] {
        for lost_for in [8, 16] {
            let what = format!("lost for {lost_for} ticks, muted {muted}");
            let mut cluster = Cluster::new();
            for _ in 0..2 {
                cluster.second();
            }
            cluster.down = vec![2];
            for _ in 0..25 {
                cluster.second();
            }
            cluster.down.clear();
            cluster.pacers[2] = Pacer::default();
            assert!(
                !cluster.voters[2].node().machine().holds_unexecuted(),
                "{what}: r2 holds work, so this is not the quiet case"
            );
            // The probe and its page go through; nothing else does.
            cluster.cut = Some((2, 2));
            cluster.mute = muted.then_some((0, 2));
            for _ in 0..lost_for {
                cluster.tick();
            }
            let paths = cluster.voters[2].node().machine().catch_up_paths();
            assert!(
                cluster.executed_through(2) < cluster.executed_through(0),
                "{what}: r2 caught up while cut off ({paths:?})"
            );
            assert!(
                cluster.voters[2].node().machine().catch_up_counts().0 >= 1,
                "{what}: r2 never took its first page ({paths:?})"
            );
            assert!(
                paths.asked >= 6,
                "{what}: fewer asks than a round lost ({paths:?})"
            );
            cluster.cut = None;
            for _ in 0..30 {
                cluster.tick();
            }
            assert_eq!(
                cluster.executed_through(2),
                cluster.executed_through(0),
                "{what}: r2 stopped short ({:?}, deadline {:?})",
                cluster.voters[2].node().machine().catch_up_paths(),
                cluster.pacers[2].next_deadline()
            );
            let asked = cluster.voters[2].node().machine().catch_up_paths().asked;
            for _ in 0..20 {
                cluster.tick();
            }
            assert_eq!(
                cluster.voters[2].node().machine().catch_up_paths().asked,
                asked,
                "{what}: a level voter kept asking"
            );
            assert!(cluster.waits_for_the_level_check(2), "{what}");
        }
    }
}

/// task-d77 (#169 review): a campaign waits on the dependency
/// rows of commands it executed and forgot, and the runtime reads them as
/// a donor reads a page. A command whose rows are still held is answered
/// with its row, the record catch-up serves; one with no dependency row
/// under the epoch, or no executed row at all, is answered with none,
/// which refuses the campaign (`RecoveryError::ExecutedWithoutRow`).
#[test]
fn a_campaign_is_answered_a_forgotten_commands_row_from_the_store() {
    let mut cluster = Cluster::new();
    for _ in 0..3 {
        cluster.second();
    }
    // r2's table holds eight: most of what it executed is long forgotten.
    let rows = cluster.executed_rows(2);
    assert!(rows.len() > CAPACITY * 4, "{} executed", rows.len());
    let (_, forgotten, _) = rows[0];
    let follower = cluster.voters[2].node().machine();
    let Machine::Follower(follower) = follower else {
        panic!("r2 follows");
    };
    assert!(follower.table().forgotten(&forgotten));
    let applier = cluster.voters[2].node().applier();
    let held = {
        let gated = applier.store().reader().snapshot().expect("snapshot");
        coord_storage::protocol::catch_up_entry(&gated, epoch(), &forgotten)
            .expect("read")
            .expect("executed and held")
            .decided
            .expect("a dependency row")
    };
    let never = CommandId(Digest32([0xee; 32]));
    let answered = coord_daemon::catch_up::executed_rows(applier, epoch(), vec![forgotten, never]);
    assert_eq!(answered, vec![(forgotten, Some(held)), (never, None)]);
    // Under another epoch it keeps no dependency row for the command,
    // although its executed row and payload are there.
    let other = ConfigurationEpoch::new(2).unwrap();
    assert_eq!(
        coord_daemon::catch_up::executed_rows(applier, other, vec![forgotten]),
        vec![(forgotten, None)]
    );
}

/// The donor's side of a command past a page's byte bound by itself
/// (#236 review): a put at the value limit is larger than
/// `MAX_CATCH_UP_BYTES` on its own, and the donor's one-command exemption
/// is what puts it in a page at all. Without it, the donor has no page
/// for it (`FirstRow`), and the voter behind it never gets past it.
#[test]
fn a_donor_serves_a_command_past_the_byte_bound_by_itself() {
    let mut cluster = Cluster::new();
    cluster.second();
    cluster.down = vec![2];
    // Three puts at the value limit, then enough small ones that the
    // leader's table no longer holds them: r2 can get them only from a
    // page.
    cluster.value_len = MAX_CATCH_UP_BYTES;
    for _ in 0..3 {
        cluster.submit();
        cluster.settle();
    }
    cluster.value_len = 1;
    for _ in 0..3 {
        cluster.second();
    }
    let behind = cluster.executed_through(0) - cluster.executed_through(2);
    assert!(
        behind > 2 * CAPACITY as u64,
        "r2 is only {behind} behind: the test shows nothing"
    );
    cluster.down.clear();
    let (pages, _) = cluster.voters[2].node().machine().catch_up_counts();
    for _ in 0..20 {
        cluster.tick();
    }
    assert_eq!(
        cluster.executed_through(2),
        cluster.executed_through(0),
        "r2 stopped short ({:?})",
        cluster.voters[2].node().machine().catch_up_paths()
    );
    let (taken, _) = cluster.voters[2].node().machine().catch_up_counts();
    assert!(
        taken - pages >= 4,
        "three commands past the bound and the rest: {} pages",
        taken - pages
    );
}

/// The journal-first store coordd runs (task-d52).
type Journaled =
    coord_storage::JournaledDomain<coord_store_testkit::journal::ModelJournal, ModelEngine>;

/// Follower `me` over the journal-first store, booted and lowering in
/// groups, its projection commits lent to a manual materializer under the
/// replay profile with a commit hold no test reaches (task-d86): what it
/// journals is held until something asks for the commit.
fn held_follower(me: u8) -> (Voter<Journaled>, coord_storage::ManualHandle<ModelEngine>) {
    use coord_storage::Persistence as _;
    use coord_storage::journaled::{
        CommitHold, DurableCadence, JournalLimits, JournaledStore, Submission, TransitionKind,
    };
    let boot = BootId([me + 1; 16]);
    let mut store = JournaledStore::open(
        coord_store_testkit::journal::ModelJournal::new(),
        CLUSTER,
        r(me),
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
            wait: Duration::from_secs(3600),
        })
        .expect("the replay profile");
    let (materializer, handle) = coord_storage::ManualMaterializer::new();
    store
        .pipeline(Box::new(materializer))
        .expect("nothing out yet");
    let domain = coord_storage::JournaledDomain::new(store, DOMAIN, genesis).expect("attached");
    let applier = Applier::new(domain, alloc).unwrap();
    let bootstrapped = applier.store().application_base().execution_position;
    let mut machine = Follower::new(FollowerConfig {
        identity: identity(me),
        quorum: quorum(),
        genesis: ballot(),
        frontend: FRONTEND,
        capacity: CAPACITY,
    })
    .restore_execution(bootstrapped, []);
    machine.set_learning(LearningMode::Full);
    let mut node = Node::new(Machine::Follower(Box::new(machine)), applier, FRONTEND);
    node.lower_in_groups();
    let ingress = Ingress::new(
        &membership(),
        r(me),
        PeerRole::Frontend,
        IngressBudget::default(),
    )
    .expect("a committed voter");
    let mut voter = Voter::new(node, ingress, (CLUSTER, DOMAIN), ballot());
    voter.boot(boot, inc()).expect("boot");
    (voter, handle)
}

/// Two voters over the reference store and a third, `lagging`, whose
/// projection commits are held (task-d86).
struct Held {
    voters: Vec<Voter<StoreWorker<ModelEngine>>>,
    lagging: Voter<Journaled>,
    collector: Collector,
    peers: std::collections::VecDeque<(usize, PeerProvenance, Vec<u8>)>,
    sequence: u64,
    /// Whether `lagging` is cut off: nothing reaches it and nothing it
    /// sends leaves.
    cut: bool,
}

impl Held {
    fn carry(&mut self, from: PeerProvenance, out: Outbound) {
        for (to, frame) in out.peer {
            self.peers
                .push_back((usize::from(to.replica.0[0]), from, frame));
        }
    }

    /// One client request, submitted to every voter not cut off.
    fn submit(&mut self) {
        self.sequence += 1;
        let Submitted::FanOut(fan_out) = self
            .collector
            .submit(MonotonicMillis::ZERO, &admitted(self.sequence, 1))
            .expect("submitted")
        else {
            panic!("not new work")
        };
        let submit = frame(&fan_out.frame);
        for to in 0..2 {
            let out = self.voters[to]
                .on_submission(PeerRole::Frontend, &submit, Origin::Connection(7))
                .expect("driven")
                .expect("admitted");
            self.carry(self.voters[to].provenance(), out);
        }
        if !self.cut {
            let out = self
                .lagging
                .on_submission(PeerRole::Frontend, &submit, Origin::Connection(7))
                .expect("driven")
                .expect("admitted");
            self.carry(self.lagging.provenance(), out);
        }
    }

    /// The peer plane and execution until nothing moves; `lagging`
    /// journals, executes and hands off as coordd's loop does, and its
    /// commits are never run here.
    fn settle(&mut self) {
        loop {
            let mut moved = false;
            while let Some((to, prov, bytes)) = self.peers.pop_front() {
                if self.cut && (to == 2 || prov.from() == r(2)) {
                    continue;
                }
                moved = true;
                let out = if to == 2 {
                    self.lagging.on_peer(prov, bytes)
                } else {
                    self.voters[to].on_peer(prov, bytes)
                }
                .expect("driven");
                let from = if to == 2 {
                    self.lagging.provenance()
                } else {
                    self.voters[to].provenance()
                };
                self.carry(from, out);
            }
            for i in 0..2 {
                let out = self.voters[i].execute().expect("executed");
                moved |= !out.is_empty();
                self.carry(self.voters[i].provenance(), out);
            }
            if !self.cut {
                let executed = self.lagging.node().executed;
                let mut out = self.lagging.flush().expect("journaled");
                out.absorb(self.lagging.finish().expect("handed off"));
                out.absorb(self.lagging.settle().expect("settled"));
                moved |= !out.peer.is_empty()
                    || self.lagging.node().executed > executed
                    || self.lagging.owes_flush();
                self.carry(self.lagging.provenance(), out);
            }
            if !moved {
                break;
            }
        }
    }
}

/// A group whose execution led to more than its results asks for its
/// commit, since what it led to goes out only once that commit is back
/// (task-d86): here the ask for the page after next, which a window's last
/// pulled command leads to as it installs the next window. That window
/// itself waits for no commit (#469 review). The lagging voter's commits
/// are held for an hour and nothing else asks: without the group's ask
/// the rest would wait that long.
#[test]
fn a_group_that_leads_to_the_next_catch_up_window_is_not_held() {
    let (lagging, handle) = held_follower(2);
    let mut w = Held {
        voters: (0..2).map(|me| voter(me, CAPACITY)).collect(),
        lagging,
        collector: Collector::new(CollectorConfig {
            quorum: quorum(),
            max_pending: 1 << 16,
            max_resolved: 16,
            max_undelivered_bytes: usize::MAX,
        }),
        peers: std::collections::VecDeque::new(),
        sequence: 0,
        cut: false,
    };
    w.submit();
    w.settle();
    let through = |w: &Held| w.lagging.node().machine().executed_through().get();
    let start = through(&w);
    assert_eq!(
        start,
        w.voters[0].node().machine().executed_through().get(),
        "the lagging voter executed the first command with the others"
    );
    // Cut off for more than two pages.
    w.cut = true;
    let behind = 2 * MAX_CATCH_UP_COMMANDS as u64 + 5;
    for _ in 0..behind {
        w.submit();
        w.settle();
    }
    let leader = w.voters[0].node().machine().executed_through().get();
    assert_eq!(leader, start + behind);
    assert_eq!(through(&w), start);
    w.cut = false;
    assert_eq!(
        handle.waiting(),
        0,
        "every commit of the lagging voter is held"
    );

    // It asks the leader; the first page fills a window, the second is
    // asked for and taken while the window runs, and the window's last
    // command installs it and leads to the ask for the third, which waits
    // for its group's commit.
    let out = w
        .lagging
        .node_mut()
        .request_catch_up(r(0), &ballot())
        .expect("asked");
    w.carry(w.lagging.provenance(), out);
    w.settle();
    assert_eq!(
        through(&w),
        start + 2 * MAX_CATCH_UP_COMMANDS as u64,
        "two windows executed"
    );
    assert_eq!(
        handle.waiting(),
        1,
        "the group that led to the next ask asked for its commit"
    );
    // The commit comes back, the page is asked for, and the rest is
    // executed.
    while handle.run() {
        w.settle();
    }
    assert_eq!(through(&w), leader);
}

/// A lagging voter two tables behind the others, with one page of what it
/// lacks taken and not yet journaled.
fn a_page_in_hand() -> (Held, coord_storage::ManualHandle<ModelEngine>) {
    let (lagging, handle) = held_follower(2);
    let mut w = Held {
        voters: (0..2).map(|me| voter(me, CAPACITY)).collect(),
        lagging,
        collector: Collector::new(CollectorConfig {
            quorum: quorum(),
            max_pending: 1 << 16,
            max_resolved: 16,
            max_undelivered_bytes: usize::MAX,
        }),
        peers: std::collections::VecDeque::new(),
        sequence: 0,
        cut: false,
    };
    w.submit();
    w.settle();
    w.cut = true;
    for _ in 0..2 * CAPACITY {
        w.submit();
        w.settle();
    }
    w.cut = false;
    let out = w
        .lagging
        .node_mut()
        .request_catch_up(r(0), &ballot())
        .expect("asked");
    w.carry(w.lagging.provenance(), out);
    let (to, from, ask) = w.peers.pop_front().expect("an ask");
    let page = w.voters[to].on_peer(from, ask).expect("driven");
    w.carry(w.voters[to].provenance(), page);
    let (_, from, page) = w.peers.pop_front().expect("a page");
    w.lagging.on_peer(from, page).expect("driven");
    (w, handle)
}

/// The command of a [`Held`] world's request `sequence`.
fn command_at(sequence: u64) -> CommandId {
    CommandId::derive(&retry_key(sequence), &logical(sequence, 1)).expect("derived")
}

/// A campaign of voter `by` at ballot number `number`, as the lagging voter
/// hears it.
fn campaign(w: &mut Held, number: u64, by: u8) -> Ballot {
    let next = Ballot {
        number,
        leader: r(by),
        ..ballot()
    };
    let message = coord_consensus::ProtocolMessage::NewLeader {
        ballot: next,
        executed: w.voters[0].node().machine().executed_through(),
        store: coord_types::ids::StoreInstanceId(r(by).0),
    };
    let from = PeerProvenance::from_local_voter(r(by), inc());
    w.lagging.on_peer(from, message.encode()).expect("driven");
    next
}

/// The Sync of `next`, with `entries`, as the lagging voter hears it.
fn sync_of(w: &mut Held, next: Ballot, entries: Vec<coord_consensus::SyncEntry>) {
    let sync = coord_consensus::ProtocolMessage::Sync(coord_consensus::SyncDecision {
        ballot: next,
        source_ballot: ballot(),
        entries: entries.into_iter().map(|e| (e.command, e)).collect(),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    });
    let from = PeerProvenance::from_local_voter(next.leader, inc());
    w.lagging.on_peer(from, sync.encode()).expect("driven");
}

/// Every commit of the projection comes back, and what was held for one
/// goes out.
fn commit_all(w: &mut Held, handle: &coord_storage::ManualHandle<ModelEngine>) {
    loop {
        w.settle();
        let store = w.lagging.node_mut().applier_mut().store_mut();
        coord_storage::Persistence::request_projection_commit(store);
        w.settle();
        if !handle.run() {
            break;
        }
    }
}

/// The batches an execution leads to go to the store in the order the
/// machine made them, not with what is held for the group's commit (#469
/// review). A follower whose table is full keeps a relayed payload, and
/// adopts its proposal in the execution that makes room. Held for the
/// commit, that row at ACCEPT was journaled behind the marker of a newer
/// ballot's Sync that leaves the command out, and the next report gave it
/// as an acceptance of that ballot.
#[test]
fn an_adoption_an_execution_leads_to_is_no_acceptance_of_a_later_ballot() {
    use coord_consensus::Phase;
    let (mut w, handle) = a_page_in_hand();
    // The leader relays one command more, which has no room there.
    w.voters[0].node_mut().mark_next_relayed();
    w.submit();
    let command = command_at(w.sequence);
    for (to, from, bytes) in core::mem::take(&mut w.peers) {
        if to == 2 && from.from() == r(0) {
            w.lagging.on_peer(from, bytes).expect("driven");
        }
    }
    let kept = |w: &Held| {
        let taken = w.lagging.node().relay_taken_since_start();
        (taken.kept, taken.kept_taken)
    };
    assert_eq!(kept(&w), (1, 0), "the relayed payload was not kept");
    // The page's commands are executed, and the last ones make the room.
    // No commit of the projection runs.
    w.lagging.flush().expect("journaled");
    w.lagging.execute().expect("handed off");
    assert_eq!(kept(&w), (1, 1), "the kept payload was not taken");

    // Voter 1 leads a new ballot, whose selection leaves the command out.
    let next = campaign(&mut w, ballot().number + 1, 1);
    w.lagging.flush().expect("journaled");
    sync_of(&mut w, next, Vec::new());
    w.lagging.flush().expect("journaled");
    commit_all(&mut w, &handle);
    let Machine::Follower(f) = w.lagging.node().machine() else {
        panic!("it follows")
    };
    assert_eq!(f.ballots().synced(), next, "the Sync was not installed");
    assert_eq!(
        f.executed_through(),
        w.voters[0].node().machine().executed_through(),
        "nobody decided the command"
    );
    let report = f.report(Ballot {
        number: next.number + 1,
        ..next
    });
    let mut entries = report.entries.iter();
    let phase = entries.find(|e| e.command == command).map(|e| e.phase);
    assert!(
        phase < Some(Phase::Accept),
        "an acceptance of the old ballot is reported as the new one's: {phase:?}"
    );
}

/// The same for a Sync held behind an execution (task-d147), whose marker
/// that execution leads to. The marker's batch has the promise row as it
/// stood when the marker was made. Held for the group's commit, it was
/// journaled behind the row of a newer promise, already sent, and put the
/// older one back: restarted, the voter could vote in the ballot it had
/// promised away.
#[test]
fn a_sync_an_execution_installs_takes_back_no_later_promise() {
    use coord_consensus::{Phase, SyncEntry};
    let (mut w, handle) = a_page_in_hand();
    // Voter 1's Sync has a command decided after the page's last, which it
    // leaves out: it is held until the lagging voter has executed that.
    let last = command_at(w.sequence);
    let first = campaign(&mut w, ballot().number + 1, 1);
    let entry = SyncEntry {
        command: command_at(w.sequence + 1),
        phase: Phase::Commit,
        deps: vec![last],
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 1,
        admission: Some(Digest32([9; 32])),
    };
    sync_of(&mut w, first, vec![entry]);
    let held = |w: &Held| {
        let Machine::Follower(f) = w.lagging.node().machine() else {
            panic!("it follows")
        };
        f.sync_execution_wait()
    };
    assert_eq!(held(&w), Some((first, last)), "the Sync is not held");
    w.lagging.execute().expect("handed off");
    assert_eq!(held(&w), None, "the Sync still waits");

    // Voter 0 campaigns at a higher ballot, and the promise is journaled.
    let second = campaign(&mut w, first.number + 1, 0);
    w.lagging.flush().expect("journaled");
    commit_all(&mut w, &handle);
    let view = w.lagging.node().applier().read_view().expect("a view");
    let row = coord_storage::protocol::read_promise(view.view(), ballot().epoch)
        .expect("read")
        .expect("a promise row");
    assert_eq!(row.synced, first, "the Sync's marker was not written");
    assert_eq!(row.promised, second, "a promise was taken back");
}

/// Voter `i` as the wiped-voter schedule runs it: release at execution
/// on, task-d121's rule (`DecidedNothing`) where `rule` says, so its
/// campaigns select with it, and the peer store check kept where `check`
/// says.
fn ruled_voter(voter: &mut Voter<StoreWorker<ModelEngine>>, i: u8, check: bool, rule: bool) {
    let node = voter.node_mut();
    if check {
        node.keep_peer_stores(coord_daemon::peer_store::PeerStores::new(
            inc(),
            BootId([i + 1; 16]),
        ));
    }
    node.set_release_at_execution(true);
    node.set_decided_nothing(rule);
}

/// The plan's wiped voter that campaigns (task-d121, C5b; the C4
/// precondition under the store identity's limits), at three voters:
/// `f2` is r0, `f1` r1, and `L` r2.
///
/// 1. `f1` leads `b1` with `L`, `f2` down. With `L` down too, it
///    proposes `D`, and `X` on `D`'s key, so `X` names `D`. Neither is
///    decided: an adoption at `L` would have decided both with `f1`'s
///    own acceptance.
/// 2. `L` campaigns at `b2`. `f2` comes up hearing only `L`'s `NewLeader`
///    and Sync, with no catch-up. `f2`'s promise is lost, so `L` counts
///    `f1`'s, and `f2` records `f1`'s store from the Sync that counted
///    it.
/// 3. `f2` holds `D` and `X` from the Sync, `X` naming `D`, without
///    either payload. `L` and `f1` decide and execute both; `f2` hears
///    none of it.
/// 4. `f1` is wiped and comes back on an empty store under its identity.
///    `L` is lost. `f2` hears everyone again and takes `X`'s submission,
///    so it holds `X`'s payload, and still not `D`'s, which only `L` and
///    the wiped `f1` held.
/// 5. `f1` campaigns with `f2`, as often as it is refused, and its wait
///    for the holders of `D`'s payload ends at its bound.
///
/// `f2`'s report holds `D` with no payload anywhere, and `X`, which needs
/// `D`. Without the rule the selection waits for `D`'s payload, and with
/// it decides `D` as nothing: the write `L` executed and answered is
/// lost. That is plan step 5, and the store check is what stops it.
///
/// `f2` holds `D`'s record, from the Sync, not `X` alone. A schedule where
/// `f2` names `D` from `X` without holding `D` isn't reachable here: a
/// follower adopts a leader's proposals in its order, so a proposal of
/// `X` waits behind the `D` it never heard, and a Sync from after `D`
/// executed leaves `f2` behind (task-d119's cut), so the campaign stops
/// as `BehindVoters` with the check on or off.
///
/// Returns the cluster, `D` and `X`.
fn wiped_voter_campaigns(check: bool, rule: bool) -> (Cluster, CommandId, CommandId) {
    let mut cluster = Cluster::new();
    for (i, voter) in cluster.voters.iter_mut().enumerate() {
        ruled_voter(voter, i as u8, check, rule);
    }
    // 1. f1 leads b1 with L, f2 down, and proposes D and X with L down
    // too.
    cluster.down = vec![0];
    let (_, out) = cluster.voters[1]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    cluster.carry(1, out);
    cluster.settle();
    assert!(cluster.voters[1].leads(), "f1 did not lead b1");
    cluster.down = vec![0, 2];
    let (d, _) = cluster.submit_put(b"kD", &[1]);
    cluster.settle();
    let (x, x_submit) = cluster.submit_put(b"kD", &[1]);
    cluster.settle();
    let rec = record_of(&cluster.voters[1], &x).expect("f1 holds X");
    assert!(rec.deps.contains(&d), "f1's X names D: {rec:?}");
    assert!(
        rec.phase < coord_consensus::Phase::Commit,
        "f1 decided X: {rec:?}"
    );
    // 2. L campaigns at b2. f2 hears only its NewLeader and Sync, with
    // no catch-up, and its promise is lost.
    cluster.down.clear();
    cluster.syncs_only = Some(0);
    cluster.cut = Some((0, 0));
    cluster.mute = Some((0, 2));
    let (_, out) = cluster.voters[2]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    cluster.carry(2, out);
    cluster.settle();
    cluster.mute = None;
    assert!(cluster.voters[2].leads(), "L did not lead b2");
    if check {
        let gated = coord_storage::Persistence::reader(cluster.voters[0].node().applier().store())
            .snapshot()
            .expect("a view");
        assert_eq!(
            coord_checkpoint::peer_store::read_peer_store(gated.view(), &r(1), inc())
                .expect("the row reads")
                .map(|row| row.store),
            Some(coord_types::ids::StoreInstanceId(r(1).0)),
            "f2's row for f1"
        );
    }
    // 3. f2 holds D and X from the Sync, X naming D, with neither
    // payload; L and f1 decide and execute both.
    let coord_daemon::node::Machine::Follower(f2) = cluster.voters[0].node().machine() else {
        panic!("f2 leads")
    };
    let synced = f2.synced_selection().expect("f2 installed L's Sync");
    assert_eq!(synced.ballot.leader, r(2), "L's Sync");
    let entry = |c: &CommandId| synced.entries.get(c).map(|e| (e.phase, e.deps.clone()));
    assert_eq!(
        entry(&d),
        Some((coord_consensus::Phase::Accept, Vec::new())),
        "f2's D"
    );
    assert_eq!(
        entry(&x),
        Some((coord_consensus::Phase::Accept, vec![d])),
        "f2's X"
    );
    assert_eq!(
        cluster.voters[0].missing_payloads(),
        2,
        "f2 lacks both payloads"
    );
    for _ in 0..2 {
        cluster.tick();
    }
    for i in [1, 2] {
        let executed = cluster.executed_rows(i);
        for (name, c) in [("D", d), ("X", x)] {
            assert!(
                executed.iter().any(|(_, e, _)| *e == c),
                "voter {i} executed {name}"
            );
        }
    }
    assert!(
        cluster.executed_rows(0).is_empty(),
        "f2 executed nothing yet"
    );
    // 4. f1 is wiped, and comes back on an empty store under its
    // identity; L is lost; f2 hears everyone and takes X's submission.
    cluster.voters[1] = voter_on(1, CAPACITY, coord_types::ids::StoreInstanceId([0xee; 16]));
    ruled_voter(&mut cluster.voters[1], 1, check, rule);
    cluster.down = vec![2];
    cluster.syncs_only = None;
    let out = cluster.voters[0]
        .on_submission(PeerRole::Frontend, &x_submit, Origin::Connection(7))
        .expect("driven")
        .expect("admitted");
    cluster.carry(0, out);
    cluster.settle();
    assert_eq!(
        cluster.voters[0].missing_payloads(),
        1,
        "f2 lacks D's payload alone"
    );
    // 5. f1 campaigns with f2, as often as it is refused; its wait for the
    // holders of D's payload ends at the bound.
    for _ in 0..6 {
        if cluster.voters[1].leads() {
            break;
        }
        if let Some((_, out)) = cluster.voters[1].campaign().expect("stepped") {
            cluster.carry(1, out);
        }
        cluster.settle();
        if cluster.voters[1].node().machine().report_wait().is_some() {
            let out = cluster.voters[1].end_report_wait().expect("ended");
            cluster.carry(1, out);
            cluster.settle();
        }
    }
    (cluster, d, x)
}

/// Whether voter `i` holds `command` as nothing: its record, or its
/// executed row under the canonical refusal's digest.
fn holds_as_nothing(cluster: &Cluster, i: usize, command: &CommandId) -> bool {
    record_of(&cluster.voters[i], command).is_some_and(|rec| rec.is_nothing())
        || cluster.executed_rows(i).iter().any(|(_, c, digest)| {
            c == command && *digest == coord_storage::retry::decided_nothing_digest()
        })
}

/// With the check on, `f2` refuses the wiped candidate a promise, so no
/// selection from `{f1, f2}` binds: `D`, which `L` executed, is not
/// decided as nothing. Once `L` is back, `f2` executes `D` with `L`'s
/// result, then `X`.
///
/// **Control:** [`without_the_check_a_wiped_voter_decides_a_decided_command_as_nothing`],
/// the same schedule with no voter keeping the check.
#[test]
fn a_wiped_voter_that_campaigns_does_not_decide_a_decided_command_as_nothing() {
    let (mut cluster, d, x) = wiped_voter_campaigns(true, true);
    assert!(!cluster.voters[1].leads(), "the wiped voter led");
    let counts = cluster.voters[0].node().peer_stores().expect("kept").counts;
    assert!(counts.refused_candidates >= 1, "{counts:?}");
    for i in [0, 1] {
        assert!(
            !holds_as_nothing(&cluster, i, &d),
            "voter {i} decided D as nothing"
        );
    }
    // L comes back, and D stays its own.
    cluster.down.clear();
    for _ in 0..3 {
        cluster.tick();
    }
    let at_l = cluster.executed_rows(2);
    let at_f2 = cluster.executed_rows(0);
    for (name, c) in [("D", d), ("X", x)] {
        let digest = |rows: &[(u64, CommandId, Digest32)]| {
            rows.iter()
                .find(|(_, e, _)| *e == c)
                .map(|(_, _, digest)| *digest)
        };
        assert!(digest(&at_l).is_some(), "L executed {name}");
        assert_eq!(digest(&at_f2), digest(&at_l), "f2 executes {name} as L did");
    }
}

/// The control: with no voter keeping the check, `f2` promises the wiped
/// candidate, whose selection from `{f1, f2}` decides `D` as nothing once
/// its wait for `D`'s payload ends, and leads. `X` executes on top of it.
/// `D`, which `L` executed and answered, is lost.
///
/// Each survivor's durable rows show it, not a live marker alone (Astra on
/// #340): `D` executed as the canonical refusal, at a position below
/// `X`'s.
#[test]
fn without_the_check_a_wiped_voter_decides_a_decided_command_as_nothing() {
    let (mut cluster, d, x) = wiped_voter_campaigns(false, true);
    assert!(cluster.voters[1].leads(), "the wiped voter did not lead");
    for _ in 0..2 {
        cluster.tick();
    }
    for i in [0, 1] {
        let rows = cluster.executed_rows(i);
        let row = |c: CommandId| {
            rows.iter()
                .find(|(_, e, _)| *e == c)
                .map(|(position, _, digest)| (*position, *digest))
        };
        let (at_d, d_digest) = row(d).unwrap_or_else(|| panic!("voter {i} executed D: {rows:?}"));
        let (at_x, _) = row(x).unwrap_or_else(|| panic!("voter {i} executed X: {rows:?}"));
        assert_eq!(
            d_digest,
            coord_storage::retry::decided_nothing_digest(),
            "voter {i} executed D as nothing"
        );
        assert!(
            at_d < at_x,
            "voter {i} executed X ({at_x}) on top of D ({at_d})"
        );
    }
    assert!(
        !holds_as_nothing(&cluster, 2, &d),
        "L executed D with its payload"
    );
}

/// The rule is what loses the write: with the check off and the rule off,
/// the wiped candidate's selection waits for `D`'s payload, which nobody
/// it can reach holds, and doesn't lead. Nothing decides `D` as nothing.
///
/// It waits on `D`'s payload, not short of a quorum (Astra on #340). The
/// campaign holds both complete reports, `f2`'s with `D` accepted and
/// neither with `D`'s payload, and selecting from them fails as
/// `HalfInitialized` on `D`, named by `f2`. Without the rule, a campaign
/// that fails so with a voter unheard from waits for that voter's report
/// (`Campaign::try_select`), here `L`'s, which nobody delivers.
#[test]
fn without_the_check_or_the_rule_a_wiped_voter_waits_for_the_payload() {
    let (cluster, d, _) = wiped_voter_campaigns(false, false);
    assert!(!cluster.voters[1].leads(), "the wiped voter led");
    let coord_daemon::Machine::Follower(m) = cluster.voters[1].node().machine() else {
        panic!("the wiped voter leads")
    };
    let campaign = m
        .campaign_state()
        .expect("the wiped voter's campaign waits");
    assert!(campaign.decision().is_none(), "the wiped voter selected");
    assert_eq!(campaign.unpromised(), vec![r(2)], "it waits for L alone");
    let reports = campaign.reports();
    let mut from: Vec<ReplicaId> = reports.iter().map(|r| r.replica).collect();
    from.sort();
    assert_eq!(from, vec![r(0), r(1)], "both reports are complete");
    let of_d = |replica: ReplicaId| {
        reports
            .iter()
            .find(|r| r.replica == replica)
            .and_then(|r| r.entries.iter().find(|e| e.command == d))
    };
    let at_f2 = of_d(r(0)).expect("f2 reports D");
    assert!(
        at_f2.phase >= coord_consensus::Phase::Accept && !at_f2.payload_present,
        "f2 accepted D without its payload: {at_f2:?}"
    );
    assert!(of_d(r(1)).is_none(), "the wiped voter reports D");
    assert!(
        matches!(
            coord_consensus::recovery::select(campaign.config(), &reports),
            Err(coord_consensus::RecoveryError::HalfInitialized { replica, command })
                if replica == r(0) && command == d
        ),
        "selecting from the two reports fails on D's payload"
    );
    for i in [0, 1] {
        assert!(
            !holds_as_nothing(&cluster, i, &d),
            "voter {i} decided D as nothing"
        );
    }
}

/// The check's limit (task-d121, C4): it covers a candidate whose store
/// reached a voter the campaign needs. Here `L` counts `f2`'s promise,
/// not `f1`'s, so `f2` has no row for `f1`. With the check on, it promises
/// the wiped candidate as before, and the candidate leads from
/// `{f1, f2}`. Closing this needs more than a check on what a voter
/// receives (the plan's C4 precondition).
///
/// This tests the check alone. In the lost-write schedule above, `D` is in
/// `f2`'s Sync only because `L` counted `f1`'s report, and a Sync that
/// counted it gives `f2` the row.
#[test]
fn with_no_row_for_it_a_wiped_candidate_is_promised() {
    let mut cluster = Cluster::new();
    for (i, voter) in cluster.voters.iter_mut().enumerate() {
        ruled_voter(voter, i as u8, true, true);
    }
    // L campaigns, and f1's promise is lost, so L counts f2's.
    cluster.mute = Some((1, 2));
    let (_, out) = cluster.voters[2]
        .campaign()
        .expect("stepped")
        .expect("a follower campaigns");
    cluster.carry(2, out);
    cluster.settle();
    cluster.mute = None;
    assert!(cluster.voters[2].leads(), "L did not lead");
    let gated = coord_storage::Persistence::reader(cluster.voters[0].node().applier().store())
        .snapshot()
        .expect("a view");
    assert_eq!(
        coord_checkpoint::peer_store::read_peer_store(gated.view(), &r(1), inc())
            .expect("the row reads"),
        None,
        "f2 has no row for f1"
    );
    // f1 is wiped, L is lost, and f1 campaigns with f2.
    cluster.voters[1] = voter_on(1, CAPACITY, coord_types::ids::StoreInstanceId([0xee; 16]));
    ruled_voter(&mut cluster.voters[1], 1, true, true);
    cluster.down = vec![2];
    for _ in 0..6 {
        if cluster.voters[1].leads() {
            break;
        }
        if let Some((_, out)) = cluster.voters[1].campaign().expect("stepped") {
            cluster.carry(1, out);
        }
        cluster.settle();
    }
    assert!(cluster.voters[1].leads(), "the wiped voter did not lead");
    let counts = cluster.voters[0].node().peer_stores().expect("kept").counts;
    assert_eq!(counts.refused_candidates, 0, "{counts:?}");
}

/// Voter `voter`'s record of `command`, in either role.
fn record_of(
    voter: &Voter<StoreWorker<ModelEngine>>,
    command: &CommandId,
) -> Option<coord_consensus::CommandRecord> {
    voter.node().machine().table()?.record(command).cloned()
}
