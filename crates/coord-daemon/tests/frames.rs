//! A domain in frame ballots (TIP-0003 phase F3), as `coordd` runs its voters:
//! the real node over journal-first stores, with time and links under the test.

use std::collections::{BTreeMap, VecDeque};

use coord_checkpoint::{CheckpointOrigin, LogEnd, SharedCheckpointV1};
use coord_collector::wire::{
    ReadV1, SubmitV1, decode_evidence, decode_read_answer, decode_release, read_frame, submit_frame,
};
use coord_collector::{KIND_EVIDENCE, KIND_RELEASE, MonotonicMillis, ReadOutcomeV1, ReadRefusal};
use coord_consensus::frames::machine::Limits;
use coord_consensus::frames::replica::{Replica, ReplicaConfig, start_of};
use coord_consensus::frames::rows::{EntriesRowV1, LogRowV1};
use coord_consensus::frames::wire::{FrameMessage, LogEntry, Place};
use coord_consensus::handoff::Transition;
use coord_consensus::{
    BallotConfiguration, ConfigurationIdentity, FollowerConfig, Leader, LeaderConfig, LearningMode,
    ProtocolMessage, ReplicaRole,
};
use coord_core::effect::{BootId, PeerId};
use coord_core::event::PeerProvenance;
use coord_core::outbox::BarrierAllocator;
use coord_daemon::frame_voter::{self, Restored};
use coord_daemon::mailbox::{Ingress, IngressBudget};
use coord_daemon::node::{FrameRules, Machine, Node, Outbound};
use coord_daemon::peer_store::PeerStores;
use coord_daemon::reads::ROUND_SPACING_MILLIS;
use coord_daemon::settle::RecordReads;
use coord_daemon::voter::{Origin, Voter};
use coord_journal_api::stream::ShardId;
use coord_membership::genesis::{GenesisManifest, VoterSeed};
use coord_membership::membership::Membership;
use coord_state::policy::{Action as PolicyAction, KeyInterval, PolicyRule};
use coord_storage::journaled::{JournalLimits, JournaledStore, Submission, TransitionKind};
use coord_storage::policy::{bootstrap_session, rule_update};
use coord_storage::protocol::{FrameLogRows, executed_between, read_frame_log, recover_follower};
use coord_storage::views::ViewBudget;
use coord_storage::{Applier, JournaledDomain, Persistence};
use coord_store_testkit::journal::{AppendScript, ModelJournal};
use coord_store_testkit::model::ModelEngine;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, NamespaceId, PolicyRuleId,
    PrincipalId, ReplicaId, ReplicaIncarnation, RequestSequence, SessionId, StoreInstanceId,
};
use coord_types::logical_v1::{CanonicalOperation, KeyRange, LogicalRequest, PutOp, RangeOp};
use coord_types::wire_v1::{Frame, FrameReader, MessageV1, PeerRole, RequestV1};
use coord_types::{CommandId, RetryKey};

const NS: NamespaceId = NamespaceId([5; 16]);
const SESSION: SessionId = SessionId([3; 16]);
const ALICE: PrincipalId = PrincipalId([0xa; 16]);
const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);
const ORIGIN: CheckpointOrigin = CheckpointOrigin {
    cluster: CLUSTER,
    domain: DOMAIN,
};
const FRONTEND: PeerId = PeerId {
    replica: ReplicaId([0xf0; 16]),
    incarnation: ReplicaIncarnation::ZERO,
};

type Journaled = JournaledDomain<ModelJournal, ModelEngine>;

thread_local! {
    /// The configuration that the test's voters are of.
    static EPOCH: std::cell::Cell<u64> = const { std::cell::Cell::new(1) };
}

/// Voter `i` of the configuration. Each has voters of its own.
fn r(i: u8) -> ReplicaId {
    let mut id = [i; 16];
    id[15] = i ^ (EPOCH.get() as u8 - 1);
    ReplicaId(id)
}

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(EPOCH.get()).unwrap()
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
        epoch: epoch().get(),
        voters: (0u8..3)
            .map(|n| VoterSeed {
                node: hex(&r(n).0),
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
        store: StoreInstanceId(r(me).0),
        role: ReplicaRole::Voter,
    }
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

/// A bootstrapped journal-first store, `coordd`'s serving profile.
fn journaled_applier(boot: BootId, me: ReplicaId) -> Applier<Journaled> {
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
    let stamp = Ballot {
        epoch: base.configuration,
        number: 0,
        leader: r(0),
    };
    store
        .submit(Submission {
            domain: DOMAIN,
            ballot: stamp,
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
    let domain = JournaledDomain::new(store, DOMAIN, stamp).expect("attached");
    Applier::new(domain, alloc).unwrap()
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

/// Commands from these on are of 64 KiB, and of 1 MiB.
const LARGE: u64 = 10_000;
const LARGEST: u64 = 20_000;

fn put(sequence: u64) -> LogicalRequest {
    let mut value = format!("v{sequence}").into_bytes();
    value.resize(
        match sequence {
            ..LARGE => value.len(),
            LARGE..LARGEST => 64 * 1024,
            LARGEST.. => 1024 * 1024 - 1024,
        },
        0,
    );
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::Put(PutOp {
            key: b"k".to_vec(),
            value,
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();
    logical
}

fn command(sequence: u64) -> CommandId {
    CommandId::derive(&retry_key(sequence), &put(sequence)).unwrap()
}

fn frame(bytes: &[u8]) -> Frame {
    let mut reader = FrameReader::new();
    reader.push(bytes).expect("bounded");
    reader.next_frame().expect("well formed").expect("complete")
}

/// One `Submit` frame, as a collector puts it on the wire, for every voter or
/// for the leader alone.
fn submission(sequence: u64, relayed: bool) -> Frame {
    let bytes = submit_frame(&SubmitV1 {
        receipt: coord_core::AdmissionFacts {
            attested: coord_core::AttestedAdmission {
                cluster: CLUSTER,
                domain: DOMAIN,
                session: SESSION,
                rule_generation: 1,
                scope_ceiling: u32::MAX,
                receipt_id: Digest32([7; 32]),
                admitted_at_ticks: 0,
            },
            establishing: None,
        },
        request: RequestV1::new(retry_key(sequence), &put(sequence), 0, 0).unwrap(),
    });
    let mut frame = frame(&bytes.expect("submit frame"));
    if relayed {
        frame.version = coord_collector::VERSION_RELAYED;
    }
    frame
}

/// The service's own command that ends the configuration.
fn end_frame(end: Transition, ack_through: u64) -> Vec<u8> {
    let Transition { from, to, subject } = end;
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::EndConfiguration { from, to, subject },
    );
    logical.canonicalize();
    let key = RetryKey {
        session_id: SessionId([0; 16]),
        client_instance_id: ClientInstanceId([0; 16]),
        ..retry_key(to.get())
    };
    let request = RequestV1::new(key, &logical, 0, ack_through).unwrap();
    MessageV1::Request(request).encode().unwrap()
}

/// The change from this configuration to a later one.
fn to_epoch(to: u64) -> Transition {
    Transition {
        from: epoch(),
        to: ConfigurationEpoch::new(to).unwrap(),
        subject: Digest32([0x5b; 32]),
    }
}

/// A current read of the one key.
fn read(sequence: u64, ballot: Ballot) -> Frame {
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::Range(RangeOp {
            range: KeyRange {
                key: b"k".to_vec(),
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
    frame(&read_frame(&ReadV1 { ballot, request }).expect("a read frame"))
}

/// The domain's common state in a voter's store.
fn exported(donor: &Applier<Journaled>) -> coord_checkpoint::SharedCheckpointV1 {
    let gated = donor.read_view().unwrap();
    let limits = coord_checkpoint::ExportLimits::default();
    coord_checkpoint::export_shared(gated.view(), ORIGIN, &limits).unwrap()
}

/// The engine of a voter that starts from the state of another one.
fn installed_engine(me: ReplicaId, artifact: &SharedCheckpointV1) -> ModelEngine {
    use coord_checkpoint::install::{ChunkSet, InstallLimits, InstallRequirements, install_shared};
    use coord_store_api::engine::{LocalEngine as _, WriteTxn as _};
    use coord_store_api::registry::{Collection, meta_fields};
    let mut chunks = ChunkSet::for_manifest(&artifact.manifest).unwrap();
    for chunk in &artifact.chunks {
        let bytes = chunk.encode().unwrap();
        chunks.accept(&artifact.manifest, bytes).unwrap();
    }
    let mut engine = ModelEngine::new();
    let mut tx = engine.begin_write().unwrap();
    for (key, value) in [
        (meta_fields::CLUSTER_ID, &CLUSTER.as_bytes()[..]),
        (meta_fields::DOMAIN_ID, DOMAIN.as_bytes()),
        (meta_fields::REPLICA_ID, me.as_bytes()),
        (meta_fields::INCARNATION, &inc().get().to_be_bytes()),
    ] {
        tx.put(Collection::MetaV1.id(), key, value).unwrap();
    }
    tx.commit_durable().unwrap();
    let required = InstallRequirements {
        cluster: CLUSTER,
        domain: DOMAIN,
        minimum_configuration: artifact.manifest.configuration,
    };
    let limits = InstallLimits::default();
    let installed = install_shared(&mut engine, &artifact.manifest, chunks, &required, &limits);
    installed.expect("installed");
    engine
}

/// The store of a voter that has this engine, and no journal yet.
fn applier_over(boot: BootId, me: ReplicaId, engine: ModelEngine) -> Applier<Journaled> {
    let journal = ModelJournal::new();
    let limits = JournalLimits::default();
    let mut store = JournaledStore::open(journal, CLUSTER, me, inc(), boot, limits).unwrap();
    let shard = ShardId::new(0).unwrap();
    store.attach(DOMAIN, shard, engine).unwrap();
    let domain = JournaledDomain::new(store, DOMAIN, ballot()).expect("attached");
    Applier::new(domain, BarrierAllocator::new(inc(), boot)).unwrap()
}

/// The store of a voter that starts from the state of another one, and has no journal or
/// protocol rows of its own.
fn installed_applier(
    boot: BootId,
    me: ReplicaId,
    donor: &Applier<Journaled>,
) -> Applier<Journaled> {
    applier_over(boot, me, installed_engine(me, &exported(donor)))
}

/// The rows of the store's frame log, if it has one.
fn frame_log(applier: &Applier<Journaled>) -> Option<FrameLogRows> {
    let gated = applier.store().reader().snapshot().expect("a snapshot");
    read_frame_log(gated.view(), epoch(), ViewBudget::default()).expect("the log's rows")
}

fn replica_config(me: u8, start: coord_types::ids::ExecutionPosition) -> ReplicaConfig {
    ReplicaConfig {
        identity: identity(me),
        frontend: FRONTEND,
        capacity: 256,
        start,
        // So that what most tests execute leaves memory.
        limits: Limits {
            keep: 4,
            ..Limits::default()
        },
    }
}

/// Voter `me` over what its store has: a new one's, or a crashed one's.
fn voter_over(me: u8, boot: BootId, applier: Applier<Journaled>) -> Voter<Journaled> {
    let executed = applier.store().application_base().execution_position;
    let budget = ViewBudget::default();
    let config = replica_config(me, executed);
    let replica = match (
        frame_log(&applier),
        applier.store().recovered(epoch(), budget),
    ) {
        (Some(rows), Ok(recovered)) => {
            let promised = recovered.promise.as_ref().expect("half of a log").promised;
            let at = (promised, executed);
            match frame_voter::restore(config, at, rows, &recovered).expect("its own rows") {
                Restored::ByFrame(replica) => *replica,
                left => panic!("{left:?}"),
            }
        }
        (None, Ok(recovered)) if recovered.promise.is_none() => {
            Replica::new(config, ballot(), true).expect("a voter")
        }
        other => panic!("half of a log: {other:?}"),
    };
    let promised = replica.promised();
    let machine = Machine::Frame(Box::new(replica));
    voter_with(me, boot, applier, machine, promised)
}

/// The same in a domain that began by command: in its per-command ballot, or in the
/// frame ballot that its rows say. `leads` says whether it leads by frame.
fn voter_by_command(
    me: u8,
    boot: BootId,
    applier: Applier<Journaled>,
    leads: bool,
) -> Voter<Journaled> {
    let recovered = applier.store().recovered(epoch(), ViewBudget::default());
    let recovered = recovered.expect("rows");
    let executed = applier.store().application_base().execution_position;
    let promise = recovered.promise.clone();
    let mut left = Vec::new();
    if let Some(rows) = frame_log(&applier) {
        let at = (promise.as_ref().expect("a promise").promised, executed);
        let config = replica_config(me, executed);
        match frame_voter::restore(config, at, rows, &recovered).expect("its own rows") {
            Restored::ByFrame(_) => return voter_over(me, boot, applier),
            Restored::ByCommand(rows) => left = rows,
        }
    }
    let at = |b: Ballot| BallotConfiguration::c2_default(epoch(), b, (0..3).map(r).collect());
    // As `coordd`: a voter that starts with what others executed leads after an election.
    let fresh = promise.is_none() && recovered.records.is_empty() && recovered.history.is_empty();
    let machine = if me == 0 && fresh {
        let config = LeaderConfig {
            identity: identity(me),
            quorum: at(ballot()).unwrap(),
            genesis: ballot(),
            frontend: FRONTEND,
            capacity: 256,
        };
        let mut leader = Leader::new(config, None, executed);
        leader.set_learning(LearningMode::Full);
        Machine::Leader(Box::new(leader))
    } else {
        let config = FollowerConfig {
            identity: identity(me),
            quorum: at(promise.as_ref().map_or(ballot(), |p| p.synced)).unwrap(),
            genesis: ballot(),
            frontend: FRONTEND,
            capacity: 256,
        };
        let mut follower = recover_follower(config, recovered, executed);
        follower.set_learning(LearningMode::Full);
        follower.set_left_rows(left);
        Machine::Follower(Box::new(follower))
    };
    let promised = promise.map_or(ballot(), |p| p.promised);
    let mut voter = voter_with(me, boot, applier, machine, promised);
    let rules = FrameRules {
        takes_part: true,
        leads,
    };
    voter.node_mut().set_frame_rules(rules);
    voter.node_mut().lower_in_groups();
    voter
}

fn voter_with(
    me: u8,
    boot: BootId,
    mut applier: Applier<Journaled>,
    machine: Machine,
    promised: Ballot,
) -> Voter<Journaled> {
    let stores = PeerStores::new(inc(), boot);
    applier.store_mut().follow_ballot(promised);
    let mut node = Node::new(machine, applier, FRONTEND);
    node.keep_peer_stores(stores);
    let ingress = Ingress::new(
        &membership(),
        r(me),
        PeerRole::Frontend,
        IngressBudget::default(),
    )
    .expect("a committed voter");
    let mut voter = Voter::new(node, ingress, (CLUSTER, DOMAIN), promised);
    voter.boot(boot, inc()).expect("boot");
    voter
}

struct Cluster {
    voters: Vec<Voter<Journaled>>,
    peers: VecDeque<(usize, PeerProvenance, Vec<u8>)>,
    boots: u8,
    /// How often each command was released, and its position.
    released: BTreeMap<CommandId, (u64, usize)>,
    refused: Vec<CommandId>,
    reads: Vec<ReadOutcomeV1>,
    /// A voter that nothing reaches.
    down: Option<usize>,
    /// No voter serves what it executed, as one that was restored can't.
    serves_nothing: bool,
    /// The domain began by command, and whether its candidates lead by frame.
    by_command: Option<bool>,
}

impl Cluster {
    fn new() -> Self {
        Self::of(None)
    }

    /// Voters in the first ballot, by command, that go on by frame. Its leader has
    /// not turned that on yet.
    fn new_by_command() -> Self {
        Self::of(Some(true))
    }

    fn of(by_command: Option<bool>) -> Self {
        let voters = (0..3u8).map(|me| {
            let boot = BootId([me + 1; 16]);
            let applier = journaled_applier(boot, r(me));
            match by_command {
                Some(leads) => voter_by_command(me, boot, applier, leads && me != 0),
                None => voter_over(me, boot, applier),
            }
        });
        let mut cluster = Cluster {
            voters: voters.collect(),
            peers: VecDeque::new(),
            boots: 3,
            released: BTreeMap::new(),
            refused: Vec::new(),
            reads: Vec::new(),
            down: None,
            serves_nothing: false,
            by_command,
        };
        cluster.settle();
        cluster
    }

    /// The voters of the next configuration, which each start from the state of the last
    /// one, by command.
    fn over(engines: Vec<ModelEngine>) -> Self {
        let mut cluster = Self::new_by_command();
        for (me, engine) in (0u8..).zip(engines) {
            cluster.boots += 1;
            let boot = BootId([cluster.boots; 16]);
            let applier = applier_over(boot, r(me), engine);
            cluster.voters[usize::from(me)] = voter_by_command(me, boot, applier, me != 0);
        }
        cluster
    }

    /// Voter `i` is asked to end its configuration for `end`.
    fn end(&mut self, i: usize, end: Transition) {
        let out = self.voters[i].propose_service(&end_frame(end, 0));
        self.carry(i, out.expect("driven"));
    }

    /// Whether the voter's log has its configuration's end, decided or not.
    fn is_ended(&self, i: usize) -> bool {
        let machine = self.voters[i].node().machine();
        matches!(machine, Machine::Frame(replica) if replica.is_ended())
    }

    /// What the voter's store says of its configuration's end.
    fn log_end(&self, i: usize) -> Option<LogEnd> {
        let gated = self.voters[i].node().applier().read_view().unwrap();
        LogEnd::read(gated.view(), epoch()).expect("its log")
    }

    fn carry(&mut self, from: usize, out: Outbound) {
        for bytes in &out.frontend {
            let frame = frame(bytes);
            match frame.kind {
                KIND_RELEASE => {
                    let result = decode_release(&frame).unwrap();
                    let position = result.established().position().get();
                    let entry = self
                        .released
                        .entry(result.established().command())
                        .or_insert((position, 0));
                    assert_eq!(entry.0, position, "one position for a command");
                    entry.1 += 1;
                }
                KIND_EVIDENCE => match decode_evidence(&frame).unwrap() {
                    ProtocolMessage::Refused { command, .. } => self.refused.push(command),
                    _ if self.by_command.is_some() => {}
                    other => panic!("a vote for the collector: {other:?}"),
                },
                other => panic!("{other}"),
            }
        }
        for (_, bytes) in &out.reads {
            let answer = decode_read_answer(&frame(bytes)).expect("a read answer");
            self.reads.push(answer.outcome);
        }
        if let Machine::Frame(replica) = self.voters[from].node().machine() {
            assert_eq!(replica.quorum().ballot(), replica.machine().label());
        }
        let provenance = self.voters[from].provenance();
        for (to, frame) in out.peer {
            let to = usize::from(to.replica.0[0]);
            let page = |m| matches!(m, ProtocolMessage::CatchUpPage { .. });
            if self.serves_nothing && ProtocolMessage::decode(&frame).is_ok_and(page) {
                continue;
            }
            self.peers.push_back((to, provenance, frame));
        }
    }

    /// The collector sends `sequence` to these voters.
    fn submit(&mut self, sequence: u64, to: &[usize], relayed: bool) {
        for &i in to {
            let frame = submission(sequence, relayed);
            let out = self.voters[i]
                .on_submission(PeerRole::Frontend, &frame, Origin::Connection(7))
                .expect("driven")
                .expect("admitted");
            self.carry(i, out);
        }
    }

    /// The voter's flush, as `coordd`'s loop does it.
    fn flush(&mut self, i: usize) {
        while self.voters[i].owes_flush() {
            let out = self.voters[i].flush().expect("flushed");
            self.carry(i, out);
            let out = self.voters[i].finish().expect("finished");
            self.carry(i, out);
            let out = self.voters[i].follow_machine().expect("followed");
            self.carry(i, out);
        }
    }

    fn deliver(&mut self) -> bool {
        let Some((to, provenance, bytes)) = self.peers.pop_front() else {
            return false;
        };
        if self.down != Some(to) && self.down != Some(usize::from(provenance.from().0[0])) {
            let out = self.voters[to].on_peer(provenance, bytes).expect("driven");
            self.carry(to, out);
        }
        true
    }

    fn settle(&mut self) {
        loop {
            for i in 0..3 {
                self.flush(i);
            }
            if !self.deliver() {
                return;
            }
        }
    }

    /// What seems lost is said again, until all is quiet.
    fn repair(&mut self) {
        for _ in 0..12 {
            self.says_again();
            self.settle();
        }
    }

    fn says_again(&mut self) {
        for i in 0..3 {
            let out = self.voters[i].resend_proposals().expect("resent");
            self.carry(i, out);
            if self.by_command.is_some() {
                let out = self.voters[i].request_report_pages().expect("asked");
                self.carry(i, out);
                let out = self.voters[i].follow_machine().expect("followed");
                self.carry(i, out);
            }
        }
    }

    fn campaign(&mut self, i: usize) {
        if let Some((_, out)) = self.voters[i].campaign().expect("driven") {
            self.carry(i, out);
        }
    }

    /// The voter stops where it is, and starts from its store.
    fn restart(&mut self, i: usize) {
        self.boots += 1;
        let boot = BootId([self.boots; 16]);
        let me = i as u8;
        let applier = Cluster::store_after(self.voters.remove(i), me, boot);
        let next = match self.by_command {
            Some(leads) => voter_by_command(me, boot, applier, leads),
            None => voter_over(me, boot, applier),
        };
        self.voters.insert(i, next);
    }

    fn store_after(voter: Voter<Journaled>, me: u8, boot: BootId) -> Applier<Journaled> {
        let store = voter.into_node().into_applier().into_store().into_store();
        let (journal, mut engines) = store.into_parts();
        let (_, engine) = engines.pop().expect("one domain");
        let limits = JournalLimits::default();
        let mut store = JournaledStore::open(journal, CLUSTER, r(me), inc(), boot, limits).unwrap();
        store
            .attach(DOMAIN, ShardId::new(0).unwrap(), engine)
            .unwrap();
        let domain = JournaledDomain::new(store, DOMAIN, ballot()).expect("attached");
        Applier::new(domain, BarrierAllocator::new(inc(), boot)).unwrap()
    }

    /// The commands that the voter's store has as executed, in order.
    fn executed(&self, i: usize) -> Vec<CommandId> {
        let gated = self.voters[i].node().applier().read_view().unwrap();
        let through = self.voters[i].node().machine().executed_through();
        let start = coord_types::ids::ExecutionPosition::ZERO;
        let rows = executed_between(
            gated.view(),
            start,
            through,
            usize::MAX,
            ViewBudget::default(),
        );
        let rows = rows.expect("executed rows").into_iter();
        rows.map(|(_, row)| row.command).collect()
    }

    /// Voters that executed the same commands have the same state root, whether they
    /// learned each by command or by frame, and whichever rows they still have it in.
    #[track_caller]
    fn same_state(&self) {
        let limits = coord_checkpoint::ExportLimits::default();
        let mut roots = BTreeMap::new();
        for (i, voter) in self.voters.iter().enumerate() {
            let gated = voter.node().applier().read_view().unwrap();
            let state = coord_checkpoint::state_root(gated.view(), ORIGIN, &limits, None);
            let state = state.expect("a state root");
            let through = voter.node().machine().executed_through();
            assert_eq!(state.boundary.execution_position, through, "voter {i}");
            let known = roots.entry(through).or_insert(state);
            assert_eq!(*known, state, "voter {i}");
        }
    }

    /// A collector that heard nothing of `sequence` settles it from the record of
    /// voter `i`, its own node, as `coordd`'s does once it asked twice.
    fn settle_from_record(&mut self, i: usize, sequence: u64) {
        let asked = [(command(sequence), retry_key(sequence))];
        let applier = self.voters[i].node().applier();
        for (command, record) in RecordReads::default().read(applier, asked).records {
            let position = record.position.get();
            let entry = self.released.entry(command).or_insert((position, 0));
            assert_eq!(entry.0, position, "one position for a command");
            entry.1 += 1;
        }
    }

    /// How many commands voter `i` dropped from memory.
    fn dropped(&self, i: usize) -> usize {
        match self.voters[i].node().machine() {
            Machine::Frame(replica) => replica.machine().gone(),
            other => panic!("{other:?}"),
        }
    }

    /// A client's read comes to voter 0.
    fn read_at_leader(&mut self, sequence: u64) {
        let read = read(sequence, ballot());
        let out = self.voters[0].on_read(&read, Origin::Connection(9), MonotonicMillis::ZERO);
        self.carry(0, out);
    }

    /// Voter 0 answers the reads whose wait is over.
    fn pump(&mut self) {
        let out = self.voters[0].pump_reads(MonotonicMillis::ZERO.plus(ROUND_SPACING_MILLIS));
        self.carry(0, out);
    }

    fn leader(&self) -> Option<usize> {
        self.voters.iter().position(Voter::leads)
    }
}

const ALL: [usize; 3] = [0, 1, 2];

/// Commands go through every voter's log and are answered on the leader's
/// release alone, whether every voter had them or only the leader.
#[test]
fn commands_execute_everywhere_and_are_released_once() {
    let mut w = Cluster::new();
    assert_eq!(w.leader(), Some(0));
    for sequence in 1..=20 {
        w.submit(
            sequence,
            if sequence % 2 == 0 { &[0] } else { &ALL },
            sequence % 2 == 0,
        );
        if sequence % 5 == 0 {
            w.settle();
        }
    }
    w.settle();
    let commands: Vec<_> = (1..=20).map(command).collect();
    for i in ALL {
        assert_eq!(w.executed(i), commands, "voter {i}");
    }
    w.same_state();
    assert_eq!(w.released.len(), 20);
    assert!(w.released.values().all(|(_, times)| *times == 1));
    assert!(w.refused.is_empty());

    // Asked again, the leader answers from its record, if its log has the command.
    // Of one that it dropped it says nothing, and the collector's own node answers.
    assert!(ALL.iter().all(|i| (7..20).contains(&w.dropped(*i))));
    w.submit(20, &[0], true);
    w.submit(7, &[0], true);
    w.settle();
    let out = w.voters[0].pump_reads(MonotonicMillis::ZERO);
    w.carry(0, out);
    assert_eq!(w.released[&command(20)].1, 2);
    assert_eq!(w.released[&command(7)].1, 1);
    w.settle_from_record(1, 7);
    assert_eq!(w.released[&command(7)].1, 2);
    // A follower that a submission was relayed to says that it does not lead,
    // whether its log has the command or not.
    w.submit(21, &[2], true);
    w.submit(7, &[2], true);
    assert_eq!(w.refused, [command(21), command(7)]);
}

/// Rule 12: a read waits for what the log had when it came, and for a majority
/// that confirms the ballot after that.
#[test]
fn a_read_waits_for_the_log_and_a_majority() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    // Proposed, and not decided.
    let out = w.voters[0].on_read(
        &read(2, ballot()),
        Origin::Connection(9),
        MonotonicMillis::ZERO,
    );
    assert!(out.reads.is_empty() && !out.peer.is_empty());
    w.carry(0, out);
    let later = MonotonicMillis::ZERO.plus(ROUND_SPACING_MILLIS);
    let out = w.voters[0].pump_reads(later);
    w.carry(0, out);
    assert!(w.reads.is_empty());
    w.settle();
    let out = w.voters[0].pump_reads(later);
    w.carry(0, out);
    let [ReadOutcomeV1::Served { response }] = &w.reads[..] else {
        panic!("{:?}", w.reads);
    };
    let response: coord_state::Response = postcard::from_bytes(response).unwrap();
    let coord_state::Outcome::Range { items, .. } = response.outcome else {
        panic!("{response:?}");
    };
    assert_eq!(items[0].entry.value, b"v1");
}

/// A read's round can come back before what the log had is decided. It still
/// waits for that.
#[test]
fn a_confirmed_read_waits_for_what_the_log_had() {
    let mut w = Cluster::new();
    w.submit(1, &[0], false);
    w.flush(0);
    w.peers.clear();
    w.read_at_leader(2);
    w.settle();
    w.pump();
    assert!(w.reads.is_empty(), "{:?}", w.reads);
    w.repair();
    w.pump();
    assert!(matches!(w.reads[..], [ReadOutcomeV1::Served { .. }]));
}

/// A leader that others left, and that does not know it yet, answers no read:
/// who promised another ballot does not confirm its own.
#[test]
fn a_leader_that_was_left_answers_no_read() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.settle();
    w.down = Some(0);
    w.campaign(1);
    w.repair();
    assert!(w.voters[1].leads());
    w.down = None;
    assert!(w.voters[0].leads(), "it heard of nothing");
    w.read_at_leader(2);
    while w.deliver() {}
    w.pump();
    assert!(w.reads.is_empty(), "{:?}", w.reads);
}

/// Rule 11: a follower that hears a frame and its decision in one turn executes
/// nothing before it gives out the frame's row.
#[test]
fn a_command_executes_after_its_row_is_given_out() {
    let mut w = Cluster::new();
    w.submit(1, &[0], false);
    let mut held = VecDeque::new();
    loop {
        w.flush(0);
        w.flush(2);
        let (mine, others) = w.peers.drain(..).partition(|m| m.0 == 1);
        w.peers = others;
        held.extend::<VecDeque<_>>(mine);
        if !w.deliver() {
            break;
        }
    }
    assert_eq!(w.executed(0), [command(1)]);
    w.peers = held;
    while w.deliver() {}
    assert!(w.voters[1].owes_flush());
    let voter = &mut w.voters[1];
    let Machine::Frame(replica) = voter.node().machine() else {
        unreachable!()
    };
    assert_eq!(replica.machine().decided(), 1, "it knows the decision");
    assert_eq!(voter.node().machine().next_executable(), None);
    w.settle();
    assert_eq!(w.executed(1), [command(1)]);
}

/// A follower that restarts goes on in the ballot it was in. Its store knows from
/// the rows alone that the payloads are in a frame log.
#[test]
fn a_follower_restarts_within_its_ballot() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.settle();
    w.restart(1);
    w.submit(2, &ALL, false);
    w.repair();
    assert_eq!(w.voters[1].node().machine().promised().number, 0);
    assert_eq!(w.executed(1), [command(1), command(2)]);
}

/// The leader is lost. Another voter goes on with its log, and answers what the
/// first one left without an answer.
#[test]
fn another_voter_goes_on_with_the_log() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.settle();
    w.submit(2, &ALL, false);
    w.flush(0);
    w.deliver();
    w.down = Some(0);
    w.settle();
    w.campaign(1);
    w.repair();
    assert_eq!(
        w.leader(),
        Some(0).filter(|_| w.voters[0].leads()).or(Some(1))
    );
    assert!(w.voters[1].leads());
    for sequence in 2..=5 {
        w.submit(sequence, &[1, 2], false);
    }
    w.settle();
    // The first one comes back, and follows.
    w.down = None;
    w.restart(0);
    w.repair();
    assert_eq!(w.leader(), Some(1));
    let commands: Vec<_> = (1..=5).map(command).collect();
    for i in ALL {
        assert_eq!(w.executed(i), commands, "voter {i}");
    }
    w.same_state();
    assert!(commands.iter().all(|c| w.released.contains_key(c)));
}

/// A Sync teaches its followers the stores that its majority reported from
/// (task-d121, C1). A voter that heard nothing of the campaign knows them once
/// the Sync is installed, from its rows too.
#[test]
fn a_sync_teaches_the_stores_it_counted() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.settle();
    w.down = Some(0);
    w.campaign(1);
    w.repair();
    w.down = None;
    let stored = |w: &Cluster| {
        let gated = w.voters[0].node().applier().read_view().unwrap();
        coord_checkpoint::peer_store::read_peer_store(gated.view(), &r(2), inc()).unwrap()
    };
    assert_eq!(stored(&w), None);
    // Voter 2 says nothing, so only the Sync can tell of its store.
    w.down = Some(2);
    w.repair();
    assert_eq!(w.voters[0].node().machine().promised().number, 1);
    let store = w.voters[2].node().machine().identity().store;
    assert_eq!(stored(&w).map(|row| row.store), Some(store));
}

/// Two decisions differ. The voter goes no further, and its runtime hears why.
#[test]
fn a_voter_whose_decisions_differ_stops() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.settle();
    let start = w.voters[1].node().machine().executed_through();
    let message = ProtocolMessage::FrameLog(FrameMessage::Decided {
        ballot: ballot(),
        start: log_start(&w, 1),
        through: Place {
            position: start,
            digest: Digest32([9; 32]),
        },
    });
    let provenance = PeerProvenance::from_local_voter(r(0), inc());
    let voter = &mut w.voters[1];
    let stopped = voter
        .on_peer(provenance, message.encode())
        .and_then(|_| voter.flush());
    let error = stopped.expect_err("it stops").to_string();
    assert!(error.contains("Decided"), "{error}");
}

/// Where the voter's log starts.
fn log_start(w: &Cluster, i: usize) -> coord_types::ids::ExecutionPosition {
    match w.voters[i].node().machine() {
        Machine::Frame(replica) => replica.machine().start().position,
        _ => unreachable!(),
    }
}

/// A voter that has to stop executes nothing more, though its turn had come.
#[test]
fn a_voter_that_stops_executes_nothing() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.settle();
    w.submit(2, &ALL, false);
    let start = w.voters[1].node().machine().executed_through();
    loop {
        w.flush(0);
        w.flush(2);
        while w.deliver() {}
        if w.executed(0).len() == 2 {
            break;
        }
        // Voter 1 gives out its rows, and does not execute.
        let out = w.voters[1].flush().expect("flushed");
        w.carry(1, out);
    }
    while w.voters[1].node().machine().next_executable().is_none() {
        let out = w.voters[1].flush().expect("flushed");
        w.carry(1, out);
        while w.deliver() {}
    }
    let from_there = log_start(&w, 1);
    let voter = &mut w.voters[1];
    let bad = ProtocolMessage::FrameLog(FrameMessage::Decided {
        ballot: ballot(),
        start: from_there,
        through: Place {
            position: start,
            digest: Digest32([9; 32]),
        },
    });
    let from = PeerProvenance::from_local_voter(r(0), inc());
    assert!(voter.on_peer(from, bad.encode()).is_err());
    assert_eq!(voter.node().machine().next_executable(), None);
}

fn campaign_of(w: &Cluster, i: usize, number: u64) -> (PeerProvenance, Ballot, Vec<u8>) {
    let machine = w.voters[i].node().machine();
    let ballot = Ballot {
        epoch: epoch(),
        number,
        leader: r(i as u8),
    };
    let asks = ProtocolMessage::NewLeader {
        ballot,
        executed: machine.executed_through(),
        store: machine.identity().store,
    };
    let from = PeerProvenance::from_local_voter(r(i as u8), inc());
    (from, ballot, asks.encode())
}

/// What voter 0 knows of the store of voter 2.
fn known(w: &Cluster) -> Option<StoreInstanceId> {
    let gated = w.voters[0].node().applier().read_view().unwrap();
    let row = coord_checkpoint::peer_store::read_peer_store(gated.view(), &r(2), inc());
    row.unwrap().map(|row| row.store)
}

fn label_of(w: &Cluster, i: usize) -> Ballot {
    match w.voters[i].node().machine() {
        Machine::Frame(replica) => replica.machine().label(),
        _ => unreachable!(),
    }
}

/// Voter 0 has just installed the Sync of voter 1's ballot, in the turn it is in.
/// The Sync counted voter 2, whose store voter 0 did not know.
fn sync_that_counts() -> (Cluster, Ballot) {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.settle();
    w.down = Some(0);
    w.campaign(1);
    w.repair();
    w.down = Some(2);
    let next = w.voters[1].ballot();
    // It promised the ballot before: moving to another one ends a turn.
    let (from, asked, asks) = campaign_of(&w, 1, next.number);
    assert_eq!(asked, next);
    let out = w.voters[0].on_peer(from, asks).expect("driven");
    w.carry(0, out);
    w.flush(0);
    w.peers.clear();
    assert_eq!(known(&w), None);
    let out = w.voters[1].resend_proposals().expect("resent");
    w.carry(1, out);
    w.flush(1);
    while label_of(&w, 0) != next {
        assert!(w.deliver(), "no Sync came");
    }
    w.peers.clear();
    (w, next)
}

/// The same as soon as the Sync is installed: what its owner says next, before
/// the turn ends or after, does not put another store in that one's place.
#[test]
fn a_counted_store_is_known_before_the_turn_ends() {
    for flush_between in [false, true] {
        let (mut w, next) = sync_that_counts();
        if flush_between {
            w.flush(0);
        }
        let say = |w: &mut Cluster, store: StoreInstanceId| {
            let machine = w.voters[2].node().machine();
            let report = ProtocolMessage::FrameLog(FrameMessage::Report {
                ballot: Ballot {
                    number: next.number + 1,
                    leader: r(0),
                    ..next
                },
                replica: r(2),
                store,
                label: ballot(),
                executed: machine.executed_through(),
                heard: machine.executed_through(),
                log: None,
            });
            let from = PeerProvenance::from_local_voter(r(2), inc());
            let out = w.voters[0].on_peer(from, report.encode()).expect("driven");
            w.carry(0, out);
            w.flush(0);
        };
        let counted = w.voters[2].node().machine().identity().store;
        for _ in 0..2 {
            say(&mut w, StoreInstanceId([0x77; 16]));
            assert_eq!(known(&w), Some(counted));
            w.restart(0);
        }
    }
}

/// Reviewer's case on #496: the row of a store that a Sync counted is lost, by an
/// append of its own that fails once. The voter does not go on to that Sync's
/// label: it stops, and is where it was when it comes back.
#[test]
fn a_lost_batch_stops_the_voter() {
    let (mut w, next) = sync_that_counts();
    let store = w.voters[0].node_mut().applier_mut().store_mut().store_mut();
    let journal = store.journal_mut().expect("no append out");
    journal.script_append(AppendScript::DefinitelyNotCommitted);
    assert!(w.voters[0].flush().is_err());
    w.restart(0);
    assert_eq!(label_of(&w, 0), ballot());
    // The Sync comes again, and teaches the store.
    while label_of(&w, 0) != next {
        let out = w.voters[1].resend_proposals().expect("resent");
        w.carry(1, out);
        w.flush(1);
        assert!(w.deliver(), "no Sync came");
    }
    w.flush(0);
    let counted = w.voters[2].node().machine().identity().store;
    assert_eq!(known(&w), Some(counted));
}

/// A voter that crashed within a large install starts from the staged rows of its
/// log row's ballot, whatever others there are, and moves them.
#[test]
fn a_voter_starts_from_staged_rows() {
    let start = coord_types::ids::ExecutionPosition::ZERO;
    let mut place = start_of(&DOMAIN, start);
    let (first, mut parts) = (place, Vec::new());
    for sequence in 1..=3 {
        let entries = vec![LogEntry::Nothing(command(sequence))];
        let after = place;
        place = after.after(&entries).unwrap();
        let accepted = Some(ballot());
        let row = EntriesRowV1 {
            before: after.digest,
            entries,
            accepted,
        };
        parts.push((after, row));
    }
    let log = LogRowV1 {
        label: ballot(),
        start: first,
        from: first,
        accepted: place,
        staged: Some(parts[1].0),
    };
    let other = Ballot {
        number: 7,
        ..ballot()
    };
    let part = |i: usize| (parts[i].0.position, parts[i].1.clone());
    let staged = [(ballot(), 1), (ballot(), 2), (other, 0)];
    let staged = staged.map(|(ballot, i)| (ballot, part(i).0, part(i).1));
    let config = ReplicaConfig {
        identity: identity(1),
        frontend: FRONTEND,
        capacity: 256,
        start,
        limits: Limits::default(),
    };
    let rows = vec![part(0)];
    let replica = Replica::restore(config, (other, start), &log, rows, staged.to_vec());
    let replica = replica.expect("a log");
    let log: Vec<_> = replica.machine().entries().iter().collect();
    assert_eq!(
        log,
        parts.iter().flat_map(|p| &p.1.entries).collect::<Vec<_>>()
    );
    assert_eq!(
        replica.machine().journaled(),
        1,
        "the others are being moved"
    );
}

/// Reviews' case on #496: a turn is larger than a journal record.
#[test]
fn large_commands_of_one_turn_take_several_records() {
    let mut w = Cluster::new();
    let commands: Vec<u64> = (LARGEST..LARGEST + 10).collect();
    for sequence in &commands {
        w.submit(*sequence, &[0], false);
    }
    w.repair();
    let commands: Vec<_> = commands.into_iter().map(command).collect();
    for i in ALL {
        assert_eq!(w.executed(i), commands, "voter {i}");
    }
    w.same_state();
}

/// Reviewer's case on #496: the turn is larger than the store's queue as well, and
/// an append fails while room is made in it. What is left of the turn does not
/// follow: the leader stops, and starts again from a log without gaps.
#[test]
fn an_append_lost_within_a_turn_ends_it() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.settle();
    for sequence in LARGEST..LARGEST + 20 {
        w.submit(sequence, &[0], false);
    }
    let durable = |w: &Cluster| {
        let store = w.voters[0].node().applier().store().store();
        store.frontiers(DOMAIN).expect("attached").durable()
    };
    let before = durable(&w);
    let store = w.voters[0].node_mut().applier_mut().store_mut().store_mut();
    let journal = store.journal_mut().expect("no append out");
    journal.script_append(AppendScript::DefinitelyNotCommitted);
    assert!(w.voters[0].flush().is_err());
    assert_eq!(durable(&w), before);
    w.restart(0);
    let Machine::Frame(replica) = w.voters[0].node().machine() else {
        unreachable!()
    };
    assert_eq!(replica.machine().entries().len(), 1);
}

/// And a voter that was away lacks more than a record takes, in the same ballot
/// or in another one. It comes back, through restarts too.
#[test]
fn a_voter_comes_back_from_a_long_absence() {
    for another_ballot in [false, true] {
        let mut w = Cluster::new();
        w.submit(1, &ALL, false);
        w.settle();
        w.down = Some(1);
        let mut commands = vec![command(1)];
        for sequence in LARGE..LARGE + 150 {
            w.submit(sequence, &[0, 2], false);
            commands.push(command(sequence));
            if sequence % 50 == 49 {
                w.settle();
            }
        }
        w.settle();
        // Only the stores have most of what it lacks.
        assert!(w.dropped(0) > 100 && w.dropped(2) > 100);
        if another_ballot {
            w.campaign(2);
            w.settle();
            assert!(w.voters[2].leads());
        }
        w.down = None;
        for round in 0..40 {
            if round % 4 == 3 && round < 16 {
                w.restart(1);
            }
            for i in ALL {
                let out = w.voters[i].resend_proposals().expect("resent");
                w.carry(i, out);
                w.flush(i);
            }
            // It stops with messages and commands on their way.
            for _ in 0..if round < 16 { 9 } else { usize::MAX } {
                if !w.deliver() {
                    break;
                }
                for i in ALL {
                    w.flush(i);
                }
            }
        }
        for i in ALL {
            assert!(w.executed(i) == commands, "voter {i}, {another_ballot}");
        }
    }
}

/// A leader promises a higher ballot once its own log is durable. The voter
/// follows in that flush, before the promise's row is given out.
#[test]
fn a_voter_follows_a_promise_that_waited_for_its_log() {
    let mut w = Cluster::new();
    w.submit(1, &[0], false);
    let (from, asked, asks) = campaign_of(&w, 2, 1);
    let out = w.voters[0].on_peer(from, asks).expect("driven");
    w.carry(0, out);
    assert_eq!(w.voters[0].node().machine().promised(), ballot());
    assert_eq!(w.voters[0].ballot(), ballot());
    let out = w.voters[0].flush().expect("flushed");
    w.carry(0, out);
    assert_eq!(w.voters[0].node().machine().promised(), asked);
    assert_eq!(w.voters[0].ballot(), asked);
}

/// A Sync whose log is still on its way is given up when its leader turns out to
/// have another store than it counted for itself (task-d121, C4).
#[test]
fn a_sync_on_its_way_is_refused_for_another_store() {
    let mut w = Cluster::new();
    w.down = Some(0);
    w.submit(1, &[1, 2], false);
    w.settle();
    w.campaign(1);
    w.settle();
    w.submit(2, &[1, 2], false);
    w.settle();
    w.campaign(2);
    w.settle();
    assert!(w.voters[2].leads());
    w.down = None;
    // The Sync comes, and what it asks for does not.
    let held = |w: &Cluster| match w.voters[0].node().machine() {
        Machine::Frame(replica) => replica.held_sync().map(|(ballot, _)| ballot),
        _ => unreachable!(),
    };
    let out = w.voters[2].resend_proposals().expect("resent");
    w.carry(2, out);
    w.flush(2);
    while held(&w).is_none() {
        assert!(w.deliver(), "no Sync came");
    }
    let ballot = held(&w).unwrap();
    // It has a leader, though it is still in the ballot before.
    let node = w.voters[0].node();
    assert_ne!(node.machine().active(), ballot);
    assert_eq!(node.synchronized(), ballot);
    w.peers.clear();
    let machine = w.voters[2].node().machine();
    let report = ProtocolMessage::FrameLog(FrameMessage::Report {
        ballot: Ballot {
            number: ballot.number + 1,
            leader: r(0),
            ..ballot
        },
        replica: r(2),
        store: StoreInstanceId([0x77; 16]),
        label: ballot,
        executed: machine.executed_through(),
        heard: machine.executed_through(),
        log: None,
    });
    let from = PeerProvenance::from_local_voter(r(2), inc());
    let out = w.voters[0].on_peer(from, report.encode()).expect("driven");
    w.carry(0, out);
    assert_eq!(held(&w), None);
}

/// Every voter restarts from its store. Nobody leads until one campaigns, and
/// the log goes on where it was.
#[test]
fn a_domain_goes_on_after_every_voter_restarts() {
    let mut w = Cluster::new();
    for sequence in 1..=3 {
        w.submit(sequence, &ALL, false);
    }
    w.settle();
    w.submit(4, &ALL, false);
    w.flush(0);
    w.peers.clear();
    for i in ALL {
        w.restart(i);
    }
    w.repair();
    assert_eq!(w.leader(), None);
    w.campaign(2);
    w.repair();
    assert_eq!(w.leader(), Some(2));
    w.submit(4, &ALL, false);
    w.submit(5, &ALL, false);
    w.repair();
    let commands: Vec<_> = (1..=5).map(command).collect();
    for i in ALL {
        assert_eq!(w.executed(i), commands, "voter {i}");
    }
    w.same_state();
}

/// Random schedules: links lose and repeat, voters stop and start again from
/// their stores, candidates compete, and clients ask again. Every voter executes
/// one order, and every command is answered.
#[test]
fn random_schedules_execute_one_order() {
    let seeds = std::env::var("FRAME_NODE_RUNS").map_or(60, |n| n.parse().expect("a number"));
    let (mut restarts, mut dropped, mut from_record) = (0, 0, 0);
    for seed in 1..=seeds {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64.wrapping_mul(seed) | 1;
        let mut below = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as usize % n
        };
        let mut w = Cluster::new();
        let mut sent = 0;
        for _ in 0..250 {
            match below(40) {
                0..=7 if sent < 40 => {
                    let again = sent > 0 && below(4) == 0;
                    sent += u64::from(!again);
                    let sequence = if again {
                        below(sent as usize) as u64 + 1
                    } else {
                        sent
                    };
                    match w.leader().filter(|_| below(2) == 0) {
                        Some(leader) => w.submit(sequence, &[leader], true),
                        None => w.submit(sequence, &ALL, false),
                    }
                }
                8..=29 => {
                    let n = w.peers.len();
                    if n > 0 {
                        match below(12) {
                            0 => drop(w.peers.pop_front()),
                            1 => {
                                let again = w.peers[below(n)].clone();
                                w.peers.push_back(again);
                            }
                            _ => drop(w.deliver()),
                        }
                    }
                }
                30..=37 => w.flush(below(3)),
                38 if below(3) == 0 => {
                    restarts += 1;
                    w.restart(below(3));
                }
                39 if below(3) == 0 => w.campaign(below(3)),
                _ => {
                    let i = below(3);
                    let out = w.voters[i].resend_proposals().expect("resent");
                    w.carry(i, out);
                }
            }
        }
        // Then links hold, and voters campaign in turn, as their timers have
        // them do: one that others are past, or that leads a ballot they left,
        // gets nothing decided.
        w.repair();
        let first = below(3);
        let done = (first..first + 6).any(|i| {
            w.campaign(i % 3);
            w.repair();
            for sequence in 1..=sent {
                w.submit(sequence, &ALL, false);
            }
            w.repair();
            for i in ALL {
                let out = w.voters[i].pump_reads(MonotonicMillis::ZERO);
                w.carry(i, out);
            }
            ALL.iter().all(|i| w.executed(*i).len() as u64 == sent)
        });
        assert!(done, "seed {seed}");
        let orders = ALL.map(|i| w.executed(i));
        assert!(orders.iter().all(|o| *o == orders[0]), "seed {seed}");
        w.same_state();
        for sequence in 1..=sent {
            if !w.released.contains_key(&command(sequence)) {
                from_record += 1;
                assert!(ALL.iter().any(|i| w.dropped(*i) > 0), "seed {seed}");
                w.settle_from_record(sequence as usize % 3, sequence);
            }
            assert!(
                w.released.contains_key(&command(sequence)),
                "seed {seed}, {sequence}"
            );
        }
        dropped += ALL.iter().map(|i| w.dropped(*i)).sum::<usize>();
    }
    assert!(dropped > 0);
    println!(
        "{seeds} schedules, {restarts} restarts, {dropped} dropped, {from_record} from a record"
    );
}

/// Whether a voter's store still has per-command rows of commands that it didn't
/// execute.
fn has_unexecuted_rows(w: &Cluster, i: usize) -> bool {
    let store = w.voters[i].node().applier().store();
    let recovered = store.recovered(epoch(), ViewBudget::default());
    !recovered.expect("rows").unexecuted().is_empty()
}

/// Every voter is in the frame ballot of voter `leader`.
#[track_caller]
fn all_by_frame(w: &Cluster, leader: usize) {
    assert!(w.voters[leader].leads());
    for i in ALL {
        assert!(w.voters[i].node().by_frame(), "voter {i}");
        assert_eq!(label_of(w, i), label_of(w, leader), "voter {i}");
        assert!(!has_unexecuted_rows(w, i), "voter {i}");
    }
    w.same_state();
}

/// TIP-0003, Section 7: a domain that ran by command goes on by frame from its next
/// election. Every voter executed the same commands in one order, across the step
/// and across restarts after it.
#[test]
fn a_running_domain_goes_on_by_frame() {
    let mut w = Cluster::new_by_command();
    assert_eq!(w.leader(), Some(0));
    for sequence in 1..=6 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    // The leader has these, and nobody executed them.
    w.submit(7, &ALL, false);
    w.submit(8, &ALL, false);
    w.down = Some(0);
    w.settle();
    w.campaign(1);
    w.repair();
    assert!(w.voters[1].leads() && w.voters[1].node().by_frame());
    for sequence in 7..=10 {
        w.submit(sequence, &[1, 2], false);
    }
    w.settle();
    // The one that led by command comes back as it was.
    w.down = None;
    assert!(w.voters[0].leads());
    w.repair();
    all_by_frame(&w, 1);
    asks_again(&mut w, 3);
    for i in ALL {
        w.restart(i);
        w.repair();
        w.submit(11 + i as u64, &ALL, false);
        if w.leader().is_none() {
            w.campaign((i + 1) % 3);
        }
        w.repair();
        w.submit(11 + i as u64, &ALL, false);
        w.repair();
    }
    asks_again(&mut w, 2);
    let commands = w.executed(0);
    assert_eq!(commands.len(), 13);
    assert_eq!(commands[..6], (1..=6).map(command).collect::<Vec<_>>());
    for i in ALL {
        assert_eq!(w.executed(i), commands, "voter {i}");
    }
    w.same_state();
    all_by_frame(&w, w.leader().expect("a leader"));
    assert!(w.refused.is_empty(), "{:?}", w.refused);
}

/// A voter alone executes two commands before the domain goes on by frame, since who voted
/// for them with it crashed at once. So it has them by command, and the others have them
/// in the log. Their state is one all the same, before and after the rows of the log leave
/// memory.
#[test]
fn a_voter_that_executed_past_the_logs_start_has_the_same_state() {
    let mut w = Cluster::new_by_command();
    for sequence in 1..=3 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    w.down = Some(2);
    w.submit(4, &ALL, false);
    w.submit(5, &ALL, false);
    w.flush(0);
    while w.deliver() {}
    let votes = w.voters[1].flush().expect("flushed");
    w.carry(1, votes);
    w.restart(1);
    w.peers.retain(|(to, ..)| *to == 0);
    while w.deliver() {}
    w.flush(0);
    w.peers.clear();
    assert_eq!(ALL.map(|i| w.executed(i).len()), [5, 3, 3]);
    w.down = Some(0);
    w.campaign(1);
    w.repair();
    w.down = None;
    w.repair();
    all_by_frame(&w, 1);
    let before = log_start(&w, 0).get();
    // A voter started again keeps a few commands in memory.
    for i in ALL {
        w.restart(i);
    }
    w.campaign(1);
    w.repair();
    for sequence in 6..=20 {
        w.submit(sequence, &ALL, false);
        w.settle();
        all_by_frame(&w, 1);
    }
    for i in ALL {
        let through = w.voters[i].node().machine().executed_through().get();
        assert_eq!((w.executed(i).len(), through - before), (20, 17));
        assert!(w.dropped(i) > 2, "voter {i}");
        w.restart(i);
        w.same_state();
    }
}

/// Two of three voters have empty stores: they were set up by mistake beside a restored
/// one, say. That one leads the first frame ballot, and nobody can serve what comes before
/// its log. The two have its Sync, so they have a leader and stand against nobody. Nor do
/// they come to a ballot of their own once it is gone. They know of a voter that executed
/// more than they two know of, so they are no majority of this domain (#512).
#[test]
fn empty_voters_do_not_go_on_without_what_another_executed() {
    let mut w = empties_beside_a_restored_one();
    leads_by_frame(&mut w, 0, true);
    w.campaign(0);
    w.repair();
    assert!(w.voters[0].leads() && w.voters[0].node().by_frame());
    let led = w.voters[0].ballot();
    for i in [1, 2] {
        assert!(!w.voters[i].node().by_frame(), "voter {i}");
        assert_ne!(w.voters[i].node().machine().active(), led);
        assert_eq!(w.voters[i].node().synchronized(), led, "voter {i}");
    }
    w.down = Some(0);
    for round in 0..6 {
        let i = 1 + round % 2;
        w.campaign(i);
        w.repair();
        assert!(!w.voters[1].leads() && !w.voters[2].leads());
        assert!(w.executed(i).is_empty());
    }
    // It comes back, promises the ballot of one that stands again, and stands itself.
    w.down = None;
    w.campaign(1);
    w.repair();
    assert_eq!(w.leader(), None);
    w.campaign(0);
    w.repair();
    assert_eq!(w.leader(), Some(0));
    for i in [1, 2] {
        assert_eq!(w.voters[i].node().synchronized(), w.voters[0].ballot());
    }
}

/// Voter 0 starts from a checkpoint with three commands, and can serve them to nobody. The
/// other two have empty stores.
fn empties_beside_a_restored_one() -> Cluster {
    let mut w = Cluster::new_by_command();
    for sequence in 1..=3 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    for me in 0..3u8 {
        w.boots += 1;
        let boot = BootId([w.boots; 16]);
        let applier = match me {
            0 => installed_applier(boot, r(me), w.voters[0].node().applier()),
            _ => journaled_applier(boot, r(me)),
        };
        w.voters[usize::from(me)] = voter_by_command(me, boot, applier, true);
    }
    w.peers.clear();
    w.serves_nothing = true;
    w
}

/// An empty voter stood, and heard how far the restored one executed. That voter is gone,
/// and the other empty one, which never heard from it, stands at a higher ballot. It hears
/// it from the first, which also knows it still if it has to stand again itself (reviewer's
/// case on #519).
#[test]
fn an_empty_voter_passes_on_what_another_executed() {
    for restarts in [false, true] {
        let mut w = empties_beside_a_restored_one();
        leads_by_frame(&mut w, 1, true);
        leads_by_frame(&mut w, 2, true);
        w.campaign(1);
        w.repair();
        assert_eq!(w.leader(), None);
        w.down = Some(0);
        let stood = w.voters[1].node().machine().promised();
        w.campaign(2);
        if restarts {
            while w.voters[1].node().machine().promised() == stood {
                if !w.deliver() {
                    w.flush(2);
                }
            }
            w.restart(2);
            leads_by_frame(&mut w, 2, true);
            w.peers.clear();
            w.campaign(1);
        }
        for round in 0..6 {
            w.repair();
            assert_eq!(w.leader(), None, "restarts {restarts}, round {round}");
            w.campaign(1 + round % 2);
        }
        for i in [1, 2] {
            assert!(w.executed(i).is_empty());
        }
    }
}

/// A voter by command has a frame ballot's Sync and not yet the log's commands. It is still
/// by command, and has a leader: it doesn't stand against it.
#[test]
fn a_voter_on_its_way_into_a_frame_ballot_has_a_leader() {
    let mut w = Cluster::new_by_command();
    w.submit(1, &ALL, false);
    w.settle();
    w.down = Some(2);
    w.submit(2, &[0, 1], false);
    w.campaign(1);
    w.repair();
    assert!(w.voters[1].leads() && w.voters[1].node().by_frame());
    w.down = None;
    let ballot = w.voters[1].ballot();
    for _ in 0..12 {
        w.says_again();
        ALL.iter().for_each(|i| w.flush(*i));
        while !w.voters[2].node().is_crossing() && w.deliver() {
            ALL.iter().for_each(|i| w.flush(*i));
        }
    }
    w.peers.clear();
    let node = w.voters[2].node();
    assert!(node.is_crossing() && !node.by_frame());
    assert_ne!(node.machine().active(), ballot);
    assert_eq!(node.synchronized(), ballot);
    w.repair();
    assert_eq!(w.executed(2), w.executed(1));
    assert_eq!(w.voters[2].ballot(), ballot);
}

/// A voter starts from another's state, past the start of the domain's log. It has every
/// command as executed by command, those that frame ballots decided with them. It finds
/// that they are the log's, and goes on with it: also after a restart, and as the leader.
#[test]
fn a_voter_that_starts_from_a_checkpoint_joins_the_log() {
    let mut w = Cluster::new_by_command();
    for sequence in 1..=3 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    w.down = Some(2);
    w.campaign(1);
    w.repair();
    w.restart(1);
    w.campaign(1);
    w.repair();
    for sequence in 4..=20 {
        w.submit(sequence, &[0, 1], false);
        w.settle();
    }
    assert!(w.dropped(1) > 2);
    w.boots += 1;
    let boot = BootId([w.boots; 16]);
    let applier = installed_applier(boot, r(2), w.voters[1].node().applier());
    w.voters[2] = voter_by_command(2, boot, applier, true);
    assert_eq!(w.executed(2).len(), 20);
    w.down = None;
    w.repair();
    all_by_frame(&w, 1);
    assert_eq!(log_start(&w, 2), log_start(&w, 1));
    w.submit(21, &ALL, false);
    w.settle();
    all_by_frame(&w, 1);
    w.restart(2);
    w.campaign(2);
    w.repair();
    w.submit(22, &ALL, false);
    w.settle();
    all_by_frame(&w, 2);
    assert_eq!(w.executed(2).len(), 22);
}

/// The leader turns the feature on, and nobody lost it: it campaigns once more, and
/// leads the domain's first frame ballot with what it had proposed.
#[test]
fn a_leader_that_turns_it_on_campaigns_once_more() {
    let mut w = Cluster::new_by_command();
    for sequence in 1..=4 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    w.submit(5, &ALL, false);
    let led = w.voters[0].ballot().number;
    leads_by_frame(&mut w, 0, true);
    w.repair();
    all_by_frame(&w, 0);
    assert_eq!(w.voters[0].ballot().number, led + 1);
    w.submit(5, &ALL, false);
    w.submit(6, &ALL, false);
    w.repair();
    let commands = w.executed(0);
    assert_eq!(commands.len(), 6);
    for i in ALL {
        assert_eq!(w.executed(i), commands, "voter {i}");
    }
    w.same_state();
}

/// A voter that was away while the others went on by frame is behind the log's
/// start. It pulls what it lacks and joins, with what it had.
#[test]
fn a_voter_that_was_away_joins_the_log() {
    let mut w = Cluster::new_by_command();
    w.submit(1, &ALL, false);
    w.settle();
    w.down = Some(2);
    for sequence in 2..=5 {
        w.submit(sequence, &ALL, false);
    }
    w.settle();
    w.repair();
    w.campaign(1);
    w.repair();
    for sequence in 6..=8 {
        w.submit(sequence, &[0, 1], false);
    }
    w.settle();
    assert_eq!(w.executed(2), [command(1)]);
    w.restart(2);
    w.down = None;
    w.repair();
    all_by_frame(&w, 1);
    assert_eq!(w.executed(2), w.executed(1));
    assert_eq!(w.executed(2).len(), 8);
}

/// A client asks again for what was executed before the log's first command. The
/// leader answers from its record, and nobody executes it twice.
#[track_caller]
fn asks_again(w: &mut Cluster, sequence: u64) {
    let leader = w.leader().expect("a leader");
    let (executed, times) = (w.executed(leader), w.released[&command(sequence)].1);
    w.submit(sequence, &ALL, false);
    w.settle();
    let out = w.voters[leader].pump_reads(MonotonicMillis::ZERO);
    w.carry(leader, out);
    w.repair();
    for i in ALL {
        assert_eq!(w.executed(i), executed, "voter {i}");
    }
    assert_eq!(w.released[&command(sequence)].1, times + 1);
}

fn leads_by_frame(w: &mut Cluster, i: usize, leads: bool) {
    let rules = FrameRules {
        takes_part: true,
        leads,
    };
    w.voters[i].node_mut().set_frame_rules(rules);
}

/// Voter `me` hears that voter 2 has another store than it has.
fn hears_of_another_store(w: &mut Cluster, me: usize, number: u64) {
    let machine = w.voters[2].node().machine();
    let report = ProtocolMessage::FrameLog(FrameMessage::Report {
        ballot: Ballot {
            epoch: epoch(),
            number,
            leader: r(me as u8),
        },
        replica: r(2),
        store: StoreInstanceId([0x77; 16]),
        label: ballot(),
        executed: machine.executed_through(),
        heard: machine.executed_through(),
        log: None,
    });
    let from = PeerProvenance::from_local_voter(r(2), inc());
    let out = w.voters[me].on_peer(from, report.encode()).expect("driven");
    w.carry(me, out);
}

/// A voter by command steps into a frame ballot, whose Sync counted a store that it
/// did not know. It knows it before it hears its owner again.
#[test]
fn a_counted_store_is_known_at_the_step() {
    let mut w = Cluster::new_by_command();
    w.submit(1, &ALL, false);
    w.settle();
    w.down = Some(0);
    w.campaign(1);
    w.repair();
    assert!(w.voters[1].node().by_frame() && w.voters[1].leads());
    w.down = Some(2);
    assert_eq!(known(&w), None);
    let counted = w.voters[2].node().machine().identity().store;
    for _ in 0..500 {
        for i in [1, 2] {
            w.flush(i);
        }
        if w.voters[0].owes_flush() {
            let out = w.voters[0].flush().expect("flushed");
            w.carry(0, out);
            let out = w.voters[0].finish().expect("finished");
            w.carry(0, out);
            let out = w.voters[0].follow_machine().expect("followed");
            w.carry(0, out);
        } else if !w.deliver() {
            w.says_again();
        }
        if w.voters[0].node().by_frame() {
            break;
        }
    }
    assert!(w.voters[0].node().by_frame());
    let number = w.voters[1].ballot().number + 1;
    hears_of_another_store(&mut w, 0, number);
    w.flush(0);
    assert_eq!(known(&w), Some(counted));
}

/// Voter 1 bound the domain's first frame ballot, and nobody else heard of that.
/// Voter 2 went on by command with voter 0, and voter 1 is away still.
fn bound_alone() -> Cluster {
    bound_alone_without(None)
}

/// The same where voter 1 heard nothing of `away` as it campaigned.
fn bound_alone_without(away: Option<usize>) -> Cluster {
    let mut w = Cluster::new_by_command();
    leads_by_frame(&mut w, 0, false);
    leads_by_frame(&mut w, 2, false);
    for sequence in 1..=3 {
        w.submit(sequence, &ALL, false);
    }
    w.settle();
    w.down = away;
    w.campaign(1);
    for _ in 0..500 {
        for i in ALL {
            w.flush(i);
        }
        if w.voters[1].node().by_frame() {
            break;
        }
        if !w.deliver() {
            w.says_again();
        }
    }
    assert!(w.voters[1].node().by_frame());
    w.flush(1);
    w.peers.clear();
    assert!(w.voters[1].leads());
    // Its own frame has this one, which is never decided there.
    w.submit(4, &[1], false);
    w.flush(1);
    w.peers.clear();
    w.down = Some(1);
    w.campaign(2);
    w.repair();
    assert!(w.voters[2].leads() && !w.voters[2].node().by_frame());
    for sequence in 5..=8 {
        w.submit(sequence, &[0, 2], false);
    }
    w.settle();
    assert_eq!(w.executed(2).len(), 7);
    w
}

/// The way back: a voter in a frame ballot that no majority installed goes on by
/// command with the others. Its log goes, and it is that voter when it restarts.
#[test]
fn a_voter_comes_back_from_a_frame_ballot() {
    for restarts in [false, true] {
        let mut w = bound_alone();
        if restarts {
            w.restart(1);
            assert!(w.voters[1].node().by_frame());
        }
        w.down = None;
        let sent = w.voters[2].welcome(r(1));
        w.carry(2, sent);
        w.repair();
        for _ in 0..2 {
            assert!(!w.voters[1].node().by_frame() && !w.voters[1].node().is_parked());
            assert_eq!(w.voters[1].ballot(), w.voters[2].ballot());
            assert!(frame_log(w.voters[1].node().applier()).is_none());
            w.restart(1);
            w.repair();
        }
        w.submit(9, &ALL, false);
        w.settle();
        w.repair();
        catch_up(&mut w, 1, 2);
        for i in ALL {
            assert_eq!(w.executed(i), w.executed(2), "voter {i}");
        }
        w.same_state();
        assert_eq!(w.executed(1).len(), 8);
        // And on by frame again, with voter 1 among them.
        leads_by_frame(&mut w, 0, true);
        w.campaign(0);
        w.repair();
        all_by_frame(&w, 0);
    }
}

/// It installs the ballot of the others, and one batch of that is definitely not in
/// its journal: the new label's, or the one that deletes its old log's rows. It has
/// that log until the label is durable, stops, and comes back from its rows.
#[test]
fn a_voter_that_loses_a_batch_as_it_leaves_its_log_stops() {
    for deletes in [false, true] {
        let mut w = bound_alone();
        let left = label_of(&w, 1);
        w.down = None;
        let sent = w.voters[2].welcome(r(1));
        w.carry(2, sent);
        let synced = |w: &Cluster| match w.voters[1].node().machine() {
            Machine::Follower(follower) => Some(follower.ballots().synced()),
            _ => None,
        };
        for _ in 0..500 {
            let to = w.voters[2].ballot();
            let parked = w.voters[1].node().is_parked();
            if synced(&w) == Some(to) && parked != deletes {
                break;
            }
            if w.voters[1].owes_flush() {
                let out = w.voters[1].flush().expect("flushed");
                w.carry(1, out);
                let out = w.voters[1].finish().expect("finished");
                w.carry(1, out);
            } else {
                for i in [0, 2] {
                    w.flush(i);
                }
                if !w.deliver() {
                    w.says_again();
                }
            }
            let out = w.voters[1].follow_machine().expect("followed");
            w.carry(1, out);
        }
        assert_eq!(synced(&w), Some(w.voters[2].ballot()));
        assert_eq!(w.voters[1].node().is_parked(), !deletes);
        assert!(w.voters[1].owes_flush());
        let store = w.voters[1].node_mut().applier_mut().store_mut().store_mut();
        let journal = store.journal_mut().expect("no append out");
        journal.script_append(AppendScript::DefinitelyNotCommitted);
        assert!(w.voters[1].flush().is_err());
        w.restart(1);
        assert_eq!(w.voters[1].node().by_frame(), !deletes);
        if !deletes {
            assert_eq!(label_of(&w, 1), left);
        }
        w.repair();
        assert!(!w.voters[1].node().by_frame() && !w.voters[1].node().is_parked());
        assert!(frame_log(w.voters[1].node().applier()).is_none());
        catch_up(&mut w, 1, 2);
        assert_eq!(w.executed(1), w.executed(2));
    }
}

/// It promised the ballot of the others, and the one Sync to it was lost. Its leader
/// asks again, and sends the Sync again for the report. After a restart the voter has no
/// report for that ballot, since a new one could differ. The next election ends that.
#[test]
fn a_voter_alone_in_a_frame_ballot_gets_a_lost_sync_again() {
    for restarts in [false, true] {
        let mut w = bound_alone();
        w.down = None;
        let (from, _, asks) = campaign_of(&w, 2, w.voters[2].ballot().number);
        let out = w.voters[1].on_peer(from, asks).expect("driven");
        w.carry(1, out);
        w.flush(1);
        w.peers.clear();
        assert_eq!(w.voters[1].ballot(), w.voters[2].ballot());
        assert!(w.voters[1].node().by_frame());
        if restarts {
            w.restart(1);
            assert_eq!(w.voters[1].ballot(), w.voters[2].ballot());
        }
        w.repair();
        assert_eq!(w.voters[1].node().by_frame(), restarts);
        if restarts {
            // It can't win, as the others have a newer log. So one of those stands.
            w.campaign(1);
            w.repair();
            assert!(!w.voters[1].leads() && !w.voters[2].leads());
            w.campaign(2);
            w.repair();
            assert!(w.voters[2].leads() && !w.voters[1].node().by_frame());
        }
        catch_up(&mut w, 1, 2);
        assert_eq!(w.executed(1), w.executed(2));
        assert_eq!(w.executed(1).len(), 7);
    }
}

/// Its store says that a command was executed as decided nothing, and its log has the
/// command. They don't agree there.
#[test]
fn a_restart_compares_admissions() {
    let mut w = Cluster::new();
    w.submit(1, &ALL, false);
    w.submit(2, &ALL, false);
    w.settle();
    let applier = w.voters[1].node().applier();
    let recovered = applier.store().recovered(epoch(), ViewBudget::default());
    let mut recovered = recovered.expect("rows");
    let promised = recovered.promise.as_ref().expect("a promise").promised;
    let executed = applier.store().application_base().execution_position;
    for agrees in [true, false] {
        if !agrees {
            recovered.nothing_history.push(command(2));
        }
        let rows = frame_log(applier).expect("its log");
        let config = replica_config(1, executed);
        let voter = frame_voter::restore(config, (promised, executed), rows, &recovered);
        assert_eq!(voter.is_ok(), agrees);
    }
}

/// The Sync that it leaves its log for waits until its promise is durable. Meanwhile
/// that leader turns out to have another store than it counted for itself: the voter
/// stays where it is (task-d121, C4).
#[test]
fn a_voter_does_not_leave_its_log_for_another_store() {
    let mut w = bound_alone_without(Some(2));
    w.down = None;
    let label = label_of(&w, 1);
    let number = w.voters[2].ballot().number + 1;
    let sync = w.voters[2].node().won().expect("its selection").clone();
    let sync = ProtocolMessage::Sync(sync);
    // It hears that in the middle of a turn: the promise is not durable yet.
    let at = w.voters[1].ballot();
    let node = w.voters[1].node_mut();
    let out = node.hear_frame(r(2), inc(), sync, &at).expect("driven");
    w.carry(1, out);
    let promised = w.voters[1].node().machine().promised();
    assert_eq!(promised, w.voters[2].ballot());
    let refused = |w: &Cluster| w.voters[1].node().peer_stores().unwrap().counts;
    let before = refused(&w).refused_syncs;
    hears_of_another_store(&mut w, 1, number);
    w.peers.clear();
    w.flush(1);
    assert!(w.voters[1].node().by_frame());
    assert_eq!(label_of(&w, 1), label);
    assert_eq!(refused(&w).refused_syncs, before + 1);
}

/// It stopped after its promise row said that it is by command, and before the rows of
/// its log went. The rows are found again, and go once it starts.
#[test]
fn a_voter_that_stopped_as_it_left_its_log_drops_the_rest() {
    let mut w = bound_alone();
    let rows = frame_log(w.voters[1].node().applier()).expect("its log");
    let entries = rows.entries.len();
    w.down = None;
    let sent = w.voters[2].welcome(r(1));
    w.carry(2, sent);
    w.repair();
    let applier = w.voters[1].node().applier();
    let recovered = applier.store().recovered(epoch(), ViewBudget::default());
    let recovered = recovered.expect("rows");
    let executed = applier.store().application_base().execution_position;
    let promised = recovered.promise.as_ref().expect("a promise").promised;
    let config = replica_config(1, executed);
    let restored = frame_voter::restore(config, (promised, executed), rows, &recovered);
    let Ok(Restored::ByCommand(keys)) = restored else {
        panic!("{restored:?}");
    };
    let log = coord_consensus::frames::rows::log_key(epoch());
    assert_eq!(keys.last(), Some(&log), "it finds the others by that row");
    assert_eq!(keys.len(), entries + 1);
    let voters = (0..3).map(r).collect();
    let config = FollowerConfig {
        identity: identity(1),
        quorum: BallotConfiguration::c2_default(epoch(), promised, voters).unwrap(),
        genesis: ballot(),
        frontend: FRONTEND,
        capacity: 256,
    };
    let mut follower = recover_follower(config, recovered, executed);
    follower.set_left_rows(keys.clone());
    let deleted = |effects: Vec<coord_core::effect::Effect>| -> Vec<Vec<u8>> {
        let batches = effects.into_iter().filter_map(|e| match e {
            coord_core::effect::Effect::Persist(batch) => Some(batch.updates),
            _ => None,
        });
        batches
            .flatten()
            .map(|u| {
                assert!(u.value.is_none());
                u.key
            })
            .collect()
    };
    assert_eq!(deleted(follower.drop_parked()), Vec::<Vec<u8>>::new());
    let boot = coord_core::event::Event::Boot {
        incarnation: inc(),
        boot_id: BootId([9; 16]),
    };
    coord_core::machine::DeterministicMachine::step(&mut follower, boot);
    assert_eq!(deleted(follower.drop_parked()), keys);
    assert_eq!(deleted(follower.drop_parked()), Vec::<Vec<u8>>::new());
}

/// The same voter meets another frame ballot, whose log starts after more commands.
/// It pulls those and joins, also if it stops on its way.
#[test]
fn a_voter_goes_from_one_first_frame_ballot_to_another() {
    for restarts in [false, true] {
        let mut w = bound_alone();
        leads_by_frame(&mut w, 0, true);
        w.campaign(0);
        w.repair();
        w.submit(9, &[0, 2], false);
        w.settle();
        w.down = None;
        if restarts {
            // It has pulled what comes before the log, and has not joined it.
            for _ in 0..500 {
                w.flush(0);
                w.flush(2);
                if w.voters[1].owes_flush() {
                    let out = w.voters[1].flush().expect("flushed");
                    w.carry(1, out);
                    let out = w.voters[1].finish().expect("finished");
                    w.carry(1, out);
                    if w.executed(1).len() > 3 {
                        break;
                    }
                    let out = w.voters[1].follow_machine().expect("followed");
                    w.carry(1, out);
                } else if !w.deliver() {
                    w.says_again();
                }
            }
            assert!(w.voters[1].node().is_parked());
            assert!(w.executed(1).len() > 3);
            // It promised the other ballot. If not, its store would be damaged.
            let applier = w.voters[1].node().applier();
            let recovered = applier.store().recovered(epoch(), ViewBudget::default());
            let recovered = recovered.expect("rows");
            let promise = recovered.promise.clone().expect("a promise");
            let executed = applier.store().application_base().execution_position;
            for (promised, stands) in [(promise.promised, true), (promise.synced, false)] {
                let rows = frame_log(applier).expect("its log");
                let at = (promised, executed);
                let config = replica_config(1, executed);
                let voter = frame_voter::restore(config, at, rows, &recovered);
                assert_eq!(voter.is_ok(), stands);
            }
            w.restart(1);
            assert!(w.voters[1].node().by_frame());
        }
        w.repair();
        all_by_frame(&w, 0);
        assert_eq!(w.executed(1), w.executed(0));
        assert_eq!(w.executed(1).len(), 8);
        w.restart(1);
        w.submit(10, &ALL, false);
        w.repair();
        all_by_frame(&w, 0);
        assert_eq!(w.executed(1), w.executed(0));
    }
}

/// Voter `i` asks `donor` for what it lacks, as `coordd`'s pacer has it do.
fn catch_up(w: &mut Cluster, i: usize, donor: usize) {
    let mut pacer = coord_daemon::catch_up::Pacer::default();
    let mut now = std::time::Instant::now();
    for _ in 0..20 {
        if w.executed(i) == w.executed(donor) {
            return;
        }
        now += std::time::Duration::from_secs(2);
        let out = w.voters[i].catch_up(&mut pacer, now).expect("asked");
        w.carry(i, out);
        w.settle();
    }
}

/// Rule 13: the end of a configuration is the last command of its log. What a follower
/// took ahead of it, and what comes after it, is never executed, whoever leads.
#[test]
fn a_configuration_ends_with_the_last_command_of_its_log() {
    let mut w = Cluster::new();
    for sequence in 1..=12 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    // Only a leader ends its configuration, and only for a later one.
    w.end(1, to_epoch(2));
    w.end(0, to_epoch(1));
    let two = ConfigurationEpoch::new(2).unwrap();
    let three = ConfigurationEpoch::new(3).unwrap();
    w.end(
        0,
        Transition {
            from: two,
            to: three,
            ..to_epoch(3)
        },
    );
    // Its entry would not say that it acknowledges a request.
    let out = w.voters[0].propose_service(&end_frame(to_epoch(2), 1));
    w.carry(0, out.expect("driven"));
    assert!(!w.is_ended(0));
    w.settle();
    assert_eq!(w.executed(0).len(), 12);
    assert!(ALL.iter().all(|i| w.log_end(*i).is_none()));

    w.submit(13, &[1, 2], false);
    w.end(0, to_epoch(2));
    w.submit(14, &ALL, false);
    w.end(0, to_epoch(3));
    w.repair();
    w.submit(15, &ALL, false);
    w.repair();
    let end = w.log_end(0).expect("it ended");
    assert_eq!(end.transition(), to_epoch(2));
    assert_eq!(
        end.place().position.get(),
        14,
        "a bootstrap, and 13 commands"
    );
    for i in ALL {
        assert_eq!(w.executed(i).len(), 13, "voter {i}");
        assert_eq!(
            w.executed(i)[..12],
            (1..=12).map(command).collect::<Vec<_>>()
        );
        assert_eq!(w.log_end(i), Some(end), "voter {i}");
    }
    w.same_state();
    assert!((13..=15).all(|n| !w.released.contains_key(&command(n))));

    // The next configuration may have written since, so this one answers no read. The
    // read is of a request that nobody has seen, which the leader answered before.
    w.read_at_leader(20);
    w.settle();
    w.pump();
    let reason = ReadRefusal::NotLeading;
    assert_eq!(w.reads, [ReadOutcomeV1::Refused { reason }]);

    // Nor does it go on after a restart, or with another leader.
    for i in ALL {
        w.restart(i);
    }
    w.campaign(1);
    w.repair();
    assert!(w.voters[1].leads());
    w.submit(16, &ALL, false);
    w.end(1, to_epoch(3));
    w.repair();
    for i in ALL {
        assert_eq!(w.log_end(i), Some(end), "voter {i}");
        assert_eq!(w.executed(i).len(), 13, "voter {i}");
    }
}

/// Rule 13, for a domain on its way to its first frame ballot. The end in a log that no
/// majority installed was not decided, and stays there when its voter leaves that log:
/// in a ballot by command, or in another first frame ballot, others would come after it.
#[test]
fn an_end_that_was_not_decided_stays_in_its_log() {
    for (by_frame, reports, restarts) in [
        (false, false, false),
        (false, false, true),
        (false, true, false),
        (false, true, true),
        (true, false, false),
        (true, false, true),
        (true, true, false),
        (true, true, true),
    ] {
        let mut w = bound_alone();
        w.end(1, to_epoch(2));
        w.flush(1);
        w.peers.clear();
        assert!(w.is_ended(1));
        if restarts {
            w.restart(1);
            assert!(w.is_ended(1));
        }
        if !reports {
            // It leaves its log for the others' ballot, and then votes in the next one.
            w.down = None;
            let sent = w.voters[2].welcome(r(1));
            w.carry(2, sent);
            w.repair();
            assert!(!w.voters[1].node().by_frame());
            if restarts {
                w.restart(1);
            }
        }
        // It's one of the two that the candidate counts.
        w.down = Some(2);
        leads_by_frame(&mut w, 0, by_frame);
        w.campaign(0);
        w.repair();
        assert!(w.voters[0].leads());
        assert_eq!(w.voters[0].node().by_frame(), by_frame);
        catch_up(&mut w, 1, 0);
        w.repair();
        for sequence in 9..=12 {
            w.submit(sequence, &[0, 1], false);
            w.settle();
        }
        w.down = None;
        w.repair();
        catch_up(&mut w, 2, 0);
        for i in ALL {
            assert_eq!(w.executed(i), w.executed(0), "voter {i}");
            // Only voter 1 has the fourth, and what it reports it doesn't lose.
            assert_eq!(w.executed(i).len(), 12, "voter {i}");
            assert_eq!(w.log_end(i), None, "voter {i}");
            assert!(!w.is_ended(i), "voter {i}");
        }

        // The same end can still be ordered, where nothing comes after it.
        for i in ALL {
            leads_by_frame(&mut w, i, true);
        }
        w.campaign(0);
        w.repair();
        all_by_frame(&w, 0);
        w.end(0, to_epoch(2));
        w.submit(13, &ALL, false);
        w.repair();
        let end = w.log_end(0).expect("it ended");
        assert_eq!(end.transition(), to_epoch(2));
        for i in ALL {
            assert_eq!(w.log_end(i), Some(end), "voter {i}");
            assert_eq!(w.executed(i).len(), 13, "voter {i}");
        }
        w.same_state();
    }
}

/// Other voters go on from the end of a configuration: each installs the state that a
/// majority of the old ones report there, which one that is behind can't hold up. They
/// start by command, and go on by frame in a log of their own.
#[test]
fn the_next_configuration_goes_on_from_the_end_of_the_last() {
    use coord_checkpoint::{
        TerminalInstallV1, activate_successor, record_local_install, select_certificate,
    };
    use coord_consensus::handoff::seal;
    use coord_consensus::quorum::EpochVoters;
    use coord_store_api::engine::{LocalEngine as _, SnapshotSource as _};

    let mut w = Cluster::new_by_command();
    for sequence in 1..=3 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    // A per-command ballot has no log to end.
    w.end(0, to_epoch(2));
    w.settle();
    assert_eq!(w.executed(0).len(), 3);
    w.down = Some(2);
    w.campaign(1);
    w.repair();
    for sequence in 4..=20 {
        w.submit(sequence, &[0, 1], false);
        w.settle();
    }
    w.end(1, to_epoch(2));
    w.repair();
    assert!(w.log_end(2).is_none());

    let transition = to_epoch(2);
    let old = EpochVoters::new(epoch(), (0..3).map(r).collect()).unwrap();
    let old_ids = [r(0), r(1)];
    let ends = [0, 1].map(|i| w.log_end(i).expect("it ended"));
    assert_eq!(ends[0], ends[1]);
    let artifact = exported(w.voters[1].node().applier());
    EPOCH.set(2);
    let successors: BTreeMap<_, _> = (0..3).map(|i| (r(i), inc())).collect();
    let reports = [0, 1].map(|i| {
        let gated = w.voters[i].node().applier().read_view().unwrap();
        let limits = coord_checkpoint::ExportLimits::default();
        let state = ends[i].terminal_state(gated.view(), ORIGIN, &limits, successors.clone());
        (old_ids[i], state.expect("a state root"))
    });
    let stances = [0, 1].map(|i| ends[i].stance(old_ids[i]));
    let sealed = seal(&old, transition, &stances).expect("a majority ended");
    let certificate = select_certificate(&old, &sealed, &reports).expect("they agree");

    let engines: Vec<_> = (0..3).map(|i| installed_engine(r(i), &artifact)).collect();
    let installs = engines.iter().map(|engine| {
        let view = engine.reader().snapshot().unwrap();
        let update = record_local_install(&certificate, &view).expect("the certified state");
        TerminalInstallV1::decode(&update.value.unwrap()).unwrap()
    });
    let installs: Vec<_> = installs.collect();
    activate_successor(&certificate, &installs).expect("all of them have it");

    let mut w = Cluster::over(engines);
    assert_eq!(w.executed(0).len(), 21);
    assert_eq!(w.leader(), None);
    w.campaign(0);
    w.settle();
    // A client that heard no answer from the last configuration asks this one again.
    w.submit(5, &ALL, false);
    for sequence in 21..=23 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    assert!(w.voters[0].leads() && !w.voters[0].node().by_frame());
    assert_eq!(w.executed(2).len(), 24);
    w.campaign(1);
    w.repair();
    for sequence in 24..=40 {
        w.submit(sequence, &ALL, false);
        w.settle();
    }
    all_by_frame(&w, 1);
    assert!(log_start(&w, 1) > ends[1].place().position);
    // What the last one ended for is not taken for this one's end.
    assert!(ALL.iter().all(|i| w.log_end(*i).is_none()));
    for i in ALL {
        w.restart(i);
    }
    w.campaign(2);
    w.repair();
    w.submit(41, &ALL, false);
    w.settle();
    all_by_frame(&w, 2);
    let after: Vec<_> = (21..=41).map(command).collect();
    assert!(w.executed(2).ends_with(&after));
    // It ends as the last one did.
    w.end(2, to_epoch(3));
    w.repair();
    let end = w.log_end(2).expect("it ended");
    assert!(ALL.iter().all(|i| w.log_end(*i) == Some(end)));
    w.same_state();
}
