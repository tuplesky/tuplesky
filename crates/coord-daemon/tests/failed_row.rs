//! A follower's failed row and the execution over it, on `coordd`'s
//! storage path (#349 option C, task-d124's "Not here").
//!
//! task-d124 asserts, in debug builds, that no execution goes durable over
//! a row whose batch failed and was not written again
//! (`CommandTable::executions_durable_except`). Option C would harden the
//! follower to write such a row again before the execution can be
//! durable, which matters only where a batch holding a command's newest
//! row fails and the queue behind it goes on. These tests drive a voter
//! on the journal-first store `coordd` serves with
//! (`JournaledDomain` over a scripted journal), lowering in groups as
//! `coordd` does, through each way a protocol batch fails there:
//!
//! * the append that holds the commit row fails definitely: the group and
//!   the queue behind it fail, the execution group with them, and the
//!   voter stops;
//! * the store is fenced above the voter's ballot (a promise that failed)
//!   and refuses the commit row at submit: the command's execution is
//!   refused too, or never staged, and nothing of it is journaled.
//!
//! In neither does an execution over the failed row reach the journal.

use std::collections::{BTreeSet, VecDeque};

use coord_collector::wire::{SubmitV1, submit_frame};
use coord_consensus::{
    BallotConfiguration, ConfigurationIdentity, Follower, FollowerConfig, Leader, LeaderConfig,
    LearningMode, ProtocolMessage, ReplicaRole,
};
use coord_core::effect::{BootId, PeerId};
use coord_core::event::PeerProvenance;
use coord_core::outbox::BarrierAllocator;
use coord_daemon::DriveError;
use coord_daemon::mailbox::{Ingress, IngressBudget};
use coord_daemon::node::{Machine, Node, Outbound};
use coord_daemon::voter::{Origin, Voter};
use coord_journal_api::stream::ShardId;
use coord_membership::genesis::{GenesisManifest, VoterSeed};
use coord_membership::membership::Membership;
use coord_state::policy::{Action as PolicyAction, KeyInterval, PolicyRule};
use coord_storage::journaled::{JournalLimits, JournaledStore, Submission, TransitionKind};
use coord_storage::policy::{bootstrap_session, rule_update};
use coord_storage::{Applier, GroupLimits, JournaledDomain, Persistence, StoreWorker};
use coord_store_testkit::journal::{AppendScript, ModelJournal};
use coord_store_testkit::model::ModelEngine;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition,
    NamespaceId, PolicyRuleId, PrincipalId, ReplicaId, ReplicaIncarnation, RequestSequence,
    SessionId, StoreInstanceId,
};
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::wire_v1::{PeerRole, RequestV1};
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

type Worker = StoreWorker<ModelEngine>;
type Journaled = JournaledDomain<ModelJournal, ModelEngine>;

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
        store: StoreInstanceId(r(me).0),
        role: ReplicaRole::Voter,
    }
}

/// Three voters, fast set {0, 1}: the journaled voter 1 is in it.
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

fn worker_applier(boot: BootId) -> Applier<Worker> {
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

fn machine(me: u8, bootstrapped: ExecutionPosition) -> Machine {
    if me == 0 {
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
    }
}

fn booted<P: Persistence>(me: u8, boot: BootId, node: Node<P>) -> Voter<P> {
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

fn worker_voter(me: u8) -> Voter<Worker> {
    let boot = BootId([me + 1; 16]);
    let applier = worker_applier(boot);
    let at = applier.store().application_base().execution_position;
    booted(me, boot, Node::new(machine(me, at), applier, FRONTEND))
}

/// Voter 1 as `coordd` runs it: journal first, lowering in groups.
fn journaled_voter() -> Voter<Journaled> {
    let boot = BootId([2; 16]);
    let applier = journaled_applier(boot, r(1));
    let at = applier.store().application_base().execution_position;
    let mut node = Node::new(machine(1, at), applier, FRONTEND);
    node.lower_in_groups();
    booted(1, boot, node)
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

fn put(sequence: u64) -> LogicalRequest {
    let mut logical = LogicalRequest::new(
        NS,
        CanonicalOperation::Put(PutOp {
            key: b"k".to_vec(),
            value: format!("v{sequence}").into_bytes(),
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

/// One `Submit` frame, as a collector puts it on the wire.
fn submission(sequence: u64) -> coord_types::wire_v1::Frame {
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
    })
    .expect("submit frame");
    let mut reader = coord_types::wire_v1::FrameReader::new();
    reader.push(&bytes).expect("bounded");
    reader.next_frame().expect("well formed").expect("complete")
}

/// Voters 0 (the leader) and 2 on the strict worker, voter 1 on the
/// journal. What they tell the collector is dropped: a follower learns
/// from its peers' frames.
struct Cluster {
    a: Voter<Worker>,
    b: Voter<Journaled>,
    c: Voter<Worker>,
    peers: VecDeque<(u8, PeerProvenance, Vec<u8>)>,
}

impl Cluster {
    fn new() -> Self {
        Cluster {
            a: worker_voter(0),
            b: journaled_voter(),
            c: worker_voter(2),
            peers: VecDeque::new(),
        }
    }

    fn provenance(i: u8) -> PeerProvenance {
        PeerProvenance::from_local_voter(r(i), inc())
    }

    fn carry(&mut self, from: u8, out: Outbound) {
        for (to, frame) in out.peer {
            self.peers
                .push_back((to.replica.0[0], Self::provenance(from), frame));
        }
    }

    /// Submit `sequence` to every voter.
    fn submit(&mut self, sequence: u64) -> Result<(), DriveError> {
        let frame = submission(sequence);
        let out = self
            .a
            .on_submission(PeerRole::Frontend, &frame, Origin::Connection(7))?
            .expect("admitted");
        self.carry(0, out);
        let out = self
            .c
            .on_submission(PeerRole::Frontend, &frame, Origin::Connection(7))?
            .expect("admitted");
        self.carry(2, out);
        let out = self
            .b
            .on_submission(PeerRole::Frontend, &frame, Origin::Connection(7))?
            .expect("admitted");
        self.carry(1, out);
        Ok(())
    }

    /// Voter 1's turn, as `coordd` takes it: stage the ready commands with
    /// the queued protocol batches into one append, then materialize.
    fn turn_b(&mut self) -> Result<bool, DriveError> {
        let mut out = self.b.flush()?;
        out.absorb(self.b.finish()?);
        let moved = !out.is_empty();
        self.carry(1, out);
        Ok(moved)
    }

    /// Deliver frames and take turns until nothing moves. Voter 1's
    /// errors come back; the others' are bugs.
    fn settle(&mut self) -> Result<(), DriveError> {
        self.settle_until(|_| false).map(|_| ())
    }

    /// [`Cluster::settle`], stopped before voter 1's turn once `ready`
    /// holds of it. Whether it stopped there.
    fn settle_until(
        &mut self,
        ready: impl Fn(&Voter<Journaled>) -> bool,
    ) -> Result<bool, DriveError> {
        for _ in 0..64 {
            let mut moved = false;
            while let Some((to, prov, frame)) = self.peers.pop_front() {
                moved = true;
                match to {
                    0 => {
                        let out = self.a.on_peer(prov, frame).expect("voter 0");
                        self.carry(0, out);
                    }
                    2 => {
                        let out = self.c.on_peer(prov, frame).expect("voter 2");
                        self.carry(2, out);
                    }
                    _ => {
                        let out = self.b.on_peer(prov, frame)?;
                        self.carry(1, out);
                    }
                }
            }
            let out = self.a.execute().expect("voter 0 executes");
            moved |= !out.is_empty();
            self.carry(0, out);
            let out = self.c.execute().expect("voter 2 executes");
            moved |= !out.is_empty();
            self.carry(2, out);
            if ready(&self.b) {
                return Ok(true);
            }
            moved |= self.turn_b()?;
            if !moved {
                return Ok(false);
            }
        }
        panic!("the cluster did not settle");
    }

    fn script_b(&mut self, script: AppendScript) {
        self.b
            .node_mut()
            .applier_mut()
            .store_mut()
            .store_mut()
            .journal_mut()
            .expect("no append out")
            .script_append(script);
    }

    /// Voter 1's journal: its durable sequence.
    fn durable_b(&self) -> u64 {
        self.b
            .node()
            .applier()
            .store()
            .store()
            .frontiers(DOMAIN)
            .expect("attached")
            .durable()
            .get()
    }

    /// Voter 1's projection: what its store holds executed.
    fn materialized_b(&self) -> ExecutionPosition {
        self.b
            .node()
            .applier()
            .store()
            .store()
            .materialized_frontier(DOMAIN)
            .expect("attached")
            .execution_position
    }

    fn executed_b(&self) -> ExecutionPosition {
        self.b.node().machine().executed_through()
    }
}

/// One command through all three voters, voter 1's journal included.
fn warmed() -> Cluster {
    let mut cluster = Cluster::new();
    cluster.submit(1).expect("submitted");
    cluster.settle().expect("settled");
    let leader = cluster.a.node().machine().executed_through();
    assert!(leader > ExecutionPosition::ZERO);
    assert_eq!(cluster.executed_b(), leader, "voter 1 executed command 1");
    assert_eq!(cluster.materialized_b(), leader, "and stored it");
    cluster
}

fn follower_b(cluster: &Cluster) -> &Follower {
    let Machine::Follower(f) = cluster.b.node().machine() else {
        panic!("voter 1 follows");
    };
    f
}

/// A protocol batch and the execution group staged behind it share an
/// append, which fails definitely: the group fails with the batch, and
/// the voter stops rather than serve on. Two guards say so, either alone
/// enough: `Node::lower_once` on the group's failed barrier, and the
/// applier's own `ApplyError::GroupLost`. A restart resumes from the
/// journal, which holds neither.
///
/// This is the shape of every journal failure `coordd` meets: the store
/// fails the whole group and drops what is queued behind it
/// (`JournaledStore::complete_group`, and `reconcile` for an append found
/// absent), so an execution group submitted after a failed row never
/// becomes durable without it.
#[test]
fn a_row_and_the_execution_group_behind_it_fail_together_and_the_voter_stops() {
    let mut cluster = warmed();
    cluster.submit(2).expect("submitted");
    let ready = cluster
        .settle_until(|b| {
            let Machine::Follower(f) = b.node().machine() else {
                panic!("voter 1 follows");
            };
            f.next_executable() == Some(command(2))
        })
        .expect("settled");
    assert!(ready, "voter 1 learned command 2 decided");
    // A protocol batch queued ahead of the execution: voter 1's own row
    // for the next command, which the collector hands it now.
    let out = cluster
        .b
        .on_submission(PeerRole::Frontend, &submission(3), Origin::Connection(7))
        .expect("stepped")
        .expect("admitted");
    drop(out);
    assert!(cluster.b.queued() > 0, "a protocol batch is queued");
    let durable = cluster.durable_b();
    let stored = cluster.materialized_b();
    let executed = cluster.executed_b();

    cluster.script_b(AppendScript::DefinitelyNotCommitted);
    match cluster.turn_b() {
        Err(DriveError::Engine(said)) => {
            assert!(said.contains("execution group"), "{said}");
        }
        other => panic!("voter 1 served on past a lost execution group: {other:?}"),
    }
    assert!(
        cluster.executed_b() > executed,
        "command 2 was executed in the turn, behind the batch"
    );
    assert_eq!(cluster.durable_b(), durable, "the append journaled nothing");
    assert_eq!(cluster.materialized_b(), stored, "and stored nothing");
    assert_eq!(cluster.b.queued(), 0, "nothing queued goes on");
}

/// A follower whose promise failed is back at its ballot, below the
/// promise its store is fenced at. Every batch it makes is refused at
/// submit and fails its barrier, and it serves on; it journals nothing,
/// so no execution can be durable over a row it was refused. The others
/// decide and execute the next command without it.
///
/// The fence journals what was queued before it, and the promise's
/// failure, a journal failure, dropped the queue, so nothing submitted
/// under the old ballot is left to go on. An execution it reached here
/// would be refused at submit too, and stop it (`DriveError::Fenced`).
#[test]
fn a_follower_below_its_fence_journals_nothing_over_the_rows_it_was_refused() {
    let mut cluster = warmed();
    let candidate = Ballot {
        epoch: epoch(),
        number: 1,
        leader: r(2),
    };
    // Voter 2's campaign reaches voter 1 alone, and the append that would
    // journal voter 1's promise fails.
    cluster.script_b(AppendScript::DefinitelyNotCommitted);
    let out = cluster
        .b
        .on_peer(
            Cluster::provenance(2),
            ProtocolMessage::NewLeader {
                ballot: candidate,
                executed: cluster.c.node().machine().executed_through(),
                store: StoreInstanceId(r(2).0),
            }
            .encode(),
        )
        .expect("a failed promise is a storage fact");
    assert!(
        out.peer.iter().all(|(_, f)| !matches!(
            ProtocolMessage::decode(f),
            Ok(ProtocolMessage::Promise { .. })
        )),
        "a promise went out that is not durable"
    );
    cluster.b.follow_machine().expect("followed");
    assert_eq!(
        cluster.b.ballot(),
        ballot(),
        "voter 1 went back to its ballot"
    );
    assert!(
        cluster
            .b
            .node()
            .applier()
            .store()
            .store()
            .fenced_at(DOMAIN)
            .is_some_and(|fence| fence.number == candidate.number),
        "its store stays fenced at the promise"
    );
    assert_eq!(cluster.b.queued(), 0, "nothing queued under the old ballot");

    let durable = cluster.durable_b();
    let executed = cluster.executed_b();
    let refused = cluster.b.node().fenced;
    let leader = cluster.a.node().machine().executed_through();
    cluster
        .submit(2)
        .expect("voter 1 takes the request and serves on");
    cluster.settle().expect("voter 1 serves on");
    assert!(
        cluster.a.node().machine().executed_through() > leader,
        "the others decided and executed command 2"
    );
    assert!(
        cluster.b.node().fenced > refused,
        "voter 1's rows were refused"
    );
    assert_eq!(cluster.durable_b(), durable, "voter 1 journaled nothing");
    assert_eq!(cluster.executed_b(), executed, "nor executed command 2");
    assert_ne!(
        follower_b(&cluster).next_executable(),
        Some(command(2)),
        "nor holds it ready over a row it was refused"
    );
}

/// The store of a voter whose promise failed stays fenced at it, above the voter's
/// ballot. The Sync of a frame ballot that it heard no question of is that question too:
/// the promise goes under the new ballot, and the store takes it.
#[test]
fn a_frame_sync_that_was_not_asked_about_is_promised_above_the_fence() {
    let mut cluster = warmed();
    let rules = coord_daemon::node::FrameRules {
        takes_part: true,
        leads: false,
    };
    cluster.b.node_mut().set_frame_rules(rules);
    let candidate = |number| Ballot {
        epoch: epoch(),
        number,
        leader: r(2),
    };
    let executed = cluster.c.node().machine().executed_through();
    let store = StoreInstanceId(r(2).0);
    cluster.script_b(AppendScript::DefinitelyNotCommitted);
    let asks = ProtocolMessage::NewLeader {
        ballot: candidate(1),
        executed,
        store,
    };
    let from = Cluster::provenance(2);
    cluster.b.on_peer(from, asks.encode()).expect("heard");
    cluster.b.follow_machine().expect("followed");
    assert_eq!(cluster.b.ballot(), ballot());

    let refused = cluster.b.node().fenced;
    let start = coord_consensus::frames::replica::start_of(&DOMAIN, executed);
    let counted = [1u8, 2].map(|i| {
        let counted = coord_consensus::CountedStore {
            incarnation: ReplicaIncarnation::ZERO,
            store: StoreInstanceId(r(i).0),
        };
        (r(i), counted)
    });
    let sync = ProtocolMessage::FrameLog(coord_consensus::frames::wire::FrameMessage::Sync {
        ballot: candidate(2),
        source: ballot(),
        start,
        through: start,
        counted: counted.into(),
    });
    let from = Cluster::provenance(2);
    cluster.b.on_peer(from, sync.encode()).expect("heard");
    cluster.settle().expect("it goes on");
    assert_eq!(cluster.b.node().fenced, refused, "a row was refused");
    assert_eq!(cluster.b.ballot(), candidate(2));
}
