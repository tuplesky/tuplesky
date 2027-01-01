//! task-26 acceptance: learned outcomes survive a lost leader and lost
//! volatile commit notifications; competing recovery, delayed replies and
//! same-boot old effects cannot establish divergence; permuted reports
//! give the same selection; a crash after the Sync was bound republishes
//! the same result and never reselects under the same ballot.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

mod witness;

use coord_consensus::{
    AppliedOutcome, BallotConfiguration, CommandRecord, ConfigurationIdentity, Follower,
    FollowerConfig, FollowerRejection, Leader, LeaderConfig, PageError, Phase, ProtocolMessage,
    RecoveryError, RecoveryReport, ReplicaRole, SyncDecision, decode_dependency, decode_promise,
    decode_sync, select,
};
use coord_core::capability::{
    AdmissionReceipt, AttestedAdmission, EstablishedResult, VerifierToken,
};
use coord_core::effect::{BarrierId, BootId, Effect, PeerId, PersistBatch};
use coord_core::event::{
    AdmittedRequest, AuthenticatedPeerMessage, Event, PeerProvenance, StorageError, StorageEvent,
};
use coord_core::machine::DeterministicMachine;
use coord_sim::storage::StorageModel;
use coord_store_api::registry::Collection;
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::wire_v1::{MessageV1, RequestV1};
use coord_types::{CommandId, RetryKey};
use witness::{Decision, ExecutedAs, Recorded};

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
    identity_among(me, 3)
}

/// Voter `me`'s identity in a domain of `voters` voters.
fn identity_among(me: u8, voters: u8) -> ConfigurationIdentity {
    ConfigurationIdentity {
        cluster: ClusterId([1; 16]),
        domain: DomainId([2; 16]),
        epoch: epoch(),
        voters: (0..voters).map(r).collect(),
        replica: r(me),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
        store: coord_types::ids::StoreInstanceId(r(me).0),
        role: ReplicaRole::Voter,
    }
}

fn quorum(b: Ballot) -> BallotConfiguration {
    quorum_among(b, 3)
}

/// Ballot `b`'s configuration in a domain of `voters` voters.
fn quorum_among(b: Ballot, voters: u8) -> BallotConfiguration {
    BallotConfiguration::c2_default(epoch(), b, (0..voters).map(r).collect()).unwrap()
}

#[allow(clippy::large_enum_variant)]
enum Role {
    Leader(Leader),
    Follower(Follower),
}

struct Node {
    role: Option<Role>,
    storage: StorageModel,
    inbox: VecDeque<(ReplicaId, Vec<u8>)>,
    established: Vec<EstablishedResult>,
    released: Vec<coord_core::capability::ReleasedResult>,
    executed: Vec<CommandId>,
    /// Each command executed, with whether the machine had it execute as
    /// a decided nothing (`executes_as_nothing`), read just before
    /// `applied`: the decision the daemon chooses its apply path by. The
    /// harness's outcome is the same either way, and the record may be
    /// gone afterwards (Astra on #340).
    executed_as: Vec<(CommandId, bool)>,
    alive: bool,
    boot: u8,
}

impl Node {
    fn step(&mut self, e: Event) -> Vec<Effect> {
        match self.role.as_mut().unwrap() {
            Role::Leader(m) => m.step(e),
            // The rows of commands it executed and forgot that the
            // follower wants are read from its durable rows, as `coordd`
            // reads them (task-d77, task-d121).
            Role::Follower(m) => {
                let mut effects = m.step(e);
                loop {
                    let wanted = m.executed_rows_wanted();
                    if wanted.is_empty() {
                        break effects;
                    }
                    let rows: BTreeMap<CommandId, CommandRecord> =
                        dependency_rows(&self.storage).into_iter().collect();
                    effects.extend(
                        m.executed_rows(wanted.into_iter().map(|c| (c, rows.get(&c).cloned()))),
                    );
                }
            }
        }
    }
    fn follower(&self) -> &Follower {
        match self.role.as_ref().unwrap() {
            Role::Follower(f) => f,
            Role::Leader(_) => panic!("leader"),
        }
    }
    fn follower_mut(&mut self) -> &mut Follower {
        match self.role.as_mut().unwrap() {
            Role::Follower(f) => f,
            Role::Leader(_) => panic!("leader"),
        }
    }
    fn next_executable(&self) -> Option<CommandId> {
        match self.role.as_ref().unwrap() {
            Role::Leader(m) => m.next_executable(),
            Role::Follower(m) => m.next_executable(),
        }
    }
    fn executed_through(&self) -> ExecutionPosition {
        match self.role.as_ref().unwrap() {
            Role::Leader(m) => m.executed_through(),
            Role::Follower(m) => m.executed_through(),
        }
    }
    fn executes_as_nothing(&self, c: &CommandId) -> bool {
        match self.role.as_ref().unwrap() {
            Role::Leader(m) => m.executes_as_nothing(c),
            Role::Follower(m) => m.executes_as_nothing(c),
        }
    }
    fn applied(&mut self, c: CommandId, o: &AppliedOutcome) -> Vec<Effect> {
        match self.role.as_mut().unwrap() {
            Role::Leader(m) => m.applied(c, o).unwrap(),
            Role::Follower(m) => m.applied(c, o).unwrap(),
        }
    }
}

struct Cluster {
    nodes: Vec<Node>,
    seed: u64,
    /// (from, to) pairs whose frames are dropped.
    cut: Vec<(u8, u8)>,
    /// Sync frames between these pairs are dropped (everything else flows).
    drop_sync: Vec<(u8, u8)>,
    /// Nodes that do not fetch the payloads they lack.
    no_fetch: Vec<usize>,
    /// Nodes that execute nothing while listed.
    no_execute: Vec<usize>,
    /// (from, to) pairs whose acknowledgements are dropped.
    drop_acks: Vec<(u8, u8)>,
    /// (from, to) pairs whose proposals are dropped.
    drop_proposals: Vec<(u8, u8)>,
    /// (from, to) pairs whose commit frontiers (`Committed`) are dropped.
    drop_committed: Vec<(u8, u8)>,
    /// Voters sent a copy of every other voter's adoption acknowledgement
    /// (`SlowAck`), as a voter of a build before task-d74 sent it to
    /// every voter.
    copy_acks_to: Vec<u8>,
    /// (from, to) pairs whose next report page is dropped, once each.
    drop_pages: Vec<(u8, u8)>,
    /// The voters' table capacity.
    capacity: usize,
    /// How many voters the domain has.
    voters: u8,
    frontend: Vec<(ReplicaId, ProtocolMessage)>,
    /// Every payload ask sent: who asked, and for what.
    asks: Vec<(usize, Vec<CommandId>)>,
    /// Every payload answer sent: (from, to).
    payloads_sent: Vec<(usize, u8)>,
    /// What each voter's campaign read of its whole selection once it was
    /// made, taken when it won (`Follower::campaign_selection_reads`).
    selection_reads: Vec<u64>,
    /// Every proposal sent: (from, to).
    proposals_sent: Vec<(usize, u8)>,
    /// Senders whose frames are parked rather than delivered, until
    /// [`Cluster::deliver_parked`].
    hold_from: Vec<u8>,
    /// Frames parked: (to, from, frame).
    parked: Vec<(usize, ReplicaId, Vec<u8>)>,
    /// Every proposal sent: (from, to, command).
    proposed: Vec<(usize, u8, CommandId)>,
    /// A leader whose first batch for a proposal of one of these commands
    /// that it has not published yet is refused, definitely: (leader,
    /// commands). Cleared once it fires.
    reject_unpublished: Option<(usize, Vec<CommandId>)>,
    /// Fail, once, the next batch of this node that deletes a payload
    /// row (task-d121).
    fail_payload_delete: Option<usize>,
    /// Fail, once, the next batch of this node that puts a payload row
    /// (task-d121, #328 review).
    fail_payload_put: Option<usize>,
    /// Fail, once, the next batch of this node that writes a dependency
    /// row of this command (task-d121, #328 review).
    fail_row_of: Option<(usize, CommandId)>,
    /// Fail every batch of this node that deletes a payload row while it
    /// follows (task-d121, #327 review A1): what a follower writes again
    /// fails, so only what it writes once it leads can land.
    fail_follower_payload_deletes: Option<usize>,
    /// The command whose batch `reject_unpublished` refused.
    rejected: Option<CommandId>,
    /// Whether `settle` runs in turns, as the daemon's loop does lowering
    /// in groups: a node takes every frame queued for it in one turn, and
    /// a leader announces its commit frontier once, at the turn's end
    /// (`Leader::set_frontier_at_turn_end`).
    turns: bool,
    /// `Committed` frames each (leader, voter) pair was sent in the
    /// current turn.
    committed_this_turn: BTreeMap<(usize, u8), usize>,
    /// The most `Committed` frames one voter was sent in one turn.
    most_committed_a_turn: usize,
    /// Every `Committed` frame sent.
    committed_sent: usize,
    /// Each (leader, voter) pair's proposals not yet answered: sent, and
    /// no acknowledgement of the voter's for them delivered to the leader.
    unanswered: BTreeMap<(usize, u8), BTreeSet<CommandId>>,
    /// The most proposals one voter had unanswered at once.
    most_unanswered: usize,
}

/// How many rounds `Cluster::settle` runs before it calls the cluster
/// stuck. Far more than any test here needs to converge.
const SETTLE_STEPS: u32 = 100_000;

fn boot_event(boot: u8) -> Event {
    Event::Boot {
        boot_id: BootId([boot; 16]),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
    }
}

impl Cluster {
    fn new(seed: u64) -> Self {
        Self::with_capacity(seed, 32)
    }

    /// A cluster whose voters' tables hold `capacity` commands.
    fn with_capacity(seed: u64, capacity: usize) -> Self {
        Self::with_voters(seed, capacity, 3)
    }

    /// The same, with `voters` voters.
    fn with_voters(seed: u64, capacity: usize, voters: u8) -> Self {
        let identity = |me| identity_among(me, voters);
        let quorum = |b| quorum_among(b, voters);
        let mut nodes = Vec::new();
        for me in 0..voters {
            let role = if me == 0 {
                Role::Leader(Leader::new(
                    LeaderConfig {
                        identity: identity(0),
                        quorum: quorum(ballot(0, 0)),
                        genesis: ballot(0, 0),
                        frontend: FRONTEND,
                        capacity,
                    },
                    None,
                    ExecutionPosition::ZERO,
                ))
            } else {
                Role::Follower(Follower::new(FollowerConfig {
                    identity: identity(me),
                    quorum: quorum(ballot(0, 0)),
                    genesis: ballot(0, 0),
                    frontend: FRONTEND,
                    capacity,
                }))
            };
            let mut node = Node {
                role: Some(role),
                storage: StorageModel::default(),
                inbox: VecDeque::new(),
                established: Vec::new(),
                released: Vec::new(),
                executed: Vec::new(),
                executed_as: Vec::new(),
                alive: true,
                boot: 1,
            };
            node.step(boot_event(1));
            nodes.push(node);
        }
        Cluster {
            nodes,
            seed,
            cut: Vec::new(),
            drop_sync: Vec::new(),
            drop_pages: Vec::new(),
            no_fetch: Vec::new(),
            no_execute: Vec::new(),
            drop_acks: Vec::new(),
            drop_proposals: Vec::new(),
            drop_committed: Vec::new(),
            copy_acks_to: Vec::new(),
            capacity,
            voters,
            frontend: Vec::new(),
            asks: Vec::new(),
            payloads_sent: Vec::new(),
            selection_reads: vec![0; usize::from(voters)],
            proposals_sent: Vec::new(),
            hold_from: Vec::new(),
            parked: Vec::new(),
            proposed: Vec::new(),
            reject_unpublished: None,
            fail_payload_delete: None,
            fail_payload_put: None,
            fail_row_of: None,
            fail_follower_payload_deletes: None,
            rejected: None,
            turns: false,
            committed_this_turn: BTreeMap::new(),
            most_committed_a_turn: 0,
            committed_sent: 0,
            unanswered: BTreeMap::new(),
            most_unanswered: 0,
        }
    }

    fn rand(&mut self) -> u64 {
        self.seed ^= self.seed << 13;
        self.seed ^= self.seed >> 7;
        self.seed ^= self.seed << 17;
        self.seed
    }

    fn handle(&mut self, i: usize, effects: Vec<Effect>) {
        for e in effects {
            match e {
                Effect::Persist(batch) => {
                    let barrier = batch.barrier;
                    let deletes_payload = batch
                        .updates
                        .iter()
                        .any(|u| u.collection == Collection::PayloadV1.id() && u.value.is_none());
                    let puts_payload = batch
                        .updates
                        .iter()
                        .any(|u| u.collection == Collection::PayloadV1.id() && u.value.is_some());
                    let writes_row_of = |c: &CommandId| {
                        batch.updates.iter().any(|u| {
                            u.collection == Collection::ProtocolV1.id()
                                && u.key.len() == 41
                                && u.key[8] == 0x01
                                && u.key[9..] == c.0.0[..]
                                && u.value.is_some()
                        })
                    };
                    let fails_row = self
                        .fail_row_of
                        .is_some_and(|(n, c)| n == i && writes_row_of(&c));
                    let fails_put = puts_payload && self.fail_payload_put == Some(i);
                    if fails_put || fails_row {
                        if fails_put {
                            self.fail_payload_put = None;
                        } else {
                            self.fail_row_of = None;
                        }
                        let more = self.nodes[i].step(Event::Storage(StorageEvent::Failed {
                            barrier_id: barrier,
                            error: coord_core::event::StorageError::NoSpace,
                        }));
                        self.handle(i, more);
                        continue;
                    }
                    let following = matches!(self.nodes[i].role, Some(Role::Follower(_)));
                    if deletes_payload
                        && (self.fail_payload_delete == Some(i)
                            || (following && self.fail_follower_payload_deletes == Some(i)))
                    {
                        self.fail_payload_delete = None;
                        let more = self.nodes[i].step(Event::Storage(StorageEvent::Failed {
                            barrier_id: barrier,
                            error: coord_core::event::StorageError::NoSpace,
                        }));
                        self.handle(i, more);
                        continue;
                    }
                    if let Some((leader, commands)) = &self.reject_unpublished
                        && *leader == i
                        && let Some(Role::Leader(l)) = self.nodes[i].role.as_ref()
                        && let Some(command) = commands.iter().copied().find(|c| {
                            l.proposal(c)
                                .is_some_and(|p| p.barrier == barrier && !p.published)
                        })
                    {
                        self.reject_unpublished = None;
                        self.rejected = Some(command);
                        let more = self.nodes[i].step(Event::Storage(StorageEvent::Failed {
                            barrier_id: barrier,
                            error: coord_core::event::StorageError::DefinitelyNotCommitted,
                        }));
                        self.handle(i, more);
                        continue;
                    }
                    let node = &mut self.nodes[i];
                    refuse_payload_over_nothing(&node.storage, &batch);
                    node.storage.submit(batch);
                    node.storage.complete(barrier).unwrap();
                    let more = node.step(Event::Storage(StorageEvent::JournalDurable {
                        barrier_id: barrier,
                        journal_seq: LocalJournalSeq::new(1).unwrap(),
                    }));
                    self.handle(i, more);
                }
                Effect::SendWhenDurable { to, frame, .. } => {
                    let from = r(i as u8);
                    if to == FRONTEND {
                        self.frontend
                            .push((from, ProtocolMessage::decode(&frame).unwrap()));
                        continue;
                    }
                    if let Ok(ProtocolMessage::PayloadRequest { commands }) =
                        ProtocolMessage::decode(&frame)
                    {
                        self.asks.push((i, commands));
                    }
                    let dest = to.replica.0[0];
                    if let Ok(ProtocolMessage::PayloadResponse { .. }) =
                        ProtocolMessage::decode(&frame)
                    {
                        self.payloads_sent.push((i, dest));
                    }
                    if let Ok(ProtocolMessage::Proposal(p)) = ProtocolMessage::decode(&frame) {
                        self.proposals_sent.push((i, dest));
                        self.proposed.push((i, dest, p.command));
                        let out = self.unanswered.entry((i, dest)).or_default();
                        out.insert(p.command);
                        self.most_unanswered = self.most_unanswered.max(out.len());
                    }
                    if let Ok(ProtocolMessage::Committed { .. }) = ProtocolMessage::decode(&frame) {
                        self.committed_sent += 1;
                        *self.committed_this_turn.entry((i, dest)).or_default() += 1;
                    }
                    if self.cut.contains(&(i as u8, dest)) || !self.nodes[dest as usize].alive {
                        continue;
                    }
                    if self.drop_proposals.contains(&(i as u8, dest))
                        && matches!(
                            ProtocolMessage::decode(&frame).unwrap(),
                            ProtocolMessage::Proposal(_)
                        )
                    {
                        continue;
                    }
                    if self.drop_acks.contains(&(i as u8, dest))
                        && matches!(
                            ProtocolMessage::decode(&frame).unwrap(),
                            ProtocolMessage::FastAck(_) | ProtocolMessage::SlowAck(_)
                        )
                    {
                        continue;
                    }
                    if self.drop_committed.contains(&(i as u8, dest))
                        && matches!(
                            ProtocolMessage::decode(&frame).unwrap(),
                            ProtocolMessage::Committed { .. }
                        )
                    {
                        continue;
                    }
                    if !self.copy_acks_to.is_empty()
                        && matches!(
                            ProtocolMessage::decode(&frame).unwrap(),
                            ProtocolMessage::SlowAck(_)
                        )
                    {
                        for to in self.copy_acks_to.clone() {
                            if usize::from(to) != i
                                && to != dest
                                && self.nodes[usize::from(to)].alive
                            {
                                self.nodes[usize::from(to)]
                                    .inbox
                                    .push_back((from, frame.clone()));
                            }
                        }
                    }
                    if let Some(at) = self.drop_pages.iter().position(|p| *p == (i as u8, dest))
                        && matches!(
                            ProtocolMessage::decode(&frame).unwrap(),
                            ProtocolMessage::ReportPage(_)
                        )
                    {
                        self.drop_pages.remove(at);
                        continue;
                    }
                    if self.drop_sync.contains(&(i as u8, dest))
                        && matches!(
                            ProtocolMessage::decode(&frame).unwrap(),
                            ProtocolMessage::Sync(_)
                        )
                    {
                        continue;
                    }
                    if self.hold_from.contains(&(i as u8)) {
                        self.parked.push((dest as usize, from, frame));
                        continue;
                    }
                    self.nodes[dest as usize].inbox.push_back((from, frame));
                }
                Effect::Established(result) => self.nodes[i].established.push(result),
                // The leader's final-path release: a command that was
                // never speculated is disclosed once, after it has
                // executed. These tests drive no speculation companion,
                // so every release here is that one.
                Effect::Released(released) => {
                    assert!(!released.speculative());
                    self.nodes[i].released.push(released);
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// Convert a deposed leader into a follower (carrying a pending Sync).
    fn convert_roles(&mut self) {
        for i in 0..self.nodes.len() {
            if !self.nodes[i].alive {
                continue;
            }
            let deposed = matches!(&self.nodes[i].role, Some(Role::Leader(l)) if l.deposed());
            if deposed {
                let Some(Role::Leader(leader)) = self.nodes[i].role.take() else {
                    unreachable!()
                };
                let old = leader.config_quorum();
                let pending = leader.pending_sync().cloned();
                let mut follower = Follower::from_recovered(leader.into_recovered(), old);
                let effects = match pending {
                    Some((from, decision)) => follower.on_sync(from, decision),
                    None => Vec::new(),
                };
                self.nodes[i].role = Some(Role::Follower(follower));
                self.handle(i, effects);
            }
            let won = matches!(&self.nodes[i].role, Some(Role::Follower(f)) if f.won().is_some());
            if won {
                let Some(Role::Follower(follower)) = self.nodes[i].role.take() else {
                    unreachable!()
                };
                assert_eq!(
                    follower.halted(),
                    None,
                    "node {i} leads though it is halted"
                );
                let decision = follower.won().cloned().unwrap();
                self.selection_reads[i] = follower.campaign_selection_reads();
                let q = follower.quorum().clone();
                let (mut leader, effects) =
                    Leader::from_recovered(follower.into_recovered(), q, &decision);
                leader.set_frontier_at_turn_end(self.turns);
                self.nodes[i].role = Some(Role::Leader(leader));
                self.handle(i, effects);
            }
        }
    }

    fn settle(&mut self) {
        // A cluster that cannot converge -- a campaign asking for payloads
        // for ever, a follower re-asking for what nobody serves -- keeps
        // making "progress" without end. Bounded, that is a failure with
        // a message rather than a test that never returns.
        let mut steps = 0u32;
        loop {
            steps += 1;
            assert!(steps < SETTLE_STEPS, "the cluster did not settle");
            let mut progressed = false;
            let candidates: Vec<usize> = (0..self.nodes.len())
                .filter(|i| self.nodes[*i].alive && !self.nodes[*i].inbox.is_empty())
                .collect();
            if !candidates.is_empty() {
                let pick = candidates[(self.rand() % candidates.len() as u64) as usize];
                let len = self.nodes[pick].inbox.len();
                if self.turns {
                    // A turn takes every frame queued when it began.
                    for _ in 0..len {
                        let (from, frame) = self.nodes[pick].inbox.pop_front().unwrap();
                        self.deliver(pick, from, frame);
                        if !self.nodes[pick].alive {
                            break;
                        }
                    }
                } else {
                    let idx = if self.rand().is_multiple_of(3) && len > 1 {
                        len - 1
                    } else {
                        0
                    };
                    let (from, frame) = self.nodes[pick].inbox.remove(idx).unwrap();
                    self.deliver(pick, from, frame);
                }
                progressed = true;
            }
            self.convert_roles();
            for i in 0..self.nodes.len() {
                if !self.nodes[i].alive || self.no_execute.contains(&i) {
                    continue;
                }
                while let Some(c) = self.nodes[i].next_executable() {
                    let position = self.nodes[i].executed_through().checked_next().unwrap();
                    let outcome = AppliedOutcome {
                        position,
                        revision: None,
                        result_digest: Digest32(c.0.0),
                        response: c.0.0.to_vec(),
                    };
                    let as_nothing = self.nodes[i].executes_as_nothing(&c);
                    let effects = self.nodes[i].applied(c, &outcome);
                    self.nodes[i].executed.push(c);
                    self.nodes[i].executed_as.push((c, as_nothing));
                    self.handle(i, effects);
                    progressed = true;
                }
            }
            // Fetch payloads a follower lacks from the ballot's leader: the
            // runtime's timer, which fires when nothing is in flight. Asked
            // at every step, a voter lacking a thousand payloads sent an
            // ask per message delivered, and the answers never caught up.
            let busy = self.in_flight() > 0;
            for i in 0..self.nodes.len() {
                if busy || !self.nodes[i].alive || self.no_fetch.contains(&i) {
                    continue;
                }
                if let Some(Role::Follower(f)) = self.nodes[i].role.as_mut()
                    && !f.missing_payloads().is_empty()
                {
                    let leader = f.quorum().leader();
                    let effects = f.request_payloads(leader);
                    if !effects.is_empty() {
                        // An ask that reaches no live voter is no progress.
                        let queued = self.in_flight();
                        self.handle(i, effects);
                        progressed |= self.in_flight() > queued;
                    }
                }
            }
            // The turn ends: each leader announces its commit frontier,
            // if it moved, once.
            if self.turns {
                for i in 0..self.nodes.len() {
                    if !self.nodes[i].alive {
                        continue;
                    }
                    if let Some(Role::Leader(l)) = self.nodes[i].role.as_mut() {
                        let effects = l.announce_advanced();
                        progressed |= !effects.is_empty();
                        self.handle(i, effects);
                    }
                }
            }
            let most = self.committed_this_turn.values().copied().max();
            self.most_committed_a_turn = self.most_committed_a_turn.max(most.unwrap_or(0));
            self.committed_this_turn.clear();
            if !progressed {
                return;
            }
        }
    }

    /// Step `to` with `frame` from `from`, and carry out what it does.
    fn deliver(&mut self, to: usize, from: ReplicaId, frame: Vec<u8>) {
        if matches!(self.nodes[to].role, Some(Role::Leader(_)))
            && let Ok(message) = ProtocolMessage::decode(&frame)
            && matches!(
                message,
                ProtocolMessage::FastAck(_) | ProtocolMessage::SlowAck(_)
            )
            && let Some(command) = message.command()
            && let Some(out) = self.unanswered.get_mut(&(to, from.0[0]))
        {
            out.remove(&command);
        }
        let event = Event::Peer(AuthenticatedPeerMessage::new(
            PeerProvenance::from_transport(
                from,
                ReplicaIncarnation::new(1).unwrap(),
                coord_types::wire_v1::PeerRole::Voter,
                1,
            ),
            frame,
        ));
        let effects = self.nodes[to].step(event);
        self.handle(to, effects);
    }

    /// Messages queued at live nodes.
    fn in_flight(&self) -> usize {
        self.nodes
            .iter()
            .filter(|n| n.alive)
            .map(|n| n.inbox.len())
            .sum()
    }

    /// What the runtime's re-send timer does (task-d07): every leader
    /// sends its voters, again, the proposals they have not voted on.
    fn resend(&mut self) {
        for i in 0..self.nodes.len() {
            if !self.nodes[i].alive {
                continue;
            }
            if let Some(Role::Leader(l)) = self.nodes[i].role.as_mut() {
                // As the daemon's re-send timer does: the proposals not
                // voted on, and the commit frontier again (task-d09), the
                // one way a follower learns since task-d74.
                let mut effects = l.resend_unvoted(coord_consensus::RESEND_PER_VOTER);
                effects.extend(l.announce_committed());
                self.handle(i, effects);
            }
        }
    }

    /// Deliver what the senders in `hold_from` sent while held.
    fn deliver_parked(&mut self) {
        for (to, from, frame) in core::mem::take(&mut self.parked) {
            self.nodes[to].inbox.push_back((from, frame));
        }
    }

    /// Settle, then re-send and settle again, `rounds` times.
    fn settle_resending(&mut self, rounds: usize) {
        self.settle();
        for _ in 0..rounds {
            self.resend();
            self.settle();
        }
    }

    fn admit(&mut self, seq: u64, key: u8) -> CommandId {
        let all: Vec<usize> = (0..self.nodes.len()).collect();
        self.admit_at(seq, key, &all)
    }

    /// The same, with the submission reaching only `at`.
    fn admit_at(&mut self, seq: u64, key: u8, at: &[usize]) -> CommandId {
        self.admit_presented(seq, key, at, 9)
    }

    /// The same, presented with its own receipt: each presentation of a
    /// request mints one, so a second presentation of one command carries
    /// other admission facts than the first (task-d14).
    fn admit_presented(&mut self, seq: u64, key: u8, at: &[usize], receipt: u8) -> CommandId {
        let request = LogicalRequest::new(
            NamespaceId([5; 16]),
            CanonicalOperation::Put(PutOp {
                key: vec![key],
                value: vec![key],
                lease: None,
                prev_kv: false,
            }),
        );
        let rk = RetryKey {
            cluster_id: ClusterId([1; 16]),
            domain_id: DomainId([2; 16]),
            session_id: SessionId([3; 16]),
            client_instance_id: ClientInstanceId([4; 16]),
            request_sequence: RequestSequence::new(seq).unwrap(),
        };
        let command = CommandId::derive(&rk, &request).unwrap();
        let frame = MessageV1::Request(RequestV1::new(rk, &request, 0, 0).unwrap())
            .encode()
            .unwrap();
        for &i in at {
            if !self.nodes[i].alive {
                continue;
            }
            let receipt = AdmissionReceipt::submitting(
                VerifierToken::for_boundary(),
                AttestedAdmission {
                    cluster: ClusterId([1; 16]),
                    domain: DomainId([2; 16]),
                    session: SessionId([3; 16]),
                    rule_generation: 1,
                    scope_ceiling: u32::MAX,
                    receipt_id: Digest32([receipt; 32]),
                    admitted_at_ticks: 0,
                },
            );
            let effects = self.nodes[i].step(Event::Admitted(AdmittedRequest {
                receipt,
                frame: frame.clone(),
            }));
            self.handle(i, effects);
        }
        command
    }

    /// Crash node `i`: volatile state is lost; `revive` rebuilds it from
    /// durable rows as a follower of the given quorum. The executed
    /// identities are durable with the application rows, so the node's
    /// execution frontier survives (the `executed` list stands in for them).
    fn crash(&mut self, i: usize) {
        self.nodes[i].alive = false;
        self.nodes[i].role = None;
        self.nodes[i].inbox.clear();
        self.nodes[i].storage.crash();
    }

    fn revive(&mut self, i: usize, q: BallotConfiguration) {
        let rows = dependency_rows(&self.nodes[i].storage);
        let promise = promise_row(&self.nodes[i].storage);
        let syncs: Vec<(Ballot, SyncDecision)> = sync_rows(&self.nodes[i].storage)
            .into_iter()
            .map(|d| (d.ballot, d))
            .collect();
        let mut f = Follower::recover_with_syncs(
            FollowerConfig {
                identity: identity_among(i as u8, self.voters),
                genesis: ballot(0, 0),
                quorum: q,
                frontend: FRONTEND,
                capacity: self.capacity,
            },
            promise,
            None,
            rows,
            payload_rows(&self.nodes[i].storage),
            syncs,
            ExecutionPosition::ZERO,
        )
        .restore_execution(
            ExecutionPosition::new(self.nodes[i].executed.len() as u64).unwrap(),
            self.nodes[i].executed.iter().copied(),
        )
        // As `coordd` reads them from the executed rows (#328's item 6):
        // what executed as a decided nothing.
        .restore_nothing_history(
            self.nodes[i]
                .executed_as
                .iter()
                .filter(|(_, nothing)| *nothing)
                .map(|(c, _)| *c),
        )
        // As `coordd` restores a voter: the payload rows go back in after
        // the execution frontier.
        .restore_payloads(payload_rows(&self.nodes[i].storage));
        self.nodes[i].boot += 1;
        let boot = self.nodes[i].boot;
        f.step(boot_event(boot));
        self.nodes[i].role = Some(Role::Follower(f));
        self.nodes[i].alive = true;
    }

    fn campaign(&mut self, i: usize, b: Ballot) {
        let effects = self.nodes[i].follower_mut().campaign(b);
        self.handle(i, effects);
    }
}

/// The store's refusal that the model doesn't make (task-d121,
/// `coord-storage`'s `intake.rs`): a payload row put for a command whose
/// latest dependency row is the nothing marker, the batch's own rows
/// before it read first. Every batch a node here commits is checked
/// (#328 review).
fn refuse_payload_over_nothing(storage: &StorageModel, batch: &PersistBatch) {
    let mut nothing: BTreeMap<CommandId, bool> = dependency_rows(storage)
        .into_iter()
        .map(|(c, r)| (c, r.is_nothing()))
        .collect();
    for update in &batch.updates {
        let key = &update.key;
        if update.collection == Collection::ProtocolV1.id() && key.len() == 41 && key[8] == 0x01 {
            if let Some(value) = &update.value {
                let command = CommandId(Digest32(key[9..].try_into().unwrap()));
                nothing.insert(command, decode_dependency(value).unwrap().is_nothing());
            }
        } else if update.collection == Collection::PayloadV1.id()
            && update.value.is_some()
            && key.len() == 32
        {
            let command = CommandId(Digest32(key[..].try_into().unwrap()));
            assert!(
                !nothing.get(&command).copied().unwrap_or(false),
                "a payload row put while {command:?}'s latest dependency row is a nothing: \
                 the store refuses it"
            );
        }
    }
}

fn dependency_rows(storage: &StorageModel) -> Vec<(CommandId, CommandRecord)> {
    storage
        .durable_rows()
        .into_iter()
        .filter(|(c, k, _)| *c == Collection::ProtocolV1.id().0 && k.len() == 41 && k[8] == 0x01)
        .map(|(_, k, v)| {
            (
                CommandId(Digest32(k[9..].try_into().unwrap())),
                decode_dependency(&v).unwrap(),
            )
        })
        .collect()
}

fn promise_row(storage: &StorageModel) -> Option<coord_consensus::PromiseRecordV1> {
    storage
        .durable_rows()
        .into_iter()
        .find(|(c, k, _)| *c == Collection::ProtocolV1.id().0 && k.len() == 9)
        .map(|(_, _, v)| decode_promise(&v).unwrap())
}

fn sync_rows(storage: &StorageModel) -> Vec<SyncDecision> {
    storage
        .durable_rows()
        .into_iter()
        .filter(|(c, k, _)| *c == Collection::ProtocolV1.id().0 && k.len() == 33 && k[8] == 0x03)
        .map(|(_, _, v)| decode_sync(&v).unwrap().decision)
        .collect()
}

/// A cluster keeps serving past its command table's capacity.
///
/// The capacity bounds *unresolved* work: how many commands a replica
/// may be holding at once, none of which it may forget. It is not a
/// bound on how many commands the replica may ever execute, and a table
/// that never retired an executed record would make it one -- the
/// thirty-third command here would be refused for ever, on a cluster
/// with nothing outstanding and nothing wrong with it.
///
/// Eighty commands through a table of thirty-two, each settled before
/// the next is admitted, so nothing is ever outstanding when the next
/// arrives. Every one of them executes, in order, on every voter.
#[test]
fn a_cluster_serves_past_its_table_capacity() {
    let mut cluster = Cluster::new(9);
    let mut submitted = Vec::new();
    for n in 0..80u8 {
        submitted.push(cluster.admit(u64::from(n) + 1, n));
        cluster.settle();
    }
    for i in 0..3 {
        assert_eq!(
            cluster.nodes[i].executed, submitted,
            "replica {i} did not execute every command in order"
        );
    }
    // And the table did not grow to hold them: what it keeps is the
    // live set, not the history.
    assert!(
        cluster.nodes[1].follower().table().records().count() <= 32,
        "the table kept {} records for eighty executed commands",
        cluster.nodes[1].follower().table().records().count()
    );
}

#[test]
fn learned_outcomes_survive_a_lost_leader_and_lost_commit_notifications() {
    let mut cluster = Cluster::new(1);
    // r2 hears nothing: r0 and r1 form the slow quorum.
    cluster.cut = vec![(0, 2), (1, 2)];
    let c1 = cluster.admit(1, 1);
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, vec![c1, c2]);
    assert_eq!(cluster.nodes[1].executed, vec![c1, c2], "r1 learned too");
    let established: Vec<(u64, CommandId)> = cluster.nodes[0]
        .established
        .iter()
        .map(|e| (e.position().get(), e.command()))
        .collect();
    assert_eq!(established, vec![(1, c1), (2, c2)]);
    // The leader is lost for good; r1 restarts and loses its volatile
    // COMMIT knowledge (its dependency rows say ACCEPT; the executed
    // identities are durable, so what it applied stays applied); r2 never
    // heard of c1/c2.
    cluster.crash(0);
    cluster.crash(1);
    cluster.cut.clear();
    assert_eq!(
        dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .map(|(_, r)| r.phase)
            .collect::<Vec<_>>(),
        vec![Phase::Accept, Phase::Accept]
    );
    cluster.revive(1, quorum(ballot(0, 0)));
    assert_eq!(
        cluster.nodes[1].follower().table().phase_of(&c1),
        Some(Phase::Executed)
    );
    assert_eq!(
        cluster.nodes[1].follower().table().phase_of(&c2),
        Some(Phase::Executed)
    );
    // r2 campaigns for ballot 1: promises and reports from r1 and itself,
    // selection keeps the accepted commands, the Sync is bound then
    // published, r2 leads and re-proposes, r1 re-adopts, both execute in
    // the same order the lost leader established.
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    let decision = &sync_rows(&cluster.nodes[2].storage)[0];
    assert_eq!(decision.entries.len(), 2);
    assert_eq!(decision.entries[&c2].deps, vec![c1]);
    for i in [1usize, 2] {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
        let positions: Vec<u64> = cluster.nodes[i]
            .established
            .iter()
            .map(|e| e.position().get())
            .collect();
        assert_eq!(positions, vec![1, 2], "node {i}");
        assert_eq!(cluster.nodes[i].established[1].command(), c2);
    }
    // The new ballot serves new requests; every live node executes them
    // after the recovered ones.
    let c3 = cluster.admit(3, 3);
    cluster.settle();
    for i in [1usize, 2] {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2, c3], "node {i}");
    }
    // r0 comes back as a follower: its old promise cannot lower anything,
    // its old-ballot effects are gone, and it catches up through the
    // leader's Sync (a fresh campaign is not needed for it to follow).
    cluster.revive(0, quorum(ballot(0, 0)));
    let promised = cluster.nodes[0].follower().ballots().promised();
    assert_eq!(promised, ballot(0, 0));
    assert!(
        cluster
            .frontend
            .iter()
            .any(|(_, m)| matches!(m, ProtocolMessage::LeaderReply { .. }))
    );
}

/// A candidate missing more payloads than one answer carries still wins.
///
/// A peer answers a payload request with at most `MAX_PAYLOAD_TRANSFER`
/// payloads, however many were asked for. The campaign asked each
/// promised voter once, for everything it lacked, so a candidate behind
/// by more than that bound got the first batch and then waited for the
/// rest for ever: nobody was left to ask, and the runtime's paced asks
/// went to the ballot's old leader, which is the voter that is gone.
/// Repeated leader kills make exactly this candidate -- a voter that
/// missed a stretch of work -- and the survivors never elected anyone.
#[test]
fn a_candidate_missing_more_payloads_than_one_answer_carries_still_wins() {
    let bound = coord_consensus::MAX_PAYLOAD_TRANSFER;
    let mut cluster = Cluster::new(13);
    // r2 is down while r0 and r1 serve well past one answer's worth.
    cluster.crash(2);
    let mut submitted = Vec::new();
    for n in 0..(bound * 2 + 3) as u8 {
        submitted.push(cluster.admit(u64::from(n) + 1, n));
        cluster.settle();
    }
    assert_eq!(cluster.nodes[1].executed, submitted);
    // r2 comes back holding nothing, and the leader is lost.
    cluster.revive(2, quorum(ballot(0, 0)));
    cluster.crash(0);
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    assert!(
        matches!(cluster.nodes[2].role, Some(Role::Leader(_))),
        "the candidate is still waiting for payloads: {:?}",
        cluster.nodes[2].follower().missing_payloads().len()
    );
    for i in [1usize, 2] {
        assert_eq!(cluster.nodes[i].executed, submitted, "node {i}");
    }
}

/// A candidate far behind takes over in work that grows with what it
/// lacks, not with that times its selection (the takeover gap on #98).
///
/// Review's reproduction: a follower paused, the leader killed, and the
/// paused voter campaigning first when it came back, ahead of the voters
/// that were level. It won 409 to 836 commands behind, and spent 13 to
/// 17 ms of its domain thread on each missing command before it led. It
/// asked every promised voter for each batch, so each payload came back
/// once from each. And each payload frame ran the selection's checks
/// (the gap, the conflicts, the order) and its read of what it lacked over
/// every entry again.
///
/// Here, with five voters, the candidate lacks 480 commands, and three
/// promised voters hold them. Each payload comes once, and the selection
/// is read a constant few times. With the checks run on every frame, the
/// candidate read its selection 1,920 times or more. With every promised
/// voter asked for each batch, 1,440 payload frames came back.
#[test]
fn a_candidate_far_behind_takes_over_in_work_linear_in_what_it_lacks() {
    const BEHIND: usize = 480;
    let bound = coord_consensus::MAX_PAYLOAD_TRANSFER;
    let mut cluster = Cluster::with_voters(41, 1_024, 5);
    cluster.crash(4);
    let mut submitted = Vec::new();
    for n in 0..BEHIND {
        submitted.push(cluster.admit(n as u64 + 1, (n % 7) as u8));
        if n % 16 == 15 {
            cluster.settle();
        }
    }
    cluster.settle();
    assert_eq!(cluster.nodes[1].executed, submitted);
    // r4 comes back holding nothing, and the leader is lost: r4 campaigns
    // first, and r1, r2 and r3 promise it.
    cluster.revive(4, quorum_among(ballot(0, 0), 5));
    cluster.crash(0);
    cluster.asks.clear();
    cluster.payloads_sent.clear();
    cluster.campaign(4, ballot(1, 4));
    cluster.settle();
    assert!(
        matches!(cluster.nodes[4].role, Some(Role::Leader(_))),
        "the candidate did not lead"
    );
    for i in 1..5 {
        assert_eq!(cluster.nodes[i].executed, submitted, "node {i}");
    }
    let frames = cluster
        .payloads_sent
        .iter()
        .filter(|(_, to)| *to == 4)
        .count();
    let asks: Vec<&Vec<CommandId>> = cluster
        .asks
        .iter()
        .filter(|(i, _)| *i == 4)
        .map(|(_, c)| c)
        .collect();
    let asked: usize = asks.iter().map(|c| c.len()).sum();
    assert!(
        frames >= BEHIND && frames <= BEHIND + bound,
        "{frames} payload frames for {BEHIND} missing commands"
    );
    assert!(
        asked <= BEHIND + bound,
        "{asked} payloads asked for in {} asks, for {BEHIND} missing",
        asks.len()
    );
    let reads = cluster.selection_reads[4];
    assert!(
        (1..=16).contains(&reads),
        "the candidate read its selection {reads} times"
    );
}

/// A new leader with a backlog of undecided commands publishes it at the
/// pace of its voters' answers, not of the re-send timer (the takeover gap
/// on #98).
///
/// A new leader publishes its first `REPROPOSE_BATCH` re-proposals with
/// their batches and holds the rest back. They went out only through
/// `resend_unvoted`, 16 a voter a call, a call every 250 ms in `coordd`:
/// review's kill-only run at 600 callers executed 96 commands, then 64 in
/// each of seven seconds. Here the backlog is 200 commands every voter
/// accepted and nobody committed, and the re-send timer never runs: each
/// voter's adoptions top it up instead, at most `RESEND_PER_VOTER` first
/// sends unanswered at a time. Without that, 32 of the 200 are proposed
/// and the rest wait for a timer that does not come.
#[test]
fn a_new_leaders_backlog_goes_out_as_its_voters_answer() {
    const BACKLOG: usize = 200;
    // Five voters: at three, a follower learns a fast decision from the
    // leader's proposal and its own vote alone.
    let mut cluster = Cluster::with_voters(43, 1_024, 5);
    // Every voter accepts what r0 proposes, and no acknowledgement reaches
    // anyone, so nothing commits.
    cluster.drop_acks = (0..5u8)
        .flat_map(|a| (0..5u8).filter(move |b| *b != a).map(move |b| (a, b)))
        .collect();
    let mut submitted = Vec::new();
    for n in 0..BACKLOG {
        submitted.push(cluster.admit(n as u64 + 1, (n % 5) as u8));
    }
    cluster.settle();
    for i in 0..5 {
        assert!(cluster.nodes[i].executed.is_empty(), "node {i} executed");
    }
    cluster.crash(0);
    cluster.drop_acks.clear();
    cluster.campaign(1, ballot(1, 1));
    cluster.settle();
    let Some(Role::Leader(l)) = cluster.nodes[1].role.as_ref() else {
        panic!("r1 did not lead");
    };
    let counts = l.resend_counts();
    assert_eq!(counts.calls, 0, "the re-send timer never ran");
    for i in 1..5 {
        assert_eq!(
            cluster.nodes[i].executed.len(),
            BACKLOG,
            "node {i} executed {} of the backlog",
            cluster.nodes[i].executed.len()
        );
        assert_eq!(cluster.nodes[i].executed, submitted, "node {i}");
    }
    assert!(
        counts.topped_up as usize >= BACKLOG - coord_consensus::leader::REPROPOSE_BATCH,
        "{} first sends topped up",
        counts.topped_up
    );
}

/// A new leader's backlog sends each voter one `Committed` frame a turn,
/// and keeps at most `RESEND_PER_VOTER` of its held-back proposals out
/// to a voter unanswered (the follow-up to #242; review on #242).
///
/// The frontier went out in every step that moved it (task-d74), so each
/// re-proposal batch that turned durable sent every voter a `Committed`
/// frame: review's paused voter that won 823 behind put 828 a voter on
/// the control lane in one second. Lowering in groups, the daemon holds
/// it for the end of its turn (`Leader::set_frontier_at_turn_end`). Here
/// the cluster runs in turns, a node taking every frame queued for it in
/// one, and a backlog of 800 goes out with no re-send timer. Every voter
/// learns it from at most one frontier a turn; announced in every step,
/// a voter got many in one turn.
///
/// The same run pins the bound `top_up` keeps, which no test failed
/// without: a voter has at most the first `REPROPOSE_BATCH` and
/// `RESEND_PER_VOTER` held-back proposals out and unanswered at once.
/// Without it, every held-back proposal that was durable went to a voter
/// at its first answer.
#[test]
fn a_new_leaders_backlog_sends_each_voter_one_frontier_a_turn() {
    const BACKLOG: usize = 800;
    let mut cluster = Cluster::with_voters(43, 1_024, 5);
    // As in `a_new_leaders_backlog_goes_out_as_its_voters_answer`: every
    // voter accepts what r0 proposes, and nothing commits.
    cluster.drop_acks = (0..5u8)
        .flat_map(|a| (0..5u8).filter(move |b| *b != a).map(move |b| (a, b)))
        .collect();
    let mut submitted = Vec::new();
    for n in 0..BACKLOG {
        submitted.push(cluster.admit(n as u64 + 1, (n % 5) as u8));
        if n % 100 == 99 {
            cluster.settle();
        }
    }
    cluster.settle();
    for i in 0..5 {
        assert!(cluster.nodes[i].executed.is_empty(), "node {i} executed");
    }
    cluster.crash(0);
    cluster.drop_acks.clear();
    cluster.unanswered.clear();
    cluster.most_unanswered = 0;
    cluster.committed_sent = 0;
    cluster.most_committed_a_turn = 0;
    cluster.turns = true;
    cluster.campaign(1, ballot(1, 1));
    cluster.settle();
    let Some(Role::Leader(l)) = cluster.nodes[1].role.as_ref() else {
        panic!("r1 did not lead");
    };
    assert_eq!(l.resend_counts().calls, 0, "the re-send timer never ran");
    for i in 1..5 {
        assert_eq!(
            cluster.nodes[i].executed.len(),
            BACKLOG,
            "node {i} executed {} of the backlog",
            cluster.nodes[i].executed.len()
        );
        assert_eq!(cluster.nodes[i].executed, submitted, "node {i}");
    }
    assert!(cluster.committed_sent > 0, "no frontier was announced");
    assert!(
        cluster.most_committed_a_turn <= 1,
        "a voter was sent {} Committed frames in one turn ({} in all)",
        cluster.most_committed_a_turn,
        cluster.committed_sent
    );
    let bound = coord_consensus::leader::REPROPOSE_BATCH + coord_consensus::RESEND_PER_VOTER;
    assert!(
        cluster.most_unanswered <= bound,
        "a voter had {} proposals out unanswered, past {bound}",
        cluster.most_unanswered
    );
}

/// A promised voter that goes silent while a candidate far behind fetches
/// payloads is passed over: what was asked of it is asked again, once, of
/// every promised voter, and nothing more goes to it (review of #241).
///
/// The candidate asks one promised voter a batch of `MAX_PAYLOAD_TRANSFER`
/// in turn (#241). An ask that is not answered in full is asked again of
/// every promised voter, and its voter is marked failed and left out of
/// the turns after (`Campaign::payload_source_failed`). Here r4 lacks 480
/// commands, and one of r1 to r3 stops answering once r4's first ask is
/// out. It is asked one batch: 60 asks and one more of each promised
/// voter, 63 frames naming 504 commands. Marking nothing failed, it was
/// asked every third batch, each asked again of all three: 120 frames
/// naming 960.
#[test]
fn a_silent_promised_voter_is_passed_over_in_the_payload_fetch() {
    const BEHIND: usize = 480;
    let bound = coord_consensus::MAX_PAYLOAD_TRANSFER;
    let promised = 3;
    for silent in [1u8, 2, 3] {
        let mut cluster = Cluster::with_voters(41, 1_024, 5);
        cluster.crash(4);
        let mut submitted = Vec::new();
        for n in 0..BEHIND {
            submitted.push(cluster.admit(n as u64 + 1, (n % 7) as u8));
            if n % 16 == 15 {
                cluster.settle();
            }
        }
        cluster.settle();
        cluster.revive(4, quorum_among(ballot(0, 0), 5));
        cluster.crash(0);
        cluster.asks.clear();
        cluster.payloads_sent.clear();
        cluster.campaign(4, ballot(1, 4));
        // Run until r4's first ask is out, then silence one of the voters
        // it asks: what it sends from then on is parked, so it reads asks
        // and its answers never arrive.
        let mut steps = 0;
        while !cluster.asks.iter().any(|(i, _)| *i == 4) {
            steps += 1;
            assert!(steps < 100_000, "no ask");
            let pick = (0..5)
                .find(|i| cluster.nodes[*i].alive && !cluster.nodes[*i].inbox.is_empty())
                .expect("frames in flight");
            let (from, frame) = cluster.nodes[pick].inbox.pop_front().unwrap();
            cluster.deliver(pick, from, frame);
        }
        cluster.hold_from = vec![silent];
        cluster.settle();
        assert!(
            matches!(cluster.nodes[4].role, Some(Role::Leader(_))),
            "the candidate did not lead with r{silent} silent"
        );
        assert_eq!(cluster.nodes[4].executed, submitted, "r{silent} silent");
        let asks: Vec<&Vec<CommandId>> = cluster
            .asks
            .iter()
            .filter(|(i, _)| *i == 4)
            .map(|(_, c)| c)
            .collect();
        let asked: usize = asks.iter().map(|c| c.len()).sum();
        let most_asks = BEHIND.div_ceil(bound) + promised;
        assert!(
            asks.len() <= most_asks,
            "r{silent} silent: {} ask frames naming {asked}, past {most_asks}",
            asks.len()
        );
        assert!(
            asked <= BEHIND + promised * bound,
            "r{silent} silent: {asked} commands asked for in {} asks, for {BEHIND} missing",
            asks.len()
        );
    }
}

/// A Sync naming commands a voter already executed and retired installs
/// without them.
///
/// `phase_of` answers EXECUTED for a retired command from its tombstone,
/// so the Sync installation took such an entry as ready and then found no
/// record to install: a panic, on exactly the voter a new leader most
/// needs -- one that served past its table's capacity before the leader
/// was lost.
#[test]
fn a_sync_naming_commands_this_voter_retired_installs_without_them() {
    let mut cluster = Cluster::new(17);
    let mut submitted = Vec::new();
    for n in 0..48u8 {
        submitted.push(cluster.admit(u64::from(n) + 1, n));
        cluster.settle();
    }
    // r1 retired some of what it executed, and r2 still holds what r1
    // retired.
    let retired: Vec<CommandId> = submitted
        .iter()
        .copied()
        .filter(|c| cluster.nodes[1].follower().table().record(c).is_none())
        .collect();
    assert!(!retired.is_empty(), "r1 retired nothing");
    cluster.crash(0);
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    let decision = sync_rows(&cluster.nodes[2].storage).remove(0);
    assert!(
        retired.iter().any(|c| decision.entries.contains_key(c)),
        "the Sync names a command r1 retired"
    );
    // What the candidate executed is selected as committed: no voter can
    // be left holding it at ACCEPT, waiting for a re-proposal that a
    // leader without the record cannot make.
    for c in &cluster.nodes[2].executed {
        if let Some(entry) = decision.entries.get(c) {
            assert_eq!(entry.phase, Phase::Commit, "{c:?}");
        }
    }
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    assert_eq!(cluster.nodes[1].follower().ballots().synced(), ballot(1, 2));
    // The new ballot serves; r1 executes what comes next, once.
    let next = cluster.admit(100, 100);
    cluster.settle();
    for i in [1usize, 2] {
        assert_eq!(cluster.nodes[i].executed.last(), Some(&next), "node {i}");
        assert_eq!(
            cluster.nodes[i].executed.len(),
            submitted.len() + 1,
            "node {i}"
        );
    }
}

/// A leader whose table is full still orders its next command after
/// the one before it, so a follower still behind that one cannot execute
/// the next one first (task-d06).
///
/// The table reclaims exactly when it is full, and before it computes the
/// next command's dependencies. Retirement used to clear the key's latest
/// command, so the first command a full leader proposed named no
/// dependency. Here r2 never gets command 32's payload, so it cannot
/// execute it; command 33 is the first the leader proposes after its
/// table filled. With the chain broken, r2 found 33 committed and ready,
/// with nothing ordering it after 32, and executed it first: the same
/// committed commands in two orders. Every replica must execute them in
/// one.
#[test]
fn a_follower_behind_a_full_leader_executes_in_the_leaders_order() {
    let mut cluster = Cluster::new(21);
    let capacity = 32u64;
    let mut order = Vec::new();
    for n in 1..capacity {
        order.push(cluster.admit(n, n as u8));
        cluster.settle();
    }
    // Command 32 reaches r0 and r1 only, and r2 does not fetch it.
    cluster.no_fetch = vec![2];
    order.push(cluster.admit_at(capacity, capacity as u8, &[0, 1]));
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, order, "the leader ran 32");
    // The leader's table is full; command 33 is proposed after a reclaim.
    order.push(cluster.admit(capacity + 1, (capacity + 1) as u8));
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, order);
    let behind = &cluster.nodes[2].executed;
    assert_eq!(
        behind[..],
        order[..behind.len()],
        "r2 executed out of the leader's order"
    );
    // Once r2 has the payload, it catches up in the same order.
    cluster.no_fetch.clear();
    cluster.settle();
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, order, "node {i}");
    }
}

/// A new leader orders its first command after the tail of the order it
/// recovered, not after the payload that reached it last (task-d06).
///
/// A follower's latest command on a key is moved by `initialize`, which
/// runs when a payload arrives, so it follows arrival order rather than
/// the leader's order. Here r2 gets C's payload first and B's (fetched)
/// second, while the leader ordered B before C. When r2 wins, it
/// re-proposes B and C in the recovered order, which moved nothing, so its
/// first fresh command D named B. r1 has C committed but no payload for
/// it, so it found D ready and executed it before C: the fork this task
/// closes for a reclaim, at an election instead. With D naming C, r1
/// waits for C's payload, and every voter executes B, C, D.
#[test]
fn a_new_leaders_first_command_follows_the_recovered_tail() {
    let mut cluster = Cluster::new(23);
    // r1 never fetches: C stays committed there without its payload.
    cluster.no_fetch = vec![1];
    let b = cluster.admit_at(1, 1, &[0, 1]);
    let c = cluster.admit_at(2, 2, &[0, 2]);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, vec![b, c]);
    assert_eq!(cluster.nodes[2].executed, vec![b, c]);
    assert_eq!(
        cluster.nodes[2]
            .follower()
            .table()
            .record(&c)
            .map(|r| r.deps.clone()),
        Some(vec![b]),
        "the leader ordered B before C"
    );
    // r2 fetched B after C arrived: its latest on the key is B.
    assert_eq!(cluster.nodes[1].executed, vec![b]);
    cluster.crash(0);
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    let d = cluster.admit(3, 3);
    cluster.settle();
    let Some(Role::Leader(leader)) = &cluster.nodes[2].role else {
        unreachable!()
    };
    assert_eq!(
        leader.table().record(&d).map(|r| r.deps.clone()),
        Some(vec![c]),
        "the first fresh command follows the recovered tail"
    );
    // r1 holds C by identity only, so it cannot accept D after it: D
    // waits for C's payload there, and commits once it arrives.
    let behind = &cluster.nodes[1].executed;
    assert_eq!(
        behind[..],
        cluster.nodes[2].executed[..behind.len()],
        "r1 executed out of the new leader's order"
    );
    cluster.no_fetch.clear();
    cluster.settle();
    for i in [1usize, 2] {
        assert_eq!(cluster.nodes[i].executed, vec![b, c, d], "node {i}");
    }
}

/// A follower whose executions the runtime reports durable keeps every
/// command it executed in its recovery report until the journal holds
/// that execution (task-d90, point 2).
///
/// A command forgotten is left out of a report. Executed in memory, and
/// released before its execution group was durable, a command forgotten
/// then was in no voter's report once every voter crashed.
#[test]
fn a_follower_reports_a_command_until_its_execution_is_durable() {
    let capacity = 32usize;
    let history = 200u64;
    let mut cluster = Cluster::new(29);
    cluster.nodes[1].follower_mut().track_execution_durability();
    let mut submitted = Vec::new();
    for n in 0..history {
        submitted.push(cluster.admit(n + 1, (n % 250) as u8));
        cluster.settle();
    }
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, submitted, "node {i}");
    }
    let reported = |f: &Follower| -> BTreeSet<CommandId> {
        f.report(ballot(1, 2))
            .entries
            .iter()
            .map(|e| e.command)
            .collect()
    };
    // The untracked follower forgets the oldest history; the tracking
    // one, whose journal holds none of its executions yet, reports it all.
    let first = submitted[0];
    assert!(!reported(cluster.nodes[2].follower()).contains(&first));
    let ours = reported(cluster.nodes[1].follower());
    assert!(
        submitted.iter().all(|c| ours.contains(c)),
        "{} of {history} reported",
        submitted.iter().filter(|c| ours.contains(c)).count()
    );
    // Durable through all but the last capacity: still everything past
    // the first durable execution's window.
    let through = cluster.nodes[1].follower().executed_through();
    let all_but = ExecutionPosition::new(through.get() - capacity as u64).unwrap();
    cluster.nodes[1]
        .follower_mut()
        .executions_durable_through(all_but);
    let ours = reported(cluster.nodes[1].follower());
    assert!(!ours.contains(&first));
    assert!(
        submitted[submitted.len() - 2 * capacity..]
            .iter()
            .all(|c| ours.contains(c))
    );
    // All durable: what the untracked follower reports.
    cluster.nodes[1]
        .follower_mut()
        .executions_durable_through(through);
    assert_eq!(
        reported(cluster.nodes[1].follower()),
        reported(cluster.nodes[2].follower())
    );
}

/// A follower sent no commit frontier keeps the frontier's index no
/// larger than its adoptions, which forgetting bounds (Codex on #269).
///
/// The leader's `Committed` frames to r1 are dropped, so r1 never holds
/// a frontier. It is sent r2's adoption acknowledgements, as a voter of a
/// build before task-d74 sent them to every voter, so it commits by
/// votes, executes and forgets. The index's entries went only when a
/// frontier passed them, so r1 kept one for every command it adopted, 200
/// against a table of 32. They go with the adoption now.
#[test]
fn the_commit_frontiers_index_is_bounded_with_no_frontier_sent() {
    let capacity = 32usize;
    let commands = 200u64;
    let mut cluster = Cluster::new(31);
    cluster.drop_committed = vec![(0, 1)];
    cluster.copy_acks_to = vec![1];
    let mut most = 0;
    for n in 0..commands {
        cluster.admit(n + 1, (n % 250) as u8);
        cluster.settle();
        let maps = cluster.nodes[1].follower().history_maps();
        assert!(
            maps.frontier_ready <= maps.adopted,
            "after {} commands, r1's commit frontier index holds more than its adoptions: {maps:?}",
            n + 1
        );
        most = most.max(maps.frontier_ready);
    }
    assert!(cluster.committed_sent > 0, "the leader sent no frontier");
    assert!(most > 0, "r1 indexed no adoption");
    assert!(
        most < capacity * 4,
        "r1's commit frontier index reached {most} against a table of {capacity}"
    );
    assert_eq!(
        cluster.nodes[1].executed_through().get(),
        commands,
        "r1 did not execute everything without a frontier"
    );
    let f = cluster.nodes[1].follower();
    let maps = f.history_maps();
    assert!(
        maps.frontier_ready <= f.ledger().len(),
        "r1's commit frontier index holds more than its ledger's {}: {maps:?}",
        f.ledger().len()
    );
}

/// A voter whose forget queue let commands go unforgotten drops their
/// history by the sweep that is owed once the table forgets them, not
/// only at the ledger's threshold (task-d111 item 4 (d), #221 review).
///
/// The leader's and r1's executions are not durable for 200 commands, so
/// their tables forget none of them: the queue, bounded at four times
/// the capacity of 32, lets the oldest go, and a threshold sweep in that
/// time keeps them all. Once they are durable, forgetting in order
/// drains the queue and the ledger falls under the threshold, so only
/// the owed sweep drops what the queue let go.
#[test]
fn a_voter_runs_the_sweep_owed_for_what_its_forget_queue_let_go() {
    let capacity = 32usize;
    let threshold = capacity * 4;
    let mut cluster = Cluster::new(29);
    // The leader, r0, and a follower, r1.
    for i in 0..2 {
        match cluster.nodes[i].role.as_mut().unwrap() {
            Role::Leader(l) => l.track_execution_durability(),
            Role::Follower(f) => f.track_execution_durability(),
        }
    }
    for n in 0..200u64 {
        cluster.admit(n + 1, (n % 250) as u8);
        cluster.settle();
    }
    let mut swept = [0; 2];
    for (i, swept) in swept.iter_mut().enumerate() {
        let (ledger, through) = match cluster.nodes[i].role.as_ref().unwrap() {
            Role::Leader(l) => (l.ledger(), l.executed_through()),
            Role::Follower(f) => (f.ledger(), f.executed_through()),
        };
        assert!(ledger.forgets_skipped() > 0, "r{i}'s queue let nothing go");
        assert!(ledger.owed_sweep().is_some());
        *swept = ledger.sweeps();
        match cluster.nodes[i].role.as_mut().unwrap() {
            Role::Leader(l) => l.executions_durable_through(through),
            Role::Follower(f) => f.executions_durable_through(through),
        }
    }
    for n in 200..208u64 {
        cluster.admit(n + 1, (n % 250) as u8);
        cluster.settle();
    }
    for (i, swept) in swept.iter().enumerate() {
        let (ledger, maps) = match cluster.nodes[i].role.as_ref().unwrap() {
            Role::Leader(l) => (l.ledger(), l.history_maps()),
            Role::Follower(f) => (f.ledger(), f.history_maps()),
        };
        assert!(
            ledger.len() < threshold,
            "r{i}'s ledger kept {} of a {threshold} threshold",
            ledger.len()
        );
        assert!(
            maps.largest() < threshold,
            "r{i}'s history maps reached {maps:?}"
        );
        assert!(ledger.sweeps() > *swept, "r{i} never swept");
        assert_eq!(ledger.owed_sweep(), None, "r{i} still owes a sweep");
    }
}

/// An election after more history than the table holds completes in one
/// campaign, asks for no payload of a command the candidate executed,
/// carries a selection bounded by the table rather than the history, and
/// the new ballot serves (task-d05).
///
/// The candidate used to answer "unknown" for every command it had
/// executed and retired past its tombstone window, so a selection naming
/// the whole history left it asking for the payloads of commands it ran
/// long ago, eight to an answer, into a table that could not hold them.
/// At capacity 32 and 200 commands it waited on 160 payloads, and in
/// `coordd` the campaign timed out and restarted for ever. Every report
/// named the whole history too, so a Sync grew with it until it could no
/// longer be written as a row.
#[test]
fn an_election_after_more_history_than_the_table_holds_asks_for_nothing_executed() {
    let capacity = 32usize;
    let history = 400u64;
    let mut cluster = Cluster::new(29);
    let mut submitted = Vec::new();
    for n in 0..history {
        submitted.push(cluster.admit(n + 1, (n % 250) as u8));
        cluster.settle();
    }
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, submitted, "node {i}");
    }
    // What a voter reports, and keeps durable records of in memory, is
    // bounded by its table, not by the history -- a restarted voter too,
    // whose every durable row comes back.
    cluster.crash(1);
    cluster.revive(1, quorum(ballot(0, 0)));
    for i in 1..3 {
        let f = cluster.nodes[i].follower();
        let reported = f.report(ballot(1, 2)).entries.len();
        assert!(
            reported <= 2 * capacity + 1,
            "node {i} reports {reported} commands"
        );
        assert!(
            f.ledger().len() <= 4 * capacity + 8,
            "node {i} keeps {} durable records",
            f.ledger().len()
        );
        let payloads = submitted.iter().filter(|c| f.payload(c).is_some()).count();
        assert!(
            payloads <= 4 * capacity + 8,
            "node {i} holds {payloads} payloads"
        );
    }
    cluster.crash(0);
    cluster.asks.clear();
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    assert!(
        matches!(cluster.nodes[2].role, Some(Role::Leader(_))),
        "the candidate did not win in one campaign"
    );
    let executed: BTreeSet<CommandId> = submitted.iter().copied().collect();
    for (who, commands) in &cluster.asks {
        for c in commands {
            assert!(
                !executed.contains(c),
                "node {who} asked for the payload of {c:?}, which every voter executed"
            );
        }
    }
    let decision = sync_rows(&cluster.nodes[2].storage).remove(0);
    let selected = decision.entries.len() + decision.reproposed.len();
    assert!(
        selected <= 4 * capacity,
        "the Sync names {selected} commands of a {history}-command history"
    );
    let Some(Role::Leader(leader)) = &cluster.nodes[2].role else {
        unreachable!()
    };
    assert!(
        leader.table().records().count() <= capacity,
        "the new leader holds {} records",
        leader.table().records().count()
    );
    let next = cluster.admit(1000, 7);
    cluster.settle();
    for i in [1usize, 2] {
        assert_eq!(cluster.nodes[i].executed.last(), Some(&next), "node {i}");
        assert_eq!(
            cluster.nodes[i].executed.len() as u64,
            history + 1,
            "node {i}"
        );
    }
}

/// A candidate further behind than every reporter's window does not win
/// (task-d05).
///
/// Its peers leave out of their reports what they executed long ago, so
/// the selection names what the candidate lacks only as a dependency of
/// the oldest command it does carry. Bound and won, that ballot would
/// have a leader that can never execute again. The candidate abandons
/// the campaign and stops campaigning, and a voter that is not behind
/// leads instead.
#[test]
fn a_candidate_behind_every_reporters_window_does_not_win() {
    let history = 200u64;
    let mut cluster = Cluster::new(41);
    cluster.crash(2);
    let mut submitted = Vec::new();
    for n in 0..history {
        submitted.push(cluster.admit(n + 1, 1));
        cluster.settle();
    }
    assert_eq!(cluster.nodes[1].executed, submitted);
    // r2 comes back with nothing, and the leader goes: r1 and r2 are the
    // majority left, and r2 campaigns first.
    cluster.revive(2, quorum(ballot(0, 0)));
    cluster.crash(0);
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    assert!(
        !matches!(cluster.nodes[2].role, Some(Role::Leader(_))),
        "a candidate {history} commands behind won"
    );
    // Refused by r1 before it could select (task-d10): r1 executed a
    // whole history more than a table ahead of it. Before task-d10 it got
    // r1's promise and found itself `Behind` in its own selection.
    let rejections = cluster.nodes[2].follower_mut().take_rejections();
    assert!(
        rejections.iter().any(|x| matches!(
            x,
            FollowerRejection::CampaignRefused { by, .. } if *by == r(1)
        )),
        "{rejections:?}"
    );
    // It does not campaign again this boot.
    cluster.campaign(2, ballot(2, 2));
    assert_eq!(
        cluster.nodes[2].follower().ballots().promised(),
        ballot(1, 2)
    );
    // r0 comes back and r1, which is not behind, leads. r2 stays where
    // it is -- what brings it up is a checkpoint, not a payload -- so its
    // asks, which no voter can answer, are left out of the harness.
    cluster.no_fetch.push(2);
    cluster.revive(0, quorum(ballot(0, 0)));
    cluster.campaign(1, ballot(3, 1));
    cluster.settle();
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    let next = cluster.admit(1000, 1);
    cluster.settle();
    for i in [0usize, 1] {
        assert_eq!(cluster.nodes[i].executed.last(), Some(&next), "node {i}");
    }
}

/// A candidate more than a table behind the voters it asks is refused,
/// and one of them leads instead (task-d10).
///
/// rep-d-4, the reviewer's run 2 and the five-node Jepsen `n2` are one
/// shape: a voter restarts far behind, its timer fires first, it wins, and
/// it cannot serve -- a leader asks nobody for the payloads it lacks.
/// Here r2 stops at 40 while r0 and r1 go on to 80 with a table of 32,
/// then r0 dies and r2 campaigns first. r1 refuses and names its position;
/// r2 abandons, and does not campaign again until it has executed that
/// far. r1 leads above the refused ballot, which r2 promised itself, so r2
/// follows it, catches up, and may campaign again.
#[test]
fn a_candidate_a_table_behind_is_refused_and_follows_the_voter_that_refused() {
    let mut cluster = Cluster::new(47);
    for n in 0..40u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    cluster.crash(2);
    for n in 40..80u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    assert_eq!(cluster.nodes[1].executed.len(), 80);
    cluster.revive(2, quorum(ballot(0, 0)));
    assert_eq!(cluster.nodes[2].executed.len(), 40);
    cluster.crash(0);

    let refused = ballot(1, 2);
    cluster.campaign(2, refused);
    cluster.settle();
    assert!(!matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    let at = ExecutionPosition::new(80).unwrap();
    let r2 = cluster.nodes[2].follower_mut().take_rejections();
    assert!(
        r2.contains(&FollowerRejection::CampaignRefused {
            by: r(1),
            executed: at,
        }),
        "r2 is told r1's position: {r2:?}"
    );
    let r1 = cluster.nodes[1].follower_mut().take_rejections();
    assert!(
        r1.contains(&FollowerRejection::Promise(
            coord_consensus::PromiseRejection::CandidateBehind {
                candidate: ExecutionPosition::new(40).unwrap(),
                own: at,
            }
        )),
        "{r1:?}"
    );
    assert_eq!(
        cluster.nodes[1].follower().ballots().promised(),
        ballot(0, 0),
        "r1 never promised the refused ballot"
    );
    assert_eq!(
        cluster.nodes[1].follower().ballots().outranked(),
        Some(refused)
    );

    // r2 does not campaign again while it is behind r1's position.
    cluster.campaign(2, ballot(2, 2));
    assert_eq!(cluster.nodes[2].follower().ballots().promised(), refused);
    let r2 = cluster.nodes[2].follower_mut().take_rejections();
    assert!(
        r2.iter().any(|r| matches!(
            r,
            FollowerRejection::BehindVoters { needed, .. } if *needed == at
        )),
        "{r2:?}"
    );

    // r1 leads above the refused ballot, which r2 promised itself, so r2
    // promises it and follows. What r2 lacks was retired by the voters
    // that could send it, so a checkpoint brings it up (task-d08), not a
    // payload; its asks are left out of the harness, and r0 comes back
    // for a quorum that can accept what r1 proposes next.
    cluster.no_fetch.push(2);
    cluster.revive(0, quorum(ballot(0, 0)));
    cluster.campaign(1, ballot(2, 1));
    cluster.settle();
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    assert_eq!(
        cluster.nodes[2].follower().ballots().promised(),
        ballot(2, 1),
        "r2 follows the voter that refused it"
    );
    let next = cluster.admit(1000, 1);
    cluster.settle();
    for i in [0usize, 1] {
        assert_eq!(cluster.nodes[i].executed.last(), Some(&next), "node {i}");
    }
}

/// A voter that executes past the window between its promise and its
/// report's cut refuses the candidate at the cut (task-d119, way (1)).
///
/// Task-d10's refusal was read once, at `NewLeader`, and the report is cut
/// later, once the promise's batch is durable: what the cut leaves out is
/// what the voter has forgotten then. A voter forgets a command once a
/// table's capacity of executions and of retirements lie past it. Under a
/// promise it admits nothing, so its table reclaims nothing before the
/// cut, but a pulled command is retired as soon as it executes, and
/// catch-up runs on under a promise.
///
/// r1 executed 72 commands, each naming the one before, and retired them
/// in order: 41 to 72 are its window. r2, which executed 40, campaigns;
/// 72 is not more than a table past 40, so r1 promises. Before the
/// promise's batch is durable, r1 pulls the 73rd from r0 and executes it,
/// and 41 leaves its window. Cut then, r1's report held 42 naming 41,
/// which r2 never executed and no report held, and r2 gave its campaign up
/// as `Behind` on 41: it would not campaign again this boot. Refused at
/// the cut, it campaigns again once it has executed through 73.
#[test]
fn a_voter_that_pulls_past_the_window_before_its_cut_refuses_the_candidate() {
    let b3 = cut_past_the_window();
    let pos = |n: u64| ExecutionPosition::new(n).unwrap();
    let PulledPastTheWindow {
        mut r2,
        sent,
        r1_rejections,
        forgotten_before_the_cut,
        ..
    } = pulled_past_the_window();
    let from_r1 = sent_to(&sent, r(2));
    deliver(&mut r2, r(1), from_r1.iter().cloned());

    // r2 is not given up as `Behind`: refused, it campaigns again later.
    let own = pos(73);
    let r2_rejections = r2.take_rejections();
    assert!(
        !r2_rejections
            .iter()
            .any(|x| matches!(x, FollowerRejection::Behind { .. })),
        "{r2_rejections:?}"
    );
    assert!(
        r2_rejections.contains(&FollowerRejection::CampaignRefused {
            by: r(1),
            executed: own,
        }),
        "{r2_rejections:?}"
    );
    assert!(forgotten_before_the_cut, "41 left r1's window");
    assert_eq!(
        r1_rejections,
        vec![FollowerRejection::Promise(
            coord_consensus::PromiseRejection::CandidateBehind {
                candidate: pos(40),
                own,
            }
        )]
    );
    assert!(
        !from_r1
            .iter()
            .any(|m| matches!(m, ProtocolMessage::ReportPage(_))),
        "{from_r1:?}"
    );
    assert!(from_r1.contains(&ProtocolMessage::PromiseRefused {
        ballot: b3,
        replica: r(1),
        executed: own,
    }));
}

/// The cut under task-d121's rule (C5b, a premise test): the schedule
/// above with r2 selecting under the rule. r1 executed 41, and 41 left
/// its window before its cut. Refused at the cut, r1 sends no report, so
/// no selection of r2's reads 42 naming a 41 no report holds, and r2
/// decides nothing as nothing, even once the wait for the report r0
/// never sends passes.
///
/// The rule rests on the cut here: a report cut past 41 holds 42 naming
/// it, and the selection would read the `Behind` shape and decide 41, a
/// command r1 executed, as nothing. With task-d119's refusal at the cut
/// switched off (`PendingReport::behind` never refusing), this test
/// fails on that decision: the sweeps never reached the cut's way (1),
/// so a sweep alone would pass this premise vacuously.
#[test]
fn under_the_rule_a_voter_past_the_window_refuses_at_the_cut_and_decides_nothing_it_executed() {
    let PulledPastTheWindow {
        mut r2,
        sent,
        forgotten_before_the_cut,
        ..
    } = pulled_past_the_window_under(DECIDE_NOTHING);
    assert!(forgotten_before_the_cut, "41 left r1's window");
    let executed_by_r1 = chained_commands()[40].0;
    deliver(&mut r2, r(1), sent_to(&sent, r(2)));
    for e in durable_events(&r2.end_report_wait()) {
        settle_collecting(&mut r2, e);
    }
    let decision = r2.campaign_state().and_then(|c| c.decision()).cloned();
    assert!(
        !decision
            .as_ref()
            .is_some_and(|d| d.nothing.contains(&executed_by_r1)),
        "41, which r1 executed, decided as nothing: {decision:?}"
    );
    assert!(!r2.table().decided_nothing(&executed_by_r1));
    let rejections = r2.take_rejections();
    assert!(
        !rejections
            .iter()
            .any(|x| matches!(x, FollowerRejection::Behind { .. })),
        "{rejections:?}"
    );
    assert!(
        rejections.contains(&FollowerRejection::CampaignRefused {
            by: r(1),
            executed: ExecutionPosition::new(73).unwrap(),
        }),
        "{rejections:?}"
    );
    assert!(r2.campaign_state().is_none(), "the campaign was refused");
}

/// A refusal at the cut that is lost is sent again when its candidate
/// asks for the report's pages (task-d119; #309's review).
///
/// The candidate has the voter's promise, so it waits for the report and
/// asks for the pages that have not arrived (task-d28). A refusal at
/// `NewLeader` is asked for again by the `NewLeader` sent again to a voter
/// whose promise has not arrived (task-d82); one at the cut answered
/// nothing, and the campaign waited for its election timeout.
#[test]
fn a_refusal_at_the_cut_that_is_lost_is_sent_again_when_the_candidate_asks_for_its_report() {
    let own = ExecutionPosition::new(73).unwrap();
    let refusal = ProtocolMessage::PromiseRefused {
        ballot: cut_past_the_window(),
        replica: r(1),
        executed: own,
    };
    let PulledPastTheWindow {
        mut r1,
        mut r2,
        sent,
        ..
    } = pulled_past_the_window();

    // Everything r1 sent r2 arrives but the refusal.
    let from_r1 = sent_to(&sent, r(2));
    assert!(from_r1.contains(&refusal), "{from_r1:?}");
    deliver(&mut r2, r(1), from_r1.into_iter().filter(|m| *m != refusal));
    let waiting = r2.take_rejections();
    assert!(
        !waiting.iter().any(|x| matches!(
            x,
            FollowerRejection::CampaignRefused { .. } | FollowerRejection::Behind { .. }
        )),
        "{waiting:?}"
    );

    // r2 asks r1 for its report, and r1 refuses it again.
    let asked = sent_to(&r2.request_report_pages(), r(1));
    assert!(
        asked.iter().any(|m| matches!(
            m,
            ProtocolMessage::ReportPageRequest { ballot, .. } if *ballot == cut_past_the_window()
        )),
        "{asked:?}"
    );
    let mut answer = Vec::new();
    for message in asked {
        answer.extend(r1.step(peer_event(r(2), message)));
    }
    let answer = sent_to(&answer, r(2));
    assert_eq!(answer, vec![refusal]);
    deliver(&mut r2, r(1), answer);
    let refused = r2.take_rejections();
    assert!(
        refused.contains(&FollowerRejection::CampaignRefused {
            by: r(1),
            executed: own,
        }),
        "{refused:?}"
    );
}

/// The leader's copy of the refusal at the cut (task-d119; #309 review).
/// A leader that a candidate's `NewLeader` reaches promises and cuts its
/// report in `deliver_due_report`, once the promise's batch is durable,
/// and reads task-d10's rule again there as a follower does.
///
/// r1 leads ballot 2: it executed 72 commands, each naming the one
/// before, and holds the 73rd committed and not yet executed. r2, which
/// executed 40, campaigns; 72 is not more than a table past 40, so r1
/// promises. Before the promise's batch is durable, r1 executes the
/// 73rd. At the cut it refuses r2 instead of sending its report, keeps
/// the refusal, and sends it again when r2 asks for the report's pages.
#[test]
fn a_leader_that_executes_past_the_window_before_its_cut_refuses_the_candidate() {
    let b2 = ballot(2, 1);
    let b3 = cut_past_the_window();
    let pos = |n: u64| ExecutionPosition::new(n).unwrap();
    let commands = chained_commands();
    let id = |n: usize| commands[n - 1].0;
    let (mut r1, _) = Leader::from_recovered(
        chained_voter(1, b2, &commands, 73, 72).into_recovered(),
        quorum(b2),
        &SyncDecision {
            ballot: b2,
            source_ballot: ballot(1, 0),
            entries: BTreeMap::new(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        },
    );
    let mut r2 = chained_voter(2, b2, &commands, 40, 40);
    assert_eq!(r1.next_executable(), Some(id(73)));

    // r2 campaigns, and r1 promises; the promise's batch is held.
    let mut campaign = r2.campaign(b3);
    for e in durable_events(&campaign.clone()) {
        campaign.extend(settle_collecting(&mut r2, e));
    }
    let new_leader = sent_to(&campaign, r(1))
        .into_iter()
        .find(|m| matches!(m, ProtocolMessage::NewLeader { .. }))
        .unwrap_or_else(|| panic!("no NewLeader to r1: {:?}", r2.take_rejections()));
    let promised = r1.step(peer_event(r(2), new_leader));
    assert!(r1.take_rejections().is_empty());

    // r1 executes the 73rd before the cut.
    let executed = r1
        .applied(
            id(73),
            &AppliedOutcome {
                position: pos(73),
                revision: None,
                result_digest: Digest32([0x73; 32]),
                response: Vec::new(),
            },
        )
        .unwrap();
    assert_eq!(r1.executed_through(), pos(73));
    let mut sent = promised.clone();
    sent.extend(executed.iter().cloned());
    let mut pending: VecDeque<Event> = durable_events(&executed).into();
    // The promise's batch is durable: the report is cut, or refused.
    pending.extend(durable_events(&promised));
    while let Some(e) = pending.pop_front() {
        let out = r1.step(e);
        pending.extend(durable_events(&out));
        sent.extend(out);
    }

    let own = pos(73);
    assert_eq!(
        r1.take_rejections(),
        vec![coord_consensus::Rejection::Promise(
            coord_consensus::PromiseRejection::CandidateBehind {
                candidate: pos(40),
                own,
            }
        )]
    );
    let refusal = ProtocolMessage::PromiseRefused {
        ballot: b3,
        replica: r(1),
        executed: own,
    };
    let from_r1 = sent_to(&sent, r(2));
    assert!(
        !from_r1
            .iter()
            .any(|m| matches!(m, ProtocolMessage::ReportPage(_))),
        "{from_r1:?}"
    );
    assert!(from_r1.contains(&refusal), "{from_r1:?}");

    // The refusal is lost. r2 has r1's promise, so it asks for the
    // report's pages, and r1 answers with the refusal it kept.
    deliver(&mut r2, r(1), from_r1.into_iter().filter(|m| *m != refusal));
    let asked = sent_to(&r2.request_report_pages(), r(1));
    assert!(
        asked.iter().any(|m| matches!(
            m,
            ProtocolMessage::ReportPageRequest { ballot, .. } if *ballot == b3
        )),
        "{asked:?}"
    );
    let mut answer = Vec::new();
    for message in asked {
        answer.extend(r1.step(peer_event(r(2), message)));
    }
    let answer = sent_to(&answer, r(2));
    assert_eq!(answer, vec![refusal]);
    deliver(&mut r2, r(1), answer);
    let refused = r2.take_rejections();
    assert!(
        refused.contains(&FollowerRejection::CampaignRefused {
            by: r(1),
            executed: own,
        }),
        "{refused:?}"
    );
    assert!(
        !refused
            .iter()
            .any(|x| matches!(x, FollowerRejection::Behind { .. })),
        "{refused:?}"
    );
}

/// The ballot r2 campaigns at in [`pulled_past_the_window`].
fn cut_past_the_window() -> Ballot {
    ballot(3, 2)
}

/// Way (1)'s schedule up to the cut (task-d119): r1, which executed 72,
/// promised r2, which executed 40, and pulled and executed the 73rd before
/// the promise's batch was durable.
struct PulledPastTheWindow {
    r1: Follower,
    r2: Follower,
    /// Everything r1 sent from its promise to its cut.
    sent: Vec<Effect>,
    r1_rejections: Vec<FollowerRejection>,
    /// Whether 41 left r1's window before the cut.
    forgotten_before_the_cut: bool,
}

/// The commands of way (1)'s schedule (task-d119): 73, all on one key,
/// each naming the one before.
fn chained_commands() -> Vec<(CommandId, coord_consensus::PayloadRecordV1)> {
    (1..=73u64).map(outside_command).collect()
}

/// The `n`th of `commands` decided at COMMIT, naming the one before.
fn chained_record(
    commands: &[(CommandId, coord_consensus::PayloadRecordV1)],
    n: usize,
) -> CommandRecord {
    CommandRecord {
        phase: Phase::Commit,
        deps: if n == 1 {
            Vec::new()
        } else {
            vec![commands[n - 2].0]
        },
        keys: vec![vec![7]],
        payload: Some(commands[n - 1].1.admission_digest()),
        paths: Vec::new(),
        synced_seq: Some(1),
        path: coord_consensus::empty_path(),
    }
}

/// Voter `me` of ballot `b`, with a table of 32, holding the first `held`
/// of `commands` decided and having executed the first `executed`,
/// retired in order.
fn chained_voter(
    me: u8,
    b: Ballot,
    commands: &[(CommandId, coord_consensus::PayloadRecordV1)],
    held: usize,
    executed: usize,
) -> Follower {
    chained_voter_at(Phase::Commit, me, b, commands, held, executed)
}

/// The same, which has what it didn't execute at `phase`.
fn chained_voter_at(
    phase: Phase,
    me: u8,
    b: Ballot,
    commands: &[(CommandId, coord_consensus::PayloadRecordV1)],
    held: usize,
    executed: usize,
) -> Follower {
    let mut f = chained_rows(phase, me, (b, b), commands, held, executed);
    f.step(boot_event(me));
    f
}

/// The same from its store alone, before it starts. It promised the first ballot
/// and is in the second.
fn chained_rows(
    phase: Phase,
    me: u8,
    (promised, b): (Ballot, Ballot),
    commands: &[(CommandId, coord_consensus::PayloadRecordV1)],
    held: usize,
    executed: usize,
) -> Follower {
    let record = |i: usize| {
        let mut record = chained_record(commands, i);
        if i > executed {
            record.phase = phase;
        }
        (commands[i - 1].0, record)
    };
    let pos = |n: u64| ExecutionPosition::new(n).unwrap();
    Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(me),
            quorum: quorum(b),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: 32,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised,
            synced: b,
        }),
        None,
        (1..=held).map(record),
        commands[..held].iter().cloned(),
        vec![(
            b,
            SyncDecision {
                ballot: b,
                source_ballot: ballot(1, 0),
                entries: BTreeMap::new(),
                reproposed: BTreeSet::new(),
                counted: Default::default(),
                nothing: Default::default(),
            },
        )],
        pos(executed as u64),
    )
    .restore_execution(
        pos(executed as u64),
        commands[..executed].iter().map(|(c, _)| *c),
    )
}

fn pulled_past_the_window() -> PulledPastTheWindow {
    pulled_past_the_window_under(coord_consensus::SelectionRules::default())
}

/// [`pulled_past_the_window`], the candidate r2 selecting under `rules`.
fn pulled_past_the_window_under(rules: coord_consensus::SelectionRules) -> PulledPastTheWindow {
    let b2 = ballot(2, 0);
    let b3 = cut_past_the_window();
    let pos = |n: u64| ExecutionPosition::new(n).unwrap();
    let commands = chained_commands();
    let id = |n: usize| commands[n - 1].0;
    let record = |n: usize| chained_record(&commands, n);
    let mut r1 = chained_voter(1, b2, &commands, 72, 72);
    let mut r2 = chained_voter(2, b2, &commands, 40, 40);
    r2.set_selection_rules(rules);
    assert!(!r1.table().forgotten(&id(41)));
    assert_eq!(catch_up_asks(&r1.request_catch_up(r(0))), vec![pos(72)]);

    // r2 campaigns, and r1 promises; the promise's batch is held.
    let mut campaign = r2.campaign(b3);
    for e in durable_events(&campaign.clone()) {
        campaign.extend(settle_collecting(&mut r2, e));
    }
    let new_leader = sent_to(&campaign, r(1))
        .into_iter()
        .find(|m| matches!(m, ProtocolMessage::NewLeader { .. }))
        .unwrap_or_else(|| panic!("no NewLeader to r1: {:?}", r2.take_rejections()));
    let promised = r1.step(peer_event(r(2), new_leader));
    assert!(r1.take_rejections().is_empty());

    // r0's page brings the 73rd, and r1 executes it: retired at once, it
    // takes 41 out of r1's window.
    let result_digest = Digest32([0x73; 32]);
    let page = ProtocolMessage::CatchUpPage {
        ballot: b2,
        after: pos(72),
        through: pos(73),
        entries: vec![coord_consensus::CatchUpEntry {
            command: id(73),
            payload: Some(commands[72].1.clone()),
            decided: Some(record(73)),
            position: pos(73),
            revision: None,
            result_digest,
        }],
    };
    let mut sent = promised.clone();
    sent.extend(settle_collecting(&mut r1, peer_event(r(0), page)));
    assert_eq!(
        r1.next_executable(),
        Some(id(73)),
        "{:?}",
        r1.catch_up_paths()
    );
    let executed = r1
        .applied(
            id(73),
            &AppliedOutcome {
                position: pos(73),
                revision: None,
                result_digest,
                response: Vec::new(),
            },
        )
        .unwrap();
    let forgotten_before_the_cut = r1.table().forgotten(&id(41));
    sent.extend(executed.iter().cloned());
    for e in durable_events(&executed) {
        sent.extend(settle_collecting(&mut r1, e));
    }
    // The promise's batch is durable: the report is cut, or refused.
    for e in durable_events(&promised) {
        sent.extend(settle_collecting(&mut r1, e));
    }
    PulledPastTheWindow {
        r1_rejections: r1.take_rejections(),
        r1,
        r2,
        sent,
        forgotten_before_the_cut,
    }
}

/// The messages `effects` send `replica`.
fn sent_to(effects: &[Effect], replica: ReplicaId) -> Vec<ProtocolMessage> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::SendWhenDurable { to, frame, .. } if to.replica == replica => {
                ProtocolMessage::decode(frame).ok()
            }
            _ => None,
        })
        .collect()
}

/// Step `node` with each of `messages` from `from`, settling what each
/// makes durable.
fn deliver(
    node: &mut Follower,
    from: ReplicaId,
    messages: impl IntoIterator<Item = ProtocolMessage>,
) {
    for message in messages {
        let out = node.step(peer_event(from, message));
        for e in durable_events(&out) {
            settle_collecting(node, e);
        }
    }
}

/// Deliver `report` to `node`, which campaigns at its ballot: its replica's
/// promise and then the report's pages.
fn deliver_report(node: &mut Follower, report: &RecoveryReport) {
    let store = coord_types::ids::StoreInstanceId(report.replica.0);
    let promise = ProtocolMessage::Promise {
        ballot: report.ballot,
        synced: report.committed_ballot,
        replica: report.replica,
        store,
    };
    let pages = coord_consensus::paginate(report, store, coord_consensus::MAX_PAGE_ENTRIES)
        .into_iter()
        .map(ProtocolMessage::ReportPage);
    deliver(node, report.replica, core::iter::once(promise).chain(pages));
}

/// A campaign that hasn't bound is given up on hearing from the leader of
/// a later ballot of its epoch: its commit frontier, a proposal (in a
/// frame, alone, or relayed with its payload) or its Sync (#390, row 6). That leader holds a quorum of promises, so nothing
/// the campaign proposes can be accepted by a quorum; before, it went on
/// waiting for payloads and reports and could bind a ballot that couldn't
/// win (protocol_sim seeds 20/5/755, 20/3/704 and 19/5/928).
///
/// Only that ballot's own leader counts, and only for a later ballot of
/// the campaign's epoch: the same frame from another voter, or for the
/// campaign's own or a lower ballot, leaves it running.
#[test]
fn a_campaign_is_given_up_on_hearing_from_a_later_ballots_leader() {
    let committed = |b: Ballot| ProtocolMessage::Committed {
        ballot: b,
        through: 1,
    };
    let start = || {
        let mut cluster = Cluster::new(59);
        for n in 0..3u64 {
            cluster.admit(n + 1, 1);
            cluster.settle();
        }
        cluster.crash(0);
        let mine = ballot(1, 2);
        cluster.campaign(2, mine);
        assert!(cluster.nodes[2].follower().campaign_state().is_some());
        (cluster, mine)
    };
    let (mut cluster, mine) = start();
    let later = ballot(2, 1);
    // Not the later ballot's leader: r0 doesn't lead ballot 2/1.
    for (from, b) in [(r(0), later), (r(1), mine), (r(1), ballot(0, 1))] {
        let effects = cluster.nodes[2].step(peer_event(from, committed(b)));
        cluster.handle(2, effects);
        assert!(
            cluster.nodes[2].follower().campaign_state().is_some(),
            "a frontier of {b:?} from {from:?} stopped the campaign"
        );
    }
    let effects = cluster.nodes[2].step(peer_event(r(1), committed(later)));
    cluster.handle(2, effects);
    assert!(
        cluster.nodes[2].follower().campaign_state().is_none(),
        "given up on the later leader's frontier"
    );
    let r2 = cluster.nodes[2].follower_mut().take_rejections();
    assert!(
        r2.contains(&FollowerRejection::CampaignSuperseded {
            ballot: mine,
            by: later,
        }),
        "{r2:?}"
    );
    // A proposal frame of the later ballot does the same.
    let (mut cluster, mine) = start();
    let frame = ProtocolMessage::ProposalFrame {
        replica: r(1),
        ballot: later,
        proposals: Vec::new(),
    };
    let effects = cluster.nodes[2].step(peer_event(r(1), frame));
    cluster.handle(2, effects);
    assert!(cluster.nodes[2].follower().campaign_state().is_none());
    let r2 = cluster.nodes[2].follower_mut().take_rejections();
    assert!(
        r2.contains(&FollowerRejection::CampaignSuperseded {
            ballot: mine,
            by: later,
        }),
        "{r2:?}"
    );
    // So does a relayed proposal on its own, as a batch of one relayed
    // command goes out (Astra on #472).
    let (mut cluster, mine) = start();
    let (command, payload) = payload_rows(&cluster.nodes[2].storage)
        .into_iter()
        .next()
        .expect("a payload row");
    let relay = ProtocolMessage::RelayedProposal {
        vote: coord_consensus::FastAck {
            replica: r(1),
            ballot: later,
            command,
            deps: vec![],
            paths: Vec::new(),
            path: coord_consensus::empty_path(),
            admission: payload.admission_digest(),
            seqnum: Some(0),
        },
        payload,
    };
    let effects = cluster.nodes[2].step(peer_event(r(1), relay));
    cluster.handle(2, effects);
    assert!(cluster.nodes[2].follower().campaign_state().is_none());
    let r2 = cluster.nodes[2].follower_mut().take_rejections();
    assert!(
        r2.contains(&FollowerRejection::CampaignSuperseded {
            ballot: mine,
            by: later,
        }),
        "{r2:?}"
    );
}

/// A replica refused at a position campaigns again once it has executed
/// that far, and not before (task-d10).
///
/// A refusal is injected here, naming a position five commands ahead of
/// r2 that r2 can reach by following, which a refusal by the table rule
/// never names (what that voter lacks is past every peer's table).
#[test]
fn a_refused_replica_campaigns_again_once_it_executed_as_far_as_the_refuser() {
    let mut cluster = Cluster::new(53);
    for n in 0..10u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    // r2 misses five commands, then campaigns, and r1 refuses it at 15.
    cluster.crash(2);
    for n in 10..15u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    cluster.revive(2, quorum(ballot(0, 0)));
    let mine = ballot(1, 2);
    cluster.campaign(2, mine);
    let at = ExecutionPosition::new(15).unwrap();
    let refusal = ProtocolMessage::PromiseRefused {
        ballot: mine,
        replica: r(1),
        executed: at,
    };
    // Only a voter of the configuration can refuse: the same refusal from
    // a replica that is not one is ignored.
    let forged = ProtocolMessage::PromiseRefused {
        ballot: mine,
        replica: r(9),
        executed: ExecutionPosition::MAX,
    };
    let effects = cluster.nodes[2].step(peer_event(r(9), forged));
    cluster.handle(2, effects);
    assert!(
        cluster.nodes[2].follower().campaign_state().is_some(),
        "a non-voter's refusal stopped the campaign"
    );
    let effects = cluster.nodes[2].step(peer_event(r(1), refusal));
    cluster.handle(2, effects);
    assert!(
        cluster.nodes[2].follower().campaign_state().is_none(),
        "abandoned on the refusal"
    );
    let r2 = cluster.nodes[2].follower_mut().take_rejections();
    assert!(
        r2.contains(&FollowerRejection::CampaignRefused {
            by: r(1),
            executed: at,
        }),
        "{r2:?}"
    );
    // The promises r0 and r1 send now reach no campaign.
    cluster.settle();
    assert!(!matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    // Behind 15, it does not campaign.
    cluster.campaign(2, ballot(2, 2));
    assert_eq!(cluster.nodes[2].follower().ballots().promised(), mine);
    let r2 = cluster.nodes[2].follower_mut().take_rejections();
    assert!(
        r2.iter().any(|x| matches!(
            x,
            FollowerRejection::BehindVoters { needed, .. } if *needed == at
        )),
        "{r2:?}"
    );
    // r1 leads above r2's ballot; r2 follows and catches up past 15.
    cluster.campaign(1, ballot(3, 1));
    cluster.settle();
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    let next = cluster.admit(1000, 1);
    cluster.settle();
    assert_eq!(cluster.nodes[2].executed.last(), Some(&next));
    assert!(cluster.nodes[2].executed.len() > 15);
    // Now it campaigns, and wins.
    cluster.campaign(2, ballot(4, 2));
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
}

/// What `campaign` was held back for at node `i` since this was last
/// asked: how far it had executed, and how far it waits to.
fn held_back(cluster: &mut Cluster, i: usize) -> Vec<(u64, u64)> {
    cluster.nodes[i]
        .follower_mut()
        .take_rejections()
        .iter()
        .filter_map(|x| match x {
            FollowerRejection::BehindVoters { executed, needed } => {
                Some((executed.get(), needed.get()))
            }
            _ => None,
        })
        .collect()
}

/// The voters behind a candidate that is lost elect a leader (task-d179).
///
/// Of five voters, r1 alone executes the last five commands r0 decided:
/// the others hold them and hear no commit. r0 is lost. r1 campaigns, the
/// others promise it, and it is lost before it hears one of them. Each of
/// the three left then waited to execute as far as r1 had, which none of
/// them could bring the others to, and no voter campaigned again: two lost
/// voters of five stopped the domain.
#[test]
fn voters_behind_a_lost_candidate_elect_a_leader() {
    let mut cluster = Cluster::with_voters(41, 1_024, 5);
    for n in 0..20u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    cluster.drop_committed = vec![(0, 2), (0, 3), (0, 4)];
    for n in 20..25u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    let executed = |cluster: &Cluster| -> Vec<usize> {
        cluster.nodes.iter().map(|n| n.executed.len()).collect()
    };
    assert_eq!(executed(&cluster), [25, 25, 20, 20, 20]);
    cluster.crash(0);
    cluster.cut = vec![(2, 1), (3, 1), (4, 1)];
    cluster.campaign(1, ballot(1, 1));
    cluster.settle();
    assert!(!matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    cluster.crash(1);
    cluster.cut.clear();

    // Each holds its first campaign back, for what r1 had executed.
    for i in 2..5usize {
        assert_eq!(
            cluster.nodes[i].follower().ballots().promised(),
            ballot(1, 1),
            "node {i} promised r1"
        );
        cluster.campaign(i, ballot(i as u64, i as u8));
        cluster.settle();
        assert_eq!(held_back(&mut cluster, i), [(20, 25)], "node {i}");
    }
    // Nothing came of the wait, so the next goes ahead, and wins.
    cluster.campaign(2, ballot(5, 2));
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    let next = cluster.admit(1_000, 1);
    cluster.settle();
    for i in 2..5usize {
        assert_eq!(cluster.nodes[i].executed.len(), 26, "node {i}");
        assert_eq!(cluster.nodes[i].executed.last(), Some(&next), "node {i}");
        assert_eq!(
            cluster.nodes[i].executed[..25],
            cluster.nodes[1].executed[..25],
            "node {i} executed what r1 did, in its order"
        );
    }
}

/// The same with one voter lost of three (task-d179): the leader executes
/// five commands its followers hear no commit of, restarts, campaigns, and
/// is lost again once both promised it.
///
/// r1 misses the five proposals too, so they are decided by r0 and r2, on
/// the slow path. At three voters r1 would otherwise learn a fast decision
/// from the proposal and its own vote, execute as far as r0, and wait for
/// nobody.
#[test]
fn the_followers_of_a_leader_lost_twice_elect_a_leader() {
    let mut cluster = Cluster::new(43);
    for n in 0..20u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    cluster.drop_committed = vec![(0, 1), (0, 2)];
    cluster.drop_proposals = vec![(0, 1)];
    for n in 20..25u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    cluster.crash(0);
    cluster.revive(0, quorum(ballot(0, 0)));
    let executed: Vec<usize> = cluster.nodes.iter().map(|n| n.executed.len()).collect();
    assert_eq!(executed, [25, 20, 20]);
    cluster.cut = vec![(1, 0), (2, 0)];
    cluster.campaign(0, ballot(1, 0));
    cluster.settle();
    cluster.crash(0);
    cluster.cut.clear();
    for i in [1usize, 2] {
        assert_eq!(
            cluster.nodes[i].follower().ballots().promised(),
            ballot(1, 0),
            "node {i} promised r0"
        );
        cluster.campaign(i, ballot(1 + i as u64, i as u8));
        cluster.settle();
        assert_eq!(held_back(&mut cluster, i), [(20, 25)], "node {i}");
    }
    cluster.campaign(1, ballot(4, 1));
    cluster.settle();
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    let next = cluster.admit(1_000, 1);
    cluster.settle();
    for i in [1usize, 2] {
        assert_eq!(cluster.nodes[i].executed.len(), 26, "node {i}");
        assert_eq!(cluster.nodes[i].executed.last(), Some(&next), "node {i}");
        assert_eq!(
            cluster.nodes[i].executed[..25],
            cluster.nodes[0].executed[..25],
            "node {i} executed what r0 did, in its order"
        );
    }
}

/// A refusal starts the wait again, and so does anything executed during
/// it (task-d179): a voter that one still up refuses campaigns at most
/// every second time it is due, and one that is catching up waits.
#[test]
fn a_refusal_or_progress_starts_the_wait_on_a_voter_ahead_again() {
    let mut cluster = Cluster::new(53);
    for n in 0..10u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    cluster.crash(2);
    for n in 10..15u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    cluster.revive(2, quorum(ballot(0, 0)));
    // r2 hears nobody, and nobody hears it: only what the test hands it.
    cluster.cut = vec![(0, 2), (1, 2), (2, 0), (2, 1)];
    let refused = |cluster: &mut Cluster, b: Ballot, at: u64| {
        let refusal = ProtocolMessage::PromiseRefused {
            ballot: b,
            replica: r(1),
            executed: ExecutionPosition::new(at).unwrap(),
        };
        let effects = cluster.nodes[2].step(peer_event(r(1), refusal));
        cluster.handle(2, effects);
    };
    let promised = |cluster: &Cluster| cluster.nodes[2].follower().ballots().promised();

    cluster.campaign(2, ballot(1, 2));
    refused(&mut cluster, ballot(1, 2), 15);
    // Held back once, and then it goes ahead.
    cluster.campaign(2, ballot(2, 2));
    assert_eq!(held_back(&mut cluster, 2), [(10, 15)]);
    assert_eq!(promised(&cluster), ballot(1, 2));
    cluster.campaign(2, ballot(3, 2));
    cluster.settle();
    assert_eq!(held_back(&mut cluster, 2), []);
    assert_eq!(promised(&cluster), ballot(3, 2));
    // Refused again, at a position it already waited for: held back again.
    refused(&mut cluster, ballot(3, 2), 15);
    cluster.campaign(2, ballot(4, 2));
    assert_eq!(held_back(&mut cluster, 2), [(10, 15)]);
    assert_eq!(promised(&cluster), ballot(3, 2));

    // r1 leads, r2 follows it and executes some of what it lacks, still
    // short of a position no voter will reach here.
    refused(&mut cluster, ballot(3, 2), 1_000);
    cluster.cut.clear();
    cluster.campaign(2, ballot(5, 2));
    refused(&mut cluster, ballot(5, 2), 1_000);
    held_back(&mut cluster, 2);
    cluster.campaign(2, ballot(6, 2));
    assert_eq!(held_back(&mut cluster, 2), [(10, 1_000)]);
    cluster.campaign(1, ballot(7, 1));
    cluster.settle();
    cluster.admit(1_000, 1);
    cluster.settle();
    let now = cluster.nodes[2].executed.len() as u64;
    assert!(now > 10, "r2 executed {now}");
    // It moved, so it waits again before it goes ahead.
    cluster.campaign(2, ballot(8, 2));
    assert_eq!(held_back(&mut cluster, 2), [(now, 1_000)]);
    cluster.campaign(2, ballot(9, 2));
    assert_eq!(held_back(&mut cluster, 2), []);
    assert_eq!(promised(&cluster), ballot(9, 2));
}

/// So does a promise to a candidate ahead, at a position already waited
/// for (task-d179, Gemini on #491): the voter that refuses a campaign leads
/// again above it, and its `NewLeader` can arrive before its refusal, which
/// then finds no campaign to stop.
#[test]
fn a_promise_to_a_voter_ahead_starts_the_wait_again() {
    let mut cluster = Cluster::new(53);
    for n in 0..10u64 {
        cluster.admit(n + 1, 1);
        cluster.settle();
    }
    cluster.cut = vec![(0, 2), (1, 2), (2, 0), (2, 1)];
    let at = ExecutionPosition::new(15).unwrap();
    let hear = |cluster: &mut Cluster, message: ProtocolMessage| {
        let effects = cluster.nodes[2].step(peer_event(r(1), message));
        cluster.handle(2, effects);
        cluster.settle();
    };
    let asked = |b: Ballot| ProtocolMessage::NewLeader {
        ballot: b,
        executed: at,
        store: coord_types::ids::StoreInstanceId(r(1).0),
    };
    let refused = |b: Ballot| ProtocolMessage::PromiseRefused {
        ballot: b,
        replica: r(1),
        executed: at,
    };
    let promised = |cluster: &Cluster| cluster.nodes[2].follower().ballots().promised();

    hear(&mut cluster, asked(ballot(1, 1)));
    cluster.campaign(2, ballot(2, 2));
    assert_eq!(held_back(&mut cluster, 2), [(10, 15)]);
    cluster.campaign(2, ballot(3, 2));
    cluster.settle();
    assert_eq!(promised(&cluster), ballot(3, 2), "it goes ahead");

    hear(&mut cluster, asked(ballot(4, 1)));
    hear(&mut cluster, refused(ballot(3, 2)));
    assert_eq!(promised(&cluster), ballot(4, 1));
    held_back(&mut cluster, 2);
    cluster.campaign(2, ballot(5, 2));
    assert_eq!(held_back(&mut cluster, 2), [(10, 15)]);
    assert_eq!(promised(&cluster), ballot(4, 1));
}

/// A leader keeps the highest of the Syncs ahead of it, and only from
/// their ballots' leaders (task-d05).
///
/// Syncs of two higher ballots can reach a leader in either order before
/// the promise that deposes it. Keeping the last one kept the lower one
/// when it came second, and the follower the leader becomes refuses it
/// once it promises the higher ballot, with the one Sync that matched
/// gone.
#[test]
fn a_leader_keeps_the_highest_sync_ahead_of_it() {
    let mut cluster = Cluster::new(43);
    let sync = |b: Ballot| SyncDecision {
        ballot: b,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::new(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    for (from, b) in [
        (2u8, ballot(2, 2)),
        (1, ballot(1, 1)),
        // Relayed by a voter that does not lead it.
        (1, ballot(3, 2)),
    ] {
        let effects = cluster.nodes[0].step(peer_event(r(from), ProtocolMessage::Sync(sync(b))));
        assert!(effects.is_empty());
    }
    let Some(Role::Leader(leader)) = &cluster.nodes[0].role else {
        unreachable!()
    };
    assert_eq!(
        leader.pending_sync().map(|(from, d)| (*from, d.ballot)),
        Some((r(2), ballot(2, 2)))
    );
}

/// A Sync that reaches a voter before that voter has promised its ballot
/// is installed once the promise is made (task-d05).
///
/// The new leader publishes its Sync once, as soon as its selection is
/// durable, and it can count a majority without a slower voter. That voter
/// used to refuse a Sync for a ballot it had not promised yet and was then
/// left promised to a ballot it could never synchronize to: every proposal
/// of the ballot held, nothing executed, for good.
#[test]
fn a_sync_ahead_of_the_promise_is_installed_once_the_promise_is_made() {
    let mut cluster = Cluster::new(31);
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.campaign(2, ballot(1, 2));
    // r1's promise request is held back: r0 and r2 elect r2 without it, and
    // r2's Sync reaches r1 first.
    let held: Vec<(ReplicaId, Vec<u8>)> = cluster.nodes[1].inbox.drain(..).collect();
    assert!(
        held.iter().any(|(_, f)| matches!(
            ProtocolMessage::decode(f),
            Ok(ProtocolMessage::NewLeader { .. })
        )),
        "the campaign's promise request was not in r1's inbox"
    );
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    assert_eq!(cluster.nodes[1].follower().ballots().synced(), ballot(0, 0));
    cluster.nodes[1].inbox.extend(held);
    cluster.settle();
    assert_eq!(
        cluster.nodes[1].follower().ballots().synced(),
        ballot(1, 2),
        "r1 never synchronized to the ballot it promised"
    );
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
    }
}

/// A voter that was not linked when a proposal went out learns it from the
/// leader's re-send (task-d07).
///
/// The decisive case from the Jepsen client: two voters serve a write
/// before the third is linked, and reads through the third wait for ever.
/// The proposal was dropped on the way, nothing sent it again, and every
/// later proposal depends on it, so the third voter held everything and
/// executed nothing.
#[test]
fn a_voter_linked_after_a_proposal_went_out_learns_it_from_the_resend() {
    let mut cluster = Cluster::new(37);
    cluster.cut = vec![(0, 2), (1, 2)];
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.cut.clear();
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, vec![c1, c2]);
    assert_eq!(
        cluster.nodes[2].executed,
        Vec::<CommandId>::new(),
        "r2 executed without ever having c1's order"
    );
    cluster.settle_resending(2);
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
    }
}

/// The same for a voter in the fast set, which acknowledges a command as
/// soon as its payload arrives (task-d07).
///
/// That fast acknowledgement carries no sequence number and says nothing
/// about the proposal. Counted as a vote, it credited r1 with c1's
/// proposal, which never reached it, and with every proposal before its
/// latest acknowledgement, so the proposal r1 lacked was the one never
/// sent again. In the Jepsen shim test this stalled every read through
/// that voter: the domain's first proposal went out before the followers
/// were linked, the re-send reached only the voter outside the fast set,
/// and once its adoption let the leader learn the command, nothing sent
/// it again.
#[test]
fn a_fast_acknowledgement_does_not_stand_for_the_proposal() {
    let mut cluster = Cluster::new(59);
    // r1 receives c1's payload, and so acknowledges it fast, but not its
    // proposal.
    cluster.cut = vec![(0, 1), (2, 1)];
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.cut.clear();
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, vec![c1, c2]);
    assert_eq!(
        cluster.nodes[1].executed,
        Vec::<CommandId>::new(),
        "r1 executed without c1's order"
    );
    cluster.settle_resending(2);
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
    }
}

/// A lost acknowledgement is published again when the leader re-sends
/// the proposal it lacks a vote for (task-d07).
///
/// With r1 down, r0 needs r2's vote to commit. r2 adopted the proposal
/// and its acknowledgement was dropped; the duplicate proposal used to be
/// ignored, so the command never committed.
#[test]
fn a_lost_acknowledgement_is_published_again_on_a_resend() {
    let mut cluster = Cluster::new(41);
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.crash(1);
    cluster.drop_acks = vec![(2, 0)];
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    assert_eq!(
        cluster.nodes[0].executed,
        vec![c1],
        "committed without r2's vote"
    );
    cluster.drop_acks.clear();
    cluster.settle_resending(2);
    for i in [0usize, 2] {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
    }
}

/// An acknowledgement lost behind a counted one is asked for again
/// (task-d15).
///
/// With r1 down, r2's acknowledgements are all r0 has to learn from. The
/// one for c2 is lost and the one for c3 is counted. The re-send used to
/// skip every proposal at or below the latest one r2's adoption was
/// counted for, so c2 was never sent again: r0 never learned it and held
/// c3, chained after it on the same key, at ACCEPT. r2 committed both
/// from its own adoption and r0's, and executed them; since task-d74 it
/// learns from r0's commit frontier, so it waits for r0 as well.
#[test]
fn a_lost_acknowledgement_behind_a_counted_one_is_asked_for_again() {
    let mut cluster = Cluster::new(41);
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.crash(1);
    cluster.drop_acks = vec![(2, 0)];
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    cluster.drop_acks.clear();
    let c3 = cluster.admit(3, 2);
    cluster.settle();
    assert_eq!(
        cluster.nodes[0].executed,
        vec![c1],
        "r0 lacks r2's vote on c2"
    );
    assert_eq!(cluster.nodes[2].executed, vec![c1], "r2 learns from r0");
    cluster.settle_resending(4);
    for i in [0usize, 2] {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2, c3], "node {i}");
    }
}

/// What the re-send still skips (task-d15): a proposal the leader has
/// committed is not sent again to a voter whose adoption of a later one
/// was counted. That voter may have executed and retired the command and
/// keep no record to answer from, and the leader no longer needs its vote.
#[test]
fn a_committed_proposal_behind_a_counted_acknowledgement_is_not_sent_again() {
    let mut cluster = Cluster::new(43);
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.drop_acks = vec![(2, 0)];
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    cluster.drop_acks.clear();
    let c3 = cluster.admit(3, 2);
    cluster.settle();
    // r0 committed c2 on r1's vote and never counted r2's.
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2, c3], "node {i}");
    }
    cluster.proposals_sent.clear();
    cluster.settle_resending(4);
    assert!(
        !cluster
            .proposals_sent
            .iter()
            .any(|(from, to)| *from == 0 && *to == 2),
        "c2 was committed, and r2 adopted c3 after it"
    );
}

/// The re-send counts of the leader at `i`.
fn resend_counts(cluster: &Cluster, i: usize) -> coord_consensus::ResendCounts {
    let Some(Role::Leader(l)) = &cluster.nodes[i].role else {
        panic!("node {i} does not lead");
    };
    l.resend_counts()
}

/// A proposal is not re-sent before its answer is due (task-d49).
///
/// r2's adoption of c1 is still on its way at the first re-send after
/// c1 went out. Re-sent then, r2 answered it again from what it kept
/// and the leader refused that answer as a duplicate: about two a
/// command with one client, all of them work on the domain thread for
/// nothing. A re-send now waits an interval after the proposal's first
/// send, so the first call after it sends nothing.
#[test]
fn a_proposal_is_not_resent_before_its_answer_is_due() {
    let mut cluster = Cluster::new(67);
    // What r2 sends is held back: its adoption of c1 has not reached the
    // leader when the timer fires.
    cluster.hold_from = vec![2];
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.proposals_sent.clear();
    cluster.resend();
    cluster.hold_from.clear();
    cluster.deliver_parked();
    cluster.settle();
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![c1], "node {i}");
    }
    cluster.resend();
    cluster.settle();
    assert!(
        cluster.proposals_sent.is_empty(),
        "re-sent a proposal whose answer was not due: {:?}",
        cluster.proposals_sent
    );
    let counts = resend_counts(&cluster, 0);
    assert_eq!(counts.resent(), 0, "{counts:?}");
    assert_eq!(counts.duplicate_votes, 0, "{counts:?}");
}

/// A re-send looks at what each voter has not adopted, not at every
/// proposal the leader keeps (task-d59).
///
/// The leader keeps a proposal until the history sweep, four times the
/// table's capacity past it, and each call of the re-send timer sorted
/// all of them and walked them once per voter: on the Jepsen runner,
/// several milliseconds of the leader's loop four times a second. With
/// hundreds of proposals executed and adopted by every voter, a call now
/// looks at none of them; with one voter cut off, at those it has not
/// adopted.
#[test]
fn a_resend_looks_only_past_each_voters_highest_adoption() {
    let mut cluster = Cluster::with_capacity(83, 256);
    let mut last = None;
    for seq in 1..=400 {
        last = Some(cluster.admit(seq, (seq % 7) as u8));
        cluster.settle();
    }
    assert!(cluster.nodes[2].executed.contains(&last.unwrap()));
    let before = resend_counts(&cluster, 0);
    for _ in 0..3 {
        cluster.resend();
        cluster.settle();
    }
    let counts = resend_counts(&cluster, 0);
    assert_eq!(counts.calls - before.calls, 3, "{counts:?}");
    assert_eq!(
        counts.scanned, before.scanned,
        "looked at proposals every voter adopted: {counts:?}"
    );
    cluster.cut = vec![(0, 2), (2, 0), (1, 2), (2, 1)];
    for seq in 401..=405 {
        cluster.admit(seq, 1);
        cluster.settle();
    }
    let before = resend_counts(&cluster, 0);
    cluster.resend();
    cluster.settle();
    let counts = resend_counts(&cluster, 0);
    assert!(
        (1..=5).contains(&(counts.scanned - before.scanned)),
        "looked past r2's highest adoption for other than the five it lacks: {counts:?}"
    );
    assert_eq!(cluster.nodes[0].executed.len(), 405);
}

/// A voter that answers slowly is given longer before a re-send
/// (task-d49).
///
/// r2's adoptions take two calls of the re-send timer to reach the
/// leader. At the floor interval each was re-sent at the first call after
/// its send and came back twice. Its re-send interval is now the time its
/// adoptions take: after a few, a command whose adoption takes as long is
/// not re-sent at all.
#[test]
fn a_slow_voter_is_given_its_own_interval() {
    let mut cluster = Cluster::new(79);
    let slow = |cluster: &mut Cluster, seq: u64| {
        cluster.hold_from = vec![2];
        let c = cluster.admit(seq, 1);
        cluster.settle();
        for _ in 0..2 {
            cluster.resend();
            cluster.settle();
        }
        cluster.hold_from.clear();
        cluster.deliver_parked();
        cluster.settle();
        c
    };
    for seq in 1..=3 {
        slow(&mut cluster, seq);
    }
    let learned = resend_counts(&cluster, 0);
    assert!(learned.late > 0, "{learned:?}");
    let c4 = slow(&mut cluster, 4);
    let counts = resend_counts(&cluster, 0);
    assert_eq!(
        counts.resent(),
        learned.resent(),
        "re-sent a proposal to a voter whose answers take this long: {counts:?}"
    );
    assert_eq!(
        counts.duplicate_votes, learned.duplicate_votes,
        "{counts:?}"
    );
    assert!(cluster.nodes[2].executed.contains(&c4));
}

/// A proposal lost in transit is re-sent on the second call after it
/// went out, with more than a window of proposals ahead of it waiting
/// for answers (task-d49).
///
/// With r1 down and r2's acknowledgements lost, every proposal before
/// the lost one sits in r2's window unanswered, each re-sent and waiting
/// out its back-off. The window was the voter's first `per_voter`
/// proposals not adopted, due or not, so those took every place and the
/// lost proposal behind them was never sent again while they waited:
/// r2 held everything after it. The window is now the first proposals
/// that are due.
#[test]
fn a_lost_proposal_is_resent_with_a_full_window_ahead_of_it() {
    let per_voter = coord_consensus::RESEND_PER_VOTER;
    let mut cluster = Cluster::with_capacity(71, 8 * per_voter);
    cluster.crash(1);
    cluster.drop_acks = vec![(2, 0)];
    let waiting: Vec<CommandId> = (0..(per_voter as u64 + 4))
        .map(|n| cluster.admit(n + 1, 1))
        .collect();
    cluster.settle();
    // Two calls: the first window is re-sent and waits out its back-off.
    cluster.resend();
    cluster.settle();
    cluster.resend();
    cluster.settle();
    cluster.drop_proposals = vec![(0, 2)];
    let lost = cluster.admit(1000, 1);
    cluster.settle();
    cluster.drop_proposals.clear();
    assert!(
        !cluster.nodes[2].executed.contains(&lost),
        "r2 had the lost proposal"
    );
    // The first call after it went out is too early; the second sends it.
    cluster.resend();
    cluster.settle();
    cluster.resend();
    cluster.settle();
    assert!(
        cluster.nodes[2].executed.contains(&lost),
        "the lost proposal was not re-sent within two intervals"
    );
    cluster.drop_acks.clear();
    cluster.settle_resending(8);
    let mut all = waiting.clone();
    all.push(lost);
    for i in [0usize, 2] {
        assert_eq!(cluster.nodes[i].executed, all, "node {i}");
    }
}

/// A decided proposal a voter has not acknowledged is re-sent to it at
/// its back-off only until it is `RESEND_HANDOFF_CALLS` old, and then
/// only trickled, that many calls apart (task-d49).
#[test]
fn a_decided_proposal_is_trickled_once_old() {
    let handoff = coord_consensus::RESEND_HANDOFF_CALLS as usize;
    let mut cluster = Cluster::new(73);
    // r2 never hears from the leader: c1 is decided by r0 and r1.
    cluster.cut = vec![(0, 2)];
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, vec![c1]);
    cluster.proposals_sent.clear();
    let mut sent_on = Vec::new();
    for call in 0..(3 * handoff) {
        let before = cluster.proposals_sent.len();
        cluster.resend();
        cluster.settle();
        if cluster.proposals_sent[before..]
            .iter()
            .any(|(from, to)| *from == 0 && *to == 2)
        {
            sent_on.push(call);
        }
    }
    // One, two and four calls after the first send, then once every
    // eight calls from the eighth on.
    assert_eq!(sent_on, vec![1, 2, 4, handoff, 2 * handoff]);
    let counts = resend_counts(&cluster, 0);
    assert_eq!(counts.decided, 5, "{counts:?}");
    assert_eq!(counts.handed_off, 1, "{counts:?}");
}

/// A voter that missed both the submission and the proposal through an
/// outage longer than the hand-off still gets the proposal once it is
/// back (task-d49, #141).
///
/// It holds no work behind the command to be still on, and on a quiet
/// domain nothing after it arrives, so catch-up has nothing to ask for:
/// the leader's trickle is what reaches it.
#[test]
fn a_voter_that_missed_a_command_through_a_long_outage_gets_it_on_a_quiet_domain() {
    let handoff = coord_consensus::RESEND_HANDOFF_CALLS as usize;
    let mut cluster = Cluster::new(79);
    cluster.cut = vec![(0, 2), (1, 2)];
    let c1 = cluster.admit_at(1, 1, &[0, 1]);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, vec![c1]);
    for _ in 0..(3 * handoff) {
        cluster.resend();
        cluster.settle();
    }
    assert!(
        cluster.nodes[2].executed.is_empty(),
        "r2 heard of c1 through the cut"
    );
    assert!(resend_counts(&cluster, 0).handed_off >= 1);
    cluster.cut.clear();
    // Nothing else is admitted: the domain is quiet.
    for _ in 0..=handoff {
        cluster.resend();
        cluster.settle();
    }
    assert_eq!(
        cluster.nodes[2].executed,
        vec![c1],
        "a handed-off proposal never reached the voter once it was back"
    );
}

/// The same, with the voter restarted before the re-send (task-d07).
///
/// What a voter published is kept for its boot, so after a restart it
/// had nothing to publish again, and with r1 down the leader re-sent for
/// ever. r2 learned c2 from the leader's proposal and its own vote and
/// executed it before the restart, so the re-sent proposal is one for a
/// command it executed and retired: it is acknowledged, since the
/// proposal carries the order of r2's durable record.
#[test]
fn a_lost_acknowledgement_is_published_again_after_the_voter_restarts() {
    let mut cluster = Cluster::new(47);
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.crash(1);
    cluster.drop_acks = vec![(2, 0)];
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, vec![c1]);
    cluster.drop_acks.clear();
    cluster.crash(2);
    cluster.revive(2, quorum(ballot(0, 0)));
    cluster.settle_resending(2);
    for i in [0usize, 2] {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
    }
}

/// The same, with the voter restarted before it executed the command
/// (task-d07).
///
/// Its adoption comes back from the durable row with nothing kept to
/// publish again, so the re-sent proposal is adopted again: the same row
/// is written and acknowledged as the first time.
#[test]
fn a_restored_adoption_is_acknowledged_again_on_a_resend() {
    let mut cluster = Cluster::new(53);
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.crash(1);
    cluster.drop_acks = vec![(2, 0)];
    cluster.no_execute = vec![2];
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed, vec![c1]);
    assert_eq!(cluster.nodes[2].executed, vec![c1]);
    cluster.drop_acks.clear();
    cluster.crash(2);
    cluster.revive(2, quorum(ballot(0, 0)));
    cluster.no_execute.clear();
    cluster.settle_resending(2);
    for i in [0usize, 2] {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
    }
}

/// A proposal refused because it reached a voter before that voter
/// promised the ballot is sent again once it has (task-d07).
#[test]
fn a_proposal_refused_ahead_of_the_promise_is_sent_again() {
    let mut cluster = Cluster::new(43);
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.campaign(2, ballot(1, 2));
    let held: Vec<(ReplicaId, Vec<u8>)> = cluster.nodes[1].inbox.drain(..).collect();
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    // The new ballot's first command reaches r1 before r1 has promised.
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    cluster.nodes[1].inbox.extend(held);
    cluster.settle();
    assert_eq!(cluster.nodes[1].follower().ballots().synced(), ballot(1, 2));
    assert_eq!(cluster.nodes[1].executed, vec![c1], "r1 had c2's order");
    cluster.settle_resending(2);
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
    }
}

/// A new leader publishes its re-proposals in a first batch and sends the
/// rest as votes come back, and every one of them reaches every voter
/// (task-d07). Since the takeover gap on #98, "as votes come back" is each
/// voter's adoptions topping it up, not the re-send timer.
///
/// A new leader after a long history put its whole selection on each
/// follower's control lane in one pass, and the lane refused dozens of
/// those frames; nothing sent them again.
#[test]
fn a_new_leader_publishes_its_reproposals_in_batches_and_all_arrive() {
    let batch = coord_consensus::REPROPOSE_BATCH;
    let mut cluster = Cluster::with_capacity(47, 4 * batch);
    // The old leader's proposals reach nobody: every command stays
    // pre-accepted on the followers, and the new leader re-proposes all.
    cluster.drop_proposals = vec![(0, 1), (0, 2)];
    let commands: Vec<CommandId> = (0..(batch as u64 * 2 + 5))
        .map(|n| cluster.admit(n + 1, (n % 250) as u8))
        .collect();
    cluster.settle();
    cluster.drop_proposals.clear();
    cluster.crash(0);
    cluster.proposals_sent.clear();
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    let decision = sync_rows(&cluster.nodes[2].storage).remove(0);
    let proposed_again = decision.entries.len() + decision.reproposed.len();
    assert!(
        proposed_again > batch,
        "only {proposed_again} commands to propose again"
    );
    let first = cluster
        .proposals_sent
        .iter()
        .filter(|(from, to)| *from == 2 && *to == 1)
        .count();
    // The first batch, then the rest as r1's adoptions come back (the
    // takeover gap on #98): each sent once, and none waits for the timer.
    assert_eq!(
        first, proposed_again,
        "the new leader's sends to r1 before its re-send timer ran"
    );
    let wanted: BTreeSet<CommandId> = commands.iter().copied().collect();
    for i in [1usize, 2] {
        let executed: BTreeSet<CommandId> = cluster.nodes[i].executed.iter().copied().collect();
        assert_eq!(executed, wanted, "node {i} before the re-send timer");
    }
    cluster.settle_resending(commands.len() / coord_consensus::RESEND_PER_VOTER + 2);
    for i in [1usize, 2] {
        let executed: BTreeSet<CommandId> = cluster.nodes[i].executed.iter().copied().collect();
        let wanted: BTreeSet<CommandId> = commands.iter().copied().collect();
        assert_eq!(executed, wanted, "node {i}");
    }
}

/// A re-proposal held back from a new leader's first batch, whose batch
/// is refused and presented again, is published with it: its re-sends
/// are timed from that send, and it is not sent again on the next call as
/// a deferred first send (task-d49, #141).
#[test]
fn a_held_back_reproposal_presented_again_is_not_sent_again_at_once() {
    let batch = coord_consensus::REPROPOSE_BATCH;
    let mut cluster = Cluster::with_capacity(47, 4 * batch);
    cluster.drop_proposals = vec![(0, 1), (0, 2)];
    let commands: Vec<CommandId> = (0..(batch as u64 + 5))
        .map(|n| cluster.admit(n + 1, (n % 250) as u8))
        .collect();
    cluster.settle();
    cluster.drop_proposals.clear();
    cluster.crash(0);
    cluster.reject_unpublished = Some((2, commands.clone()));
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    let rejected = cluster
        .rejected
        .expect("a held-back re-proposal's batch was refused");
    let Some(Role::Leader(l)) = cluster.nodes[2].role.as_ref() else {
        unreachable!()
    };
    let p = l.proposal(&rejected).expect("still proposed");
    assert!(p.published, "presented again to every voter, so published");
    assert!(p.sent.is_some(), "its send is stamped once durable");
    let presented = cluster
        .proposed
        .iter()
        .filter(|(from, to, c)| *from == 2 && *to == 1 && *c == rejected)
        .count();
    assert_eq!(presented, 1, "presented again to r1 once");
    let before = cluster.proposed.len();
    cluster.resend();
    cluster.settle();
    assert!(
        !cluster.proposed[before..]
            .iter()
            .any(|(from, _, c)| *from == 2 && *c == rejected),
        "sent again on the next call, as a first send"
    );
    cluster.settle_resending(commands.len() / coord_consensus::RESEND_PER_VOTER + 4);
    for i in [1usize, 2] {
        let executed: BTreeSet<CommandId> = cluster.nodes[i].executed.iter().copied().collect();
        let wanted: BTreeSet<CommandId> = commands.iter().copied().collect();
        assert_eq!(executed, wanted, "node {i}");
    }
}

#[test]
fn competing_campaigns_and_delayed_replies_cannot_establish_divergence() {
    let mut cluster = Cluster::new(7);
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![c1]);
    }
    // r1 campaigns for ballot 1 while r2 campaigns for ballot 2; the leader
    // r0 is deposed by whichever arrives first and follows the highest.
    cluster.campaign(1, ballot(1, 1));
    cluster.campaign(2, ballot(2, 2));
    cluster.settle();
    // Exactly one leader remains: the ballot-2 candidate. Every live node
    // promised ballot 2 and synchronized to it; ballot 1's Sync (if it was
    // ever bound) was rejected wherever ballot 2 was already promised.
    let leaders: Vec<usize> = (0..3)
        .filter(|i| matches!(cluster.nodes[*i].role, Some(Role::Leader(_))))
        .collect();
    assert_eq!(leaders, vec![2]);
    for i in [0usize, 1] {
        let f = cluster.nodes[i].follower();
        assert_eq!(f.ballots().promised(), ballot(2, 2), "node {i}");
        assert_eq!(f.ballots().synced(), ballot(2, 2), "node {i}");
    }
    // Work continues under ballot 2 with identical histories.
    let c2 = cluster.admit(2, 2);
    cluster.settle();
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![c1, c2], "node {i}");
    }
    // A delayed report page for ballot 1 reaching the ballot-2 leader is
    // a wrong-ballot page; it is refused, not merged.
    let stale_page = coord_consensus::paginate(
        &cluster.nodes[0].follower().report(ballot(1, 1)),
        coord_types::ids::StoreInstanceId(
            (cluster.nodes[0].follower().report(ballot(1, 1))).replica.0,
        ),
        16,
    )
    .remove(0);
    let Some(Role::Leader(_)) = &cluster.nodes[2].role else {
        panic!()
    };
    // Give the page to a fresh candidate structure to show the rule.
    let mut asm = coord_consensus::ReportAssembler::new(ballot(2, 2));
    assert_eq!(asm.accept(stale_page), Err(PageError::WrongBallot));
}

#[test]
fn permuted_reports_give_the_same_selection() {
    let mut decisions = Vec::new();
    for seed in [3u64, 11, 19, 23] {
        let mut cluster = Cluster::new(seed);
        cluster.cut = vec![(0, 2), (1, 2)];
        cluster.admit(1, 1);
        cluster.admit(2, 2);
        cluster.admit(3, 3);
        cluster.settle();
        cluster.crash(0);
        cluster.cut.clear();
        cluster.campaign(2, ballot(1, 2));
        cluster.settle();
        let mut rows = sync_rows(&cluster.nodes[2].storage);
        assert_eq!(rows.len(), 1, "seed {seed}");
        decisions.push(rows.remove(0));
    }
    for d in &decisions[1..] {
        assert_eq!(d, &decisions[0]);
    }
}

#[test]
fn a_crash_after_binding_the_sync_republishes_the_same_result() {
    let mut cluster = Cluster::new(5);
    cluster.cut = vec![(0, 2), (1, 2)];
    let c1 = cluster.admit(1, 1);
    cluster.settle();
    cluster.crash(0);
    cluster.cut.clear();
    // r2 campaigns but its Sync never leaves: the Sync frame to r1 is
    // dropped after the row is bound (promises still flow).
    cluster.drop_sync = vec![(2, 1)];
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    let bound = sync_rows(&cluster.nodes[2].storage);
    assert_eq!(bound.len(), 1, "the selection was bound durably");
    assert!(bound[0].entries.contains_key(&c1));
    // r2 crashes and restarts: the promise row says ballot 1 is promised,
    // the Sync row holds the decision; resuming republishes exactly it.
    cluster.crash(2);
    cluster.drop_sync.clear();
    cluster.revive(2, quorum(ballot(0, 0)));
    assert_eq!(
        cluster.nodes[2].follower().ballots().promised(),
        ballot(1, 2)
    );
    let effects = cluster.nodes[2]
        .follower_mut()
        .resume_campaign(bound[0].clone());
    let syncs: Vec<SyncDecision> = effects
        .iter()
        .filter_map(|e| match e {
            Effect::SendWhenDurable { frame, .. } => {
                match ProtocolMessage::decode(frame).unwrap() {
                    ProtocolMessage::Sync(d) => Some(d),
                    _ => None,
                }
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        syncs,
        vec![bound[0].clone(), bound[0].clone()],
        "one per other voter"
    );
    cluster.handle(2, effects);
    cluster.settle();
    assert_eq!(
        sync_rows(&cluster.nodes[2].storage),
        bound,
        "no second selection"
    );
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    assert_eq!(cluster.nodes[1].executed, vec![c1]);
    assert_eq!(cluster.nodes[2].executed, vec![c1]);
    // A campaign for a ballot this replica does not lead is refused.
    let mut lone = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 4,
    });
    lone.step(boot_event(1));
    assert!(lone.campaign(ballot(3, 2)).is_empty());
    assert_eq!(lone.take_rejections(), vec![FollowerRejection::CannotLead]);
    let _ = BTreeMap::<u8, u8>::new();
}

/// Durable payload rows of a node's storage, as recovery consumes them.
fn payload_rows(
    storage: &coord_sim::storage::StorageModel,
) -> Vec<(CommandId, coord_consensus::PayloadRecordV1)> {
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

/// An authenticated peer message.
fn peer_event(from: ReplicaId, message: ProtocolMessage) -> Event {
    Event::Peer(AuthenticatedPeerMessage::new(
        PeerProvenance::from_transport(
            from,
            ReplicaIncarnation::new(1).unwrap(),
            coord_types::wire_v1::PeerRole::Voter,
            1,
        ),
        message.encode(),
    ))
}

/// A durable completion for every batch of `effects`.
fn durable_events(effects: &[Effect]) -> Vec<Event> {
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

#[test]
fn a_synchronized_ballot_is_durable_before_anything_of_the_new_one() {
    // A follower receives a Sync for the ballot it promised. Until the
    // synchronized-ballot row is durable, nothing of the new ballot
    // happens: the old fast set stays in force and no entry is installed,
    // so a crash in that window cannot recover the old source state next
    // to rows of the new ballot.
    let mut c = Cluster::new(3);
    let c1 = c.admit(1, 1);
    c.settle();
    let new = ballot(1, 2);
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(2));
    // Promise the new ballot and make that row durable.
    let promise = f.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for event in durable_events(&promise) {
        f.step(event);
    }
    assert_eq!(f.ballots().promised(), new);
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            c1,
            coord_consensus::SyncEntry {
                command: c1,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: None,
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    // Exactly one batch: the synchronized-ballot row. Nothing else.
    assert_eq!(
        effects.len(),
        1,
        "only the synchronized row is written: {effects:?}"
    );
    let Effect::Persist(batch) = &effects[0] else {
        panic!("{effects:?}")
    };
    assert_eq!(
        f.quorum().ballot(),
        ballot(0, 0),
        "the new ballot is not active before its row is durable"
    );
    assert!(f.table().phase_of(&c1).is_none(), "no entry installed");
    // The row becomes durable: now the ballot is this replica's.
    let barrier = batch.barrier;
    f.step(Event::Storage(StorageEvent::JournalDurable {
        barrier_id: barrier,
        journal_seq: LocalJournalSeq::new(9).unwrap(),
    }));
    assert_eq!(f.quorum().ballot(), new, "activated once durable");
    assert_eq!(f.ballots().synced(), new);
}

/// task-d85 (found by the protocol simulator, row 10, three voters, seed
/// 986, half the acknowledgements between followers lost, no catch-up):
/// a second copy of the Sync whose marker is still being written changes
/// nothing. It activated the ballot at once, before the row was durable:
/// the voter adopted the new ballot's held proposals and acknowledged
/// them, and the release at the marker's durability then dropped those
/// acceptances, so the voter's next report named a fresh pre-acceptance
/// of a command its acknowledgement had helped decide.
#[test]
fn a_sync_sent_again_while_its_marker_is_written_waits_for_the_marker() {
    let mut c = Cluster::new(3);
    let c1 = c.admit(1, 1);
    c.settle();
    let new = ballot(1, 2);
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(2));
    let promise = f.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for event in durable_events(&promise) {
        f.step(event);
    }
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            c1,
            coord_consensus::SyncEntry {
                command: c1,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: None,
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let marker = f.step(peer_event(r(2), ProtocolMessage::Sync(decision.clone())));
    assert_eq!(marker.len(), 1, "the marker's batch: {marker:?}");
    // The leader's copy again, before the marker is durable.
    let again = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    assert!(again.is_empty(), "nothing until the marker: {again:?}");
    assert_eq!(
        f.quorum().ballot(),
        ballot(0, 0),
        "the new ballot is not active before its row is durable"
    );
    assert!(f.table().phase_of(&c1).is_none(), "no entry installed");
    for event in durable_events(&marker) {
        f.step(event);
    }
    assert_eq!(f.quorum().ballot(), new, "activated once durable");
}

#[test]
fn reproposals_follow_the_recovered_order_not_identity_order() {
    // Two selected commands whose identity order is the reverse of their
    // dependency order, plus a command to re-propose. The re-proposed
    // command must depend on the tail of the recovered order, never on
    // whichever identity happens to sort highest.
    let mut c = Cluster::new(3);
    // The new leader holds both selected commands and has executed
    // neither, so the recovered order is what it follows; the command to
    // re-propose reached only it, so it is undecided there. (A command it
    // had executed would not be re-proposed at all.)
    c.no_execute = vec![2];
    let (mut a, mut b) = (c.admit(1, 1), c.admit(2, 2));
    c.settle();
    let mut extra = c.admit_at(3, 3, &[2]);
    // Name them so that the dependency tail is not the largest identity.
    if a < b {
        core::mem::swap(&mut a, &mut b);
    }
    // `b` depends on `a`, so the tail of the order is `b`, while `a` is
    // the larger identity.
    assert!(a > b, "a sorts above b");
    let new = ballot(1, 2);
    let entries = BTreeMap::from([
        (
            a,
            coord_consensus::SyncEntry {
                command: a,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: None,
            },
        ),
        (
            b,
            coord_consensus::SyncEntry {
                command: b,
                phase: Phase::Accept,
                deps: vec![a],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: None,
            },
        ),
    ]);
    if extra == a || extra == b {
        extra = c.admit_at(4, 4, &[2]);
    }
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries,
        reproposed: core::iter::once(extra).collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    // A replica that knows all three commands becomes the new leader.
    let (leader, effects) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    let _ = effects;
    // The re-proposed command follows the recovered order's tail. It may
    // follow the commands this leader committed as well (task-d12): here
    // those are the same two, in whichever order ballot 0 decided them.
    let proposal = leader.proposal(&extra).expect("re-proposed");
    assert_eq!(
        proposal.deps.first(),
        Some(&b),
        "chained after the order tail, not after the largest identity {a:?}"
    );
    assert!(
        proposal.deps.iter().all(|d| *d == a || *d == b),
        "{:?}",
        proposal.deps
    );
}

/// task-d34 (found by the protocol simulator, row 10, three voters, seed
/// 58): an acceptance the selection carries can name a dependency the
/// selection re-proposes, and the re-proposals go on after it.
///
/// x was accepted after r at the source ballot; r was not, and is
/// re-proposed, as is y. Chained after the recovered tail, x among it, r
/// made a cycle with x. Chained after r alone, y and x both followed r:
/// two branches of one key's order, which the voters executed in
/// different orders. Every two of them must be ordered by the
/// dependencies the new leader proposes and installs.
#[test]
fn reproposals_go_on_after_the_entries_that_follow_them() {
    let mut c = Cluster::new(3);
    c.no_execute = vec![2];
    let a = c.admit(1, 1);
    c.settle();
    let (r, x, y) = (
        c.admit_at(2, 2, &[2]),
        c.admit_at(3, 3, &[2]),
        c.admit_at(4, 4, &[2]),
    );
    let new = ballot(1, 2);
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([
            (a, accepted_sync_entry(a, vec![])),
            (x, accepted_sync_entry(x, vec![r])),
        ]),
        reproposed: [r, y].into_iter().collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let (leader, _) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    assert_totally_ordered(&leader, &decision, &[a, r, x, y]);
}

/// The same, with the re-proposed command already executed at the new
/// leader (task-d34 review): a reporter behind the source ballot
/// re-proposed a command the at-source voters retired. It keeps the
/// dependencies it was decided with, and the entries that follow it are
/// still proposed, after it. Skipped along with it, they were proposed
/// nowhere, and everything chained after them waited.
#[test]
fn entries_that_follow_a_reproposed_command_the_leader_executed_are_proposed() {
    let mut c = Cluster::new(3);
    let a = c.admit(1, 1);
    let r = c.admit(2, 2);
    c.settle();
    c.no_execute = vec![2];
    let (x, y) = (c.admit_at(3, 3, &[2]), c.admit_at(4, 4, &[2]));
    let new = ballot(1, 2);
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([
            (a, accepted_sync_entry(a, vec![])),
            (x, accepted_sync_entry(x, vec![r])),
        ]),
        reproposed: [r, y].into_iter().collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let (leader, _) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    assert!(leader.proposal(&r).is_none(), "r keeps its decided order");
    let proposed = leader
        .proposal(&x)
        .expect("x, which follows r, is proposed");
    assert_eq!(proposed.deps, vec![r]);
    assert_totally_ordered(&leader, &decision, &[r, x, y]);
}

/// task-d71 (protocol_sim row 5, three voters, seed 822): two entries
/// that wait last on different re-proposals are ordered by the
/// re-proposal between them, whichever identity sorts first. Recovery's
/// possible-fast rule keeps a candidate beside such an adopted command on
/// this order; two entries waiting last on the same re-proposal are not
/// ordered by it, and that rule still re-proposes the candidate.
#[test]
fn entries_that_wait_on_different_reproposals_are_ordered() {
    let mut c = Cluster::new(3);
    c.no_execute = vec![2];
    let a = c.admit(1, 1);
    c.settle();
    let (d, e, x, y) = (
        c.admit_at(2, 2, &[2]),
        c.admit_at(3, 3, &[2]),
        c.admit_at(4, 4, &[2]),
        c.admit_at(5, 5, &[2]),
    );
    let new = ballot(1, 2);
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([
            (a, accepted_sync_entry(a, vec![])),
            (x, accepted_sync_entry(x, vec![d])),
            (y, accepted_sync_entry(y, vec![e])),
        ]),
        reproposed: [d, e].into_iter().collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let (leader, _) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    assert_totally_ordered(&leader, &decision, &[a, d, e, x, y]);
}

fn accepted_sync_entry(command: CommandId, deps: Vec<CommandId>) -> coord_consensus::SyncEntry {
    coord_consensus::SyncEntry {
        command,
        phase: Phase::Accept,
        deps,
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 0,
        admission: None,
    }
}

/// Every two of `commands` are ordered by the dependencies the selection
/// installs or `leader` proposes, and none is on a cycle. A command with
/// neither (decided before, and not proposed again) orders nothing
/// further.
fn assert_totally_ordered(leader: &Leader, decision: &SyncDecision, commands: &[CommandId]) {
    let deps_of = |cmd: &CommandId| -> Vec<CommandId> {
        match leader.proposal(cmd) {
            Some(p) => p.deps.clone(),
            None => decision
                .entries
                .get(cmd)
                .map(|e| e.deps.clone())
                .unwrap_or_default(),
        }
    };
    let reaches = |from: &CommandId, to: &CommandId| -> bool {
        let mut seen = std::collections::BTreeSet::new();
        let mut stack = deps_of(from);
        while let Some(d) = stack.pop() {
            if d == *to {
                return true;
            }
            if seen.insert(d) && commands.contains(&d) {
                stack.extend(deps_of(&d));
            }
        }
        false
    };
    for p in commands {
        assert!(!reaches(p, p), "{p:?} is on a cycle");
        for q in commands {
            if p < q {
                assert!(
                    reaches(p, q) || reaches(q, p),
                    "{p:?} ({:?}) and {q:?} ({:?}) are unordered",
                    deps_of(p),
                    deps_of(q)
                );
            }
        }
    }
}

/// task-d33 (found by the protocol simulator, row 4, three voters, seed
/// 11): the selection re-proposes r, which the new leader has already
/// committed, and carries x accepted after r.
///
/// A committed command is not proposed again, and x waited on r's
/// re-proposal, so x was never proposed and nothing chained after it; y
/// went on after r. x and y were two branches of one key's order, and a
/// voter that joined the ballot late executed them the other way round.
#[test]
fn an_entry_after_a_command_the_leader_committed_is_in_the_chain() {
    for executed in [false, true] {
        let mut c = Cluster::new(3);
        c.admit(1, 1);
        c.settle();
        if !executed {
            c.no_execute = vec![2];
        }
        let r = c.admit(2, 2);
        c.settle();
        let (x, y) = (c.admit_at(3, 3, &[2]), c.admit_at(4, 4, &[2]));
        let new = ballot(1, 2);
        let decision = SyncDecision {
            ballot: new,
            source_ballot: ballot(0, 0),
            entries: BTreeMap::from([(
                x,
                coord_consensus::SyncEntry {
                    command: x,
                    phase: Phase::Accept,
                    deps: vec![r],
                    path: coord_consensus::empty_path(),
                    paths: Vec::new(),
                    seqnum: 0,
                    admission: None,
                },
            )]),
            reproposed: [r, y].into_iter().collect(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        let (leader, _) = Leader::from_recovered(
            c.nodes[2].role.take().map(role_into_recovered).unwrap(),
            quorum(new),
            &decision,
        );
        assert!(
            leader.proposal(&r).is_none(),
            "executed {executed}: the committed r was proposed again"
        );
        let Some(px) = leader.proposal(&x) else {
            panic!("executed {executed}: x was never proposed")
        };
        assert_eq!(
            px.deps,
            vec![r],
            "x keeps the dependencies it was accepted with"
        );
        let py = leader.proposal(&y).expect("y re-proposed");
        assert!(
            py.deps.contains(&x),
            "executed {executed}: y ({:?}) does not follow x: two branches after r",
            py.deps
        );
    }
}

/// The role-independent state of whichever role a node holds.
fn role_into_recovered(role: Role) -> coord_consensus::RecoveredState {
    match role {
        Role::Leader(l) => l.into_recovered(),
        Role::Follower(f) => f.into_recovered(),
    }
}

#[test]
fn a_receiving_follower_that_crashes_on_the_marker_still_holds_the_selection() {
    // The synchronized-ballot marker and the selection it records go down
    // together. A marker alone would let this replica restart claiming it
    // had synchronized to ballot B while its ledger still held the old
    // state, and recovery selection treats the highest synchronized
    // ballot as the authoritative source of accepted state.
    let mut c = Cluster::new(3);
    let c1 = c.admit(1, 1);
    let new = ballot(1, 2);
    let f = c.nodes[1].follower_mut();
    let promise = f.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for event in durable_events(&promise) {
        f.step(event);
    }
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            c1,
            coord_consensus::SyncEntry {
                command: c1,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: None,
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let bound = f.step(peer_event(r(2), ProtocolMessage::Sync(decision.clone())));
    // Exactly one batch, and it carries both rows: nothing can be durable
    // without the other.
    assert_eq!(bound.len(), 1, "{bound:?}");
    let Effect::Persist(batch) = &bound[0] else {
        panic!("{bound:?}")
    };
    // The third row is c1's own ballot-0 pre-acceptance, demoted in the
    // same batch: until the entry is installed over it, a report labels
    // it with the new ballot (task-d74).
    assert_eq!(
        batch.updates.len(),
        3,
        "the marker, the selection and the demotion"
    );
    // Make that batch durable and crash before anything else happens.
    let durable = coord_core::effect::PersistBatch {
        barrier: batch.barrier,
        base: batch.base,
        updates: batch.updates.clone(),
    };
    let barrier = batch.barrier;
    c.nodes[1].storage.submit(durable);
    c.nodes[1].storage.complete(barrier).unwrap();
    assert_eq!(
        sync_rows(&c.nodes[1].storage).len(),
        1,
        "the selection is durable with the marker"
    );
    // Restart: the synchronized ballot and the selection come back
    // together, and the selection's command is queued for installation.
    c.crash(1);
    c.revive(1, quorum(new));
    assert_eq!(c.nodes[1].follower().ballots().synced(), new);
    let recovered = sync_rows(&c.nodes[1].storage);
    assert_eq!(recovered, vec![decision], "the selection survived");
}

#[test]
fn a_sync_installs_the_selected_per_key_evidence_not_only_the_combined_digest() {
    // A replica pre-accepted a command in its own order, so its per-key
    // log carries its own digest. The selection recovery binds carries the
    // leader's per-key digests; installing it must realign the log to
    // them. Replacing only the combined digest would leave the next
    // command this replica pre-accepts derived from the local tail, and a
    // later recovery would compare fast-set evidence nobody else holds.
    let mut c = Cluster::new(3);
    let c1 = c.admit(1, 1);
    let key = coord_consensus::CONSERVATIVE_KEY.to_vec();
    let local = c.nodes[1].follower().table().path_head(&key);
    let chosen = Digest32([42; 32]);
    assert_ne!(
        local, chosen,
        "the selection disagrees with the local order"
    );
    let new = ballot(1, 2);
    let f = c.nodes[1].follower_mut();
    let promise = f.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for event in durable_events(&promise) {
        f.step(event);
    }
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            c1,
            coord_consensus::SyncEntry {
                command: c1,
                phase: Phase::Accept,
                deps: vec![],
                path: chosen,
                paths: vec![(key.clone(), chosen)],
                seqnum: 7,
                admission: None,
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let bound = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    for event in durable_events(&bound) {
        f.step(event);
    }
    let record = f.table().record(&c1).expect("installed").clone();
    assert_eq!(record.path, chosen, "the combined evidence is the leader's");
    assert_eq!(
        record.paths,
        vec![(key.clone(), chosen)],
        "the per-key evidence is installed, not only the combined digest"
    );
    assert_eq!(record.synced_seq, Some(7));
    // The entry takes the command out of the log's suffix, so the head no
    // longer digests the local order. Numbered in the ballot it was
    // ordered in, it does not move the log's position (task-d68): the head
    // is the prefix the log had, and the next fresh proposal this replica
    // adopts moves it to the new leader's path.
    let log = f.table().log(&key).expect("touched");
    assert_eq!(log.pending(), &[] as &[coord_types::CommandId]);
    assert_eq!(log.position(), None);
    assert_ne!(f.table().path_head(&key), local, "not the local order");
    assert_eq!(f.table().path_head(&key), coord_consensus::empty_path());
}

#[test]
fn a_sync_row_without_admission_facts_is_refused() {
    // A Sync row names the admission facts of every entry (task-d14).
    // Rows of the two earlier layouts name none, and a selection read
    // back without them would install and execute each entry under
    // whatever facts this replica happens to hold -- the divergence the
    // facts exist to prevent. They are refused as corrupt, loudly, not
    // read as a selection without facts.
    #[derive(serde::Serialize)]
    struct EntryV1 {
        command: CommandId,
        phase: Phase,
        deps: Vec<CommandId>,
    }
    #[derive(serde::Serialize)]
    struct EntryV2 {
        command: CommandId,
        phase: Phase,
        deps: Vec<CommandId>,
        path: Digest32,
        paths: Vec<(Vec<u8>, Digest32)>,
        seqnum: u64,
    }
    #[derive(serde::Serialize)]
    struct Decision<E> {
        ballot: Ballot,
        source_ballot: Ballot,
        entries: BTreeMap<CommandId, E>,
        reproposed: std::collections::BTreeSet<CommandId>,
    }
    #[derive(serde::Serialize)]
    struct Record<E> {
        decision: Decision<E>,
    }
    let mut c = Cluster::new(3);
    let c1 = c.admit(1, 1);
    let row = |version: u16, payload: Vec<u8>| {
        coord_store_api::envelope::StoreEnvelopeV1 {
            record_kind: coord_consensus::SYNC_KIND,
            schema_version: version,
            payload,
        }
        .encode()
        .unwrap()
    };
    let v1 = Record {
        decision: Decision {
            ballot: ballot(1, 2),
            source_ballot: ballot(0, 0),
            entries: BTreeMap::from([(
                c1,
                EntryV1 {
                    command: c1,
                    phase: Phase::Commit,
                    deps: vec![],
                },
            )]),
            reproposed: Default::default(),
        },
    };
    let v2 = Record {
        decision: Decision {
            ballot: ballot(1, 2),
            source_ballot: ballot(0, 0),
            entries: BTreeMap::from([(
                c1,
                EntryV2 {
                    command: c1,
                    phase: Phase::Commit,
                    deps: vec![],
                    path: coord_consensus::empty_path(),
                    paths: Vec::new(),
                    seqnum: 0,
                },
            )]),
            reproposed: Default::default(),
        },
    };
    for (version, payload) in [
        (1, postcard::to_allocvec(&v1).unwrap()),
        (2, postcard::to_allocvec(&v2).unwrap()),
    ] {
        let err = decode_sync(&row(version, payload)).expect_err("no facts, no selection");
        assert!(
            format!("{err:?}").contains("without admission facts"),
            "version {version}: {err:?}"
        );
    }
    // The row this revision writes carries the new version and reads
    // back with its facts, and a version nobody knows is refused.
    let decision = SyncDecision {
        ballot: ballot(1, 2),
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            c1,
            coord_consensus::SyncEntry {
                command: c1,
                phase: Phase::Commit,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: Some(Digest32([7; 32])),
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    // A version 3 row (task-d14's) names no counted stores, and reads
    // back whole with none (task-d121).
    let v3 = Record {
        decision: Decision {
            ballot: decision.ballot,
            source_ballot: decision.source_ballot,
            entries: decision.entries.clone(),
            reproposed: decision.reproposed.clone(),
        },
    };
    assert_eq!(
        decode_sync(&row(3, postcard::to_allocvec(&v3).unwrap()))
            .expect("a version 3 row reads")
            .decision,
        decision,
    );
    // The row this revision writes carries the stores the selection
    // counted.
    let decision = SyncDecision {
        counted: BTreeMap::from([(
            r(1),
            coord_consensus::CountedStore {
                incarnation: coord_types::ids::ReplicaIncarnation::new(3).unwrap(),
                store: coord_types::ids::StoreInstanceId([0x51; 16]),
            },
        )]),
        ..decision
    };
    // A version 4 row (C1's) names no nothing re-proposals, and reads
    // back whole with none (task-d121, C2).
    #[derive(serde::Serialize)]
    struct DecisionV4 {
        ballot: Ballot,
        source_ballot: Ballot,
        entries: BTreeMap<CommandId, coord_consensus::SyncEntry>,
        reproposed: std::collections::BTreeSet<CommandId>,
        counted: BTreeMap<ReplicaId, coord_consensus::CountedStore>,
    }
    #[derive(serde::Serialize)]
    struct RecordV4 {
        decision: DecisionV4,
    }
    let v4 = RecordV4 {
        decision: DecisionV4 {
            ballot: decision.ballot,
            source_ballot: decision.source_ballot,
            entries: decision.entries.clone(),
            reproposed: decision.reproposed.clone(),
            counted: decision.counted.clone(),
        },
    };
    assert_eq!(
        decode_sync(&row(4, postcard::to_allocvec(&v4).unwrap()))
            .expect("a version 4 row reads")
            .decision,
        decision,
    );
    // The row this revision writes carries the re-proposals the
    // selection decided as nothing.
    let c2 = c.admit(2, 2);
    let decision = SyncDecision {
        reproposed: [c2].into(),
        nothing: [c2].into(),
        ..decision
    };
    let current = coord_consensus::encode_sync(&coord_consensus::SyncRecordV1 {
        decision: decision.clone(),
    })
    .unwrap();
    let env = coord_store_api::envelope::StoreEnvelopeV1::decode(&current).unwrap();
    assert_eq!(env.schema_version, coord_consensus::SYNC_SCHEMA_VERSION);
    assert_eq!(env.schema_version, 5);
    assert_eq!(decode_sync(&current).unwrap().decision, decision);
    assert!(
        decode_sync(&row(coord_consensus::SYNC_SCHEMA_VERSION + 1, env.payload)).is_err(),
        "an unknown version is refused"
    );
}

#[test]
fn a_report_after_a_sync_never_omits_a_selected_command_it_still_owes() {
    // A follower can accept Sync B durably and still lack the payload of
    // a command B selected. The report came straight from the durable
    // command ledger, which does not hold that command, while its
    // `committed_ballot` announced B: a candidate reading the report as
    // the source for B would conclude the command was never accepted and
    // drop it. The selection is part of what this replica knows and the
    // report has to say so.
    let mut c = Cluster::new(3);
    let new = ballot(1, 2);
    let f = c.nodes[1].follower_mut();
    let promise = f.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for event in durable_events(&promise) {
        f.step(event);
    }
    // A command this replica has never seen the payload of.
    let unseen = CommandId(coord_types::identity::Digest32([0x5c; 32]));
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            unseen,
            coord_consensus::SyncEntry {
                command: unseen,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: None,
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let bound = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    for event in durable_events(&bound) {
        f.step(event);
    }
    assert_eq!(f.ballots().synced(), new, "Sync B is durable");
    assert!(
        f.missing_payloads().contains(&unseen),
        "the payload is still owed"
    );

    // Another election begins before the payload arrives.
    let later = ballot(2, 0);
    let _ = f.step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: later,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    let report = f.report(later);
    assert_eq!(
        report.committed_ballot, new,
        "it reports the ballot it synced"
    );
    let entry = report
        .entries
        .iter()
        .find(|e| e.command == unseen)
        .expect("the selected command is in the report, not silently absent");
    assert_eq!(entry.phase, Phase::Accept);
    assert!(
        !entry.payload_present,
        "and it says plainly that the payload is still outstanding"
    );
}

#[test]
fn one_reporter_without_a_payload_does_not_stop_a_recoverable_campaign() {
    // The half-initialized guard was applied per report, so a replica
    // reporting a durable selection whose payload transfer was still in
    // flight failed the whole campaign — exactly when recovery is needed.
    // The guard's purpose is that nothing selects accepted state nobody
    // can supply, so it belongs across the report set.
    let config = quorum(ballot(1, 0));
    let command = CommandId(coord_types::identity::Digest32([0x77; 32]));
    let entry = |payload_present| coord_consensus::ReportEntry {
        command,
        phase: Phase::Accept,
        deps: vec![],
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 0,
        keys: Vec::new(),
        payload_present,
        admission: None,
    };
    let report = |replica, payload_present| coord_consensus::RecoveryReport {
        replica,
        ballot: config.ballot(),
        committed_ballot: ballot(0, 0),
        entries: vec![entry(payload_present)],
    };
    // One reporter still owes the payload; another has it.
    let mixed = [report(r(0), false), report(r(1), true)];
    let decision = coord_consensus::select(&config, &mixed).expect("recoverable");
    assert!(
        decision.entries.contains_key(&command),
        "the command is selected, not dropped"
    );
    // Nobody at all: still a dead end, as before.
    let nobody = [report(r(0), false), report(r(1), false)];
    assert!(matches!(
        coord_consensus::select(&config, &nobody),
        Err(coord_consensus::RecoveryError::HalfInitialized { .. })
    ));
}

#[test]
fn a_campaign_selects_without_a_reporter_holding_a_payload_nobody_has() {
    // Five voters. r4 fell far behind and installed a Sync naming x, whose
    // payload never reached it; the others executed x and retired it, so
    // their reports leave it out and nobody can supply the payload. Every
    // campaign whose majority included r4's report failed as
    // `HalfInitialized` (the five-node Jepsen stalls on #98). A majority
    // without that report is as sound a basis as any other.
    let voters: BTreeSet<ReplicaId> = (0..5).map(r).collect();
    let config = BallotConfiguration::c2_default(epoch(), ballot(3, 0), voters).unwrap();
    let x = CommandId(Digest32([0x78; 32]));
    let dead = coord_consensus::ReportEntry {
        command: x,
        phase: Phase::Accept,
        deps: vec![],
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 0,
        keys: Vec::new(),
        payload_present: false,
        admission: None,
    };
    let report = |replica, entries| RecoveryReport {
        replica,
        ballot: config.ballot(),
        committed_ballot: ballot(2, 1),
        entries,
    };
    let deliver = |c: &mut coord_consensus::Campaign, rep: &RecoveryReport| {
        c.promise(
            rep.replica,
            coord_types::ids::StoreInstanceId(rep.replica.0),
        );
        for page in
            coord_consensus::paginate(rep, coord_types::ids::StoreInstanceId(rep.replica.0), 64)
        {
            c.page(page).unwrap();
        }
    };

    let mut c = coord_consensus::Campaign::new(config.clone());
    c.own_report(report(r(0), vec![]));
    deliver(&mut c, &report(r(4), vec![dead.clone()]));
    deliver(&mut c, &report(r(1), vec![]));
    assert_eq!(
        c.try_select(usize::MAX, |_, _| false),
        Ok(None),
        "no majority without r4 yet: wait for the others rather than fail"
    );
    deliver(&mut c, &report(r(2), vec![]));
    let decision = c
        .try_select(usize::MAX, |_, _| false)
        .expect("selected without r4's report")
        .expect("a majority without r4");
    assert!(
        !decision.entries.contains_key(&x) && !decision.reproposed.contains(&x),
        "nothing is selected that nobody can supply"
    );

    // The candidate's own report is never set aside: it waits while a
    // voter has not reported, and fails once every voter has.
    let mut own = coord_consensus::Campaign::new(config.clone());
    own.own_report(report(r(0), vec![dead]));
    for i in 1..4 {
        deliver(&mut own, &report(r(i), vec![]));
    }
    assert_eq!(own.try_select(usize::MAX, |_, _| false), Ok(None));
    deliver(&mut own, &report(r(4), vec![]));
    assert!(matches!(
        own.try_select(usize::MAX, |_, _| false),
        Err(RecoveryError::HalfInitialized { replica, command })
            if replica == r(0) && command == x
    ));
}

#[test]
fn a_campaign_supplies_what_its_candidate_executed() {
    let facts = Digest32([0x78; 32]);
    // Stress run d12-15, three voters: r2 far behind (401 executed against
    // 3092) held x at ACCEPT from ballot 3's Sync without its payload. r1
    // executed x at 1185 and still held it, but a report leaves out what
    // its replica executed long ago, so r1's own report did not name it.
    // r1 reached only r2, and every campaign failed as `HalfInitialized`
    // naming r2. The candidate knows x was decided: it selects x and
    // commits it before binding.
    let config = quorum(ballot(4, 1));
    let x = CommandId(Digest32([0x79; 32]));
    let d = CommandId(Digest32([0x7a; 32]));
    let report = |replica, entries| RecoveryReport {
        replica,
        ballot: config.ballot(),
        committed_ballot: ballot(3, 0),
        entries,
    };
    let mut c = coord_consensus::Campaign::new(config.clone());
    c.own_report(report(r(1), vec![]));
    let behind = report(
        r(2),
        vec![coord_consensus::ReportEntry {
            command: x,
            phase: Phase::Accept,
            deps: vec![d],
            path: coord_consensus::empty_path(),
            paths: Vec::new(),
            seqnum: 1184,
            keys: Vec::new(),
            payload_present: false,
            admission: Some(facts),
        }],
    );
    c.promise(r(2), coord_types::ids::StoreInstanceId(r(2).0));
    for page in coord_consensus::paginate(
        &behind,
        coord_types::ids::StoreInstanceId(behind.replica.0),
        64,
    ) {
        c.page(page).unwrap();
    }
    assert_eq!(
        c.try_select(usize::MAX, |_, _| false),
        Ok(None),
        "nobody supplies x and no majority remains without r2: wait"
    );
    // The candidate comes to supply x, as a payload or an execution does
    // (task-d33): the same reports are assembled again.
    c.supply_moved();
    let decision = c
        .try_select(usize::MAX, |command, _| *command == x)
        .expect("the candidate supplies x")
        .expect("selected");
    assert_eq!(decision.entries[&x].deps, vec![d]);
    c.commit_executed(|command| (*command == x).then(|| (vec![], facts)));
    assert_eq!(
        c.decision().unwrap().entries[&x].phase,
        Phase::Accept,
        "executed under other dependencies: not on the entry's word (task-d151)"
    );
    let others = Digest32([0x79; 32]);
    c.commit_executed(|command| (*command == x).then(|| (vec![d], others)));
    assert_eq!(
        c.decision().unwrap().entries[&x].phase,
        Phase::Accept,
        "executed under other facts (task-d151)"
    );
    c.commit_executed(|command| (*command == x).then(|| (vec![d], facts)));
    assert_eq!(
        c.decision().unwrap().entries[&x].phase,
        Phase::Commit,
        "executed by the candidate: committed before binding"
    );
}

/// task-d151 (Gemini on #462): what a candidate executes and forgets while
/// its selection waits for a payload is compared with its row before the
/// selection is bound.
///
/// r2's Sync has x at ACCEPT and 40 commands decided whose payloads it lacks:
/// it still installs those when it campaigns. Its table holds 32. Both
/// reports have x at ACCEPT and the 40 as decided, and the selection waits for
/// their payloads. Meanwhile the old leader's frontier commits x, r2 executes
/// it, and then the 40 as their payloads come. A payload that takes room in its
/// full table has it forget x. The last of the 40 ends the wait. Left at
/// ACCEPT, x would be proposed by nobody again.
fn forgets_what_it_selected(
    row: impl Fn(CommandRecord) -> Option<CommandRecord>,
) -> (Follower, CommandId) {
    let (b2, b3) = (ballot(2, 0), ballot(3, 2));
    let commands: Vec<_> = (1..=40u64).map(outside_command).collect();
    let mut entries: BTreeMap<_, _> = (1..=40)
        .map(|n| {
            let record = chained_record(&commands, n);
            let mut entry = sync_entry(commands[n - 1].0, Phase::Commit, record.payload.unwrap());
            entry.deps = record.deps;
            (entry.command, entry)
        })
        .collect();
    let mut f = standalone(2, 32);
    // It holds x, on another key.
    let (x, admit) = admission(901, 9);
    settle_collecting(&mut f, admit);
    let facts = f.payload(&x).unwrap().admission_digest();
    entries.insert(x, sync_entry(x, Phase::Accept, facts));
    step_durably(
        &mut f,
        peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot: b2,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    settle_collecting(
        &mut f,
        peer_event(
            r(0),
            ProtocolMessage::Sync(SyncDecision {
                ballot: b2,
                source_ballot: ballot(0, 0),
                entries: entries.clone(),
                reproposed: BTreeSet::new(),
                counted: Default::default(),
                nothing: Default::default(),
            }),
        ),
    );
    assert_eq!(f.ballots().synced(), b2);
    // The leader proposes x again, as it does an entry at ACCEPT, and then y,
    // whose payload r2 lacks and has no room for a placeholder of.
    let y = outside_command(99);
    for (seqnum, command, admission) in [(0, x, facts), (1, y.0, y.1.admission_digest())] {
        let proposal = coord_consensus::FastAck {
            replica: r(0),
            ballot: b2,
            command,
            deps: vec![],
            paths: Vec::new(),
            path: coord_consensus::empty_path(),
            admission,
            seqnum: Some(seqnum),
        };
        settle_collecting(
            &mut f,
            peer_event(r(0), ProtocolMessage::Proposal(proposal)),
        );
    }
    assert_eq!(f.table().phase_of(&y.0), None);
    let held = f.table().record(&x).unwrap().clone();
    assert_eq!(held.phase, Phase::Accept, "{:?}", f.take_rejections());

    // It campaigns. r1 reports as it does, and the selection waits.
    let asked = f.campaign(b3);
    for e in durable_events(&asked) {
        settle_collecting(&mut f, e);
    }
    let mut report = f.report(b3);
    report.replica = r(1);
    for entry in &mut report.entries {
        entry.payload_present = true;
    }
    deliver_report(&mut f, &report);
    let chosen = |f: &Follower| f.campaign_state().unwrap().decision().cloned();
    let decision = chosen(&f).unwrap_or_else(|| panic!("{:?}", f.take_rejections()));
    assert_eq!(decision.entries[&x].phase, Phase::Accept);
    assert_eq!(decision.entries.len(), 41);

    // The frontier of the ballot that it still follows commits x.
    let committed = ProtocolMessage::Committed {
        ballot: b2,
        through: 0,
    };
    settle_collecting(&mut f, peer_event(r(0), committed));
    execute_all(&mut f);
    assert_eq!(f.table().phase_of(&x), Some(Phase::Executed));
    let late = commands[37].0;
    for (command, payload) in commands {
        // y's payload takes room in a full table, which lets go of what it
        // executed; the next execution drops what is kept of x.
        if command == late {
            let (command, payload) = y.clone();
            settle_collecting(
                &mut f,
                peer_event(r(0), ProtocolMessage::PayloadResponse { command, payload }),
            );
        }
        settle_collecting(
            &mut f,
            peer_event(r(1), ProtocolMessage::PayloadResponse { command, payload }),
        );
        execute_all(&mut f);
    }
    assert!(f.table().forgotten(&x), "x is still in the window");
    assert_eq!(f.executed_rows_wanted(), vec![x]);
    assert_eq!(
        chosen(&f).unwrap().entries[&x].phase,
        Phase::Accept,
        "not bound"
    );
    let effects = f.executed_rows([(x, row(held))]);
    if f.campaign_state().is_none() {
        assert!(effects.is_empty(), "nothing bound, no Sync sent");
    }
    for e in durable_events(&effects) {
        settle_collecting(&mut f, e);
    }
    (f, x)
}

#[test]
fn what_a_candidate_forgets_while_it_waits_is_compared_with_its_row() {
    let (mut f, x) = forgets_what_it_selected(Some);
    let won = f
        .won()
        .cloned()
        .unwrap_or_else(|| panic!("{:?}", f.take_rejections()));
    assert_eq!(won.entries[&x].phase, Phase::Commit);

    // It ran under other facts: two decisions of one command. The campaign
    // ends before anything of it is bound or sent.
    let others = Digest32([0x79; 32]);
    let (mut f, x) = forgets_what_it_selected(|row| {
        Some(CommandRecord {
            payload: Some(others),
            ..row
        })
    });
    assert!(f.won().is_none() && f.campaign_state().is_none());
    assert_eq!(f.halted(), Some(x));
    let rejections = f.take_rejections();
    assert!(
        rejections.iter().any(|r| matches!(
            r,
            FollowerRejection::Campaign(RecoveryError::IncompatibleAdmission {
                command,
                second,
                ..
            }) if *command == x && *second == others
        )),
        "{rejections:?}"
    );

    // It ran under other dependencies: what the reports say of x stays an
    // acceptance.
    let (f, x) = forgets_what_it_selected(|row| {
        Some(CommandRecord {
            deps: vec![outside_command(98).0],
            ..row
        })
    });
    assert_eq!(f.won().unwrap().entries[&x].phase, Phase::Accept);

    // Without a row it can't tell, and gives the campaign up.
    let (mut f, x) = forgets_what_it_selected(|_| None);
    assert!(f.won().is_none() && f.campaign_state().is_none());
    assert!(f.take_rejections().contains(&FollowerRejection::Campaign(
        RecoveryError::ExecutedWithoutRow { command: x }
    )));
}

/// task-d151 (Astra on #462): the same for a command executed and retired
/// before the selection, which its ledger still told of then.
///
/// r2 executed 80 commands that its journal says are durable only at the end:
/// its table forgets the first ones at once, so its report leaves x out, and
/// its ledger drops them at the next execution. Its selection has x at ACCEPT
/// from r1's report, and waits for y's payload. Meanwhile r2 executes z.
#[test]
fn what_a_candidate_drops_from_its_ledger_while_it_waits_is_compared_with_its_row() {
    let mut cluster = Cluster::new(29);
    cluster.nodes[2].follower_mut().track_execution_durability();
    let mut executed = Vec::new();
    for n in 0..80u64 {
        executed.push(cluster.admit(n + 1, 1));
        cluster.settle();
    }
    cluster.no_execute = vec![2];
    cluster.no_fetch = vec![2];
    let z = cluster.admit(81, 1);
    cluster.settle();
    let y = cluster.admit_at(82, 1, &[0, 1]);
    cluster.settle();
    let y_payload = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == y)
        .expect("the submission's payload row")
        .1;
    let (x, row) = {
        let rows: BTreeMap<_, _> = dependency_rows(&cluster.nodes[2].storage)
            .into_iter()
            .collect();
        (executed[1], rows[&executed[1]].clone())
    };
    let Some(Role::Follower(mut f)) = cluster.nodes[2].role.take() else {
        panic!("r2 follows");
    };
    assert_eq!(f.next_executable(), Some(z));
    f.executions_durable_through(f.executed_through());
    assert!(f.table().forgotten(&x));

    let b = ballot(1, 2);
    let asked = f.campaign(b);
    for e in durable_events(&asked) {
        settle_collecting(&mut f, e);
    }
    let accepted = |c: CommandId, deps: &[CommandId], facts: Digest32| {
        let mut entry = accepted_entry(c, deps);
        entry.admission = Some(facts);
        entry
    };
    let mut entries = vec![
        accepted(x, &row.deps, row.payload.unwrap()),
        accepted(y, &[z], y_payload.admission_digest()),
    ];
    entries.sort_by_key(|e| e.command);
    let report = RecoveryReport {
        replica: r(1),
        ballot: b,
        committed_ballot: ballot(0, 0),
        entries,
    };
    deliver_report(&mut f, &report);
    let phase = |f: &Follower| {
        let decision = f.campaign_state()?.decision()?;
        Some(decision.entries[&x].phase)
    };
    assert_eq!(phase(&f), Some(Phase::Accept), "{:?}", f.take_rejections());
    assert!(f.executed_rows_wanted().is_empty());

    execute_all(&mut f);
    settle_collecting(
        &mut f,
        peer_event(
            r(1),
            ProtocolMessage::PayloadResponse {
                command: y,
                payload: y_payload,
            },
        ),
    );
    assert_eq!(f.executed_rows_wanted(), vec![x]);
    assert!(f.won().is_none());
    let effects = f.executed_rows([(x, Some(row))]);
    for e in durable_events(&effects) {
        settle_collecting(&mut f, e);
    }
    assert_eq!(f.won().unwrap().entries[&x].phase, Phase::Commit);
}

/// Execute what `f` can.
fn execute_all(f: &mut Follower) {
    while let Some(c) = f.next_executable() {
        let done = AppliedOutcome {
            position: f.executed_through().checked_next().unwrap(),
            revision: None,
            result_digest: Digest32(c.0.0),
            response: Vec::new(),
        };
        for e in durable_events(&f.applied(c, &done).unwrap()) {
            settle_collecting(f, e);
        }
    }
}

/// A Sync leaves no acceptance of an earlier ballot that it does not carry
/// (task-d11).
///
/// r1 adopts x under ballot 0 and is restarted, so its table holds x at
/// ACCEPT from its rows. Ballot 1 is selected without r1's report and
/// re-proposes x; its leader and another voter would adopt x again, with
/// the dependencies ballot 1's leader orders it after. r1 then installs
/// ballot 1's Sync, which does not carry x as an entry. A report is
/// labelled with the synchronized ballot, so r1 used to report ballot 0's
/// acceptance of x as ballot 1's: beside a ballot-1 report of x under
/// other dependencies, every later selection failed as
/// `IncompatibleAccepted` (the three-voter stress stalls), and without
/// one, a selection installed dependencies no ballot-1 quorum agreed on.
/// The acceptance is demoted to PRE-ACCEPT, durably with the marker, so a
/// restart cannot bring it back.
#[test]
fn a_sync_leaves_no_acceptance_of_an_earlier_ballot() {
    let mut cluster = Cluster::new(47);
    let a = cluster.admit(1, 1);
    let x = cluster.admit(2, 1);
    cluster.no_execute = vec![1];
    cluster.settle();
    // Restarted: the in-memory commit is gone, the ACCEPT row is not.
    cluster.crash(1);
    cluster.revive(1, quorum(ballot(0, 0)));
    let before = cluster.nodes[1].follower().report(ballot(1, 0));
    let entry = before.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!((entry.phase, entry.deps.clone()), (Phase::Accept, vec![a]));

    // Ballot 1 is r0's again, so r1 is in its fast set ({r0, r1}).
    let b1 = ballot(1, 0);
    let effects = cluster.nodes[1].step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: b1,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, effects);
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::new(),
        reproposed: [x].into_iter().collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = cluster.nodes[1].step(peer_event(r(0), ProtocolMessage::Sync(decision)));
    cluster.handle(1, effects);
    assert_eq!(cluster.nodes[1].follower().quorum().ballot(), b1);

    // What ballot 1's leader and another voter adopted for x: the order
    // ballot 1's leader gave it, here none.
    let q = quorum(ballot(2, 0));
    let check = |cluster: &Cluster| {
        let ours = cluster.nodes[1].follower().report(ballot(2, 0));
        assert_eq!(ours.committed_ballot, b1);
        let mut theirs = ours.clone();
        theirs.replica = r(2);
        for e in &mut theirs.entries {
            if e.command == x {
                e.phase = Phase::Accept;
                e.deps = Vec::new();
            }
        }
        let selected = coord_consensus::recovery::select(&q, &[ours.clone(), theirs])
            .expect("the selection completes");
        assert_eq!(selected.entries[&x].deps, Vec::<CommandId>::new());
        let entry = ours.entries.iter().find(|e| e.command == x).unwrap();
        assert_eq!(
            entry.phase,
            Phase::PreAccept,
            "ballot 0's acceptance of x is reported as ballot 1's"
        );
        // Nor as a fast decision of ballot 1. With ballot 1's leader r0
        // down, r2 behind, and r1 the only reporter of ballot 1 and a
        // member of its fast set, the fast-path analysis used to take the
        // path x had under ballot 0 as evidence that ballot 1 decided x
        // fast, and selected it with ballot 0's dependencies.
        let q2 = quorum(ballot(2, 2));
        let ours = cluster.nodes[1].follower().report(ballot(2, 2));
        let mut older = ours.clone();
        older.replica = r(2);
        older.committed_ballot = ballot(0, 0);
        older.entries.retain(|e| e.command != x);
        let alone = coord_consensus::recovery::select(&q2, &[ours, older])
            .expect("the selection completes");
        assert!(
            !alone.entries.contains_key(&x),
            "a demoted acceptance was selected as a fast decision: {:?}",
            alone.entries.get(&x)
        );
    };
    check(&cluster);
    // Durable with the marker: a restart before the next report reports
    // the same.
    cluster.crash(1);
    cluster.revive(1, quorum(b1));
    check(&cluster);
}

/// A Sync takes the path from a pre-acceptance of an earlier ballot that
/// it re-proposes (task-d74, found by the protocol simulator).
///
/// r1 pre-accepts x under ballot 0, and no decision follows. Ballot 1
/// re-proposes x, and its leader's proposal of x never reaches r1. A report
/// is labelled with the synchronized ballot, so r1 reported ballot 0's
/// pre-acceptance with its path as ballot 1's. A selection whose majority
/// left out ballot 1's leader read it as a possible fast decision of ballot
/// 1: with only r1's pre-acceptances to count, two conflicting commands,
/// one pre-accepted in each ballot and without an edge between them, were
/// adopted, and the voters executed them in different orders (protocol_sim
/// row 5, three voters, seeds 376 and 841, and row 3, five voters, seed
/// 528). A demoted ACCEPT already lost its path (task-d11); the
/// pre-acceptance now does too, durably with the marker.
#[test]
fn a_sync_takes_the_path_from_a_pre_acceptance_it_re_proposes() {
    let mut cluster = Cluster::new(47);
    let x = cluster.admit_at(1, 1, &[1]);
    let before = cluster.nodes[1].follower().report(ballot(1, 0));
    let entry = before.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!(entry.phase, Phase::PreAccept);
    assert_ne!(entry.path, coord_consensus::demoted_path());

    // Ballot 1 is r0's again, so r1 is in its fast set ({r0, r1}).
    let b1 = ballot(1, 0);
    let effects = cluster.nodes[1].step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: b1,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, effects);
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::new(),
        reproposed: [x].into_iter().collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = cluster.nodes[1].step(peer_event(r(0), ProtocolMessage::Sync(decision)));
    cluster.handle(1, effects);
    assert_eq!(cluster.nodes[1].follower().quorum().ballot(), b1);

    let check = |cluster: &Cluster| {
        // r1 reports for ballot 2, r2's; r1 is the only reporter of ballot
        // 1 in its fast set, r0 is down and r2 is behind.
        let q2 = quorum(ballot(2, 2));
        let ours = cluster.nodes[1].follower().report(ballot(2, 2));
        assert_eq!(ours.committed_ballot, b1);
        let entry = ours.entries.iter().find(|e| e.command == x).unwrap();
        assert_eq!(
            entry.path,
            coord_consensus::demoted_path(),
            "ballot 0's pre-acceptance of x is reported with its path as ballot 1's"
        );
        let mut older = ours.clone();
        older.replica = r(2);
        older.committed_ballot = ballot(0, 0);
        older.entries.retain(|e| e.command != x);
        let selected = coord_consensus::recovery::select(&q2, &[ours, older])
            .expect("the selection completes");
        assert!(
            !selected.entries.contains_key(&x),
            "ballot 0's pre-acceptance was selected as a fast decision of ballot 1: {:?}",
            selected.entries.get(&x)
        );
        assert!(selected.reproposed.contains(&x));
    };
    check(&cluster);
    // Durable with the marker: a restart before the next report reports
    // the same.
    cluster.crash(1);
    cluster.revive(1, quorum(b1));
    check(&cluster);
}

/// A payload recorded while this replica may not vote carries no path
/// evidence (task-d74, found by the protocol simulator).
///
/// r1, in ballot 0's fast set, holds ballot 0's proposal of x without its
/// payload, promises ballot 1, and only then receives the payload: it
/// records x, with its own dependencies, and sends no fast
/// acknowledgement. Its report is labelled with ballot 0, its synchronized
/// ballot, so it reported x with a path as a fast-set member's
/// pre-acceptance of ballot 0, and a selection whose majority left out
/// ballot 0's leader adopted it as a possible fast decision. Two such
/// records, one recorded before a Sync re-based its log and one after,
/// were adopted with no edge between them (protocol_sim row 3, three
/// voters, seed 372; without catch-up, row 10, seed 729, and row 9, seed
/// 144).
#[test]
fn a_payload_recorded_after_a_higher_promise_carries_no_path() {
    let mut cluster = Cluster::new(47);
    // r0 leads ballot 0 and proposes x; r1 holds the proposal without the
    // payload, and r2 hears nothing, so x is decided nowhere.
    cluster.no_fetch = vec![1];
    cluster.cut = vec![(0, 2), (2, 0), (1, 2), (2, 1)];
    let x = cluster.admit_at(1, 1, &[0]);
    cluster.settle();
    assert_eq!(cluster.nodes[1].follower().table().phase_of(&x), None);
    let payload = match cluster.nodes[0].role.as_ref().unwrap() {
        Role::Leader(l) => l.payload(&x).expect("the leader holds it").clone(),
        Role::Follower(_) => panic!("r0 leads ballot 0"),
    };
    // r1 promises ballot 1, then the payload it lacked arrives.
    let b1 = ballot(1, 2);
    let effects = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: b1,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, effects);
    assert_eq!(cluster.nodes[1].follower().ballots().promised(), b1);
    let effects = cluster.nodes[1].step(peer_event(
        r(0),
        ProtocolMessage::PayloadResponse {
            command: x,
            payload,
        },
    ));
    cluster.handle(1, effects);
    assert_eq!(
        cluster.nodes[1].follower().table().phase_of(&x),
        Some(Phase::PreAccept),
        "recorded, with r1's own dependencies"
    );
    assert!(
        !cluster
            .frontend
            .iter()
            .any(|(from, m)| *from == r(1)
                && matches!(m, ProtocolMessage::FastAck(a) if a.command == x)),
        "no fast acknowledgement after the higher promise"
    );
    let check = |cluster: &Cluster| {
        let q = quorum(ballot(2, 2));
        let ours = cluster.nodes[1].follower().report(ballot(2, 2));
        assert_eq!(ours.committed_ballot, ballot(0, 0));
        let entry = ours.entries.iter().find(|e| e.command == x).unwrap();
        assert_eq!(entry.phase, Phase::PreAccept);
        assert_eq!(
            entry.path,
            coord_consensus::demoted_path(),
            "a record that was no vote is reported with a path"
        );
        // r1 is the only reporter in ballot 0's fast set ({r0, r1}).
        let mut theirs = ours.clone();
        theirs.replica = r(2);
        theirs.entries.retain(|e| e.command != x);
        let selected = coord_consensus::recovery::select(&q, &[ours, theirs])
            .expect("the selection completes");
        assert!(
            !selected.entries.contains_key(&x),
            "a record that was no vote was selected as a fast decision: {:?}",
            selected.entries.get(&x)
        );
    };
    check(&cluster);
    cluster.crash(1);
    cluster.revive(1, quorum(ballot(0, 0)));
    check(&cluster);
}

/// A Sync demotes no acceptance of its own ballot (task-d11).
///
/// A proposal of the new ballot arrives while the Sync's marker is still
/// becoming durable, and so does a duplicate of the Sync. The duplicate
/// changes nothing (task-d85): the marker's durability activates the
/// ballot, and the proposal is adopted then. The marker's batch demotes
/// x's acceptance of ballot 0; it must not demote the acceptance of
/// ballot 1 taken at activation, whose own row follows it.
#[test]
fn a_sync_demotes_no_acceptance_of_its_own_ballot() {
    let mut cluster = Cluster::new(53);
    let a = cluster.admit(1, 1);
    let x = cluster.admit(2, 1);
    cluster.no_execute = vec![1];
    cluster.settle();
    cluster.crash(1);
    cluster.revive(1, quorum(ballot(0, 0)));
    let phase = |cluster: &Cluster| {
        cluster.nodes[1]
            .follower()
            .table()
            .record(&x)
            .unwrap()
            .phase
    };
    assert_eq!(phase(&cluster), Phase::Accept);

    let b1 = ballot(1, 2);
    let effects = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: b1,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, effects);
    // The selection carries a, so the marker does not release it and x's
    // proposal can be adopted after it.
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            a,
            coord_consensus::SyncEntry {
                command: a,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: None,
            },
        )]),
        reproposed: [x].into_iter().collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    // The marker's batch, not yet durable.
    let marker = cluster.nodes[1].step(peer_event(r(2), ProtocolMessage::Sync(decision.clone())));
    // Ballot 1's proposal of x, after a, then the duplicate Sync, both
    // before the marker is durable.
    let admission = cluster.nodes[1]
        .follower()
        .table()
        .record(&x)
        .unwrap()
        .payload
        .unwrap();
    let proposal = coord_consensus::FastAck {
        replica: r(2),
        ballot: b1,
        command: x,
        deps: vec![a],
        paths: Vec::new(),
        path: Digest32([7; 32]),
        admission,
        seqnum: Some(0),
    };
    let effects = cluster.nodes[1].step(peer_event(r(2), ProtocolMessage::Proposal(proposal)));
    cluster.handle(1, effects);
    let again = cluster.nodes[1].step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    assert!(again.is_empty(), "nothing until the marker: {again:?}");
    assert_eq!(cluster.nodes[1].follower().quorum().ballot(), ballot(0, 0));

    // The marker becomes durable, which activates ballot 1 and adopts its
    // proposal; then the adoption becomes durable.
    cluster.handle(1, marker);
    assert_eq!(cluster.nodes[1].follower().quorum().ballot(), b1);
    assert_eq!(
        phase(&cluster),
        Phase::Accept,
        "the marker demoted ballot 1's own acceptance"
    );
    let report = cluster.nodes[1].follower().report(ballot(2, 0));
    let entry = report.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!((entry.phase, entry.deps.clone()), (Phase::Accept, vec![a]));
}

/// A new leader anchors fresh proposals at the key's tail, never at an
/// executed command a behind reporter put in `reproposed`.
#[test]
fn a_fresh_proposal_follows_the_tail_not_an_executed_reproposal() {
    let mut c = Cluster::new(59);
    let cmds: Vec<CommandId> = (1..=6).map(|s| c.admit(s, 1)).collect();
    c.settle();
    let tail = *cmds.last().unwrap();
    let old = cmds[1];
    for i in 0..3 {
        assert!(
            c.nodes[i].executed.contains(&tail),
            "node {i} executed the tail"
        );
    }
    // Every voter executed all six, so a selection has no entry for
    // them; a reporter behind the source ballot still holds `old`'s row,
    // so the selection re-proposes it.
    let new = ballot(1, 2);
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::new(),
        reproposed: core::iter::once(old).collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    // Promised, as a winning candidate is.
    let effects = c.nodes[2].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    c.handle(2, effects);
    let (leader, effects) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    c.nodes[2].role = Some(Role::Leader(leader));
    c.handle(2, effects);
    let fresh = c.admit_at(7, 1, &[2]);
    let Some(Role::Leader(leader)) = c.nodes[2].role.as_mut() else {
        unreachable!()
    };
    let refused = leader.take_rejections();
    let Some(proposal) = leader.proposal(&fresh) else {
        panic!("not proposed: {refused:?}")
    };
    assert_eq!(
        proposal.deps,
        vec![tail],
        "a fresh command forks off the chain at the executed {old:?}"
    );
}

/// With no entry to follow, a re-proposed command still follows what the
/// new leader executed.
#[test]
fn a_reproposal_with_no_entry_to_follow_follows_the_executed_tail() {
    let mut c = Cluster::new(61);
    let cmds: Vec<CommandId> = (1..=6).map(|s| c.admit(s, 1)).collect();
    c.settle();
    let tail = *cmds.last().unwrap();
    // Reaches only r2, and ballot 0's leader never proposes it.
    let undecided = c.admit_at(7, 1, &[2]);
    let new = ballot(1, 2);
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::new(),
        reproposed: core::iter::once(undecided).collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = c.nodes[2].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    c.handle(2, effects);
    let (leader, _) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    let proposal = leader.proposal(&undecided).expect("re-proposed");
    assert_eq!(
        proposal.deps,
        vec![tail],
        "the re-proposal does not follow the six commands every voter executed"
    );
}

/// A candidate restarted before it wins still chains after the last
/// command it executed: a restart replays the executed identities in the
/// order they executed, and the last one replayed is the anchor.
#[test]
fn a_restarted_candidate_with_no_entries_chains_after_what_it_executed() {
    let mut c = Cluster::new(67);
    let cmds: Vec<CommandId> = (1..=6).map(|s| c.admit(s, 1)).collect();
    c.settle();
    let tail = *cmds.last().unwrap();
    // Restarted after a trim took every executed command's dependency
    // row: only the executed identities come back, in the order they
    // executed, as `coordd` replays them. Nothing in the table says which
    // command is the key's latest.
    c.crash(2);
    let executed = c.nodes[2].executed.clone();
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(2),
            genesis: ballot(0, 0),
            quorum: quorum(ballot(0, 0)),
            frontend: FRONTEND,
            capacity: c.capacity,
        },
        promise_row(&c.nodes[2].storage),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        ExecutionPosition::ZERO,
    )
    .restore_execution(
        ExecutionPosition::new(executed.len() as u64).unwrap(),
        executed.iter().copied(),
    );
    c.nodes[2].boot += 1;
    f.step(boot_event(c.nodes[2].boot));
    c.nodes[2].role = Some(Role::Follower(f));
    c.nodes[2].alive = true;
    // Every voter executed all six; a reporter behind the source ballot
    // still holds one of them.
    let new = ballot(1, 2);
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::new(),
        reproposed: core::iter::once(cmds[1]).collect(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = c.nodes[2].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    c.handle(2, effects);
    let (leader, effects) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    c.nodes[2].role = Some(Role::Leader(leader));
    c.handle(2, effects);
    let fresh = c.admit_at(7, 1, &[2]);
    let Some(Role::Leader(leader)) = c.nodes[2].role.as_mut() else {
        unreachable!()
    };
    let refused = leader.take_rejections();
    let Some(proposal) = leader.proposal(&fresh) else {
        panic!("not proposed: {refused:?}")
    };
    assert_eq!(
        proposal.deps,
        vec![tail],
        "the restarted leader forks the chain"
    );
    assert!(
        leader.proposal(&cmds[1]).is_none(),
        "a command it executed is not proposed again"
    );
}

/// A new leader that committed commands it has not executed yet chains
/// after them, not after the last command it executed: every other voter
/// executed them, and a fresh command that followed only the executed
/// tail would run before them here and after them there. The same with
/// one of them re-proposed by a behind reporter, and with nothing
/// re-proposed.
#[test]
fn a_new_leader_chains_after_what_it_committed_and_has_not_executed() {
    for reproposed in [BTreeSet::new(), BTreeSet::from([4usize])] {
        let mut c = Cluster::new(71);
        let mut cmds: Vec<CommandId> = (1..=3).map(|s| c.admit(s, 1)).collect();
        c.settle();
        // r2 commits the next three and executes none of them.
        c.no_execute = vec![2];
        cmds.extend((4..=6).map(|s| c.admit(s, 1)));
        c.settle();
        let tail = *cmds.last().unwrap();
        assert!(c.nodes[0].executed.contains(&tail));
        assert!(c.nodes[1].executed.contains(&tail));
        assert_eq!(
            c.nodes[2].executed,
            cmds[..3],
            "r2 executed only the first three"
        );
        let new = ballot(1, 2);
        let decision = SyncDecision {
            ballot: new,
            source_ballot: ballot(0, 0),
            entries: BTreeMap::new(),
            reproposed: reproposed.iter().map(|&i| cmds[i]).collect(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        let effects = c.nodes[2].step(peer_event(
            r(2),
            ProtocolMessage::NewLeader {
                ballot: new,
                executed: coord_types::ids::ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ));
        c.handle(2, effects);
        let (leader, effects) = Leader::from_recovered(
            c.nodes[2].role.take().map(role_into_recovered).unwrap(),
            quorum(new),
            &decision,
        );
        // A committed command is not proposed again: with chained
        // dependencies it would be decided twice, and a voter that adopted
        // the second order would report it beside this leader's commit
        // under one synchronized ballot, which fails every later selection
        // as `IncompatibleAccepted`.
        for &i in &reproposed {
            assert!(
                leader.proposal(&cmds[i]).is_none(),
                "the committed {:?} was proposed again",
                cmds[i]
            );
        }
        c.nodes[2].role = Some(Role::Leader(leader));
        c.handle(2, effects);
        let fresh = c.admit_at(7, 1, &[2]);
        let Some(Role::Leader(leader)) = c.nodes[2].role.as_mut() else {
            unreachable!()
        };
        let refused = leader.take_rejections();
        let Some(proposal) = leader.proposal(&fresh) else {
            panic!("not proposed: {refused:?}")
        };
        // After the committed tail, and after the executed one too, which
        // is already behind it.
        assert_eq!(
            proposal.deps,
            vec![tail, cmds[2]],
            "re-proposed {reproposed:?}: a fresh command forks off the committed commands"
        );
    }
}

/// A new leader whose table says an old command is unexecuted still chains
/// after the last command it executed (task-d12, stress run d12-11).
///
/// A refused command took its position and left no executed row, so a
/// restart replayed everything but it: the table held it at COMMIT, from
/// its dependency row, behind everything executed since. A selection
/// carrying it made it the last entry the leader had not executed, and a
/// chain that started there alone let a fresh command run before
/// everything executed after the refusal on a voter that had not run
/// those yet.
#[test]
fn a_command_that_comes_back_unexecuted_does_not_restart_the_chain() {
    let mut c = Cluster::new(83);
    let cmds: Vec<CommandId> = (1..=6).map(|s| c.admit(s, 1)).collect();
    c.settle();
    let tail = *cmds.last().unwrap();
    let stale = cmds[1];
    c.crash(2);
    // Every executed identity comes back but the refused one's.
    c.nodes[2].executed.retain(|x| *x != stale);
    c.no_execute = vec![2];
    c.revive(2, quorum(ballot(0, 0)));
    let deps_of_stale = dependency_rows(&c.nodes[2].storage)
        .into_iter()
        .find(|(x, _)| *x == stale)
        .map(|(_, record)| record.deps)
        .expect("its dependency row is still there");
    let new = ballot(1, 2);
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            stale,
            coord_consensus::SyncEntry {
                command: stale,
                phase: Phase::Commit,
                deps: deps_of_stale,
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: None,
            },
        )]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = c.nodes[2].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    c.handle(2, effects);
    let (leader, effects) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    c.nodes[2].role = Some(Role::Leader(leader));
    c.handle(2, effects);
    let fresh = c.admit_at(7, 1, &[2]);
    let Some(Role::Leader(leader)) = c.nodes[2].role.as_mut() else {
        unreachable!()
    };
    let refused = leader.take_rejections();
    let Some(proposal) = leader.proposal(&fresh) else {
        panic!("not proposed: {refused:?}")
    };
    assert!(
        proposal.deps.contains(&tail),
        "a fresh command follows only {:?}, not {tail:?}",
        proposal.deps
    );
}

/// A commit in a report below the source ballot is a decision, and the
/// selection carries it (task-d12).
///
/// r1 executed x after a; r2 adopted both and, restarted before it
/// executed them, holds them at ACCEPT (a commit is not written as a
/// row). Both report below the source ballot, which only a report without x
/// holds. The selection carries x at COMMIT with r1's dependencies, and
/// r2, winning, proposes it with them: with x re-proposed instead, r2
/// would chain it after whatever it held last, and decide a second time
/// a command the domain had decided.
#[test]
fn a_commit_below_the_source_ballot_is_selected_with_its_dependencies() {
    let mut c = Cluster::new(79);
    c.no_execute = vec![2];
    let a = c.admit(1, 1);
    let x = c.admit(2, 1);
    c.settle();
    assert_eq!(c.nodes[1].executed, vec![a, x]);
    c.crash(2);
    c.revive(2, quorum(ballot(0, 0)));
    assert_eq!(
        c.nodes[2].follower().table().phase_of(&x),
        Some(Phase::Accept)
    );
    let decided = c.nodes[1]
        .follower()
        .table()
        .record(&x)
        .unwrap()
        .deps
        .clone();
    assert_eq!(decided, vec![a]);
    let new = ballot(2, 2);
    let reports = |c: &Cluster| {
        let mut reports: Vec<RecoveryReport> =
            (1..3).map(|i| c.nodes[i].follower().report(new)).collect();
        // The source: a voter synchronized to a later ballot that holds
        // neither command.
        reports.push(RecoveryReport {
            replica: r(0),
            ballot: new,
            committed_ballot: ballot(1, 0),
            entries: Vec::new(),
        });
        reports
    };
    let decision = select(&quorum(new), &reports(&c)).unwrap();
    let entry = decision.entries.get(&x).expect("x is selected");
    assert_eq!(
        (entry.phase, entry.deps.clone()),
        (Phase::Commit, decided.clone())
    );
    assert!(!decision.reproposed.contains(&x));
    // r2 wins with that selection and proposes x with its decided
    // dependencies.
    let effects = c.nodes[2].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    c.handle(2, effects);
    let (leader, _) = Leader::from_recovered(
        c.nodes[2].role.take().map(role_into_recovered).unwrap(),
        quorum(new),
        &decision,
    );
    let proposal = leader.proposal(&x).expect("x is proposed");
    assert_eq!(proposal.deps, decided);
}

/// A below-source commit that meets an at-source acceptance of the same
/// command under other dependencies is the alarm it should be (task-d12).
#[test]
fn a_below_source_commit_against_an_acceptance_of_other_dependencies_is_incompatible() {
    let mut c = Cluster::new(83);
    let a = c.admit(1, 1);
    let x = c.admit(2, 1);
    c.settle();
    assert_eq!(c.nodes[1].executed, vec![a, x]);
    let new = ballot(2, 2);
    let below = c.nodes[1].follower().report(new);
    let committed = below.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!(
        (committed.phase, committed.deps.clone()),
        (Phase::Commit, vec![a])
    );
    let mut other = committed.clone();
    other.phase = Phase::Accept;
    other.deps = Vec::new();
    let at_source = RecoveryReport {
        replica: r(0),
        ballot: new,
        committed_ballot: ballot(1, 0),
        entries: vec![other],
    };
    assert!(matches!(
        select(&quorum(new), &[below, at_source]),
        Err(RecoveryError::IncompatibleAccepted { command, .. }) if command == x
    ));
}

/// The admission digest `node` holds `command`'s payload under.
fn facts_of(node: &Node, command: &CommandId) -> Option<Digest32> {
    match node.role.as_ref()? {
        Role::Leader(l) => l.payload(command).map(|p| p.admission_digest()),
        Role::Follower(f) => f.payload(command).map(|p| p.admission_digest()),
    }
}

/// X proposed by r0 under the facts of its presentation, heard by nobody;
/// a second presentation of X, with its own receipt, taken by r1 only.
/// Returns W (executed everywhere), X, and the two digests.
fn two_presentations(cluster: &mut Cluster) -> (CommandId, CommandId, Digest32, Digest32) {
    let w = cluster.admit(1, 1);
    cluster.settle();
    cluster.drop_proposals = vec![(0, 1), (0, 2)];
    let x = cluster.admit_presented(2, 2, &[0], 9);
    cluster.settle();
    cluster.admit_presented(2, 2, &[1], 10);
    cluster.settle();
    cluster.drop_proposals.clear();
    let accepted = facts_of(&cluster.nodes[0], &x).expect("r0 holds X");
    let other = facts_of(&cluster.nodes[1], &x).expect("r1 holds X");
    assert_ne!(accepted, other, "each presentation mints its own receipt");
    (w, x, accepted, other)
}

/// A new leader re-proposes a selected entry under the facts its
/// reporters accepted it under, not the ones of the presentation it took
/// itself (task-d14).
///
/// It used to re-propose under its own record's facts. The one live
/// follower held the command at ACCEPT under the old leader's, answered
/// `AdmissionConflict` and never voted, so with the third voter out the
/// command never reached a majority and everything chained after it
/// waited, the leader's own lease command included.
#[test]
fn a_new_leader_re_proposes_under_the_facts_its_reporters_accepted() {
    let mut cluster = Cluster::new(41);
    let (w, x, accepted, _) = two_presentations(&mut cluster);
    // r2 is out: r0 and r1 are the only majority.
    cluster.crash(2);
    cluster.campaign(1, ballot(1, 1));
    cluster.settle_resending(5);
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    let y = cluster.admit_at(3, 3, &[0, 1]);
    cluster.settle_resending(5);
    for i in [0usize, 1] {
        assert_eq!(cluster.nodes[i].executed, vec![w, x, y], "node {i}");
        assert_eq!(facts_of(&cluster.nodes[i], &x), Some(accepted), "node {i}");
    }
    let refused = cluster.nodes[0]
        .follower_mut()
        .take_rejections()
        .into_iter()
        .filter(
            |r| matches!(r, FollowerRejection::AdmissionConflict { command, .. } if *command == x),
        )
        .count();
    assert_eq!(refused, 0, "the re-proposal names the facts r0 holds");
}

/// With every voter up the command committed without the voter that held
/// other facts, which then stayed at ACCEPT on it for good and executed
/// nothing after it. Now all three execute it, under one digest.
///
/// Which digest is the selection's to name. X was never committed, so a
/// selection may name either presentation's facts. Since followers
/// acknowledge to the leader only (task-d74), the messages reach r1 in
/// another order and its selection names the facts r1 holds, where it
/// used to name r0's. What the test is for is one digest everywhere.
#[test]
fn every_voter_executes_a_recovered_command_under_one_set_of_facts() {
    let mut cluster = Cluster::new(41);
    let (w, x, accepted, other) = two_presentations(&mut cluster);
    cluster.campaign(1, ballot(1, 1));
    cluster.settle_resending(5);
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    let y = cluster.admit(3, 3);
    cluster.settle_resending(5);
    let facts = facts_of(&cluster.nodes[0], &x);
    assert!(facts == Some(accepted) || facts == Some(other), "{facts:?}");
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![w, x, y], "node {i}");
        assert_eq!(facts_of(&cluster.nodes[i], &x), facts, "node {i}");
    }
}

/// A command decided under one set of facts executes under them on every
/// voter, including a new leader that took another presentation of it.
///
/// The Sync selected it as COMMIT without naming facts, and the new
/// leader executed it without a vote under its own: one command executed
/// under two admission digests (task-d14).
#[test]
fn a_command_decided_under_one_set_of_facts_executes_under_them_everywhere() {
    let mut cluster = Cluster::new(41);
    let w = cluster.admit(1, 1);
    cluster.settle();
    // X is decided under the first presentation's facts by r0 and r1;
    // r2 hears nothing of it.
    cluster.cut = vec![(0, 2), (1, 2)];
    let x = cluster.admit_presented(2, 2, &[0, 1], 9);
    cluster.settle();
    assert_eq!(cluster.nodes[1].executed, vec![w, x]);
    let decided = facts_of(&cluster.nodes[1], &x).unwrap();
    // r2 takes a second presentation of X.
    cluster.admit_presented(2, 2, &[2], 10);
    cluster.settle();
    assert_ne!(facts_of(&cluster.nodes[2], &x), Some(decided));
    cluster.cut.clear();
    cluster.crash(0);
    cluster.campaign(2, ballot(1, 2));
    cluster.settle_resending(5);
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    for i in [1usize, 2] {
        assert_eq!(cluster.nodes[i].executed, vec![w, x], "node {i}");
        assert_eq!(facts_of(&cluster.nodes[i], &x), Some(decided), "node {i}");
    }
}

/// Copies at ACCEPT or beyond of one command under different admission
/// digests are two decisions: the selection stops with the evidence and
/// never merges them. An acceptance below the source ballot decides
/// nothing, so it is re-proposed, whatever its facts (task-d14).
#[test]
fn copies_of_one_command_under_two_sets_of_facts_are_incompatible() {
    let x = CommandId(Digest32([0x71; 32]));
    let a = Digest32([0xa1; 32]);
    let b = Digest32([0xb2; 32]);
    let entry = |phase, admission| coord_consensus::ReportEntry {
        command: x,
        phase,
        deps: vec![],
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 0,
        keys: Vec::new(),
        payload_present: true,
        admission: Some(admission),
    };
    let config = quorum(ballot(2, 0));
    let report = |replica, synced, entry| RecoveryReport {
        replica,
        ballot: config.ballot(),
        committed_ballot: synced,
        entries: vec![entry],
    };
    // A COMMIT under A beside an ACCEPT under B, both eligible.
    assert_eq!(
        select(
            &config,
            &[
                report(r(1), ballot(0, 0), entry(Phase::Commit, a)),
                report(r(2), ballot(0, 0), entry(Phase::Accept, b)),
            ],
        ),
        Err(RecoveryError::IncompatibleAdmission {
            command: x,
            first: a,
            second: b,
        })
    );
    // The same when the copy naming A has no payload: the conflict is
    // two decisions, not a half-initialized report to set aside and
    // leave the other to be bound.
    let mut without_payload = entry(Phase::Accept, a);
    without_payload.payload_present = false;
    assert_eq!(
        select(
            &config,
            &[
                report(r(1), ballot(0, 0), without_payload),
                report(r(2), ballot(0, 0), entry(Phase::Accept, b)),
            ],
        ),
        Err(RecoveryError::IncompatibleAdmission {
            command: x,
            first: a,
            second: b,
        })
    );
    // An ACCEPT under A below the source ballot beside the source's
    // ACCEPT under B: the source's copy is selected, under B.
    let selected = select(
        &config,
        &[
            report(r(1), ballot(0, 0), entry(Phase::Accept, a)),
            report(r(2), ballot(1, 2), entry(Phase::Accept, b)),
        ],
    )
    .expect("an acceptance below the source decides nothing");
    assert_eq!(selected.entries[&x].admission, Some(b));
}

/// A voter that committed a command under one set of facts and is handed
/// a Sync naming another for it does not install the entry: two
/// decisions of one command. It stops voting and executing, as a
/// selection stops on `IncompatibleAccepted` (task-d14).
#[test]
fn a_voter_handed_other_facts_for_a_command_it_committed_stops() {
    let mut cluster = Cluster::new(41);
    let x = cluster.admit(1, 1);
    cluster.settle();
    assert_eq!(cluster.nodes[1].executed, vec![x]);
    // Z is committed at r1 but not executed yet.
    cluster.no_execute = vec![1];
    let z = cluster.admit(2, 2);
    cluster.settle();
    assert_eq!(cluster.nodes[1].next_executable(), Some(z));
    let held = facts_of(&cluster.nodes[1], &x).unwrap();
    let z_facts = facts_of(&cluster.nodes[1], &z).unwrap();
    let z_deps = cluster.nodes[1]
        .follower()
        .table()
        .record(&z)
        .unwrap()
        .deps
        .clone();
    let new = ballot(1, 2);
    let own = cluster.nodes[1].executed_through();
    let promised = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: own,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, promised);
    let other = Digest32([0xee; 32]);
    let entry = |command, deps, admission| coord_consensus::SyncEntry {
        command,
        phase: Phase::Commit,
        deps,
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 0,
        admission: Some(admission),
    };
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, entry(x, vec![], other)), (z, entry(z, z_deps, z_facts))]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let synced = cluster.nodes[1].step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    cluster.handle(1, synced);
    let rejections = cluster.nodes[1].follower_mut().take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::IncompatibleAdmission {
            command: x,
            held,
            selected: other,
        }),
        "{rejections:?}"
    );
    assert_eq!(
        cluster.nodes[1].next_executable(),
        None,
        "a voter holding two decisions of one command executes nothing more"
    );
    assert_eq!(
        cluster.nodes[1].follower().halted(),
        Some(x),
        "the process running it is told to stop"
    );
}

/// A voter holding a command at ACCEPT under other facts than a Sync
/// names rebinds to the named ones before installing the entry
/// (task-d14).
///
/// An acceptance below the source ballot is not demoted when the
/// selection carries the command, so it can stand under the facts an
/// earlier leader proposed while the source ballot's leader proposed
/// another presentation. It was accepted, not decided: the selection's
/// facts are the ones to install, vote on and execute.
#[test]
fn a_voter_accepting_under_other_facts_rebinds_to_the_selected_ones() {
    let mut cluster = Cluster::new(41);
    // Nothing moves between voters but what the test hands them.
    cluster.cut = (0..3u8)
        .flat_map(|a| (0..3u8).map(move |b| (a, b)))
        .filter(|(a, b)| a != b)
        .collect();
    let x = cluster.admit_presented(1, 1, &[1], 9);
    cluster.admit_presented(1, 1, &[2], 10);
    cluster.settle();
    let first = facts_of(&cluster.nodes[1], &x).unwrap();
    let second = cluster.nodes[2].follower().payload(&x).unwrap().clone();
    assert_ne!(first, second.admission_digest());
    let own = cluster.nodes[1].executed_through();
    let sync = |b: Ballot, source: Ballot, admission: Digest32| SyncDecision {
        ballot: b,
        source_ballot: source,
        entries: BTreeMap::from([(
            x,
            coord_consensus::SyncEntry {
                command: x,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: Some(admission),
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    // A first ballot selects X under the facts r1 holds.
    for (from, message) in [
        (
            r(2),
            ProtocolMessage::NewLeader {
                ballot: ballot(1, 2),
                executed: own,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        (
            r(2),
            ProtocolMessage::Sync(sync(ballot(1, 2), ballot(0, 0), first)),
        ),
    ] {
        let effects = cluster.nodes[1].step(peer_event(from, message));
        cluster.handle(1, effects);
    }
    assert_eq!(
        cluster.nodes[1].follower().table().phase_of(&x),
        Some(Phase::Accept)
    );
    // A later ballot selects X under the other presentation's facts.
    for (from, message) in [
        (
            r(0),
            ProtocolMessage::NewLeader {
                ballot: ballot(2, 0),
                executed: own,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        (
            r(0),
            ProtocolMessage::Sync(sync(ballot(2, 0), ballot(1, 2), second.admission_digest())),
        ),
    ] {
        let effects = cluster.nodes[1].step(peer_event(from, message));
        cluster.handle(1, effects);
    }
    assert_eq!(
        cluster.nodes[1].follower().missing_payloads(),
        vec![x],
        "the payload under the selected facts is fetched"
    );
    let effects = cluster.nodes[1].step(peer_event(
        r(0),
        ProtocolMessage::PayloadResponse {
            command: x,
            payload: second.clone(),
        },
    ));
    cluster.handle(1, effects);
    let f = cluster.nodes[1].follower();
    assert_eq!(f.table().phase_of(&x), Some(Phase::Accept));
    assert_eq!(
        f.table().record(&x).and_then(|r| r.payload),
        Some(second.admission_digest()),
        "the record is rebound to the selected facts"
    );
    assert_eq!(
        facts_of(&cluster.nodes[1], &x),
        Some(second.admission_digest())
    );
    assert!(cluster.nodes[1].follower().missing_payloads().is_empty());
}

/// A Sync entry that the payload under the selected facts installs is what
/// the new leader's first proposal can wait on: the proposal is adopted
/// then, with no other message from the leader (#390).
#[test]
fn a_proposal_held_behind_a_sync_entry_is_adopted_once_a_rebind_installs_it() {
    let mut cluster = Cluster::new(41);
    // Nothing moves between voters but what the test hands them.
    cluster.cut = (0..3u8)
        .flat_map(|a| (0..3u8).map(move |b| (a, b)))
        .filter(|(a, b)| a != b)
        .collect();
    let x = cluster.admit_presented(1, 1, &[1], 9);
    cluster.admit_presented(1, 1, &[2], 10);
    cluster.settle();
    let selected = cluster.nodes[2].follower().payload(&x).unwrap().clone();
    let next = ballot(1, 2);
    let decision = SyncDecision {
        ballot: next,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            x,
            coord_consensus::SyncEntry {
                command: x,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: Some(selected.admission_digest()),
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let campaign = ProtocolMessage::NewLeader {
        ballot: next,
        executed: cluster.nodes[1].executed_through(),
        store: coord_types::ids::StoreInstanceId([0; 16]),
    };
    for message in [campaign, ProtocolMessage::Sync(decision)] {
        let effects = cluster.nodes[1].step(peer_event(r(2), message));
        cluster.handle(1, effects);
    }
    let y = cluster.admit_at(2, 2, &[1]);
    let proposal = coord_consensus::FastAck {
        replica: r(2),
        ballot: next,
        command: y,
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        deps: vec![x],
        admission: facts_of(&cluster.nodes[1], &y).unwrap(),
        seqnum: Some(0),
    };
    let payload = ProtocolMessage::PayloadResponse {
        command: x,
        payload: selected,
    };
    let effects = cluster.nodes[1].step(peer_event(r(2), ProtocolMessage::Proposal(proposal)));
    cluster.handle(1, effects);
    assert!(
        cluster.nodes[1].follower().held().contains_key(&y),
        "y waits on nothing: the test shows nothing"
    );
    let effects = cluster.nodes[1].step(peer_event(r(2), payload));
    cluster.handle(1, effects);
    let f = cluster.nodes[1].follower();
    assert_eq!(f.table().phase_of(&x), Some(Phase::Accept));
    assert!(f.held().is_empty(), "y is still held, with x installed");
    assert_eq!(f.table().phase_of(&y), Some(Phase::Accept));
}

/// The same for a command the voter executed and retired: its record is
/// gone, and its payload row, where it is still kept, is what it was
/// executed under (task-d14). Kept means within the window the table
/// still remembers it executed in: past that, the voter forgets the row
/// in execution order (task-d111 item 4 (d)), so six commands follow it
/// here, not ten.
#[test]
fn a_voter_handed_other_facts_for_a_command_it_retired_stops() {
    let mut cluster = Cluster::with_capacity(41, 4);
    let x = cluster.admit(1, 1);
    for s in 2..8u64 {
        cluster.admit(s, s as u8);
        cluster.settle();
    }
    let f = cluster.nodes[1].follower();
    assert!(f.table().record(&x).is_none(), "X is retired");
    assert_eq!(f.table().phase_of(&x), Some(Phase::Executed));
    let held = facts_of(&cluster.nodes[1], &x).expect("its payload row is kept");
    cluster.no_execute = vec![1];
    let z = cluster.admit(20, 20);
    cluster.settle();
    assert_eq!(cluster.nodes[1].next_executable(), Some(z));
    let z_facts = facts_of(&cluster.nodes[1], &z).unwrap();
    let z_deps = cluster.nodes[1]
        .follower()
        .table()
        .record(&z)
        .unwrap()
        .deps
        .clone();
    let new = ballot(1, 2);
    let own = cluster.nodes[1].executed_through();
    let promised = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: own,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, promised);
    let other = Digest32([0xee; 32]);
    let entry = |command, deps, admission| coord_consensus::SyncEntry {
        command,
        phase: Phase::Commit,
        deps,
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 0,
        admission: Some(admission),
    };
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, entry(x, vec![], other)), (z, entry(z, z_deps, z_facts))]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let synced = cluster.nodes[1].step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    cluster.handle(1, synced);
    let rejections = cluster.nodes[1].follower_mut().take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::IncompatibleAdmission {
            command: x,
            held,
            selected: other,
        }),
        "{rejections:?}"
    );
    assert_eq!(cluster.nodes[1].next_executable(), None);
    assert_eq!(cluster.nodes[1].follower().halted(), Some(x));
}

/// A re-proposal under the selected facts that arrives before their
/// payload is held, and the payload then serves both it and the Sync
/// entry waiting on the same rebind: the entry installs at once rather
/// than waiting for some unrelated event (task-d14).
#[test]
fn a_proposal_ahead_of_the_selected_payload_does_not_leave_the_sync_waiting() {
    let mut cluster = Cluster::new(41);
    cluster.cut = (0..3u8)
        .flat_map(|a| (0..3u8).map(move |b| (a, b)))
        .filter(|(a, b)| a != b)
        .collect();
    let x = cluster.admit_presented(1, 1, &[1], 9);
    cluster.admit_presented(1, 1, &[2], 10);
    cluster.settle();
    let first = facts_of(&cluster.nodes[1], &x).unwrap();
    let second = cluster.nodes[2].follower().payload(&x).unwrap().clone();
    let own = cluster.nodes[1].executed_through();
    // The later selection's own evidence for X: installing its entry
    // realigns the key's log to it, which adopting the proposal alone does
    // not.
    let key = coord_consensus::CONSERVATIVE_KEY.to_vec();
    let chosen = Digest32([42; 32]);
    let sync = |b: Ballot, source: Ballot, seqnum: u64, admission: Digest32| SyncDecision {
        ballot: b,
        source_ballot: source,
        entries: BTreeMap::from([(
            x,
            coord_consensus::SyncEntry {
                command: x,
                phase: Phase::Accept,
                deps: vec![],
                path: chosen,
                paths: vec![(key.clone(), chosen)],
                seqnum,
                admission: Some(admission),
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let steps = [
        (
            r(2),
            ProtocolMessage::NewLeader {
                ballot: ballot(1, 2),
                executed: own,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        (
            r(2),
            ProtocolMessage::Sync(sync(ballot(1, 2), ballot(0, 0), 0, first)),
        ),
        (
            r(0),
            ProtocolMessage::NewLeader {
                ballot: ballot(2, 0),
                executed: own,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        (
            r(0),
            ProtocolMessage::Sync(sync(
                ballot(2, 0),
                ballot(1, 2),
                7,
                second.admission_digest(),
            )),
        ),
        // The new leader's re-proposal under the selected facts, ahead of
        // their payload.
        (
            r(0),
            ProtocolMessage::Proposal(coord_consensus::FastAck {
                replica: r(0),
                ballot: ballot(2, 0),
                command: x,
                deps: vec![],
                paths: Vec::new(),
                path: coord_consensus::empty_path(),
                admission: second.admission_digest(),
                seqnum: Some(0),
            }),
        ),
        (
            r(0),
            ProtocolMessage::PayloadResponse {
                command: x,
                payload: second.clone(),
            },
        ),
    ];
    for (from, message) in steps {
        let effects = cluster.nodes[1].step(peer_event(from, message));
        cluster.handle(1, effects);
    }
    let f = cluster.nodes[1].follower();
    assert_eq!(
        f.table().record(&x).and_then(|r| r.payload),
        Some(second.admission_digest())
    );
    let record = f.table().record(&x).unwrap();
    assert_eq!(
        (record.synced_seq, record.paths.clone()),
        (Some(7), vec![(key, chosen)]),
        "the Sync entry installed with the rebind"
    );
}

/// Checklist D1/D4 probe: a Sync of the promised ballot, arriving while a
/// higher promise is still being written, must not lower the durable
/// promise below the one already sent.
#[test]
fn a_sync_behind_a_promise_in_flight_does_not_lower_the_durable_promise() {
    let mut cluster = Cluster::new(41);
    let _c1 = cluster.admit(1, 1);
    cluster.settle();
    // r2 is elected at P1 = (1, 2); r1 promises it durably, but r2's Sync
    // does not reach r1.
    cluster.drop_sync.push((2, 1));
    cluster.campaign(2, ballot(1, 2));
    cluster.settle();
    assert!(matches!(cluster.nodes[2].role, Some(Role::Leader(_))));
    assert_eq!(
        cluster.nodes[1].follower().ballots().promised(),
        ballot(1, 2)
    );
    assert_eq!(cluster.nodes[1].follower().ballots().synced(), ballot(0, 0));
    let sync = sync_rows(&cluster.nodes[2].storage)
        .into_iter()
        .find(|d| d.ballot == ballot(1, 2))
        .expect("r2 bound its Sync");
    // r0 campaigns at P3 = (3, 0): r1 accepts, and its promise row is
    // queued but not yet durable.
    let node = &mut cluster.nodes[1];
    let promise_effects = node.step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: ballot(3, 0),
            executed: ExecutionPosition::new(1).unwrap(),
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    let mut batches = Vec::new();
    for e in &promise_effects {
        if let Effect::Persist(b) = e {
            batches.push(b.clone());
        }
    }
    assert_eq!(batches.len(), 1, "{promise_effects:?}");
    // The delayed Sync of P1 arrives now.
    let sync_effects = node.step(peer_event(r(2), ProtocolMessage::Sync(sync)));
    for e in &sync_effects {
        if let Effect::Persist(b) = e {
            batches.push(b.clone());
        }
    }
    // Every batch lands, in the order it was queued.
    let mut released = Vec::new();
    for b in batches {
        let barrier = b.barrier;
        node.storage.submit(b);
        node.storage.complete(barrier).unwrap();
        let more = node.step(Event::Storage(StorageEvent::JournalDurable {
            barrier_id: barrier,
            journal_seq: LocalJournalSeq::new(1).unwrap(),
        }));
        released.extend(more);
    }
    let promised_p3 = promise_effects.iter().chain(released.iter()).any(|e| {
        matches!(e, Effect::SendWhenDurable { frame, .. }
            if matches!(ProtocolMessage::decode(frame),
                Ok(ProtocolMessage::Promise { ballot: b, .. }) if b == ballot(3, 0)))
    });
    assert!(promised_p3, "r1 sent its promise of P3");
    node.storage.crash();
    let row = promise_row(&node.storage).expect("promise row");
    assert_eq!(
        row.promised,
        ballot(3, 0),
        "the durable promise fell below the promise r1 sent: {row:?}"
    );
}

/// One step of the promise-order model: a message delivered to the voter,
/// or the oldest queued batch completing durably or failing.
#[derive(Clone, Copy, Debug)]
enum PromiseStep {
    Deliver(usize),
    Durable,
    Fail,
}

/// What one run of the promise-order model saw.
#[derive(Default)]
struct PromiseRun {
    /// Every `Promise` published so far.
    published: Vec<Ballot>,
    /// Queued batches, oldest first, with whether each carries P3's
    /// promise row.
    queue: VecDeque<(coord_core::effect::BarrierId, bool)>,
    /// How P3's promise row ended: `Some(true)` durable, `Some(false)`
    /// failed.
    p3: Option<bool>,
    p3_queued: bool,
    /// Whether P1's Sync row was queued, and whether P3 had been accepted
    /// without failing by then.
    sync_queued: bool,
    sync_behind_live_p3: bool,
    delivered: Vec<bool>,
}

fn promise_model_messages() -> Vec<(ReplicaId, ProtocolMessage)> {
    vec![
        (
            r(2),
            ProtocolMessage::NewLeader {
                ballot: ballot(1, 2),
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        (
            r(0),
            ProtocolMessage::NewLeader {
                ballot: ballot(3, 0),
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        (
            r(2),
            ProtocolMessage::Sync(SyncDecision {
                ballot: ballot(1, 2),
                source_ballot: ballot(0, 0),
                entries: BTreeMap::new(),
                reproposed: BTreeSet::new(),
                counted: Default::default(),
                nothing: Default::default(),
            }),
        ),
    ]
}

/// Replay `path` against a fresh voter and check, after every step, that
/// the durable promise is at least every ballot a `Promise` was published
/// for. Returns the run and the voter's storage.
fn replay_promise_model(path: &[PromiseStep]) -> (PromiseRun, Follower, StorageModel) {
    let messages = promise_model_messages();
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    let mut storage = StorageModel::default();
    let mut run = PromiseRun {
        delivered: vec![false; messages.len()],
        ..PromiseRun::default()
    };
    let observe = |run: &mut PromiseRun, storage: &mut StorageModel, effects: Vec<Effect>| {
        for e in effects {
            match e {
                Effect::Persist(b) => {
                    let mut carries_p3 = false;
                    for u in &b.updates {
                        if u.collection == Collection::ProtocolV1.id() {
                            let v = u.value.as_ref();
                            if u.key.len() == 9
                                && v.is_some_and(|v| {
                                    decode_promise(v).unwrap().promised == ballot(3, 0)
                                })
                                && !run.p3_queued
                            {
                                carries_p3 = true;
                            }
                            if u.key.len() == 33 && u.key[8] == 0x03 {
                                run.sync_queued = true;
                                run.sync_behind_live_p3 |= run.p3_queued && run.p3 != Some(false);
                            }
                        }
                    }
                    if carries_p3 {
                        run.p3_queued = true;
                    }
                    run.queue.push_back((b.barrier, carries_p3));
                    storage.submit(b);
                }
                Effect::SendWhenDurable { frame, .. } => {
                    if let Ok(ProtocolMessage::Promise { ballot: b, .. }) =
                        ProtocolMessage::decode(&frame)
                    {
                        run.published.push(b);
                    }
                }
                _ => {}
            }
        }
    };
    for step in path {
        let effects = match *step {
            PromiseStep::Deliver(i) => {
                run.delivered[i] = true;
                let (from, m) = messages[i].clone();
                f.step(peer_event(from, m))
            }
            PromiseStep::Durable | PromiseStep::Fail => {
                let (barrier, carries_p3) = run.queue.pop_front().expect("queued");
                let event = if matches!(step, PromiseStep::Durable) {
                    storage.complete(barrier).unwrap();
                    StorageEvent::JournalDurable {
                        barrier_id: barrier,
                        journal_seq: LocalJournalSeq::new(storage.durable_seq()).unwrap(),
                    }
                } else {
                    storage.fail(barrier, coord_core::event::StorageError::NoSpace);
                    StorageEvent::Failed {
                        barrier_id: barrier,
                        error: coord_core::event::StorageError::NoSpace,
                    }
                };
                if carries_p3 {
                    run.p3 = Some(matches!(step, PromiseStep::Durable));
                }
                f.step(Event::Storage(event))
            }
        };
        observe(&mut run, &mut storage, effects);
        let durable = promise_row(&storage).map_or(ballot(0, 0), |p| p.promised);
        for b in &run.published {
            assert_ne!(
                durable.compare_same_epoch(b),
                Some(core::cmp::Ordering::Less),
                "durable promise {durable:?} below the published {b:?} after {path:?}"
            );
        }
    }
    (run, f, storage)
}

/// A duplicate Sync of the ballot the voter already synchronized and
/// activated converges without change, even behind a higher promise in
/// flight: it is not held there and reported superseded later.
#[test]
fn a_duplicate_sync_of_the_active_ballot_is_not_held_behind_a_promise() {
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    let mut storage = StorageModel::default();
    let mut queue = VecDeque::new();
    fn persist(
        effects: Vec<Effect>,
        storage: &mut StorageModel,
        queue: &mut VecDeque<coord_core::effect::BarrierId>,
    ) {
        for e in effects {
            if let Effect::Persist(b) = e {
                queue.push_back(b.barrier);
                storage.submit(b);
            }
        }
    }
    fn drain(
        f: &mut Follower,
        storage: &mut StorageModel,
        queue: &mut VecDeque<coord_core::effect::BarrierId>,
    ) {
        while let Some(barrier) = queue.pop_front() {
            storage.complete(barrier).unwrap();
            let effects = f.step(Event::Storage(StorageEvent::JournalDurable {
                barrier_id: barrier,
                journal_seq: LocalJournalSeq::new(storage.durable_seq()).unwrap(),
            }));
            persist(effects, storage, queue);
        }
    }
    let [p1_leader, p3_leader, p1_sync] = <[_; 3]>::try_from(promise_model_messages()).unwrap();
    persist(
        f.step(peer_event(p1_leader.0, p1_leader.1)),
        &mut storage,
        &mut queue,
    );
    drain(&mut f, &mut storage, &mut queue);
    persist(
        f.step(peer_event(p1_sync.0, p1_sync.1.clone())),
        &mut storage,
        &mut queue,
    );
    drain(&mut f, &mut storage, &mut queue);
    assert_eq!(f.ballots().synced(), ballot(1, 2));
    assert!(f.take_rejections().is_empty());
    // P3's promise is queued, not yet durable, and P1's Sync arrives again.
    persist(
        f.step(peer_event(p3_leader.0, p3_leader.1)),
        &mut storage,
        &mut queue,
    );
    let e = f.step(peer_event(p1_sync.0, p1_sync.1));
    assert!(
        !e.iter().any(|e| matches!(e, Effect::Persist(_))),
        "a duplicate Sync wrote nothing: {e:?}"
    );
    drain(&mut f, &mut storage, &mut queue);
    assert_eq!(f.ballots().promised(), ballot(3, 0));
    let rejections = f.take_rejections();
    assert!(
        !rejections
            .iter()
            .any(|r| matches!(r, FollowerRejection::SyncSuperseded(_))),
        "the duplicate was held and reported superseded: {rejections:?}"
    );
}

/// task-d18's model: every order of `NewLeader` for P1 = (1, 2) and
/// P3 = (3, 0), P1's Sync, and each queued row completing durably or
/// failing. In no order is the durable promise below a ballot `Promise`
/// was published for, and P1's Sync is installed behind P3's promise only
/// once that promise's row failed.
#[test]
fn no_order_of_two_promises_and_a_sync_lowers_the_durable_promise() {
    let mut stack: Vec<Vec<PromiseStep>> = vec![Vec::new()];
    let (mut runs, mut installed_after_failure, mut held_then_dropped) = (0u32, 0u32, 0u32);
    while let Some(path) = stack.pop() {
        let (run, f, _) = replay_promise_model(&path);
        assert!(
            !run.sync_behind_live_p3,
            "P1's Sync was installed behind P3's live promise: {path:?}"
        );
        let mut next = Vec::new();
        for (i, done) in run.delivered.iter().enumerate() {
            if !done {
                next.push(PromiseStep::Deliver(i));
            }
        }
        if !run.queue.is_empty() {
            next.push(PromiseStep::Durable);
            next.push(PromiseStep::Fail);
        }
        if next.is_empty() {
            runs += 1;
            // Delivered after P3 was accepted and installed after its row
            // failed.
            let sync_at = path
                .iter()
                .position(|s| matches!(s, PromiseStep::Deliver(2)));
            let p3_at = path
                .iter()
                .position(|s| matches!(s, PromiseStep::Deliver(1)));
            if run.sync_queued && run.p3 == Some(false) && sync_at > p3_at {
                installed_after_failure += 1;
            }
            if run.p3 == Some(true) && f.ballots().promised() == ballot(3, 0) && !run.sync_queued {
                held_then_dropped += 1;
            }
            continue;
        }
        for s in next {
            let mut p = path.clone();
            p.push(s);
            stack.push(p);
        }
    }
    assert!(runs >= 90, "{runs}");
    assert!(
        installed_after_failure > 0,
        "no run installed the held Sync"
    );
    assert!(held_then_dropped > 0, "no run dropped the held Sync");
}

/// An ACCEPT entry at the source ballot, as a reporter would carry it.
fn accepted_entry(c: CommandId, deps: &[CommandId]) -> coord_consensus::ReportEntry {
    let path = Digest32([c.as_bytes()[0]; 32]);
    coord_consensus::ReportEntry {
        command: c,
        phase: Phase::Accept,
        deps: deps.to_vec(),
        path,
        paths: vec![(coord_consensus::CONSERVATIVE_KEY.to_vec(), path)],
        seqnum: 1,
        keys: vec![coord_consensus::CONSERVATIVE_KEY.to_vec()],
        payload_present: true,
        admission: None,
    }
}

/// task-d21: a selection whose entries depend on each other in a cycle is
/// an invariant violation. The candidate binds nothing, proposes nothing,
/// halts naming the commands, and does not treat it as an ordinary failed
/// campaign to retry.
///
/// No quorum's order produces such a selection (see the notes, "A
/// recovery cycle is an invariant violation"), so the reports here are
/// constructed: r0 reports a and b accepted at the genesis ballot, each
/// depending on the other.
#[test]
fn a_selection_with_a_dependency_cycle_halts_the_candidate_naming_the_commands() {
    let (a, b) = (
        CommandId(Digest32([0xa1; 32])),
        CommandId(Digest32([0xb2; 32])),
    );
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    let new = ballot(1, 1);
    let mut pending: VecDeque<Event> = VecDeque::new();
    let mut bound_sync = false;
    let mut proposed = false;
    let mut observe = |effects: Vec<Effect>, pending: &mut VecDeque<Event>| {
        for e in &effects {
            if let Effect::Persist(batch) = e {
                bound_sync |= batch
                    .updates
                    .iter()
                    .any(|u| u.key.len() == 33 && u.key[8] == 0x03);
            }
            if let Effect::SendWhenDurable { frame, .. } = e {
                proposed |= matches!(
                    ProtocolMessage::decode(frame),
                    Ok(ProtocolMessage::Proposal(_) | ProtocolMessage::Sync(_))
                );
            }
        }
        pending.extend(durable_events(&effects));
    };
    let effects = f.campaign(new);
    observe(effects, &mut pending);
    let report = RecoveryReport {
        replica: r(0),
        ballot: new,
        committed_ballot: ballot(0, 0),
        entries: vec![accepted_entry(a, &[b]), accepted_entry(b, &[a])],
    };
    pending.push_back(peer_event(
        r(0),
        ProtocolMessage::Promise {
            ballot: new,
            synced: ballot(0, 0),
            replica: r(0),
            store: coord_types::ids::StoreInstanceId(r(0).0),
        },
    ));
    for page in coord_consensus::paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        64,
    ) {
        pending.push_back(peer_event(r(0), ProtocolMessage::ReportPage(page)));
    }
    let mut steps = 0;
    while let Some(event) = pending.pop_front() {
        steps += 1;
        assert!(steps < 1000, "the campaign did not settle");
        let effects = f.step(event);
        observe(effects, &mut pending);
    }
    let mut cycle = vec![a, b];
    cycle.sort();
    assert_eq!(f.recovery_cycle(), Some(&cycle[..]));
    assert!(f.halted().is_some(), "the candidate did not halt");
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::RecoveryCycle { commands: cycle }),
        "no recovery-cycle rejection"
    );
    assert!(!bound_sync, "a Sync with a cycle was bound");
    assert!(!proposed, "something was proposed or published");
    assert!(f.won().is_none());
    assert!(f.campaign_state().is_none(), "the campaign is still open");
}

/// task-d21: a leader handed a selection with a cycle anyway (a Sync row
/// bound before the candidate checked) proposes nothing and leads nothing.
#[test]
fn a_leader_handed_a_cyclic_selection_proposes_nothing() {
    let (a, b) = (
        CommandId(Digest32([0xa1; 32])),
        CommandId(Digest32([0xb2; 32])),
    );
    let entry = |c: CommandId, dep: CommandId| coord_consensus::SyncEntry {
        command: c,
        phase: Phase::Accept,
        deps: vec![dep],
        path: Digest32([0; 32]),
        paths: vec![],
        seqnum: 1,
        admission: None,
    };
    let decision = SyncDecision {
        ballot: ballot(1, 1),
        source_ballot: ballot(0, 0),
        entries: [(a, entry(a, b)), (b, entry(b, a))].into_iter().collect(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let mut cycle = vec![a, b];
    cycle.sort();
    assert_eq!(coord_consensus::entry_order(&decision), Err(cycle.clone()));
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    let (leader, effects) =
        Leader::from_recovered(f.into_recovered(), quorum(ballot(1, 1)), &decision);
    assert!(effects.is_empty(), "{effects:?}");
    assert_eq!(leader.recovery_cycle(), Some(&cycle[..]));
    assert!(!leader.is_leading());
}

/// An admission of request `seq` on key `key`, and its command.
fn admission(seq: u64, key: u8) -> (CommandId, Event) {
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: vec![key],
            value: vec![key],
            lease: None,
            prev_kv: false,
        }),
    );
    let rk = RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        session_id: SessionId([3; 16]),
        client_instance_id: ClientInstanceId([4; 16]),
        request_sequence: RequestSequence::new(seq).unwrap(),
    };
    let command = CommandId::derive(&rk, &request).unwrap();
    (command, admitted_as(rk, &request))
}

/// A client's request, admitted.
fn admitted_as(rk: RetryKey, request: &LogicalRequest) -> Event {
    let frame = MessageV1::Request(RequestV1::new(rk, request, 0, 0).unwrap())
        .encode()
        .unwrap();
    let receipt = AdmissionReceipt::submitting(
        VerifierToken::for_boundary(),
        AttestedAdmission {
            cluster: ClusterId([1; 16]),
            domain: DomainId([2; 16]),
            session: rk.session_id,
            rule_generation: 1,
            scope_ceiling: u32::MAX,
            receipt_id: Digest32([9; 32]),
            admitted_at_ticks: 0,
        },
    );
    Event::Admitted(AdmittedRequest { receipt, frame })
}

/// A Sync entry at ACCEPT with `deps`, naming no admission facts.
fn selected(command: CommandId, deps: &[CommandId]) -> coord_consensus::SyncEntry {
    coord_consensus::SyncEntry {
        command,
        phase: Phase::Accept,
        deps: deps.to_vec(),
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 0,
        admission: None,
    }
}

/// A standalone follower r1 that promised `b` durably, holding x at
/// PRE-ACCEPT durably.
fn follower_with_x_promised(b: Ballot) -> (Follower, CommandId) {
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    let (x, admit) = admission(1, 1);
    let effects = f.step(admit);
    for e in durable_events(&effects) {
        f.step(e);
    }
    let effects = f.step(peer_event(
        b.leader,
        ProtocolMessage::NewLeader {
            ballot: b,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for e in durable_events(&effects) {
        f.step(e);
    }
    assert_eq!(f.ballots().promised(), b);
    (f, x)
}

/// task-d34 (found by the protocol simulator): a Sync that carries a
/// command this replica holds at ACCEPT of an earlier ballot, with other
/// dependencies, demotes that acceptance in its own install batch.
///
/// task-d11 demoted only the acceptances a Sync leaves out. One it
/// carries with other dependencies stayed at ACCEPT until the entry was
/// installed, which waits for the entry's dependencies and payloads; a
/// report taken meanwhile presented the earlier ballot's acceptance under
/// the new synchronized ballot, beside the new ballot's copies, and every
/// later selection failed as `IncompatibleAccepted`.
#[test]
fn a_sync_demotes_an_acceptance_it_carries_with_other_dependencies() {
    let mut cluster = Cluster::new(47);
    let a = cluster.admit(1, 1);
    let x = cluster.admit(2, 1);
    cluster.no_execute = vec![1];
    cluster.settle();
    cluster.crash(1);
    cluster.revive(1, quorum(ballot(0, 0)));
    let before = cluster.nodes[1].follower().report(ballot(1, 0));
    let entry = before.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!((entry.phase, entry.deps.clone()), (Phase::Accept, vec![a]));
    let b1 = ballot(1, 0);
    let effects = cluster.nodes[1].step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: b1,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, effects);
    // x is selected after a command r1 has never seen, which is proposed
    // again, so its installation waits.
    let unseen = CommandId(Digest32([0x5c; 32]));
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[unseen]))]),
        reproposed: BTreeSet::from([unseen]),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = cluster.nodes[1].step(peer_event(r(0), ProtocolMessage::Sync(decision)));
    cluster.handle(1, effects);
    assert_eq!(cluster.nodes[1].follower().ballots().synced(), b1);
    let check = |cluster: &Cluster| {
        let report = cluster.nodes[1].follower().report(ballot(2, 0));
        let entry = report.entries.iter().find(|e| e.command == x).unwrap();
        assert_eq!(
            (entry.phase, entry.deps.clone()),
            (Phase::Accept, vec![unseen]),
            "ballot 0's acceptance of x is reported as ballot 1's"
        );
        let rows = dependency_rows(&cluster.nodes[1].storage);
        let row = rows.iter().find(|(c, _)| *c == x).unwrap();
        assert_ne!(
            (row.1.phase, row.1.deps.clone()),
            (Phase::Accept, vec![a]),
            "the acceptance is still durable"
        );
    };
    check(&cluster);
    cluster.crash(1);
    cluster.revive(1, quorum(b1));
    check(&cluster);
}

/// task-d34 (found by the protocol simulator): the report takes an entry
/// of the synchronized selection over a durable record that is behind it,
/// while its installation is still becoming durable.
///
/// Installing an entry took it out of the pending set as soon as its
/// batch was queued, and the report is read from the durable ledger, so
/// between the two it said the command was only pre-accepted, under the
/// ballot whose selection had accepted it.
#[test]
fn a_report_takes_the_selection_over_an_installation_still_in_flight() {
    let b1 = ballot(1, 2);
    let (mut f, x) = follower_with_x_promised(b1);
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    // The Sync row lands; the installation it starts does not yet.
    let marker = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    let mut installs = Vec::new();
    for e in durable_events(&marker) {
        installs.extend(f.step(e));
    }
    assert!(
        installs.iter().any(|e| matches!(e, Effect::Persist(_))),
        "x's installation was queued: {installs:?}"
    );
    assert_eq!(f.ballots().synced(), b1);
    let report = f.report(ballot(2, 0));
    let entry = report.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!(entry.phase, Phase::Accept, "{entry:?}");
}

/// task-d33 (found by the protocol simulator, row 2, three voters, seed
/// 12): a command the selection committed is reported as committed while
/// its installation becomes durable.
///
/// Installing it commits it in the table at once. The report left out of
/// the overlay every command the table had committed, since one this
/// replica pulled from a later ballot may be decided under other
/// dependencies (row 5, seed 39); so it reported the durable record from
/// before the Sync, a pre-acceptance, at the ballot the selection
/// established. The next selection re-proposed a command already decided,
/// under other dependencies.
#[test]
fn a_report_takes_a_committed_selection_over_an_installation_still_in_flight() {
    let b1 = ballot(1, 2);
    let (mut f, x) = follower_with_x_promised(b1);
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            x,
            coord_consensus::SyncEntry {
                phase: Phase::Commit,
                ..selected(x, &[])
            },
        )]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let marker = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    let mut installs = Vec::new();
    for e in durable_events(&marker) {
        installs.extend(f.step(e));
    }
    assert!(
        installs.iter().any(|e| matches!(e, Effect::Persist(_))),
        "x's installation was queued: {installs:?}"
    );
    assert_eq!(f.ballots().synced(), b1);
    assert!(f.table().phase_of(&x) >= Some(Phase::Commit));
    let report = f.report(ballot(2, 0));
    let entry = report.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!(entry.phase, Phase::Commit, "{entry:?}");
}

/// A report cut between a Sync and the installation of what it committed has
/// the decision's dependencies, though the durable row has others (review of
/// #457).
///
/// The promise asks for its cut before the Sync's row lands, so the cut waits
/// for that row and not for the installation, which is queued after it. The
/// command executes from memory meanwhile and stays in the table, so the report
/// starts from the row of the ballot before. What it says is the selection's.
#[test]
fn a_command_executed_before_its_installation_lands_is_reported_as_selected() {
    let (b1, b2) = (ballot(1, 2), ballot(2, 0));
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    // Both write one key, so x depends on y here.
    let (y, admit_y) = admission(1, 1);
    let (x, admit_x) = admission(2, 1);
    settle_follower(&mut f, admit_y);
    settle_follower(&mut f, admit_x);
    let promise = |ballot: Ballot| {
        peer_event(
            ballot.leader,
            ProtocolMessage::NewLeader {
                ballot,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        )
    };
    settle_follower(&mut f, promise(b1));
    // b1 decided x without y, and proposes y again.
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            x,
            coord_consensus::SyncEntry {
                phase: Phase::Commit,
                ..selected(x, &[])
            },
        )]),
        reproposed: BTreeSet::from([y]),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let marker = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    let mut later = f.step(promise(b2));
    let mut installs = Vec::new();
    for e in durable_events(&marker) {
        installs.extend(f.step(e));
    }
    assert_eq!(f.ballots().synced(), b1);
    assert!(
        installs.iter().any(|e| matches!(e, Effect::Persist(_))),
        "x's installation was queued: {installs:?}"
    );
    assert_eq!(f.next_executable(), Some(x));
    f.applied(
        x,
        &AppliedOutcome {
            position: ExecutionPosition::ZERO.checked_next().unwrap(),
            revision: None,
            result_digest: Digest32(x.0.0),
            response: x.0.0.to_vec(),
        },
    )
    .unwrap();
    assert!(f.table().record(&x).is_some(), "x is not retired yet");
    assert_eq!(f.table().phase_of(&x), Some(Phase::Executed));
    for e in durable_events(&later.clone()) {
        later.extend(f.step(e));
    }

    let durable = f.ledger().record(&x).unwrap();
    assert_eq!(
        (durable.phase, durable.deps.clone()),
        (Phase::PreAccept, vec![y])
    );
    let flying = f.ledger().in_flight_records();
    assert_eq!(
        (flying[&x].phase, flying[&x].deps.clone()),
        (Phase::Commit, vec![])
    );
    let sent: Vec<coord_consensus::ReportEntry> = sent_to(&later, r(0))
        .into_iter()
        .filter_map(|m| match m {
            ProtocolMessage::ReportPage(page) => Some(page.entries),
            _ => None,
        })
        .flatten()
        .collect();
    let entry = sent.iter().find(|e| e.command == x).unwrap();
    assert_eq!((entry.phase, entry.deps.clone()), (Phase::Commit, vec![]));
    assert!(entry.payload_present);
}

/// task-d34 (found by the protocol simulator, row 10, three voters, seed
/// 58): a selected entry whose payload arrives after the Sync row is
/// reported while its installation becomes durable.
///
/// The payload let the entry install, which took it out of the pending
/// set; its row was not durable, so the ledger did not name it; and the
/// synchronized selection was overlaid only on commands the ledger named.
/// The report left the entry out altogether, and the candidate reading it
/// re-proposed a command its own synchronized selection held at ACCEPT.
#[test]
fn a_selected_entry_installing_from_a_late_payload_is_reported() {
    let b1 = ballot(1, 2);
    let (mut f, x) = follower_with_x_promised(b1);
    let (z, admit_z) = admission(2, 2);
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[])), (z, selected(z, &[x]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let marker = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    for e in durable_events(&marker) {
        let installs = f.step(e);
        for e in durable_events(&installs) {
            f.step(e);
        }
    }
    assert_eq!(f.ballots().synced(), b1);
    let before = f.report(ballot(2, 0));
    // Once, though it is both pending and in the selection.
    assert_eq!(
        before.entries.iter().filter(|e| e.command == z).count(),
        1,
        "pending entry reported once: {:?}",
        before.entries
    );
    // z's payload arrives; its installation is queued and not durable.
    let installs = f.step(admit_z);
    assert!(
        installs.iter().any(|e| matches!(e, Effect::Persist(_))),
        "z's installation was queued: {installs:?}"
    );
    let report = f.report(ballot(2, 0));
    let entry = report.entries.iter().find(|e| e.command == z);
    assert_eq!(
        entry.map(|e| (e.phase, e.deps.clone())),
        Some((Phase::Accept, vec![x])),
        "{:?}",
        report.entries
    );
}

/// task-d34 (moved here from the simulator PR, where row 2, five voters,
/// seed 0 found it): what an older Sync left pending does not install
/// once a newer one is activated.
///
/// b1's Sync left z pending, its payload not yet here: the state a
/// restart that resumed b1's row leaves too. b2's Sync left z out. z's
/// payload then arrived and installed z at ACCEPT from b1's entry, at the
/// synchronized ballot b2, over the demotion: the next campaign read an
/// acceptance no b2 selection made, and stopped on `IncompatibleAccepted`.
#[test]
fn an_older_syncs_pending_entry_does_not_install_after_a_newer_sync() {
    let (b1, b2) = (ballot(1, 2), ballot(2, 0));
    let (mut f, x) = follower_with_x_promised(b1);
    let (z, admit_z) = admission(2, 2);
    let older = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[])), (z, selected(z, &[x]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    settle_follower(&mut f, peer_event(r(2), ProtocolMessage::Sync(older)));
    assert_eq!(f.ballots().synced(), b1);
    settle_follower(
        &mut f,
        peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot: b2,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    let newer = SyncDecision {
        ballot: b2,
        source_ballot: b1,
        entries: BTreeMap::from([(x, selected(x, &[]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    settle_follower(&mut f, peer_event(r(0), ProtocolMessage::Sync(newer)));
    assert_eq!(f.ballots().synced(), b2);
    settle_follower(&mut f, admit_z);
    let report = f.report(ballot(3, 0));
    let entry = report.entries.iter().find(|e| e.command == z);
    assert!(
        entry.is_none_or(|e| e.phase < Phase::Accept),
        "b1's entry installed at b2: {entry:?}"
    );
}

/// The same when the newer Sync's row lands after a higher promise, so
/// it is held for installation without being activated (task-d30).
#[test]
fn an_older_syncs_pending_entry_does_not_install_after_a_superseded_newer_sync() {
    let (b1, b2, b3) = (ballot(1, 2), ballot(2, 0), ballot(3, 1));
    let (mut f, x) = follower_with_x_promised(b1);
    let (z, admit_z) = admission(2, 2);
    let older = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[])), (z, selected(z, &[x]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    settle_follower(&mut f, peer_event(r(2), ProtocolMessage::Sync(older)));
    settle_follower(
        &mut f,
        peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot: b2,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    let newer = SyncDecision {
        ballot: b2,
        source_ballot: b1,
        entries: BTreeMap::from([(x, selected(x, &[]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let marker = f.step(peer_event(r(0), ProtocolMessage::Sync(newer)));
    let promise = f.step(peer_event(
        r(1),
        ProtocolMessage::NewLeader {
            ballot: b3,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for e in durable_events(&promise) {
        f.step(e);
    }
    for e in durable_events(&marker) {
        f.step(e);
    }
    assert_eq!((f.ballots().promised(), f.ballots().synced()), (b3, b2));
    settle_follower(&mut f, admit_z);
    let report = f.report(ballot(4, 0));
    let entry = report.entries.iter().find(|e| e.command == z);
    assert!(
        entry.is_none_or(|e| e.phase < Phase::Accept),
        "b1's entry installed at b2: {entry:?}"
    );
}

/// Step `event`, then everything it persisted as durable, until nothing
/// more is persisted.
fn settle_follower(f: &mut Follower, event: Event) {
    let mut effects = f.step(event);
    loop {
        let events = durable_events(&effects);
        if events.is_empty() {
            return;
        }
        effects = events.into_iter().flat_map(|e| f.step(e)).collect();
    }
}

/// task-d34: a Sync whose row lands after a higher promise's still has its
/// selection reported, as the synchronized ballot's.
///
/// Rows may complete in any order. The Sync was then superseded and not
/// activated, and its entries were neither installed nor reported, while
/// the durable promise row said this replica was synchronized to it.
#[test]
fn a_superseded_sync_still_has_its_selection_reported() {
    let b1 = ballot(1, 2);
    let (mut f, x) = follower_with_x_promised(b1);
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let marker = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    let b2 = ballot(2, 0);
    let promise = f.step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: b2,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    // The higher promise lands first, then the Sync row.
    for e in durable_events(&promise) {
        f.step(e);
    }
    for e in durable_events(&marker) {
        f.step(e);
    }
    assert_eq!(f.ballots().promised(), b2);
    assert_eq!(f.ballots().synced(), b1);
    let report = f.report(b2);
    assert_eq!(report.committed_ballot, b1);
    let entry = report.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!(entry.phase, Phase::Accept, "{entry:?}");
}

/// Codex review of task-d34: the report takes the selected facts over a
/// record the selection agrees with on phase and dependencies, and claims
/// no payload under them while the one held is another presentation's.
///
/// The overlay replaced a record only when it was behind the selection or
/// on other dependencies, so an acceptance under other facts kept its own
/// admission beside the new synchronized ballot, and a report carrying the
/// selection's facts made every later selection `IncompatibleAdmission`.
/// Replaced, it kept `payload_present` from the record, so a selection
/// could count this replica as a supplier of a payload it does not hold.
#[test]
fn a_report_names_the_selected_facts_and_no_payload_held_under_others() {
    let mut cluster = Cluster::new(47);
    let a = cluster.admit(1, 1);
    let x = cluster.admit(2, 1);
    cluster.no_execute = vec![1];
    cluster.settle();
    cluster.crash(1);
    cluster.revive(1, quorum(ballot(0, 0)));
    let before = cluster.nodes[1].follower().report(ballot(1, 0));
    let held = before.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!((held.phase, held.deps.clone()), (Phase::Accept, vec![a]));
    assert!(held.payload_present);
    let b1 = ballot(1, 0);
    let effects = cluster.nodes[1].step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: b1,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, effects);
    let other = Digest32([0x77; 32]);
    assert_ne!(held.admission, Some(other));
    let mut entry = selected(x, &[a]);
    entry.admission = Some(other);
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, entry)]),
        reproposed: BTreeSet::from([a]),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = cluster.nodes[1].step(peer_event(r(0), ProtocolMessage::Sync(decision)));
    cluster.handle(1, effects);
    assert_eq!(cluster.nodes[1].follower().ballots().synced(), b1);
    let report = cluster.nodes[1].follower().report(ballot(2, 0));
    let e = report.entries.iter().find(|e| e.command == x).unwrap();
    assert_eq!(e.admission, Some(other), "{e:?}");
    assert!(!e.payload_present, "{e:?}");
}

/// task-d34 (found by the protocol simulator): a batch this replica staged
/// while it led, completing after it became a follower, reaches its
/// durable ledger.
///
/// The follower applied a completion to its ledger only for the batches
/// it was waiting on itself. The leader's batch was left staged, the
/// ledger kept the older record, and a later commit landed on dependencies
/// the command was never decided with.
#[test]
fn a_batch_staged_as_leader_reaches_the_followers_ledger() {
    let mut leader = Leader::new(
        LeaderConfig {
            identity: identity(0),
            quorum: quorum(ballot(0, 0)),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: 32,
        },
        None,
        ExecutionPosition::ZERO,
    );
    leader.step(boot_event(1));
    let (x, admit) = admission(1, 1);
    let proposed = leader.step(admit);
    let completions = durable_events(&proposed);
    assert!(!completions.is_empty());
    // Deposed before the proposal's batch lands.
    let q = leader.config_quorum();
    let mut f = Follower::from_recovered(leader.into_recovered(), q);
    for e in completions {
        f.step(e);
    }
    let report = f.report(ballot(1, 1));
    assert!(
        report.entries.iter().any(|e| e.command == x),
        "the durable proposal is missing from the report: {:?}",
        report.entries
    );
}

/// #314 review: a proposal batch definitely rejected and presented again
/// (`Leader::retry_proposal`) is staged in the leader's ledger under its
/// new barrier, as its first batch was, so a follower made from the
/// leader while it is in flight follows it: durable, its record reaches
/// the follower's ledger and its report.
#[test]
fn a_retried_proposal_batch_reaches_the_followers_ledger() {
    let mut leader = Leader::new(
        LeaderConfig {
            identity: identity(0),
            quorum: quorum(ballot(0, 0)),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: 32,
        },
        None,
        ExecutionPosition::ZERO,
    );
    leader.step(boot_event(1));
    let (x, admit) = admission(1, 1);
    let proposed = leader.step(admit);
    let [Effect::Persist(first)] = proposed.as_slice() else {
        panic!("one proposal batch: {proposed:?}")
    };
    let retried = leader.step(Event::Storage(StorageEvent::Failed {
        barrier_id: first.barrier,
        error: coord_core::event::StorageError::DefinitelyNotCommitted,
    }));
    let [Effect::Persist(again)] = retried.as_slice() else {
        panic!("the rejected batch is presented again: {retried:?}")
    };
    assert_eq!(again.updates, first.updates, "the same rows, unchanged");
    // Deposed before the retried batch lands.
    let q = leader.config_quorum();
    let mut f = Follower::from_recovered(leader.into_recovered(), q);
    for e in durable_events(&retried) {
        f.step(e);
    }
    let report = f.report(ballot(1, 1));
    assert!(
        report.entries.iter().any(|e| e.command == x),
        "the retried proposal, durable, is missing from the report: {:?}",
        report.entries
    );
}

/// #314 review (seed 1853's shape in a test): a voter whose payload batch
/// failed commits the command, leads, writes the payload row again in its
/// re-proposal as a leader does for a payload it does not serve, and is
/// deposed with that batch in flight. The follower it becomes does not
/// follow the leader's batches, and no later vote or installation writes
/// the row of a command already committed, so `Follower::from_recovered`
/// marks the row unwritten: the gate (`Follower::next_executable`,
/// task-d113's rule (b)) holds the command back until the next event that
/// is not a failure writes the row again in a batch this follower tracks
/// (`Follower::carry_stale`). Without the mark the command was executable
/// at once over a payload held only in memory.
#[test]
fn a_command_committed_at_a_deposed_leader_waits_for_its_payload_row() {
    let b0 = ballot(1, 2);
    let b1 = ballot(2, 1);
    let b2 = ballot(3, 2);
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            genesis: ballot(0, 0),
            quorum: quorum(b0),
            frontend: FRONTEND,
            capacity: 32,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: b0,
            synced: ballot(0, 0),
        }),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        ExecutionPosition::ZERO,
    );
    f.step(boot_event(1));
    // r1 holds x's payload, and the batch that wrote its row failed.
    let (x, admit) = admission(3, 1);
    let admitted = f.step(admit);
    let held = f.table().record(&x).expect("admitted").payload;
    assert!(held.is_some());
    for e in &admitted {
        if let Effect::Persist(b) = e {
            f.step(Event::Storage(StorageEvent::Failed {
                barrier_id: b.barrier,
                error: coord_core::event::StorageError::DefinitelyNotCommitted,
            }));
        }
    }
    let is_payload_row = |u: &coord_core::effect::StoreUpdate| {
        u.collection == Collection::PayloadV1.id() && u.value.is_some()
    };
    let payload_batches = |effects: &[Effect]| -> Vec<BarrierId> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::Persist(b) if b.updates.iter().any(is_payload_row) => Some(b.barrier),
                _ => None,
            })
            .collect()
    };
    // Until it leads, every batch r1 writes lands but those writing x's
    // payload row again, which fail.
    let settle = |f: &mut Follower, effects: Vec<Effect>| {
        let mut queue = effects;
        for _ in 0..32 {
            if queue.is_empty() {
                return;
            }
            let mut next = Vec::new();
            for e in &queue {
                if let Effect::Persist(b) = e {
                    let event = if b.updates.iter().any(is_payload_row) {
                        StorageEvent::Failed {
                            barrier_id: b.barrier,
                            error: coord_core::event::StorageError::DefinitelyNotCommitted,
                        }
                    } else {
                        StorageEvent::JournalDurable {
                            barrier_id: b.barrier,
                            journal_seq: LocalJournalSeq::new(1).unwrap(),
                        }
                    };
                    next.extend(f.step(Event::Storage(event)));
                }
            }
            queue = next;
        }
        panic!("r1's batches did not settle");
    };
    // r2's Sync of b0 selects x committed.
    let mut entry = selected(x, &[]);
    entry.phase = Phase::Commit;
    entry.admission = held;
    let synced = f.step(peer_event(
        r(2),
        ProtocolMessage::Sync(SyncDecision {
            ballot: b0,
            source_ballot: ballot(0, 0),
            entries: BTreeMap::from([(x, entry)]),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        }),
    ));
    settle(&mut f, synced);
    assert_eq!(f.table().phase_of(&x), Some(Phase::Commit));
    // r1 campaigns for b1 and wins with r0's empty report.
    let campaign = f.campaign(b1);
    settle(&mut f, campaign);
    let promise = f.step(peer_event(
        r(0),
        ProtocolMessage::Promise {
            ballot: b1,
            synced: ballot(0, 0),
            replica: r(0),
            store: coord_types::ids::StoreInstanceId(r(0).0),
        },
    ));
    settle(&mut f, promise);
    let report = RecoveryReport {
        replica: r(0),
        ballot: b1,
        committed_ballot: ballot(0, 0),
        entries: Vec::new(),
    };
    for page in coord_consensus::paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        coord_consensus::MAX_PAGE_ENTRIES,
    ) {
        let effects = f.step(peer_event(r(0), ProtocolMessage::ReportPage(page)));
        settle(&mut f, effects);
    }
    let decision = f
        .campaign_state()
        .and_then(|c| c.decision())
        .cloned()
        .expect("r1 wins b1");
    // As leader it writes x's payload row again in the re-proposal's
    // batch: it holds the payload and serves none.
    let (mut leader, led) = Leader::from_recovered(f.into_recovered(), quorum(b1), &decision);
    assert_eq!(leader.table().phase_of(&x), Some(Phase::Commit));
    assert!(
        !payload_batches(&led).is_empty(),
        "the leader writes x's payload row again: {led:?}"
    );
    // Deposed by r2's campaign with that batch in flight.
    let promised = leader.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: b2,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for e in durable_events(&promised) {
        leader.step(e);
    }
    assert!(leader.deposed());
    let q = leader.config_quorum();
    let mut f = Follower::from_recovered(leader.into_recovered(), q);
    assert_eq!(f.table().phase_of(&x), Some(Phase::Commit));
    assert_eq!(
        f.next_executable(),
        None,
        "x is held back until its payload row is in a batch this follower tracks"
    );
    // The next event that is not a failure writes the row again, and x
    // executes over it in flight.
    let effects = f.step(peer_event(
        r(2),
        ProtocolMessage::Committed {
            ballot: b2,
            through: 0,
        },
    ));
    assert!(
        !payload_batches(&effects).is_empty(),
        "x's payload row is written again: {effects:?}"
    );
    assert_eq!(f.next_executable(), Some(x));
}

/// A selection with a dependency cycle, as another build could bind it.
fn cyclic_selection(a: CommandId, b: CommandId) -> SyncDecision {
    let entry = |c: CommandId, dep: CommandId| coord_consensus::SyncEntry {
        command: c,
        phase: Phase::Accept,
        deps: vec![dep],
        path: Digest32([0; 32]),
        paths: vec![],
        seqnum: 1,
        admission: None,
    };
    SyncDecision {
        ballot: ballot(1, 1),
        source_ballot: ballot(0, 0),
        entries: [(a, entry(a, b)), (b, entry(b, a))].into_iter().collect(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    }
}

/// Codex review of task-d21: a Sync whose selection holds a cycle, bound
/// by a leader of another build, reaches a follower of this one. It halts
/// naming the commands, before any of the selection is made durable or
/// installed, and stays at its old synchronized ballot.
#[test]
fn a_follower_sent_a_cyclic_sync_halts_before_installing_any_of_it() {
    let (a, b) = (
        CommandId(Digest32([0xa1; 32])),
        CommandId(Digest32([0xb2; 32])),
    );
    let mut cycle = vec![a, b];
    cycle.sort();
    let mut f = Follower::new(FollowerConfig {
        identity: identity(2),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(2));
    let effects = f.step(peer_event(
        r(1),
        ProtocolMessage::NewLeader {
            ballot: ballot(1, 1),
            executed: coord_types::ids::ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for event in durable_events(&effects) {
        f.step(event);
    }
    assert_eq!(f.ballots().promised(), ballot(1, 1));
    let effects = f.step(peer_event(
        r(1),
        ProtocolMessage::Sync(cyclic_selection(a, b)),
    ));
    assert!(
        !effects.iter().any(|e| matches!(e, Effect::Persist(_))),
        "{effects:?}"
    );
    assert_eq!(f.recovery_cycle(), Some(&cycle[..]));
    assert!(f.halted().is_some());
    assert_eq!(f.ballots().synced(), ballot(0, 0));
    assert!(
        f.take_rejections().iter().any(
            |x| matches!(x, FollowerRejection::RecoveryCycle { commands } if *commands == cycle)
        )
    );
}

/// The same selection read back from a Sync row at a restart: nothing of
/// it is queued for installation, and the replica is halted.
#[test]
fn a_follower_restarting_from_a_cyclic_sync_row_stays_halted() {
    let (a, b) = (
        CommandId(Digest32([0xa1; 32])),
        CommandId(Digest32([0xb2; 32])),
    );
    let mut cycle = [a, b];
    cycle.sort();
    let f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(2),
            genesis: ballot(0, 0),
            quorum: quorum(ballot(1, 1)),
            frontend: FRONTEND,
            capacity: 32,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: ballot(1, 1),
            synced: ballot(1, 1),
        }),
        None,
        Vec::new(),
        Vec::new(),
        [(ballot(1, 1), cyclic_selection(a, b))],
        coord_types::ids::ExecutionPosition::ZERO,
    );
    assert_eq!(f.recovery_cycle(), Some(&cycle[..]));
    assert!(f.halted().is_some());
    assert!(f.table().phase_of(&a).is_none() && f.table().phase_of(&b).is_none());
}

/// task-d20: a report carrying more than the bound is set aside while a
/// majority remains without it, and named when the campaign cannot go on:
/// the candidate's own, or every voter reported and too few fit.
#[test]
fn a_campaign_sets_aside_a_report_past_its_bound_and_names_it() {
    let config = quorum(ballot(1, 0));
    let cmd = |n: u8| CommandId(Digest32([n; 32]));
    let report = |replica, entries: Vec<coord_consensus::ReportEntry>| RecoveryReport {
        replica,
        ballot: config.ballot(),
        committed_ballot: ballot(0, 0),
        entries,
    };
    let entries = |from: u8, n: u8| {
        (from..from + n)
            .map(|c| accepted_entry(cmd(c), &[]))
            .collect::<Vec<_>>()
    };
    let deliver = |c: &mut coord_consensus::Campaign, rep: &RecoveryReport| {
        c.promise(
            rep.replica,
            coord_types::ids::StoreInstanceId(rep.replica.0),
        );
        for page in
            coord_consensus::paginate(rep, coord_types::ids::StoreInstanceId(rep.replica.0), 64)
        {
            c.page(page).unwrap();
        }
    };
    let limit = 3;

    // r1's report is past the bound; r0 and r2 are a majority without it.
    let mut c = coord_consensus::Campaign::new(config.clone());
    c.own_report(report(r(0), entries(0x10, 2)));
    deliver(&mut c, &report(r(1), entries(0x20, limit as u8 + 1)));
    assert_eq!(c.try_select(limit, |_, _| true), Ok(None));
    deliver(&mut c, &report(r(2), entries(0x30, limit as u8)));
    let decision = c
        .try_select(limit, |_, _| true)
        .expect("selected without r1's report")
        .expect("a majority without it");
    assert_eq!(decision.entries.len(), 2 + limit);
    assert!(!decision.entries.contains_key(&cmd(0x20)));

    // The candidate's own report is never set aside.
    let mut own = coord_consensus::Campaign::new(config.clone());
    own.own_report(report(r(0), entries(0x10, limit as u8 + 1)));
    deliver(&mut own, &report(r(1), vec![]));
    assert_eq!(
        own.try_select(limit, |_, _| true),
        Err(RecoveryError::ReportTooLarge {
            replica: r(0),
            entries: limit + 1,
            limit,
        })
    );

    // Every voter reported, and only the candidate's fits.
    let mut all = coord_consensus::Campaign::new(config.clone());
    all.own_report(report(r(0), vec![]));
    deliver(&mut all, &report(r(1), entries(0x20, limit as u8 + 1)));
    deliver(&mut all, &report(r(2), entries(0x30, limit as u8 + 2)));
    assert_eq!(
        all.try_select(limit, |_, _| true),
        Err(RecoveryError::ReportTooLarge {
            replica: r(1),
            entries: limit + 1,
            limit,
        })
    );
}

/// The reports of ballot 1 at three voters, for the campaign tests below:
/// the ballot's configuration, and a voter's report of `entries`.
fn reports_of_three(
    entries: &[(u8, Vec<coord_consensus::ReportEntry>)],
) -> (
    coord_consensus::BallotConfiguration,
    Vec<coord_consensus::RecoveryReport>,
) {
    let config = quorum(ballot(1, 0));
    let reports = entries
        .iter()
        .map(|(replica, entries)| coord_consensus::RecoveryReport {
            replica: r(*replica),
            ballot: config.ballot(),
            committed_ballot: ballot(0, 0),
            entries: entries.clone(),
        })
        .collect();
    (config, reports)
}

/// #448 review: the others' promises and whole reports are a majority
/// before the candidate's own promise is durable. Nothing is selected until
/// its own report is in, and then what that report says is in the selection.
#[test]
fn a_campaign_selects_nothing_before_its_own_report() {
    let own = CommandId(Digest32([0x10; 32]));
    let (config, reports) = reports_of_three(&[
        (0, vec![accepted_entry(own, &[])]),
        (1, vec![]),
        (2, vec![]),
    ]);
    let mut c = coord_consensus::Campaign::new(config);
    for rep in &reports[1..] {
        let store = coord_types::ids::StoreInstanceId(rep.replica.0);
        c.promise(rep.replica, store);
        for page in coord_consensus::paginate(rep, store, 64) {
            c.page(page).unwrap();
        }
    }
    assert_eq!(c.try_select(8, |_, _| true), Ok(None));
    assert_eq!(c.assemblies(), 0, "nothing was read for it");
    assert!(!c.all_reported());
    c.own_report(reports[0].clone());
    let decision = c
        .try_select(8, |_, _| true)
        .expect("every voter reported")
        .expect("a majority, its own among them");
    assert!(decision.entries.contains_key(&own));
}

/// #448 review: what came from another store than a voter promises from is
/// dropped as it promises, be it a report past the bound or every page of
/// one within it. The voter has not answered, is asked for its first pages,
/// and its report counts once it comes from the store of its promise. Sent
/// from that store at first, either is its answer: the control.
#[test]
fn what_came_from_another_store_than_the_promise_is_asked_for_again() {
    let cmd = |n: u8| accepted_entry(CommandId(Digest32([n; 32])), &[]);
    let (config, reports) = reports_of_three(&[
        (0, vec![]),
        (1, vec![cmd(1)]),
        (1, (1..=4).map(cmd).collect()),
    ]);
    let (small, large) = (&reports[1], &reports[2]);
    let promised = coord_types::ids::StoreInstanceId(r(1).0);
    let other = coord_types::ids::StoreInstanceId(r(3).0);
    for (first, past) in [(small, false), (large, true)] {
        for from in [promised, other] {
            // Two pages at most.
            let mut c = coord_consensus::Campaign::new(config.clone()).bounded(1);
            c.own_report(reports[0].clone());
            for page in coord_consensus::paginate(first, from, 1) {
                let taken = c.page(page);
                assert_eq!(taken.is_err(), past, "{taken:?}");
            }
            c.promise(r(1), promised);
            let answered = from == promised;
            // The third voter's answer is all that may be missing.
            c.promise(r(2), coord_types::ids::StoreInstanceId(r(2).0));
            let third = coord_consensus::RecoveryReport {
                replica: r(2),
                ..reports[0].clone()
            };
            for page in
                coord_consensus::paginate(&third, coord_types::ids::StoreInstanceId(r(2).0), 1)
            {
                c.page(page).unwrap();
            }
            assert_eq!(c.all_reported(), answered, "past the bound: {past}");
            let asked = if answered {
                vec![]
            } else {
                vec![(r(1), vec![])]
            };
            assert_eq!(c.missing_pages(), asked, "past the bound: {past}");
            if !answered {
                for page in coord_consensus::paginate(small, promised, 1) {
                    c.page(page).expect("from the store it promised from");
                }
                assert!(c.all_reported());
                assert_eq!(c.reports().len(), 3);
            }
        }
    }
}

/// task-d20: a voter behind through three failed ballots reports no more
/// than one ballot's worth. Each Sync's entries wait for payloads that
/// never come; the earlier ones used to stay pending beside the later, and
/// every report carried all of them.
#[test]
fn a_voter_behind_across_failed_ballots_reports_one_ballots_worth() {
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    let mut last = Vec::new();
    for k in 1..=3u64 {
        let b = ballot(k, 2);
        let effects = f.step(peer_event(
            r(2),
            ProtocolMessage::NewLeader {
                ballot: b,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ));
        for e in durable_events(&effects) {
            f.step(e);
        }
        assert_eq!(f.ballots().promised(), b);
        last = (0..3u8)
            .map(|i| CommandId(Digest32([0x40 + 0x10 * k as u8 + i; 32])))
            .collect();
        let decision = SyncDecision {
            ballot: b,
            source_ballot: ballot(0, 0),
            entries: last.iter().map(|c| (*c, selected(*c, &[]))).collect(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        let effects = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
        for e in durable_events(&effects) {
            f.step(e);
        }
        assert_eq!(f.ballots().synced(), b);
    }
    let report = f.report(ballot(4, 0));
    let reported: BTreeSet<CommandId> = report.entries.iter().map(|e| e.command).collect();
    assert_eq!(reported, last.iter().copied().collect(), "{report:?}");
    // The earlier Syncs' placeholders went with their entries: repeated
    // failed ballots do not fill the table with slots nothing fills.
    for k in 1..=2u64 {
        for i in 0..3u8 {
            let c = CommandId(Digest32([0x40 + 0x10 * k as u8 + i; 32]));
            assert_eq!(
                f.table().phase_of(&c),
                None,
                "ballot {k}'s {c:?} kept a slot"
            );
        }
    }
    assert_eq!(f.table().len(), last.len());
}

/// task-d20 (Codex review): the report bound is the domain's, not the
/// candidate's own table. A voter with a small table legitimately reports
/// more than twice it when a leader with a larger one ordered commands
/// past its limit; the candidate takes such a report.
#[test]
fn a_report_past_twice_the_candidates_own_table_is_taken() {
    let capacity = 32;
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity,
    });
    f.step(boot_event(1));
    let b = ballot(1, 1);
    let effects = f.campaign(b);
    for e in durable_events(&effects) {
        f.step(e);
    }
    let big = 2 * capacity + 10;
    assert!(big <= coord_consensus::MAX_REPORT_ENTRIES);
    let report = RecoveryReport {
        replica: r(0),
        ballot: b,
        committed_ballot: ballot(0, 0),
        entries: (0..big as u16)
            .map(|n| {
                let mut d = [0x33; 32];
                d[..2].copy_from_slice(&n.to_be_bytes());
                accepted_entry(CommandId(Digest32(d)), &[])
            })
            .collect(),
    };
    f.step(peer_event(
        r(0),
        ProtocolMessage::Promise {
            ballot: b,
            synced: ballot(0, 0),
            replica: r(0),
            store: coord_types::ids::StoreInstanceId(r(0).0),
        },
    ));
    for page in coord_consensus::paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        coord_consensus::MAX_PAGE_ENTRIES,
    ) {
        f.step(peer_event(r(0), ProtocolMessage::ReportPage(page)));
    }
    assert!(
        !f.take_rejections()
            .iter()
            .any(|x| matches!(x, FollowerRejection::Campaign(_))),
        "the campaign failed"
    );
    let decision = f
        .campaign_state()
        .and_then(|c| c.decision())
        .expect("selected over the large report");
    assert_eq!(decision.entries.len(), big);
}

/// task-d20: a follower sent a Sync that does not fit its row refuses it
/// by name before marking anything, rather than ending the process at the
/// write.
#[test]
fn a_follower_sent_a_sync_past_its_row_refuses_it_by_name() {
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    let b = ballot(1, 2);
    let effects = f.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: b,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for e in durable_events(&effects) {
        f.step(e);
    }
    let id = |n: u32| {
        let mut d = [0xeeu8; 32];
        d[..4].copy_from_slice(&n.to_be_bytes());
        CommandId(Digest32(d))
    };
    let decision = SyncDecision {
        ballot: b,
        source_ballot: ballot(0, 0),
        entries: (0..16_000u32)
            .map(|n| {
                let after: Vec<CommandId> = n.checked_sub(1).map(id).into_iter().collect();
                let mut e = selected(id(n), &after);
                e.admission = Some(Digest32([0xee; 32]));
                (id(n), e)
            })
            .collect(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    assert!(
        !effects.iter().any(|e| matches!(e, Effect::Persist(_))),
        "a Sync past its row was written"
    );
    assert_eq!(f.ballots().synced(), ballot(0, 0));
    assert!(
        f.take_rejections().iter().any(|x| matches!(
            x,
            FollowerRejection::SyncTooLarge { ballot: sb, bytes, limit, given: 16_000, carried_pending: 0, carried_held: 0 } if *sb == b && bytes > limit
        )),
        "the refusal is named"
    );
}

/// task-d34 (found by the protocol simulator): a deposed leader keeps the
/// selection it led from for the entries it never proposed.
///
/// r1 won with a selection naming x, whose payload it never held, so it
/// proposed nothing for x: `repropose` skips a placeholder. Deposed, it
/// became a follower that did not carry its own Sync. Its reports under
/// the synchronized ballot then omitted x, and when the payload came it
/// pre-accepted x afresh and reported that at the source ballot, so the
/// next selection re-proposed a command another voter had executed. The
/// follower now resumes the leader's selection as a restart resumes the
/// durable Sync row.
#[test]
fn a_deposed_leader_keeps_its_selection_for_what_it_never_proposed() {
    let b1 = ballot(1, 1);
    let b2 = ballot(2, 2);
    let (x, _) = admission(2, 1);
    // r1, synchronized to b1 and holding nothing of x.
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            genesis: ballot(0, 0),
            quorum: quorum(b1),
            frontend: FRONTEND,
            capacity: 32,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: b1,
            synced: b1,
        }),
        None,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        ExecutionPosition::ZERO,
    );
    f.step(boot_event(1));
    // It leads b1 from a selection naming x at ACCEPT, whose payload it
    // lacks: nothing is proposed for x.
    let decision = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let (mut leader, _) = Leader::from_recovered(f.into_recovered(), quorum(b1), &decision);
    assert!(leader.proposal(&x).is_none());
    // Its own report names x as selected, not as never accepted.
    let own = leader.report(b2);
    let e = own
        .entries
        .iter()
        .find(|e| e.command == x)
        .unwrap_or_else(|| panic!("x is missing from the leader's report: {:?}", own.entries));
    assert_eq!((e.phase, e.deps.clone()), (Phase::Accept, vec![]), "{e:?}");
    // Deposed by r2's campaign.
    let promised = leader.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: b2,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for e in durable_events(&promised) {
        leader.step(e);
    }
    assert!(leader.deposed());
    let q = leader.config_quorum();
    let f = Follower::from_recovered(leader.into_recovered(), q);
    assert_eq!(f.ballots().synced(), b1);
    let report = f.report(b2);
    let e = report
        .entries
        .iter()
        .find(|e| e.command == x)
        .unwrap_or_else(|| panic!("x is missing from the report: {:?}", report.entries));
    assert_eq!((e.phase, e.deps.clone()), (Phase::Accept, vec![]), "{e:?}");
    assert!(!e.payload_present, "{e:?}");
}

/// task-d28: with a page of every report to the candidate lost, the
/// campaign completes in its ballot. A page is published once, on a lane
/// that drops when full; the candidate asks the voters that promised it
/// for the pages it lacks, and they answer from the report they sent,
/// the leader's across its change of role included.
#[test]
fn a_campaign_completes_in_its_ballot_with_a_page_of_each_report_lost() {
    let mut cluster = Cluster::new(53);
    cluster.admit(1, 1);
    cluster.admit(2, 1);
    cluster.settle();
    cluster.drop_pages = vec![(0, 2), (1, 2)];
    let b = ballot(1, 2);
    cluster.campaign(2, b);
    cluster.settle();
    assert!(cluster.drop_pages.is_empty(), "both pages were dropped");
    assert!(
        matches!(cluster.nodes[2].role, Some(Role::Follower(_))),
        "the campaign completed without the lost pages"
    );
    let asked = cluster.nodes[2].follower_mut().request_report_pages();
    assert!(!asked.is_empty());
    cluster.handle(2, asked);
    cluster.settle();
    assert!(
        matches!(&cluster.nodes[2].role, Some(Role::Leader(l)) if l.config_quorum().ballot() == b),
        "r2 leads the ballot it campaigned for"
    );
}

/// task-d82: a campaign asks again for every promise that has not arrived.
///
/// A `NewLeader` is published once. On the Jepsen runner a leader
/// restarted under its incarnation campaigned while its peers were closing
/// each dial it made, so its `NewLeader`s were lost, and nothing asked
/// again until the election replaced the campaign at its ceiling, 16 s on.
/// The re-ask interval that asks for missing report pages (task-d28) now
/// asks the voters that have not promised for their promise too, once the
/// candidate's own promise is durable, and nobody once the selection is
/// made.
#[test]
fn a_campaign_asks_again_for_the_promises_that_have_not_arrived() {
    let new_leaders = |effects: &[Effect]| -> BTreeSet<ReplicaId> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::SendWhenDurable { to, frame, .. } => {
                    match ProtocolMessage::decode(frame).unwrap() {
                        ProtocolMessage::NewLeader { .. } => Some(to.replica),
                        _ => None,
                    }
                }
                _ => None,
            })
            .collect()
    };
    let mut f = standalone(1, 32);
    let b = ballot(1, 1);
    let effects = f.campaign(b);
    // Before its own promise is durable, nothing is asked again: the first
    // `NewLeader` waits for that promise too.
    assert!(new_leaders(&f.request_report_pages()).is_empty());
    for e in durable_events(&effects) {
        f.step(e);
    }
    assert_eq!(
        new_leaders(&f.request_report_pages()),
        [r(0), r(2)].into_iter().collect(),
        "both voters are asked for their promise again"
    );
    f.step(peer_event(
        r(0),
        ProtocolMessage::Promise {
            ballot: b,
            synced: ballot(0, 0),
            replica: r(0),
            store: coord_types::ids::StoreInstanceId(r(0).0),
        },
    ));
    assert_eq!(
        new_leaders(&f.request_report_pages()),
        [r(2)].into_iter().collect(),
        "only the voter whose promise has not arrived is asked again"
    );
}

/// task-d28: interrupted campaigns leave the candidate holding one
/// campaign's pages, however many there were; a report announcing more
/// pages than the bound allows is refused.
#[test]
fn interrupted_campaigns_leave_the_candidates_memory_flat() {
    let mut f = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    f.step(boot_event(1));
    let mut held = Vec::new();
    for k in 1..=50u64 {
        let b = ballot(k, 1);
        let effects = f.campaign(b);
        for e in durable_events(&effects) {
            f.step(e);
        }
        // r0 promises and sends the first of its two pages; r2 promises
        // and sends nothing.
        for (replica, entries) in [(0u8, 300u16), (2, 0)] {
            f.step(peer_event(
                r(replica),
                ProtocolMessage::Promise {
                    ballot: b,
                    synced: ballot(0, 0),
                    replica: r(replica),
                    store: coord_types::ids::StoreInstanceId(r(replica).0),
                },
            ));
            let report = RecoveryReport {
                replica: r(replica),
                ballot: b,
                committed_ballot: ballot(0, 0),
                entries: (0..entries)
                    .map(|c| {
                        let mut d = [0x60; 32];
                        d[..2].copy_from_slice(&c.to_be_bytes());
                        accepted_entry(CommandId(Digest32(d)), &[])
                    })
                    .collect(),
            };
            let pages = coord_consensus::paginate(
                &report,
                coord_types::ids::StoreInstanceId(report.replica.0),
                coord_consensus::MAX_PAGE_ENTRIES,
            );
            for page in pages.into_iter().take(1) {
                if entries > 0 {
                    f.step(peer_event(r(replica), ProtocolMessage::ReportPage(page)));
                }
            }
        }
        held.push(f.report_pages_held());
    }
    assert!(held.iter().all(|h| *h == held[0]), "{held:?}");
    assert_eq!(held[0], 1);

    // The bound: a report of `limit` entries takes at most one page more
    // than its entries need; a total past that is refused.
    let config = quorum(ballot(1, 0));
    let mut c = coord_consensus::Campaign::new(config.clone()).bounded(1);
    let report = RecoveryReport {
        replica: r(1),
        ballot: config.ballot(),
        committed_ballot: ballot(0, 0),
        entries: (0..3u8)
            .map(|n| accepted_entry(CommandId(Digest32([0x70 + n; 32])), &[]))
            .collect(),
    };
    let pages = coord_consensus::paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        1,
    );
    assert_eq!(pages.len(), 3);
    assert_eq!(
        c.page(pages[0].clone()),
        Err(coord_consensus::PageError::PastBound)
    );
    assert_eq!(c.pages_held(), 0);
}

/// task-d119's no-report case at the candidate (#308 review): the
/// recovery test `known_gap_a_fast_candidate_behind_a_dependency_no_report_holds_is_reproposed`
/// shows the selection re-proposing C; this shows nothing binds it.
///
/// A member of the source ballot's fast set reports A and X at ACCEPT, X
/// naming D, and C pre-accepted naming X, with no record of D: it holds X
/// only through a Sync it has not finished installing (way (2), seed 147).
/// The candidate holds none of them. The selection keeps X naming D and
/// neither carries nor re-proposes D, and the candidate does not hold D
/// committed, so it refuses to bind the selection (task-d05's selection
/// gap). The third voter hasn't reported, so the campaign first waits for
/// its report (task-d120); none comes, the runtime's bound passes, and
/// the candidate gives its campaign up as `Behind` on D. Nothing is
/// bound, so C's re-proposal reaches no voter; the cost is that this
/// candidate does not campaign again this boot.
#[test]
fn a_selection_naming_a_dependency_no_report_holds_is_given_up_as_behind() {
    let (mut f, b, d, candidate, third) = waiting_behind_a_dependency_no_report_holds();
    let asked = f.request_report_pages();
    assert!(
        sent_to(&asked, r(third))
            .iter()
            .any(|m| matches!(m, ProtocolMessage::NewLeader { ballot, .. } if *ballot == b)),
        "{asked:?}"
    );
    // The bound passes with no other report: the selection from the
    // reports in hand is refused again, and the campaign is given up.
    f.end_report_wait();
    assert_eq!(f.report_wait(), None);
    let rejections = f.take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::Behind { missing: d }),
        "{rejections:?}"
    );
    assert!(f.campaign_state().is_none(), "the campaign was given up");
    assert!(f.won().is_none());
    // The selection dropped C behind D, which no report holds and the
    // candidate does not hold decided; nothing was bound, and the
    // campaign given up as `Behind` is counted as one such selection kept
    // (task-d121's C0). Both selections, before and after the wait,
    // counted the drop.
    assert_eq!(
        f.unreported_drops(),
        coord_consensus::UnreportedDrops {
            undecided: 2,
            bound_decided: 0,
            bound_undecided: 0,
            behind_undecided: 1,
        }
    );
    // It does not campaign again this boot.
    assert!(f.campaign(ballot(2, candidate)).is_empty());
    assert_eq!(
        f.take_rejections(),
        vec![FollowerRejection::Behind { missing: d }]
    );
    assert_eq!(f.ballots().promised(), b);
}

/// The campaign of `a_selection_naming_a_dependency_no_report_holds_is_given_up_as_behind`,
/// waiting for the third voter's report (task-d120): the follower, its
/// ballot, the dependency `d` no report read holds, the candidate and the
/// third voter.
fn waiting_behind_a_dependency_no_report_holds() -> (Follower, Ballot, CommandId, u8, u8) {
    waiting_behind_under(coord_consensus::SelectionRules::default(), true, false)
}

/// The same campaign under `rules`, with the member's pre-acceptance of
/// C or without it, and with D at ACCEPT in the member's report without
/// its payload (`d_accepted`): task-d121's payload shape, in which the
/// selection fails as `HalfInitialized` rather than leave a gap.
fn waiting_behind_under(
    rules: coord_consensus::SelectionRules,
    with_c: bool,
    d_accepted: bool,
) -> (Follower, Ballot, CommandId, u8, u8) {
    let (mut f, b, d, candidate, third) =
        campaign_under(rules, with_c, d_accepted.then_some(Phase::Accept), true);
    // The third voter's report is unread: the campaign waits for it,
    // asking it for its promise again, and gives nothing up yet.
    assert_eq!(f.report_wait(), Some((b, d)));
    assert_eq!(f.report_waits(), 1);
    assert!(f.take_rejections().is_empty());
    assert!(f.campaign_state().is_some_and(|c| c.decision().is_none()));
    (f, b, d, candidate, third)
}

/// `waiting_behind_under`'s campaign, with D in the member's report
/// without its payload at `d_phase`, if any, and the runtime's report
/// wait on or off (`wait`), stepped up to the member's report and no
/// further.
fn campaign_under(
    rules: coord_consensus::SelectionRules,
    with_c: bool,
    d_phase: Option<Phase>,
    wait: bool,
) -> (Follower, Ballot, CommandId, u8, u8) {
    let id = |n: u8| CommandId(Digest32([0x90 + n; 32]));
    // All on one key, each after the one before.
    let entry = |c: CommandId, phase: Phase, deps: &[CommandId]| {
        let path = Digest32([1; 32]);
        coord_consensus::ReportEntry {
            command: c,
            phase,
            deps: deps.to_vec(),
            path,
            paths: vec![(vec![0], path)],
            seqnum: 1,
            keys: vec![vec![0]],
            payload_present: true,
            admission: None,
        }
    };
    let (a, d, x, c) = (id(0), id(5), id(10), id(15));
    let source = quorum(ballot(0, 0));
    let member = (1u8..3)
        .find(|v| source.fast_set().contains(&r(*v)))
        .unwrap();
    let candidate = 3 - member;
    let mut f = standalone(candidate, 32);
    f.set_selection_rules(rules);
    f.set_report_wait(wait);
    let b = ballot(1, candidate);
    let effects = f.campaign(b);
    for e in durable_events(&effects) {
        f.step(e);
    }
    f.step(peer_event(
        r(member),
        ProtocolMessage::Promise {
            ballot: b,
            synced: ballot(0, 0),
            replica: r(member),
            store: coord_types::ids::StoreInstanceId(r(member).0),
        },
    ));
    let report = RecoveryReport {
        replica: r(member),
        ballot: b,
        committed_ballot: ballot(0, 0),
        entries: [
            Some(entry(a, Phase::Accept, &[])),
            Some(entry(x, Phase::Accept, &[d])),
            with_c.then(|| entry(c, Phase::PreAccept, &[x])),
            d_phase.map(|phase| coord_consensus::ReportEntry {
                payload_present: false,
                ..entry(d, phase, &[])
            }),
        ]
        .into_iter()
        .flatten()
        .collect(),
    };
    for page in coord_consensus::paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        coord_consensus::MAX_PAGE_ENTRIES,
    ) {
        f.step(peer_event(r(member), ProtocolMessage::ReportPage(page)));
    }
    let third = 3 - member - candidate;
    (f, b, d, candidate, third)
}

/// task-d121's rule on, with what it rests on.
const DECIDE_NOTHING: coord_consensus::SelectionRules = coord_consensus::SelectionRules {
    leave_out_unheld: true,
    decide_nothing: true,
};

/// The `Behind` shape under task-d121's rule (C5): before the wait passes
/// the campaign waits as task-d120's does, deciding nothing; once it
/// passes, the selection carries D as a nothing re-proposal, finds no
/// gap, and the campaign goes on to bind instead of giving up.
#[test]
fn under_the_rule_a_dependency_no_report_holds_is_decided_as_nothing_once_the_wait_passes() {
    let (mut f, _, d, _, _) = waiting_behind_under(DECIDE_NOTHING, false, false);
    f.end_report_wait();
    let rejections = f.take_rejections();
    assert!(
        !rejections
            .iter()
            .any(|r| matches!(r, FollowerRejection::Behind { .. })),
        "{rejections:?}"
    );
    let decision = f
        .campaign_state()
        .and_then(|c| c.decision())
        .expect("selected")
        .clone();
    assert!(
        decision.nothing.contains(&d) && decision.reproposed.contains(&d),
        "{decision:?}"
    );
    assert_eq!(f.nothing_kept_by_drop(), 0);
    // Control: without the rule the same campaign gives up as `Behind`.
    let (mut f, _, d, _, _) = waiting_behind_under(
        coord_consensus::SelectionRules {
            decide_nothing: false,
            ..DECIDE_NOTHING
        },
        false,
        false,
    );
    f.end_report_wait();
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::Behind { missing: d })
    );
    assert!(f.campaign_state().is_none());
}

/// Condition 5 at the campaign: with C pre-accepted behind X at a fast-set
/// member, the order check drops C behind D, so the rule stays off, the
/// campaign gives up as `Behind` after the wait as it does today, and the
/// selection kept off is counted.
#[test]
fn under_the_rule_a_drop_behind_the_dependency_keeps_the_give_up() {
    let (mut f, _, d, _, _) = waiting_behind_under(DECIDE_NOTHING, true, false);
    f.end_report_wait();
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::Behind { missing: d })
    );
    assert!(f.campaign_state().is_none(), "given up");
    assert!(f.nothing_kept_by_drop() >= 1);
    assert_eq!(f.nothing_decided(), 0);
}

/// Every voter answered: task-d120's wait has nothing left to read, so it
/// has passed, and the rule applies with no timer.
#[test]
fn under_the_rule_every_voter_answered_passes_the_wait_at_once() {
    let (mut f, b, d, _, third) = waiting_behind_under(DECIDE_NOTHING, false, false);
    f.step(peer_event(
        r(third),
        ProtocolMessage::Promise {
            ballot: b,
            synced: ballot(0, 0),
            replica: r(third),
            store: coord_types::ids::StoreInstanceId(r(third).0),
        },
    ));
    let empty = RecoveryReport {
        replica: r(third),
        ballot: b,
        committed_ballot: ballot(0, 0),
        entries: Vec::new(),
    };
    for page in coord_consensus::paginate(
        &empty,
        coord_types::ids::StoreInstanceId(empty.replica.0),
        coord_consensus::MAX_PAGE_ENTRIES,
    ) {
        f.step(peer_event(r(third), ProtocolMessage::ReportPage(page)));
    }
    assert_eq!(f.report_wait(), None);
    let rejections = f.take_rejections();
    assert!(
        !rejections
            .iter()
            .any(|r| matches!(r, FollowerRejection::Behind { .. })),
        "{rejections:?}"
    );
    let campaign = f.campaign_state().expect("campaigning");
    let decision = campaign.decision().expect("selected");
    assert!(decision.nothing.contains(&d), "{decision:?}");
    // Assembled once a majority could be complete, once when the third
    // report completed, and once after the wait passed: within the
    // budget `protocol_sim`'s oracle 5 holds a campaign to, once a
    // majority could be complete and once per supply, a wait's end among
    // them (seeds 22, 37 and 241 of row 10 under the rule went over).
    assert_eq!(campaign.assemblies(), 3);
    assert!(
        campaign.assemblies() <= 2 + campaign.supply_moves(),
        "{} assemblies, {} supplies",
        campaign.assemblies(),
        campaign.supply_moves()
    );
}

/// The payload shape at the campaign: D at ACCEPT with no payload at any
/// reporter fails the selection as `HalfInitialized`, and no report can
/// be set aside. Under the rule the campaign waits task-d120's bound,
/// rather than wait for ever, and then decides D as nothing: its entry
/// carries the marker. Without the rule it keeps waiting.
#[test]
fn under_the_rule_an_acceptance_no_report_holds_a_payload_for_waits_the_bound_and_is_nothing() {
    let (mut f, b, d, _, _) = waiting_behind_under(DECIDE_NOTHING, false, true);
    assert_eq!(f.report_wait(), Some((b, d)));
    f.end_report_wait();
    assert!(f.take_rejections().is_empty());
    let decision = f
        .campaign_state()
        .and_then(|c| c.decision())
        .expect("selected");
    assert_eq!(
        decision.entries[&d].admission,
        Some(coord_consensus::NOTHING_ADMISSION)
    );
    assert!(decision.nothing.is_empty(), "an entry, not a re-proposal");

    // Control: without the rule it waits on, past the bound too.
    let rules = coord_consensus::SelectionRules::default();
    let (mut f, _, _, _, _) = campaign_under(rules, false, Some(Phase::Accept), true);
    f.end_report_wait();
    assert!(f.take_rejections().is_empty());
    assert!(f.campaign_state().is_some_and(|c| c.decision().is_none()));
}

/// The same payload shape with the runtime's report wait switched off
/// (#335 review): the `HalfInitialized` wait passes at once, as a `Behind`
/// wait and a payload wait do, so the campaign decides D as nothing with
/// no timer to end it and no wait counted.
#[test]
fn under_the_rule_with_the_wait_off_an_acceptance_no_report_holds_a_payload_for_is_nothing_at_once()
{
    let (mut f, _, d, _, _) = campaign_under(DECIDE_NOTHING, false, Some(Phase::Accept), false);
    assert_eq!(f.report_wait(), None, "no wait with the runtime's off");
    assert_eq!(f.report_waits(), 0);
    assert!(f.take_rejections().is_empty());
    let decision = f
        .campaign_state()
        .and_then(|c| c.decision())
        .expect("selected with no timer");
    assert_eq!(
        decision.entries[&d].admission,
        Some(coord_consensus::NOTHING_ADMISSION)
    );
}

/// A payload wait ends when the last voter answers (#335 review). D is
/// pre-accepted at the member without its payload, so the selection from
/// the member's report and the candidate's own re-proposes it, and the
/// campaign waits task-d120's bound for a voter that holds it. The third
/// voter's report holds nothing: no voter is left that could, so the wait
/// passes with no timer, and the selection made again under the rule
/// decides D as nothing. The reports are assembled once for the last
/// page: the selection made again takes the ones the count of the
/// voters that answered read (#335 review).
#[test]
fn under_the_rule_a_payload_wait_ends_when_the_last_voter_answers() {
    let (mut f, b, d, _, third) =
        campaign_under(DECIDE_NOTHING, false, Some(Phase::PreAccept), true);
    assert!(f.report_wait().is_some(), "a payload wait");
    assert_eq!(f.report_waits(), 1);
    let assemblies = |f: &Follower| f.campaign_state().expect("a campaign").assemblies();
    let before = assemblies(&f);
    let decision = f
        .campaign_state()
        .and_then(|c| c.decision())
        .expect("a provisional selection");
    assert!(
        decision.reproposed.contains(&d) && decision.nothing.is_empty(),
        "{decision:?}"
    );
    f.step(peer_event(
        r(third),
        ProtocolMessage::Promise {
            ballot: b,
            synced: ballot(0, 0),
            replica: r(third),
            store: coord_types::ids::StoreInstanceId(r(third).0),
        },
    ));
    let empty = RecoveryReport {
        replica: r(third),
        ballot: b,
        committed_ballot: ballot(0, 0),
        entries: Vec::new(),
    };
    for page in coord_consensus::paginate(
        &empty,
        coord_types::ids::StoreInstanceId(empty.replica.0),
        coord_consensus::MAX_PAGE_ENTRIES,
    ) {
        f.step(peer_event(r(third), ProtocolMessage::ReportPage(page)));
    }
    assert_eq!(f.report_wait(), None, "the wait passed with no timer");
    assert_eq!(f.report_waits(), 1);
    assert!(f.take_rejections().is_empty());
    assert_eq!(
        assemblies(&f),
        before + 1,
        "the last page is assembled once"
    );
    let decision = f
        .campaign_state()
        .and_then(|c| c.decision())
        .expect("selected again");
    assert!(
        decision.reproposed.contains(&d) && decision.nothing.contains(&d),
        "{decision:?}"
    );
}

/// A payload wait does not end on a report it never reads (#335
/// review). The third voter's pages arrive from one store, and then its
/// promise names another: the report is complete but never read, as the
/// selection reads none from another store than its promise, so the wait
/// for a voter that holds D goes on. Read from the store its promise
/// names, the same empty report ends the wait: the control.
#[test]
fn under_the_rule_a_payload_wait_does_not_end_on_a_report_from_another_store() {
    for matching in [true, false] {
        let (mut f, b, d, _, third) =
            campaign_under(DECIDE_NOTHING, false, Some(Phase::PreAccept), true);
        assert!(f.report_wait().is_some(), "a payload wait");
        let empty = RecoveryReport {
            replica: r(third),
            ballot: b,
            committed_ballot: ballot(0, 0),
            entries: Vec::new(),
        };
        let promised = coord_types::ids::StoreInstanceId(r(third).0);
        let paged = if matching {
            promised
        } else {
            coord_types::ids::StoreInstanceId(r(3).0)
        };
        assert_eq!(paged == promised, matching);
        for page in coord_consensus::paginate(&empty, paged, coord_consensus::MAX_PAGE_ENTRIES) {
            f.step(peer_event(r(third), ProtocolMessage::ReportPage(page)));
        }
        f.step(peer_event(
            r(third),
            ProtocolMessage::Promise {
                ballot: b,
                synced: ballot(0, 0),
                replica: r(third),
                store: promised,
            },
        ));
        let decision = f
            .campaign_state()
            .and_then(|c| c.decision())
            .expect("a selection");
        assert_eq!(f.report_wait().is_none(), matching, "{decision:?}");
        assert_eq!(decision.nothing.contains(&d), matching, "{decision:?}");
        assert!(f.take_rejections().is_empty());
    }
}

/// A stray end of a payload wait changes nothing (#335 review): with no
/// wait running, `end_report_wait` neither drops the selection nor marks
/// the wait as passed, so a later payload wait still waits its bound.
/// Ended while one runs, it passes it: the control.
#[test]
fn under_the_rule_ending_no_report_wait_changes_nothing() {
    let (mut f, _, d, _, _) = campaign_under(DECIDE_NOTHING, false, Some(Phase::PreAccept), true);
    let campaign = f.campaign_state().expect("a campaign");
    assert!(!campaign.report_wait_passed());
    let moves = campaign.supply_moves();
    assert!(f.report_wait().is_some(), "a payload wait");
    // Control: the wait running, its end passes it.
    f.end_report_wait();
    let campaign = f.campaign_state().expect("a campaign");
    assert!(campaign.report_wait_passed());
    let after = (campaign.decision().cloned(), campaign.supply_moves());
    assert!(after.0.as_ref().is_some_and(|x| x.nothing.contains(&d)));
    assert_ne!(after.1, moves);
    // No wait running: a second end changes nothing.
    f.end_report_wait();
    let campaign = f.campaign_state().expect("a campaign");
    assert_eq!(
        (campaign.decision().cloned(), campaign.supply_moves()),
        after
    );
    // Before any wait, an end changes nothing either.
    let mut c =
        coord_consensus::Campaign::new(f.campaign_state().expect("a campaign").config().clone());
    c.set_rules(DECIDE_NOTHING);
    assert!(!c.end_report_wait());
    assert!(!c.report_wait_passed());
    assert_eq!(c.supply_moves(), 0);
}

/// A payload wait ended by the timer (#335 review): D is pre-accepted at
/// the member without its payload, and the third voter never answers.
/// The selection kept through the wait re-proposes D with no value
/// decided; once the bound passes it is dropped and made again under the
/// rule, which decides D as nothing. The kept selection, before the
/// bound, is the control.
#[test]
fn under_the_rule_a_payload_wait_ended_by_the_timer_decides_the_payload_as_nothing() {
    let (mut f, _, d, _, _) = campaign_under(DECIDE_NOTHING, false, Some(Phase::PreAccept), true);
    assert!(f.report_wait().is_some(), "a payload wait");
    let kept = f
        .campaign_state()
        .and_then(|c| c.decision())
        .expect("the selection kept")
        .clone();
    assert!(
        kept.reproposed.contains(&d) && kept.nothing.is_empty(),
        "{kept:?}"
    );
    f.end_report_wait();
    assert_eq!(f.report_wait(), None);
    assert!(f.take_rejections().is_empty());
    let campaign = f.campaign_state().expect("a campaign");
    assert!(campaign.report_wait_passed());
    let decision = campaign.decision().expect("selected again");
    assert!(
        decision.reproposed.contains(&d) && decision.nothing.contains(&d),
        "{decision:?}"
    );
    assert_eq!(f.report_waits(), 1);
}

/// The `Behind` shape with the runtime's report wait off (#335 review):
/// the wait passes at once, and the campaign decides D as nothing rather
/// than give up. Without the rule the same campaign gives up as `Behind`
/// at once: the control.
#[test]
fn under_the_rule_with_the_wait_off_a_dependency_no_report_holds_is_nothing_at_once() {
    let (mut f, _, d, _, _) = campaign_under(DECIDE_NOTHING, false, None, false);
    assert_eq!(f.report_wait(), None);
    assert_eq!(f.report_waits(), 0);
    let rejections = f.take_rejections();
    assert!(rejections.is_empty(), "{rejections:?}");
    let decision = f
        .campaign_state()
        .and_then(|c| c.decision())
        .expect("selected with no timer");
    assert!(
        decision.reproposed.contains(&d) && decision.nothing.contains(&d),
        "{decision:?}"
    );
    let (mut f, _, d, _, _) = campaign_under(
        coord_consensus::SelectionRules {
            decide_nothing: false,
            ..DECIDE_NOTHING
        },
        false,
        None,
        false,
    );
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::Behind { missing: d })
    );
    assert!(f.campaign_state().is_none());
}

/// Above the forgetting floor the rule decides no new nothing (#335
/// review): a missing row there is no evidence that the candidate never
/// executed a command. The `Behind` shape gives up as `Behind` once the
/// wait passes, as without the rule; at genesis it decides D as nothing:
/// the control.
#[test]
fn under_the_rule_above_the_floor_no_nothing_is_decided() {
    for above in [true, false] {
        let (mut f, _, d, _, _) = waiting_behind_under(DECIDE_NOTHING, false, false);
        f.set_floor_above_genesis(above);
        f.end_report_wait();
        let behind = f
            .take_rejections()
            .contains(&FollowerRejection::Behind { missing: d });
        assert_eq!(behind, above);
        assert_eq!(f.campaign_state().is_none(), above);
        assert_eq!(f.nothing_decided(), 0, "counted once bound");
        if !above {
            let decision = f
                .campaign_state()
                .and_then(|c| c.decision())
                .expect("selected");
            assert!(decision.nothing.contains(&d), "{decision:?}");
        }
    }
}

/// A payload wait asks again for a lost promise (#335 review). D is
/// pre-accepted at the member without its payload, and the third voter,
/// the only one left that could hold it, never got the `NewLeader`. While
/// the campaign waits the bound for D's holders, keeping its selection,
/// the runtime's paced asks reach the third voter, and once it promises
/// the payload asks do too. Once the wait passes and the selection is
/// made again, nothing more is asked: the control.
#[test]
fn under_the_rule_a_payload_wait_asks_again_for_a_lost_promise() {
    let (mut f, b, d, _, third) =
        campaign_under(DECIDE_NOTHING, false, Some(Phase::PreAccept), true);
    assert!(f.report_wait().is_some(), "a payload wait");
    assert!(
        f.campaign_state().and_then(|c| c.decision()).is_some(),
        "the selection kept"
    );
    let asked = sent_to(&f.request_report_pages(), r(third));
    assert!(
        asked
            .iter()
            .any(|m| matches!(m, ProtocolMessage::NewLeader { ballot, .. } if *ballot == b)),
        "{asked:?}"
    );
    f.step(peer_event(
        r(third),
        ProtocolMessage::Promise {
            ballot: b,
            synced: ballot(0, 0),
            replica: r(third),
            store: coord_types::ids::StoreInstanceId(r(third).0),
        },
    ));
    assert!(f.report_wait().is_some(), "still waiting");
    let asked = sent_to(&f.request_payloads(r(3 - third)), r(third));
    assert!(
        asked.iter().any(
            |m| matches!(m, ProtocolMessage::PayloadRequest { commands } if commands.contains(&d))
        ),
        "{asked:?}"
    );
    // Control: past the wait, the selection made again ends the asks.
    f.end_report_wait();
    assert!(f.campaign_state().and_then(|c| c.decision()).is_some());
    assert!(f.request_report_pages().is_empty());
}

/// A payload wait asks again for a promised voter's first page (#335
/// review): the third voter promised, and every page of its report was
/// lost. While the campaign waits the bound for D's holders the paced
/// asks ask it for its first pages; its report, once read, is selected
/// from when the wait passes, and the payload it holds is no nothing.
/// Without the third voter's report the selection made after the wait
/// decides D as nothing: the control.
#[test]
fn under_the_rule_a_payload_wait_asks_again_for_a_promised_voters_first_page() {
    let holding = |phase: Phase| coord_consensus::ReportEntry {
        command: CommandId(Digest32([0x95; 32])),
        phase,
        deps: Vec::new(),
        path: Digest32([1; 32]),
        paths: vec![(vec![0], Digest32([1; 32]))],
        seqnum: 1,
        keys: vec![vec![0]],
        payload_present: true,
        admission: None,
    };
    for read in [true, false] {
        let (mut f, b, d, _, third) =
            campaign_under(DECIDE_NOTHING, false, Some(Phase::PreAccept), true);
        assert_eq!(holding(Phase::PreAccept).command, d);
        f.step(peer_event(
            r(third),
            ProtocolMessage::Promise {
                ballot: b,
                synced: ballot(0, 0),
                replica: r(third),
                store: coord_types::ids::StoreInstanceId(r(third).0),
            },
        ));
        assert!(f.report_wait().is_some(), "a payload wait");
        let asked = sent_to(&f.request_report_pages(), r(third));
        assert!(
            asked.iter().any(|m| matches!(
                m,
                ProtocolMessage::ReportPageRequest { ballot, pages } if *ballot == b && pages.is_empty()
            )),
            "{asked:?}"
        );
        if read {
            let report = RecoveryReport {
                replica: r(third),
                ballot: b,
                committed_ballot: ballot(0, 0),
                entries: vec![holding(Phase::PreAccept)],
            };
            for page in coord_consensus::paginate(
                &report,
                coord_types::ids::StoreInstanceId(report.replica.0),
                coord_consensus::MAX_PAGE_ENTRIES,
            ) {
                f.step(peer_event(r(third), ProtocolMessage::ReportPage(page)));
            }
        } else {
            f.end_report_wait();
        }
        let decision = f
            .campaign_state()
            .and_then(|c| c.decision())
            .expect("selected");
        assert_eq!(!decision.nothing.contains(&d), read, "{decision:?}");
    }
}

/// A third voter whose report is past the page bound answers the
/// campaign whichever of its promise and its pages comes last (#331
/// review). Its promise, then a page naming its report past the bound,
/// end the wait at once, with no timer: the campaign is given up as
/// `Behind` on `d`.
#[test]
fn a_report_past_the_bound_after_its_promise_ends_the_wait() {
    let (mut f, b, d, _, third) = waiting_behind_a_dependency_no_report_holds();
    f.step(peer_event(
        r(third),
        ProtocolMessage::Promise {
            ballot: b,
            synced: ballot(0, 0),
            replica: r(third),
            store: coord_types::ids::StoreInstanceId(r(third).0),
        },
    ));
    assert_eq!(f.report_wait(), Some((b, d)), "its report is still unread");
    // Past the page more the bound allows: two pages past what
    // `MAX_REPORT_ENTRIES` takes.
    let entries = coord_consensus::MAX_REPORT_ENTRIES + 2 * coord_consensus::MAX_PAGE_ENTRIES;
    let report = RecoveryReport {
        replica: r(third),
        ballot: b,
        committed_ballot: ballot(0, 0),
        entries: (0..entries)
            .map(|n| {
                let mut c = [0x30; 32];
                c[..4].copy_from_slice(&u32::try_from(n).unwrap().to_be_bytes());
                accepted_entry(CommandId(Digest32(c)), &[])
            })
            .collect(),
    };
    let pages = coord_consensus::paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        coord_consensus::MAX_PAGE_ENTRIES,
    );
    f.step(peer_event(
        r(third),
        ProtocolMessage::ReportPage(pages[0].clone()),
    ));
    assert_eq!(f.report_wait(), None, "every voter has answered");
    let rejections = f.take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::Page(
            coord_consensus::PageError::PastBound
        )),
        "{rejections:?}"
    );
    assert!(
        rejections.contains(&FollowerRejection::Behind { missing: d }),
        "{rejections:?}"
    );
    assert!(f.campaign_state().is_none(), "the campaign was given up");
    // Its later pages reach no campaign.
    for page in pages.into_iter().skip(1) {
        f.step(peer_event(r(third), ProtocolMessage::ReportPage(page)));
    }
    assert!(f.won().is_none());
}

/// Seed 754's give-up in a test (task-d120): a voter that holds the
/// dependency is up, its report pages reach the candidate, and its
/// promise is lost, so the selection doesn't read its report.
///
/// The member reports `x` at ACCEPT naming `d`; the holder, r0, reports
/// `d` at ACCEPT. The holder's pages arrive and its promise doesn't. The
/// selection from the candidate's own report and the member's names `d`
/// and holds no copy, and the candidate doesn't hold `d` committed. With
/// the wait, the campaign asks r0 for its promise again; r0's promise
/// arrives within the bound, the selection is made again with its report,
/// carries `d`, and the candidate leads. With the wait switched off it
/// gives the campaign up as `Behind` on `d` at the first selection.
fn holder_whose_promise_was_lost(wait: bool) -> (Follower, Ballot, CommandId, CommandId) {
    let mut donor = standalone(0, 32);
    let (d, admit_d) = admission(951, 9);
    step_durably(&mut donor, admit_d);
    let (x, admit_x) = admission(952, 9);
    step_durably(&mut donor, admit_x);
    let entry = |c: CommandId, deps: &[CommandId]| {
        let mut e = accepted_entry(c, deps);
        e.admission = Some(donor.payload(&c).unwrap().admission_digest());
        e
    };
    let (holder, member, candidate) = (0u8, 1u8, 2u8);
    let mut f = standalone(candidate, 32);
    f.set_report_wait(wait);
    let b = ballot(1, candidate);
    let effects = f.campaign(b);
    for e in durable_events(&effects) {
        f.step(e);
    }
    let pages = |replica: u8, entries: Vec<coord_consensus::ReportEntry>| {
        coord_consensus::paginate(
            &RecoveryReport {
                replica: r(replica),
                ballot: b,
                committed_ballot: ballot(0, 0),
                entries,
            },
            coord_types::ids::StoreInstanceId(r(replica).0),
            coord_consensus::MAX_PAGE_ENTRIES,
        )
    };
    let promise = |replica: u8| {
        peer_event(
            r(replica),
            ProtocolMessage::Promise {
                ballot: b,
                synced: ballot(0, 0),
                replica: r(replica),
                store: coord_types::ids::StoreInstanceId(r(replica).0),
            },
        )
    };
    // The holder's pages arrive first; its promise is lost.
    for page in pages(holder, vec![entry(d, &[])]) {
        f.step(peer_event(r(holder), ProtocolMessage::ReportPage(page)));
    }
    f.step(promise(member));
    for page in pages(member, vec![entry(x, &[d])]) {
        f.step(peer_event(r(member), ProtocolMessage::ReportPage(page)));
    }
    if !wait {
        return (f, b, d, x);
    }
    assert_eq!(f.report_wait(), Some((b, d)));
    assert!(f.take_rejections().is_empty());
    // Asked again (task-d82), the holder promises within the bound.
    let asked = f.request_report_pages();
    assert!(
        sent_to(&asked, r(holder))
            .iter()
            .any(|m| matches!(m, ProtocolMessage::NewLeader { ballot, .. } if *ballot == b)),
        "{asked:?}"
    );
    let mut out = f.step(promise(holder));
    assert_eq!(
        f.report_wait(),
        None,
        "selected again with the holder's report"
    );
    // The candidate asks for the payloads it lacks; answered, it binds
    // and leads.
    for c in [d, x] {
        out.extend(f.step(peer_event(
            r(holder),
            ProtocolMessage::PayloadResponse {
                command: c,
                payload: donor.payload(&c).unwrap().clone(),
            },
        )));
    }
    let mut pending = durable_events(&out);
    while let Some(e) = pending.pop() {
        let more = f.step(e);
        pending.extend(durable_events(&more));
    }
    (f, b, d, x)
}

#[test]
fn a_campaign_waits_for_a_holders_report_whose_promise_was_lost_and_leads() {
    let (mut f, b, d, x) = holder_whose_promise_was_lost(true);
    let rejections = f.take_rejections();
    assert!(
        !rejections
            .iter()
            .any(|r| matches!(r, FollowerRejection::Behind { .. })),
        "{rejections:?}"
    );
    let won = f.won().expect("the candidate leads").clone();
    assert_eq!(won.ballot, b);
    assert!(won.entries.contains_key(&d) && won.entries.contains_key(&x));
    assert_eq!(f.report_waits(), 1);
}

#[test]
fn without_the_wait_the_same_campaign_is_given_up_as_behind() {
    let (mut f, _, d, _) = holder_whose_promise_was_lost(false);
    assert_eq!(f.report_wait(), None);
    assert_eq!(f.report_waits(), 0);
    let rejections = f.take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::Behind { missing: d }),
        "{rejections:?}"
    );
    assert!(f.campaign_state().is_none());
    assert!(f.won().is_none());
}

fn standalone(id: u8, capacity: usize) -> Follower {
    let mut f = Follower::new(FollowerConfig {
        identity: identity(id),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity,
    });
    f.step(boot_event(id));
    f
}

fn step_durably(f: &mut Follower, event: Event) {
    let effects = f.step(event);
    for e in durable_events(&effects) {
        f.step(e);
    }
}

/// Seed 147's node 1 in a test (task-d119): r1 refused ballot `b`'s
/// re-proposal of `d` under its promise, then installed `b`'s Sync, whose
/// `x` at ACCEPT names `d`. `x` waits for `d`. With the proposal of `d`
/// and its payload, for the answer.
struct FencedOffReproposal {
    f: Follower,
    b: Ballot,
    d: CommandId,
    x: CommandId,
    proposal: coord_consensus::FastAck,
    payload_d: coord_consensus::PayloadRecordV1,
}

fn fenced_off_reproposal_a_sync_entry_names() -> FencedOffReproposal {
    let b = ballot(1, 2);
    let mut donor = standalone(2, 32);
    let (d, admit_d) = admission(901, 9);
    step_durably(&mut donor, admit_d);
    let (x, admit_x) = admission(902, 9);
    step_durably(&mut donor, admit_x);
    let payload = |c: &CommandId| donor.payload(c).unwrap().clone();
    let mut f = standalone(1, 32);
    let promise = f.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: b,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    // r2's re-proposal of d arrives while r1's promise is in flight.
    let proposal = coord_consensus::FastAck {
        replica: r(2),
        ballot: b,
        command: d,
        deps: vec![],
        paths: Vec::new(),
        path: coord_consensus::empty_path(),
        admission: payload(&d).admission_digest(),
        seqnum: Some(0),
    };
    f.step(peer_event(
        r(2),
        ProtocolMessage::Proposal(proposal.clone()),
    ));
    assert!(
        f.take_rejections()
            .iter()
            .any(|x| matches!(x, FollowerRejection::FencedByPromise { .. }))
    );
    for e in durable_events(&promise) {
        f.step(e);
    }
    // The Sync holds x at ACCEPT naming d, which it re-proposes.
    let mut entry = selected(x, &[d]);
    entry.admission = Some(payload(&x).admission_digest());
    step_durably(
        &mut f,
        peer_event(
            r(2),
            ProtocolMessage::Sync(SyncDecision {
                ballot: b,
                source_ballot: ballot(0, 0),
                entries: BTreeMap::from([(x, entry)]),
                reproposed: BTreeSet::from([d]),
                counted: Default::default(),
                nothing: Default::default(),
            }),
        ),
    );
    step_durably(
        &mut f,
        peer_event(
            r(2),
            ProtocolMessage::PayloadResponse {
                command: x,
                payload: payload(&x),
            },
        ),
    );
    assert_eq!(f.quorum().ballot(), b);
    assert!(
        f.table().phase_of(&x) < Some(Phase::Accept),
        "x waits for d"
    );
    FencedOffReproposal {
        f,
        b,
        d,
        x,
        proposal,
        payload_d: payload(&d),
    }
}

/// A voter that refused a ballot's re-proposal under its promise, and
/// then installed that ballot's Sync, whose entry names the re-proposed
/// command, asks the leader for it on the leader's commit frontier
/// (task-d119, asking again).
///
/// Seed 147's node 1: its promise was in flight when ballot 7's
/// re-proposals of `9157` arrived (`FencedByPromise`), and the Sync's
/// `9d97` names `9157`. Nothing sent the re-proposal again, so the entry
/// waited for ever, and a later campaign whose reports held no other copy
/// gave up on a dependency no report holds. Answered, the voter adopts
/// the command and installs the entry.
#[test]
fn a_voter_asks_for_a_reproposal_its_promise_fenced_off_that_a_sync_entry_names() {
    let FencedOffReproposal {
        mut f,
        b,
        d,
        x,
        proposal,
        payload_d,
    } = fenced_off_reproposal_a_sync_entry_names();

    // The leader's commit frontier: r1 asks it for d, and the leader
    // answers what it is asked.
    let asked = f.step(peer_event(
        r(2),
        ProtocolMessage::Committed {
            ballot: b,
            through: 0,
        },
    ));
    let to_leader = sent_to(&asked, r(2));
    let asked_for_d = to_leader.iter().any(|m| {
        matches!(m, ProtocolMessage::ProposalRequest { ballot, commands }
            if *ballot == b && commands.contains(&d))
    });
    if asked_for_d {
        // Answered with the proposal and its payload: r1 adopts d.
        step_durably(
            &mut f,
            peer_event(r(2), ProtocolMessage::Proposal(proposal)),
        );
        step_durably(
            &mut f,
            peer_event(
                r(2),
                ProtocolMessage::PayloadResponse {
                    command: d,
                    payload: payload_d,
                },
            ),
        );
    }
    // x installs. Unasked, or with the entry not examined again once d
    // is adopted, x waits for d for ever.
    assert!(
        f.table().phase_of(&x) >= Some(Phase::Accept),
        "x at {:?}, d at {:?}: {:?}",
        f.table().phase_of(&x),
        f.table().phase_of(&d),
        f.take_rejections()
    );
    assert!(f.table().phase_of(&d) >= Some(Phase::Accept));
    assert!(
        to_leader.contains(&ProtocolMessage::ProposalRequest {
            ballot: b,
            commands: vec![d],
        }),
        "{to_leader:?}"
    );
}

/// The same voter, once it promised a later ballot, doesn't ask for the
/// re-proposal (#309 review): it would refuse the answer under its
/// promise (`FencedByPromise`), so asking on every frontier of the old
/// leader is traffic with no use. While the promise is in flight, sends
/// of the old ballot still go out, which is seed 147's window, so only
/// the gate keeps the ask in; once the promise is durable, the outbox
/// drops them as well.
#[test]
fn a_voter_that_promised_a_later_ballot_does_not_ask_for_a_reproposal() {
    let FencedOffReproposal { mut f, b, d, x, .. } = fenced_off_reproposal_a_sync_entry_names();
    let asks_for_d = |effects: &[Effect]| {
        sent_to(effects, r(2)).iter().any(|m| {
            matches!(
                m,
                ProtocolMessage::ProposalRequest { commands, .. } if commands.contains(&d)
            )
        })
    };
    // r0's campaign for a later ballot: r1's promise is in flight.
    let promise = f.step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: ballot(2, 0),
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    assert_eq!(
        f.ballots().in_flight().map(|p| p.ballot),
        Some(ballot(2, 0))
    );
    assert_eq!(
        f.ballots().promised(),
        b,
        "the durable promise is still b's"
    );
    assert_eq!(f.quorum().ballot(), b, "it still follows b");
    // r2, not knowing it is deposed, sends b's frontier.
    let asked = f.step(peer_event(
        r(2),
        ProtocolMessage::Committed {
            ballot: b,
            through: 0,
        },
    ));
    assert!(!asks_for_d(&asked), "{:?}", sent_to(&asked, r(2)));
    // And again once the promise is durable.
    for e in durable_events(&promise) {
        f.step(e);
    }
    assert_eq!(f.ballots().promised(), ballot(2, 0));
    let asked = f.step(peer_event(
        r(2),
        ProtocolMessage::Committed {
            ballot: b,
            through: 0,
        },
    ));
    assert!(!asks_for_d(&asked), "{:?}", sent_to(&asked, r(2)));
    assert!(
        f.table().phase_of(&x) < Some(Phase::Accept),
        "x still waits"
    );
}

/// task-d24: a voter whose table is full for new admission installs a
/// Sync whose entries it lacks, and executes them. A placeholder refused
/// under backpressure dropped the entry silently, and its payload was
/// refused the same way, so only catch-up could bring it in.
#[test]
fn a_voter_with_a_full_table_installs_a_syncs_entries_and_executes_them() {
    let capacity = 32;
    let full = capacity - capacity / coord_consensus::RECOVERY_RESERVE_PARTS;
    let b = ballot(1, 2);
    let mut donor = standalone(2, capacity);
    let xs: Vec<CommandId> = (0..3u64)
        .map(|i| {
            let (c, e) = admission(900 + i, 9);
            step_durably(&mut donor, e);
            c
        })
        .collect();
    let mut f = standalone(1, capacity);
    let filled: Vec<CommandId> = (0..full as u64)
        .map(|i| {
            let (c, e) = admission(100 + i, 1);
            step_durably(&mut f, e);
            c
        })
        .collect();
    let (_, over) = admission(999, 1);
    f.step(over);
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::Backpressure),
        "new admission stops short of the reserved share"
    );
    assert_eq!(f.table().len(), full);
    step_durably(
        &mut f,
        peer_event(
            r(2),
            ProtocolMessage::NewLeader {
                ballot: b,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    let entries = xs
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let mut e = selected(*c, if i == 0 { &[] } else { &xs[i - 1..i] });
            e.phase = Phase::Commit;
            e.admission = donor.payload(c).map(|p| p.admission_digest());
            (*c, e)
        })
        .collect();
    step_durably(
        &mut f,
        peer_event(
            r(2),
            // What this voter holds is re-proposed, so none of it is
            // released and the table stays full while the entries come in.
            ProtocolMessage::Sync(SyncDecision {
                ballot: b,
                source_ballot: ballot(0, 0),
                entries,
                reproposed: filled.iter().copied().collect(),
                counted: Default::default(),
                nothing: Default::default(),
            }),
        ),
    );
    for x in &xs {
        step_durably(
            &mut f,
            peer_event(
                r(2),
                ProtocolMessage::PayloadResponse {
                    command: *x,
                    payload: donor.payload(x).unwrap().clone(),
                },
            ),
        );
    }
    let mut executed = Vec::new();
    while let Some(c) = f.next_executable() {
        let position = f.executed_through().checked_next().unwrap();
        let outcome = AppliedOutcome {
            position,
            revision: None,
            result_digest: Digest32(c.0.0),
            response: c.0.0.to_vec(),
        };
        f.applied(c, &outcome).unwrap();
        executed.push(c);
    }
    assert_eq!(executed, xs);
    for c in &filled {
        assert!(f.table().phase_of(c).is_some(), "{c:?} was released");
    }
}

/// task-d24: the records a Sync neither selected nor re-proposed, that
/// this voter's report for the ballot named, are released with the Sync's
/// install batch, payloads included; a selected one and a re-proposed one
/// stay; new work is admitted again. (A record the new leader proposes
/// after its Sync, reaching this voter first, is
/// `a_proposal_refused_ahead_of_the_promise_is_sent_again`.)
#[test]
fn records_decided_nowhere_are_released_by_the_next_sync() {
    let capacity = 32;
    let full = capacity - capacity / coord_consensus::RECOVERY_RESERVE_PARTS;
    let b = ballot(1, 2);
    let mut f = standalone(1, capacity);
    let held: Vec<CommandId> = (0..full as u64)
        .map(|i| {
            let (c, e) = admission(100 + i, 1);
            step_durably(&mut f, e);
            c
        })
        .collect();
    let (_, over) = admission(999, 1);
    f.step(over);
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::Backpressure)
    );
    // The promise, and the report it owes, naming every record held.
    step_durably(
        &mut f,
        peer_event(
            r(2),
            ProtocolMessage::NewLeader {
                ballot: b,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    let (sel, rep) = (held[3], held[7]);
    let mut entry = selected(sel, &[]);
    entry.admission = f.table().record(&sel).and_then(|r| r.payload);
    step_durably(
        &mut f,
        peer_event(
            r(2),
            ProtocolMessage::Sync(SyncDecision {
                ballot: b,
                source_ballot: ballot(0, 0),
                entries: BTreeMap::from([(sel, entry)]),
                reproposed: BTreeSet::from([rep]),
                counted: Default::default(),
                nothing: Default::default(),
            }),
        ),
    );
    assert_eq!(f.ballots().synced(), b);
    for c in &held {
        if *c == sel || *c == rep {
            assert!(f.table().phase_of(c).is_some(), "{c:?} was released");
        } else {
            assert_eq!(f.table().phase_of(c), None, "{c:?} was kept");
            assert!(f.payload(c).is_none(), "{c:?}'s payload was kept");
        }
    }
    assert!(f.ledger().record(&held[0]).is_none());
    let (_, again) = admission(1000, 1);
    step_durably(&mut f, again);
    assert!(
        !f.take_rejections()
            .contains(&FollowerRejection::Backpressure),
        "new work is admitted after the release"
    );
}

/// Step `f`, writing its batches to `storage` and making them durable.
fn step_stored(f: &mut Follower, storage: &mut StorageModel, event: Event) {
    let effects = f.step(event);
    for e in &effects {
        if let Effect::Persist(batch) = e {
            let barrier = batch.barrier;
            storage.submit(batch.clone());
            storage.complete(barrier).unwrap();
            let more = f.step(Event::Storage(StorageEvent::JournalDurable {
                barrier_id: barrier,
                journal_seq: LocalJournalSeq::new(1).unwrap(),
            }));
            for e in &more {
                if let Effect::Persist(b) = e {
                    storage.submit(b.clone());
                    storage.complete(b.barrier).unwrap();
                    f.step(Event::Storage(StorageEvent::JournalDurable {
                        barrier_id: b.barrier,
                        journal_seq: LocalJournalSeq::new(1).unwrap(),
                    }));
                }
            }
        }
    }
}

/// A voter restarted between its report and the Sync still releases
/// what the Sync leaves out (task-d24): the cut is rebuilt from the
/// undecided durable records of a promise not yet synchronized, which
/// after the promise's fence are the ones the report named. Without it
/// the delayed Sync released nothing and the table stayed full.
#[test]
fn a_voter_restarted_before_the_sync_still_releases_what_it_leaves_out() {
    let capacity = 32;
    let full = capacity - capacity / coord_consensus::RECOVERY_RESERVE_PARTS;
    let b = ballot(1, 2);
    let mut storage = StorageModel::default();
    let mut f = standalone(1, capacity);
    let held: Vec<CommandId> = (0..full as u64)
        .map(|i| {
            let (c, e) = admission(100 + i, 1);
            step_stored(&mut f, &mut storage, e);
            c
        })
        .collect();
    step_stored(
        &mut f,
        &mut storage,
        peer_event(
            r(2),
            ProtocolMessage::NewLeader {
                ballot: b,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    assert_eq!(f.ballots().promised(), b);
    // Killed before the Sync arrives, and brought back from its rows.
    storage.crash();
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            genesis: ballot(0, 0),
            quorum: quorum(ballot(0, 0)),
            frontend: FRONTEND,
            capacity,
        },
        promise_row(&storage),
        None,
        dependency_rows(&storage),
        payload_rows(&storage),
        Vec::new(),
        ExecutionPosition::ZERO,
    )
    .restore_execution(ExecutionPosition::ZERO, [])
    .restore_payloads(payload_rows(&storage));
    f.step(boot_event(9));
    assert_eq!(f.ballots().promised(), b);
    let (sel, rep) = (held[3], held[7]);
    let mut entry = selected(sel, &[]);
    entry.admission = f.table().record(&sel).and_then(|r| r.payload);
    step_stored(
        &mut f,
        &mut storage,
        peer_event(
            r(2),
            ProtocolMessage::Sync(SyncDecision {
                ballot: b,
                source_ballot: ballot(0, 0),
                entries: BTreeMap::from([(sel, entry)]),
                reproposed: BTreeSet::from([rep]),
                counted: Default::default(),
                nothing: Default::default(),
            }),
        ),
    );
    assert_eq!(f.ballots().synced(), b);
    for c in &held {
        if *c == sel || *c == rep {
            assert!(f.table().phase_of(c).is_some(), "{c:?} was released");
        } else {
            assert_eq!(f.table().phase_of(c), None, "{c:?} was kept");
        }
    }
    let (_, again) = admission(1000, 1);
    step_stored(&mut f, &mut storage, again);
    assert!(
        !f.take_rejections()
            .contains(&FollowerRejection::Backpressure),
        "new work is admitted after the release"
    );
}

/// A command outside the cluster's own admissions: its identity and the
/// payload a peer would serve for it.
fn outside_command(seq: u64) -> (CommandId, coord_consensus::PayloadRecordV1) {
    outside_command_of(seq, 0)
}

/// [`outside_command`], its value padded with `padding` bytes.
fn outside_command_of(seq: u64, padding: usize) -> (CommandId, coord_consensus::PayloadRecordV1) {
    let mut value = seq.to_be_bytes().to_vec();
    value.resize(value.len() + padding, 0x5a);
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: vec![7],
            value,
            lease: None,
            prev_kv: false,
        }),
    );
    let rk = RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        session_id: SessionId([9; 16]),
        client_instance_id: ClientInstanceId([4; 16]),
        request_sequence: RequestSequence::new(seq).unwrap(),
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

/// Installing a Sync costs time linear in its entries, however its
/// payloads arrive (task-d26). Each payload used to rescan every pending
/// entry, and each round of installation rescanned them again, so a
/// chain whose payloads arrive last-first cost the square of its length.
#[test]
fn a_sync_installs_in_time_linear_in_its_entries() {
    const N: u64 = 200;
    let mut c = Cluster::new(3);
    let new = ballot(1, 2);
    let f = c.nodes[1].follower_mut();
    let promise = f.step(peer_event(
        r(2),
        ProtocolMessage::NewLeader {
            ballot: new,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for event in durable_events(&promise) {
        f.step(event);
    }
    // A chain r1 knows nothing of: each command depends on the one before.
    let chain: Vec<_> = (1..=N).map(outside_command).collect();
    let mut entries = BTreeMap::new();
    for (i, (command, _)) in chain.iter().enumerate() {
        let deps = if i == 0 { vec![] } else { vec![chain[i - 1].0] };
        entries.insert(
            *command,
            coord_consensus::SyncEntry {
                command: *command,
                phase: Phase::Accept,
                deps,
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: i as u64,
                admission: None,
            },
        );
    }
    let decision = SyncDecision {
        ballot: new,
        source_ballot: ballot(0, 0),
        entries,
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let bound = f.step(peer_event(r(2), ProtocolMessage::Sync(decision)));
    for event in durable_events(&bound) {
        f.step(event);
    }
    // The payloads arrive last first: none installs until the first comes.
    for (command, payload) in chain.iter().rev() {
        let effects = f.step(peer_event(
            r(2),
            ProtocolMessage::PayloadResponse {
                command: *command,
                payload: payload.clone(),
            },
        ));
        for event in durable_events(&effects) {
            f.step(event);
        }
    }
    for (command, _) in &chain {
        assert!(
            f.table().phase_of(command) >= Some(Phase::Accept),
            "{command:?} was not installed"
        );
    }
    let examined = f.sync_examinations();
    assert!(
        examined <= 4 * N,
        "installing {N} entries examined an entry {examined} times"
    );
}

/// A candidate assembles the reports it holds only once a majority of
/// them could be complete (task-d26). It is asked on every page that
/// arrives, and assembling copies every entry of every complete report,
/// so at five voters each page of a third report copied the second whole.
#[test]
fn a_campaign_assembles_its_reports_once_a_majority_is_held() {
    let config =
        BallotConfiguration::c2_default(epoch(), ballot(1, 0), (0..5).map(r).collect()).unwrap();
    let report = |replica, from: u8| RecoveryReport {
        replica,
        ballot: config.ballot(),
        committed_ballot: ballot(0, 0),
        entries: (from..from + 40)
            .map(|c| accepted_entry(CommandId(Digest32([c; 32])), &[]))
            .collect(),
    };
    let mut c = coord_consensus::Campaign::new(config.clone());
    c.own_report(report(r(0), 0x10));
    c.promise(r(1), coord_types::ids::StoreInstanceId(r(1).0));
    c.promise(r(2), coord_types::ids::StoreInstanceId(r(2).0));
    let mut pages: Vec<_> = coord_consensus::paginate(
        &report(r(1), 0x40),
        coord_types::ids::StoreInstanceId((report(r(1), 0x40)).replica.0),
        2,
    );
    pages.extend(coord_consensus::paginate(
        &report(r(2), 0x80),
        coord_types::ids::StoreInstanceId((report(r(2), 0x80)).replica.0),
        2,
    ));
    let total = pages.len();
    let mut selected = None;
    for (i, page) in pages.into_iter().enumerate() {
        c.page(page).unwrap();
        if c.try_select(usize::MAX, |_, _| true).unwrap().is_some() {
            selected = Some(i);
        }
    }
    assert_eq!(
        selected,
        Some(total - 1),
        "selected once the last page came"
    );
    assert_eq!(
        c.assemblies(),
        1,
        "the reports were assembled on pages that could not complete a majority"
    );
}

/// A voter's retry-key bindings are bounded by what it still keeps of its
/// commands, not by every key ever submitted, and a restart does not
/// bring the others back (task-d26). A retry of a forgotten command is
/// still refused, from the table's executed answer.
#[test]
fn bindings_are_bounded_by_the_commands_kept_not_by_history() {
    let mut cluster = Cluster::new(17);
    let mut first = None;
    for n in 0..400u64 {
        let c = cluster.admit(n + 1, (n % 200) as u8);
        first.get_or_insert(c);
        cluster.settle();
    }
    // Live, retired within the window, and those the ledger holds until
    // its next sweep.
    let bound = 32 * 6;
    let leader = match cluster.nodes[0].role.as_ref().unwrap() {
        Role::Leader(l) => l.bindings_held(),
        Role::Follower(_) => panic!("r0 leads"),
    };
    assert!(leader <= bound, "the leader held {leader} bindings");
    for i in 1..3 {
        let held = cluster.nodes[i].follower().bindings_held();
        assert!(held <= bound, "r{i} held {held} bindings");
    }
    cluster.crash(1);
    cluster.revive(1, quorum(ballot(0, 0)));
    let held = cluster.nodes[1].follower().bindings_held();
    assert!(held <= bound, "r1 held {held} bindings after a restart");
    // The first command, retried, is not proposed again.
    let executed = cluster.nodes[0].executed.len();
    cluster.admit(1, 0);
    cluster.settle();
    assert_eq!(cluster.nodes[0].executed.len(), executed);
    assert_eq!(cluster.nodes[0].executed[0], first.unwrap());
}

/// task-d111 item 4 (d): a voter forgets its history in execution order,
/// a few entries per execution, so the ledger stays near what the table
/// keeps and the backstop sweep never comes due. Before, the ledger grew
/// to four times the capacity and every voter then swept all of it in one
/// execution, every ~2,400 commands at the run's capacity.
///
/// Every other map the sweep walks stays as small too, map by map, not
/// the ledger alone: an entry the queue never drops would grow without
/// a sweep to drop it (#221 review).
#[test]
fn history_is_forgotten_in_order_and_the_sweep_never_comes_due() {
    let mut cluster = Cluster::new(19);
    let mut most = [0usize; 3];
    let mut most_map = [coord_consensus::HistoryMaps::default(); 3];
    for n in 0..1_000u64 {
        cluster.admit(n + 1, (n % 200) as u8);
        cluster.settle();
        for i in 0..3 {
            let (ledger, maps) = match cluster.nodes[i].role.as_ref().unwrap() {
                Role::Leader(l) => (l.ledger(), l.history_maps()),
                Role::Follower(f) => (f.ledger(), f.history_maps()),
            };
            most[i] = most[i].max(ledger.len());
            let m = &mut most_map[i];
            m.payloads = m.payloads.max(maps.payloads);
            m.served_payloads = m.served_payloads.max(maps.served_payloads);
            m.votes = m.votes.max(maps.votes);
            m.adopted = m.adopted.max(maps.adopted);
            m.bindings = m.bindings.max(maps.bindings);
            m.bare_bindings = m.bare_bindings.max(maps.bare_bindings);
            m.answer_on_release = m.answer_on_release.max(maps.answer_on_release);
            m.held_waiters = m.held_waiters.max(maps.held_waiters);
            m.proposals = m.proposals.max(maps.proposals);
        }
    }
    // The sweep's threshold: four times the voters' capacity of 32.
    let threshold = 32 * 4;
    for (i, most) in most.iter().enumerate() {
        assert!(
            *most < threshold,
            "r{i}'s ledger reached {most} of a {threshold} threshold"
        );
        assert!(
            most_map[i].largest() < threshold,
            "r{i}'s history maps reached {:?}",
            most_map[i]
        );
        let ledger = match cluster.nodes[i].role.as_ref().unwrap() {
            Role::Leader(l) => l.ledger(),
            Role::Follower(f) => f.ledger(),
        };
        assert_eq!(ledger.sweeps(), 0, "r{i} swept its history");
        assert_eq!(ledger.forgets_skipped(), 0, "r{i} skipped forgetting");
    }
    assert_eq!(cluster.nodes[0].executed.len(), 1_000);
}

/// task-d33 (protocol_sim row 5, three voters, seed 3): a command a
/// candidate takes in after it cut its own report -- the payload of a
/// proposal it held arrives while it campaigns -- is in no selection of
/// that campaign, and every retry finds it initialized and is answered as
/// a duplicate. The leader the candidate becomes proposes it.
#[test]
fn a_command_a_candidate_took_in_after_its_report_is_proposed_when_it_leads() {
    let mut cluster = Cluster::new(61);
    let a = cluster.admit(1, 1);
    cluster.settle();
    // x reaches the leader alone; r1 holds its proposal without the
    // payload, and r2 hears nothing of it.
    cluster.no_fetch = vec![1];
    cluster.cut = vec![(0, 2)];
    let x = cluster.admit_at(2, 1, &[0]);
    cluster.settle();
    assert_eq!(cluster.nodes[1].follower().table().phase_of(&x), None);
    let payload = payload_rows(&cluster.nodes[0].storage)
        .into_iter()
        .find(|(c, _)| *c == x)
        .map(|(_, p)| p)
        .expect("r0 holds x's payload");
    cluster.crash(0);
    cluster.cut.clear();
    cluster.no_fetch.clear();

    // r1 campaigns, cutting its report, and then x's payload arrives.
    cluster.campaign(1, ballot(1, 1));
    let effects = cluster.nodes[1].step(peer_event(
        r(0),
        ProtocolMessage::PayloadResponse {
            command: x,
            payload,
        },
    ));
    cluster.handle(1, effects);
    assert_eq!(
        cluster.nodes[1].follower().table().phase_of(&x),
        Some(Phase::PreAccept)
    );
    cluster.settle_resending(2);
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    // A retry, as the collector presents it again.
    cluster.admit_at(2, 1, &[1, 2]);
    cluster.settle_resending(2);
    for i in [1usize, 2] {
        assert_eq!(
            cluster.nodes[i].executed,
            vec![a, x],
            "node {i} did not execute what the candidate took in"
        );
    }
}

/// task-d33 (protocol_sim row 14, three voters, seeds 3 and 5): a
/// follower that took one presentation of an identity first adopts the
/// leader's proposal of another under the same identity. First
/// presentation wins at the leader; refused here as an identity conflict,
/// the payload never arrived and nothing after the proposal executed.
#[test]
fn a_follower_takes_the_leaders_presentation_of_an_identity_it_bound_otherwise() {
    let mut cluster = Cluster::new(67);
    let a = cluster.admit(1, 1);
    cluster.settle();
    // One retry key, two requests: r2 takes the first, the leader the
    // second.
    let mine = cluster.admit_at(5, 2, &[2]);
    let theirs = cluster.admit_at(5, 3, &[0]);
    assert_ne!(mine, theirs);
    cluster.settle_resending(3);
    let next = cluster.admit(6, 1);
    cluster.settle_resending(3);
    for i in 0..3 {
        assert_eq!(cluster.nodes[i].executed, vec![a, theirs, next], "node {i}");
    }
}

/// The binding the leader's presentation took over survives a restart
/// (task-d33). Both payload rows stay under the one retry key, and a
/// restart used to bind the key to whichever command sorted last: when
/// that was the displaced one, exact retries of the leader's command
/// were refused as another command's.
#[test]
fn a_binding_taken_over_for_the_leaders_presentation_survives_a_restart() {
    let mut cluster = Cluster::new(67);
    cluster.admit(1, 1);
    cluster.settle();
    cluster.no_execute = vec![2];
    let mine = cluster.admit_at(5, 2, &[2]);
    let theirs = cluster.admit_at(5, 3, &[0]);
    cluster.settle_resending(3);
    assert!(
        mine > theirs,
        "the displaced presentation sorts last, as a restart used to bind"
    );
    assert!(
        cluster.nodes[2]
            .follower()
            .table()
            .phase_of(&theirs)
            .is_some_and(|p| p >= Phase::Commit),
        "r2 took the leader's presentation over"
    );
    cluster.crash(2);
    cluster.revive(2, quorum(ballot(0, 0)));
    cluster.frontend.clear();
    cluster.admit_at(5, 3, &[2]);
    cluster.settle();
    let refused: Vec<_> = cluster
        .frontend
        .iter()
        .filter(|(from, m)| {
            *from == r(2)
                && matches!(
                    m,
                    ProtocolMessage::Refused {
                        refusal: coord_consensus::SubmissionRefusal::OtherCommand { .. },
                        ..
                    }
                )
        })
        .collect();
    assert!(
        refused.is_empty(),
        "an exact retry of the leader's command was refused as another's: {refused:?}"
    );
}

/// task-d33 (#131, protocol_sim row 14, three voters, seed 0): a voter
/// that executed a command and retired it inside the window, its retry
/// key left unbound, refuses a re-offer of it as history. The key was
/// unbound because the restart found two executed presentations under it
/// (the second executed as the identity refusal), and with no binding and
/// no record the command was initialized again as new work, and decided a
/// second time with other dependencies.
#[test]
fn an_executed_command_retired_with_its_key_unbound_is_not_taken_again() {
    let mut cluster = Cluster::with_capacity(71, 8);
    cluster.admit(1, 1);
    cluster.settle();
    // r2 takes one presentation under retry key 5, the leader another.
    let mine = cluster.admit_at(5, 2, &[2]);
    let theirs = cluster.admit_at(5, 3, &[0]);
    cluster.settle_resending(3);
    // The leader dies; r2 leads and re-proposes its own presentation.
    cluster.crash(0);
    let b1 = ballot(1, 2);
    cluster.campaign(2, b1);
    cluster.settle_resending(4);
    for c in [mine, theirs] {
        assert!(cluster.nodes[1].executed.contains(&c), "r1 executed both");
    }
    // r1 restarts into a tie under the key, and executes more work.
    cluster.crash(1);
    cluster.revive(1, quorum(b1));
    cluster.settle_resending(2);
    for n in 0..6u8 {
        cluster.admit_at(20 + u64::from(n), 40 + n, &[1, 2]);
        cluster.settle_resending(2);
    }
    let table = cluster.nodes[1].follower().table();
    assert!(table.record(&theirs).is_none(), "r1 retired it");
    assert!(!table.forgotten(&theirs), "inside the window");
    cluster.frontend.clear();
    cluster.admit_at(5, 3, &[1]);
    assert!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&theirs)
            .is_none(),
        "r1 took an executed command again as new work"
    );
    assert!(
        cluster.frontend.iter().any(|(from, m)| *from == r(1)
            && matches!(
                m,
                ProtocolMessage::Refused {
                    command,
                    refusal: coord_consensus::SubmissionRefusal::Forgotten,
                    ..
                } if *command == theirs
            )),
        "{:?}",
        cluster.frontend
    );
    // The same as the leader it becomes: the simulator found it there.
    cluster.campaign(1, ballot(2, 1));
    cluster.settle_resending(3);
    let Some(Role::Leader(l)) = cluster.nodes[1].role.as_ref() else {
        panic!("r1 did not lead");
    };
    assert!(l.table().record(&theirs).is_none());
    cluster.frontend.clear();
    cluster.admit_at(5, 3, &[1]);
    let Some(Role::Leader(l)) = cluster.nodes[1].role.as_ref() else {
        panic!("r1 did not lead");
    };
    assert!(
        l.table().record(&theirs).is_none(),
        "the leader proposed an executed command again"
    );
    // Its own rejection, so a trace tells the refusal from an evidence
    // repair (review).
    let Some(Role::Leader(l)) = cluster.nodes[1].role.as_mut() else {
        panic!("r1 did not lead");
    };
    let rejections = l.take_rejections();
    assert!(
        rejections.contains(&coord_consensus::Rejection::Forgotten(theirs)),
        "{rejections:?}"
    );
    assert!(
        !rejections.contains(&coord_consensus::Rejection::Duplicate(theirs)),
        "{rejections:?}"
    );
}

/// task-d33 (protocol_sim row 4, five voters, seed 6): a Sync that
/// releases a command whose row is still being written deletes that row
/// too. The deletion used to follow only a durable row: the installation
/// of an earlier Sync's entry, written after the release was decided,
/// became durable beside the marker, and every later report named an
/// acceptance the Sync had released, as a dependency no selection could
/// satisfy.
#[test]
fn a_released_command_whose_row_was_in_flight_is_not_reported() {
    let mut cluster = Cluster::new(73);
    let a = cluster.admit(1, 1);
    cluster.settle();
    // x reaches r0 alone.
    cluster.cut = vec![(0, 1), (0, 2)];
    let x = cluster.admit_at(2, 1, &[0]);
    cluster.settle();
    cluster.cut.clear();
    let payload = payload_rows(&cluster.nodes[0].storage)
        .into_iter()
        .find(|(c, _)| *c == x)
        .map(|(_, p)| p)
        .expect("r0 holds x's payload");
    let step = |cluster: &mut Cluster, from: u8, message: ProtocolMessage| {
        cluster.nodes[1].step(peer_event(r(from), message))
    };

    // r1 synchronizes ballot 1, whose selection holds x at ACCEPT; x's
    // payload has not reached it.
    let b1 = ballot(1, 0);
    let effects = step(
        &mut cluster,
        0,
        ProtocolMessage::NewLeader {
            ballot: b1,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    );
    cluster.handle(1, effects);
    let entry = coord_consensus::SyncEntry {
        command: x,
        phase: Phase::Accept,
        deps: vec![a],
        path: Digest32([7; 32]),
        paths: Vec::new(),
        seqnum: 0,
        admission: None,
    };
    let effects = step(
        &mut cluster,
        0,
        ProtocolMessage::Sync(SyncDecision {
            ballot: b1,
            source_ballot: ballot(0, 0),
            entries: [(x, entry)].into_iter().collect(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        }),
    );
    cluster.handle(1, effects);
    assert_eq!(cluster.nodes[1].follower().quorum().ballot(), b1);

    // It reports x for ballot 2, whose selection leaves x out.
    let b2 = ballot(2, 2);
    let effects = step(
        &mut cluster,
        2,
        ProtocolMessage::NewLeader {
            ballot: b2,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    );
    cluster.handle(1, effects);
    assert!(
        cluster.nodes[1]
            .follower()
            .report(b2)
            .entries
            .iter()
            .any(|e| e.command == x)
    );
    // x's payload arrives and ballot 1's entry installs; before its rows
    // are durable, ballot 2's Sync releases x.
    let installed = step(
        &mut cluster,
        0,
        ProtocolMessage::PayloadResponse {
            command: x,
            payload,
        },
    );
    assert_eq!(
        cluster.nodes[1].follower().table().phase_of(&x),
        Some(Phase::Accept)
    );
    let marker = step(
        &mut cluster,
        2,
        ProtocolMessage::Sync(SyncDecision {
            ballot: b2,
            source_ballot: ballot(0, 0),
            entries: BTreeMap::new(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        }),
    );
    cluster.handle(1, installed);
    cluster.handle(1, marker);
    assert_eq!(cluster.nodes[1].follower().quorum().ballot(), b2);

    let report = cluster.nodes[1].follower().report(ballot(3, 1));
    assert!(
        !report
            .entries
            .iter()
            .any(|e| e.command == x && e.phase >= Phase::Accept),
        "a released acceptance is reported: {:?}",
        report.entries.iter().find(|e| e.command == x)
    );
    assert!(
        !dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, record)| *c == x && record.phase >= Phase::Accept),
        "a released acceptance is durable"
    );
}

/// task-d33: a voter the campaign missed -- cut off while it ran -- is
/// asked to promise the new ballot by the leader's re-send, is answered
/// with the Sync, and follows. Nothing else ever told it of the ballot:
/// the leader's proposals are foreign to it, and a quiet domain sends it
/// nothing at all.
#[test]
fn a_voter_the_campaign_missed_is_prepared_by_the_leader_and_follows() {
    let mut cluster = Cluster::new(83);
    let a = cluster.admit(1, 1);
    cluster.settle();
    cluster.cut = vec![(0, 2), (2, 0), (1, 2), (2, 1)];
    let b1 = ballot(1, 1);
    cluster.campaign(1, b1);
    cluster.settle();
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    cluster.cut.clear();
    let y = cluster.admit(2, 1);
    cluster.settle_resending(4);
    assert_eq!(cluster.nodes[2].follower().ballots().synced(), b1);
    assert_eq!(cluster.nodes[2].executed, vec![a, y]);
}

/// A follower says how far it executed beside its promise, and its leader answers the two
/// with one Sync. A frame voter's report is its promise, and has the log with it.
#[test]
fn a_late_answer_in_two_messages_gets_one_sync() {
    let mut cluster = Cluster::new(83);
    cluster.admit(1, 1);
    cluster.settle();
    cluster.cut = vec![(0, 2), (2, 0), (1, 2), (2, 1)];
    let b1 = ballot(1, 1);
    cluster.campaign(1, b1);
    cluster.settle();
    let Some(Role::Leader(leader)) = &mut cluster.nodes[1].role else {
        panic!("it leads");
    };
    let start = coord_consensus::frames::wire::Place {
        position: ExecutionPosition::ZERO,
        digest: Digest32([0; 32]),
    };
    let of_a_log = LogReport {
        start,
        accepted: start,
        tail: Vec::new(),
    };
    for (log, syncs) in [(None, 0), (Some(of_a_log), 1)] {
        let report = FrameMessage::Report {
            ballot: b1,
            replica: r(2),
            store: identity(2).store,
            label: ballot(0, 0),
            executed: ExecutionPosition::ZERO,
            heard: ExecutionPosition::ZERO,
            log,
        };
        let said = leader.step(peer_event(r(2), ProtocolMessage::FrameLog(report)));
        let sent = sent_to(&said, r(2)).into_iter();
        let sent = sent.filter(|m| matches!(m, ProtocolMessage::Sync(_)));
        assert_eq!(sent.count(), syncs);
    }
}

/// task-d33: a voter the campaign missed, whose Sync from the leader was
/// lost, is asked again and sent the Sync again. The leader used to count
/// it as following once it promised: nothing asked it again, and it held
/// every proposal of the ballot, promised and never synchronized.
#[test]
fn a_late_voter_whose_sync_was_lost_is_sent_it_again() {
    let mut cluster = Cluster::new(83);
    let a = cluster.admit(1, 1);
    cluster.settle();
    cluster.cut = vec![(0, 2), (2, 0), (1, 2), (2, 1)];
    let b1 = ballot(1, 1);
    cluster.campaign(1, b1);
    cluster.settle();
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    cluster.cut.clear();
    cluster.drop_sync = vec![(1, 2)];
    cluster.settle_resending(2);
    let ballots = cluster.nodes[2].follower().ballots();
    assert_eq!(ballots.promised(), b1, "r2 promised the late ask");
    assert_ne!(ballots.synced(), b1, "and its Sync was lost");
    cluster.drop_sync.clear();
    let y = cluster.admit(2, 1);
    cluster.settle_resending(4);
    assert_eq!(cluster.nodes[2].follower().ballots().synced(), b1);
    assert_eq!(cluster.nodes[2].executed, vec![a, y]);
}

/// task-d33: a voter that promised during the campaign, whose Sync was
/// lost, is asked again and sent the Sync again. The leader used to seed
/// its followers with every voter the campaign heard from: nothing asked
/// this one again, and it held every proposal of the ballot, promised and
/// never synchronized, until the next election. A voter that installed
/// the Sync and has nothing to vote on yet ignores the ask, refusing
/// nothing.
#[test]
fn a_campaign_time_voter_whose_sync_was_lost_is_sent_it_again() {
    let mut cluster = Cluster::new(83);
    let a = cluster.admit(1, 1);
    cluster.settle();
    cluster.drop_sync = vec![(1, 2)];
    let b1 = ballot(1, 1);
    cluster.campaign(1, b1);
    cluster.settle();
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    let ballots = cluster.nodes[2].follower().ballots();
    assert_eq!(ballots.promised(), b1, "r2 promised during the campaign");
    assert_ne!(ballots.synced(), b1, "and its Sync was lost");
    assert_eq!(cluster.nodes[0].follower().ballots().synced(), b1);
    cluster.drop_sync.clear();
    cluster.settle_resending(2);
    assert_eq!(cluster.nodes[2].follower().ballots().synced(), b1);
    for i in [0, 2] {
        let refused = cluster.nodes[i].follower_mut().take_rejections();
        assert!(
            !refused
                .iter()
                .any(|e| matches!(e, FollowerRejection::Promise(_))),
            "r{i} refused the leader's ask: {refused:?}"
        );
    }
    let y = cluster.admit(2, 1);
    cluster.settle_resending(4);
    assert_eq!(cluster.nodes[2].executed, vec![a, y]);
}

/// task-d33: a voter's own campaign for a ballot it no longer holds is
/// dropped when it promises another voter's higher one. Kept, it stood
/// in for a campaign in progress, and a voter holding one takes no
/// catch-up page.
#[test]
fn a_campaign_superseded_by_a_promise_is_dropped() {
    let mut cluster = Cluster::new(89);
    cluster.admit(1, 1);
    cluster.settle();
    cluster.cut = vec![(2, 0), (2, 1)];
    cluster.campaign(2, ballot(1, 2));
    assert!(cluster.nodes[2].follower().campaign_state().is_some());
    let effects = cluster.nodes[2].step(peer_event(
        r(1),
        ProtocolMessage::NewLeader {
            ballot: ballot(2, 1),
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(2, effects);
    assert_eq!(
        cluster.nodes[2].follower().ballots().promised(),
        ballot(2, 1)
    );
    assert!(cluster.nodes[2].follower().campaign_state().is_none());
}

/// task-d33: a voter that promises a leader which executed past it knows
/// there is history to fetch, whether or not it holds any of it. It used
/// to hold nothing, ask for nothing, and stay behind once the domain went
/// quiet.
#[test]
fn a_promise_to_a_leader_ahead_leaves_history_to_fetch() {
    let mut cluster = Cluster::new(97);
    cluster.admit(1, 1);
    cluster.settle();
    assert!(!cluster.nodes[2].follower().holds_unexecuted());
    let effects = cluster.nodes[2].step(peer_event(
        r(1),
        ProtocolMessage::NewLeader {
            ballot: ballot(1, 1),
            executed: ExecutionPosition::new(5).unwrap(),
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(2, effects);
    assert_eq!(
        cluster.nodes[2].follower().ballots().promised(),
        ballot(1, 1)
    );
    assert!(cluster.nodes[2].follower().holds_unexecuted());
}

/// task-d33: a waiting campaign assembles its reports again only when
/// something it selects from moved -- another report completed, or a
/// payload or an execution arrived. It is asked on every page, promise
/// and payload, and assembled every time, the same reports gave the same
/// wait at a cost that grew with them.
#[test]
fn a_waiting_campaign_assembles_again_only_when_something_moved() {
    let config = quorum(ballot(4, 1));
    let x = CommandId(Digest32([0x79; 32]));
    let d = CommandId(Digest32([0x7a; 32]));
    let report = |replica, entries| RecoveryReport {
        replica,
        ballot: config.ballot(),
        committed_ballot: ballot(3, 0),
        entries,
    };
    let mut c = coord_consensus::Campaign::new(config.clone());
    c.own_report(report(r(1), vec![]));
    let behind = report(
        r(2),
        vec![coord_consensus::ReportEntry {
            command: x,
            phase: Phase::Accept,
            deps: vec![d],
            path: coord_consensus::empty_path(),
            paths: Vec::new(),
            seqnum: 1,
            keys: Vec::new(),
            payload_present: false,
            admission: None,
        }],
    );
    c.promise(r(2), coord_types::ids::StoreInstanceId(r(2).0));
    for page in coord_consensus::paginate(
        &behind,
        coord_types::ids::StoreInstanceId(behind.replica.0),
        64,
    ) {
        c.page(page).unwrap();
    }
    for _ in 0..5 {
        assert_eq!(c.try_select(usize::MAX, |_, _| false), Ok(None));
    }
    assert_eq!(c.assemblies(), 1, "nothing moved, nothing assembled");
    c.supply_moved();
    assert_eq!(c.try_select(usize::MAX, |_, _| false), Ok(None));
    assert_eq!(c.assemblies(), 2);
    assert_eq!(c.supply_moves(), 1);
}

/// task-d33: a candidate whose table is full takes in the payloads its
/// own selection is waiting on. Refused for backpressure, the campaign
/// waited on them for ever, and a domain whose voters all held full
/// tables elected no one.
#[test]
fn a_candidate_with_a_full_table_takes_its_selections_payloads() {
    let capacity = 4;
    let mut cluster = Cluster::with_capacity(101, capacity);
    let a = cluster.admit(1, 1);
    cluster.settle();
    // x is decided by r0 and r2 while r1 hears nothing of it...
    cluster.cut = vec![(0, 1), (2, 1)];
    let x = cluster.admit_at(2, 1, &[0, 2]);
    cluster.settle();
    cluster.cut.clear();
    assert_eq!(cluster.nodes[2].executed, vec![a, x]);
    // ... and r1's table fills with work only it holds.
    for seq in 0..capacity as u64 {
        cluster.cut = vec![(1, 0), (1, 2)];
        cluster.admit_at(10 + seq, 2, &[1]);
    }
    cluster.cut.clear();
    assert!(cluster.nodes[1].follower().table().len() >= capacity);
    cluster.crash(0);
    cluster.campaign(1, ballot(1, 1));
    cluster.settle_resending(3);
    assert!(
        matches!(cluster.nodes[1].role, Some(Role::Leader(_))),
        "the candidate never bound its selection"
    );
    assert_eq!(&cluster.nodes[1].executed[..2], &[a, x]);
}

/// task-d20 review: nothing installs while a newer Sync's marker is still
/// becoming durable.
///
/// b1's Sync left z pending, its payload not here yet. b2's Sync leaves z
/// out, and its marker's demotions were computed when it was issued. z's
/// payload arrived before the marker was durable and installed z at
/// ACCEPT from b1's entry, journaled after the marker and never demoted:
/// the next report named it at ACCEPT at b2, which the acceptance guard
/// keeps as decided.
#[test]
fn a_payload_arriving_while_a_sync_marker_is_in_flight_installs_nothing() {
    let (b1, b2) = (ballot(1, 2), ballot(2, 0));
    let (mut f, x) = follower_with_x_promised(b1);
    let (z, admit_z) = admission(2, 2);
    let older = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[])), (z, selected(z, &[x]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    drive_durable(&mut f, peer_event(r(2), ProtocolMessage::Sync(older)));
    assert_eq!(f.ballots().synced(), b1);
    drive_durable(
        &mut f,
        peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot: b2,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    let newer = SyncDecision {
        ballot: b2,
        source_ballot: b1,
        entries: BTreeMap::from([(x, selected(x, &[]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let marker = f.step(peer_event(r(0), ProtocolMessage::Sync(newer)));
    // z's payload arrives from a peer while the marker is in flight.
    let installs = f.step(peer_event(
        r(0),
        ProtocolMessage::PayloadResponse {
            command: z,
            payload: payload_record(admit_z),
        },
    ));
    for e in durable_events(&marker) {
        let more = f.step(e);
        for e in durable_events(&more) {
            f.step(e);
        }
    }
    for e in durable_events(&installs) {
        let more = f.step(e);
        for e in durable_events(&more) {
            f.step(e);
        }
    }
    assert_eq!(f.ballots().synced(), b2);
    let report = f.report(ballot(3, 0));
    let entry = report.entries.iter().find(|e| e.command == z);
    assert!(
        entry.is_none_or(|e| e.phase < Phase::Accept),
        "b1's entry installed at b2: {entry:?}"
    );
}

/// `f`, r1, campaigns for `b` under task-d121's rule, its promise durable, and
/// has r2's promise and report: `entries`, synchronized to `synced`. What the
/// last page led to is returned, not made durable.
fn campaign_with_report(
    f: &mut Follower,
    synced: Ballot,
    b: Ballot,
    entries: Vec<coord_consensus::ReportEntry>,
) -> Vec<Effect> {
    f.set_selection_rules(DECIDE_NOTHING);
    let effects = f.campaign(b);
    for e in durable_events(&effects) {
        f.step(e);
    }
    answer_campaign(f, 2, synced, b, entries)
}

/// `voter`'s promise and report of `campaign_with_report`.
fn answer_campaign(
    f: &mut Follower,
    voter: u8,
    synced: Ballot,
    ballot: Ballot,
    entries: Vec<coord_consensus::ReportEntry>,
) -> Vec<Effect> {
    let replica = r(voter);
    let store = coord_types::ids::StoreInstanceId(replica.0);
    let promise = ProtocolMessage::Promise {
        ballot,
        synced,
        replica,
        store,
    };
    f.step(peer_event(replica, promise));
    let report = RecoveryReport {
        replica,
        ballot,
        committed_ballot: synced,
        entries,
    };
    let mut effects = Vec::new();
    for page in coord_consensus::paginate(&report, store, coord_consensus::MAX_PAGE_ENTRIES) {
        effects.extend(f.step(peer_event(replica, ProtocolMessage::ReportPage(page))));
    }
    effects
}

/// task-d121 (review of #487): an entry of an older Sync isn't installed over
/// what a candidate's own selection has of its command.
///
/// b1's Sync left D as nothing, after z, whose payload isn't here yet. The
/// candidate holds D with its payload, and its selection carries D with those
/// facts, from a voter of b2. z's payload arrived once the selection was
/// bound: D's nothing was installed over D, and the payload it had bound by
/// was gone as it took the lead. It never proposed D. Once the campaign is
/// lost, the entry installs.
#[test]
fn a_payload_arriving_while_a_bound_selection_is_in_flight_installs_no_older_nothing() {
    for lost in [false, true] {
        a_payload_arrives_for_an_older_nothing(lost);
    }
}

fn a_payload_arrives_for_an_older_nothing(lost: bool) {
    let (b1, b2, b3) = (ballot(1, 0), ballot(2, 0), ballot(3, 1));
    let (mut f, d) = follower_with_x_promised(b1);
    let facts = f.payload(&d).unwrap().admission_digest();
    let (z, admit_z) = admission(2, 2);
    let payload_z = payload_record(admit_z);
    let mut nothing = sync_entry(d, Phase::Accept, coord_consensus::NOTHING_ADMISSION);
    nothing.deps = vec![z];
    let older = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([
            (
                z,
                sync_entry(z, Phase::Accept, payload_z.admission_digest()),
            ),
            (d, nothing),
        ]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    drive_durable(&mut f, peer_event(r(0), ProtocolMessage::Sync(older)));
    assert_eq!(f.ballots().synced(), b1);

    let report = coord_consensus::ReportEntry {
        admission: Some(facts),
        ..accepted_entry(d, &[])
    };
    let bound = campaign_with_report(&mut f, b2, b3, vec![report]);
    let campaign = f.campaign_state().expect("campaigning");
    assert!(campaign.binding().is_some() && !campaign.is_durable());
    assert_eq!(
        campaign.decision().unwrap().entries[&d].admission,
        Some(facts)
    );

    let installs = f.step(peer_event(
        r(0),
        ProtocolMessage::PayloadResponse {
            command: z,
            payload: payload_z,
        },
    ));
    assert_eq!(f.table().record(&d).unwrap().payload, Some(facts));
    if lost {
        let promise = ProtocolMessage::NewLeader {
            ballot: ballot(4, 0),
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        };
        drive_durable(&mut f, peer_event(r(0), promise));
        assert!(f.campaign_state().is_none());
    }
    for effects in [bound, installs] {
        for e in durable_events(&effects) {
            drive_durable(&mut f, e);
        }
    }
    if lost {
        assert!(f.table().record(&d).unwrap().is_nothing());
        assert!(f.payload(&d).is_none());
        return;
    }
    assert_eq!(f.ballots().synced(), b3);
    let record = f.table().record(&d).expect("held");
    assert_eq!(record.payload, Some(facts), "D as the selection has it");
    assert!(f.payload(&d).is_some());
}

/// The other way an older Sync's entry waits on a selection (review of #487):
/// b1's Sync has D as the voter holds it, after z, and the selection names
/// other facts, whose payload the campaign waits for. z's payload arrives, and
/// D's entry waits for the selected facts too. It installs once the campaign
/// is lost, though nothing else changes D then.
#[test]
fn an_older_syncs_entry_that_waited_for_the_selected_facts_installs_once_the_campaign_is_lost() {
    let (b1, b2, b3) = (ballot(1, 0), ballot(2, 0), ballot(3, 1));
    let (mut f, d) = follower_with_x_promised(b1);
    let facts = f.payload(&d).unwrap().admission_digest();
    let (z, admit_z) = admission(2, 2);
    let payload_z = payload_record(admit_z);
    let mut entry = sync_entry(d, Phase::Accept, facts);
    entry.deps = vec![z];
    let first = sync_entry(z, Phase::Accept, payload_z.admission_digest());
    let older = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(z, first), (d, entry)]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    drive_durable(&mut f, peer_event(r(0), ProtocolMessage::Sync(older)));
    let report = coord_consensus::ReportEntry {
        admission: Some(Digest32([7; 32])),
        ..accepted_entry(d, &[])
    };
    campaign_with_report(&mut f, b2, b3, vec![report]);
    let answer = ProtocolMessage::PayloadResponse {
        command: z,
        payload: payload_z,
    };
    drive_durable(&mut f, peer_event(r(0), answer));
    let campaign = f.campaign_state().expect("campaigning");
    assert!(campaign.decision().is_some() && campaign.binding().is_none());
    assert_eq!(f.table().phase_of(&z), Some(Phase::Accept));
    assert_eq!(f.table().phase_of(&d), Some(Phase::PreAccept));

    let promise = ProtocolMessage::NewLeader {
        ballot: ballot(4, 0),
        executed: ExecutionPosition::ZERO,
        store: coord_types::ids::StoreInstanceId([0; 16]),
    };
    drive_durable(&mut f, peer_event(r(0), promise));
    assert!(f.campaign_state().is_none());
    assert_eq!(f.table().phase_of(&d), Some(Phase::Accept));
    assert_eq!(f.table().record(&d).unwrap().payload, Some(facts));
}

/// The same where the campaign makes its selection again (review of #487).
/// b1's Sync has D as nothing, after z. The first selection proposes D again,
/// for a payload that nobody sends, and D's entry waits as z's payload
/// arrives. The last voter's report is of a later ballot, which has D as
/// nothing: so has the next selection, and the entry installs.
#[test]
fn an_older_syncs_entry_held_back_for_a_selection_is_examined_under_the_next_one() {
    let (b1, b2, b3, b4) = (ballot(1, 0), ballot(2, 0), ballot(3, 0), ballot(4, 1));
    let mut f = standalone(1, 32);
    let d = admission(1, 1).0;
    let ((x, admit_x), (z, admit_z)) = (admission(2, 2), admission(3, 3));
    let (payload_x, payload_z) = (payload_record(admit_x), payload_record(admit_z));
    let promise = ProtocolMessage::NewLeader {
        ballot: b1,
        executed: ExecutionPosition::ZERO,
        store: coord_types::ids::StoreInstanceId([0; 16]),
    };
    drive_durable(&mut f, peer_event(r(0), promise));
    let mut nothing = sync_entry(d, Phase::Accept, coord_consensus::NOTHING_ADMISSION);
    nothing.deps = vec![z];
    let first = sync_entry(z, Phase::Accept, payload_z.admission_digest());
    let older = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(z, first), (d, nothing)]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    drive_durable(&mut f, peer_event(r(0), ProtocolMessage::Sync(older)));

    let after_d = coord_consensus::ReportEntry {
        admission: Some(payload_x.admission_digest()),
        ..accepted_entry(x, &[d])
    };
    let entries = vec![
        after_d.clone(),
        coord_consensus::ReportEntry {
            phase: Phase::PreAccept,
            payload_present: false,
            ..accepted_entry(d, &[])
        },
    ];
    campaign_with_report(&mut f, b2, b4, entries);
    let decided = |f: &Follower| f.campaign_state().unwrap().decision().unwrap().clone();
    assert!(decided(&f).reproposed.contains(&d));
    let answer = ProtocolMessage::PayloadResponse {
        command: z,
        payload: payload_z,
    };
    drive_durable(&mut f, peer_event(r(0), answer));
    assert_eq!(f.table().phase_of(&z), Some(Phase::Accept));
    assert_eq!(f.table().phase_of(&d), None);

    // X's payload is still to come, so this one isn't bound yet either.
    let nothing = coord_consensus::ReportEntry {
        admission: Some(coord_consensus::NOTHING_ADMISSION),
        ..accepted_entry(d, &[])
    };
    answer_campaign(&mut f, 0, b3, b4, vec![after_d, nothing]);
    let named = decided(&f).entries.get(&d).and_then(|e| e.admission);
    assert_eq!(named, Some(coord_consensus::NOTHING_ADMISSION));
    assert!(f.campaign_state().unwrap().binding().is_none());
    assert!(f.table().record(&d).is_some_and(|r| r.is_nothing()));
}

/// An older Sync's entry of a command this voter executed under other facts is
/// a second decision, and stops the voter while its own selection carries the
/// command as executed too (review of #487).
#[test]
fn an_older_syncs_nothing_for_a_command_executed_under_facts_stops_a_candidate() {
    let (mut cluster, x, held) = retired_and_forgotten();
    let rows = dependency_rows(&cluster.nodes[1].storage);
    let row = rows.into_iter().find(|(c, _)| *c == x).map(|(_, r)| r);
    assert!(row.is_some());
    let Some(Role::Follower(mut f)) = cluster.nodes[1].role.take() else {
        panic!("a follower");
    };
    // Past the initial leader's ballot, as the voter has executed.
    let (b1, b2, b3) = (ballot(1, 0), ballot(2, 0), ballot(3, 1));
    let promise = ProtocolMessage::NewLeader {
        ballot: b1,
        executed: f.executed_through(),
        store: coord_types::ids::StoreInstanceId([0; 16]),
    };
    drive_durable(&mut f, peer_event(r(0), promise));
    let nothing = sync_entry(x, Phase::Accept, coord_consensus::NOTHING_ADMISSION);
    let older = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, nothing)]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    drive_durable(&mut f, peer_event(r(0), ProtocolMessage::Sync(older)));
    assert_eq!(f.halted(), None);
    assert!(f.executed_rows_wanted().contains(&x));
    // Decided, so the selection waits for no row of its own.
    let report = coord_consensus::ReportEntry {
        phase: Phase::Commit,
        admission: Some(held),
        ..accepted_entry(x, &[])
    };
    campaign_with_report(&mut f, b2, b3, vec![report]);
    assert!(f.campaign_state().is_some_and(|c| c.decision().is_some()));
    f.executed_rows([(x, row)]);
    assert_eq!(f.halted(), Some(x));
}

/// A payload that a candidate's selection waited for is an answer to its ask,
/// though the last Sync names other facts for the command (review of #487).
/// The candidate asks for the next batch once each ask is answered: counted as
/// still wanted under the older facts, the command held that up until the
/// runtime asked again, and was asked for again itself.
///
/// Where the candidate holds the command as nothing from a ballot before that
/// Sync's, the selection needs no payload of it, and none is asked for.
#[test]
fn a_payload_taken_for_a_selection_answers_its_ask_over_an_older_syncs_facts() {
    for held_nothing in [false, true] {
        a_selection_reproposes_what_an_older_sync_names(held_nothing);
    }
}

fn a_selection_reproposes_what_an_older_sync_names(held_nothing: bool) {
    let (b0, b1, b2, b3) = (ballot(1, 0), ballot(2, 0), ballot(3, 0), ballot(4, 1));
    let mut f = standalone(1, 32);
    let (d, admit_d) = admission(1, 1);
    let (x, admit_x) = admission(2, 2);
    let (payload_d, payload_x) = (payload_record(admit_d), payload_record(admit_x));
    let mut older = vec![(b1, Digest32([7; 32]))];
    if held_nothing {
        older.insert(0, (b0, coord_consensus::NOTHING_ADMISSION));
    }
    for (ballot, admission) in older {
        let promise = ProtocolMessage::NewLeader {
            ballot,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        };
        drive_durable(&mut f, peer_event(r(0), promise));
        let sync = SyncDecision {
            ballot,
            source_ballot: self::ballot(0, 0),
            entries: BTreeMap::from([(d, sync_entry(d, Phase::Accept, admission))]),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        drive_durable(&mut f, peer_event(r(0), ProtocolMessage::Sync(sync)));
    }
    let held = f.table().record(&d).is_some_and(|r| r.is_nothing());
    assert_eq!(held, held_nothing);
    assert_eq!(f.missing_payloads(), [d]);

    // b2's voter accepted X after D, and has D's payload under its own facts.
    let entries = vec![
        coord_consensus::ReportEntry {
            admission: Some(payload_x.admission_digest()),
            ..accepted_entry(x, &[d])
        },
        coord_consensus::ReportEntry {
            phase: Phase::PreAccept,
            admission: Some(payload_d.admission_digest()),
            ..accepted_entry(d, &[])
        },
    ];
    campaign_with_report(&mut f, b2, b3, entries);
    let campaign = f.campaign_state().expect("campaigning");
    let decision = campaign.decision().expect("selected");
    assert!(decision.reproposed.contains(&d), "{decision:?}");
    let mut answers = vec![(x, payload_x, vec![])];
    if held_nothing {
        assert_eq!(f.missing_payloads(), [x]);
    } else {
        assert_eq!(f.missing_payloads().len(), 2);
        answers.insert(0, (d, payload_d, vec![x]));
    }
    for (command, payload, missing) in answers {
        let answered = f.payloads_answered();
        let message = ProtocolMessage::PayloadResponse { command, payload };
        f.step(peer_event(r(2), message));
        assert_eq!(f.payloads_answered(), answered + 1);
        assert_eq!(f.missing_payloads(), missing);
    }
    let campaign = f.campaign_state().expect("campaigning");
    assert!(campaign.binding().is_some());
}

/// A candidate asks for no payload on account of a proposal held from an
/// earlier ballot, where its own selection has what it needs of the command
/// (review of #487). It would drop the answer, count it, and ask again at once
/// until its ballot was active. It asks again once the campaign is lost.
#[test]
fn a_candidate_asks_for_no_payload_of_a_held_proposal_its_selection_overrides() {
    let (b1, b2, b3) = (ballot(1, 0), ballot(2, 0), ballot(3, 1));
    for selected_nothing in [false, true] {
        let (mut f, d) = follower_with_x_promised(b1);
        let facts = f.payload(&d).unwrap().admission_digest();
        // Not here, so what is ordered after it is held.
        let e = admission(2, 2).0;
        let sync = SyncDecision {
            ballot: b1,
            source_ballot: ballot(0, 0),
            entries: BTreeMap::new(),
            reproposed: BTreeSet::from([d]),
            counted: Default::default(),
            nothing: Default::default(),
        };
        drive_durable(&mut f, peer_event(r(0), ProtocolMessage::Sync(sync)));
        let proposal = coord_consensus::FastAck {
            replica: r(0),
            ballot: b1,
            command: d,
            deps: vec![e],
            paths: Vec::new(),
            path: coord_consensus::empty_path(),
            admission: Digest32([7; 32]),
            seqnum: Some(1),
        };
        drive_durable(
            &mut f,
            peer_event(r(0), ProtocolMessage::Proposal(proposal)),
        );
        // Its turn has come, so it is asked for first.
        let committed = ProtocolMessage::Committed {
            ballot: b1,
            through: 1,
        };
        drive_durable(&mut f, peer_event(r(0), committed));
        assert_eq!(f.missing_payloads(), [d]);

        let admission = if selected_nothing {
            coord_consensus::NOTHING_ADMISSION
        } else {
            facts
        };
        let report = coord_consensus::ReportEntry {
            admission: Some(admission),
            ..accepted_entry(d, &[])
        };
        campaign_with_report(&mut f, b2, b3, vec![report]);
        let campaign = f.campaign_state().expect("campaigning");
        assert!(campaign.binding().is_some());
        let named = campaign.decision().unwrap().entries[&d].admission;
        assert_eq!(named, Some(admission));
        assert!(f.missing_payloads().is_empty());
        assert_eq!(f.missing_payload_count(1), 0);
        let asks = f.payload_asks();
        f.request_payloads(r(0));
        assert_eq!(f.payload_asks(), asks);

        let promise = ProtocolMessage::NewLeader {
            ballot: ballot(4, 0),
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        };
        drive_durable(&mut f, peer_event(r(0), promise));
        assert!(f.campaign_state().is_none());
        assert_eq!(f.missing_payloads(), [d]);
    }
}

/// Gemini on #487: a Sync whose marker is durable after a higher promise
/// overtook it supersedes the proposals held of its commands from an earlier
/// ballot, and the facts an earlier Sync named, as one that activates does.
///
/// b1's leader proposed D, held for its payload. b2's Sync has D as something
/// else, still to be installed. Where that was a nothing, the payload was
/// still asked for, and dropped at every answer. Where the proposal was the
/// nothing, b2's facts were asked for, and their payload was dropped.
#[test]
fn an_overtaken_sync_supersedes_the_proposals_held_from_an_earlier_ballot() {
    let (b1, b2, b3) = (ballot(1, 0), ballot(2, 0), ballot(3, 0));
    let nothing = coord_consensus::NOTHING_ADMISSION;
    let promise = |ballot| {
        let message = ProtocolMessage::NewLeader {
            ballot,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        };
        peer_event(r(0), message)
    };
    let sync = |ballot, entries: Vec<coord_consensus::SyncEntry>, again| {
        let decision = SyncDecision {
            ballot,
            source_ballot: self::ballot(0, 0),
            entries: entries.into_iter().map(|e| (e.command, e)).collect(),
            reproposed: BTreeSet::from([again]),
            counted: Default::default(),
            nothing: Default::default(),
        };
        peer_event(r(0), ProtocolMessage::Sync(decision))
    };
    for proposed_nothing in [false, true] {
        let mut f = standalone(1, 32);
        let (d, admit_d) = admission(1, 1);
        let payload = payload_record(admit_d);
        let facts = payload.admission_digest();
        // Not here, so what is ordered after it waits.
        let e = admission(2, 2).0;
        let (proposed, selected) = if proposed_nothing {
            (nothing, facts)
        } else {
            (facts, nothing)
        };
        drive_durable(&mut f, promise(b1));
        let mut first = sync_entry(d, Phase::Accept, nothing);
        first.deps = vec![e];
        let first = if proposed_nothing {
            vec![first]
        } else {
            vec![]
        };
        let again = if proposed_nothing { e } else { d };
        drive_durable(&mut f, sync(b1, first, again));
        let proposal = coord_consensus::FastAck {
            replica: r(0),
            ballot: b1,
            command: d,
            deps: vec![e],
            paths: Vec::new(),
            path: coord_consensus::empty_path(),
            admission: proposed,
            seqnum: Some(1),
        };
        let proposal = peer_event(r(0), ProtocolMessage::Proposal(proposal));
        drive_durable(&mut f, proposal);
        assert_eq!(f.missing_payloads().contains(&d), !proposed_nothing);

        drive_durable(&mut f, promise(b2));
        let mut entry = sync_entry(d, Phase::Accept, selected);
        entry.deps = vec![e];
        let marker = f.step(sync(b2, vec![entry], e));
        drive_durable(&mut f, promise(b3));
        for e in durable_events(&marker) {
            drive_durable(&mut f, e);
        }
        assert_eq!(f.take_rejections(), [FollowerRejection::SyncSuperseded(b2)]);
        assert_eq!(f.missing_payloads().contains(&d), proposed_nothing);
        let answer = ProtocolMessage::PayloadResponse {
            command: d,
            payload,
        };
        drive_durable(&mut f, peer_event(r(0), answer));
        assert_eq!(f.payload(&d).is_some(), proposed_nothing);
        assert!(!f.missing_payloads().contains(&d));
    }
}

/// task-d178 (found by the protocol simulator, row 10, five voters, seed
/// 949, with answers on release): a vote that carries the rows of an
/// acceptance the Sync marker in flight demotes writes it demoted.
///
/// z was accepted at b1, but its batch failed, so the next vote that names
/// it carries its rows. b2's Sync has z under other dependencies, and its
/// marker's demotion of z reaches the table only once the marker is
/// durable. A vote between the two copied z from the table, still at
/// ACCEPT, into a batch journaled after the marker: the row undid the
/// demotion, and after a restart b1's acceptance was reported as b2's, so
/// a campaign that read it beside a real one of b2 stopped as
/// `IncompatibleAccepted`.
#[test]
fn a_vote_that_carries_what_a_sync_marker_in_flight_demotes_writes_it_demoted() {
    let (b1, b2) = (ballot(1, 2), ballot(2, 0));
    let (mut f, x) = follower_with_x_promised(b1);
    let (z, admit_z) = admission(2, 2);
    let sync = |ballot, source_ballot, deps: &[CommandId], reproposed| {
        ProtocolMessage::Sync(SyncDecision {
            ballot,
            source_ballot,
            entries: BTreeMap::from([(x, selected(x, &[])), (z, selected(z, deps))]),
            reproposed,
            counted: Default::default(),
            nothing: Default::default(),
        })
    };
    let older = sync(b1, ballot(0, 0), &[x], BTreeSet::new());
    drive_durable(&mut f, peer_event(r(2), older));
    // z's payload installs it at b1. b2's promise fences that batch.
    let install = f.step(peer_event(
        r(0),
        ProtocolMessage::PayloadResponse {
            command: z,
            payload: payload_record(admit_z),
        },
    ));
    let (rows, _) = rows_written(&install);
    assert_eq!(rows[&z].phase, Phase::Accept);
    let promise = ProtocolMessage::NewLeader {
        ballot: b2,
        executed: ExecutionPosition::ZERO,
        store: coord_types::ids::StoreInstanceId([0; 16]),
    };
    let promised = f.step(peer_event(r(0), promise));
    // b2 has z after w, which it proposes again, so z isn't installed again
    // once the marker is durable. The Sync comes before the promise is
    // durable, and the marker is staged as it is, before z's batch fails:
    // z's payload row counts as in flight, and the marker leaves it out.
    let (w, admit_w) = admission(3, 2);
    let newer = sync(b2, b1, &[w], BTreeSet::from([w]));
    let held = f.step(peer_event(r(0), newer));
    assert!(durable_events(&held).is_empty(), "{held:?}");
    let marker: Vec<_> = durable_events(&promised)
        .into_iter()
        .flat_map(|e| f.step(e))
        .collect();
    assert_eq!(f.ballots().promised(), b2);
    let (rows, syncs) = rows_written(&marker);
    assert_eq!(syncs.len(), 1, "the marker is in flight");
    assert_eq!(rows[&z].phase, Phase::PreAccept);
    for e in &install {
        if let Effect::Persist(batch) = e {
            f.step(Event::Storage(StorageEvent::Failed {
                barrier_id: batch.barrier,
                error: StorageError::NoSpace,
            }));
        }
    }
    // w's payload arrives from a peer before that, and its record names z.
    let vote = f.step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: w,
            payload: payload_record(admit_w),
        },
    ));
    let (rows, _) = rows_written(&vote);
    assert!(rows[&w].deps.contains(&z), "{rows:?}");
    assert_eq!(
        rows[&z].phase,
        Phase::PreAccept,
        "the vote writes b1's acceptance of z over the marker's demotion"
    );
    for e in durable_events(&marker)
        .into_iter()
        .chain(durable_events(&vote))
    {
        f.step(e);
    }
    assert_eq!(f.ballots().synced(), b2);
    assert_eq!(f.table().record(&z).unwrap().phase, Phase::PreAccept);
    assert_eq!(f.ledger().record(&z).unwrap().phase, Phase::PreAccept);
}

/// task-d178 (internal review of PR 485): a vote taken in while a Sync
/// marker is in flight writes no row of a command that the marker releases.
///
/// z waits for its payload as an entry of b1, and the report for b2 names
/// it so. The payload comes after that promise, whose fence refuses the
/// batch that installs z: z is in the table with no row. b2's Sync leaves z
/// out, so the table drops it once the marker is durable. A vote between
/// the two carried z's rows, as those of any record it names that has none.
/// They landed after the marker, and the ledger and the disk kept b1's
/// acceptance of z, reported as b2's.
#[test]
fn a_vote_that_names_what_a_sync_marker_in_flight_releases_writes_no_row_of_it() {
    let (b1, b2) = (ballot(1, 2), ballot(2, 0));
    let (mut f, x) = follower_with_x_promised(b1);
    let (z, admit_z) = admission(2, 2);
    let (w, admit_w) = admission(3, 2);
    let sync = |ballot, source_ballot, entries, reproposed| {
        ProtocolMessage::Sync(SyncDecision {
            ballot,
            source_ballot,
            entries,
            reproposed,
            counted: Default::default(),
            nothing: Default::default(),
        })
    };
    let older = BTreeMap::from([(x, selected(x, &[])), (z, selected(z, &[x]))]);
    let older = sync(b1, ballot(0, 0), older, BTreeSet::new());
    drive_durable(&mut f, peer_event(r(2), older));
    let promise = ProtocolMessage::NewLeader {
        ballot: b2,
        executed: ExecutionPosition::ZERO,
        store: coord_types::ids::StoreInstanceId([0; 16]),
    };
    drive_durable(&mut f, peer_event(r(0), promise));
    assert!(
        f.report(b2).entries.iter().any(|e| e.command == z),
        "z is in the report the release is cut from"
    );
    let install = f.step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: z,
            payload: payload_record(admit_z),
        },
    ));
    let (rows, _) = rows_written(&install);
    assert_eq!(rows[&z].phase, Phase::Accept);
    let newer = BTreeMap::from([(x, selected(x, &[]))]);
    let newer = sync(b2, b1, newer, BTreeSet::from([w]));
    let marker = f.step(peer_event(r(0), newer));
    assert_eq!(rows_written(&marker).1.len(), 1, "the marker is in flight");
    for e in &install {
        if let Effect::Persist(batch) = e {
            f.step(Event::Storage(StorageEvent::Failed {
                barrier_id: batch.barrier,
                error: StorageError::NoSpace,
            }));
        }
    }
    let vote = f.step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: w,
            payload: payload_record(admit_w),
        },
    ));
    let (rows, _) = rows_written(&vote);
    assert!(rows.contains_key(&w), "{rows:?}");
    assert!(
        !rows.contains_key(&z),
        "the vote writes z after the batch that releases it: {rows:?}"
    );
    for e in durable_events(&marker)
        .into_iter()
        .chain(durable_events(&vote))
    {
        f.step(e);
    }
    assert_eq!(f.ballots().synced(), b2);
    assert_eq!(f.table().phase_of(&z), None, "z kept its slot");
    assert!(f.ledger().record(&z).is_none(), "the ledger kept z");
}

/// task-d24 review: a payload for a command the in-flight Sync marker
/// releases is not taken. Taken, z's payload and dependency rows landed
/// after the batch that deleted them; at durability the table and the
/// payloads dropped z, but the ledger and the disk kept it, and its slot
/// came back at the next restart.
#[test]
fn a_payload_for_a_command_the_sync_in_flight_releases_writes_nothing() {
    let (b1, b2) = (ballot(1, 2), ballot(2, 0));
    let (mut f, x) = follower_with_x_promised(b1);
    let (z, admit_z) = admission(2, 2);
    let older = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, selected(x, &[])), (z, selected(z, &[x]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    drive_durable(&mut f, peer_event(r(2), ProtocolMessage::Sync(older)));
    drive_durable(
        &mut f,
        peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot: b2,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    assert!(
        f.report(b2).entries.iter().any(|e| e.command == z),
        "z is in the report the release is cut from"
    );
    let newer = SyncDecision {
        ballot: b2,
        source_ballot: b1,
        entries: BTreeMap::from([(x, selected(x, &[]))]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let marker = f.step(peer_event(r(0), ProtocolMessage::Sync(newer)));
    let installs = f.step(peer_event(
        r(0),
        ProtocolMessage::PayloadResponse {
            command: z,
            payload: payload_record(admit_z),
        },
    ));
    assert!(
        !installs.iter().any(|e| matches!(e, Effect::Persist(_))),
        "z's payload was written after the batch that releases it: {installs:?}"
    );
    for e in durable_events(&marker) {
        let more = f.step(e);
        for e in durable_events(&more) {
            f.step(e);
        }
    }
    assert_eq!(f.ballots().synced(), b2);
    assert_eq!(f.table().phase_of(&z), None, "z kept its slot");
    assert!(f.payload(&z).is_none(), "z's payload was kept");
    assert!(f.ledger().record(&z).is_none(), "the ledger kept z");
}

/// The payload row a replica writes for the admission `admit`.
fn payload_record(admit: Event) -> coord_consensus::PayloadRecordV1 {
    let mut other = Follower::new(FollowerConfig {
        identity: identity(1),
        quorum: quorum(ballot(0, 0)),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    });
    other.step(boot_event(1));
    other
        .step(admit)
        .iter()
        .find_map(|e| match e {
            Effect::Persist(b) => b.updates.iter().find_map(|u| {
                (u.collection == Collection::PayloadV1.id())
                    .then(|| coord_consensus::decode_payload(u.value.as_ref()?).ok())
                    .flatten()
            }),
            _ => None,
        })
        .expect("the admission writes its payload row")
}

/// Step `event`, then everything it persisted as durable, until nothing
/// more is persisted.
fn drive_durable(f: &mut Follower, event: Event) {
    let mut effects = f.step(event);
    loop {
        let events = durable_events(&effects);
        if events.is_empty() {
            return;
        }
        effects = events.into_iter().flat_map(|e| f.step(e)).collect();
    }
}

/// task-d24 review: a report announcing more pages than the bound fails
/// the campaign by name once every voter answered, as one too large does.
/// Before, each of its pages was refused, the voter counted as not yet
/// reported, and the campaign waited for the election's ceiling.
#[test]
fn a_report_announcing_more_pages_than_the_bound_fails_the_campaign_by_name() {
    let config = quorum(ballot(1, 0));
    let report = |replica: u8, entries: u8| RecoveryReport {
        replica: r(replica),
        ballot: config.ballot(),
        committed_ballot: ballot(0, 0),
        entries: (0..entries)
            .map(|n| accepted_entry(CommandId(Digest32([replica * 16 + n; 32])), &[]))
            .collect(),
    };
    // At a bound of one entry a report may announce two pages.
    let mut c = coord_consensus::Campaign::new(config.clone()).bounded(1);
    c.own_report(report(0, 0));
    for replica in [1, 2] {
        c.promise(r(replica), coord_types::ids::StoreInstanceId(r(replica).0));
    }
    let pages = coord_consensus::paginate(
        &report(1, 3),
        coord_types::ids::StoreInstanceId((report(1, 3)).replica.0),
        1,
    );
    assert_eq!(c.page(pages[0].clone()), Err(PageError::PastBound));
    // r2 not heard yet: waiting is right, since its report may fit.
    assert!(matches!(c.try_select(1, |_, _| false), Ok(None)));
    assert!(
        c.missing_pages().iter().all(|(v, _)| *v != r(1)),
        "a report past the bound is not asked for again"
    );
    // r2 past the bound too: every voter answered, and too few fit.
    let pages = coord_consensus::paginate(
        &report(2, 4),
        coord_types::ids::StoreInstanceId((report(2, 4)).replica.0),
        1,
    );
    assert_eq!(c.page(pages[1].clone()), Err(PageError::PastBound));
    assert_eq!(
        c.try_select(1, |_, _| false),
        Err(RecoveryError::ReportPastPages {
            replica: r(1),
            pages: 3,
            limit: 2,
        })
    );
    // With r2's report in bounds instead, r1's is set aside and the
    // selection is made from the majority without it.
    let mut c = coord_consensus::Campaign::new(config.clone()).bounded(1);
    c.own_report(report(0, 0));
    for replica in [1, 2] {
        c.promise(r(replica), coord_types::ids::StoreInstanceId(r(replica).0));
    }
    let pages = coord_consensus::paginate(
        &report(1, 3),
        coord_types::ids::StoreInstanceId((report(1, 3)).replica.0),
        1,
    );
    assert_eq!(c.page(pages[2].clone()), Err(PageError::PastBound));
    for page in coord_consensus::paginate(
        &report(2, 1),
        coord_types::ids::StoreInstanceId((report(2, 1)).replica.0),
        1,
    ) {
        c.page(page).unwrap();
    }
    assert!(matches!(c.try_select(1, |_, _| false), Ok(Some(_))));
}

/// task-d24 review: five disjoint reports of `MAX_REPORT_ENTRIES` give a
/// Sync of at most `MAX_REPORT_ENTRIES` commands. Before, every entry was
/// re-proposed, a Sync of five reports' worth, and every voter taking its
/// re-proposals reported past the bound.
///
/// Every kept entry stays, and so does a re-proposal one depends on
/// wherever it falls in the order; the rest are taken in identity order.
#[test]
fn five_disjoint_full_reports_give_a_sync_within_the_bound() {
    let limit = coord_consensus::MAX_REPORT_ENTRIES;
    let config = quorum_among(ballot(1, 0), 5);
    let id = |voter: u8, n: usize| {
        let mut bytes = [0u8; 32];
        bytes[0] = voter;
        bytes[1..9].copy_from_slice(&(n as u64).to_be_bytes());
        CommandId(Digest32(bytes))
    };
    let mut reports: Vec<RecoveryReport> = (0..5u8)
        .map(|voter| RecoveryReport {
            replica: r(voter),
            ballot: config.ballot(),
            committed_ballot: ballot(0, 0),
            entries: (0..limit)
                .map(|n| {
                    let mut e = accepted_entry(id(voter, n), &[]);
                    e.phase = Phase::PreAccept;
                    e
                })
                .collect(),
        })
        .collect();
    // r0 accepted two commands at the source ballot, one following the
    // last command r4 pre-accepted, which identity order would cut.
    let (kept, follows) = (id(0xf0, 0), id(0xf0, 1));
    let last = id(4, limit - 1);
    reports[0].entries[0] = accepted_entry(kept, &[]);
    reports[0].entries[1] = accepted_entry(follows, &[last]);
    let decision = select(&config, &reports).unwrap();
    assert_eq!(decision.entries.len() + decision.reproposed.len(), limit);
    assert!(decision.entries.contains_key(&kept));
    assert!(decision.entries.contains_key(&follows));
    assert!(
        decision.reproposed.contains(&last),
        "the dependency was cut"
    );
    // The rest in identity order: r0's own come first and fill it.
    assert!(decision.reproposed.contains(&id(0, 2)));
    assert!(!decision.reproposed.contains(&id(1, 0)));
    coord_consensus::bounded_sync_update(epoch(), &decision).unwrap();
    // A voter that takes every re-proposal holds no more than the Sync
    // names, since it released the rest of what it reported: its own
    // report for the next ballot is within the bound.
    let named: BTreeSet<CommandId> = decision
        .entries
        .keys()
        .chain(&decision.reproposed)
        .copied()
        .collect();
    assert!(named.len() <= limit);
}

/// task-d24 review: a Sync whose marker batch failed still releases what
/// it leaves out when it is sent again. The cut was taken when the
/// release set was computed, so the failed batch lost it, and the Sync
/// sent again activated over rows never written and released nothing:
/// the table stayed full for the boot.
#[test]
fn a_sync_sent_again_after_its_marker_failed_still_releases() {
    let capacity = 32;
    let full = capacity - capacity / coord_consensus::RECOVERY_RESERVE_PARTS;
    let b = ballot(1, 2);
    let mut f = standalone(1, capacity);
    let held: Vec<CommandId> = (0..full as u64)
        .map(|i| {
            let (c, e) = admission(100 + i, 1);
            step_durably(&mut f, e);
            c
        })
        .collect();
    step_durably(
        &mut f,
        peer_event(
            r(2),
            ProtocolMessage::NewLeader {
                ballot: b,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    let (sel, rep) = (held[3], held[7]);
    let mut entry = selected(sel, &[]);
    entry.admission = f.table().record(&sel).and_then(|r| r.payload);
    let sync = SyncDecision {
        ballot: b,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(sel, entry)]),
        reproposed: BTreeSet::from([rep]),
        counted: Default::default(),
        nothing: Default::default(),
    };
    // The marker's batch fails.
    let effects = f.step(peer_event(r(2), ProtocolMessage::Sync(sync.clone())));
    let barrier = effects
        .iter()
        .find_map(|e| match e {
            Effect::Persist(batch) => Some(batch.barrier),
            _ => None,
        })
        .expect("the marker's batch");
    f.step(Event::Storage(StorageEvent::Failed {
        barrier_id: barrier,
        error: coord_core::event::StorageError::DefinitelyNotCommitted,
    }));
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::SyncNotDurable(b))
    );
    assert!(held.iter().all(|c| f.table().phase_of(c).is_some()));
    // Sent again, it installs again and releases.
    step_durably(&mut f, peer_event(r(2), ProtocolMessage::Sync(sync)));
    assert_eq!(f.ballots().synced(), b);
    for c in &held {
        if *c == sel || *c == rep {
            assert!(f.table().phase_of(c).is_some(), "{c:?} was released");
        } else {
            assert_eq!(f.table().phase_of(c), None, "{c:?} was kept");
        }
    }
    let (_, again) = admission(1000, 1);
    step_durably(&mut f, again);
    assert!(
        !f.take_rejections()
            .contains(&FollowerRejection::Backpressure),
        "new work is admitted after the release"
    );
}

/// Submissions that reached one voter each and never the leader: voter
/// `v` pre-accepts `per_voter` commands no other voter holds, and nothing
/// decides them.
fn disjoint_undecided(cluster: &mut Cluster, voters: &[u8], per_voter: u64) -> Vec<Vec<CommandId>> {
    let mut held = Vec::new();
    let mut seq = 1;
    for v in voters {
        let mut mine = Vec::new();
        for _ in 0..per_voter {
            mine.push(cluster.admit_at(seq, (seq % 251) as u8, &[*v as usize]));
            seq += 1;
        }
        cluster.settle();
        held.push(mine);
    }
    held
}

fn leads(cluster: &Cluster, i: usize, b: Ballot) -> bool {
    matches!(&cluster.nodes[i].role, Some(Role::Leader(l)) if l.config_quorum().ballot() == b)
}

/// task-d24's acceptance, in a shape the domain reaches (review): five
/// voters, the old leader gone for good, and the voter holding a full
/// table of records decided nowhere reporting after the selection was
/// made. Its report is not among those the selection used, so nothing
/// the Sync names covers its records, and it releases them all and takes
/// new work. With three voters and one gone, the two left are a majority
/// and both reports are always used, so that shape releases nothing.
#[test]
fn a_voter_whose_report_came_after_the_selection_drains_its_table() {
    let capacity = 32;
    let full = (capacity - capacity / coord_consensus::RECOVERY_RESERVE_PARTS) as u64;
    let mut cluster = Cluster::with_voters(71, capacity, 5);
    let held = disjoint_undecided(&mut cluster, &[1], full).remove(0);
    assert!(
        held.iter()
            .all(|c| cluster.nodes[1].follower().table().phase_of(c) == Some(Phase::PreAccept))
    );
    cluster.crash(0);
    // r1's report reaches r2 after the selection: its one page is lost,
    // and nothing asks for it again before r2, r3 and r4 select.
    cluster.drop_pages.push((1, 2));
    let b = ballot(1, 2);
    cluster.campaign(2, b);
    cluster.settle();
    assert!(cluster.drop_pages.is_empty(), "r1's page was dropped");
    assert!(leads(&cluster, 2, b));
    let f = cluster.nodes[1].follower();
    assert_eq!(f.ballots().synced(), b);
    for c in &held {
        assert_eq!(f.table().phase_of(c), None, "{c:?} was kept");
    }
    // New work, taken without backpressure and executed everywhere.
    let before = cluster.nodes[1].executed.len();
    cluster.nodes[1].follower_mut().take_rejections();
    let c = cluster.admit(900, 2);
    cluster.settle_resending(2);
    assert!(
        !cluster.nodes[1]
            .follower_mut()
            .take_rejections()
            .contains(&FollowerRejection::Backpressure)
    );
    assert_eq!(cluster.nodes[1].executed.len(), before + 1);
    assert_eq!(cluster.nodes[1].executed.last(), Some(&c));
}

/// task-d24 review: a leader that crashes right after installing a Sync
/// its selection had to cap is followed by a campaign that completes.
///
/// Four voters each pre-accepted a full table's admission, 875 commands
/// whose submissions reached no other voter, so any majority's reports
/// name at least 2,625 to re-propose. The new leader's re-proposals are
/// taken everywhere and executed nowhere before it crashes. Uncapped, each
/// voter then held the whole selection decided and unexecuted, reported
/// past `MAX_REPORT_ENTRIES`, and every later campaign failed on its own
/// report, at every ballot. Capped, the Sync names the bound, each voter
/// released the rest of what it reported, and each report stays within it.
#[test]
fn a_leader_crash_right_after_a_capped_sync_is_followed_by_a_campaign_that_completes() {
    let limit = coord_consensus::MAX_REPORT_ENTRIES;
    let capacity = coord_consensus::MAX_TABLE_CAPACITY;
    let full = (capacity - capacity / coord_consensus::RECOVERY_RESERVE_PARTS) as u64;
    let mut cluster = Cluster::with_voters(73, capacity, 5);
    let held = disjoint_undecided(&mut cluster, &[1, 2, 3, 4], full);
    cluster.crash(0);
    cluster.no_execute = vec![1, 2, 3, 4];
    let b = ballot(1, 1);
    cluster.campaign(1, b);
    cluster.settle();
    assert!(leads(&cluster, 1, b));
    let Some(Role::Leader(l)) = &cluster.nodes[1].role else {
        unreachable!()
    };
    // The new leader holds what its Sync names, and nothing more.
    let taken = l.table().records().count();
    assert!(taken <= limit, "the new leader holds {taken}");
    // Its re-proposals are decided, at the runtime's re-send pace, and
    // executed nowhere; then it is gone.
    for _ in 0..400 {
        let Some(Role::Leader(l)) = &cluster.nodes[1].role else {
            unreachable!()
        };
        if l.table().undecided().next().is_none() {
            break;
        }
        cluster.resend();
        cluster.settle();
    }
    cluster.crash(1);
    let next = ballot(2, 2);
    for i in 2..5 {
        let f = cluster.nodes[i].follower();
        assert_eq!(f.ballots().synced(), b, "r{i} did not install the Sync");
        let own = f.report(next).entries.len();
        assert!(own <= limit, "r{i} reports {own}");
        let released = held[i - 1]
            .iter()
            .filter(|c| f.table().phase_of(c).is_none())
            .count();
        assert!(released > 0, "r{i} released nothing");
    }
    cluster.campaign(2, next);
    cluster.settle();
    assert!(leads(&cluster, 2, next), "the campaign did not complete");
    // And the domain serves: the recovered order executes, and new work
    // submitted after it does too.
    cluster.no_execute.clear();
    for _ in 0..400 {
        let Some(Role::Leader(l)) = &cluster.nodes[2].role else {
            unreachable!()
        };
        if l.table().undecided().next().is_none() && cluster.nodes[3].next_executable().is_none() {
            break;
        }
        cluster.resend();
        cluster.settle();
    }
    let c = cluster.admit(90_000, 3);
    cluster.settle_resending(2);
    assert!(
        cluster.nodes[3].executed.contains(&c),
        "new work was not served"
    );
}

/// task-d79 (protocol_sim row 10, five voters, seed 540, with every
/// acknowledgement to a follower lost and catch-up on): a voter
/// synchronized to a Sync that accepted x missed the later Syncs that
/// released it, and no voter holds x's payload, so its installation never
/// completes and every selection from its own report, which names x at
/// ACCEPT from that Sync, fails as `HalfInitialized`. Each campaign raised
/// its ballot and fenced every other voter's, so nobody led. It now gives
/// the campaign up and does not campaign again until it installs a Sync,
/// which another voter's campaign selects and which releases x.
#[test]
fn a_candidate_whose_own_acceptance_is_unbacked_waits_for_a_sync() {
    let x = CommandId(Digest32([0x78; 32]));
    let d = CommandId(Digest32([0x77; 32]));
    let synced = ballot(1, 0);
    let accepted = SyncDecision {
        ballot: synced,
        source_ballot: ballot(0, 0),
        entries: core::iter::once((
            x,
            coord_consensus::SyncEntry {
                command: x,
                phase: Phase::Accept,
                deps: vec![d],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 1,
                admission: Some(Digest32([7; 32])),
            },
        ))
        .collect(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(synced),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: 32,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: synced,
            synced,
        }),
        None,
        Vec::new(),
        Vec::new(),
        vec![(synced, accepted)],
        ExecutionPosition::ZERO,
    );
    f.step(boot_event(1));
    let run = |f: &mut Follower, mut pending: VecDeque<Event>| {
        let mut steps = 0;
        while let Some(event) = pending.pop_front() {
            steps += 1;
            assert!(steps < 1000, "did not settle");
            let effects = f.step(event);
            pending.extend(durable_events(&effects));
        }
    };
    // Every voter answers, and only r1's own report holds x.
    let new = ballot(2, 1);
    let mut pending: VecDeque<Event> = durable_events(&f.campaign(new)).into();
    for i in [0u8, 2] {
        pending.push_back(peer_event(
            r(i),
            ProtocolMessage::Promise {
                ballot: new,
                synced,
                replica: r(i),
                store: coord_types::ids::StoreInstanceId(r(i).0),
            },
        ));
        let report = RecoveryReport {
            replica: r(i),
            ballot: new,
            committed_ballot: synced,
            entries: vec![],
        };
        for page in coord_consensus::paginate(
            &report,
            coord_types::ids::StoreInstanceId(report.replica.0),
            64,
        ) {
            pending.push_back(peer_event(r(i), ProtocolMessage::ReportPage(page)));
        }
    }
    run(&mut f, pending);
    assert!(f.campaign_state().is_none(), "the campaign is still open");
    assert!(f.take_rejections().contains(&FollowerRejection::Campaign(
        RecoveryError::HalfInitialized {
            replica: r(1),
            command: x,
        }
    )));
    // It does not campaign again, so it fences no other voter's ballot.
    assert!(f.campaign(ballot(3, 1)).is_empty());
    assert_eq!(
        f.take_rejections(),
        vec![FollowerRejection::Unbacked { command: x }]
    );
    // r0's campaign wins without it and its Sync leaves x out; installed,
    // the Sync releases x, and r1 may campaign again.
    let b3 = ballot(4, 0);
    let mut pending: VecDeque<Event> = VecDeque::new();
    pending.push_back(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: b3,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    pending.push_back(peer_event(
        r(0),
        ProtocolMessage::Sync(SyncDecision {
            ballot: b3,
            source_ballot: synced,
            entries: BTreeMap::new(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        }),
    ));
    run(&mut f, pending);
    assert_eq!(f.table().phase_of(&x), None, "x was not released");
    assert!(
        !f.campaign(ballot(5, 1)).is_empty(),
        "{:?}",
        f.take_rejections()
    );
}

/// task-d80 (protocol_sim row 9, three voters, seed 296, with three
/// acknowledgements in four to a follower lost and catch-up off): a voter
/// far behind knew two commands decided only from the Sync it was
/// synchronized to, one still pending there and one installed and not
/// executed. The next Sync, selected from two voters that had executed
/// and forgotten them or never held them, left both out. Installing it
/// dropped the pending commit, demoted the acceptance under it and
/// released the other, so the voter reported a decided command at
/// PRE-ACCEPT, and a later selection from voters as far behind
/// re-proposed it under other dependencies. A commit now goes down with
/// the Sync that leaves it out, and is reported at COMMIT, also after a
/// restart.
#[test]
fn a_commit_a_later_sync_leaves_out_survives_its_installation_and_a_restart() {
    let x = CommandId(Digest32([0x80; 32]));
    let y = CommandId(Digest32([0x81; 32]));
    let d = CommandId(Digest32([0x7f; 32]));
    let admitted = Digest32([8; 32]);
    let accepted = |deps: Vec<CommandId>| CommandRecord {
        phase: Phase::Accept,
        deps,
        keys: vec![b"k".to_vec()],
        payload: Some(admitted),
        paths: Vec::new(),
        synced_seq: None,
        path: coord_consensus::empty_path(),
    };
    let committed = |command: CommandId, deps: Vec<CommandId>| coord_consensus::SyncEntry {
        command,
        phase: Phase::Commit,
        deps,
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 1,
        admission: Some(admitted),
    };
    let synced = ballot(1, 0);
    let first = SyncDecision {
        ballot: synced,
        source_ballot: ballot(0, 0),
        // x waits on d, which this voter does not hold; y installs.
        entries: [(x, committed(x, vec![d])), (y, committed(y, vec![]))]
            .into_iter()
            .collect(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let rows = vec![(x, accepted(vec![d])), (y, accepted(vec![]))];
    let config = |b: Ballot| FollowerConfig {
        identity: identity(1),
        quorum: quorum(b),
        genesis: ballot(0, 0),
        frontend: FRONTEND,
        capacity: 32,
    };
    // Promised ballot 1, whose Sync then arrives and is installed.
    let mut f = Follower::recover_with_syncs(
        config(ballot(0, 0)),
        Some(coord_consensus::PromiseRecordV1 {
            promised: synced,
            synced: ballot(0, 0),
        }),
        None,
        rows.clone(),
        Vec::new(),
        Vec::new(),
        ExecutionPosition::ZERO,
    );
    // The first Sync carries `x` at COMMIT after `d`, which it leaves out
    // and this voter never executed: task-d147's rule holds it until
    // catch-up brings `d`. Seed 296's voter installed it, as a voter of a
    // build before task-d147 still does in a mixed domain; the carry is
    // for what it holds then.
    f.set_installer_rule(false);
    let mut effects = Vec::new();
    let mut pending: VecDeque<Event> = VecDeque::from([
        boot_event(1),
        peer_event(r(0), ProtocolMessage::Sync(first)),
    ]);
    let run = |f: &mut Follower, pending: &mut VecDeque<Event>, effects: &mut Vec<Effect>| {
        let mut steps = 0;
        while let Some(event) = pending.pop_front() {
            steps += 1;
            assert!(steps < 1000, "did not settle");
            let out = f.step(event);
            pending.extend(durable_events(&out));
            effects.extend(out);
        }
    };
    run(&mut f, &mut pending, &mut effects);
    assert_eq!(f.table().phase_of(&x), Some(Phase::Accept), "x installed");
    assert_eq!(
        f.table().phase_of(&y),
        Some(Phase::Commit),
        "y not installed"
    );

    // r0 leads ballot 2 from voters that hold neither: its Sync leaves
    // both out.
    let next = ballot(2, 0);
    pending.push_back(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: next,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    pending.push_back(peer_event(
        r(0),
        ProtocolMessage::Sync(SyncDecision {
            ballot: next,
            source_ballot: synced,
            entries: BTreeMap::new(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        }),
    ));
    effects.clear();
    run(&mut f, &mut pending, &mut effects);
    assert_eq!(f.table().phase_of(&x), Some(Phase::Accept), "x was demoted");
    assert_eq!(
        f.table().phase_of(&y),
        Some(Phase::Commit),
        "y was released"
    );
    let at_commit = |report: &RecoveryReport, command: CommandId, deps: &[CommandId]| {
        report
            .entries
            .iter()
            .any(|e| e.command == command && e.phase == Phase::Commit && e.deps == deps)
    };
    let report = f.report(ballot(3, 1));
    assert!(at_commit(&report, x, &[d]), "{report:?}");
    assert!(at_commit(&report, y, &[]), "{report:?}");

    // The Sync row written for ballot 2 carries both, so a restart from
    // the durable rows reports them as committed too.
    let row = effects
        .iter()
        .filter_map(|e| match e {
            Effect::Persist(b) => Some(b.updates.iter()),
            _ => None,
        })
        .flatten()
        .filter_map(|u| u.value.as_ref().and_then(|v| decode_sync(v).ok()))
        .map(|r| r.decision)
        .find(|s| s.ballot == next)
        .expect("ballot 2's Sync row");
    assert!(row.entries.contains_key(&x) && row.entries.contains_key(&y));
    let mut restarted = Follower::recover_with_syncs(
        config(next),
        Some(coord_consensus::PromiseRecordV1 {
            promised: next,
            synced: next,
        }),
        None,
        rows,
        Vec::new(),
        vec![(next, row)],
        ExecutionPosition::ZERO,
    );
    let report = restarted.report(ballot(3, 1));
    assert!(at_commit(&report, x, &[d]), "{report:?}");
    assert!(at_commit(&report, y, &[]), "{report:?}");

    // r0 sends ballot 2's Sync again, as a leader does to a voter whose
    // promise arrives late: the copy without the carried entries is a
    // duplicate of the ballot the restart is synchronized to, and replaces
    // nothing (#173 review).
    pending.push_back(boot_event(1));
    pending.push_back(peer_event(
        r(0),
        ProtocolMessage::Sync(SyncDecision {
            ballot: next,
            source_ballot: synced,
            entries: BTreeMap::new(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        }),
    ));
    effects.clear();
    run(&mut restarted, &mut pending, &mut effects);
    let report = restarted.report(ballot(3, 1));
    assert!(at_commit(&report, x, &[d]), "{report:?}");
    assert!(at_commit(&report, y, &[]), "{report:?}");
}

/// task-d106 (Jepsen register-kill run of 2026-11-10, n1): a voter that
/// holds more committed, unexecuted commands than one Sync row takes
/// carries them all into every Sync it installs (task-d80), and the
/// carried Sync no longer fits its row. It refused each new ballot's Sync
/// as `SyncTooLarge`, though the leader's own Sync fitted, so it never
/// synchronized again, and catch-up, which serves only a synchronized
/// voter, never brought it forward. Here every record's row is already
/// durable at COMMIT, so the Sync fits once they are left out of it
/// (step 1).
#[test]
fn a_voter_holding_more_commits_than_a_sync_row_takes_still_installs_the_next_sync() {
    let id = |tag: u8, n: u32| {
        let mut d = [tag; 32];
        d[..4].copy_from_slice(&n.to_be_bytes());
        CommandId(Digest32(d))
    };
    let held = 16_000u32;
    let admitted = Digest32([0x6a; 32]);
    // Each waits on a command this voter does not hold, so none executes.
    let rows: Vec<(CommandId, CommandRecord)> = (0..held)
        .map(|n| {
            (
                id(0x6b, n),
                CommandRecord {
                    phase: Phase::Commit,
                    deps: vec![id(0x6c, n)],
                    keys: vec![b"k".to_vec()],
                    payload: Some(admitted),
                    paths: Vec::new(),
                    synced_seq: Some(1),
                    path: coord_consensus::empty_path(),
                },
            )
        })
        .collect();
    let synced = ballot(1, 0);
    let next = ballot(2, 0);
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(synced),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: coord_consensus::MAX_TABLE_CAPACITY,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: synced,
            synced,
        }),
        None,
        rows,
        Vec::new(),
        Vec::new(),
        ExecutionPosition::ZERO,
    );
    // The leader of ballot 2 selected from voters that executed and
    // forgot every one of them: its Sync is empty, and fits.
    let sync = SyncDecision {
        ballot: next,
        source_ballot: synced,
        entries: BTreeMap::new(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    assert!(coord_consensus::bounded_sync_update(epoch(), &sync).is_ok());
    let mut pending: VecDeque<Event> = VecDeque::from([
        boot_event(1),
        peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot: next,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        peer_event(r(0), ProtocolMessage::Sync(sync)),
    ]);
    let mut steps = 0;
    while let Some(event) = pending.pop_front() {
        steps += 1;
        assert!(steps < 1000, "did not settle");
        let out = f.step(event);
        pending.extend(durable_events(&out));
    }
    let rejections = f.take_rejections();
    assert!(
        !rejections
            .iter()
            .any(|x| matches!(x, FollowerRejection::SyncTooLarge { .. })),
        "{rejections:?}"
    );
    assert_eq!(f.ballots().synced(), next, "never synchronized");
    let report = f.report(ballot(3, 1));
    let at_commit = report
        .entries
        .iter()
        .filter(|e| e.phase == Phase::Commit)
        .count();
    assert_eq!(at_commit, held as usize);
}

/// task-d106, step 0: a voter that refuses a Sync it carried past its row
/// (here, by pending entries alone, which step 1 does not write) says
/// what it was given and how many entries of each kind it carried:
/// pending COMMIT entries of the Sync it resumed, which it never
/// installed, and records it holds at COMMIT. Which of the two outgrew the
/// row decides the fix, and n1's log named only the bytes.
#[test]
fn a_carried_sync_past_its_row_is_refused_with_what_was_carried() {
    let id = |tag: u8, n: u32| {
        let mut d = [tag; 32];
        d[..4].copy_from_slice(&n.to_be_bytes());
        CommandId(Digest32(d))
    };
    let admitted = Digest32([0x6a; 32]);
    // The pending entries alone are past the row, so leaving out the
    // records durable at COMMIT (step 1) does not make it fit.
    let (pending, held, given) = (17_000u32, 8_000u32, 3u32);
    // Records held at COMMIT, each waiting on a command not held here.
    let rows: Vec<(CommandId, CommandRecord)> = (0..held)
        .map(|n| {
            (
                id(0x6b, n),
                CommandRecord {
                    phase: Phase::Commit,
                    deps: vec![id(0x6c, n)],
                    keys: vec![b"k".to_vec()],
                    payload: Some(admitted),
                    paths: Vec::new(),
                    synced_seq: Some(1),
                    path: coord_consensus::empty_path(),
                },
            )
        })
        .collect();
    let entry = |command: CommandId, dep: CommandId| coord_consensus::SyncEntry {
        command,
        phase: Phase::Commit,
        deps: vec![dep],
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 1,
        admission: Some(admitted),
    };
    // The Sync it is synchronized to names commands it never received,
    // so their entries stay pending across the restart.
    let synced = ballot(1, 0);
    let resumed = SyncDecision {
        ballot: synced,
        source_ballot: ballot(0, 0),
        entries: (0..pending)
            .map(|n| (id(0x6d, n), entry(id(0x6d, n), id(0x6e, n))))
            .collect(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(synced),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: coord_consensus::MAX_TABLE_CAPACITY,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: synced,
            synced,
        }),
        None,
        rows,
        Vec::new(),
        vec![(synced, resumed)],
        ExecutionPosition::ZERO,
    );
    // Its entries are at COMMIT after commands it leaves out and this
    // voter never executed, which task-d147's rule holds the Sync for:
    // off, the refusal for size is what it meets.
    f.set_installer_rule(false);
    // The next leader's Sync names three other commands, and fits.
    let next = ballot(2, 0);
    let sync = SyncDecision {
        ballot: next,
        source_ballot: synced,
        entries: (0..given)
            .map(|n| (id(0x6f, n), entry(id(0x6f, n), id(0x70, n))))
            .collect(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    assert!(coord_consensus::bounded_sync_update(epoch(), &sync).is_ok());
    let mut pending_events: VecDeque<Event> = VecDeque::from([
        boot_event(1),
        peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot: next,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        peer_event(r(0), ProtocolMessage::Sync(sync)),
    ]);
    let mut steps = 0;
    while let Some(event) = pending_events.pop_front() {
        steps += 1;
        assert!(steps < 1000, "did not settle");
        let out = f.step(event);
        pending_events.extend(durable_events(&out));
    }
    let rejections = f.take_rejections();
    let refusal = rejections
        .iter()
        .find_map(|x| match x {
            FollowerRejection::SyncTooLarge {
                ballot: b,
                bytes,
                limit,
                given,
                carried_pending,
                carried_held,
            } if *b == next => Some((*bytes, *limit, *given, *carried_pending, *carried_held)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no refusal of ballot 2's Sync: {rejections:?}"));
    let (bytes, limit, named, carried_pending, carried_held) = refusal;
    assert!(bytes > limit, "{refusal:?}");
    assert_eq!(
        (named, carried_pending, carried_held),
        (given as usize, pending as usize, held as usize)
    );
    assert_eq!(f.ballots().synced(), synced);
    // The log line coordd writes is the rejection's `Debug` form.
    let line = format!("{rejections:?}");
    assert!(
        line.contains("given: 3, carried_pending: 17000, carried_held: 8000"),
        "{line}"
    );
}

/// A voter, its root command, and its durable rows and payloads.
type HoldingCommits = (
    Follower,
    CommandId,
    Vec<(CommandId, CommandRecord)>,
    Vec<(CommandId, coord_consensus::PayloadRecordV1)>,
);

/// The state behind n1's refusal, as a restart leaves it (task-d106,
/// step 1): `held` commands whose rows say ACCEPT and whose payloads are
/// durable, committed only in memory, every one waiting on `root`, which
/// is committed too and whose payload this voter never received, so
/// nothing executes. Synchronized to ballot 1, booted, and the leader of
/// ballot 2 announced.
fn voter_holding_commits_in_memory(held: u64) -> HoldingCommits {
    voter_holding_commits_with(held, &BTreeSet::new(), 0)
}

/// [`voter_holding_commits_in_memory`], where the commands numbered in
/// `large` carry a value of `padding` bytes and their payloads are held in
/// memory only, so their payload rows go down beside their COMMIT rows.
fn voter_holding_commits_with(held: u64, large: &BTreeSet<u64>, padding: usize) -> HoldingCommits {
    let root = CommandId(Digest32([0x71; 32]));
    let accepted = |deps: Vec<CommandId>, payload: Option<Digest32>| CommandRecord {
        phase: Phase::Accept,
        deps,
        keys: vec![b"k".to_vec()],
        payload,
        paths: Vec::new(),
        synced_seq: Some(1),
        path: coord_consensus::empty_path(),
    };
    let mut rows = vec![(root, accepted(Vec::new(), Some(Digest32([0x72; 32]))))];
    let mut payloads = Vec::new();
    let mut in_memory = Vec::new();
    for seq in 1..=held {
        let pad = if large.contains(&seq) { padding } else { 0 };
        let (command, payload) = outside_command_of(seq, pad);
        rows.push((command, accepted(vec![root], Some(Digest32([0x73; 32])))));
        payloads.push((command, payload));
        if pad > 0 {
            in_memory.push(command);
        }
    }
    let synced = ballot(1, 0);
    let f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(synced),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: coord_consensus::MAX_TABLE_CAPACITY,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: synced,
            synced,
        }),
        None,
        rows.clone(),
        payloads.clone(),
        Vec::new(),
        ExecutionPosition::ZERO,
    );
    // Learned committed, as from the leader's frontier: in the table, not
    // in a row.
    let mut state = f.into_recovered();
    for command in &in_memory {
        state.served_payloads.remove(command);
    }
    state.table.commit(root).unwrap();
    for (command, _) in &payloads {
        state.table.commit(*command).unwrap();
    }
    let mut f = Follower::from_recovered(state, quorum(synced));
    f.step(boot_event(1));
    let out = f.step(peer_event(
        r(0),
        ProtocolMessage::NewLeader {
            ballot: ballot(2, 0),
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    for e in durable_events(&out) {
        f.step(e);
    }
    (f, root, rows, payloads)
}

/// Ballot 2's Sync from a leader that selected from voters which executed
/// and forgot every one of them: empty, and within its row.
fn empty_sync_of_ballot_2() -> SyncDecision {
    let sync = SyncDecision {
        ballot: ballot(2, 0),
        source_ballot: ballot(1, 0),
        entries: BTreeMap::new(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    assert!(coord_consensus::bounded_sync_update(epoch(), &sync).is_ok());
    sync
}

/// Every dependency row and Sync row `effects` write, the later over the
/// earlier.
fn rows_written(effects: &[Effect]) -> (BTreeMap<CommandId, CommandRecord>, Vec<SyncDecision>) {
    let mut rows = BTreeMap::new();
    let mut syncs = Vec::new();
    for e in effects {
        let Effect::Persist(batch) = e else { continue };
        for u in &batch.updates {
            let Some(value) = u.value.as_ref() else {
                continue;
            };
            if u.key.len() == 41 {
                if let Ok(record) = decode_dependency(value) {
                    let mut id = [0u8; 32];
                    id.copy_from_slice(&u.key[9..]);
                    rows.insert(CommandId(Digest32(id)), record);
                }
            } else if let Ok(row) = decode_sync(value) {
                syncs.push(row.decision);
            }
        }
    }
    (rows, syncs)
}

/// task-d106, step 1: a voter holding more commands committed in memory
/// than a Sync row takes writes their COMMIT rows ahead of the next Sync,
/// in batches within a journal record, waits for them, and installs the
/// Sync carrying only what it could not write. A restart from the rows
/// written still reports every command at COMMIT.
#[test]
fn a_voter_holding_more_commits_in_memory_than_a_sync_row_writes_them_and_installs_the_sync() {
    let held = 16_000u64;
    let (mut f, root, rows, payloads) = voter_holding_commits_in_memory(held);
    let next = ballot(2, 0);
    let mut written = Vec::new();
    let mut pending: VecDeque<Event> = VecDeque::from([peer_event(
        r(0),
        ProtocolMessage::Sync(empty_sync_of_ballot_2()),
    )]);
    let mut first = true;
    let mut steps = 0;
    while let Some(event) = pending.pop_front() {
        steps += 1;
        assert!(steps < 1000, "did not settle");
        let out = f.step(event);
        if first {
            // Nothing of the Sync is marked before its rows are durable:
            // the first effects are the COMMIT rows alone.
            first = false;
            let batches: Vec<&PersistBatch> = out
                .iter()
                .filter_map(|e| match e {
                    Effect::Persist(b) => Some(b),
                    _ => None,
                })
                .collect();
            assert!(batches.len() > 1, "{} batches", batches.len());
            for b in &batches {
                let bytes: usize = b
                    .updates
                    .iter()
                    .map(|u| u.key.len() + u.value.as_ref().map_or(0, Vec::len))
                    .sum();
                // Several commands' rows stay within the batch bound
                // (Codex review on dd426452).
                assert!(
                    bytes <= coord_consensus::COMMIT_ROWS_BATCH_BYTES,
                    "a batch of {bytes} bytes"
                );
                // Within a journal record's updates too (Codex review):
                // `coord-storage` holds this bound to the journal's.
                assert!(
                    b.updates.len() <= coord_consensus::COMMIT_ROWS_BATCH_UPDATES,
                    "a batch of {} updates",
                    b.updates.len()
                );
            }
            let (rows, syncs) = rows_written(&out);
            assert!(syncs.is_empty(), "the Sync row went down with its rows");
            assert_eq!(
                rows.len(),
                held as usize,
                "the root has no payload to write"
            );
            assert!(rows.values().all(|r| r.phase == Phase::Commit));
            assert_eq!(f.ballots().synced(), ballot(1, 0));
        }
        pending.extend(durable_events(&out));
        written.extend(out);
    }
    let rejections = f.take_rejections();
    assert!(
        !rejections
            .iter()
            .any(|x| matches!(x, FollowerRejection::SyncTooLarge { .. })),
        "{rejections:?}"
    );
    assert_eq!(f.ballots().synced(), next, "never synchronized");
    let at_commit = |f: &Follower| {
        f.report(ballot(3, 1))
            .entries
            .iter()
            .filter(|e| e.phase == Phase::Commit)
            .count()
    };
    assert_eq!(at_commit(&f), held as usize + 1);

    // The Sync row carries the root alone: the rest are durable at COMMIT
    // in their own rows.
    let (dependency_rows, syncs) = rows_written(&written);
    let row = syncs
        .into_iter()
        .find(|s| s.ballot == next)
        .expect("ballot 2's Sync row");
    assert_eq!(row.entries.keys().copied().collect::<Vec<_>>(), vec![root]);
    // Counted for the Sync installed, once: the root, with no
    // dependencies. The copy refused into rows carried nothing (#213
    // review).
    assert_eq!(f.sync_carried(), 1);

    // A restart from the rows: every command is still at COMMIT.
    let mut durable: BTreeMap<CommandId, CommandRecord> = rows.into_iter().collect();
    durable.extend(dependency_rows);
    let mut restarted = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(next),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: coord_consensus::MAX_TABLE_CAPACITY,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: next,
            synced: next,
        }),
        None,
        durable,
        payloads,
        vec![(next, row)],
        ExecutionPosition::ZERO,
    );
    restarted.step(boot_event(2));
    assert_eq!(at_commit(&restarted), held as usize + 1);
}

/// task-d106, step 1 (Codex review on #213): a command whose payload row
/// goes down beside its COMMIT row closes the batch before it when the two
/// would take the batch past its bound. A batch of several commands stays
/// within it, and every batch within a journal record.
#[test]
fn large_payload_rows_close_a_batch_of_commit_rows_before_they_overflow_it() {
    let held = 16_000u64;
    // A large payload every few hundred commands, so each lands on a batch
    // already partly filled.
    let large: BTreeSet<u64> = (1..=8).map(|k| k * 1_700).collect();
    let padding = 700 * 1024;
    let (mut f, _, _, _) = voter_holding_commits_with(held, &large, padding);
    let out = f.step(peer_event(
        r(0),
        ProtocolMessage::Sync(empty_sync_of_ballot_2()),
    ));
    let mut payload_rows = 0;
    let mut batches = 0;
    let mut pending: VecDeque<Event> = VecDeque::new();
    for e in &out {
        let Effect::Persist(b) = e else { continue };
        batches += 1;
        let bytes: usize = b
            .updates
            .iter()
            .map(|u| u.key.len() + u.value.as_ref().map_or(0, Vec::len))
            .sum();
        let commands = b.updates.iter().filter(|u| u.key.len() == 41).count();
        let large_rows = b
            .updates
            .iter()
            .filter(|u| u.key.len() == 32 && u.value.as_ref().is_some_and(|v| v.len() > padding))
            .count();
        payload_rows += large_rows;
        assert!(
            commands == 1 || bytes <= coord_consensus::COMMIT_ROWS_BATCH_BYTES,
            "a batch of {commands} commands and {bytes} bytes"
        );
        assert!(bytes + 512 <= 4 * 1024 * 1024, "a batch of {bytes} bytes");
        assert!(b.updates.len() <= coord_consensus::COMMIT_ROWS_BATCH_UPDATES);
    }
    assert_eq!(payload_rows, large.len(), "{batches} batches");
    pending.extend(durable_events(&out));
    let mut steps = 0;
    while let Some(event) = pending.pop_front() {
        steps += 1;
        assert!(steps < 1000, "did not settle");
        let out = f.step(event);
        pending.extend(durable_events(&out));
    }
    assert_eq!(f.ballots().synced(), ballot(2, 0), "never synchronized");
}

/// task-d106, step 1: a batch of the COMMIT rows written ahead of a Sync
/// that fails leaves the Sync not installed, named, and nothing is
/// written at the failure. Sent again, the Sync leaves out what the other
/// batches made durable at COMMIT and carries the failed batch's records
/// in its row, which they fit.
#[test]
fn a_failed_batch_of_commit_rows_leaves_the_sync_uninstalled_until_it_is_sent_again() {
    let (mut f, root, _, _) = voter_holding_commits_in_memory(16_000);
    let next = ballot(2, 0);
    let out = f.step(peer_event(
        r(0),
        ProtocolMessage::Sync(empty_sync_of_ballot_2()),
    ));
    let failed_batch: Vec<Effect> = out
        .iter()
        .filter(|e| matches!(e, Effect::Persist(_)))
        .take(1)
        .cloned()
        .collect();
    let (failed_rows, _) = rows_written(&failed_batch);
    let barriers: Vec<BarrierId> = out
        .iter()
        .filter_map(|e| match e {
            Effect::Persist(b) => Some(b.barrier),
            _ => None,
        })
        .collect();
    assert!(barriers.len() > 1);
    // The first batch fails; the others are durable.
    let mut after = f.step(Event::Storage(StorageEvent::Failed {
        barrier_id: barriers[0],
        error: coord_core::event::StorageError::DefinitelyNotCommitted,
    }));
    for b in &barriers[1..] {
        after.extend(f.step(Event::Storage(StorageEvent::JournalDurable {
            barrier_id: *b,
            journal_seq: LocalJournalSeq::new(1).unwrap(),
        })));
    }
    assert!(
        !after.iter().any(|e| matches!(e, Effect::Persist(_))),
        "written again at a failure"
    );
    assert_eq!(f.ballots().synced(), ballot(1, 0));
    let rejections = f.take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::CommitRowsNotDurable(next)),
        "{rejections:?}"
    );
    // Sent again: installed at once, carrying the failed batch's records
    // and the root.
    let again = f.step(peer_event(
        r(0),
        ProtocolMessage::Sync(empty_sync_of_ballot_2()),
    ));
    let (_, syncs) = rows_written(&again);
    let row = syncs
        .into_iter()
        .find(|s| s.ballot == next)
        .expect("ballot 2's Sync row");
    let mut expected: BTreeSet<CommandId> = failed_rows.keys().copied().collect();
    expected.insert(root);
    assert!(failed_rows.len() > 1000, "{} rows", failed_rows.len());
    assert_eq!(
        row.entries.keys().copied().collect::<BTreeSet<_>>(),
        expected
    );
    // Each carried entry is installed in a batch of its own.
    let mut pending: VecDeque<Event> = durable_events(&again).into();
    let mut steps = 0;
    while let Some(event) = pending.pop_front() {
        steps += 1;
        assert!(steps < 4 * expected.len(), "did not settle");
        let out = f.step(event);
        pending.extend(durable_events(&out));
    }
    assert_eq!(f.ballots().synced(), next);
    assert!(
        !f.take_rejections()
            .iter()
            .any(|x| matches!(x, FollowerRejection::SyncTooLarge { .. }))
    );
}

/// task-d106, step 1 (Codex review): a crash after the COMMIT rows are
/// durable and before the Sync's marker leaves the commands durable at
/// COMMIT over a root whose commit was in memory only, durable at ACCEPT.
/// The Sync sent again must not leave them out: left out, nothing named
/// the root, and the marker released it under commands durable at COMMIT.
/// Kept carried, they name it; the Sync is refused as too large, and the
/// root is still held.
#[test]
fn a_crash_between_the_commit_rows_and_the_marker_keeps_their_dependency() {
    let (mut f, root, rows, payloads) = voter_holding_commits_in_memory(16_000);
    let next = ballot(2, 0);
    let out = f.step(peer_event(
        r(0),
        ProtocolMessage::Sync(empty_sync_of_ballot_2()),
    ));
    // The COMMIT rows are durable; the process ends before the Sync is
    // taken again.
    let (commit_rows, syncs) = rows_written(&out);
    assert!(syncs.is_empty());
    let mut durable: BTreeMap<CommandId, CommandRecord> = rows.into_iter().collect();
    durable.extend(commit_rows);
    assert_eq!(durable[&root].phase, Phase::Accept);
    let mut restarted = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(ballot(1, 0)),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: coord_consensus::MAX_TABLE_CAPACITY,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: next,
            synced: ballot(1, 0),
        }),
        None,
        durable,
        payloads,
        Vec::new(),
        ExecutionPosition::ZERO,
    );
    let mut pending: VecDeque<Event> = VecDeque::from([
        boot_event(2),
        peer_event(r(0), ProtocolMessage::Sync(empty_sync_of_ballot_2())),
    ]);
    let mut steps = 0;
    while let Some(event) = pending.pop_front() {
        steps += 1;
        assert!(steps < 1000, "did not settle");
        let out = restarted.step(event);
        let (rows, _) = rows_written(&out);
        assert!(
            !rows.contains_key(&root),
            "the root's row was rewritten or deleted"
        );
        for e in &out {
            if let Effect::Persist(b) = e {
                assert!(
                    b.updates.iter().all(|u| u.value.is_some()),
                    "a row was deleted"
                );
            }
        }
        pending.extend(durable_events(&out));
    }
    assert_eq!(restarted.ballots().synced(), ballot(1, 0));
    let report = restarted.report(ballot(3, 1));
    assert!(
        report.entries.iter().any(|e| e.command == root),
        "the root was released"
    );
    assert_eq!(
        report
            .entries
            .iter()
            .filter(|e| e.phase == Phase::Commit)
            .count(),
        16_000
    );
    assert!(restarted.take_rejections().iter().any(|x| matches!(
        x,
        FollowerRejection::SyncTooLarge { ballot: b, carried_held: 16_000, .. } if *b == next
    )));
}

/// Drive `f` with `event` and every durable completion it leads to,
/// returning every effect produced.
fn settle_collecting(f: &mut Follower, event: Event) -> Vec<Effect> {
    let mut all = Vec::new();
    let mut pending: VecDeque<Event> = VecDeque::from([event]);
    let mut steps = 0;
    while let Some(event) = pending.pop_front() {
        steps += 1;
        assert!(steps < 1000, "did not settle");
        let out = f.step(event);
        pending.extend(durable_events(&out));
        all.extend(out);
    }
    all
}

/// The catch-up asks among `effects`, by where each starts.
fn catch_up_asks(effects: &[Effect]) -> Vec<ExecutionPosition> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::SendWhenDurable { frame, .. } => match ProtocolMessage::decode(frame) {
                Ok(ProtocolMessage::CatchUpRequest { after, .. }) => Some(after),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// task-d106 (#213 review): a page taken while something restored at
/// boot still waits sets the next ask to start at the page's end. If a
/// later window of that page is stopped because this replica left the
/// ballot it was answered at, the rest is dropped, and the next ask has to
/// start back at the frontier: left at the page's end, every page answered
/// after it starts past the frontier and is stopped as stale, and the
/// positions between are never asked for again.
///
/// The restored commits are records durable at COMMIT over a root whose
/// payload this voter never received, as step 1's rows come back after a
/// restart: nothing executes them, so they wait for the whole boot.
#[test]
fn a_window_stopped_for_a_left_ballot_leaves_the_next_ask_at_the_frontier() {
    let b2 = ballot(2, 0);
    let b3 = ballot(3, 0);
    let root = CommandId(Digest32([0x81; 32]));
    let mut rows = vec![(
        root,
        CommandRecord {
            phase: Phase::Accept,
            deps: Vec::new(),
            keys: vec![b"k".to_vec()],
            payload: Some(Digest32([0x82; 32])),
            paths: Vec::new(),
            synced_seq: Some(1),
            path: coord_consensus::empty_path(),
        },
    )];
    let mut payloads = Vec::new();
    for seq in 1..=10 {
        let (command, payload) = outside_command(seq);
        rows.push((
            command,
            CommandRecord {
                phase: Phase::Commit,
                deps: vec![root],
                keys: vec![b"k".to_vec()],
                payload: Some(payload.admission_digest()),
                paths: Vec::new(),
                synced_seq: Some(1),
                path: coord_consensus::empty_path(),
            },
        ));
        payloads.push((command, payload));
    }
    let resumed = SyncDecision {
        ballot: b2,
        source_ballot: ballot(1, 0),
        entries: BTreeMap::new(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let mut f = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(b2),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: coord_consensus::MAX_TABLE_CAPACITY,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: b2,
            synced: b2,
        }),
        None,
        rows,
        payloads,
        vec![(b2, resumed)],
        ExecutionPosition::ZERO,
    )
    .restore_execution(ExecutionPosition::ZERO, Vec::new());
    f.step(boot_event(1));
    assert_eq!(f.ballots().synced(), b2);

    // A page of two windows: the second command, on another key, was
    // decided with no dependencies, so it doesn't name the first and is a
    // window of its own.
    let pos = |n: u64| ExecutionPosition::new(n).unwrap();
    let (first, first_payload) = outside_command(101);
    let (second, second_payload) = outside_command(102);
    let page = |b: Ballot| ProtocolMessage::CatchUpPage {
        ballot: b,
        after: ExecutionPosition::ZERO,
        through: pos(2),
        entries: vec![
            coord_consensus::CatchUpEntry {
                command: first,
                payload: Some(first_payload.clone()),
                decided: Some(CommandRecord {
                    phase: Phase::Commit,
                    deps: Vec::new(),
                    keys: vec![b"j".to_vec()],
                    payload: Some(first_payload.admission_digest()),
                    paths: Vec::new(),
                    synced_seq: None,
                    path: coord_consensus::empty_path(),
                }),
                position: pos(1),
                revision: None,
                result_digest: Digest32([0x91; 32]),
            },
            coord_consensus::CatchUpEntry {
                command: second,
                payload: Some(second_payload.clone()),
                decided: Some(CommandRecord {
                    phase: Phase::Commit,
                    deps: Vec::new(),
                    keys: vec![b"m".to_vec()],
                    payload: Some(second_payload.admission_digest()),
                    paths: Vec::new(),
                    synced_seq: None,
                    path: coord_consensus::empty_path(),
                }),
                position: pos(2),
                revision: None,
                result_digest: Digest32([0x92; 32]),
            },
        ],
    };
    settle_collecting(&mut f, peer_event(r(0), page(b2)));
    assert_eq!(f.catch_up_counts().0, 1, "the page was not taken");
    assert_eq!(f.next_executable(), Some(first));

    // A new ballot before the first window runs.
    settle_collecting(
        &mut f,
        peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot: b3,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    settle_collecting(
        &mut f,
        peer_event(
            r(0),
            ProtocolMessage::Sync(SyncDecision {
                ballot: b3,
                source_ballot: b2,
                entries: BTreeMap::new(),
                reproposed: BTreeSet::new(),
                counted: Default::default(),
                nothing: Default::default(),
            }),
        ),
    );
    assert_eq!(f.ballots().synced(), b3);

    // The first window runs; the second, answered at ballot 2, is stopped.
    let effects = f
        .applied(
            first,
            &AppliedOutcome {
                position: pos(1),
                revision: None,
                result_digest: Digest32([0x91; 32]),
                response: Vec::new(),
            },
        )
        .unwrap();
    for e in durable_events(&effects) {
        settle_collecting(&mut f, e);
    }
    assert_eq!(f.executed_through(), pos(1));
    assert_eq!(
        f.catch_up_paths().stopped_ballot,
        1,
        "{:?}",
        f.catch_up_paths()
    );
    assert!(!f.catching_up());

    // The next ask starts at the frontier, not at the page's end.
    let asks = catch_up_asks(&f.request_catch_up(r(0)));
    assert_eq!(asks, vec![pos(1)]);

    // And the same page's rest, answered at this ballot, is taken.
    let rest = ProtocolMessage::CatchUpPage {
        ballot: b3,
        after: pos(1),
        through: pos(2),
        entries: match page(b3) {
            ProtocolMessage::CatchUpPage { entries, .. } => entries[1..].to_vec(),
            _ => unreachable!(),
        },
    };
    settle_collecting(&mut f, peer_event(r(0), rest));
    assert_eq!(f.next_executable(), Some(second));
}

/// task-d147, the installer-side rule: a Sync whose COMMIT entry `y`
/// depends on `x`, which the Sync leaves out and this voter has not
/// executed, is held, with the ballot this voter is synchronized at kept,
/// and the voter reads as behind, so the pacer asks for catch-up. The
/// page that brings `x` is taken under the ballot still active here, and
/// once `x` is executed the held Sync is installed. Another ballot's
/// promise drops it.
#[test]
fn a_sync_over_an_unexecuted_omitted_dependency_waits_for_catch_up() {
    let b2 = ballot(2, 0);
    let b3 = ballot(3, 0);
    let pos = |n: u64| ExecutionPosition::new(n).unwrap();
    let (x, x_payload) = outside_command(101);
    let (y, y_payload) = outside_command(102);
    let resumed = SyncDecision {
        ballot: b2,
        source_ballot: ballot(1, 0),
        entries: BTreeMap::new(),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let boot = || {
        let mut f = Follower::recover_with_syncs(
            FollowerConfig {
                identity: identity(1),
                quorum: quorum(b2),
                genesis: ballot(0, 0),
                frontend: FRONTEND,
                capacity: coord_consensus::MAX_TABLE_CAPACITY,
            },
            Some(coord_consensus::PromiseRecordV1 {
                promised: b2,
                synced: b2,
            }),
            None,
            Vec::new(),
            Vec::new(),
            vec![(b2, resumed.clone())],
            ExecutionPosition::ZERO,
        )
        .restore_execution(ExecutionPosition::ZERO, Vec::new());
        f.step(boot_event(1));
        settle_collecting(
            &mut f,
            peer_event(
                r(0),
                ProtocolMessage::NewLeader {
                    ballot: b3,
                    executed: pos(1),
                    store: coord_types::ids::StoreInstanceId([0; 16]),
                },
            ),
        );
        f
    };
    let sync = SyncDecision {
        ballot: b3,
        source_ballot: b2,
        entries: BTreeMap::from([(
            y,
            coord_consensus::SyncEntry {
                command: y,
                phase: Phase::Commit,
                deps: vec![x],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 1,
                admission: Some(y_payload.admission_digest()),
            },
        )]),
        reproposed: BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };

    let mut f = boot();
    settle_collecting(
        &mut f,
        peer_event(r(0), ProtocolMessage::Sync(sync.clone())),
    );
    assert_eq!(
        f.ballots().synced(),
        b2,
        "b3 installed over an unexecuted x"
    );
    assert_eq!(f.sync_execution_wait(), Some((b3, x)));
    assert_eq!(f.syncs_held_for_execution(), 1);
    assert!(f.holds_unexecuted());
    assert_eq!(f.decided_unexecuted_held(), usize::MAX);
    // Sent again, it is the same wait, counted once.
    settle_collecting(
        &mut f,
        peer_event(r(0), ProtocolMessage::Sync(sync.clone())),
    );
    assert_eq!(f.syncs_held_for_execution(), 1);
    assert_eq!(catch_up_asks(&f.request_catch_up(r(0))), vec![pos(0)]);

    let page = ProtocolMessage::CatchUpPage {
        ballot: b2,
        after: ExecutionPosition::ZERO,
        through: pos(1),
        entries: vec![coord_consensus::CatchUpEntry {
            command: x,
            payload: Some(x_payload.clone()),
            decided: Some(CommandRecord {
                phase: Phase::Commit,
                deps: Vec::new(),
                keys: vec![vec![7]],
                payload: Some(x_payload.admission_digest()),
                paths: Vec::new(),
                synced_seq: None,
                path: coord_consensus::empty_path(),
            }),
            position: pos(1),
            revision: None,
            result_digest: Digest32([0x91; 32]),
        }],
    };
    settle_collecting(&mut f, peer_event(r(0), page.clone()));
    assert_eq!(f.next_executable(), Some(x));
    assert_eq!(f.ballots().synced(), b2, "installed before x executed");
    let x_outcome = AppliedOutcome {
        position: pos(1),
        revision: None,
        result_digest: Digest32([0x91; 32]),
        response: Vec::new(),
    };
    let effects = f.applied(x, &x_outcome).unwrap();
    for e in durable_events(&effects) {
        settle_collecting(&mut f, e);
    }
    assert_eq!(f.executed_through(), pos(1));
    assert_eq!(
        f.ballots().synced(),
        b3,
        "b3 not installed after x executed"
    );
    assert_eq!(f.sync_execution_wait(), None);

    // Held, then another ballot promised: dropped as superseded.
    let mut f = boot();
    settle_collecting(
        &mut f,
        peer_event(r(0), ProtocolMessage::Sync(sync.clone())),
    );
    assert_eq!(f.sync_execution_wait(), Some((b3, x)));
    settle_collecting(
        &mut f,
        peer_event(
            r(2),
            ProtocolMessage::NewLeader {
                ballot: ballot(4, 2),
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
    );
    assert_eq!(f.sync_execution_wait(), None);
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::SyncSuperseded(b3))
    );

    // Astra on #422: b3's empty Sync row lands after b4's promise, so b3
    // is synchronized and not activated (task-d30), and b4's Sync, over
    // the same x, is held. The replica still asks, under the ballot it is
    // active at, takes the page, executes x and installs b4.
    let b4 = ballot(4, 0);
    let mut f = boot();
    let marker = f.step(peer_event(
        r(0),
        ProtocolMessage::Sync(SyncDecision {
            ballot: b3,
            source_ballot: b2,
            entries: BTreeMap::new(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        }),
    ));
    let promise_to = |f: &mut Follower, ballot: Ballot| {
        f.step(peer_event(
            r(0),
            ProtocolMessage::NewLeader {
                ballot,
                executed: pos(1),
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ))
    };
    for e in durable_events(&promise_to(&mut f, b4)) {
        settle_collecting(&mut f, e);
    }
    for e in durable_events(&marker) {
        settle_collecting(&mut f, e);
    }
    assert_eq!(f.ballots().promised(), b4);
    assert_eq!(f.ballots().synced(), b3);
    assert_eq!(f.quorum().ballot(), b2);
    let over_x = SyncDecision {
        ballot: b4,
        source_ballot: b3,
        ..sync.clone()
    };
    settle_collecting(&mut f, peer_event(r(0), ProtocolMessage::Sync(over_x)));
    assert_eq!(f.sync_execution_wait(), Some((b4, x)));
    assert_eq!(f.ballots().synced(), b3);
    assert!(f.can_ask_catch_up(), "{:?}", f.catch_up_paths());
    // Asked at the ballot it is active at, b2, which the donor echoes.
    let ask = f.request_catch_up(r(0));
    assert_eq!(
        sent_to(&ask, r(0)),
        vec![ProtocolMessage::CatchUpRequest {
            ballot: b2,
            after: pos(0),
        }]
    );
    settle_collecting(&mut f, peer_event(r(0), page.clone()));
    assert_eq!(f.next_executable(), Some(x), "{:?}", f.catch_up_paths());
    let effects = f.applied(x, &x_outcome).unwrap();
    for e in durable_events(&effects) {
        settle_collecting(&mut f, e);
    }
    assert_eq!(f.executed_through(), pos(1));
    assert_eq!(f.sync_execution_wait(), None);
    assert_eq!(
        f.ballots().synced(),
        b4,
        "b4 not installed after x executed"
    );

    // TIP-0003: the same where b4 is a frame ballot, whose log starts after x.
    let mut f = boot();
    let marker = f.step(peer_event(
        r(0),
        ProtocolMessage::Sync(SyncDecision {
            ballot: b3,
            source_ballot: b2,
            entries: BTreeMap::new(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        }),
    ));
    for e in durable_events(&promise_to(&mut f, b4)) {
        settle_collecting(&mut f, e);
    }
    for e in durable_events(&marker) {
        settle_collecting(&mut f, e);
    }
    let ballots = (f.quorum().ballot(), f.ballots().synced());
    assert_eq!((ballots, f.ballots().promised()), ((b2, b3), b4));
    let place = start_of(&identity(0).domain, pos(1));
    let counted = |i: u8| coord_consensus::CountedStore {
        incarnation: ReplicaIncarnation::new(1).unwrap(),
        store: coord_types::ids::StoreInstanceId([i; 16]),
    };
    let by_frame = FrameMessage::Sync {
        ballot: b4,
        source: b3,
        start: place,
        through: place,
        counted: [(r(0), counted(0)), (r(1), counted(1))].into(),
    };
    // Not before its store is closed to a build that reads no frame log.
    let by_frame = peer_event(r(0), ProtocolMessage::FrameLog(by_frame));
    f.take_rejections();
    let nothing = f.step(by_frame.clone());
    assert_eq!(sent_to(&nothing, r(0)), []);
    assert!(
        f.take_rejections()
            .contains(&FollowerRejection::NotPrepared)
    );
    f.set_takes_part_by_frame(true);
    let ask = f.step(by_frame);
    assert_eq!(
        sent_to(&ask, r(0)),
        vec![ProtocolMessage::CatchUpRequest {
            ballot: b2,
            after: pos(0),
        }],
        "{:?}",
        f.catch_up_paths()
    );
    settle_collecting(&mut f, peer_event(r(0), page.clone()));
    assert_eq!(f.next_executable(), Some(x), "{:?}", f.catch_up_paths());
    let effects = f.applied(x, &x_outcome).unwrap();
    for e in durable_events(&effects) {
        settle_collecting(&mut f, e);
    }
    let step = f.take_frame_step();
    assert!(
        matches!(&step, Some(FrameStep::Install { ballot, .. }) if *ballot == b4),
        "{step:?}"
    );

    // task-d149: the same where y is at ACCEPT. Its candidate executed and
    // forgot x too, and y reached it from a voter that still waits for x.
    // Where the Sync proposes x again, y waits for that, and the Sync is
    // installed.
    let mut accepted = sync;
    accepted.entries.get_mut(&y).unwrap().phase = Phase::Accept;
    let mut f = boot();
    settle_collecting(
        &mut f,
        peer_event(r(0), ProtocolMessage::Sync(accepted.clone())),
    );
    assert_eq!(f.ballots().synced(), b2, "y installed over an unexecuted x");
    assert_eq!(f.sync_execution_wait(), Some((b3, x)));
    settle_collecting(&mut f, peer_event(r(0), page));
    let effects = f.applied(x, &x_outcome).unwrap();
    for e in durable_events(&effects) {
        settle_collecting(&mut f, e);
    }
    assert_eq!(f.ballots().synced(), b3);

    accepted.reproposed.insert(x);
    let mut f = boot();
    settle_collecting(&mut f, peer_event(r(0), ProtocolMessage::Sync(accepted)));
    assert_eq!(f.sync_execution_wait(), None);
    assert_eq!(f.ballots().synced(), b3);
}

/// task-d109 review: a command pending a Sync's installation, which this
/// voter held no record of when the Sync arrived, and whose record a
/// submission then makes under other facts than the Sync named. The
/// voter notes it then, one command, as awaiting the named facts, and
/// asks for its payload under them. Before this test, a control that
/// dropped that one-command note passed every suite: every other test
/// reached the index only through a Sync's installation, which notes
/// every pending command at once.
#[test]
fn a_command_recorded_under_other_facts_after_its_sync_is_asked_for_under_the_named_ones() {
    let mut cluster = Cluster::new(41);
    // Nothing moves between voters but what the test hands them.
    cluster.cut = (0..3u8)
        .flat_map(|a| (0..3u8).map(move |b| (a, b)))
        .filter(|(a, b)| a != b)
        .collect();
    // r2 holds X under the facts the Sync will name; r1 holds nothing.
    let x = cluster.admit_presented(1, 1, &[2], 10);
    cluster.settle();
    let named = cluster.nodes[2]
        .follower()
        .payload(&x)
        .unwrap()
        .admission_digest();
    assert!(cluster.nodes[1].follower().table().phase_of(&x).is_none());
    let own = cluster.nodes[1].executed_through();
    let decision = SyncDecision {
        ballot: ballot(1, 2),
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(
            x,
            coord_consensus::SyncEntry {
                command: x,
                phase: Phase::Accept,
                deps: vec![],
                path: coord_consensus::empty_path(),
                paths: Vec::new(),
                seqnum: 0,
                admission: Some(named),
            },
        )]),
        reproposed: Default::default(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    for (from, message) in [
        (
            r(2),
            ProtocolMessage::NewLeader {
                ballot: ballot(1, 2),
                executed: own,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        ),
        (r(2), ProtocolMessage::Sync(decision)),
    ] {
        let effects = cluster.nodes[1].step(peer_event(from, message));
        cluster.handle(1, effects);
    }
    assert_eq!(
        cluster.nodes[1].follower().missing_payloads(),
        vec![x],
        "pending, with no payload"
    );
    // The submission reaches r1 under other facts: its record is made
    // under them, and its payload is held.
    cluster.admit_presented(1, 1, &[1], 9);
    let f = cluster.nodes[1].follower();
    let held = f.table().record(&x).and_then(|r| r.payload);
    assert!(
        held.is_some_and(|p| p != named),
        "recorded under other facts: {held:?}"
    );
    assert_eq!(
        f.missing_payloads(),
        vec![x],
        "the payload under the named facts is asked for"
    );
    assert_eq!(f.missing_payload_count(8), 1);
}

/// Three voters, a ballot of r0's; r1's and r2's reports are empty. The
/// stores are never the replicas' ids, so a rule that read one for the
/// other would show (task-d121, C1; review on #326).
fn store_campaign() -> (coord_consensus::Campaign, impl Fn(u8) -> RecoveryReport) {
    let voters: BTreeSet<ReplicaId> = (0..3).map(r).collect();
    let config = BallotConfiguration::c2_default(epoch(), ballot(3, 0), voters).unwrap();
    let b = config.ballot();
    let report = move |i| RecoveryReport {
        replica: r(i),
        ballot: b,
        committed_ballot: ballot(2, 1),
        entries: Vec::new(),
    };
    let mut c = coord_consensus::Campaign::new(config);
    c.own_report(report(0));
    (c, report)
}

const STORE_A: StoreInstanceId = StoreInstanceId([0xa1; 16]);
const STORE_B: StoreInstanceId = StoreInstanceId([0xb2; 16]);

#[test]
fn a_second_promise_from_another_store_changes_nothing() {
    let (mut c, report) = store_campaign();
    c.promise(r(1), STORE_A);
    c.promise(r(1), STORE_B);
    // The first promise's store is the one the report must come from.
    for page in coord_consensus::paginate(&report(1), STORE_B, 64) {
        assert_eq!(c.page(page), Err(PageError::Inconsistent));
    }
    assert_eq!(c.try_select(usize::MAX, |_, _| false), Ok(None));
    for page in coord_consensus::paginate(&report(1), STORE_A, 64) {
        assert_eq!(c.page(page), Ok(()));
    }
    assert!(c.try_select(usize::MAX, |_, _| false).unwrap().is_some());
}

#[test]
fn a_page_from_another_store_than_its_promise_is_refused() {
    let (mut c, report) = store_campaign();
    c.promise(r(1), STORE_A);
    for page in coord_consensus::paginate(&report(1), STORE_B, 64) {
        assert_eq!(c.page(page), Err(PageError::Inconsistent));
    }
    assert!(c.reports().iter().all(|rep| rep.replica != r(1)));
    assert_eq!(c.try_select(usize::MAX, |_, _| false), Ok(None));
}

#[test]
fn a_report_whose_pages_came_before_a_promise_from_another_store_is_not_counted() {
    // The pages verify and assemble before any promise names a store, so
    // only `reports()` can set them aside.
    let (mut c, report) = store_campaign();
    for page in coord_consensus::paginate(&report(1), STORE_B, 64) {
        assert_eq!(c.page(page), Ok(()));
    }
    c.promise(r(1), STORE_A);
    assert!(c.reports().iter().all(|rep| rep.replica != r(1)));
    assert_eq!(c.try_select(usize::MAX, |_, _| false), Ok(None));

    // The control: the same pages, then a promise from their store.
    let (mut same, report) = store_campaign();
    for page in coord_consensus::paginate(&report(1), STORE_B, 64) {
        assert_eq!(same.page(page), Ok(()));
    }
    same.promise(r(1), STORE_B);
    assert!(same.reports().iter().any(|rep| rep.replica == r(1)));
    assert!(same.try_select(usize::MAX, |_, _| false).unwrap().is_some());
}

/// The candidate's own report comes in no page: one that names it would
/// count it twice (task-d139).
#[test]
fn a_page_that_names_the_candidate_is_refused() {
    let (mut c, report) = store_campaign();
    for page in coord_consensus::paginate(&report(0), STORE_A, 64) {
        assert_eq!(c.page(page), Err(PageError::Inconsistent));
    }
    assert_eq!(c.pages_held(), 0);
    assert_eq!(c.reports().len(), 1);
}

/// A report page is its voter's own to send, as a promise is (task-d139).
#[test]
fn a_page_that_another_voter_sends_is_not_taken() {
    let b = ballot(1, 1);
    for (sender, taken) in [(2, 0), (0, 1)] {
        let mut f = Follower::new(FollowerConfig {
            identity: identity(1),
            quorum: quorum(ballot(0, 0)),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: 16,
        });
        f.step(boot_event(1));
        for e in durable_events(&f.campaign(b)) {
            f.step(e);
        }
        let report = RecoveryReport {
            replica: r(0),
            ballot: b,
            committed_ballot: ballot(0, 0),
            entries: Vec::new(),
        };
        for page in coord_consensus::paginate(&report, STORE_A, 64) {
            f.step(peer_event(r(sender), ProtocolMessage::ReportPage(page)));
        }
        assert_eq!(f.report_pages_held(), taken, "sent by {sender}");
    }
}

/// A Sync entry for `d` at `phase` under `admission`, with no order.
fn sync_entry(d: CommandId, phase: Phase, admission: Digest32) -> coord_consensus::SyncEntry {
    coord_consensus::SyncEntry {
        command: d,
        phase,
        deps: vec![],
        path: coord_consensus::empty_path(),
        paths: Vec::new(),
        seqnum: 0,
        admission: Some(admission),
    }
}

/// Node 1 promises `b`, from its leader, and installs its Sync of
/// `entries`.
fn install_sync(
    cluster: &mut Cluster,
    b: Ballot,
    entries: Vec<coord_consensus::SyncEntry>,
) -> Vec<FollowerRejection> {
    install_sync_reproposing(cluster, b, entries, Default::default())
}

/// [`install_sync`] with `reproposed` re-proposed by the Sync.
fn install_sync_reproposing(
    cluster: &mut Cluster,
    b: Ballot,
    entries: Vec<coord_consensus::SyncEntry>,
    reproposed: BTreeSet<CommandId>,
) -> Vec<FollowerRejection> {
    install_sync_at(cluster, 1, b, entries, reproposed)
}

/// [`install_sync_reproposing`] at node `i`.
fn install_sync_at(
    cluster: &mut Cluster,
    i: usize,
    b: Ballot,
    entries: Vec<coord_consensus::SyncEntry>,
    reproposed: BTreeSet<CommandId>,
) -> Vec<FollowerRejection> {
    let executed = cluster.nodes[i].executed_through();
    let effects = cluster.nodes[i].step(peer_event(
        b.leader,
        ProtocolMessage::NewLeader {
            ballot: b,
            executed,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(i, effects);
    let decision = SyncDecision {
        ballot: b,
        source_ballot: ballot(0, 0),
        entries: entries.into_iter().map(|e| (e.command, e)).collect(),
        reproposed,
        counted: Default::default(),
        nothing: Default::default(),
    };
    let effects = cluster.nodes[i].step(peer_event(b.leader, ProtocolMessage::Sync(decision)));
    cluster.handle(i, effects);
    assert_eq!(cluster.nodes[i].follower().ballots().synced(), b);
    cluster.nodes[i].follower_mut().take_rejections()
}

/// task-d121, C2: a Sync entry carrying a command as nothing replaces
/// what a voter holds of it below COMMIT under facts, and the payload
/// row goes with the record, in the batch that writes the nothing. A
/// later Sync naming the command under facts again waits for the
/// payload, as a rebind does, and installs once it arrives.
#[test]
fn a_nothing_sync_entry_replaces_an_acceptance_under_facts() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Accept,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    let record = cluster.nodes[1]
        .follower()
        .table()
        .record(&d)
        .unwrap()
        .clone();
    assert!(record.is_nothing(), "{record:?}");
    assert_eq!(record.phase, Phase::Accept);
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d),
        "the replaced record's payload row is gone"
    );
    let (_, row) = dependency_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .unwrap();
    assert!(row.is_nothing() && row.phase == Phase::Accept, "{row:?}");
    // The other way round: facts over a nothing below COMMIT wait for the
    // payload under them.
    install_sync(
        &mut cluster,
        ballot(2, 2),
        vec![sync_entry(d, Phase::Accept, facts)],
    );
    assert!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing(),
        "not installed without its payload"
    );
    let effects = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: d,
            payload,
        },
    ));
    cluster.handle(1, effects);
    let record = cluster.nodes[1].follower().table().record(&d).unwrap();
    assert_eq!(record.payload, Some(facts));
    assert_eq!(record.phase, Phase::Accept);
}

/// task-d121, C2: a voter that holds nothing of a command installs a
/// nothing entry for it at once, with no payload to wait for, and writes
/// its dependency row with no payload row.
#[test]
fn a_nothing_sync_entry_installs_with_nothing_held() {
    let mut cluster = Cluster::new(3);
    let d = CommandId(Digest32([0xd0; 32]));
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Commit,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    let record = cluster.nodes[1].follower().table().record(&d).unwrap();
    assert!(record.is_nothing());
    assert_eq!(record.phase, Phase::Commit);
    assert!(
        dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, r)| *c == d && r.is_nothing()),
        "the nothing's row is durable"
    );
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d)
    );
}

/// task-d121, C2: a voter holding a command committed under facts that
/// meets a Sync entry carrying it as nothing holds two decisions of one
/// command, and stops.
#[test]
fn a_nothing_sync_entry_over_a_commit_under_facts_stops() {
    let mut cluster = Cluster::new(3);
    cluster.no_execute = vec![1];
    let d = cluster.admit(1, 1);
    cluster.settle();
    assert_eq!(
        cluster.nodes[1].follower().table().phase_of(&d),
        Some(Phase::Commit)
    );
    let rejections = install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Commit,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    assert!(
        rejections.iter().any(|r| matches!(
            r,
            FollowerRejection::IncompatibleAdmission { command, selected, .. }
                if *command == d && *selected == coord_consensus::NOTHING_ADMISSION
        )),
        "{rejections:?}"
    );
    assert_eq!(cluster.nodes[1].follower().halted(), Some(d));
    assert!(
        !cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing()
    );
}

/// A committed entry is installed committed, whichever order the payloads
/// arrive in (task-d139). A voter holding `d` accepted under other facts than
/// the Sync names waits for its payload, and `c`, committed after `d`, was
/// installed over the acceptance meanwhile: its commit was refused, since `d`
/// was not committed yet, and nothing committed it again when `d` was. The
/// leader proposes no command that it executed, so `c` and everything after
/// it waited for catch-up.
#[test]
fn a_committed_entry_waits_for_the_commit_of_an_entry_it_depends_on() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let c = cluster.admit_at(2, 1, &[1]);
    let payloads: BTreeMap<_, _> = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .collect();
    install_sync_reproposing(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Accept,
            coord_consensus::NOTHING_ADMISSION,
        )],
        BTreeSet::from([c]),
    );
    let mut after = sync_entry(c, Phase::Commit, payloads[&c].admission_digest());
    after.deps = vec![d];
    install_sync(
        &mut cluster,
        ballot(2, 2),
        vec![
            sync_entry(d, Phase::Commit, payloads[&d].admission_digest()),
            after,
        ],
    );
    let phase = |cluster: &Cluster, x| cluster.nodes[1].follower().table().phase_of(x);
    assert!(
        phase(&cluster, &d) < Some(Phase::Commit),
        "its payload is missing"
    );
    let effects = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: d,
            payload: payloads[&d].clone(),
        },
    ));
    cluster.handle(1, effects);
    assert!(phase(&cluster, &d) >= Some(Phase::Commit));
    assert!(
        phase(&cluster, &c) >= Some(Phase::Commit),
        "{:?}",
        phase(&cluster, &c)
    );
}

/// #449 review: a commit held only as a pending entry, which the next Sync
/// has at ACCEPT, stays as that Sync has it. The voter reports it accepted
/// under the same facts and dependencies, and installs it so once its payload
/// comes: the selection keeps the decision, and the new leader commits it
/// again. One that the next Sync leaves out is carried at COMMIT: the control.
#[test]
fn a_pending_commit_that_the_next_sync_has_accepted_is_accepted_again() {
    for named in [true, false] {
        let mut cluster = Cluster::new(3);
        let d = cluster.admit_at(1, 1, &[1]);
        let payloads: BTreeMap<_, _> = payload_rows(&cluster.nodes[1].storage)
            .into_iter()
            .collect();
        let facts = payloads[&d].admission_digest();
        install_sync(
            &mut cluster,
            ballot(1, 2),
            vec![sync_entry(
                d,
                Phase::Accept,
                coord_consensus::NOTHING_ADMISSION,
            )],
        );
        // Decided under its facts, and pending: its payload is gone here.
        install_sync(
            &mut cluster,
            ballot(2, 2),
            vec![sync_entry(d, Phase::Commit, facts)],
        );
        let phase = |cluster: &Cluster| cluster.nodes[1].follower().table().phase_of(&d);
        assert!(
            phase(&cluster) < Some(Phase::Commit),
            "its payload is missing"
        );
        let next = if named {
            vec![sync_entry(d, Phase::Accept, facts)]
        } else {
            vec![]
        };
        install_sync(&mut cluster, ballot(3, 2), next);
        let expected = if named { Phase::Accept } else { Phase::Commit };
        let report = cluster.nodes[1].follower().report(ballot(4, 2));
        let [entry] = &report.entries[..] else {
            panic!("one entry: {report:?}");
        };
        assert_eq!(
            (entry.command, entry.phase, entry.admission, &entry.deps[..]),
            (d, expected, Some(facts), &[][..])
        );
        let effects = cluster.nodes[1].step(peer_event(
            r(2),
            ProtocolMessage::PayloadResponse {
                command: d,
                payload: payloads[&d].clone(),
            },
        ));
        cluster.handle(1, effects);
        if named {
            assert_eq!(phase(&cluster), Some(expected));
        } else {
            assert!(phase(&cluster) >= Some(expected));
        }
    }
}

/// #449 review: the payload that a pending commit waits for comes while the
/// next Sync's marker is being written. It binds the nothing accepted here to
/// the decided facts, which is no vote: once the marker is durable the command
/// is still accepted, under those facts, as that Sync has it.
#[test]
fn a_payload_that_binds_an_acceptance_while_a_marker_is_in_flight_leaves_it_carried() {
    let (mut f, d) = follower_with_x_promised(ballot(1, 2));
    let payload = payload_record(admission(1, 1).1);
    let facts = payload.admission_digest();
    let nothing = coord_consensus::NOTHING_ADMISSION;
    let promise = |b| {
        peer_event(
            r(2),
            ProtocolMessage::NewLeader {
                ballot: b,
                executed: ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            },
        )
    };
    let sync = |b, phase, admission| {
        peer_event(
            r(2),
            ProtocolMessage::Sync(SyncDecision {
                ballot: b,
                source_ballot: ballot(0, 0),
                entries: BTreeMap::from([(d, sync_entry(d, phase, admission))]),
                reproposed: BTreeSet::new(),
                counted: Default::default(),
                nothing: Default::default(),
            }),
        )
    };
    let held = |f: &Follower| {
        let record = f.table().record(&d).unwrap();
        (record.phase, record.payload)
    };
    drive_durable(&mut f, sync(ballot(1, 2), Phase::Accept, nothing));
    drive_durable(&mut f, promise(ballot(2, 2)));
    drive_durable(&mut f, sync(ballot(2, 2), Phase::Commit, facts));
    assert_eq!(held(&f), (Phase::Accept, Some(nothing)));
    let last = ballot(3, 2);
    drive_durable(&mut f, promise(last));
    let marker = f.step(sync(last, Phase::Accept, facts));
    let bound = f.step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: d,
            payload,
        },
    ));
    // Bound already, and the marker isn't durable yet.
    assert_eq!(held(&f), (Phase::Accept, Some(facts)));
    assert_eq!(durable_events(&marker).len(), 1);
    for event in durable_events(&marker)
        .into_iter()
        .chain(durable_events(&bound))
    {
        drive_durable(&mut f, event);
    }
    let report = f.report(ballot(4, 2));
    let reported: Vec<_> = report
        .entries
        .iter()
        .map(|e| (e.command, e.phase, e.admission))
        .collect();
    assert_eq!(reported, [(d, Phase::Accept, Some(facts))]);
}

/// A proposal of `d` under `admission` from the leader of `b`, with no
/// order.
fn propose(cluster: &mut Cluster, b: Ballot, d: CommandId, admission: Digest32) {
    let effects = cluster.nodes[1].step(peer_event(
        b.leader,
        ProtocolMessage::Proposal(coord_consensus::FastAck {
            replica: b.leader,
            ballot: b,
            command: d,
            deps: vec![],
            paths: Vec::new(),
            path: coord_consensus::empty_path(),
            admission,
            seqnum: Some(0),
        }),
    ));
    cluster.handle(1, effects);
}

/// task-d121, C2: a proposal of a nothing replaces what a voter accepted
/// below COMMIT under facts, with no payload to wait for and no
/// `AdmissionConflict`, and the payload row goes in the adoption's batch.
#[test]
fn a_nothing_proposal_replaces_an_acceptance_under_facts() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    let b = ballot(1, 2);
    install_sync(&mut cluster, b, vec![sync_entry(d, Phase::Accept, facts)]);
    propose(&mut cluster, b, d, coord_consensus::NOTHING_ADMISSION);
    assert!(cluster.nodes[1].follower_mut().take_rejections().is_empty());
    let record = cluster.nodes[1].follower().table().record(&d).unwrap();
    assert!(record.is_nothing(), "{record:?}");
    assert_eq!(record.phase, Phase::Accept);
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d),
        "the replaced record's payload row is gone"
    );
    assert!(
        dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, r)| *c == d && r.is_nothing()),
        "the nothing's row is durable"
    );
}

/// task-d121, C2 (#327 review): the Sync installation that replaces an
/// acceptance under facts with a nothing fails, so the facts' payload row
/// is still on disk while memory holds the nothing. The installation goes
/// again: its batch deletes that payload row too, as every batch writing
/// a nothing's row does. Before, only the first batch did, and the row
/// written again sat beside the facts' payload, which a restart recovers.
#[test]
fn a_nothing_whose_batch_failed_deletes_the_payload_row_when_written_again() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(d, Phase::Accept, facts)],
    );
    cluster.fail_payload_delete = Some(1);
    install_sync(
        &mut cluster,
        ballot(2, 2),
        vec![sync_entry(
            d,
            Phase::Accept,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    assert_eq!(
        cluster.fail_payload_delete, None,
        "the installation's batch deletes the payload row, and failed"
    );
    // The installation goes again at the next event that is not a
    // failure: the leader's announcement again, say.
    let executed = cluster.nodes[1].executed_through();
    let effects = cluster.nodes[1].step(peer_event(
        ballot(2, 2).leader,
        ProtocolMessage::NewLeader {
            ballot: ballot(2, 2),
            executed,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, effects);
    assert!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing()
    );
    assert!(
        dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, r)| *c == d && r.is_nothing()),
        "the nothing's row is written again"
    );
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d),
        "the nothing's row went to disk beside the facts' payload row"
    );
}

/// task-d121 (#327 review A1): as above, but the voter whose nothing's
/// batch failed wins the next ballot before any event resumes the
/// installation. Its record goes with it into leading, and the leader's
/// own batch writing the nothing's row deletes the facts' payload row, as
/// a follower's does. Before, a leader's row writes carried no deletion,
/// and the payload row sat beside the nothing for a restart to recover.
#[test]
fn a_nothing_whose_batch_failed_deletes_the_payload_row_when_its_voter_leads() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(d, Phase::Accept, facts)],
    );
    cluster.fail_payload_delete = Some(1);
    install_sync(
        &mut cluster,
        ballot(2, 2),
        vec![sync_entry(
            d,
            Phase::Accept,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    assert_eq!(
        cluster.fail_payload_delete, None,
        "the installation's batch deletes the payload row, and failed"
    );
    assert!(
        payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d),
        "the facts' payload row is still on disk"
    );
    // Every event resumes the follower's installation, and its batch goes
    // to disk first. That path is the test above; here it keeps failing,
    // so what lands is the leader's.
    cluster.fail_follower_payload_deletes = Some(1);
    cluster.campaign(1, ballot(3, 1));
    cluster.settle();
    assert!(
        dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, r)| *c == d && r.is_nothing()),
        "the leader wrote the nothing's row"
    );
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d),
        "the leader's row went to disk beside the facts' payload row"
    );
}

/// task-d121, C2b (#325): a submission of a command a voter holds as
/// nothing below COMMIT is neither refused nor admitted. A later ballot
/// can still recover its payload and commit it, so a refusal here would
/// tell the caller "refused" for a write that may take effect. Its
/// payload is not taken either. Once the nothing is committed, the same
/// submission is refused as `DecidedNothing`, which its collector takes
/// from this one voter as definite.
#[test]
fn a_submission_is_held_over_an_accepted_nothing_and_refused_over_a_committed_one() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Accept,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    let refused_to = |cluster: &Cluster| {
        cluster
            .frontend
            .iter()
            .filter_map(|(from, m)| match m {
                ProtocolMessage::Refused {
                    command, refusal, ..
                } if *command == d => Some((*from, *refusal)),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    cluster.frontend.clear();
    let _ = cluster.nodes[1].follower_mut().take_rejections();
    assert_eq!(cluster.admit_at(1, 1, &[1]), d);
    assert_eq!(
        cluster.nodes[1].follower_mut().take_rejections(),
        vec![FollowerRejection::HeldOverNothing(d)]
    );
    assert!(refused_to(&cluster).is_empty(), "held, not refused");
    let record = cluster.nodes[1].follower().table().record(&d).unwrap();
    assert!(record.is_nothing() && record.phase == Phase::Accept);
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d),
        "no payload row is written under the nothing"
    );

    install_sync(
        &mut cluster,
        ballot(2, 2),
        vec![sync_entry(
            d,
            Phase::Commit,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    cluster.frontend.clear();
    let _ = cluster.nodes[1].follower_mut().take_rejections();
    assert_eq!(cluster.admit_at(1, 1, &[1]), d);
    assert_eq!(
        cluster.nodes[1].follower_mut().take_rejections(),
        vec![FollowerRejection::DecidedNothing(d)]
    );
    assert_eq!(
        refused_to(&cluster),
        vec![(r(1), coord_consensus::SubmissionRefusal::DecidedNothing)]
    );
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d)
    );
}

/// #328's item 6: the tombstone of an executed nothing outlasts its
/// dependency row. A restart reads which commands of the history executed
/// as nothing from their executed rows (`coordd`'s `read_protocol`;
/// `executed_as` here), so a submission of one after its row is gone is
/// still refused as `DecidedNothing`, from this one voter, which its
/// collector takes as definite. Before, the tombstone was rebuilt only
/// from the dependency row, and the submission was answered `Forgotten`.
///
/// Control (by mutation): with the harness's `restore_nothing_history`
/// taken out, as `coordd` was, the restarted table holds D as history
/// but not as decided, and the test fails there.
#[test]
fn a_decided_nothing_is_refused_after_a_restart_past_its_dependency_row() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Commit,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    cluster.settle();
    assert!(
        executed_as_nothing(&cluster, 1, &d),
        "D executed as nothing"
    );
    // Its dependency row goes, as the history's trim takes it.
    cluster.crash(1);
    let row = dependency_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .map(|(_, r)| r)
        .expect("the nothing's row");
    let mut delete = coord_consensus::rows::dependency_update(epoch(), &d, &row).unwrap();
    delete.value = None;
    lose_row(&mut cluster.nodes[1].storage, delete);
    assert!(
        !dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d)
    );
    cluster.revive(1, quorum(ballot(1, 2)));
    assert!(
        cluster.nodes[1].follower().table().retired(&d),
        "D is history after the restart"
    );
    assert!(cluster.nodes[1].follower().table().decided_nothing(&d));

    cluster.frontend.clear();
    let _ = cluster.nodes[1].follower_mut().take_rejections();
    assert_eq!(cluster.admit_at(1, 1, &[1]), d);
    assert_eq!(
        cluster.nodes[1].follower_mut().take_rejections(),
        vec![FollowerRejection::DecidedNothing(d)]
    );
    let refusals: Vec<_> = cluster
        .frontend
        .iter()
        .filter_map(|(from, m)| match m {
            ProtocolMessage::Refused {
                command, refusal, ..
            } if *command == d => Some((*from, *refusal)),
            _ => None,
        })
        .collect();
    assert_eq!(
        refusals,
        vec![(r(1), coord_consensus::SubmissionRefusal::DecidedNothing)]
    );
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d),
        "the payload is not taken"
    );
}

/// task-d121, C5b (#315 review, #328's item 7): a retry before the
/// decision is held, not refused, at a leader holding the nothing at
/// ACCEPT and at a follower holding its marker at PRE-ACCEPT. Three
/// voters: `H` (r0) alone holds `D`'s payload, and `E` (r2) holds `X`
/// naming `D`.
///
/// - At `b2`, `A` (r1) selects from `{A, E}` with the rule on and makes
///   `D` a nothing re-proposal; only `A`'s own acceptance is durable. A
///   retry of `D` reaches `A`, leading: it is neither refused nor
///   admitted.
/// - `A` is cut off. At `b3`, `H` selects from `{H, E}` and re-proposes
///   `D` with its payload. `A` comes back and installs `b3`'s Sync while
///   the proposal to it is withheld: it holds `D`'s marker at PRE-ACCEPT,
///   and a second retry there is neither refused nor admitted.
/// - The proposal is delivered: `A` replaces the nothing, and `D` commits
///   with its payload at every voter. Neither retry was answered as
///   refused, no voter holds `D` as nothing, and `H` releases `D` with
///   its result.
///
/// **Control** (by mutation): with the gate off, `undecided_nothing`
/// answered as refused, the leader answers the first retry
/// `DecidedNothing` at ACCEPT and the test fails there; with the
/// follower's gate alone off, it fails at the second retry, at
/// PRE-ACCEPT. Either caller would hold a refusal the commit contradicts.
///
/// The state at `b1` is seeded as durable rows, each voter restarted on
/// them: driven by messages, `E` held `X` at PRE-ACCEPT naming no `D`.
#[test]
fn a_retry_before_the_decision_is_held_at_a_leader_and_a_follower_and_d_commits_with_its_payload() {
    let (h, a, e) = (0usize, 1usize, 2usize);
    let rules = coord_consensus::SelectionRules {
        leave_out_unheld: true,
        decide_nothing: true,
    };
    let refused = |cluster: &Cluster, d: CommandId| {
        cluster
            .frontend
            .iter()
            .filter(|(_, m)| matches!(m, ProtocolMessage::Refused { command, .. } if *command == d))
            .count()
    };
    let mut cluster = Cluster::new(3);
    // D and X as H takes them, with every frame from H cut: H holds both,
    // X naming D, on one key.
    cluster.cut = vec![(0, 1), (0, 2), (1, 0), (2, 0)];
    let d = cluster.admit_at(1, 1, &[h]);
    let x = cluster.admit_at(2, 1, &[h]);
    cluster.settle();
    let payloads = payload_rows(&cluster.nodes[h].storage);
    let payload = |c: CommandId| {
        payloads
            .iter()
            .find(|(p, _)| *p == c)
            .map(|(_, p)| p.clone())
            .expect("H holds the payload")
    };
    let (pd, px) = (payload(d), payload(x));
    // b1, led by H: its Sync keeps X at ACCEPT naming D, and re-proposes
    // D, which only H holds. Every voter holds X.
    let b1 = ballot(1, 0);
    let accepted = |deps: Vec<CommandId>, p: &coord_consensus::PayloadRecordV1| CommandRecord {
        phase: Phase::Accept,
        deps,
        keys: vec![coord_consensus::CONSERVATIVE_KEY.to_vec()],
        payload: Some(p.admission_digest()),
        paths: Vec::new(),
        synced_seq: Some(1),
        path: coord_consensus::empty_path(),
    };
    let sync1 = SyncDecision {
        ballot: b1,
        source_ballot: ballot(0, 0),
        entries: [(
            x,
            coord_consensus::SyncEntry {
                deps: vec![d],
                seqnum: 1,
                ..sync_entry(x, Phase::Accept, px.admission_digest())
            },
        )]
        .into(),
        reproposed: [d].into(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    for i in [h, a, e] {
        cluster.crash(i);
        let mut updates = vec![
            coord_consensus::rows::promise_update(
                epoch(),
                &coord_consensus::PromiseRecordV1 {
                    promised: b1,
                    synced: b1,
                },
            )
            .unwrap(),
            coord_consensus::rows::sync_update(
                epoch(),
                &coord_consensus::rows::SyncRecordV1 {
                    decision: sync1.clone(),
                },
            )
            .unwrap(),
            coord_consensus::rows::dependency_update(epoch(), &x, &accepted(vec![d], &px)).unwrap(),
            coord_consensus::rows::payload_update(&x, &px).unwrap(),
        ];
        if i == h {
            updates.push(
                coord_consensus::rows::dependency_update(epoch(), &d, &accepted(vec![], &pd))
                    .unwrap(),
            );
            updates.push(coord_consensus::rows::payload_update(&d, &pd).unwrap());
        }
        let barrier = BarrierId {
            node_generation: ReplicaIncarnation::new(1).unwrap(),
            boot_id: BootId([0x5e; 16]),
            sequence: 1,
        };
        cluster.nodes[i].storage.submit(PersistBatch {
            barrier,
            base: None,
            updates,
        });
        cluster.nodes[i].storage.complete(barrier).unwrap();
        cluster.revive(i, quorum(b1));
    }
    cluster.cut.clear();
    // A fetches nothing it lacks: D's payload stays at H alone.
    cluster.no_fetch = vec![a, e];
    assert!(cluster.nodes[e].follower().table().record(&d).is_none());
    assert!(cluster.nodes[a].follower().table().record(&d).is_none());

    // b2: H is cut off. A campaigns from {A, E} with the rule on, and no
    // proposal of A's reaches E.
    cluster.cut = vec![(0, 1), (1, 0), (0, 2), (2, 0)];
    cluster.drop_proposals = vec![(1, 2)];
    cluster.nodes[a].follower_mut().set_selection_rules(rules);
    let b2 = ballot(2, 1);
    cluster.campaign(a, b2);
    cluster.settle();
    if let Some(Role::Follower(f)) = cluster.nodes[a].role.as_mut() {
        let effects = f.end_report_wait();
        cluster.handle(a, effects);
        cluster.settle();
    }
    let Some(Role::Leader(l)) = cluster.nodes[a].role.as_mut() else {
        panic!("A did not lead b2");
    };
    let record = l.table().record(&d).cloned();
    assert!(
        record
            .as_ref()
            .is_some_and(|r| r.is_nothing() && r.phase == Phase::Accept),
        "A holds D's nothing at ACCEPT: {record:?}"
    );
    // The first retry reaches A, leading.
    let _ = l.take_rejections();
    cluster.frontend.clear();
    assert_eq!(cluster.admit_at(1, 1, &[a]), d);
    let Some(Role::Leader(l)) = cluster.nodes[a].role.as_mut() else {
        panic!("A stopped leading");
    };
    assert_eq!(
        l.take_rejections(),
        vec![coord_consensus::Rejection::HeldOverNothing(d)]
    );
    assert_eq!(refused(&cluster, d), 0, "held at ACCEPT, not refused");
    assert!(
        cluster.nodes[e]
            .follower()
            .table()
            .record(&d)
            .is_none_or(|r| r.phase < Phase::Accept),
        "only A's own acceptance of the nothing"
    );

    // b3: A is cut off, and H, restarted as a follower, campaigns from
    // {H, E} with the rule on.
    cluster.cut = vec![(1, 0), (0, 1), (1, 2), (2, 1)];
    cluster.drop_proposals.clear();
    cluster.crash(h);
    cluster.revive(h, quorum(ballot(0, 0)));
    cluster.nodes[h].follower_mut().set_selection_rules(rules);
    let b3 = ballot(3, 0);
    cluster.campaign(h, b3);
    cluster.settle();
    if let Some(Role::Follower(f)) = cluster.nodes[h].role.as_mut() {
        let effects = f.end_report_wait();
        cluster.handle(h, effects);
        cluster.settle();
    }
    let Some(Role::Leader(l)) = cluster.nodes[h].role.as_ref() else {
        panic!("H did not lead b3");
    };
    let record = l.table().record(&d).cloned();
    assert!(
        record.as_ref().is_some_and(|r| !r.is_nothing()),
        "H re-proposes D with its payload: {record:?}"
    );

    // A comes back and installs b3's Sync; the proposal of D, and what
    // would tell it D's decision, are withheld.
    cluster.cut.clear();
    cluster.drop_proposals = vec![(0, 1)];
    cluster.drop_committed = vec![(0, 1)];
    cluster.settle_resending(3);
    let record = cluster.nodes[a].follower().table().record(&d).cloned();
    assert!(
        record
            .as_ref()
            .is_some_and(|r| r.is_nothing() && r.phase == Phase::PreAccept),
        "A holds D's marker at PRE-ACCEPT: {record:?}"
    );
    // The second retry reaches A there.
    let _ = cluster.nodes[a].follower_mut().take_rejections();
    assert_eq!(cluster.admit_at(1, 1, &[a]), d);
    assert_eq!(
        cluster.nodes[a].follower_mut().take_rejections(),
        vec![FollowerRejection::HeldOverNothing(d)]
    );
    assert_eq!(refused(&cluster, d), 0, "held at PRE-ACCEPT, not refused");

    // The proposal is delivered: D commits with its payload everywhere,
    // no retry was refused, and H releases D with its result.
    cluster.drop_proposals.clear();
    cluster.drop_committed.clear();
    cluster.no_fetch.clear();
    cluster.settle_resending(5);
    assert_eq!(refused(&cluster, d), 0, "no refusal the commit contradicts");
    // Each voter executed D with its payload: the machine's own choice of
    // apply path, read as it executed (Astra on #340). The harness's
    // outcome is the same for both paths, so the release alone can't tell.
    for (i, name) in [(a, "A"), (h, "H"), (e, "E")] {
        let as_nothing: Vec<bool> = cluster.nodes[i]
            .executed_as
            .iter()
            .filter(|(c, _)| *c == d)
            .map(|(_, n)| *n)
            .collect();
        assert_eq!(
            as_nothing,
            vec![false],
            "{name} executed D once, with its payload"
        );
    }
    for (i, name) in [(a, "A"), (e, "E")] {
        let table = cluster.nodes[i].follower().table();
        let record = table.record(&d).cloned();
        assert!(
            !table.decided_nothing(&d) && record.as_ref().is_none_or(|r| !r.is_nothing()),
            "{name} holds D as nothing: {record:?}"
        );
    }
    // H's release carries D's own execution: the harness's outcome for D
    // (Gemini on #340).
    assert!(
        cluster.nodes[h].released.iter().any(|r| {
            r.established().command() == d && r.established().result_digest() == Digest32(d.0.0)
        }),
        "H released D with its outcome"
    );
    let Some(Role::Leader(l)) = cluster.nodes[h].role.as_ref() else {
        panic!("H stopped leading");
    };
    assert!(
        !l.table().decided_nothing(&d),
        "D decided with its payload: {:?}",
        l.table().record(&d)
    );
}

/// task-d121, C2b (#325): the same at a leader. A voter holding a
/// committed nothing wins a campaign; a submission of the command to it
/// as the leader is refused as `DecidedNothing`, and nothing is proposed.
#[test]
fn a_leader_refuses_a_submission_of_a_decided_nothing() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Commit,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    cluster.campaign(1, ballot(2, 1));
    cluster.settle_resending(3);
    let Some(Role::Leader(l)) = cluster.nodes[1].role.as_mut() else {
        panic!("r1 did not lead");
    };
    assert!(l.table().decided_nothing(&d), "{:?}", l.table().record(&d));
    let _ = l.take_rejections();
    cluster.frontend.clear();
    assert_eq!(cluster.admit_at(1, 1, &[1]), d);
    let Some(Role::Leader(l)) = cluster.nodes[1].role.as_mut() else {
        panic!("r1 did not lead");
    };
    let rejections = l.take_rejections();
    assert_eq!(
        rejections,
        vec![coord_consensus::Rejection::DecidedNothing(d)]
    );
    assert!(
        cluster.frontend.iter().any(|(from, m)| *from == r(1)
            && matches!(
                m,
                ProtocolMessage::Refused {
                    command,
                    refusal: coord_consensus::SubmissionRefusal::DecidedNothing,
                    ..
                } if *command == d
            )),
        "{:?}",
        cluster.frontend
    );
}

/// task-d121, C2: a voter that holds nothing of a command adopts a
/// proposal of a nothing for it at once.
#[test]
fn a_nothing_proposal_is_adopted_with_nothing_held() {
    let mut cluster = Cluster::new(3);
    let d = CommandId(Digest32([0xd1; 32]));
    let b = ballot(1, 2);
    install_sync(&mut cluster, b, vec![]);
    propose(&mut cluster, b, d, coord_consensus::NOTHING_ADMISSION);
    let record = cluster.nodes[1].follower().table().record(&d).unwrap();
    assert!(record.is_nothing(), "{record:?}");
    assert_eq!(record.phase, Phase::Accept);
    assert!(
        dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, r)| *c == d && r.is_nothing())
    );
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d)
    );
}

/// task-d121, C2: a voter holding a command committed under facts that
/// meets a proposal of it as nothing holds two decisions of one command,
/// and stops.
#[test]
fn a_nothing_proposal_over_a_commit_under_facts_stops() {
    let mut cluster = Cluster::new(3);
    cluster.no_execute = vec![1];
    let d = cluster.admit(1, 1);
    cluster.settle();
    let facts = cluster.nodes[1]
        .follower()
        .table()
        .record(&d)
        .unwrap()
        .payload
        .unwrap();
    let b = ballot(1, 2);
    install_sync(&mut cluster, b, vec![sync_entry(d, Phase::Commit, facts)]);
    propose(&mut cluster, b, d, coord_consensus::NOTHING_ADMISSION);
    let rejections = cluster.nodes[1].follower_mut().take_rejections();
    assert!(
        rejections.iter().any(|r| matches!(
            r,
            FollowerRejection::IncompatibleAdmission { command, selected, .. }
                if *command == d && *selected == coord_consensus::NOTHING_ADMISSION
        )),
        "{rejections:?}"
    );
    assert_eq!(cluster.nodes[1].follower().halted(), Some(d));
    assert_eq!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .payload,
        Some(facts)
    );
}

/// A cluster in which node 1 executed and retired `X` and forgot its
/// payload, with no Sync since: what `X` was executed under is only in
/// its durable dependency row (task-d121).
fn retired_and_forgotten() -> (Cluster, CommandId, Digest32) {
    let mut cluster = Cluster::with_capacity(41, 4);
    let x = cluster.admit(1, 1);
    let held = facts_of(&cluster.nodes[1], &x).expect("its payload row");
    for s in 2..16u64 {
        cluster.admit(s, s as u8);
        cluster.settle();
    }
    let f = cluster.nodes[1].follower();
    assert!(f.table().record(&x).is_none(), "X is retired");
    assert_eq!(f.table().phase_of(&x), Some(Phase::Executed));
    assert!(f.payload(&x).is_none(), "X's payload is forgotten");
    (cluster, x, held)
}

/// task-d121, C2: a voter handed a nothing for a command it executed and
/// retired, past the payload it kept, reads its dependency row before the
/// entry installs, and stops on the second decision.
#[test]
fn a_nothing_for_a_command_retired_past_its_payload_stops_after_the_row_read() {
    let (mut cluster, x, held) = retired_and_forgotten();
    let rejections = install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            x,
            Phase::Commit,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    assert!(
        rejections.contains(&FollowerRejection::IncompatibleAdmission {
            command: x,
            held,
            selected: coord_consensus::NOTHING_ADMISSION,
        }),
        "{rejections:?}"
    );
    assert_eq!(cluster.nodes[1].follower().halted(), Some(x));
}

/// task-d121, C2: the same for a proposal of the nothing.
#[test]
fn a_nothing_proposal_for_a_command_retired_past_its_payload_stops() {
    let (mut cluster, x, held) = retired_and_forgotten();
    let b = ballot(1, 2);
    install_sync(&mut cluster, b, vec![]);
    propose(&mut cluster, b, x, coord_consensus::NOTHING_ADMISSION);
    let rejections = cluster.nodes[1].follower_mut().take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::IncompatibleAdmission {
            command: x,
            held,
            selected: coord_consensus::NOTHING_ADMISSION,
        }),
        "{rejections:?}"
    );
    assert_eq!(cluster.nodes[1].follower().halted(), Some(x));
}

/// task-d121, C2: under the facts it was executed under, the retired
/// command's entry installs as before, after the read.
#[test]
fn a_retired_commands_entry_under_its_own_facts_passes_after_the_row_read() {
    let (mut cluster, x, held) = retired_and_forgotten();
    let rejections = install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(x, Phase::Commit, held)],
    );
    assert!(rejections.is_empty(), "{rejections:?}");
    assert_eq!(cluster.nodes[1].follower().halted(), None);
    assert!(
        cluster.nodes[1]
            .follower()
            .executed_rows_wanted()
            .is_empty()
    );
}

/// task-d121, C2: a payload arriving for a command this voter holds as
/// nothing, with nothing waiting on facts, is not taken: no payload row is
/// written under a nothing.
///
/// A nothing a Sync carried is refused by the selection's named
/// admission (task-d14), kept past installation and resumed at a
/// restart, before the nothing's own check is reached. One adopted from a
/// proposal is named by no selection: after a restart its record is its
/// row alone, and only the nothing's own check in `on_payload` stands
/// between its payload and a payload row (#327 review).
#[test]
fn a_late_payload_for_a_nothing_writes_no_payload_row() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let e = cluster.admit_at(2, 2, &[1]);
    let payload_of = |cluster: &Cluster, c: CommandId| {
        payload_rows(&cluster.nodes[1].storage)
            .into_iter()
            .find(|(x, _)| *x == c)
            .expect("the submission's payload row")
            .1
    };
    let payload = payload_of(&cluster, d);
    let payload_e = payload_of(&cluster, e);
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Accept,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    propose(
        &mut cluster,
        ballot(1, 2),
        e,
        coord_consensus::NOTHING_ADMISSION,
    );
    let effects = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: d,
            payload: payload.clone(),
        },
    ));
    cluster.handle(1, effects);
    assert!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing()
    );
    assert!(cluster.nodes[1].follower().payload(&d).is_none());
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d)
    );

    // Restarted: each nothing is its dependency row. The resumed Sync
    // names D's; nothing names E's.
    cluster.crash(1);
    cluster.revive(1, quorum(ballot(1, 2)));
    for (c, payload) in [(d, payload), (e, payload_e)] {
        assert!(
            cluster.nodes[1]
                .follower()
                .table()
                .record(&c)
                .unwrap()
                .is_nothing()
        );
        let effects = cluster.nodes[1].step(peer_event(
            r(2),
            ProtocolMessage::PayloadResponse {
                command: c,
                payload,
            },
        ));
        cluster.handle(1, effects);
        assert!(
            cluster.nodes[1]
                .follower()
                .table()
                .record(&c)
                .unwrap()
                .is_nothing()
        );
        assert!(cluster.nodes[1].follower().payload(&c).is_none());
        assert!(
            !payload_rows(&cluster.nodes[1].storage)
                .iter()
                .any(|(x, _)| *x == c),
            "a payload row under the nothing after the restart"
        );
    }
}

/// task-d121, C2: a candidate whose selection carries a command as
/// nothing, which it holds nothing of, binds the selection: there is no
/// payload to fetch, and no voter could serve one.
#[test]
fn a_candidate_binds_a_selection_carrying_a_nothing_without_its_payload() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    install_sync(
        &mut cluster,
        ballot(1, 2),
        vec![sync_entry(
            d,
            Phase::Accept,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    assert_eq!(cluster.nodes[2].follower().table().phase_of(&d), None);
    // The candidate's quorum is itself and the voter holding the nothing.
    cluster.cut = vec![(0, 2), (2, 0)];
    cluster.campaign(2, ballot(2, 2));
    cluster.settle();
    let decision = sync_rows(&cluster.nodes[2].storage)
        .into_iter()
        .find(|s| s.ballot == ballot(2, 2))
        .expect("the selection is bound");
    assert_eq!(
        decision.entries.get(&d).and_then(|e| e.admission),
        Some(coord_consensus::NOTHING_ADMISSION),
        "{decision:?}"
    );
}

/// Apply `delete`, a row's deletion, to a stopped node's durable rows.
fn lose_row(storage: &mut StorageModel, delete: coord_core::effect::StoreUpdate) {
    let barrier = BarrierId {
        node_generation: ReplicaIncarnation::new(1).unwrap(),
        boot_id: BootId([0x6d; 16]),
        sequence: 1,
    };
    storage.submit(PersistBatch {
        barrier,
        base: None,
        updates: vec![delete],
    });
    storage.complete(barrier).unwrap();
}

/// What a candidate has of D from an earlier ballot that its table does not
/// hold yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Older {
    /// The last Sync it installed has D as nothing.
    NothingInSync,
    /// It holds a proposal of D as nothing, in that Sync's ballot.
    NothingHeld,
    /// The last Sync it installed has D under facts no later ballot names.
    FactsInSync,
    /// The same, with no dependency to wait for but the payload.
    FactsInSyncFirst,
    /// The last Sync it installed has D under the facts of the later ballot.
    /// A crash lost the payload of its own record of D, and left its row.
    SameFactsInSync,
    /// The same, but the Sync has D under the facts of the candidate's record.
    OwnFactsInSync,
}

impl Older {
    /// Whether a crash lost the payload of the candidate's record of D.
    fn payload_lost(self) -> bool {
        matches!(self, Older::SameFactsInSync | Older::OwnFactsInSync)
    }
}

/// task-d121 (Gemini on #487): a candidate still has D as nothing, or under
/// facts since given up, from an earlier ballot, behind a dependency it lacks.
/// Its table has no record of D, or one under other facts. Its own selection,
/// from a voter of a later ballot, carries D. The payload it asks for is taken
/// when it comes, and the selection is bound. Dropped at every answer for the
/// older ballot's sake, it was asked for again, and the campaign never bound.
#[test]
fn a_candidate_takes_the_payload_its_selection_needs_over_an_older_ballots() {
    for older in [
        Older::NothingInSync,
        Older::NothingHeld,
        Older::FactsInSync,
        Older::FactsInSyncFirst,
        Older::SameFactsInSync,
        Older::OwnFactsInSync,
    ] {
        for other_facts in [false, true] {
            for reproposed in [false, true] {
                let case = (older, other_facts, reproposed);
                let mut cluster = Cluster::new(3);
                cluster.cut = (0..3u8)
                    .flat_map(|a| (0..3u8).map(move |b| (a, b)))
                    .filter(|(a, b)| a != b)
                    .collect();
                let d = cluster.admit_presented(1, 1, &[2], 9);
                if other_facts {
                    cluster.admit_presented(1, 1, &[1], 10);
                }
                // Only voter 0 has E, which D is ordered after.
                let e = cluster.admit_at(2, 2, &[0]);
                let x = cluster.admit_at(3, 3, &[1, 2]);
                cluster.settle();
                let facts = facts_of(&cluster.nodes[2], &d).unwrap();
                let facts_x = facts_of(&cluster.nodes[2], &x).unwrap();

                // The candidate's last ballot.
                let b1 = ballot(1, 0);
                match older {
                    Older::NothingHeld => {
                        // Re-proposed, so its record is kept.
                        let again = BTreeSet::from([d]);
                        install_sync_reproposing(&mut cluster, b1, vec![], again);
                        let effects = cluster.nodes[1].step(peer_event(
                            b1.leader,
                            ProtocolMessage::Proposal(coord_consensus::FastAck {
                                replica: b1.leader,
                                ballot: b1,
                                command: d,
                                deps: vec![e],
                                paths: Vec::new(),
                                path: coord_consensus::empty_path(),
                                admission: coord_consensus::NOTHING_ADMISSION,
                                seqnum: Some(1),
                            }),
                        ));
                        cluster.handle(1, effects);
                    }
                    _ => {
                        let named = match older {
                            Older::NothingInSync => coord_consensus::NOTHING_ADMISSION,
                            Older::SameFactsInSync => facts,
                            Older::OwnFactsInSync => {
                                facts_of(&cluster.nodes[1], &d).unwrap_or(facts)
                            }
                            _ => Digest32([7; 32]),
                        };
                        let mut entry = sync_entry(d, Phase::Accept, named);
                        if older != Older::FactsInSyncFirst {
                            entry.deps = vec![e];
                        }
                        let again = BTreeSet::from([e]);
                        install_sync_reproposing(&mut cluster, b1, vec![entry], again);
                        if older.payload_lost() {
                            cluster.crash(1);
                            lose_row(
                                &mut cluster.nodes[1].storage,
                                coord_consensus::rows::payload_delete(&d),
                            );
                            cluster.revive(1, quorum(b1));
                        }
                    }
                }
                let table = cluster.nodes[1].follower().table();
                let held = table.record(&d).and_then(|r| r.payload);
                assert_ne!(held, Some(coord_consensus::NOTHING_ADMISSION), "{case:?}");
                assert_eq!(held.is_some(), other_facts, "{case:?}");

                // A later ballot, which only voter 2 synchronized with, has D
                // with facts: as an entry, or as a dependency of X.
                let b2 = ballot(2, 0);
                let mut after = sync_entry(x, Phase::Accept, facts_x);
                after.deps = vec![d];
                if reproposed {
                    install_sync_at(&mut cluster, 2, b2, vec![after], BTreeSet::from([d]));
                } else {
                    let first = sync_entry(d, Phase::Accept, facts);
                    install_sync_at(&mut cluster, 2, b2, vec![first, after], BTreeSet::new());
                }

                let b3 = ballot(3, 1);
                cluster.cut = vec![(0, 1), (1, 0), (0, 2), (2, 0)];
                let f = cluster.nodes[1].follower_mut();
                f.set_selection_rules(DECIDE_NOTHING);
                f.set_report_wait(false);
                cluster.campaign(1, b3);
                cluster.settle();
                assert!(
                    matches!(cluster.nodes[1].role, Some(Role::Leader(_))),
                    "{case:?}: the selection is bound and the candidate leads"
                );
                let bound = sync_rows(&cluster.nodes[1].storage)
                    .into_iter()
                    .find(|s| s.ballot == b3)
                    .expect("the selection is bound");
                let named = bound.entries.get(&d).and_then(|e| e.admission);
                assert_eq!(named, (!reproposed).then_some(facts), "{case:?}");
                assert_eq!(bound.reproposed.contains(&d), reproposed, "{case:?}");
                let written = payload_rows(&cluster.nodes[1].storage)
                    .into_iter()
                    .find(|(c, _)| *c == d)
                    .map(|(_, p)| p.admission_digest());
                // Only a selection that names no facts keeps the voter's own.
                let own = reproposed && other_facts && !older.payload_lost();
                assert_eq!(written == Some(facts), !own, "{case:?}");
                assert!(written.is_some(), "{case:?}");
            }
        }
    }
}

/// A candidate accepted D in an older ballot and lost its payload. The only
/// payload left is at voter 2, under other facts, and the selection only
/// proposes D again (Astra on #487). It can't take that one: its next report
/// would give an acceptance that never was. Each campaign it was due raised
/// the ballot, and voter 2 waited for it anew. It holds the first one back,
/// with its acceptance as it was, and voter 2 leads. Where voter 2 is lost too,
/// the next goes ahead. Where voter 2 has the payload that the candidate
/// accepted, the candidate takes it and leads.
#[test]
fn a_candidate_that_can_take_no_copy_of_what_it_accepted_lets_another_lead() {
    // Whether the rule is on, voter 2 has the payload accepted, and it is lost.
    for (ruled, same, alone) in [
        (false, false, false),
        (false, false, true),
        (false, true, false),
        (true, false, false),
        (true, true, false),
    ] {
        let mut cluster = Cluster::new(3);
        cluster.cut = (0..3u8)
            .flat_map(|a| (0..3u8).map(move |b| (a, b)))
            .filter(|(a, b)| a != b)
            .collect();
        let d = cluster.admit_presented(1, 1, &[2], 9);
        cluster.admit_presented(1, 1, &[1], if same { 9 } else { 10 });
        let x = cluster.admit_at(3, 3, &[1, 2]);
        cluster.settle();
        let own = facts_of(&cluster.nodes[1], &d).unwrap();
        let other = facts_of(&cluster.nodes[2], &d).unwrap();
        let facts_x = facts_of(&cluster.nodes[2], &x).unwrap();
        assert_eq!(own == other, same);

        let b1 = ballot(1, 0);
        let accepted = sync_entry(d, Phase::Accept, own);
        install_sync_at(&mut cluster, 1, b1, vec![accepted], BTreeSet::from([x]));
        cluster.crash(1);
        let lost = coord_consensus::rows::payload_delete(&d);
        lose_row(&mut cluster.nodes[1].storage, lost);
        cluster.revive(1, quorum(b1));
        let mut after = sync_entry(x, Phase::Accept, facts_x);
        after.deps = vec![d];
        let again = BTreeSet::from([d]);
        install_sync_at(&mut cluster, 2, ballot(2, 0), vec![after], again);

        // Only its own asks: the runtime would ask again for as long as the
        // campaign waits.
        cluster.no_fetch = vec![1];
        cluster.cut = vec![(0, 1), (1, 0), (0, 2), (2, 0)];
        for i in [1, 2] {
            let f = cluster.nodes[i].follower_mut();
            if ruled {
                f.set_selection_rules(DECIDE_NOTHING);
            }
            f.set_report_wait(false);
        }
        let b3 = ballot(3, 1);
        cluster.campaign(1, b3);
        cluster.settle();
        let leads = |cluster: &Cluster, i: usize| {
            let role = &cluster.nodes[i].role;
            matches!(role, Some(Role::Leader(_)))
        };
        assert_eq!(leads(&cluster, 1), same);
        if same {
            continue;
        }
        let f = cluster.nodes[1].follower_mut();
        f.take_rejections();
        assert!(f.campaign(ballot(4, 1)).is_empty());
        let unsupplied = FollowerRejection::Unsupplied { command: d };
        assert_eq!(f.take_rejections(), [unsupplied]);
        assert_eq!(f.campaign_state().map(|c| c.ballot()), Some(b3));
        assert_eq!(f.missing_payloads(), [d]);
        let record = f.table().record(&d).unwrap();
        assert_eq!((record.phase, record.payload), (Phase::Accept, Some(own)));

        if alone {
            let raised = ballot(4, 1);
            assert!(!f.campaign(raised).is_empty());
            assert_eq!(f.campaign_state().map(|c| c.ballot()), Some(raised));
            continue;
        }

        cluster.no_fetch.clear();
        cluster.campaign(2, ballot(5, 2));
        cluster.settle();
        assert!(leads(&cluster, 2));
        let f = cluster.nodes[1].follower();
        assert_eq!(f.table().record(&d).unwrap().payload, Some(other));
        assert!(f.payload(&d).is_some());
    }
}

/// Voter 1 of three, which voted for D under facts of its own, and then X. With
/// it D and X, D's payload as voter 2 took it, and X's facts. A crash can have
/// lost voter 1's own payload of D.
fn voter_of_d_under_other_facts(
    lost: bool,
) -> (
    Follower,
    CommandId,
    CommandId,
    coord_consensus::PayloadRecordV1,
    Digest32,
) {
    let mut cluster = Cluster::new(3);
    cluster.cut = (0..3u8)
        .flat_map(|a| (0..3u8).map(move |b| (a, b)))
        .filter(|(a, b)| a != b)
        .collect();
    let d = cluster.admit_presented(1, 1, &[2], 9);
    cluster.admit_presented(1, 1, &[1], 10);
    let x = cluster.admit_at(3, 3, &[1, 2]);
    cluster.settle();
    let facts_x = facts_of(&cluster.nodes[2], &x).unwrap();
    let mut held = payload_rows(&cluster.nodes[2].storage).into_iter();
    let payload = held.find(|(c, _)| *c == d).unwrap().1;
    if lost {
        cluster.crash(1);
        let lost = coord_consensus::rows::payload_delete(&d);
        lose_row(&mut cluster.nodes[1].storage, lost);
        cluster.revive(1, quorum(ballot(0, 0)));
    }
    let Some(Role::Follower(f)) = cluster.nodes[1].role.take() else {
        panic!("a follower");
    };
    let record = f.table().record(&d).unwrap();
    assert_eq!(record.phase, Phase::PreAccept);
    assert_ne!(record.payload, Some(payload.admission_digest()));
    assert_ne!(record.path, coord_consensus::demoted_path());
    (f, d, x, payload, facts_x)
}

/// A payload of D under other facts than voter 1 voted for replaces its own:
/// the row written keeps its order and its path. Demoted, it would no longer
/// say to a selection what D follows (`recovery`,
/// `a_demoted_record_hides_what_a_fast_vote_waits_on`).
fn takes_other_facts_in_its_order(
    f: &mut Follower,
    d: CommandId,
    payload: coord_consensus::PayloadRecordV1,
) {
    let facts = payload.admission_digest();
    let path = f.table().record(&d).unwrap().path;
    let answer = ProtocolMessage::PayloadResponse {
        command: d,
        payload,
    };
    let taken = f.step(peer_event(r(2), answer));
    let row = &rows_written(&taken).0[&d];
    assert_eq!((row.phase, row.payload), (Phase::PreAccept, Some(facts)));
    assert_eq!(row.path, path);
}

/// A follower holds the leader's proposal of D under other facts than it voted
/// for, behind a dependency it lacks, and takes the leader's payload (Gemini
/// on #487).
#[test]
fn a_payload_taken_under_other_facts_for_a_held_proposal_keeps_its_order() {
    let (mut f, d, _, payload, _) = voter_of_d_under_other_facts(false);
    let proposal = coord_consensus::FastAck {
        replica: r(0),
        ballot: ballot(0, 0),
        command: d,
        deps: vec![admission(2, 2).0],
        paths: Vec::new(),
        path: coord_consensus::empty_path(),
        admission: payload.admission_digest(),
        seqnum: Some(1),
    };
    f.step(peer_event(r(0), ProtocolMessage::Proposal(proposal)));
    assert!(f.missing_payloads().contains(&d));
    takes_other_facts_in_its_order(&mut f, d, payload);
}

/// The same for a candidate that takes the only copy left of a command its
/// selection proposes again (review of #487).
#[test]
fn a_payload_taken_under_other_facts_for_a_selection_keeps_its_order() {
    let (mut f, d, x, payload, facts_x) = voter_of_d_under_other_facts(true);
    // D is only what X is ordered after.
    let entries = vec![
        coord_consensus::ReportEntry {
            admission: Some(facts_x),
            ..accepted_entry(x, &[d])
        },
        coord_consensus::ReportEntry {
            phase: Phase::PreAccept,
            admission: Some(payload.admission_digest()),
            path: coord_consensus::demoted_path(),
            ..accepted_entry(d, &[])
        },
    ];
    campaign_with_report(&mut f, ballot(1, 0), ballot(2, 1), entries);
    let campaign = f.campaign_state().expect("campaigning");
    let decision = campaign.decision().expect("selected");
    assert!(decision.reproposed.contains(&d), "{decision:?}");
    assert_eq!(f.missing_payloads(), [d]);
    takes_other_facts_in_its_order(&mut f, d, payload);
}

/// task-d121, C2: a command adopted as nothing from a proposal is not
/// asked for as a missing payload, and a payload for it arriving late is
/// not taken: no payload row is written under a nothing.
#[test]
fn an_adopted_nothing_asks_for_no_payload_and_takes_none() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .expect("the submission's payload row");
    let b = ballot(1, 2);
    install_sync(&mut cluster, b, vec![]);
    propose(&mut cluster, b, d, coord_consensus::NOTHING_ADMISSION);
    assert!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing()
    );
    assert!(
        cluster.nodes[1].follower().missing_payloads().is_empty(),
        "{:?}",
        cluster.nodes[1].follower().missing_payloads()
    );
    let effects = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: d,
            payload,
        },
    ));
    cluster.handle(1, effects);
    assert!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing()
    );
    assert!(
        !payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, _)| *c == d)
    );
}

/// task-d121, C2: a proposal under facts over a nothing held below
/// COMMIT fetches the payload and rebinds on its first arrival.
#[test]
fn a_proposal_under_facts_over_a_nothing_rebinds_on_the_payload() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    let b = ballot(1, 2);
    install_sync(&mut cluster, b, vec![]);
    propose(&mut cluster, b, d, coord_consensus::NOTHING_ADMISSION);
    // The next ballot re-proposes D: the nothing stays, demoted, until
    // its proposal.
    let b2 = ballot(2, 2);
    install_sync_reproposing(&mut cluster, b2, vec![], BTreeSet::from([d]));
    assert!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing()
    );
    propose(&mut cluster, b2, d, facts);
    assert_eq!(cluster.nodes[1].follower().missing_payloads(), vec![d]);
    let effects = cluster.nodes[1].step(peer_event(
        r(2),
        ProtocolMessage::PayloadResponse {
            command: d,
            payload,
        },
    ));
    cluster.handle(1, effects);
    let record = cluster.nodes[1].follower().table().record(&d).unwrap();
    assert_eq!(record.payload, Some(facts), "{record:?}");
    assert!(cluster.nodes[1].follower().missing_payloads().is_empty());
}

/// task-d121 (#328 review): a rebind over a durable nothing whose batch
/// fails leaves the facts in memory and the marker on disk. The payload's
/// next writer, the next event that is not a failure, writes the facts'
/// dependency row before it: a payload row alone is refused by the store
/// at every attempt, and at every replay of the journal after a restart.
/// The cluster's storage refuses it as the store does.
#[test]
fn a_failed_rebind_over_a_nothing_writes_the_facts_row_before_the_payload_again() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    let b = ballot(1, 2);
    install_sync(&mut cluster, b, vec![]);
    propose(&mut cluster, b, d, coord_consensus::NOTHING_ADMISSION);
    assert!(
        dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, r)| *c == d && r.is_nothing()),
        "the nothing is durable"
    );
    let b2 = ballot(2, 2);
    install_sync_reproposing(&mut cluster, b2, vec![], BTreeSet::from([d]));
    // The rebind's batch, the facts' row and payload, fails, and so does
    // the adoption's after it, the facts' row alone: the marker stays the
    // newest durable row.
    cluster.fail_payload_put = Some(1);
    cluster.fail_row_of = Some((1, d));
    let effects = cluster.nodes[1].step(peer_event(
        b2.leader,
        ProtocolMessage::RelayedProposal {
            vote: coord_consensus::FastAck {
                replica: b2.leader,
                ballot: b2,
                command: d,
                deps: vec![],
                paths: Vec::new(),
                path: coord_consensus::empty_path(),
                admission: facts,
                seqnum: Some(0),
            },
            payload,
        },
    ));
    cluster.handle(1, effects);
    assert_eq!(cluster.fail_payload_put, None, "the rebind's batch failed");
    assert_eq!(cluster.fail_row_of, None, "the adoption's batch failed");
    assert!(
        dependency_rows(&cluster.nodes[1].storage)
            .iter()
            .rev()
            .find(|(c, _)| *c == d)
            .is_some_and(|(_, r)| r.is_nothing()),
        "the marker is still the newest durable row"
    );
    assert_eq!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .payload,
        Some(facts),
        "memory holds the facts"
    );
    // The next event that is not a failure: the leader's announcement.
    let executed = cluster.nodes[1].executed_through();
    let effects = cluster.nodes[1].step(peer_event(
        b2.leader,
        ProtocolMessage::NewLeader {
            ballot: b2,
            executed,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(1, effects);
    let rows = dependency_rows(&cluster.nodes[1].storage);
    let durable = rows.iter().rev().find(|(c, _)| *c == d).expect("a row");
    assert_eq!(durable.1.payload, Some(facts), "{:?}", durable.1);
    assert!(
        payload_rows(&cluster.nodes[1].storage)
            .iter()
            .any(|(c, p)| *c == d && p.admission_digest() == facts),
        "the facts' payload row is durable"
    );
}

/// task-d121, C2: a Sync entry carrying a command committed here under
/// facts as nothing stops the voter at once, a dependency it has not
/// accepted notwithstanding: nothing the entry could wait for makes the
/// two decisions one, and waiting, the voter went on executing its own
/// facts (Astra on #327).
#[test]
fn a_nothing_sync_entry_over_a_commit_stops_before_its_dependencies() {
    let mut cluster = Cluster::new(3);
    cluster.no_execute = vec![1];
    let d = cluster.admit(1, 1);
    cluster.settle();
    let facts = facts_of(&cluster.nodes[1], &d).expect("its payload row");
    // Never submitted anywhere: no voter knows it.
    let e = cluster.admit_at(2, 2, &[]);
    let mut entry = sync_entry(d, Phase::Commit, coord_consensus::NOTHING_ADMISSION);
    entry.deps = vec![e];
    // `e` is left out and never executed here, so task-d147's rule would
    // hold the Sync, and with it the stop, until catch-up brought `e`.
    cluster.nodes[1].follower_mut().set_installer_rule(false);
    let rejections = install_sync(&mut cluster, ballot(1, 2), vec![entry]);
    assert!(
        rejections.iter().any(|r| matches!(
            r,
            FollowerRejection::IncompatibleAdmission { command, held, selected }
                if *command == d
                    && *held == facts
                    && *selected == coord_consensus::NOTHING_ADMISSION
        )),
        "{rejections:?}"
    );
    assert_eq!(cluster.nodes[1].follower().halted(), Some(d));
}

/// task-d121, C2: a proposal of a nothing for a command this voter
/// adopted and committed under facts in the same ballot stops it, rather
/// than replaying the acknowledgement it kept (Astra on #327).
#[test]
fn a_duplicate_nothing_proposal_of_an_adopted_commit_stops() {
    let mut cluster = Cluster::new(3);
    cluster.no_execute = vec![1];
    let d = cluster.admit(1, 1);
    cluster.settle();
    assert_eq!(
        cluster.nodes[1].follower().table().phase_of(&d),
        Some(Phase::Commit)
    );
    let facts = facts_of(&cluster.nodes[1], &d).expect("its payload row");
    propose(
        &mut cluster,
        ballot(0, 0),
        d,
        coord_consensus::NOTHING_ADMISSION,
    );
    let rejections = cluster.nodes[1].follower_mut().take_rejections();
    assert!(
        rejections.iter().any(|r| matches!(
            r,
            FollowerRejection::IncompatibleAdmission { command, held, selected }
                if *command == d
                    && *held == facts
                    && *selected == coord_consensus::NOTHING_ADMISSION
        )),
        "{rejections:?}"
    );
    assert_eq!(cluster.nodes[1].follower().halted(), Some(d));
}

/// The same once the command executed and the full table retired it, while
/// its adoption and payload are still kept: the duplicate is no less a second
/// decision (Astra on #451).
#[test]
fn a_duplicate_nothing_proposal_of_a_retired_adoption_stops() {
    let mut cluster = Cluster::new(17);
    let mut submitted = Vec::new();
    for n in 0..48u8 {
        submitted.push(cluster.admit(u64::from(n) + 1, n));
        cluster.settle();
    }
    let follower = cluster.nodes[1].follower();
    let d = submitted
        .iter()
        .copied()
        .find(|c| {
            follower.table().record(c).is_none()
                && follower.table().phase_of(c) == Some(Phase::Executed)
                && follower.payload(c).is_some()
        })
        .expect("a retired command whose payload is kept");
    let facts = facts_of(&cluster.nodes[1], &d).expect("its payload");
    let row = follower.ledger().record(&d).expect("its row").clone();
    let mut again = |admission| {
        cluster.nodes[1].step(peer_event(
            r(0),
            ProtocolMessage::Proposal(coord_consensus::FastAck {
                replica: r(0),
                ballot: ballot(0, 0),
                command: d,
                deps: row.deps.clone(),
                paths: row.paths.clone(),
                path: row.path,
                admission,
                seqnum: Some(1),
            }),
        ))
    };
    // The leader's own proposal again is answered as it was.
    let answered = sent_to(&again(facts), r(0));
    let acknowledged = |m: &ProtocolMessage| matches!(m, ProtocolMessage::SlowAck(a) if a.command == d && a.admission == facts);
    assert!(answered.iter().any(acknowledged), "{answered:?}");
    // The other is not acknowledged.
    let effects = again(coord_consensus::NOTHING_ADMISSION);
    assert_eq!(sent_to(&effects, r(0)), vec![]);
    let rejections = cluster.nodes[1].follower_mut().take_rejections();
    assert!(
        rejections.iter().any(|r| matches!(
            r,
            FollowerRejection::IncompatibleAdmission { command, held, selected }
                if *command == d
                    && *held == facts
                    && *selected == coord_consensus::NOTHING_ADMISSION
        )),
        "{rejections:?}"
    );
    assert_eq!(cluster.nodes[1].follower().halted(), Some(d));
}

/// task-d121, C2: facts proposed over a nothing held below COMMIT, with
/// their payload relayed in the proposal, rebind on that copy, as on a
/// `PayloadResponse`, and nothing is left missing (Astra on #327).
#[test]
fn a_relayed_proposal_under_facts_over_a_nothing_rebinds_on_its_payload() {
    let mut cluster = Cluster::new(3);
    let d = cluster.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&cluster.nodes[1].storage)
        .into_iter()
        .find(|(c, _)| *c == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    let b = ballot(1, 2);
    install_sync(&mut cluster, b, vec![]);
    propose(&mut cluster, b, d, coord_consensus::NOTHING_ADMISSION);
    // The next ballot re-proposes D under facts, relaying its payload.
    let b2 = ballot(2, 2);
    install_sync_reproposing(&mut cluster, b2, vec![], BTreeSet::from([d]));
    assert!(
        cluster.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing()
    );
    let effects = cluster.nodes[1].step(peer_event(
        b2.leader,
        ProtocolMessage::RelayedProposal {
            vote: coord_consensus::FastAck {
                replica: b2.leader,
                ballot: b2,
                command: d,
                deps: vec![],
                paths: Vec::new(),
                path: coord_consensus::empty_path(),
                admission: facts,
                seqnum: Some(0),
            },
            payload,
        },
    ));
    cluster.handle(1, effects);
    let record = cluster.nodes[1].follower().table().record(&d).unwrap();
    assert_eq!(record.payload, Some(facts), "{record:?}");
    assert!(cluster.nodes[1].follower().missing_payloads().is_empty());
}

/// Make node `i` the leader of `decision` as a won campaign would
/// (task-d121, C4): every live voter, `i` among them, promises its ballot
/// and installs its Sync, and `i` becomes its leader through
/// `Leader::from_recovered`. No selection decides a nothing before C5, so
/// a test of the leader's proposal of one hands it the Sync. `before`
/// runs on the new leader before its first effects are handled.
fn lead_by_hand(
    cluster: &mut Cluster,
    i: usize,
    decision: &SyncDecision,
    before: impl FnOnce(&mut Cluster, &mut Leader),
) {
    let b = decision.ballot;
    let mut order: Vec<usize> = (0..cluster.nodes.len()).filter(|k| *k != i).collect();
    order.push(i);
    for k in order {
        if !cluster.nodes[k].alive {
            continue;
        }
        let executed = cluster.nodes[k].executed_through();
        let effects = cluster.nodes[k].step(peer_event(
            b.leader,
            ProtocolMessage::NewLeader {
                ballot: b,
                executed,
                store: coord_types::ids::StoreInstanceId(b.leader.0),
            },
        ));
        cluster.handle(k, effects);
        // A leader deposed by the promise follows from here.
        cluster.convert_roles();
        let effects = cluster.nodes[k].step(peer_event(
            b.leader,
            ProtocolMessage::Sync(decision.clone()),
        ));
        cluster.handle(k, effects);
        assert_eq!(cluster.nodes[k].follower().ballots().synced(), b);
    }
    let (mut leader, effects) = Leader::from_recovered(
        cluster.nodes[i]
            .role
            .take()
            .map(role_into_recovered)
            .unwrap(),
        quorum(b),
        decision,
    );
    before(cluster, &mut leader);
    cluster.nodes[i].role = Some(Role::Leader(leader));
    cluster.handle(i, effects);
}

fn leader_of(cluster: &Cluster, i: usize) -> &Leader {
    match cluster.nodes[i].role.as_ref().unwrap() {
        Role::Leader(l) => l,
        Role::Follower(_) => panic!("follower"),
    }
}

fn leader_mut(cluster: &mut Cluster, i: usize) -> &mut Leader {
    match cluster.nodes[i].role.as_mut().unwrap() {
        Role::Leader(l) => l,
        Role::Follower(_) => panic!("follower"),
    }
}

/// Whether node `i` holds `command` as nothing, executed.
fn executed_as_nothing(cluster: &Cluster, i: usize, command: &CommandId) -> bool {
    let table = match cluster.nodes[i].role.as_ref().unwrap() {
        Role::Leader(l) => l.table(),
        Role::Follower(f) => f.table(),
    };
    table.phase_of(command) == Some(Phase::Executed)
        && dependency_rows(&cluster.nodes[i].storage)
            .iter()
            .any(|(c, r)| c == command && r.is_nothing())
}

/// task-d121, C4: a re-proposal the Sync lists as nothing, of a command
/// the new leader holds no record of, is proposed as nothing: the
/// `Behind` shape, where an entry `x` names a dependency `d` the leader's
/// selection read no report holding. Before C4 the leader proposed
/// nothing for it (`phase_of` read none), and proposed `x` waiting on it
/// for ever.
///
/// `d` goes after the recovered order, and `x` right after it. Every
/// voter commits `d` as nothing and executes it as a refusal, then `x`.
#[test]
fn a_nothing_reproposal_the_leader_holds_no_record_of_is_proposed_and_its_waiter_after_it() {
    let mut c = Cluster::new(3);
    let a = c.admit(1, 1);
    c.settle();
    // `d` reached voter 1 alone; `x`, on the same key, voter 2 alone.
    let d = c.admit_at(2, 2, &[1]);
    let x = c.admit_at(3, 2, &[2]);
    assert_eq!(c.nodes[2].follower().table().phase_of(&d), None);
    let decision = SyncDecision {
        ballot: ballot(1, 2),
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, accepted_sync_entry(x, vec![d]))]),
        reproposed: BTreeSet::from([d]),
        counted: Default::default(),
        nothing: BTreeSet::from([d]),
    };
    lead_by_hand(&mut c, 2, &decision, |_, leader| {
        let nothing = leader.proposal(&d).expect("d is proposed");
        assert_eq!(nothing.admission, coord_consensus::NOTHING_ADMISSION);
        assert!(
            nothing.deps.contains(&a),
            "after the recovered order: {:?}",
            nothing.deps
        );
        let waiter = leader.proposal(&x).expect("x is proposed");
        assert_eq!(waiter.deps, vec![d]);
        assert!(nothing.seqnum < waiter.seqnum, "x right after d");
        assert!(leader.table().record(&d).unwrap().is_nothing());
    });
    c.settle();
    for i in 0..3 {
        assert!(
            executed_as_nothing(&c, i, &d),
            "voter {i} did not execute d as nothing"
        );
        let executed = &c.nodes[i].executed;
        let at = |cmd: &CommandId| executed.iter().position(|e| e == cmd);
        assert!(
            at(&d) < at(&x) && at(&x).is_some(),
            "voter {i}: {executed:?}"
        );
    }
}

/// task-d121, C5b: a nothing re-proposal is decided by the leader and
/// one voter, like any entry. The leader counts its own vote for a
/// nothing, which writes no payload row: before C5b it counted itself
/// only where it served or wrote one, so with one voter down `d` and
/// `x` behind it never committed.
///
/// The shape of the test above, with voter 1, the only holder of `d`,
/// crashed: voters 0 and 2 commit `d` as nothing and execute it, then
/// `x`.
#[test]
fn a_nothing_reproposal_is_decided_by_the_leader_and_one_voter() {
    let mut c = Cluster::new(3);
    let a = c.admit(1, 1);
    c.settle();
    let d = c.admit_at(2, 2, &[1]);
    let x = c.admit_at(3, 2, &[2]);
    c.crash(1);
    let decision = SyncDecision {
        ballot: ballot(1, 2),
        source_ballot: ballot(0, 0),
        entries: BTreeMap::from([(x, accepted_sync_entry(x, vec![d]))]),
        reproposed: BTreeSet::from([d]),
        counted: Default::default(),
        nothing: BTreeSet::from([d]),
    };
    lead_by_hand(&mut c, 2, &decision, |_, leader| {
        let nothing = leader.proposal(&d).expect("d is proposed");
        assert_eq!(nothing.admission, coord_consensus::NOTHING_ADMISSION);
        assert!(nothing.deps.contains(&a), "{:?}", nothing.deps);
    });
    c.settle();
    for i in [0, 2] {
        assert!(
            executed_as_nothing(&c, i, &d),
            "voter {i} did not execute d as nothing"
        );
        let executed = &c.nodes[i].executed;
        let at = |cmd: &CommandId| executed.iter().position(|e| e == cmd);
        assert!(
            at(&d) < at(&x) && at(&x).is_some(),
            "voter {i}: {executed:?}"
        );
    }
}

/// task-d121, C4: a leader holding `d` below COMMIT under facts, whose
/// payload it holds, proposes the nothing the selection gives it, as an
/// entry and as a re-proposal. Proposed under its digest, `d` would
/// wait for a payload no voter supplies once the nothing is decided
/// elsewhere. The leader's record becomes the nothing, the proposal's
/// batch deletes the payload row, and a submission of `d` is then held
/// over the nothing, not taken as a duplicate of the facts.
#[test]
fn a_leader_holding_facts_below_commit_proposes_the_nothing_the_selection_gives() {
    for as_entry in [true, false] {
        let mut c = Cluster::new(3);
        c.settle();
        let d = c.admit_at(1, 1, &[2]);
        assert_eq!(
            c.nodes[2].follower().table().phase_of(&d),
            Some(Phase::PreAccept)
        );
        assert!(
            payload_rows(&c.nodes[2].storage)
                .iter()
                .any(|(k, _)| *k == d)
        );
        let decision = SyncDecision {
            ballot: ballot(1, 2),
            source_ballot: ballot(0, 0),
            entries: if as_entry {
                BTreeMap::from([(
                    d,
                    sync_entry(d, Phase::Accept, coord_consensus::NOTHING_ADMISSION),
                )])
            } else {
                BTreeMap::new()
            },
            reproposed: if as_entry {
                BTreeSet::new()
            } else {
                BTreeSet::from([d])
            },
            counted: Default::default(),
            nothing: if as_entry {
                BTreeSet::new()
            } else {
                BTreeSet::from([d])
            },
        };
        lead_by_hand(&mut c, 2, &decision, |_, leader| {
            let p = leader.proposal(&d).expect("d is proposed");
            assert_eq!(
                p.admission,
                coord_consensus::NOTHING_ADMISSION,
                "as an entry: {as_entry}"
            );
            assert!(leader.table().record(&d).unwrap().is_nothing());
        });
        c.settle();
        assert!(
            !payload_rows(&c.nodes[2].storage)
                .iter()
                .any(|(k, _)| *k == d),
            "as an entry: {as_entry}: the payload row is deleted"
        );
        for i in 0..3 {
            assert!(
                executed_as_nothing(&c, i, &d),
                "as an entry: {as_entry}: voter {i}"
            );
        }
        // A retry now meets the decided nothing at the leader: refused,
        // not answered from the facts it dropped.
        let (retry, event) = admission(1, 1);
        assert_eq!(retry, d);
        let _ = c.nodes[2].step(event);
        let rejections = leader_mut(&mut c, 2).take_rejections();
        assert!(
            rejections.contains(&coord_consensus::Rejection::DecidedNothing(d)),
            "as an entry: {as_entry}: {rejections:?}"
        );
    }
}

/// task-d121, C4: a leader holding its own nothing below the source
/// re-proposes `d` with its payload where another report holds it under
/// facts at the source. Voter 1 accepted `d` as nothing at ballot 2;
/// voter 0 accepted it under facts at ballot 3, the source. Voter 1's
/// campaign, reading the two, carries `d` under facts, fetches the
/// payload, and its leader proposes `d` with it: `d` commits and
/// executes with its payload at both.
#[test]
fn a_leader_holding_its_own_nothing_below_the_source_proposes_the_payload() {
    let mut c = Cluster::new(3);
    c.settle();
    let d = c.admit_at(1, 1, &[0, 1]);
    let (_, payload) = payload_rows(&c.nodes[0].storage)
        .into_iter()
        .find(|(k, _)| *k == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    install_sync(
        &mut c,
        ballot(2, 2),
        vec![sync_entry(
            d,
            Phase::Accept,
            coord_consensus::NOTHING_ADMISSION,
        )],
    );
    assert!(
        c.nodes[1]
            .follower()
            .table()
            .record(&d)
            .unwrap()
            .is_nothing()
    );
    // Voter 0 installs the source ballot's Sync, naming `d` under facts.
    let b3 = ballot(3, 2);
    let executed = c.nodes[0].executed_through();
    let effects = c.nodes[0].step(peer_event(
        b3.leader,
        ProtocolMessage::NewLeader {
            ballot: b3,
            executed,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    c.handle(0, effects);
    c.convert_roles();
    let effects = c.nodes[0].step(peer_event(
        b3.leader,
        ProtocolMessage::Sync(SyncDecision {
            ballot: b3,
            source_ballot: ballot(0, 0),
            entries: BTreeMap::from([(d, sync_entry(d, Phase::Accept, facts))]),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: BTreeSet::new(),
        }),
    ));
    c.handle(0, effects);
    assert_eq!(c.nodes[0].follower().ballots().synced(), b3);
    // Voter 2 stays out, so the campaign reads voters 0 and 1.
    c.nodes[2].alive = false;
    c.campaign(1, ballot(4, 1));
    c.settle();
    let leader = leader_of(&c, 1);
    let p = leader.proposal(&d).expect("d is proposed");
    assert_eq!(p.admission, facts, "proposed with the payload");
    for i in 0..2 {
        let table = match c.nodes[i].role.as_ref().unwrap() {
            Role::Leader(l) => l.table(),
            Role::Follower(f) => f.table(),
        };
        assert_eq!(table.phase_of(&d), Some(Phase::Executed), "voter {i}");
        assert_eq!(
            table.record(&d).and_then(|r| r.payload),
            Some(facts),
            "voter {i}"
        );
    }
    assert!(
        payload_rows(&c.nodes[1].storage)
            .iter()
            .any(|(k, _)| *k == d)
    );
}

/// task-d121, C4: a stray fast acknowledgement of `d` under its digest,
/// from a retry a voter admitted before the nothing's proposal reached
/// it, reaches the leader and a follower before any of the nothing's
/// votes. The leader's set starts with its own proposal of the nothing,
/// so the stray vote is the one refused; `d` is decided as nothing and
/// executes as a refusal at every voter, and a retry of `d` is answered
/// as refused at each of them (C5b). The collector's side, where the
/// stray vote reaches the frontend first, is `coord-collector`'s
/// `a_stray_acknowledgement_under_the_digest_does_not_keep_the_nothing_from_being_answered`.
#[test]
fn a_stray_acknowledgement_under_the_digest_does_not_keep_the_nothing_from_being_decided() {
    let mut c = Cluster::new(3);
    c.settle();
    let d = c.admit_at(1, 1, &[1]);
    let (_, payload) = payload_rows(&c.nodes[1].storage)
        .into_iter()
        .find(|(k, _)| *k == d)
        .expect("the submission's payload row");
    let facts = payload.admission_digest();
    let b = ballot(1, 2);
    let decision = SyncDecision {
        ballot: b,
        source_ballot: ballot(0, 0),
        entries: BTreeMap::new(),
        reproposed: BTreeSet::from([d]),
        counted: Default::default(),
        nothing: BTreeSet::from([d]),
    };
    let stray = ProtocolMessage::FastAck(coord_consensus::FastAck {
        replica: r(1),
        ballot: b,
        command: d,
        deps: Vec::new(),
        paths: Vec::new(),
        path: coord_consensus::empty_path(),
        admission: facts,
        seqnum: None,
    });
    lead_by_hand(&mut c, 2, &decision, |c, leader| {
        let _ = leader.step(peer_event(r(1), stray.clone()));
        let rejections = leader.take_rejections();
        assert!(
            rejections
                .iter()
                .any(|r| matches!(r, coord_consensus::Rejection::Vote(_))),
            "{rejections:?}"
        );
        let effects = c.nodes[0].step(peer_event(r(1), stray.clone()));
        c.handle(0, effects);
    });
    c.settle();
    for i in 0..3 {
        assert!(executed_as_nothing(&c, i, &d), "voter {i}");
    }
    c.frontend.clear();
    assert_eq!(c.admit_at(1, 1, &[0, 1, 2]), d, "a retry of d");
    let mut refused: Vec<ReplicaId> = c
        .frontend
        .iter()
        .filter_map(|(from, m)| match m {
            ProtocolMessage::Refused {
                command,
                refusal: coord_consensus::SubmissionRefusal::DecidedNothing,
                ..
            } if *command == d => Some(*from),
            _ => None,
        })
        .collect();
    refused.sort();
    assert_eq!(refused, vec![r(0), r(1), r(2)], "{:?}", c.frontend);
}

/// How the lagging voter (node 1) holds the forgotten decisions when the
/// later candidate reads it, in review's capacity-4 schedule (#312,
/// 7383619567).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lagging {
    /// It installs b4's Sync, which leaves them out.
    Installs,
    /// It never installs b4's Sync: its ACCEPTs stay below the source
    /// ballot.
    NeverInstalls,
}

/// Review's schedule for seed 19/3/507 (#312, 7383619567), at capacity 4.
///
/// Node 2 leads b1/2, and `x′` then `x` are decided by voters {2, 1}, then
/// more commands `y1, y2, …` until node 2 has forgotten `x` (review asked
/// for capacity + 1; `forgotten` also wants `x` out of node 2's last
/// `capacity` retirements, which takes 7 here). Node 0 sees none of it.
/// Node 1 is restored from its rows without its executions: it lost them,
/// and holds `x′` and `x` at ACCEPT. b4 is selected by node 2 from {2, 0}
/// and installed at 0 and, unless `lagging` says not, at 1. Node 0
/// restarts, as in seed 507 (steps 1216 and 1293): the position b4's
/// leader announced, which it would otherwise have to reach before
/// campaigning (task-d10), is not durable. b12 is selected by node 0 from
/// {0, 1}.
///
/// Returns the cluster as b12's campaign left it, the commands in the
/// order node 2 executed them: `x′`, `x`, then `y1` to `y7`.
fn forgotten_decisions_selected_again(
    lagging: Lagging,
    rules: coord_consensus::SelectionRules,
) -> (Cluster, Vec<CommandId>) {
    forgotten_decisions(lagging, rules, false)
}

/// The schedule above, with the installer-side rule on at nodes 0 and 1
/// (`installer_rule`) or off (task-d147). On, neither installs b4, and
/// `lagging` makes no difference.
fn forgotten_decisions(
    lagging: Lagging,
    rules: coord_consensus::SelectionRules,
    installer_rule: bool,
) -> (Cluster, Vec<CommandId>) {
    let (mut c, decided) = forgotten_decisions_before_b12(lagging, installer_rule);
    c.nodes[0].follower_mut().set_selection_rules(rules);
    c.campaign(0, ballot(12, 0));
    c.settle_resending(3);
    (c, decided)
}

/// The schedule above as b12's campaign finds it.
fn forgotten_decisions_before_b12(
    lagging: Lagging,
    installer_rule: bool,
) -> (Cluster, Vec<CommandId>) {
    let capacity = 4usize;
    let mut c = Cluster::with_capacity(507, capacity);
    c.campaign(2, ballot(1, 2));
    c.settle();
    assert!(matches!(c.nodes[2].role, Some(Role::Leader(_))), "b1/2 won");
    c.cut = vec![(2, 0), (0, 2), (1, 0), (0, 1)];
    let x_prime = c.admit_at(1, 1, &[2]);
    c.settle();
    let x = c.admit_at(2, 2, &[2]);
    c.settle();
    let mut more = 0u64;
    while !matches!(
        c.nodes[2].role.as_ref(),
        Some(Role::Leader(l)) if l.table().forgotten(&x)
    ) {
        more += 1;
        assert!(more <= 64, "node 2 never forgot x");
        c.admit_at(2 + more, (2 + more) as u8, &[2]);
        c.settle();
    }
    assert_eq!(more, 7);
    let Some(Role::Leader(l)) = c.nodes[2].role.as_ref() else {
        unreachable!()
    };
    assert!(l.table().forgotten(&x_prime));
    let decided = c.nodes[2].executed.clone();
    assert_eq!(decided[..2], [x_prime, x]);
    c.crash(1);
    c.nodes[1].executed.clear();
    c.revive(1, quorum(ballot(1, 2)));
    for d in [x_prime, x] {
        assert_eq!(
            c.nodes[1].follower().table().phase_of(&d),
            Some(Phase::Accept)
        );
    }
    // b4 from {2, 0}: node 1's frames don't reach node 2.
    c.crash(2);
    c.revive(2, quorum(ballot(1, 2)));
    c.cut = vec![(1, 2)];
    if lagging == Lagging::NeverInstalls {
        c.cut.push((2, 1));
    }
    // b4's `y4` is at COMMIT after `y3`, which b4 leaves out and neither
    // node 0 nor node 1 executed: the installer-side rule holds b4 at
    // both (task-d147). Off, they install it: the history task-d125's
    // check is for.
    for n in [0usize, 1] {
        c.nodes[n].follower_mut().set_installer_rule(installer_rule);
    }
    let b4 = ballot(4, 2);
    c.campaign(2, b4);
    c.settle_resending(3);
    assert!(matches!(c.nodes[2].role, Some(Role::Leader(_))), "b4 won");
    let installed = |c: &Cluster, i: usize| {
        sync_rows(&c.nodes[i].storage)
            .iter()
            .any(|d| d.ballot == b4)
    };
    if installer_rule {
        for n in [0usize, 1] {
            assert!(!installed(&c, n), "node {n} installed b4");
        }
        let f = c.nodes[0].follower();
        let (held, wait) = f.sync_execution_wait().expect("node 0 holds b4");
        assert_eq!(held, b4);
        assert!(decided.contains(&wait), "b4 waits on {wait:?}");
        assert_eq!(f.syncs_held_for_execution(), 1);
        if lagging == Lagging::Installs {
            assert_eq!(
                c.nodes[1].follower().sync_execution_wait().map(|(b, _)| b),
                Some(b4),
                "node 1 holds b4"
            );
        }
    } else {
        assert!(installed(&c, 0));
        assert_eq!(installed(&c, 1), lagging == Lagging::Installs);
    }
    // b12 from {0, 1}: node 2 is cut off.
    c.cut = vec![(2, 0), (0, 2), (2, 1), (1, 2)];
    c.crash(0);
    c.revive(0, quorum(b4));
    (c, decided)
}

/// The campaign `i` runs at `b` once the runtime's bound on the report
/// wait has passed: it waits on `y3`, the dependency of b4's `y4` at
/// COMMIT, and is given up as `Behind` on it, with no Sync written.
fn given_up_as_behind(c: &mut Cluster, i: usize, b: Ballot, y3: CommandId) {
    assert_eq!(
        c.nodes[i].follower().report_wait(),
        Some((b, y3)),
        "node {i}"
    );
    let effects = c.nodes[i].follower_mut().end_report_wait();
    c.handle(i, effects);
    c.settle_resending(3);
    let rejections = c.nodes[i].follower_mut().take_rejections();
    assert!(
        rejections.contains(&FollowerRejection::Behind { missing: y3 }),
        "{rejections:?}"
    );
    for n in 0..3 {
        assert!(
            sync_rows(&c.nodes[n].storage).iter().all(|d| d.ballot != b),
            "node {n} holds a Sync at {b:?}"
        );
        assert!(c.nodes[n].role.is_none() || !executes_nothing(c, n, y3));
    }
}

fn executes_nothing(c: &Cluster, n: usize, d: CommandId) -> bool {
    match c.nodes[n].role.as_ref() {
        Some(Role::Follower(f)) => f.table().decided_nothing(&d),
        Some(Role::Leader(l)) => l.table().decided_nothing(&d),
        None => false,
    }
}

const RULES: [coord_consensus::SelectionRules; 2] = [
    coord_consensus::SelectionRules {
        leave_out_unheld: false,
        decide_nothing: false,
    },
    DECIDE_NOTHING,
];

/// Review's machine test (#312, 7383619567), task-d125. On the carry b12
/// was bound re-proposing `y3`, which b4 carries `y4` after at COMMIT:
/// `y3` was decided, executed and forgotten by node 2, and proposed again
/// it is decided a second time. With the guard the selection is refused
/// as `Behind` on `y3`, with task-d121's rule on or off: the rule never
/// decides a COMMIT entry's dependency as nothing.
#[test]
fn review_507_no_decided_command_is_reproposed() {
    for rules in RULES {
        let (mut c, decided) = forgotten_decisions_selected_again(Lagging::Installs, rules);
        given_up_as_behind(&mut c, 0, ballot(12, 0), decided[4]);
    }
}

/// Variant: node 1 never installs b4, and holds `x′` through `y7` at
/// ACCEPT. On the carry b12 re-proposed `x′`, `x`, `y1`, `y2` and `y3`.
/// The same refusal.
#[test]
fn review_507_no_decided_command_is_reproposed_without_the_install() {
    for rules in RULES {
        let (mut c, decided) = forgotten_decisions_selected_again(Lagging::NeverInstalls, rules);
        given_up_as_behind(&mut c, 0, ballot(12, 0), decided[4]);
    }
}

/// The premise of `theorem_a_slow_decision_survives` on the reports of these
/// histories. Nodes 2 and 1 decided each command at b1, and node 2's rows
/// say under what.
///
/// - The installer-side rule on, as voters run now: nobody installs b4, and
///   node 1's report shows each decision to b12.
/// - The rule off: nodes 0 and 1 hold b4, or node 0 alone. `y4` on is
///   reported at COMMIT, and `y3`, which b4 left out, by `y4` after it. What
///   was decided before `y3` is in no report that b12 may rest on, and meets
///   no case: only the refusal on `y3` keeps b12 from deciding it again.
/// - Node 2 itself, which executed them all, meets the premise for each.
#[test]
fn review_507_the_reports_remember_what_was_decided() {
    let nobody = |_: &CommandId| false;
    for lagging in [Lagging::Installs, Lagging::NeverInstalls] {
        for installer_rule in [false, true] {
            let (mut c, commands) = forgotten_decisions_before_b12(lagging, installer_rule);
            let rows: BTreeMap<CommandId, CommandRecord> =
                dependency_rows(&c.nodes[2].storage).into_iter().collect();
            let decisions: Vec<Decision> = commands
                .iter()
                .map(|d| Decision {
                    command: *d,
                    deps: rows[d].deps.clone(),
                    facts: rows[d].payload.expect("a decided command's facts"),
                    ballot: ballot(1, 2),
                    voted: BTreeSet::from([r(1), r(2)]),
                    path: None,
                })
                .collect();
            let recorded = |who: &ExecutedAs, reports: &[RecoveryReport]| -> Vec<_> {
                decisions
                    .iter()
                    .map(|d| witness::recorded(d, who, reports))
                    .collect()
            };
            let report = |c: &Cluster, i: usize, b| c.nodes[i].follower().report(b);
            let b12 = ballot(12, 0);
            let reports = [report(&c, 0, b12), report(&c, 1, b12)];
            let expected = if installer_rule {
                vec![Some(Recorded::Shown); 9]
            } else {
                let mut left = vec![None; 4];
                left.push(Some(Recorded::LeftOut));
                left.extend([Some(Recorded::Committed); 4]);
                left
            };
            let context = format!("{lagging:?}, installer rule {installer_rule}");
            assert_eq!(
                recorded(&ExecutedAs(BTreeMap::new()), &reports),
                expected,
                "{context}"
            );
            for rules in RULES {
                let selected = coord_consensus::select_ruled(
                    &quorum(b12),
                    &reports,
                    |_, _| false,
                    |_| None,
                    &nobody,
                    rules,
                )
                .unwrap();
                for (d, how) in decisions.iter().zip(&expected) {
                    let kept = selected.entries.get(&d.command);
                    match how {
                        Some(Recorded::Shown | Recorded::Committed) => {
                            let kept = kept.expect("carried");
                            assert_eq!(kept.deps, d.deps, "{context}");
                            assert_eq!(kept.admission, Some(d.facts), "{context}");
                        }
                        _ => assert_eq!(kept, None, "{context}"),
                    }
                    assert!(!selected.nothing.contains(&d.command), "{context}");
                }
            }
            // Node 2, back, campaigns with node 1's report.
            c.crash(2);
            c.revive(2, quorum(ballot(4, 2)));
            let b14 = ballot(14, 2);
            let executed = commands
                .iter()
                .map(|d| (*d, coord_consensus::ExecutedFacts::With(rows[d].clone())))
                .collect();
            assert_eq!(
                recorded(
                    &ExecutedAs(executed),
                    &[report(&c, 1, b14), report(&c, 2, b14)]
                ),
                vec![Some(Recorded::Executed); 9],
                "{context}"
            );
        }
    }
}

/// After the refusal node 2, which executed everything, is back, and
/// leads b14 from {2, 1}; node 0 waits to be brought up (task-d05; this
/// harness serves no catch-up, so it stays cut off). Node 1 holds `y3`
/// only at PRE-ACCEPT (installed) or at an ACCEPT below the source (not
/// installed). Node 2 binds, as it committed `y3`, carries it at COMMIT
/// under the dependencies it decided it with, from its row (task-d77),
/// and re-proposes nothing it decided; node 1 installs that Sync.
#[test]
fn review_507_the_executor_carries_the_decisions() {
    for lagging in [Lagging::Installs, Lagging::NeverInstalls] {
        let (mut c, decided) = forgotten_decisions_selected_again(lagging, RULES[0]);
        let (y2, y3) = (decided[3], decided[4]);
        given_up_as_behind(&mut c, 0, ballot(12, 0), y3);
        c.cut = vec![(2, 0), (0, 2), (1, 0), (0, 1)];
        c.crash(2);
        c.revive(2, quorum(ballot(4, 2)));
        let b14 = ballot(14, 2);
        c.campaign(2, b14);
        c.settle_resending(5);
        assert!(matches!(c.nodes[2].role, Some(Role::Leader(_))), "b14 won");
        let d = sync_rows(&c.nodes[2].storage)
            .into_iter()
            .find(|d| d.ballot == b14)
            .unwrap();
        let carried = &d.entries[&y3];
        assert_eq!(
            (carried.phase, carried.deps.clone()),
            (Phase::Commit, vec![y2]),
            "{lagging:?}: y3 after y2, at COMMIT"
        );
        assert!(
            decided.iter().all(|c| !d.reproposed.contains(c)),
            "{lagging:?}: b14 re-proposes a decided command"
        );
        // Node 1 holds the decision from the Sync it installed, among its
        // pending COMMIT entries (task-d80): it lacks `y2`.
        let installed = sync_rows(&c.nodes[1].storage)
            .into_iter()
            .find(|d| d.ballot == b14)
            .expect("node 1 installed b14");
        assert_eq!(installed.entries[&y3], *carried, "{lagging:?}: node 1");
    }
}

/// The holders-gone run: node 2, the one voter that executed `y3`, is
/// lost for good. Every campaign the others run is refused as `Behind`
/// on it, with the rule on or off, and the domain stalls: the
/// permanent-loss case the release notes list as a limit. Deciding `y3`
/// as nothing, or re-proposing it, would decide it a second time.
#[test]
fn review_507_with_the_executor_gone_every_campaign_is_behind() {
    for lagging in [Lagging::Installs, Lagging::NeverInstalls] {
        for rules in RULES {
            let (mut c, decided) = forgotten_decisions_selected_again(lagging, rules);
            let y3 = decided[4];
            given_up_as_behind(&mut c, 0, ballot(12, 0), y3);
            c.crash(2);
            c.cut.clear();
            // Each restarts first, as node 0 did in seed 507: the position
            // b4's leader announced is not durable (task-d10).
            c.crash(1);
            c.revive(1, quorum(ballot(4, 2)));
            c.nodes[1].follower_mut().set_selection_rules(rules);
            c.campaign(1, ballot(13, 1));
            c.settle_resending(3);
            given_up_as_behind(&mut c, 1, ballot(13, 1), y3);
            c.crash(0);
            c.revive(0, quorum(ballot(4, 2)));
            c.nodes[0].follower_mut().set_selection_rules(rules);
            c.campaign(0, ballot(15, 0));
            c.settle_resending(3);
            given_up_as_behind(&mut c, 0, ballot(15, 0), y3);
            for n in [0usize, 1] {
                assert!(c.nodes[n].executed.is_empty(), "{lagging:?}, node {n}");
            }
        }
    }
}

/// task-d147, the installer-side rule (TIP-0002 V0a), on the schedule of
/// `review_507_with_the_executor_gone_every_campaign_is_behind`. b4 carries
/// `y4` at COMMIT after `y3`, which it leaves out because node 2 executed
/// and forgot it. Nodes 0 and 1 executed none of it, so neither installs
/// b4: each holds it, waiting on catch-up. Node 2, the one voter that
/// executed anything, is then lost for good. b12, from {0, 1}, is no
/// longer refused as `Behind`: node 1 reports `x′` through `y7` at ACCEPT
/// under the ballot it accepted them in, node 0 reports nothing past it,
/// and the selection carries each decided command as it was decided, at
/// ACCEPT with the dependencies node 2 executed it under, and re-proposes
/// none of them. Both survivors then execute them in node 2's order.
/// With the rule off the same schedule is refused on `y3`, every campaign
/// after it too (the test above).
#[test]
fn task_d147_with_the_executor_gone_the_survivors_lead() {
    for lagging in [Lagging::Installs, Lagging::NeverInstalls] {
        for rules in RULES {
            let (mut c, decided) = forgotten_decisions(lagging, rules, true);
            let b12 = ballot(12, 0);
            assert!(
                matches!(c.nodes[0].role, Some(Role::Leader(_))),
                "{lagging:?}, {rules:?}: b12 won"
            );
            let d = sync_rows(&c.nodes[0].storage)
                .into_iter()
                .find(|d| d.ballot == b12)
                .expect("b12's Sync");
            assert!(
                decided.iter().all(|x| !d.reproposed.contains(x)),
                "{lagging:?}, {rules:?}: b12 re-proposes a decided command"
            );
            // Node 2 executed each after the one before it.
            for w in decided.windows(2) {
                let e = &d.entries[&w[1]];
                assert_eq!(e.phase, Phase::Accept, "{lagging:?}: {:?}", w[1]);
                assert!(
                    e.deps.contains(&w[0]),
                    "{lagging:?}: {:?} after {:?}",
                    w[1],
                    w[0]
                );
            }
            c.crash(2);
            c.cut.clear();
            c.settle_resending(5);
            for n in [0usize, 1] {
                assert_eq!(
                    c.nodes[n].executed, decided,
                    "{lagging:?}, {rules:?}: node {n} executes node 2's order"
                );
            }
        }
    }
}

/// task-d123's machine test (#312 verdict 7372818224, test 4): the seed
/// 771 shape (protocol_sim row 5, three voters, with every
/// acknowledgement to followers lost), driven through the real `Leader`
/// and `Follower`s. Node 0 leads b0 with node 1 in its fast set; node 2
/// is the third voter. Commands `h`, `b`, `e`, `f` and `x` share a key.
/// - The leader orders `h`, then `b`. Node 1 gets `b`'s payload first, and
///   adopts `h` before `b`: `b` is set aside in its log, as 07ef was at
///   node 2 in seed 771.
/// - `e` reaches node 1 only, which pre-accepts it after `h`. No leader
///   ever proposes it.
/// - Node 1 then adopts `b`, which its log holds set aside: `e` is set
///   aside too, and node 1 is on the leader's path again, while `e` stays
///   its latest command (07ef's late proposal and 929d in seed 771).
/// - The leader proposes `f` after `b`. Node 1, which never gets that
///   proposal, pre-accepts `f` after `e` under the leader's path, so `f`
///   is learned slow, by node 2's adoption.
/// - The leader proposes `x` after `f`, and node 1's fast acknowledgement
///   agrees: the leader learns `x` fast.
///
/// With node 0 lost, nodes 1 and 2 report the model test's shape
/// (`a_fast_decision_after_a_command_accepted_past_its_members_record_is_kept`),
/// and node 2's selection keeps `x` after `f`, with `f` at ACCEPT after
/// `b`, and re-proposes `e`, with task-d121's rule on or off. Read through
/// node 1's own record of `f`, which names `e`, that selection re-proposed
/// `x`.
#[test]
fn task_d123_a_fast_decision_after_an_acceptance_past_the_members_record_is_kept() {
    for rules in RULES {
        let mut c = Cluster::new(771);
        c.no_execute = vec![0, 1, 2];
        c.drop_committed = vec![(0, 1)];
        c.drop_proposals = vec![(0, 1)];
        let h = c.admit_at(1, 7, &[0, 2]);
        c.settle();
        let b = c.admit(2, 7);
        c.settle();
        c.admit_at(1, 7, &[1]);
        c.settle();
        c.drop_proposals.clear();
        // The re-send timer, until it sends node 1 both proposals.
        let proposal_of = |frame: &[u8]| match ProtocolMessage::decode(frame) {
            Ok(ProtocolMessage::Proposal(p)) => Some(p.command),
            _ => None,
        };
        for _ in 0..16 {
            if c.nodes[1]
                .inbox
                .iter()
                .filter_map(|(_, fr)| proposal_of(fr))
                .count()
                >= 2
            {
                break;
            }
            c.resend();
        }
        let mut held: VecDeque<(ReplicaId, Vec<u8>)> = core::mem::take(&mut c.nodes[1].inbox);
        let at = held
            .iter()
            .position(|(_, fr)| proposal_of(fr) == Some(h))
            .expect("h re-sent to node 1");
        let (from, frame) = held.remove(at).unwrap();
        assert!(
            held.iter().any(|(_, fr)| proposal_of(fr) == Some(b)),
            "b re-sent"
        );
        c.deliver(1, from, frame);
        c.settle();
        let e = c.admit_at(3, 7, &[1]);
        c.settle();
        c.nodes[1].inbox.extend(held);
        c.settle();
        let phase_at_1 = |c: &Cluster, cmd: &CommandId| {
            c.nodes[1]
                .follower()
                .report(ballot(1, 2))
                .entries
                .iter()
                .find(|en| en.command == *cmd)
                .map(|en| en.phase)
        };
        assert_eq!(phase_at_1(&c, &h), Some(Phase::Accept));
        assert_eq!(phase_at_1(&c, &b), Some(Phase::Accept));
        // From here node 1 gets no proposal, and no voter a commit
        // frontier.
        c.drop_proposals = vec![(0, 1)];
        c.drop_committed = vec![(0, 1), (0, 2)];
        let f = c.admit(4, 7);
        c.settle();
        c.cut = vec![(0, 2)];
        let x = c.admit_at(5, 7, &[0, 1]);
        c.settle();
        let leader = leader_of(&c, 0);
        let learned = |cmd: &CommandId| leader.votes(cmd).and_then(|v| v.learned());
        let f_path = leader.proposal(&f).expect("f proposed").path;
        assert_eq!(leader.proposal(&f).unwrap().deps, vec![b]);
        assert_eq!(
            learned(&f),
            Some(coord_consensus::Learned::Slow { deps: vec![b] }),
            "f"
        );
        assert_eq!(
            learned(&x),
            Some(coord_consensus::Learned::Fast { deps: vec![f] }),
            "x: {:?}",
            leader.votes(&x)
        );
        assert!(leader.proposal(&e).is_none(), "no leader proposes e");
        let x_path = leader.proposal(&x).unwrap().path;

        // Node 0 is lost. What nodes 1 and 2 report is the model test's
        // shape.
        c.crash(0);
        c.cut.clear();
        let b1 = ballot(1, 2);
        let record = |i: usize, cmd: &CommandId| {
            c.nodes[i]
                .follower()
                .report(b1)
                .entries
                .into_iter()
                .find(|en| en.command == *cmd)
                .map(|en| (en.phase, en.deps, en.path))
        };
        assert!(matches!(record(1, &e), Some((Phase::PreAccept, _, _))));
        assert_eq!(record(1, &f), Some((Phase::PreAccept, vec![e], f_path)));
        assert_eq!(record(1, &x), Some((Phase::PreAccept, vec![f], x_path)));
        assert_eq!(record(2, &f), Some((Phase::Accept, vec![b], f_path)));
        assert_eq!(record(2, &e), None);
        assert_eq!(record(2, &x), None);
        let reports: Vec<RecoveryReport> = [1usize, 2]
            .iter()
            .map(|&i| c.nodes[i].follower().report(b1))
            .collect();

        // Node 2's campaign keeps `x` after `f`.
        for i in [1usize, 2] {
            c.nodes[i].follower_mut().set_selection_rules(rules);
        }
        c.campaign(2, b1);
        c.settle_resending(3);
        assert!(
            matches!(c.nodes[2].role, Some(Role::Leader(_))),
            "{rules:?}: b1 won"
        );
        let d = sync_rows(&c.nodes[2].storage)
            .into_iter()
            .find(|d| d.ballot == b1)
            .expect("b1's selection");
        assert_eq!(
            d.entries.get(&f).map(|en| (en.phase, en.deps.clone())),
            Some((Phase::Accept, vec![b])),
            "{rules:?}"
        );
        assert_eq!(
            d.entries.get(&x).map(|en| en.deps.clone()),
            Some(vec![f]),
            "{rules:?}: x re-proposed: {:?}",
            d.reproposed
        );
        assert!(!d.reproposed.contains(&x), "{rules:?}");
        assert!(d.reproposed.contains(&e), "{rules:?}: {:?}", d.reproposed);
        // The selection the model test makes from the same reports.
        let pure = select(&quorum(b1), &reports).unwrap();
        assert_eq!(pure.entries[&x].deps, vec![f]);
        assert!(pure.reproposed.contains(&e));
    }
}

/// task-d148, found by task-d142's model of the whole system, on five voters.
/// Commands `y`, `p`, `z` and `c` share a key, and their identities sort so.
/// - Ballot 0's leader proposes `y`, then `p`, to node 2 alone. Node 2 adopts
///   `y`, and gets no payload for `p`. The leader is lost.
/// - Node 1 wins ballot 1 from nodes 3 and 4, which hold neither. Node 2 takes
///   `p`'s payload after its promise, so it pre-accepts `p` after `y`. The
///   Sync, which names neither, releases `y` and demotes `p`. Node 2's log of
///   the key still digests `y` (design Section 4.4).
/// - The clients present `y` and `p` again, and node 1 decides both with nodes
///   3 and 4. It proposes `c` after `p`, and node 2, whose log is still `y`,
///   `p`, acknowledges `c` with the leader's path and dependencies: `c` is
///   decided fast. Node 2's record of `p` is still the demoted one, after
///   `y`.
/// - `z` and then `y` reach node 2 again, so it holds `y` after `z`.
///
/// Node 4 then campaigns, and reads node 2's report. `p` is an entry, held at
/// ACCEPT by nodes 3 and 4. Read through node 2's stale record of it, `c`
/// followed `y` and, through that, `z`, which no ballot decided: `c` was
/// proposed again, after `z`, while node 1 had executed `y`, `p`, `c`.
#[test]
fn a_fast_decision_after_a_command_of_an_old_record_is_kept() {
    // Identities in the order that the re-proposals would take.
    let mut names = Cluster::with_voters(1, 32, 5);
    let mut seqs: Vec<(CommandId, u64)> = (1..=4)
        .map(|seq| (names.admit_at(seq, 1, &[]), seq))
        .collect();
    seqs.sort_unstable();
    let [ys, ps, zs, cs] = [seqs[0].1, seqs[1].1, seqs[2].1, seqs[3].1];

    let mut cluster = Cluster::with_voters(1, 32, 5);
    let all: Vec<(u8, u8)> = (0..5).flat_map(|a| (0..5).map(move |b| (a, b))).collect();
    cluster.no_fetch = (0..5).collect();
    // Ballot 0: only r2 hears r0's proposal of y, and r0 is lost.
    cluster.cut = all.iter().copied().filter(|p| *p != (0, 2)).collect();
    let y = cluster.admit_at(ys, 1, &[2, 0]);
    cluster.settle();
    // ... and that of p, without its payload.
    let p = cluster.admit_at(ps, 1, &[0]);
    cluster.settle();
    let payload = match cluster.nodes[0].role.as_ref().unwrap() {
        Role::Leader(l) => l.payload(&p).unwrap().clone(),
        Role::Follower(_) => unreachable!(),
    };
    assert_eq!(
        cluster.nodes[2].follower().table().phase_of(&y),
        Some(Phase::Accept)
    );
    cluster.crash(0);

    // Ballot 1: r1 wins it from r3 and r4, which hold nothing.
    let apart = |a: u8| all.iter().copied().filter(move |(f, t)| *f == a || *t == a);
    cluster.cut = apart(2).collect();
    let b1 = ballot(1, 1);
    cluster.campaign(1, b1);
    cluster.settle();
    assert!(matches!(cluster.nodes[1].role, Some(Role::Leader(_))));
    // r2 promises it, takes a submission of p, and then its Sync.
    let effects = cluster.nodes[2].step(peer_event(
        r(1),
        ProtocolMessage::NewLeader {
            ballot: b1,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        },
    ));
    cluster.handle(2, effects);
    let effects = cluster.nodes[2].step(peer_event(
        r(0),
        ProtocolMessage::PayloadResponse {
            command: p,
            payload,
        },
    ));
    cluster.handle(2, effects);
    let sync = sync_rows(&cluster.nodes[3].storage).pop().unwrap();
    assert_eq!((sync.ballot, sync.entries.len()), (b1, 0));
    let effects = cluster.nodes[2].step(peer_event(r(1), ProtocolMessage::Sync(sync)));
    cluster.handle(2, effects);
    assert_eq!(cluster.nodes[2].follower().quorum().ballot(), b1);
    assert_eq!(cluster.nodes[2].follower().table().phase_of(&y), None);
    assert_eq!(
        cluster.nodes[2].follower().table().phase_of(&p),
        Some(Phase::PreAccept)
    );

    // The clients present y and p again, and r1, r3 and r4 decide them.
    // r3 and r4 don't hear that they did.
    cluster.drop_committed = vec![(1, 3), (1, 4)];
    for seq in [ys, ps] {
        cluster.admit_at(seq, 1, &[1, 3, 4]);
        cluster.settle();
    }
    // c is decided fast by r1, r2 and r3.
    cluster.cut = vec![(1, 2)];
    cluster.drop_proposals = vec![(1, 3), (1, 4)];
    let c = cluster.admit_at(cs, 1, &[1, 2, 3]);
    cluster.settle();
    assert_eq!(cluster.nodes[1].executed, [y, p, c]);
    // z and y reach r2.
    let z = cluster.admit_at(zs, 1, &[2]);
    cluster.admit_at(ys, 1, &[2]);
    cluster.crash(1);

    let next = ballot(2, 4);
    let orders = [
        [2, 3, 4],
        [2, 4, 3],
        [3, 2, 4],
        [3, 4, 2],
        [4, 2, 3],
        [4, 3, 2],
    ];
    for reporters in orders {
        let reports: Vec<_> = reporters
            .iter()
            .map(|i| cluster.nodes[*i].follower().report(next))
            .collect();
        let held = |c: &CommandId| {
            let report = reports.iter().find(|report| report.replica == r(2))?;
            report.entries.iter().find(|e| e.command == *c)
        };
        assert_eq!(held(&p).map(|e| e.deps.clone()), Some(vec![y]));
        assert_eq!(held(&y).map(|e| e.deps.clone()), Some(vec![z]));
        let decision = coord_consensus::select(&quorum_among(next, 5), &reports).unwrap();
        assert_eq!(
            decision.entries.get(&c).map(|e| (e.phase, e.deps.clone())),
            Some((Phase::Accept, vec![p])),
            "reproposed {:?}",
            decision.reproposed
        );
    }
    cluster.cut = Vec::new();
    cluster.drop_proposals = Vec::new();
    cluster.no_fetch = Vec::new();
    cluster.campaign(4, next);
    cluster.settle_resending(3);
    for i in 2..5 {
        assert_eq!(cluster.nodes[i].executed, [y, p, c, z], "r{i}");
    }
}

/// A replica casts no fast vote before it installed every entry of its Sync
/// (task-d150).
///
/// - On ballot 0 nodes 0 and 4 accept `a`, which node 1 doesn't hear of: it holds
///   `e` and then `t`. Node 3 wins ballot 1 from nodes 1 and 4: `a` is an entry,
///   and so is `t`, after `e`, which is proposed again. So node 3's path log
///   starts from `t`, and node 1 has the Sync.
/// - Node 4 wins ballot 2 from node 0, which holds `a`, and node 2, which holds
///   `t` alone. Its Sync names `t` and not `e`, so node 3 lets go of
///   `e`, and holds `t` still.
/// - Node 1 wins ballot 3 from nodes 0 and 2. Its selection is that of ballot 1
///   again, and so its path log starts from `t` too. Node 3 follows it. It
///   doesn't hold `e`, so the entry of `t` waits.
/// - `f` and `c` come, and nodes 1, 2 and 3 order them alike: node 3's records
///   had the leader's dependencies and its path, which decided both fast. Then
///   a submission of `e` reaches node 3, which orders it after `c`.
///
/// Node 0 then campaigns, and reads the reports of nodes 3 and 4 and its own.
/// `c`, `f`, `t`, `e` and `c` went round in a circle there, so both `c` and
/// `f` were proposed again, `c` first.
#[test]
fn no_fast_vote_before_the_whole_sync_is_installed() {
    // Identities in the order that the re-proposals would take.
    let mut names = Cluster::with_voters(1, 32, 5);
    let mut seqs: Vec<(CommandId, u64)> = (1..=5)
        .map(|seq| (names.admit_at(seq, 1, &[]), seq))
        .collect();
    seqs.sort_unstable();
    let [a, es, ts, cs, fs] = [seqs[0].1, seqs[1].1, seqs[2].1, seqs[3].1, seqs[4].1];

    let mut cluster = Cluster::with_voters(1, 32, 5);
    let all: Vec<(u8, u8)> = (0..5).flat_map(|a| (0..5).map(move |b| (a, b))).collect();
    // Node `a` hears nodes `b` and `c`, and they hear it.
    let only = |a: u8, b: u8, c: u8| -> Vec<(u8, u8)> {
        let open = [(a, b), (b, a), (a, c), (c, a)];
        all.iter().copied().filter(|p| !open.contains(p)).collect()
    };
    let sync_of = |cluster: &Cluster, i: usize, b: Ballot| {
        assert!(matches!(cluster.nodes[i].role, Some(Role::Leader(_))));
        let sync = sync_rows(&cluster.nodes[i].storage).pop().unwrap();
        assert_eq!(sync.ballot, b);
        sync
    };
    // Node 3 promises the ballot of `sync` late, and takes it.
    let follow = |cluster: &mut Cluster, sync: &SyncDecision| {
        let new_leader = ProtocolMessage::NewLeader {
            ballot: sync.ballot,
            executed: ExecutionPosition::ZERO,
            store: coord_types::ids::StoreInstanceId([0; 16]),
        };
        for message in [new_leader, ProtocolMessage::Sync(sync.clone())] {
            let effects = cluster.nodes[3].step(peer_event(sync.ballot.leader, message));
            cluster.handle(3, effects);
            cluster.convert_roles();
        }
        let quorum = cluster.nodes[3].follower().quorum();
        assert_eq!(quorum.ballot(), sync.ballot);
    };

    // Ballot 0.
    cluster.cut.clone_from(&all);
    cluster.cut.retain(|p| *p != (0, 4) && *p != (4, 0));
    let a = cluster.admit_at(a, 1, &[0, 4]);
    cluster.settle();
    let e = cluster.admit_at(es, 1, &[1]);
    let t = cluster.admit_at(ts, 1, &[1]);
    // Ballot 1.
    cluster.cut = only(3, 1, 4);
    cluster.drop_sync = vec![(3, 4)];
    cluster.drop_proposals = all.clone();
    cluster.campaign(3, ballot(1, 3));
    cluster.settle();
    let first = sync_of(&cluster, 3, ballot(1, 3));
    assert_eq!(first.entries.get(&t).map(|x| x.deps.clone()), Some(vec![e]));
    assert!(first.reproposed.contains(&e));
    // Ballot 2.
    cluster.cut = only(4, 0, 2);
    cluster.no_fetch = vec![0, 1, 2, 3];
    cluster.drop_sync = vec![(4, 0), (4, 2)];
    cluster.admit_at(ts, 1, &[2]);
    cluster.campaign(4, ballot(2, 4));
    cluster.settle();
    let second = sync_of(&cluster, 4, ballot(2, 4));
    assert_eq!(second.entries.keys().copied().collect::<Vec<_>>(), [a]);
    assert!(second.reproposed.contains(&t));
    follow(&mut cluster, &second);
    let table = cluster.nodes[3].follower().table();
    assert_eq!(table.phase_of(&e), None);
    assert_eq!(table.phase_of(&t), Some(Phase::PreAccept));
    // Ballot 3.
    cluster.cut = only(1, 0, 2);
    cluster.no_fetch = vec![0, 3, 4];
    cluster.drop_sync = vec![(1, 0)];
    cluster.drop_proposals.retain(|p| *p != (1, 2));
    cluster.campaign(1, ballot(3, 1));
    cluster.settle();
    let third = sync_of(&cluster, 1, ballot(3, 1));
    assert_eq!(third.entries.get(&t).map(|x| x.deps.clone()), Some(vec![e]));
    follow(&mut cluster, &third);
    let f = cluster.admit_at(fs, 1, &[1, 2, 3]);
    let c = cluster.admit_at(cs, 1, &[1, 2, 3]);
    cluster.settle();
    cluster.admit_at(es, 1, &[3]);

    let record = |i: usize| {
        let table = match cluster.nodes[i].role.as_ref().unwrap() {
            Role::Follower(f) => f.table(),
            Role::Leader(l) => l.table(),
        };
        let record = table.record(&c).unwrap();
        (record.deps.clone(), record.path)
    };
    assert_eq!(record(1).0, [f]);
    assert_eq!(record(2), record(1));
    let decided = record(3) == record(1);
    let next = ballot(4, 0);
    let reports = [3, 4, 0].map(|i| match cluster.nodes[i].role.as_ref().unwrap() {
        Role::Follower(f) => f.report(next),
        Role::Leader(l) => l.report(next),
    });
    let decision = coord_consensus::select(&quorum_among(next, 5), &reports).unwrap();
    assert!(
        !decided || decision.entries.contains_key(&c),
        "a command decided fast is proposed again: {:?}",
        decision.reproposed
    );
    assert!(!decided, "a fast vote before the entry of t is installed");
}

// TIP-0003, Section 7: a candidate's way to a frame ballot.

use coord_consensus::FrameStep;
use coord_consensus::frames::crossing::Crossing;
use coord_consensus::frames::machine::Limits;
use coord_consensus::frames::replica::{Replica, ReplicaConfig, start_of};
use coord_consensus::frames::wire::{FrameMessage, LogEntry, LogReport};

/// Voters that hold a chain of commands, each decided after the one before, with
/// donors that answer catch-up from what they executed.
struct Chained {
    commands: Vec<(CommandId, coord_consensus::PayloadRecordV1)>,
    voters: Vec<Option<Follower>>,
    /// Those that execute nothing.
    held: Vec<u8>,
    /// Those whose report pages are lost.
    lost_pages: Vec<u8>,
    /// Those that nothing reaches.
    cut_off: Vec<u8>,
    /// Those that go on into the frame ballot that they come to.
    goes_on: bool,
    /// On their way there, and there.
    crossings: Vec<Option<Crossing>>,
    frames: Vec<Option<Box<Replica>>>,
    /// Those that no Sync reaches.
    lost_syncs: Vec<u8>,
    /// Catch-up requests that are not answered.
    lost_pulls: bool,
    /// Parts of a frame log that are not answered.
    lost_parts: bool,
    /// Each voter's rows as it wrote them, a deletion as `None`.
    rows: Vec<BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
    /// The barrier of each voter's last batch. One boot uses none twice.
    barriers: [u64; 3],
    /// What was said and not heard yet.
    sent: VecDeque<(u8, u8, ProtocolMessage)>,
    /// What every voter said, by its kind.
    syncs: usize,
    pages: usize,
}

impl Chained {
    /// Voters at ballot (1, 0). Each holds so many commands decided, and
    /// executed so many.
    fn new(voters: [(usize, usize); 3]) -> Self {
        Self::with(Phase::Commit, voters)
    }

    /// The same, which have what they didn't execute at `phase`.
    fn with(phase: Phase, voters: [(usize, usize); 3]) -> Self {
        let commands = chained_commands();
        let voter = |(me, (held, executed)): (usize, (usize, usize))| {
            let me = u8::try_from(me).unwrap();
            let mut f = chained_voter_at(phase, me, ballot(1, 0), &commands, held, executed);
            f.set_takes_part_by_frame(true);
            f.set_leads_by_frame(true);
            Some(f)
        };
        Chained {
            voters: voters.into_iter().enumerate().map(voter).collect(),
            commands,
            held: Vec::new(),
            lost_pages: Vec::new(),
            cut_off: Vec::new(),
            goes_on: false,
            crossings: (0..3).map(|_| None).collect(),
            frames: (0..3).map(|_| None).collect(),
            lost_syncs: Vec::new(),
            lost_pulls: false,
            lost_parts: false,
            rows: vec![BTreeMap::new(); 3],
            barriers: [0; 3],
            sent: VecDeque::new(),
            syncs: 0,
            pages: 0,
        }
    }

    fn voter(&mut self, i: u8) -> &mut Follower {
        self.voters[usize::from(i)].as_mut().unwrap()
    }

    fn page(&self, donor: u8, at: Ballot, after: ExecutionPosition) -> Option<ProtocolMessage> {
        let through = self.executed(donor)?;
        let entry = |n: u64| {
            let (command, payload) = &self.commands[usize::try_from(n).unwrap() - 1];
            coord_consensus::CatchUpEntry {
                command: *command,
                payload: Some(payload.clone()),
                decided: Some(chained_record(&self.commands, usize::try_from(n).unwrap())),
                position: ExecutionPosition::new(n).unwrap(),
                revision: None,
                result_digest: Digest32(command.0.0),
            }
        };
        Some(ProtocolMessage::CatchUpPage {
            ballot: at,
            after,
            through,
            entries: (after.get() + 1..=through.get()).map(entry).collect(),
        })
    }

    fn take(&mut self, i: u8, effects: Vec<Effect>) {
        for to in 0..3 {
            for message in sent_to(&effects, r(to)) {
                self.syncs += usize::from(matches!(message, ProtocolMessage::Sync(_)));
                self.sent.push_back((i, to, message));
            }
        }
        for effect in &effects {
            if let Effect::Persist(batch) = effect {
                let last = &mut self.barriers[usize::from(i)];
                assert!(batch.barrier.sequence > *last, "{i}: {:?}", batch.barrier);
                *last = batch.barrier.sequence;
                let written = batch.updates.iter();
                self.rows[usize::from(i)].extend(written.map(|u| (u.key.clone(), u.value.clone())));
            }
        }
        if self.frames[usize::from(i)].is_some() {
            return self.take_by_frame(i, &effects);
        }
        for event in durable_events(&effects) {
            let more = self.voter(i).step(event);
            self.take(i, more);
        }
        if self.frames[usize::from(i)].is_some() {
            return;
        }
        if !self.held.contains(&i)
            && let Some(c) = self.voter(i).next_executable()
        {
            let done = AppliedOutcome {
                position: self.voter(i).executed_through().checked_next().unwrap(),
                revision: None,
                result_digest: Digest32(c.0.0),
                response: Vec::new(),
            };
            let more = self.voter(i).applied(c, &done).unwrap();
            self.take(i, more);
        }
        if self.goes_on && self.frames[usize::from(i)].is_none() {
            let left = self.voter(i).drop_parked();
            if !left.is_empty() {
                self.take(i, left);
            }
            self.go_on(i);
        }
    }

    /// What a voter's driver does after each of its steps: it begins a crossing, or
    /// drops one, or goes over.
    fn go_on(&mut self, i: u8) {
        let at = usize::from(i);
        let Some(follower) = self.voters[at].as_mut() else {
            return;
        };
        if self.crossings[at]
            .as_ref()
            .is_some_and(|c| !c.stands(follower))
        {
            self.crossings[at] = None;
        }
        if let Some(step) = follower.take_frame_step() {
            let (from, to) = (step.start().get(), follower.executed_through().get());
            let past = self.commands[usize::try_from(from).unwrap()..usize::try_from(to).unwrap()]
                .iter()
                .map(|(_, payload)| LogEntry::Command(payload.clone()))
                .collect();
            let crossing = Crossing::new(follower, Limits::default(), step, past);
            self.crossings[at] = Some(crossing.unwrap());
        }
        self.step_over(i);
    }

    fn step_over(&mut self, i: u8) {
        let at = usize::from(i);
        let Some(mut crossing) = self.crossings[at].take() else {
            return;
        };
        if crossing.arrived() {
            let follower = Box::new(self.voters[at].take().unwrap());
            self.frames[at] = Some(crossing.over(follower).unwrap());
            return self.take_by_frame(i, &[]);
        }
        let asks = crossing.sends();
        self.crossings[at] = Some(crossing);
        for to in 0..3 {
            let asks = sent_to(&asks, r(to)).into_iter();
            self.sent.extend(asks.map(|message| (i, to, message)));
        }
    }

    fn frame(&mut self, i: u8) -> &mut Replica {
        self.frames[usize::from(i)].as_mut().unwrap()
    }

    fn take_by_frame(&mut self, i: u8, effects: &[Effect]) {
        for event in durable_events(effects) {
            let more = self.frame(i).step(event);
            self.take(i, more);
        }
        while !self.held.contains(&i)
            && let Some(c) = self.frame(i).next_executable()
        {
            let done = AppliedOutcome {
                position: self.frame(i).executed_through().checked_next().unwrap(),
                revision: None,
                result_digest: Digest32(c.0.0),
                response: Vec::new(),
            };
            let more = self.frame(i).applied(c, &done).unwrap();
            self.take(i, more);
        }
        if self.frame(i).owes_cut() {
            let more = self.frame(i).cut();
            self.take(i, more);
        }
    }

    /// What its driver does with one that has to leave its log: it makes a voter by
    /// command of its store, which keeps the log.
    fn go_back(&mut self, i: u8) {
        let at = usize::from(i);
        let Some((from, sync)) = self.frames[at].as_mut().and_then(|f| f.steps_aside()) else {
            return;
        };
        let frame = self.frames[at].take().unwrap();
        let executed = usize::try_from(frame.executed_through().get()).unwrap();
        let ballots = (frame.promised(), frame.machine().label());
        let phase = Phase::Commit;
        let mut f = chained_rows(phase, i, ballots, &self.commands, executed, executed);
        f.set_takes_part_by_frame(true);
        f.set_leads_by_frame(true);
        let mut effects = f.take_place(frame).unwrap();
        self.voters[at] = Some(f);
        effects.extend(self.voter(i).hear(from, &sync));
        self.take(i, effects);
    }

    /// How far a voter executed, if it runs.
    fn executed(&self, i: u8) -> Option<ExecutionPosition> {
        let i = usize::from(i);
        match (&self.voters[i], &self.frames[i]) {
            (Some(follower), _) => Some(follower.executed_through()),
            (_, Some(frame)) => Some(frame.executed_through()),
            _ => None,
        }
    }

    /// The frame leader takes the next of the commands from a client.
    fn submit(&mut self, i: u8, n: usize) {
        let payload = self.commands[n - 1].1.clone();
        let logical: LogicalRequest = postcard::from_bytes(&payload.logical).unwrap();
        let request = admitted_as(payload.retry_key, &logical);
        let effects = self.frame(i).step(request);
        // Its admission is this test's, so its bytes are the log's.
        let entry = self.frame(i).machine().entries().last().unwrap().clone();
        let LogEntry::Command(taken) = entry else {
            panic!("a command")
        };
        self.commands[n - 1].1 = taken;
        self.take(i, effects);
        self.take_by_frame(i, &[]);
        self.run();
    }

    fn campaign(&mut self, i: u8, b: Ballot) {
        let effects = self.voter(i).campaign(b);
        self.take(i, effects);
    }

    /// Until nothing is on its way.
    fn run(&mut self) {
        while let Some((from, to, message)) = self.sent.pop_front() {
            let page = matches!(message, ProtocolMessage::ReportPage(_));
            let part = matches!(
                message,
                ProtocolMessage::FrameLog(FrameMessage::PartRequest { .. })
            );
            let sync = matches!(
                message,
                ProtocolMessage::Sync(_) | ProtocolMessage::FrameLog(FrameMessage::Sync { .. })
            );
            if self.executed(to).is_none()
                || sync && self.lost_syncs.contains(&to)
                || page && self.lost_pages.contains(&from)
                || part && self.lost_parts
                || self.cut_off.contains(&from)
                || self.cut_off.contains(&to)
            {
                continue;
            }
            if let ProtocolMessage::CatchUpRequest { ballot, after } = message {
                if self.lost_pulls {
                    continue;
                }
                self.pages += 1;
                let page = self.page(to, ballot, after);
                self.sent.extend(page.map(|page| (to, from, page)));
                continue;
            }
            let at = usize::from(to);
            if self.frames[at].is_some() {
                let effects = self.frame(to).step(peer_event(r(from), message));
                self.take(to, effects);
                self.go_back(to);
            } else if let Some(crossing) = &mut self.crossings[at]
                && crossing.takes(&message)
            {
                crossing.hear(r(from), ReplicaIncarnation::new(1).unwrap(), message);
                self.step_over(to);
            } else {
                let effects = self.voter(to).step(peer_event(r(from), message));
                self.take(to, effects);
            }
        }
    }

    /// The candidate's timer: it asks again for what it waits for.
    fn tick(&mut self, i: u8) {
        if self.frames[usize::from(i)].is_some() {
            self.frame(i).tick();
            let effects = self.frame(i).sends();
            self.take(i, effects);
            return self.run();
        }
        if let Some(crossing) = &mut self.crossings[usize::from(i)] {
            crossing.tick();
            self.step_over(i);
            return self.run();
        }
        let effects = self.voter(i).request_report_pages();
        self.take(i, effects);
        self.run();
    }

    fn log(&self, commands: core::ops::RangeInclusive<usize>) -> Vec<LogEntry> {
        let entry = |n: usize| LogEntry::Command(self.commands[n - 1].1.clone());
        commands.map(entry).collect()
    }
}

/// What it has executed starts the log, and what is decided and not executed is
/// the log. No Sync by command goes out.
#[test]
fn a_candidate_lays_its_selection_out_after_what_it_executed() {
    let mut domain = Chained::new([(20, 12), (20, 12), (20, 12)]);
    domain.held = vec![0, 1, 2];
    domain.campaign(1, ballot(2, 1));
    domain.run();
    let Some(FrameStep::First {
        ballot: at,
        source,
        start,
        entries,
        counted,
    }) = domain.voter(1).take_frame_step()
    else {
        panic!("{:?}", domain.voter(1).take_rejections());
    };
    assert_eq!((at, source, start.get()), (ballot(2, 1), ballot(1, 0), 12));
    assert_eq!(entries, domain.log(13..=20));
    assert!(counted.len() >= 2 && counted.contains_key(&r(1)));
    assert_eq!((domain.syncs, domain.pages), (0, 0));
    assert_eq!(domain.voter(1).take_frame_step(), None);
}

/// A candidate behind the voters that it counts pulls what they executed while it
/// campaigns, and starts the log there.
#[test]
fn a_candidate_executes_as_far_as_its_reporters_first() {
    let mut domain = Chained::new([(30, 30), (20, 15), (30, 30)]);
    domain.voters[0] = None;
    domain.campaign(1, ballot(2, 1));
    domain.run();
    let Some(FrameStep::First { start, entries, .. }) = domain.voter(1).take_frame_step() else {
        panic!("{:?}", domain.voter(1).take_rejections());
    };
    assert_eq!((start.get(), entries), (30, Vec::new()));
    assert!(domain.pages > 0);
}

/// Its page is lost: it binds nothing until it has what it asks for again.
#[test]
fn a_candidate_that_is_behind_waits_and_asks_again() {
    let mut domain = Chained::new([(30, 30), (20, 15), (30, 30)]);
    domain.voters[0] = None;
    domain.held = vec![1];
    domain.campaign(1, ballot(2, 1));
    domain.run();
    domain.tick(1);
    assert_eq!(domain.voter(1).take_frame_step(), None);
    assert!(domain.voter(1).campaign_state().is_some());
    domain.held.clear();
    domain.take(1, Vec::new());
    for _ in 0..4 {
        domain.tick(1);
    }
    let step = domain.voter(1).take_frame_step();
    assert!(
        matches!(&step, Some(FrameStep::First { start, .. }) if start.get() == 30),
        "{step:?} {:?}",
        domain.voter(1).take_rejections()
    );
}

/// A voter that says nothing of what it executed holds the candidate back, which
/// asks it again.
#[test]
fn a_candidate_waits_for_how_far_a_reporter_executed() {
    let mut domain = Chained::new([(20, 12), (20, 12), (20, 12)]);
    domain.voters[0] = None;
    domain.voter(2).set_takes_part_by_frame(false);
    domain.campaign(1, ballot(2, 1));
    domain.run();
    assert_eq!(domain.voter(1).take_frame_step(), None);
    domain.voter(2).set_takes_part_by_frame(true);
    domain.tick(1);
    assert!(domain.voter(1).take_frame_step().is_some());
}

/// One voter's pages come without how far it executed, and another's position
/// without its pages. The selection counts the first, which may be further.
#[test]
fn a_position_from_a_voter_that_is_not_counted_is_no_answer() {
    let mut domain = Chained::new([(30, 30), (30, 15), (30, 15)]);
    domain.held = vec![1];
    domain.voter(0).set_takes_part_by_frame(false);
    domain.lost_pages = vec![2];
    domain.campaign(1, ballot(2, 1));
    domain.run();
    assert!(domain.voter(1).campaign_state().is_some());
    assert_eq!(domain.voter(1).take_frame_step(), None);
    domain.voter(0).set_takes_part_by_frame(true);
    domain.held.clear();
    for _ in 0..3 {
        domain.tick(1);
    }
    let step = domain.voter(1).take_frame_step();
    assert!(
        matches!(&step, Some(FrameStep::First { start, .. }) if start.get() == 30),
        "{step:?} {:?}",
        domain.voter(1).take_rejections()
    );
}

/// Without the feature a campaign goes by command, as today.
#[test]
fn a_candidate_without_frames_binds_its_sync() {
    let mut domain = Chained::new([(20, 20), (20, 20), (20, 20)]);
    domain.voter(1).set_leads_by_frame(false);
    domain.campaign(1, ballot(2, 1));
    domain.run();
    assert!(domain.voter(1).won().is_some() && domain.syncs > 0);
    assert_eq!(domain.voter(1).take_frame_step(), None);
}

/// What a voter in a frame ballot says to a candidate.
fn of_a_log(to: Ballot, from: u8, label: Ballot, start: u64, executed: u64) -> ProtocolMessage {
    let place = start_of(&identity(0).domain, ExecutionPosition::new(start).unwrap());
    let accepted = coord_consensus::frames::wire::Place {
        position: ExecutionPosition::new(executed).unwrap(),
        digest: if executed == start {
            place.digest
        } else {
            Digest32([7; 32])
        },
    };
    ProtocolMessage::FrameLog(FrameMessage::Report {
        ballot: to,
        replica: r(from),
        store: coord_types::ids::StoreInstanceId([from; 16]),
        label,
        executed: ExecutionPosition::new(executed).unwrap(),
        heard: ExecutionPosition::new(executed).unwrap(),
        log: Some(LogReport {
            start: place,
            accepted,
            tail: Vec::new(),
        }),
    })
}

/// The newest label is a frame ballot's. The candidate goes by that log, whether
/// or not it would lead by frame, once it has executed to where it starts.
#[test]
fn a_candidate_that_hears_a_newer_log_goes_by_it() {
    for leads in [true, false] {
        for (executed, goes) in [(12, true), (9, false)] {
            let mut domain = Chained::new([(20, 20), (20, executed), (20, 20)]);
            domain.held = vec![1];
            domain.voter(1).set_leads_by_frame(leads);
            domain.campaign(1, ballot(5, 1));
            domain.sent.clear();
            let said = of_a_log(ballot(5, 1), 2, ballot(3, 0), 12, 12);
            let effects = domain.voter(1).step(peer_event(r(2), said));
            domain.take(1, effects);
            let step = domain.voter(1).take_frame_step();
            let follows = matches!(&step, Some(FrameStep::Follow { start, reports, .. })
                if start.position.get() == 12 && reports.len() == 1);
            assert_eq!((follows, step.is_some()), (goes, goes), "{step:?}");
        }
    }
}

/// Without the marker of the feature a voter doesn't go by a log, and it doesn't lead by
/// command after one either. It goes by it once it has the marker.
#[test]
fn a_candidate_that_did_not_prepare_waits_when_it_hears_a_newer_log() {
    let mut domain = Chained::new([(20, 12), (20, 12), (20, 12)]);
    domain.held = vec![0, 1, 2];
    domain.voter(1).set_leads_by_frame(false);
    domain.voter(1).set_takes_part_by_frame(false);
    domain.campaign(1, ballot(5, 1));
    domain.sent.clear();
    for prepared in [false, true] {
        domain.voter(1).set_takes_part_by_frame(prepared);
        let said = of_a_log(ballot(5, 1), 2, ballot(3, 2), 12, 12);
        let effects = domain.voter(1).step(peer_event(r(2), said));
        domain.take(1, effects);
        let step = domain.voter(1).take_frame_step();
        assert!(domain.voter(1).won().is_none());
        assert_eq!(matches!(step, Some(FrameStep::Follow { .. })), prepared);
    }
}

/// The newest label is this voter's per-command one. An older frame ballot's
/// voter counts with what it executed alone, and the candidate pulls that first.
#[test]
fn an_older_log_counts_by_what_its_voter_executed() {
    for leads in [true, false] {
        let mut domain = Chained::new([(30, 30), (20, 15), (30, 30)]);
        domain.voter(1).set_leads_by_frame(leads);
        domain.campaign(1, ballot(5, 1));
        domain.sent.clear();
        let said = of_a_log(ballot(5, 1), 2, ballot(0, 2), 12, 30);
        let effects = domain.voter(1).step(peer_event(r(2), said));
        domain.take(1, effects);
        assert!(domain.voter(1).won().is_none(), "it is behind");
        domain.run();
        domain.tick(1);
        assert_eq!(domain.voter(1).executed_through().get(), 30);
        let step = domain.voter(1).take_frame_step();
        let first = matches!(&step, Some(FrameStep::First { start, entries, .. })
            if start.get() == 30 && entries.is_empty());
        let rejections = domain.voter(1).take_rejections();
        assert_eq!(first, leads, "{step:?} {rejections:?}");
        assert_eq!(domain.voter(1).won().is_some(), !leads, "{rejections:?}");
    }
}

/// A higher ballot's candidate is promised: what an earlier campaign came to is
/// for nobody.
#[test]
fn a_step_is_not_taken_after_a_higher_promise() {
    let mut domain = Chained::new([(20, 12), (20, 12), (20, 12)]);
    domain.held = vec![0, 1, 2];
    domain.campaign(1, ballot(2, 1));
    domain.run();
    domain.campaign(2, ballot(3, 2));
    domain.run();
    assert_eq!(domain.voter(1).take_frame_step(), None);
    assert!(domain.voter(2).take_frame_step().is_some());
}

// The step, from per-command voters to a domain that decides by frame.

impl Chained {
    /// Voters that go on into frame ballots, and have accepted what they didn't
    /// execute.
    fn going_on(voters: [(usize, usize); 3]) -> Self {
        let mut domain = Self::with(Phase::Accept, voters);
        domain.goes_on = true;
        domain
    }

    /// Every voter is in the log of `leader`'s ballot, which starts at `start`,
    /// and executed `count` commands.
    #[track_caller]
    fn all_follow(&mut self, leader: u8, at: Ballot, start: u64, count: u64) {
        assert!(self.frame(leader).leads());
        let log = self.frame(leader).machine().entries().to_vec();
        for i in 0..3 {
            let frame = self.frame(i);
            assert_eq!(frame.quorum().ballot(), at, "{i}");
            assert_eq!(frame.machine().start().position.get(), start, "{i}");
            assert_eq!(frame.executed_through().get(), count, "{i}");
            assert_eq!(frame.machine().entries(), log, "{i}");
            assert_eq!(frame.stopped(), None);
        }
    }

    /// What a voter's store has to say of the commands `n`, once it is in a frame
    /// ballot: whether both of their per-command rows were deleted.
    fn has_dropped(&self, i: u8, n: usize) -> bool {
        let command = &self.commands[n - 1].0;
        let rows = &self.rows[usize::from(i)];
        let keys = [
            coord_consensus::rows::dependency_key(epoch(), command),
            coord_consensus::rows::payload_key(command),
        ];
        keys.iter().all(|key| rows.get(key) == Some(&None))
    }
}

/// The candidate binds the domain's first frame ballot, the others install it, and
/// the log goes on from what they executed. What a voter had of undecided commands
/// goes, and what it has of executed ones stays.
#[test]
fn a_domain_goes_on_by_frame() {
    let mut domain = Chained::going_on([(20, 12), (20, 12), (20, 12)]);
    domain.campaign(1, ballot(2, 1));
    domain.run();
    // Who was fetching the log when it was decided is told again.
    domain.tick(1);
    domain.all_follow(1, ballot(2, 1), 12, 20);
    for n in 21..=25 {
        domain.submit(1, n);
    }
    domain.tick(1);
    domain.all_follow(1, ballot(2, 1), 12, 25);
    for i in 0..3 {
        let promise = &domain.rows[usize::from(i)][&coord_consensus::rows::promise_key(epoch())];
        let promise = decode_promise(promise.as_ref().unwrap()).unwrap();
        assert_eq!(
            (promise.promised, promise.synced),
            (ballot(2, 1), ballot(2, 1))
        );
        assert!((13..=20).all(|n| domain.has_dropped(i, n)), "{i}");
        assert!(!(1..=12).any(|n| domain.has_dropped(i, n)), "{i}");
    }
    assert_eq!(domain.syncs, 0);
}

/// Two voters begin the log at 12. The third heard nothing of that, and executed
/// further: its Sync comes first. Then one that executed less.
#[test]
fn a_voter_that_missed_the_campaign_comes_by_the_sync() {
    for executed in [20, 5] {
        let mut domain = Chained::going_on([(20, executed), (20, 12), (20, 12)]);
        domain.cut_off = vec![0];
        domain.campaign(1, ballot(2, 1));
        domain.run();
        domain.cut_off.clear();
        for _ in 0..4 {
            domain.tick(1);
        }
        assert!(
            domain.frames[0].is_some(),
            "{:?}",
            domain.voter(0).take_rejections()
        );
        domain.all_follow(1, ballot(2, 1), 12, 20);
        assert_eq!(domain.pages > 0, executed < 12);
    }
}

/// The candidate is a voter that the frame ballot never reached. It hears of that
/// log, goes by it, and leads it.
#[test]
fn a_candidate_by_command_comes_to_lead_the_log() {
    let mut domain = Chained::going_on([(20, 15), (20, 20), (20, 20)]);
    domain.cut_off = vec![0];
    domain.campaign(1, ballot(2, 1));
    domain.run();
    for n in 21..=23 {
        domain.submit(1, n);
    }
    domain.cut_off = vec![1];
    domain.campaign(0, ballot(3, 0));
    domain.run();
    for _ in 0..4 {
        domain.tick(0);
    }
    assert!(
        domain.frames[0].is_some(),
        "{:?}",
        domain.voter(0).take_rejections()
    );
    domain.cut_off.clear();
    for _ in 0..4 {
        domain.tick(0);
    }
    domain.all_follow(0, ballot(3, 0), 20, 23);
    domain.submit(0, 24);
    domain.tick(0);
    domain.all_follow(0, ballot(3, 0), 20, 24);
}

/// Voter 1 bound a frame ballot, whose log starts at 12, and its Sync reached
/// nobody. Its log has command 21 too, which no other voter has.
fn a_log_that_one_voter_has(executed: usize) -> Chained {
    let mut domain = Chained::going_on([(20, executed), (20, 12), (20, 12)]);
    domain.cut_off = vec![0];
    domain.lost_syncs = vec![2];
    domain.campaign(1, ballot(2, 1));
    domain.run();
    assert!(domain.frame(1).leads());
    assert_eq!(domain.frame(1).machine().start().position.get(), 12);
    domain.cut_off = vec![1];
    domain.submit(1, 21);
    domain
}

/// Voter 2 then bound another, whose log starts at 20: voter 0 had executed so far.
/// Voter 1 alone hears of it, and nothing after that. It has left its ballot and is
/// in no other.
fn a_voter_that_left_its_log() -> Chained {
    let mut domain = a_log_that_one_voter_has(20);
    domain.lost_syncs = vec![0];
    domain.campaign(2, ballot(3, 2));
    domain.run();
    for _ in 0..3 {
        domain.tick(2);
    }
    assert!(domain.frame(2).leads());
    assert_eq!(domain.frame(2).machine().start().position.get(), 20);
    domain.cut_off = vec![0];
    domain.frame(2).tick();
    let effects = domain.frame(2).sends();
    domain.take(2, effects);
    domain.lost_pulls = true;
    domain.run();
    domain.lost_pulls = false;
    domain.cut_off = vec![2];
    assert!(domain.voter(1).is_parked());
    assert_eq!(domain.voter(1).ballots().promised(), ballot(3, 2));
    assert_eq!(domain.voter(1).ballots().synced(), ballot(2, 1));
    domain
}

/// A command in the log that a voter left may have been decided before, by votes that
/// rest on this voter's copy of the payload. The voter has rows of its own of each before
/// the log can go, votes for none, and has them in its report's pages for a candidate by
/// command.
#[test]
fn a_voter_keeps_the_payloads_of_the_log_that_it_left() {
    let mut domain = a_voter_that_left_its_log();
    let commands: Vec<CommandId> = domain.commands[12..21].iter().map(|(c, _)| *c).collect();
    let held =
        |f: &Follower, c: &CommandId| f.table().record(c).is_some_and(|r| r.payload.is_some());
    assert!(commands.iter().all(|c| held(domain.voter(1), c)));
    // The one that no other voter has, as whoever lacks it asks.
    let ask = ProtocolMessage::PayloadRequest {
        commands: vec![commands[8]],
    };
    let effects = domain.voter(1).step(peer_event(r(0), ask));
    let answer = sent_to(&effects, r(0));
    assert!(
        matches!(&answer[..], [ProtocolMessage::PayloadResponse { command, .. }]
            if *command == commands[8]),
        "{answer:?}"
    );
    for _ in 0..2 {
        let ask = ProtocolMessage::ReportPageRequest {
            ballot: ballot(3, 2),
            pages: Vec::new(),
        };
        let effects = domain.voter(1).step(peer_event(r(2), ask));
        let pages = sent_to(&effects, r(2)).into_iter();
        let pages = pages.filter_map(|m| match m {
            ProtocolMessage::ReportPage(page) => Some(page),
            _ => None,
        });
        let pages: Vec<_> = pages.collect();
        assert!(pages.iter().all(|p| p.committed_ballot == ballot(2, 1)));
        let entries: Vec<_> = pages.iter().flat_map(|p| &p.entries).collect();
        let named: BTreeSet<_> = entries.iter().map(|e| e.command).collect();
        assert_eq!(named, commands.iter().copied().collect());
        let taken_in =
            |e: &&coord_consensus::ReportEntry| e.payload_present && e.phase == Phase::PreAccept;
        assert!(entries.iter().all(taken_in));
    }
}

/// Neither of a majority is in the later ballot, so the newest label there is the one
/// that one of them left. The candidate goes by that log, and has it from who left
/// it. That one then comes to the new ballot from its old rows, and so does the
/// leader of the later one, whose log starts further on.
#[test]
fn a_voter_that_left_its_log_still_reports_it() {
    for lost in [false, true] {
        let mut domain = a_voter_that_left_its_log();
        domain.lost_syncs.clear();
        domain.campaign(0, ballot(4, 0));
        if lost {
            // Its report is lost, and the candidate asks again.
            while let Some((from, to, message)) = domain.sent.pop_front() {
                let report = matches!(
                    message,
                    ProtocolMessage::FrameLog(FrameMessage::Report { .. })
                );
                if from == 1 && report {
                    break;
                }
                let effects = match to {
                    0..=1 => domain.voter(to).step(peer_event(r(from), message)),
                    _ => continue,
                };
                domain.take(to, effects);
            }
        }
        domain.run();
        for _ in 0..4 {
            domain.tick(0);
        }
        assert!(
            domain.frames[0].is_some(),
            "{:?}",
            domain.voter(0).take_rejections()
        );
        assert!(domain.frame(0).leads());
        domain.cut_off.clear();
        for _ in 0..4 {
            domain.tick(0);
        }
        domain.all_follow(0, ballot(4, 0), 12, 21);
        domain.submit(0, 22);
        domain.tick(0);
        domain.all_follow(0, ballot(4, 0), 12, 22);
    }
}

/// It can't campaign as it is: today's report has nothing of its log.
#[test]
fn a_voter_that_left_its_log_does_not_campaign() {
    let mut domain = a_voter_that_left_its_log();
    domain.campaign(1, ballot(4, 1));
    assert!(domain.sent.is_empty());
    let rejections = domain.voter(1).take_rejections();
    let refused = |r: &_| matches!(r, coord_consensus::FollowerRejection::InFrameLog);
    assert!(rejections.iter().any(refused), "{rejections:?}");
}

/// It pulls what comes before the other log and is in that one, and the rows of its
/// own that are before the start go.
#[test]
fn a_voter_that_left_its_log_comes_to_another() {
    let mut domain = a_voter_that_left_its_log();
    domain.cut_off.clear();
    domain.lost_syncs.clear();
    for _ in 0..6 {
        domain.tick(2);
        domain.tick(1);
    }
    domain.all_follow(2, ballot(3, 2), 20, 20);
    let after = |n| ExecutionPosition::new(n).unwrap();
    let key = coord_consensus::frames::rows::entries_key(epoch(), after(12));
    assert_eq!(domain.rows[1].get(&key), Some(&None));
    domain.submit(2, 21);
    domain.tick(2);
    domain.all_follow(2, ballot(3, 2), 20, 21);
}

/// The others went on by command. It installs that ballot, and then the rows of its
/// log go.
#[test]
fn a_voter_installs_a_ballot_by_command_after_its_log() {
    use coord_consensus::frames::rows::{entries_key, log_key};
    let mut domain = a_log_that_one_voter_has(12);
    let after = ExecutionPosition::new(12).unwrap();
    let keys = [log_key(epoch()), entries_key(epoch(), after)];
    assert!(keys.iter().all(|key| domain.rows[1][key].is_some()));
    domain.voter(2).set_leads_by_frame(false);
    domain.lost_syncs.clear();
    domain.campaign(2, ballot(3, 2));
    domain.run();
    let won = domain.voter(2).won().expect("it leads by command").clone();
    domain.cut_off.clear();
    let sync = peer_event(r(2), ProtocolMessage::Sync(won));
    let effects = domain.frame(1).step(sync);
    let early = domain.frame(1).steps_aside();
    assert!(early.is_none(), "its promise is not durable");
    domain.take(1, effects);
    domain.go_back(1);
    domain.run();
    let rejections = domain.voter(1).take_rejections();
    let synced = domain.voter(1).ballots().synced();
    assert_eq!(synced, ballot(3, 2), "{rejections:?}");
    assert!(!domain.voter(1).is_parked());
    assert!(keys.iter().all(|key| domain.rows[1][key].is_none()));
}

/// It waits for the log's parts when another candidate comes. It is the voter that
/// it was, promises, and says what it had.
#[test]
fn a_voter_on_its_way_promises_another_ballot() {
    let mut domain = Chained::going_on([(20, 12), (20, 12), (20, 12)]);
    domain.lost_parts = true;
    domain.campaign(1, ballot(2, 1));
    domain.run();
    // It has executed none of the commands that the Sync names.
    assert!(domain.crossings[0].is_some() && domain.crossings[2].is_some());
    let log = coord_consensus::frames::rows::log_key(epoch());
    assert!(domain.rows[1].contains_key(&log) && !domain.rows[0].contains_key(&log));
    // The voter that leads is lost, and one that is on its way stands.
    domain.cut_off = vec![1];
    domain.lost_parts = false;
    domain.campaign(2, ballot(3, 2));
    domain.run();
    assert_eq!(domain.frame(0).quorum().ballot(), ballot(3, 2));
    assert_eq!(domain.frame(2).quorum().ballot(), ballot(3, 2));
    domain.cut_off.clear();
    for _ in 0..3 {
        domain.tick(2);
    }
    domain.all_follow(2, ballot(3, 2), 12, 20);
}

/// It is on its way, and hears nothing of the next campaign: the leader that it asks
/// for the log is lost, and another one leads. The Syncs of that one are enough.
#[test]
fn a_voter_on_its_way_follows_the_sync_of_a_newer_ballot() {
    let mut domain = Chained::going_on([(20, 12), (20, 12), (20, 12)]);
    domain.lost_parts = true;
    domain.campaign(1, ballot(2, 1));
    domain.run();
    assert!(domain.crossings[0].is_some());
    domain.lost_parts = false;
    domain.cut_off = vec![0];
    for _ in 0..3 {
        domain.tick(2);
    }
    assert!(domain.frames[2].is_some());
    domain.frame(2).campaign(ballot(3, 2));
    domain.take_by_frame(2, &[]);
    for _ in 0..4 {
        domain.tick(2);
    }
    assert!(domain.frame(2).leads());
    domain.cut_off = vec![1];
    for _ in 0..4 {
        domain.tick(2);
    }
    assert!(domain.frames[0].is_some());
    assert_eq!(domain.frame(0).quorum().ballot(), ballot(3, 2));
}

/// A page opens while it waits for the last part of the log. It executes and compares
/// that first, and joins after.
#[test]
fn a_voter_on_its_way_compares_a_page_before_the_step() {
    let mut domain = Chained::going_on([(20, 12), (20, 12), (20, 12)]);
    domain.lost_parts = true;
    domain.held = vec![0];
    domain.campaign(1, ballot(2, 1));
    domain.run();
    assert!(domain.crossings[0].is_some());
    let after = ExecutionPosition::new(12).unwrap();
    let at = domain.voter(0).quorum().ballot();
    let page = Chained::new([(20, 20); 3]);
    let page = page.page(1, at, after).unwrap();
    domain.hears(0, 1, page);
    assert!(domain.voter(0).catching_up());
    domain.lost_parts = false;
    for _ in 0..3 {
        domain.tick(0);
        domain.tick(1);
    }
    assert!(domain.frames[0].is_none());
    assert!(domain.voter(0).catching_up());
    domain.held.clear();
    domain.take(0, Vec::new());
    for _ in 0..4 {
        domain.tick(1);
        domain.tick(2);
    }
    domain.all_follow(1, ballot(2, 1), 12, 20);
}

/// Nobody gives it what a voter that it counts executed. Of the campaigns that are due
/// here after that, each second one is held back, so another voter gets to stand.
#[test]
fn a_candidate_that_cannot_catch_up_lets_another_stand() {
    let mut domain = Chained::going_on([(20, 20), (20, 12), (20, 20)]);
    domain.lost_pulls = true;
    let mut number = 2;
    for _ in 0..2 {
        domain.campaign(1, ballot(number, 1));
        domain.run();
        domain.campaign(1, ballot(number + 1, 1));
        domain.run();
        let campaign = domain.voter(1).campaign_state().unwrap();
        assert_eq!(campaign.ballot(), ballot(number, 1));
        assert_eq!(domain.voter(2).ballots().promised(), ballot(number, 1));
        let held = |r: &FollowerRejection| matches!(r, FollowerRejection::BehindVoters { needed, .. } if needed.get() == 20);
        assert!(domain.voter(1).take_rejections().iter().any(held));
        number += 1;
    }
    domain.campaign(2, ballot(number, 2));
    for _ in 0..4 {
        domain.run();
        domain.tick(2);
    }
    assert!(domain.frame(2).leads());
    assert_eq!(domain.frame(0).quorum().ballot(), ballot(number, 2));
}

/// What a per-command voter says beside its pages.
fn of_commands(to: Ballot, from: u8, label: Ballot, executed: u64) -> ProtocolMessage {
    ProtocolMessage::FrameLog(FrameMessage::Report {
        ballot: to,
        replica: r(from),
        store: coord_types::ids::StoreInstanceId([from; 16]),
        label,
        executed: ExecutionPosition::new(executed).unwrap(),
        heard: ExecutionPosition::new(executed).unwrap(),
        log: None,
    })
}

impl Chained {
    fn hears(&mut self, i: u8, from: u8, message: ProtocolMessage) {
        let effects = self.voter(i).step(peer_event(r(from), message));
        self.take(i, effects);
    }
}

/// Voters 1 and 2 accepted 13 to 20, so they are decided. Voter 0 alone installed an
/// older frame ballot with them, and voter 2 alone a newer ballot by command. The
/// candidate has voter 2's position without its pages, and voter 0's log. It counts
/// voter 0 and itself, whose newest label is the log's: it goes by that log, and never
/// by voter 0's report of it for a candidate by command.
#[test]
fn a_newer_label_without_its_pages_is_not_counted() {
    let to = ballot(5, 1);
    for leads in [true, false] {
        for log_last in [true, false] {
            let mut domain = Chained::new([(20, 12), (20, 12), (20, 12)]);
            domain.held = vec![0, 1, 2];
            domain.voter(1).set_leads_by_frame(leads);
            domain.campaign(1, to);
            domain.sent.clear();
            let mut said = [
                (2, of_commands(to, 2, ballot(4, 2), 12)),
                (0, of_a_log(to, 0, ballot(3, 0), 12, 12)),
            ];
            if !log_last {
                said.swap(0, 1);
            }
            for (from, message) in said {
                domain.hears(1, from, message);
            }
            assert!(domain.voter(1).won().is_none());
            let mut step = domain.voter(1).take_frame_step();
            if log_last {
                // It had heard of a newer label by then, so it counts first.
                assert_eq!(step, None, "without the pages of voter 0");
                let asks = |(from, to, m): &(u8, u8, ProtocolMessage)| {
                    let asks = matches!(m, ProtocolMessage::ReportPageRequest { .. });
                    asks && (*from, *to) == (1, 0)
                };
                assert!(domain.sent.iter().any(asks), "it asks for them at once");
                let report = RecoveryReport {
                    replica: r(0),
                    ballot: to,
                    committed_ballot: ballot(3, 0),
                    entries: Vec::new(),
                };
                let store = coord_types::ids::StoreInstanceId([0; 16]);
                for page in coord_consensus::paginate(&report, store, 8) {
                    domain.hears(1, 0, ProtocolMessage::ReportPage(page));
                }
                step = domain.voter(1).take_frame_step();
            }
            let Some(FrameStep::Follow { start, reports, .. }) = &step else {
                panic!("{step:?} {:?}", domain.voter(1).take_rejections());
            };
            let from: Vec<_> = reports.iter().map(|(from, _, _)| *from).collect();
            assert_eq!((start.position.get(), from), (12, vec![r(0)]));
            domain.run();
            assert_eq!(domain.syncs, 0);
        }
    }
}

/// The frame machine selects at the first majority, itself in it, so the report with
/// the log comes before one of a lower voter without it.
#[test]
fn the_report_with_the_log_comes_first() {
    let to = ballot(5, 1);
    let mut domain = Chained::new([(20, 20), (20, 9), (20, 20)]);
    domain.held = vec![1];
    domain.campaign(1, to);
    domain.sent.clear();
    domain.hears(1, 0, of_commands(to, 0, ballot(1, 0), 20));
    // The log has one entry that its voter didn't execute.
    let mut said = of_a_log(to, 2, ballot(3, 2), 12, 20);
    if let ProtocolMessage::FrameLog(FrameMessage::Report { log: Some(log), .. }) = &mut said {
        log.accepted.position = ExecutionPosition::new(21).unwrap();
    }
    domain.hears(1, 2, said);
    assert_eq!(domain.voter(1).take_frame_step(), None, "it is behind");
    domain.held.clear();
    for _ in 0..3 {
        domain.tick(1);
    }
    let step = domain.voter(1).take_frame_step();
    let Some(FrameStep::Follow { reports, .. }) = &step else {
        panic!("{step:?} {:?}", domain.voter(1).take_rejections());
    };
    let from: Vec<_> = reports.iter().map(|(from, _, _)| *from).collect();
    assert_eq!(from, [r(2), r(0)]);
    // The machine takes them in this order, and is a candidate still. The other way
    // around it would have a majority before it hears of the log, and give up.
    for in_order in [true, false] {
        let mut step = step.clone().unwrap();
        if let FrameStep::Follow { reports, .. } = &mut step
            && !in_order
        {
            reports.reverse();
        }
        let start = usize::try_from(step.start().get()).unwrap();
        let past = domain.commands[start..20].iter();
        let past = past.map(|(_, p)| LogEntry::Command(p.clone())).collect();
        let mut crossing = Crossing::new(domain.voter(1), Limits::default(), step, past).unwrap();
        let asks = !sent_to(&crossing.sends(), r(2)).is_empty();
        assert_eq!(
            asks, in_order,
            "it asks the voter with the log for its entries"
        );
    }
}

/// A candidate is on its way to a log when its campaign ends, and takes a page as a
/// follower. The crossing doesn't stand then.
#[test]
fn a_voter_that_takes_pages_drops_its_crossing() {
    let to = ballot(5, 1);
    let mut domain = Chained::new([(20, 12), (20, 12), (20, 12)]);
    domain.held = vec![0, 1, 2];
    domain.campaign(1, to);
    domain.sent.clear();
    domain.hears(1, 2, of_a_log(to, 2, ballot(3, 2), 12, 12));
    let step = domain.voter(1).take_frame_step().unwrap();
    assert!(matches!(step, FrameStep::Follow { .. }));
    let begin = |f: &Follower| Crossing::new(f, Limits::default(), step.clone(), Vec::new());
    let crossing = begin(domain.voter(1)).unwrap();
    let superseded = ProtocolMessage::Committed {
        ballot: ballot(6, 0),
        through: 1,
    };
    domain.hears(1, 0, superseded);
    assert!(crossing.stands(domain.voter(1)));
    let after = ExecutionPosition::new(12).unwrap();
    let page = Chained::new([(20, 20); 3]);
    let page = page.page(2, ballot(1, 0), after).unwrap();
    domain.hears(1, 2, page);
    assert!(domain.voter(1).catching_up());
    assert!(!crossing.stands(domain.voter(1)));
    assert!(begin(domain.voter(1)).is_err());
}

/// A candidate that would lead by command heard of a log, and lacks how far another
/// voter executed: it asks that voter again too.
#[test]
fn a_candidate_that_heard_of_a_log_asks_for_a_lost_position() {
    let to = ballot(5, 1);
    let mut domain = Chained::new([(20, 12), (20, 9), (20, 20)]);
    domain.held = vec![0, 1];
    domain.voter(1).set_leads_by_frame(false);
    domain.voter(0).set_takes_part_by_frame(false);
    domain.voters[2] = None;
    domain.campaign(1, to);
    domain.sent.retain(|(_, to, _)| *to == 0);
    domain.hears(1, 2, of_a_log(to, 2, ballot(3, 2), 12, 20));
    domain.run();
    let asks = |domain: &mut Chained| {
        let effects = domain.voter(1).request_report_pages();
        sent_to(&effects, r(0))
            .iter()
            .any(|m| matches!(m, ProtocolMessage::ReportPageRequest { .. }))
    };
    assert!(asks(&mut domain));
    domain.hears(1, 0, of_commands(to, 0, ballot(1, 0), 12));
    assert!(!asks(&mut domain));
}

/// It executes more after its log was laid out: the log it gives starts after that,
/// without it. Then the campaign came to its step, and what is said later makes no
/// other.
#[test]
fn a_step_is_current_and_given_once() {
    let mut domain = Chained::new([(20, 12), (20, 12), (20, 12)]);
    domain.held = vec![0, 1, 2];
    let to = ballot(2, 1);
    domain.campaign(1, to);
    domain.run();
    let next = domain.voter(1).next_executable().unwrap();
    assert_eq!(next, domain.commands[12].0);
    let done = AppliedOutcome {
        position: ExecutionPosition::new(13).unwrap(),
        revision: None,
        result_digest: Digest32(next.0.0),
        response: Vec::new(),
    };
    let more = domain.voter(1).applied(next, &done).unwrap();
    domain.take(1, more);
    let step = domain.voter(1).take_frame_step();
    let Some(FrameStep::First { start, entries, .. }) = &step else {
        panic!("{step:?} {:?}", domain.voter(1).take_rejections());
    };
    assert_eq!((start.get(), entries), (13, &domain.log(14..=20)));
    for from in [0, 2] {
        domain.hears(1, from, of_commands(to, from, ballot(1, 0), 12));
        domain.tick(1);
        assert_eq!(domain.voter(1).take_frame_step(), None);
    }
    assert!(domain.voter(1).won().is_none() && domain.syncs == 0);
}

/// The candidate has its step, or its Sync by command, and then hears of a voter that is
/// ahead. It asks for nothing more, and takes no page that was on its way: the step
/// would drop what the pages are to be compared with.
#[test]
fn a_candidate_with_its_step_takes_no_more_pages() {
    let to = ballot(2, 1);
    for leads in [true, false] {
        for taken in [false, true] {
            let mut domain = Chained::new([(20, 12), (20, 12), (20, 20)]);
            domain.held = vec![0, 1, 2];
            domain.voter(1).set_leads_by_frame(leads);
            if !leads {
                // It heard of an older log, so it may take pages while it selects.
                domain.voters[2] = None;
            }
            domain.campaign(1, to);
            domain.sent.retain(|(_, to, _)| *to == 0);
            if !leads {
                domain.hears(1, 2, of_a_log(to, 2, ballot(0, 2), 12, 12));
            }
            domain.run();
            let step = taken.then(|| domain.voter(1).take_frame_step()).flatten();
            assert_eq!(step.is_some(), leads && taken);
            assert_eq!(domain.voter(1).won().is_some(), !leads);
            assert_eq!(domain.pages, 0);
            if domain.voter(1).campaign_state().is_none() {
                continue;
            }
            if leads {
                domain.hears(1, 2, of_commands(to, 2, ballot(1, 0), 20));
                domain.tick(1);
                assert_eq!(domain.pages, 0);
            }
            let after = ExecutionPosition::new(12).unwrap();
            let at = domain.voter(1).quorum().ballot();
            let late = Chained::new([(20, 20); 3]).page(2, at, after).unwrap();
            let ignored = domain.voter(1).catch_up_paths().ignored_campaign;
            domain.hears(1, 2, late);
            assert!(!domain.voter(1).catching_up());
            let now = domain.voter(1).catch_up_paths().ignored_campaign;
            assert_eq!(now, ignored + 1);
            if leads && !taken {
                let step = domain.voter(1).take_frame_step();
                assert!(
                    matches!(&step, Some(FrameStep::First { start, .. }) if start.get() == 12),
                    "{step:?}"
                );
            }
        }
    }
}

/// A campaign that ends before its step is taken takes the step with it, and the voter
/// takes pages as a follower again.
#[test]
fn a_step_ends_with_its_campaign() {
    let to = ballot(2, 1);
    let superseded = ProtocolMessage::Committed {
        ballot: ballot(3, 2),
        through: 1,
    };
    let refused = ProtocolMessage::PromiseRefused {
        ballot: to,
        replica: r(2),
        executed: ExecutionPosition::new(20).unwrap(),
    };
    for ends in [superseded, refused] {
        let mut domain = Chained::new([(20, 12), (20, 12), (20, 20)]);
        domain.held = vec![0, 1, 2];
        domain.campaign(1, to);
        domain.sent.retain(|(_, to, _)| *to == 0);
        domain.run();
        domain.hears(1, 2, ends);
        assert!(domain.voter(1).campaign_state().is_none());
        assert_eq!(domain.voter(1).ballots().promised(), to);
        let after = ExecutionPosition::new(12).unwrap();
        let page = Chained::new([(20, 20); 3]);
        let page = page.page(2, ballot(1, 0), after).unwrap();
        domain.hears(1, 2, page);
        assert!(domain.voter(1).catching_up());
        assert_eq!(domain.voter(1).take_frame_step(), None);
    }
}

/// A Sync by command that was bound before a crash goes out again, whatever this
/// voter's later campaigns lead by.
#[test]
fn a_bound_sync_is_sent_again_with_the_feature_on() {
    for leads in [false, true] {
        let mut domain = Chained::new([(20, 20), (20, 20), (20, 20)]);
        let to = ballot(1, 1);
        domain.voters[1] = Some(chained_voter(1, to, &domain.commands.clone(), 20, 20));
        domain.voter(1).set_leads_by_frame(leads);
        let decision = SyncDecision {
            ballot: to,
            source_ballot: ballot(1, 0),
            entries: BTreeMap::new(),
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        let effects = domain.voter(1).resume_campaign(decision);
        domain.take(1, effects);
        assert!(domain.syncs > 0, "{leads}");
    }
}

/// Voter 0 in the frame ballot (3, 0), whose log starts at 12 and has one command.
fn a_frame_voter_with_a_command() -> (Replica, coord_consensus::PayloadRecordV1) {
    let config = ReplicaConfig {
        identity: identity(0),
        frontend: FRONTEND,
        capacity: 32,
        start: ExecutionPosition::new(12).unwrap(),
        limits: Default::default(),
    };
    let mut replica = Replica::new(config, ballot(3, 0), true).unwrap();
    replica.step(boot_event(0));
    settle_frames(&mut replica);
    replica.step(admission(13, 7).1);
    settle_frames(&mut replica);
    let LogEntry::Command(payload) = &replica.machine().entries()[0] else {
        panic!("a command")
    };
    let payload = payload.clone();
    (replica, payload)
}

/// Its batches are durable, and what it says then.
fn settle_frames(replica: &mut Replica) -> Vec<Effect> {
    let mut said = Vec::new();
    loop {
        let effects = replica.cut();
        let done = durable_events(&effects);
        said.extend(effects);
        for event in &done {
            said.extend(replica.step(event.clone()));
        }
        if done.is_empty() && !replica.owes_cut() {
            return said;
        }
    }
}

/// A command may have been decided by votes that rest on a payload in the log of a
/// voter that went into a frame ballot since. No majority is in that ballot, and the
/// newest label is one by command, whose voter has the command without its payload. The
/// candidate has the payload from the log, and proposes the command again. Were the frame
/// voter's report empty, it would decide the command as nothing.
#[test]
fn a_payload_in_the_log_of_a_frame_voter_counts() {
    let (mut frames, payload) = a_frame_voter_with_a_command();
    let command = CommandId::from_canonical(&payload.retry_key, &payload.logical);
    let to = ballot(5, 1);
    let label = ballot(4, 2);
    let commands = chained_commands();
    let mut records: Vec<_> = (1..=12)
        .map(|n| (commands[n - 1].0, chained_record(&commands, n)))
        .collect();
    let named = CommandRecord {
        phase: Phase::Accept,
        deps: vec![commands[11].0],
        payload: Some(payload.admission_digest()),
        ..chained_record(&commands, 1)
    };
    records.push((command, named));
    let mut candidate = Follower::recover_with_syncs(
        FollowerConfig {
            identity: identity(1),
            quorum: quorum(label),
            genesis: ballot(0, 0),
            frontend: FRONTEND,
            capacity: 32,
        },
        Some(coord_consensus::PromiseRecordV1 {
            promised: label,
            synced: label,
        }),
        None,
        records,
        commands[..12].iter().cloned(),
        vec![(
            label,
            SyncDecision {
                ballot: label,
                source_ballot: ballot(1, 0),
                entries: BTreeMap::new(),
                reproposed: BTreeSet::new(),
                counted: Default::default(),
                nothing: Default::default(),
            },
        )],
        ExecutionPosition::new(12).unwrap(),
    )
    .restore_execution(
        ExecutionPosition::new(12).unwrap(),
        commands[..12].iter().map(|(c, _)| *c),
    );
    candidate.set_takes_part_by_frame(true);
    candidate.set_selection_rules(DECIDE_NOTHING);
    candidate.step(boot_event(1));

    let mut effects = candidate.campaign(to);
    let (mut pages, mut payloads) = (0, 0);
    for round in 0..40 {
        if round > 0 && effects.is_empty() {
            // Nothing came of asking again: voter 2 doesn't come back.
            effects = candidate.request_report_pages();
            effects.extend(candidate.end_report_wait());
        }
        let mut next = Vec::new();
        for event in durable_events(&effects) {
            next.extend(candidate.step(event));
        }
        for message in sent_to(&effects, r(0)) {
            frames.step(peer_event(r(1), message));
        }
        for message in sent_to(&settle_frames(&mut frames), r(1)) {
            pages += usize::from(matches!(message, ProtocolMessage::ReportPage(_)));
            payloads += usize::from(matches!(message, ProtocolMessage::PayloadResponse { .. }));
            next.extend(candidate.step(peer_event(r(0), message)));
        }
        effects = next;
        if candidate.won().is_some() {
            break;
        }
    }
    let won = candidate
        .won()
        .unwrap_or_else(|| panic!("no selection: {pages} pages, {payloads} payloads"));
    assert_eq!(won.source_ballot, label);
    let as_nothing = won.entries.get(&command).map(|e| e.admission)
        == Some(Some(coord_consensus::NOTHING_ADMISSION));
    assert!(!as_nothing && won.nothing.is_empty(), "decided as nothing");
    assert!(won.entries.contains_key(&command) || won.reproposed.contains(&command));
    assert!(pages > 0 && payloads > 0);
}

/// A voter promised, and an old leader's frontier then brings it more of the log that it
/// follows. A candidate by command that asks for the report's pages again gets the same
/// ones. If they were made from the log as it is by then, the candidate couldn't use them
/// beside a page that it had.
#[test]
fn the_pages_of_a_frame_voters_report_stay_as_they_were() {
    let old = ballot(3, 2);
    let mut voters: Vec<Replica> = (0..3)
        .map(|i| {
            let config = ReplicaConfig {
                identity: identity(i),
                frontend: FRONTEND,
                capacity: 32,
                start: ExecutionPosition::new(12).unwrap(),
                limits: Default::default(),
            };
            let mut voter = Replica::new(config, old, i == 2).unwrap();
            voter.step(boot_event(i));
            settle_frames(&mut voter);
            voter
        })
        .collect();
    // Until nothing is said. Gives what `cut_off` didn't hear.
    let run = |voters: &mut Vec<Replica>, first: Vec<Effect>, cut_off: Option<u8>| {
        let mut lost = Vec::new();
        let mut sent: VecDeque<(u8, Vec<Effect>)> = VecDeque::from([(2, first)]);
        while let Some((from, effects)) = sent.pop_front() {
            for to in (0..3u8).filter(|to| *to != from) {
                for message in sent_to(&effects, r(to)) {
                    if Some(to) == cut_off {
                        lost.push(message);
                        continue;
                    }
                    let voter = &mut voters[usize::from(to)];
                    let mut said = voter.step(peer_event(r(from), message));
                    said.extend(settle_frames(voter));
                    said.extend(voter.sends());
                    sent.push_back((to, said));
                }
            }
        }
        lost
    };
    let submit = |voters: &mut Vec<Replica>, n: u64| {
        let mut said = voters[2].step(admission(n, 7).1);
        said.extend(settle_frames(&mut voters[2]));
        said
    };
    let said = submit(&mut voters, 13);
    run(&mut voters, said, None);
    let said = submit(&mut voters, 14);
    let lost = run(&mut voters, said, Some(0));
    assert_eq!(voters[0].machine().entries().len(), 1);
    assert_eq!(voters[2].machine().decided(), 2);

    let to = ballot(5, 1);
    let campaign = ProtocolMessage::NewLeader {
        ballot: to,
        executed: ExecutionPosition::new(12).unwrap(),
        store: identity(1).store,
    };
    voters[0].step(peer_event(r(1), campaign));
    settle_frames(&mut voters[0]);
    assert_eq!(voters[0].promised(), to);
    let pages = |voter: &mut Replica| {
        let ask = ProtocolMessage::ReportPageRequest {
            ballot: to,
            pages: Vec::new(),
        };
        let mut said = voter.step(peer_event(r(1), ask));
        said.extend(settle_frames(voter));
        said.extend(voter.sends());
        let pages = sent_to(&said, r(1)).into_iter();
        let pages = pages.filter(|m| matches!(m, ProtocolMessage::ReportPage(_)));
        pages.collect::<Vec<_>>()
    };
    let before = pages(&mut voters[0]);
    let named = |pages: &[ProtocolMessage]| match pages {
        [ProtocolMessage::ReportPage(page)] => page.entries.len(),
        other => panic!("one page, and not {other:?}"),
    };
    assert!(named(&before) <= 1);

    // What it missed, late: the frontier with the second command.
    let decided = lost.into_iter().rev().find(|m| {
        matches!(m, ProtocolMessage::FrameLog(FrameMessage::Decided { through, .. })
            if through.position.get() == 14)
    });
    let decided = decided.expect("the leader said it");
    let mut said = voters[0].step(peer_event(r(2), decided));
    said.extend(settle_frames(&mut voters[0]));
    for message in sent_to(&said, r(2)) {
        let mut parts = voters[2].step(peer_event(r(0), message));
        parts.extend(settle_frames(&mut voters[2]));
        run(&mut voters, parts, Some(1));
    }
    assert_eq!(
        voters[0].machine().entries().len(),
        2,
        "it learned the rest"
    );
    assert_eq!(voters[0].promised(), to);
    assert_eq!(pages(&mut voters[0]), before);

    // It leaves the log, and still gives those.
    let commands = chained_commands();
    let mut left = chained_rows(Phase::Commit, 0, (to, old), &commands, 12, 12);
    left.set_takes_part_by_frame(true);
    left.take_place(Box::new(voters.swap_remove(0))).unwrap();
    assert!(left.is_parked());
    let ask = ProtocolMessage::ReportPageRequest {
        ballot: to,
        pages: Vec::new(),
    };
    let said = left.step(peer_event(r(1), ask));
    let mut again = sent_to(&said, r(1));
    again.retain(|m| matches!(m, ProtocolMessage::ReportPage(_)));
    assert_eq!(again, before);
}
