//! A domain that goes from ballots by command to ballots by frame while it runs, in a
//! simulator (TIP-0003 phase F4, Section 7 of `docs/tip-0003-perf2.md`).
//!
//! `protocol_sim` has voters by command and `frame_sim` voters by frame. Here a voter
//! is either, as its store says, and becomes the other as `coordd`'s node has it do:
//! [`Sim::change`] is `Node::change_role`, and [`Sim::boot`] is a restart, with the
//! daemon's own [`frame_voter::restore`]. Each voter learns at a time of its own that
//! all read a frame ballot's messages, and turns the feature on at a later one.
//!
//! What is checked, in every run: voters execute one order; a command has one position
//! and one result, wherever it was released; what the votes by command decide,
//! counted as they become durable, is executed with the value that they chose, after what
//! it depends on, and before any command that came later; no voter stops; and once the
//! faults stop, every command is answered, every voter executes everything, and they are
//! all by frame if all have the feature on. A configuration that came to its end goes no
//! further than that: the end is the last command that is executed (rule 13).
//!
//! `SWITCH_SIM_ONE=ROW,VOTERS,SEED` runs one, and says what happens in it with
//! `SWITCH_SIM_LOG=1`. `SWITCH_SIM_SEEDS=N` sets how many seeds a row runs.
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use coord_consensus::frames::crossing::Crossing;
use coord_consensus::frames::machine::Limits;
use coord_consensus::frames::replica::{Replica, ReplicaConfig};
use coord_consensus::frames::rows::{
    ENTRIES_TAG, EntriesRowV1, decode_entries, decode_log, entries_key, entries_position,
    executed_rows, log_key, staged_position,
};
use coord_consensus::frames::wire::{FrameMessage, LogEntry};
use coord_consensus::rows::{
    DEPENDENCY_TAG, PROPOSAL_TAG, decode_dependency, decode_payload, decode_promise,
    decode_proposal, decode_sync, promise_key,
};
use coord_consensus::{
    AppliedOutcome, BallotConfiguration, CatchUpEntry, CommandRecord, ConfigurationIdentity,
    FastAck, Follower, FollowerConfig, FollowerRejection, FrameStep, Leader, LeaderConfig, Learned,
    LearningMode, PayloadRecordV1, Phase, ProtocolMessage, ReplicaRole, SelectionRules, SlowAck,
    SubmissionRefusal, SyncDecision, Vote, VoteSet, demoted_path, is_nothing,
};
use coord_core::capability::{AdmissionReceipt, AttestedAdmission, VerifierToken};
use coord_core::effect::{BarrierId, BootId, Effect, PeerId, StoreUpdate};
use coord_core::event::{
    AdmittedRequest, AuthenticatedPeerMessage, Event, PeerProvenance, StorageEvent,
};
use coord_core::machine::DeterministicMachine;
use coord_daemon::frame_voter::{self, Restored};
use coord_storage::protocol::{FrameLogRows, RecoveredProtocol, recover_follower};
use coord_store_api::registry::Collection;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition,
    LocalJournalSeq, NamespaceId, ReplicaId, ReplicaIncarnation, RequestSequence, SessionId,
    StoreInstanceId,
};
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::wire_v1::{MessageV1, PeerRole, RequestV1};
use coord_types::{CommandId, RetryKey};

type Rows = BTreeMap<(u16, Vec<u8>), Vec<u8>>;

const MILLION: usize = 1_000_000;
const FRONTEND: PeerId = PeerId {
    replica: ReplicaId([0xf0; 16]),
    incarnation: ReplicaIncarnation::ZERO,
};
const DOMAIN: DomainId = DomainId([2; 16]);
/// The keys that commands write.
const KEYS: u64 = 3;
/// Never, for a switch.
const NEVER: u32 = u32::MAX;

/// Every other seed: two commands to a message or a row, and few to a batch.
const SMALL: Limits = Limits {
    frame: 1_500,
    batch: 5_000,
    open: 40,
    keep: 5,
    keep_bytes: 1_000_000,
};

/// Rates are in a million: a step's, a message's or a presentation's.
#[derive(Clone, Copy, Debug)]
struct Knobs {
    steps: u32,
    commands: u64,
    admit: usize,
    /// How many of the voters a presentation reaches.
    reach: usize,
    loss: usize,
    dup: usize,
    crash: usize,
    restart: usize,
    campaign: usize,
    /// The leader or a follower cut off, for that many steps.
    cut_off: usize,
    cut_steps: u32,
    /// A crash after a voter's step is durable, and before what follows it is.
    step_crash: usize,
    /// The only voter in a frame ballot cut off, and another campaigns.
    alone: usize,
    /// And before that it is asked for the end of the configuration.
    end: usize,
    /// Who left its log and is in no other ballot yet crashes.
    parked_crash: usize,
    /// The leader by command crashes for long while a follower with the feature on
    /// lacks the payload of a command that it has.
    holder_crash: usize,
    /// Every voter crashes at once.
    all_crash: usize,
    /// A Sync, or a page of a report, lost.
    sync_loss: usize,
    page_loss: usize,
    /// A turn in which a voter does not execute what it can.
    idle: usize,
    /// Only one voter turns the feature on while the faults last.
    one_leads: bool,
}

const BASE: Knobs = Knobs {
    steps: 3_000,
    commands: 60,
    admit: 40_000,
    reach: MILLION,
    loss: 20_000,
    dup: 20_000,
    crash: 1_000,
    restart: 20_000,
    campaign: 1_500,
    cut_off: 0,
    cut_steps: 200,
    step_crash: 0,
    alone: 0,
    end: 0,
    parked_crash: 0,
    holder_crash: 0,
    all_crash: 0,
    sync_loss: 0,
    page_loss: 0,
    idle: 0,
    one_leads: false,
};

const ROWS: [u8; 10] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];

const fn knobs(row: u8) -> Knobs {
    match row {
        // The switch, with what a network does.
        1 => BASE,
        // Crashes between a step and what follows it.
        2 => Knobs {
            step_crash: 30_000,
            crash: 2_500,
            campaign: 3_000,
            ..BASE
        },
        // A frame ballot that one voter alone is in, which then comes back.
        3 => Knobs {
            alone: MILLION,
            campaign: 2_500,
            admit: 80_000,
            commands: 100,
            ..BASE
        },
        // The same, and it crashes on its way out of its log: before it is in another
        // ballot, or before the log's rows are gone.
        4 => Knobs {
            alone: 600_000,
            parked_crash: 8_000,
            campaign: 2_500,
            crash: 1_500,
            admit: 80_000,
            commands: 100,
            ..BASE
        },
        // One voter leads by frame and the others by command.
        5 => Knobs {
            one_leads: true,
            alone: 300_000,
            admit: 80_000,
            commands: 100,
            campaign: 5_000,
            ..BASE
        },
        // Voters far behind.
        6 => Knobs {
            cut_off: 2_000,
            cut_steps: 700,
            admit: 60_000,
            ..BASE
        },
        // Presentations that reach few, and elections one after another: selections
        // have much to propose again, and some of it nobody has the payload of.
        7 => Knobs {
            reach: 350_000,
            campaign: 8_000,
            crash: 2_000,
            holder_crash: 500_000,
            loss: 80_000,
            ..BASE
        },
        // Ballots that one voter installed, reports that come in part, and much that is
        // decided and that nobody executed.
        8 => Knobs {
            sync_loss: 900_000,
            page_loss: 600_000,
            idle: 990_000,
            campaign: 15_000,
            one_leads: true,
            admit: 60_000,
            ..BASE
        },
        // The power goes: every voter has what its disk has, and nothing else.
        9 => Knobs {
            all_crash: 3_000,
            campaign: 3_000,
            admit: 60_000,
            ..BASE
        },
        // Row 3, where the voter in a frame ballot of its own is asked for the end of
        // the configuration: that stays in its log if no majority comes to it.
        10 => Knobs {
            alone: MILLION,
            end: 700_000,
            parked_crash: 4_000,
            campaign: 2_500,
            admit: 80_000,
            commands: 100,
            ..BASE
        },
        _ => panic!("no such row"),
    }
}

struct Rng(u64);

impl Rng {
    const fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from((self.next() >> 11) % n as u64).unwrap()
    }

    fn chance(&mut self, of_a_million: usize) -> bool {
        of_a_million > 0 && self.below(MILLION) < of_a_million
    }
}

fn r(voter: usize) -> ReplicaId {
    ReplicaId([u8::try_from(voter).unwrap(); 16])
}

fn voter_of(replica: ReplicaId) -> usize {
    usize::from(replica.0[0])
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn genesis() -> Ballot {
    Ballot {
        epoch: epoch(),
        number: 0,
        leader: r(0),
    }
}

fn at(position: usize) -> ExecutionPosition {
    ExecutionPosition::new(position as u64).unwrap()
}

fn count(position: ExecutionPosition) -> usize {
    usize::try_from(position.get()).unwrap()
}

fn is_above(a: &Ballot, b: &Ballot) -> bool {
    a.compare_same_epoch(b).is_some_and(|o| o.is_gt())
}

fn quorum(ballot: Ballot, n: usize) -> BallotConfiguration {
    BallotConfiguration::c2_default(epoch(), ballot, (0..n).map(r).collect()).unwrap()
}

fn identity(me: usize, n: usize) -> ConfigurationIdentity {
    ConfigurationIdentity {
        cluster: ClusterId([1; 16]),
        domain: DOMAIN,
        epoch: epoch(),
        voters: (0..n).map(r).collect(),
        replica: r(me),
        incarnation: inc(),
        store: StoreInstanceId(r(me).0),
        role: ReplicaRole::Voter,
    }
}

const fn key_of(sequence: u64) -> u64 {
    (sequence.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40) % KEYS
}

fn request(sequence: u64) -> (CommandId, Vec<u8>) {
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: key_of(sequence).to_be_bytes().to_vec(),
            value: sequence.to_be_bytes().to_vec(),
            lease: None,
            prev_kv: false,
        }),
    );
    let key = RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DOMAIN,
        session_id: SessionId([3; 16]),
        client_instance_id: ClientInstanceId([4; 16]),
        request_sequence: RequestSequence::new(sequence).unwrap(),
    };
    let frame = MessageV1::Request(RequestV1::new(key, &request, 0, 0).unwrap())
        .encode()
        .unwrap();
    (CommandId::derive(&key, &request).unwrap(), frame)
}

/// The service's own command that ends the configuration.
fn end() -> (CommandId, Vec<u8>) {
    let to = epoch().checked_next().unwrap();
    let subject = Digest32([0x5b; 32]);
    let from = epoch();
    let operation = CanonicalOperation::EndConfiguration { from, to, subject };
    let request = LogicalRequest::new(NamespaceId([5; 16]), operation);
    let key = RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DOMAIN,
        session_id: SessionId([0; 16]),
        client_instance_id: ClientInstanceId([0; 16]),
        request_sequence: RequestSequence::new(to.get()).unwrap(),
    };
    let frame = MessageV1::Request(RequestV1::new(key, &request, 0, 0).unwrap())
        .encode()
        .unwrap();
    (CommandId::derive(&key, &request).unwrap(), frame)
}

fn receipt() -> AdmissionReceipt {
    AdmissionReceipt::submitting(
        VerifierToken::for_boundary(),
        AttestedAdmission {
            cluster: ClusterId([1; 16]),
            domain: DOMAIN,
            session: SessionId([3; 16]),
            rule_generation: 1,
            scope_ceiling: u32::MAX,
            receipt_id: Digest32([9; 32]),
            admitted_at_ticks: 0,
        },
    )
}

/// The result of a command at a position, which every voter must come to. A command
/// decided as nothing has another.
fn result_of(command: &CommandId, position: ExecutionPosition, nothing: bool) -> Digest32 {
    let mut digest = command.0;
    for (byte, of) in digest.0.iter_mut().zip(position.get().to_be_bytes()) {
        *byte ^= of;
    }
    digest.0[31] ^= u8::from(nothing);
    digest
}

enum Voter {
    Leader(Box<Leader>),
    Follower(Box<Follower>),
    Frame(Box<Replica>),
}

impl Voter {
    fn promised(&self) -> Ballot {
        match self {
            Voter::Leader(l) => l.ballots().promised(),
            Voter::Follower(f) => f.ballots().promised(),
            Voter::Frame(f) => f.promised(),
        }
    }

    /// The ballot that it votes in.
    fn active(&self) -> Ballot {
        match self {
            Voter::Leader(l) => l.config_quorum().ballot(),
            Voter::Follower(f) => f.quorum().ballot(),
            Voter::Frame(f) => f.quorum().ballot(),
        }
    }

    fn leads(&self) -> bool {
        match self {
            Voter::Leader(l) => !l.deposed(),
            Voter::Follower(_) => false,
            Voter::Frame(f) => f.leads(),
        }
    }

    fn next_executable(&self) -> Option<CommandId> {
        match self {
            Voter::Leader(l) => l.next_executable(),
            Voter::Follower(f) => f.next_executable(),
            Voter::Frame(f) => f.next_executable(),
        }
    }

    fn executed_through(&self) -> ExecutionPosition {
        match self {
            Voter::Leader(l) => l.executed_through(),
            Voter::Follower(f) => f.executed_through(),
            Voter::Frame(f) => f.executed_through(),
        }
    }

    fn executes_as_nothing(&self, command: &CommandId) -> bool {
        match self {
            Voter::Leader(l) => l.executes_as_nothing(command),
            Voter::Follower(f) => f.executes_as_nothing(command),
            Voter::Frame(f) => f.is_nothing(command),
        }
    }

    fn payload(&self, command: &CommandId) -> Option<&PayloadRecordV1> {
        match self {
            Voter::Leader(l) => l.payload(command),
            Voter::Follower(f) => f.payload(command),
            Voter::Frame(f) => f.payload(command),
        }
    }

    fn is_parked(&self) -> bool {
        matches!(self, Voter::Follower(f) if f.is_parked())
    }
}

enum Work {
    /// A batch, and the votes by command that it makes durable.
    Batch(BarrierId, Vec<StoreUpdate>, Vec<Vote>),
    /// The voter's state after so many commands.
    Execution(usize),
}

impl Work {
    /// Whether it has votes of a follower. A voter that led keeps its batches when it
    /// steps down, so what it is now does not say.
    fn has_follower_votes(&self) -> bool {
        let of_follower = |vote: &Vote| vote.replica() != vote.ballot().leader;
        matches!(self, Work::Batch(_, _, votes) if votes.iter().any(of_follower))
    }
}

/// A command that a store executed. Its rows moved to its position.
#[derive(Clone)]
struct Past {
    command: CommandId,
    decided: Option<CommandRecord>,
    payload: Option<PayloadRecordV1>,
}

struct Node {
    /// None while it is down.
    voter: Option<Voter>,
    /// On its way to a frame ballot.
    crossing: Option<Crossing>,
    step: Option<FrameStep>,
    /// What it won its ballot by command with.
    won: Option<SyncDecision>,
    /// Given to its journal, in order.
    queue: VecDeque<Work>,
    disk: Rows,
    /// What its store executed.
    past: Vec<Past>,
    /// The rows of a frame log that the store moved there, by what each follows.
    history: BTreeMap<ExecutionPosition, EntriesRowV1>,
    /// What its state has executed, durable or not.
    executed: Vec<CommandId>,
    boots: u8,
    /// How often its candidate's wait for reports was seen.
    waits: u32,
    /// The step at which it learns that all read a frame ballot's messages, and at
    /// which it turns the feature on.
    reports_at: u32,
    leads_at: u32,
    /// It isn't started before this step.
    down_until: u32,
    /// The highest promise that its disk had.
    promised: Option<Ballot>,
}

/// The row of a frame log that has the command after `position`, wherever the store
/// keeps it.
fn log_row(node: &Node, position: ExecutionPosition) -> Option<(ExecutionPosition, EntriesRowV1)> {
    let old = node.history.range(..=position).next_back();
    let old = old.map(|(after, row)| (*after, row.clone()));
    let live = Sim::protocol_rows(&node.disk, ENTRIES_TAG)
        .map(|(key, row)| (entries_position(key).unwrap(), decode_entries(row).unwrap()));
    old.into_iter().chain(live).find(|(after, row)| {
        *after <= position && count(position) - count(*after) < row.entries.len()
    })
}

struct Msg {
    from: usize,
    to: usize,
    message: ProtocolMessage,
}

struct Offer {
    sequence: u64,
    /// How many commands were offered before it.
    came: usize,
    answered: bool,
}

/// What the votes by command decided.
struct Decided {
    deps: Vec<CommandId>,
    /// Whether the value that they chose is nothing.
    nothing: bool,
    /// How many commands had come once all that it waits for was decided too.
    before: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default)]
struct Stats {
    executed: usize,
    crashes: usize,
    campaigns: usize,
    /// Steps of each kind that a voter began.
    first: usize,
    follow: usize,
    install: usize,
    /// Commands that a frame voter dropped from memory, and its messages of what only
    /// its store had.
    forgotten: usize,
    older: usize,
    /// Crossings that were dropped, and that went over.
    dropped: usize,
    over: usize,
    step_crashes: usize,
    parked: usize,
    parked_crashes: usize,
    /// Those that then installed a ballot by command, and another log.
    parked_to_command: usize,
    parked_to_frame: usize,
    /// Restarts of a frame voter behind its store, and by command with rows of a log.
    behind_store: usize,
    left_rows: usize,
    /// Leaders by command that turned the feature on.
    once_more: usize,
    alone: usize,
    /// Ends that a voter alone in its ballot put in its log, that left the log with it
    /// again, and that were executed.
    ends_asked: usize,
    ends_left: usize,
    ended: usize,
    /// Ballots by command won after one by frame was led.
    command_after_frame: usize,
    /// Commands decided by votes that some frame ballot's log had to carry.
    carried: usize,
    nothing: usize,
    nothing_by_frame: usize,
    /// Crashes of the only voter that had a command's payload.
    holder_crashes: usize,
    /// Every voter crashed at once, and some were in a frame ballot.
    all_crashes: usize,
    /// Voters that were cut off and then lacked ten commands or more.
    far_behind: usize,
    /// Syncs and pages of reports that were lost, and turns that executed nothing.
    syncs_lost: usize,
    pages_lost: usize,
    idle: usize,
    /// Presentations of what was executed before the log, answered again.
    released_again: usize,
    /// Decisions by a follower's vote that landed as it crashed, and batches with votes
    /// that didn't.
    decided_unheard: usize,
    votes_lost: usize,
}

struct Sim {
    n: usize,
    row: u8,
    seed: u64,
    knobs: Knobs,
    limits: Limits,
    rng: Rng,
    nodes: Vec<Node>,
    net: Vec<Msg>,
    offers: BTreeMap<CommandId, Offer>,
    next_sequence: u64,
    /// What was executed anywhere, in order, and whether as nothing.
    order: Vec<(CommandId, bool)>,
    votes: BTreeMap<(u64, ReplicaId, CommandId, Digest32), VoteSet>,
    decided: BTreeMap<CommandId, Decided>,
    /// Said to be decided as nothing.
    refused: BTreeSet<CommandId>,
    led_by_frame: BTreeSet<(u64, ReplicaId)>,
    step: u32,
    healing: bool,
    /// Cut off until then.
    cut_off: Option<(usize, u32)>,
    stats: Stats,
    log: bool,
}

impl Sim {
    fn new(row: u8, n: usize, seed: u64) -> Self {
        let knobs = knobs(row);
        let mixed = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (u64::from(row) << 32) ^ n as u64;
        let mut rng = Rng(mixed | 1);
        for _ in 0..8 {
            rng.next();
        }
        // All read the messages at one time, and learn it at others.
        let one = rng.below(n);
        let start = rng.below(knobs.steps as usize / 3);
        let mut nodes = Vec::new();
        for v in 0..n {
            let reports_at = u32::try_from(start + rng.below(400)).unwrap();
            let leads_at = reports_at + u32::try_from(rng.below(900)).unwrap();
            nodes.push(Node {
                voter: None,
                crossing: None,
                step: None,
                won: None,
                queue: VecDeque::new(),
                disk: Rows::new(),
                past: Vec::new(),
                history: BTreeMap::new(),
                executed: Vec::new(),
                boots: 0,
                waits: 0,
                reports_at,
                leads_at: if knobs.one_leads && v != one {
                    NEVER
                } else {
                    leads_at
                },
                down_until: 0,
                promised: None,
            });
        }
        let mut sim = Sim {
            n,
            row,
            seed,
            knobs,
            limits: if seed.is_multiple_of(2) {
                SMALL
            } else {
                Limits::default()
            },
            rng,
            nodes,
            net: Vec::new(),
            offers: BTreeMap::new(),
            next_sequence: 1,
            order: Vec::new(),
            votes: BTreeMap::new(),
            decided: BTreeMap::new(),
            refused: BTreeSet::new(),
            led_by_frame: BTreeSet::new(),
            step: 0,
            healing: false,
            cut_off: None,
            stats: Stats::default(),
            log: std::env::var_os("SWITCH_SIM_LOG").is_some(),
        };
        for v in 0..n {
            sim.boot(v);
        }
        sim
    }

    fn fail(&self, what: &str) -> ! {
        panic!("{}: {what}", self.here());
    }

    fn here(&self) -> String {
        let one = format!("SWITCH_SIM_ONE={},{},{}", self.row, self.n, self.seed);
        format!("step {} ({one})", self.step)
    }

    fn note(&self, what: impl FnOnce() -> String) {
        if self.log {
            println!("{:>5} {}", self.step, what());
        }
    }

    fn up(&self, v: usize) -> Option<&Voter> {
        self.nodes[v].voter.as_ref()
    }

    fn leader(&self) -> Option<usize> {
        let leads = |v: &usize| self.up(*v).is_some_and(Voter::leads);
        (0..self.n)
            .filter(leads)
            .max_by_key(|v| self.up(*v).map(|r| r.promised().number))
    }

    fn reports(&self, v: usize) -> bool {
        self.nodes[v].reports_at <= self.step
    }

    fn feature(&self, v: usize) -> bool {
        self.nodes[v].leads_at <= self.step
    }

    /// Commands decided as nothing when nobody has them, in half the runs.
    const fn selection_rules(&self) -> SelectionRules {
        SelectionRules {
            leave_out_unheld: true,
            decide_nothing: self.seed % 4 < 2,
        }
    }

    // A voter's store.

    /// Its rows of this kind, under keys of this tag.
    fn protocol_rows(disk: &Rows, tag: u8) -> impl Iterator<Item = (&Vec<u8>, &Vec<u8>)> {
        let protocol = Collection::ProtocolV1.id().0;
        let of = move |((c, key), _): &(&(u16, Vec<u8>), &Vec<u8>)| {
            *c == protocol && key.get(8) == Some(&tag)
        };
        disk.iter().filter(of).map(|((_, key), value)| (key, value))
    }

    fn command_in(key: &[u8]) -> CommandId {
        CommandId(Digest32(key[key.len() - 32..].try_into().unwrap()))
    }

    /// What `coordd` recovers of a store by command.
    fn recovered(&self, v: usize) -> RecoveredProtocol {
        let node = &self.nodes[v];
        let protocol = Collection::ProtocolV1.id().0;
        let payloads = Collection::PayloadV1.id().0;
        let promise = node.disk.get(&(protocol, promise_key(epoch())));
        let mut records: Vec<_> = Self::protocol_rows(&node.disk, DEPENDENCY_TAG)
            .map(|(key, row)| (Self::command_in(key), decode_dependency(row).unwrap()))
            .collect();
        let of_past = node.past.iter();
        records.extend(of_past.filter_map(|p| Some((p.command, p.decided.clone()?))));
        records.sort_by_key(|(command, _)| *command);
        let mut held: Vec<_> = node
            .disk
            .iter()
            .filter(|((c, _), _)| *c == payloads)
            .map(|((_, key), row)| (Self::command_in(key), decode_payload(row).unwrap()))
            // It is found by its command's record.
            .filter(|(c, _)| records.binary_search_by_key(c, |(c, _)| *c).is_ok())
            .collect();
        let of_past = node.past.iter().filter(|p| p.decided.is_some());
        held.extend(of_past.filter_map(|p| Some((p.command, p.payload.clone()?))));
        held.sort_by_key(|(command, _)| *command);
        let syncs = Self::protocol_rows(&node.disk, 0x03)
            .filter(|(key, _)| key.len() == 33)
            .map(|(_, row)| decode_sync(row).unwrap().decision)
            .map(|decision| (decision.ballot, decision));
        let past = node.past.iter().enumerate();
        let identities = past.map(|(i, p)| (p.command, at(i + 1)));
        RecoveredProtocol {
            promise: promise.map(|row| decode_promise(row).unwrap()),
            records,
            syncs: syncs.collect(),
            payloads: held,
            identities: identities.collect(),
            frontier: at(node.past.len()),
            ..RecoveredProtocol::default()
        }
    }

    fn frame_rows(&self, v: usize) -> Option<FrameLogRows> {
        let disk = &self.nodes[v].disk;
        let log = disk.get(&(Collection::ProtocolV1.id().0, log_key(epoch())))?;
        let entries = Self::protocol_rows(disk, ENTRIES_TAG)
            .map(|(key, row)| (entries_position(key).unwrap(), decode_entries(row).unwrap()));
        let protocol = Collection::ProtocolV1.id().0;
        let staged = disk.iter().filter_map(|((c, key), row)| {
            let (ballot, after) = (*c == protocol).then(|| staged_position(key))??;
            Some((ballot, after, decode_entries(row).unwrap()))
        });
        Some(FrameLogRows {
            log: decode_log(log).unwrap(),
            entries: entries.collect(),
            staged: staged.collect(),
        })
    }

    /// What a store executed after `after`, as a donor's page has it: up to the first
    /// command that it has no decided record of.
    fn page(&self, v: usize, after: ExecutionPosition) -> Vec<CatchUpEntry> {
        let past = self.nodes[v].past.iter().enumerate();
        let mut page = Vec::new();
        for (i, p) in past.skip(count(after)).take(16) {
            let nothing = p.decided.as_ref().is_some_and(CommandRecord::is_nothing);
            let by_frame = || {
                let (after, row) = log_row(&self.nodes[v], at(i))?;
                match &row.entries[i - count(after)] {
                    LogEntry::Command(payload) => Some(payload.clone()),
                    LogEntry::Nothing(_) => None,
                }
            };
            let payload = p.payload.clone().or_else(by_frame);
            if payload.is_none() && !nothing {
                break;
            }
            page.push(CatchUpEntry {
                command: p.command,
                payload,
                decided: p.decided.clone(),
                position: at(i + 1),
                revision: None,
                result_digest: result_of(&p.command, at(i + 1), nothing),
            });
        }
        page
    }

    /// One update as the store takes it: what is said of an executed command by name
    /// goes to its position.
    fn put(&mut self, v: usize, update: StoreUpdate) {
        let node = &mut self.nodes[v];
        let StoreUpdate {
            collection,
            key,
            value,
        } = update;
        let protocol = collection == Collection::ProtocolV1.id();
        let tag = key.get(8).copied().filter(|_| protocol && key.len() == 41);
        let of_command = tag.is_some_and(|t| t == DEPENDENCY_TAG || t == PROPOSAL_TAG)
            || collection == Collection::PayloadV1.id();
        if of_command {
            let command = Self::command_in(&key);
            if let Some(past) = node.past.iter_mut().find(|p| p.command == command) {
                if tag == Some(DEPENDENCY_TAG) {
                    past.decided = value.map(|row| decode_dependency(&row).unwrap());
                }
                return;
            }
        }
        if protocol
            && key == log_key(epoch())
            && let (Some(now), Some(before)) = (&value, node.disk.get(&(collection.0, key.clone())))
        {
            let (before, now) = (decode_log(before).unwrap(), decode_log(now).unwrap());
            let read = |key: &[u8]| Ok(node.disk.get(&(collection.0, key.to_vec())).cloned());
            for (after, row) in executed_rows(&before, &now, read).unwrap() {
                node.disk
                    .remove(&(collection.0, entries_key(epoch(), after)));
                node.history.insert(after, decode_entries(&row).unwrap());
            }
        }
        match value {
            Some(value) => node.disk.insert((collection.0, key), value),
            None => node.disk.remove(&(collection.0, key)),
        };
    }

    /// The next of the voter's work is durable, whether it lives or not.
    fn write(&mut self, v: usize) -> Option<Written> {
        match self.nodes[v].queue.pop_front()? {
            Work::Batch(barrier, updates, votes) => {
                for update in updates {
                    self.put(v, update);
                }
                for vote in votes {
                    self.count_vote(vote);
                }
                self.check_promise(v);
                Some(Written::Batch(barrier))
            }
            Work::Execution(count) => {
                let frames = self.frame_rows(v).map(|rows| rows.log.start.position);
                let node = &mut self.nodes[v];
                assert_eq!(count, node.past.len() + 1);
                let command = node.executed[count - 1];
                let row = |key| (Collection::ProtocolV1.id().0, key);
                let dependency = coord_consensus::rows::dependency_key(epoch(), &command);
                let proposal = coord_consensus::rows::proposal_key(epoch(), &command);
                let decided = node.disk.remove(&row(dependency));
                node.disk.remove(&row(proposal));
                let payload = coord_consensus::rows::payload_key(&command);
                let payload = node.disk.remove(&(Collection::PayloadV1.id().0, payload));
                let past = Past {
                    command,
                    decided: decided.map(|row| decode_dependency(&row).unwrap()),
                    payload: payload.map(|row| decode_payload(&row).unwrap()),
                };
                // Past the start of a frame log its rows have the payload.
                let nothing = past.decided.as_ref().is_some_and(CommandRecord::is_nothing);
                let by_frame = frames.is_some_and(|start| count as u64 > start.get());
                if past.payload.is_none() && !nothing && !by_frame {
                    self.fail(&format!(
                        "voter {v} executed {command:?} with no payload row"
                    ));
                }
                self.nodes[v].past.push(past);
                Some(Written::Execution(at(count)))
            }
        }
    }

    fn check_promise(&mut self, v: usize) {
        let key = (Collection::ProtocolV1.id().0, promise_key(epoch()));
        let Some(row) = self.nodes[v].disk.get(&key) else {
            return;
        };
        let promised = decode_promise(row).unwrap().promised;
        let before = self.nodes[v].promised.replace(promised);
        if before.is_some_and(|before| is_above(&before, &promised)) {
            self.fail(&format!("voter {v} promised {before:?}, then {promised:?}"));
        }
    }

    // Votes by command.

    fn count_vote(&mut self, vote: Vote) {
        let (ballot, command) = (vote.ballot(), vote.command());
        let of = (ballot.number, ballot.leader, command, vote.admission());
        let n = self.n;
        let set = self.votes.entry(of);
        let set = set.or_insert_with(|| VoteSet::new(quorum(ballot, n), command));
        let _ = set.add(vote);
        let Some(proposal) = set.proposal() else {
            return;
        };
        let fast = matches!(set.learned(), Some(Learned::Fast { .. }));
        if !fast && set.learned_slow().is_none() {
            return;
        }
        let deps = proposal.deps.clone();
        let nothing = is_nothing(&set.admission().expect("its votes have one"));
        if let Some(known) = self.decided.get(&command) {
            if known.nothing != nothing {
                self.fail(&format!("{command:?} is decided with two values"));
            }
            let set = |deps: &[CommandId]| deps.iter().copied().collect::<BTreeSet<_>>();
            if set(&known.deps) != set(&deps) {
                self.fail(&format!("{command:?} is decided after two sets"));
            }
            return;
        }
        self.note(|| {
            format!(
                "decided {command:?} at {}/{} after {deps:?}, fast {fast}",
                ballot.number,
                voter_of(ballot.leader)
            )
        });
        let decided = Decided {
            deps,
            nothing,
            before: None,
        };
        self.decided.insert(command, decided);
        let executed = self.order.iter().find(|(c, _)| *c == command).copied();
        self.check_value(command, executed.map(|(_, nothing)| nothing));
        self.close_decided();
    }

    /// What the votes chose is what is executed, and what the client hears.
    fn check_value(&self, command: CommandId, executed: Option<bool>) {
        let Some(decided) = self.decided.get(&command) else {
            return;
        };
        if executed.is_some_and(|nothing| nothing != decided.nothing) {
            self.fail(&format!(
                "{command:?} was decided as nothing {}, and executed as the other",
                decided.nothing
            ));
        }
        if !decided.nothing && self.refused.contains(&command) {
            self.fail(&format!("{command:?} was decided, and refused as nothing"));
        }
    }

    /// A decision holds against later commands once all that it waits for is decided or
    /// executed too: until then another ballot can put one before it.
    fn close_decided(&mut self) {
        let mut closed: BTreeSet<CommandId> = self.order.iter().map(|(c, _)| *c).collect();
        let holds = self.decided.iter().filter(|(_, d)| d.before.is_some());
        closed.extend(holds.map(|(c, _)| *c));
        let came = self.offers.len();
        loop {
            let open = self.decided.iter_mut();
            let mut open = open.filter(|(_, d)| d.before.is_none());
            let Some((command, decided)) =
                open.find(|(_, d)| d.deps.iter().all(|dep| closed.contains(dep)))
            else {
                return;
            };
            decided.before = Some(came);
            closed.insert(*command);
        }
    }

    /// A frame voter has nothing left of what it had by command and did not execute.
    fn check_left(&self, v: usize) {
        let node = &self.nodes[v];
        let Some(Voter::Frame(replica)) = &node.voter else {
            return;
        };
        if !node.queue.is_empty() || replica.owes_cut() {
            return;
        }
        let payloads = Collection::PayloadV1.id().0;
        let records = Self::protocol_rows(&node.disk, DEPENDENCY_TAG).count();
        let payloads = node.disk.keys().filter(|(c, _)| *c == payloads).count();
        if records + payloads > 0 {
            self.fail(&format!(
                "voter {v} goes by frame, and has {records} records and {payloads} payloads \
                 by command"
            ));
        }
    }

    /// What was decided stands where its votes put it.
    fn check_decided(&self) {
        let places: BTreeMap<CommandId, usize> =
            self.order.iter().map(|(c, _)| *c).zip(0..).collect();
        if let Some((command, _)) = self
            .order
            .iter()
            .find(|(c, nothing)| !nothing && self.refused.contains(c))
        {
            self.fail(&format!("{command:?} was refused as nothing, and executed"));
        }
        for (command, decided) in &self.decided {
            let Some(place) = places.get(command) else {
                self.fail(&format!("{command:?} was decided, and nobody executed it"));
            };
            let after = |dep: &CommandId| places.get(dep).is_some_and(|p| p < place);
            if !decided.deps.iter().all(after) {
                self.fail(&format!("{command:?} is before what it was decided after"));
            }
            // Commands on all keys conflict here, so what came later is after it. An
            // answer needs no check of its own: the order only grows, and a result is
            // released once its command is in it.
            for (earlier, _) in &self.order[..*place] {
                let came = self.offers[earlier].came;
                if decided.before.is_some_and(|before| came >= before) {
                    self.fail(&format!("{command:?} was decided before {earlier:?} came"));
                }
            }
        }
    }

    // Starting and stopping.

    /// A follower as this domain runs it.
    fn fit(&self, v: usize, follower: &mut Follower) {
        follower.set_learning(LearningMode::Full);
        follower.set_selection_rules(self.selection_rules());
        follower.set_takes_part_by_frame(self.reports(v));
        follower.set_leads_by_frame(self.feature(v));
        follower.track_execution_durability();
    }

    fn follower_config(&self, v: usize, active: Ballot) -> FollowerConfig {
        FollowerConfig {
            identity: identity(v, self.n),
            quorum: quorum(active, self.n),
            genesis: genesis(),
            frontend: FRONTEND,
            capacity: 32,
        }
    }

    fn boot(&mut self, v: usize) {
        let recovered = self.recovered(v);
        let executed = recovered.frontier;
        let fresh = self.nodes[v].boots == 0;
        let promise = recovered.promise.clone();
        let promised = promise.as_ref().map_or(genesis(), |p| p.promised);
        let active = promise.as_ref().map_or(genesis(), |p| p.synced);
        let mut left = Vec::new();
        let mut by_frame = None;
        if let Some(rows) = self.frame_rows(v) {
            let config = ReplicaConfig {
                identity: identity(v, self.n),
                frontend: FRONTEND,
                capacity: 32,
                start: executed,
                limits: self.limits,
            };
            match frame_voter::restore(config, (promised, executed), rows, &recovered) {
                Ok(Restored::ByFrame(replica)) => {
                    let behind = replica.executed_through() < executed;
                    self.stats.behind_store += usize::from(behind);
                    by_frame = Some(replica);
                }
                Ok(Restored::ByCommand(keys)) => {
                    self.stats.left_rows += 1;
                    left = keys;
                }
                Err(e) => self.fail(&format!("voter {v} can't start: {e:?}")),
            }
        }
        let voter = if let Some(replica) = by_frame {
            Voter::Frame(replica)
        } else if v == 0 && fresh {
            let config = LeaderConfig {
                identity: identity(0, self.n),
                quorum: quorum(genesis(), self.n),
                genesis: genesis(),
                frontend: FRONTEND,
                capacity: 32,
            };
            let mut leader = Leader::new(config, None, ExecutionPosition::ZERO);
            leader.track_execution_durability();
            Voter::Leader(Box::new(leader))
        } else {
            let config = self.follower_config(v, active);
            let mut follower = recover_follower(config, recovered, executed);
            self.fit(v, &mut follower);
            follower.set_left_rows(left);
            Voter::Follower(Box::new(follower))
        };
        let node = &mut self.nodes[v];
        node.boots += 1;
        node.executed = node.past.iter().map(|p| p.command).collect();
        node.waits = 0;
        node.voter = Some(voter);
        let boot = Event::Boot {
            boot_id: BootId([node.boots; 16]),
            incarnation: inc(),
        };
        self.note(|| format!("{v} starts: {}", self.what(v)));
        self.step(v, boot);
    }

    fn what(&self, v: usize) -> String {
        let of = |b: Ballot| format!("{}/{}", b.number, voter_of(b.leader));
        let Some(voter) = self.up(v) else {
            return "down".into();
        };
        let kind = match voter {
            Voter::Leader(_) => "leader",
            Voter::Follower(f) if f.is_parked() => "parked",
            Voter::Follower(f) if f.campaign_state().is_some() => "candidate",
            Voter::Follower(_) => "follower",
            Voter::Frame(f) if f.leads() => "frame leader",
            Voter::Frame(_) => "frame voter",
        };
        let crossing = if self.nodes[v].crossing.is_some() {
            ", crossing"
        } else {
            ""
        };
        format!(
            "{kind} at {} promised {} executed {}{crossing}",
            of(voter.active()),
            of(voter.promised()),
            voter.executed_through().get()
        )
    }

    /// The journal has any part of what it was given, from the start.
    fn crash(&mut self, v: usize) {
        if self.up(v).is_some() {
            let some = self.rng.below(self.nodes[v].queue.len() + 1);
            self.crash_after(v, some);
        }
    }

    /// Its journal has the first `some` of what it was given. Nobody hears from it of
    /// the votes in them, and those in the rest are lost.
    fn crash_after(&mut self, v: usize, some: usize) {
        for _ in 0..some {
            let follows = self.nodes[v]
                .queue
                .front()
                .is_some_and(Work::has_follower_votes);
            let before = self.decided.len();
            self.write(v);
            if follows {
                self.stats.decided_unheard += self.decided.len() - before;
            }
        }
        let rest = self.nodes[v].queue.iter();
        self.stats.votes_lost += rest.filter(|work| work.has_follower_votes()).count();
        self.stop(v);
    }

    fn stop(&mut self, v: usize) {
        self.stats.crashes += 1;
        self.note(|| format!("{v} crashes: {}", self.what(v)));
        let node = &mut self.nodes[v];
        node.queue.clear();
        node.voter = None;
        node.crossing = None;
        node.step = None;
        node.won = None;
    }

    // A voter's turn.

    fn step(&mut self, v: usize, event: Event) {
        let Some(voter) = self.nodes[v].voter.as_mut() else {
            return;
        };
        let effects = match voter {
            Voter::Leader(l) => l.step(event),
            Voter::Follower(f) => f.step(event),
            Voter::Frame(f) => f.step(event),
        };
        self.follow(v, effects);
    }

    /// Carries out what a step led to, and sees what the voter has become.
    fn follow(&mut self, v: usize, effects: Vec<Effect>) {
        self.carry(v, effects);
        loop {
            self.answer_rows(v);
            if !self.change(v) {
                break;
            }
        }
        self.check(v);
        if self
            .up(v)
            .is_some_and(|voter| matches!(voter, Voter::Frame(_)))
            && (self.healing || self.rng.below(3) > 0)
        {
            self.cut(v);
        }
    }

    fn cut(&mut self, v: usize) {
        let Some(Voter::Frame(replica)) = self.nodes[v].voter.as_mut() else {
            return;
        };
        let gone = replica.machine().gone();
        let effects = replica.cut();
        self.stats.forgotten += replica.machine().gone() - gone;
        let _ = replica.take_counted();
        self.carry(v, effects);
        self.answer_older(v);
        while self.change(v) {}
        self.check(v);
    }

    /// The rows of commands that it executed and forgot are read from its store.
    fn answer_rows(&mut self, v: usize) {
        loop {
            let node = &mut self.nodes[v];
            let Some(Voter::Follower(f)) = node.voter.as_mut() else {
                return;
            };
            let wanted = f.executed_rows_wanted();
            if wanted.is_empty() {
                return;
            }
            let row = |c: CommandId| {
                let past = node.past.iter().find(|p| p.command == c);
                (c, past.and_then(|p| p.decided.clone()))
            };
            let effects = f.executed_rows(wanted.into_iter().map(row));
            self.carry(v, effects);
        }
    }

    /// What others lack of its log and only its store has.
    fn answer_older(&mut self, v: usize) {
        let mut voter = self.nodes[v].voter.take();
        if let Some(Voter::Frame(replica)) = voter.as_mut()
            && replica.owes_older()
        {
            replica.serve_older(|position| log_row(&self.nodes[v], position));
            let effects = replica.sends();
            self.nodes[v].voter = voter;
            self.stats.older += effects.len();
            self.carry(v, effects);
            return;
        }
        self.nodes[v].voter = voter;
    }

    fn carry(&mut self, v: usize, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Persist(batch) => {
                    let votes = match self.up(v) {
                        Some(Voter::Leader(l)) => votes_in(l.quorum().ballot(), &batch.updates),
                        Some(Voter::Follower(f)) => follower_votes(v, f, &batch.updates),
                        _ => Vec::new(),
                    };
                    let work = Work::Batch(batch.barrier, batch.updates, votes);
                    self.nodes[v].queue.push_back(work);
                }
                Effect::SendWhenDurable { to, frame, .. } => {
                    let message = ProtocolMessage::decode(&frame).unwrap();
                    match &message {
                        ProtocolMessage::FastAck(a) => self.count_vote(Vote::Fast(a.clone())),
                        ProtocolMessage::SlowAck(a) => self.count_vote(Vote::Slow(a.clone())),
                        _ => {}
                    }
                    if to != FRONTEND {
                        self.send(v, voter_of(to.replica), message);
                    } else if let ProtocolMessage::Refused {
                        command,
                        refusal: SubmissionRefusal::DecidedNothing,
                        ..
                    } = message
                    {
                        self.refused.insert(command);
                        self.check_value(command, None);
                        self.release(command);
                    }
                }
                Effect::Released(result) => {
                    let established = result.established();
                    let position = established.position();
                    let command = established.command();
                    let Some((known, nothing)) = self.order.get(count(position) - 1) else {
                        self.fail("a result that nobody executed");
                    };
                    let expected = result_of(&command, position, *nothing);
                    if *known != command || established.result_digest() != expected {
                        self.fail(&format!("voter {v} releases another result"));
                    }
                    if !result.speculative() {
                        self.release(command);
                    }
                }
                _ => {}
            }
        }
    }

    /// A result on its way to the client.
    fn release(&mut self, command: CommandId) {
        if (self.healing || !self.rng.chance(self.knobs.loss))
            && let Some(offer) = self.offers.get_mut(&command)
        {
            offer.answered = true;
        }
    }

    fn send(&mut self, from: usize, to: usize, message: ProtocolMessage) {
        if from != to {
            self.net.push(Msg { from, to, message });
        }
    }

    /// `Node::change_role`: whether the voter became another, or did something.
    fn change(&mut self, v: usize) -> bool {
        match self.up(v) {
            None => false,
            Some(Voter::Frame(_)) => self.leave_the_log(v),
            Some(Voter::Follower(_)) => {
                self.drop_parked(v) || self.go_on_by_frame(v) || self.lead_by_command(v)
            }
            Some(Voter::Leader(_)) => self.follow_again(v),
        }
    }

    fn drop_parked(&mut self, v: usize) -> bool {
        let Some(Voter::Follower(f)) = self.nodes[v].voter.as_mut() else {
            return false;
        };
        let was = f.is_parked();
        let effects = f.drop_parked();
        self.stats.parked_to_command += usize::from(was && !f.is_parked());
        let some = !effects.is_empty();
        self.carry(v, effects);
        some
    }

    fn leave_the_log(&mut self, v: usize) -> bool {
        let Some(Voter::Frame(replica)) = self.nodes[v].voter.as_mut() else {
            return false;
        };
        let Some((from, sync)) = replica.steps_aside() else {
            return false;
        };
        let (promised, label) = (replica.promised(), replica.machine().label());
        let (executed, config) = (replica.executed_through(), replica.follower_config());
        let ended = replica.is_ended();
        let recovered = self.recovered(v);
        let promise = recovered.promise.as_ref();
        if promise.is_none_or(|p| (p.promised, p.synced) != (promised, label))
            || recovered.frontier < executed
        {
            return false;
        }
        let frontier = recovered.frontier;
        let mut follower = recover_follower(config, recovered, frontier);
        self.fit(v, &mut follower);
        let Some(Voter::Frame(replica)) = self.nodes[v].voter.take() else {
            unreachable!("it was one above");
        };
        let Ok(mut effects) = follower.take_place(replica) else {
            self.fail(&format!("voter {v} can't take its own place"));
        };
        self.stats.parked += 1;
        self.stats.ends_left += usize::from(ended);
        effects.extend(follower.hear(from, &sync));
        self.nodes[v].voter = Some(Voter::Follower(Box::new(follower)));
        self.note(|| format!("{v} leaves its log: {}", self.what(v)));
        self.carry(v, effects);
        true
    }

    fn go_on_by_frame(&mut self, v: usize) -> bool {
        let limits = self.limits;
        let node = &mut self.nodes[v];
        let Some(Voter::Follower(follower)) = node.voter.as_mut() else {
            return false;
        };
        if node.crossing.as_ref().is_some_and(|c| !c.stands(follower)) {
            node.crossing = None;
            self.stats.dropped += 1;
        }
        if let Some(step) = follower.take_frame_step() {
            (node.step, node.crossing) = (Some(step), None);
        }
        if let Some(step) = node.step.take()
            && step.ballot() == follower.promising()
        {
            let (start, end) = (count(step.start()), count(follower.executed_through()));
            if node.past.len() < end {
                // Its store doesn't show it yet.
                node.step = Some(step);
                return false;
            }
            let entry = |p: &Past| match &p.payload {
                Some(payload) => LogEntry::Command(payload.clone()),
                None => LogEntry::Nothing(p.command),
            };
            let past = node.past[start..end].iter().map(entry).collect();
            let kind = match &step {
                FrameStep::First { .. } => &mut self.stats.first,
                FrameStep::Follow { .. } => &mut self.stats.follow,
                FrameStep::Install { .. } => &mut self.stats.install,
            };
            *kind += 1;
            match Crossing::new(follower, limits, step, past) {
                Ok(crossing) => node.crossing = Some(crossing),
                Err(why) => {
                    let what = format!("{v} takes no step: {why:?}");
                    self.note(|| what);
                }
            }
        }
        let node = &mut self.nodes[v];
        let Some(mut crossing) = node.crossing.take() else {
            return false;
        };
        if !crossing.arrived() {
            let asks = crossing.sends();
            node.crossing = Some(crossing);
            self.carry(v, asks);
            return false;
        }
        let Some(Voter::Follower(follower)) = node.voter.take() else {
            unreachable!("it was one above");
        };
        let parked = follower.is_parked();
        match crossing.over(follower) {
            Ok(replica) => {
                node.voter = Some(Voter::Frame(replica));
                self.stats.over += 1;
                self.stats.parked_to_frame += usize::from(parked);
                self.note(|| format!("{v} goes over: {}", self.what(v)));
            }
            Err(_) => self.fail(&format!("voter {v} can't go over")),
        }
        true
    }

    fn lead_by_command(&mut self, v: usize) -> bool {
        let node = &mut self.nodes[v];
        if !matches!(&node.voter, Some(Voter::Follower(f)) if f.won().is_some()) {
            return false;
        }
        let Some(Voter::Follower(follower)) = node.voter.take() else {
            unreachable!("it was one above");
        };
        let decision = follower.won().cloned().unwrap();
        let quorum = follower.quorum().clone();
        let (mut leader, effects) =
            Leader::from_recovered(follower.into_recovered(), quorum, &decision);
        leader.set_learning(LearningMode::Full);
        leader.observe_learning();
        node.won = Some(decision);
        node.voter = Some(Voter::Leader(Box::new(leader)));
        self.stats.command_after_frame += usize::from(!self.led_by_frame.is_empty());
        self.note(|| format!("{v} leads: {}", self.what(v)));
        self.carry(v, effects);
        true
    }

    fn follow_again(&mut self, v: usize) -> bool {
        let Some(Voter::Leader(l)) = &self.nodes[v].voter else {
            return false;
        };
        let refused = l.ballots().outranked();
        if l.deposed() {
            let pending = l.pending_sync().cloned();
            self.step_down(v);
            if let Some((from, decision)) = pending
                && let Some(Voter::Follower(f)) = self.nodes[v].voter.as_mut()
            {
                let effects = f.on_sync(from, decision);
                self.carry(v, effects);
            }
            return true;
        }
        if refused.is_some_and(|refused| is_above(&refused, &l.config_quorum().ballot())) {
            self.step_down(v);
            self.campaign_of(v);
            return true;
        }
        false
    }

    /// `Node::step_down`.
    fn step_down(&mut self, v: usize) {
        let Some(Voter::Leader(leader)) = self.nodes[v].voter.take() else {
            unreachable!("only a leader does");
        };
        let quorum = leader.config_quorum();
        let mut follower = Follower::from_recovered(leader.into_recovered(), quorum);
        self.fit(v, &mut follower);
        let node = &mut self.nodes[v];
        node.voter = Some(Voter::Follower(Box::new(follower)));
        node.won = None;
        self.note(|| format!("{v} leads no longer: {}", self.what(v)));
    }

    /// What a voter knows after a step.
    fn check(&mut self, v: usize) {
        let node = &mut self.nodes[v];
        let mut wrong = None;
        let mut again = Vec::new();
        match node.voter.as_mut() {
            None => return,
            Some(Voter::Leader(l)) => {
                again = l.take_release_again();
                for rejection in l.take_rejections() {
                    if self.log {
                        println!("{:>5} {v} refuses: {rejection:?}", self.step);
                    }
                }
                if let Some(cycle) = l.recovery_cycle() {
                    wrong = Some(format!("{cycle:?}"));
                }
            }
            Some(Voter::Follower(f)) => {
                for rejection in f.take_rejections() {
                    match &rejection {
                        // The last one is for voters that lost their stores: here a
                        // majority always knows of what one executed.
                        FollowerRejection::RecoveryCycle { .. }
                        | FollowerRejection::IncompatibleAdmission { .. }
                        | FollowerRejection::LacksExecuted { .. } => {
                            wrong = Some(format!("{rejection:?}"));
                        }
                        _ if self.log => println!("{:>5} {v} refuses: {rejection:?}", self.step),
                        _ => {}
                    }
                }
                if let Some(halted) = f.halted() {
                    wrong = Some(format!("it has two decisions of {halted:?}"));
                }
                if let Some(diverged) = f.catch_up_divergence() {
                    wrong = Some(format!("{diverged:?}"));
                }
            }
            Some(Voter::Frame(f)) => {
                again = f.take_release_again();
                for rejection in f.take_rejections() {
                    if self.log {
                        println!("{:>5} {v} refuses: {rejection:?}", self.step);
                    }
                }
                if let Some(why) = f.stopped() {
                    wrong = Some(format!("{why:?}"));
                }
                if f.leads() {
                    let of = f.promised();
                    self.led_by_frame.insert((of.number, of.leader));
                }
                // What it knows to be decided is the order.
                let machine = f.machine();
                let gone = machine.gone();
                let start = count(machine.start().position) + gone;
                let known = machine.names()[..machine.decided() - gone].iter();
                let known = known.map(|name| (name.command, is_nothing(&name.admission)));
                let order = self.order.iter().skip(start);
                if known.zip(order).any(|(name, executed)| name != *executed) {
                    wrong = Some("its log decides another order or value".into());
                }
            }
        }
        if let Some(wrong) = wrong {
            self.fail(&format!("voter {v} stops: {wrong}"));
        }
        for (command, ..) in again {
            if !self.nodes[v].executed.contains(&command) {
                self.fail("a result again of what the voter did not execute");
            }
            self.stats.released_again += 1;
            self.release(command);
        }
    }

    // What a voter's journal and state do.

    fn journal(&mut self, v: usize) {
        for _ in 0..=self.rng.below(4) {
            let Some(written) = self.write(v) else {
                break;
            };
            self.hear_written(v, written);
            if self.knobs.parked_crash > 0 && self.has_left_rows(v) && self.rng.chance(600_000) {
                self.stop(v);
                return;
            }
        }
        self.check_left(v);
    }

    /// Whether its disk has the rows of a log that is of an older ballot than its own.
    fn has_left_rows(&self, v: usize) -> bool {
        let promise = (Collection::ProtocolV1.id().0, promise_key(epoch()));
        let promise = self.nodes[v].disk.get(&promise);
        let synced = promise.map(|row| decode_promise(row).unwrap().synced);
        !self.healing
            && self
                .frame_rows(v)
                .is_some_and(|rows| Some(rows.log.label) != synced)
    }

    fn hear_written(&mut self, v: usize, written: Written) {
        match (written, self.nodes[v].voter.as_mut()) {
            (Written::Batch(barrier_id), Some(_)) => {
                let done = StorageEvent::JournalDurable {
                    barrier_id,
                    journal_seq: LocalJournalSeq::ZERO,
                };
                if let Some(Voter::Frame(f)) = self.nodes[v].voter.as_mut() {
                    let effects = f.on_storage(&[done]);
                    self.follow(v, effects);
                } else {
                    self.step(v, Event::Storage(done));
                }
            }
            (Written::Execution(through), Some(voter)) => {
                match voter {
                    Voter::Leader(l) => l.executions_durable_through(through),
                    Voter::Follower(f) => f.executions_durable_through(through),
                    Voter::Frame(_) => {}
                }
                // Its store may show now what a step waits for.
                self.follow(v, Vec::new());
            }
            (_, None) => {}
        }
    }

    fn execute(&mut self, v: usize) {
        while let Some(command) = self.up(v).and_then(Voter::next_executable) {
            let voter = self.nodes[v].voter.as_mut().unwrap();
            let nothing = voter.executes_as_nothing(&command);
            if voter.payload(&command).is_none() && !nothing {
                // It asks for it.
                return;
            }
            let position = voter.executed_through().checked_next().unwrap();
            let by_frame = matches!(voter, Voter::Frame(_));
            let place = self.nodes[v].executed.len();
            if count(position) != place + 1 {
                self.fail(&format!(
                    "voter {v} executes at {position:?}, and its store has {place}"
                ));
            }
            match self.order.get(place) {
                Some(known) if *known == (command, nothing) => {}
                Some(known) => self.fail(&format!(
                    "voter {v} executes {command:?}, nothing {nothing}, at {}, and another {known:?}",
                    place + 1
                )),
                None => {
                    if self.order.iter().any(|(c, _)| *c == command) {
                        self.fail("a command twice");
                    }
                    if self.has_ended() {
                        self.fail(&format!("{command:?} after the configuration's end"));
                    }
                    if command == end().0 {
                        if !by_frame {
                            self.fail("the configuration's end by command");
                        }
                        self.stats.ended += 1;
                    }
                    self.stats.nothing += usize::from(nothing);
                    self.stats.nothing_by_frame += usize::from(nothing && by_frame);
                    let carried = by_frame && self.decided.contains_key(&command);
                    self.stats.carried += usize::from(carried);
                    self.order.push((command, nothing));
                    self.check_value(command, Some(nothing));
                    self.close_decided();
                }
            }
            let result_digest = result_of(&command, position, nothing);
            let outcome = AppliedOutcome {
                position,
                revision: None,
                result_digest,
                response: result_digest.0.to_vec(),
            };
            self.note(|| {
                format!(
                    "{v} executes {command:?} at {}, nothing {nothing}, by frame {by_frame}",
                    place + 1
                )
            });
            let effects = match self.nodes[v].voter.as_mut().unwrap() {
                Voter::Leader(l) => l.applied(command, &outcome).unwrap(),
                Voter::Follower(f) => f.applied(command, &outcome).unwrap(),
                Voter::Frame(f) => f.applied(command, &outcome).unwrap(),
            };
            let node = &mut self.nodes[v];
            node.executed.push(command);
            node.queue.push_back(Work::Execution(place + 1));
            self.follow(v, effects);
        }
    }

    // The network.

    fn deliver(&mut self) {
        if self.net.is_empty() {
            return;
        }
        let at = self.rng.below(self.net.len());
        let Msg { from, to, message } = self.net.swap_remove(at);
        let off = |v| self.cut_off.is_some_and(|(c, _)| c == v);
        if !self.healing {
            if off(from) || off(to) || self.rng.chance(self.knobs.loss) {
                return;
            }
            let mut other = 0;
            let (more, lost) = match &message {
                ProtocolMessage::Sync(_) | ProtocolMessage::FrameLog(FrameMessage::Sync { .. }) => {
                    (self.knobs.sync_loss, &mut self.stats.syncs_lost)
                }
                ProtocolMessage::ReportPage(_) => {
                    (self.knobs.page_loss, &mut self.stats.pages_lost)
                }
                _ => (0, &mut other),
            };
            if self.rng.chance(more) {
                *lost += 1;
                return;
            }
            if self.rng.chance(self.knobs.dup) {
                let message = message.clone();
                self.net.push(Msg { from, to, message });
            }
        }
        self.hear(from, to, message);
    }

    fn hear(&mut self, from: usize, to: usize, message: ProtocolMessage) {
        let Some(voter) = self.nodes[to].voter.as_mut() else {
            return;
        };
        if let ProtocolMessage::CatchUpRequest { ballot, after } = message {
            let page = ProtocolMessage::CatchUpPage {
                ballot,
                after,
                through: at(self.nodes[to].past.len()),
                entries: self.page(to, after),
            };
            return self.send(to, from, page);
        }
        if let Voter::Frame(replica) = voter {
            replica.hear(r(from), inc(), message);
            return self.follow(to, Vec::new());
        }
        if let Some(crossing) = self.nodes[to].crossing.as_mut()
            && crossing.takes(&message)
        {
            crossing.hear(r(from), inc(), message);
            return self.follow(to, Vec::new());
        }
        let provenance = PeerProvenance::from_transport(r(from), inc(), PeerRole::Voter, 1);
        let message = AuthenticatedPeerMessage::new(provenance, message.encode());
        self.step(to, Event::Peer(message));
    }

    // The client.

    fn admit(&mut self) {
        if self.next_sequence > self.knobs.commands {
            return;
        }
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.offer(sequence);
        // The row whose commands few have: some are the leader's alone.
        let alone = self.knobs.holder_crash > 0 && self.rng.below(2) == 0;
        let leader = self.leader().filter(|_| alone);
        for v in 0..self.n {
            if leader == Some(v) || leader.is_none() && self.rng.chance(self.knobs.reach) {
                self.present(v, sequence);
            }
        }
    }

    fn offer(&mut self, sequence: u64) {
        let (command, _) = request(sequence);
        let came = self.offers.len();
        self.offers.entry(command).or_insert(Offer {
            sequence,
            came,
            answered: false,
        });
    }

    fn present(&mut self, v: usize, sequence: u64) {
        let (_, frame) = request(sequence);
        // A frame ballot needs a domain that answers on release (R8).
        match self.nodes[v].voter.as_mut() {
            Some(Voter::Leader(l)) => l.mark_next_admitted(),
            Some(Voter::Follower(f)) => f.mark_next_admitted(),
            _ => {}
        }
        let receipt = receipt();
        self.step(v, Event::Admitted(AdmittedRequest { receipt, frame }));
    }

    /// The client asks again for a command, answered or not.
    fn ask_again(&mut self) {
        let asked = usize::try_from(self.next_sequence).unwrap() - 1;
        if asked > 0 {
            let sequence = 1 + self.rng.below(asked) as u64;
            for v in 0..self.n {
                self.present(v, sequence);
            }
        }
    }

    // Timers.

    fn tick(&mut self, v: usize) {
        let (reports, leads) = (self.reports(v), self.feature(v));
        let donor = (v + 1 + self.rng.below(self.n - 1)) % self.n;
        let node = &mut self.nodes[v];
        if let Some(crossing) = node.crossing.as_mut() {
            crossing.tick();
        }
        let effects = match node.voter.as_mut() {
            None => return,
            Some(Voter::Leader(_)) if leads => {
                // It turned the feature on, and campaigns once more.
                self.stats.once_more += 1;
                self.step_down(v);
                self.campaign_of(v);
                Vec::new()
            }
            Some(Voter::Leader(l)) => {
                let mut effects = l.resend_unvoted(coord_consensus::RESEND_PER_VOTER);
                effects.extend(l.announce_committed());
                effects
            }
            Some(Voter::Follower(f)) => {
                f.set_takes_part_by_frame(reports);
                f.set_leads_by_frame(leads);
                let mut effects = f.request_report_pages();
                if f.report_wait().is_some() {
                    node.waits += 1;
                    if node.waits > 3 {
                        node.waits = 0;
                        effects.extend(f.end_report_wait());
                    }
                }
                if !f.missing_payloads().is_empty() {
                    effects.extend(f.request_payloads(r(donor)));
                }
                if f.next_executable().is_none() && !f.catching_up() {
                    effects.extend(f.request_catch_up(r(donor)));
                }
                effects
            }
            Some(Voter::Frame(f)) => {
                f.tick();
                Vec::new()
            }
        };
        self.follow(v, effects);
    }

    /// `Voter::welcome`: a leader by command tells a voter that was away.
    fn welcome(&mut self) {
        let Some(leader) = self.leader() else {
            return;
        };
        let (Some(Voter::Leader(l)), Some(won)) = (self.up(leader), &self.nodes[leader].won) else {
            return;
        };
        let ballot = l.config_quorum().ballot();
        let campaign = ProtocolMessage::NewLeader {
            ballot,
            executed: l.executed_through(),
            store: identity(leader, self.n).store,
        };
        let sync = ProtocolMessage::Sync(won.clone());
        for v in 0..self.n {
            if v != leader && self.up(v).is_some_and(|voter| voter.active() != ballot) {
                self.send(leader, v, campaign.clone());
                self.send(leader, v, sync.clone());
            }
        }
    }

    // Faults.

    fn campaign(&mut self, v: usize) {
        if self.up(v).is_some_and(Voter::is_parked) {
            // The process ends with an error, and is started again.
            self.stats.parked_crashes += 1;
            self.crash(v);
            self.boot(v);
        }
        self.campaign_of(v);
        while self.change(v) {}
        self.check(v);
    }

    fn campaign_of(&mut self, v: usize) {
        let Some(voter) = self.nodes[v].voter.as_mut() else {
            return;
        };
        let refused = match voter {
            Voter::Leader(_) => return,
            Voter::Follower(f) => f.ballots().outranked(),
            Voter::Frame(_) => None,
        };
        let mut held = voter.promised();
        if let Some(refused) = refused.filter(|refused| is_above(refused, &held)) {
            held = refused;
        }
        let ballot = held.successor(r(v)).unwrap();
        self.stats.campaigns += 1;
        let effects = match voter {
            Voter::Leader(_) => unreachable!("it returned above"),
            Voter::Follower(f) => f.campaign(ballot),
            Voter::Frame(f) => {
                f.campaign(ballot);
                f.cut()
            }
        };
        self.note(|| format!("{v} campaigns for {}: {}", ballot.number, self.what(v)));
        self.carry(v, effects);
    }

    fn cut_from_the_others(&mut self, v: usize) {
        self.cut_off = Some((v, self.step + self.knobs.cut_steps));
        self.note(|| format!("{v} is cut off"));
        self.net.retain(|m| m.from != v && m.to != v);
        let up = |u: &usize| *u != v && self.up(*u).is_some();
        let others: Vec<_> = (0..self.n).filter(up).collect();
        if !others.is_empty() {
            let who = self.rng.below(others.len());
            self.campaign(others[who]);
        }
    }

    /// The only voter in the newest frame ballot, which leads it.
    fn alone(&self) -> Option<usize> {
        let v = self.leader()?;
        let Some(Voter::Frame(f)) = self.up(v) else {
            return None;
        };
        let label = f.machine().label();
        let of = |u: &usize| match self.up(*u) {
            Some(Voter::Frame(f)) => f.machine().label() == label,
            _ => false,
        };
        ((0..self.n).filter(of).count() == 1).then_some(v)
    }

    /// The leader of a frame ballot is asked for the end of its configuration.
    fn ask_for_the_end(&mut self, v: usize) {
        let Some(Voter::Frame(f)) = self.nodes[v].voter.as_mut() else {
            return;
        };
        let effects = f.propose_service(&end().1);
        self.stats.ends_asked += usize::from(f.is_ended());
        self.note(|| format!("{v} is asked for the end"));
        self.follow(v, effects);
    }

    /// Whether the end was executed.
    fn has_ended(&self) -> bool {
        self.order.last().is_some_and(|(c, _)| *c == end().0)
    }

    /// Whether the voter's step into a frame ballot is in its queue, and where.
    fn step_in_queue(&self, v: usize) -> Option<usize> {
        let first = !self.nodes[v]
            .disk
            .contains_key(&(Collection::ProtocolV1.id().0, log_key(epoch())));
        let step = |work: &Work| match work {
            Work::Batch(_, updates, _) => updates
                .iter()
                .any(|u| u.key == log_key(epoch()) && u.value.is_some()),
            Work::Execution(_) => false,
        };
        first.then(|| self.nodes[v].queue.iter().position(step))?
    }

    /// Whether a follower has a command whose payload only the leader has.
    fn only_the_leader_has(&self, leader: usize) -> bool {
        let others = || {
            (0..self.n)
                .filter(|v| *v != leader)
                .filter_map(|v| self.up(v))
        };
        let lacking = others().flat_map(|voter| match voter {
            Voter::Follower(f) => f.missing_payloads(),
            _ => Vec::new(),
        });
        let mut lacking = lacking.filter(|c| others().all(|voter| voter.payload(c).is_none()));
        lacking.next().is_some()
    }

    fn faults(&mut self) {
        let knobs = self.knobs;
        if let Some((v, _)) = self.cut_off.take_if(|(_, until)| *until <= self.step) {
            let lacks = self.order.len() - self.nodes[v].past.len();
            self.stats.far_behind += usize::from(lacks >= 10);
            self.welcome();
        }
        if self.rng.chance(knobs.crash) {
            let v = self.rng.below(self.n);
            self.crash(v);
        }
        if knobs.all_crash > 0 && self.rng.chance(knobs.all_crash) {
            let up: Vec<_> = (0..self.n).filter(|v| self.up(*v).is_some()).collect();
            let by_frame = |v: &usize| matches!(self.up(*v), Some(Voter::Frame(_)));
            self.stats.all_crashes += usize::from(up.iter().any(by_frame));
            for v in up {
                self.crash(v);
            }
        }
        if knobs.holder_crash > 0
            && let Some(leader) = self.leader()
            && matches!(self.up(leader), Some(Voter::Leader(_)))
            && (0..self.n).any(|v| v != leader && self.feature(v))
            && self.only_the_leader_has(leader)
            && self.rng.chance(knobs.holder_crash)
        {
            self.stats.holder_crashes += 1;
            self.crash(leader);
            self.nodes[leader].down_until = self.step + 600;
        }
        for v in 0..self.n {
            if self.up(v).is_none() {
                if self.nodes[v].down_until <= self.step && self.rng.chance(knobs.restart) {
                    self.boot(v);
                    self.welcome();
                }
                continue;
            }
            if let Some(place) = self.step_in_queue(v)
                && self.rng.chance(knobs.step_crash)
            {
                for _ in 0..=place {
                    self.write(v);
                }
                self.stats.step_crashes += 1;
                self.stop(v);
            } else if self.up(v).is_some_and(Voter::is_parked)
                && self.rng.chance(knobs.parked_crash)
            {
                self.stats.parked_crashes += 1;
                self.crash(v);
            }
        }
        let rate = knobs.campaign + if self.leader().is_none() { 20_000 } else { 0 };
        if self.rng.chance(rate) {
            let v = self.rng.below(self.n);
            self.campaign(v);
        }
        if self.cut_off.is_some() {
            return;
        }
        if self.rng.chance(knobs.cut_off) {
            let v = self.rng.below(self.n);
            self.cut_from_the_others(v);
        } else if knobs.alone > 0
            && let Some(v) = self.alone()
            && self.rng.chance(knobs.alone)
        {
            self.stats.alone += 1;
            if knobs.end > 0 && self.rng.chance(knobs.end) {
                self.ask_for_the_end(v);
            }
            self.cut_from_the_others(v);
        }
    }

    fn run(&mut self) -> Stats {
        for step in 0..self.knobs.steps {
            self.step = step;
            if self.rng.chance(self.knobs.admit) {
                self.admit();
            }
            if self.rng.chance(self.knobs.admit / 4) {
                self.ask_again();
            }
            for _ in 0..3 {
                self.deliver();
            }
            let v = self.rng.below(self.n);
            match self.rng.below(16) {
                0..=8 => self.journal(v),
                9..=13 if self.rng.chance(self.knobs.idle) => self.stats.idle += 1,
                9..=13 => self.execute(v),
                14 => self.tick(v),
                _ => {}
            }
            self.faults();
        }
        self.heal();
        self.check_decided();
        self.stats.executed = self.order.len();
        self.stats
    }

    /// Nothing fails any more, and the client asks until it has its answers. In half
    /// the runs every voter turns the feature on.
    fn heal(&mut self) {
        self.healing = true;
        self.cut_off = None;
        let all_on = self.seed.is_multiple_of(4) || self.seed % 4 == 3;
        for v in 0..self.n {
            if all_on {
                self.nodes[v].reports_at = self.nodes[v].reports_at.min(self.step);
                self.nodes[v].leads_at = self.nodes[v].leads_at.min(self.step);
            }
            if self.up(v).is_none() {
                self.boot(v);
            }
        }
        self.note(|| format!("the faults stop, and all have the feature: {all_on}"));
        self.offer(1_000_000);
        for round in 0..600 {
            self.step += 1;
            for _ in 0..3 {
                while !self.net.is_empty() {
                    self.deliver();
                }
                for v in 0..self.n {
                    while !self.nodes[v].queue.is_empty() {
                        self.journal(v);
                    }
                    self.execute(v);
                    self.cut(v);
                }
            }
            if self.healed(all_on) {
                return;
            }
            for v in 0..self.n {
                self.tick(v);
            }
            if round % 10 == 5 {
                self.welcome();
            }
            // As the daemon's election: a voter campaigns that has had nobody lead
            // the ballot it promised for some time.
            if round % 20 == 10 {
                let leaderless: Vec<_> = (0..self.n).filter(|v| self.is_leaderless(*v)).collect();
                if !leaderless.is_empty() {
                    let who = self.rng.below(leaderless.len());
                    self.campaign(leaderless[who]);
                }
            }
            let open = |offer: &Offer| (!offer.answered).then_some(offer.sequence);
            let open: Vec<u64> = self.offers.values().filter_map(open).take(4).collect();
            for sequence in open {
                for v in 0..self.n {
                    self.present(v, sequence);
                }
                // One that every voter forgot is answered from a node's own record.
                let (command, _) = request(sequence);
                let old = |node: &Node| node.past.iter().any(|p| p.command == command);
                if round > 20 && self.nodes.iter().all(old) {
                    self.release(command);
                }
            }
        }
        self.fail(&format!(
            "it does not go on: {:?} of {} are not answered, {:?}",
            self.offers
                .iter()
                .filter(|(_, o)| !o.answered)
                .map(|(c, o)| (o.sequence, *c))
                .collect::<Vec<_>>(),
            self.offers.len(),
            (0..self.n).map(|v| self.what(v)).collect::<Vec<_>>()
        ));
    }

    fn is_leaderless(&self, v: usize) -> bool {
        let leads = |of| {
            (0..self.n).any(|u| {
                self.up(u)
                    .is_some_and(|voter| voter.leads() && voter.promised() == of)
            })
        };
        self.up(v).is_some_and(|voter| !leads(voter.promised()))
    }

    fn healed(&self, all_on: bool) -> bool {
        let all = |node: &Node| {
            node.past.len() == self.order.len()
                && node.queue.is_empty()
                && (!all_on || matches!(node.voter, Some(Voter::Frame(_))))
        };
        self.net.is_empty()
            && (self.has_ended() || self.offers.values().all(|offer| offer.answered))
            && self.nodes.iter().all(all)
    }
}

/// What a write was of.
enum Written {
    Batch(BarrierId),
    Execution(ExecutionPosition),
}

/// The votes that a leader's batch makes durable.
fn votes_in(ballot: Ballot, updates: &[StoreUpdate]) -> Vec<Vote> {
    let rows = |tag: u8| {
        updates.iter().filter_map(move |u| {
            let of = u.collection == Collection::ProtocolV1.id() && u.key.len() == 41;
            let value = u.value.as_ref().filter(|_| of && u.key[8] == tag)?;
            Some((Sim::command_in(&u.key), value))
        })
    };
    let records: BTreeMap<CommandId, CommandRecord> = rows(DEPENDENCY_TAG)
        .map(|(command, row)| (command, decode_dependency(row).unwrap()))
        .collect();
    let mut votes = Vec::new();
    for (command, row) in rows(PROPOSAL_TAG) {
        let proposal = decode_proposal(row).unwrap();
        votes.push(Vote::Fast(FastAck {
            replica: ballot.leader,
            ballot,
            command,
            deps: proposal.deps,
            paths: Vec::new(),
            path: proposal.path,
            admission: records[&command].payload.expect("a proposal has its facts"),
            seqnum: Some(proposal.seqnum),
        }));
    }
    for (command, record) in records {
        if let (true, Some(admission)) = (record.phase >= Phase::Accept, record.payload) {
            votes.push(Vote::Slow(SlowAck {
                replica: ballot.leader,
                ballot,
                command,
                admission,
            }));
        }
    }
    votes
}

/// The votes that a follower's batch makes durable. They count from there: its
/// acknowledgement leaves later, or never if it crashes. A command that it took
/// without a vote has a row too, with no path ([`demoted_path`]).
fn follower_votes(v: usize, follower: &Follower, updates: &[StoreUpdate]) -> Vec<Vote> {
    let ballot = follower.quorum().ballot();
    let promise = promise_key(epoch());
    // One that promised a newer ballot votes no more, and a Sync's rows are no votes.
    if follower.promising() != ballot || updates.iter().any(|u| u.key == promise) {
        return Vec::new();
    }
    let vote = |update: &StoreUpdate| {
        let of = update.collection == Collection::ProtocolV1.id() && update.key.len() == 41;
        let row = update.value.as_ref();
        let row = row.filter(|_| of && update.key[8] == DEPENDENCY_TAG)?;
        let record = decode_dependency(row).unwrap();
        let (replica, command) = (r(v), Sim::command_in(&update.key));
        let admission = record.payload?;
        match record.phase {
            Phase::PreAccept if record.path == demoted_path() => None,
            Phase::PreAccept => Some(Vote::Fast(FastAck {
                replica,
                ballot,
                command,
                deps: record.deps,
                paths: record.paths,
                path: record.path,
                admission,
                seqnum: None,
            })),
            Phase::Accept => Some(Vote::Slow(SlowAck {
                replica,
                ballot,
                command,
                admission,
            })),
            _ => None,
        }
    };
    updates.iter().filter_map(vote).collect()
}

/// Enough that what a row is for happens in it, but for a part of row 7.
fn seeds() -> u64 {
    std::env::var("SWITCH_SIM_SEEDS").map_or(100, |n| n.parse().unwrap())
}

/// The row at three and five voters. What it is for must have happened.
fn row(row: u8, fired: impl Fn(&Stats) -> Vec<usize>) {
    if std::env::var_os("SWITCH_SIM_ONE").is_some() {
        return;
    }
    for n in [3, 5] {
        let runs: Vec<Stats> = (1..=seeds())
            .map(|seed| Sim::new(row, n, seed).run())
            .collect();
        let sum = |of: &dyn Fn(&Stats) -> usize| runs.iter().map(of).sum::<usize>();
        println!(
            "row {row} voters {n}: {} executed, {} crashes, {} campaigns; steps {} first {} \
             follow {} install, {} over {} dropped, {} crashes after one; {} alone, {} parked, \
             {} crashed, {} to command {} to frame, {} behind the store, {} left rows; {} once \
             more, {} by command after a frame, {} carried, {} nothing {} by frame \
             after {} holders crashed, {} again; {} decided unheard, {} votes lost; {} all \
             crashed, {} far behind, {} syncs {} pages lost, {} idle; {} forgotten, {} from a \
             store; ends {} asked for, {} left, {} executed",
            sum(&|s| s.executed),
            sum(&|s| s.crashes),
            sum(&|s| s.campaigns),
            sum(&|s| s.first),
            sum(&|s| s.follow),
            sum(&|s| s.install),
            sum(&|s| s.over),
            sum(&|s| s.dropped),
            sum(&|s| s.step_crashes),
            sum(&|s| s.alone),
            sum(&|s| s.parked),
            sum(&|s| s.parked_crashes),
            sum(&|s| s.parked_to_command),
            sum(&|s| s.parked_to_frame),
            sum(&|s| s.behind_store),
            sum(&|s| s.left_rows),
            sum(&|s| s.once_more),
            sum(&|s| s.command_after_frame),
            sum(&|s| s.carried),
            sum(&|s| s.nothing),
            sum(&|s| s.nothing_by_frame),
            sum(&|s| s.holder_crashes),
            sum(&|s| s.released_again),
            sum(&|s| s.decided_unheard),
            sum(&|s| s.votes_lost),
            sum(&|s| s.all_crashes),
            sum(&|s| s.far_behind),
            sum(&|s| s.syncs_lost),
            sum(&|s| s.pages_lost),
            sum(&|s| s.idle),
            sum(&|s| s.forgotten),
            sum(&|s| s.older),
            sum(&|s| s.ends_asked),
            sum(&|s| s.ends_left),
            sum(&|s| s.ended),
        );
        for at in 0..fired(&Stats::default()).len() {
            let times: usize = runs.iter().map(|s| fired(s)[at]).sum();
            assert!(times > 0, "row {row} voters {n}: number {at} is not in");
        }
    }
}

#[test]
fn row_1_the_switch() {
    row(1, |s| {
        vec![s.first, s.follow, s.install, s.once_more, s.carried]
    });
}

#[test]
fn row_2_crashes_after_the_step() {
    row(2, |s| vec![s.step_crashes]);
}

#[test]
fn row_3_a_frame_ballot_of_one_voter() {
    row(3, |s| vec![s.alone, s.parked, s.parked_to_frame]);
}

#[test]
fn row_4_crashes_on_the_way_out_of_a_log() {
    row(4, |s| vec![s.parked_crashes, s.left_rows]);
}

#[test]
fn row_5_one_voter_leads_by_frame() {
    row(5, |s| {
        vec![
            s.command_after_frame,
            s.parked_to_command,
            s.decided_unheard,
            s.votes_lost,
        ]
    });
}

#[test]
fn row_6_voters_far_behind() {
    row(6, |s| vec![s.install, s.far_behind]);
}

#[test]
fn row_7_commands_that_few_have() {
    // One run in fifty has a nothing in a frame log.
    row(7, |s| match seeds() {
        200.. => vec![s.holder_crashes, s.nothing_by_frame],
        _ => vec![s.holder_crashes],
    });
}

#[test]
fn row_8_reports_in_part() {
    row(8, |s| {
        let faults = [s.syncs_lost, s.pages_lost, s.idle];
        [vec![s.first, s.follow, s.carried], faults.to_vec()].concat()
    });
}

#[test]
fn row_9_every_voter_crashes_at_once() {
    row(9, |s| vec![s.all_crashes, s.carried]);
}

#[test]
fn row_10_the_end_in_a_ballot_of_one_voter() {
    row(10, |s| vec![s.ends_asked, s.ends_left, s.ended]);
}

/// Three voters by command, of which the first leads, before anything happens.
fn three_by_command() -> Sim {
    let mut sim = Sim::new(5, 3, 1);
    for node in &mut sim.nodes {
        (node.reports_at, node.leads_at) = (NEVER, NEVER);
    }
    assert_eq!(sim.leader(), Some(0));
    sim.offer(1);
    sim
}

/// A follower that is in the fast set, or the one that isn't.
fn follower(in_fast_set: bool) -> usize {
    let quorum = quorum(genesis(), 3);
    let of = |v: &usize| quorum.fast_set().contains(&r(*v)) == in_fast_set;
    (1..3).find(of).unwrap()
}

/// `(decided_unheard, votes_lost)` when a voter crashes after its journal has all that
/// it was given, or none.
fn counted(mut sim: Sim, v: usize, all: bool) -> (usize, usize) {
    let queue = sim.nodes[v].queue.len();
    assert!(queue > 0);
    let before = (sim.stats.decided_unheard, sim.stats.votes_lost);
    assert_eq!(before, (0, 0));
    sim.crash_after(v, if all { queue } else { 0 });
    (sim.stats.decided_unheard, sim.stats.votes_lost)
}

/// What row 5 counts: a follower's vote, durable or lost, that nobody hears of.
#[test]
fn a_followers_vote_counts_when_it_crashes() {
    let voter = follower(true);
    let sim = || {
        let mut sim = three_by_command();
        sim.present(0, 1);
        while sim.write(0).is_some() {}
        sim.present(voter, 1);
        sim
    };
    assert_eq!(counted(sim(), voter, true), (1, 0));
    assert_eq!(counted(sim(), voter, false), (0, 1));
}

/// A leader that has stepped down crashes with its proposal in its queue.
#[test]
fn a_leaders_proposal_is_no_followers_vote() {
    let voter = follower(true);
    let sim = || {
        let mut sim = three_by_command();
        sim.present(voter, 1);
        while sim.write(voter).is_some() {}
        sim.present(0, 1);
        sim.step_down(0);
        assert!(matches!(sim.up(0), Some(Voter::Follower(_))));
        assert!(sim.decided.is_empty());
        sim
    };
    // It decides the command all the same.
    let mut decides = sim();
    while decides.write(0).is_some() {}
    assert_eq!(decides.decided.len(), 1);
    assert_eq!(counted(sim(), 0, true), (0, 0));
    assert_eq!(counted(sim(), 0, false), (0, 0));
}

/// A follower outside the fast set writes a command down, and that is no vote.
#[test]
fn a_command_taken_without_a_vote_is_none() {
    let other = follower(false);
    let sim = || {
        let mut sim = three_by_command();
        sim.present(0, 1);
        while sim.write(0).is_some() {}
        sim.present(other, 1);
        sim
    };
    assert_eq!(counted(sim(), other, true), (0, 0));
    assert_eq!(counted(sim(), other, false), (0, 0));
}

#[test]
fn one_seed_from_the_environment() {
    let Ok(one) = std::env::var("SWITCH_SIM_ONE") else {
        return;
    };
    let parts: Vec<u64> = one.split(',').map(|p| p.parse().unwrap()).collect();
    let [row, voters, seed] = parts[..] else {
        panic!("SWITCH_SIM_ONE=ROW,VOTERS,SEED");
    };
    let row = u8::try_from(row).unwrap();
    assert!(ROWS.contains(&row));
    println!("{:?}", Sim::new(row, voters as usize, seed).run());
}
