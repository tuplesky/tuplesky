//! `protocol_sim`'s fault rows over domains in frame ballots (TIP-0003 phase F3).
//!
//! Whole voters ([`Replica`]) with a journal each, a collector and its client,
//! at three and five voters. A row is `protocol_sim`'s row of that number, with
//! the faults that a frame ballot can have. `docs/tip-0003-f3-notes.md` says
//! which rows have no counterpart, and why.
//!
//! What is checked, in every run: voters execute one order; a command has one
//! position and one result, wherever it was released; a read returns all that was
//! answered before it came; no voter stops but for a batch that failed; and once
//! the faults stop, every command that the client still asks for is answered,
//! and every voter executes everything. Where the configuration ends (row 25), nothing
//! is executed after that, and no read that came after it is answered.
//!
//! `FRAME_SIM_ONE=ROW,VOTERS,SEED` runs one (row 0 is the crash matrix, whose
//! crash `FRAME_SIM_CUT=VOTER,WRITES,HEARD` names, or else the seed does), `FRAME_SIM_SCALE=COMMANDS,STEPS`
//! shortens it, `FRAME_SIM_SEEDS=N` sets how many seeds a row runs, and
//! `FRAME_SIM_MODEL_TRACE=FILE` writes the one run's trace, which
//! `scripts/ci/frame_trace.py` checks against `spec/tla/FrameLog.tla`.
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use coord_consensus::frames::machine::{Limits, Machine};
use coord_consensus::frames::replica::{FrameRejection, Replica, ReplicaConfig, Stopped, start_of};
use coord_consensus::frames::rows::{
    EntriesRowV1, LogRowV1, Restored, decode_entries, decode_log, log_key, staged_position,
};
use coord_consensus::frames::wire::{FrameMessage, LogEntry, Place};
use coord_consensus::rows::{decode_promise, promise_key};
use coord_consensus::{AppliedOutcome, ConfigurationIdentity, ProtocolMessage, ReplicaRole};
use coord_core::capability::{AdmissionReceipt, AttestedAdmission, VerifierToken};
use coord_core::effect::{BarrierId, BootId, Effect, PeerId, StoreUpdate};
use coord_core::event::{AdmittedRequest, Event, StorageError, StorageEvent};
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition,
    LocalJournalSeq, NamespaceId, ReplicaId, ReplicaIncarnation, RequestSequence, SessionId,
    StoreInstanceId,
};
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::wire_v1::{MessageV1, RequestV1};
use coord_types::{CommandId, RetryKey};

mod frame_disk;
use frame_disk::{Disk, Rows};

const MILLION: usize = 1_000_000;
const FRONTEND: PeerId = PeerId {
    replica: ReplicaId([0xf0; 16]),
    incarnation: ReplicaIncarnation::ZERO,
};
const DOMAIN: DomainId = DomainId([2; 16]);

/// The rows a frame ballot has faults for.
const ROWS: [u8; 16] = [1, 2, 3, 4, 5, 9, 10, 12, 14, 18, 19, 21, 22, 23, 24, 25];

/// The runs of the crash matrix: nothing crashes but what it says.
const MATRIX: u8 = 0;

/// Every other seed has these: two commands to a message or a row, and few to a
/// batch. Logs then come in many parts, and most Syncs go through staged rows.
const SMALL: Limits = Limits {
    frame: 1_500,
    batch: 5_000,
    open: 40,
    keep: 5,
    keep_bytes: 1_000_000,
};

/// A shortened run has these instead, or its few commands would not fill a batch.
const TINY: Limits = Limits {
    batch: 1_500,
    ..SMALL
};

/// Rates are in a million: a step's, a message's or a presentation's.
#[derive(Clone, Copy, Debug)]
struct Knobs {
    steps: u32,
    commands: u64,
    /// Commands that one admission brings, and how often one comes.
    burst: u64,
    admit: usize,
    /// How many of the voters a presentation reaches.
    reach: usize,
    followers_first: bool,
    /// Whether the client presents a command again though nothing was lost, and
    /// whether with another payload.
    retry: usize,
    new_payload: usize,
    loss: usize,
    dup: usize,
    /// Messages kept back until a later ballot.
    hold: usize,
    crash: usize,
    restart: usize,
    campaign: usize,
    /// The crashes are the leader's, or a candidate's.
    crash_leader: bool,
    crash_candidate: bool,
    /// Releases that don't reach the collector, and its restarts.
    frontend_loss: usize,
    collector_crash: usize,
    /// A journal that puts its work off: the leader's, or one voter's
    /// executions.
    leader_lag: usize,
    execution_lag: usize,
    /// The leader crashed, or cut off while another campaigns, while it has
    /// proposals that its own journal has not.
    window_crash: usize,
    window_depose: usize,
    /// The leader cut off whether it has such proposals or not, and for how long.
    depose: usize,
    cut_off: u32,
    /// Every voter at once, while a result is out whose execution is not durable.
    total_crash: usize,
    /// A batch that never becomes durable, and all behind it.
    batch_fail: usize,
    /// The leader crashed while it knows more to be decided than its journal has.
    gate_crash: usize,
    /// Who serves a part of the log to a voter behind it.
    donor_crash: usize,
    /// A leader is asked to end the configuration, once half of the commands came:
    /// ten times as often while another one is cut off, which then hears nothing of it.
    end: usize,
    capacity: usize,
}

const BASE: Knobs = Knobs {
    steps: 2_500,
    commands: 60,
    burst: 1,
    admit: 60_000,
    reach: MILLION,
    followers_first: false,
    retry: 0,
    new_payload: 0,
    loss: 20_000,
    dup: 20_000,
    hold: 0,
    crash: 1_500,
    restart: 20_000,
    campaign: 2_000,
    crash_leader: false,
    crash_candidate: false,
    frontend_loss: 0,
    collector_crash: 0,
    leader_lag: 0,
    execution_lag: 0,
    window_crash: 0,
    window_depose: 0,
    depose: 0,
    cut_off: 200,
    total_crash: 0,
    batch_fail: 0,
    gate_crash: 0,
    donor_crash: 0,
    end: 0,
    capacity: 32,
};

/// `protocol_sim`'s rows, with its numbers where the fault is the same.
fn knobs(row: u8) -> Knobs {
    match row {
        MATRIX => Knobs {
            steps: 500,
            commands: 10,
            crash: 0,
            campaign: 8_000,
            ..BASE
        },
        // Bursts past the capacity, and the leader fails.
        1 => Knobs {
            commands: 90,
            burst: 12,
            admit: 20_000,
            crash_leader: true,
            crash: 2_500,
            capacity: 8,
            ..BASE
        },
        // Each admission reaches some, messages are lost, the leader fails.
        2 => Knobs {
            reach: 550_000,
            loss: 60_000,
            crash_leader: true,
            ..BASE
        },
        // Admissions miss most voters, so tails differ.
        3 => Knobs {
            reach: 350_000,
            admit: 90_000,
            ..BASE
        },
        // The followers first, and presented again.
        4 => Knobs {
            followers_first: true,
            retry: 300_000,
            dup: 60_000,
            ..BASE
        },
        // The collector dies part way through.
        5 => Knobs {
            reach: 450_000,
            retry: 600_000,
            collector_crash: 3_000,
            crash: 2_000,
            ..BASE
        },
        // Elections interrupted, over a long history.
        9 => Knobs {
            steps: 9_000,
            commands: 260,
            admit: 80_000,
            campaign: 12_000,
            crash: 3_000,
            restart: 30_000,
            crash_candidate: true,
            ..BASE
        },
        // Messages of old ballots come late.
        10 => Knobs {
            hold: 80_000,
            campaign: 6_000,
            crash: 2_500,
            ..BASE
        },
        // Most answers are lost.
        12 => Knobs {
            frontend_loss: 700_000,
            loss: 40_000,
            crash: 2_500,
            ..BASE
        },
        // Answers lost, commands presented again, some with another payload.
        14 => Knobs {
            frontend_loss: 300_000,
            retry: 400_000,
            new_payload: 350_000,
            dup: 40_000,
            ..BASE
        },
        // Frames sent before the leader's journal has them. Commands miss some
        // voters, or an old leader's reads would wait for them for ever.
        18 => Knobs {
            reach: 350_000,
            depose: 10_000,
            crash_leader: true,
            crash: 2_000,
            loss: 60_000,
            leader_lag: 900_000,
            window_crash: 60_000,
            window_depose: 30_000,
            ..BASE
        },
        // Results out before their executions are durable, and all crash.
        23 => Knobs {
            execution_lag: 980_000,
            total_crash: 6_000,
            capacity: 8,
            ..knobs(18)
        },
        19 => Knobs {
            execution_lag: 980_000,
            total_crash: 6_000,
            capacity: 8,
            ..knobs(1)
        },
        // Batches fail, and all that was behind them.
        21 => Knobs {
            batch_fail: 30_000,
            campaign: 6_000,
            ..knobs(2)
        },
        // The leader fails with a decision its own journal does not have.
        22 => Knobs {
            gate_crash: 250_000,
            leader_lag: 900_000,
            ..knobs(1)
        },
        // Who serves a voter behind it fails, and the next one too.
        24 => Knobs {
            donor_crash: 300_000,
            loss: 100_000,
            crash: 2_500,
            restart: 40_000,
            ..BASE
        },
        // The configuration ends while commands still come, the leader fails or is
        // deposed, and another may be asked to end it for other voters (rule 13).
        25 => Knobs {
            end: 2_000,
            depose: 4_000,
            cut_off: 500,
            leader_lag: 300_000,
            ..knobs(2)
        },
        _ => unreachable!("no such row: {row}"),
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % n as u64).unwrap()
    }

    fn chance(&mut self, of_a_million: usize) -> bool {
        self.below(MILLION) < of_a_million
    }
}

fn r(voter: usize) -> ReplicaId {
    ReplicaId([u8::try_from(voter).unwrap() + 1; 16])
}

fn voter_of(replica: ReplicaId) -> usize {
    usize::from(replica.0[0]) - 1
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn ballot(number: u64, leader: usize) -> Ballot {
    Ballot {
        epoch: epoch(),
        number,
        leader: r(leader),
    }
}

fn first_position() -> ExecutionPosition {
    ExecutionPosition::new(1).unwrap()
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

/// A command as the client presents it. A variant has another payload under the
/// same retry key.
fn request(sequence: u64, variant: u8) -> (CommandId, Vec<u8>) {
    let mut value = sequence.to_be_bytes().to_vec();
    value.push(variant);
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: b"k".to_vec(),
            value,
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

/// The service's own command that ends the configuration for epoch `to`.
fn end_for(to: u64) -> (CommandId, Vec<u8>) {
    let mut request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::EndConfiguration {
            from: epoch(),
            to: ConfigurationEpoch::new(to).unwrap(),
            subject: Digest32([to as u8; 32]),
        },
    );
    request.canonicalize();
    let key = RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DOMAIN,
        session_id: SessionId([0; 16]),
        client_instance_id: ClientInstanceId([0; 16]),
        request_sequence: RequestSequence::new(to).unwrap(),
    };
    let frame = MessageV1::Request(RequestV1::new(key, &request, 0, 0).unwrap());
    (
        CommandId::derive(&key, &request).unwrap(),
        frame.encode().unwrap(),
    )
}

/// The epochs that a leader may be asked to end the configuration for.
const NEXT: [u64; 2] = [2, 3];

fn is_end(command: &CommandId) -> bool {
    NEXT.iter().any(|to| end_for(*to).0 == *command)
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

/// The result of a command at a position, which every voter must come to.
fn result_of(command: &CommandId, position: ExecutionPosition) -> Digest32 {
    let mut digest = command.0;
    for (byte, of) in digest.0.iter_mut().zip(position.get().to_be_bytes()) {
        *byte ^= of;
    }
    digest
}

enum Work {
    Batch(BarrierId, Vec<StoreUpdate>),
    /// The voter's state after so many commands.
    Execution(usize),
}

struct Node {
    /// None while it is down.
    replica: Option<Replica>,
    /// Given to its journal, in order.
    queue: VecDeque<Work>,
    disk: Disk,
    /// How many commands its state has durably.
    kept: usize,
    executed: usize,
    boots: u8,
    /// What its journal and state have written, over all its lives, and how
    /// many of its batches it heard to be durable.
    writes: usize,
    heard: usize,
}

/// A crash of a voter right after its write of that number, before it hears of
/// it, or right after it heard of its batch of that number.
#[derive(Clone, Copy, Debug)]
struct Cut {
    voter: usize,
    count: usize,
    heard: bool,
}

struct Msg {
    from: usize,
    to: usize,
    message: ProtocolMessage,
    /// Kept back until a ballot of this number.
    until: u64,
}

struct Offer {
    sequence: u64,
    variant: u8,
    answered: bool,
}

struct Read {
    leader: usize,
    ballot: Ballot,
    at: u64,
    confirmed: BTreeSet<usize>,
    /// How far results were out when it came.
    need: usize,
    /// Whether some voter had executed the configuration's end by then.
    late: bool,
}

#[derive(Clone, Copy, Debug, Default)]
struct Stats {
    executed: usize,
    crashes: usize,
    leader_crashes: usize,
    candidate_crashes: usize,
    campaigns: usize,
    held: usize,
    /// Held messages that came to a voter which had promised a higher ballot.
    late: usize,
    collector_restarts: usize,
    releases_lost: usize,
    released_again: usize,
    from_record: usize,
    retries: usize,
    new_payloads: usize,
    backpressure: usize,
    window_crashes: usize,
    window_deposes: usize,
    deposes: usize,
    old_reads: usize,
    /// All crashed, and nobody has an execution whose result was out.
    total_crashes: usize,
    batch_failures: usize,
    gate_crashes: usize,
    donor_crashes: usize,
    reads: usize,
    votes_ahead: usize,
    parts: usize,
    staged: usize,
    /// Crashes with staged rows on the disk.
    staged_crashes: usize,
    leaders: usize,
    /// Commands dropped from memory, and messages of what only a store had.
    dropped: usize,
    older: usize,
    /// Ends that a leader proposed.
    ends: usize,
    /// Commands that a voter refused since its log had ended, and reads.
    refused: usize,
    refused_reads: usize,
    /// Reads that came to a leader after another voter had executed the end, and that
    /// it did not know of.
    late_reads: usize,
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
    /// Presentations that are still to come: when, whom and what.
    due: Vec<(u32, usize, CommandId)>,
    next_sequence: u64,
    next_ballot: u64,
    /// What was executed anywhere, in order.
    order: Vec<CommandId>,
    /// How far results are out.
    out: usize,
    read: Option<Read>,
    /// Whether the end of the configuration was executed.
    ended: bool,
    step: u32,
    healing: bool,
    /// Cut off until then.
    cut_off: Option<(usize, u32)>,
    led: BTreeSet<u64>,
    stats: Stats,
    trace: Option<ModelTrace>,
    /// The crash matrix's one crash, until it happened.
    cut_at: Option<Cut>,
    /// The same, for what a failure says.
    cut: Option<Cut>,
}

impl Sim {
    fn new(row: u8, n: usize, seed: u64) -> Self {
        let mut knobs = knobs(row);
        let small = seed.is_multiple_of(2);
        let mut limits = if small { SMALL } else { Limits::default() };
        if row == MATRIX && small {
            // Enough for its Syncs to be staged.
            (knobs.commands, knobs.burst, knobs.reach) = (40, 4, 600_000);
            knobs.loss = 150_000;
            limits = TINY;
        }
        if let Ok(scale) = std::env::var("FRAME_SIM_SCALE") {
            let (commands, steps) = scale.split_once(',').expect("COMMANDS,STEPS");
            knobs.commands = commands.parse().unwrap();
            knobs.steps = steps.parse().unwrap();
            if small {
                limits = TINY;
            }
            if row == 1 {
                // Its bursts still go past it.
                knobs.capacity = knobs.commands as usize / 2;
            }
        }
        let mixed = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (u64::from(row) << 32) ^ n as u64;
        let mut sim = Sim {
            n,
            row,
            seed,
            knobs,
            limits,
            rng: Rng(mixed | 1),
            nodes: Vec::new(),
            net: Vec::new(),
            offers: BTreeMap::new(),
            due: Vec::new(),
            next_sequence: 1,
            next_ballot: 2,
            order: Vec::new(),
            out: 0,
            read: None,
            ended: false,
            step: 0,
            healing: false,
            cut_off: None,
            led: BTreeSet::new(),
            stats: Stats::default(),
            trace: ModelTrace::from_env(row, n, seed),
            cut_at: None,
            cut: None,
        };
        for v in 0..n {
            sim.nodes.push(Node {
                replica: None,
                queue: VecDeque::new(),
                disk: Disk::new(),
                kept: 0,
                executed: 0,
                boots: 0,
                writes: 0,
                heard: 0,
            });
            sim.boot(v);
        }
        sim
    }

    fn fail(&self, what: &str) -> ! {
        panic!("{}: {what}", self.here());
    }

    /// Where the run is, and how to run it again.
    fn here(&self) -> String {
        let cut = self.cut.map_or(String::new(), |cut| {
            format!(" FRAME_SIM_CUT={},{},{}", cut.voter, cut.count, cut.heard)
        });
        format!(
            "row {} voters {} seed {} step {} (FRAME_SIM_ONE={},{},{}{cut})",
            self.row, self.n, self.seed, self.step, self.row, self.n, self.seed
        )
    }

    fn up(&self, v: usize) -> Option<&Replica> {
        self.nodes[v].replica.as_ref()
    }

    fn leader(&self) -> Option<usize> {
        let leads = |v: &usize| self.up(*v).is_some_and(Replica::leads);
        (0..self.n)
            .filter(leads)
            .max_by_key(|v| self.up(*v).map(|r| r.promised().number))
    }

    // Starting and stopping.

    fn boot(&mut self, v: usize) {
        let here = self.here();
        let node = &mut self.nodes[v];
        node.boots += 1;
        node.executed = node.kept;
        let executed = ExecutionPosition::new(first_position().get() + node.kept as u64).unwrap();
        let identity = identity(v, self.n);
        let used = !node.disk.is_empty();
        let config = ReplicaConfig {
            identity,
            frontend: FRONTEND,
            capacity: self.knobs.capacity,
            start: first_position(),
            limits: self.limits,
        };
        let mut replica = match node.disk.get(&promise_key(epoch())) {
            Some(promise) => {
                let promised = decode_promise(promise).unwrap().promised;
                let row = decode_log(&node.disk[&log_key(epoch())]).unwrap();
                let at = (promised, executed);
                let entries = node.disk.entries_rows().collect();
                let staged = staged_rows(&node.disk);
                let mut replica = Replica::restore(config, at, &row, entries, staged)
                    .unwrap_or_else(|e| panic!("{here}: {e:?}"));
                let known = self.order[..node.kept].iter().map(|c| (*c, None));
                replica.remember(known);
                replica
            }
            None => {
                assert_eq!(node.kept, 0);
                Replica::new(config, ballot(1, 0), true).unwrap()
            }
        };
        replica.step(Event::Boot {
            boot_id: BootId([node.boots; 16]),
            incarnation: inc(),
        });
        node.replica = Some(replica);
        if used && node.boots > 1 {
            self.observe(v, "boot");
        }
        self.cut(v);
    }

    /// The journal has any part of what it was given, from the start.
    fn crash(&mut self, v: usize) {
        if self.up(v).is_none() {
            return;
        }
        self.stats.crashes += 1;
        self.stats.leader_crashes += usize::from(self.up(v).is_some_and(Replica::leads));
        self.stats.candidate_crashes += usize::from(self.up(v).is_some_and(Replica::campaigning));
        let count = self.rng.below(self.nodes[v].queue.len() + 1);
        for _ in 0..count {
            self.write(v);
            self.observe(v, "written before a crash");
        }
        self.stop(v);
    }

    fn stop(&mut self, v: usize) {
        let node = &mut self.nodes[v];
        let staged = node.disk.keys().any(|key| staged_position(key).is_some());
        self.stats.staged_crashes += usize::from(staged);
        node.queue.clear();
        node.replica = None;
        if self.read.as_ref().is_some_and(|read| read.leader == v) {
            self.read = None;
        }
    }

    // A voter's turn.

    /// Ends the voter's turn, or leaves it open for more.
    fn maybe_cut(&mut self, v: usize) {
        if self.healing || self.rng.below(3) > 0 {
            self.cut(v);
        }
    }

    fn cut(&mut self, v: usize) {
        let Some(replica) = self.nodes[v].replica.as_mut() else {
            return;
        };
        let gone = replica.machine().gone();
        let effects = replica.cut();
        self.stats.dropped += replica.machine().gone() - gone;
        let _ = replica.take_counted();
        self.carry(v, effects);
        self.serve_older(v);
        self.observe(v, "turn");
    }

    /// What others lack of its log and only its store has.
    fn serve_older(&mut self, v: usize) {
        let Node { replica, disk, .. } = &mut self.nodes[v];
        let Some(replica) = replica.as_mut().filter(|r| r.owes_older()) else {
            return;
        };
        replica.serve_older(|position| disk.log_row(position));
        let effects = replica.sends();
        self.stats.older += effects.len();
        self.carry(v, effects);
    }

    fn carry(&mut self, v: usize, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Persist(batch) => {
                    let staged = |u: &StoreUpdate| staged_position(&u.key).is_some();
                    self.stats.staged += usize::from(batch.updates.iter().any(staged));
                    let work = Work::Batch(batch.barrier, batch.updates);
                    self.nodes[v].queue.push_back(work);
                }
                Effect::SendWhenDurable {
                    requires,
                    to,
                    frame,
                    ..
                } => {
                    assert!(requires.is_empty());
                    let message = ProtocolMessage::decode(&frame).unwrap();
                    if to == FRONTEND {
                        let ProtocolMessage::Refused { command, .. } = message else {
                            self.fail("a vote for the collector");
                        };
                        // Nothing here gives a command other facts, or decides
                        // nothing for it.
                        self.fail(&format!("{command:?} refused"));
                    }
                    self.send(v, voter_of(to.replica), message);
                }
                Effect::Established(_) => {}
                Effect::Released(result) => {
                    let established = result.established();
                    let at = established.position().get() - first_position().get();
                    let at = usize::try_from(at).unwrap();
                    let command = established.command();
                    if self.order.get(at - 1) != Some(&command) {
                        self.fail("a result of another order");
                    }
                    let expected = result_of(&command, established.position());
                    if established.result_digest() != expected || result.response() != expected.0 {
                        self.fail("another result");
                    }
                    self.release(command);
                    self.out = self.out.max(at);
                }
                other => self.fail(&format!("{other:?}")),
            }
        }
        self.check(v);
    }

    /// A result on its way to the collector.
    fn release(&mut self, command: CommandId) {
        if !self.healing && self.rng.chance(self.knobs.frontend_loss) {
            self.stats.releases_lost += 1;
        } else if let Some(offer) = self.offers.get_mut(&command) {
            offer.answered = true;
        }
    }

    fn send(&mut self, from: usize, to: usize, message: ProtocolMessage) {
        match &message {
            ProtocolMessage::FrameLog(FrameMessage::Ahead { .. }) => self.stats.votes_ahead += 1,
            ProtocolMessage::FrameLog(FrameMessage::Part { .. }) => self.stats.parts += 1,
            _ => {}
        }
        if let Some(trace) = &mut self.trace {
            trace.said(from, &message);
        }
        let off = |v| self.cut_off.is_some_and(|(c, _)| c == v);
        if !self.healing && (off(from) || off(to) || self.rng.chance(self.knobs.loss)) {
            return;
        }
        let mut until = 0;
        if !self.healing && self.rng.chance(self.knobs.hold) {
            self.stats.held += 1;
            until = self.next_ballot;
        }
        self.net.push(Msg {
            from,
            to,
            message,
            until,
        });
    }

    /// What a voter knows after a step.
    fn check(&mut self, v: usize) {
        let Some(replica) = self.nodes[v].replica.as_mut() else {
            return;
        };
        for why in replica.take_rejections() {
            match why {
                FrameRejection::Ended => self.stats.refused += 1,
                _ => self.stats.backpressure += 1,
            }
        }
        let again = replica.take_release_again();
        match replica.stopped() {
            None => {}
            Some(Stopped::Batch) if self.knobs.batch_fail > 0 => return self.stop(v),
            Some(why) => self.fail(&format!("voter {v} stops: {why:?}")),
        }
        if replica.leads() {
            self.led.insert(replica.promised().number);
        }
        let machine = replica.machine();
        let gone = machine.gone();
        let known = &machine.entries()[..machine.decided() - gone];
        let same = |(entry, command): (&LogEntry, &CommandId)| entry.entry().command == *command;
        if !known.iter().zip(self.order.iter().skip(gone)).all(same) {
            self.fail("two logs are decided");
        }
        for (command, ..) in again {
            // What it was given for again is a result that it has.
            if !self.order[..self.nodes[v].executed].contains(&command) {
                self.fail("a result again of what the voter did not execute");
            }
            self.stats.released_again += 1;
            self.release(command);
        }
    }

    // What a voter's journal and state do.

    /// The next of the voter's work is durable, whether it lives or not.
    fn write(&mut self, v: usize) -> Option<BarrierId> {
        let node = &mut self.nodes[v];
        node.writes += usize::from(!node.queue.is_empty());
        match node.queue.pop_front()? {
            Work::Execution(count) => {
                node.kept = count;
                None
            }
            Work::Batch(barrier, updates) => {
                for update in updates {
                    node.disk.write(update);
                }
                Some(barrier)
            }
        }
    }

    fn journal(&mut self, v: usize) {
        if !self.healing {
            let leads = self.up(v).is_some_and(Replica::leads);
            if leads && self.rng.chance(self.knobs.leader_lag) {
                return;
            }
            let execution = matches!(self.nodes[v].queue.front(), Some(Work::Execution(_)));
            if execution && self.rng.chance(self.knobs.execution_lag) {
                return;
            }
            if !execution && self.rng.chance(self.knobs.batch_fail) {
                self.batch_fails(v);
                return;
            }
        }
        for _ in 0..=self.rng.below(4) {
            let written = self.write(v);
            if self.cuts(v, false) {
                return;
            }
            let Some(barrier_id) = written else {
                continue;
            };
            let done = StorageEvent::JournalDurable {
                barrier_id,
                journal_seq: LocalJournalSeq::ZERO,
            };
            let Some(replica) = self.nodes[v].replica.as_mut() else {
                return;
            };
            let effects = replica.on_storage(&[done]);
            self.nodes[v].heard += 1;
            self.carry(v, effects);
            self.observe(v, "durable");
            if self.cuts(v, true) {
                return;
            }
        }
        self.maybe_cut(v);
    }

    /// The crash matrix's crash, if it is now. What the voter was given and has
    /// not written is lost.
    fn cuts(&mut self, v: usize, heard: bool) -> bool {
        let node = &self.nodes[v];
        let count = if heard { node.heard } else { node.writes };
        let now = |cut: &mut Cut| cut.voter == v && cut.heard == heard && cut.count == count;
        if self.cut_at.take_if(now).is_none() {
            return false;
        }
        self.observe(v, "written before a crash");
        self.stats.crashes += 1;
        self.stop(v);
        true
    }

    fn batch_fails(&mut self, v: usize) {
        let Some(Work::Batch(barrier_id, _)) = self.nodes[v].queue.pop_front() else {
            return;
        };
        self.stats.batch_failures += 1;
        self.nodes[v].queue.clear();
        let error = StorageError::DefinitelyNotCommitted;
        let failed = StorageEvent::Failed { barrier_id, error };
        if let Some(replica) = self.nodes[v].replica.as_mut() {
            let effects = replica.on_storage(&[failed]);
            self.carry(v, effects);
            self.observe(v, "batch failed");
        }
        if self.up(v).is_some() {
            self.fail("a voter goes on without its batch");
        }
    }

    fn execute(&mut self, v: usize) {
        let before = self.nodes[v].executed;
        while let Some(command) = self.up(v).and_then(Replica::next_executable) {
            let at = self.nodes[v].executed;
            match self.order.get(at) {
                Some(known) if *known == command => {}
                Some(_) => self.fail("two orders"),
                None => {
                    if self.order.contains(&command) {
                        self.fail("a command twice");
                    }
                    if self.ended {
                        self.fail("a command after the configuration's end");
                    }
                    self.ended = self.knobs.end > 0 && is_end(&command);
                    self.order.push(command);
                }
            }
            let count = first_position().get() + at as u64 + 1;
            let position = ExecutionPosition::new(count).unwrap();
            let result_digest = result_of(&command, position);
            let outcome = AppliedOutcome {
                position,
                revision: None,
                result_digest,
                response: result_digest.0.to_vec(),
            };
            let replica = self.nodes[v].replica.as_mut().unwrap();
            if replica.payload(&command).is_none() {
                self.fail("a command without its payload");
            }
            let effects = replica.applied(command, &outcome).unwrap();
            self.nodes[v].executed += 1;
            self.carry(v, effects);
        }
        self.observe(v, "execution");
        let executed = self.nodes[v].executed;
        if executed > before {
            self.nodes[v].queue.push_back(Work::Execution(executed));
        }
    }

    // The network.

    fn deliver(&mut self) {
        if self.net.is_empty() {
            return;
        }
        let at = self.rng.below(self.net.len());
        if !self.healing && self.net[at].until >= self.next_ballot {
            return;
        }
        let again = !self.healing && self.rng.chance(self.knobs.dup);
        let Msg {
            from,
            to,
            message,
            until,
        } = self.net.swap_remove(at);
        if again {
            self.net.push(Msg {
                from,
                to,
                message: message.clone(),
                until: 0,
            });
        }
        if let Some(replica) = self.nodes[to].replica.as_mut() {
            let of = ballot_of(&message).map(|b| b.number);
            let old = of.is_some_and(|b| b < replica.promised().number);
            self.stats.late += usize::from(until != 0 && old);
            replica.hear(r(from), inc(), message);
            self.check(to);
            self.observe(to, "message");
            self.maybe_cut(to);
        }
    }

    // The client and its collector.

    fn admit(&mut self) {
        for _ in 0..self.knobs.burst {
            if self.next_sequence > self.knobs.commands {
                return;
            }
            let sequence = self.next_sequence;
            self.next_sequence += 1;
            self.offer(sequence, 0);
        }
    }

    fn offer(&mut self, sequence: u64, variant: u8) {
        let (command, _) = request(sequence, variant);
        self.answer_from_record(command);
        self.offers.entry(command).or_insert(Offer {
            sequence,
            variant,
            answered: false,
        });
        let leader = self.leader();
        for v in 0..self.n {
            if !self.rng.chance(self.knobs.reach) {
                continue;
            }
            let later = self.knobs.followers_first && leader == Some(v);
            let after = if later { 60 } else { 0 } + self.rng.below(12);
            let when = self.step + u32::try_from(after).unwrap();
            self.due.push((when, v, command));
        }
    }

    /// A collector that is asked again for a command which its own node executed
    /// answers from the node's record, as `coordd`'s does (`settle_from_record`). The
    /// leader says nothing of one that is no longer in its log.
    fn answer_from_record(&mut self, command: CommandId) {
        let Some(offer) = self.offers.get(&command).filter(|o| !o.answered) else {
            return;
        };
        let node = &self.nodes[usize::try_from(offer.sequence).unwrap() % self.n];
        if node.replica.is_some() && self.order[..node.executed].contains(&command) {
            self.stats.from_record += 1;
            self.release(command);
        }
    }

    fn present_due(&mut self) {
        let step = self.step;
        let (now, later) = self.due.iter().partition(|(when, ..)| *when <= step);
        self.due = later;
        let now: Vec<(u32, usize, CommandId)> = now;
        for (_, v, command) in now {
            self.present(v, command);
        }
    }

    fn present(&mut self, v: usize, command: CommandId) {
        let offer = &self.offers[&command];
        let (_, frame) = request(offer.sequence, offer.variant);
        let Some(replica) = self.nodes[v].replica.as_mut() else {
            return;
        };
        let effects = replica.step(Event::Admitted(AdmittedRequest {
            receipt: receipt(),
            frame,
        }));
        self.carry(v, effects);
        self.observe(v, "request");
        self.maybe_cut(v);
    }

    /// The client asks again for a command, answered or not.
    fn ask_again(&mut self) {
        let asked = usize::try_from(self.next_sequence).unwrap() - 1;
        if asked == 0 {
            return;
        }
        let sequence = 1 + self.rng.below(asked) as u64;
        let new_payload = self.rng.chance(self.knobs.new_payload);
        self.stats.retries += 1;
        self.stats.new_payloads += usize::from(new_payload);
        self.offer(sequence, u8::from(new_payload));
    }

    fn reads(&mut self) {
        let Some(read) = &mut self.read else {
            // Any that thinks it leads: one that is deposed must not answer.
            let leads = |v: &usize| self.up(*v).is_some_and(Replica::leads);
            let leaders: Vec<_> = (0..self.n).filter(leads).collect();
            if leaders.is_empty() {
                return;
            }
            let leader = leaders[self.rng.below(leaders.len())];
            self.stats.old_reads += usize::from(self.leader() != Some(leader));
            let replica = self.up(leader).unwrap();
            if replica.is_ended() {
                self.stats.refused_reads += 1;
                return;
            }
            self.read = Some(Read {
                leader,
                ballot: replica.promised(),
                at: replica.log_end(),
                confirmed: BTreeSet::from([leader]),
                need: self.out,
                late: self.ended,
            });
            self.stats.late_reads += usize::from(self.ended);
            return;
        };
        let v = self.rng.below(self.n);
        // One that waits at a leader which is cut off would be the last to come there.
        if self.knobs.end > 0 && self.rng.chance(100_000) {
            self.read = None;
            return;
        }
        let node = |v: usize| self.nodes[v].replica.as_ref();
        if node(v).is_some_and(|replica| replica.confirms(&read.ballot)) {
            read.confirmed.insert(v);
        }
        let answers = |l: &&Replica| l.leads() && l.confirms(&read.ballot) && !l.is_ended();
        let Some(leader) = node(read.leader).filter(answers) else {
            self.read = None;
            return;
        };
        if read.confirmed.len() > self.n / 2 && leader.executed_count(read.at) {
            if self.nodes[read.leader].executed < read.need {
                self.fail("a read misses what was answered before it");
            }
            if read.late {
                self.fail("a read is answered that came after the configuration's end");
            }
            self.stats.reads += 1;
            self.read = None;
        }
    }

    /// A voter that thinks it leads is asked to end the configuration.
    fn end(&mut self) {
        let leads = |v: &usize| self.up(*v).is_some_and(Replica::leads);
        let leaders: Vec<_> = (0..self.n).filter(leads).collect();
        if leaders.is_empty() {
            return;
        }
        let v = leaders[self.rng.below(leaders.len())];
        let (command, frame) = end_for(NEXT[self.rng.below(NEXT.len())]);
        let replica = self.nodes[v].replica.as_mut().unwrap();
        let had = replica.is_ended();
        let effects = replica.propose_service(&frame);
        let has = replica.is_ended() && replica.payload(&command).is_some();
        self.stats.ends += usize::from(has && !had);
        self.carry(v, effects);
        self.observe(v, "end");
        self.maybe_cut(v);
    }

    // Faults.

    fn campaign(&mut self, v: usize) {
        let number = self.next_ballot;
        let Some(replica) = self.nodes[v].replica.as_mut() else {
            return;
        };
        self.next_ballot += 1;
        self.stats.campaigns += 1;
        replica.campaign(ballot(number, v));
        self.observe(v, "campaign");
        self.maybe_cut(v);
    }

    fn faults(&mut self) {
        let knobs = self.knobs;
        if self.cut_off.is_some_and(|(_, until)| until <= self.step) {
            self.cut_off = None;
        }
        if self.rng.chance(knobs.crash) {
            let candidate = (0..self.n).find(|v| self.up(*v).is_some_and(Replica::campaigning));
            let v = match (candidate, self.leader()) {
                (Some(v), _) if knobs.crash_candidate => v,
                (_, Some(v)) if knobs.crash_leader => v,
                _ => self.rng.below(self.n),
            };
            self.crash(v);
        }
        for v in 0..self.n {
            if self.up(v).is_none() && self.rng.chance(knobs.restart) {
                self.boot(v);
            }
        }
        // Somebody campaigns sooner if nobody leads.
        let rate = knobs.campaign + if self.leader().is_none() { 20_000 } else { 0 };
        if self.rng.chance(rate) {
            let v = self.rng.below(self.n);
            // Who goes on as the leader while it is cut off does not campaign.
            let leads = self.cut_off.is_some_and(|(leader, _)| leader == v);
            if knobs.end == 0 || !leads {
                self.campaign(v);
            }
        }
        if self.rng.chance(knobs.collector_crash) {
            self.stats.collector_restarts += 1;
            self.due.clear();
            for offer in self.offers.values_mut() {
                offer.answered = false;
            }
        }
        if let Some(leader) = self.leader() {
            let machine = self.up(leader).unwrap().machine();
            let window = machine.entries().len() > machine.journaled();
            let gate = machine.decided() > machine.journaled();
            if gate && self.rng.chance(knobs.gate_crash) {
                self.stats.gate_crashes += 1;
                self.crash(leader);
            } else if window && self.rng.chance(knobs.window_crash) {
                self.stats.window_crashes += 1;
                self.crash(leader);
            } else if window && self.rng.chance(knobs.window_depose) {
                self.stats.window_deposes += usize::from(self.depose(leader));
            } else if self.rng.chance(knobs.depose) {
                self.stats.deposes += usize::from(self.depose(leader));
            }
        }
        let kept = self.nodes.iter().filter(|node| node.kept >= self.out);
        let some = (0..self.n).any(|v| self.up(v).is_some());
        if some && kept.count() <= self.n / 2 && self.rng.chance(knobs.total_crash) {
            for v in 0..self.n {
                self.crash(v);
            }
            let lost = self.nodes.iter().all(|node| node.kept < self.out);
            self.stats.total_crashes += usize::from(lost);
        }
        let part = |m: &&Msg| {
            matches!(
                m.message,
                ProtocolMessage::FrameLog(FrameMessage::Part { .. })
            )
        };
        if let Some(donor) = self.net.iter().find(part).map(|m| m.from)
            && self.up(donor).is_some()
            && self.rng.chance(knobs.donor_crash)
        {
            self.stats.donor_crashes += 1;
            self.crash(donor);
        }
    }

    /// The leader is cut off, and another campaigns that no longer hears it.
    fn depose(&mut self, leader: usize) -> bool {
        let up = |v: &usize| *v != leader && self.up(*v).is_some();
        let followers: Vec<_> = (0..self.n).filter(up).collect();
        if followers.is_empty() {
            return false;
        }
        self.cut_off = Some((leader, self.step + self.knobs.cut_off));
        self.net.retain(|m| m.from != leader && m.to != leader);
        let who = self.rng.below(followers.len());
        self.campaign(followers[who]);
        true
    }

    fn run(&mut self) -> Stats {
        for step in 0..self.knobs.steps {
            self.step = step;
            if self.rng.chance(self.knobs.admit) {
                self.admit();
            }
            if self.rng.chance(self.knobs.admit) && self.rng.chance(self.knobs.retry) {
                self.ask_again();
            }
            self.present_due();
            let often = if self.cut_off.is_some() { 10 } else { 1 };
            let ends = self.knobs.end > 0 && self.next_sequence > self.knobs.commands / 2;
            if ends && self.rng.chance(self.knobs.end * often) {
                self.end();
            }
            for _ in 0..2 {
                self.deliver();
            }
            let v = self.rng.below(self.n);
            match self.rng.below(8) {
                0..=3 => self.journal(v),
                4 | 5 => self.execute(v),
                6 => self.reads(),
                _ if self.rng.below(4) == 0 => self.tick(v),
                _ => {}
            }
            self.faults();
        }
        self.stats.leaders = self.led.len();
        let faults = self.stats;
        self.heal();
        self.stats.executed = self.order.len();
        if let Some(trace) = self.trace.take() {
            trace.end(&faults, &self.stats);
        }
        Stats {
            executed: self.stats.executed,
            ..faults
        }
    }

    fn tick(&mut self, v: usize) {
        if let Some(replica) = self.nodes[v].replica.as_mut() {
            replica.tick();
            self.observe(v, "tick");
            self.maybe_cut(v);
        }
    }

    /// Nothing fails any more, and the client asks until it has its answers.
    fn heal(&mut self) {
        self.healing = true;
        self.cut_off = None;
        self.cut_at = None;
        self.due.clear();
        for v in 0..self.n {
            if self.up(v).is_none() {
                self.boot(v);
            }
            self.cut(v);
        }
        self.offer(1_000_000, 0);
        self.due.clear();
        for round in 0..400 {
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
            if self.healed() {
                return;
            }
            if self.knobs.end > 0 && !self.ended {
                self.end();
            }
            for v in 0..self.n {
                self.tick(v);
            }
            // As the daemon's election: a voter campaigns that has had nobody
            // lead the ballot it promised for some time.
            if round % 20 == 10
                && let Some(v) = (0..self.n).find(|v| self.is_leaderless(*v))
            {
                self.campaign(v);
            }
            let open =
                |(command, offer): (&CommandId, &Offer)| (!offer.answered).then_some(*command);
            let open: Vec<CommandId> = self.offers.iter().filter_map(open).take(4).collect();
            for command in open {
                self.answer_from_record(command);
                for v in 0..self.n {
                    self.present(v, command);
                }
            }
        }
        self.fail(&format!(
            "it does not go on: {} of {} answered, {:?} executed",
            self.offers.values().filter(|o| o.answered).count(),
            self.offers.len(),
            self.nodes.iter().map(|n| n.executed).collect::<Vec<_>>()
        ));
    }

    fn is_leaderless(&self, v: usize) -> bool {
        let leads =
            |of| (0..self.n).any(|u| self.up(u).is_some_and(|r| r.leads() && r.promised() == of));
        self.up(v).is_some_and(|replica| !leads(replica.promised()))
    }

    fn healed(&self) -> bool {
        let all = |node: &Node| node.kept == self.order.len() && node.queue.is_empty();
        // What came too late is for the next configuration to answer.
        let answered = |offer: &Offer| offer.answered;
        self.net.is_empty()
            && if self.knobs.end > 0 {
                self.ended
            } else {
                self.offers.values().all(answered)
            }
            && self.nodes.iter().all(all)
    }

    // What the model is shown.

    fn observe(&mut self, v: usize, what: &str) {
        let Some(mut trace) = self.trace.take() else {
            return;
        };
        trace.observe(self.step, v, what, &self.nodes[v]);
        self.trace = Some(trace);
    }
}

/// The ballot that a message is of.
fn ballot_of(message: &ProtocolMessage) -> Option<Ballot> {
    match message {
        ProtocolMessage::NewLeader { ballot, .. } => Some(*ballot),
        ProtocolMessage::FrameLog(message) => match message {
            FrameMessage::Frame { ballot, .. }
            | FrameMessage::Accepted { ballot, .. }
            | FrameMessage::Ahead { ballot, .. }
            | FrameMessage::Decided { ballot, .. }
            | FrameMessage::Report { ballot, .. }
            | FrameMessage::Sync { ballot, .. } => Some(*ballot),
            FrameMessage::PartRequest { .. } | FrameMessage::Part { .. } => None,
        },
        _ => None,
    }
}

/// The log that ends at this place: it has the digest, and as many commands as the
/// position says.
fn ending<'a>(logs: &'a Logs, place: &Place) -> Option<&'a [CommandId]> {
    let log = logs.get(&place.digest)?;
    let end = first_position().get() + log.len() as u64;
    (place.position.get() == end).then_some(log)
}

/// The logs that these digests name, if each is one command longer than the one
/// before it, and the first is one longer than `after`.
fn steps(logs: &Logs, after: &[CommandId], digests: &[Digest32]) -> Option<Vec<Vec<CommandId>>> {
    let mut last = after;
    let mut found = Vec::new();
    for digest in digests {
        let log = logs.get(digest)?;
        if log.len() != last.len() + 1 || !log.starts_with(last) {
            return None;
        }
        last = log;
        found.push(log.clone());
    }
    Some(found)
}

/// Every staged row, with its ballot.
fn staged_rows(disk: &Rows) -> Vec<(Ballot, ExecutionPosition, EntriesRowV1)> {
    let staged = disk.iter().filter_map(|(key, value)| {
        let (ballot, after) = staged_position(key)?;
        Some((ballot, after, decode_entries(value).unwrap()))
    });
    staged.collect()
}

/// The log as a voter that restarts now would have it.
fn log_on(disk: &Disk, row: &LogRowV1) -> Restored {
    let mut held = disk.restored(row);
    // With what the voter dropped: the model has no such thing.
    let mut entries = disk.first(held.log.gone());
    entries.append(&mut held.entries);
    held.entries = entries;
    held
}

/// A voter's log, with what it dropped.
fn with_dropped(machine: &Machine, disk: &Disk) -> Vec<LogEntry> {
    let mut log = disk.first(machine.gone());
    log.extend_from_slice(machine.entries());
    log
}

type Logs = BTreeMap<Digest32, Vec<CommandId>>;

/// A run's trace for `FrameLog.tla`: what its variables are at a voter, after
/// each step of that voter that changes them or says something.
///
/// The model's follower steps are durable steps, so a follower is what its disk
/// has. A leader's log goes ahead of its journal there as here, so a leader is
/// what it has in memory, with how much of it is durable.
struct ModelTrace {
    out: std::io::BufWriter<std::fs::File>,
    n: usize,
    /// Every log that some voter held, by its digest.
    logs: Logs,
    /// The log that a voter leads, or led since it last started.
    led: Vec<Option<(Ballot, Vec<CommandId>)>>,
    shown: Vec<serde_json::Value>,
    said: Vec<(usize, ProtocolMessage)>,
    names: BTreeMap<CommandId, usize>,
}

impl ModelTrace {
    fn from_env(row: u8, n: usize, seed: u64) -> Option<Self> {
        use std::io::Write as _;
        let path = std::env::var_os("FRAME_SIM_MODEL_TRACE")?;
        let mut out = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
        let head = serde_json::json!({"model": "FrameLog", "row": row, "voters": n, "seed": seed});
        writeln!(out, "{head}").unwrap();
        let start = serde_json::json!({"p": 0, "y": 0, "a": [], "d": 0, "t": [], "c": 0});
        Some(ModelTrace {
            out,
            n,
            logs: BTreeMap::from([(start_of(&DOMAIN, first_position()).digest, Vec::new())]),
            led: vec![None; n],
            shown: vec![start; n],
            said: Vec::new(),
            names: BTreeMap::new(),
        })
    }

    fn said(&mut self, voter: usize, message: &ProtocolMessage) {
        self.said.push((voter, message.clone()));
    }

    /// The model's number of a ballot, whose leader it then says.
    fn ballot(&self, ballot: &Ballot) -> u64 {
        (ballot.number - 1) * self.n as u64 + voter_of(ballot.leader) as u64
    }

    fn learn_logs(&mut self, entries: &[LogEntry]) {
        let mut place = start_of(&DOMAIN, first_position());
        let mut log = Vec::new();
        for entry in entries {
            place = place.after(std::slice::from_ref(entry)).unwrap();
            log.push(entry.entry().command);
            self.logs.entry(place.digest).or_insert_with(|| log.clone());
        }
    }

    fn ids(&mut self, log: &[CommandId]) -> Vec<usize> {
        use std::io::Write as _;
        let mut ids = Vec::with_capacity(log.len());
        for command in log {
            let next = self.names.len() + 1;
            let id = *self.names.entry(*command).or_insert(next);
            if id == next && is_end(command) {
                writeln!(self.out, "{}", serde_json::json!({"ending": id})).unwrap();
            }
            ids.push(id);
        }
        ids
    }

    /// The log that ends at this place.
    fn at(&mut self, place: &Place) -> Vec<usize> {
        let log = ending(&self.logs, place)
            .expect("no log ends there")
            .to_vec();
        self.ids(&log)
    }

    /// What the message says of its sender's state, if it says anything.
    fn claim(&mut self, message: &ProtocolMessage) -> Option<serde_json::Value> {
        use serde_json::json;
        Some(match message {
            ProtocolMessage::NewLeader { ballot, .. } => {
                json!({"k": "campaign", "b": self.ballot(ballot), "l": []})
            }
            ProtocolMessage::FrameLog(message) => match message {
                FrameMessage::Frame {
                    ballot,
                    after,
                    entries,
                } => {
                    let end: Place = after.after(entries).unwrap();
                    json!({"k": "frame", "b": self.ballot(ballot), "l": self.at(&end)})
                }
                FrameMessage::Accepted {
                    ballot, through, ..
                } => {
                    json!({"k": "accepted", "b": self.ballot(ballot), "l": self.at(through)})
                }
                FrameMessage::Ahead {
                    ballot,
                    first: position,
                    digests,
                    ..
                } => {
                    let first = &self.logs[&digests[0]];
                    let before = first[..first.len() - 1].to_vec();
                    let at = first_position().get() + first.len() as u64;
                    assert_eq!(position.get(), at, "a vote at another place");
                    let logs = steps(&self.logs, &before, digests).expect("votes in order");
                    let logs: Vec<_> = logs.iter().map(|log| self.ids(log)).collect();
                    json!({"k": "ahead", "b": self.ballot(ballot), "l": [], "m": logs})
                }
                FrameMessage::Decided {
                    ballot, through, ..
                } => {
                    json!({"k": "decided", "b": self.ballot(ballot), "l": self.at(through)})
                }
                FrameMessage::Report {
                    ballot, label, log, ..
                } => {
                    let log = log.as_ref().unwrap();
                    let accepted = self.at(&log.accepted);
                    let after = ending(&self.logs, &log.accepted);
                    let after = after.expect("no log ends there").to_vec();
                    let tail = steps(&self.logs, &after, &log.tail).expect("a tail in order");
                    let full = self.ids(tail.last().unwrap_or(&after));
                    json!({"k": "report", "b": self.ballot(ballot), "l": accepted,
                        "y": self.ballot(label), "m": [full]})
                }
                FrameMessage::Sync {
                    ballot, through, ..
                } => {
                    json!({"k": "sync", "b": self.ballot(ballot), "l": self.at(through)})
                }
                // They say nothing of a step, but that the log exists.
                FrameMessage::PartRequest { .. } | FrameMessage::Part { .. } => return None,
            },
            _ => return None,
        })
    }

    fn observe(&mut self, step: u32, v: usize, what: &str, node: &Node) {
        use std::io::Write as _;
        if what == "boot" {
            self.led[v] = None;
        }
        let machine = node.replica.as_ref().map(Replica::machine);
        if let Some(machine) = machine {
            self.learn_logs(&with_dropped(machine, &node.disk));
        }
        let view = self.view(v, node);
        let said = std::mem::take(&mut self.said);
        let mut claims: Vec<serde_json::Value> = Vec::new();
        for (from, message) in &said {
            assert_eq!(*from, v, "said by another voter: {message:?}");
            let claim = self.claim(message);
            claims.extend(claim.filter(|c| !claims.contains(c)));
        }
        if view == self.shown[v] && claims.is_empty() && what != "boot" {
            return;
        }
        let line = serde_json::json!({"s": step, "v": v, "e": what, "o": view, "m": claims});
        writeln!(self.out, "{line}").unwrap();
        self.shown[v] = view;
    }

    fn view(&mut self, v: usize, node: &Node) -> serde_json::Value {
        let Some(promise) = node.disk.get(&promise_key(epoch())) else {
            return self.shown[v].clone();
        };
        let promise = decode_promise(promise).unwrap();
        let row = decode_log(&node.disk[&log_key(epoch())]).unwrap();
        let held: Restored = log_on(&node.disk, &row);
        self.learn_logs(&held.entries);
        let ids = |entries: &[LogEntry]| -> Vec<CommandId> {
            entries.iter().map(|e| e.entry().command).collect()
        };
        let disk = ids(&held.entries);
        let machine = node.replica.as_ref().map(Replica::machine);
        // The log in the memory of a leader.
        if let Some(machine) = machine {
            let now = ids(&with_dropped(machine, &node.disk));
            let label = machine.label();
            match &mut self.led[v] {
                Some((of, log)) if *of == label && now.starts_with(log) => *log = now,
                _ if machine.leads() == Some(label) => self.led[v] = Some((label, now)),
                _ => {}
            }
        }
        let ahead = self.led[v].as_ref().filter(|(of, log)| {
            *of == row.label && promise.promised == row.label && log.starts_with(&disk)
        });
        let (accepted, durable, tail) = match ahead {
            Some((_, log)) => (log.clone(), disk.len(), Vec::new()),
            None => {
                let (accepted, tail) = disk.split_at(held.accepted);
                (accepted.to_vec(), accepted.len(), tail.to_vec())
            }
        };
        let decided = match machine {
            Some(machine) => {
                let decided = ids(&with_dropped(machine, &node.disk)[..machine.decided()]);
                let same = |(a, b): &(&CommandId, &CommandId)| a == b;
                decided.iter().zip(&accepted).take_while(same).count()
            }
            None => usize::try_from(self.shown[v]["c"].as_u64().unwrap()).unwrap(),
        };
        serde_json::json!({
            "p": self.ballot(&promise.promised),
            "y": self.ballot(&row.label),
            "a": self.ids(&accepted),
            "d": durable,
            "t": self.ids(&tail),
            "c": decided,
        })
    }

    fn end(mut self, faults: &Stats, stats: &Stats) {
        use std::io::Write as _;
        let end = serde_json::json!({"end": {
            "healed": true, "faults": format!("{faults:?}"), "stats": format!("{stats:?}"),
        }});
        writeln!(self.out, "{end}").unwrap();
        self.out.flush().unwrap();
    }
}

#[test]
fn a_digest_left_out_or_moved_is_seen() {
    let command = |n| request(n, 0).0;
    let digest = |n: u8| Digest32([n; 32]);
    let log = |n: u64| (1..=n).map(command).collect::<Vec<_>>();
    let logs: Logs = (0..4).map(|n| (digest(n), log(u64::from(n)))).collect();
    let steps = |after, digests: &[u8]| {
        let digests: Vec<_> = digests.iter().copied().map(digest).collect();
        steps(&logs, &log(after), &digests).map(|found| found.len())
    };
    assert_eq!(steps(0, &[1, 2, 3]), Some(3));
    assert_eq!(steps(1, &[]), Some(0));
    assert_eq!(steps(0, &[2]), None);
    assert_eq!(steps(0, &[2, 1]), None);
    assert_eq!(steps(1, &[1, 2]), None);
    assert_eq!(steps(0, &[1, 3]), None);
    assert_eq!(steps(0, &[1, 9]), None);

    let ends = |position, n| {
        let position = ExecutionPosition::new(position).unwrap();
        let place = Place {
            position,
            digest: digest(n),
        };
        ending(&logs, &place).map(<[_]>::len)
    };
    assert_eq!((ends(1, 0), ends(2, 1)), (Some(0), Some(1)));
    assert_eq!((ends(3, 1), ends(1, 1), ends(5, 4)), (None, None, None));
}

fn seeds() -> u64 {
    std::env::var("FRAME_SIM_SEEDS").map_or(40, |n| n.parse().unwrap())
}

/// The row at three and five voters. Its own fault must have happened.
fn row(row: u8, fired: impl Fn(&Stats) -> usize) {
    if std::env::var_os("FRAME_SIM_ONE").is_some() {
        return;
    }
    for n in [3, 5] {
        let mut total = Vec::new();
        for seed in 1..=seeds() {
            total.push(Sim::new(row, n, seed).run());
        }
        let sum = |of: &dyn Fn(&Stats) -> usize| total.iter().map(of).sum::<usize>();
        println!(
            "row {row} voters {n}: {} executed, {} crashes, {} campaigns, {} led, {} reads, {} \
             votes ahead, {} parts, {} staged, {} dropped, {} from a store, {} of its own",
            sum(&|s| s.executed),
            sum(&|s| s.crashes),
            sum(&|s| s.campaigns),
            sum(&|s| s.leaders),
            sum(&|s| s.reads),
            sum(&|s| s.votes_ahead),
            sum(&|s| s.parts),
            sum(&|s| s.staged),
            sum(&|s| s.dropped),
            sum(&|s| s.older),
            sum(&fired),
        );
        if knobs(row).end > 0 {
            println!(
                "    {} ends proposed, {} commands and {} reads refused after one, {} reads came \
                 to a leader that did not know of it",
                sum(&|s| s.ends),
                sum(&|s| s.refused),
                sum(&|s| s.refused_reads),
                sum(&|s| s.late_reads),
            );
        }
        assert!(sum(&fired) > 0, "row {row} voters {n}: its fault is not in");
        assert!(sum(&|s| s.reads) > 0, "row {row} voters {n}: no reads");
    }
}

#[test]
fn row_1_bursts_past_the_capacity() {
    row(1, |s| s.backpressure.min(s.leader_crashes));
}

#[test]
fn row_2_admissions_reach_some() {
    row(2, |s| s.leader_crashes);
}

#[test]
fn row_3_admissions_miss_most() {
    row(3, |s| s.votes_ahead.min(s.crashes));
}

#[test]
fn row_4_followers_first() {
    row(4, |s| s.retries.min(s.votes_ahead));
}

#[test]
fn row_5_the_collector_dies() {
    row(5, |s| s.collector_restarts);
}

#[test]
fn row_9_interrupted_elections() {
    row(9, |s| s.candidate_crashes);
}

#[test]
fn row_10_messages_of_old_ballots() {
    row(10, |s| s.late);
}

#[test]
fn row_12_most_answers_are_lost() {
    row(12, |s| s.releases_lost);
}

#[test]
fn row_14_the_same_identity_again() {
    row(14, |s| s.released_again.min(s.new_payloads));
}

#[test]
fn row_18_frames_before_the_leaders_journal() {
    row(18, |s| {
        s.window_crashes
            .min(s.window_deposes)
            .min(s.deposes)
            .min(s.old_reads)
    });
}

#[test]
fn row_19_results_before_their_executions_are_durable() {
    row(19, |s| s.total_crashes);
}

#[test]
fn row_21_batches_fail() {
    row(21, |s| s.batch_failures);
}

#[test]
fn row_22_the_leader_fails_with_a_decision() {
    row(22, |s| s.gate_crashes);
}

#[test]
fn row_23_both_at_once() {
    row(23, |s| s.window_crashes.min(s.total_crashes));
}

#[test]
fn row_24_a_donor_fails() {
    row(24, |s| s.donor_crashes);
}

#[test]
fn row_25_the_configuration_ends() {
    row(25, |s| {
        s.ends
            .saturating_sub(1)
            .min(s.refused)
            .min(s.refused_reads)
            .min(s.late_reads)
    });
}

/// Each voter crashes once, after each of its writes: before it hears that the
/// write is durable, and after. Two ballots are led in most runs.
#[test]
fn a_crash_after_each_write() {
    if std::env::var_os("FRAME_SIM_ONE").is_some() {
        return;
    }
    let sim = |n, seed, cut| {
        let mut sim = Sim::new(MATRIX, n, seed);
        (sim.cut_at, sim.cut) = (cut, cut);
        sim
    };
    for n in [3, 5] {
        let (mut runs, mut led, mut staged) = (0, 0, 0);
        // The last has small limits, and voters that lack much of a Sync.
        for seed in [1, 3, 56] {
            for voter in 0..n {
                for heard in [false, true] {
                    // Until a run ends before the voter has written so much.
                    for count in 1.. {
                        let mut sim = sim(
                            n,
                            seed,
                            Some(Cut {
                                voter,
                                count,
                                heard,
                            }),
                        );
                        let stats = sim.run();
                        if stats.crashes == 0 {
                            assert!(count > 5, "voter {voter} writes little: {count}");
                            break;
                        }
                        runs += 1;
                        led += usize::from(stats.leaders > 1);
                        staged += stats.staged_crashes;
                    }
                }
            }
        }
        println!(
            "{runs} crashes at {n} voters, {led} with a second leader, {staged} with staged rows"
        );
        assert!(led * 2 > runs);
        assert!(staged >= 10, "no crash within a staged install");
    }
}

#[test]
fn one_seed_from_the_environment() {
    let Ok(one) = std::env::var("FRAME_SIM_ONE") else {
        return;
    };
    let parts: Vec<u64> = one.split(',').map(|p| p.parse().unwrap()).collect();
    let [row, voters, seed] = parts[..] else {
        panic!("FRAME_SIM_ONE=ROW,VOTERS,SEED");
    };
    let row = u8::try_from(row).unwrap();
    assert!(row == MATRIX || ROWS.contains(&row));
    let mut sim = Sim::new(row, voters as usize, seed);
    if row == MATRIX {
        let cut = match std::env::var("FRAME_SIM_CUT") {
            Ok(cut) => {
                let parts: Vec<&str> = cut.split(',').collect();
                let [voter, count, heard] = parts[..] else {
                    panic!("FRAME_SIM_CUT=VOTER,WRITES,HEARD");
                };
                Cut {
                    voter: voter.parse().unwrap(),
                    count: count.parse().unwrap(),
                    heard: heard.parse().unwrap(),
                }
            }
            Err(_) => {
                let seed = usize::try_from(seed).unwrap();
                Cut {
                    voter: seed % sim.n,
                    count: 1 + seed % 23,
                    heard: seed.is_multiple_of(3),
                }
            }
        };
        (sim.cut_at, sim.cut) = (Some(cut), Some(cut));
    }
    println!("{:?}", sim.run());
}
