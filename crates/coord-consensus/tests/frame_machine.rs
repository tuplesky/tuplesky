//! TIP-0003's machine (F3): whole domains of three and five voters whose links
//! lose and repeat messages, whose journals finish late, and which crash with
//! any part of their batches durable and start again from their rows.
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use coord_consensus::CountedStore;
use coord_consensus::frames::machine::{BATCH_UPDATES, Batch, Domain, Limits, Machine, Say, Send};
use coord_consensus::frames::rows::{Restored, decode_log, log_key, staged_position};
use coord_consensus::frames::wire::{FrameMessage, LogEntry, LogReport, MAX_TAIL, Place};
use coord_consensus::rows::{PayloadRecordV1, decode_promise, promise_key};
use coord_core::effect::StoreUpdate;
use coord_types::RetryKey;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition,
    ReplicaId, ReplicaIncarnation, RequestSequence, SessionId, StoreInstanceId,
};

mod frame_disk;
use frame_disk::{Disk, Rows};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % n as u64).unwrap()
    }
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

fn replica(voter: usize) -> ReplicaId {
    ReplicaId([u8::try_from(voter).unwrap() + 1; 16])
}

fn voter_of(replica: ReplicaId) -> usize {
    usize::from(replica.0[0]) - 1
}

fn ballot(number: u64, leader: usize) -> Ballot {
    Ballot {
        epoch: epoch(),
        number,
        leader: replica(leader),
    }
}

fn incarnation() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn start() -> Place {
    Place {
        position: ExecutionPosition::new(40).unwrap(),
        digest: Digest32([7; 32]),
    }
}

fn domain(voter: usize, n: usize) -> Domain {
    Domain {
        me: replica(voter),
        store: StoreInstanceId([9; 16]),
        incarnation: incarnation(),
        voters: (0..n).map(replica).collect(),
        start: start(),
        limits: Limits::default(),
    }
}

/// Two commands to a frame, some five to a batch, and few open: what a voter lacks
/// comes in many parts, and most Syncs go through staged rows.
const SMALL: Limits = Limits {
    frame: 3_000,
    batch: 7_500,
    open: 14,
    keep: 3,
    keep_bytes: 1_000_000,
};

fn command(sequence: u64) -> LogEntry {
    LogEntry::Command(PayloadRecordV1 {
        retry_key: RetryKey {
            cluster_id: ClusterId([1; 16]),
            domain_id: DomainId([2; 16]),
            session_id: SessionId([3; 16]),
            client_instance_id: ClientInstanceId([4; 16]),
            request_sequence: RequestSequence::new(sequence).unwrap(),
        },
        logical: sequence.to_be_bytes().repeat(110),
        admission: None,
        ack_through: 0,
    })
}

struct Voter {
    machine: Machine,
    /// Given out and not durable yet, in order.
    batches: VecDeque<Batch>,
    disk: Disk,
    /// How far its projection is.
    executed: usize,
    /// One in how many of its chances its journal takes.
    slow: usize,
}

struct Sim {
    voters: Vec<Voter>,
    /// What each link holds, from and to, in order.
    links: BTreeMap<(usize, usize), VecDeque<Say>>,
    decided: Vec<LogEntry>,
    next_command: u64,
    next_ballot: u64,
    rng: Rng,
    seed: u64,
    settling: bool,
    crashes: usize,
    led: BTreeSet<u64>,
    ahead: usize,
    parts: usize,
    /// Commands dropped from memory, and messages of what only a store had.
    dropped: usize,
    older: usize,
    limits: Limits,
    /// One leader, and nobody crashes or campaigns.
    calm: bool,
    /// Batches with staged rows in them, and restarts that found some.
    staged: usize,
    interrupted: usize,
    /// Who has just given out staged rows.
    staging: Option<usize>,
}

impl Sim {
    fn new(n: usize, seed: u64) -> Self {
        let limits = if seed.is_multiple_of(2) {
            SMALL
        } else {
            Limits::default()
        };
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let voters = (0..n)
            .map(|v| Voter {
                slow: 1 + rng.below(3) * rng.below(8),
                machine: Machine::new(
                    Domain {
                        limits,
                        ..domain(v, n)
                    },
                    ballot(1, 0),
                    true,
                )
                .unwrap(),
                batches: VecDeque::new(),
                disk: Disk::new(),
                executed: 0,
            })
            .collect();
        Sim {
            voters,
            links: BTreeMap::new(),
            decided: Vec::new(),
            next_command: 1,
            next_ballot: 2,
            rng,
            seed,
            settling: false,
            crashes: 0,
            led: BTreeSet::new(),
            ahead: 0,
            parts: 0,
            dropped: 0,
            older: 0,
            limits,
            calm: false,
            staged: 0,
            interrupted: 0,
            staging: None,
        }
    }

    /// Ends the voter's turn, unless more is to happen in it.
    fn turn(&mut self, v: usize) {
        if self.settling || self.rng.below(3) > 0 {
            self.end_turn(v);
        }
    }

    /// Ends the voter's turn, and checks what it knows to be decided.
    fn end_turn(&mut self, v: usize) {
        self.learn(v);
        let seed = self.seed;
        let voter = &mut self.voters[v];
        self.dropped += voter.machine.drop_executed(voter.executed).len();
        let mut turn = voter.machine.turn();
        if voter.machine.owes_older() {
            let disk = &voter.disk;
            voter.machine.serve_older(|position| disk.log_row(position));
            let older = voter.machine.take_sends();
            self.older += older.len();
            turn.sends.extend(older);
        }
        assert_eq!(voter.machine.fault(), None, "seed {seed}");
        for batch in &turn.batches {
            let takes = |u: &StoreUpdate| 16 + u.key.len() + u.value.as_ref().map_or(0, Vec::len);
            let bytes: usize = batch.updates.iter().map(takes).sum();
            assert!(
                bytes <= self.limits.batch && batch.updates.len() <= BATCH_UPDATES,
                "seed {seed}: {bytes} bytes in a batch"
            );
            let staged = |u: &StoreUpdate| staged_position(&u.key).is_some();
            if batch.updates.iter().any(staged) {
                self.staged += 1;
                self.staging = Some(v);
            }
        }
        voter.batches.extend(turn.batches);
        for Send { to, say } in turn.sends {
            match &say {
                Say::Frame(FrameMessage::Ahead { .. }) => self.ahead += 1,
                Say::Frame(FrameMessage::Part { .. }) => self.parts += 1,
                _ => {}
            }
            self.links
                .entry((v, voter_of(to)))
                .or_default()
                .push_back(say);
        }
        if let Some(ballot) = voter.machine.leads() {
            self.led.insert(ballot.number);
        }
        self.learn(v);
        let voter = &self.voters[v];
        // What the projection may take is on the disk, whatever is on its way.
        if self.rng.below(6) == 0 {
            let ready = voter.machine.decided().min(voter.machine.journaled());
            if ready > 0 {
                assert_eq!(
                    whole(&voter.disk)[..ready],
                    self.decided[..ready],
                    "seed {seed}: not on the disk"
                );
            }
        }
    }

    /// What the voter knows to be decided is one log.
    fn learn(&mut self, v: usize) {
        let machine = &self.voters[v].machine;
        let gone = machine.gone();
        let known = &machine.entries()[..machine.decided() - gone];
        let both = known.len().min(self.decided.len() - gone);
        assert_eq!(
            known[..both],
            self.decided[gone..gone + both],
            "seed {}: two logs decided",
            self.seed
        );
        self.decided.extend_from_slice(&known[both..]);
    }

    /// The next message of a link, or at times one that overtook it: what a voter says
    /// goes on several streams, each with a reader of its own.
    fn deliver(&mut self, from: usize, to: usize, again: bool) {
        let overtakes = self.rng.below(8) == 0;
        let link = self.links.entry((from, to)).or_default();
        if overtakes && link.len() > 1 {
            link.swap(0, 1);
        }
        let Some(say) = link.pop_front() else {
            return;
        };
        if again {
            link.push_front(say.clone());
        }
        let machine = &mut self.voters[to].machine;
        machine.receive(replica(from), incarnation(), say);
        self.turn(to);
    }

    fn finish_one(voter: &mut Voter) -> Option<u64> {
        let batch = voter.batches.pop_front()?;
        for update in batch.updates {
            voter.disk.write(update);
        }
        Some(batch.id)
    }

    fn journal(&mut self, v: usize) {
        let voter = &mut self.voters[v];
        let count = 1 + self.rng.below(voter.batches.len().max(1));
        let mut last = None;
        for _ in 0..count {
            last = Self::finish_one(voter).or(last);
        }
        let Some(id) = last else { return };
        voter.machine.durable(id);
        if self.limits != Limits::default() {
            // What it says that its journal has, its journal has.
            let has = voter.machine.journaled();
            assert_eq!(
                whole(&voter.disk).get(..has),
                log_of(voter).get(..has),
                "seed {}",
                self.seed
            );
        }
        self.turn(v);
        let voter = &mut self.voters[v];
        // The projection takes what is decided and in the journal.
        let ready = voter.machine.decided().min(voter.machine.journaled());
        assert!(
            ready >= voter.executed,
            "seed {}: the log lost what was executed",
            self.seed
        );
        let (held, log) = (whole(&voter.disk), log_of(voter));
        assert_eq!(held[..ready], log[..ready], "seed {}", self.seed);
        if self.rng.below(2) == 0 {
            voter.executed = ready;
        }
        if voter.batches.is_empty() && self.settling {
            assert_eq!(held, log, "seed {}", self.seed);
        }
    }

    fn crash(&mut self, v: usize) {
        self.crashes += 1;
        let n = self.voters.len();
        let voter = &mut self.voters[v];
        // Any start of what was on its way reached the disk.
        for _ in 0..self.rng.below(voter.batches.len() + 1) {
            Self::finish_one(voter);
        }
        voter.batches.clear();
        let limits = self.limits;
        self.interrupted += usize::from(!staged(&voter.disk).is_empty());
        voter.machine = boot(
            Domain {
                limits,
                ..domain(v, n)
            },
            &voter.disk,
            voter.executed,
        );
        self.turn(v);
    }

    /// At times a voter crashes while its staged rows are on their way.
    fn interrupt(&mut self, but: Option<usize>) {
        if let Some(v) = self.staging.take()
            && but != Some(v)
            && self.rng.below(2) == 0
        {
            self.crash(v);
        }
    }

    fn step(&mut self) {
        let n = self.voters.len();
        self.interrupt(None);
        let (v, w) = (self.rng.below(n), self.rng.below(n));
        match self.rng.below(100) {
            0..=9 => {
                self.next_command += 1;
                // At times one that was proposed before.
                let old = self.rng.below(4) == 0;
                let back = if old { self.rng.below(8) as u64 } else { 0 };
                let entry = command(self.next_command.saturating_sub(back).max(1));
                // The collector sends it to every voter.
                for u in 0..n {
                    let machine = &mut self.voters[u].machine;
                    // What it dropped it knows by name.
                    if self.decided[..machine.gone()].contains(&entry) {
                        continue;
                    }
                    let _ = if machine.leads().is_some() {
                        machine.propose(entry.clone())
                    } else if self.rng.below(3) > 0 {
                        machine.take_ahead(entry.clone())
                    } else {
                        continue;
                    };
                    if self.rng.below(3) > 0 {
                        self.turn(u);
                    }
                }
            }
            10..=29 => {
                if self.rng.below(self.voters[v].slow) == 0 {
                    self.journal(v);
                }
            }
            30..=86 => {
                let again = self.rng.below(12) == 0;
                self.deliver(v, w, again);
            }
            87..=89 => {
                // A message is lost, or a link with all it holds.
                let all = self.rng.below(4) == 0;
                let link = self.links.entry((v, w)).or_default();
                let count = if all { link.len() } else { 1 };
                let lost = link.drain(..count.min(link.len())).count();
                // At times the two hear of it: of a new link, or of a message that
                // was refused.
                match self.rng.below(3) {
                    0 if all => {
                        for (here, there) in [(v, w), (w, v)] {
                            self.voters[here].machine.linked(replica(there));
                            self.turn(here);
                        }
                    }
                    0 if lost > 0 => self.voters[v].machine.unsent(replica(w)),
                    _ => {}
                }
            }
            90..=95 => {
                self.voters[v].machine.tick();
                self.turn(v);
            }
            96.. if self.calm => {}
            96 | 97 => {
                if self.rng.below(2) == 0 {
                    self.voters[v].machine.campaign(ballot(self.next_ballot, v));
                    self.next_ballot += 1;
                    self.turn(v);
                }
            }
            _ => {
                if self.rng.below(3) == 0 {
                    self.crash(v);
                }
            }
        }
    }

    /// Nothing is lost any more, and one voter campaigns: every voter gets all
    /// that was decided, and something new.
    fn settle(&mut self) -> usize {
        for v in 0..self.voters.len() {
            self.end_turn(v);
        }
        let leader = self.rng.below(self.voters.len());
        let machine = &mut self.voters[leader].machine;
        machine.campaign(ballot(self.next_ballot + 1, leader));
        self.mend(leader, command(1_000_000));
        leader
    }

    /// Under that leader messages are lost and journals are slow, and then nothing
    /// is lost any more. What a voter missed comes without another ballot.
    fn go_on(&mut self, leader: usize) {
        self.settling = false;
        self.calm = true;
        for _ in 0..400 {
            self.step();
        }
        let ballot = self.voters[leader].machine.leads();
        assert!(ballot.is_some(), "seed {}", self.seed);
        for v in 0..self.voters.len() {
            self.end_turn(v);
        }
        self.mend(leader, command(1_000_001));
        assert_eq!(self.voters[leader].machine.leads(), ballot);
    }

    fn mend(&mut self, leader: usize, entry: LogEntry) {
        let n = self.voters.len();
        self.settling = true;
        for round in 0..60 {
            self.interrupt(Some(leader));
            for v in 0..n {
                self.voters[v].machine.tick();
                self.turn(v);
            }
            for _ in 0..8 {
                for v in 0..n {
                    while !self.voters[v].batches.is_empty() {
                        self.journal(v);
                    }
                    self.interrupt(Some(leader));
                    for w in 0..n {
                        for _ in 0..self.links.get(&(v, w)).map_or(0, VecDeque::len) {
                            self.deliver(v, w, false);
                        }
                    }
                }
            }
            let machine = &mut self.voters[leader].machine;
            if machine.leads().is_some() && round > 3 {
                let _ = machine.propose(entry.clone());
                self.turn(leader);
            }
        }
        for voter in &self.voters {
            let machine = &voter.machine;
            let known = &log_of(voter)[..machine.decided()];
            assert_eq!(
                known.last(),
                Some(&entry),
                "seed {}: it does not go on",
                self.seed
            );
            assert_eq!(known, self.decided, "seed {}", self.seed);
        }
        let once: BTreeSet<_> = self.decided.iter().map(|e| e.entry().command).collect();
        assert_eq!(once.len(), self.decided.len(), "seed {}", self.seed);
    }
}

fn held(disk: &Disk) -> Restored {
    disk.restored(&decode_log(&disk[&log_key(epoch())]).unwrap())
}

/// The log that a disk has, with what its voter dropped.
fn whole(disk: &Disk) -> Vec<LogEntry> {
    let held = held(disk);
    let mut log = disk.first(held.log.gone());
    log.extend(held.entries);
    log
}

/// A voter's log, with what it dropped.
fn log_of(voter: &Voter) -> Vec<LogEntry> {
    let mut log = voter.disk.first(voter.machine.gone());
    log.extend_from_slice(voter.machine.entries());
    log
}

fn staged(disk: &Rows) -> Vec<(Ballot, ExecutionPosition)> {
    disk.keys().filter_map(|key| staged_position(key)).collect()
}

/// A voter from its disk; a new one if that was never written.
fn boot(domain: Domain, disk: &Disk, executed: usize) -> Machine {
    let Some(promise) = disk.get(&promise_key(epoch())) else {
        return Machine::new(domain, ballot(1, 0), true).unwrap();
    };
    let promised = decode_promise(promise).unwrap().promised;
    let executed = ExecutionPosition::new(start().position.get() + executed as u64).unwrap();
    let rows = disk.entries_rows();
    let rows: Vec<_> = rows
        .map(|(after, row)| (after, row.entries.len(), row.accepted))
        .collect();
    Machine::resume(domain, promised, executed, held(disk), rows, staged(disk)).unwrap()
}

#[test]
fn every_run_decides_one_log_and_goes_on() {
    let runs = std::env::var("FRAME_RUNS").map_or(1_000, |n| n.parse().unwrap());
    let (mut decided, mut crashes, mut led, mut ahead, mut parts) = (0, 0, 0, 0, 0);
    let (mut staged, mut interrupted) = (0, 0);
    let (mut dropped, mut older) = (0, 0);
    for seed in 1..=runs {
        let n = if seed % 3 == 0 { 5 } else { 3 };
        let mut sim = Sim::new(n, seed);
        for v in 0..n {
            sim.turn(v);
        }
        for _ in 0..600 {
            sim.step();
        }
        let leader = sim.settle();
        sim.go_on(leader);
        staged += sim.staged;
        interrupted += sim.interrupted;
        decided += sim.decided.len();
        crashes += sim.crashes;
        led += sim.led.len();
        ahead += sim.ahead;
        parts += sim.parts;
        dropped += sim.dropped;
        older += sim.older;
    }
    println!("{decided} decided, {crashes} crashes, {led} led, {ahead} votes ahead, {parts} parts");
    println!("{staged} batches with staged rows, {interrupted} restarts that found some");
    println!("{dropped} dropped, {older} messages of what only a store had");
    assert!(staged > runs as usize && interrupted > 0);
    assert!(dropped > runs as usize && older > 0);
}

/// A voter that executed a command it had taken ahead, and crashed before its
/// rows said that it was accepted.
#[test]
fn what_was_executed_is_accepted_after_a_restart() {
    let first = ballot(1, 0);
    let mut voter = Voter {
        machine: Machine::new(domain(1, 3), first, false).unwrap(),
        batches: VecDeque::new(),
        disk: Disk::new(),
        executed: 0,
        slow: 1,
    };
    voter.machine.take_ahead(command(1)).unwrap();
    voter.batches.extend(voter.machine.turn().batches);
    let id = Sim::finish_one(&mut voter).unwrap();
    voter.machine.durable(id);

    let through = start().after(&[command(1)]).unwrap();
    let decided = FrameMessage::Decided {
        start: start().position,
        ballot: first,
        through,
    };
    voter
        .machine
        .receive(replica(0), incarnation(), Say::Frame(decided));
    assert!(voter.machine.turn().batches.len() == 1);
    // The projection may take it: its bytes are on the disk.
    assert_eq!((voter.machine.decided(), voter.machine.journaled()), (1, 1));

    let mut again = boot(domain(1, 3), &voter.disk, 1);
    assert_eq!(again.decided(), 1);
    again.receive(replica(2), incarnation(), Say::Campaign(ballot(2, 2)));
    let turn = again.turn();
    again.durable(turn.batches[0].id);
    let [
        Send {
            say: Say::Frame(FrameMessage::Report { log: Some(log), .. }),
            ..
        },
    ] = &again.turn().sends[..]
    else {
        panic!("it reports");
    };
    assert_eq!((log.accepted, log.tail.len()), (through, 0));

    // With the promise on its disk it starts again. It has no report for that
    // ballot then, and one for the next.
    voter.batches = turn.batches.into();
    Sim::finish_one(&mut voter).unwrap();
    let mut again = boot(domain(1, 3), &voter.disk, 1);
    again.finish();
    assert_eq!(again.promised(), ballot(2, 2));
    again.receive(replica(2), incarnation(), Say::Campaign(ballot(2, 2)));
    assert_eq!(again.finish(), []);
    again.receive(replica(2), incarnation(), Say::Campaign(ballot(3, 2)));
    assert!(matches!(&again.finish()[..], [FrameMessage::Report { .. }]));
}

/// Rules 3, 5 and 7: a vote ahead, an acknowledgement and a report each wait
/// for the batch that makes them true.
#[test]
fn nothing_is_said_before_it_is_durable() {
    let first = ballot(1, 0);
    let mut voter = Machine::new(domain(1, 3), first, false).unwrap();
    let id = voter.turn().batches[0].id;
    voter.durable(id);
    voter.take_ahead(command(1)).unwrap();
    let ahead = voter.turn();
    let frame = FrameMessage::Frame {
        ballot: first,
        after: start(),
        entries: vec![command(1), command(2)],
    };
    voter.receive(replica(0), incarnation(), Say::Frame(frame));
    let accepted = voter.turn();
    voter.receive(replica(2), incarnation(), Say::Campaign(ballot(2, 2)));
    let promised = voter.turn();
    for (turn, name) in [
        (ahead, "Ahead"),
        (accepted, "Accepted"),
        (promised, "Report"),
    ] {
        assert_eq!(turn.sends, [], "{name}");
        voter.durable(turn.batches[0].id);
        let sends = voter.turn().sends;
        assert_eq!(sends.len(), 1, "{name}");
        assert!(format!("{:?}", sends[0].say).starts_with(&format!("Frame({name}")));
    }
}

/// Rule 7: a voter reports once for a promise, as rule 8's proof has it. A
/// candidate that asks again gets the same report, whatever the voter learned
/// since, and none from a voter that restarted.
#[test]
fn a_report_is_the_one_of_the_promise() {
    let (first, next) = (ballot(1, 0), ballot(2, 2));
    let mut voter = started(1);
    voter.take_ahead(command(1)).unwrap();
    voter.finish();
    voter.receive(replica(2), incarnation(), Say::Campaign(next));
    let report = voter.finish();
    assert!(matches!(&report[..], [FrameMessage::Report { .. }]));
    let frame = FrameMessage::Decided {
        start: start().position,
        ballot: first,
        through: place(&[1]),
    };
    voter.hear(0, frame);
    voter.finish();
    assert_eq!(voter.decided(), 1);
    voter.receive(replica(2), incarnation(), Say::Campaign(next));
    assert_eq!(voter.finish(), report);
}

/// A voter whose first batch is durable.
fn started(voter: usize) -> Machine {
    let mut machine = Machine::new(domain(voter, 3), ballot(1, 0), false).unwrap();
    machine.finish();
    machine
}

trait Finish {
    /// Ends the turn, has its batch made durable, and gives all that is said.
    fn finish(&mut self) -> Vec<FrameMessage>;
    fn hear(&mut self, from: usize, message: FrameMessage);
}

impl Finish for Machine {
    fn finish(&mut self) -> Vec<FrameMessage> {
        let mut said = Vec::new();
        loop {
            let turn = self.turn();
            said.extend(turn.sends.into_iter().map(|s| s.say));
            let Some(last) = turn.batches.last() else {
                break;
            };
            self.durable(last.id);
        }
        let frames = said.into_iter().filter_map(|say| match say {
            Say::Frame(message) => Some(message),
            Say::Campaign(_) | Say::ByCommand(_) => None,
        });
        frames.collect()
    }

    fn hear(&mut self, from: usize, message: FrameMessage) {
        self.receive(replica(from), incarnation(), Say::Frame(message));
    }
}

fn place(commands: &[u64]) -> Place {
    let entries: Vec<LogEntry> = commands.iter().map(|c| command(*c)).collect();
    start().after(&entries).unwrap()
}

fn frame(ballot: Ballot, commands: &[u64]) -> FrameMessage {
    FrameMessage::Frame {
        ballot,
        after: start(),
        entries: commands.iter().map(|c| command(*c)).collect(),
    }
}

fn sync(ballot: Ballot, source: Ballot, commands: &[u64]) -> FrameMessage {
    FrameMessage::Sync {
        ballot,
        source,
        start: start(),
        through: place(commands),
        counted: BTreeMap::new(),
    }
}

/// Review's cases on #495: what a turn takes and gives up again is not voted for,
/// nor acknowledged as something else.
#[test]
fn a_turn_says_nothing_of_what_it_gave_up() {
    let first = ballot(1, 0);
    let mut voter = started(1);
    voter.take_ahead(command(1)).unwrap();
    voter.hear(0, frame(first, &[2]));
    let through = place(&[2]);
    let accepted = FrameMessage::Accepted {
        ballot: first,
        replica: replica(1),
        through,
    };
    assert_eq!(voter.finish(), [accepted]);

    // A frame, and then a decision that denies it.
    let mut voter = started(1);
    voter.hear(0, frame(first, &[1, 2]));
    let next = ballot(2, 2);
    voter.hear(
        2,
        FrameMessage::Decided {
            start: start().position,
            ballot: next,
            through: place(&[8, 9]),
        },
    );
    voter.hear(
        2,
        FrameMessage::Part {
            log: place(&[8, 9]),
            after: start(),
            decided: false,
            entries: vec![command(8), command(9)],
        },
    );
    assert_eq!(voter.decided(), 2);
    let said = voter.finish();
    let accepts = said
        .iter()
        .any(|m| matches!(m, FrameMessage::Accepted { .. }));
    assert!(!accepts, "{said:?}");
}

/// Rule 10: a Sync that comes again is acknowledged at its own end, though the
/// voter knows more. And who installs a Sync of a ballot that it had not heard of
/// sends no report.
#[test]
fn a_sync_is_acknowledged_at_its_end() {
    let (first, next) = (ballot(1, 0), ballot(2, 2));
    let mut voter = started(1);
    voter.hear(0, frame(first, &[1, 2]));
    voter.hear(
        0,
        FrameMessage::Decided {
            start: start().position,
            ballot: first,
            through: place(&[1, 2]),
        },
    );
    voter.finish();
    let accepted = FrameMessage::Accepted {
        ballot: next,
        replica: replica(1),
        through: place(&[1]),
    };
    for _ in 0..2 {
        voter.hear(2, sync(next, first, &[1]));
        assert_eq!(voter.finish(), std::slice::from_ref(&accepted));
    }
    assert_eq!((voter.label(), voter.decided()), (next, 2));
}

/// Only a ballot's leader says what it decided, and only in this epoch.
#[test]
fn a_decision_comes_from_its_leader() {
    let first = ballot(1, 0);
    let mut voter = started(1);
    voter.hear(0, frame(first, &[1]));
    voter.hear(
        0,
        FrameMessage::Decided {
            start: start().position,
            ballot: first,
            through: place(&[1]),
        },
    );
    let through = place(&[5]);
    voter.hear(
        2,
        FrameMessage::Decided {
            start: start().position,
            ballot: first,
            through,
        },
    );
    let mut elsewhere = first;
    elsewhere.epoch = ConfigurationEpoch::new(2).unwrap();
    voter.hear(
        0,
        FrameMessage::Decided {
            start: start().position,
            ballot: elsewhere,
            through,
        },
    );
    assert_eq!((voter.fault(), voter.decided()), (None, 1));
}

/// A restarted voter writes that it accepted what it executed, before rows that
/// count on it: a second restart finds a tail no longer than there may be.
#[test]
fn a_restart_writes_what_it_accepted() {
    let mut voter = Voter {
        machine: started(1),
        batches: VecDeque::new(),
        disk: Disk::new(),
        executed: 0,
        slow: 1,
    };
    voter.machine = Machine::new(domain(1, 3), ballot(1, 0), false).unwrap();
    let write = |voter: &mut Voter| {
        voter.batches.extend(voter.machine.turn().batches);
        while let Some(id) = Sim::finish_one(voter) {
            voter.machine.durable(id);
        }
    };
    let most = MAX_TAIL as u64;
    for c in 1..=most {
        voter.machine.take_ahead(command(c)).unwrap();
    }
    write(&mut voter);
    // It executed one of them, and crashed before a row said so.
    voter.machine = boot(domain(1, 3), &voter.disk, 1);
    voter.machine.take_ahead(command(most + 1)).unwrap();
    write(&mut voter);
    let again = boot(domain(1, 3), &voter.disk, 1);
    assert_eq!(again.entries().len(), MAX_TAIL + 1);
}

/// Rule 2: a domain's first leader says nothing before a row of its own is
/// durable, and no leader's own vote counts before its journal has the frame.
#[test]
fn a_leader_waits_for_its_journal() {
    let first = ballot(1, 0);
    let mut leader = Machine::new(domain(0, 3), first, true).unwrap();
    assert_eq!(leader.leads(), None);
    let turn = leader.turn();
    assert_eq!((turn.sends, leader.leads()), (vec![], None));
    leader.durable(turn.batches[0].id);
    leader.finish();
    assert_eq!(leader.leads(), Some(first));

    leader.propose(command(1)).unwrap();
    let turn = leader.turn();
    assert_eq!(turn.sends.len(), 2, "its frames do not wait");
    let accepted = |voter: usize| FrameMessage::Accepted {
        ballot: first,
        replica: replica(voter),
        through: place(&[1]),
    };
    leader.hear(1, accepted(1));
    leader.turn();
    assert_eq!(leader.decided(), 0, "one durable copy");
    // The two others are a majority without it.
    let mut without = leader.clone();
    without.hear(2, accepted(2));
    assert_eq!((without.decided(), without.journaled()), (1, 0));
    leader.durable(turn.batches[0].id);
    assert_eq!((leader.decided(), leader.journaled()), (1, 1));
}

/// Rule 9: a candidate asks once its own promise is durable, and says its Sync
/// once that is.
#[test]
fn a_candidate_binds_before_it_speaks() {
    let next = ballot(2, 1);
    let mut candidate = started(1);
    candidate.campaign(next);
    let promise = candidate.turn();
    assert_eq!(promise.sends, []);
    candidate.durable(promise.batches[0].id);
    let asks = candidate.turn().sends;
    assert_eq!(asks.len(), 2);
    assert!(asks.iter().all(|s| s.say == Say::Campaign(next)));

    let mut other = started(2);
    other.receive(replica(1), incarnation(), Say::Campaign(next));
    for report in other.finish() {
        candidate.hear(2, report);
    }
    let bound = candidate.turn();
    assert_eq!((bound.sends, candidate.leads()), (vec![], None));
    candidate.durable(bound.batches[0].id);
    let said = candidate.finish();
    let syncs = said
        .iter()
        .filter(|m| matches!(m, FrameMessage::Sync { .. }));
    assert_eq!((syncs.count(), candidate.leads()), (2, Some(next)));
}

/// Rule 9 (review on #495): who holds the selection is lost before it gave the
/// bytes. The candidate selects again from the majority that is left, and binds
/// once, whatever comes late.
#[test]
fn a_candidate_selects_again_when_the_holder_is_lost() {
    let (first, next) = (ballot(1, 0), ballot(2, 1));
    let mut lost = Machine::new(domain(0, 3), first, true).unwrap();
    lost.finish();
    lost.propose(command(1)).unwrap();
    lost.finish();
    let mut other = started(2);
    let mut candidate = started(1);
    candidate.campaign(next);
    candidate.finish();
    let mut report = |voter: &mut Machine, from: usize| {
        voter.receive(replica(1), incarnation(), Say::Campaign(next));
        for message in voter.finish() {
            candidate.hear(from, message);
        }
        candidate.finish()
    };
    let asks = report(&mut lost, 0);
    let [ask @ FrameMessage::PartRequest { .. }] = &asks[..] else {
        panic!("it asks for the bytes: {asks:?}");
    };
    assert_eq!(report(&mut other, 2), []);
    lost.hear(1, ask.clone());
    let [late] = &lost.finish()[..] else {
        panic!("it has them");
    };

    // One tick asks again. The next gives the holder up.
    candidate.tick();
    assert!(candidate.finish().contains(ask));
    assert_eq!(candidate.leads(), None);
    candidate.tick();
    let said = candidate.finish();
    assert_eq!(candidate.leads(), Some(next));
    let Some(FrameMessage::Sync {
        through, counted, ..
    }) = said.iter().find(|m| matches!(m, FrameMessage::Sync { .. }))
    else {
        panic!("it says its Sync: {said:?}");
    };
    assert_eq!(*through, start());
    let counted: Vec<_> = counted.keys().copied().collect();
    assert_eq!(counted, [replica(1), replica(2)]);
    candidate.hear(0, late.clone());
    assert_eq!(candidate.finish(), []);
    assert_eq!(candidate.entries(), []);
}

/// A row that would end past the last position there is stops the voter before
/// anything of the turn leaves (review on #495).
#[test]
fn a_log_ends_at_the_last_position() {
    let ending = |voter: usize, room: u64| {
        let mut domain = domain(voter, 3);
        let last = ExecutionPosition::MAX.get();
        domain.start.position = ExecutionPosition::new(last - room).unwrap();
        let mut machine = Machine::new(domain, ballot(1, 0), voter == 0).unwrap();
        machine.finish();
        machine
    };
    for room in [2, 1] {
        let mut leader = ending(0, room);
        leader.propose(command(1)).unwrap();
        leader.propose(command(2)).unwrap();
        let mut follower = ending(1, room);
        follower.take_ahead(command(1)).unwrap();
        follower.take_ahead(command(2)).unwrap();
        for mut machine in [leader, follower] {
            let turn = machine.turn();
            assert_eq!(!turn.batches.is_empty(), room == 2);
            if room == 1 {
                assert_eq!(turn.sends, []);
                assert_eq!(
                    machine.fault(),
                    Some(&coord_consensus::frames::machine::Fault::Full)
                );
            }
        }
    }
}

/// Rule 5 (review on #495): a turn that takes a command ahead, loses its tail to
/// a frame and takes another votes for that one.
#[test]
fn a_vote_survives_a_cut_before_it() {
    let first = ballot(1, 0);
    let mut voter = started(1);
    voter.take_ahead(command(1)).unwrap();
    voter.take_ahead(command(2)).unwrap();
    voter.finish();
    voter.take_ahead(command(3)).unwrap();
    voter.hear(0, frame(first, &[4]));
    voter.take_ahead(command(5)).unwrap();
    let accepted = FrameMessage::Accepted {
        ballot: first,
        replica: replica(1),
        through: place(&[4]),
    };
    let ahead = FrameMessage::Ahead {
        ballot: first,
        replica: replica(1),
        first: ExecutionPosition::new(start().position.get() + 2).unwrap(),
        digests: vec![place(&[4, 5]).digest],
    };
    let said = voter.finish();
    assert!(
        said.contains(&accepted) && said.contains(&ahead),
        "{said:?}"
    );
    assert_eq!(said.len(), 2);
}

/// Rule 12: a voter confirms a read at the ballot that it promised last, and says
/// nothing of a promise that is not durable.
#[test]
fn a_read_is_confirmed_once_the_promise_is_durable() {
    let first = ballot(1, 0);
    let mut voter = Machine::new(domain(1, 3), first, false).unwrap();
    let batch = voter.turn().batches[0].id;
    assert!(!voter.confirms(&first));
    voter.durable(batch);
    assert!(voter.confirms(&first));

    let next = ballot(2, 2);
    voter.receive(replica(2), incarnation(), Say::Campaign(next));
    assert!(!voter.confirms(&first) && !voter.confirms(&next));
    let batch = voter.turn().batches[0].id;
    assert!(!voter.confirms(&next));
    voter.durable(batch);
    assert!(voter.confirms(&next) && !voter.confirms(&first));
}

/// Three voters whose links keep every message for `DELAY` steps, and whose
/// batches are durable at once. No voter ticks: a new link is all that they hear of.
struct Pipes {
    voters: Vec<Machine>,
    links: BTreeMap<(usize, usize), VecDeque<(u64, Say)>>,
    now: u64,
    next: u64,
    /// Nothing reaches this voter or comes from it.
    cut: Option<usize>,
    /// Commands sent to voter 2, in frames and in parts.
    sent: usize,
    /// Every message is a turn of its own.
    apart: bool,
    /// So many frames to voter 2 still come twice, twenty steps apart.
    twice: usize,
}

const DELAY: u64 = 5;

impl Pipes {
    fn new() -> Self {
        let machine = |v| Machine::new(domain(v, 3), ballot(1, 0), true).unwrap();
        Pipes {
            voters: (0..3).map(machine).collect(),
            links: BTreeMap::new(),
            now: 0,
            next: 1,
            cut: None,
            sent: 0,
            apart: false,
            twice: 0,
        }
    }

    /// One step under a load of so many commands of `bytes`.
    fn step(&mut self, load: usize, bytes: usize) {
        self.now += 1;
        if let Some(leader) = self.voters.iter().rposition(|v| v.leads().is_some()) {
            for _ in 0..load {
                let mut entry = command(self.next);
                if let LogEntry::Command(payload) = &mut entry {
                    payload.logical = [self.next.to_be_bytes().to_vec(), vec![0; bytes]].concat();
                }
                if self.voters[leader].propose(entry).is_ok() {
                    self.next += 1;
                }
            }
        }
        for v in 0..3 {
            let mut held = Vec::new();
            for w in 0..3 {
                let link = self.links.entry((w, v)).or_default();
                while link.front().is_some_and(|(at, _)| *at <= self.now) {
                    let (_, say) = link.pop_front().unwrap();
                    held.push((w, say));
                }
            }
            for (w, say) in held {
                self.voters[v].receive(replica(w), incarnation(), say);
                if self.apart {
                    self.turns(v);
                }
            }
            self.turns(v);
        }
    }

    fn turns(&mut self, v: usize) {
        loop {
            let turn = self.voters[v].turn();
            assert_eq!(self.voters[v].fault(), None);
            for Send { to, say } in turn.sends {
                let to = voter_of(to);
                if self.cut.is_some_and(|c| c == v || c == to) {
                    continue;
                }
                let mut copies = 1;
                if to == 2
                    && self.twice > 0
                    && self.now.is_multiple_of(20)
                    && matches!(say, Say::Frame(FrameMessage::Frame { .. }))
                {
                    self.twice -= 1;
                    copies = 2;
                }
                if let (
                    2,
                    Say::Frame(
                        FrameMessage::Frame { entries, .. } | FrameMessage::Part { entries, .. },
                    ),
                ) = (to, &say)
                {
                    self.sent += entries.len();
                }
                let link = self.links.entry((v, to)).or_default();
                for _ in 0..copies {
                    link.push_back((self.now + DELAY, say.clone()));
                }
            }
            let Some(last) = turn.batches.last() else {
                break;
            };
            self.voters[v].durable(last.id);
        }
    }

    fn behind(&self) -> usize {
        self.voters[0].decided() - self.voters[2].decided()
    }

    /// Voter 2 is linked again.
    fn mend(&mut self) {
        self.cut = None;
        for (v, to) in [(0, 2), (2, 0), (1, 2), (2, 1)] {
            self.voters[v].linked(replica(to));
        }
    }
}

/// Review's case on #495: a voter that missed frames catches up while the load
/// goes on, and does not cost the leader the log many times over.
#[test]
fn a_voter_catches_up_under_load() {
    for (load, away) in [(120, 200), (20, 1_000), (1, 5)] {
        let mut domain = Pipes::new();
        for _ in 0..100 {
            domain.step(load, 0);
        }
        let near = domain.behind();
        domain.cut = Some(2);
        for _ in 0..away {
            domain.step(load, 0);
        }
        domain.mend();
        let missed = domain.behind();
        assert!(missed > near || away < 20, "{missed} missed");
        domain.sent = 0;
        let from = domain.voters[0].entries().len();
        let steps = 40 + missed / 100;
        for _ in 0..steps {
            domain.step(load, 0);
        }
        let new = domain.voters[0].entries().len() - from;
        assert!(new > load * steps / 2, "the load goes on: {new}");
        assert!(domain.behind() <= near + load, "{} behind", domain.behind());
        // What it missed goes once, and what comes meanwhile at most twice.
        let most = missed + 2 * new + 3 * load * 2 * DELAY as usize;
        println!(
            "{load} a step: {missed} missed, {new} new, {} sent, {} behind",
            domain.sent,
            domain.behind()
        );
        assert!(domain.sent <= most, "{} sent, at most {most}", domain.sent);
        // Then it is on frames again.
        domain.sent = 0;
        for _ in 0..100 {
            domain.step(load, 0);
        }
        assert!(domain.sent <= 100 * load + load, "{} sent", domain.sent);
    }
}

/// Reviews' cases on #495 and #496: many large commands in one turn, and a voter
/// that lacks more of a Sync, or of what is decided, than a batch takes. No
/// batch is larger than a record, and a crash after any of them leaves a voter.
#[test]
fn what_is_too_large_for_a_batch_takes_several() {
    let large = |c: u64, bytes: usize| {
        let mut entry = command(c);
        if let LogEntry::Command(payload) = &mut entry {
            payload.logical = [c.to_be_bytes().to_vec(), vec![0; bytes]].concat();
        }
        entry
    };
    let bytes = |batch: &Batch| -> usize {
        let takes = |u: &StoreUpdate| 16 + u.key.len() + u.value.as_ref().map_or(0, Vec::len);
        batch.updates.iter().map(takes).sum()
    };
    let most = Limits::default().batch;
    let mib = 1024 * 1024;

    let mut leader = Machine::new(domain(0, 3), ballot(1, 0), true).unwrap();
    leader.finish();
    for c in 1..=8 {
        leader.propose(large(c, mib)).unwrap();
    }
    let turn = leader.turn();
    assert!(turn.batches.len() > 1 && turn.batches.iter().all(|b| bytes(b) <= most));
    // It executes no more than it gave out, and what each brings is what it has.
    assert_eq!((leader.given(), leader.journaled()), (8, 0));
    let mut had = 0;
    for batch in &turn.batches {
        leader.durable(batch.id);
        assert!(leader.journaled() > had);
        had = leader.journaled();
    }
    assert_eq!(had, 8);

    let (first, next) = (ballot(1, 0), ballot(2, 2));
    for (count, size) in [(8, mib), (100, 64 * 1024), (3, 2 * mib), (9_500, 500)] {
        let entries: Vec<LogEntry> = (1..=count).map(|c| large(c, size)).collect();
        let through = start().after(&entries).unwrap();
        for decided in [false, true] {
            let mut voter = Voter {
                machine: Machine::new(domain(1, 3), first, false).unwrap(),
                batches: VecDeque::new(),
                disk: Disk::new(),
                executed: 0,
                slow: 1,
            };
            // It has another command where the Sync begins.
            voter.machine.take_ahead(command(9_999)).unwrap();
            let give = |voter: &mut Voter| {
                let turn = voter.machine.turn();
                assert!(turn.batches.iter().all(|b| bytes(b) <= most));
                voter.batches.extend(turn.batches);
                turn.sends
            };
            give(&mut voter);
            while let Some(id) = Sim::finish_one(&mut voter) {
                voter.machine.durable(id);
            }
            voter.machine.hear(
                2,
                if decided {
                    FrameMessage::Decided {
                        start: start().position,
                        ballot: next,
                        through,
                    }
                } else {
                    FrameMessage::Sync {
                        ballot: next,
                        source: first,
                        start: start(),
                        through,
                        counted: BTreeMap::new(),
                    }
                },
            );
            let mut parts = 0;
            loop {
                let ask = give(&mut voter).into_iter().find_map(|s| match s.say {
                    Say::Frame(FrameMessage::PartRequest { after, .. }) => Some(after),
                    _ => None,
                });
                let Some(after) = ask else { break };
                let from = usize::try_from(after.get() - start().position.get()).unwrap();
                let mut to = from;
                let mut held = 0;
                while to < entries.len() && (to == from || held + size + 512 <= mib) {
                    held += size + 512;
                    to += 1;
                }
                voter.machine.hear(
                    2,
                    FrameMessage::Part {
                        log: through,
                        after: start().after(&entries[..from]).unwrap(),
                        decided: false,
                        entries: entries[from..to].to_vec(),
                    },
                );
                parts += 1;
            }
            assert!(parts > 1 && voter.batches.len() > 1);
            // A crash after each batch.
            let mut seen = BTreeSet::new();
            loop {
                let again = boot(domain(1, 3), &voter.disk, 0);
                let promise = decode_promise(&voter.disk[&promise_key(epoch())]).unwrap();
                assert_eq!(promise.synced, again.label());
                seen.insert(again.label().number);
                let mut again = Voter {
                    machine: again,
                    batches: VecDeque::new(),
                    disk: voter.disk.clone(),
                    executed: 0,
                    slow: 1,
                };
                let had = again.machine.entries().to_vec();
                give(&mut again);
                while let Some(id) = Sim::finish_one(&mut again) {
                    again.machine.durable(id);
                }
                assert_eq!(again.machine.entries(), had);
                assert_eq!(held(&again.disk).entries, had);
                assert_eq!(again.machine.journaled(), had.len());
                assert_eq!(staged(&again.disk), [], "none is left behind");
                if !decided && again.machine.label() == next {
                    assert_eq!(had, entries, "a Sync is installed whole");
                }
                let Some(id) = Sim::finish_one(&mut voter) else {
                    break;
                };
                voter.machine.durable(id);
            }
            assert_eq!(voter.machine.entries(), entries);
            assert_eq!(voter.machine.journaled(), entries.len());
            let labels = if decided { vec![1] } else { vec![1, 2] };
            assert_eq!(seen.into_iter().collect::<Vec<_>>(), labels);
        }
    }
}

/// The stores that a Sync counted are known as soon as it is installed or bound,
/// and once.
#[test]
fn a_sync_gives_the_stores_it_counted() {
    let (first, next) = (ballot(1, 0), ballot(2, 2));
    let mut voter = started(1);
    let store = |v: u8| CountedStore {
        incarnation: incarnation(),
        store: StoreInstanceId([v; 16]),
    };
    let counted = BTreeMap::from([(replica(0), store(5)), (replica(2), store(6))]);
    let mut said = sync(next, first, &[1]);
    if let FrameMessage::Sync { counted: c, .. } = &mut said {
        *c = counted.clone();
    }
    voter.hear(2, said);
    assert!(voter.take_counted().is_empty(), "it lacks the log");
    voter.hear(
        2,
        FrameMessage::Part {
            log: place(&[1]),
            after: start(),
            decided: false,
            entries: vec![command(1)],
        },
    );
    assert_eq!(voter.take_counted(), counted);
    assert!(voter.take_counted().is_empty());

    let mut candidate = started(2);
    candidate.campaign(next);
    candidate.finish();
    let mut other = started(1);
    other.receive(replica(2), incarnation(), Say::Campaign(next));
    for report in other.finish() {
        candidate.hear(1, report);
    }
    let both = BTreeMap::from([(replica(1), store(9)), (replica(2), store(9))]);
    assert_eq!(candidate.take_counted(), both);
}

/// Rule 9: a holder whose part denies the selection is passed over at once.
#[test]
fn a_part_that_denies_the_selection_passes_its_holder_over() {
    let (first, next) = (ballot(1, 0), ballot(2, 1));
    let mut candidate = started(1);
    candidate.campaign(next);
    candidate.finish();
    let report = |from: usize, commands: &[u64]| FrameMessage::Report {
        ballot: next,
        replica: replica(from),
        store: StoreInstanceId([9; 16]),
        label: first,
        executed: start().position,
        heard: start().position,
        log: Some(LogReport {
            start: start(),
            accepted: place(commands),
            tail: Vec::new(),
        }),
    };
    candidate.hear(0, report(0, &[1]));
    candidate.finish();
    candidate.hear(2, report(2, &[]));
    assert!(candidate.campaigning());
    candidate.hear(
        0,
        FrameMessage::Part {
            log: place(&[1]),
            after: start(),
            decided: false,
            entries: vec![command(2)],
        },
    );
    candidate.finish();
    assert_eq!(candidate.leads(), Some(next));
    assert!(!candidate.campaigning());
    assert_eq!(candidate.entries(), []);
}

/// A leader that learns what others decided without it leads no more.
#[test]
fn a_leader_that_others_went_on_without_stops_leading() {
    let first = ballot(1, 0);
    let mut leader = Machine::new(domain(0, 3), first, true).unwrap();
    leader.finish();
    leader.propose(command(1)).unwrap();
    leader.finish();
    let log = place(&[8, 9]);
    leader.hear(
        2,
        FrameMessage::Decided {
            start: start().position,
            ballot: ballot(2, 2),
            through: log,
        },
    );
    leader.hear(
        2,
        FrameMessage::Part {
            log,
            after: start(),
            decided: false,
            entries: vec![command(8), command(9)],
        },
    );
    assert_eq!((leader.leads(), leader.decided()), (None, 2));
}

/// A voter that fetches a decided log asks whoever said last that it goes so
/// far, and goes on to a longer one afterwards.
#[test]
fn a_fetch_moves_to_who_is_up_and_goes_on() {
    let decided = |leader: usize, commands: &[u64]| FrameMessage::Decided {
        start: start().position,
        ballot: ballot(5 + leader as u64, leader),
        through: place(commands),
    };
    let asks = |voter: &mut Machine| -> Vec<(usize, Place)> {
        let turn = voter.turn();
        let sends = turn.sends.into_iter();
        let ask = sends.filter_map(|s| match s.say {
            Say::Frame(FrameMessage::PartRequest { log, .. }) => Some((voter_of(s.to), log)),
            _ => None,
        });
        ask.collect()
    };
    let part = |commands: &[u64], from: usize| FrameMessage::Part {
        log: place(commands),
        after: place(&commands[..from]),
        decided: false,
        entries: commands[from..].iter().map(|c| command(*c)).collect(),
    };
    let mut voter = started(1);
    voter.hear(0, decided(0, &[1, 2]));
    assert_eq!(asks(&mut voter), [(0, place(&[1, 2]))]);
    // A longer one does not start it over, and the same voter is asked once.
    voter.hear(0, decided(0, &[1, 2, 3]));
    assert_eq!(asks(&mut voter), []);
    // Another voter has what is before its own end too.
    voter.hear(2, decided(2, &[1, 2, 3, 4]));
    assert_eq!(asks(&mut voter), [(2, place(&[1, 2]))]);
    voter.hear(0, part(&[1, 2], 0));
    assert_eq!(voter.decided(), 0, "it asked another");
    voter.hear(2, part(&[1, 2], 0));
    assert_eq!(voter.decided(), 2);
    assert_eq!(asks(&mut voter), [(2, place(&[1, 2, 3, 4]))]);
    // Who says nothing between two ticks is given up.
    voter.tick();
    assert_eq!(asks(&mut voter).len(), 1);
    voter.tick();
    assert_eq!(asks(&mut voter), []);
    voter.hear(0, decided(0, &[1, 2, 3]));
    assert_eq!(asks(&mut voter), [(0, place(&[1, 2, 3]))]);
}

/// A voter that lacks much of a log learns it as it comes, as far as it is decided, and
/// holds no more than the last part and what isn't decided. It takes no part before the
/// next one says the same digest.
#[test]
fn what_is_decided_is_learned_part_by_part() {
    let (first, next) = (ballot(1, 0), ballot(2, 2));
    let log: Vec<u64> = (1..=8).collect();
    let part = |i: usize, decided: bool| FrameMessage::Part {
        log: place(&log),
        after: place(&log[..i]),
        decided,
        entries: vec![command(log[i])],
    };
    let sync = FrameMessage::Sync {
        ballot: next,
        source: first,
        start: start(),
        through: place(&log),
        counted: BTreeMap::new(),
    };
    let asked = |voter: &mut Machine| -> Vec<u64> {
        let said = voter.finish().into_iter();
        let after = said.filter_map(|m| match m {
            FrameMessage::PartRequest { after, .. } => Some(after.get() - start().position.get()),
            _ => None,
        });
        after.collect()
    };
    let mut domain = domain(1, 3);
    domain.limits.keep = 1;
    let mut voter = Machine::new(domain.clone(), first, false).unwrap();
    voter.finish();
    voter.receive(replica(2), incarnation(), Say::Campaign(next));
    voter.hear(2, sync.clone());
    assert_eq!(asked(&mut voter), [0]);
    for i in 0..5 {
        voter.hear(2, part(i, true));
        // The last one is not confirmed yet.
        assert_eq!((voter.decided(), voter.end()), (i, i));
        assert_eq!(asked(&mut voter), [i as u64 + 1]);
        // What it executed leaves memory, though it has reported and is not there yet.
        voter.drop_executed(i);
        assert!(voter.entries().len() <= 2);
        voter.finish();
    }
    assert!(voter.gone() >= 2);
    // It is still in the ballot before. A restart goes on from what it learned.
    assert_eq!(voter.label(), first);
    let mut again = voter.clone();
    // Another log's part after it: the fifth command may be of that log.
    let other = place(&[1, 2, 3, 4, 9]);
    let wrong = FrameMessage::Part {
        log: place(&log),
        after: other,
        decided: true,
        entries: vec![command(6)],
    };
    again.hear(2, wrong);
    assert_eq!((again.decided(), again.end()), (4, 4));
    assert!(again.held_sync().is_none());
    again.hear(2, sync);
    assert_eq!(asked(&mut again), [4]);
    // The rest is the leader's tail: it comes with the Sync.
    for i in 5..8 {
        assert_eq!(voter.label(), first);
        voter.hear(2, part(i, false));
        assert_eq!(voter.decided(), 5);
    }
    assert_eq!((voter.label(), voter.end()), (next, 8));
    // A voter that is on its way writes nothing before the step.
    let promised = ballot(2, 2);
    let mut crosses = Machine::cross(domain, first, promised, vec![], [], []).unwrap();
    let to = FrameMessage::Sync {
        ballot: promised,
        source: first,
        start: start(),
        through: place(&log),
        counted: BTreeMap::new(),
    };
    crosses.hear(2, to);
    for i in 0..8 {
        assert!(crosses.is_crossing() && crosses.decided() == 0);
        crosses.hear(2, part(i, true));
    }
    assert!(!crosses.is_crossing());
    assert_eq!(crosses.end(), 8);
}

/// A voter whose log isn't in use yet says of no part that it is decided. Whoever takes
/// it for that has the log in use, and may then drop what it still has to leave.
#[test]
fn a_part_is_decided_only_in_a_log_in_use() {
    let (first, next) = (ballot(1, 0), ballot(2, 2));
    let log = [1, 2, 3];
    let mut voter = Machine::cross(domain(1, 3), first, next, vec![], [], []).unwrap();
    voter.hear(
        2,
        FrameMessage::Sync {
            ballot: next,
            source: first,
            start: start(),
            through: place(&log),
            counted: BTreeMap::new(),
        },
    );
    voter.hear(
        2,
        FrameMessage::Part {
            log: place(&log),
            after: start(),
            decided: false,
            entries: log.map(command).to_vec(),
        },
    );
    assert!(!voter.is_crossing());
    voter.finish();
    let part_of = |voter: &mut Machine| {
        let ask = FrameMessage::PartRequest {
            after: start().position,
            log: place(&log[..2]),
        };
        voter.hear(0, ask);
        let said = voter.finish().into_iter();
        let mut parts = said.filter_map(|m| match m {
            FrameMessage::Part {
                decided, entries, ..
            } => Some((decided, entries.len())),
            _ => None,
        });
        parts.next().expect("it has the part")
    };
    let decided = |log: &[u64]| FrameMessage::Decided {
        start: start().position,
        ballot: next,
        through: place(log),
    };
    voter.hear(2, decided(&log[..2]));
    assert_eq!(voter.decided(), 2);
    assert_eq!(part_of(&mut voter), (false, 2));
    // Votes of the ballot decided what comes after its Sync.
    let frame = FrameMessage::Frame {
        ballot: next,
        after: place(&log),
        entries: vec![command(4)],
    };
    voter.hear(2, frame);
    voter.hear(2, decided(&[1, 2, 3, 4]));
    assert_eq!(voter.decided(), 4);
    assert_eq!(part_of(&mut voter), (true, 2));
}

/// A leader goes no further ahead of its own journal, nor of what is decided,
/// than the bound.
#[test]
fn a_leader_stays_near_its_journal() {
    let first = ballot(1, 0);
    let limits = Limits {
        open: 5,
        ..Limits::default()
    };
    let mut leader = Machine::new(
        Domain {
            limits,
            ..domain(0, 3)
        },
        first,
        true,
    )
    .unwrap();
    leader.finish();
    for c in 1..=5 {
        leader.propose(command(c)).unwrap();
    }
    assert!(!leader.has_room());
    assert!(leader.propose(command(6)).is_err());
    let turn = leader.turn();
    for v in [1, 2] {
        leader.hear(
            v,
            FrameMessage::Accepted {
                ballot: first,
                replica: replica(v),
                through: place(&[1, 2, 3, 4, 5]),
            },
        );
    }
    // Decided by the others, and its own journal has none of it.
    assert_eq!((leader.decided(), leader.has_room()), (5, false));
    leader.durable(turn.batches[0].id);
    leader.propose(command(6)).unwrap();
}

/// The same when the load has stopped: the whole log comes without a timer.
#[test]
fn a_voter_catches_up_after_the_load() {
    let mut domain = Pipes::new();
    domain.cut = Some(2);
    for _ in 0..200 {
        domain.step(120, 0);
    }
    let missed = domain.behind();
    assert!(missed > 20_000);
    domain.mend();
    for _ in 0..40 + missed / 100 {
        domain.step(0, 0);
    }
    assert_eq!(domain.voters[2].entries(), domain.voters[0].entries());
    // That it is decided comes with the leader's next word.
    domain.voters[0].tick();
    for _ in 0..2 * DELAY {
        domain.step(0, 0);
    }
    assert_eq!(domain.behind(), 0);
}

/// A frame or a decision that came before its turn says nothing of what is before it,
/// which is still on its way. So the voter doesn't ask for that.
#[test]
fn a_follower_waits_for_what_is_on_its_way() {
    let first = ballot(1, 0);
    let early = [
        FrameMessage::Frame {
            ballot: first,
            after: place(&[1, 2]),
            entries: vec![command(3)],
        },
        FrameMessage::Decided {
            start: start().position,
            ballot: first,
            through: place(&[1, 2]),
        },
    ];
    for early in early {
        let mut voter = started(1);
        voter.hear(0, frame(first, &[1]));
        voter.finish();
        voter.hear(0, early);
        assert_eq!(voter.finish(), []);
        // On a new link it says where it is, as what was on its way is lost.
        voter.linked(replica(2));
        assert_eq!(voter.finish(), []);
        voter.linked(replica(0));
        let here = FrameMessage::Accepted {
            ballot: first,
            replica: replica(1),
            through: place(&[1]),
        };
        assert_eq!(voter.finish(), [here]);
    }
}

/// The commands of the frames that a turn of the leader has for a voter.
fn frames_to(voter: usize, leader: &mut Machine) -> Vec<usize> {
    let turn = leader.turn();
    for batch in &turn.batches {
        leader.durable(batch.id);
    }
    let sends = turn.sends.iter().filter(|s| s.to == replica(voter));
    let count = |send: &Send| match &send.say {
        Say::Frame(FrameMessage::Frame { entries, .. }) => Some(entries.len()),
        _ => None,
    };
    sends.filter_map(count).collect()
}

/// A leader whose log is all on its way to voter 1, a frame for each of so many
/// commands.
fn leader_of(commands: u64) -> Machine {
    let mut leader = Machine::new(domain(0, 3), ballot(1, 0), true).unwrap();
    leader.finish();
    for c in 1..=commands {
        leader.propose(command(c)).unwrap();
        assert_eq!(frames_to(1, &mut leader), [1]);
    }
    leader
}

/// What voter 1 has of that log.
fn has(commands: u64) -> FrameMessage {
    FrameMessage::Accepted {
        ballot: ballot(1, 0),
        replica: replica(1),
        through: place(&(1..=commands).collect::<Vec<_>>()),
    }
}

/// A voter that says nothing new for some ticks is sent one frame again, and each time
/// that is for nothing the leader waits for longer. A slow link is not filled with what
/// is on its way already.
#[test]
fn a_silent_voter_is_sent_one_frame_again_ever_more_rarely() {
    let mut leader = leader_of(5);
    let ticks = |leader: &mut Machine| {
        let mut went = Vec::new();
        for tick in 1..=60 {
            leader.tick();
            for commands in frames_to(1, leader) {
                went.push((tick, commands));
            }
        }
        went
    };
    // All five are in the one frame.
    let went = ticks(&mut leader);
    assert_eq!(went, [(4, 5), (12, 5), (28, 5), (44, 5), (60, 5)]);
    // What is proposed meanwhile waits for a word. That it has all there was is one.
    leader.propose(command(6)).unwrap();
    assert_eq!(frames_to(1, &mut leader), []);
    leader.hear(1, has(5));
    assert_eq!(frames_to(1, &mut leader), [1]);
    // After that the leader is as patient as at first.
    leader.hear(1, has(6));
    assert_eq!(ticks(&mut leader), []);
    leader.propose(command(7)).unwrap();
    assert_eq!(frames_to(1, &mut leader), [1]);
    assert_eq!(ticks(&mut leader)[..2], [(4, 1), (12, 1)]);
}

/// The leader knows what a lost link held, and what a link refused, and doesn't wait to
/// miss an answer.
#[test]
fn a_leader_goes_back_for_what_its_link_lost() {
    let mut leader = leader_of(5);
    leader.hear(1, has(2));
    assert_eq!(frames_to(1, &mut leader), []);
    leader.linked(replica(1));
    assert_eq!(frames_to(1, &mut leader), [3]);
    assert_eq!(frames_to(2, &mut leader), []);
    // Refused: nothing goes until the next tick, and then one frame at each, as none
    // of them takes anything of the link.
    for _ in 0..5 {
        leader.unsent(replica(1));
        leader.propose(command(6)).unwrap_or_default();
        assert_eq!(frames_to(1, &mut leader), []);
        leader.tick();
        assert_eq!(frames_to(1, &mut leader), [4]);
    }
}

/// No more than three full frames are on their way to a voter, whatever it lacks. What
/// it acknowledges makes room for the next.
#[test]
fn a_voter_is_sent_what_may_be_on_its_way() {
    let mut leader = Machine::new(domain(0, 3), ballot(1, 0), true).unwrap();
    leader.finish();
    // A frame takes one of them.
    let large = |c: u64| {
        let mut entry = mib(c);
        if let LogEntry::Command(payload) = &mut entry {
            payload.logical.truncate(3 * 1024 * 1024 / 4);
        }
        entry
    };
    for c in 1..=5 {
        leader.propose(large(c)).unwrap();
    }
    assert_eq!(frames_to(1, &mut leader), [1, 1, 1]);
    let through = |c: u64| FrameMessage::Accepted {
        ballot: ballot(1, 0),
        replica: replica(1),
        through: start()
            .after(&(1..=c).map(large).collect::<Vec<_>>())
            .unwrap(),
    };
    leader.hear(1, through(1));
    assert_eq!(frames_to(1, &mut leader), [1]);
    leader.hear(1, through(3));
    assert_eq!(frames_to(1, &mut leader), [1]);
}

/// What a new leader proposes while its Sync is on its way goes to a voter as soon
/// as that has the Sync, whenever the load stops.
#[test]
fn a_voter_gets_what_came_during_its_sync() {
    let mut during = 0;
    for load_for in 0..30 {
        let mut domain = Pipes::new();
        for _ in 0..30 {
            domain.step(20, 0);
        }
        domain.voters[1].campaign(ballot(2, 1));
        for _ in 0..load_for {
            domain.step(20, 0);
        }
        let new = domain.voters[1].entries().len();
        during += usize::from(new > domain.voters[2].entries().len());
        for _ in 0..60 {
            domain.step(0, 0);
        }
        assert!(domain.voters[1].leads().is_some());
        for v in [0, 2] {
            let (has, leads) = (domain.voters[v].entries(), domain.voters[1].entries());
            assert!(has == leads, "voter {v}, {load_for}");
        }
    }
    assert!(during > 0);
}

/// A Sync that brings nothing new and ends before what the voter had: with many
/// rows past its end, their deletion takes several batches. After it, and after a
/// restart within it, later commands are in rows that the log row counts.
#[test]
fn a_shorter_sync_leaves_a_log_that_goes_on() {
    let (first, next) = (ballot(1, 0), ballot(2, 2));
    let mine = || Domain {
        limits: Limits {
            open: 2_000,
            ..SMALL
        },
        ..domain(1, 3)
    };
    let mut voter = Voter {
        machine: Machine::new(mine(), first, false).unwrap(),
        batches: VecDeque::new(),
        disk: Disk::new(),
        executed: 0,
        slow: 1,
    };
    let finish = |voter: &mut Voter| {
        while let Some(id) = Sim::finish_one(voter) {
            voter.machine.durable(id);
        }
    };
    // The leader's next frame.
    let more = |machine: &mut Machine| {
        let ballot = machine.label();
        let frame = FrameMessage::Frame {
            ballot,
            after: start().after(machine.entries()).unwrap(),
            entries: vec![command(70)],
        };
        machine.hear(voter_of(ballot.leader), frame);
    };
    for c in 101..=1_100 {
        voter.machine.take_ahead(command(c)).expect("room");
        voter.batches.extend(voter.machine.turn().batches);
    }
    finish(&mut voter);
    voter.machine.hear(2, sync(next, first, &[101, 102, 103]));
    voter.batches.extend(voter.machine.turn().batches);
    assert!(voter.batches.len() > 2);
    let mut left = voter.batches.len();
    loop {
        let mut again = Voter {
            machine: boot(mine(), &voter.disk, 0),
            batches: VecDeque::new(),
            disk: voter.disk.clone(),
            executed: 0,
            slow: 1,
        };
        let mut had = again.machine.entries().to_vec();
        if again.machine.label() == next {
            more(&mut again.machine);
            had.push(command(70));
        }
        again.batches.extend(again.machine.turn().batches);
        finish(&mut again);
        let on = held(&again.disk);
        assert!(on.entries == had);
        assert_eq!(on.moved, None);
        let Some(id) = Sim::finish_one(&mut voter) else {
            break;
        };
        voter.machine.durable(id);
        left -= 1;
    }
    assert_eq!((left, voter.machine.label()), (0, next));
    more(&mut voter.machine);
    voter.batches.extend(voter.machine.turn().batches);
    finish(&mut voter);
    let log = [101, 102, 103, 70].map(command);
    assert_eq!(held(&voter.disk).entries, log);
}

/// Review's case on #495: a frame that comes twice is no gap. The live frames are
/// not sent again for it, which would come twice too, and so on.
#[test]
fn a_frame_that_comes_twice_is_no_gap() {
    for twice in [1, 3, 9] {
        let mut domain = Pipes::new();
        domain.apart = true;
        for _ in 0..50 {
            domain.step(20, 0);
        }
        domain.sent = 0;
        domain.twice = twice;
        let from = domain.voters[0].entries().len();
        for _ in 0..1_000 {
            domain.step(20, 0);
        }
        assert_eq!(domain.twice, 0);
        let new = domain.voters[0].entries().len() - from;
        // Each copy may be sent for once, with what is on its way behind it.
        let most = new + twice * 20 * (4 * DELAY as usize + 2);
        assert!(domain.sent <= most, "{} sent for {new}", domain.sent);
        assert!(domain.behind() <= 20 * 3 * DELAY as usize);
    }
}

/// A frame that overtook the one before it follows as soon as that one comes. Until
/// then the voter says nothing, or it would be sent again what is on its way.
#[test]
fn a_frame_that_came_early_waits_for_the_one_before_it() {
    let first = ballot(1, 0);
    let after = |commands: &[u64], c: u64| FrameMessage::Frame {
        ballot: first,
        after: place(commands),
        entries: vec![command(c)],
    };
    let said = |through| FrameMessage::Accepted {
        ballot: first,
        replica: replica(1),
        through,
    };
    let mut voter = started(1);
    for (early, c) in [(&[1, 2][..], 3), (&[1, 2, 3, 4][..], 5), (&[1][..], 2)] {
        voter.hear(0, after(early, c));
        assert_eq!(voter.finish(), []);
        assert_eq!(voter.entries(), []);
    }
    voter.hear(0, after(&[], 1));
    let answer = voter.finish();
    assert!(answer.contains(&said(place(&[1, 2, 3]))), "{answer:?}");
    assert_eq!(voter.entries(), [1, 2, 3].map(command));
    // The fifth still waits for the fourth.
    voter.hear(0, after(&[1, 2, 3], 4));
    let answer = voter.finish();
    let all = said(place(&[1, 2, 3, 4, 5]));
    assert!(answer.contains(&all), "{answer:?}");
}

/// What came early is of its ballot. In a later one the voter has another log: the frame
/// says nothing of that, and is not in the way of one that does.
#[test]
fn what_came_early_goes_with_its_ballot() {
    let (first, second) = (ballot(1, 0), ballot(2, 2));
    let one = |ballot, before: &[u64], c| FrameMessage::Frame {
        ballot,
        after: place(before),
        entries: vec![command(c)],
    };
    let mut voter = started(1);
    voter.hear(0, one(first, &[], 1));
    voter.hear(0, one(first, &[1, 2], 3));
    voter.finish();
    voter.hear(2, sync(second, first, &[1]));
    voter.finish();
    voter.hear(2, one(second, &[1, 7], 8));
    voter.finish();
    assert_eq!(voter.entries(), [command(1)]);
    voter.hear(2, one(second, &[1], 7));
    voter.finish();
    assert_eq!(voter.entries(), [1, 7, 8].map(command));
}

/// A voter keeps early frames up to more than what may be on its way at once. If it
/// can't keep one it says where it is, and then there is room for others.
#[test]
fn early_frames_are_kept_up_to_a_bound() {
    let first = ballot(1, 0);
    let domain = Domain {
        limits: SMALL,
        ..domain(1, 3)
    };
    let mut voter = Machine::new(domain, first, true).unwrap();
    voter.finish();
    let log: Vec<u64> = (1..=60).collect();
    let mut has = 0;
    for _ in 0..3 {
        // All but the next one, and then that one.
        let mut said = 0;
        for at in (has + 1..log.len()).chain([has]) {
            voter.hear(
                0,
                FrameMessage::Frame {
                    ballot: first,
                    after: place(&log[..at]),
                    entries: vec![command(log[at])],
                },
            );
            said += voter.finish().len();
        }
        let now = voter.entries().len();
        let kept = now - has - 1;
        // Four frames of 3,000 bytes.
        assert_eq!(kept, 8, "after {has}");
        // It spoke of each that it did not keep, and then of what it has.
        assert_eq!(said, log.len() - now + 1);
        has = now;
    }
    let entries: Vec<LogEntry> = log[..has].iter().map(|c| command(*c)).collect();
    assert!(voter.entries() == entries);
}

/// A voter that is being repaired goes on learning what is decided.
#[test]
fn a_voter_learns_while_it_is_repaired() {
    let first = ballot(1, 0);
    let mut voter = started(1);
    voter.hear(0, frame(first, &[1, 2]));
    voter.finish();
    voter.hear(
        0,
        FrameMessage::Decided {
            start: start().position,
            ballot: first,
            through: place(&[1, 2, 3, 4]),
        },
    );
    assert_eq!(voter.decided(), 2);
}

/// A voter that keeps one command that it executed.
fn forgetful(voter: usize) -> Machine {
    let mut mine = domain(voter, 3);
    mine.limits.keep = 1;
    let mut machine = Machine::new(mine, ballot(1, 0), false).unwrap();
    machine.finish();
    machine
}

fn decided(ballot: Ballot, commands: &[u64]) -> FrameMessage {
    FrameMessage::Decided {
        start: start().position,
        ballot,
        through: place(commands),
    }
}

/// The frame of command `c` alone, after those before it.
fn one_more(ballot: Ballot, c: u64) -> FrameMessage {
    let before: Vec<u64> = (1..c).collect();
    FrameMessage::Frame {
        ballot,
        after: place(&before),
        entries: vec![command(c)],
    }
}

/// What a voter is being given starts where it was asked from. The voter may execute
/// past that meanwhile, and keeps it, or it could not take the rest.
#[test]
fn what_is_being_fetched_is_not_dropped() {
    let first = ballot(1, 0);
    let mut voter = forgetful(1);
    // Another ballot's leader has the log.
    voter.hear(2, decided(ballot(2, 2), &[1, 2, 3, 4]));
    voter.finish();
    // Each in a row of its own.
    voter.hear(0, frame(first, &[1]));
    voter.finish();
    voter.hear(0, one_more(first, 2));
    voter.hear(0, decided(first, &[1, 2]));
    voter.finish();
    assert_eq!((voter.decided(), voter.drop_executed(2)), (2, vec![]));
    let part = FrameMessage::Part {
        log: place(&[1, 2, 3, 4]),
        after: start(),
        decided: true,
        entries: [1, 2, 3, 4].map(command).to_vec(),
    };
    voter.hear(2, part);
    voter.finish();
    assert_eq!(voter.decided(), 4);
    assert!(!voter.drop_executed(4).is_empty());
}

/// The acknowledgement of a Sync was lost, and the voter has dropped the Sync's end
/// since. It installed that Sync, so it says so again.
#[test]
fn a_sync_is_acknowledged_after_its_end_was_dropped() {
    let (first, next) = (ballot(1, 0), ballot(2, 2));
    let mut voter = forgetful(1);
    voter.hear(0, frame(first, &[1]));
    voter.finish();
    voter.hear(2, sync(next, first, &[1]));
    let accepted = FrameMessage::Accepted {
        ballot: next,
        replica: replica(1),
        through: place(&[1]),
    };
    assert_eq!(voter.finish(), std::slice::from_ref(&accepted));
    for c in 2..=4 {
        voter.hear(2, one_more(next, c));
        voter.finish();
    }
    voter.hear(2, decided(next, &[1, 2, 3, 4]));
    voter.finish();
    voter.drop_executed(4);
    assert_eq!(voter.gone(), 3);
    voter.finish();
    voter.hear(2, sync(next, first, &[1]));
    assert_eq!(voter.finish(), [accepted]);
}

fn mib(c: u64) -> LogEntry {
    let mut entry = command(c);
    if let LogEntry::Command(payload) = &mut entry {
        payload.logical = [c.to_be_bytes().to_vec(), vec![1; 1024 * 1024]].concat();
    }
    entry
}

/// Reviews' cases on #495: what a turn has already counts against the batch. A
/// decision brings three large commands, and a Sync two more, in one turn. And
/// the rows of a promise and of a frame come after a batch that is nearly full.
#[test]
fn a_step_makes_room_after_what_the_turn_has() {
    let bytes = |batch: &Batch| -> usize {
        let takes = |u: &StoreUpdate| 16 + u.key.len() + u.value.as_ref().map_or(0, Vec::len);
        batch.updates.iter().map(takes).sum()
    };
    let (first, next) = (ballot(1, 0), ballot(2, 2));
    let log: Vec<LogEntry> = (1..=5).map(mib).collect();
    let end = |n: usize| start().after(&log[..n]).unwrap();
    let mut voter = Voter {
        machine: started(1),
        batches: VecDeque::new(),
        disk: Disk::new(),
        executed: 0,
        slow: 1,
    };
    // Its store so far.
    let mut new = Machine::new(domain(1, 3), first, false).unwrap();
    voter.batches.extend(new.turn().batches);
    Sim::finish_one(&mut voter);
    let part = |n: usize, i: usize| FrameMessage::Part {
        log: end(n),
        after: end(i),
        decided: false,
        entries: vec![log[i].clone()],
    };
    voter.machine.hear(
        2,
        FrameMessage::Sync {
            ballot: next,
            source: first,
            start: start(),
            through: end(5),
            counted: BTreeMap::new(),
        },
    );
    voter.machine.hear(
        0,
        FrameMessage::Decided {
            start: start().position,
            ballot: first,
            through: end(3),
        },
    );
    for i in 0..3 {
        voter.machine.hear(0, part(3, i));
    }
    for i in 0..5 {
        voter.machine.hear(2, part(5, i));
    }
    let turn = voter.machine.turn();
    assert!(turn.batches.len() > 1);
    let most = Limits::default().batch;
    assert!(turn.batches.iter().all(|b| bytes(b) <= most));
    assert!(voter.machine.label() == next && voter.machine.entries() == log);
    voter.batches.extend(turn.batches);
    while let Some(id) = Sim::finish_one(&mut voter) {
        voter.machine.durable(id);
        let disk = held(&voter.disk);
        assert!(log.starts_with(&disk.entries));
        boot(domain(1, 3), &voter.disk, 0);
    }

    // As many rows as a record takes, and one more for a promise or the log row.
    let many = Domain {
        limits: Limits {
            frame: 1,
            open: 2 * BATCH_UPDATES,
            ..Limits::default()
        },
        ..domain(1, 3)
    };
    for promise in [false, true] {
        let mut voter = Machine::new(many.clone(), first, false).unwrap();
        voter.finish();
        for c in 1..=BATCH_UPDATES as u64 {
            voter.take_ahead(command(c)).unwrap();
        }
        if promise {
            voter.receive(replica(2), incarnation(), Say::Campaign(next));
        } else {
            voter.hear(0, frame(first, &[1]));
        }
        let updates: Vec<_> = voter
            .turn()
            .batches
            .iter()
            .map(|b| b.updates.len())
            .collect();
        assert_eq!(updates, [BATCH_UPDATES, 1]);
    }
}

/// The first frame after a Sync is lost. The next one shows it, and nothing was
/// sent again so far, so the leader does so without a tick.
#[test]
fn the_first_frame_after_a_sync_is_sent_again() {
    let mut leader = Machine::new(domain(0, 3), ballot(1, 0), true).unwrap();
    leader.finish();
    let accepted = |through| FrameMessage::Accepted {
        ballot: ballot(1, 0),
        replica: replica(1),
        through,
    };
    leader.hear(1, accepted(start()));
    assert!(leader.turn().sends.is_empty());
    leader.propose(command(1)).unwrap();
    leader.turn();
    leader.hear(1, accepted(start()));
    let sends = leader.turn().sends;
    assert!(
        matches!(&sends[..], [Send { say: Say::Frame(FrameMessage::Frame { after, .. }), .. }] if *after == start())
    );
}

/// Reviewer's test on #495: with several batches in a turn, each message waits
/// for the one that has its rows.
#[test]
fn a_message_waits_for_its_own_batch() {
    let first = ballot(1, 0);
    let log: Vec<LogEntry> = (1..=8).map(mib).collect();
    let through = start().after(&log).unwrap();
    let last = |batches: &[Batch]| batches.len() - 1;
    let part = |i: usize| FrameMessage::Part {
        log: through,
        after: start().after(&log[..i]).unwrap(),
        decided: false,
        entries: vec![log[i].clone()],
    };
    // Votes ahead, and a report.
    for report in [false, true] {
        let mut voter = started(1);
        for entry in &log {
            voter.take_ahead(entry.clone()).unwrap();
        }
        if report {
            voter.receive(replica(2), incarnation(), Say::Campaign(ballot(2, 2)));
        }
        let turn = voter.turn();
        assert!(turn.batches.len() > 1 && turn.sends.is_empty());
        for batch in &turn.batches[..last(&turn.batches)] {
            voter.durable(batch.id);
            assert!(voter.turn().sends.is_empty(), "report {report}");
        }
        voter.durable(turn.batches[last(&turn.batches)].id);
        assert_eq!(voter.turn().sends.len(), 1);
    }
    // What asks for promises.
    let mut candidate = started(1);
    for entry in &log {
        candidate.take_ahead(entry.clone()).unwrap();
    }
    candidate.campaign(ballot(2, 1));
    let turn = candidate.turn();
    assert!(turn.batches.len() > 1 && turn.sends.is_empty());
    for batch in &turn.batches[..last(&turn.batches)] {
        candidate.durable(batch.id);
        assert!(candidate.turn().sends.is_empty());
    }
    candidate.durable(turn.batches[last(&turn.batches)].id);
    assert_eq!(candidate.turn().sends.len(), 2);
    // The leader's own vote.
    let mut leader = Machine::new(domain(0, 3), first, true).unwrap();
    leader.finish();
    for entry in &log {
        leader.propose(entry.clone()).unwrap();
    }
    let turn = leader.turn();
    leader.hear(
        1,
        FrameMessage::Accepted {
            ballot: first,
            replica: replica(1),
            through,
        },
    );
    for batch in &turn.batches {
        leader.durable(batch.id);
        assert!(leader.decided() <= leader.journaled());
    }
    assert_eq!(leader.decided(), 8);
    // A Sync's acknowledgement.
    let mut voter = started(1);
    voter.hear(
        2,
        FrameMessage::Sync {
            ballot: ballot(2, 2),
            source: first,
            start: start(),
            through,
            counted: BTreeMap::new(),
        },
    );
    let mut turn = voter.turn();
    for i in 0..8 {
        voter.hear(2, part(i));
        turn = voter.turn();
    }
    assert!(turn.batches.len() > 1);
    for batch in &turn.batches[..last(&turn.batches)] {
        voter.durable(batch.id);
        assert!(voter.turn().sends.is_empty());
    }
    // A candidate binds a log that it had to fetch.
    let mut candidate = started(1);
    candidate.campaign(ballot(2, 1));
    candidate.finish();
    for (v, end) in [(0, through), (2, start())] {
        candidate.hear(
            v,
            FrameMessage::Report {
                ballot: ballot(2, 1),
                replica: replica(v),
                store: StoreInstanceId([9; 16]),
                label: first,
                executed: start().position,
                heard: start().position,
                log: Some(LogReport {
                    start: start(),
                    accepted: end,
                    tail: Vec::new(),
                }),
            },
        );
        turn = candidate.turn();
    }
    for i in 0..8 {
        candidate.hear(0, part(i));
        turn = candidate.turn();
    }
    assert!(turn.batches.len() > 1);
    for batch in &turn.batches[..last(&turn.batches)] {
        candidate.durable(batch.id);
        assert_eq!(candidate.leads(), None);
        assert!(candidate.turn().sends.is_empty());
    }
    candidate.durable(turn.batches[last(&turn.batches)].id);
    assert!(candidate.leads().is_some());
}

/// A voter takes no more ahead than a report can name.
#[test]
fn a_tail_is_no_longer_than_a_report_takes() {
    let mut voter = started(1);
    for c in 0..MAX_TAIL as u64 {
        voter.take_ahead(command(10_000 + c)).unwrap();
    }
    assert!(voter.take_ahead(command(1)).is_err());
}
