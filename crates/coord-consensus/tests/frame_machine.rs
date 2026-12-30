//! TIP-0003's machine (F3): whole domains of three and five voters whose links
//! lose and repeat messages, whose journals finish late, and which crash with
//! any part of their batches durable and start again from their rows.
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use coord_consensus::frames::machine::{Batch, Domain, Machine, Say, Send};
use coord_consensus::frames::rows::{
    ENTRIES_TAG, decode_entries, decode_log, entries_position, log_key, restore,
};
use coord_consensus::frames::wire::{FrameMessage, LogEntry, Place};
use coord_consensus::rows::{PayloadRecordV1, decode_promise, promise_key};
use coord_types::RetryKey;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition,
    ReplicaId, ReplicaIncarnation, RequestSequence, SessionId, StoreInstanceId,
};

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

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
    }
}

fn command(sequence: u64) -> LogEntry {
    LogEntry::Command(PayloadRecordV1 {
        retry_key: RetryKey {
            cluster_id: ClusterId([1; 16]),
            domain_id: DomainId([2; 16]),
            session_id: SessionId([3; 16]),
            client_instance_id: ClientInstanceId([4; 16]),
            request_sequence: RequestSequence::new(sequence).unwrap(),
        },
        logical: sequence.to_be_bytes().to_vec(),
        admission: None,
        ack_through: 0,
    })
}

struct Voter {
    machine: Machine,
    /// Given out and not durable yet, in order.
    batches: VecDeque<Batch>,
    disk: Rows,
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
    crashes: usize,
    led: BTreeSet<u64>,
    ahead: usize,
    parts: usize,
}

impl Sim {
    fn new(n: usize, seed: u64) -> Self {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let voters = (0..n)
            .map(|v| Voter {
                slow: 1 + rng.below(3) * rng.below(8),
                machine: Machine::new(domain(v, n), ballot(1, 0), true).unwrap(),
                batches: VecDeque::new(),
                disk: Rows::new(),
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
            crashes: 0,
            led: BTreeSet::new(),
            ahead: 0,
            parts: 0,
        }
    }

    /// Ends the voter's turn, and checks what it knows to be decided.
    fn turn(&mut self, v: usize) {
        let seed = self.seed;
        let voter = &mut self.voters[v];
        let turn = voter.machine.turn();
        assert_eq!(voter.machine.fault(), None, "seed {seed}");
        voter.batches.extend(turn.batch);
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
        let known = &voter.machine.entries()[..voter.machine.decided()];
        let both = known.len().min(self.decided.len());
        assert_eq!(
            known[..both],
            self.decided[..both],
            "seed {seed}: two logs decided"
        );
        self.decided.extend_from_slice(&known[both..]);
        // What the projection may take is on the disk, whatever is on its way.
        if self.rng.below(6) == 0 {
            let ready = voter.machine.decided().min(voter.machine.journaled());
            if ready > 0 {
                let held = held(&voter.disk).entries;
                assert_eq!(
                    held[..ready],
                    known[..ready],
                    "seed {seed}: not on the disk"
                );
            }
        }
    }

    fn deliver(&mut self, from: usize, to: usize, again: bool) {
        let link = self.links.entry((from, to)).or_default();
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
            match update.value {
                Some(value) => voter.disk.insert(update.key, value),
                None => voter.disk.remove(&update.key),
            };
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
        self.turn(v);
        let voter = &mut self.voters[v];
        // The projection takes what is decided and in the journal.
        let ready = voter.machine.decided().min(voter.machine.journaled());
        assert!(
            ready >= voter.executed,
            "seed {}: the log lost what was executed",
            self.seed
        );
        let held = held(&voter.disk).entries;
        assert_eq!(
            held[..ready],
            voter.machine.entries()[..ready],
            "seed {}",
            self.seed
        );
        if self.rng.below(2) == 0 {
            voter.executed = ready;
        }
        if voter.batches.is_empty() {
            assert_eq!(held, voter.machine.entries(), "seed {}", self.seed);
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
        voter.machine = boot(domain(v, n), &voter.disk, voter.executed);
        self.turn(v);
    }

    fn step(&mut self) {
        let n = self.voters.len();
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
                link.drain(..count.min(link.len()));
            }
            90..=95 => {
                self.voters[v].machine.tick();
                self.turn(v);
            }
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
    fn settle(&mut self) {
        let n = self.voters.len();
        let leader = self.rng.below(n);
        let machine = &mut self.voters[leader].machine;
        machine.campaign(ballot(self.next_ballot + 1, leader));
        let entry = command(1_000_000);
        for round in 0..60 {
            for v in 0..n {
                self.voters[v].machine.tick();
                self.turn(v);
            }
            for _ in 0..8 {
                for v in 0..n {
                    while !self.voters[v].batches.is_empty() {
                        self.journal(v);
                    }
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
            let known = &machine.entries()[..machine.decided()];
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

fn held(disk: &Rows) -> coord_consensus::frames::rows::Restored {
    let row = decode_log(&disk[&log_key(epoch())]).unwrap();
    let rows = disk
        .iter()
        .filter(|(key, _)| key[8] == ENTRIES_TAG)
        .map(|(key, value)| {
            (
                entries_position(key).unwrap(),
                decode_entries(value).unwrap(),
            )
        });
    restore(&row, rows).unwrap()
}

/// A voter from its disk; a new one if that was never written.
fn boot(domain: Domain, disk: &Rows, executed: usize) -> Machine {
    let Some(promise) = disk.get(&promise_key(epoch())) else {
        return Machine::new(domain, ballot(1, 0), true).unwrap();
    };
    let promised = decode_promise(promise).unwrap().promised;
    let executed = ExecutionPosition::new(start().position.get() + executed as u64).unwrap();
    let rows: Vec<_> = disk
        .iter()
        .filter(|(key, _)| key[8] == ENTRIES_TAG)
        .map(|(key, value)| {
            let row = decode_entries(value).unwrap();
            (
                entries_position(key).unwrap(),
                row.entries.len(),
                row.accepted,
            )
        })
        .collect();
    Machine::resume(domain, promised, executed, held(disk), rows).unwrap()
}

#[test]
fn every_run_decides_one_log_and_goes_on() {
    let runs = std::env::var("FRAME_RUNS").map_or(1_000, |n| n.parse().unwrap());
    let (mut decided, mut crashes, mut led, mut ahead, mut parts) = (0, 0, 0, 0, 0);
    for seed in 1..=runs {
        let n = if seed % 3 == 0 { 5 } else { 3 };
        let mut sim = Sim::new(n, seed);
        for v in 0..n {
            sim.turn(v);
        }
        for _ in 0..600 {
            sim.step();
        }
        sim.settle();
        decided += sim.decided.len();
        crashes += sim.crashes;
        led += sim.led.len();
        ahead += sim.ahead;
        parts += sim.parts;
    }
    println!("{decided} decided, {crashes} crashes, {led} led, {ahead} votes ahead, {parts} parts");
}

/// A voter that executed a command it had taken ahead, and crashed before its
/// rows said that it was accepted.
#[test]
fn what_was_executed_is_accepted_after_a_restart() {
    let first = ballot(1, 0);
    let mut voter = Voter {
        machine: Machine::new(domain(1, 3), first, false).unwrap(),
        batches: VecDeque::new(),
        disk: Rows::new(),
        executed: 0,
        slow: 1,
    };
    voter.machine.take_ahead(command(1)).unwrap();
    voter.batches.extend(voter.machine.turn().batch);
    let id = Sim::finish_one(&mut voter).unwrap();
    voter.machine.durable(id);

    let through = start().after(&[command(1)]).unwrap();
    let decided = FrameMessage::Decided {
        ballot: first,
        through,
    };
    voter
        .machine
        .receive(replica(0), incarnation(), Say::Frame(decided));
    assert!(voter.machine.turn().batch.is_some());
    // The projection may take it: its bytes are on the disk.
    assert_eq!((voter.machine.decided(), voter.machine.journaled()), (1, 1));

    let mut again = boot(domain(1, 3), &voter.disk, 1);
    assert_eq!(again.decided(), 1);
    again.receive(replica(2), incarnation(), Say::Campaign(ballot(2, 2)));
    let turn = again.turn();
    again.durable(turn.batch.unwrap().id);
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
}

/// Rules 3, 5 and 7: a vote ahead, an acknowledgement and a report each wait
/// for the batch that makes them true.
#[test]
fn nothing_is_said_before_it_is_durable() {
    let first = ballot(1, 0);
    let mut voter = Machine::new(domain(1, 3), first, false).unwrap();
    let id = voter.turn().batch.unwrap().id;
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
        voter.durable(turn.batch.unwrap().id);
        let sends = voter.turn().sends;
        assert_eq!(sends.len(), 1, "{name}");
        assert!(format!("{:?}", sends[0].say).starts_with(&format!("Frame({name}")));
    }
}
