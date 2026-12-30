//! TIP-0003's machine (F3): whole domains of three and five voters whose links
//! lose and repeat messages, whose journals finish late, and which crash with
//! any part of their batches durable and start again from their rows.
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use coord_consensus::frames::machine::{Batch, Domain, Machine, Say, Send};
use coord_consensus::frames::rows::{
    ENTRIES_TAG, decode_entries, decode_log, entries_position, log_key, restore,
};
use coord_consensus::frames::wire::{FrameMessage, LogEntry, MAX_TAIL, Place};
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
    settling: bool,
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
            settling: false,
            crashes: 0,
            led: BTreeSet::new(),
            ahead: 0,
            parts: 0,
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
        if voter.batches.is_empty() && self.settling {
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
        self.settling = true;
        for v in 0..n {
            self.end_turn(v);
        }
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
            let Some(batch) = turn.batch else { break };
            self.durable(batch.id);
        }
        let frames = said.into_iter().filter_map(|say| match say {
            Say::Frame(message) => Some(message),
            Say::Campaign(_) => None,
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
            ballot: next,
            through: place(&[8, 9]),
        },
    );
    voter.hear(
        2,
        FrameMessage::Part {
            log: place(&[8, 9]),
            after: start(),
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
            ballot: first,
            through: place(&[1]),
        },
    );
    let through = place(&[5]);
    voter.hear(
        2,
        FrameMessage::Decided {
            ballot: first,
            through,
        },
    );
    let mut elsewhere = first;
    elsewhere.epoch = ConfigurationEpoch::new(2).unwrap();
    voter.hear(
        0,
        FrameMessage::Decided {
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
        disk: Rows::new(),
        executed: 0,
        slow: 1,
    };
    voter.machine = Machine::new(domain(1, 3), ballot(1, 0), false).unwrap();
    let write = |voter: &mut Voter| {
        voter.batches.extend(voter.machine.turn().batch);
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
    leader.durable(turn.batch.unwrap().id);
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
    leader.durable(turn.batch.unwrap().id);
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
    candidate.durable(promise.batch.unwrap().id);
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
    candidate.durable(bound.batch.unwrap().id);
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
            assert_eq!(turn.batch.is_some(), room == 2);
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
    let batch = voter.turn().batch.unwrap().id;
    assert!(!voter.confirms(&first));
    voter.durable(batch);
    assert!(voter.confirms(&first));

    let next = ballot(2, 2);
    voter.receive(replica(2), incarnation(), Say::Campaign(next));
    assert!(!voter.confirms(&first) && !voter.confirms(&next));
    let batch = voter.turn().batch.unwrap().id;
    assert!(!voter.confirms(&next));
    voter.durable(batch);
    assert!(voter.confirms(&next) && !voter.confirms(&first));
}
