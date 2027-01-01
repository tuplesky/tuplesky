//! A running domain's way to frame ballots (TIP-0003, Section 7): real frame
//! machines, and beside them voters in per-command ballots as `FrameStart.tla` has
//! them. Candidates of either kind stand, links lose messages, and a voter crashes
//! with any part of its batches durable and goes on as its promise row says.
//!
//! All commands conflict here, and each voter accepts them in order. So what a
//! voter accepted by command is a log too, and the longest one at the newest label
//! is what today's rules select.
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use coord_consensus::CountedStore;
use coord_consensus::frames::machine::{Batch, Domain, Fault, Limits, Machine, Say, Send, Turn};
use coord_consensus::frames::replica::start_of;
use coord_consensus::frames::rows::{LogRowV1, Restored, decode_log, log_key, staged_position};
use coord_consensus::frames::wire::{FrameMessage, LogEntry, Place};
use coord_consensus::rows::{
    PayloadRecordV1, PromiseRecordV1, decode_promise, promise_key, promise_update,
};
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

fn above(a: Ballot, b: Ballot) -> bool {
    (a.number, a.leader) > (b.number, b.leader)
}

fn incarnation() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn position(n: usize) -> ExecutionPosition {
    ExecutionPosition::new(n as u64).unwrap()
}

fn start(n: usize) -> Place {
    start_of(&DomainId([2; 16]), position(n))
}

fn domain(v: usize, n: usize, start: Place, limits: Limits) -> Domain {
    Domain {
        me: replica(v),
        store: StoreInstanceId([9; 16]),
        incarnation: incarnation(),
        voters: (0..n).map(replica).collect(),
        start,
        limits,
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
        logical: sequence.to_be_bytes().repeat(110),
        admission: None,
        ack_through: 0,
    })
}

/// Two commands to a frame, and some five to a batch.
const SMALL: Limits = Limits {
    frame: 3_000,
    batch: 7_500,
    open: 14,
    keep: 3,
    keep_bytes: 1_000_000,
};

#[derive(Clone, Debug)]
enum Said {
    Say(Say),
    /// What a voter at a per-command label accepted, and how far it executed.
    Records {
        ballot: Ballot,
        label: Ballot,
        log: Vec<LogEntry>,
        executed: usize,
    },
    /// The whole order of a per-command ballot so far, as its leader has it.
    ByCommand {
        ballot: Ballot,
        log: Vec<LogEntry>,
    },
}

struct Voter {
    /// Its rows of frame ballots, and its promise row.
    disk: Disk,
    /// What it accepted at its last per-command ballot. All of its per-command side
    /// is durable at once.
    accepted: Vec<LogEntry>,
    /// What it executed, durably.
    executed: Vec<LogEntry>,
    /// It is in a frame ballot, or on its way to one.
    machine: Option<Machine>,
    batches: VecDeque<Batch>,
    /// What its disk came to say that it accepted at a frame ballot, and isn't
    /// counted yet.
    voted: Vec<(Ballot, usize, Vec<LogEntry>)>,
    /// The per-command ballot that it leads, with its order.
    leads: Option<(Ballot, Vec<LogEntry>)>,
    /// A candidate that isn't in a frame ballot, with what it heard.
    stands: Option<(Ballot, BTreeMap<usize, Said>)>,
}

impl Voter {
    fn promise(&self) -> PromiseRecordV1 {
        decode_promise(&self.disk[&promise_key(epoch())]).unwrap()
    }

    fn write_promise(&mut self, promised: Ballot, synced: Ballot) {
        let row = PromiseRecordV1 { promised, synced };
        let update = promise_update(epoch(), &row).unwrap();
        self.disk.insert(update.key, update.value.unwrap());
    }

    fn land(&mut self) -> Option<u64> {
        let batch = self.batches.pop_front()?;
        for update in batch.updates {
            self.disk.write(update);
        }
        self.voted.extend(accepted(&self.disk));
        Some(batch.id)
    }

    /// It is in per-command ballots from here on. Its journal has what it was given
    /// before that.
    fn leave(&mut self) {
        while self.land().is_some() {}
        self.machine = None;
    }

    fn in_frames(&self) -> bool {
        self.machine.as_ref().is_some_and(|m| !m.is_crossing())
    }
}

#[derive(Default, Debug)]
struct Counts {
    crossed: usize,
    past_the_start: usize,
    first: usize,
    stood: usize,
    back: usize,
    interrupted: usize,
    caught_up: usize,
    refused: usize,
    restarted: usize,
    /// Decided on disk before a machine knew.
    unheard: usize,
    /// Commands dropped from memory, and messages of what only a store had.
    dropped: usize,
    older: usize,
}

struct Sim {
    voters: Vec<Voter>,
    links: BTreeMap<(usize, usize), VecDeque<Said>>,
    /// How much of a per-command ballot's order each voter accepted there, by its
    /// number: no two ballots here have one.
    votes: BTreeMap<u64, Vec<usize>>,
    /// What each voter's disk had accepted at each frame ballot, and where its log
    /// starts.
    frame_votes: BTreeMap<u64, (usize, BTreeMap<usize, Vec<LogEntry>>)>,
    /// The order of each per-command ballot, as its leader made it.
    orders: BTreeMap<u64, Vec<LogEntry>>,
    decided: Vec<LogEntry>,
    next_command: u64,
    next_ballot: u64,
    rng: Rng,
    seed: u64,
    limits: Limits,
    counts: Counts,
}

impl Sim {
    /// Ballot 1 goes by command, and has decided and executed some.
    fn new(n: usize, seed: u64) -> Self {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let first = ballot(1, 0);
        let log: Vec<LogEntry> = (1..=12).map(command).collect();
        let decided = rng.below(log.len());
        let mut votes = vec![0; n];
        let voters = (0..n)
            .map(|v| {
                let most = if v == 0 {
                    log.len()
                } else {
                    decided + rng.below(log.len() - decided)
                };
                let accepted = if v <= n / 2 {
                    most
                } else {
                    rng.below(most + 1)
                };
                votes[v] = accepted;
                let mut voter = Voter {
                    disk: Disk::new(),
                    accepted: log[..accepted].to_vec(),
                    executed: log[..rng.below(accepted.min(decided) + 1)].to_vec(),
                    machine: None,
                    batches: VecDeque::new(),
                    voted: Vec::new(),
                    leads: (v == 0).then(|| (first, log.clone())),
                    stands: None,
                };
                voter.write_promise(first, first);
                voter
            })
            .collect();
        let mut sim = Sim {
            voters,
            links: BTreeMap::new(),
            votes: BTreeMap::from([(first.number, votes)]),
            frame_votes: BTreeMap::new(),
            orders: BTreeMap::from([(first.number, log)]),
            decided: Vec::new(),
            next_command: 13,
            next_ballot: 2,
            rng,
            seed,
            limits: if seed.is_multiple_of(2) {
                SMALL
            } else {
                Limits::default()
            },
            counts: Counts::default(),
        };
        sim.learn(first);
        sim
    }

    fn majority(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    fn send(&mut self, from: usize, to: usize, said: Said) {
        self.links.entry((from, to)).or_default().push_back(said);
    }

    fn tell(&mut self, from: usize, said: &Said) {
        for to in 0..self.voters.len() {
            if to != from {
                self.send(from, to, said.clone());
            }
        }
    }

    /// The log is decided through there.
    fn decide(&mut self, log: &[LogEntry]) {
        let both = log.len().min(self.decided.len());
        assert_eq!(
            log[..both],
            self.decided[..both],
            "seed {}: two orders decided",
            self.seed
        );
        self.decided.extend_from_slice(&log[both..]);
    }

    /// What a majority accepted at the per-command ballot is decided.
    fn learn(&mut self, at: Ballot) -> usize {
        let mut counts = self.votes[&at.number].clone();
        counts.sort_unstable_by(|a, b| b.cmp(a));
        let end = counts[self.majority() - 1];
        let log = self.orders[&at.number][..end].to_vec();
        self.decide(&log);
        end
    }

    /// What a majority's disks have accepted at one frame ballot is decided, whether
    /// or not anybody learns that: an acknowledgement can be lost, and its voter with
    /// it (rule 6).
    fn count_votes(&mut self) {
        for v in 0..self.voters.len() {
            for (ballot, start, log) in std::mem::take(&mut self.voters[v].voted) {
                let votes = self.frame_votes.entry(ballot.number);
                let (from, votes) = votes.or_insert_with(|| (start, BTreeMap::new()));
                assert_eq!(*from, start, "seed {}: two starts", self.seed);
                let had = votes.entry(v).or_default();
                if log.len() <= had.len() {
                    continue;
                }
                *had = log;
                let mut logs: Vec<_> = votes.values().collect();
                logs.sort_unstable_by_key(|log| std::cmp::Reverse(log.len()));
                let Some(least) = logs.get(self.voters.len() / 2) else {
                    continue;
                };
                for log in &logs[..self.voters.len() / 2] {
                    assert_eq!(log[..least.len()], least[..], "seed {}", self.seed);
                }
                let least = (*least).clone();
                assert!(self.decided.len() >= start, "seed {}", self.seed);
                let mut log = self.decided[..start].to_vec();
                log.extend(least);
                self.counts.unheard += usize::from(log.len() > self.decided.len());
                self.decide(&log);
            }
        }
    }

    fn end_turn(&mut self, v: usize) {
        let voter = &mut self.voters[v];
        let Some(machine) = &mut voter.machine else {
            return;
        };
        if !machine.is_crossing() {
            let start = usize::try_from(machine.start().position.get()).unwrap();
            let done = voter.executed.len().saturating_sub(start);
            self.counts.dropped += machine.drop_executed(done).len();
        }
        let Turn { batches, mut sends } = machine.turn();
        if machine.owes_older() {
            let disk = &voter.disk;
            machine.serve_older(|position| disk.log_row(position));
            let older = machine.take_sends();
            self.counts.older += older.len();
            sends.extend(older);
        }
        assert_eq!(machine.fault(), None, "seed {}", self.seed);
        if !machine.is_crossing() {
            let start = usize::try_from(machine.start().position.get()).unwrap();
            let start = start + machine.gone();
            let known = &machine.entries()[..machine.decided() - machine.gone()];
            // What is before the start, or was dropped, is one order: a frame ballot's
            // candidate executed it.
            assert!(self.decided.len() >= start, "seed {}", self.seed);
            let mut log = self.decided[..start].to_vec();
            log.extend_from_slice(known);
            self.decide(&log);
        }
        self.voters[v].batches.extend(batches);
        for Send { to, say } in sends {
            self.send(v, voter_of(to), Said::Say(say));
        }
    }

    /// The voter executes what it can, or its journal gets on.
    fn work(&mut self, v: usize) {
        if self.voters[v].machine.is_some() {
            let count = 1 + self.rng.below(self.voters[v].batches.len().max(1));
            let voter = &mut self.voters[v];
            let last = (0..count).filter_map(|_| voter.land()).last();
            let machine = voter.machine.as_mut().unwrap();
            if let Some(id) = last {
                machine.durable(id);
            }
            if !machine.is_crossing() {
                let ready = machine.decided().min(machine.journaled());
                let start = usize::try_from(machine.start().position.get()).unwrap();
                let through = start + ready;
                if through > voter.executed.len() {
                    let from = voter.executed.len() - start;
                    let (from, ready) = (from - machine.gone(), ready - machine.gone());
                    voter
                        .executed
                        .extend_from_slice(&machine.entries()[from..ready]);
                }
            }
            self.end_turn(v);
        } else {
            let at = self.voters[v].promise().synced;
            let end = self.learn(at);
            let voter = &mut self.voters[v];
            let end = end.min(voter.accepted.len());
            if end > voter.executed.len() {
                let more = voter.accepted[voter.executed.len()..end].to_vec();
                voter.executed.extend(more);
            }
        }
        let executed = &self.voters[v].executed;
        assert_eq!(
            executed[..],
            self.decided[..executed.len()],
            "seed {}: {v} executed another order",
            self.seed
        );
    }

    /// It takes from its peers what they executed, that far.
    fn catch_up(&mut self, v: usize, through: usize) {
        let held = self.voters[v].executed.len();
        if held < through {
            self.counts.caught_up += 1;
            let more = self.decided[held..through].to_vec();
            self.voters[v].executed.extend(more);
        }
    }

    fn campaign(&mut self, v: usize) {
        let next = ballot(self.next_ballot, v);
        self.next_ballot += 1;
        self.turn_back(v);
        if self.voters[v].in_frames() {
            self.voters[v].machine.as_mut().unwrap().campaign(next);
            self.end_turn(v);
            return;
        }
        self.promise(v, next);
        let own = self.records(v, next);
        self.voters[v].stands = Some((next, BTreeMap::from([(v, own)])));
        self.tell(v, &Said::Say(Say::Campaign(next)));
    }

    /// A voter at a per-command label promises.
    fn promise(&mut self, v: usize, to: Ballot) {
        let voter = &mut self.voters[v];
        voter.leave();
        voter.leads = None;
        voter.stands = None;
        let label = voter.promise().synced;
        voter.write_promise(to, label);
    }

    fn records(&self, v: usize, ballot: Ballot) -> Said {
        let voter = &self.voters[v];
        Said::Records {
            ballot,
            label: voter.promise().synced,
            log: voter.accepted.clone(),
            executed: voter.executed.len(),
        }
    }

    fn deliver(&mut self, from: usize, to: usize) {
        let Some(said) = self.links.entry((from, to)).or_default().pop_front() else {
            return;
        };
        if let Said::Say(Say::Campaign(at)) = &said
            && above(*at, self.voters[to].promise().promised)
        {
            self.turn_back(to);
        }
        match said {
            Said::Say(Say::Frame(message)) if self.starts_elsewhere(to, &message) => {
                self.counts.restarted += 1;
                let FrameMessage::Sync { ballot, .. } = &message else {
                    unreachable!()
                };
                let voter = &mut self.voters[to];
                voter.leave();
                let label = voter.promise().synced;
                voter.write_promise(*ballot, label);
                self.on_frame(from, to, message);
            }
            Said::Say(say) if self.voters[to].in_frames() => {
                let machine = self.voters[to].machine.as_mut().unwrap();
                machine.receive(replica(from), incarnation(), say);
                self.end_turn(to);
            }
            Said::Say(Say::Campaign(at)) => {
                let promise = self.voters[to].promise();
                if above(at, promise.promised) {
                    self.promise(to, at);
                } else if at != promise.promised || at == promise.synced {
                    return;
                }
                let report = FrameMessage::Report {
                    ballot: at,
                    replica: replica(to),
                    store: StoreInstanceId([9; 16]),
                    label: self.voters[to].promise().synced,
                    executed: position(self.voters[to].executed.len()),
                    heard: position(self.voters[to].executed.len()),
                    log: None,
                };
                self.send(to, from, Said::Say(Say::Frame(report)));
                let records = self.records(to, at);
                self.send(to, from, records);
            }
            Said::Say(Say::Frame(message)) => self.on_frame(from, to, message),
            Said::Say(Say::ByCommand(_)) => unreachable!("nobody asks for it here"),
            Said::Records { ballot, .. } => self.heard(to, from, ballot, said),
            Said::ByCommand { ballot, log } => self.on_command_order(to, ballot, log),
        }
    }

    /// Whether it is a Sync, for a voter in a frame ballot, whose log starts
    /// elsewhere than the voter's.
    fn starts_elsewhere(&self, v: usize, message: &FrameMessage) -> bool {
        let machine = self.voters[v].machine.as_ref().filter(|m| !m.is_crossing());
        match (machine, message) {
            (Some(machine), FrameMessage::Sync { ballot, start, .. }) => {
                *start != machine.start() && !above(machine.promised(), *ballot)
            }
            _ => false,
        }
    }

    /// A message of frame ballots at a voter that isn't in one yet.
    fn on_frame(&mut self, from: usize, v: usize, message: FrameMessage) {
        if let FrameMessage::Report {
            ballot,
            log: Some(_),
            ..
        } = message
            && self.voters[v].stands.is_some()
        {
            self.heard(v, from, ballot, Said::Say(Say::Frame(message)));
            return;
        }
        if let FrameMessage::Sync { ballot, start, .. } = &message {
            let promise = self.voters[v].promise();
            if above(promise.promised, *ballot) || !above(*ballot, promise.synced) {
                return;
            }
            if above(*ballot, promise.promised) {
                self.promise(v, *ballot);
            }
            self.enter(v, *start);
        }
        if let Some(machine) = &mut self.voters[v].machine {
            let was = machine.is_crossing();
            machine.receive(replica(from), incarnation(), Say::Frame(message));
            if was && !machine.is_crossing() {
                self.counts.crossed += 1;
                self.counts.past_the_start +=
                    usize::from(machine.start().position < position(self.voters[v].executed.len()));
            }
            self.end_turn(v);
        }
    }

    /// Has the voter on its way to a log that starts there, if it isn't already.
    fn enter(&mut self, v: usize, from: Place) {
        if self.voters[v].machine.as_ref().map(Machine::start) != Some(from) {
            self.voters[v].leave();
            self.cross(v, from);
        }
    }

    /// A voter on its way that hears of a higher ballot is again what its store says.
    fn turn_back(&mut self, v: usize) {
        let n = self.voters.len();
        let voter = &mut self.voters[v];
        if voter.machine.as_ref().is_some_and(Machine::is_crossing) {
            voter.leave();
            voter.machine = boot(v, n, &voter.disk, &voter.executed, self.limits);
        }
    }

    fn cross(&mut self, v: usize, from: Place) {
        let through = usize::try_from(from.position.get()).unwrap();
        self.catch_up(v, through);
        let n = self.voters.len();
        let voter = &mut self.voters[v];
        let PromiseRecordV1 { promised, synced } = voter.promise();
        let domain = domain(v, n, from, self.limits);
        let past = voter.executed[through..].to_vec();
        let (rows, staged) = (names(&voter.disk), staged(&voter.disk));
        voter.machine = Some(Machine::cross(domain, synced, promised, past, rows, staged).unwrap());
    }

    /// A report for a candidate that isn't in a frame ballot.
    fn heard(&mut self, v: usize, from: usize, of: Ballot, said: Said) {
        let majority = self.majority();
        let Some((ballot, heard)) = self.voters[v].stands.as_mut().filter(|(b, _)| *b == of) else {
            // It went by the log, and more reports come.
            if let (Some(machine), Said::Say(say)) = (&mut self.voters[v].machine, said) {
                machine.receive(replica(from), incarnation(), say);
                self.end_turn(v);
            }
            return;
        };
        let ballot = *ballot;
        heard.insert(from, said);
        if heard.len() < majority {
            return;
        }
        let heard = heard.clone();
        self.voters[v].stands = None;
        let label = |said: &Said| match said {
            Said::Say(Say::Frame(FrameMessage::Report { label, .. }))
            | Said::Records { label, .. } => *label,
            _ => unreachable!(),
        };
        let newest = heard
            .values()
            .map(label)
            .max_by_key(|b| (b.number, b.leader))
            .unwrap();
        let of_log = heard.values().find_map(|said| match said {
            Said::Say(Say::Frame(FrameMessage::Report {
                label,
                log: Some(log),
                ..
            })) if *label == newest => Some(log.start),
            _ => None,
        });
        if let Some(from) = of_log {
            self.counts.stood += 1;
            self.cross(v, from);
            let machine = self.voters[v].machine.as_mut().unwrap();
            machine.stand();
            for (w, said) in heard {
                let say = match said {
                    Said::Say(say) => say,
                    Said::Records {
                        ballot,
                        label,
                        executed,
                        ..
                    } => Say::Frame(FrameMessage::Report {
                        ballot,
                        replica: replica(w),
                        store: StoreInstanceId([9; 16]),
                        label,
                        executed: position(executed),
                        heard: position(executed),
                        log: None,
                    }),
                    Said::ByCommand { .. } => unreachable!(),
                };
                machine.receive(replica(w), incarnation(), say);
            }
            self.end_turn(v);
            return;
        }
        // The newest label is a per-command ballot.
        let far = |said: &Said| match said {
            Said::Records { executed, .. } => *executed,
            Said::Say(Say::Frame(FrameMessage::Report { executed, .. })) => {
                usize::try_from(executed.get()).unwrap()
            }
            _ => 0,
        };
        let furthest = heard.values().map(far).max().unwrap();
        self.catch_up(v, furthest);
        let executed = self.voters[v].executed.clone();
        let accepted = heard.values().filter_map(|said| match said {
            Said::Records { label, log, .. } if *label == newest => Some(log.clone()),
            _ => None,
        });
        let mut order = accepted.max_by_key(Vec::len).unwrap();
        if order.len() < executed.len() {
            order.clone_from(&executed);
        }
        assert_eq!(
            order[..executed.len()],
            executed[..],
            "seed {}: no layout",
            self.seed
        );
        if self.rng.below(3) > 0 {
            self.counts.first += 1;
            self.cross(v, start(executed.len()));
            let machine = self.voters[v].machine.as_mut().unwrap();
            let rest = order.split_off(executed.len());
            let counted = heard.keys().map(|w| {
                let store = StoreInstanceId([9; 16]);
                (
                    replica(*w),
                    CountedStore {
                        incarnation: incarnation(),
                        store,
                    },
                )
            });
            assert!(machine.bind_first(newest, rest, counted.collect()));
            self.end_turn(v);
        } else {
            let voter = &mut self.voters[v];
            voter.write_promise(ballot, ballot);
            voter.accepted.clone_from(&order);
            voter.leads = Some((ballot, order.clone()));
            let mut votes = vec![0; self.voters.len()];
            votes[v] = order.len();
            self.votes.insert(ballot.number, votes);
            self.orders.insert(ballot.number, order.clone());
            self.tell(v, &Said::ByCommand { ballot, log: order });
        }
    }

    /// The order of a per-command ballot: its Sync, or what it proposed since.
    fn on_command_order(&mut self, v: usize, at: Ballot, log: Vec<LogEntry>) {
        let promise = {
            let voter = &self.voters[v];
            match &voter.machine {
                Some(machine) if !machine.is_crossing() => machine.promised(),
                _ => voter.promise().promised,
            }
        };
        if above(promise, at) {
            return;
        }
        let back = self.voters[v].in_frames();
        let voter = &mut self.voters[v];
        let same = voter.executed.len().min(log.len());
        if voter.executed[..same] != log[..same] {
            self.counts.refused += 1;
            return;
        }
        self.counts.back += usize::from(back);
        // Its journal gets what it was given before it goes back.
        voter.leave();
        voter.leads = None;
        voter.stands = None;
        voter.write_promise(at, at);
        if log.len() >= voter.accepted.len() || self.votes[&at.number][v] == 0 {
            voter.accepted.clone_from(&log);
        }
        let votes = &mut self.votes.get_mut(&at.number).unwrap()[v];
        *votes = log.len().max(*votes);
        self.learn(at);
    }

    fn propose(&mut self, v: usize) {
        let entry = command(self.next_command);
        self.next_command += 1;
        let voter = &mut self.voters[v];
        if let Some(machine) = &mut voter.machine {
            let _ = machine.propose(entry);
            self.end_turn(v);
        } else if let Some((ballot, log)) = &mut voter.leads {
            log.push(entry);
            let (ballot, log) = (*ballot, log.clone());
            voter.accepted.clone_from(&log);
            self.orders.insert(ballot.number, log.clone());
            self.votes.get_mut(&ballot.number).unwrap()[v] = log.len();
            self.learn(ballot);
            self.tell(v, &Said::ByCommand { ballot, log });
        }
    }

    /// Any start of what was on its way reached the disk, and the promise row says
    /// what the voter is.
    fn crash(&mut self, v: usize) {
        let n = self.voters.len();
        let crossing = self.voters[v].machine.is_some();
        for _ in 0..self.rng.below(self.voters[v].batches.len() + 1) {
            self.voters[v].land();
        }
        let voter = &mut self.voters[v];
        voter.batches.clear();
        voter.leads = None;
        voter.stands = None;
        voter.machine = boot(v, n, &voter.disk, &voter.executed, self.limits);
        self.counts.interrupted += usize::from(crossing && voter.machine.is_none());
        self.end_turn(v);
    }

    fn tick(&mut self, v: usize) {
        let voter = &mut self.voters[v];
        if let Some(machine) = &mut voter.machine {
            machine.tick();
            self.end_turn(v);
        } else if let Some((ballot, _)) = &voter.stands {
            let say = Said::Say(Say::Campaign(*ballot));
            self.tell(v, &say);
        } else if let Some((ballot, log)) = &voter.leads {
            let order = Said::ByCommand {
                ballot: *ballot,
                log: log.clone(),
            };
            self.tell(v, &order);
        }
    }

    fn step(&mut self) {
        let n = self.voters.len();
        let (v, w) = (self.rng.below(n), self.rng.below(n));
        match self.rng.below(100) {
            0..=9 => self.propose(v),
            10..=34 => self.work(v),
            35..=79 => self.deliver(v, w),
            80..=84 => {
                self.links.entry((v, w)).or_default().pop_front();
            }
            85..=92 => self.tick(v),
            93..=94 => self.campaign(v),
            95..=97 if self.seed % 4 < 2 => self.campaign(v),
            _ if self.rng.below(2) == 0 => self.crash(v),
            _ => {}
        }
        self.count_votes();
    }

    /// No store has a row of a log that its voter left.
    fn nothing_is_left(&self) {
        for (v, voter) in self.voters.iter().enumerate() {
            let start = voter.machine.as_ref().unwrap().start().position;
            let before = names(&voter.disk).iter().any(|(after, ..)| *after < start);
            let staged = staged(&voter.disk);
            assert!(
                !before && staged.is_empty(),
                "seed {}: {v} has {staged:?}",
                self.seed
            );
        }
    }

    /// Nothing is lost any more. Voters stand in turn until one leads in frames
    /// with everybody behind it.
    fn settle(&mut self) {
        let n = self.voters.len();
        for round in 0..40 {
            // Who leads a frame ballot goes on: a new one has a voter that is far
            // behind begin again.
            let leads = |v: &usize| {
                let machine = self.voters[*v].machine.as_ref();
                machine.is_some_and(|m| m.leads().is_some())
            };
            let highest = (0..n)
                .filter(leads)
                .max_by_key(|v| self.voters[*v].promise().promised.number);
            let leader = highest.filter(|_| round % 8 != 0).unwrap_or(round % n);
            if highest != Some(leader) || round % 8 == 0 {
                self.campaign(leader);
            }
            for _ in 0..12 {
                for v in 0..n {
                    self.tick(v);
                    for w in 0..n {
                        for _ in 0..self.links.get(&(v, w)).map_or(0, VecDeque::len) {
                            self.deliver(v, w);
                        }
                    }
                    while !self.voters[v].batches.is_empty() {
                        self.work(v);
                    }
                    self.work(v);
                    self.count_votes();
                }
                self.propose(leader);
            }
            let all = self.decided.len();
            let machine = self.voters[leader].machine.as_ref();
            let done = machine.and_then(Machine::leads).is_some_and(|ballot| {
                self.voters.iter().all(|x| {
                    let there = |m: &Machine| m.label() == ballot && m.promised() == ballot;
                    x.in_frames()
                        && x.machine.as_ref().is_some_and(there)
                        && x.executed.len() + 3 >= all
                })
            });
            if done {
                let once: BTreeSet<_> = self.decided.iter().map(|e| e.entry().command).collect();
                assert_eq!(once.len(), all, "seed {}: a command twice", self.seed);
                self.nothing_is_left();
                return;
            }
        }
        panic!("seed {}: no frame ballot that all follow", self.seed);
    }
}

/// What its entries rows are: where each starts, how many it has, and their ballot.
fn names(disk: &Disk) -> Vec<(ExecutionPosition, usize, Option<Ballot>)> {
    let rows = disk.entries_rows();
    rows.map(|(after, row)| (after, row.entries.len(), row.accepted))
        .collect()
}

/// The frame ballot that a store is in, where its log starts, and what it accepted
/// there.
fn accepted(disk: &Disk) -> Option<(Ballot, usize, Vec<LogEntry>)> {
    let synced = decode_promise(&disk[&promise_key(epoch())]).unwrap().synced;
    let (row, restored) = log_of(disk).filter(|(row, _)| row.label == synced)?;
    let mut log = disk.first(restored.log.gone());
    log.extend(restored.entries);
    log.truncate(restored.accepted);
    let start = usize::try_from(row.start.position.get()).unwrap();
    Some((row.label, start, log))
}

/// Its log row, and the log.
fn log_of(disk: &Disk) -> Option<(LogRowV1, Restored)> {
    let row = decode_log(disk.get(&log_key(epoch()))?).unwrap();
    let restored = disk.restored(&row);
    Some((row, restored))
}

fn staged(disk: &Rows) -> Vec<(Ballot, ExecutionPosition)> {
    disk.keys().filter_map(|key| staged_position(key)).collect()
}

fn boot(v: usize, n: usize, disk: &Disk, executed: &[LogEntry], limits: Limits) -> Option<Machine> {
    let promise = decode_promise(&disk[&promise_key(epoch())]).unwrap();
    let (row, restored) = log_of(disk).filter(|(row, _)| row.label == promise.synced)?;
    let domain = domain(v, n, row.start, limits);
    // On its way to another log it may have executed what this one doesn't have.
    let start = usize::try_from(row.from.position.get()).unwrap();
    let both = executed[start..].iter().zip(&restored.entries);
    let agreed = start + both.take_while(|(a, b)| a == b).count();
    assert!(agreed == executed.len() || above(promise.promised, row.label));
    let executed = agreed;
    let state = format!(
        "{v}: promise {promise:?} log {row:?} executed {executed} rows {:?} staged {:?}",
        names(disk),
        staged(disk),
    );
    let (promised, executed) = (promise.promised, position(executed));
    let machine = Machine::resume(
        domain,
        promised,
        executed,
        restored,
        names(disk),
        staged(disk),
    );
    Some(machine.unwrap_or_else(|e| panic!("{e:?}: {state}")))
}

#[test]
fn a_running_domain_goes_over_to_frames() {
    let runs = std::env::var("FRAME_RUNS").map_or(1_000, |n| n.parse().unwrap());
    let from = std::env::var("FRAME_FROM").map_or(1, |n| n.parse().unwrap());
    let mut all = Counts::default();
    for seed in from..from + runs {
        if std::env::var_os("FRAME_SEED").is_some() {
            println!("seed {seed}");
        }
        let mut sim = Sim::new(if seed % 3 == 0 { 5 } else { 3 }, seed);
        for _ in 0..400 {
            sim.step();
        }
        sim.settle();
        let of = sim.counts;
        all.crossed += of.crossed;
        all.past_the_start += of.past_the_start;
        all.first += of.first;
        all.stood += of.stood;
        all.back += of.back;
        all.interrupted += of.interrupted;
        all.caught_up += of.caught_up;
        all.refused += of.refused;
        all.restarted += of.restarted;
        all.unheard += of.unheard;
        all.dropped += of.dropped;
        all.older += of.older;
    }
    println!("{all:?}");
    assert!(all.unheard > 0 && all.dropped > 0 && all.older > 0);
    assert!(all.past_the_start > 0 && all.stood > 0 && all.back > 0 && all.interrupted > 0);
}

fn small(v: usize) -> Domain {
    domain(v, 3, start(3), Limits::default())
}

/// All that it has to say, with its journal keeping up.
fn say(machine: &mut Machine) -> Vec<Say> {
    let mut said = Vec::new();
    loop {
        let Turn { batches, sends } = machine.turn();
        said.extend(sends.into_iter().map(|send| send.say));
        let Some(last) = batches.last() else {
            return said;
        };
        machine.durable(last.id);
    }
}

fn is_sync(say: &Say) -> bool {
    matches!(say, Say::Frame(FrameMessage::Sync { .. }))
}

fn report(ballot: Ballot, from: usize, label: Ballot) -> Say {
    Say::Frame(FrameMessage::Report {
        ballot,
        replica: replica(from),
        store: StoreInstanceId([9; 16]),
        label,
        executed: position(3),
        heard: position(3),
        log: None,
    })
}

/// A voter whose frame ballot no majority installed stands. It leads if the others
/// have older labels alone. If one has a newer label, by command, what is decided
/// may be in that voter's records only, so it gives up.
#[test]
fn a_newer_ballot_by_command_is_not_passed_over() {
    for (label, leads) in [(ballot(1, 1), true), (ballot(3, 1), false)] {
        let mut machine = Machine::new(small(0), ballot(2, 0), true).unwrap();
        say(&mut machine);
        machine.propose(command(1)).unwrap();
        say(&mut machine);
        machine.campaign(ballot(4, 0));
        say(&mut machine);
        machine.receive(replica(1), incarnation(), report(ballot(4, 0), 1, label));
        assert_eq!(say(&mut machine).iter().any(is_sync), leads);
        assert_eq!(machine.leads().is_some(), leads);
        assert_eq!(machine.fault(), None);
    }
}

fn on_its_way(v: usize, past: Vec<LogEntry>) -> Machine {
    let (label, promised) = (ballot(1, 0), ballot(2, 0));
    Machine::cross(small(v), label, promised, past, [], []).unwrap()
}

/// Two logs that start at different positions have different digests at one position,
/// with the same commands before it. The frontier of the ballot that a voter left can
/// come after its step, and that of a newer one before its Sync (Astra on #506).
#[test]
fn a_frontier_of_a_log_that_starts_elsewhere_is_passed_over() {
    let (old, new) = (ballot(2, 0), ballot(3, 1));
    let place = |from: usize, last: u64| start(from).after(&[command(last)]).unwrap();
    // It executed command 4, and is in a log that starts before it, or after.
    for (from, past) in [(4, vec![]), (3, vec![command(4)])] {
        let mut machine = Machine::cross(
            domain(2, 3, start(from), Limits::default()),
            ballot(1, 0),
            new,
            past,
            [],
            [],
        )
        .unwrap();
        let sync = FrameMessage::Sync {
            ballot: new,
            start: start(from),
            source: ballot(1, 0),
            through: if from == 4 { start(4) } else { place(3, 4) },
            counted: BTreeMap::new(),
        };
        machine.receive(replica(1), incarnation(), Say::Frame(sync));
        say(&mut machine);
        assert_eq!(machine.label(), new);
        let (ballot, start, through) = if from == 4 {
            (old, position(3), place(3, 4))
        } else {
            (ballot(4, 0), position(4), start(4))
        };
        let far = FrameMessage::Decided {
            ballot,
            start,
            through,
        };
        machine.receive(replica(0), incarnation(), Say::Frame(far));
        assert!(!say(&mut machine).iter().any(|_| true));
        assert_eq!(machine.fault(), None, "from {from}");
        // Of a log that starts where its own does, one that denies what it knows to
        // be decided still stops it.
        let denies = FrameMessage::Decided {
            ballot,
            start: position(from),
            through: Place {
                digest: Digest32([7; 32]),
                ..machine.start()
            },
        };
        machine.receive(replica(0), incarnation(), Say::Frame(denies));
        assert_eq!(machine.fault(), Some(&Fault::Decided), "from {from}");
    }
}

/// Only its candidate binds a first ballot, once, and with nothing executed past
/// the start.
#[test]
fn a_first_ballot_is_its_candidates() {
    let bind =
        |machine: &mut Machine| machine.bind_first(ballot(1, 0), vec![command(1)], BTreeMap::new());
    assert!(!bind(&mut on_its_way(1, vec![])));
    assert!(!bind(&mut on_its_way(0, vec![command(1)])));
    let mut machine = on_its_way(0, vec![]);
    assert!(bind(&mut machine) && !bind(&mut machine) && !machine.is_crossing());
    say(&mut machine);
    assert_eq!(machine.leads(), Some(ballot(2, 0)));
    // Those would be its log still.
    let left = |of| [(of, position(3))];
    let cross =
        |staged| Machine::cross(small(0), ballot(1, 0), ballot(2, 0), vec![], [], staged).is_ok();
    assert!(cross(left(ballot(0, 1))) && !cross(left(ballot(1, 0))));
    let not_above = Machine::cross(small(0), ballot(2, 0), ballot(2, 0), vec![], [], []);
    assert!(not_above.is_err());
}

/// A voter on its way is the voter that it was: it promises nothing here, and
/// refuses a log that denies what it executed.
#[test]
fn a_voter_on_its_way_takes_only_the_sync_that_agrees() {
    let mut leader = on_its_way(0, vec![]);
    assert!(leader.bind_first(ballot(1, 0), vec![command(1)], BTreeMap::new()));
    let mut said = say(&mut leader);
    leader.tick();
    said.extend(say(&mut leader));
    let sync = said.into_iter().find(is_sync).unwrap();
    for (executed, takes) in [(1, true), (2, false)] {
        let mut voter = on_its_way(1, vec![command(executed)]);
        voter.receive(replica(2), incarnation(), Say::Campaign(ballot(5, 2)));
        assert_eq!(voter.promised(), ballot(2, 0));
        voter.receive(replica(0), incarnation(), sync.clone());
        for _ in 0..8 {
            for say in say(&mut voter) {
                leader.receive(replica(1), incarnation(), say);
            }
            for say in say(&mut leader) {
                voter.receive(replica(0), incarnation(), say);
            }
        }
        assert_eq!(voter.is_crossing(), !takes);
    }
}
