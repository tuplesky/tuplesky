//! TIP-0003's rules as code (F1): cases of each rule, and runs of whole
//! domains that lose messages, voters' memories and leaders.
use coord_consensus::frames::count::VoteCount;
use coord_consensus::frames::select::{Said, Selection, select, top};
use coord_consensus::frames::voter::{Refusal, Report, VoterLog};
use coord_consensus::frames::{END_ADMISSION, Entry, FrameLog};
use coord_types::CommandId;
use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::{Ballot, ConfigurationEpoch, ReplicaId};

const START: Digest32 = Digest32([7; 32]);

fn entry(command: u8, admission: u8) -> Entry {
    Entry {
        command: CommandId(Digest32([command; 32])),
        admission: Digest32([admission; 32]),
    }
}

fn entries(commands: &[u8]) -> Vec<Entry> {
    commands.iter().map(|c| entry(*c, 0)).collect()
}

fn digest(commands: &[u8]) -> Digest32 {
    let mut log = FrameLog::new(START);
    log.append(&entries(commands), 0);
    log.digest_at(commands.len()).unwrap()
}

fn ballot(number: u64, leader: u8) -> Ballot {
    Ballot {
        epoch: ConfigurationEpoch::new(1).unwrap(),
        number,
        leader: ReplicaId([leader; 16]),
    }
}

/// A follower of the first ballot, 1 of voter 0.
fn follower(accepted: &[u8], tail: &[u8]) -> VoterLog {
    let first = ballot(1, 0);
    let mut voter = VoterLog::new(START, first, false);
    voter
        .take_frame(&first, 0, &START, &entries(accepted))
        .unwrap();
    for command in tail {
        voter.pre_accept(&first, entry(*command, 0)).unwrap();
    }
    voter
}

fn commands(voter: &VoterLog) -> Vec<u8> {
    let log = voter.log().entries();
    log.iter().map(|e| e.command.0.0[0]).collect()
}

#[test]
fn a_leader_proposes_a_command_once_and_votes_for_what_is_durable() {
    let first = ballot(1, 0);
    let mut leader = VoterLog::new(START, first, true);
    assert_eq!(leader.propose(&first, entry(1, 0)), Ok(1));
    assert_eq!(leader.propose(&first, entry(2, 0)), Ok(2));
    // Under other admission facts it is the same command still.
    assert_eq!(leader.propose(&first, entry(1, 9)), Err(Refusal::Known));
    assert_eq!(
        leader.propose(&ballot(2, 0), entry(3, 0)),
        Err(Refusal::Ballot)
    );
    assert_eq!(leader.report().unwrap_err(), Refusal::NotDurable);
    assert!(leader.journaled(1));
    assert!(!leader.journaled(0) && !leader.journaled(3));
    // What was not durable is gone, and so is its lead.
    assert!(leader.restart(0));
    assert_eq!(commands(&leader), [1]);
    assert_eq!(leader.propose(&first, entry(3, 0)), Err(Refusal::Leads));
    assert!(!leader.journaled(1));
}

#[test]
fn a_frame_is_compared_at_the_last_position_both_have() {
    let first = ballot(1, 0);
    let mut voter = follower(&[1, 2], &[]);
    // Past the end, and off the log though the two agree where it starts.
    let gap = voter.take_frame(&first, 3, &digest(&[1, 2, 3]), &entries(&[4]));
    assert_eq!(gap, Err(Refusal::Gap));
    let off = voter.take_frame(&first, 1, &digest(&[1]), &entries(&[9, 3]));
    assert_eq!(off, Err(Refusal::Differs));
    assert_eq!(commands(&voter), [1, 2]);
    // One that overlaps, and one again.
    let next = voter.take_frame(&first, 1, &digest(&[1]), &entries(&[2, 3]));
    assert_eq!(next, Ok(3));
    let again = voter.take_frame(&first, 0, &START, &entries(&[1]));
    assert_eq!(again, Ok(1));
    assert_eq!((voter.accepted(), commands(&voter)), (3, vec![1, 2, 3]));
}

#[test]
fn a_tail_stays_past_a_frame_that_agrees_with_it_and_goes_whole_otherwise() {
    let first = ballot(1, 0);
    let mut voter = follower(&[1], &[2, 3]);
    assert_eq!(
        voter.pre_accept(&first, entry(2, 5)),
        Err(Refusal::Known),
        "the tail has it under other facts"
    );
    voter
        .take_frame(&first, 1, &digest(&[1]), &entries(&[2]))
        .unwrap();
    assert_eq!((voter.accepted(), commands(&voter)), (2, vec![1, 2, 3]));
    voter
        .take_frame(&first, 2, &digest(&[1, 2]), &entries(&[4]))
        .unwrap();
    assert_eq!((voter.accepted(), commands(&voter)), (3, vec![1, 2, 4]));
    // Other admission facts disagree as another command does.
    let mut voter = follower(&[1], &[2, 3]);
    voter
        .take_frame(&first, 1, &digest(&[1]), &[entry(2, 5)])
        .unwrap();
    assert_eq!(voter.log().entries(), [entry(1, 0), entry(2, 5)]);
}

#[test]
fn a_decision_moves_the_log_and_ends_a_lead_that_lacked_it() {
    // A frontier alone, within the log.
    let mut voter = follower(&[1, 2], &[3]);
    assert_eq!(voter.learn(2, &digest(&[1, 2]), &[]), Ok(true));
    assert_eq!(voter.decided(), 2);
    // Into the tail, then past it.
    assert_eq!(voter.learn(3, &digest(&[1, 2, 3]), &[]), Ok(false));
    assert_eq!((voter.accepted(), voter.decided()), (3, 3));
    let past = voter.learn(2, &digest(&[1, 2]), &entries(&[3, 4]));
    assert_eq!((past, voter.decided()), (Ok(false), 4));
    // A frontier it cannot place, and a decision that denies one.
    assert_eq!(voter.learn(9, &START, &[]), Err(Refusal::Gap));
    let denied = voter.learn(3, &digest(&[1, 2, 3]), &entries(&[5]));
    assert_eq!(denied, Err(Refusal::Decided));

    // A leader whose log lacks a decision.
    let first = ballot(1, 0);
    let mut leader = VoterLog::new(START, first, true);
    leader.propose(&first, entry(1, 0)).unwrap();
    leader.propose(&first, entry(2, 0)).unwrap();
    let other = leader.learn(2, &digest(&[1, 3]), &[]);
    assert_eq!(other, Err(Refusal::Differs), "it needs the entries");
    assert_eq!(leader.learn(0, &START, &entries(&[1, 3])), Ok(false));
    assert!(!leader.leads());
    assert_eq!((commands(&leader), leader.decided()), (vec![1, 3], 2));
}

#[test]
fn a_promise_ends_votes_below_it() {
    let first = ballot(1, 0);
    let mut voter = follower(&[1], &[2]);
    let next = ballot(2, 1);
    let report = voter.promise(&next).unwrap();
    assert_eq!((report.label, report.accepted), (first, 1));
    assert_eq!(report.digest, digest(&[1]));
    assert_eq!(report.tail, [digest(&[1, 2])]);
    assert_eq!(voter.promise(&next).unwrap_err(), Refusal::Ballot);
    let frame = voter.take_frame(&first, 1, &digest(&[1]), &entries(&[2]));
    assert_eq!(frame, Err(Refusal::Ballot));
    assert_eq!(voter.pre_accept(&first, entry(3, 0)), Err(Refusal::Ballot));
    // Nor at the new one before it has the Sync.
    assert_eq!(voter.pre_accept(&next, entry(3, 0)), Err(Refusal::Ballot));
}

#[test]
fn a_sync_replaces_all_but_what_is_decided() {
    let next = ballot(2, 1);
    let mut voter = follower(&[1, 2, 3], &[4]);
    voter.learn(2, &digest(&[1, 2]), &[]).unwrap();
    let early = voter.install(&next, 0, &START, &entries(&[1]));
    assert_eq!(early, Err(Refusal::Ballot), "it promised nothing");
    voter.promise(&next).unwrap();
    // What denies a decision stops the voter only if it is one itself. A late
    // candidate's Sync does not, and its selection makes it give up, though
    // they go as far as the decision or further.
    for end in [2, 3] {
        let denies = &entries(&[9, 3])[..end - 1];
        let mut one = voter.clone();
        let sync = one.install(&next, 1, &digest(&[1]), denies);
        assert_eq!(sync, Err(Refusal::Behind));
        assert!(one.promise(&ballot(3, 2)).is_ok(), "it goes on");
        let mut one = voter.clone();
        let bound = one.bind(&next, 1, &digest(&[1]), denies);
        assert_eq!((bound, one.leads()), (Err(Refusal::Behind), false));
        let mut one = voter.clone();
        let learned = one.learn(1, &digest(&[1]), denies);
        assert_eq!(learned, Err(Refusal::Decided));
    }
    let far = voter.install(&next, 3, &digest(&[1, 2, 9]), &entries(&[5]));
    assert_eq!(far, Err(Refusal::Differs));
    // The Sync's end is acknowledged, not what the voter knows beyond it.
    let mut short = voter.clone();
    assert_eq!(short.install(&next, 0, &START, &entries(&[1])), Ok(1));
    assert_eq!((commands(&short), short.decided()), (vec![1, 2], 2));
    let whole = voter.install(&next, 2, &digest(&[1, 2]), &entries(&[8]));
    assert_eq!((whole, commands(&voter)), (Ok(3), vec![1, 2, 8]));
    assert!(voter.follows(&next) && !voter.leads());

    // A candidate that knows more than it selected gives up.
    let mut candidate = follower(&[1, 2], &[]);
    candidate.learn(2, &digest(&[1, 2]), &[]).unwrap();
    candidate.promise(&next).unwrap();
    let behind = candidate.bind(&next, 0, &START, &entries(&[1]));
    assert_eq!(behind, Err(Refusal::Behind));
    assert_eq!(candidate.bind(&next, 2, &digest(&[1, 2]), &[]), Ok(2));
    assert!(candidate.leads());
}

#[test]
fn a_restarted_voter_never_knows_more_than_its_journal() {
    let first = ballot(1, 0);
    let mut leader = VoterLog::new(START, first, true);
    leader.propose(&first, entry(1, 0)).unwrap();
    leader.propose(&first, entry(2, 0)).unwrap();
    leader.journaled(1);
    // A majority decided both without its disk.
    leader.learn(2, &digest(&[1, 2]), &[]).unwrap();
    assert!(!leader.restart(2) && leader.leads());
    assert!(leader.restart(1));
    assert_eq!((commands(&leader), leader.decided()), (vec![1], 1));
}

#[test]
fn a_majority_or_the_whole_fast_set_decides() {
    let mut log = FrameLog::new(START);
    log.append(&entries(&[1, 2, 3, 4]), 0);
    let mut votes = VoteCount::new(0, vec![true, true, true, false, false]).unwrap();
    assert!(VoteCount::new(5, vec![true; 5]).is_none());
    // The fast set has the leader, and is a majority.
    assert!(VoteCount::new(0, vec![false; 3]).is_none());
    assert!(VoteCount::new(0, vec![false, true, true]).is_none());
    assert!(VoteCount::new(0, vec![true, true, false, false]).is_none());
    votes.accept(1, 3);
    votes.accept(3, 2);
    assert_eq!(votes.frontier(&log, 0), 0);
    votes.accept(4, 4);
    assert_eq!(votes.frontier(&log, 0), 2, "three of five have two");

    // Votes for another log, then for this one, at positions 3 and 4.
    votes.vote(1, 4, digest(&[1, 2, 3, 9]));
    votes.vote(1, 4, digest(&[1, 2, 3, 4]));
    votes.vote(2, 3, digest(&[1, 2, 9]));
    votes.vote(2, 4, digest(&[1, 2, 9, 4]));
    votes.accept(0, 4);
    assert_eq!(votes.frontier(&log, 0), 3, "the leader makes a majority");
    votes.vote(2, 4, digest(&[1, 2, 3, 4]));
    assert_eq!(votes.frontier(&log, 0), 4);
    // Two of four are no majority.
    let mut even = VoteCount::new(0, vec![true, true, true, false]).unwrap();
    even.accept(0, 1);
    even.accept(3, 1);
    assert_eq!(even.frontier(&log, 0), 0);
    even.accept(1, 1);
    assert_eq!(even.frontier(&log, 0), 1);
    // Not without the leader's own disk.
    let mut votes = VoteCount::new(0, vec![true, true, false]).unwrap();
    votes.vote(1, 1, digest(&[1]));
    votes.vote(0, 1, digest(&[1]));
    assert_eq!(votes.frontier(&log, 0), 0);
    votes.accept(0, 1);
    assert_eq!(votes.frontier(&log, 0), 1);
    // Votes that are done with go, and others stay.
    votes.vote(1, 2, digest(&[1, 2]));
    votes.settle(1);
    votes.accept(0, 2);
    assert_eq!(votes.frontier(&log, 1), 2);
    // A vote that comes late or twice loses none that count.
    votes.vote(1, 1, digest(&[1]));
    assert_eq!(votes.frontier(&log, 1), 2);
    votes.accept(1, 2);
    votes.vote(1, 3, digest(&[1, 2, 3]));
    votes.vote(1, 2, digest(&[1, 9]));
    votes.accept(0, 3);
    assert_eq!(votes.frontier(&log, 1), 3);
}

fn said(voter: usize, report: Report) -> Said {
    Said { voter, report }
}

#[test]
fn a_candidate_takes_the_newest_label_then_the_longest_then_a_tail() {
    let next = ballot(3, 2);
    let report = |mut voter: VoterLog| voter.promise(&next).unwrap();
    let older = follower(&[1, 9, 9, 9], &[]);
    let mut newer = follower(&[1], &[]);
    newer.promise(&ballot(2, 1)).unwrap();
    newer
        .install(&ballot(2, 1), 0, &START, &entries(&[1, 2]))
        .unwrap();
    let mut tailed = newer.clone();
    tailed.pre_accept(&ballot(2, 1), entry(3, 0)).unwrap();

    let reports = [
        said(0, report(older.clone())),
        said(1, report(newer.clone())),
    ];
    assert_eq!(top(&reports, 3), Some(1), "the longest has an older label");
    assert_eq!(top(&reports, 4), None, "two are no majority of four");
    let twice = [reports[0].clone(), reports[0].clone()];
    assert_eq!(top(&twice, 3), None);
    let holds = |holder, commands: &[u8]| Selection {
        holder,
        end: commands.len(),
        digest: digest(commands),
    };
    assert_eq!(select(&reports, 1, &[true; 3]), holds(1, &[1, 2]));

    let reports = [
        said(0, report(newer.clone())),
        said(2, report(tailed.clone())),
    ];
    assert_eq!(top(&reports, 3), Some(0));
    assert_eq!(select(&reports, 0, &[true; 3]), holds(1, &[1, 2, 3]));
    // A tail of no fast voter decides nothing.
    let fast = [true, true, false];
    assert_eq!(select(&reports, 0, &fast), holds(0, &[1, 2]));
    // Nor one that left the longest log.
    let mut longer = newer;
    longer
        .take_frame(&ballot(2, 1), 2, &digest(&[1, 2]), &entries(&[8]))
        .unwrap();
    let reports = [said(0, report(longer)), said(2, report(tailed))];
    assert_eq!(select(&reports, 0, &[true; 3]), holds(0, &[1, 2, 8]));
}

// ---- Whole domains ----

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % n as u64).unwrap()
    }
}

/// What there is of a ballot. Any message of it may come at any time, again, or
/// never.
struct Reign {
    ballot: Ballot,
    leader: usize,
    fast: Vec<bool>,
    said: Vec<Said>,
    sync: Option<Vec<Entry>>,
    /// The leader's log.
    log: FrameLog,
    votes: VoteCount,
    acked: Vec<usize>,
}

struct Domain {
    voters: Vec<VoterLog>,
    reigns: Vec<Reign>,
    /// Every decision there was: one log.
    decided: Vec<Entry>,
    fast: usize,
    slow: usize,
    takeovers: usize,
    /// Syncs refused, since a majority had gone on without them.
    late: usize,
}

impl Domain {
    fn new(n: usize, rng: &mut Rng) -> Self {
        let mut domain = Domain {
            voters: Vec::new(),
            reigns: Vec::new(),
            decided: Vec::new(),
            fast: 0,
            slow: 0,
            takeovers: 0,
            late: 0,
        };
        domain.reign(n, 0, rng);
        let first = domain.reigns[0].ballot;
        domain.reigns[0].sync = Some(Vec::new());
        domain.voters = (0..n)
            .map(|v| VoterLog::new(START, first, v == 0))
            .collect();
        domain
    }

    fn reign(&mut self, n: usize, leader: usize, rng: &mut Rng) {
        // The leader and enough others for a majority.
        let mut fast = vec![false; n];
        fast[leader] = true;
        while fast.iter().filter(|f| **f).count() <= n / 2 {
            fast[rng.below(n)] = true;
        }
        self.reigns.push(Reign {
            ballot: ballot(self.reigns.len() as u64 + 1, u8::try_from(leader).unwrap()),
            leader,
            votes: VoteCount::new(leader, fast.clone()).unwrap(),
            fast,
            acked: vec![0; n],
            said: Vec::new(),
            sync: None,
            log: FrameLog::new(START),
        });
    }

    /// Counts the ballot's votes. All that is decided is one log.
    fn count(&mut self, r: usize) -> usize {
        let reign = &mut self.reigns[r];
        let end = reign.votes.frontier(&reign.log, 0);
        let log = &reign.log.entries()[..end];
        let both = end.min(self.decided.len());
        assert_eq!(log[..both], self.decided[..both], "two decisions differ");
        if end > both {
            self.decided = log.to_vec();
        }
        end
    }

    fn step(&mut self, rng: &mut Rng, crash: bool) {
        let n = self.voters.len();
        let v = rng.below(n);
        // Mostly the last ballot, at times an older one.
        let last = self.reigns.len() - 1;
        let r = last - rng.below(rng.0 as usize % 3 + 1).min(last);
        let number = self.reigns[r].ballot;
        let leader = self.reigns[r].leader;
        match rng.below(if crash { 16 } else { 14 }) {
            0..=2 => {
                let command = entry(u8::try_from(rng.below(40)).unwrap(), 0);
                if self.voters[leader].propose(&number, command).is_ok() {
                    self.reigns[r].log.push(command);
                }
            }
            3 | 4 => {
                let voter = &mut self.voters[leader];
                let end = voter.accepted() - rng.below(2).min(voter.accepted());
                if voter.follows(&number) && voter.journaled(end) {
                    self.reigns[r].accept(leader, end);
                }
            }
            5..=7 if v != leader && self.reigns[r].sync.is_some() => {
                let reign = &mut self.reigns[r];
                // Mostly what the voter lacks, at times any run of positions.
                let (from, end) = if rng.below(4) > 0 {
                    let from = self.voters[v].accepted().min(reign.log.len());
                    (from, reign.log.len())
                } else {
                    let from = rng.below(reign.log.len() + 1);
                    (from, from + rng.below(reign.log.len() - from + 1))
                };
                let before = reign.log.digest_at(from).unwrap();
                let frame = &reign.log.entries()[from..end];
                if let Ok(end) = self.voters[v].take_frame(&number, from, &before, frame) {
                    reign.accept(v, end);
                }
            }
            8 | 9 if v != leader && self.reigns[r].fast[v] => {
                // At times what the leader proposes next to it.
                let next = self.voters[v].log().len();
                let log = self.reigns[r].log.entries();
                let command = match log.get(next) {
                    Some(command) if rng.below(4) > 0 => *command,
                    _ => entry(u8::try_from(rng.below(40)).unwrap(), 0),
                };
                if let Ok((end, digest)) = self.voters[v].pre_accept(&number, command) {
                    self.reigns[r].votes.vote(v, end, digest);
                }
            }
            10 | 11 => {
                let before = self.decided.len();
                let end = self.count(r);
                if end > before {
                    let have = self.reigns[r].acked.iter().filter(|a| **a >= end);
                    if 2 * have.count() > n {
                        self.slow += 1;
                    } else {
                        self.fast += 1;
                    }
                }
                let from = self.voters[v].decided();
                if end > from {
                    let log = &self.reigns[r].log;
                    let before = log.digest_at(from).unwrap();
                    let learned = self.voters[v].learn(from, &before, &log.entries()[from..end]);
                    learned.expect("it goes on from what the voter knows");
                }
            }
            12 => {
                if last > 0 && self.reigns[last].sync.is_none() && rng.below(3) > 0 {
                    self.campaign(last, v);
                } else if self.reigns.len() < 12 && rng.below(4) == 0 {
                    self.reign(n, v, rng);
                }
            }
            13 => {
                let reign = &self.reigns[r];
                if v != leader
                    && let Some(sync) = &reign.sync
                {
                    match self.voters[v].install(&number, 0, &START, sync) {
                        Ok(end) => self.reigns[r].accept(v, end),
                        Err(Refusal::Ballot) => {}
                        // No fault, and the voter goes on.
                        Err(Refusal::Behind) => self.late += 1,
                        Err(other) => panic!("a Sync was refused as {other:?}"),
                    }
                }
            }
            14 | 15 => {
                let voter = &mut self.voters[v];
                let executed = rng.below(voter.decided() + 1);
                voter.restart(executed);
            }
            _ => {}
        }
    }

    /// A voter promises the candidate, which binds once it has a majority.
    fn campaign(&mut self, r: usize, v: usize) {
        let n = self.voters.len();
        let number = self.reigns[r].ballot;
        if let Ok(report) = self.voters[v].promise(&number) {
            self.reigns[r].said.push(said(v, report));
        }
        let reign = &self.reigns[r];
        let Some(best) = top(&reign.said, n) else {
            return;
        };
        let label = reign.said[best].report.label;
        let of = self.reigns.iter().find(|r| r.ballot == label).unwrap();
        let found = select(&reign.said, best, &of.fast);
        let holder = self.voters[reign.said[found.holder].voter].log();
        // Its log may have moved on under another ballot since.
        if holder.digest_at(found.end) != Some(found.digest) {
            return;
        }
        let sync = holder.entries()[..found.end].to_vec();
        let leader = reign.leader;
        match self.voters[leader].bind(&number, 0, &START, &sync) {
            Ok(end) => {
                let reign = &mut self.reigns[r];
                reign.log.append(&sync, 0);
                reign.accept(leader, end);
                reign.sync = Some(sync);
                self.takeovers += 1;
            }
            Err(Refusal::Ballot) => {}
            Err(Refusal::Behind) => self.late += 1,
            Err(other) => panic!("a selection was refused as {other:?}"),
        }
    }
}

impl Reign {
    fn accept(&mut self, voter: usize, end: usize) {
        self.votes.accept(voter, end);
        self.acked[voter] = self.acked[voter].max(end);
    }
}

#[test]
fn every_run_decides_one_log() {
    let (mut fast, mut slow, mut takeovers, mut late) = (0, 0, 0, 0);
    for seed in 1..=10_000u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let n = if seed % 3 == 0 { 5 } else { 3 };
        let mut domain = Domain::new(n, &mut rng);
        for _ in 0..400 {
            domain.step(&mut rng, seed % 2 == 0);
        }
        for r in 0..domain.reigns.len() {
            domain.count(r);
        }
        for voter in &domain.voters {
            let known = &voter.log().entries()[..voter.decided()];
            assert_eq!(known, &domain.decided[..known.len()], "seed {seed}");
        }
        for (i, e) in domain.decided.iter().enumerate() {
            let again = &domain.decided[i + 1..];
            assert!(again.iter().all(|x| x.command != e.command), "seed {seed}");
        }
        fast += domain.fast;
        slow += domain.slow;
        takeovers += domain.takeovers;
        late += domain.late;
    }
    // The runs reach what they are for.
    println!("{fast} fast, {slow} slow, {takeovers} takeovers, {late} late");
    assert!(fast > 2000 && slow > 20_000 && takeovers > 10_000);
    // A late Sync that denies a decision is rare here: the next test makes one.
}

/// Review's case on #493. Five voters, and a first leader whose log only it
/// has. Its next Sync comes late: a majority without it has decided another
/// command, which a voter that promised it knows. Nobody has to stop.
#[test]
fn a_late_sync_is_refused_and_stops_nobody() {
    let first = ballot(1, 0);
    let mut voters: Vec<VoterLog> = (0..5)
        .map(|v| VoterLog::new(START, first, v == 0))
        .collect();
    voters[0].propose(&first, entry(1, 0)).unwrap();
    voters[0].journaled(1);

    // Voter 0 selects its command from voters 0 to 2, and binds.
    let late = ballot(2, 0);
    let fast = [true, true, true, false, false];
    let heard: Vec<Said> = (0..3)
        .map(|v| said(v, voters[v].promise(&late).unwrap()))
        .collect();
    let best = top(&heard, 5).unwrap();
    assert_eq!(select(&heard, best, &fast).end, 1);
    let mut unaware = voters[0].clone();
    assert_eq!(voters[0].bind(&late, 0, &START, &entries(&[1])), Ok(1));

    // Voter 3 hears of nothing from voters 2 to 4, and decides another.
    let next = ballot(3, 3);
    let heard: Vec<Said> = (2..5)
        .map(|v| said(v, voters[v].promise(&next).unwrap()))
        .collect();
    let best = top(&heard, 5).unwrap();
    assert_eq!(select(&heard, best, &fast).end, 0);
    voters[3].bind(&next, 0, &START, &[]).unwrap();
    voters[3].propose(&next, entry(2, 0)).unwrap();
    voters[3].journaled(1);
    let mut votes = VoteCount::new(3, vec![false, false, true, true, true]).unwrap();
    votes.accept(3, 1);
    for v in [2, 4] {
        voters[v].install(&next, 0, &START, &[]).unwrap();
        let end = voters[v].take_frame(&next, 0, &START, &entries(&[2]));
        votes.accept(v, end.unwrap());
    }
    assert_eq!(votes.frontier(voters[3].log(), 0), 1);

    // Voter 1 learns it, and then the late Sync comes.
    assert_eq!(voters[1].learn(0, &START, &entries(&[2])), Ok(false));
    let sync = voters[1].install(&late, 0, &START, &entries(&[1]));
    assert_eq!(sync, Err(Refusal::Behind));
    // Nor would voter 0 have bound it, had it learned the decision first.
    unaware.learn(0, &START, &entries(&[2])).unwrap();
    let bound = unaware.bind(&late, 0, &START, &entries(&[1]));
    assert_eq!(bound, Err(Refusal::Behind));
    // Both follow the majority's ballots from then on.
    let last = ballot(4, 4);
    for voter in [&mut voters[1], &mut unaware] {
        voter.promise(&last).unwrap();
        assert_eq!(voter.install(&last, 0, &START, &entries(&[2])), Ok(1));
    }
}

/// The end's marker is the log's digest over `the end`, written out.
/// Rule 13, for a leader and for a follower: nothing goes after the end that is in the
/// log, accepted or taken ahead. An undecided one can go again, and the log goes on.
#[test]
fn a_log_takes_nothing_after_its_end() {
    let first = ballot(1, 0);
    let end = Entry {
        admission: END_ADMISSION,
        ..entry(9, 0)
    };
    let mut leader = VoterLog::new(START, first, true);
    leader.propose(&first, entry(1, 0)).unwrap();
    assert!(!leader.is_ended());
    assert_eq!(leader.propose(&first, end), Ok(2));
    assert!(leader.is_ended());
    assert_eq!(leader.propose(&first, entry(2, 0)), Err(Refusal::Ended));
    assert_eq!(leader.propose(&first, end), Err(Refusal::Known));
    assert_eq!(commands(&leader), [1, 9]);

    let mut voter = follower(&[1], &[]);
    voter.pre_accept(&first, end).unwrap();
    assert!(voter.is_ended(), "though it only took it ahead");
    assert_eq!(voter.pre_accept(&first, entry(2, 0)), Err(Refusal::Ended));
    voter
        .take_frame(&first, 1, &digest(&[1]), &entries(&[3]))
        .unwrap();
    assert!(!voter.is_ended(), "the leader has another there");
    voter.pre_accept(&first, entry(2, 0)).unwrap();
    // What it took ahead goes where the leader's log has the end before that.
    voter
        .take_frame(&first, 2, &digest(&[1, 3]), &[end])
        .unwrap();
    assert_eq!(commands(&voter), [1, 3, 9]);
    assert_eq!(voter.pre_accept(&first, entry(2, 0)), Err(Refusal::Ended));
}

#[test]
fn the_end_is_its_domains_digest() {
    assert_eq!(END_ADMISSION, HashDomain::FrameLog.digest(&[b"the end"]));
}
