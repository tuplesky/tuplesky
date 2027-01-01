//! TIP-0003's messages and rows (F2): their bytes, frozen; what a reader
//! refuses; and a voter's log read back from the rows that its steps write.
use std::collections::BTreeMap;
use std::path::PathBuf;

use coord_consensus::frames::rows::{
    ENTRIES_TAG, EntriesRowV1, LOG_TAG, LogRowV1, NotALog, Restored, STAGED_TAG, decode_entries,
    decode_log, entries_count, entries_key, entries_position, entries_update, executed_rows,
    is_entries, log_update, restore, staged_key, staged_position, staged_update,
};
use coord_consensus::frames::voter::VoterLog;
use coord_consensus::frames::wire::{FrameMessage, LogEntry, LogReport, MAX_TAIL, Place};
use coord_consensus::frames::{Entry, FrameLog};
use coord_consensus::rows::{PayloadRecordV1, SEAL_TAG, SYNC_TAG};
use coord_consensus::{CountedStore, ProtocolMessage, is_payload_transfer};
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition,
    ReplicaId, ReplicaIncarnation, RequestSequence, SessionId, StoreInstanceId,
};
use coord_types::{CommandId, RetryKey};

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

fn ballot(number: u64, leader: u8) -> Ballot {
    Ballot {
        epoch: epoch(),
        number,
        leader: ReplicaId([leader; 16]),
    }
}

fn at(position: u64) -> ExecutionPosition {
    ExecutionPosition::new(position).unwrap()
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
        logical: vec![9; 5],
        admission: None,
        ack_through: 0,
    })
}

fn start() -> Place {
    Place {
        position: at(40),
        digest: Digest32([7; 32]),
    }
}

/// Every kind of message, once.
fn messages() -> Vec<(&'static str, FrameMessage)> {
    let entries = vec![
        command(1),
        LogEntry::Nothing(CommandId(Digest32([5; 32]))),
        command(2),
    ];
    let through = start().after(&entries).unwrap();
    let replica = ReplicaId([2; 16]);
    vec![
        (
            "frame",
            FrameMessage::Frame {
                ballot: ballot(3, 1),
                after: start(),
                entries: entries.clone(),
            },
        ),
        (
            "accepted",
            FrameMessage::Accepted {
                ballot: ballot(3, 1),
                replica,
                through,
            },
        ),
        (
            "ahead",
            FrameMessage::Ahead {
                ballot: ballot(3, 1),
                replica,
                first: at(44),
                digests: vec![Digest32([8; 32]), Digest32([9; 32])],
            },
        ),
        (
            "decided",
            FrameMessage::Decided {
                start: start().position,
                ballot: ballot(3, 1),
                through,
            },
        ),
        (
            "report",
            FrameMessage::Report {
                ballot: ballot(4, 2),
                replica,
                store: StoreInstanceId([6; 16]),
                label: ballot(3, 1),
                executed: at(41),
                heard: at(41),
                log: Some(LogReport {
                    start: start(),
                    accepted: through,
                    tail: vec![Digest32([8; 32])],
                }),
            },
        ),
        (
            "report-by-command",
            FrameMessage::Report {
                ballot: ballot(4, 2),
                replica,
                store: StoreInstanceId([6; 16]),
                label: ballot(3, 1),
                executed: at(41),
                heard: at(43),
                log: None,
            },
        ),
        (
            "sync",
            FrameMessage::Sync {
                ballot: ballot(4, 2),
                source: ballot(3, 1),
                start: start(),
                through,
                counted: BTreeMap::from([(
                    replica,
                    CountedStore {
                        incarnation: ReplicaIncarnation::new(1).unwrap(),
                        store: StoreInstanceId([6; 16]),
                    },
                )]),
            },
        ),
        (
            "part-request",
            FrameMessage::PartRequest {
                after: at(40),
                log: through,
            },
        ),
        (
            "part",
            FrameMessage::Part {
                log: through,
                after: start(),
                decided: true,
                entries,
            },
        ),
    ]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The bytes of every message and row are frozen: voters of two builds read
/// each other's, and a build reads the rows of the one before it.
/// `COORD_FRAMES_WRITE_FIXTURES=1` writes the file.
#[test]
fn the_bytes_are_frozen() {
    let mut now: BTreeMap<String, String> = BTreeMap::new();
    for (name, message) in messages() {
        let message = ProtocolMessage::FrameLog(message);
        let bytes = message.encode();
        assert_eq!(ProtocolMessage::decode(&bytes), Ok(message));
        now.insert(format!("message/{name}"), hex(&bytes));
    }
    for (name, accepted) in [("accepted", Some(ballot(3, 1))), ("ahead", None)] {
        let row = EntriesRowV1 {
            before: start().digest,
            accepted,
            entries: vec![command(1), LogEntry::Nothing(CommandId(Digest32([5; 32])))],
        };
        let update = entries_update(epoch(), at(40), &row).unwrap();
        assert_eq!(entries_position(&update.key), Some(at(40)));
        let value = update.value.unwrap();
        assert_eq!(decode_entries(&value), Ok(row));
        assert!(decode_log(&value).is_err(), "a row of one kind is no other");
        now.insert(
            format!("row/entries-{name}"),
            format!("{} {}", hex(&update.key), hex(&value)),
        );
    }
    let row = EntriesRowV1 {
        before: start().digest,
        accepted: None,
        entries: vec![command(1)],
    };
    let update = staged_update(&ballot(3, 1), at(40), &row).unwrap();
    assert_eq!(staged_position(&update.key), Some((ballot(3, 1), at(40))));
    let value = update.value.unwrap();
    assert_eq!(decode_entries(&value), Ok(row));
    now.insert(
        "row/staged".into(),
        format!("{} {}", hex(&update.key), hex(&value)),
    );
    // No two of its places are the same, so none can take another's.
    let first = start().after(&[command(1)]).unwrap();
    let second = first.after(&[command(2)]).unwrap();
    for (name, staged) in [("log", None), ("log-staged", Some(first))] {
        let row = LogRowV1 {
            label: ballot(3, 1),
            start: start(),
            from: first,
            accepted: second,
            staged,
        };
        let update = log_update(epoch(), &row).unwrap();
        assert_eq!(entries_position(&update.key), None);
        assert_eq!(staged_position(&update.key), None);
        let value = update.value.unwrap();
        assert_eq!(decode_log(&value), Ok(row));
        assert!(decode_entries(&value).is_err());
        now.insert(
            format!("row/{name}"),
            format!("{} {}", hex(&update.key), hex(&value)),
        );
    }

    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/frame_formats.json");
    if std::env::var_os("COORD_FRAMES_WRITE_FIXTURES").is_some() {
        let json = serde_json::to_string_pretty(&now).unwrap();
        std::fs::write(&path, json + "\n").unwrap();
        return;
    }
    let kept: BTreeMap<String, String> =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(kept, now, "a frozen format changed");
}

/// The variant comes after every older one, so no older message's bytes
/// changed. Only a part and the ask for one go on the payload lane.
#[test]
fn only_parts_go_on_the_payload_lane() {
    for (name, message) in messages() {
        let bytes = ProtocolMessage::FrameLog(message).encode();
        assert_eq!(bytes[0], 29, "right after `ProposalFrame`");
        assert_eq!(
            is_payload_transfer(&bytes),
            name.starts_with("part"),
            "{name}"
        );
        // Its first byte decides with the second: another message with the
        // same second byte is not a part.
        assert!(!is_payload_transfer(&[28, bytes[1]]), "{name}");
    }
    assert!(!is_payload_transfer(&[29]));
}

#[test]
fn a_message_that_cannot_be_so_is_not_well_formed() {
    for (name, message) in messages() {
        assert!(message.is_well_formed(), "{name}");
    }
    let last = Place {
        position: ExecutionPosition::MAX,
        digest: Digest32([1; 32]),
    };
    let near = Place {
        position: at(ExecutionPosition::MAX.get() - 1),
        ..last
    };
    let digests = |n: usize| vec![Digest32([1; 32]); n];
    let ahead = |first, digests| FrameMessage::Ahead {
        ballot: ballot(3, 1),
        replica: ReplicaId([2; 16]),
        first,
        digests,
    };
    let frame = |after, entries| FrameMessage::Frame {
        ballot: ballot(3, 1),
        after,
        entries,
    };
    let part = |to: u64, after: u64, count: u64| FrameMessage::Part {
        log: Place {
            position: at(to),
            ..start()
        },
        after: Place {
            position: at(after),
            ..start()
        },
        decided: false,
        entries: (1..=count).map(command).collect(),
    };
    let ran = |label, executed: u64, accepted: u64, tail: usize| FrameMessage::Report {
        ballot: ballot(4, 2),
        replica: ReplicaId([2; 16]),
        store: StoreInstanceId([6; 16]),
        label,
        executed: at(executed),
        heard: at(executed),
        log: Some(LogReport {
            start: start(),
            accepted: Place {
                position: at(accepted),
                ..start()
            },
            tail: digests(tail),
        }),
    };
    let report = |label, accepted, tail| ran(label, 40, accepted, tail);
    let sync = |source, through: u64| FrameMessage::Sync {
        ballot: ballot(4, 2),
        source,
        start: start(),
        through: Place {
            position: at(through),
            ..start()
        },
        counted: BTreeMap::new(),
    };
    let ask = |after: u64| FrameMessage::PartRequest {
        after: at(after),
        log: start(),
    };
    // The start's position with another digest: no log has both.
    let other = Place {
        digest: Digest32([0xEE; 32]),
        ..start()
    };
    let mut torn_report = report(ballot(3, 1), 40, 0);
    if let FrameMessage::Report { log: Some(log), .. } = &mut torn_report {
        log.accepted = other;
    }
    let mut torn_sync = sync(ballot(3, 1), 40);
    if let FrameMessage::Sync { through, .. } = &mut torn_sync {
        *through = other;
    }
    for good in [
        ahead(at(1), digests(MAX_TAIL)),
        ahead(ExecutionPosition::MAX, digests(1)),
        part(43, 40, 3),
        report(ballot(3, 1), 40, MAX_TAIL),
        ran(ballot(3, 1), 42, 42, 1),
        frame(near, vec![command(1)]),
        sync(ballot(3, 1), 40),
        ask(39),
    ] {
        assert!(good.is_well_formed(), "{good:?}");
    }
    for bad in [
        ahead(at(0), digests(1)),
        ahead(at(1), digests(0)),
        ahead(at(1), digests(MAX_TAIL + 1)),
        ahead(ExecutionPosition::MAX, digests(2)),
        frame(start(), vec![]),
        frame(last, vec![command(1)]),
        frame(near, vec![command(1), command(2)]),
        part(43, 40, 0),
        part(43, 40, 4),
        part(43, 43, 1),
        report(ballot(4, 2), 40, 0),
        report(ballot(3, 1), 39, 0),
        ran(ballot(3, 1), 39, 42, 1),
        ran(ballot(3, 1), 43, 42, 1),
        report(ballot(3, 1), 40, MAX_TAIL + 1),
        report(ballot(3, 1), ExecutionPosition::MAX.get(), 1),
        sync(ballot(4, 2), 40),
        sync(ballot(3, 1), 39),
        ask(40),
        torn_report,
        torn_sync,
    ] {
        assert!(!bad.is_well_formed(), "{bad:?}");
    }
    assert_eq!(last.after(&[command(1)]), None);
}

/// A place after some entries is where a log that has them is, and an entry's
/// command is the one its bytes make.
#[test]
fn a_place_is_where_the_log_is() {
    let entries: Vec<LogEntry> = (1..=5).map(command).collect();
    let mut log = FrameLog::new(start().digest);
    for (n, entry) in entries.iter().enumerate() {
        log.push(entry.entry());
        let place = start().after(&entries[..=n]).unwrap();
        assert_eq!(place.position.get(), 41 + n as u64);
        assert_eq!(Some(place.digest), log.digest_at(n + 1));
        let LogEntry::Command(payload) = entry else {
            unreachable!()
        };
        assert_eq!(
            entry.entry(),
            Entry {
                command: CommandId::from_canonical(&payload.retry_key, &payload.logical),
                admission: payload.admission_digest(),
            }
        );
    }
}

/// A frame that starts where the log ends is written with its bytes as they
/// came: the entries end both encodings.
#[test]
fn a_row_ends_with_the_frames_bytes() {
    let entries = vec![command(1), command(2)];
    let bytes = |entries: &[LogEntry]| {
        let frame = ProtocolMessage::FrameLog(FrameMessage::Frame {
            ballot: ballot(3, 1),
            after: start(),
            entries: entries.to_vec(),
        });
        let row = EntriesRowV1 {
            before: start().digest,
            accepted: Some(ballot(3, 1)),
            entries: entries.to_vec(),
        };
        let row = entries_update(epoch(), at(40), &row).unwrap().value;
        (frame.encode(), row.unwrap())
    };
    let (frame, row) = bytes(&entries);
    // Without entries, a frame ends in their count alone.
    let head = bytes(&[]).0.len() - 1;
    assert!(frame.len() - head > 100);
    assert!(row.ends_with(&frame[head..]));
}

/// The rows come after the seal's, which today's read of an epoch ends
/// before, and in log order.
#[test]
fn todays_reads_of_an_epoch_pass_the_rows_by() {
    const {
        assert!(
            ENTRIES_TAG > SEAL_TAG
                && STAGED_TAG > LOG_TAG
                && LOG_TAG > ENTRIES_TAG
                && SEAL_TAG > SYNC_TAG
        )
    };
    assert!(entries_key(epoch(), at(255)) < entries_key(epoch(), at(256)));
    let mut key = entries_key(epoch(), at(1));
    key[8] = SYNC_TAG;
    assert_eq!(entries_position(&key), None);
    key[8] = ENTRIES_TAG;
    assert_eq!(entries_position(&key), Some(at(1)));
    assert_eq!(entries_position(&key[..16]), None);

    let key = staged_key(&ballot(300, 7), at(300));
    assert_eq!(staged_position(&key), Some((ballot(300, 7), at(300))));
    assert_eq!(staged_position(&key[..40]), None);
    assert_eq!(entries_position(&key), None);
    assert_eq!(staged_position(&entries_key(epoch(), at(1))), None);
    // In log order within a ballot.
    assert!(staged_key(&ballot(3, 1), at(255)) < staged_key(&ballot(3, 1), at(256)));
}

/// A voter with the rows that its steps write, by the rules in
/// `frames::rows`.
struct OnDisk {
    voter: VoterLog,
    bytes: Vec<LogEntry>,
    log: LogRowV1,
    rows: BTreeMap<ExecutionPosition, EntriesRowV1>,
    staged: BTreeMap<ExecutionPosition, EntriesRowV1>,
}

impl OnDisk {
    fn new(first: Ballot) -> Self {
        OnDisk {
            voter: VoterLog::new(start().digest, first, false),
            bytes: Vec::new(),
            log: LogRowV1 {
                label: first,
                start: start(),
                from: start(),
                accepted: start(),
                staged: None,
            },
            rows: BTreeMap::new(),
            staged: BTreeMap::new(),
        }
    }

    fn place(&self, n: usize) -> Place {
        start().after(&self.bytes[..n]).unwrap()
    }

    /// The log keeps its first `keep` commands and goes on with `more`.
    fn rewrite(&mut self, keep: usize, more: &[LogEntry], accepted: Option<Ballot>) {
        let end = at(start().position.get() + keep as u64);
        self.rows.retain(|after, _| *after < end);
        if let Some((after, row)) = self.rows.iter_mut().next_back() {
            row.entries.truncate((end.get() - after.get()) as usize);
        }
        self.bytes.truncate(keep);
        if !more.is_empty() {
            let row = EntriesRowV1 {
                before: self.place(keep).digest,
                accepted,
                entries: more.to_vec(),
            };
            self.rows.insert(end, row);
            self.bytes.extend_from_slice(more);
        }
    }

    fn ahead(&mut self, entry: LogEntry) {
        let label = self.log.label;
        if self.voter.pre_accept(&label, entry.entry()).is_ok() {
            self.rewrite(self.bytes.len(), &[entry], None);
        }
    }

    /// What `frame` after the first `from` commands leaves of the log, and
    /// what it adds: the commands from the first that differs.
    fn split<'a>(&self, from: usize, frame: &'a [LogEntry]) -> (usize, &'a [LogEntry]) {
        let same = self.bytes[from..]
            .iter()
            .zip(frame)
            .take_while(|(a, b)| a == b)
            .count();
        (from + same, &frame[same..])
    }

    fn frame(&mut self, from: usize, frame: &[LogEntry]) {
        let label = self.log.label;
        let entries: Vec<Entry> = frame.iter().map(LogEntry::entry).collect();
        let before = self.place(from).digest;
        let had = self.voter.accepted();
        self.voter
            .take_frame(&label, from, &before, &entries)
            .unwrap();
        let (keep, more) = self.split(from, frame);
        if !more.is_empty() {
            // A tail that disagrees goes whole; one that the frame goes on
            // from stays.
            self.rewrite(keep, more, Some(label));
        } else if self.voter.accepted() > had {
            self.log.accepted = self.place(self.voter.accepted());
        }
    }

    fn install(&mut self, ballot: Ballot, log: &[LogEntry]) {
        self.voter.promise(&ballot).unwrap();
        let entries: Vec<Entry> = log.iter().map(LogEntry::entry).collect();
        self.voter
            .install(&ballot, 0, &start().digest, &entries)
            .unwrap();
        let (keep, more) = self.split(0, log);
        self.rewrite(keep, more, None);
        self.log = LogRowV1 {
            label: ballot,
            start: start(),
            from: start(),
            accepted: self.place(log.len()),
            staged: None,
        };
    }

    /// The same, through staged rows of `each` commands. Returns after every
    /// batch, whose rows have to give back the log as it is then.
    fn install_in_steps(
        &mut self,
        ballot: Ballot,
        log: &[LogEntry],
        each: usize,
        check: &mut dyn FnMut(&Self),
    ) {
        let (keep, more) = self.split(0, log);
        let keep_at = at(start().position.get() + keep as u64);
        let mut from = start().after(&log[..keep]).unwrap();
        let mut steps = Vec::new();
        for part in more.chunks(each) {
            let row = EntriesRowV1 {
                before: from.digest,
                accepted: None,
                entries: part.to_vec(),
            };
            self.staged.insert(from.position, row);
            from = from.after(part).unwrap();
            steps.push(from);
            // Nothing is installed yet.
            check(self);
        }
        // The step. It leaves the rows past the cut where they are.
        let stale: BTreeMap<_, _> = self
            .rows
            .range(keep_at..)
            .map(|(a, r)| (*a, r.clone()))
            .collect();
        self.voter.promise(&ballot).unwrap();
        let entries: Vec<Entry> = log.iter().map(LogEntry::entry).collect();
        self.voter
            .install(&ballot, 0, &start().digest, &entries)
            .unwrap();
        self.rewrite(keep, &[], None);
        self.rows.extend(stale);
        self.bytes.extend_from_slice(more);
        self.log = LogRowV1 {
            label: ballot,
            start: start(),
            from: start(),
            accepted: self.place(log.len()),
            staged: Some(self.place(keep)),
        };
        check(self);
        // The move.
        for to in steps {
            let after = self.log.staged.unwrap().position;
            let row = self.staged.remove(&after).unwrap();
            self.rows.retain(|a, _| *a < after || *a >= to.position);
            self.rows.insert(after, row);
            self.log.staged = Some(to);
            check(self);
        }
        self.rows
            .retain(|a, _| a.get() < start().position.get() + log.len() as u64);
        self.log.staged = None;
    }

    /// Through the rows' own bytes, in key order.
    fn read(&self) -> Restored {
        let mut updates: Vec<_> = self
            .rows
            .iter()
            .map(|(after, row)| entries_update(epoch(), *after, row).unwrap())
            .collect();
        updates.sort_by(|a, b| a.key.cmp(&b.key));
        let rows = updates.iter().map(|u| {
            let row = decode_entries(u.value.as_ref().unwrap()).unwrap();
            (entries_position(&u.key).unwrap(), row)
        });
        restore(&self.log, rows, self.staged.clone()).unwrap()
    }
}

/// Voters that take commands ahead, frames that agree with them or not, and
/// Syncs, each step written as `frames::rows` says. After every step the rows
/// alone give the log, its accepted part and its bytes.
#[test]
fn the_rows_give_back_the_log_after_every_step() {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut below = |n: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % n
    };
    fn check(disk: &OnDisk) {
        let read = disk.read();
        assert_eq!(read.label, disk.log.label);
        assert_eq!(read.start, start());
        assert_eq!(read.log.entries(), disk.voter.log().entries());
        assert_eq!(read.accepted, disk.voter.accepted());
        assert_eq!(read.entries, disk.bytes);
        let moved = disk.log.staged.map_or(read.entries.len(), |from| {
            (from.position.get() - start().position.get()) as usize
        });
        assert_eq!(read.moved, disk.log.staged.map(|_| moved));
    }
    let (mut covered, mut dropped, mut cut, mut stepped, mut stale) = (0, 0, 0, 0, 0);
    for _ in 0..2_000 {
        let mut leader = ballot(1, 1);
        let mut disk = OnDisk::new(leader);
        let mut fresh = 0;
        let mut next = || {
            fresh += 1;
            command(fresh)
        };
        // The leader's log at this ballot.
        let mut log: Vec<LogEntry> = Vec::new();
        for _ in 0..12 {
            match below(5) {
                // The leader puts a command in its log, and the voter takes
                // the same one ahead, or another.
                0 | 1 => {
                    let entry = next();
                    log.push(entry.clone());
                    let other = below(5) == 0;
                    disk.ahead(if other { next() } else { entry });
                }
                // A frame of what the voter may have in part.
                2 | 3 => {
                    if below(2) == 0 {
                        log.push(next());
                    }
                    let had = disk.voter.accepted();
                    let from = below(had as u64 + 1) as usize;
                    let to = log.len().min(from + 1 + below(6) as usize);
                    let tail = disk.bytes.len();
                    disk.frame(from, &log[from..to]);
                    if disk.voter.accepted() > had {
                        covered += usize::from(to <= tail && disk.bytes.len() == tail);
                        dropped += usize::from(disk.bytes.len() < tail);
                    }
                }
                // A later ballot keeps some of the leader's log and goes on.
                _ => {
                    leader = ballot(leader.number + 1, 1 + below(3) as u8);
                    log.truncate(below(log.len() as u64 + 1) as usize);
                    if below(2) == 0 {
                        log.push(next());
                    }
                    cut += usize::from(disk.bytes.len() > log.len());
                    if below(2) == 0 {
                        disk.install(leader, &log);
                    } else {
                        let each = 1 + below(3) as usize;
                        disk.install_in_steps(leader, &log, each, &mut |disk| {
                            check(disk);
                            stepped += 1;
                            let from = disk.log.staged.map(|from| from.position);
                            stale += usize::from(
                                from.is_some_and(|from| disk.rows.range(from..).next().is_some()),
                            );
                        });
                    }
                }
            }
            check(&disk);
        }
    }
    assert!(
        covered > 500 && dropped > 100 && cut > 500 && stepped > 500 && stale > 100,
        "{covered} covered, {dropped} dropped, {cut} cut, {stepped} steps, {stale} with rows left"
    );
}

#[test]
fn rows_that_are_not_a_log_are_refused() {
    let label = ballot(3, 1);
    let entries: Vec<LogEntry> = (1..=4).map(command).collect();
    let row = |from: usize, to: usize, accepted| {
        let before = start().after(&entries[..from]).unwrap();
        let row = EntriesRowV1 {
            before: before.digest,
            accepted,
            entries: entries[from..to].to_vec(),
        };
        (before.position, row)
    };
    let log = |n: usize| LogRowV1 {
        label,
        start: start(),
        from: start(),
        accepted: start().after(&entries[..n]).unwrap(),
        staged: None,
    };
    let ok = restore(&log(1), [row(0, 2, None), row(2, 4, None)], []).unwrap();
    assert_eq!((ok.log.len(), ok.accepted), (4, 1));
    // A row accepted at the label says so for all before it, and one
    // accepted at an older ballot says nothing of the label.
    let ok = restore(&log(0), [row(0, 2, None), row(2, 4, Some(label))], []).unwrap();
    assert_eq!(ok.accepted, 4);
    let ok = restore(&log(1), [row(0, 4, Some(ballot(2, 9)))], []).unwrap();
    assert_eq!(ok.accepted, 1);

    let refused = |log: &LogRowV1, rows: Vec<(ExecutionPosition, EntriesRowV1)>| {
        restore(log, rows, []).map(|r| r.log.len()).unwrap_err()
    };
    assert_eq!(
        refused(&log(0), vec![row(0, 2, None), row(3, 4, None)]),
        NotALog::Gap(at(43))
    );
    assert_eq!(
        refused(&log(0), vec![row(0, 3, None), row(2, 4, None)]),
        NotALog::Gap(at(42)),
        "an overlap"
    );
    // A row that follows a position before the start is of the log that the voter had
    // before this one (TIP-0003, Section 7), whatever is in it. It adds nothing, and
    // makes up for nothing that is missing.
    let below = || (at(39), row(0, 3, Some(ballot(9, 9))).1);
    let ok = restore(&log(1), [below(), row(0, 2, None), row(2, 4, None)], []).unwrap();
    assert_eq!((ok.entries, ok.accepted), (entries.clone(), 1));
    let ok = restore(&log(0), [below()], []).unwrap();
    assert_eq!((ok.log.len(), ok.accepted), (0, 0));
    assert_eq!(
        refused(&log(0), vec![below(), row(2, 4, None)]),
        NotALog::Gap(at(42))
    );
    let mut other = row(2, 4, None);
    other.1.before = Digest32([1; 32]);
    assert_eq!(
        refused(&log(0), vec![row(0, 2, None), other]),
        NotALog::Differs(at(42))
    );
    assert_eq!(
        refused(&log(0), vec![row(0, 0, None)]),
        NotALog::Empty(at(40))
    );
    assert_eq!(
        refused(&log(0), vec![row(0, 2, Some(ballot(4, 1)))]),
        NotALog::AboveLabel(at(40))
    );
    assert_eq!(
        refused(&log(3), vec![row(0, 2, None)]),
        NotALog::NotAccepted
    );
    let mut wrong = log(1);
    wrong.accepted.digest = Digest32([1; 32]);
    assert_eq!(refused(&wrong, vec![row(0, 2, None)]), NotALog::NotAccepted);

    // The staged rows go on from the place that the log row names, and the
    // entries rows end there.
    let staged = |n: usize, place: Place| LogRowV1 {
        staged: Some(place),
        ..log(n)
    };
    let at_two = start().after(&entries[..2]).unwrap();
    let whole = staged(4, at_two);
    let ok = restore(
        &whole,
        [row(0, 2, None), row(2, 3, None)],
        [row(2, 4, None)],
    )
    .unwrap();
    assert_eq!((ok.log.len(), ok.accepted, ok.moved), (4, 4, Some(2)));
    let none = restore(&log(0), [row(0, 2, None)], [row(2, 4, None)]).unwrap();
    assert_eq!(
        (none.log.len(), none.moved),
        (2, None),
        "nothing names them"
    );
    let refused_staged = |log: &LogRowV1, rows: Vec<_>, staged: Vec<_>| {
        restore(log, rows, staged).map(|r| r.log.len()).unwrap_err()
    };
    assert_eq!(
        refused_staged(&whole, vec![row(0, 1, None)], vec![row(2, 4, None)]),
        NotALog::Gap(at(42)),
        "the entries rows end before it"
    );
    assert_eq!(
        refused_staged(&whole, vec![row(0, 3, None)], vec![row(2, 4, None)]),
        NotALog::Gap(at(42)),
        "one goes through it"
    );
    assert_eq!(
        refused_staged(&whole, vec![row(0, 2, None)], vec![row(3, 4, None)]),
        NotALog::Gap(at(43))
    );
    assert_eq!(
        refused_staged(&whole, vec![row(0, 2, None)], vec![row(2, 3, None)]),
        NotALog::NotAccepted,
        "one is missing"
    );
    let other = Place {
        digest: Digest32([1; 32]),
        ..at_two
    };
    assert_eq!(
        refused_staged(
            &staged(4, other),
            vec![row(0, 2, None)],
            vec![row(2, 4, None)]
        ),
        NotALog::Differs(at(42))
    );

    // No command twice: in a row, in two, or as another admission of it.
    let again = |accepted, entry: LogEntry| {
        let mut again = row(2, 3, accepted);
        again.1.entries = vec![entry];
        again
    };
    let mut twice = row(0, 1, Some(label));
    twice.1.entries = vec![command(1), command(1)];
    assert_eq!(refused(&log(0), vec![twice]), NotALog::Twice(at(40)));
    let mut readmitted = command(1);
    if let LogEntry::Command(payload) = &mut readmitted {
        payload.ack_through = 7;
    }
    assert_ne!(readmitted.entry(), command(1).entry());
    for entry in [
        command(1),
        readmitted,
        LogEntry::Nothing(command(1).entry().command),
    ] {
        assert_eq!(
            refused(&log(0), vec![row(0, 2, Some(label)), again(None, entry)]),
            NotALog::Twice(at(42))
        );
    }
}

/// A log ends at the last position there is, and its tail is no longer than a
/// report can say.
#[test]
fn a_log_has_an_end_and_its_tail_a_length() {
    let label = ballot(3, 1);
    let row = |after: Place, accepted, commands: std::ops::RangeInclusive<u64>| {
        let row = EntriesRowV1 {
            before: after.digest,
            accepted,
            entries: commands.map(command).collect(),
        };
        (after.position, row)
    };
    let log = |start: Place| LogRowV1 {
        label,
        start,
        from: start,
        accepted: start,
        staged: None,
    };

    let near = Place {
        position: ExecutionPosition::new(ExecutionPosition::MAX.get() - 1).unwrap(),
        ..start()
    };
    let last = near.after(&[command(1)]).unwrap();
    assert_eq!(
        restore(&log(near), [row(near, None, 1..=1)], [])
            .unwrap()
            .log
            .len(),
        1
    );
    let past = restore(&log(near), [row(near, None, 1..=2)], []).unwrap_err();
    assert_eq!(past, NotALog::TooLong(near.position));
    let past = restore(&log(last), [row(last, None, 2..=2)], []).unwrap_err();
    assert_eq!(past, NotALog::TooLong(last.position));

    let most = u64::try_from(MAX_TAIL).unwrap();
    let ok = restore(&log(start()), [row(start(), None, 1..=most)], []).unwrap();
    assert_eq!((ok.log.len(), ok.accepted), (MAX_TAIL, 0));
    let long = row(start(), None, 1..=most + 1);
    let refused = restore(&log(start()), [long.clone()], []).unwrap_err();
    assert_eq!(refused, NotALog::Tail);
    // Later rows may accept them all.
    let held: Vec<LogEntry> = (1..=most + 1).map(command).collect();
    let next = start().after(&held).unwrap();
    let more = row(next, Some(label), most + 2..=most + 2);
    let ok = restore(&log(start()), [long, more], []).unwrap();
    assert_eq!(ok.accepted, MAX_TAIL + 2);
}

/// What goes to the store's history when a log row is written: the rows from where the
/// last one had the log begin to where this one does, whole.
#[test]
fn the_executed_rows_are_those_that_the_log_row_passes() {
    let entries: Vec<LogEntry> = (1..=5).map(command).collect();
    let place = |n: usize| start().after(&entries[..n]).unwrap();
    let mut disk = BTreeMap::new();
    for (from, to) in [(0, 2), (2, 3), (3, 5)] {
        let row = EntriesRowV1 {
            before: place(from).digest,
            accepted: None,
            entries: entries[from..to].to_vec(),
        };
        let update = entries_update(epoch(), place(from).position, &row).unwrap();
        disk.insert(update.key, update.value.unwrap());
    }
    let log = |start: Place, from: Place| LogRowV1 {
        label: ballot(3, 1),
        start,
        from,
        accepted: place(5),
        staged: None,
    };
    let moved = |disk: &BTreeMap<Vec<u8>, Vec<u8>>, before: &LogRowV1, now: &LogRowV1| {
        let read = |key: &[u8]| Ok(disk.get(key).cloned());
        let rows = executed_rows(before, now, read).map_err(|e| e.diagnostic)?;
        for (after, row) in &rows {
            let key = entries_key(epoch(), *after);
            assert_eq!(disk.get(&key), Some(row), "its bytes");
            let count = decode_entries(row).unwrap().entries.len() as u64;
            assert_eq!(entries_count(row), Ok(count));
            assert!(is_entries(row));
        }
        Ok::<_, String>(
            rows.iter()
                .map(|(after, _)| after.get())
                .collect::<Vec<_>>(),
        )
    };
    let from = |n| log(start(), place(n));
    assert_eq!(moved(&disk, &from(0), &from(0)), Ok(vec![]));
    assert_eq!(moved(&disk, &from(0), &from(3)), Ok(vec![40, 42]));
    assert_eq!(moved(&disk, &from(2), &from(5)), Ok(vec![42, 43]));
    // Never back, and nothing of a log that starts elsewhere.
    assert_eq!(moved(&disk, &from(3), &from(2)), Ok(vec![]));
    assert_eq!(moved(&disk, &from(0), &log(place(2), place(3))), Ok(vec![]));
    let refused = |disk: &_, to: usize| moved(disk, &from(0), &from(to)).unwrap_err();
    assert!(refused(&disk, 4).contains("in part"));
    let mut missing = disk.clone();
    missing.remove(&entries_key(epoch(), at(42)));
    assert!(refused(&missing, 3).contains("missing"));
    assert_eq!(moved(&missing, &from(0), &from(2)), Ok(vec![40]));
    // A row with no command doesn't go on for ever.
    let empty = EntriesRowV1 {
        before: start().digest,
        accepted: None,
        entries: Vec::new(),
    };
    let update = entries_update(epoch(), at(40), &empty).unwrap();
    disk.insert(update.key, update.value.unwrap());
    assert!(refused(&disk, 3).contains("missing"));
    // Another kind of row has no commands to count.
    let other = log_update(epoch(), &from(0)).unwrap().value.unwrap();
    assert!(!is_entries(&other) && entries_count(&other).is_err());
}

/// A log whose first rows went to the history starts where its log row says that it
/// begins, and no row before that is of it, whatever it has.
#[test]
fn a_log_begins_where_its_row_says() {
    let entries: Vec<LogEntry> = (1..=5).map(command).collect();
    let place = |n: usize| start().after(&entries[..n]).unwrap();
    let row = |from: usize, to: usize| {
        let row = EntriesRowV1 {
            before: place(from).digest,
            accepted: None,
            entries: entries[from..to].to_vec(),
        };
        (place(from).position, row)
    };
    let log = |from: Place, accepted: usize| LogRowV1 {
        label: ballot(3, 1),
        start: start(),
        from,
        accepted: place(accepted),
        staged: None,
    };
    let whole = restore(&log(start(), 4), [row(0, 2), row(2, 5)], []).unwrap();
    for rows in [vec![row(2, 5)], vec![row(0, 2), row(2, 5)]] {
        let read = restore(&log(place(2), 4), rows, []).unwrap();
        assert_eq!(read.start, start());
        assert_eq!((read.log.gone(), read.log.len()), (2, 5));
        assert_eq!((read.accepted, &read.entries[..]), (4, &entries[2..]));
        for n in 2..=5 {
            assert_eq!(read.log.digest_at(n), whole.log.digest_at(n));
        }
        assert_eq!(read.log.digest_at(1), None);
    }
    let refused = |log: &LogRowV1, rows: Vec<_>| restore(log, rows, []).map(|_| ()).unwrap_err();
    assert_eq!(
        refused(&log(place(2), 4), vec![row(3, 5)]),
        NotALog::Gap(at(43))
    );
    let other = Place {
        digest: Digest32([1; 32]),
        ..place(2)
    };
    assert_eq!(
        refused(&log(other, 4), vec![row(2, 5)]),
        NotALog::Differs(at(42))
    );
    // What it dropped it had accepted.
    assert_eq!(
        refused(&log(place(2), 1), vec![row(2, 5)]),
        NotALog::NotAccepted
    );
    let before = Place {
        position: at(39),
        ..start()
    };
    assert!(restore(&log(before, 4), [row(0, 5)], []).is_err());
}
