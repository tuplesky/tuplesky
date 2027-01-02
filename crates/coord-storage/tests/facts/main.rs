//! Journal records of facts (TIP-0003, phase F7): a start works the rows of
//! each out again, and compaction leaves it what that takes.
//!
//! Two voters run the same commands, and one of them journals facts where it
//! can. They crash and start at the same points, which a seed picks, as it
//! picks the commands, the images and the compactions. After every start a voter
//! has what it had before, and the two have the same.

#[path = "../support/mod.rs"]
mod support;

mod commands;
mod crash;
mod state;
mod voter;

use std::num::NonZeroU32;

use coord_consensus::frames::rows::{EntriesRowV1, LogRowV1, entries_update, log_update};
use coord_consensus::frames::wire::LogEntry;
use coord_journal_api::record::RecordDraft;
use coord_journal_api::stream::ShardId;
use coord_journal_api::{JournalRecordV1, RecordBody};
use coord_storage::compaction::GcTurn;
use coord_storage::journaled::{DurableCadence, JournaledError, JournaledStore};
use coord_storage::protocol::read_protocol;
use coord_storage::{ViewBudget, codecs};
use coord_store_api::engine::{ErrorClass, OrderedRead};
use coord_store_api::registry::Collection;
use coord_store_testkit::journal::ModelJournal;
use coord_store_testkit::model::ModelEngine;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::*;

use commands::{Command, Commands, DOMAIN, NS, rev};
use state::{State, assert_same};
use voter::{Voter, open};

/// How many of each there were, over all seeds.
#[derive(Debug, Default)]
struct Seen {
    facts: usize,
    images: usize,
    starts: usize,
    unmaterialized: usize,
    /// Versions that a start read from the event log.
    versions_read: u64,
    /// Turns at which the facts held compaction below the floor.
    held: usize,
    collected: u64,
}

impl Seen {
    /// Both voters started, and this is the one that has facts.
    fn start(&mut self, voter: &Voter) {
        self.starts += 1;
        let replayed = voter.store().replayed(DOMAIN).unwrap();
        self.versions_read += replayed.versions_read;
    }
}

/// Run both voters through what `seed` picks.
fn run(seed: u64, cadence: Option<DurableCadence>, seen: &mut Seen) {
    let mut commands = Commands::new(seed);
    let mut voters = [Voter::new(false, cadence), Voter::new(true, cadence)];
    let framed_from = commands.below(60);
    for step in 0..60 {
        if step == framed_from {
            voters.iter_mut().for_each(Voter::decide_by_frame);
        }
        let group: Vec<Command> = match commands.below(8) {
            0 if commands.revision > 0 => {
                let revision = rev(1 + commands.below(commands.revision));
                vec![commands.command(CanonicalOperation::Compact { revision })]
            }
            _ => commands.group(step >= framed_from),
        };
        // A crash with the group in the journal alone.
        let crash = commands.below(6) == 0;
        let outcomes = voters.each_mut().map(|v| {
            v.take_in(&group);
            v.execute(&group, !crash)
        });
        assert_eq!(outcomes[0], outcomes[1], "seed {seed}, step {step}");
        let wrote = outcomes[0].iter().filter_map(|o| o.revision).max();
        commands.revision = commands.revision.max(wrote.map_or(0, KvRevision::get));
        if crash {
            seen.unmaterialized += group.len();
            voters.iter_mut().for_each(|v| v.restart().unwrap());
            seen.start(&voters[1]);
        }
        let publish = commands.below(8) == 0;
        for voter in &mut voters {
            if publish {
                voter.count_facts();
                voter.publish();
            }
            let reader = voter.store().reader(DOMAIN).unwrap();
            let held = reader.held_revision();
            seen.held += usize::from(held.is_some_and(|held| held < reader.kv_floors().0));
            voter.collect();
        }
        seen.images += usize::from(publish);
        let before = voters.each_ref().map(|v| State::of(v.store()));
        let context = format!("seed {seed}, step {step}");
        assert_same(&before[1], &before[0], &context);
        if commands.below(6) == 0 {
            let reads = voters[0].reads();
            for voter in &mut voters {
                let facts = voter.facts;
                voter.restart().unwrap();
                let context = format!("{context}, facts {facts}");
                assert_same(&State::of(voter.store()), &before[0], &context);
                assert!(voter.reads() == reads, "{context}: a read");
            }
            seen.start(&voters[1]);
        }
    }
    for voter in &mut voters {
        voter.count_facts();
        seen.collected += voter.driver.rows_deleted;
    }
    assert_eq!(voters[0].journaled, 0);
    seen.facts += voters[1].journaled;
}

fn cadence(commits: u32) -> DurableCadence {
    DurableCadence {
        commits: NonZeroU32::new(commits).unwrap(),
        records: NonZeroU32::new(10_000).unwrap(),
    }
}

/// Few enough for a build without optimizations.
const SEEDS: u64 = 20;

fn run_all(cadence: Option<DurableCadence>) {
    let mut seen = Seen::default();
    for seed in 1..=SEEDS {
        run(seed, cadence, &mut seen);
    }
    println!("{seen:?}");
    assert!(seen.facts > 2000, "{seen:?}");
    assert!(seen.images > 100, "{seen:?}");
    assert!(seen.starts > 300, "{seen:?}");
    assert!(seen.unmaterialized > 400, "{seen:?}");
    assert!(seen.versions_read > 100, "{seen:?}");
    assert!(seen.held > 200, "{seen:?}");
    assert!(seen.collected > 100, "{seen:?}");
}

#[test]
fn a_start_works_out_what_a_voter_had() {
    run_all(None);
}

/// A crash rolls the projection back to its last durable commit, so a start
/// works the rows out again that the projection lost.
#[test]
fn a_start_works_out_what_a_voter_had_under_the_replay_profile() {
    run_all(Some(cadence(7)));
}

/// A start has the version that a command replaced from the one that wrote it, be
/// that in the same batch of the replay, in one before or in the stretch that
/// the projection had. It reads the event log for what it can't keep.
#[test]
fn a_start_reads_no_version_that_it_made_and_kept() {
    // A debug build keeps at most 14 keys.
    let many = if cfg!(debug_assertions) { 200 - 40 } else { 0 };
    for (keys, read) in [(3, 0), (40, many)] {
        let mut commands = Commands::new(1);
        let mut voter = Voter::new(true, Some(cadence(250)));
        for n in 0..200 {
            let put = a_put(&mut commands, &[n % keys]);
            voter.run(&[put]);
        }
        voter.restart().unwrap();
        let replayed = voter.store().replayed(DOMAIN).unwrap();
        assert_eq!(replayed.facts, 200);
        assert!(replayed.from.get() > 128, "both stretches: {replayed:?}");
        assert!(
            replayed.records() > 128,
            "more than two batches: {replayed:?}"
        );
        assert_eq!(replayed.versions_read, read, "{replayed:?}");
    }
}

fn put(key: &[u8], value: &[u8]) -> PutOp {
    PutOp {
        key: key.to_vec(),
        value: value.to_vec(),
        lease: None,
        prev_kv: false,
    }
}

/// `commands`' next put of `key`.
fn a_put(commands: &mut Commands, key: &[u8]) -> Command {
    commands.command(CanonicalOperation::Put(put(key, b"value")))
}

fn has_facts(record: &JournalRecordV1) -> bool {
    matches!(record.body(), RecordBody::ApplicationFacts { .. })
}

/// Which commands a voter journals by what they decided. The others keep their
/// rows: those that write more than keys, those that delete, and those whose
/// answer or whose writes are many.
#[test]
fn a_record_has_facts_where_they_are_short_and_say_it_all() {
    let lease = LeaseId([1; 16]);
    let puts = |n: u8| {
        CanonicalOperation::Txn(TxnOp {
            compares: Vec::new(),
            success: (0..n)
                .map(|i| BranchOp::Put(put(&[b'a', i], b"v")))
                .collect(),
            failure: Vec::new(),
        })
    };
    let read = |range: KeyRange| {
        CanonicalOperation::Range(RangeOp {
            range,
            revision: None,
            limit: 0,
            keys_only: false,
            count_only: false,
        })
    };
    let all = || KeyRange::interval(b"a".to_vec(), b"z".to_vec());
    let before = |value: &[u8]| {
        CanonicalOperation::Put(PutOp {
            prev_kv: true,
            ..put(b"k", value)
        })
    };
    let update = |expected: u64| {
        CanonicalOperation::KineUpdate(KineUpdateOp {
            key: b"k".to_vec(),
            value: vec![7; 4000],
            expected_mod_revision: rev(expected),
            ttl_seconds: 0,
            binding: None,
        })
    };
    let cases = [
        ("a put", CanonicalOperation::Put(put(b"k", &[1; 200])), true),
        ("one that answers a short value", before(&[2; 300]), true),
        ("one that answers a long value", before(&[3; 10]), false),
        ("32 writes", puts(32), true),
        ("33 writes", puts(33), false),
        ("a read", read(KeyRange::exact(b"none".to_vec())), true),
        ("a read of many keys", read(all()), false),
        ("Kine's update, which answers the entry", update(3), true),
        ("one of another revision", update(3), false),
        (
            "a lease",
            CanonicalOperation::LeaseGrant {
                lease_id: lease,
                ttl_seconds: 60,
            },
            false,
        ),
        (
            "a put under it",
            CanonicalOperation::Put(PutOp {
                lease: Some(lease),
                ..put(b"k", b"v")
            }),
            false,
        ),
        // It takes the key from the lease.
        (
            "a put over that",
            CanonicalOperation::Put(put(b"k", b"v")),
            false,
        ),
        (
            "a deletion",
            CanonicalOperation::DeleteRange(DeleteRangeOp {
                range: KeyRange::exact(b"k".to_vec()),
                prev_kv: false,
            }),
            false,
        ),
        (
            "a compaction",
            CanonicalOperation::Compact { revision: rev(1) },
            false,
        ),
    ];
    let mut commands = Commands::new(1);
    let mut voter = Voter::new(true, None);
    for (name, op, expected) in cases {
        voter.run(&[commands.command(op)]);
        let records = voter.records();
        assert_eq!(has_facts(records.last().unwrap()), expected, "{name}");
    }
    let before = State::of(voter.store());
    voter.restart().unwrap();
    assert_same(&State::of(voter.store()), &before, "after a start");
}

/// Two voters after the same commands, one of which journals facts.
fn two_after(groups: &[Vec<Command>]) -> [Voter; 2] {
    [false, true].map(|facts| {
        let mut voter = Voter::new(facts, None);
        for group in groups {
            voter.run(group);
        }
        voter
    })
}

/// A start from `records` alone: of a stream whose projection is lost.
fn start_from(
    records: &[JournalRecordV1],
) -> Result<JournaledStore<ModelJournal, ModelEngine>, Box<(JournaledError, ModelJournal)>> {
    // A stream's mapping is beside its records.
    let (mut journal, _) = Voter::new(false, None).stop();
    let stream = records[0].origin().stream;
    journal.truncate_records(stream, 0);
    for record in records {
        journal.inject_record(stream, record.clone());
    }
    let mut store = open(journal, 9);
    let shard = ShardId::new(0).unwrap();
    match store.attach(DOMAIN, shard, ModelEngine::new()) {
        Ok(_) => Ok(store),
        Err(e) => Err(Box::new((e, store.into_parts().0))),
    }
}

/// A record that a mistake changed stops the start, which says where it is and
/// leaves the journal as it was. The checksum finds a mistake that still makes
/// rows, if other ones than were written.
#[test]
fn a_start_stops_at_facts_that_do_not_make_the_rows_written() {
    let mut commands = Commands::new(1);
    let first = a_put(&mut commands, b"k");
    let second = a_put(&mut commands, b"k");
    let [_, voter] = two_after(&[vec![first], vec![second]]);
    let mut records = voter.records();
    let last = records.pop().unwrap();
    assert!(has_facts(&last) && has_facts(&records[records.len() - 2]));
    let sealed = |change: &dyn Fn(&mut RecordBody)| {
        let mut body = last.body().clone();
        change(&mut body);
        JournalRecordV1::seal(RecordDraft {
            origin: *last.origin(),
            seq: last.seq(),
            predecessor: last.predecessor(),
            body,
        })
        .unwrap()
    };
    let with = |record: JournalRecordV1| {
        let mut all = records.clone();
        all.push(record);
        all
    };
    let same = start_from(&with(sealed(&|_| {}))).unwrap_or_else(|e| panic!("{:?}", e.0));
    assert_same(&State::of(&same), &State::of(voter.store()), "unchanged");

    type Change = fn(&mut Vec<u8>, &mut CommandId, &mut Digest32);
    let cases: [(&str, Change, &str); 6] = [
        (
            "a bit of the checksum",
            |facts, _, _| *facts.last_mut().unwrap() ^= 1,
            "its rows are not those that the execution wrote",
        ),
        (
            // After what is kept and the count of writes: which put, the
            // revision that created the key, and its version.
            "another version of the key",
            |facts, _, _| facts[5] += 1,
            "its rows are not those that the execution wrote",
        ),
        (
            "a put that the command hasn't",
            |facts, _, _| facts[3] += 1,
            "its command has no such write",
        ),
        (
            "facts cut short",
            |facts, _, _| facts.truncate(4),
            "it does not decode",
        ),
        (
            "another command",
            |_, command, _| command.0.0[0] ^= 1,
            "its command is not there",
        ),
        (
            "another result",
            |_, _, digest| digest.0[0] ^= 1,
            "its result is not the one that it names",
        ),
    ];
    for (name, change, says) in cases {
        let changed = with(sealed(&|body| {
            let RecordBody::ApplicationFacts {
                facts,
                command,
                result_digest,
                ..
            } = body
            else {
                unreachable!("has facts");
            };
            change(facts, command, result_digest);
        }));
        let Err(stopped) = start_from(&changed) else {
            panic!("{name}: the start takes a record that it can't read");
        };
        let (error, journal) = *stopped;
        let error = format!("{error:?}");
        assert!(error.contains(says), "{name}: {error}");
        assert!(error.contains("position 3"), "{name}: {error}");
        let stream = last.origin().stream;
        assert_eq!(journal.records(stream), changed, "{name}");
    }
}

/// A voter works rows out of its facts again while it runs: each command's here,
/// and one in 64 in a release. The first that come out otherwise end the facts,
/// so that command has rows in the journal, and so do those after it.
#[test]
#[cfg(debug_assertions)]
fn a_voter_ends_facts_that_do_not_give_the_rows_back() {
    let mut commands = Commands::new(1);
    let mut voter = Voter::new(true, None);
    let first = a_put(&mut commands, b"a");
    voter.run(&[first]);
    // A version that has no event row, which no execution leaves.
    let entry = coord_state::KvEntry {
        value: b"by hand".to_vec(),
        create_revision: rev(1),
        mod_revision: rev(1),
        version: 1,
        lease: None,
        lease_generation: None,
    };
    voter.protocol(vec![coord_core::StoreUpdate {
        collection: Collection::KvCurrentV1.id(),
        key: codecs::current_key(&NS, b"k"),
        value: Some(codecs::encode_current(&entry).unwrap()),
    }]);
    for _ in 0..3 {
        let next = a_put(&mut commands, b"k");
        voter.run(&[next]);
    }
    let journaled = voter.domain().facts_journaled();
    let at = journaled.mismatch_at.map(|at| at.get());
    assert_eq!(
        at,
        Some(3),
        "the check finds the version without an event row"
    );
    assert_eq!((journaled.records, journaled.checked), (1, 2));
    let records = voter.records();
    assert_eq!(records.iter().filter(|r| has_facts(r)).count(), 1);
    let started = start_from(&records).unwrap_or_else(|e| panic!("{:?}", e.0));
    assert_same(&State::of(&started), &State::of(voter.store()), "a start");
}

/// A start keeps the last row that it read of the log. A later ballot can have
/// other commands at the places that were not decided, and a start finds them
/// by their ids.
#[test]
fn a_command_that_another_ballot_put_at_a_place_is_the_one_read() {
    let mut commands = Commands::new(1);
    let mut voters = [false, true].map(|facts| Voter::new(facts, None));
    let [first, dropped, second] = [b"a", b"b", b"c"].map(|key| a_put(&mut commands, key));
    for voter in &mut voters {
        voter.decide_by_frame();
        let at = voter.log.as_ref().unwrap().accepted;
        voter.take_in(&[first.clone(), dropped.clone()]);
        voter.execute(std::slice::from_ref(&first), true);
        // The next ballot's Sync has another command after the first.
        let log: &mut LogRowV1 = voter.log.as_mut().unwrap();
        log.label.number += 1;
        let row = EntriesRowV1 {
            before: at.digest,
            accepted: Some(log.label),
            entries: [&first, &second]
                .map(|(_, payload)| LogEntry::Command(payload.clone()))
                .to_vec(),
        };
        log.accepted = at.after(&row.entries).unwrap();
        let updates = vec![
            log_update(log.label.epoch, log).unwrap(),
            entries_update(log.label.epoch, at.position, &row).unwrap(),
        ];
        voter.protocol(updates);
        voter.execute(std::slice::from_ref(&second), true);
    }
    let before = voters.each_ref().map(|v| State::of(v.store()));
    assert_same(&before[1], &before[0], "before the start");
    assert_eq!(
        voters[1].records().iter().filter(|r| has_facts(r)).count(),
        2
    );
    for voter in &mut voters {
        // All of it, in one go.
        let started = match start_from(&voter.records()) {
            Ok(store) => store,
            Err(e) => panic!("the start reads the command that was decided: {:?}", e.0),
        };
        assert_same(&State::of(&started), &before[0], "after the start");
    }
}

/// Compaction waits below the first record of facts past the published image,
/// and an image is published once its pointer is durable, not when it is taken.
#[test]
fn compaction_waits_for_the_pointer_and_not_for_the_image() {
    let mut commands = Commands::new(1);
    let mut voter = Voter::new(true, None);
    for _ in 0..6 {
        voter.run(&[a_put(&mut commands, b"k")]);
    }
    let compact = CanonicalOperation::Compact { revision: rev(6) };
    voter.run(&[commands.command(compact)]);
    let held = |voter: &Voter| voter.store().reader(DOMAIN).unwrap().held_revision();
    assert_eq!(held(&voter), Some(KvRevision::ZERO));
    assert_eq!(voter.collect(), GcTurn::Done(KvRevision::ZERO));
    assert_eq!(voter.collect(), GcTurn::Idle);

    let (_, pointer) = voter.take_image();
    let store = voter.domain().store_mut().store_mut();
    store.queue_checkpoint(DOMAIN, &pointer).unwrap();
    assert_eq!(
        held(&voter),
        Some(KvRevision::ZERO),
        "a crash now starts from the image before, and needs every version"
    );
    assert_eq!(voter.collect(), GcTurn::Idle);
    let store = voter.domain().store_mut().store_mut();
    store.append_pending().unwrap();
    store.take_published(DOMAIN).expect("carried").unwrap();
    assert_eq!(held(&voter), None);
    assert!(matches!(voter.collect(), GcTurn::Queued(n) if n > 0));

    // What the next put replaced stays again.
    voter.run(&[a_put(&mut commands, b"k")]);
    assert_eq!(held(&voter), Some(rev(6)));
}

/// A start reads the facts of what wrote nothing too, for which compaction
/// doesn't wait. So that it doesn't wait says nothing of what a start reads.
#[test]
fn facts_of_what_wrote_nothing_are_past_the_image_too() {
    let mut commands = Commands::new(1);
    let mut voter = Voter::new(true, None);
    let waits = |voter: &Voter| {
        let reader = voter.store().reader(DOMAIN).unwrap();
        (reader.held_revision().is_some(), reader.facts_past_image())
    };
    assert_eq!(waits(&voter), (false, false));
    voter.run(&[a_put(&mut commands, b"k")]);
    assert_eq!(waits(&voter), (true, true));
    let (_, before) = voter.take_image();
    let none = CanonicalOperation::Range(RangeOp {
        range: KeyRange::exact(b"none".to_vec()),
        revision: None,
        limit: 0,
        keys_only: false,
        count_only: false,
    });
    voter.run(&[commands.command(none)]);
    assert!(has_facts(voter.records().last().unwrap()));
    let store = voter.domain().store_mut().store_mut();
    store.publish_checkpoint(DOMAIN, &before).unwrap();
    assert_eq!(
        waits(&voter),
        (false, true),
        "the image is of before the read"
    );
    voter.publish();
    assert_eq!(waits(&voter), (false, false));
}

/// A voter that goes back to the release before the one that writes facts, or
/// that is told to write rows again, still has facts in its journal: until an
/// image has them, compaction waits, after every start.
#[test]
fn a_voter_that_writes_rows_again_waits_for_an_image_of_the_facts() {
    let mut commands = Commands::new(1);
    let mut voter = Voter::new(true, None);
    for _ in 0..4 {
        voter.run(&[a_put(&mut commands, b"k")]);
    }
    voter.facts = false;
    for _ in 0..2 {
        voter.restart().unwrap();
        voter.run(&[a_put(&mut commands, b"k")]);
        assert!(!has_facts(voter.records().last().unwrap()));
        let reader = voter.store().reader(DOMAIN).unwrap();
        assert_eq!(reader.held_revision(), Some(KvRevision::ZERO));
    }
    let compact = CanonicalOperation::Compact { revision: rev(6) };
    voter.run(&[commands.command(compact)]);
    assert_eq!(voter.collect(), GcTurn::Done(KvRevision::ZERO));
    voter.publish();
    assert!(matches!(voter.collect(), GcTurn::Queued(n) if n > 0));
}

/// A candidate reports what its journal has, before its projection has it. Of
/// facts it takes that the command executed, and where. What it leaves out it
/// refuses to be asked for.
#[test]
fn a_candidates_cut_over_facts_has_what_the_protocol_reads() {
    for framed in [false, true] {
        let mut commands = Commands::new(1);
        let groups = [
            [b"a", b"b"].map(|key| a_put(&mut commands, key)).to_vec(),
            [b"a", b"c"].map(|key| a_put(&mut commands, key)).to_vec(),
        ];
        let voters = [false, true].map(|facts| {
            let mut voter = Voter::new(facts, None);
            if framed {
                voter.decide_by_frame();
            }
            voter.run(&groups[0]);
            voter.take_in(&groups[1]);
            voter.execute(&groups[1], false);
            voter
        });
        let [rows, facts] = voters.each_ref().map(|v| v.store().recovery_cut(DOMAIN));
        let (rows, facts) = (rows.unwrap(), facts.unwrap());
        let read = |collection: Collection, key: &[u8]| {
            let key = key.to_vec();
            [
                rows.get(collection.id(), &key),
                facts.get(collection.id(), &key),
            ]
        };
        let epoch = ConfigurationEpoch::ZERO;
        let budget = ViewBudget::default();
        let [of_rows, of_facts] = [
            read_protocol(&rows, epoch, budget),
            read_protocol(&facts, epoch, budget),
        ];
        let of_rows = of_rows.unwrap();
        assert_eq!(of_facts.unwrap(), of_rows);
        assert_eq!(of_rows.executed_commands().len(), 4, "framed {framed}");
        let newest = coord_store_api::registry::meta_fields::KV_REVISION;
        let [a, b] = read(Collection::MetaV1, newest);
        assert_eq!(a, b);
        let event = coord_storage::codecs::event_key(rev(1), 0);
        let [a, b] = read(Collection::EventsV1, &event);
        assert!(a.unwrap().is_some());
        assert_eq!(b.unwrap_err().class, ErrorClass::Unsupported);
    }
}

/// The journals of two voters that ran the same commands, one of which wrote
/// facts, as the release that reads facts first had them. Each line has whose
/// record it is, and the record. A later release opens both, and has the same
/// from either.
#[test]
fn a_journal_with_facts_still_opens() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/facts/journals.txt");
    if std::env::var_os("COORD_STORAGE_WRITE_FIXTURES").is_some() {
        let mut commands = Commands::new(7);
        let by_command: Vec<_> = (0..3).map(|_| commands.group(false)).collect();
        let by_frame: Vec<_> = (0..3).map(|_| commands.group(true)).collect();
        let mut out = String::new();
        for mut voter in two_after(&by_command) {
            voter.decide_by_frame();
            by_frame.iter().for_each(|group| {
                voter.run(group);
            });
            for record in voter.records() {
                let bytes = record.encode().unwrap();
                let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                let whose = if voter.facts { "facts" } else { "rows" };
                out += &format!("{whose} {hex}\n");
            }
        }
        std::fs::write(path, out).unwrap();
        return;
    }
    let text = std::fs::read_to_string(path).unwrap();
    let of = |whose: &str| -> Vec<JournalRecordV1> {
        let bytes = |hex: &str| -> Vec<u8> {
            let digits = |at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap();
            (0..hex.len()).step_by(2).map(digits).collect()
        };
        text.lines()
            .filter_map(|line| line.strip_prefix(whose)?.strip_prefix(' '))
            .map(|hex| JournalRecordV1::decode(&bytes(hex)).unwrap())
            .collect()
    };
    let (rows, facts) = (of("rows"), of("facts"));
    assert_eq!(rows.len(), facts.len());
    assert!(!rows.iter().any(has_facts));
    assert!(facts.iter().filter(|r| has_facts(r)).count() > 10);
    let [rows, facts] = [rows, facts].map(|records| match start_from(&records) {
        Ok(store) => State::of(&store),
        Err(e) => panic!("{:?}", e.0),
    });
    assert_same(&facts, &rows, "from facts");
}
