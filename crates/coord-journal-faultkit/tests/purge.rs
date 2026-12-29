//! The journal's file purge under crashes (task-d141).
//!
//! A workload appends one record a group through many small files,
//! publishes a checkpoint pointer, retires the prefix it represents,
//! purges, and appends again. A crash at every operation, under several
//! tails, and with the purge's deletions not yet covered by a directory
//! sync, must reopen with every acknowledged record and the same retained
//! records: the files a crash puts back hold only entries the stream
//! retired, or the entries the purge copied to the rewrite queue.
//!
//! Two shapes: `NARROW` deletes many files and rewrites one batch;
//! `WIDE` rewrites several batches into one rewrite file, the run a crash
//! once left as a file the tail guard refused.

mod common;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::{group, identity, key, origin, quietly_drop};
use coord_journal_api::engine::{JournalEngine, ReadBudget};
use coord_journal_api::frontier::{CheckpointPointerV1, LOCAL_CHECKPOINT_FORMAT_V1};
use coord_journal_api::record::{
    GENESIS_PREDECESSOR, JOURNAL_RECORD_FORMAT_V1, JournalRecordV1, LifecycleRecordV1, RecordBody,
    RecordDraft, RecordExpectation,
};
use coord_journal_api::stream::{ShardId, StorageStreamId, StreamAllocator};
use coord_journal_faultkit::{FaultFs, FaultPlan, Op, Shared, Tail};
use coord_journal_raft_engine::{JournalOptions, RaftEngineJournal};
use coord_types::identity::Digest32;
use coord_types::ids::LocalJournalSeq;

/// Records appended after the purge, one a group.
const AFTER: u64 = 2;

/// What the workload writes, and the journal's files.
#[derive(Clone, Copy, Debug)]
struct Shape {
    /// Records appended before the pointer, the genesis among them.
    before: u64,
    /// The pointer represents through this sequence.
    represented: u64,
    /// A record's value, in bytes (plus a little a record).
    size: usize,
    /// The engine's target file size.
    file: u64,
    /// The engine's purge threshold.
    threshold: u64,
}

/// Files of about one record each and a threshold a few files reach: the
/// purge deletes most files and rewrites the few live records left in
/// them in one batch.
const NARROW: Shape = Shape {
    before: 14,
    represented: 10,
    size: 600,
    file: 1024,
    threshold: 4 * 1024,
};

/// Records large enough, and few enough left live below the engine's
/// rewrite watermark, that the purge rewrites them in several batches
/// (at most 128 KiB each) into one rewrite file.
const WIDE: Shape = Shape {
    before: 60,
    represented: 30,
    size: 40_000,
    file: 512 * 1024,
    threshold: 1024 * 1024,
};

impl Shape {
    fn options(&self) -> JournalOptions {
        JournalOptions {
            target_file_size_bytes: self.file,
            purge_threshold_bytes: self.threshold,
            ..JournalOptions::default()
        }
    }

    fn pointer(&self, stream: StorageStreamId) -> CheckpointPointerV1 {
        CheckpointPointerV1 {
            origin: origin(stream),
            represented: LocalJournalSeq::new(self.represented).unwrap(),
            format: LOCAL_CHECKPOINT_FORMAT_V1,
            manifest_digest: Digest32([5; 32]),
            checkpoint_id: Digest32([6; 32]),
        }
    }

    /// Every record the workload appends, in order: the genesis, the
    /// transitions, the pointer, then `AFTER` transitions.
    fn chain(&self, stream: StorageStreamId) -> Vec<JournalRecordV1> {
        let mut out = vec![genesis(stream)];
        while (out.len() as u64) < self.before {
            let tag = out.len() as u8;
            let next = noisy_after(out.last().unwrap(), tag, self.size + 37 * usize::from(tag));
            out.push(next);
        }
        let prev = out.last().unwrap();
        let published = JournalRecordV1::seal(RecordDraft {
            origin: origin(stream),
            seq: prev.seq().checked_next().unwrap(),
            predecessor: prev.digest(),
            body: RecordBody::PublishLocalCheckpoint(self.pointer(stream)),
        })
        .unwrap();
        out.push(published);
        for _ in 0..AFTER {
            let tag = out.len() as u8;
            let next = noisy_after(out.last().unwrap(), tag, self.size + 37 * usize::from(tag));
            out.push(next);
        }
        out
    }
}

fn genesis(stream: StorageStreamId) -> JournalRecordV1 {
    JournalRecordV1::seal(RecordDraft {
        origin: origin(stream),
        seq: LocalJournalSeq::new(1).unwrap(),
        predecessor: GENESIS_PREDECESSOR,
        body: RecordBody::Lifecycle(LifecycleRecordV1::Genesis {
            format: JOURNAL_RECORD_FORMAT_V1,
        }),
    })
    .unwrap()
}

/// A record after `prev` whose value is `size` bytes that don't compress.
/// The engine compresses a batch over its threshold, and the purge's
/// rewrite batches many entries, so repeated bytes would rewrite to
/// almost nothing and never take more than one batch.
fn noisy_after(prev: &JournalRecordV1, tag: u8, size: usize) -> JournalRecordV1 {
    let mut body = common::transition(tag, 0);
    if let RecordBody::ProtocolTransition { updates, .. } = &mut body {
        let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ u64::from(tag);
        updates[0].value = Some(
            (0..size)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect(),
        );
    }
    JournalRecordV1::seal(RecordDraft {
        origin: *prev.origin(),
        seq: prev.seq().checked_next().unwrap(),
        predecessor: prev.digest(),
        body,
    })
    .unwrap()
}

/// What the workload saw acknowledged before the faults stopped it.
#[derive(Debug, Default)]
struct Acked {
    created: bool,
    stream: Option<StorageStreamId>,
    through: Option<LocalJournalSeq>,
    attempted: Option<LocalJournalSeq>,
    retired: bool,
    purged: bool,
    /// The ordinals the purge's operations took.
    purge_ops: Option<(u64, u64)>,
}

/// `f`'s value, if it returned `Ok` before any crash.
fn ok<T, E>(shared: &Shared, f: impl FnOnce() -> Result<T, E>) -> Option<T> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) if !shared.is_frozen() => Some(value),
        _ => None,
    }
}

fn workload(shape: Shape, root: &Path, fs: Arc<FaultFs>, shared: &Shared) -> Acked {
    let mut acked = Acked::default();
    let Some(mut journal) = ok(shared, || {
        RaftEngineJournal::create_with_file_system(root, identity(), &shape.options(), fs)
    }) else {
        return acked;
    };
    acked.created = true;
    let mut allocator = StreamAllocator::new();
    let mapping = allocator.allocate(key(), ShardId::new(0).unwrap()).unwrap();
    if ok(shared, || {
        journal.persist_mapping(allocator.high_water(), &mapping)
    })
    .is_none()
    {
        quietly_drop(journal);
        return acked;
    }
    let stream = mapping.stream;
    acked.stream = Some(stream);
    let all = shape.chain(stream);
    let before = shape.before as usize;
    let mut n = 0u64;
    let mut append =
        |journal: &mut RaftEngineJournal<FaultFs>, acked: &mut Acked, r: &JournalRecordV1| {
            n += 1;
            acked.attempted = Some(r.seq());
            let g = group(n, stream, vec![r.clone()]);
            let done = ok(shared, || journal.append_group(&g)).is_some();
            if done {
                acked.through = Some(r.seq());
            }
            done
        };
    for r in &all[..=before] {
        if !append(&mut journal, &mut acked, r) {
            quietly_drop(journal);
            return acked;
        }
    }
    if ok(shared, || {
        journal.retire_prefix(stream, &shape.pointer(stream))
    })
    .is_none()
    {
        quietly_drop(journal);
        return acked;
    }
    acked.retired = true;
    let from = shared.ops() + 1;
    let purged = ok(shared, || journal.maintain()).is_some();
    acked.purge_ops = Some((from, shared.ops()));
    if !purged {
        quietly_drop(journal);
        return acked;
    }
    acked.purged = true;
    for r in &all[before + 1..] {
        if !append(&mut journal, &mut acked, r) {
            break;
        }
    }
    quietly_drop(journal);
    acked
}

/// Reopen with the real file system and hold the journal to what was
/// acknowledged: every acknowledged record, the workload's own records
/// and nothing else, contiguous from where the stream is retained to its
/// head, and, once records past the pointer were acknowledged, everything
/// above what the pointer represents.
fn check(shape: Shape, root: &Path, acked: &Acked, case: &str) {
    let journal = match RaftEngineJournal::open_existing(root, identity(), &shape.options()) {
        Ok(journal) => journal,
        Err(e) => {
            assert!(!acked.created, "{case}: created journal refused: {e:?}");
            return;
        }
    };
    let Some(stream) = acked.stream else {
        return;
    };
    assert!(
        journal
            .mappings()
            .unwrap()
            .1
            .iter()
            .any(|m| m.stream == stream),
        "{case}: acknowledged mapping lost"
    );
    let all = shape.chain(stream);
    let from = journal.retained_from(stream).unwrap();
    let mut held = Vec::new();
    let mut after = from;
    loop {
        let page = journal
            .read_suffix(stream, after, ReadBudget::new(4, u32::MAX))
            .unwrap_or_else(|e| panic!("{case}: read after {after:?}: {e:?}"));
        if let Some(last) = page.records.last() {
            after = last.seq();
        }
        held.extend(page.records);
        if page.exhausted {
            break;
        }
    }
    for (i, r) in held.iter().enumerate() {
        let seq = from.get() + 1 + i as u64;
        assert_eq!(r.seq().get(), seq, "{case}: gap at {seq}");
        assert_eq!(r, &all[seq as usize - 1], "{case}: record {seq} differs");
    }
    if held.first().is_some_and(|r| r.seq().get() == 1) {
        let mut expect = RecordExpectation::genesis(origin(stream));
        for r in &held {
            r.verify(&expect)
                .unwrap_or_else(|e| panic!("{case}: chain broken at {:?}: {e:?}", r.seq()));
            expect = expect.after(r).unwrap();
        }
    }
    let head = held.last().map(|r| r.seq());
    if let Some(through) = acked.through {
        assert!(
            head.is_some_and(|h| h >= through),
            "{case}: acknowledged through {through:?}, reopened head {head:?}"
        );
    }
    assert!(
        head.is_none_or(|h| Some(h) <= acked.attempted),
        "{case}: head {head:?} past anything attempted ({:?})",
        acked.attempted
    );
    if acked.retired {
        // A retirement that returned is durable: the stream is retained
        // from exactly what the pointer represents, never from below it.
        assert_eq!(
            from.get(),
            shape.represented,
            "{case}: a returned retirement, retained from {from:?}"
        );
    } else if acked.through.is_some_and(|t| t.get() > shape.represented) {
        assert!(
            from.get() <= shape.represented,
            "{case}: retained from {from:?}, past the pointer's {}",
            shape.represented
        );
    }
}

/// A fault-free run's operations, and what it acknowledged.
fn census(shape: Shape) -> (Vec<Op>, Acked) {
    let dir = tempfile::tempdir().unwrap();
    let (fs, shared) = FaultFs::new(FaultPlan::default());
    let acked = workload(shape, &dir.path().join("j"), fs, &shared);
    assert!(acked.purged, "{shape:?}: the census never purged");
    let ops = shared
        .log()
        .into_iter()
        .filter(|op| !matches!(op, Op::Rejected | Op::Failed))
        .collect();
    (ops, acked)
}

/// The purge's operations in a census.
fn purge_ops<'a>(ops: &'a [Op], acked: &Acked) -> &'a [Op] {
    let (from, to) = acked.purge_ops.unwrap();
    &ops[from as usize - 1..to as usize]
}

/// The ordinal of the purge's directory sync.
fn purge_dir_sync(ops: &[Op], acked: &Acked) -> u64 {
    let (from, _) = acked.purge_ops.unwrap();
    let i = purge_ops(ops, acked)
        .iter()
        .position(|op| matches!(op, Op::DirSync { .. }))
        .expect("the purge syncs the directory");
    from + i as u64
}

fn log_files(root: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(root)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".raftlog") || n.ends_with(".rewrite"))
        .collect();
    names.sort();
    names
}

/// Retired journal files get deleted: the purge after a retirement deletes
/// the files that held only the retired prefix, syncs the directory once,
/// and the journal reopens with the same records.
#[test]
fn a_purge_after_a_retirement_deletes_the_retired_files_for_good() {
    let shape = NARROW;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("j");
    let (fs, shared) = FaultFs::new(FaultPlan::default());
    let mut journal =
        RaftEngineJournal::create_with_file_system(&root, identity(), &shape.options(), fs)
            .unwrap();
    let mut allocator = StreamAllocator::new();
    let mapping = allocator.allocate(key(), ShardId::new(0).unwrap()).unwrap();
    journal
        .persist_mapping(allocator.high_water(), &mapping)
        .unwrap();
    let stream = mapping.stream;
    let all = shape.chain(stream);
    for (i, r) in all[..=shape.before as usize].iter().enumerate() {
        journal
            .append_group(&group(i as u64 + 1, stream, vec![r.clone()]))
            .unwrap();
    }
    journal
        .retire_prefix(stream, &shape.pointer(stream))
        .unwrap();
    let before = log_files(&root);
    let dir_syncs = |shared: &Shared| {
        shared
            .log()
            .iter()
            .filter(|op| matches!(op, Op::DirSync { .. }))
            .count()
    };
    let synced = dir_syncs(&shared);
    journal.maintain().unwrap();
    let after = log_files(&root);
    let gone: Vec<&String> = before.iter().filter(|f| !after.contains(f)).collect();
    // A file of about one record each: every append file but the last few
    // held only retired records, and the creation's and the mapping's
    // metadata, which the purge rewrote.
    let appended = before.iter().filter(|f| f.ends_with(".raftlog")).count();
    assert!(
        gone.len() + 4 >= appended,
        "the retired files were not deleted: {before:?} -> {after:?}"
    );
    assert!(
        after.iter().filter(|f| f.ends_with(".raftlog")).count() <= 4,
        "{after:?}"
    );
    assert_eq!(
        journal.stats().unwrap().purged_files,
        gone.len() as u64,
        "{gone:?}"
    );
    assert_eq!(dir_syncs(&shared), synced + 1, "one directory sync a purge");
    assert!(
        shared.unsynced_deletes().is_empty(),
        "the purge returned with deletions a crash would undo"
    );
    // A purge with nothing to delete syncs nothing.
    journal.maintain().unwrap();
    assert_eq!(dir_syncs(&shared), synced + 1);
    drop(journal);
    let through = LocalJournalSeq::new(shape.before + 1).unwrap();
    let acked = Acked {
        created: true,
        stream: Some(stream),
        through: Some(through),
        attempted: Some(through),
        ..Acked::default()
    };
    check(shape, &root, &acked, "fault-free purge");
}

/// The kit puts back a file whose delete no directory sync covered, and a
/// journal opened over every file the purge deleted holds the same
/// records: the directory sync is what makes the purge stick, not what
/// keeps the journal right.
#[test]
fn files_a_purge_deleted_come_back_without_its_directory_sync_and_change_nothing() {
    for shape in [NARROW, WIDE] {
        let (ops, census_acked) = census(shape);
        let deletes = purge_ops(&ops, &census_acked)
            .iter()
            .filter(|op| matches!(op, Op::Dir { what } if what.starts_with("delete")))
            .count();
        assert!(deletes >= 3, "{shape:?}: the purge deleted {deletes} files");
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("j");
        // The crash right after the purge, before a rotation's directory
        // sync could cover its deletions.
        let plan = FaultPlan {
            lie_on_dir_sync_at: Some(purge_dir_sync(&ops, &census_acked)),
            crash_after: Some(census_acked.purge_ops.unwrap().1),
            ..FaultPlan::default()
        };
        let (fs, shared) = FaultFs::new(plan);
        let acked = workload(shape, &root, fs, &shared);
        assert!(
            acked.retired && !acked.purged,
            "the crash is the purge's last operation"
        );
        let back = shared.unsynced_deletes();
        assert_eq!(back.len(), deletes, "{back:?}");
        shared.materialize(Tail::All).unwrap();
        for path in &back {
            assert!(path.exists(), "{path:?} did not come back");
        }
        check(
            shape,
            &root,
            &acked,
            &format!("{shape:?}: the purge's deletions undone"),
        );
    }
}

/// A crash between the purge's deletes and its directory sync can leave
/// any subset of the deleted files in place, not only all of them: each
/// subset reopens to the same records. The engine reads the files after
/// the last gap in their sequence, and the entries of those it reads are
/// retired by compactions it reads after them, or the rewrite holds them.
/// The files before the gap, which the engine skips, the open deletes.
#[test]
fn any_subset_of_the_purged_files_coming_back_changes_nothing() {
    let shape = NARROW;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("j");
    let (ops, census_acked) = census(shape);
    let plan = FaultPlan {
        lie_on_dir_sync_at: Some(purge_dir_sync(&ops, &census_acked)),
        crash_after: Some(census_acked.purge_ops.unwrap().1),
        ..FaultPlan::default()
    };
    let (fs, shared) = FaultFs::new(plan);
    let acked = workload(shape, &root, fs, &shared);
    let back = shared.unsynced_deletes();
    assert!(
        (3..=12).contains(&back.len()),
        "{} files deleted: the subsets would be too few or too many",
        back.len()
    );
    shared.materialize(Tail::All).unwrap();
    let saved: Vec<(PathBuf, Vec<u8>)> = back
        .iter()
        .map(|p| (p.clone(), std::fs::read(p).unwrap()))
        .collect();
    let live = dir.path().join("live");
    copy_dir(&root, &live);
    for p in &back {
        std::fs::remove_file(live.join(p.file_name().unwrap())).unwrap();
    }
    for mask in 0u32..(1 << saved.len()) {
        let case = dir.path().join(format!("m{mask}"));
        copy_dir(&live, &case);
        for (i, (p, bytes)) in saved.iter().enumerate() {
            if mask & (1 << i) != 0 {
                std::fs::write(case.join(p.file_name().unwrap()), bytes).unwrap();
            }
        }
        let what = format!("purged files back: {mask:#b}");
        check(shape, &case, &acked, &what);
        // The open deleted the files the engine skipped, before a gap in
        // their sequence: what is left is one run a queue, and opens to
        // the same records again.
        for suffix in [".raftlog", ".rewrite"] {
            let seqs: Vec<u64> = log_files(&case)
                .iter()
                .filter_map(|n| n.strip_suffix(suffix)?.parse().ok())
                .collect();
            assert!(
                seqs.windows(2).all(|w| w[1] == w[0] + 1),
                "{what}: {suffix} files left {seqs:?}"
            );
        }
        check(shape, &case, &acked, &format!("{what}, reopened"));
        std::fs::remove_dir_all(&case).unwrap();
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
}

/// A crash at every operation of the workload, the purge's included,
/// under several tails: every reopen keeps every acknowledged record and
/// the records the stream retains.
fn crash_everywhere(shape: Shape, tails: &[Tail]) {
    let (ops, _) = census(shape);
    let total = ops.len() as u64;
    for k in 1..=total {
        for &tail in tails {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("j");
            let plan = FaultPlan {
                crash_after: Some(k),
                ..FaultPlan::default()
            };
            let (fs, shared) = FaultFs::new(plan);
            let acked = workload(shape, &root, fs, &shared);
            assert!(shared.is_frozen(), "crash after {k}: never reached");
            shared.materialize(tail).unwrap();
            check(
                shape,
                &root,
                &acked,
                &format!("{shape:?}: crash after {k} of {total}, {tail:?}"),
            );
        }
    }
}

#[test]
fn a_crash_at_every_operation_around_a_narrow_purge_keeps_every_acknowledged_record() {
    crash_everywhere(
        NARROW,
        &[
            Tail::None,
            Tail::All,
            Tail::SeededSectors(1),
            Tail::SeededSectors(2),
            Tail::SeededSectors(3),
        ],
    );
}

/// The rewrite of several batches: without the guard's sync after each
/// rewrite write, a crash inside it left a torn batch with a whole one
/// after it, and the guard refused the journal ("a whole batch follows
/// the broken one").
#[test]
fn a_crash_at_every_operation_around_a_wide_purge_keeps_every_acknowledged_record() {
    let (ops, acked) = census(WIDE);
    let purge = purge_ops(&ops, &acked);
    let rewrites = purge
        .iter()
        .filter(|op| matches!(op, Op::Write { file, .. } if file.ends_with(".rewrite")))
        .count();
    assert!(
        rewrites >= 3,
        "the purge rewrote in {rewrites} writes: {purge:?}"
    );
    // Each rewrite write is synced before the next write of its file.
    let mut dirty: Option<&str> = None;
    for op in purge {
        match op {
            Op::Write { file, .. } if file.ends_with(".rewrite") => {
                assert!(dirty.is_none(), "two unsynced rewrite writes: {purge:?}");
                dirty = Some(file);
            }
            Op::Sync { file } if dirty == Some(file.as_str()) => dirty = None,
            _ => {}
        }
    }
    crash_everywhere(
        WIDE,
        &[
            Tail::None,
            Tail::All,
            Tail::SeededSectors(1),
            Tail::SeededSectors(2),
        ],
    );
}

/// The open deletes only the files the engine skipped, below its first
/// live file of each queue, and only once the journal has validated
/// (#392 review). A directory named like a later log file, past a gap, is
/// no file the engine reads, and doesn't make the live run look stale; an
/// open refused for its identity deletes nothing.
#[test]
fn the_open_deletes_only_what_the_engine_skipped_and_only_after_validating() {
    let shape = NARROW;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("j");
    let (ops, census_acked) = census(shape);
    let plan = FaultPlan {
        lie_on_dir_sync_at: Some(purge_dir_sync(&ops, &census_acked)),
        crash_after: Some(census_acked.purge_ops.unwrap().1),
        ..FaultPlan::default()
    };
    let (fs, shared) = FaultFs::new(plan);
    let acked = workload(shape, &root, fs, &shared);
    let mut back = shared.unsynced_deletes();
    back.sort();
    assert!(back.len() >= 2, "{back:?}: no gap to leave");
    shared.materialize(Tail::All).unwrap();
    // The lowest purged file back, the rest gone: a gap above it.
    let stale = back[0].file_name().unwrap().to_owned();
    for p in &back[1..] {
        std::fs::remove_file(p).unwrap();
    }
    assert!(root.join(&stale).is_file());
    let beyond = root.join("0000000000009999.raftlog");
    std::fs::create_dir(&beyond).unwrap();
    let held = log_files(&root);

    let other = coord_journal_raft_engine::JournalIdentity {
        replica: coord_types::ids::ReplicaId([0x55; 16]),
        ..identity()
    };
    assert!(RaftEngineJournal::open_existing(&root, other, &shape.options()).is_err());
    assert_eq!(log_files(&root), held, "a refused open deleted something");

    for round in ["first open", "second open"] {
        check(shape, &root, &acked, round);
        assert!(
            !root.join(&stale).exists(),
            "{round}: the skipped file stays"
        );
        assert!(beyond.is_dir(), "{round}: the directory went");
        let left: Vec<String> = held
            .iter()
            .filter(|n| n.as_str() != stale.to_str().unwrap())
            .cloned()
            .collect();
        assert_eq!(log_files(&root), left, "{round}: a live file went");
    }
}
