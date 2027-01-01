//! task-j05 step 1: the pinned raft-engine journal over [`FaultFs`].
//!
//! Every counted file operation of a small workload is a crash point; each
//! is crashed under every tail policy, and the journal reopened over the
//! crash image must hold every group it acknowledged, as a chain that
//! verifies, and nothing past what was attempted. Write failures, ENOSPC
//! and sync failures are scripted at every ordinal they can hit. The audit
//! names the files the journal touches without the adapter.

mod common;

use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use coord_journal_faultkit::{FaultFs, FaultPlan, Op, Tail};
use coord_journal_raft_engine::{DirSync, JournalOptions};

use common::*;

// ---------------------------------------------------------------------------
// The matrix
// ---------------------------------------------------------------------------

#[test]
fn the_census_counts_writes_and_syncs_of_the_log() {
    let ops = census();
    eprintln!("census: {} operations: {ops:?}", ops.len());
    let writes = ops.iter().filter(|o| matches!(o, Op::Write { .. })).count();
    let syncs = ops.iter().filter(|o| matches!(o, Op::Sync { .. })).count();
    // One synced write a group at least: the creation's metadata, the
    // mapping, and every group.
    assert!(writes >= usize::from(GROUPS) + 2, "{ops:?}");
    assert!(syncs >= usize::from(GROUPS) + 2, "{ops:?}");
}

#[test]
fn a_crash_at_every_operation_keeps_every_acknowledged_group() {
    let total = census().len() as u64;
    // Sector tears: the remains a device that writes a sector whole or
    // not at all can leave, which the tail guard must open with everything
    // acknowledged. Byte tears are `recovery.rs`'s.
    let tails = [
        Tail::None,
        Tail::All,
        Tail::SeededSectors(1),
        Tail::SeededSectors(2),
        Tail::SeededSectors(3),
        Tail::SeededSectors(4),
    ];
    for k in 1..=total {
        for tail in tails {
            let plan = FaultPlan {
                crash_after: Some(k),
                ..FaultPlan::default()
            };
            run(
                plan,
                Some(tail),
                &format!("crash after {k} of {total}, {tail:?}"),
            );
        }
    }
}

/// Every subset of the unsynced sectors ([`Tail::Sectors`]) at every
/// crash point, over files small enough that the workload rotates: the
/// guard opens each with every acknowledged group. One mask applies to
/// every dirty file at once, so where two files are dirty the combinations
/// across them are those of the same mask, and the seeded sector tears
/// sample the rest (#211 re-review): within a file this is exhaustive,
/// across files it is not.
#[test]
fn each_sector_subset_on_every_dirty_file_at_every_crash_point_keeps_every_group() {
    let small = JournalOptions {
        target_file_size_bytes: 1024,
        ..options()
    };
    let total = {
        let dir = tempfile::tempdir().unwrap();
        let (fs, shared) = FaultFs::new(FaultPlan::default());
        workload_with(&dir.path().join("j"), fs, &shared, &small);
        shared
            .log()
            .iter()
            .filter(|op| !matches!(op, Op::Rejected | Op::Failed))
            .count() as u64
    };
    let (mut cases, mut widest) = (0u64, 0usize);
    for k in 1..=total {
        let plan = FaultPlan {
            crash_after: Some(k),
            ..FaultPlan::default()
        };
        let mut mask = 0u64;
        loop {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("j");
            let (fs, shared) = FaultFs::new(plan);
            let acked = workload_with(&root, fs, &shared, &small);
            assert!(shared.is_frozen(), "crash after {k}: never reached");
            let pieces = shared.unsynced_pieces();
            assert!(pieces <= 12, "crash after {k}: {pieces} pieces");
            widest = widest.max(pieces);
            shared.materialize(Tail::Sectors(mask)).unwrap();
            check_with(
                &root,
                &acked,
                &format!("crash after {k} of {total}, sectors {mask:#b} of {pieces}"),
                &small,
            );
            cases += 1;
            mask += 1;
            if mask >= 1 << pieces {
                break;
            }
        }
    }
    eprintln!("sector subsets: {cases} crash images over {total} crash points, widest {widest}");
}

#[test]
fn a_failed_write_never_acknowledges_and_loses_nothing_acknowledged() {
    let ops = census();
    for (i, op) in ops.iter().enumerate() {
        if !matches!(op, Op::Write { .. }) {
            continue;
        }
        let n = i as u64 + 1;
        for prefix in [0, 512, 4096] {
            for tail in [None, Some(Tail::None), Some(Tail::SeededSectors(n))] {
                // With a crash tail, the crash lands at the fault itself,
                // so no later sync (the close's among them) persists what
                // the fault left unsynced.
                let plan = FaultPlan {
                    fail_write_at: Some(n),
                    crash_after: tail.map(|_| n),
                    fail_write_prefix: prefix,
                    ..FaultPlan::default()
                };
                let case = format!("write {n} fails after {prefix} bytes, then {tail:?}");
                let (shared, acked) = run(plan, tail, &case);
                assert!(shared.log().contains(&Op::Failed), "write {n} not reached");
                // The call that issued the failed write never returned
                // `Ok`: with the crash at the same ordinal, recovery is
                // checked only against earlier acknowledgements, which
                // would pass an engine that swallowed the error (#210
                // review). Every write of the census is a call's, so each
                // is checked, not a floor over the matrix.
                let c = acked
                    .call_at(n)
                    .unwrap_or_else(|| panic!("{case}: write {n} fell inside no call"));
                assert!(!c.ok, "{case}: the {} call returned Ok", c.what);
            }
        }
    }
}

/// Where the zeroes ahead of the appends go: past the end of the group
/// just written and inside what the engine preallocated, so never over a
/// byte a group holds, and before that group's sync, so the groups that
/// land on them write no block for the first time. With none asked for,
/// none are written.
#[test]
fn zeroes_go_only_past_the_data_and_the_groups_after_land_on_them() {
    // About three of the workload's groups a step.
    let options = JournalOptions {
        zero_ahead_bytes: 4096,
        ..options()
    };
    let dir = tempfile::tempdir().unwrap();
    let (fs, shared) = FaultFs::new(FaultPlan::default());
    workload_with(&dir.path().join("j"), fs, &shared, &options);
    // Of each file: the end of its data, of its zeroes, and its length.
    let mut files: std::collections::BTreeMap<String, (u64, u64, u64)> = Default::default();
    let mut landed = 0;
    let log = shared.log();
    for (i, op) in log.iter().enumerate() {
        match op {
            Op::SetLen { file, len } => files.entry(file.clone()).or_default().2 = *len,
            Op::Write { file, offset, len } => {
                let (data, zeroed, _) = files.entry(file.clone()).or_default();
                assert_eq!(*offset, *data, "operation {i} of {log:?}");
                *data = offset + *len as u64;
                landed += usize::from(*data <= *zeroed);
            }
            Op::Zeroes { file, offset, len } => {
                let (data, zeroed, length) = files.entry(file.clone()).or_default();
                let end = offset + *len as u64;
                assert_eq!(
                    *offset, *data,
                    "operation {i} is not past the data: {log:?}"
                );
                assert!(end <= *length, "operation {i} grew the file: {log:?}");
                assert!(*data > *zeroed, "operation {i} wrote zeroes early: {log:?}");
                assert!(
                    matches!(&log[i + 1], Op::Sync { file: synced } if synced == file),
                    "operation {i} is not under its group's sync: {log:?}"
                );
                *zeroed = end;
            }
            _ => {}
        }
    }
    assert!(landed >= 4, "{landed} groups landed on zeroes: {log:?}");

    let dir = tempfile::tempdir().unwrap();
    let (fs, shared) = FaultFs::new(FaultPlan::default());
    let none = JournalOptions {
        zero_ahead_bytes: 0,
        ..options
    };
    workload_with(&dir.path().join("j"), fs, &shared, &none);
    let log = shared.log();
    assert!(
        !log.iter().any(|op| matches!(op, Op::Zeroes { .. })),
        "{log:?}"
    );
}

/// A failed write of zeroes ahead of the appends fails nothing: they are
/// part of no group, so the call whose turn they fell in is answered on its
/// own bytes, and what it acknowledged is there after a crash. EIO after a
/// part of them, one refusal for want of space and a device that stays
/// full, each with the process going on and with a crash at the fault.
#[test]
fn a_failed_write_of_zeroes_fails_no_append() {
    let ops = census();
    let zeroes: Vec<u64> = (1u64..)
        .zip(&ops)
        .filter(|(_, op)| matches!(op, Op::Zeroes { .. }))
        .map(|(n, _)| n)
        .collect();
    assert!(!zeroes.is_empty(), "the workload writes no zeroes ahead");
    for n in zeroes {
        let faults = [
            ("EIO", Some(n), None),
            ("one ENOSPC", None, Some((n, n))),
            ("ENOSPC from there on", None, Some((n, u64::MAX))),
        ];
        for (fault, fail_write_at, enospc) in faults {
            for tail in [None, Some(Tail::None), Some(Tail::SeededSectors(n))] {
                let plan = FaultPlan {
                    fail_write_at,
                    fail_write_prefix: 512,
                    enospc,
                    crash_after: tail.map(|_| n),
                    ..FaultPlan::default()
                };
                let case = format!("{fault} at the zeroes of {n}, then {tail:?}");
                let (shared, acked) = run(plan, tail, &case);
                assert!(shared.log().contains(&Op::Failed), "{case}: not reached");
                let c = acked
                    .call_at(n)
                    .unwrap_or_else(|| panic!("{case}: fell inside no call"));
                // After a crash the call's own sync never ran, so it is
                // not counted (`Shared::is_frozen`).
                assert!(tail.is_some() || c.ok, "{case}: the {} call failed", c.what);
            }
        }
    }
}

/// ENOSPC at every write, truncation and allocation, over two windows.
///
/// The pinned engine answers a log write's ENOSPC by truncating the file,
/// rotating to a new one and retrying the write once (`pipe.rs`'s
/// `append`, `engine.rs`'s `write`; the kit's message is spelt so the
/// engine recognises it, [`coord_journal_faultkit::ENOSPC_MESSAGE`]):
///
/// * a **one-operation** window is gone by the retry, so the call may
///   return `Ok`, and then what it acknowledged must survive the reopen
///   (`run`'s check holds the journal to every acknowledgement);
/// * a **never-closing** window fails the truncation or the new file's
///   header too, so the call whose write it refused must not return `Ok`.
///
/// Then a crash at every operation of each rotation the one-operation
/// windows reached, under every tail policy: the rotation is the one path
/// the fault-free census never takes.
#[test]
fn enospc_never_acknowledges_and_loses_nothing_acknowledged() {
    let ops = census();
    let total = ops.len() as u64;
    // One-operation windows the engine rotated past and retried, with the
    // ordinals the rotation and the retry took (after `n`, to the call's
    // end).
    let mut rotations: Vec<(u64, u64, u64)> = Vec::new();
    for (i, op) in ops.iter().enumerate() {
        if !matches!(
            op,
            Op::Write { .. } | Op::SetLen { .. } | Op::Allocate { .. }
        ) {
            continue;
        }
        let n = i as u64 + 1;
        for tail in [None, Some(Tail::None)] {
            let crash_after = tail.map(|_| n);

            let plan = FaultPlan {
                enospc: Some((n, n)),
                crash_after,
                ..FaultPlan::default()
            };
            let case = format!("ENOSPC at {n} of {total} only, then {tail:?}");
            let (shared, acked) = run(plan, tail, &case);
            if tail.is_none()
                && matches!(op, Op::Write { .. })
                && let Some(c) = acked.call_at(n)
                && c.ok
            {
                // Acknowledged past the refused write: only by rotating.
                let after = &shared.log()[n as usize..c.to as usize];
                assert!(
                    after
                        .iter()
                        .any(|o| matches!(o, Op::Dir { what } if what.starts_with("create"))),
                    "{case}: the {} call returned Ok without a new file: {after:?}",
                    c.what
                );
                rotations.push((n, n + 1, c.to));
            }

            let plan = FaultPlan {
                enospc: Some((n, u64::MAX)),
                crash_after,
                ..FaultPlan::default()
            };
            let case = format!("ENOSPC from {n} of {total} on, then {tail:?}");
            let (_, acked) = run(plan, tail, &case);
            if matches!(op, Op::Write { .. }) {
                // Every write of the census is a call's (#210 review: a
                // floor over the whole matrix would pass one that skipped
                // most of them).
                let c = acked
                    .call_at(n)
                    .unwrap_or_else(|| panic!("{case}: write {n} fell inside no call"));
                assert!(!c.ok, "{case}: the {} call returned Ok", c.what);
            }
        }
    }
    eprintln!("ENOSPC rotations (window, ordinals): {rotations:?}");
    assert!(
        !rotations.is_empty(),
        "no ENOSPC reached the engine's rotate-and-retry"
    );
    let tails = [Tail::None, Tail::All, Tail::Seeded(1), Tail::Seeded(2)];
    for &(n, from, to) in &rotations {
        for k in from..=to {
            for tail in tails {
                let plan = FaultPlan {
                    enospc: Some((n, n)),
                    crash_after: Some(k),
                    ..FaultPlan::default()
                };
                run(
                    plan,
                    Some(tail),
                    &format!(
                        "ENOSPC at {n}, rotation crashed after {k} of {from}..={to}, {tail:?}"
                    ),
                );
            }
        }
    }
}

#[test]
fn a_failed_sync_never_acknowledges_and_loses_nothing_acknowledged() {
    let ops = census();
    for (i, op) in ops.iter().enumerate() {
        if !matches!(op, Op::Sync { .. }) {
            continue;
        }
        let n = i as u64 + 1;
        for persisted in [Tail::None, Tail::All, Tail::SeededSectors(n)] {
            for after in [Tail::None, Tail::All] {
                let plan = FaultPlan {
                    fail_sync_at: Some(n),
                    crash_after: Some(n),
                    tail: persisted,
                    ..FaultPlan::default()
                };
                let case =
                    format!("sync {n} fails persisting {persisted:?}, crash keeps {after:?}");
                let (shared, acked) = run(plan, Some(after), &case);
                assert!(shared.log().contains(&Op::Failed), "sync {n} not reached");
                // The call that issued the failed sync never returned `Ok`,
                // frozen or not: the crash at the same ordinal would
                // otherwise hide an engine that swallowed the error.
                if let Some(c) = acked.call_at(n) {
                    assert!(!c.ok, "{case}: the {} call returned Ok", c.what);
                }
            }
        }
    }
}

/// The matrix's check has teeth: a device that lies about one sync of a
/// group's write loses that acknowledged group at the crash, and the check
/// says so. Without this, a check that never looked would pass the matrix.
/// The check holds a group to all or nothing (#210 review). A journal
/// that kept the genesis alone is a whole group where the genesis was all
/// that was attempted, and half of one where the workload's first group,
/// the genesis and its first record, was in flight: the check passes the
/// first and refuses the second, which it once let through.
#[test]
fn half_a_group_is_caught_by_the_check() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("j");
    let stream = half_a_group(&root);
    let acked = |attempted: u64| Acked {
        created: true,
        stream: Some(stream),
        through: None,
        attempted: Some(coord_types::ids::LocalJournalSeq::new(attempted).unwrap()),
        calls: Vec::new(),
    };
    check(&root, &acked(1), "the genesis alone, attempted alone");
    let caught = catch_unwind(AssertUnwindSafe(|| {
        check(&root, &acked(2), "the genesis alone, of a two-record group")
    }));
    assert!(caught.is_err(), "half a group passed the check");
}

#[test]
fn a_lying_sync_is_caught_by_the_check() {
    let ops = census();
    let syncs: Vec<u64> = ops
        .iter()
        .enumerate()
        .filter(|(_, op)| matches!(op, Op::Sync { .. }))
        .map(|(i, _)| i as u64 + 1)
        .collect();
    let mut caught = 0;
    for &n in &syncs {
        let plan = FaultPlan {
            lie_on_sync_at: Some(n),
            // Crash right after the lie, before a later sync can cover it.
            crash_after: Some(n),
            ..FaultPlan::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("j");
        let (fs, shared) = FaultFs::new(plan);
        let acked = workload(&root, fs, &shared);
        shared.materialize(Tail::None).unwrap();
        if catch_unwind(AssertUnwindSafe(|| check(&root, &acked, "lie"))).is_err() {
            caught += 1;
        }
        // The lie did buy an acknowledgement: the call that issued it
        // returned `Ok`, after the crash, so the check rightly counts it
        // as never given. Only the close's syncs belong to no call.
        if let Some(c) = acked.call_at(n) {
            assert!(c.ok, "lie at {n}: the {} call didn't return Ok", c.what);
        }
    }
    // Crashing right after the lie means the acknowledgement it bought is
    // never observed. So crash one operation later instead: the lied-about
    // group's acknowledgement has returned, and the next real sync, which
    // would persist its bytes too, never runs.
    let mut caught_later = 0;
    let mut uncaught = Vec::new();
    for &n in &syncs {
        let plan = FaultPlan {
            lie_on_sync_at: Some(n),
            crash_after: Some(n + 1),
            ..FaultPlan::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("j");
        let (fs, shared) = FaultFs::new(plan);
        let acked = workload(&root, fs, &shared);
        shared.materialize(Tail::None).unwrap();
        if catch_unwind(AssertUnwindSafe(|| check(&root, &acked, "lie"))).is_err() {
            caught_later += 1;
        } else {
            uncaught.push((n, acked.call_at(n).map(|c| c.what)));
        }
    }
    // The lies that lose nothing, named: syncs no call issued (the close's,
    // which acknowledge nothing), and at most the last group's, whose bytes
    // a close's sync would persist. Any other is a blind spot.
    let last_group = uncaught
        .iter()
        .filter(|(_, what)| *what == Some("group"))
        .count();
    let close = uncaught.iter().filter(|(_, what)| what.is_none()).count();
    assert!(
        last_group <= 1 && last_group + close == uncaught.len() && uncaught.len() <= 2,
        "uncaught lies other than the last group's and the close's: {uncaught:?}"
    );
    assert_eq!(
        caught, 0,
        "a lie whose acknowledgement nobody saw is no loss"
    );
    // Every lie loses an acknowledged write (the creation, the mapping or a
    // group) except the last two: the last group's sync is followed by the
    // close's, which persists its bytes, and the close's own sync
    // acknowledges nothing.
    assert!(
        caught_later + 2 >= syncs.len(),
        "caught {caught_later} lies of {} across {syncs:?}",
        syncs.len()
    );
}

// ---------------------------------------------------------------------------
// The kit itself
// ---------------------------------------------------------------------------

#[test]
fn a_crash_image_is_the_synced_bytes_plus_the_chosen_tail() {
    use raft_engine::env::{FileSystem, Handle};
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f");
    for (tail, expect) in [
        (Tail::None, b"synced".to_vec()),
        (Tail::All, b"synced-unsynced".to_vec()),
    ] {
        let (fs, shared) = FaultFs::new(FaultPlan::default());
        let handle = Arc::new(fs.create(&path).unwrap());
        fs.sync_dir(dir.path()).unwrap();
        let mut writer = fs.new_writer(handle.clone()).unwrap();
        writer.write_all(b"synced").unwrap();
        handle.sync().unwrap();
        writer.write_all(b"-unsynced").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"synced-unsynced");
        assert_eq!(shared.unsynced(), 1);
        shared.materialize(tail).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), expect);
        // Halted: nothing reaches the files after the crash.
        writer.write_all(b"late").unwrap();
        handle.sync().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), expect);
        std::fs::remove_file(&path).unwrap();
    }
}

/// A sector tear keeps or loses whole sectors of a write, by file offset,
/// and nothing finer: every sector a torn write covers holds all of its
/// bytes or none of them.
#[test]
fn a_sector_tear_keeps_or_loses_whole_sectors() {
    use raft_engine::env::{FileSystem, Handle};
    use std::io::Write;

    let payload: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8 | 1).collect();
    let (mut torn, mut whole) = (0, 0);
    for seed in 0..64 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        let (fs, shared) = FaultFs::new(FaultPlan::default());
        let handle = Arc::new(fs.create(&path).unwrap());
        fs.sync_dir(dir.path()).unwrap();
        let mut writer = fs.new_writer(handle.clone()).unwrap();
        writer.write_all(&payload[..100]).unwrap();
        handle.sync().unwrap();
        writer.write_all(&payload[100..]).unwrap();
        shared.materialize(Tail::SeededSectors(seed)).unwrap();
        let image = std::fs::read(&path).unwrap();
        assert_eq!(
            image[..100],
            payload[..100],
            "seed {seed}: the synced write"
        );
        let mut kept = Vec::new();
        for start in (0..payload.len()).step_by(512) {
            let (from, to) = (start.max(100), (start + 512).min(payload.len()));
            let got = image.get(from..to.min(image.len())).unwrap_or(&[]);
            let all = got == &payload[from..to];
            let none = got.iter().all(|&b| b == 0);
            assert!(
                all || none,
                "seed {seed}: sector at {start} is part written"
            );
            kept.push(all);
        }
        if kept.iter().all(|&k| k) {
            whole += 1;
        } else if kept.iter().any(|&k| k) {
            torn += 1;
        }
    }
    assert!(torn > 0 && whole > 0, "torn {torn}, whole {whole}");
}

/// A failed sync that persisted everything leaves nothing pending, so no
/// later crash image replays an older overlapping write over what it
/// persisted (Codex review on #210).
#[test]
fn a_failed_sync_that_persisted_everything_leaves_nothing_pending() {
    use raft_engine::env::{FileSystem, Handle};
    use std::io::{Seek, SeekFrom, Write};

    for seed in 0..16 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        let plan = FaultPlan {
            // Ordinal 1 is the create, 2 the directory sync, 3 and 4 the
            // writes, 5 the sync.
            fail_sync_at: Some(5),
            tail: Tail::All,
            ..FaultPlan::default()
        };
        let (fs, shared) = FaultFs::new(plan);
        let handle = Arc::new(fs.create(&path).unwrap());
        fs.sync_dir(dir.path()).unwrap();
        let mut writer = fs.new_writer(handle.clone()).unwrap();
        writer.write_all(b"aaaa").unwrap();
        writer.seek(SeekFrom::Start(0)).unwrap();
        writer.write_all(b"bb").unwrap();
        assert!(handle.sync().is_err());
        assert_eq!(shared.unsynced(), 0);
        shared.materialize(Tail::Seeded(seed)).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"bbaa", "seed {seed}");
    }
}

/// A created file's entry needs a directory sync, and a renamed one's
/// too: until one covers it, a crash loses the created file and puts the
/// renamed one back under its old name, however much of their bytes were
/// synced (#210 review).
#[test]
fn an_entry_no_directory_sync_covered_is_undone_at_a_crash() {
    use raft_engine::env::{FileSystem, Handle};
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (dir.path().join("a"), dir.path().join("b"));
    let (fs, shared) = FaultFs::new(FaultPlan::default());
    let handle = Arc::new(fs.create(&a).unwrap());
    let mut writer = fs.new_writer(handle.clone()).unwrap();
    writer.write_all(b"bytes").unwrap();
    handle.sync().unwrap();
    assert_eq!(shared.unsynced_entries(), vec![a.clone()]);
    shared.materialize(Tail::All).unwrap();
    assert!(!a.exists(), "a created file outlived its unsynced entry");

    let (fs, shared) = FaultFs::new(FaultPlan::default());
    let handle = Arc::new(fs.create(&a).unwrap());
    let mut writer = fs.new_writer(handle.clone()).unwrap();
    writer.write_all(b"bytes").unwrap();
    handle.sync().unwrap();
    fs.sync_dir(dir.path()).unwrap();
    assert!(shared.unsynced_entries().is_empty());
    fs.rename(&a, &b).unwrap();
    assert_eq!(shared.unsynced_entries(), vec![b.clone()]);
    shared.materialize(Tail::All).unwrap();
    assert!(!b.exists(), "a rename outlived its unsynced entry");
    assert_eq!(std::fs::read(&a).unwrap(), b"bytes");
}

/// A directory sync the device lied about leaves the entries as they
/// were: the lie is caught by the check, so the matrix depends on the
/// adapter's directory sync and not on a kind model.
#[test]
fn a_directory_sync_the_device_lied_about_loses_the_created_journal() {
    let ops = census();
    let dir_syncs: Vec<u64> = ops
        .iter()
        .enumerate()
        .filter(|(_, op)| matches!(op, Op::DirSync { .. }))
        .map(|(i, _)| i as u64 + 1)
        .collect();
    // The journal's directory, then the directory that held it.
    assert_eq!(dir_syncs.len(), 2, "{ops:?}");
    let total = ops.len() as u64;
    let plan = FaultPlan {
        lie_on_dir_sync_at: Some(dir_syncs[0]),
        // Crash once everything was acknowledged, keeping every byte: only
        // the entry is lost.
        crash_after: Some(total),
        ..FaultPlan::default()
    };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("j");
    let (fs, shared) = FaultFs::new(plan);
    let acked = workload(&root, fs, &shared);
    assert!(acked.created && acked.through.is_some());
    shared.materialize(Tail::All).unwrap();
    let caught = catch_unwind(AssertUnwindSafe(|| check(&root, &acked, "lying dir sync")));
    assert!(caught.is_err(), "a lost first log file went unnoticed");
}

#[test]
fn a_short_write_lands_whole_sectors_and_reports_eio() {
    use raft_engine::env::FileSystem;
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f");
    let plan = FaultPlan {
        // Ordinal 1 is the create; 2 is the write.
        fail_write_at: Some(2),
        fail_write_prefix: 1000,
        ..FaultPlan::default()
    };
    let (fs, _shared) = FaultFs::new(plan);
    let handle = Arc::new(fs.create(&path).unwrap());
    let mut writer = fs.new_writer(handle).unwrap();
    let err = writer.write(&[7u8; 2000]).unwrap_err();
    assert_eq!(err.raw_os_error(), Some(5));
    assert_eq!(std::fs::read(&path).unwrap(), vec![7u8; 512]);
}

#[test]
fn a_crash_scripted_at_a_rejected_operation_still_halts() {
    use raft_engine::env::FileSystem;
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f");
    let plan = FaultPlan {
        // Ordinal 1 is the create; 2 is the write ENOSPC rejects.
        enospc: Some((2, 2)),
        crash_after: Some(2),
        ..FaultPlan::default()
    };
    let (fs, shared) = FaultFs::new(plan);
    let handle = Arc::new(fs.create(&path).unwrap());
    let mut writer = fs.new_writer(handle).unwrap();
    let err = writer.write(b"x").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::StorageFull);
    // Spelt as the pinned engine's `is_no_space_err` recognises it.
    assert!(err.to_string().contains("nospace"), "{err}");
    assert!(shared.is_frozen());
}

// ---------------------------------------------------------------------------
// The audit
// ---------------------------------------------------------------------------

/// Every file the journal leaves in its directory is either one the kit
/// tracked or one named here as reached without the adapter. A file that
/// is neither is a new bypass, and fails this test until it is named.
#[test]
fn files_the_journal_touches_without_the_adapter_are_named() {
    // raft-engine's directory lock (`pipe_builder.rs`) is created with
    // `std::fs`, never through the `FileSystem`.
    const UNCONTROLLED: &[&str] = &["LOCK"];

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("j");
    let (fs, shared) = FaultFs::new(FaultPlan::default());
    let acked = workload(&root, fs, &shared);
    assert!(acked.through.is_some());
    let tracked: BTreeSet<String> = shared
        .files()
        .iter()
        .filter_map(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
        .collect();
    let mut untracked = BTreeSet::new();
    for entry in std::fs::read_dir(&root).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        if !tracked.contains(&name) {
            untracked.insert(name);
        }
    }
    let named: BTreeSet<String> = UNCONTROLLED.iter().map(|s| s.to_string()).collect();
    assert_eq!(untracked, named, "tracked: {tracked:?}");
    // And the directory operations the adapter does see are in the log.
    assert!(
        shared
            .log()
            .iter()
            .any(|op| matches!(op, Op::Dir { what } if what.starts_with("create")))
    );
}
