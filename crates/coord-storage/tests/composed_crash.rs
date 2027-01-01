//! task-j05 step 3: the composed crash matrix.
//!
//! The domains' real `JournaledStore` over the pinned raft-engine journal
//! on the journal fault kit, and a redb projection on the redb fault kit,
//! the two kits on one power line: a crash scheduled at any counted
//! operation of either device halts both at that instant, and the next
//! boot sees each device's durable image plus the same tail policy's
//! survivors of what it had not synced. Under `strict` and under `replay`
//! (task-j06), every such crash must recover:
//!
//! - **the journal's state:** the recovered projection's rows are exactly
//!   those of the same crashed journal replayed into an empty projection;
//! - **every acknowledged step, by an independent check:** a step whose
//!   journal group the device synced before the crash (read from the
//!   journal kit's own log, not from what `flush` returned) has its
//!   protocol row and its application rows (the key, the event, and the
//!   execution row its executed row lowers to, with the payload it moves:
//!   task-d113) in the recovered projection, and no step past the last
//!   one submitted has any. That is the release rule's acknowledgement
//!   (`JournalDurable`), whether or not the flush got to return.
//!
//! The crash points are the workload's, after the journal is created and
//! the domain attached: a crash while the journal is created is step 1's
//! matrix (`coord-journal-faultkit`), and one while the projection is
//! created is the initialization path's.
//!
//! **What it covers, and what it does not** (#212 review):
//! - The first workload calls the synchronous `flush`: each step's
//!   journal group is written and synced, then materialized, before the
//!   next step. So at every journal crash point the projection has
//!   nothing unsynced, and at every projection crash point the journal's
//!   log is synced. Each crash leaves one device dirty and the other
//!   clean.
//! - **Both devices dirty at once** (task-j05 step 3's remaining case).
//!   The second workload ([`pipelined_workload`]) drives the store as
//!   `coordd` does, with the appends and the commits lent out: step 2's
//!   durable commit runs on a thread of its own and is held before each
//!   of its projection operations in turn, with what it wrote before
//!   that unsynced, while step 3's group is appended on the test's
//!   thread and crashed at each of its operations. The hold is the redb
//!   kit's `park_before`; the schedule is the test's, not the threads'.
//!   The crashes after the group's write and before its sync leave both
//!   devices dirty: the projection with unsynced operations, and step
//!   3's group written to its log file with no sync of that file after.
//!   The tests count them and assert some do. The append's span is the
//!   group's write and its sync, so the crash falls between them or after
//!   the sync.
//! - Under `replay` the projection's working commits do no I/O; it writes
//!   at its durable commits, which here fall in one step and at the close.
//! - One small log (no rotation, no checkpoint), and four steps. The
//!   journal's tears are sector tears (`SeededSectors`), the physical
//!   model #211's tail guard assumes; the projection's are the redb kit's.
//!   The directory and `CURRENT` steps run on the real file system, and
//!   recovery itself is not run on a fault seam.

use std::num::NonZeroU32;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use coord_core::effect::{BootId, PersistBatch, StoreUpdate};
use coord_core::outbox::BarrierAllocator;
use coord_journal_api::stream::ShardId;
use coord_journal_faultkit as jkit;
use coord_journal_raft_engine::{JournalIdentity, JournalOptions, RaftEngineJournal};
use coord_redb_faultkit as rkit;
use coord_storage::history::events::EventAt;
use coord_storage::journaled::{
    DomainStatus, DurableCadence, JournalLimits, JournaledStore, Submission, TransitionKind,
};
use coord_storage_redb::RedbEngine;
use coord_store_api::engine::{LocalEngine, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::*;

const CLUSTER: ClusterId = ClusterId([0x41; 16]);
const REPLICA: ReplicaId = ReplicaId([0x42; 16]);
const A: DomainId = DomainId([0xa1; 16]);
const FIRST_BOOT: BootId = BootId([0x01; 16]);
const NEXT_BOOT: BootId = BootId([0x02; 16]);
const CACHE: usize = 4 << 20;
/// Steps the workload journals and materializes, one flush each.
const STEPS: u64 = 4;

/// The step whose commit a GC batch rides in the first workload
/// (task-d114): queued before it, it goes with its records.
const GC_STEP: u64 = 3;

/// The GC batch: step 1's event row deleted, step 2's kept, and the cursor
/// past both, as `plan_gc`'s batches are. It is not journaled, so a replay
/// never writes it: a crash keeps all of it or none. Step 2's row goes from
/// the event log to the projection in its commit (task-d117, step 4).
fn gc_batch() -> Vec<StoreUpdate> {
    vec![
        StoreUpdate {
            collection: Collection::EventsV1.id(),
            key: event_key(1),
            value: None,
        },
        coord_storage::compaction::events_cursor_at(EventAt {
            revision: GC_STEP,
            ordinal: 0,
        })
        .unwrap(),
    ]
}

/// The GC batch's cursor.
const CURSOR: &[u8] = coord_storage::compaction::EVENTS_GC_FIELD;

/// `rows` as the journal's replay leaves them, with the GC batch laid
/// over it.
fn with_gc_batch(replayed: &Rows) -> Rows {
    let mut out: Rows = replayed
        .iter()
        .filter(|(c, k, _)| !(*c == Collection::EventsV1.id().0 && *k == event_key(1)))
        .cloned()
        .collect();
    let cursor = gc_batch().pop().unwrap();
    out.push((cursor.collection.0, cursor.key, cursor.value.unwrap()));
    out.sort();
    out
}

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn identity() -> JournalIdentity {
    JournalIdentity {
        cluster: CLUSTER,
        replica: REPLICA,
    }
}

fn shard() -> ShardId {
    ShardId::new(0).unwrap()
}

type Rows = Vec<(u16, Vec<u8>, Vec<u8>)>;

fn protocol_key(step: u64) -> Vec<u8> {
    step.to_be_bytes().to_vec()
}

fn kv_key(step: u64) -> Vec<u8> {
    format!("key-{step}").into_bytes()
}

/// The key of step `step`'s event row: its revision, ordinal 0. The key
/// index reads every event row when the projection attaches (task-d105),
/// so the rows are real events.
fn event_key(step: u64) -> Vec<u8> {
    coord_storage::codecs::event_key(KvRevision::new(step).unwrap(), 0)
}

/// Step `step`'s event: the put of `kv_key(step)` at its revision.
fn event_value(step: u64) -> Vec<u8> {
    let at = KvRevision::new(step).unwrap();
    coord_storage::codecs::encode_event(&coord_storage::codecs::EventRecordV1 {
        kind: coord_state::KvEventKind::Put,
        namespace: NamespaceId([0; 16]),
        key: kv_key(step),
        entry: Some(coord_state::KvEntry {
            value: b"value".to_vec(),
            create_revision: at,
            mod_revision: at,
            version: 1,
            lease: None,
            lease_generation: None,
        }),
        prev: None,
    })
    .unwrap()
}

/// Step `step`'s command.
fn command(step: u64) -> CommandId {
    CommandId(Digest32([step as u8; 32]))
}

/// The key of step `step`'s execution row: its executed row is lowered
/// there, by position, with the payload it moves (task-d113, step 2).
fn execution_key(step: u64) -> Vec<u8> {
    coord_storage::codecs::position_key(ExecutionPosition::new(step).unwrap()).to_vec()
}

fn update(collection: Collection, key: Vec<u8>, value: Vec<u8>) -> StoreUpdate {
    StoreUpdate {
        collection: collection.id(),
        key,
        value: Some(value),
    }
}

/// Every row of every registered collection, in collection and key order.
fn rows<J: coord_journal_api::engine::JournalEngine, E: LocalEngine>(
    store: &JournaledStore<J, E>,
    domain: DomainId,
) -> Rows {
    // The protocol rows and pending payloads from the recovery map
    // (task-d117, step 2).
    let gated = store.reader(domain).unwrap().recovery_snapshot().unwrap();
    let mut out = Vec::new();
    for collection in Collection::ALL {
        let mut resume = None;
        loop {
            let page = gated
                .view()
                .scan_page(
                    collection.id(),
                    &ScanRequest {
                        resume_after: resume.clone(),
                        ..ScanRequest::all(256, 1 << 20)
                    },
                )
                .unwrap();
            for row in &page.rows {
                out.push((collection.id().0, row.key.clone(), row.value.clone()));
            }
            match page.rows.last() {
                Some(last) if !page.exhausted => resume = Some(last.key.clone()),
                _ => break,
            }
        }
    }
    out
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Which device a crash is scheduled on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Device {
    Journal,
    Projection,
    /// The journal, which also lies about the operation the crash follows
    /// if it is a sync: it reports success and persists nothing.
    LyingJournal,
}

/// What one boot of the workload saw.
#[derive(Debug, Default)]
struct Boot {
    /// The journal's and the projection's counted operations once the
    /// domain was attached.
    setup: (u64, u64),
    /// Steps whose flush returned `Ok` before the crash.
    acked: u64,
    /// Steps submitted, acknowledged or not.
    attempted: u64,
    /// Where each step began in the journal kit's operation log.
    step_starts: Vec<usize>,
    /// Steps whose journal group the device synced before the crash, by
    /// the kit's log: the acknowledgement the independent check asserts.
    durable: u64,
}

/// The leading steps whose journal writes a completed sync of the same
/// log file follows in the kit's operation log. A sync persists the
/// whole file, so one of that file after a step's last write makes all
/// of its writes durable; once the device halts it logs no sync. The
/// file is matched by name, not by its `.raftlog` suffix, so a sync of
/// the next file after a rotation doesn't count for the previous one
/// (#212 re-review).
fn durable_steps(starts: &[usize], log: &[jkit::Op]) -> u64 {
    let mut durable = 0;
    for (i, &start) in starts.iter().enumerate() {
        let end = starts.get(i + 1).copied().unwrap_or(log.len());
        if last_write_synced(log, start..end) != Some(true) {
            break;
        }
        durable += 1;
    }
    durable
}

/// The last log-file write among `log[within]`: `None` if there is none,
/// otherwise whether a sync of the same file follows it anywhere later in
/// `log` (#375 review: one lookup for both counts, so they treat a
/// rotation alike).
fn last_write_synced(log: &[jkit::Op], within: std::ops::Range<usize>) -> Option<bool> {
    let (at, written) = within.rev().find_map(|at| match &log[at] {
        jkit::Op::Write { file, .. } if file.ends_with(".raftlog") => Some((at, file)),
        _ => None,
    })?;
    Some(
        log[at + 1..]
            .iter()
            .any(|op| matches!(op, jkit::Op::Sync { file } if file == written)),
    )
}

/// Journal and materialize [`STEPS`] steps, one flush each, until the
/// first failure or the crash. `crash` schedules one on a device, counted
/// from the end of the setup. `believe_after_crash` is the negative
/// control's: it counts a flush that returned after the crash as an
/// acknowledgement, which a halted journal's syncs make look successful.
fn workload(
    journal_dir: &Path,
    replay: Option<DurableCadence>,
    crash: Option<(Device, u64)>,
    believe_after_crash: bool,
) -> (Boot, Arc<jkit::Shared>, Arc<rkit::Shared>) {
    let power = Arc::new(AtomicBool::new(false));
    let (fs, journal_kit) = jkit::FaultFs::with_power(jkit::FaultPlan::default(), power.clone());
    let (backend, projection_kit) =
        rkit::FaultBackend::with_power(Vec::new(), rkit::FaultPlan::default(), power.clone());
    let mut boot = Boot::default();
    let ran = catch_unwind(AssertUnwindSafe(|| {
        let journal = RaftEngineJournal::create_with_file_system(
            journal_dir,
            identity(),
            &JournalOptions::default(),
            fs,
        )
        .unwrap();
        let engine = RedbEngine::create_on_backend(backend, CACHE).unwrap();
        let mut store = JournaledStore::open(
            journal,
            CLUSTER,
            REPLICA,
            inc(),
            FIRST_BOOT,
            JournalLimits::default(),
        )
        .unwrap();
        if let Some(cadence) = replay {
            store.replay_projection(cadence).unwrap();
        }
        store.attach(A, shard(), engine).unwrap();
        boot.setup = (journal_kit.ops(), projection_kit.ops());
        match crash {
            Some((Device::Journal, k)) => journal_kit.set_plan(jkit::FaultPlan {
                crash_after: Some(boot.setup.0 + k),
                ..jkit::FaultPlan::default()
            }),
            Some((Device::LyingJournal, k)) => journal_kit.set_plan(jkit::FaultPlan {
                crash_after: Some(boot.setup.0 + k),
                lie_on_sync_at: Some(boot.setup.0 + k),
                ..jkit::FaultPlan::default()
            }),
            Some((Device::Projection, k)) => projection_kit.set_plan(rkit::FaultPlan {
                crash_after: Some(boot.setup.1 + k),
                ..rkit::FaultPlan::default()
            }),
            None => {}
        }
        let mut barriers = BarrierAllocator::new(inc(), FIRST_BOOT);
        for step in 1..=STEPS {
            boot.attempted = step;
            boot.step_starts.push(journal_kit.log().len());
            if step == GC_STEP {
                store.queue_maintenance(A, gc_batch()).unwrap();
            }
            if !submit_step(&mut store, &mut barriers, step) {
                break;
            }
            let flushed = store.flush();
            // An acknowledgement observed after the crash was never given:
            // the process died before it.
            if flushed.is_err() || (power.load(Ordering::SeqCst) && !believe_after_crash) {
                break;
            }
            boot.acked = step;
        }
        let (journal, engines) = store.into_parts();
        drop(journal);
        drop(engines);
    }));
    // The setup itself never faults; a panic past it is the store's
    // reaction to a device that failed under it, and ends the boot.
    if ran.is_err() {
        assert!(
            power.load(Ordering::SeqCst),
            "the boot panicked without a crash"
        );
    }
    boot.durable = durable_steps(&boot.step_starts, &journal_kit.log());
    (boot, journal_kit, projection_kit)
}

/// Submit one step's protocol transition and application outcome;
/// whether both were taken.
fn submit_step(
    store: &mut JournaledStore<RaftEngineJournal<jkit::FaultFs>, RedbEngine>,
    barriers: &mut BarrierAllocator,
    step: u64,
) -> bool {
    let protocol = store.submit(Submission {
        domain: A,
        ballot: Ballot {
            epoch: ConfigurationEpoch::ZERO,
            number: step,
            leader: REPLICA,
        },
        kind: TransitionKind::Protocol,
        batch: PersistBatch {
            barrier: barriers.allocate(),
            base: None,
            updates: vec![update(
                Collection::ProtocolV1,
                protocol_key(step),
                vec![step as u8; 24],
            )],
        },
    });
    let Some(base) = store.application_base(A) else {
        return false;
    };
    let application = store.submit(Submission {
        domain: A,
        ballot: Ballot {
            epoch: base.configuration,
            number: step,
            leader: REPLICA,
        },
        kind: TransitionKind::Application {
            position: ExecutionPosition::new(step).unwrap(),
            revision: Some(KvRevision::new(step).unwrap()),
            result_digest: Digest32([step as u8; 32]),
        },
        batch: PersistBatch {
            barrier: barriers.allocate(),
            base: Some(base),
            updates: vec![
                update(Collection::KvCurrentV1, kv_key(step), b"value".to_vec()),
                update(Collection::EventsV1, event_key(step), event_value(step)),
                // Its payload, then its executed row, which moves the
                // payload to the position (task-d113, step 2).
                update(
                    Collection::PayloadV1,
                    command(step).as_bytes().to_vec(),
                    vec![step as u8; 16],
                ),
                coord_storage::retry::executed_update(
                    &command(step),
                    ExecutionPosition::new(step).unwrap(),
                    None,
                    Digest32([step as u8; 32]),
                )
                .unwrap(),
            ],
        },
    });
    protocol.is_ok() && application.is_ok()
}

/// The next boot over a crashed journal directory and projection image
/// (empty: a fresh projection), with every record the journal holds
/// replayed into the projection before it serves.
fn recover(journal_dir: &Path, image: Vec<u8>, replay: Option<DurableCadence>) -> Rows {
    let journal =
        RaftEngineJournal::open_existing(journal_dir, identity(), &JournalOptions::default())
            .expect("the journal recovers its actual valid records");
    let engine = if image.is_empty() {
        let (backend, _) = rkit::FaultBackend::new(Vec::new(), rkit::FaultPlan::default());
        RedbEngine::create_on_backend(backend, CACHE).unwrap()
    } else {
        let (backend, _) = rkit::FaultBackend::new(image, rkit::FaultPlan::default());
        RedbEngine::from_backend(backend, CACHE).expect("the projection reopens")
    };
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        NEXT_BOOT,
        JournalLimits::default(),
    )
    .unwrap();
    if let Some(cadence) = replay {
        next.replay_projection(cadence).unwrap();
    }
    next.attach(A, shard(), engine)
        .expect("the projection attaches");
    let recovered = next.frontiers(A).unwrap();
    assert_eq!(recovered.materialized(), recovered.durable());
    assert_eq!(next.status(A), Some(DomainStatus::Ready));
    rows(&next, A)
}

/// The independent check: every acknowledged step's rows are there --
/// every step the journal device synced, and every one whose flush
/// returned -- and no step past the last one submitted left any.
fn check_steps(rows: &Rows, boot: &Boot, case: &str) {
    let has = |collection: Collection, key: &[u8]| {
        rows.iter()
            .any(|(c, k, _)| *c == collection.id().0 && k == key)
    };
    // Step 1's event row is the GC batch's to delete (task-d114): gone
    // with it when the batch's cursor is there.
    let gc_kept = has(Collection::MetaV1, CURSOR);
    for step in 1..=boot.acked.max(boot.durable) {
        for (collection, key) in [
            (Collection::ProtocolV1, protocol_key(step)),
            (Collection::KvCurrentV1, kv_key(step)),
            (Collection::EventsV1, event_key(step)),
            (Collection::ExecutionV1, execution_key(step)),
        ] {
            if gc_kept && collection == Collection::EventsV1 && step == 1 {
                assert!(
                    !has(collection, &key),
                    "{case}: the GC batch's cursor is there without its deletion"
                );
                continue;
            }
            assert!(
                has(collection, &key),
                "{case}: acknowledged step {step} lost its {} row",
                collection.name()
            );
        }
    }
    // A step's two transitions are one journal group, written whole or
    // not at all (#210 review): a step in flight at the crash has all of
    // its rows or none.
    for step in boot.acked.max(boot.durable) + 1..=boot.attempted {
        let held = [
            (Collection::ProtocolV1, protocol_key(step)),
            (Collection::KvCurrentV1, kv_key(step)),
            (Collection::EventsV1, event_key(step)),
            (Collection::ExecutionV1, execution_key(step)),
        ]
        .map(|(collection, key)| has(collection, &key));
        assert!(
            held.iter().all(|h| *h) || held.iter().all(|h| !*h),
            "{case}: step {step}, in flight, is partly there: {held:?}"
        );
    }
    for step in boot.attempted + 1..=STEPS {
        assert!(
            !has(Collection::KvCurrentV1, &kv_key(step)),
            "{case}: step {step} was never submitted and has a row"
        );
    }
}

fn composed_matrix(replay: Option<DurableCadence>) {
    let probe = tempfile::tempdir().unwrap();
    let (boot, journal_kit, projection_kit) =
        workload(&probe.path().join("journal"), replay, None, false);
    assert_eq!(boot.acked, STEPS, "the workload runs to the end unfaulted");
    let ops = [
        (Device::Journal, journal_kit.ops() - boot.setup.0),
        (Device::Projection, projection_kit.ops() - boot.setup.1),
    ];
    for (device, n) in ops {
        assert!(n >= STEPS, "{device:?} spans {n} operations");
    }

    let (mut cases, mut lost_unacked, mut with_executed, mut durable_unreturned) = (0, 0, 0, 0);
    let (mut gc_whole, mut gc_none) = (0, 0);
    for (device, n) in ops {
        for k in 1..=n {
            for tail in [
                (jkit::Tail::None, rkit::Tail::None),
                (jkit::Tail::All, rkit::Tail::All),
                (jkit::Tail::SeededSectors(k), rkit::Tail::Seeded(k)),
            ] {
                let case = format!("{device:?} crash at {k} of {n}, {:?}", tail.0);
                let dir = tempfile::tempdir().unwrap();
                let journal_dir = dir.path().join("journal");
                let (boot, journal_kit, projection_kit) =
                    workload(&journal_dir, replay, Some((device, k)), false);
                assert!(
                    journal_kit.is_frozen() && projection_kit.is_frozen(),
                    "{case}: one crash halts both devices"
                );
                journal_kit.materialize(tail.0).unwrap();
                let image = projection_kit.crash_image(tail.1);
                let reference_dir = dir.path().join("reference");
                copy_tree(&journal_dir, &reference_dir);

                let recovered = recover(&journal_dir, image, replay);
                let replayed = recover(&reference_dir, Vec::new(), replay);
                // The GC batch (task-d114) is the projection's own: a
                // crash leaves all of it, over the journal's state, or
                // none of it.
                let gc_kept = recovered
                    .iter()
                    .any(|(c, k, _)| *c == Collection::MetaV1.id().0 && k == CURSOR);
                if gc_kept {
                    let mut sorted = recovered.clone();
                    sorted.sort();
                    assert_eq!(
                        sorted,
                        with_gc_batch(&replayed),
                        "{case}: the recovered projection is the journal's state and the whole GC batch"
                    );
                    gc_whole += 1;
                } else {
                    assert_eq!(
                        recovered, replayed,
                        "{case}: the recovered projection is the journal's state"
                    );
                    if boot.attempted >= GC_STEP {
                        gc_none += 1;
                    }
                }
                assert!(
                    boot.acked <= boot.durable,
                    "{case}: a flush returned for a step the device never synced"
                );
                check_steps(&recovered, &boot, &case);

                cases += 1;
                if boot.durable > boot.acked {
                    durable_unreturned += 1;
                }
                let kept = recovered
                    .iter()
                    .filter(|(c, ..)| *c == Collection::KvCurrentV1.id().0)
                    .count() as u64;
                if kept < boot.attempted {
                    lost_unacked += 1;
                }
                if recovered
                    .iter()
                    .any(|(c, ..)| *c == Collection::ExecutionV1.id().0)
                {
                    with_executed += 1;
                }
            }
        }
    }
    eprintln!(
        "composed matrix ({}): {cases} crashes over {ops:?}; {lost_unacked} lost a step \
         submitted and not acknowledged, {with_executed} recovered executed rows, \
         {durable_unreturned} with a step synced whose flush never returned; \
         the GC batch whole in {gc_whole}, absent in {gc_none} past its step",
        if replay.is_some() { "replay" } else { "strict" },
    );
    // Both outcomes of the GC batch are reached (task-d114).
    assert!(gc_whole > 0, "no crash kept the GC batch");
    assert!(gc_none > 0, "no crash past its step lost the GC batch");
    // The matrix reaches both outcomes: crashes that lose a submitted step
    // the journal never made durable, and crashes that keep executed rows.
    assert!(lost_unacked > 0, "no crash lost an unacknowledged step");
    assert!(with_executed > 0, "no crash left executed rows to recover");
    assert!(
        durable_unreturned > 0,
        "no crash synced a step before its flush returned"
    );
}

/// The strict profile: every projection commit is durable.
#[test]
fn a_crash_of_journal_and_projection_together_recovers_every_acknowledged_step() {
    composed_matrix(None);
}

/// The replay-backed profile: the projection's commits are working
/// commits, durable every third, so a crash also loses commits redb
/// reported done, and the next boot replays them from the journal.
#[test]
fn a_crash_of_journal_and_projection_together_under_replay_recovers_every_acknowledged_step() {
    composed_matrix(Some(DurableCadence {
        commits: NonZeroU32::new(3).unwrap(),
        records: NonZeroU32::new(u32::MAX).unwrap(),
    }));
}

/// The independent check has teeth: a harness that believed the flushes
/// returning after a journal crash -- the halted device reports their
/// syncs done, and none of it reached the disk -- claims steps the
/// recovered projection does not hold, and the check says so.
#[test]
fn an_acknowledgement_believed_after_the_crash_is_caught() {
    let probe = tempfile::tempdir().unwrap();
    let (boot, journal_kit, _) = workload(&probe.path().join("journal"), None, None, false);
    let n = journal_kit.ops() - boot.setup.0;
    let mut caught = 0;
    for k in 1..=n {
        let dir = tempfile::tempdir().unwrap();
        let journal_dir = dir.path().join("journal");
        let (boot, journal_kit, projection_kit) =
            workload(&journal_dir, None, Some((Device::Journal, k)), true);
        journal_kit.materialize(jkit::Tail::None).unwrap();
        let recovered = recover(
            &journal_dir,
            projection_kit.crash_image(rkit::Tail::None),
            None,
        );
        if catch_unwind(AssertUnwindSafe(|| {
            check_steps(&recovered, &boot, "control")
        }))
        .is_err()
        {
            caught += 1;
        }
    }
    eprintln!("negative control: caught {caught} of {n} journal crashes");
    assert!(caught > 0, "no believed acknowledgement was caught");
}

/// The acknowledgement the check asserts is the device's, not the
/// flush's: a journal that lies about a sync and halts right after, so no
/// flush returns for that step, loses a step its own log says was synced,
/// and the check says so. An acknowledgement taken from `flush` would see
/// nothing to assert (#212 review, point 5).
#[test]
fn a_sync_the_journal_lied_about_is_caught_though_no_flush_returned() {
    let probe = tempfile::tempdir().unwrap();
    let (boot, journal_kit, _) = workload(&probe.path().join("journal"), None, None, false);
    let syncs: Vec<u64> = journal_kit.log()[..]
        .iter()
        .filter(|op| !matches!(op, jkit::Op::Rejected | jkit::Op::Failed))
        .enumerate()
        .filter(|(_, op)| matches!(op, jkit::Op::Sync { file } if file.ends_with(".raftlog")))
        .map(|(i, _)| i as u64 + 1)
        .filter(|&n| n > boot.setup.0)
        .map(|n| n - boot.setup.0)
        .collect();
    assert!(!syncs.is_empty());
    let (mut caught, mut unreturned) = (0, 0);
    for &k in &syncs {
        let dir = tempfile::tempdir().unwrap();
        let journal_dir = dir.path().join("journal");
        let (boot, journal_kit, projection_kit) =
            workload(&journal_dir, None, Some((Device::LyingJournal, k)), false);
        if boot.durable > boot.acked {
            unreturned += 1;
        }
        journal_kit.materialize(jkit::Tail::None).unwrap();
        let recovered = recover(
            &journal_dir,
            projection_kit.crash_image(rkit::Tail::None),
            None,
        );
        if catch_unwind(AssertUnwindSafe(|| check_steps(&recovered, &boot, "lie"))).is_err() {
            caught += 1;
        }
    }
    eprintln!(
        "lying syncs: caught {caught} of {}, {unreturned} with no flush returned",
        syncs.len()
    );
    assert!(unreturned > 0, "every lie was followed by a returned flush");
    assert!(caught > 0, "no lie was caught");
}

/// What one pipelined boot saw ([`pipelined_workload`]).
#[derive(Debug, Default)]
struct PipelinedBoot {
    boot: Boot,
    /// The projection's counted operations in step 2's commit and the
    /// journal's in step 3's append, unfaulted (the probe's).
    spans: (u64, u64),
    /// Whether the commit's writer reached its hold.
    parked: bool,
    /// Whether both devices held unsynced operations when the power was
    /// cut.
    both_dirty: bool,
}

/// The workload driven as `coordd` drives the store (task-j05 step 3's
/// remaining case, both devices dirty at once): the journal's appends
/// and the projection's commits are lent out, so a step's commit runs
/// while the next step's group is written.
///
/// Step 1 is journaled and materialized with the synchronous `flush`.
/// Then the store is pipelined, with the manual appender and
/// materializer: step 2's group is appended and taken back, and its
/// commit (durable: under `replay` one is asked for) handed off; step 3's
/// group is lent to the appender. The commit runs on a thread of its own
/// and is held before its `park`th projection operation, with what it
/// wrote before that unsynced; the append runs on this thread with a
/// crash after its `crash`th journal operation. The crash halts both
/// devices, the commit is let go and fails, and the boot ends.
///
/// With neither, the run is the probe: the commit runs whole, then the
/// append, both are taken back, and the spans are counted.
fn pipelined_workload(
    journal_dir: &Path,
    replay: Option<DurableCadence>,
    park: Option<u64>,
    crash: Option<u64>,
) -> (PipelinedBoot, Arc<jkit::Shared>, Arc<rkit::Shared>) {
    use coord_storage::pipeline::{ManualAppender, ManualMaterializer};
    let power = Arc::new(AtomicBool::new(false));
    let (fs, journal_kit) = jkit::FaultFs::with_power(jkit::FaultPlan::default(), power.clone());
    let (backend, projection_kit) =
        rkit::FaultBackend::with_power(Vec::new(), rkit::FaultPlan::default(), power.clone());
    let mut run = PipelinedBoot::default();
    let ran = catch_unwind(AssertUnwindSafe(|| {
        let journal = RaftEngineJournal::create_with_file_system(
            journal_dir,
            identity(),
            &JournalOptions::default(),
            fs,
        )
        .unwrap();
        let engine = RedbEngine::create_on_backend(backend, CACHE).unwrap();
        let mut store = JournaledStore::open(
            journal,
            CLUSTER,
            REPLICA,
            inc(),
            FIRST_BOOT,
            JournalLimits::default(),
        )
        .unwrap();
        if let Some(cadence) = replay {
            store.replay_projection(cadence).unwrap();
        }
        store.attach(A, shard(), engine).unwrap();
        let boot = &mut run.boot;
        boot.setup = (journal_kit.ops(), projection_kit.ops());
        let mut barriers = BarrierAllocator::new(inc(), FIRST_BOOT);

        // Step 1, synchronously.
        boot.attempted = 1;
        boot.step_starts.push(journal_kit.log().len());
        assert!(submit_step(&mut store, &mut barriers, 1));
        store.flush().unwrap();
        boot.acked = 1;

        let (appender, appends) = ManualAppender::new();
        store.pipeline_journal(Box::new(appender)).unwrap();
        let (materializer, commits) = ManualMaterializer::new();
        store.pipeline(Box::new(materializer)).unwrap();

        // Step 2: journaled and taken back, its commit handed off.
        boot.attempted = 2;
        boot.step_starts.push(journal_kit.log().len());
        assert!(submit_step(&mut store, &mut barriers, 2));
        store.append().unwrap();
        assert!(appends.run(), "step 2's group was lent");
        store.take_back_append().unwrap();
        boot.acked = 2;
        if replay.is_some() {
            store.request_durable_projection();
        }
        store.hand_off().unwrap();
        assert_eq!(commits.waiting(), 1, "step 2's commit was handed off");

        // Step 3: lent to the appender, not started.
        boot.attempted = 3;
        boot.step_starts.push(journal_kit.log().len());
        assert!(submit_step(&mut store, &mut barriers, 3));
        store.append().unwrap();
        assert!(appends.waiting(), "step 3's group was lent");

        let marks = (journal_kit.ops(), projection_kit.ops());
        if let Some(j) = park {
            projection_kit.set_plan(rkit::FaultPlan {
                park_before: Some(marks.1 + j),
                ..rkit::FaultPlan::default()
            });
        }
        if let Some(k) = crash {
            journal_kit.set_plan(jkit::FaultPlan {
                crash_after: Some(marks.0 + k),
                ..jkit::FaultPlan::default()
            });
        }
        std::thread::scope(|scope| {
            // However this closure ends, the held commit is let go before
            // the scope joins it (#375 review): a panic in the append
            // would otherwise leave it waiting for a release that never
            // comes.
            let _release = Release(&projection_kit);
            let committing = scope.spawn(|| commits.run());
            if park.is_some() {
                run.parked = projection_kit
                    .wait_parked(std::time::Duration::from_secs(30))
                    .is_some();
            } else {
                // The probe: the commit first, whole.
                while !committing.is_finished() {
                    std::thread::yield_now();
                }
            }
            assert!(appends.run(), "step 3's append ran");
            // Both dirty: the projection holds unsynced operations (it has
            // one file), and step 3's own group was written to its log file
            // with no sync of that file after (#375 review: the journal's
            // unsynced count sums every file it tracks).
            let step_3 = *run.boot.step_starts.last().unwrap();
            let log = journal_kit.log();
            run.both_dirty = power.load(Ordering::SeqCst)
                && projection_kit.unsynced() > 0
                && last_write_synced(&log, step_3..log.len()) == Some(false);
            projection_kit.release();
            assert!(committing.join().unwrap(), "step 2's commit ran");
        });
        if park.is_none() && crash.is_none() {
            run.spans = (projection_kit.ops() - marks.1, journal_kit.ops() - marks.0);
            store.take_back_append().unwrap();
            store.drain().unwrap();
            run.boot.acked = 3;
        }
        let (journal, engines) = store.into_parts();
        drop(journal);
        drop(engines);
    }));
    if ran.is_err() {
        assert!(
            power.load(Ordering::SeqCst),
            "the boot panicked without a crash"
        );
    }
    run.boot.durable = durable_steps(&run.boot.step_starts, &journal_kit.log());
    (run, journal_kit, projection_kit)
}

/// Lets a commit held by the redb kit's `park_before` go on when dropped.
struct Release<'a>(&'a rkit::Shared);

impl Drop for Release<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// Both devices dirty at once: every hold point of step 2's commit
/// against every crash point of step 3's append, under each tail.
fn pipelined_matrix(replay: Option<DurableCadence>) {
    let probe = tempfile::tempdir().unwrap();
    let (unfaulted, _, _) = pipelined_workload(&probe.path().join("journal"), replay, None, None);
    assert_eq!(
        unfaulted.boot.acked, 3,
        "the workload runs to the end unfaulted"
    );
    let (commit_ops, append_ops) = unfaulted.spans;
    assert!(
        commit_ops > 1 && append_ops > 1,
        "the commit spans {commit_ops} operations and the append {append_ops}"
    );
    let (mut cases, mut both_dirty, mut lost_unacked) = (0, 0, 0);
    for j in 1..=commit_ops {
        for k in 1..=append_ops {
            for tail in [
                (jkit::Tail::None, rkit::Tail::None),
                (jkit::Tail::All, rkit::Tail::All),
                (
                    jkit::Tail::SeededSectors(j * 1000 + k),
                    rkit::Tail::Seeded(j * 1000 + k),
                ),
            ] {
                let case = format!(
                    "commit held at {j} of {commit_ops}, append crash at {k} of {append_ops}, {:?}",
                    tail.0
                );
                let dir = tempfile::tempdir().unwrap();
                let journal_dir = dir.path().join("journal");
                let (run, journal_kit, projection_kit) =
                    pipelined_workload(&journal_dir, replay, Some(j), Some(k));
                assert!(run.parked, "{case}: the commit never reached its hold");
                assert!(
                    journal_kit.is_frozen() && projection_kit.is_frozen(),
                    "{case}: one crash halts both devices"
                );
                journal_kit.materialize(tail.0).unwrap();
                let image = projection_kit.crash_image(tail.1);
                let reference_dir = dir.path().join("reference");
                copy_tree(&journal_dir, &reference_dir);
                let recovered = recover(&journal_dir, image, replay);
                let replayed = recover(&reference_dir, Vec::new(), replay);
                assert_eq!(
                    recovered, replayed,
                    "{case}: the recovered projection is the journal's state"
                );
                check_steps(&recovered, &run.boot, &case);
                cases += 1;
                if run.both_dirty {
                    both_dirty += 1;
                }
                let kept = recovered
                    .iter()
                    .filter(|(c, ..)| *c == Collection::KvCurrentV1.id().0)
                    .count() as u64;
                if kept < run.boot.attempted {
                    lost_unacked += 1;
                }
            }
        }
    }
    eprintln!(
        "pipelined matrix ({}): {cases} crashes (commit held at each of {commit_ops} \
         operations, append crashed at each of {append_ops}); {both_dirty} with both devices \
         dirty at the crash, {lost_unacked} lost step 3",
        if replay.is_some() { "replay" } else { "strict" },
    );
    assert!(both_dirty > 0, "no crash left both devices dirty");
    assert!(lost_unacked > 0, "no crash lost the step in flight");
}

/// Both devices dirty at once, under the strict profile: step 2's
/// durable commit is held part-written while step 3's group is written,
/// and the crash falls in that group's append.
#[test]
fn a_crash_with_a_commit_and_the_next_group_both_in_flight_recovers_every_acknowledged_step() {
    pipelined_matrix(None);
}

/// The same under the replay-backed profile, with step 2's commit a
/// durable one.
#[test]
fn a_crash_with_a_commit_and_the_next_group_both_in_flight_under_replay_recovers_every_acknowledged_step()
 {
    pipelined_matrix(Some(DurableCadence {
        commits: NonZeroU32::new(3).unwrap(),
        records: NonZeroU32::new(u32::MAX).unwrap(),
    }));
}
