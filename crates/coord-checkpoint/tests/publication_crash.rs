//! task-j05 step 4: checkpoint and pointer publication on a fault seam.
//!
//! A node's real `JournaledStore` over the pinned raft-engine journal on
//! the journal fault kit, a redb projection on the redb fault kit, and its
//! local checkpoint images on the checkpoint fault kit
//! (`coord-checkpoint-faultkit`, through [`LocalCheckpointStore::open_on`]),
//! the three kits on one power line. The workload journals and
//! materializes [`STEPS`] steps and publishes a local baseline after
//! [`PUBLISH_AFTER`] of them, through the running node's own cycle
//! ([`LocalBaseline::publish_local`]): the pin, the image's files, its
//! directory's sync, its rename and the root's sync; the pointer's append
//! and sync; the journal's purge through the baseline; and the reclaim of
//! the image it supersedes. A crash is scheduled at every counted
//! operation of every device while a publication runs, under `strict`
//! and under `replay` (task-j06), and the next boot must:
//!
//! - **select a baseline that loads:** the boot runs as `coordd`'s does
//!   (`attach_at_baseline`, and under `replay` a projection that does not
//!   continue the journal reinstalled from the selected image), and no
//!   crash leaves a durable pointer naming an image that is missing,
//!   short or corrupt;
//! - **keep every acknowledged publication:** a publication that returned
//!   before the crash has its pointer, or a later one, selected;
//! - **recover a state the workload passed through, holding every
//!   acknowledged step:** the recovered rows are exactly those the same
//!   workload, unfaulted, held after some step `n`, with `n` at least
//!   every step whose journal group the device synced (read from the
//!   journal kit's log) and every step whose flush returned, and at most
//!   the last step submitted. The reference rows are the unfaulted run's,
//!   not a replay of the crashed journal: the purge retires the prefix
//!   such a replay would need.
//!
//! **With the live projection lost** (task-j05 step 3's case, the gate
//! task-j06 sets for `replay` as a default). At every crash point, under
//! each tail, the next boot also runs with the projection replaced in
//! each of the ways [`Loss`] names, each over its own copy of the crashed
//! journal and images: an empty one; a stale one of the same history
//! (durable at step 1, behind every baseline); bytes redb cannot open;
//! and another history's of the same shape, durable at step 1 and, a
//! second one, at the first publication's sequence (the fixtures are
//! [`fixture`]'s). The boot checks the projection as `coordd`'s does, and
//! must do exactly what its profile owes given the sequence of the
//! baseline the crash's own boot selected ([`owed`]): under `replay`,
//! reinstall a selected baseline, or with none replay an empty or stale
//! projection forward and refuse an unreadable one; under `strict`,
//! refuse a projection that does not continue the journal or cannot be
//! opened, and replay forward one that does. Another history's stamp is
//! refused by both profiles wherever it is compared, at or above the
//! selected baseline or with none (the owner's call, step 3), and is
//! behind a baseline past it, which `replay` reinstalls and `strict`
//! refuses. The one at the publication's sequence must meet all three
//! in each profile. Whatever a boot serves passes the same checks as the
//! crash image's boot.
//!
//! **The negative controls:** a checkpoint device that lies about one
//! sync -- a chunk's, the manifest's, the pending directory's or the
//! root's -- reporting it done and persisting nothing, with the workload
//! then run to its end and the power cut, must be caught by the same
//! checks for some sync: a pointer made durable over an image that is not.
//! Three of the nine syncs are caught, the last image's chunk, manifest
//! and pending directory. The rest are masked, as they should be: the
//! first image is superseded before the power is cut, and the last
//! image's rename is made durable again by the reclaim's sync of the root.
//!
//! **What it found:** the store's open synced only the root's parent, so
//! a crash after opening a root whose grandparent it had created lost the
//! whole directory, and a later boot quarantined on the missing image.
//! The open now syncs every directory of the root's path into its parent.
//!
//! **What it does not cover** (the report's uncontrolled operations):
//! - the checkpoint kit takes a removal of a tree as one operation, and
//!   renames only within one directory (its crate's documentation);
//! - the journal and projection steps outside a publication are
//!   step 3's matrix (`coord-storage/tests/composed_crash.rs`), and are not
//!   crashed again here;
//! - the "source switch" in the plan's list is the selection moving from
//!   one image to the next, which is the pointer's append here: the
//!   observer's source switch (design Section 6.7.3) has no publication
//!   of its own to crash.

use std::num::NonZeroU32;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use coord_checkpoint::local::{InstallLocalLimits, LocalLimits, install_local};
use coord_checkpoint::store::LocalCheckpointStore;
use coord_checkpoint::{LocalBaseline, StoreError, attach_at_baseline};
use coord_checkpoint_faultkit as ckit;
use coord_core::effect::{BootId, PersistBatch, StoreUpdate};
use coord_core::outbox::BarrierAllocator;
use coord_journal_api::AppliedFrontier;
use coord_journal_api::stream::ShardId;
use coord_journal_faultkit as jkit;
use coord_journal_raft_engine::{JournalIdentity, JournalOptions, RaftEngineJournal};
use coord_redb_faultkit as rkit;
use coord_storage::JournaledDomain;
use coord_storage::compaction::events_cursor_at;
use coord_storage::history::events::EventAt;
use coord_storage::journaled::{
    DomainStatus, DurableCadence, JournalLimits, JournaledError, JournaledStore, Submission,
    TransitionKind,
};
use coord_storage::lowering::DurableMeta;
use coord_storage_redb::RedbEngine;
use coord_store_api::engine::{LocalEngine, OrderedRead, ScanRequest, SnapshotSource};
use coord_store_api::registry::Collection;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::*;

const CLUSTER: ClusterId = ClusterId([0x41; 16]);
const REPLICA: ReplicaId = ReplicaId([0x42; 16]);
const A: DomainId = DomainId([0xa1; 16]);
const FIRST_BOOT: BootId = BootId([0x01; 16]);
const NEXT_BOOT: BootId = BootId([0x02; 16]);
/// The first boot of another history, for a projection that is not this
/// journal's.
const OTHER_HISTORY: BootId = BootId([0x03; 16]);
const CACHE: usize = 4 << 20;
/// Steps the workload journals and materializes, one flush each.
const STEPS: u64 = 5;
/// The steps after which a baseline is published: the second publication
/// supersedes the first, so its reclaim and its purge have something to
/// remove.
const PUBLISH_AFTER: [u64; 2] = [2, 4];
/// The positions a segment of executed history holds (task-d117, step 4):
/// the first is due after step 2, and the second after step 4 with the
/// first again, since steps 3 and 4 change records it holds. So the second
/// publication also lets go of a segment's superseded file.
const SEGMENT_POSITIONS: u64 = 2;
/// The steps whose commit a compaction's batch rides in, which has been past
/// every event row before the last step's and keeps them all: they go from
/// the event log to the projection there (task-d117, step 4), and the log
/// lets go of its segment. The first falls before the second publication,
/// the second after it. No row a reader sees changes, whether or not a crash
/// leaves the batch.
const COMPACTED: [u64; 2] = [4, 5];

fn images_root() -> PathBuf {
    PathBuf::from("/node/checkpoints")
}

fn checkpoints_on(fs: Arc<ckit::FaultFs>) -> Result<LocalCheckpointStore, StoreError> {
    let store = LocalCheckpointStore::open_on(&images_root(), fs)?;
    Ok(store.cutting_history_at(SEGMENT_POSITIONS))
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

fn ballot() -> Ballot {
    Ballot {
        epoch: ConfigurationEpoch::ZERO,
        number: 1,
        leader: REPLICA,
    }
}

fn replay() -> DurableCadence {
    DurableCadence {
        commits: NonZeroU32::new(3).unwrap(),
        records: NonZeroU32::new(u32::MAX).unwrap(),
    }
}

type Rows = Vec<(u16, Vec<u8>, Vec<u8>)>;

fn protocol_key(step: u64) -> Vec<u8> {
    step.to_be_bytes().to_vec()
}

fn kv_key(step: u64) -> Vec<u8> {
    format!("key-{step}").into_bytes()
}

/// What a voter records of the step's command: taken in at the step, so
/// that its execution moves it to `decided_v1`, with the first step's
/// decided again at the third and the second's deleted at the fourth.
fn dependency_updates(step: u64) -> Vec<StoreUpdate> {
    use coord_consensus::rows::{dependency_delete, dependency_update};
    let epoch = ConfigurationEpoch::ZERO;
    let record = |step: u64, phase| coord_consensus::CommandRecord {
        phase,
        deps: Vec::new(),
        keys: vec![kv_key(step)],
        payload: Some(Digest32([0x5; 32])),
        paths: Vec::new(),
        path: Digest32([0x6; 32]),
        synced_seq: None,
    };
    let taken = record(step, coord_consensus::Phase::Commit);
    let mut updates = vec![dependency_update(epoch, &command(step), &taken).unwrap()];
    match step {
        3 => {
            let mut again = record(1, coord_consensus::Phase::Commit);
            again.deps = vec![command(2)];
            updates.push(dependency_update(epoch, &command(1), &again).unwrap());
        }
        4 => updates.push(dependency_delete(epoch, &command(2))),
        _ => {}
    }
    updates
}

fn event_key(step: u64) -> Vec<u8> {
    coord_storage::codecs::event_key(KvRevision::new(step).unwrap(), 0)
}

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

fn command(step: u64) -> CommandId {
    CommandId(Digest32([step as u8; 32]))
}

fn update(collection: Collection, key: Vec<u8>, value: Vec<u8>) -> StoreUpdate {
    StoreUpdate {
        collection: collection.id(),
        key,
        value: Some(value),
    }
}

/// Every row the steps write, through the recovery map (task-d117), in
/// collection and key order. The stamp's and the baseline's own rows
/// (`meta_v1`, `checkpoint_v1`) are left out: they say where the node is,
/// not what it holds, and differ with where a boot started. So are each
/// key's tails (task-d116), which a store that lowered a record they can't
/// follow holds stale until its next attach.
fn rows<J: coord_journal_api::engine::JournalEngine, E: LocalEngine>(
    store: &JournaledStore<J, E>,
) -> Rows {
    let gated = store.reader(A).unwrap().recovery_snapshot().unwrap();
    let mut out = Vec::new();
    for collection in Collection::ALL {
        if matches!(collection, Collection::MetaV1 | Collection::CheckpointV1) {
            continue;
        }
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
                if collection == Collection::ProtocolV1 && coord_storage::tails::in_region(&row.key)
                {
                    continue;
                }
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

/// Which device a crash is scheduled on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Device {
    Journal,
    Projection,
    Images,
}

const DEVICES: [Device; 3] = [Device::Journal, Device::Projection, Device::Images];

/// What is faulted in one run.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// Crash after this counted operation of this device.
    Crash(Device, u64),
    /// The checkpoint device lies about the sync with this ordinal, and
    /// the power is cut once the workload ends.
    LieOnImages(u64),
}

/// What one boot of the workload saw.
#[derive(Debug, Default)]
struct Boot {
    /// Each device's counted operations once the domain was attached.
    setup: [u64; 3],
    /// Each publication's window of each device's operations, from the
    /// end of the setup: `(first, last)`, both inclusive.
    windows: Vec<[(u64, u64); 3]>,
    /// Likewise for each writing of segments, none of which is inside a
    /// publication.
    segments: Vec<[(u64, u64); 3]>,
    /// Each device's counted operations from the end of the setup to the
    /// end of the workload.
    total: [u64; 3],
    /// Steps whose flush returned before the crash.
    acked: u64,
    /// Steps submitted, acknowledged or not.
    attempted: u64,
    /// Where each step began in the journal kit's operation log.
    step_starts: Vec<usize>,
    /// Steps whose journal group the device synced before the crash.
    durable: u64,
    /// The sequence the last publication that returned before the crash
    /// represents.
    published: Option<u64>,
    /// The rows after each acknowledged step (the unfaulted run's
    /// reference).
    after: Vec<Rows>,
}

/// The leading steps whose journal writes a completed sync of the same
/// log file follows in the kit's operation log (as step 3's matrix).
fn durable_steps(starts: &[usize], log: &[jkit::Op]) -> u64 {
    let mut durable = 0;
    for (i, &start) in starts.iter().enumerate() {
        let end = starts.get(i + 1).copied().unwrap_or(log.len());
        let last_write = (start..end).rev().find_map(|at| match &log[at] {
            jkit::Op::Write { file, .. } if file.ends_with(".raftlog") => Some((at, file)),
            _ => None,
        });
        let synced = last_write.is_some_and(|(at, written)| {
            log[at + 1..]
                .iter()
                .any(|op| matches!(op, jkit::Op::Sync { file } if file == written))
        });
        if !synced {
            break;
        }
        durable += 1;
    }
    durable
}

type Store = JournaledStore<RaftEngineJournal<jkit::FaultFs>, RedbEngine>;

/// Submit one step's protocol transition and application outcome;
/// whether both were taken.
fn submit_step(store: &mut Store, barriers: &mut BarrierAllocator, step: u64) -> bool {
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
            updates: std::iter::once(update(
                Collection::ProtocolV1,
                protocol_key(step),
                vec![step as u8; 24],
            ))
            .chain(dependency_updates(step))
            .collect(),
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

/// The three kits of one run.
struct Kits {
    journal: Arc<jkit::Shared>,
    projection: Arc<rkit::Shared>,
    images: Arc<ckit::Shared>,
}

impl Kits {
    fn ops(&self) -> [u64; 3] {
        [self.journal.ops(), self.projection.ops(), self.images.ops()]
    }
}

/// Journal and materialize [`STEPS`] steps, one flush each, publishing a
/// baseline after each of [`PUBLISH_AFTER`], until the first failure or
/// the crash.
fn workload(
    journal_dir: &Path,
    replay: Option<DurableCadence>,
    fault: Option<Fault>,
    reference: Option<&Boot>,
) -> (Boot, Kits) {
    let power = Arc::new(AtomicBool::new(false));
    let (fs, journal) = jkit::FaultFs::with_power(jkit::FaultPlan::default(), power.clone());
    let (backend, projection) =
        rkit::FaultBackend::with_power(Vec::new(), rkit::FaultPlan::default(), power.clone());
    let (image_fs, images) = ckit::FaultFs::with_power(ckit::FaultPlan::default(), power.clone());
    let kits = Kits {
        journal,
        projection,
        images,
    };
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
        let checkpoints = checkpoints_on(image_fs).unwrap();
        attach_at_baseline(&mut store, &checkpoints, A, shard(), engine).unwrap();
        let mut domain = JournaledDomain::new(store, A, ballot()).unwrap();
        boot.setup = kits.ops();
        match fault {
            Some(Fault::Crash(Device::Journal, k)) => kits.journal.set_plan(jkit::FaultPlan {
                crash_after: Some(boot.setup[0] + k),
                ..jkit::FaultPlan::default()
            }),
            Some(Fault::Crash(Device::Projection, k)) => {
                kits.projection.set_plan(rkit::FaultPlan {
                    crash_after: Some(boot.setup[1] + k),
                    ..rkit::FaultPlan::default()
                })
            }
            Some(Fault::Crash(Device::Images, k)) => kits.images.set_plan(ckit::FaultPlan {
                crash_after: Some(boot.setup[2] + k),
                ..ckit::FaultPlan::default()
            }),
            Some(Fault::LieOnImages(k)) => kits.images.set_plan(ckit::FaultPlan {
                lie_on_sync_at: Some(boot.setup[2] + k),
                lie_on_dir_sync_at: Some(boot.setup[2] + k),
                ..ckit::FaultPlan::default()
            }),
            None => {}
        }
        let mut barriers = BarrierAllocator::new(inc(), FIRST_BOOT);
        for step in 1..=STEPS {
            boot.attempted = step;
            boot.step_starts.push(kits.journal.log().len());
            if COMPACTED.contains(&step) {
                let cursor = events_cursor_at(EventAt {
                    revision: step - 1,
                    ordinal: 0,
                });
                let store = domain.store_mut();
                store.queue_maintenance(A, vec![cursor.unwrap()]).unwrap();
            }
            if !submit_step(domain.store_mut(), &mut barriers, step) {
                break;
            }
            let flushed = domain.store_mut().flush();
            // An acknowledgement observed after the crash was never given.
            if flushed.is_err() || power.load(Ordering::SeqCst) {
                break;
            }
            boot.acked = step;
            if fault.is_none() {
                boot.after.push(rows(domain.store()));
            }
            // As the history thread does, inline.
            if let Some(job) = domain.history_job() {
                let before = kits.ops();
                let taken = domain.take_history(job.run());
                let after = kits.ops();
                boot.segments.push(std::array::from_fn(|d| {
                    (before[d] - boot.setup[d] + 1, after[d] - boot.setup[d])
                }));
                if power.load(Ordering::SeqCst) {
                    break;
                }
                taken.expect("unfaulted segments are written");
            }
            if PUBLISH_AFTER.contains(&step) {
                let before = kits.ops();
                let published = domain.publish_local(&checkpoints, &LocalLimits::default());
                let after = kits.ops();
                boot.windows.push(std::array::from_fn(|d| {
                    (before[d] - boot.setup[d] + 1, after[d] - boot.setup[d])
                }));
                // A publication is acknowledged once its journal part ran
                // whole: the pointer's sync is then done, whether or not
                // the crash fell in the reclaim after it (step 4's
                // review). The unfaulted run says how long that part is.
                let journal_whole = !power.load(Ordering::SeqCst)
                    || reference.is_some_and(|r| {
                        let (first, last) = r.windows[boot.windows.len() - 1][0];
                        after[0] - before[0] == last + 1 - first
                    });
                if journal_whole && let Ok(Some(publication)) = &published {
                    boot.published = Some(publication.represented.get());
                }
                if power.load(Ordering::SeqCst) {
                    break;
                }
                published
                    .expect("an unfaulted publication completes")
                    .expect("there is something to represent");
            }
        }
        let end = kits.ops();
        boot.total = std::array::from_fn(|d| end[d] - boot.setup[d]);
        if matches!(fault, Some(Fault::LieOnImages(_))) {
            power.store(true, Ordering::SeqCst);
        }
        drop(domain);
    }));
    // A panic past the setup is the store's reaction to a device that
    // failed under it, and ends the boot; without a crash it is a bug.
    if let Err(panic) = ran {
        assert!(
            power.load(Ordering::SeqCst),
            "the boot panicked without a crash"
        );
        drop(panic);
    }
    boot.durable = durable_steps(&boot.step_starts, &kits.journal.log());
    (boot, kits)
}

/// A projection of a history of the workload's shape (its own, or
/// another's under another first boot id), durable at step `through`:
/// the workload's setup and steps through it, unfaulted, on devices of
/// their own, with the projection's working commits made durable before
/// its image is taken (#375 review: under `replay` the durable image after
/// a step's flush did not hold it yet). Checked before it is used: it
/// reopens, holds step `through`'s row, and none of the next step's. With
/// it, the sequence its stamp names, which is the workload's at the same
/// step, as the records have the same shape.
fn fixture(replay: Option<DurableCadence>, first_boot: BootId, through: u64) -> (Vec<u8>, u64) {
    let dir = tempfile::tempdir().unwrap();
    let (fs, _) = jkit::FaultFs::new(jkit::FaultPlan::default());
    let (backend, projection) = rkit::FaultBackend::new(Vec::new(), rkit::FaultPlan::default());
    let (image_fs, _) = ckit::FaultFs::new(ckit::FaultPlan::default());
    let journal = RaftEngineJournal::create_with_file_system(
        &dir.path().join("journal"),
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
        first_boot,
        JournalLimits::default(),
    )
    .unwrap();
    if let Some(cadence) = replay {
        store.replay_projection(cadence).unwrap();
    }
    store.attach(A, shard(), engine).unwrap();
    let _checkpoints = LocalCheckpointStore::open_on(&images_root(), image_fs).unwrap();
    let mut domain = JournaledDomain::new(store, A, ballot()).unwrap();
    let mut barriers = BarrierAllocator::new(inc(), first_boot);
    for step in 1..=through {
        assert!(submit_step(domain.store_mut(), &mut barriers, step));
        domain.store_mut().flush().unwrap();
    }
    domain.store_mut().sync_projections().unwrap();
    let at = domain.store().frontiers(A).unwrap().materialized().get();
    let image = projection.durable();
    drop(domain);

    let (backend, _) = rkit::FaultBackend::new(image.clone(), rkit::FaultPlan::default());
    let reopened = RedbEngine::from_backend(backend, CACHE).expect("the fixture reopens");
    let view = reopened.reader().snapshot().unwrap();
    let kv = Collection::KvCurrentV1.id();
    assert!(
        view.get(kv, &kv_key(through)).unwrap().is_some(),
        "the fixture holds step {through}"
    );
    assert!(
        view.get(kv, &kv_key(through + 1)).unwrap().is_none(),
        "the fixture is behind step {}",
        through + 1
    );
    let meta = DurableMeta::read(&view).unwrap();
    assert_eq!(
        AppliedFrontier::from_stamp(&meta.stamp).materialized.get(),
        at,
        "the fixture's durable stamp is where its run stopped"
    );
    (image, at)
}

/// The next boot, as `coordd`'s: the journal recovers, the baseline it
/// selects is loaded from the crashed images, the projection is checked
/// against the journal before anything is attached, and the domain
/// attaches at the baseline. The rows it serves, and the baseline it
/// selected; an error is a boot that refused.
///
/// The check is `coordd`'s (`refuse_if_invalid`, `reinstall_if_invalid`
/// in its `store.rs`): under `strict` a projection that does not continue
/// the journal is refused, and under `replay` it is discarded and the
/// selected baseline's image installed in its place, or refused when
/// there is no baseline. A projection redb cannot open is refused under
/// `strict` and handled as one that does not continue the journal under
/// `replay`. `coordd` tells an unreadable database apart by redb's own
/// error over the generation's file (`OpenError::DatabaseUnreadable`,
/// tested in `coord-storage-redb`); here the image is in memory, so any
/// failure or panic of the open stands for it.
fn recover(
    journal_dir: &Path,
    projection: Vec<u8>,
    images: Arc<ckit::FaultFs>,
    replay: Option<DurableCadence>,
) -> Result<Recovered, String> {
    let journal =
        RaftEngineJournal::open_existing(journal_dir, identity(), &JournalOptions::default())
            .map_err(|e| format!("the journal: {e:?}"))?;
    let fresh = || {
        let (backend, _) = rkit::FaultBackend::new(Vec::new(), rkit::FaultPlan::default());
        RedbEngine::create_on_backend(backend, CACHE).unwrap()
    };
    let opened = if projection.is_empty() {
        Ok(fresh())
    } else {
        catch_unwind(AssertUnwindSafe(|| {
            let (backend, _) = rkit::FaultBackend::new(projection, rkit::FaultPlan::default());
            RedbEngine::from_backend(backend, CACHE)
        }))
        .map_err(|_| "redb panicked opening it".to_owned())
        .and_then(|opened| opened.map_err(|e| format!("{e:?}")))
    };
    let mut store = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        NEXT_BOOT,
        JournalLimits::default(),
    )
    .map_err(|e| format!("the store: {e:?}"))?;
    if let Some(cadence) = replay {
        store.replay_projection(cadence).unwrap();
    }
    let checkpoints = checkpoints_on(images).map_err(|e| format!("the images: {e}"))?;
    let baseline = store
        .recovery_baseline(A)
        .map_err(|e| format!("the baseline: {e:?}"))?;
    let represented = baseline.map_or(LocalJournalSeq::ZERO, |p| p.represented);
    let invalid = match opened {
        Ok(engine) => match store.validate_projection(A, &engine, represented) {
            Ok(()) => Ok(engine),
            // No profile reinstalls over a stamp naming a record the
            // journal does not hold (task-j05 step 3, the owner's call).
            Err(e) if replay.is_some() && e.names_a_record_the_journal_lacks() => {
                return Err(format!("{REFUSED_FOREIGN} ({e})"));
            }
            Err(JournaledError::ProjectionInvalid(why)) => Err(why.to_owned()),
            Err(e) => return Err(format!("the validation: {e:?}")),
        },
        Err(why) if replay.is_some() => Err(format!("unreadable: {why}")),
        Err(why) => return Err(format!("the projection: {why}")),
    };
    let mut reinstalled = false;
    let engine = match invalid {
        Ok(engine) => engine,
        Err(why) if replay.is_none() => {
            return Err(format!("{REFUSED_STRICT} ({why})"));
        }
        Err(why) => {
            let Some(pointer) = &baseline else {
                return Err(format!("{REFUSED_NO_BASELINE} ({why})"));
            };
            let image = checkpoints
                .load(pointer)
                .map_err(|e| format!("the image to reinstall: {e}"))?;
            let mut engine = fresh();
            install_local(
                &mut engine,
                &image,
                &pointer.origin,
                &InstallLocalLimits::default(),
            )
            .map_err(|e| format!("the reinstall: {e:?}"))?;
            reinstalled = true;
            engine
        }
    };
    attach_at_baseline(&mut store, &checkpoints, A, shard(), engine)
        .map_err(|e| format!("the attach: {e}"))?;
    let recovered = store.frontiers(A).unwrap();
    if recovered.materialized() != recovered.durable()
        || store.status(A) != Some(DomainStatus::Ready)
    {
        return Err("the domain did not come back ready".into());
    }
    Ok(Recovered {
        rows: rows(&store),
        selected: baseline.map(|p| p.represented.get()),
        reinstalled,
    })
}

/// The refusal of a projection that does not continue the journal, under
/// `strict`.
const REFUSED_STRICT: &str = "strict does not reinstall the projection";
/// The refusal of a stamp naming a record the journal does not hold,
/// under `replay`.
const REFUSED_FOREIGN: &str = "replay does not reinstall over a record the journal lacks";
/// The refusal under `strict` of a stamp naming a record the journal does
/// not hold: the same refusal, with the reason validation gives
/// (`NOT_THE_JOURNALS_RECORD`, checked to match where the matrix starts).
const REFUSED_STRICT_FOREIGN: &str = "strict does not reinstall the projection (the projection's applied stamp is not the journal's record";
/// The refusal of one under `replay` with no baseline to install.
const REFUSED_NO_BASELINE: &str = "no baseline to reinstall the projection from";

/// The live projection, lost at the crash in one of the ways task-j05
/// step 3's `replay` case names (the next boot sees it in place of the
/// crash image).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Loss {
    /// A fresh database: the projection holds nothing.
    Empty,
    /// The same history's projection after the first step, behind every
    /// baseline the workload publishes.
    Stale,
    /// Bytes redb cannot open, the crash image's length.
    Unreadable,
    /// Another history's projection of the same shape, durable at step 1
    /// (its first boot had another id, so every record's digest differs):
    /// its stamp names a record the journal does not hold.
    Foreign,
    /// Another history's projection durable at the step the first
    /// publication follows, so its stamp is at that baseline's sequence
    /// (#376 review): at a baseline the stamp is still compared, with the
    /// next record's predecessor digest, and refused; below one it reads
    /// as behind.
    ForeignAtBaseline,
}

const LOSSES: [Loss; 5] = [
    Loss::Empty,
    Loss::Stale,
    Loss::Unreadable,
    Loss::Foreign,
    Loss::ForeignAtBaseline,
];

/// The projections the losses put in place of the crash image.
struct Fixtures {
    stale: Vec<u8>,
    foreign: Vec<u8>,
    /// The sequence `foreign`'s stamp names: step 1's.
    foreign_at: u64,
    foreign_at_baseline: Vec<u8>,
    /// The sequence `foreign_at_baseline`'s stamp names: the first
    /// publication's.
    at_baseline: u64,
}

impl Loss {
    fn image(self, crashed: &[u8], fixtures: &Fixtures) -> Vec<u8> {
        match self {
            Loss::Empty => Vec::new(),
            Loss::Stale => fixtures.stale.clone(),
            Loss::Foreign => fixtures.foreign.clone(),
            Loss::ForeignAtBaseline => fixtures.foreign_at_baseline.clone(),
            Loss::Unreadable => vec![0x5a; crashed.len().max(64 << 10)],
        }
    }
}

/// What a boot over a lost projection owes, given the baseline the same
/// crash's own boot selected (the selection reads the journal alone, so
/// it is the same whatever the projection), by the sequence it
/// represents: under `replay` a lost projection is reinstalled from a
/// selected baseline, and with none an empty or stale one is replayed
/// forward and an unreadable one refused; under `strict` one that does not
/// continue the journal (empty or stale behind a selected baseline) is
/// refused, as is one redb cannot open, and an empty or stale one with no
/// baseline is replayed forward.
#[derive(Debug, PartialEq, Eq)]
enum Owed {
    Reinstall,
    Replay,
    Refuse(&'static str),
}

/// Another history's stamp is compared wherever the journal still holds
/// the record after it: above a selected baseline, at one (the record
/// after `C` is retained and carries `C`'s digest as its predecessor), and
/// with none. Both profiles refuse it there. Strictly below a selected
/// baseline it reads as behind the baseline, whether or not the prefix is
/// retired yet (publication and retirement are separate durable steps), so
/// `replay` reinstalls it and `strict` refuses it as behind (#376 review).
fn owed(loss: Loss, replay: bool, selected: Option<u64>, fixtures: &Fixtures) -> Owed {
    let stamp = match loss {
        Loss::Foreign => Some(fixtures.foreign_at),
        Loss::ForeignAtBaseline => Some(fixtures.at_baseline),
        _ => None,
    };
    if let Some(stamp) = stamp
        && selected.is_none_or(|c| c <= stamp)
    {
        return Owed::Refuse(if replay {
            REFUSED_FOREIGN
        } else {
            REFUSED_STRICT_FOREIGN
        });
    }
    match (replay, selected.is_some(), loss) {
        (true, true, _) => Owed::Reinstall,
        (true, false, Loss::Unreadable) => Owed::Refuse(REFUSED_NO_BASELINE),
        (true, false, _) => Owed::Replay,
        (false, _, Loss::Unreadable) => Owed::Refuse("the projection:"),
        (false, true, _) => Owed::Refuse(REFUSED_STRICT),
        (false, false, _) => Owed::Replay,
    }
}

/// Whether a boot over a lost projection did exactly what it owes; one
/// that serves must also pass [`check`].
fn check_loss(
    reference: &Boot,
    boot: &Boot,
    owed: &Owed,
    recovered: &Result<Recovered, String>,
) -> Result<(), String> {
    match (owed, recovered) {
        (Owed::Reinstall, Ok(r)) if r.reinstalled => check(&reference.after, boot, recovered),
        (Owed::Replay, Ok(r)) if !r.reinstalled => check(&reference.after, boot, recovered),
        (Owed::Refuse(why), Err(said)) if said.starts_with(why) => Ok(()),
        (owed, Ok(r)) => Err(format!(
            "owed {owed:?}, served with reinstalled = {}",
            r.reinstalled
        )),
        (owed, Err(said)) => Err(format!("owed {owed:?}, refused: {said}")),
    }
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

/// What the next boot served.
#[derive(Debug)]
struct Recovered {
    rows: Rows,
    /// The sequence the selected baseline represents.
    selected: Option<u64>,
    /// Whether the projection was replaced by the selected image.
    reinstalled: bool,
}

/// The checks every crash must pass, as a result: `Err` names the first
/// that failed.
fn check(
    reference: &[Rows],
    boot: &Boot,
    recovered: &Result<Recovered, String>,
) -> Result<(), String> {
    let Recovered { rows, selected, .. } = recovered.as_ref().map_err(Clone::clone)?;
    let selected = *selected;
    if let Some(published) = boot.published
        && selected.is_none_or(|s| s < published)
    {
        return Err(format!(
            "the publication at {published} returned and the boot selected {selected:?}"
        ));
    }
    let held = (0..=STEPS)
        .find(|&n| {
            let expected: &[_] = if n == 0 {
                &[]
            } else {
                &reference[n as usize - 1]
            };
            rows.as_slice() == expected
        })
        .ok_or("the recovered rows are no state the workload passed through")?;
    let floor = boot.acked.max(boot.durable);
    if held < floor || held > boot.attempted {
        return Err(format!(
            "recovered after step {held}; acknowledged {floor}, attempted {}",
            boot.attempted
        ));
    }
    Ok(())
}

/// The workload unfaulted: its reference rows, and the publications'
/// windows of each device's operations.
fn probe(replay: Option<DurableCadence>) -> Boot {
    let dir = tempfile::tempdir().unwrap();
    let (boot, _) = workload(&dir.path().join("journal"), replay, None, None);
    assert_eq!(boot.acked, STEPS, "the workload runs to the end unfaulted");
    assert_eq!(boot.windows.len(), PUBLISH_AFTER.len());
    assert_eq!(
        boot.segments.len(),
        4,
        "executed history's segments are written twice, and the event log's"
    );
    assert!(boot.published.is_some());
    boot
}

fn publication_matrix(replay: Option<DurableCadence>) {
    let reference = probe(replay);
    assert!(
        REFUSED_STRICT_FOREIGN.ends_with(coord_storage::journaled::NOT_THE_JOURNALS_RECORD),
        "{REFUSED_STRICT_FOREIGN}"
    );
    let (stale, _) = fixture(replay, FIRST_BOOT, 1);
    let (foreign, foreign_at) = fixture(replay, OTHER_HISTORY, 1);
    let (foreign_at_baseline, at_baseline) = fixture(replay, OTHER_HISTORY, PUBLISH_AFTER[0]);
    let fixtures = Fixtures {
        stale,
        foreign,
        foreign_at,
        foreign_at_baseline,
        at_baseline,
    };
    // Each boot over the foreign stamp at the baseline, by how its stamp
    // stands to the selected baseline: equal, behind, and with none.
    let mut at_baseline = [0u64; 3];
    let mut points: Vec<(Device, u64)> = Vec::new();
    for window in reference.windows.iter().chain(&reference.segments) {
        for (d, device) in DEVICES.iter().enumerate() {
            let (first, last) = window[d];
            points.extend((first..=last).map(|k| (*device, k)));
        }
    }
    // Under `replay` a publication writes nothing to the projection: its
    // working commits do no I/O, and its durable ones fall in the steps.
    // So the projection is crashed at each of its operations from the
    // first publication on: a crash there must never leave it behind a
    // baseline published since (the forced durable commit before a
    // pointer retires a prefix), and if one did, the boot reinstalls it
    // from the image, as `coordd`'s does, and the count says so.
    if replay.is_some() {
        let (first, _) = reference.windows[0][1];
        points.extend((first..=reference.total[1]).map(|k| (Device::Projection, k)));
    }
    for device in DEVICES {
        assert!(
            points.iter().any(|(d, _)| *d == device),
            "{device:?} is crashed nowhere: {:?}",
            reference.windows
        );
    }
    let (mut cases, mut newer_selected, mut reinstalled) = (0, 0, 0);
    let (mut lost_reinstalled, mut lost_served, mut lost_refused) = (0, 0, 0);
    let mut per_device = [0u64; 3];
    // A lost projection that is not handled as owed is recorded, first
    // per kind of loss, and the matrix goes on: so one run names every
    // kind a broken guard mishandles, not only the first crash's.
    let mut mishandled: Vec<(Loss, String)> = Vec::new();
    for &(device, k) in &points {
        for (jt, rt, ct) in [
            (jkit::Tail::None, rkit::Tail::None, ckit::Tail::None),
            (jkit::Tail::All, rkit::Tail::All, ckit::Tail::All),
            (
                jkit::Tail::SeededSectors(k),
                rkit::Tail::Seeded(k),
                ckit::Tail::Seeded(k),
            ),
        ] {
            let case = format!("{device:?} crash at {k}, {ct:?}");
            let dir = tempfile::tempdir().unwrap();
            let journal_dir = dir.path().join("journal");
            let (boot, kits) = workload(
                &journal_dir,
                replay,
                Some(Fault::Crash(device, k)),
                Some(&reference),
            );
            assert!(
                kits.journal.is_frozen() && kits.images.is_frozen(),
                "{case}: one crash halts every device"
            );
            kits.journal.materialize(jt).unwrap();
            let projection = kits.projection.crash_image(rt);
            // Every boot runs over its own copy of the crashed journal,
            // so `journal_dir` stays as the crash left it.
            let original = dir.path().join("original");
            copy_tree(&journal_dir, &original);
            let (images, _) = kits.images.crash_image(ct);
            let recovered = recover(&original, projection.clone(), images, replay);
            if let Err(why) = check(&reference.after, &boot, &recovered) {
                panic!("{case}: {why} ({boot:?})");
            }
            let selected = recovered.as_ref().ok().and_then(|r| r.selected);
            for loss in LOSSES {
                let journal = dir.path().join(format!("{loss:?}"));
                copy_tree(&journal_dir, &journal);
                let (images, _) = kits.images.crash_image(ct);
                let lost = recover(&journal, loss.image(&projection, &fixtures), images, replay);
                let owed = owed(loss, replay.is_some(), selected, &fixtures);
                if loss == Loss::ForeignAtBaseline {
                    at_baseline[match selected {
                        Some(c) if c == fixtures.at_baseline => 0,
                        Some(_) => 1,
                        None => 2,
                    }] += 1;
                }
                if let Err(why) = check_loss(&reference, &boot, &owed, &lost) {
                    if !mishandled.iter().any(|(l, _)| *l == loss) {
                        mishandled.push((
                            loss,
                            format!("{case}, the projection lost ({loss:?}): {why} ({boot:?})"),
                        ));
                    }
                    continue;
                }
                match owed {
                    Owed::Reinstall => lost_reinstalled += 1,
                    Owed::Replay => lost_served += 1,
                    Owed::Refuse(_) => lost_refused += 1,
                }
            }
            if let Ok(r) = &recovered {
                if r.selected.is_some() && r.selected > boot.published {
                    newer_selected += 1;
                }
                if r.reinstalled {
                    reinstalled += 1;
                }
            }
            cases += 1;
            per_device[DEVICES.iter().position(|d| *d == device).unwrap()] += 1;
        }
    }
    assert!(
        mishandled.is_empty(),
        "a lost projection was not handled as owed:\n{}",
        mishandled
            .iter()
            .map(|(_, why)| why.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    );
    eprintln!(
        "publication matrix ({}): {cases} crashes, by device (journal, projection, images) \
         {per_device:?}; {newer_selected} selected a pointer whose publication never returned, \
         {reinstalled} reinstalled the projection from the image",
        if replay.is_some() { "replay" } else { "strict" },
    );
    eprintln!(
        "  with the projection lost ({LOSSES:?}) at each, as owed: {lost_reinstalled} \
         reinstalled from the baseline, {lost_served} replayed forward, {lost_refused} refused",
    );
    // Each outcome a lost projection is owed is reached at some crash:
    // before any pointer is durable and after one is.
    if replay.is_some() {
        assert!(lost_reinstalled > 0, "no lost projection was reinstalled");
    }
    assert!(lost_served > 0, "no lost projection was replayed forward");
    eprintln!(
        "  another history's stamp at the first baseline's sequence: {} boots selected that \
         baseline (refused), {} a later one (behind it), {} none (refused)",
        at_baseline[0], at_baseline[1], at_baseline[2]
    );
    assert!(
        at_baseline.iter().all(|n| *n > 0),
        "the stamp at the baseline was not met at, past and without a baseline: {at_baseline:?}"
    );
    assert!(lost_refused > 0, "no lost projection was refused");
    // The matrix reaches the case the order exists for: a crash after the
    // pointer is durable and before the publication returned.
    assert!(
        newer_selected > 0,
        "no crash left a durable pointer its publication never reported"
    );
}

/// The strict profile.
#[test]
fn a_crash_at_every_step_of_a_publication_leaves_a_baseline_that_loads() {
    publication_matrix(None);
}

/// The replay-backed profile: the projection's commits are working
/// commits, so a crash can leave it behind the baseline, and the boot
/// reinstalls the selected image.
#[test]
fn a_crash_at_every_step_of_a_publication_under_replay_leaves_a_baseline_that_loads() {
    publication_matrix(Some(replay()));
}

/// The checks have teeth: a checkpoint device that lies about a sync
/// lets a pointer become durable over an image that is not, and some
/// such lie is caught as a boot that refuses or a state that is wrong.
#[test]
fn a_sync_the_image_device_lied_about_is_caught() {
    for replay in [None, Some(replay())] {
        let reference = probe(replay);
        // Each sync's ordinal, and whether it is of a segment of history or
        // of their directory.
        let syncs: Vec<(u64, bool)> = {
            let dir = tempfile::tempdir().unwrap();
            let (boot, kits) = workload(&dir.path().join("journal"), replay, None, None);
            kits.images
                .log()
                .iter()
                .filter(|op| !matches!(op, ckit::Op::Rejected | ckit::Op::Failed))
                .enumerate()
                .filter_map(|(i, op)| match op {
                    ckit::Op::Sync { path } | ckit::Op::DirSync { path } => {
                        Some((i as u64 + 1, path.contains("/history-")))
                    }
                    _ => None,
                })
                .filter(|&(n, _)| n > boot.setup[2])
                .map(|(n, history)| (n - boot.setup[2], history))
                .collect()
        };
        assert!(!syncs.is_empty());
        let mut caught = [0; 2];
        for &(k, history) in &syncs {
            let dir = tempfile::tempdir().unwrap();
            let journal_dir = dir.path().join("journal");
            let (boot, kits) = workload(
                &journal_dir,
                replay,
                Some(Fault::LieOnImages(k)),
                Some(&reference),
            );
            kits.journal.materialize(jkit::Tail::None).unwrap();
            let projection = kits.projection.crash_image(rkit::Tail::None);
            let (images, _) = kits.images.crash_image(ckit::Tail::None);
            let recovered = recover(&journal_dir, projection, images, replay);
            if check(&reference.after, &boot, &recovered).is_err() {
                caught[usize::from(history)] += 1;
            }
        }
        eprintln!(
            "lying syncs ({}): caught {} of {} of the images and {} of {} of the segments",
            if replay.is_some() { "replay" } else { "strict" },
            caught[0],
            syncs.iter().filter(|(_, history)| !history).count(),
            caught[1],
            syncs.iter().filter(|(_, history)| *history).count(),
        );
        assert!(caught[0] > 0, "no lie about an image's sync was caught");
        assert!(caught[1] > 0, "no lie about a segment's sync was caught");
    }
}
