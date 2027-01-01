//! The local checkpoint's image produced off the thread that owns the
//! store (task-d51).
//!
//! [`LocalBaseline::pin_local`] pins the snapshot on the owning thread,
//! [`Pinned::write`] produces and writes the image on another, and
//! [`LocalBaseline::finish_local`] publishes it back on the owner. What
//! that split must not change:
//!
//! * the image is the one a publication on the owning thread would have
//!   written at the same represented position, byte for byte, whatever
//!   the owner commits meanwhile;
//! * a crash while the image is written, or after it and before the
//!   pointer, leaves the previous baseline selected and loadable;
//! * an export past its deadline writes nothing, also when the deadline
//!   passes after some of its chunks are written (task-d126);
//! * an image of a domain that was reattached meanwhile is not published.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use coord_checkpoint::local::{LocalLimits, export_local_over};
use coord_checkpoint::store::LocalCheckpointStore;
use coord_checkpoint::{BaselineError, ImagePace, LocalBaseline, Written};
use coord_checkpoint_faultkit as ckit;
use coord_core::effect::{BootId, PersistBatch, StoreUpdate};
use coord_core::outbox::BarrierAllocator;
use coord_journal_api::frontier::CheckpointPointerV1;
use coord_journal_api::stream::ShardId;
use coord_storage::JournaledDomain;
use coord_storage::journaled::{JournalLimits, JournaledStore, Submission, TransitionKind};
use coord_store_api::registry::Collection;
use coord_store_testkit::journal::ModelJournal;
use coord_store_testkit::model::ModelEngine;
use coord_types::ids::*;

const CLUSTER: ClusterId = ClusterId([0x11; 16]);
const REPLICA: ReplicaId = ReplicaId([0x22; 16]);
const DOMAIN: DomainId = DomainId([0xa1; 16]);
const BOOT: BootId = BootId([0x77; 16]);

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn ballot() -> Ballot {
    Ballot {
        epoch: ConfigurationEpoch::new(1).unwrap(),
        number: 1,
        leader: REPLICA,
    }
}

type Domain = JournaledDomain<ModelJournal, ModelEngine>;

fn open(journal: ModelJournal, engine: ModelEngine) -> Domain {
    let mut store = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BOOT,
        JournalLimits::default(),
    )
    .unwrap();
    store
        .attach(DOMAIN, ShardId::new(0).unwrap(), engine)
        .unwrap();
    JournaledDomain::new(store, DOMAIN, ballot()).expect("attached")
}

/// A domain attached at a local image's stamp, its recovery map rebuilt
/// from the image (task-d117, step 2).
fn open_at(
    journal: ModelJournal,
    engine: ModelEngine,
    image: coord_storage::journaled::RecoveryImage,
) -> Domain {
    let mut store = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BOOT,
        JournalLimits::default(),
    )
    .unwrap();
    store
        .attach_with_image(DOMAIN, ShardId::new(0).unwrap(), engine, image)
        .unwrap();
    JournaledDomain::new(store, DOMAIN, ballot()).expect("attached")
}

/// A protocol transition, flushed and materialized.
fn protocol(domain: &mut Domain, barriers: &mut BarrierAllocator, key: &[u8], value: &[u8]) {
    let barrier = barriers.allocate();
    let store = domain.store_mut();
    store
        .submit(Submission {
            domain: DOMAIN,
            ballot: ballot(),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier,
                base: None,
                updates: vec![StoreUpdate {
                    collection: Collection::ProtocolV1.id(),
                    key: key.to_vec(),
                    value: Some(value.to_vec()),
                }],
            },
        })
        .unwrap();
    store.flush().unwrap();
}

/// Every file under `root`, by its path relative to it, with its bytes.
fn files(root: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                stack.push(path);
            } else {
                let name = path.strip_prefix(root).unwrap().display().to_string();
                out.push((name, std::fs::read(&path).unwrap()));
            }
        }
    }
    out.sort();
    out
}

/// The image a publication on the owning thread would write now.
fn image_now(domain: &Domain, images: &LocalCheckpointStore) -> CheckpointPointerV1 {
    image_now_with(domain, images, &LocalLimits::default())
}

/// [`image_now`] under `limits`, exported whole and then written (the
/// write as it was before task-d126 streamed it).
fn image_now_with(
    domain: &Domain,
    images: &LocalCheckpointStore,
    limits: &LocalLimits,
) -> CheckpointPointerV1 {
    let store = domain.store();
    let represented = store.frontiers(DOMAIN).unwrap().materialized();
    let gated = store.reader(DOMAIN).unwrap().recovery_snapshot().unwrap();
    let (gated, history, _segments) = gated.for_image();
    let checkpoint = export_local_over(
        gated.view(),
        &history,
        store.origin(DOMAIN).unwrap(),
        represented,
        limits,
    )
    .expect("exported");
    images.write(&checkpoint).expect("written")
}

/// Limits that cut a few dozen rows into many chunks, and pages that
/// end inside chunks.
fn small_chunks() -> LocalLimits {
    LocalLimits {
        page_rows: 5,
        chunk_target_bytes: 256,
        ..LocalLimits::default()
    }
}

/// The chunk files of the image directories under `root`.
fn chunk_files(root: &Path) -> usize {
    files(root)
        .iter()
        .filter(|(name, _)| name.contains("chunk-"))
        .count()
}

#[test]
fn an_image_written_off_the_thread_is_the_one_written_on_it() {
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    let mut domain = open(ModelJournal::new(), ModelEngine::new());
    for i in 0..64u32 {
        protocol(
            &mut domain,
            &mut barriers,
            format!("row-{i:03}").as_bytes(),
            &i.to_be_bytes(),
        );
    }
    let on_dir = tempfile::tempdir().unwrap();
    let on_thread = LocalCheckpointStore::open(on_dir.path()).unwrap();
    let expected = image_now(&domain, &on_thread);

    let pinned = domain.pin_local().unwrap().expect("something to represent");
    assert_eq!(pinned.represented(), expected.represented);
    // The owner goes on committing while the image is produced: none of
    // it may reach the image.
    for i in 64..96u32 {
        protocol(
            &mut domain,
            &mut barriers,
            format!("row-{i:03}").as_bytes(),
            &i.to_be_bytes(),
        );
    }
    let off_dir = tempfile::tempdir().unwrap();
    let off_thread = LocalCheckpointStore::open(off_dir.path()).unwrap();
    let images = off_thread.clone();
    let written = std::thread::spawn(move || {
        pinned
            .write(&images, &LocalLimits::default(), None)
            .expect("written")
    })
    .join()
    .unwrap();
    assert_eq!(written.pointer, expected, "the same image, named the same");
    assert_eq!(files(off_dir.path()), files(on_dir.path()), "byte for byte");

    let mut published = domain.finish_local(written).expect("published");
    coord_checkpoint::reclaim_local(&off_thread, &mut published).expect("reclaimed");
    assert_eq!(published.represented, expected.represented);
    assert!(published.retired);
    assert_eq!(
        domain.store().frontiers(DOMAIN).unwrap().checkpoint(),
        expected.represented,
        "C is what the pin represented, not what was committed since"
    );
}

/// A paced image takes the time its pace gives it, is the same image, and
/// is still abandoned at its deadline rather than when its next bytes are
/// due.
#[test]
fn a_paced_image_takes_its_time_and_is_the_same_image() {
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    let mut domain = open(ModelJournal::new(), ModelEngine::new());
    for i in 0..64u32 {
        let row = format!("row-{i:03}");
        protocol(&mut domain, &mut barriers, row.as_bytes(), &[7; 512]);
    }
    let on_dir = tempfile::tempdir().unwrap();
    let expected = image_now(&domain, &LocalCheckpointStore::open(on_dir.path()).unwrap());
    let bytes: usize = files(on_dir.path()).iter().map(|(_, b)| b.len()).sum();
    let limits = LocalLimits {
        chunk_target_bytes: 1024,
        ..LocalLimits::default()
    };
    // All of it in about a third of a second, at a rate that stays put.
    let pace = |a_second: usize| ImagePace {
        bytes_a_second: (a_second as u64).try_into().unwrap(),
        doubles_every: Duration::from_secs(1 << 20),
    };
    let dir = tempfile::tempdir().unwrap();
    let images = LocalCheckpointStore::open(dir.path()).unwrap();
    let pinned = domain.pin_local().unwrap().expect("something to represent");
    let started = Instant::now();
    let written = pinned
        .paced(Some(pace(bytes * 3)))
        .write(&images, &limits, None)
        .expect("written");
    assert!(started.elapsed() >= Duration::from_millis(250), "not paced");
    assert_eq!(written.pointer.represented, expected.represented);
    assert_eq!(
        images.load(&written.pointer).unwrap().manifest.collections,
        LocalCheckpointStore::open(on_dir.path())
            .unwrap()
            .load(&expected)
            .unwrap()
            .manifest
            .collections,
        "the same rows"
    );

    // At a byte a second it would take an hour or more.
    let pinned = domain.pin_local().unwrap().expect("still unselected");
    let started = Instant::now();
    let outcome = pinned.paced(Some(pace(1))).write(
        &images,
        &limits,
        Some(started + Duration::from_millis(100)),
    );
    assert!(
        matches!(outcome, Err(BaselineError::Abandoned)),
        "{outcome:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(10));
}

/// A crash after the image was written and before its pointer: the
/// previous baseline is still the selected one and still loads, and the
/// next publication reclaims the image nothing selected.
#[test]
fn a_crash_before_the_pointer_leaves_the_previous_baseline() {
    let dir = tempfile::tempdir().unwrap();
    let images = LocalCheckpointStore::open(dir.path()).unwrap();
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    let mut domain = open(ModelJournal::new(), ModelEngine::new());
    protocol(&mut domain, &mut barriers, b"promise", b"ballot-7");
    let first = domain
        .publish_local(&images, &LocalLimits::default())
        .unwrap()
        .expect("published");

    protocol(&mut domain, &mut barriers, b"vote-c1", b"accepted");
    let pinned = domain.pin_local().unwrap().expect("something new");
    let writer = images.clone();
    let orphan = std::thread::spawn(move || {
        pinned
            .write(&writer, &LocalLimits::default(), None)
            .expect("written")
    })
    .join()
    .unwrap();
    // A pending directory of a second write the crash cut short.
    std::fs::create_dir(dir.path().join(".pending-cut-short")).unwrap();

    // The crash: nothing of the owner's survives but the journal.
    let (journal, _) = domain.into_store().into_parts();
    let probe = JournaledStore::<ModelJournal, ModelEngine>::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BOOT,
        JournalLimits::default(),
    )
    .unwrap();
    assert_eq!(
        probe.recovery_baseline(DOMAIN).expect("read"),
        Some(first.pointer),
        "the pointer that was durable still selects"
    );
    images.load(&first.pointer).expect("and its image loads");
    assert!(
        images
            .images()
            .unwrap()
            .contains(&orphan.pointer.checkpoint_id),
        "the unselected image is on disk, and recovery ignores it"
    );

    // The next publication reclaims what nothing selected.
    let (journal, _) = probe.into_parts();
    let checkpoint = images.load(&first.pointer).unwrap();
    let mut fresh = ModelEngine::new();
    coord_checkpoint::local::install_local(
        &mut fresh,
        &checkpoint,
        &first.pointer.origin,
        &coord_checkpoint::local::InstallLocalLimits::default(),
    )
    .expect("installed");
    let mut domain = open_at(
        journal,
        fresh,
        checkpoint.recovery_image(None).expect("pinned at C"),
    );
    protocol(&mut domain, &mut barriers, b"vote-c2", b"accepted");
    let next = domain
        .publish_local(&images, &LocalLimits::default())
        .unwrap()
        .expect("published");
    assert_eq!(
        images.images().unwrap(),
        vec![next.pointer.checkpoint_id],
        "only the selected image is left"
    );
    assert!(!dir.path().join(".pending-cut-short").exists());
}

#[test]
fn an_export_past_its_deadline_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let images = LocalCheckpointStore::open(dir.path()).unwrap();
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    let mut domain = open(ModelJournal::new(), ModelEngine::new());
    protocol(&mut domain, &mut barriers, b"promise", b"ballot-7");
    let checkpoint = domain.store().frontiers(DOMAIN).unwrap().checkpoint();

    let pinned = domain.pin_local().unwrap().expect("something to represent");
    let past = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
    let outcome = pinned.write(&images, &LocalLimits::default(), Some(past));
    assert!(
        matches!(outcome, Err(BaselineError::Abandoned)),
        "{outcome:?}"
    );
    assert!(images.images().unwrap().is_empty(), "nothing was written");
    assert_eq!(
        domain.store().frontiers(DOMAIN).unwrap().checkpoint(),
        checkpoint,
        "and nothing was published"
    );
    // The snapshot was released with it: the next one is taken and
    // published as usual.
    domain
        .publish_local(&images, &LocalLimits::default())
        .unwrap()
        .expect("published");
}

#[test]
fn an_image_of_another_origin_is_not_published() {
    let dir = tempfile::tempdir().unwrap();
    let images = LocalCheckpointStore::open(dir.path()).unwrap();
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    let mut domain = open(ModelJournal::new(), ModelEngine::new());
    protocol(&mut domain, &mut barriers, b"promise", b"ballot-7");
    let checkpoint = domain.store().frontiers(DOMAIN).unwrap().checkpoint();
    let pinned = domain.pin_local().unwrap().expect("something to represent");
    let mut written: Written = pinned
        .write(&images, &LocalLimits::default(), None)
        .unwrap();
    // What an image produced before a reattachment names: the storage
    // of an incarnation this node no longer serves.
    written.pointer.origin.incarnation = ReplicaIncarnation::new(2).unwrap();
    let outcome = domain.finish_local(written);
    assert!(
        matches!(outcome, Err(BaselineError::Superseded)),
        "{outcome:?}"
    );
    assert_eq!(
        domain.store().frontiers(DOMAIN).unwrap().checkpoint(),
        checkpoint
    );
}

/// The image written chunk by chunk as each is sealed (task-d126) is the
/// one written from the whole export, byte for byte and named the same,
/// when the export is many chunks.
#[test]
fn a_streamed_image_of_many_chunks_is_the_buffered_one() {
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    let mut domain = open(ModelJournal::new(), ModelEngine::new());
    for i in 0..64u32 {
        protocol(
            &mut domain,
            &mut barriers,
            format!("row-{i:03}").as_bytes(),
            &i.to_be_bytes(),
        );
    }
    let limits = small_chunks();
    let buffered_dir = tempfile::tempdir().unwrap();
    let buffered = LocalCheckpointStore::open(buffered_dir.path()).unwrap();
    let expected = image_now_with(&domain, &buffered, &limits);

    let streamed_dir = tempfile::tempdir().unwrap();
    let streamed = LocalCheckpointStore::open(streamed_dir.path()).unwrap();
    let pinned = domain.pin_local().unwrap().expect("something to represent");
    let written = pinned.write(&streamed, &limits, None).expect("written");
    assert_eq!(written.pointer, expected, "the same image, named the same");
    let chunks = chunk_files(streamed_dir.path());
    assert!(chunks >= 4, "the export is many chunks ({chunks})");
    assert_eq!(
        files(streamed_dir.path()),
        files(buffered_dir.path()),
        "byte for byte"
    );
    streamed.load(&written.pointer).expect("and it loads");
}

/// A deadline that passes while the chunks are being written (the
/// device stalls on the second chunk) abandons the export there: no
/// later chunk is written, nothing of it is left, the previous pointer
/// still selects its image, and the next publication succeeds.
#[test]
fn a_deadline_passing_mid_write_abandons_the_export() {
    const STALL: Duration = Duration::from_millis(1500);
    const DEADLINE: Duration = Duration::from_millis(1000);
    let root = Path::new("/images");
    let (fs, kit) = ckit::FaultFs::new(ckit::FaultPlan::default());
    let images = LocalCheckpointStore::open_on(root, fs as Arc<_>).expect("store");
    let limits = small_chunks();
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    let mut domain = open(ModelJournal::new(), ModelEngine::new());
    protocol(&mut domain, &mut barriers, b"promise", b"ballot-7");
    let first = domain
        .publish_local(&images, &limits)
        .unwrap()
        .expect("published");
    for i in 0..64u32 {
        protocol(
            &mut domain,
            &mut barriers,
            format!("row-{i:03}").as_bytes(),
            &i.to_be_bytes(),
        );
    }

    // The write's operations: the pending directory's creation, then
    // three for each chunk (its creation, write and sync). The second
    // chunk's creation waits past the deadline.
    let second_chunk = kit.ops() + 1 + 3 + 1;
    kit.set_plan(ckit::FaultPlan {
        stall_before: Some((second_chunk, STALL)),
        ..ckit::FaultPlan::default()
    });
    let pinned = domain.pin_local().unwrap().expect("something new");
    let pending = format!("/images/.pending-at-{:020}-", pinned.represented().get());
    let outcome = pinned.write(&images, &limits, Some(Instant::now() + DEADLINE));
    assert!(
        matches!(outcome, Err(BaselineError::Abandoned)),
        "{outcome:?}"
    );
    let log = kit.log();
    let created: Vec<&str> = log
        .iter()
        .filter_map(|op| match op {
            ckit::Op::Create { path } if path.starts_with(&pending) => Some(path.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        created.len(),
        2,
        "two chunks were written, no more: {created:?}"
    );
    assert!(
        matches!(&log[second_chunk as usize - 1], ckit::Op::Create { path } if path.ends_with("chunk-00001.bin")),
        "the stall fell on the second chunk: {:?}",
        log[second_chunk as usize - 1]
    );
    assert_eq!(
        images.images().unwrap(),
        vec![first.pointer.checkpoint_id],
        "nothing of the export is left"
    );
    assert!(
        matches!(log.last(), Some(ckit::Op::Remove { path }) if path.starts_with(&pending)),
        "the pending directory was removed after its last chunk: {:?}",
        log.last()
    );
    assert_eq!(
        domain.store().frontiers(DOMAIN).unwrap().checkpoint(),
        first.represented,
        "the previous baseline is still C"
    );
    images.load(&first.pointer).expect("and its image loads");

    // The snapshot was released with it: the next publication succeeds.
    let next = domain
        .publish_local(&images, &limits)
        .unwrap()
        .expect("published");
    images.load(&next.pointer).expect("the next image loads");
    assert!(next.represented > first.represented);
}

/// The snapshot is released once the last chunk is written, before the
/// manifest, the syncs and the rename (#378 review): while the device
/// holds the manifest's creation, the engine holds no view for the
/// export.
#[test]
fn the_snapshot_is_released_before_the_image_is_sealed() {
    let root = Path::new("/images");
    let (fs, kit) = ckit::FaultFs::new(ckit::FaultPlan::default());
    let images = LocalCheckpointStore::open_on(root, fs as Arc<_>).expect("store");
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    let mut domain = open(ModelJournal::new(), ModelEngine::new());
    protocol(&mut domain, &mut barriers, b"promise", b"ballot-7");
    let views = |domain: &Domain| domain.store().projection(DOMAIN).unwrap().views_open();
    let before = views(&domain);

    let pinned = domain.pin_local().unwrap().expect("something to represent");
    assert_eq!(views(&domain), before + 1, "the pin holds a view");
    // The pending directory, the one chunk's creation, write and sync,
    // then the manifest's creation, which is held until the check below.
    let manifest = kit.ops() + 1 + 3 + 1;
    kit.set_plan(ckit::FaultPlan {
        park_before: Some(manifest),
        ..ckit::FaultPlan::default()
    });
    let writer = images.clone();
    let write = std::thread::spawn(move || pinned.write(&writer, &LocalLimits::default(), None));
    let held = kit.wait_parked(Duration::from_secs(10));
    let released = views(&domain);
    kit.release(manifest);
    let written = write.join().unwrap().expect("written");
    assert_eq!(held, Some(manifest), "the write reached the manifest");
    assert_eq!(
        released, before,
        "the view is released while the manifest is still to be written"
    );
    assert!(
        matches!(&kit.log()[manifest as usize - 1], ckit::Op::Create { path } if path.ends_with("manifest.bin")),
        "the hold fell on the manifest: {:?}",
        kit.log()[manifest as usize - 1]
    );
    images.load(&written.pointer).expect("the image loads");
    domain.finish_local(written).expect("published");
}
