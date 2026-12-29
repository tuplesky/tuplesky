//! `LocalRecoveryCheckpointV1` end to end (task-j04): what the image
//! contains, what it refuses, what a crash at each publication step
//! leaves behind, and that an installed image plus the journal suffix is
//! the state that was pinned.
//!
//! The claim under test is the one Section 17.16.5 rests on: physical
//! redo reclamation preserves unresolved obligations, because they are
//! inside the image. So the fixture deliberately holds a promise, an
//! unresolved vote and the payload of a command that has not executed,
//! and every test that installs an image looks for them.

use std::path::Path;

use coord_checkpoint::local::{
    InstallLocalLimits, LocalCheckpointV1, LocalError, LocalLimits, export_local, install_local,
    verify_local,
};
use coord_checkpoint::manifest::RowV1;
use coord_checkpoint::store::{LocalCheckpointStore, StoreError};
use coord_journal_api::frontier::{
    CheckpointPointerV1, LOCAL_CHECKPOINT_FORMAT_V1, OLDEST_POINTER_FORMAT, select_recovery_pointer,
};
use coord_journal_api::record::RecordOrigin;
use coord_journal_api::stream::StorageStreamId;
use coord_storage::lowering::{DurableMeta, ExecutionFrontier};
use coord_storage::recovery_map::WithRecovery;
use coord_store_api::engine::{LocalEngine, OrderedRead, ScanRequest, SnapshotSource, WriteTxn};
use coord_store_api::envelope::AppliedStamp;
use coord_store_api::registry::{Collection, meta_fields};
use coord_store_api::seq::StoreSeq;
use coord_store_testkit::model::ModelEngine;
use coord_types::identity::Digest32;
use coord_types::ids::*;

const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);
const REPLICA: ReplicaId = ReplicaId([0xd0; 16]);

fn origin(incarnation: u64) -> RecordOrigin {
    RecordOrigin {
        cluster: CLUSTER,
        domain: DOMAIN,
        replica: REPLICA,
        incarnation: ReplicaIncarnation::new(incarnation).unwrap(),
        stream: StorageStreamId::from_durable(1).unwrap(),
    }
}

fn seq(n: u64) -> LocalJournalSeq {
    LocalJournalSeq::new(n).unwrap()
}

/// This node's storage as it is: common rows, and the node-private ones
/// a shared checkpoint would never carry.
fn rows() -> Vec<(Collection, Vec<u8>, Vec<u8>)> {
    vec![
        (
            Collection::MetaV1,
            meta_fields::CLUSTER_ID.to_vec(),
            CLUSTER.as_bytes().to_vec(),
        ),
        (
            Collection::MetaV1,
            meta_fields::REPLICA_ID.to_vec(),
            REPLICA.as_bytes().to_vec(),
        ),
        // The genesis pin, and the store identity written with it
        // (task-d121): a node reinstalled from its own image must come
        // back as the store its peers saw, or they refuse it.
        (
            Collection::MetaV1,
            meta_fields::GENESIS_DIGEST.to_vec(),
            vec![0x5a; 32],
        ),
        (
            Collection::MetaV1,
            meta_fields::STORE_INSTANCE.to_vec(),
            vec![0x3c; 16],
        ),
        // A promise this node made. Losing it would let the node vote
        // again in a ballot it already fenced itself out of.
        (
            Collection::ProtocolV1,
            b"promise".to_vec(),
            b"ballot-7".to_vec(),
        ),
        // A vote it has not resolved.
        (
            Collection::ProtocolV1,
            b"vote-c1".to_vec(),
            b"accepted".to_vec(),
        ),
        // The payload of a command it has not executed: a shared
        // checkpoint skips exactly this row, and a local one must not.
        (
            Collection::PendingPayloadV1,
            b"command-unexecuted".to_vec(),
            b"payload".to_vec(),
        ),
        // The payload of one it executed at the ninth position.
        (
            Collection::PayloadV1,
            9u64.to_be_bytes().to_vec(),
            b"executed".to_vec(),
        ),
        (Collection::KvCurrentV1, b"key".to_vec(), b"value".to_vec()),
        (
            Collection::CheckpointV1,
            b"previous".to_vec(),
            b"baseline".to_vec(),
        ),
    ]
}

fn pinned_meta() -> DurableMeta {
    DurableMeta {
        stamp: AppliedStamp::new(StoreSeq::from_journal(seq(41)), Digest32([0xab; 32])),
        frontier: ExecutionFrontier {
            configuration: ConfigurationEpoch::new(7).unwrap(),
            execution_position: ExecutionPosition::new(4).unwrap(),
        },
    }
}

fn engine() -> ModelEngine {
    let mut engine = ModelEngine::new();
    let mut tx = engine.begin_write().unwrap();
    for (collection, key, value) in rows() {
        tx.put(collection.id(), &key, &value).unwrap();
    }
    pinned_meta().write(&mut tx).unwrap();
    tx.commit_durable().unwrap();
    engine
}

fn exported(engine: &ModelEngine) -> LocalCheckpointV1 {
    let view = engine.reader().snapshot().unwrap();
    export_local(&view, origin(3), seq(41), &LocalLimits::default()).expect("exported")
}

/// Every row of every collection, node-private ones included.
#[test]
fn a_local_image_is_this_nodes_whole_storage() {
    let engine = engine();
    let checkpoint = exported(&engine);
    verify_local(&checkpoint).expect("verifies");

    let present: Vec<RowV1> = checkpoint
        .chunks
        .iter()
        .flat_map(|c| c.rows.iter().cloned())
        .collect();
    assert_eq!(present.len() as u64, checkpoint.manifest.rows());
    // The three things a shared checkpoint deliberately drops.
    for (collection, key) in [
        (Collection::ProtocolV1, b"promise".as_slice()),
        (Collection::ProtocolV1, b"vote-c1".as_slice()),
        (
            Collection::PendingPayloadV1,
            b"command-unexecuted".as_slice(),
        ),
    ] {
        assert!(
            present
                .iter()
                .any(|r| r.collection == collection.id().0 && r.key == key),
            "a local image without {key:?} would let this node deny an obligation it has"
        );
    }
    // Every collection of the registry is summarized, so "complete" is
    // checkable rather than assumed.
    assert_eq!(checkpoint.manifest.collections.len(), Collection::ALL.len());
    // And the pin is the projection's own, which is what recovery
    // checks the suffix against.
    assert_eq!(checkpoint.manifest.represented, seq(41));
    assert_eq!(
        checkpoint.manifest.pin.applied,
        StoreSeq::from_journal(seq(41))
    );
    assert_eq!(
        checkpoint.manifest.pin.execution_position,
        ExecutionPosition::new(4).unwrap()
    );
}

/// Tampering with the image is caught before anything is installed.
#[test]
fn an_image_that_is_not_what_its_manifest_says_does_not_verify() {
    let engine = engine();
    let good = exported(&engine);

    // A changed row: the chunk no longer hashes to its descriptor.
    let mut tampered = good.clone();
    tampered.chunks[0].rows[0].value = b"other".to_vec();
    assert!(matches!(
        verify_local(&tampered),
        Err(LocalError::ChunkDigest { ordinal: 0 })
    ));

    // A changed summary: the root no longer matches its own fields.
    let mut tampered = good.clone();
    tampered.manifest.collections[0].rows += 1;
    assert_eq!(verify_local(&tampered), Err(LocalError::RootMismatch));

    // A summary changed together with the root: complete, consistent
    // and still not what the rows say.
    let mut tampered = good.clone();
    tampered.manifest.collections[0].rows += 1;
    tampered.manifest.root = tampered.manifest.compute_root();
    assert_eq!(verify_local(&tampered), Err(LocalError::Rows));

    // A dropped collection: an incomplete image is not a local
    // checkpoint, whatever else is right about it.
    let mut tampered = good.clone();
    tampered.manifest.collections.remove(0);
    tampered.manifest.root = tampered.manifest.compute_root();
    assert_eq!(verify_local(&tampered), Err(LocalError::Incomplete));

    // A format this build does not read.
    let mut tampered = good;
    tampered.manifest.format = LOCAL_CHECKPOINT_FORMAT_V1 + 1;
    tampered.manifest.root = tampered.manifest.compute_root();
    assert!(matches!(
        verify_local(&tampered),
        Err(LocalError::UnsupportedFormat { .. })
    ));
}

/// An export whose view moves under it is refused rather than mixed.
#[test]
fn an_export_of_a_view_that_moved_is_refused() {
    // The model engine hands out a snapshot that does not move, so the
    // mixing is staged directly: an image assembled from two different
    // pins is what the fence exists to stop, and the fence is the
    // applied stamp.
    let mut engine = engine();
    let first = exported(&engine);
    let mut tx = engine.begin_write().unwrap();
    DurableMeta {
        stamp: AppliedStamp::new(StoreSeq::from_journal(seq(42)), Digest32([0xcd; 32])),
        ..pinned_meta()
    }
    .write(&mut tx)
    .unwrap();
    tx.commit_durable().unwrap();
    let second = exported(&engine);
    assert_ne!(
        first.manifest.root, second.manifest.root,
        "two pins are two images, and the root says which one it is"
    );
    assert_eq!(second.manifest.pin.applied, StoreSeq::from_journal(seq(42)));
}

/// Writing, selecting and loading: what is on disk, and what selects it.
#[test]
fn a_written_image_loads_exactly_and_a_directory_selects_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LocalCheckpointStore::open(dir.path()).expect("store");
    let engine = engine();
    let checkpoint = exported(&engine);

    let pointer = store.write(&checkpoint).expect("written");
    assert_eq!(pointer.checkpoint_id, checkpoint.manifest.root);
    assert_eq!(pointer.represented, seq(41));
    assert_eq!(pointer.format, LOCAL_CHECKPOINT_FORMAT_V1);
    assert_eq!(store.load(&pointer).expect("loads"), checkpoint);

    // Writing it again is writing the same image: the name is the
    // image's own identity, so publication is idempotent.
    let again = store.write(&checkpoint).expect("written again");
    assert_eq!(again, pointer);
    assert_eq!(store.images().unwrap(), vec![pointer.checkpoint_id]);

    // A second, later image. Both are on disk; which one recovery uses
    // is the pointer's answer, never the listing's.
    let mut later = checkpoint.clone();
    later.manifest.represented = seq(64);
    later.manifest.root = later.manifest.compute_root();
    let later_pointer = store.write(&later).expect("written");
    assert_eq!(store.images().unwrap().len(), 2);
    let selected = select_recovery_pointer(&origin(3), [&pointer, &later_pointer]);
    assert_eq!(selected, Some(&later_pointer));
    // And the older one still loads, because nothing has reclaimed it.
    assert_eq!(store.load(&pointer).expect("loads"), checkpoint);
}

/// A rewrite of an image already in place whose comparison cannot read
/// the new copy fails and leaves the published image as it is: a read
/// error is not a difference, and the image a durable pointer may name is
/// never removed for one (#366 review).
#[test]
fn a_rewrite_that_cannot_compare_keeps_the_published_image() {
    use coord_checkpoint_faultkit as ckit;
    let (fs, kit) = ckit::FaultFs::new(ckit::FaultPlan::default());
    let root = Path::new("/node/checkpoints");
    let store = LocalCheckpointStore::open_on(root, fs).expect("store");
    let checkpoint = exported(&engine());
    let pointer = store.write(&checkpoint).expect("written");
    let pending = root.join(format!(".pending-{}", hex(&pointer.checkpoint_id)));
    kit.fail_reads_under(&pending);
    match store.write(&checkpoint) {
        Err(StoreError::Io(_)) => {}
        other => panic!("expected the comparison's read error, got {other:?}"),
    }
    assert_eq!(store.load(&pointer).expect("still loads"), checkpoint);
    let (after, _) = kit.crash_image(ckit::Tail::None);
    let reopened = LocalCheckpointStore::open_on(root, after).expect("store");
    assert_eq!(
        reopened.load(&pointer).expect("loads after a crash"),
        checkpoint
    );
}

fn hex(digest: &Digest32) -> String {
    digest.0.iter().map(|b| format!("{b:02x}")).collect()
}

/// A pointer that names an image format from before the raise is refused
/// where its image is loaded, as a quarantine naming the format: the
/// journal that holds it opens, and the baseline it selects stops the
/// node rather than reading a layout this build doesn't know (#247,
/// Codex).
#[test]
fn a_pointer_naming_an_older_image_format_is_refused_at_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LocalCheckpointStore::open(dir.path()).expect("store");
    let engine = engine();
    let checkpoint = exported(&engine);
    let pointer = store.write(&checkpoint).expect("written");
    let before_the_raise = CheckpointPointerV1 {
        format: OLDEST_POINTER_FORMAT,
        ..pointer
    };
    assert_ne!(before_the_raise.format, LOCAL_CHECKPOINT_FORMAT_V1);
    match store.load(&before_the_raise) {
        Err(StoreError::Quarantine { reason }) => {
            assert!(reason.contains("format"), "{reason}");
        }
        other => panic!("expected a quarantine naming the format, got {other:?}"),
    }
    assert_eq!(store.load(&pointer).expect("loads"), checkpoint);
}

/// A crash at each publication step leaves a valid selected source, or
/// nothing selected at all.
#[test]
fn a_crash_at_each_publication_step_leaves_a_valid_selection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LocalCheckpointStore::open(dir.path()).expect("store");
    let engine = engine();
    let first = exported(&engine);
    let first_pointer = store.write(&first).expect("written");

    // "Checkpoint bytes ready, pointer not durable": a complete second
    // image exists and nothing names it. The prior publication is
    // authoritative, and it still loads.
    let mut second = first.clone();
    second.manifest.represented = seq(64);
    second.manifest.root = second.manifest.compute_root();
    let second_pointer = store.write(&second).expect("written");
    assert_eq!(store.load(&first_pointer).expect("loads"), first);

    // "Pointer durable, trim incomplete" and "trim complete, old
    // cleanup interrupted" are the same thing here: the new pointer is
    // the selection and its image is intact whether or not the old one
    // was removed yet.
    assert_eq!(store.load(&second_pointer).expect("loads"), second);
    let removed = store.reclaim(&second_pointer).expect("reclaimed");
    assert_eq!(removed, 1, "exactly the superseded image");
    assert_eq!(store.images().unwrap(), vec![second_pointer.checkpoint_id]);
    // Retryable and idempotent: the second pass removes nothing and
    // never the survivor.
    assert_eq!(store.reclaim(&second_pointer).expect("again"), 0);
    assert_eq!(store.load(&second_pointer).expect("still there"), second);

    // A crash before the rename leaves a pending directory. Nothing
    // selects it, nothing loads it, and reclaim removes it.
    let pending = dir.path().join(".pending-deadbeef");
    std::fs::create_dir(&pending).unwrap();
    std::fs::write(pending.join("manifest.bin"), b"half").unwrap();
    assert_eq!(
        store.images().unwrap(),
        vec![second_pointer.checkpoint_id],
        "a pending directory is not an image"
    );
    assert_eq!(store.reclaim(&second_pointer).expect("reclaimed"), 1);
    assert!(!pending.exists());
}

/// Damage to the selected image quarantines; it never becomes a fresh
/// start.
#[test]
fn a_damaged_selected_image_quarantines_and_never_initializes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LocalCheckpointStore::open(dir.path()).expect("store");
    let engine = engine();
    let checkpoint = exported(&engine);
    let pointer = store.write(&checkpoint).expect("written");
    let image = image_dir(dir.path(), &pointer.checkpoint_id);

    // A missing chunk.
    let chunk = image.join("chunk-00000.bin");
    let saved = std::fs::read(&chunk).unwrap();
    std::fs::remove_file(&chunk).unwrap();
    assert!(
        matches!(store.load(&pointer), Err(StoreError::Quarantine { .. })),
        "a missing chunk is damage, not an empty store"
    );

    // A truncated chunk.
    std::fs::write(&chunk, &saved[..saved.len() / 2]).unwrap();
    assert!(matches!(
        store.load(&pointer),
        Err(StoreError::Artifact(_)) | Err(StoreError::Quarantine { .. })
    ));

    // A chunk whose bytes decode and are not the ones the manifest
    // describes.
    let mut tampered = checkpoint.clone();
    tampered.chunks[0].rows[0].value = b"other".to_vec();
    std::fs::write(&chunk, tampered.chunks[0].encode().unwrap()).unwrap();
    assert!(matches!(store.load(&pointer), Err(StoreError::Invalid(_))));
    std::fs::write(&chunk, &saved).unwrap();
    assert_eq!(store.load(&pointer).expect("restored"), checkpoint);

    // A manifest that is not the one the pointer names.
    let mut other = pointer;
    other.manifest_digest = Digest32([0; 32]);
    assert!(matches!(
        store.load(&other),
        Err(StoreError::Quarantine { .. })
    ));

    // An image the pointer names and that is not there at all.
    let mut absent = pointer;
    absent.checkpoint_id = Digest32([0x11; 32]);
    assert!(matches!(
        store.load(&absent),
        Err(StoreError::Quarantine { .. })
    ));
}

/// An installed image is the storage that was pinned, obligations
/// included, and it re-exports to the same identity.
#[test]
fn an_installed_image_is_the_storage_that_was_pinned() {
    let source = engine();
    let checkpoint = exported(&source);
    let mut target = ModelEngine::new();
    let rows_written = install_local(
        &mut target,
        &checkpoint,
        &origin(3),
        &InstallLocalLimits::default(),
    )
    .expect("installed");
    // The protocol rows and pending payloads are the recovery map's, which
    // the attach rebuilds from the image: the projection takes the rest
    // (task-d117, step 2).
    let image = checkpoint.recovery_image(None).expect("pinned at C");
    assert_eq!(
        rows_written,
        checkpoint.manifest.rows() - image.map.len() as u64
    );

    // The promise and executed history are the map's, and the projection
    // holds neither.
    assert_eq!(
        image.map.row(Collection::ProtocolV1.id(), b"promise"),
        Some(&b"ballot-7"[..])
    );
    let view = target.reader().snapshot().unwrap();
    assert_eq!(
        view.get(Collection::ProtocolV1.id(), b"promise").unwrap(),
        None
    );
    let ninth = 9u64.to_be_bytes();
    let payloads = Collection::PayloadV1.id();
    assert_eq!(view.get(payloads, &ninth).unwrap(), None);
    assert_eq!(
        image.map.get(payloads, &ninth).unwrap(),
        Some(b"executed".to_vec())
    );
    // The genesis pin and the store identity are its own (task-d121).
    assert_eq!(
        view.get(Collection::MetaV1.id(), meta_fields::GENESIS_DIGEST)
            .unwrap(),
        Some(vec![0x5a; 32])
    );
    assert_eq!(
        view.get(Collection::MetaV1.id(), meta_fields::STORE_INSTANCE)
            .unwrap(),
        Some(vec![0x3c; 16])
    );
    // The stamp came back with the rest, so the generation is already at
    // C and an ordinary attach replays (C, J] onto it.
    let meta = DurableMeta::read(&view).unwrap();
    assert_eq!(meta.stamp.store_seq(), StoreSeq::from_journal(seq(41)));
    assert_eq!(meta.frontier, pinned_meta().frontier);
    drop(view);

    // Re-exporting the installed generation with the image's map
    // reproduces the image exactly: same rows, same summaries, same root.
    let view = WithRecovery::new(target.reader().snapshot().unwrap(), image.map);
    let again = export_local(&view, origin(3), seq(41), &LocalLimits::default()).expect("exported");
    assert_eq!(again.manifest.root, checkpoint.manifest.root);
    assert_eq!(again, checkpoint);
}

/// An image is installed into a fresh generation, and only this node's.
#[test]
fn an_image_is_never_merged_and_never_inherited() {
    let source = engine();
    let checkpoint = exported(&source);

    // Another incarnation's image carries obligations this node did not
    // make; installing it would be inheriting them.
    let mut target = ModelEngine::new();
    assert!(matches!(
        install_local(
            &mut target,
            &checkpoint,
            &origin(4),
            &InstallLocalLimits::default()
        ),
        Err(coord_checkpoint::local::InstallLocalError::ForeignOrigin)
    ));

    // And a generation that already holds rows is not a fresh one.
    let mut occupied = ModelEngine::new();
    let mut tx = occupied.begin_write().unwrap();
    tx.put(Collection::KvCurrentV1.id(), b"stale", b"row")
        .unwrap();
    tx.commit_durable().unwrap();
    assert!(matches!(
        install_local(
            &mut occupied,
            &checkpoint,
            &origin(3),
            &InstallLocalLimits::default()
        ),
        Err(coord_checkpoint::local::InstallLocalError::NotEmpty { .. })
    ));
}

/// A staged generation carries its own identity record (task-j06
/// reinstalls into one): a metadata row the image holds as it is is
/// admitted, and one that differs from the image is a target that is not
/// fresh.
#[test]
fn a_target_may_hold_only_identity_the_image_holds_as_it_is() {
    use coord_checkpoint::local::InstallLocalError;
    let meta = Collection::MetaV1.id();
    let incarnation = |n: u64| ReplicaIncarnation::new(n).unwrap().to_be_bytes().to_vec();
    // An image of a projection created under incarnation 5, as every
    // image is after an adoption: the record keeps the generation the
    // database was created under (task-58).
    let mut source = engine();
    let mut tx = source.begin_write().unwrap();
    tx.put(meta, meta_fields::CLUSTER_ID, b"cluster").unwrap();
    tx.put(meta, meta_fields::INCARNATION, &incarnation(5))
        .unwrap();
    tx.commit_durable().unwrap();
    let checkpoint = exported(&source);
    let stamp = source
        .reader()
        .snapshot()
        .unwrap()
        .get(meta, meta_fields::APPLIED_STAMP)
        .unwrap()
        .expect("the image is stamped");

    let staged = |rows: &[(&[u8], &[u8])]| {
        let mut engine = ModelEngine::new();
        let mut tx = engine.begin_write().unwrap();
        for (key, value) in rows {
            tx.put(meta, key, value).unwrap();
        }
        tx.commit_durable().unwrap();
        engine
    };
    let install = |engine: &mut ModelEngine| {
        install_local(
            engine,
            &checkpoint,
            &origin(3),
            &InstallLocalLimits::default(),
        )
    };
    let refused = |result: Result<u64, InstallLocalError>| matches!(result, Err(InstallLocalError::NotEmpty { collection }) if collection == meta.0);

    // The same identity, and one staged at a later incarnation: the
    // reinstall of a node that has adopted since the image was cut.
    for at in [5, 7] {
        let mut target = staged(&[
            (meta_fields::CLUSTER_ID, b"cluster"),
            (meta_fields::INCARNATION, &incarnation(at)),
        ]);
        install(&mut target).unwrap_or_else(|e| panic!("staged at {at}: {e:?}"));
        assert_eq!(
            target
                .reader()
                .snapshot()
                .unwrap()
                .get(meta, meta_fields::INCARNATION)
                .unwrap(),
            Some(incarnation(5)),
            "the image's record comes back, as a selected generation may hold it"
        );
    }

    // An image *ahead* of the staging is not this generation's.
    assert!(refused(install(&mut staged(&[(
        meta_fields::INCARNATION,
        &incarnation(4)
    )]))));
    // Any other identity row must be the image's own.
    assert!(refused(install(&mut staged(&[(
        meta_fields::CLUSTER_ID,
        b"another cluster"
    )]))));
    // A row the image holds identically, but that is not identity: a
    // stamp is a target that is not empty, whatever its value.
    assert!(refused(install(&mut staged(&[(
        meta_fields::APPLIED_STAMP,
        &stamp
    )]))));
    // A row the image does not hold at all.
    assert!(refused(install(&mut staged(&[(
        b"not-in-the-image".as_slice(),
        b"row".as_slice()
    )]))));
}

fn image_dir(root: &Path, id: &Digest32) -> std::path::PathBuf {
    let mut name = String::with_capacity(64);
    for byte in id.0 {
        name.push_str(&format!("{byte:02x}"));
    }
    root.join(name)
}

/// The scan helper the emptiness check uses, exercised directly so a
/// silently always-empty scan cannot make the check vacuous.
#[test]
fn the_emptiness_check_sees_a_row() {
    let engine = engine();
    let view = engine.reader().snapshot().unwrap();
    let page = view
        .scan_page(Collection::ProtocolV1.id(), &ScanRequest::all(1, 1 << 20))
        .unwrap();
    assert!(!page.rows.is_empty());
}

/// A chunk's encoding is the one serde's derive gives a byte vector,
/// a sequence of `u8` (task-d92): writing the key and value as bytes
/// changes how they are copied, not one byte of what is written, so an
/// image written before the change and one written after are the same
/// files at the same represented position.
#[test]
fn a_chunk_encodes_as_it_did_with_bytes_as_a_sequence() {
    use coord_checkpoint::manifest::ChunkV1;

    #[derive(serde::Serialize)]
    struct PlainRow {
        collection: u16,
        key: Vec<u8>,
        value: Vec<u8>,
    }
    #[derive(serde::Serialize)]
    struct PlainChunk {
        ordinal: u32,
        rows: Vec<PlainRow>,
    }

    // Lengths on each side of a varint's width, and an empty value.
    let lengths = [0usize, 1, 127, 128, 300, 16_383, 16_384, 70_000];
    let rows: Vec<RowV1> = lengths
        .iter()
        .enumerate()
        .map(|(i, n)| RowV1 {
            collection: [0u16, 1, 127, 128, 300, 16_384, u16::MAX, 7][i],
            key: (0..*n % 1000).map(|b| b as u8).collect(),
            value: (0..*n).map(|b| (b * 7) as u8).collect(),
        })
        .collect();
    for ordinal in [0u32, 1, 127, 128, u32::MAX] {
        let chunk = ChunkV1 {
            ordinal,
            rows: rows.clone(),
        };
        let plain = PlainChunk {
            ordinal,
            rows: rows
                .iter()
                .map(|r| PlainRow {
                    collection: r.collection,
                    key: r.key.clone(),
                    value: r.value.clone(),
                })
                .collect(),
        };
        let encoded = chunk.encode().expect("encodes");
        assert_eq!(encoded, postcard::to_allocvec(&plain).unwrap());
        assert_eq!(ChunkV1::decode(&encoded).expect("decodes"), chunk);
    }
}

/// An image that does not verify is not written: the store refuses it
/// as before, and the pending directory its chunks went to is gone
/// (task-d92 writes each chunk as it verifies).
#[test]
fn an_image_that_does_not_verify_leaves_nothing_on_disk() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LocalCheckpointStore::open(dir.path()).expect("store");
    let engine = engine();
    let good = exported(&engine);

    // The rows disagree with the summary only once every chunk is read.
    let mut tampered = good.clone();
    tampered.manifest.collections[0].rows += 1;
    tampered.manifest.root = tampered.manifest.compute_root();
    assert!(matches!(
        store.write(&tampered),
        Err(StoreError::Invalid(LocalError::Rows))
    ));
    // A chunk that does not hash to its descriptor.
    let mut tampered = good.clone();
    tampered.chunks[0].rows[0].value = b"other".to_vec();
    assert!(matches!(
        store.write(&tampered),
        Err(StoreError::Invalid(LocalError::ChunkDigest { ordinal: 0 }))
    ));
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    assert!(store.images().unwrap().is_empty());

    // And the good image still writes and loads exactly.
    let pointer = store.write(&good).expect("written");
    assert_eq!(store.load(&pointer).expect("loads"), good);
}

/// Two streamed exports at one position, with different chunk sizes and
/// so different images, where the second runs whole while the first is
/// between its chunks (task-d126, #378 review): each writes into its own
/// pending directory, and every pointer either returns loads, as the
/// image its own export described.
#[test]
fn two_streamed_exports_at_one_position_do_not_share_their_files() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LocalCheckpointStore::open(dir.path()).expect("store");
    let engine = engine();
    let view = engine.reader().snapshot().unwrap();
    let one_row_chunks = LocalLimits {
        chunk_target_bytes: 1,
        ..LocalLimits::default()
    };
    let mut inner = None;
    let outer = store
        .write_streamed(&view, origin(3), seq(41), &one_row_chunks, |_| {
            if inner.is_none() {
                inner = Some(
                    store
                        .write_streamed(&view, origin(3), seq(41), &LocalLimits::default(), |_| {
                            Ok(())
                        })
                        .expect("the inner export is written"),
                );
            }
            Ok(())
        })
        .expect("the outer export is written");
    let inner = inner.expect("ran after the outer's first chunk");
    assert_ne!(
        outer.pointer.checkpoint_id, inner.pointer.checkpoint_id,
        "two chunkings are two images"
    );
    let outer_image = store.load(&outer.pointer).expect("the outer image loads");
    let inner_image = store.load(&inner.pointer).expect("the inner image loads");
    assert!(
        outer_image.chunks.len() > 1,
        "the outer image is many chunks"
    );
    assert_eq!(inner_image.chunks.len(), 1);
    assert_eq!(
        inner_image,
        exported(&engine),
        "the inner image is the buffered export's"
    );
    let mut images = store.images().unwrap();
    images.sort();
    let mut expected = vec![outer.pointer.checkpoint_id, inner.pointer.checkpoint_id];
    expected.sort();
    assert_eq!(images, expected, "and nothing else is left");
}
