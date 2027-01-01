//! Executed history in segments, across a node's boots (task-d117, step 4;
//! design Section 17.17).
//!
//! Once a segment is taken its rows are in no journal the node keeps and in
//! no image: the image names the file. So a boot must refuse to go on
//! without one, or with one that is damaged, and must clear away what no
//! image names. Crashes at each operation of a write are
//! `publication_crash.rs`'s.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use coord_checkpoint::local::LocalLimits;
use coord_checkpoint::store::LocalCheckpointStore;
use coord_checkpoint::{BaselineError, LocalBaseline, attach_at_baseline};
use coord_consensus::rows::encode_dependency;
use coord_consensus::{CommandRecord, Phase};
use coord_core::effect::{BootId, PersistBatch, StoreUpdate};
use coord_core::outbox::BarrierAllocator;
use coord_journal_api::stream::ShardId;
use coord_journal_raft_engine::{JournalIdentity, JournalOptions, RaftEngineJournal};
use coord_redb_faultkit as rkit;
use coord_state::{KvEntry, KvEventKind};
use coord_storage::JournaledDomain;
use coord_storage::codecs;
use coord_storage::compaction::{EVENTS_GC_FIELD, GcBudget, GcDriver, GcTurn};
use coord_storage::journaled::{
    DurableCadence, JournalLimits, JournaledStore, Submission, TransitionKind,
};
use coord_storage::kv_index::KvIndex;
use coord_storage_redb::RedbEngine;
use coord_store_api::engine::{
    EngineError, ErrorClass, LocalEngine, OrderedRead, ScanRequest, SnapshotSource, WriteTxn,
};
use coord_store_api::registry::{Collection, meta_fields};
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::*;

const CLUSTER: ClusterId = ClusterId([0x51; 16]);
const REPLICA: ReplicaId = ReplicaId([0x52; 16]);
const A: DomainId = DomainId([0xb1; 16]);
/// Positions a segment holds here.
const POSITIONS: u64 = 4;

type Domain = JournaledDomain<RaftEngineJournal, RedbEngine>;

/// A node's directory, and how often it was started.
struct Node {
    dir: tempfile::TempDir,
    /// What the projection's last boot left of it, in memory.
    projection: Arc<rkit::Shared>,
    /// What of its writes since its last sync the next boot finds.
    tail: rkit::Tail,
    boots: u64,
}

/// One boot of it.
struct Boot {
    domain: Domain,
    images: LocalCheckpointStore,
    barriers: BarrierAllocator,
}

impl Node {
    fn new() -> Self {
        Node {
            dir: tempfile::tempdir().unwrap(),
            projection: rkit::FaultBackend::new(Vec::new(), rkit::FaultPlan::default()).1,
            tail: rkit::Tail::All,
            boots: 0,
        }
    }

    /// The files of its segments' directory, by name.
    fn segments(&self) -> Vec<PathBuf> {
        let root = self.dir.path().join("checkpoints");
        let mut files: Vec<PathBuf> = std::fs::read_dir(&root)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| name(path).starts_with("history-") && path.is_dir())
            .flat_map(|dir| std::fs::read_dir(dir).unwrap())
            .map(|entry| entry.unwrap().path())
            .collect();
        files.sort();
        files
    }

    /// [`Self::segments`] with what is in them.
    fn contents(&self) -> Vec<(PathBuf, Vec<u8>)> {
        let all = self.segments().into_iter();
        all.map(|path| (path.clone(), std::fs::read(path).unwrap()))
            .collect()
    }

    /// Its projection as the last boot left it, or a new one.
    fn engine(&mut self) -> RedbEngine {
        let left = self.projection.crash_image(self.tail);
        let new = left.is_empty();
        let (backend, projection) = rkit::FaultBackend::new(left, rkit::FaultPlan::default());
        self.projection = projection;
        if new {
            RedbEngine::create_on_backend(backend, 4 << 20).unwrap()
        } else {
            RedbEngine::from_backend(backend, 4 << 20).unwrap()
        }
    }

    /// Put `rows` into its projection while it is down, or delete them, past
    /// every rule of a store.
    fn edit(&mut self, rows: impl IntoIterator<Item = (Collection, Vec<u8>, Option<Vec<u8>>)>) {
        let mut engine = self.engine();
        let mut tx = engine.begin_write().unwrap();
        for (collection, key, value) in rows {
            match value {
                Some(value) => tx.put(collection.id(), &key, &value).unwrap(),
                None => tx.delete(collection.id(), &key).unwrap(),
            }
        }
        tx.commit_durable().unwrap();
    }

    /// Start it: `coordd`'s order, the journal and then the projection,
    /// attached at the baseline the journal selects.
    fn start(&mut self) -> Result<Boot, BaselineError> {
        self.start_over(|images| images)
    }

    /// [`Self::start`], over its checkpoints `as_` that leaves them.
    fn start_over(
        &mut self,
        as_: impl FnOnce(LocalCheckpointStore) -> LocalCheckpointStore,
    ) -> Result<Boot, BaselineError> {
        self.boots += 1;
        let boot = BootId(u128::from(self.boots).to_be_bytes());
        let identity = JournalIdentity {
            cluster: CLUSTER,
            replica: REPLICA,
        };
        let (root, options) = (self.dir.path().join("journal"), JournalOptions::default());
        let journal = if self.boots == 1 {
            RaftEngineJournal::create(&root, identity, &options).unwrap()
        } else {
            RaftEngineJournal::open_existing(&root, identity, &options).unwrap()
        };
        let engine = self.engine();
        let incarnation = ReplicaIncarnation::new(1).unwrap();
        let limits = JournalLimits::default();
        let mut store =
            JournaledStore::open(journal, CLUSTER, REPLICA, incarnation, boot, limits).unwrap();
        store
            .replay_projection(DurableCadence {
                commits: NonZeroU32::new(1 << 20).unwrap(),
                records: NonZeroU32::new(1 << 20).unwrap(),
            })
            .unwrap();
        let images = LocalCheckpointStore::open(&self.dir.path().join("checkpoints"))
            .unwrap()
            .cutting_history_at(POSITIONS);
        let images = as_(images);
        attach_at_baseline(&mut store, &images, A, ShardId::new(0).unwrap(), engine)?;
        Ok(Boot {
            domain: JournaledDomain::new(store, A, ballot()).unwrap(),
            images,
            barriers: BarrierAllocator::new(incarnation, boot),
        })
    }
}

fn name(path: &Path) -> &str {
    path.file_name().unwrap().to_str().unwrap()
}

fn ballot() -> Ballot {
    Ballot {
        epoch: ConfigurationEpoch::ZERO,
        number: 1,
        leader: REPLICA,
    }
}

fn command(at: u64) -> CommandId {
    let mut id = [at as u8; 32];
    id[..8].copy_from_slice(&at.to_be_bytes());
    CommandId(Digest32(id))
}

fn payload(at: u64) -> Vec<u8> {
    vec![at as u8; 40]
}

impl Boot {
    /// Execute the commands at `positions`, one flush each.
    fn execute(&mut self, positions: std::ops::RangeInclusive<u64>) {
        for at in positions {
            self.execute_with(at, Vec::new());
        }
    }

    /// Execute the command at `at`, which also writes `more`.
    fn execute_with(&mut self, at: u64, more: Vec<StoreUpdate>) {
        {
            let store = self.domain.store_mut();
            let base = store.application_base(A).unwrap();
            let position = ExecutionPosition::new(at).unwrap();
            let revision = KvRevision::new(at).unwrap();
            let result = Digest32([at as u8; 32]);
            let update = |collection: Collection, key: Vec<u8>, value: Vec<u8>| StoreUpdate {
                collection: collection.id(),
                key,
                value: Some(value),
            };
            let executed =
                coord_storage::retry::executed_update(&command(at), position, None, result);
            store
                .submit(Submission {
                    domain: A,
                    ballot: ballot(),
                    kind: TransitionKind::Application {
                        position,
                        revision: Some(revision),
                        result_digest: result,
                    },
                    batch: PersistBatch {
                        barrier: self.barriers.allocate(),
                        base: Some(base),
                        updates: [
                            update(Collection::KvCurrentV1, b"key".to_vec(), payload(at)),
                            update(
                                Collection::PayloadV1,
                                command(at).as_bytes().to_vec(),
                                payload(at),
                            ),
                            executed.unwrap(),
                        ]
                        .into_iter()
                        .chain(more)
                        .collect(),
                    },
                })
                .unwrap();
            store.flush().unwrap();
        }
    }

    /// Delete the payload of the command executed at `at`, as retention
    /// does.
    fn delete_payload(&mut self, at: u64) {
        let batch = PersistBatch {
            barrier: self.barriers.allocate(),
            base: None,
            updates: vec![StoreUpdate {
                collection: Collection::PayloadV1.id(),
                key: at.to_be_bytes().to_vec(),
                value: None,
            }],
        };
        let store = self.domain.store_mut();
        store
            .submit(Submission {
                domain: A,
                ballot: ballot(),
                kind: TransitionKind::Protocol,
                batch,
            })
            .unwrap();
        store.flush().unwrap();
    }

    /// Write the segments that are due, as the history thread does.
    fn write_segments(&mut self) -> usize {
        let mut jobs = 0;
        while let Some(job) = self.domain.history_job() {
            self.domain.take_history(job.run()).unwrap();
            jobs += 1;
        }
        jobs
    }

    /// The payloads of the commands executed through `last`, by the byte
    /// each repeats, read back once every other row of theirs is.
    fn payloads(&self, last: u64) -> Result<Vec<Option<u8>>, EngineError> {
        let gated = self.domain.store().reader(A).unwrap();
        let snapshot = gated.recovery_snapshot().unwrap();
        let row = |collection: Collection, at: u64| {
            snapshot.view().get(collection.id(), &at.to_be_bytes())
        };
        for at in 1..=last {
            let executed = row(Collection::ExecutionV1, at)?;
            assert!(executed.is_some(), "position {at} has its record");
            row(Collection::DecidedV1, at)?;
        }
        let of = |value: Vec<u8>| {
            assert_eq!(value, vec![value[0]; payload(1).len()]);
            value[0]
        };
        (1..=last)
            .map(|at| Ok(row(Collection::PayloadV1, at)?.map(of)))
            .collect()
    }

    fn check(&self, last: u64) {
        let expected: Vec<_> = (1..=last).map(|at| Some(at as u8)).collect();
        assert_eq!(self.payloads(last).unwrap(), expected);
    }

    fn publish(&mut self) {
        let published = self
            .domain
            .publish_local(&self.images, &LocalLimits::default());
        published.unwrap().expect("something to represent");
    }

    /// [`Self::publish`] as a voter does it: the pointer is queued. The flush
    /// of the command at `next` makes the projection durable, and the one
    /// after it carries the pointer.
    fn publish_queued(&mut self, next: u64) {
        let pinned = self.domain.pin_local().unwrap().expect("something new");
        let written = pinned.write(&self.images, &LocalLimits::default(), None);
        let queued = self.domain.queue_local(written.unwrap()).unwrap();
        self.execute(next..=next + 1);
        self.domain.take_local(&queued).expect("taken").unwrap();
    }

    /// Rows of executed history in memory.
    fn in_memory(&self) -> usize {
        let reader = self.domain.store().reader(A).unwrap();
        reader.recovery_map().history().len()
    }
}

#[test]
fn history_is_read_from_segments_after_a_restart() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=9);
    assert_eq!(boot.write_segments(), 1, "one at a time while rows settle");
    boot.execute(10..=11);
    assert_eq!(boot.write_segments(), 1);
    boot.publish();
    boot.execute(12..=13);
    boot.check(13);
    drop(boot);
    assert_eq!(node.segments().len(), 2);
    node.start().unwrap().check(13);
}

/// The journal lets go of what an image represents, and the image has only
/// the segment's name: without its file those commands are gone.
#[test]
fn a_boot_without_a_segment_its_image_names_is_refused() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=6);
    assert_eq!(boot.write_segments(), 1);
    boot.publish();
    drop(boot);
    let [segment] = &node.segments()[..] else {
        panic!("one segment");
    };
    let whole = std::fs::read(segment).unwrap();
    // One damaged where the boot doesn't read is served, and read as damaged
    // when it is asked for.
    let (mut refused, mut served) = (0, 0);
    for at in 0..whole.len() {
        let mut damaged = whole.clone();
        damaged[at] ^= 0x10;
        std::fs::write(segment, damaged).unwrap();
        match node.start() {
            Err(_) => refused += 1,
            Ok(boot) => {
                served += 1;
                let read = boot.payloads(6);
                assert_eq!(read.unwrap_err().class, ErrorClass::Corrupt, "byte {at}");
            }
        }
    }
    assert!(refused > 0 && served > 0, "{refused} refused, {served} not");
    for len in [0, 1, whole.len() / 2, whole.len() - 1] {
        std::fs::write(segment, &whole[..len]).unwrap();
        assert!(node.start().is_err(), "cut to {len} bytes");
    }
    std::fs::remove_file(segment).unwrap();
    assert!(node.start().is_err(), "without the file");
    // It was only ever read: put back, the node starts and has them all.
    std::fs::write(segment, &whole).unwrap();
    node.start().unwrap().check(6);
}

/// A segment no image names is one of rows the journal still has, or one
/// that was written again: the boot clears it away and writes its own.
#[test]
fn a_boot_clears_away_the_segments_no_image_names() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=5);
    assert_eq!(boot.write_segments(), 1);
    boot.publish();
    boot.execute(6..=9);
    assert_eq!(boot.write_segments(), 1);
    drop(boot);
    let files = node.segments();
    assert_eq!(files.len(), 2);
    let stray = files[0].with_file_name("a file of another name");
    let pending = files[0].with_extension("seg.pending");
    // A node that came back at the image would write other rows under this
    // name if it were kept.
    std::fs::write(&files[1], b"not the segment").unwrap();
    std::fs::write(&stray, b"").unwrap();
    std::fs::write(&pending, b"half a segm").unwrap();
    let boot = node.start().unwrap();
    boot.check(9);
    assert!(!stray.exists() && !pending.exists());
    drop(boot);
    node.start().unwrap().check(9);
}

/// A boot to be read, a backup's, leaves every file as it is: they may be
/// those of a node that this one is a copy of. What its replay cuts it keeps
/// to itself, and reads that before a file of the same name.
#[test]
fn a_boot_to_be_read_changes_no_file() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=5);
    assert_eq!(boot.write_segments(), 1);
    boot.publish();
    boot.execute(6..=9);
    assert_eq!(boot.write_segments(), 1);
    boot.execute(10..=30);
    drop(boot);
    let named = node.segments();
    assert_eq!(named.len(), 2);
    std::fs::write(&named[1], b"another's, of this name").unwrap();
    std::fs::write(named[0].with_file_name("no image names it"), b"").unwrap();
    let before = node.contents();
    let boot = node
        .start_over(LocalCheckpointStore::leaving_segments)
        .unwrap();
    boot.check(30);
    assert!(
        boot.in_memory() <= 2 * 2 * POSITIONS as usize,
        "the replay cut no segment"
    );
    drop(boot);
    assert_eq!(node.contents(), before);
    node.start().unwrap().check(30);
}

/// A boot with no image, or a long way past it, writes the segments as it
/// replays: what it holds in memory does not grow with the journal.
#[test]
fn a_replay_keeps_no_more_in_memory_than_a_running_node() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=60);
    assert!(boot.in_memory() >= 120, "nothing wrote them");
    drop(boot);
    let boot = node.start().unwrap();
    boot.check(60);
    assert!(
        boot.in_memory() <= 2 * 2 * POSITIONS as usize,
        "{} rows in memory",
        boot.in_memory()
    );
    assert!(node.segments().len() >= 13);
}

/// A changed row's segment is written again and the first file goes, but
/// not while the published image names it: a crash boots from that image.
#[test]
fn a_segment_written_again_stays_until_no_image_names_it() {
    a_segment_written_again_stays(Boot::publish, 5);
}

/// The same of an image whose pointer a voter's journal worker appends.
#[test]
fn a_segment_written_again_stays_until_no_queued_image_names_it() {
    a_segment_written_again_stays(|boot| boot.publish_queued(5), 7);
}

fn a_segment_written_again_stays(publish: impl FnOnce(&mut Boot), next: u64) {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=4);
    assert_eq!(boot.write_segments(), 1);
    publish(&mut boot);
    let [first] = &node.segments()[..] else {
        panic!("one segment");
    };
    boot.delete_payload(2);
    boot.execute(next..=8);
    assert_eq!(boot.write_segments(), 1);
    // The views of the commits before keep their files too: many more,
    // so that only the image does.
    boot.execute(9..=30);
    let mut expected: Vec<_> = (1..=30).map(|at| Some(at as u8)).collect();
    expected[1] = None;
    assert_eq!(boot.payloads(30).unwrap(), expected);
    assert!(first.exists(), "the image still names the first one");
    drop(boot);
    let mut boot = node.start().unwrap();
    assert_eq!(boot.payloads(30).unwrap(), expected);
    boot.write_segments();
    boot.publish();
    boot.execute(31..=50);
    assert!(!first.exists(), "nothing names it");
}

/// A copy of a node that names the same checkpoint directory has another
/// process's segments before it, which its own image does not name. It is
/// refused, and removes none of them.
#[test]
fn another_process_over_the_same_segments_is_refused() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=9);
    assert_eq!(boot.write_segments(), 1);
    drop(boot);
    // What a lock in this process would be if it were another's: taken on
    // another open of the file.
    let root = std::fs::read_dir(node.dir.path().join("checkpoints")).unwrap();
    let lock = root
        .map(|entry| entry.unwrap().path())
        .find(|path| name(path).starts_with("history-") && name(path).ends_with(".lock"))
        .expect("a lock file");
    let other = std::fs::File::open(&lock).unwrap();
    other.try_lock().unwrap();
    let files = node.segments();
    let Err(refused) = node.start() else {
        panic!("started beside another process");
    };
    assert!(
        format!("{refused}").contains("another process holds"),
        "{refused}"
    );
    assert_eq!(node.segments(), files);
    // And the other way around, once it has ended.
    drop(other);
    let boot = node.start().unwrap();
    boot.check(9);
    let other = std::fs::File::open(&lock).unwrap();
    assert!(other.try_lock().is_err(), "held while it runs");
}

/// A start that is refused leaves the files as they are, for whoever looks
/// into it: one may be the missing segment under another name.
#[test]
fn a_refused_start_removes_no_segment() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=6);
    assert_eq!(boot.write_segments(), 1);
    boot.publish();
    drop(boot);
    let [segment] = &node.segments()[..] else {
        panic!("one segment");
    };
    let aside = segment.with_extension("aside");
    std::fs::rename(segment, &aside).unwrap();
    assert!(node.start().is_err());
    std::fs::rename(&aside, segment).expect("still there");
    node.start().unwrap().check(6);
}

/// Nor does a start that is refused once its image is open. One over a new
/// journal, as with a disk that is not mounted, finds no image: every segment of
/// the node looks like what a crash left. With its own journal the node then
/// starts again, and only now the one that no image names goes.
#[test]
fn a_start_refused_over_another_journal_removes_no_segment() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=5);
    assert_eq!(boot.write_segments(), 1);
    boot.publish();
    boot.execute(6..=9);
    assert_eq!(boot.write_segments(), 1);
    drop(boot);
    let stray = node.segments()[0].with_file_name("no image names it");
    std::fs::write(&stray, b"").unwrap();
    let before = node.contents();
    assert_eq!(before.len(), 3);
    let journal = node.dir.path().join("journal");
    let own = node.dir.path().join("its own journal");
    std::fs::rename(&journal, &own).unwrap();
    let boots = std::mem::take(&mut node.boots);
    let Err(refused) = node.start() else {
        panic!("started over a journal without its records");
    };
    assert!(
        format!("{refused}").contains("past the journal's durable head"),
        "{refused}"
    );
    assert_eq!(node.contents(), before);
    std::fs::remove_dir_all(&journal).unwrap();
    std::fs::rename(&own, &journal).unwrap();
    node.boots = boots;
    node.start().unwrap().check(9);
    assert!(!stray.exists());
}

/// An image that names a segment whose file is gone is not published: the
/// journal still has what it has, and the image before stays.
#[test]
fn no_image_is_published_over_a_segment_that_is_gone() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=6);
    boot.publish();
    assert_eq!(boot.write_segments(), 1);
    boot.execute(7..=7);
    for path in node.segments() {
        std::fs::remove_file(path).unwrap();
    }
    let limits = LocalLimits::default();
    let refused = boot.domain.publish_local(&boot.images, &limits);
    assert!(refused.is_err(), "{refused:?}");
    drop(boot);
    node.start().unwrap().check(7);
}

/// The decided record of the command at `at`, which depends on none.
fn decided(at: u64) -> Vec<u8> {
    let record = CommandRecord {
        phase: Phase::Commit,
        deps: Vec::new(),
        keys: vec![b"key".to_vec()],
        payload: Some(Digest32([at as u8; 32])),
        paths: vec![(b"key".to_vec(), Digest32([2; 32]))],
        path: Digest32([3; 32]),
        synced_seq: None,
    };
    codecs::decided_value(1u64.to_be_bytes(), &encode_dependency(&record).unwrap())
}

/// A restore writes the history of a backup into a projection with no journal
/// yet (task-59). The first boot takes all three of a command's rows.
#[test]
fn a_restored_history_is_read_with_every_row_of_its_commands() {
    let mut node = Node::new();
    let rows = (1..=9u64).flat_map(|at| {
        let record = codecs::ExecutionRecordV1 {
            command: command(at),
            executed: codecs::ExecutedRecordV1 {
                position: ExecutionPosition::new(at).unwrap(),
                revision: None,
                result_digest: Digest32([at as u8; 32]),
            },
        };
        let execution = codecs::encode_execution(&record).unwrap();
        [
            (Collection::ExecutionV1, execution),
            (Collection::PayloadV1, payload(at)),
            (Collection::DecidedV1, decided(at)),
        ]
        .map(|(collection, value)| (collection, at.to_be_bytes().to_vec(), Some(value)))
    });
    node.edit(rows);
    let check = |boot: &Boot| {
        boot.check(9);
        let gated = boot.domain.store().reader(A).unwrap();
        let snapshot = gated.recovery_snapshot().unwrap();
        for at in 1..=9u64 {
            let row = snapshot
                .view()
                .get(Collection::DecidedV1.id(), &at.to_be_bytes());
            assert_eq!(row.unwrap(), Some(decided(at)), "{at}");
        }
    };
    let boot = node.start().unwrap();
    check(&boot);
    drop(boot);
    assert!(!node.segments().is_empty(), "the rows go to segments");
    check(&node.start().unwrap());
}

/// The image of a log that compaction moved on leaves the rows before it to
/// the projection. One that no longer has them is not that image's.
#[test]
fn a_projection_without_the_event_rows_left_to_it_is_refused() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    let mut events = Events::default();
    let mut driver = GcDriver::new(GcBudget::default());
    for at in 1..=20 {
        let mut updates = events.write(at, &mut |n| at % n);
        if at == 15 {
            updates.push(StoreUpdate {
                collection: Collection::MetaV1.id(),
                key: meta_fields::RETENTION_FLOOR.to_vec(),
                value: Some(codecs::encode_counter(10).unwrap()),
            });
        }
        boot.execute_with(at, updates);
        driver.turn(&mut boot.domain).unwrap();
    }
    let reader = boot.domain.store().reader(A).unwrap();
    let from = reader.recovery_map().events().from().revision;
    assert!(from >= 10, "{from}");
    boot.publish();
    drop(reader);
    drop(boot);
    drop(node.start().unwrap());
    let engine = node.engine();
    let snapshot = engine.reader().snapshot().unwrap();
    let rows = |collection: Collection| {
        let all = ScanRequest::all(1000, 1 << 20);
        let page = snapshot.scan_page(collection.id(), &all).unwrap();
        page.rows
            .into_iter()
            .map(move |row| (collection, row.key, None))
    };
    let cursors = rows(Collection::MetaV1).filter(|(_, key, _)| key.as_slice() == EVENTS_GC_FIELD);
    let gone: Vec<_> = rows(Collection::EventsV1).chain(cursors).collect();
    drop((snapshot, engine));
    assert!(gone.len() > 1, "{gone:?}");
    node.edit(gone);
    let stray = node.segments()[0].with_file_name("no image names it");
    std::fs::write(&stray, b"").unwrap();
    let before = node.contents();
    let Err(refused) = node.start() else {
        panic!("started without the rows its image left to the projection");
    };
    assert!(
        format!("{refused}").contains("fewer event rows"),
        "{refused}"
    );
    assert_eq!(node.contents(), before, "a refused start removes nothing");
}

#[test]
fn a_failed_write_leaves_its_rows_and_is_tried_again() {
    let mut node = Node::new();
    let mut boot = node.start().unwrap();
    boot.execute(1..=6);
    let job = boot.domain.history_job().expect("one is due");
    assert!(boot.domain.history_job().is_none(), "one at a time");
    drop(job);
    let failed = EngineError::new(ErrorClass::Io, "a full disk");
    assert!(boot.domain.take_history(Err(failed)).is_err());
    boot.execute(7..=9);
    boot.check(9);
    assert_eq!(boot.write_segments(), 1);
    boot.check(9);
    // What a job wrote for another write than the one that is out is not
    // taken, and nothing is lost by it.
    boot.execute(10..=20);
    let stale = boot.domain.history_job().expect("one is due").run();
    let failed = EngineError::new(ErrorClass::Io, "given up");
    assert!(boot.domain.take_history(Err(failed)).is_err());
    assert!(boot.domain.take_history(stale).is_err());
    boot.check(20);
    boot.write_segments();
    boot.publish();
    drop(boot);
    node.start().unwrap().check(20);
}

/// Where an event row is: its revision and ordinal.
type At = (u64, u32);

/// The event rows of a store that never compacted one, with the key and the
/// byte put there, or none for a delete.
#[derive(Default)]
struct Events {
    rows: BTreeMap<At, (Vec<u8>, Option<u8>)>,
    floor: u64,
}

const NAMESPACE: NamespaceId = NamespaceId([9; 16]);

impl Events {
    /// The next command's rows: a few keys', most often one.
    fn write(&mut self, at: u64, bits: &mut impl FnMut(u64) -> u64) -> Vec<StoreUpdate> {
        let revision = KvRevision::new(at).unwrap();
        let mut updates = vec![StoreUpdate {
            collection: Collection::MetaV1.id(),
            key: meta_fields::KV_REVISION.to_vec(),
            value: Some(codecs::encode_counter(at).unwrap()),
        }];
        let (first, count) = (bits(7), [1, 1, 1, 0, 5][bits(5) as usize]);
        for ordinal in 0..count {
            let key = vec![b'a' + ((first + u64::from(ordinal)) % 7) as u8];
            let value = (bits(5) > 0).then_some(at as u8);
            let entry = value.map(|value| KvEntry {
                value: vec![value; 30],
                create_revision: revision,
                mod_revision: revision,
                version: 1,
                lease: None,
                lease_generation: None,
            });
            let record = codecs::EventRecordV1 {
                kind: if entry.is_some() {
                    KvEventKind::Put
                } else {
                    KvEventKind::Delete
                },
                namespace: NAMESPACE,
                key: key.clone(),
                entry,
                prev: None,
            };
            updates.push(StoreUpdate {
                collection: Collection::EventsV1.id(),
                key: codecs::event_key(revision, ordinal),
                value: Some(codecs::encode_event(&record).unwrap()),
            });
            self.rows.insert((at, ordinal), (key, value));
        }
        if bits(8) == 0 {
            // A `Compact`, to somewhere before.
            self.floor = self.floor.max(bits(at));
            updates.push(StoreUpdate {
                collection: Collection::MetaV1.id(),
                key: meta_fields::RETENTION_FLOOR.to_vec(),
                value: Some(codecs::encode_counter(self.floor).unwrap()),
            });
        }
        updates
    }

    /// The newest row of each key before `end`.
    fn newest(&self, end: u64) -> BTreeMap<&[u8], (&At, Option<u8>)> {
        let before = self.rows.range(..(end, 0));
        let newest = before.map(|(at, (key, value))| (key.as_slice(), (at, *value)));
        newest.collect()
    }

    /// `boot` has every row a read from the floor on needs, none that was
    /// never written, and once it has `collected` to the floor no other
    /// below it. Its key index is the one its rows make.
    fn check(&self, boot: &Boot, collected: bool, case: &str) {
        let gated = boot.domain.store().reader(A).unwrap().snapshot().unwrap();
        let mut there = BTreeMap::new();
        let mut request = ScanRequest::all(5, 1 << 20);
        loop {
            let page = gated.view().scan_page(Collection::EventsV1.id(), &request);
            let page = page.unwrap();
            request.resume_after = page.rows.last().map(|row| row.key.clone());
            for row in page.rows {
                let (revision, ordinal) = codecs::decode_event_key(&row.key).unwrap();
                let record = codecs::decode_event(&row.value).unwrap();
                let value = record.entry.map(|entry| {
                    assert_eq!(entry.value, vec![entry.value[0]; 30], "{case}");
                    entry.value[0]
                });
                there.insert((revision.get(), ordinal), (record.key, value));
            }
            if page.exhausted {
                break;
            }
        }
        for (at, row) in &there {
            assert_eq!(self.rows.get(at), Some(row), "{case}: {at:?}");
            // And each by its key, next to one that isn't there.
            let of = |(revision, ordinal)| {
                let key = codecs::event_key(KvRevision::new(revision).unwrap(), ordinal);
                gated.view().get(Collection::EventsV1.id(), &key).unwrap()
            };
            let record = codecs::decode_event(&of(*at).expect("one row")).unwrap();
            assert_eq!(record.key, row.0, "{case}: {at:?}");
            assert_eq!(record.entry.map(|entry| entry.value[0]), row.1, "{case}");
            assert_eq!(of((at.0, 9)), None, "{case}: {at:?}");
        }
        for at in self.rows.range((self.floor, 0)..).map(|(at, _)| at) {
            assert!(there.contains_key(at), "{case}: {at:?} above the floor");
        }
        for (at, value) in self.newest(self.floor + 1).values() {
            let read = value.is_none() || there.contains_key(*at);
            assert!(read, "{case}: {at:?}, what a read at the floor finds");
        }
        if collected {
            let kept = self.newest(self.floor);
            for at in there.range(..(self.floor, 0)).map(|(at, _)| at) {
                let one = kept
                    .values()
                    .any(|(kept, value)| *kept == at && value.is_some());
                assert!(one, "{case}: {at:?} is kept for nobody");
            }
        }
        let built = KvIndex::build(gated.view()).unwrap();
        assert_eq!(
            gated.with_kv_index(KvIndex::clone).unwrap(),
            built,
            "{case}"
        );
    }
}

/// Commands, compactions in small steps, segments written while more commit,
/// images, and crashes that leave the projection anywhere back to the last
/// image, in a random order: the event rows are always what a store that
/// keeps every one would answer from, and what compaction is done with is
/// gone, files and all.
#[test]
fn compaction_moves_the_event_log_on_and_a_crash_leaves_every_row_a_read_needs() {
    let (mut crashes, mut moved, mut collections) = (0, 0, 0);
    for seed in 1..=24u64 {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut bits = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) % n
        };
        let budget = GcBudget {
            max_deletes: 1 + bits(6) as usize,
            max_revisions: 1 + bits(9) as usize,
            max_kept_bytes: 1 + bits(900) as usize,
            ..GcBudget::default()
        };
        let mut events = Events::default();
        let mut node = Node::new();
        let mut boot = node.start().unwrap();
        let mut driver = GcDriver::new(budget);
        let mut last = 0;
        for turn in 0..160 {
            let case = format!("seed {seed} turn {turn}");
            match bits(16) {
                0..=8 => {
                    last += 1;
                    boot.execute_with(last, events.write(last, &mut bits));
                }
                9..=11 => {
                    driver.turn(&mut boot.domain).unwrap();
                }
                12..=13 => {
                    if let Some(job) = boot.domain.history_job() {
                        // More commits while it writes.
                        last += 1;
                        boot.execute_with(last, events.write(last, &mut bits));
                        boot.domain.take_history(job.run()).unwrap();
                    }
                }
                14 if last > 0 => {
                    let images = LocalLimits::default();
                    boot.domain.publish_local(&boot.images, &images).unwrap();
                }
                _ if bits(3) == 0 => {
                    drop(boot);
                    node.tail = [rkit::Tail::All, rkit::Tail::None, rkit::Tail::Seeded(seed)]
                        [bits(3) as usize];
                    boot = node.start().unwrap();
                    driver = GcDriver::new(budget);
                    crashes += 1;
                }
                _ => {}
            }
            events.check(&boot, false, &case);
        }
        // Compact all there is.
        events.floor = last;
        for turn in 0.. {
            assert!(turn < 2000, "seed {seed}: the collection never ends");
            last += 1;
            let mut updates = events.write(last, &mut |_| 3);
            updates.push(StoreUpdate {
                collection: Collection::MetaV1.id(),
                key: meta_fields::RETENTION_FLOOR.to_vec(),
                value: Some(codecs::encode_counter(events.floor).unwrap()),
            });
            boot.execute_with(last, updates);
            boot.write_segments();
            if let GcTurn::Done(at) = driver.turn(&mut boot.domain).unwrap()
                && at.get() == events.floor
            {
                break;
            }
        }
        collections += 1;
        events.check(&boot, true, &format!("seed {seed} at the end"));
        let begins = |boot: &Boot| {
            let reader = boot.domain.store().reader(A).unwrap();
            reader.recovery_map().events().from().revision
        };
        assert!(begins(&boot) >= events.floor, "seed {seed}");
        moved += events.newest(events.floor).len();
        // Its files are those of the rows from there on, once neither the
        // published image nor a view of the commits before names others.
        boot.publish();
        for _ in 0..20 {
            last += 1;
            boot.execute_with(last, events.write(last, &mut |_| 3));
        }
        let files = node.segments().into_iter();
        let files = files.filter(|path| name(path).starts_with("events-"));
        for path in files {
            let end = name(&path).split(['-', '.']).nth(2).unwrap();
            assert!(end.parse::<u64>().unwrap() >= events.floor, "{path:?}");
        }
        drop(boot);
        node.tail = rkit::Tail::None;
        let boot = node.start().unwrap();
        events.check(&boot, false, &format!("seed {seed} started again"));
        assert!(begins(&boot) >= events.floor, "seed {seed}");
    }
    assert!(
        crashes > 40 && moved > 40,
        "{crashes} {moved} {collections}"
    );
}
