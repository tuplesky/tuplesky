//! Where a node keeps its local recovery checkpoints, and the
//! crash-safe order it writes, selects and reclaims them in (task-j04;
//! design Section 17.16.3).
//!
//! The publication order of Section 17.16.3 is five steps, and only the
//! second and fifth are here; the others belong to the journal, because
//! it is the journal that makes a pointer durable and the journal whose
//! prefix is reclaimed:
//!
//! 1. pin a verified snapshot at `C` (the caller's; [`crate::local`]
//!    reads it);
//! 2. **build a complete inactive image and sync it**, keeping the prior
//!    image and the journal;
//! 3. append and sync `PublishLocalCheckpoint`;
//! 4. only then retire journal entries through `C`, synced;
//! 5. **reclaim superseded images**, retryable and idempotent.
//!
//! Two properties carry the crash matrix, and both are about *what a
//! crash can leave behind*:
//!
//! **An image directory exists only when it is complete.** Contents go
//! to a hidden pending directory, every file is synced, the directory
//! is synced, and only then is it renamed into place and the root
//! synced. A crash before the rename leaves a pending directory, which
//! nothing selects and [`LocalCheckpointStore::reclaim`] removes; a
//! crash after it leaves an image that loads.
//!
//! **A directory is never a selection.** What chooses recovery state is
//! the newest durable pointer in the journal, and this store answers
//! only about the image that pointer names. So a complete image whose
//! pointer never became durable is simply unselected -- the prior
//! publication stays authoritative -- and the newest directory by name,
//! by mtime or by sequence means nothing at all.
//!
//! An image the selected pointer names and that is missing, short, long
//! or corrupt is [`StoreError::Quarantine`]. It is never an empty
//! projection and never permission to initialize: the node knows it
//! published that image, so not finding it is damage, not absence.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use coord_journal_api::frontier::{CheckpointPointerV1, LOCAL_CHECKPOINT_FORMAT_V1};
use coord_journal_api::record::RecordOrigin;
use coord_storage::history::{
    HistoryImageV1, MemorySegments, SEGMENT_POSITIONS, SegmentFiles, SegmentStore,
};
use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::{ClusterId, DomainId, ReplicaId};

use crate::fs::{Held, ImageFs, RealFs};
use crate::local::{
    ChunkChecks, ChunkSink, LocalCheckpointV1, LocalError, LocalLimits, LocalManifestV1,
    check_manifest, export_into, verify_local, verify_local_each,
};
use crate::manifest::{
    ArtifactError, ChunkV1, MAX_CHUNK_BYTES, MAX_MANIFEST_BYTES, SharedCheckpointV1,
    SharedManifestV1,
};
use crate::verify::verify_shared;
use coord_store_api::engine::OrderedRead;
use coord_types::ids::LocalJournalSeq;

/// Name of the manifest inside an image directory.
const MANIFEST: &str = "manifest.bin";
/// Prefix of a chunk file inside an image directory.
const CHUNK: &str = "chunk-";
/// Prefix of a directory that is being written and is not an image.
const PENDING: &str = ".pending-";

/// Why a store operation stopped.
#[derive(Debug)]
pub enum StoreError {
    /// The filesystem failed. Nothing is assumed about what became
    /// durable.
    Io(io::Error),
    /// The artifact could not be encoded or decoded.
    Artifact(ArtifactError),
    /// The image the selected pointer names is damaged: missing, short,
    /// long, or not what the pointer says it is. For a shared image, the
    /// one a floor promise names ([`SharedImageStore::verify`]).
    ///
    /// This quarantines the scope. A node that published a pointer
    /// knows the image existed, so its absence is the loss of a durable
    /// prefix, not an empty store.
    Quarantine {
        /// What is wrong, in fixed words.
        reason: &'static str,
    },
    /// The image is present and does not verify.
    Invalid(LocalError),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Io(e) => write!(f, "checkpoint store: {e}"),
            StoreError::Artifact(e) => write!(f, "checkpoint artifact: {e}"),
            StoreError::Quarantine { reason } => {
                write!(f, "the checkpoint image is damaged: {reason}")
            }
            StoreError::Invalid(e) => write!(f, "the selected local checkpoint is invalid: {e}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<LocalError> for StoreError {
    fn from(e: LocalError) -> Self {
        StoreError::Invalid(e)
    }
}

impl From<io::Error> for StoreError {
    fn from(e: io::Error) -> Self {
        StoreError::Io(e)
    }
}

/// Why [`LocalCheckpointStore::write_streamed`] stopped: the export, as
/// [`export_local`](crate::local::export_local) would have, or the image's
/// files. Either way the pending directory is removed (best effort), and
/// whatever is left of it is no image and is reclaimed as one.
#[derive(Debug)]
pub enum StreamedError {
    /// The export failed, or the caller's check after a chunk refused.
    Export(LocalError),
    /// Writing the image failed.
    Image(StoreError),
}

impl From<LocalError> for StreamedError {
    fn from(e: LocalError) -> Self {
        StreamedError::Export(e)
    }
}

impl From<io::Error> for StreamedError {
    fn from(e: io::Error) -> Self {
        StreamedError::Image(StoreError::Io(e))
    }
}

impl fmt::Display for StreamedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StreamedError::Export(e) => write!(f, "checkpoint export: {e}"),
            StreamedError::Image(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for StreamedError {}

/// What [`LocalCheckpointStore::write_streamed`] wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamedImage {
    /// The pointer that would select it.
    pub pointer: CheckpointPointerV1,
    /// Time spent writing and syncing its files and directories, inside
    /// the export's time and after it.
    pub write: Duration,
}

/// Chunks written by [`LocalCheckpointStore::stream_chunks`] and not yet
/// sealed into an image: no snapshot is held by it, and only
/// [`StreamedChunks::seal`] seals it, into the store that wrote it.
/// Dropped unsealed, its pending directory stays until reclaim removes it.
#[must_use]
#[derive(Debug)]
pub struct StreamedChunks {
    /// The store whose root holds the pending directory: the image is
    /// sealed there and nowhere else (#378 review).
    store: LocalCheckpointStore,
    /// The attempt's pending directory; `None` if it couldn't be made.
    pending: Option<PathBuf>,
    /// The manifest, or why the export stopped.
    exported: Result<LocalManifestV1, StreamedError>,
    /// Time spent writing and syncing files so far.
    write: Duration,
}

impl StreamedChunks {
    /// Seal the image in the store that wrote its chunks: see
    /// [`LocalCheckpointStore::write_streamed`].
    pub fn seal(self) -> Result<StreamedImage, StreamedError> {
        let StreamedChunks {
            store,
            pending,
            exported,
            write,
        } = self;
        store.seal_streamed(pending, exported, write)
    }
}

/// A chunk sealed by the export, written to the pending directory at
/// once and then dropped (task-d126).
struct ToFiles<'a, F> {
    fs: &'a dyn ImageFs,
    pending: &'a Path,
    checks: ChunkChecks,
    after: F,
    write: Duration,
}

impl<F: FnMut(usize) -> Result<(), LocalError>> ChunkSink for ToFiles<'_, F> {
    type Error = StreamedError;

    fn sealed(&mut self, chunk: ChunkV1, encoded: &[u8]) -> Result<(), StreamedError> {
        // The descriptor was made from `encoded` just now; what is left
        // to check is the rows' order across chunks and their counts.
        self.checks.sealed(&chunk)?;
        let started = Instant::now();
        self.fs
            .write_synced(&self.pending.join(chunk_name(chunk.ordinal)), encoded)?;
        self.write += started.elapsed();
        (self.after)(encoded.len())?;
        Ok(())
    }
}

impl From<ArtifactError> for StoreError {
    fn from(e: ArtifactError) -> Self {
        StoreError::Artifact(e)
    }
}

fn read_bounded(fs: &dyn ImageFs, path: &Path, bound: usize) -> Result<Vec<u8>, StoreError> {
    let bytes = match fs.read_bounded(path, bound as u64) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(StoreError::Quarantine {
                reason: "a file the manifest names is missing",
            });
        }
        Err(e) => return Err(StoreError::Io(e)),
    };
    // The seam reads one byte over the bound deliberately: a file that
    // is too long is damage to report, not a prefix to accept.
    if bytes.len() > bound {
        return Err(StoreError::Quarantine {
            reason: "a file the manifest names is longer than the artifact allows",
        });
    }
    Ok(bytes)
}

/// Open (creating) `root` on `fs`, and sync every directory of its path
/// into its parent, innermost first, up to the first ancestor this
/// process may not read.
///
/// Syncing only the root's parent left a created grandparent's entry
/// unsynced, so a crash could lose the whole directory and every image
/// in it (task-j05 step 4's matrix found it, as #210 found it in the
/// journal adapter). Syncing only what this call created would not do
/// either: an open stopped after `create_dir_all` and before the syncs
/// leaves the directories there, and the next open would create none of
/// them (step 4's review). So every open syncs the path; a directory
/// sync with nothing to write is cheap, and opens are rare.
///
/// The walk stops at an ancestor it may not open for reading (#366
/// review): a service can own its state directory beneath one it may
/// only search. Nothing this process created is above such a directory,
/// since a directory it made it can read, so the entries it is
/// responsible for are all below it.
fn open_root(fs: &dyn ImageFs, root: &Path) -> Result<(), StoreError> {
    fs.create_dir_all(root)?;
    let mut at = root;
    loop {
        let parent = match at.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            Some(_) => Path::new("."),
            None => break,
        };
        match fs.sync_dir(parent) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => break,
            Err(e) => return Err(e.into()),
        }
        if parent == Path::new(".") {
            break;
        }
        at = parent;
    }
    Ok(())
}

/// Whether the image directories `pending` (just written) and `image`
/// (already in place) hold the same files with the same bytes: a rewrite
/// of an image that may keep it in place.
///
/// A file missing from `image` is a difference, since that is damage the
/// rewrite repairs. Any other error reading either copy is returned, not
/// taken as a difference (#366 review): a read that failed, of the new
/// copy above all, says nothing about the published one, and taking it
/// for a difference would remove an image a durable pointer may name.
fn same_image(fs: &dyn ImageFs, pending: &Path, image: &Path) -> Result<bool, StoreError> {
    let names = |dir: &Path| -> Result<Vec<String>, StoreError> {
        let mut out: Vec<String> = fs.read_dir(dir)?.into_iter().map(|e| e.name).collect();
        out.sort();
        Ok(out)
    };
    let (left, right) = (names(pending)?, names(image)?);
    if left != right {
        return Ok(false);
    }
    let bound = MAX_CHUNK_BYTES.max(MAX_MANIFEST_BYTES) as u64;
    for name in &left {
        let new = fs.read_bounded(&pending.join(name), bound)?;
        let old = match fs.read_bounded(&image.join(name), bound) {
            Ok(old) => old,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        if new != old {
            return Ok(false);
        }
    }
    Ok(true)
}

fn chunk_name(ordinal: u32) -> String {
    format!("{CHUNK}{ordinal:05}.bin")
}

/// A node's local checkpoint directory.
#[derive(Clone, Debug)]
pub struct LocalCheckpointStore {
    root: PathBuf,
    fs: Arc<dyn ImageFs>,
    /// The most positions a segment of executed history holds.
    segment_positions: u64,
    /// Whether the segments on disk are left as they are
    /// ([`LocalCheckpointStore::leaving_segments`]).
    leaves_segments: bool,
}

impl LocalCheckpointStore {
    /// Open (creating) the directory `root`, syncing its creation.
    pub fn open(root: &Path) -> Result<Self, StoreError> {
        Self::open_on(root, Arc::new(RealFs))
    }

    /// [`LocalCheckpointStore::open`] on the file system `fs`: a crash
    /// test's seam (task-j05, step 4).
    pub fn open_on(root: &Path, fs: Arc<dyn ImageFs>) -> Result<Self, StoreError> {
        open_root(fs.as_ref(), root)?;
        Ok(LocalCheckpointStore {
            root: root.to_path_buf(),
            fs,
            segment_positions: SEGMENT_POSITIONS,
            leaves_segments: false,
        })
    }

    /// With executed history cut into segments of `positions` positions
    /// rather than [`SEGMENT_POSITIONS`]: tests cut them small.
    pub fn cutting_history_at(self, positions: u64) -> Self {
        LocalCheckpointStore {
            segment_positions: positions,
            ..self
        }
    }

    /// With the segments on disk only read, for a domain that is attached to
    /// be read and publishes no image: a backup's. None is removed or written
    /// over, and those its replay cuts stay in memory, which the journal above
    /// the image bounds. So a copy of a node that names the node's own
    /// checkpoints can be backed up without harm to the node.
    pub fn leaving_segments(self) -> Self {
        LocalCheckpointStore {
            leaves_segments: true,
            ..self
        }
    }

    /// Where the images live.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The directory one image lives in. Named by its own identity, so
    /// writing the same image twice writes the same place and a name
    /// can never stand for different bytes.
    fn image_dir(&self, checkpoint_id: &Digest32) -> PathBuf {
        self.root.join(hex(checkpoint_id))
    }

    /// Step 2: write `checkpoint` as a complete inactive image and
    /// return the pointer that would select it.
    ///
    /// Nothing is selected by this. The returned pointer is what the
    /// caller appends to the journal next; until that record is durable
    /// the image is bytes on disk that recovery ignores.
    ///
    /// Idempotent: writing an image that is already present rewrites it
    /// under the same name, because the name is the image's own
    /// identity.
    pub fn write(&self, checkpoint: &LocalCheckpointV1) -> Result<CheckpointPointerV1, StoreError> {
        let manifest = checkpoint.manifest.encode()?;
        let checkpoint_id = checkpoint.manifest.root;
        let pending = self.root.join(format!("{PENDING}{}", hex(&checkpoint_id)));
        // A leftover pending directory of an interrupted attempt is not
        // evidence of anything; it is replaced.
        if self.fs.exists(&pending) {
            self.fs.remove_dir_all(&pending)?;
        }
        self.fs.create_dir(&pending)?;
        // Each chunk is written from the bytes its verification encoded,
        // so a chunk is encoded once here (task-d92). The image is not
        // known to verify until the walk returns, and until then it is
        // only a pending directory, which nothing reads.
        let written = verify_local_each(checkpoint, |chunk, encoded| {
            self.fs
                .write_synced(&pending.join(chunk_name(chunk.ordinal)), encoded)
                .map_err(StoreError::Io)
        });
        if let Err(e) = written {
            let _ = self.fs.remove_dir_all(&pending);
            return Err(e);
        }
        self.seal(&pending, &checkpoint.manifest, &manifest)
    }

    /// [`LocalCheckpointStore::write`] of the image [`export_local`]
    /// would produce from `view`, with each chunk written to its file as
    /// soon as it is sealed (task-d126), so the export holds one chunk at
    /// a time rather than the whole image. The files, the manifest and
    /// the pointer are the same bytes `write` would make of
    /// `export_local`'s image of the same view, and the order is the same:
    /// every file synced, the pending directory synced, renamed into
    /// place, the root synced.
    ///
    /// [`LocalCheckpointStore::stream_chunks`] then
    /// [`StreamedChunks::seal`]; a caller that pins a
    /// snapshot for the export calls the two itself, to release the
    /// snapshot between them.
    ///
    /// [`export_local`]: crate::local::export_local
    pub fn write_streamed<V: OrderedRead>(
        &self,
        view: &V,
        origin: RecordOrigin,
        represented: LocalJournalSeq,
        limits: &LocalLimits,
        after: impl FnMut(usize) -> Result<(), LocalError>,
    ) -> Result<StreamedImage, StreamedError> {
        let history = HistoryImageV1::default();
        let chunks = self.stream_chunks(view, &history, origin, represented, limits, after);
        chunks.seal()
    }

    /// The first half of [`LocalCheckpointStore::write_streamed`]: export
    /// from `view` and write each chunk to a pending directory of this
    /// attempt's own as it is sealed. `view` is not read after this
    /// returns, and nothing about it is kept, so the caller can release
    /// its snapshot before the manifest's and the directories' syncs.
    ///
    /// `after` runs after each chunk is written, with its bytes; an error
    /// from it abandons the export (the caller's deadline). A failure is carried
    /// in the result, and [`StreamedChunks::seal`] removes
    /// the pending directory for it.
    ///
    /// Each attempt creates its pending directory exclusively, so two
    /// exports at one position never write into each other's files.
    pub fn stream_chunks<V: OrderedRead>(
        &self,
        view: &V,
        history: &HistoryImageV1,
        origin: RecordOrigin,
        represented: LocalJournalSeq,
        limits: &LocalLimits,
        after: impl FnMut(usize) -> Result<(), LocalError>,
    ) -> StreamedChunks {
        let started = Instant::now();
        let pending = match self.create_pending(represented) {
            Ok(pending) => pending,
            Err(e) => {
                return StreamedChunks {
                    store: self.clone(),
                    pending: None,
                    exported: Err(e.into()),
                    write: started.elapsed(),
                };
            }
        };
        let created = started.elapsed();
        let sink = ToFiles {
            fs: self.fs.as_ref(),
            pending: &pending,
            checks: ChunkChecks::new(),
            after,
            write: Duration::ZERO,
        };
        let mut write = created;
        let exported = export_into(view, history, origin, represented, limits, sink).and_then(
            |(manifest, sink)| {
                write += sink.write;
                check_manifest(&manifest, manifest.chunks.len())?;
                sink.checks.finish(&manifest)?;
                Ok(manifest)
            },
        );
        StreamedChunks {
            store: self.clone(),
            pending: Some(pending),
            exported,
            write,
        }
    }

    /// The second half of [`LocalCheckpointStore::write_streamed`], for
    /// [`StreamedChunks::seal`]: the manifest, the pending directory's
    /// sync, its rename into place and the root's sync, or, for an export
    /// that failed, the removal of its pending directory (best effort;
    /// what is left is reclaimed). `self` is the store that wrote them.
    fn seal_streamed(
        &self,
        pending: Option<PathBuf>,
        exported: Result<LocalManifestV1, StreamedError>,
        write: Duration,
    ) -> Result<StreamedImage, StreamedError> {
        let (pending, manifest) = match (pending, exported) {
            (Some(pending), Ok(manifest)) => (pending, manifest),
            (pending, Err(e)) => {
                if let Some(pending) = pending {
                    let _ = self.fs.remove_dir_all(&pending);
                }
                return Err(e);
            }
            (None, Ok(_)) => unreachable!("an export runs only in its pending directory"),
        };
        let started = Instant::now();
        let pointer = manifest
            .encode()
            .map_err(|e| StreamedError::Image(e.into()))
            .and_then(|encoded| {
                self.seal(&pending, &manifest, &encoded)
                    .map_err(StreamedError::Image)
            });
        if pointer.is_err() && self.fs.exists(&pending) {
            let _ = self.fs.remove_dir_all(&pending);
        }
        Ok(StreamedImage {
            pointer: pointer?,
            write: write + started.elapsed(),
        })
    }

    /// A pending directory no other attempt has: named by the position
    /// the image represents (its root is known only at the end), this
    /// process and an attempt counter, and created exclusively, so a
    /// name already taken (another attempt's, or a leftover of an
    /// interrupted one, which reclaim removes) is passed over.
    fn create_pending(&self, represented: LocalJournalSeq) -> io::Result<PathBuf> {
        static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
        let mut last = None;
        for _ in 0..64 {
            let attempt = ATTEMPTS.fetch_add(1, Ordering::Relaxed);
            let pending = self.root.join(format!(
                "{PENDING}at-{:020}-{}-{attempt}",
                represented.get(),
                std::process::id()
            ));
            match self.fs.create_dir(&pending) {
                Ok(()) => return Ok(pending),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => last = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(last.expect("tried at least once"))
    }

    /// The end of a write: the manifest's file, the pending directory
    /// synced, renamed to the image's name (or dropped where that image
    /// is already there, the same), the root synced.
    fn seal(
        &self,
        pending: &Path,
        manifest_value: &LocalManifestV1,
        manifest: &[u8],
    ) -> Result<CheckpointPointerV1, StoreError> {
        let checkpoint_id = manifest_value.root;
        self.fs.write_synced(&pending.join(MANIFEST), manifest)?;
        // Every file is durable before the directory is: a directory
        // that appears with a file whose bytes are not there yet is
        // exactly the "complete image" that is not one.
        self.fs.sync_dir(pending)?;
        let image = self.image_dir(&checkpoint_id);
        if self.fs.exists(&image) {
            // A durable pointer may already name the image in place, so
            // it is not taken away for the same bytes (step 4's review):
            // between its removal and the rename nothing would be there.
            // Only one that differs, which is damage, is replaced.
            if same_image(self.fs.as_ref(), pending, &image)? {
                self.fs.remove_dir_all(pending)?;
                self.fs.sync_dir(&self.root)?;
                return Self::pointer(manifest_value);
            }
            self.fs.remove_dir_all(&image)?;
        }
        self.fs.rename(pending, &image)?;
        self.fs.sync_dir(&self.root)?;
        Self::pointer(manifest_value)
    }

    /// The pointer that selects the image `manifest` describes.
    fn pointer(manifest: &LocalManifestV1) -> Result<CheckpointPointerV1, StoreError> {
        Ok(CheckpointPointerV1 {
            origin: manifest.origin,
            represented: manifest.represented,
            format: LOCAL_CHECKPOINT_FORMAT_V1,
            manifest_digest: manifest.digest()?,
            checkpoint_id: manifest.root,
        })
    }

    /// Load and verify the image `pointer` selects.
    ///
    /// Everything the pointer says is checked against the image: the
    /// manifest's digest, the root, the origin and the represented
    /// sequence. An image that is missing or disagrees quarantines; it
    /// never degrades to "start from nothing".
    pub fn load(&self, pointer: &CheckpointPointerV1) -> Result<LocalCheckpointV1, StoreError> {
        if pointer.format != LOCAL_CHECKPOINT_FORMAT_V1 {
            return Err(StoreError::Quarantine {
                reason: "the selected pointer names a checkpoint format this build does not read",
            });
        }
        let dir = self.image_dir(&pointer.checkpoint_id);
        if !self.fs.is_dir(&dir) {
            return Err(StoreError::Quarantine {
                reason: "the image the selected pointer names is not present",
            });
        }
        let encoded = read_bounded(self.fs.as_ref(), &dir.join(MANIFEST), MAX_MANIFEST_BYTES)?;
        let digest = crate::local::manifest_digest(&encoded);
        if digest != pointer.manifest_digest {
            return Err(StoreError::Quarantine {
                reason: "the manifest is not the one the selected pointer names",
            });
        }
        let manifest = LocalManifestV1::decode(&encoded)?;
        if manifest.root != pointer.checkpoint_id
            || manifest.origin != pointer.origin
            || manifest.represented != pointer.represented
        {
            return Err(StoreError::Quarantine {
                reason: "the manifest disagrees with the selected pointer",
            });
        }
        let mut chunks = Vec::with_capacity(manifest.chunks.len());
        for descriptor in &manifest.chunks {
            let bytes = read_bounded(
                self.fs.as_ref(),
                &dir.join(chunk_name(descriptor.ordinal)),
                MAX_CHUNK_BYTES,
            )?;
            chunks.push(ChunkV1::decode(&bytes)?);
        }
        let checkpoint = LocalCheckpointV1 { manifest, chunks };
        verify_local(&checkpoint).map_err(StoreError::Invalid)?;
        Ok(checkpoint)
    }

    /// Step 5: remove every image but the one `keep` names, and every
    /// pending directory.
    ///
    /// Retryable and idempotent, and deliberately unable to remove the
    /// published baseline: the one thing it never deletes is the image
    /// the selected pointer names. Returns how many directories were
    /// removed.
    pub fn reclaim(&self, keep: &CheckpointPointerV1) -> Result<usize, StoreError> {
        let survivor = hex(&keep.checkpoint_id);
        let mut removed = 0;
        for entry in self.fs.read_dir(&self.root)? {
            let name = entry.name.as_str();
            if name == survivor || !entry.is_dir {
                continue;
            }
            if !name.starts_with(PENDING) && !is_image_name(name) {
                // Not this store's to delete.
                continue;
            }
            self.fs.remove_dir_all(&self.root.join(name))?;
            removed += 1;
        }
        if removed > 0 {
            self.fs.sync_dir(&self.root)?;
        }
        Ok(removed)
    }

    /// Where `domain` of this replica keeps the segments of its executed
    /// history (task-d117, step 4): a directory beside the images, which
    /// name them, created if it isn't there. Reclaiming images leaves it
    /// alone.
    ///
    /// Marked by the cluster, the domain and the replica, not the
    /// incarnation: a replaced key carries its store forward (task-58).
    ///
    /// For one process at a time, which holds a lock beside the directory
    /// while it has the store. A copy of a node has the same mark, and where it
    /// names the same place it would take the running node's segments for what
    /// a crash left, and remove them.
    pub fn segments(
        &self,
        (cluster, replica): (ClusterId, ReplicaId),
        domain: DomainId,
    ) -> Result<Arc<SegmentStore>, StoreError> {
        let mark = HashDomain::HistorySegment.digest(&[&cluster.0, &domain.0, &replica.0]);
        let dir = self.root.join(format!("{SEGMENTS}{}", hex(&mark)));
        if !self.fs.is_dir(&dir) {
            self.fs.create_dir(&dir)?;
            self.fs.sync_dir(&self.root)?;
        }
        let held = self
            .fs
            .hold(&self.root.join(format!("{SEGMENTS}{}{LOCK}", hex(&mark))))
            .map_err(|e| match e.kind() {
                io::ErrorKind::ResourceBusy => io::Error::new(
                    e.kind(),
                    format!(
                        "{e}: this node, or a copy of it, runs over the same checkpoint \
                         directory; a copy needs one of its own (state.checkpoints)"
                    ),
                ),
                _ => e,
            })?;
        let files = SegmentDir {
            fs: self.fs.clone(),
            dir,
            _held: held,
        };
        let files: Arc<dyn SegmentFiles> = if self.leaves_segments {
            Arc::new(SegmentsLeft {
                files,
                own: MemorySegments::default(),
            })
        } else {
            Arc::new(files)
        };
        Ok(SegmentStore::cut_at(files, mark, self.segment_positions))
    }

    /// Image identities present on disk, for diagnostics.
    ///
    /// Never an input to recovery: the durable pointer selects, and a
    /// listing cannot. It exists so an operator can see what is taking
    /// space, and so a test can say which directories a crash left.
    pub fn images(&self) -> Result<Vec<Digest32>, StoreError> {
        let mut out = Vec::new();
        for entry in self.fs.read_dir(&self.root)? {
            let name = entry.name.as_str();
            if !entry.is_dir || !is_image_name(name) {
                continue;
            }
            if let Some(id) = unhex(name) {
                out.push(id);
            }
        }
        out.sort_by_key(|d| d.0);
        Ok(out)
    }
}

/// The start of a segment directory's name.
const SEGMENTS: &str = "history-";

/// The end of the name of the file beside a segment directory that the
/// process using it holds.
const LOCK: &str = ".lock";

/// A segment written and not yet whole under its name.
const UNNAMED: &str = ".pending";

/// A directory of segments (task-d117, step 4).
#[derive(Debug)]
struct SegmentDir {
    fs: Arc<dyn ImageFs>,
    dir: PathBuf,
    /// No other process has it meanwhile.
    _held: Held,
}

impl SegmentFiles for SegmentDir {
    /// Written whole under another name and synced, then renamed, and the
    /// directory synced: a crash leaves the segment or a file no reader
    /// takes for one, which the next attach removes.
    fn store(&self, name: &str, bytes: &[u8], over: Duration) -> io::Result<()> {
        let pending = self.dir.join(format!("{name}{UNNAMED}"));
        self.fs.write_synced_over(&pending, bytes, over)?;
        self.fs.rename(&pending, &self.dir.join(name))?;
        self.fs.sync_dir(&self.dir)
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        self.fs.file_len(&self.dir.join(name))
    }

    fn read(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.fs.read_range(&self.dir.join(name), offset, len)
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let files = self.fs.read_dir(&self.dir)?;
        Ok(files.into_iter().map(|entry| entry.name).collect())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.fs.remove_file(&self.dir.join(name))
    }
}

/// A directory of segments that is left as it is, and what a replay over it
/// cut, in memory ([`LocalCheckpointStore::leaving_segments`]).
#[derive(Debug)]
struct SegmentsLeft {
    files: SegmentDir,
    /// Read before a file of the same name, which another cut may have left.
    own: MemorySegments,
}

impl SegmentFiles for SegmentsLeft {
    fn store(&self, name: &str, bytes: &[u8], over: Duration) -> io::Result<()> {
        self.own.store(name, bytes, over)
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        match self.own.len(name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => self.files.len(name),
            own => own,
        }
    }

    fn read(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        match self.own.read(name, offset, len) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => self.files.read(name, offset, len),
            own => own,
        }
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = self.files.list()?;
        names.extend(self.own.list()?);
        names.sort();
        names.dedup();
        Ok(names)
    }

    /// Of its own alone: a file stays, whoever no longer names it.
    fn remove(&self, name: &str) -> io::Result<()> {
        match self.own.remove(name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            own => own,
        }
    }
}

/// Where a voter keeps the shared checkpoints it promised a forgetting
/// floor about (task-d27).
///
/// Its own directory, never a [`LocalCheckpointStore`]'s: that store
/// reclaims every image but the selected one, and a shared image is
/// selected by no pointer. It is kept because this voter's readiness
/// says it holds these bytes, and a promise about bytes that were
/// reclaimed is not one.
///
/// The same crash-safe order as a local image: a pending directory,
/// every file synced, the directory synced, renamed into place, the root
/// synced. A directory that exists is complete.
#[derive(Clone, Debug)]
pub struct SharedImageStore {
    root: PathBuf,
    fs: Arc<dyn ImageFs>,
}

impl SharedImageStore {
    /// Open (creating) the directory `root`, syncing its creation.
    pub fn open(root: &Path) -> Result<Self, StoreError> {
        Self::open_on(root, Arc::new(RealFs))
    }

    /// [`SharedImageStore::open`] on the file system `fs`.
    pub fn open_on(root: &Path, fs: Arc<dyn ImageFs>) -> Result<Self, StoreError> {
        open_root(fs.as_ref(), root)?;
        Ok(SharedImageStore {
            root: root.to_path_buf(),
            fs,
        })
    }

    /// Where the images live.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Verify `checkpoint` and keep it durably, named by its root.
    /// Returns the bytes written.
    ///
    /// Verified first, from the encoded chunks, so the root a readiness
    /// promises about is one computed from the bytes on disk and not only
    /// the one the exporter reported. Idempotent: an image already kept
    /// under that root is left as it is.
    pub fn keep(&self, checkpoint: &SharedCheckpointV1) -> Result<u64, StoreError> {
        let chunks = checkpoint
            .chunks
            .iter()
            .map(ChunkV1::encode)
            .collect::<Result<Vec<_>, _>>()?;
        let root =
            verify_shared(&checkpoint.manifest, &chunks).map_err(|_| StoreError::Quarantine {
                reason: "an exported shared checkpoint does not verify",
            })?;
        let manifest = checkpoint.manifest.encode()?;
        let bytes = chunks
            .iter()
            .map(|c| c.len() as u64)
            .sum::<u64>()
            .saturating_add(manifest.len() as u64);
        let image = self.root.join(hex(&root));
        if self.fs.exists(&image) {
            // An earlier keep may have stopped between its rename and the
            // root's sync, so the entry is synced before the image is
            // promised about (step 4's review).
            self.fs.sync_dir(&self.root)?;
            return Ok(bytes);
        }
        let pending = self.root.join(format!("{PENDING}{}", hex(&root)));
        if self.fs.exists(&pending) {
            self.fs.remove_dir_all(&pending)?;
        }
        self.fs.create_dir(&pending)?;
        for (chunk, encoded) in checkpoint.chunks.iter().zip(&chunks) {
            self.fs
                .write_synced(&pending.join(chunk_name(chunk.ordinal)), encoded)?;
        }
        self.fs.write_synced(&pending.join(MANIFEST), &manifest)?;
        self.fs.sync_dir(&pending)?;
        self.fs.rename(&pending, &image)?;
        self.fs.sync_dir(&self.root)?;
        Ok(bytes)
    }

    /// Whether a complete image with `root` is kept here.
    pub fn holds(&self, root: &Digest32) -> bool {
        self.fs.is_dir(&self.root.join(hex(root)))
    }

    /// Read back the image kept under `root` and verify it: every chunk
    /// its manifest names, and the root they compute.
    ///
    /// A voter that promised about this image said it holds these bytes,
    /// so an image that is missing, short, long or computes another root
    /// is [`StoreError::Quarantine`]: the loss of a promise, not an
    /// absence to start over from.
    pub fn verify(&self, root: &Digest32) -> Result<(), StoreError> {
        let dir = self.root.join(hex(root));
        if !self.fs.is_dir(&dir) {
            return Err(StoreError::Quarantine {
                reason: "the shared image a floor promise names is not present",
            });
        }
        let manifest = SharedManifestV1::decode(&read_bounded(
            self.fs.as_ref(),
            &dir.join(MANIFEST),
            MAX_MANIFEST_BYTES,
        )?)?;
        let mut chunks = Vec::with_capacity(manifest.chunks.len());
        for descriptor in &manifest.chunks {
            chunks.push(read_bounded(
                self.fs.as_ref(),
                &dir.join(chunk_name(descriptor.ordinal)),
                MAX_CHUNK_BYTES,
            )?);
        }
        match verify_shared(&manifest, &chunks) {
            Ok(computed) if computed == *root => Ok(()),
            _ => Err(StoreError::Quarantine {
                reason: "the shared image a floor promise names does not verify",
            }),
        }
    }

    /// Remove every image but those in `keep`, and any leftover pending
    /// directory. Retryable and idempotent. Returns how many directories
    /// were removed.
    ///
    /// A voter keeps what a standing promise names: its own latest one,
    /// and the activated floor's. Its older promises were superseded by
    /// higher ones, which is the only way a promise moves.
    pub fn reclaim(&self, keep: &[Digest32]) -> Result<usize, StoreError> {
        let survivors: Vec<String> = keep.iter().map(hex).collect();
        let mut removed = 0;
        for entry in self.fs.read_dir(&self.root)? {
            let name = entry.name.as_str();
            if survivors.iter().any(|s| s == name) || !entry.is_dir {
                continue;
            }
            if !name.starts_with(PENDING) && !is_image_name(name) {
                continue;
            }
            self.fs.remove_dir_all(&self.root.join(name))?;
            removed += 1;
        }
        if removed > 0 {
            self.fs.sync_dir(&self.root)?;
        }
        Ok(removed)
    }
}

/// Whether `name` is an image directory's name: 64 lowercase hex digits.
fn is_image_name(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn hex(digest: &Digest32) -> String {
    let mut out = String::with_capacity(64);
    for byte in digest.0 {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn unhex(name: &str) -> Option<Digest32> {
    if !is_image_name(name) {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in name.as_bytes().chunks(2).enumerate() {
        out[i] = u8::from_str_radix(std::str::from_utf8(chunk).ok()?, 16).ok()?;
    }
    Some(Digest32(out))
}

/// The origin a store belongs to, for callers that keep one directory
/// per incarnation.
pub fn image_belongs_to(manifest: &LocalManifestV1, origin: &RecordOrigin) -> bool {
    manifest.origin == *origin
}
