//! `LocalRecoveryCheckpointV1`: one incarnation's complete logical
//! storage at a local journal sequence (task-j04; design Sections
//! 17.16.1-17.16.4).
//!
//! It is the other artifact of Section 17.16.1, and almost the opposite
//! of [`crate::manifest::SharedCheckpointV1`]:
//!
//! | | shared | local |
//! |---|---|---|
//! | contents | common state only | *every* collection, node-private included |
//! | normalization | history and events to the replicated floor | none: it is this node's storage as it is |
//! | identity | cluster and domain | the exact `(cluster, domain, replica, incarnation)` origin |
//! | boundary | execution position and KV revision | a `LocalJournalSeq` |
//! | authority | catch-up lineage for a learner | replaces this node's own redo, through published lineage |
//!
//! The difference in contents is the whole point. A shared checkpoint
//! deliberately carries no promise, no unresolved vote and no stamp,
//! because a learner must inherit none of them. A local checkpoint is
//! what lets a replica reclaim journal prefix without forgetting an
//! obligation, so it has to carry exactly those: a promise the node made,
//! a vote it has not resolved, a payload of a command it has not
//! executed. Anything missing from it is something the node would deny
//! having done after the prefix that proved it was retired.
//!
//! Nothing here normalizes, and that is deliberate too. Two replicas of
//! one domain are not expected to produce equal local roots, so there is
//! nothing to converge; the root exists to bind an image to the pointer
//! that selects it, not to compare nodes.
//!
//! This is a same-engine lifecycle artifact. It is not a migration
//! interface, it is not an engine-conversion tool, and restoring a
//! shared or observer image cannot take its place: neither carries this
//! node's obligations.

use std::fmt;
use std::sync::Arc;

use coord_core::effect::CollectionId;
use coord_journal_api::frontier::LOCAL_CHECKPOINT_FORMAT_V1;
use coord_journal_api::record::RecordOrigin;
use coord_storage::history::{HISTORY, HistoryImageV1, SegmentName, SegmentStore};
use coord_storage::journaled::RecoveryImage;
use coord_storage::lowering::{DurableMeta, ExecutionFrontier};
use coord_store_api::engine::{EngineError, OrderedRead, ScanRequest};
use coord_store_api::envelope::AppliedStamp;
use coord_store_api::registry::Collection;
use coord_store_api::seq::StoreSeq;
use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::{ConfigurationEpoch, ExecutionPosition, LocalJournalSeq};
use serde::{Deserialize, Serialize};

use crate::manifest::{
    ArtifactError, CHUNK_TARGET_BYTES, ChunkDescriptorV1, ChunkV1, CollectionSummaryV1, MAX_CHUNKS,
    MAX_MANIFEST_BYTES, MAX_ROW_KEY_BYTES, MAX_ROW_VALUE_BYTES, RowV1,
};

/// What the checkpoint was pinned at: the applied stamp and execution
/// frontier of the snapshot it was read from.
///
/// It is evidence that the image is one consistent state and not a
/// mixture, and it is what recovery checks the journal suffix against.
/// It is node-private, which is exactly why no shared artifact carries
/// it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LocalPin {
    /// Store sequence of the applied stamp.
    pub applied: StoreSeq,
    /// Digest of the applied stamp.
    pub stamp_digest: Digest32,
    /// Configuration epoch of the execution frontier.
    pub configuration: ConfigurationEpoch,
    /// Execution position the projection had applied.
    pub execution_position: ExecutionPosition,
}

/// The manifest of a local recovery checkpoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalManifestV1 {
    /// Format.
    pub format: u16,
    /// The exact incarnation whose storage this is.
    pub origin: RecordOrigin,
    /// Represented sequence `C`: every local obligation through it is
    /// inside this image.
    pub represented: LocalJournalSeq,
    /// What the image was pinned at.
    pub pin: LocalPin,
    /// One summary per collection, in identifier order (every
    /// collection appears, possibly with zero rows).
    pub collections: Vec<CollectionSummaryV1>,
    /// Chunk descriptors in ordinal order.
    pub chunks: Vec<ChunkDescriptorV1>,
    /// The segments the image's rows of executed history lie over, each
    /// durable since before the image was pinned, and the rows of theirs
    /// that are deleted (task-d117, step 4).
    pub history: HistoryImageV1,
    /// Root digest over everything above.
    pub root: Digest32,
}

impl LocalManifestV1 {
    /// The root: format, origin, represented sequence, pin, collection
    /// summaries, chunk descriptors and history. Row contents enter only through
    /// the chunk digests.
    ///
    /// Under its own hash domain, so a local root can never be mistaken
    /// for a shared one even if the two ever described the same rows.
    pub fn compute_root(&self) -> Digest32 {
        let mut parts: Vec<Vec<u8>> = vec![
            self.format.to_be_bytes().to_vec(),
            self.origin.canonical_bytes().to_vec(),
            self.represented.to_be_bytes().to_vec(),
            self.pin.applied.journal_seq().to_be_bytes().to_vec(),
            self.pin.stamp_digest.0.to_vec(),
            self.pin.configuration.to_be_bytes().to_vec(),
            self.pin.execution_position.to_be_bytes().to_vec(),
        ];
        for c in &self.collections {
            let mut part = Vec::with_capacity(18);
            part.extend_from_slice(&c.collection.to_be_bytes());
            part.extend_from_slice(&c.rows.to_be_bytes());
            part.extend_from_slice(&c.bytes.to_be_bytes());
            parts.push(part);
        }
        for d in &self.chunks {
            let mut part = Vec::with_capacity(44);
            part.extend_from_slice(&d.ordinal.to_be_bytes());
            part.extend_from_slice(&d.rows.to_be_bytes());
            part.extend_from_slice(&d.bytes.to_be_bytes());
            part.extend_from_slice(&d.digest.0);
            parts.push(part);
        }
        for s in self
            .history
            .segments
            .iter()
            .chain(&self.history.events.over.segments)
        {
            let mut part = Vec::with_capacity(20);
            part.extend_from_slice(&s.first.to_be_bytes());
            part.extend_from_slice(&s.last.to_be_bytes());
            part.extend_from_slice(&s.generation.to_be_bytes());
            parts.push(part);
        }
        for (collection, position) in &self.history.deleted {
            let mut part = Vec::with_capacity(10);
            part.extend_from_slice(&collection.to_be_bytes());
            part.extend_from_slice(&position.to_be_bytes());
            parts.push(part);
        }
        let events = &self.history.events;
        parts.push(events.from.key().to_vec());
        for revision in &events.over.deleted {
            parts.push(revision.to_be_bytes().to_vec());
        }
        // How many of each kind of part there are, so that no part of one
        // list can stand for one of another.
        let counts = [
            self.collections.len(),
            self.chunks.len(),
            self.history.segments.len(),
            self.history.deleted.len(),
            events.over.segments.len(),
            events.over.deleted.len(),
        ];
        parts.push(
            counts
                .iter()
                .flat_map(|n| (*n as u64).to_be_bytes())
                .collect(),
        );
        let refs: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
        HashDomain::LocalCheckpointRoot.digest(&refs)
    }

    /// Total rows.
    pub fn rows(&self) -> u64 {
        self.collections.iter().map(|c| c.rows).sum()
    }

    /// Portable encoding, held to [`MAX_MANIFEST_BYTES`].
    pub fn encode(&self) -> Result<Vec<u8>, ArtifactError> {
        let bytes = postcard::to_allocvec(self).map_err(|_| ArtifactError::TooLarge)?;
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(ArtifactError::TooLarge);
        }
        Ok(bytes)
    }

    /// Exact decoding with the bound checked before allocation. It does
    /// no structural verification; that is [`verify_local`].
    pub fn decode(bytes: &[u8]) -> Result<Self, ArtifactError> {
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(ArtifactError::TooLarge);
        }
        postcard::take_from_bytes::<Self>(bytes)
            .map_err(|_| ArtifactError::Malformed)
            .and_then(|(value, rest)| {
                if rest.is_empty() {
                    Ok(value)
                } else {
                    Err(ArtifactError::TrailingBytes)
                }
            })
    }

    /// Digest of the encoded manifest: what a [`CheckpointPointerV1`]
    /// names, so a pointer selects one exact manifest and not merely a
    /// directory whose name matches.
    ///
    /// [`CheckpointPointerV1`]: coord_journal_api::frontier::CheckpointPointerV1
    pub fn digest(&self) -> Result<Digest32, ArtifactError> {
        Ok(manifest_digest(&self.encode()?))
    }
}

/// A complete local checkpoint in memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalCheckpointV1 {
    /// Manifest.
    pub manifest: LocalManifestV1,
    /// Chunks in ordinal order.
    pub chunks: Vec<ChunkV1>,
}

impl LocalCheckpointV1 {
    /// What the attach rebuilds the recovery map from (task-d117, steps 2
    /// and 3; design Section 17.17, point 6): the image's protocol rows,
    /// pending payloads and retry window, at the stamp it was pinned at, which is the
    /// sequence it represents. Its executed history is the rows here over
    /// the segments the image names, which are in `segments` (step 4); an
    /// image that names some is refused without them, and one of a store
    /// that keeps its history in memory needs none.
    pub fn recovery_image(
        &self,
        segments: Option<Arc<SegmentStore>>,
    ) -> Result<RecoveryImage, LocalError> {
        let manifest = &self.manifest;
        if manifest.represented != manifest.pin.applied.journal_seq() {
            return Err(LocalError::NotAtItsPin);
        }
        let meta = DurableMeta {
            stamp: AppliedStamp::new(manifest.pin.applied, manifest.pin.stamp_digest),
            frontier: ExecutionFrontier {
                configuration: manifest.pin.configuration,
                execution_position: manifest.pin.execution_position,
            },
        };
        let rows = self
            .chunks
            .iter()
            .flat_map(|chunk| chunk.rows.iter())
            .map(|row| (CollectionId(row.collection), &row.key, &row.value))
            .filter(|(collection, key, _)| manifest.history.recovers(*collection, key));
        let image = RecoveryImage::of_rows(meta, rows)?;
        match segments {
            Some(segments) => Ok(image.keep_history_in(segments, &manifest.history)?),
            None if !manifest.history.is_over_segments() => Ok(image),
            None => Err(LocalError::History),
        }
    }
}

/// Bounds of one local export.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalLimits {
    /// Rows per engine page.
    pub page_rows: u32,
    /// Bytes per engine page (must admit the largest row).
    pub page_bytes: u32,
    /// Encoded bytes at which a chunk is closed.
    pub chunk_target_bytes: usize,
    /// Most chunks before the export is refused.
    pub max_chunks: usize,
}

impl Default for LocalLimits {
    fn default() -> Self {
        LocalLimits {
            page_rows: 1024,
            page_bytes: (MAX_ROW_KEY_BYTES + MAX_ROW_VALUE_BYTES) as u32 * 2,
            chunk_target_bytes: CHUNK_TARGET_BYTES,
            max_chunks: MAX_CHUNKS,
        }
    }
}

/// Why a local export or verification stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LocalError {
    /// The engine failed.
    Engine(EngineError),
    /// The applied stamp or execution frontier changed during the
    /// export: the view is not pinned and its rows cannot be mixed.
    ViewChanged,
    /// A row key or value exceeds the artifact bounds.
    RowTooLarge {
        /// Collection.
        collection: u16,
    },
    /// More chunks than the limit.
    TooManyChunks,
    /// The manifest does not fit what carries it.
    ManifestTooLarge,
    /// The format is not one this build reads.
    UnsupportedFormat {
        /// What the manifest says.
        format: u16,
    },
    /// The root does not match the manifest's own fields.
    RootMismatch,
    /// A chunk is missing, duplicated or out of order.
    Chunks,
    /// A chunk's bytes do not hash to its descriptor.
    ChunkDigest {
        /// Ordinal.
        ordinal: u32,
    },
    /// Descriptor counts, bounds or boundary keys disagree with the
    /// chunk.
    Descriptor {
        /// Ordinal.
        ordinal: u32,
    },
    /// Rows are not in canonical order, or a collection summary
    /// disagrees with the rows.
    Rows,
    /// A collection of the registry is missing from the summaries, or
    /// one that is not in the registry is present. A local checkpoint is
    /// complete or it is not a local checkpoint.
    Incomplete,
    /// The segments of executed history the image names leave a gap, or
    /// are not at hand to lay its rows over (task-d117, step 4).
    History,
    /// The image represents a sequence other than the stamp it was pinned
    /// at: its recovery map is at the stamp, and the records after the
    /// sequence it represents would be laid over the map twice or not at
    /// all (task-d117, step 2).
    NotAtItsPin,
}

impl fmt::Display for LocalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LocalError::Engine(e) => write!(f, "engine: {e}"),
            other => write!(f, "{other:?}"),
        }
    }
}

impl std::error::Error for LocalError {}

impl From<EngineError> for LocalError {
    fn from(e: EngineError) -> Self {
        LocalError::Engine(e)
    }
}

/// Raw bytes of the applied stamp and execution frontier rows.
type Fence = (Option<Vec<u8>>, Option<Vec<u8>>);

/// Raw bytes of the two rows that prove the view did not move.
fn fence<V: OrderedRead>(view: &V) -> Result<Fence, EngineError> {
    use coord_store_api::registry::meta_fields;
    let meta = Collection::MetaV1.id();
    Ok((
        view.get(meta, meta_fields::APPLIED_STAMP)?,
        view.get(meta, meta_fields::EXECUTION_FRONTIER)?,
    ))
}

/// Where an export's chunks go as each is sealed (task-d126): kept in
/// memory for [`export_local`], or written to the image's file as soon as
/// it is sealed by [`LocalCheckpointStore::write_streamed`], so an export
/// holds one chunk at a time.
///
/// [`LocalCheckpointStore::write_streamed`]: crate::store::LocalCheckpointStore::write_streamed
pub(crate) trait ChunkSink {
    /// What a sink's own failure is; an export's is [`LocalError`].
    type Error: From<LocalError>;

    /// `chunk`, sealed, and its encoding, from which its descriptor was
    /// just made. Called in ordinal order.
    fn sealed(&mut self, chunk: ChunkV1, encoded: &[u8]) -> Result<(), Self::Error>;
}

/// Every chunk kept, for an image produced in memory.
struct Buffered(Vec<ChunkV1>);

impl ChunkSink for Buffered {
    type Error = LocalError;

    fn sealed(&mut self, chunk: ChunkV1, _: &[u8]) -> Result<(), LocalError> {
        self.0.push(chunk);
        Ok(())
    }
}

struct Chunker<S> {
    target: usize,
    max_chunks: usize,
    current: Vec<RowV1>,
    current_bytes: usize,
    descriptors: Vec<ChunkDescriptorV1>,
    /// The buffer each chunk is encoded into to be measured and hashed,
    /// kept from one chunk to the next (task-d92).
    scratch: Vec<u8>,
    sink: S,
}

impl<S: ChunkSink> Chunker<S> {
    fn push(&mut self, row: RowV1) -> Result<(), S::Error> {
        let size = row.bytes() + 8;
        if !self.current.is_empty() && self.current_bytes + size > self.target {
            self.close()?;
        }
        self.current_bytes += size;
        self.current.push(row);
        Ok(())
    }

    fn close(&mut self) -> Result<(), S::Error> {
        if self.current.is_empty() {
            return Ok(());
        }
        if self.descriptors.len() >= self.max_chunks {
            return Err(LocalError::TooManyChunks.into());
        }
        let rows = std::mem::take(&mut self.current);
        self.current_bytes = 0;
        let ordinal = self.descriptors.len() as u32;
        let chunk = ChunkV1 { ordinal, rows };
        let encoded = chunk
            .encode_into(std::mem::take(&mut self.scratch))
            .map_err(|_| LocalError::RowTooLarge {
                collection: chunk.rows[0].collection,
            })?;
        let first = &chunk.rows[0];
        let last = &chunk.rows[chunk.rows.len() - 1];
        self.descriptors.push(ChunkDescriptorV1 {
            ordinal,
            rows: chunk.rows.len() as u32,
            bytes: encoded.len() as u32,
            first: (first.collection, first.key.clone()),
            last: (last.collection, last.key.clone()),
            digest: ChunkV1::digest_of(&encoded),
        });
        let sealed = self.sink.sealed(chunk, &encoded);
        self.scratch = encoded;
        sealed
    }
}

/// Export this incarnation's complete logical storage from `view`, which
/// must be a pinned snapshot whose materialization covers `represented`.
///
/// Every collection of the registry, every row, exactly as stored. There
/// is no filter and no normalization: a row this node holds and this
/// image omits is an obligation the node would deny having after the
/// journal prefix that proved it is reclaimed.
///
/// The caller owns the claim that `represented` is covered. This reads
/// storage and cannot see the journal; what it does is refuse to produce
/// an image from a view that moved under it, by re-reading the applied
/// stamp and execution frontier between collections.
pub fn export_local<V: OrderedRead>(
    view: &V,
    origin: RecordOrigin,
    represented: LocalJournalSeq,
    limits: &LocalLimits,
) -> Result<LocalCheckpointV1, LocalError> {
    export_local_over(
        view,
        &HistoryImageV1::default(),
        origin,
        represented,
        limits,
    )
}

/// [`export_local`] of a view whose rows of executed history and of the event
/// log lie over what `history` says
/// ([`GatedView::for_image`](coord_storage::GatedView::for_image)).
pub fn export_local_over<V: OrderedRead>(
    view: &V,
    history: &HistoryImageV1,
    origin: RecordOrigin,
    represented: LocalJournalSeq,
    limits: &LocalLimits,
) -> Result<LocalCheckpointV1, LocalError> {
    let (manifest, Buffered(chunks)) = export_into(
        view,
        history,
        origin,
        represented,
        limits,
        Buffered(Vec::new()),
    )?;
    Ok(LocalCheckpointV1 { manifest, chunks })
}

/// [`export_local`], handing each chunk to `sink` as it is sealed rather
/// than keeping it (task-d126). The rows, the chunks and the manifest are
/// the same for the same view, whatever the sink. Returns the manifest
/// and the sink; on an error, what the sink was given is no image.
///
/// `history` is what the view's rows of executed history lie over
/// ([`GatedView::for_image`](coord_storage::GatedView::for_image)): nothing
/// for a view that gives every one of them.
pub(crate) fn export_into<V: OrderedRead, S: ChunkSink>(
    view: &V,
    history: &HistoryImageV1,
    origin: RecordOrigin,
    represented: LocalJournalSeq,
    limits: &LocalLimits,
    sink: S,
) -> Result<(LocalManifestV1, S), S::Error> {
    let fence_before = fence(view).map_err(LocalError::from)?;
    let meta = DurableMeta::read(view).map_err(LocalError::from)?;
    let pin = LocalPin {
        applied: meta.stamp.store_seq(),
        stamp_digest: meta.stamp.last_batch_digest(),
        configuration: meta.frontier.configuration,
        execution_position: meta.frontier.execution_position,
    };
    let mut chunker = Chunker {
        target: limits.chunk_target_bytes.max(1),
        max_chunks: limits.max_chunks.clamp(1, MAX_CHUNKS),
        current: Vec::new(),
        current_bytes: 0,
        descriptors: Vec::new(),
        scratch: Vec::new(),
        sink,
    };
    let mut summaries = Vec::new();
    for collection in Collection::ALL {
        let (rows, bytes) = traverse(view, collection, limits, &mut chunker)?;
        summaries.push(CollectionSummaryV1 {
            collection: collection.id().0,
            rows,
            bytes,
        });
        if fence(view).map_err(LocalError::from)? != fence_before {
            return Err(LocalError::ViewChanged.into());
        }
    }
    chunker.close()?;
    let mut manifest = LocalManifestV1 {
        format: LOCAL_CHECKPOINT_FORMAT_V1,
        origin,
        represented,
        pin,
        collections: summaries,
        chunks: chunker.descriptors,
        history: history.clone(),
        root: Digest32([0; 32]),
    };
    manifest.root = manifest.compute_root();
    if manifest.encode().is_err() {
        return Err(LocalError::ManifestTooLarge.into());
    }
    Ok((manifest, chunker.sink))
}

/// Traverse one collection; returns rows and bytes included.
fn traverse<V: OrderedRead, S: ChunkSink>(
    view: &V,
    collection: Collection,
    limits: &LocalLimits,
    chunker: &mut Chunker<S>,
) -> Result<(u64, u64), S::Error> {
    let id = collection.id();
    let mut request = ScanRequest::all(limits.page_rows, limits.page_bytes);
    let mut rows = 0u64;
    let mut bytes = 0u64;
    loop {
        let page = view.scan_page(id, &request).map_err(LocalError::from)?;
        let resume = page.rows.last().map(|last| last.key.clone());
        // The page is ours, so its rows move into the image rather than
        // being copied (task-d92).
        for engine_row in page.rows {
            if engine_row.key.len() > MAX_ROW_KEY_BYTES
                || engine_row.value.len() > MAX_ROW_VALUE_BYTES
            {
                return Err(LocalError::RowTooLarge { collection: id.0 }.into());
            }
            let row = RowV1 {
                collection: id.0,
                key: engine_row.key,
                value: engine_row.value,
            };
            rows += 1;
            bytes += row.bytes() as u64;
            chunker.push(row)?;
        }
        if page.exhausted {
            return Ok((rows, bytes));
        }
        match resume {
            Some(last) => request.resume_after = Some(last),
            None => {
                return Err(LocalError::from(EngineError::new(
                    coord_store_api::engine::ErrorClass::Corrupt,
                    "empty non-exhausted page",
                ))
                .into());
            }
        }
    }
}

/// Verify a local checkpoint against its own manifest, so nothing is
/// installed on the strength of bytes alone.
///
/// It recomputes the root and every chunk digest, and checks format,
/// completeness (every registry collection summarized), chunk order and
/// uniqueness, descriptor agreement, row order and per-collection counts.
/// It deliberately checks nothing about the *node*: whether this image
/// belongs to this incarnation is the pointer's question, not the
/// artifact's.
pub fn verify_local(checkpoint: &LocalCheckpointV1) -> Result<(), LocalError> {
    verify_local_each(checkpoint, |_, _| Ok(()))
}

/// [`verify_local`], handing each chunk's encoding to `each` once that
/// chunk has verified, so a caller that writes the image encodes every
/// chunk once (task-d92). `each` is called in ordinal order; the checks
/// that span chunks (row order across them and the collections' counts)
/// finish after the last call, so nothing `each` did is evidence of a
/// valid image until this returns `Ok`.
pub(crate) fn verify_local_each<E: From<LocalError>>(
    checkpoint: &LocalCheckpointV1,
    mut each: impl FnMut(&ChunkV1, &[u8]) -> Result<(), E>,
) -> Result<(), E> {
    let manifest = &checkpoint.manifest;
    check_manifest(manifest, checkpoint.chunks.len())?;
    let mut checks = ChunkChecks::new();
    let mut scratch = Vec::new();
    for (index, chunk) in checkpoint.chunks.iter().enumerate() {
        let descriptor = &manifest.chunks[index];
        let encoded = chunk
            .encode_into(std::mem::take(&mut scratch))
            .map_err(|_| LocalError::Descriptor {
                ordinal: index as u32,
            })?;
        checks.chunk(chunk, &encoded, descriptor)?;
        each(chunk, &encoded)?;
        scratch = encoded;
    }
    checks.finish(manifest)?;
    Ok(())
}

/// The checks on a manifest that need no chunk: its format, its root, a
/// summary for every collection of the registry in identifier order,
/// and as many descriptors as `chunks`.
pub(crate) fn check_manifest(manifest: &LocalManifestV1, chunks: usize) -> Result<(), LocalError> {
    if manifest.format != LOCAL_CHECKPOINT_FORMAT_V1 {
        return Err(LocalError::UnsupportedFormat {
            format: manifest.format,
        });
    }
    if manifest.root != manifest.compute_root() {
        return Err(LocalError::RootMismatch);
    }
    // Complete, or it is not a local checkpoint: every collection of the
    // registry appears exactly once, in identifier order.
    let present = manifest.collections.iter().map(|c| c.collection);
    if !present.eq(Collection::ALL.iter().map(|c| c.id().0)) {
        return Err(LocalError::Incomplete);
    }
    if manifest.chunks.len() != chunks {
        return Err(LocalError::Chunks);
    }
    // A run of segments with no gap, and tombstones of history alone.
    let history = &manifest.history;
    let run = |segments: &[SegmentName]| {
        segments.iter().all(|s| 0 < s.first && s.first <= s.last)
            && segments
                .windows(2)
                .all(|two| two[0].last.checked_add(1) == Some(two[1].first))
    };
    let ours = |id: u16| HISTORY.iter().any(|c| c.id().0 == id);
    if !run(&history.segments)
        || !run(&history.events.over.segments)
        || !history.deleted.iter().all(|(id, _)| ours(*id))
    {
        return Err(LocalError::History);
    }
    Ok(())
}

/// The checks that run chunk by chunk, in ordinal order: each chunk's
/// ordinal, its agreement with its descriptor, its rows' order (across
/// chunks too), and the per-collection counts [`ChunkChecks::finish`]
/// compares with the manifest. An image written as it is exported runs
/// them on each chunk as it is sealed (task-d126), holding one chunk.
pub(crate) struct ChunkChecks {
    expected: Vec<u16>,
    counted: Vec<(u64, u64)>,
    previous: Option<(u16, Vec<u8>)>,
    next: u32,
}

impl ChunkChecks {
    pub(crate) fn new() -> Self {
        let expected: Vec<u16> = Collection::ALL.iter().map(|c| c.id().0).collect();
        ChunkChecks {
            counted: vec![(0, 0); expected.len()],
            expected,
            previous: None,
            next: 0,
        }
    }

    /// `chunk` against the descriptor the manifest gives it and the
    /// encoding it was hashed from.
    pub(crate) fn chunk(
        &mut self,
        chunk: &ChunkV1,
        encoded: &[u8],
        descriptor: &ChunkDescriptorV1,
    ) -> Result<(), LocalError> {
        let ordinal = self.next;
        if chunk.ordinal != ordinal || descriptor.ordinal != ordinal {
            return Err(LocalError::Chunks);
        }
        let (Some(first), Some(last)) = (chunk.rows.first(), chunk.rows.last()) else {
            return Err(LocalError::Descriptor { ordinal });
        };
        if ChunkV1::digest_of(encoded) != descriptor.digest {
            return Err(LocalError::ChunkDigest { ordinal });
        }
        if encoded.len() as u32 != descriptor.bytes
            || chunk.rows.len() as u32 != descriptor.rows
            || (first.collection, first.key.as_slice())
                != (descriptor.first.0, descriptor.first.1.as_slice())
            || (last.collection, last.key.as_slice())
                != (descriptor.last.0, descriptor.last.1.as_slice())
        {
            return Err(LocalError::Descriptor { ordinal });
        }
        self.sealed(chunk)
    }

    /// `chunk`'s ordinal and rows alone: for a chunk whose descriptor was
    /// made from its own encoding just now, which agrees by construction.
    pub(crate) fn sealed(&mut self, chunk: &ChunkV1) -> Result<(), LocalError> {
        if chunk.ordinal != self.next {
            return Err(LocalError::Chunks);
        }
        let Some(last) = chunk.rows.last() else {
            return Err(LocalError::Descriptor { ordinal: self.next });
        };
        let mut previous = self.previous.as_ref().map(|(c, k)| (*c, k.as_slice()));
        for row in &chunk.rows {
            let here = (row.collection, row.key.as_slice());
            if previous.is_some_and(|p| p >= here) {
                return Err(LocalError::Rows);
            }
            let Some(slot) = self.expected.iter().position(|c| *c == row.collection) else {
                return Err(LocalError::Rows);
            };
            self.counted[slot].0 += 1;
            self.counted[slot].1 += row.bytes() as u64;
            previous = Some(here);
        }
        self.previous = Some((last.collection, last.key.clone()));
        self.next += 1;
        Ok(())
    }

    /// After the last chunk: every descriptor met, and the counts are the
    /// manifest's summaries.
    pub(crate) fn finish(&self, manifest: &LocalManifestV1) -> Result<(), LocalError> {
        if self.next as usize != manifest.chunks.len() {
            return Err(LocalError::Chunks);
        }
        for (summary, (rows, bytes)) in manifest.collections.iter().zip(&self.counted) {
            if summary.rows != *rows || summary.bytes != *bytes {
                return Err(LocalError::Rows);
            }
        }
        Ok(())
    }
}

/// The digest of an encoded manifest, computed from the bytes rather
/// than from a decoded value: a reader checks what it read against the
/// pointer before it trusts the decode.
pub fn manifest_digest(encoded: &[u8]) -> Digest32 {
    HashDomain::LocalCheckpointRoot.digest(&[encoded])
}

/// Why a local image could not be installed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstallLocalError {
    /// The image does not verify.
    Invalid(LocalError),
    /// The target generation is not empty. A local image is the whole of
    /// this node's storage, so it is installed into a fresh generation
    /// and never merged into one that already holds rows.
    NotEmpty {
        /// First collection found non-empty.
        collection: u16,
    },
    /// The image belongs to another incarnation.
    ForeignOrigin,
    /// A row names a collection the registry does not have.
    ForeignCollection {
        /// Collection.
        collection: u16,
    },
    /// The engine failed.
    Engine(EngineError),
    /// A durable transaction did not commit.
    Commit(coord_store_api::engine::CommitFailure),
}

impl fmt::Display for InstallLocalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InstallLocalError::Engine(e) => write!(f, "engine: {e}"),
            InstallLocalError::Invalid(e) => write!(f, "invalid local checkpoint: {e}"),
            other => write!(f, "{other:?}"),
        }
    }
}

impl std::error::Error for InstallLocalError {}

impl From<EngineError> for InstallLocalError {
    fn from(e: EngineError) -> Self {
        InstallLocalError::Engine(e)
    }
}

/// Bounds of one local install.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstallLocalLimits {
    /// Rows per durable transaction.
    pub rows_per_commit: u32,
    /// Bytes per durable transaction.
    pub bytes_per_commit: usize,
}

impl Default for InstallLocalLimits {
    fn default() -> Self {
        InstallLocalLimits {
            rows_per_commit: 4096,
            bytes_per_commit: 4 * 1024 * 1024,
        }
    }
}

/// Whether a target's metadata row `key = staged` may stand before an
/// install of an image whose row under `key` is `image`: an identity row
/// the image holds as it is, or an incarnation the image's is at or
/// below.
fn identity_row_admitted(key: &[u8], staged: &[u8], image: Option<&[u8]>) -> bool {
    use coord_store_api::registry::meta_fields;
    use coord_types::ReplicaIncarnation;
    // The store format too (task-d113): an image of another layout is not
    // installed into a generation of this one.
    const IDENTITY: [&[u8]; 7] = [
        meta_fields::CLUSTER_ID,
        meta_fields::DOMAIN_ID,
        meta_fields::REPLICA_ID,
        meta_fields::INCARNATION,
        meta_fields::ENGINE,
        meta_fields::PROFILE,
        meta_fields::FORMAT_VERSION,
    ];
    let Some(image) = image else { return false };
    if !IDENTITY.contains(&key) {
        return false;
    }
    if key != meta_fields::INCARNATION {
        return image == staged;
    }
    match (
        ReplicaIncarnation::from_be_slice(image),
        ReplicaIncarnation::from_be_slice(staged),
    ) {
        (Ok(image), Ok(staged)) => image <= staged,
        _ => false,
    }
}

/// Write a verified local image into an empty generation, restoring this
/// incarnation's storage as it was at the represented sequence.
///
/// Unlike [`crate::install::install_shared`] this writes the node's own
/// identity and the stamp it was pinned at, because it is the same node's
/// own state and not a donor's. Its promises and unresolved votes
/// (`protocol_v1`, and `pending_payload_v1`) and its retry window
/// (`retry_v1`, `retry_floor_v1`) are not written: since task-d117's
/// steps 2 and 3 they live in the recovery map, not the projection,
/// and come back only through an attach with this image's
/// [`LocalCheckpointV1::recovery_image`]
/// (`JournaledStore::attach_with_image`). An attach without it starts the
/// map empty at zero and is refused against a retired prefix. The stamp
/// comes back with the rest, so the generation is already at `C` and that
/// attach replays `(C, J]` onto it.
///
/// The count returned is of the rows written: the manifest's rows less
/// the collections the map holds.
///
/// `origin` is this node's, and an image of another incarnation is
/// refused: a local checkpoint is not a migration interface, and
/// installing someone else's obligations would be inheriting them.
pub fn install_local<E: coord_store_api::engine::LocalEngine>(
    engine: &mut E,
    checkpoint: &LocalCheckpointV1,
    origin: &RecordOrigin,
    limits: &InstallLocalLimits,
) -> Result<u64, InstallLocalError> {
    use coord_store_api::engine::{CollectionId, SnapshotSource, WriteTxn};

    verify_local(checkpoint).map_err(InstallLocalError::Invalid)?;
    if checkpoint.manifest.origin != *origin {
        return Err(InstallLocalError::ForeignOrigin);
    }
    {
        let view = engine.reader().snapshot()?;
        for collection in Collection::ALL {
            if collection == Collection::MetaV1 {
                continue;
            }
            // One row, and room for it: a byte budget too small to
            // return the first row would report every collection empty
            // and make this check say nothing at all.
            let request = ScanRequest::all(1, (MAX_ROW_KEY_BYTES + MAX_ROW_VALUE_BYTES) as u32);
            if !view.scan_page(collection.id(), &request)?.rows.is_empty() {
                return Err(InstallLocalError::NotEmpty {
                    collection: collection.id().0,
                });
            }
        }
        // A staged generation carries its own identity record (task-j06
        // reinstalls into one). Those six rows, and only those, are
        // admitted where the image holds the same: any other metadata --
        // a stamp above all -- is a target that is not empty. The
        // incarnation is the one row that may differ, by the rule a
        // selected generation is opened under: an adoption (task-58)
        // advances the manifest alone, so this node's projection, and
        // every image published from it since, records the incarnation
        // it was created under, at or below the one a reinstall stages
        // with. The install writes the image's row back, which that
        // same rule admits.
        let meta = Collection::MetaV1.id();
        let image: std::collections::BTreeMap<&[u8], &[u8]> = checkpoint
            .chunks
            .iter()
            .flat_map(|chunk| chunk.rows.iter())
            .filter(|row| row.collection == meta.0)
            .map(|row| (row.key.as_slice(), row.value.as_slice()))
            .collect();
        let mut resume_after = None;
        loop {
            let page = view.scan_page(
                meta,
                &ScanRequest {
                    resume_after: resume_after.clone(),
                    ..ScanRequest::all(64, 1 << 20)
                },
            )?;
            for row in &page.rows {
                if !identity_row_admitted(
                    row.key.as_slice(),
                    &row.value,
                    image.get(row.key.as_slice()).copied(),
                ) {
                    return Err(InstallLocalError::NotEmpty { collection: meta.0 });
                }
            }
            match page.rows.last() {
                Some(last) if !page.exhausted => resume_after = Some(last.key.clone()),
                _ => break,
            }
        }
    }
    let mut rows = 0u64;
    let mut pending_rows = 0u32;
    let mut pending_bytes = 0usize;
    let mut txn = engine.begin_write()?;
    let history = &checkpoint.manifest.history;
    for chunk in &checkpoint.chunks {
        for row in &chunk.rows {
            let collection = Collection::from_id(CollectionId(row.collection)).ok_or(
                InstallLocalError::ForeignCollection {
                    collection: row.collection,
                },
            )?;
            // The protocol rows, pending payloads and retry window are
            // the recovery map's, which the attach rebuilds from the
            // image: the projection holds none (task-d117, steps 2, 3).
            // Nor any event row from where the event log begins on (step 4).
            if !history.installs(collection.id(), &row.key) {
                continue;
            }
            txn.put(collection.id(), &row.key, &row.value)?;
            rows += 1;
            pending_rows += 1;
            pending_bytes += row.bytes();
            if pending_rows >= limits.rows_per_commit.max(1)
                || pending_bytes >= limits.bytes_per_commit.max(1)
            {
                txn.commit_durable().map_err(InstallLocalError::Commit)?;
                pending_rows = 0;
                pending_bytes = 0;
                txn = engine.begin_write()?;
            }
        }
    }
    // The last transaction is always committed, even when empty: an
    // image of nothing is still an installed image, and the caller must
    // not have to tell "no rows" from "not written".
    txn.commit_durable().map_err(InstallLocalError::Commit)?;
    Ok(rows)
}
