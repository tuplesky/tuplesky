//! Canonical export from one pinned view (design Sections 17.6, 17.12).
//!
//! The traversal reads the common collections of the registry in
//! identifier order, each in unsigned key order through bounded pages, and
//! decides per row whether it is common state at the boundary:
//!
//! * `payload_v1` and `execution_v1`: keyed by position (task-d113, step
//!   2), every row at or below the boundary; `payload_v1` holds executed
//!   commands' payloads only (an unexecuted payload is pending in the
//!   node-private `pending_payload_v1`, post-boundary evidence the donor
//!   supplies separately). The payload of a command that a frame ballot
//!   decided (TIP-0003) is in a row of the frame log instead. That log is
//!   the voter's own, the payload is not: the artifact has it as the
//!   `payload_v1` row it would be. So voters that executed the same
//!   commands give the same artifact, whichever ballots each of them
//!   learned the decisions in, and who installs it needs no log;
//! * `events_v1`: every revision at or above the floor and, below it,
//!   each key's newest put at or below the floor (task-d105: the version a
//!   read at the floor finds, which the key index is rebuilt from);
//! * every other common collection: every row.
//!
//! Rows past the boundary (an executed or retry record above the
//! execution position, a KV revision above the frontier) are an error, and
//! the applied stamp and execution frontier are re-read between
//! collections so a view that moved is refused, never mixed.
//!
//! The export also refuses to return a checkpoint whose manifest outgrows
//! the single snapshot frame that carries it
//! ([`crate::manifest::MAX_MANIFEST_BYTES`]): a
//! successful export is one that can actually be transmitted.

use std::collections::VecDeque;
use std::fmt;
use std::time::Instant;

use coord_consensus::frames::wire::LogEntry;
use coord_consensus::rows::encode_payload;
use coord_storage::codecs;
use coord_storage::lowering::DurableMeta;
use coord_storage::protocol::FrameLogs;
use coord_store_api::engine::{EngineError, ErrorClass, OrderedRead, ScanRequest};
use coord_store_api::registry::{Collection, meta_fields};
use coord_types::ids::{ClusterId, DomainId, ExecutionPosition, KvRevision};

use crate::maintain::Bounded;
use crate::manifest::{
    CHUNK_TARGET_BYTES, CheckpointBoundary, ChunkDescriptorV1, ChunkV1, CollectionSummaryV1,
    MAX_CHUNKS, MAX_ROW_KEY_BYTES, MAX_ROW_VALUE_BYTES, RowV1, SHARED_CHECKPOINT_FORMAT_V1,
    SharedCheckpointV1, SharedManifestV1,
};

/// The identity the exporting domain binds into the manifest. No node
/// identity, incarnation or boot is ever part of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointOrigin {
    /// Cluster/restore identity.
    pub cluster: ClusterId,
    /// Domain.
    pub domain: DomainId,
}

/// Bounds of one export.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExportLimits {
    /// Rows per engine page.
    pub page_rows: u32,
    /// Bytes per engine page (must admit the largest row).
    pub page_bytes: u32,
    /// Encoded bytes at which a chunk is closed.
    pub chunk_target_bytes: usize,
    /// Most chunks before the export is refused, clamped to
    /// [`MAX_CHUNKS`].
    pub max_chunks: usize,
}

impl Default for ExportLimits {
    fn default() -> Self {
        ExportLimits {
            page_rows: 1024,
            page_bytes: (MAX_ROW_KEY_BYTES + MAX_ROW_VALUE_BYTES) as u32 * 2,
            chunk_target_bytes: CHUNK_TARGET_BYTES,
            max_chunks: MAX_CHUNKS,
        }
    }
}

/// Why an export stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExportError {
    /// The engine failed.
    Engine(EngineError),
    /// The applied stamp or execution frontier changed during the export:
    /// the view is not pinned and its rows cannot be mixed.
    ViewChanged,
    /// A row lies beyond the closed boundary.
    BeyondBoundary {
        /// Collection.
        collection: u16,
    },
    /// A row key or value exceeds the artifact bounds.
    RowTooLarge {
        /// Collection.
        collection: u16,
    },
    /// A row of a collection the exporter decodes did not decode.
    Corrupt {
        /// Collection.
        collection: u16,
    },
    /// More chunks than the limit.
    TooManyChunks,
    /// The accumulated manifest does not fit the one snapshot frame that
    /// carries it. The rows are fine; there are more chunk descriptors, or
    /// longer boundary keys, than the artifact supports.
    ManifestTooLarge,
}

impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExportError::Engine(e) => write!(f, "engine: {e}"),
            other => write!(f, "{other:?}"),
        }
    }
}

impl std::error::Error for ExportError {}

impl From<EngineError> for ExportError {
    fn from(e: EngineError) -> Self {
        ExportError::Engine(e)
    }
}

/// Raw bytes of the applied stamp and execution frontier rows.
type Fence = (Option<Vec<u8>>, Option<Vec<u8>>);

/// Raw bytes of the two rows that prove the view did not move.
fn fence<V: OrderedRead>(view: &V) -> Result<Fence, EngineError> {
    let meta = Collection::MetaV1.id();
    Ok((
        view.get(meta, meta_fields::APPLIED_STAMP)?,
        view.get(meta, meta_fields::EXECUTION_FRONTIER)?,
    ))
}

struct ChunkWriter {
    target: usize,
    max_chunks: usize,
    /// Whether closed chunks are kept, or only described (a root alone).
    keep: bool,
    current: Vec<RowV1>,
    current_bytes: usize,
    chunks: Vec<ChunkV1>,
    descriptors: Vec<ChunkDescriptorV1>,
}

impl ChunkWriter {
    fn push(&mut self, row: RowV1) -> Result<(), ExportError> {
        let size = row.bytes() + 8;
        if !self.current.is_empty() && self.current_bytes + size > self.target {
            self.close()?;
        }
        self.current_bytes += size;
        self.current.push(row);
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExportError> {
        if self.current.is_empty() {
            return Ok(());
        }
        if self.descriptors.len() >= self.max_chunks {
            return Err(ExportError::TooManyChunks);
        }
        let rows = std::mem::take(&mut self.current);
        self.current_bytes = 0;
        let ordinal =
            u32::try_from(self.descriptors.len()).map_err(|_| ExportError::TooManyChunks)?;
        let chunk = ChunkV1 { ordinal, rows };
        let encoded = chunk.encode().map_err(|_| ExportError::RowTooLarge {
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
        if self.keep {
            self.chunks.push(chunk);
        }
        Ok(())
    }
}

fn corrupt(collection: Collection) -> ExportError {
    ExportError::Corrupt {
        collection: collection.id().0,
    }
}

fn beyond(collection: Collection) -> ExportError {
    ExportError::BeyondBoundary {
        collection: collection.id().0,
    }
}

/// The payloads of executed commands that `payload_v1` has no row for, since the rows of a
/// frame log have them (TIP-0003), as the rows of `payload_v1` that they would be. They are
/// read in position order, a row of the log at a time.
struct Logged {
    logs: FrameLogs,
    /// How far it has read.
    through: ExecutionPosition,
    rows: VecDeque<RowV1>,
}

impl Logged {
    fn new<V: OrderedRead>(view: &V) -> Result<Self, EngineError> {
        let logs = FrameLogs::read(view)?;
        // Every command up to there has its row.
        let through = logs.start().unwrap_or(ExecutionPosition::ZERO);
        Ok(Logged {
            logs,
            through,
            rows: VecDeque::new(),
        })
    }

    /// `payload_v1` has the payload at `position`, and what is before it was asked for.
    fn pass(&mut self, position: ExecutionPosition) {
        self.through = self.through.max(position);
    }

    /// The next one, if there is one through `last`.
    fn next<V: OrderedRead>(
        &mut self,
        view: &V,
        last: ExecutionPosition,
    ) -> Result<Option<RowV1>, EngineError> {
        while self.rows.is_empty() && self.logs.start().is_some() && self.through < last {
            let found = self.logs.executed(view, self.through, last)?;
            let Some((through, _)) = found.last() else {
                return Err(EngineError::new(
                    ErrorClass::Corrupt,
                    "a position with no executed row",
                ));
            };
            self.through = *through;
            for (position, entry) in found {
                // Decided as nothing, it has no payload.
                if let Some(LogEntry::Command(payload)) = entry {
                    self.rows.push_back(RowV1 {
                        collection: Collection::PayloadV1.id().0,
                        key: codecs::position_key(position).to_vec(),
                        value: encode_payload(&payload)?,
                    });
                }
            }
        }
        Ok(self.rows.pop_front())
    }

    /// Adds the bytes of those through `last` to `bytes`, until it is above `stop_above`.
    fn count<V: OrderedRead>(
        &mut self,
        view: &V,
        last: ExecutionPosition,
        stop_above: u64,
        bytes: &mut u64,
    ) -> Result<(), EngineError> {
        while *bytes <= stop_above
            && let Some(row) = self.next(view, last)?
        {
            *bytes += row.bytes() as u64;
        }
        Ok(())
    }
}

/// The key and value bytes of every row in the collections an export
/// reads, counted until they pass `stop_above`: a result above it is how
/// far the count got, not the whole.
///
/// Every row counts, and with them the payloads that only a frame log has, so
/// the count is never less than what an export of the same view would carry;
/// stopping early bounds its cost by `stop_above` rather than by the state.
pub fn common_state_bytes<V: OrderedRead>(
    view: &V,
    stop_above: u64,
    limits: &ExportLimits,
) -> Result<u64, ExportError> {
    let mut bytes = 0u64;
    let mut logged = Logged::new(view)?;
    let executed = match logged.logs.start() {
        Some(_) => DurableMeta::read(view)?.frontier.execution_position,
        None => ExecutionPosition::ZERO,
    };
    for collection in Collection::ALL {
        if !collection.in_common_hash() {
            continue;
        }
        let mut request = ScanRequest::all(limits.page_rows, limits.page_bytes);
        loop {
            let page = view.scan_page(collection.id(), &request)?;
            for row in &page.rows {
                bytes += (row.key.len() + row.value.len()) as u64;
                if collection == Collection::PayloadV1 && executed > ExecutionPosition::ZERO {
                    // What it has itself isn't looked for in a log.
                    let position =
                        codecs::position_of(&row.key).map_err(|_| corrupt(collection))?;
                    let before = position.get().saturating_sub(1).min(executed.get());
                    let before = ExecutionPosition::new(before).map_err(|_| corrupt(collection))?;
                    logged.count(view, before, stop_above, &mut bytes)?;
                    logged.pass(position);
                }
            }
            if bytes > stop_above {
                return Ok(bytes);
            }
            match page.rows.last() {
                Some(last) if !page.exhausted => request.resume_after = Some(last.key.clone()),
                _ => break,
            }
        }
    }
    logged.count(view, executed, stop_above, &mut bytes)?;
    Ok(bytes)
}

/// Export the common state of `view` at its closed boundary.
pub fn export_shared<V: OrderedRead>(
    view: &V,
    origin: CheckpointOrigin,
    limits: &ExportLimits,
) -> Result<SharedCheckpointV1, ExportError> {
    let max_chunks = limits.max_chunks.clamp(1, MAX_CHUNKS);
    let checkpoint = walk(view, origin, limits, max_chunks, true)?;
    // The manifest is carried whole in one snapshot frame, so an export
    // whose descriptors outgrow that frame has not succeeded: it would
    // hand back an artifact that verifies and cannot be sent. Chunk count
    // alone cannot decide this, because each descriptor also carries the
    // chunk's first and last key, so the encoded manifest is measured.
    if checkpoint.manifest.encode().is_err() {
        return Err(ExportError::ManifestTooLarge);
    }
    Ok(checkpoint)
}

/// The digest of a domain's common state at one position (task-d152).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateRoot {
    /// The boundary the state is closed at.
    pub boundary: CheckpointBoundary,
    /// Rows the root covers.
    pub rows: u64,
    /// The root a shared checkpoint of the same view has.
    pub root: coord_types::identity::Digest32,
}

/// The root [`export_shared`] would give `view`'s common state, without
/// keeping the state: one chunk's rows are held at a time, and neither the
/// chunk count nor the manifest's frame bounds it, since nothing is sent.
/// What grows with the state is a descriptor a chunk and, above a retention
/// floor of zero, the export's index of the versions at or below the floor.
///
/// Replicas that executed the same commands have equal roots at equal
/// boundaries. Roots at different boundaries say nothing about each other.
/// A read after `deadline` fails, so the walk ends within a page of it and
/// the view is not held longer.
pub fn state_root<V: OrderedRead>(
    view: &V,
    origin: CheckpointOrigin,
    limits: &ExportLimits,
    deadline: Option<Instant>,
) -> Result<StateRoot, ExportError> {
    let bounded = Bounded::new(view, deadline);
    let manifest = walk(&bounded, origin, limits, usize::MAX, false)?.manifest;
    Ok(StateRoot {
        boundary: manifest.boundary,
        rows: manifest.rows(),
        root: manifest.root,
    })
}

/// The traversal both share: every common row in canonical order, chunked
/// and described, the chunks themselves only where `keep`.
fn walk<V: OrderedRead>(
    view: &V,
    origin: CheckpointOrigin,
    limits: &ExportLimits,
    max_chunks: usize,
    keep: bool,
) -> Result<SharedCheckpointV1, ExportError> {
    let fence_before = fence(view)?;
    let meta = DurableMeta::read(view)?;
    let boundary = CheckpointBoundary {
        execution_position: meta.frontier.execution_position,
        kv_revision: codecs::read_kv_revision(view)?,
        retention_floor: codecs::read_retention_floor(view)?,
        lease_authority: codecs::read_lease_authority(view)?,
    };
    let mut writer = ChunkWriter {
        target: limits.chunk_target_bytes.max(1),
        max_chunks,
        keep,
        current: Vec::new(),
        current_bytes: 0,
        chunks: Vec::new(),
        descriptors: Vec::new(),
    };
    let mut summaries = Vec::new();
    for collection in Collection::ALL {
        if !collection.in_common_hash() {
            continue;
        }
        let (rows, bytes) = traverse(view, collection, &boundary, limits, &mut writer)?;
        summaries.push(CollectionSummaryV1 {
            collection: collection.id().0,
            rows,
            bytes,
        });
        if fence(view)? != fence_before {
            return Err(ExportError::ViewChanged);
        }
    }
    writer.close()?;
    let mut manifest = SharedManifestV1 {
        format: SHARED_CHECKPOINT_FORMAT_V1,
        cluster: origin.cluster,
        domain: origin.domain,
        configuration: meta.frontier.configuration,
        boundary,
        collections: summaries,
        chunks: writer.descriptors,
        root: coord_types::identity::Digest32([0; 32]),
    };
    manifest.root = manifest.compute_root();
    Ok(SharedCheckpointV1 {
        manifest,
        chunks: writer.chunks,
    })
}

/// Traverse one collection; returns rows and bytes included.
fn traverse<V: OrderedRead>(
    view: &V,
    collection: Collection,
    boundary: &CheckpointBoundary,
    limits: &ExportLimits,
    writer: &mut ChunkWriter,
) -> Result<(u64, u64), ExportError> {
    let id = collection.id();
    let mut request = ScanRequest::all(limits.page_rows, limits.page_bytes);
    // Below the floor, the event rows kept are each key's newest put at or
    // below it (task-d105): found through a key index of this view's own
    // event rows at or below the floor, built once for the traversal. A row
    // that does not decode there is the same corruption the traversal
    // reports for it.
    let index = if collection == Collection::EventsV1 {
        Some(
            coord_storage::kv_index::KvIndex::build_at_or_below(view, boundary.retention_floor)
                .map_err(|e| match e.class {
                    ErrorClass::Corrupt => corrupt(collection),
                    _ => ExportError::Engine(e),
                })?,
        )
    } else {
        None
    };
    let mut logged = match collection {
        Collection::PayloadV1 => Some(Logged::new(view)?),
        _ => None,
    };
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut include = |row: RowV1, writer: &mut ChunkWriter| -> Result<(), ExportError> {
        if row.key.len() > MAX_ROW_KEY_BYTES || row.value.len() > MAX_ROW_VALUE_BYTES {
            return Err(ExportError::RowTooLarge { collection: id.0 });
        }
        rows += 1;
        bytes += row.bytes() as u64;
        writer.push(row)
    };
    loop {
        let page = view.scan_page(id, &request)?;
        for engine_row in &page.rows {
            if engine_row.key.len() > MAX_ROW_KEY_BYTES
                || engine_row.value.len() > MAX_ROW_VALUE_BYTES
            {
                return Err(ExportError::RowTooLarge { collection: id.0 });
            }
            let row = RowV1 {
                collection: id.0,
                key: engine_row.key.clone(),
                value: engine_row.value.clone(),
            };
            match collection {
                // Keyed by position since task-d113's step 2, and only an
                // executed command's: a payload not yet executed is pending
                // in the node-private `pending_payload_v1`.
                Collection::PayloadV1 => {
                    let position =
                        codecs::position_of(&row.key).map_err(|_| corrupt(collection))?;
                    if position > boundary.execution_position {
                        return Err(beyond(collection));
                    }
                    if let Some(logged) = &mut logged {
                        let before = position.get().saturating_sub(1);
                        let before =
                            ExecutionPosition::new(before).map_err(|_| corrupt(collection))?;
                        while let Some(row) = logged.next(view, before)? {
                            include(row, writer)?;
                        }
                        logged.pass(position);
                    }
                    include(row, writer)?;
                }
                Collection::ExecutionV1 => {
                    let position =
                        codecs::position_of(&row.key).map_err(|_| corrupt(collection))?;
                    let record = codecs::decode_execution(&row.value)
                        .map_err(|_| corrupt(collection))?
                        .executed;
                    if record.position != position {
                        return Err(corrupt(collection));
                    }
                    if record.position > boundary.execution_position {
                        return Err(beyond(collection));
                    }
                    if record.revision.is_some_and(|r| r > boundary.kv_revision) {
                        return Err(beyond(collection));
                    }
                    include(row, writer)?;
                }
                Collection::RetryV1 => {
                    let record =
                        codecs::decode_retry(&row.value).map_err(|_| corrupt(collection))?;
                    if record.position > boundary.execution_position {
                        return Err(beyond(collection));
                    }
                    // A retained response refers to the KV revision its
                    // command produced; one above the frontier would be
                    // restored as a cached answer about state the snapshot
                    // does not contain, so it is beyond the boundary
                    // exactly as an executed record with that revision is.
                    if record.revision.is_some_and(|r| r > boundary.kv_revision) {
                        return Err(beyond(collection));
                    }
                    include(row, writer)?;
                }
                Collection::KvCurrentV1 => {
                    let entry =
                        codecs::decode_current(&row.value).map_err(|_| corrupt(collection))?;
                    if entry.mod_revision > boundary.kv_revision {
                        return Err(beyond(collection));
                    }
                    include(row, writer)?;
                }
                Collection::EventsV1 => {
                    let (revision, _) =
                        codecs::decode_event_key(&row.key).map_err(|_| corrupt(collection))?;
                    if revision > boundary.kv_revision {
                        return Err(beyond(collection));
                    }
                    let kept = revision >= boundary.retention_floor
                        || revision == KvRevision::ZERO
                        || index
                            .as_ref()
                            .expect("built for events")
                            .keeps_below_floor(&row.key, &row.value, boundary.retention_floor)
                            .map_err(|_| corrupt(collection))?;
                    if kept {
                        include(row, writer)?;
                    }
                }
                _ => include(row, writer)?,
            }
        }
        if page.exhausted {
            break;
        }
        match page.rows.last() {
            Some(last) => request.resume_after = Some(last.key.clone()),
            None => {
                return Err(EngineError::new(
                    coord_store_api::engine::ErrorClass::Corrupt,
                    "empty non-exhausted page",
                )
                .into());
            }
        }
    }
    if let Some(logged) = &mut logged {
        while let Some(row) = logged.next(view, boundary.execution_position)? {
            include(row, writer)?;
        }
    }
    Ok((rows, bytes))
}
