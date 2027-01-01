//! The segments of executed history as files (task-d117, step 4).
//!
//! **What the proofs of [`layer`](super::layer) assume of this module**, and
//! nothing else of it: a segment written gives back the rows its draft was
//! given. They stop here since it is where bytes leave the process. It stands
//! on [`SegmentFiles`], on the digests, which tell a file that is not what
//! was written from one that is, and on the tests: every row read back, a
//! file damaged or cut anywhere refused, and power cut at each operation of
//! a write (`coord-checkpoint`'s `publication_crash`).
#![cfg_attr(verus_keep_ghost, verus::trusted)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use coord_store_api::engine::{EngineError, ErrorClass};
use coord_types::identity::{Digest32, HashDomain};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::rows::told;

/// Columns a segment has.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const COLUMNS: usize = 3;

/// The most positions a segment holds, and how many the map holds above
/// the last segment before the next is due.
pub const SEGMENT_POSITIONS: u64 = 4096;

/// The bytes of rows a block holds, give or take its last row's.
pub const BLOCK_BYTES: usize = 64 * 1024;

/// Version of the segment file.
pub const SEGMENT_FORMAT_V1: u16 = 1;

/// Blocks kept as last read, over every segment of a domain: a page's
/// rows come from one block of each column, and a walk's from the next.
const BLOCKS_KEPT: usize = 2 * COLUMNS;

const MAGIC: [u8; 8] = *b"TSHISTV1";

/// The trailer: the index's length, its digest and the magic.
const TRAILER_BYTES: usize = 4 + 32 + MAGIC.len();

/// A row's length in a block when the position has none.
const ABSENT: u32 = u32::MAX;

#[cfg(verus_keep_ghost)]
verus! {

/// An error's class and words, which no proof reads.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExEngineError(EngineError);

impl Draft {
    /// Which segment it is of.
    pub uninterp spec fn named(&self) -> SegmentName;

    /// The rows of `column` it was given.
    pub uninterp spec fn rows(&self, column: int) -> Seq<Option<Seq<u8>>>;
}

impl Segment {
    /// Which it is.
    pub uninterp spec fn named(&self) -> SegmentName;

    /// The row of `column` it holds at `position`.
    pub uninterp spec fn holds(&self, column: int, position: u64) -> Option<Seq<u8>>;
}

} // verus!
#[cfg(verus_keep_ghost)]
coord_types::verus_serde!(SegmentName);

/// Which segment a file is: the run of positions it holds, and which
/// writing of them. The local image names its segments with these.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentName {
    /// The first position it holds.
    pub first: u64,
    /// The last.
    pub last: u64,
    /// Zero when first written, one more each time it is written again.
    pub generation: u32,
}

impl SegmentName {
    /// The file's name.
    pub fn file(&self) -> String {
        format!(
            "{:020}-{:020}.{}.seg",
            self.first, self.last, self.generation
        )
    }

    /// The segment a file's name says it is, or nothing for a name no
    /// segment has.
    pub fn parse(file: &str) -> Option<Self> {
        let mut parts = file.strip_suffix(".seg")?.split(['-', '.']);
        let name = SegmentName {
            first: parts.next()?.parse().ok()?,
            last: parts.next()?.parse().ok()?,
            generation: parts.next()?.parse().ok()?,
        };
        (parts.next().is_none() && name.file() == file).then_some(name)
    }
}

/// Where a domain's segments are kept.
///
/// **What it must give** (the boundary the history's proofs stop at):
/// * once [`Self::store`] returns OK, a crash leaves the file there, whole;
///   and a crash inside it leaves the file whole or not there, under its
///   own name;
/// * a file read back is what was stored, or the difference shows in its
///   digests: nothing here is trusted to be undamaged.
pub trait SegmentFiles: fmt::Debug + Send + Sync {
    /// Write the file `name` whole, and make it and its name durable. It may
    /// take up to `over` about it, to leave the device to others.
    fn store(&self, name: &str, bytes: &[u8], over: Duration) -> io::Result<()>;
    /// The file's length.
    fn len(&self, name: &str) -> io::Result<u64>;
    /// `len` bytes of the file from `offset`; fewer is an error.
    fn read(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>>;
    /// Every file kept, whatever its name.
    fn list(&self) -> io::Result<Vec<String>>;
    /// Remove the file `name`. It need not be durable.
    fn remove(&self, name: &str) -> io::Result<()>;
}

/// One block of a column: the rows of a run of positions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct BlockV1 {
    /// Its first position. Its last is the next block's first, less one.
    first: u64,
    offset: u64,
    bytes: u32,
    digest: Digest32,
}

/// A segment's index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct SegmentIndexV1 {
    format: u16,
    /// The domain's own mark ([`SegmentStore::new`]): a file from another
    /// store is refused.
    origin: Digest32,
    name: SegmentName,
    columns: [Vec<BlockV1>; COLUMNS],
}

fn digest(bytes: &[u8]) -> Digest32 {
    HashDomain::HistorySegment.digest(&[bytes])
}

pub(crate) fn corrupt(what: impl Into<String>) -> EngineError {
    EngineError::new(ErrorClass::Corrupt, what)
}

/// A column's rows on their way to the file.
#[derive(Debug)]
struct ColumnDraft {
    bytes: Vec<u8>,
    /// The blocks filled, their offsets from the column's start.
    blocks: Vec<BlockV1>,
    /// Where the block being filled starts, its first position, and the one
    /// the next row is of.
    start: usize,
    first: u64,
    next: u64,
}

impl ColumnDraft {
    fn push(&mut self, row: Option<&[u8]>) -> Result<(), EngineError> {
        let len = match row {
            Some(row) => u32::try_from(row.len())
                .ok()
                .filter(|len| *len != ABSENT)
                .ok_or_else(too_large)?,
            None => ABSENT,
        };
        self.bytes.extend_from_slice(&len.to_le_bytes());
        self.bytes.extend_from_slice(row.unwrap_or_default());
        self.next += 1;
        if self.bytes.len() - self.start >= BLOCK_BYTES {
            self.end_block()?;
        }
        Ok(())
    }

    fn end_block(&mut self) -> Result<(), EngineError> {
        let block = &self.bytes[self.start..];
        if !block.is_empty() {
            self.blocks.push(BlockV1 {
                first: self.first,
                offset: self.start as u64,
                bytes: u32::try_from(block.len()).map_err(|_| too_large())?,
                digest: digest(block),
            });
            (self.start, self.first) = (self.bytes.len(), self.next);
        }
        Ok(())
    }
}

/// A segment's rows, given one by one: each column's in the order of their
/// positions.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body)]
pub struct Draft {
    name: SegmentName,
    columns: [ColumnDraft; COLUMNS],
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Draft {
    /// Of segment `name`, with no row yet.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r.named() == name, forall|c: int| #[trigger] r.rows(c) == Seq::<Option<Seq<u8>>>::empty(),
    ))]
    pub fn new(name: SegmentName) -> Self {
        Draft {
            name,
            columns: std::array::from_fn(|_| ColumnDraft {
                bytes: Vec::new(),
                blocks: Vec::new(),
                start: 0,
                first: name.first,
                next: name.first,
            }),
        }
    }

    /// Give it the next row of `column`, or that it has none.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        requires column < COLUMNS,
        ensures
            r is Ok ==> {
                &&& final(self).named() == old(self).named()
                &&& forall|c: int| #[trigger] final(self).rows(c) == (if c == column {
                    old(self).rows(c).push(told(row))
                } else {
                    old(self).rows(c)
                })
            },
    ))]
    pub fn push(&mut self, column: usize, row: Option<Vec<u8>>) -> Result<(), EngineError> {
        self.columns[column].push(row.as_deref())
    }
}

impl Draft {
    /// The file, for the store that `origin` marks: the columns one after
    /// the other, and the index.
    fn file(self, origin: Digest32) -> Result<Vec<u8>, EngineError> {
        let mut out = Vec::new();
        let mut columns: [Vec<BlockV1>; COLUMNS] = Default::default();
        for (mut column, blocks) in self.columns.into_iter().zip(&mut columns) {
            column.end_block()?;
            for block in &mut column.blocks {
                block.offset += out.len() as u64;
            }
            *blocks = column.blocks;
            out.append(&mut column.bytes);
        }
        let index = SegmentIndexV1 {
            format: SEGMENT_FORMAT_V1,
            origin,
            name: self.name,
            columns,
        };
        let index = postcard::to_allocvec(&index).map_err(|_| too_large())?;
        let len = u32::try_from(index.len()).map_err(|_| too_large())?;
        out.extend_from_slice(&index);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&digest(&index).0);
        out.extend_from_slice(&MAGIC);
        Ok(out)
    }
}

fn too_large() -> EngineError {
    EngineError::new(ErrorClass::Limit, "a history segment's block is too large")
}

/// One block's rows as read, and where each is: `None` for a position with
/// no row.
#[derive(Debug)]
struct Block {
    bytes: Vec<u8>,
    rows: Vec<Option<Range<usize>>>,
}

impl Block {
    /// The rows of `bytes`, whose digest was checked.
    fn read(bytes: Vec<u8>) -> Result<Self, EngineError> {
        let mut rows = Vec::new();
        let mut at = 0;
        while at < bytes.len() {
            let (len, rest) = bytes[at..]
                .split_first_chunk::<4>()
                .ok_or_else(|| corrupt("a history segment's block ends inside a length"))?;
            at += len.len();
            let len = u32::from_le_bytes(*len);
            if len == ABSENT {
                rows.push(None);
                continue;
            }
            let len = len as usize;
            if len > rest.len() {
                return Err(corrupt("a history segment's block ends inside a row"));
            }
            rows.push(Some(at..at + len));
            at += len;
        }
        Ok(Block { bytes, rows })
    }

    /// The row `at` positions past its first.
    fn row(&self, at: u64) -> Result<Option<&[u8]>, EngineError> {
        let row = usize::try_from(at).ok().and_then(|at| self.rows.get(at));
        let row = row.ok_or_else(|| corrupt("a history segment's block with too few rows"))?;
        Ok(row.clone().map(|row| &self.bytes[row]))
    }
}

type Kept = (SegmentName, usize, usize, Arc<Block>);

/// A domain's segments' files, and the blocks last read from them.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body)]
pub struct SegmentStore {
    files: Arc<dyn SegmentFiles>,
    origin: Digest32,
    /// The most positions a segment holds.
    positions: u64,
    kept: Mutex<VecDeque<Kept>>,
    /// The files of the segments that are open, whoever names them, and how
    /// often each is.
    open: Mutex<BTreeMap<String, usize>>,
    /// Its domain is no longer attached: another attach may be over the
    /// same files, and nothing more is written or removed here.
    closed: AtomicBool,
    /// Held while a segment is written, so that closing waits for one, with
    /// the time that writing one may take ([`SegmentFiles::store`]).
    writing: Mutex<Duration>,
}

impl SegmentStore {
    /// The segments kept in `files`, marked with `origin`: what tells this
    /// domain of this node from any other.
    pub fn new(files: Arc<dyn SegmentFiles>, origin: Digest32) -> Arc<Self> {
        Self::cut_at(files, origin, SEGMENT_POSITIONS)
    }

    /// [`Self::new`] with segments of `positions` positions rather than
    /// [`SEGMENT_POSITIONS`]: tests cut them small. A store reads segments
    /// of any size.
    pub fn cut_at(files: Arc<dyn SegmentFiles>, origin: Digest32, positions: u64) -> Arc<Self> {
        Arc::new(SegmentStore {
            files,
            origin,
            positions: positions.max(1),
            kept: Mutex::new(VecDeque::new()),
            open: Mutex::new(BTreeMap::new()),
            closed: AtomicBool::new(false),
            writing: Mutex::new(Duration::ZERO),
        })
    }

    /// Let each segment written from here on take up to `over`.
    pub(super) fn spread(&self, over: Duration) {
        *self.writing.lock().unwrap_or_else(PoisonError::into_inner) = over;
    }

    /// Write and remove nothing more, once a segment being written is.
    pub(super) fn close(&self) {
        let _writing = self.writing.lock().unwrap_or_else(PoisonError::into_inner);
        self.closed.store(true, Ordering::Release);
    }

    fn failed(name: &SegmentName, doing: &str, e: &io::Error) -> EngineError {
        let class = match e.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof => ErrorClass::Corrupt,
            _ => ErrorClass::Io,
        };
        EngineError::new(
            class,
            format!("history segment {}: {doing}: {e}", name.file()),
        )
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SegmentStore {
    /// Write `draft` as its segment, durably.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        requires
            forall|c: int| 0 <= c < COLUMNS
                ==> (#[trigger] draft.rows(c)).len() == draft.named().last - draft.named().first + 1,
        ensures
            r matches Ok(segment) ==> {
                &&& segment.named() == draft.named()
                &&& forall|c: int, p: u64| #![trigger segment.holds(c, p)]
                    0 <= c < COLUMNS && draft.named().first <= p <= draft.named().last
                        ==> segment.holds(c, p) == draft.rows(c)[p - draft.named().first]
            },
    ))]
    pub(super) fn write(self: &Arc<Self>, draft: Draft) -> Result<Arc<Segment>, EngineError> {
        let name = draft.name;
        let bytes = draft.file(self.origin)?;
        let writing = self.writing.lock().unwrap_or_else(PoisonError::into_inner);
        if self.closed.load(Ordering::Acquire) {
            return Err(EngineError::new(
                ErrorClass::Unsupported,
                "a history segment written for a domain no longer attached",
            ));
        }
        self.files
            .store(&name.file(), &bytes, *writing)
            .map_err(|e| Self::failed(&name, "write", &e))?;
        // Open before another may write, or remove what is not open.
        let segment = self.open(name);
        drop(writing);
        segment
    }
}

impl SegmentStore {
    /// Open segment `name`: its trailer, its index and its length are
    /// checked, and each block when it is read.
    pub(super) fn open(self: &Arc<Self>, name: SegmentName) -> Result<Arc<Segment>, EngineError> {
        let file = name.file();
        let read = |offset, len| {
            self.files
                .read(&file, offset, len)
                .map_err(|e| Self::failed(&name, "read", &e))
        };
        let damaged = |what: &str| corrupt(format!("history segment {file}: {what}"));
        let len = self
            .files
            .len(&file)
            .map_err(|e| Self::failed(&name, "open", &e))?;
        let end = len
            .checked_sub(TRAILER_BYTES as u64)
            .ok_or_else(|| damaged("too short"))?;
        let trailer = read(end, TRAILER_BYTES)?;
        let (index_len, rest) = trailer.split_at(4);
        let (index_digest, magic) = rest.split_at(32);
        if magic != MAGIC {
            return Err(damaged("no trailer"));
        }
        let index_len = u32::from_le_bytes(index_len.try_into().expect("four bytes"));
        let blocks_end = end
            .checked_sub(u64::from(index_len))
            .ok_or_else(|| damaged("an index longer than the file"))?;
        let bytes = read(blocks_end, index_len as usize)?;
        if digest(&bytes).0 != index_digest {
            return Err(damaged("the index's digest"));
        }
        let (index, rest): (SegmentIndexV1, _) =
            postcard::take_from_bytes(&bytes).map_err(|_| damaged("the index"))?;
        if !rest.is_empty() || index.format != SEGMENT_FORMAT_V1 {
            return Err(damaged("an index of another format"));
        }
        if index.origin != self.origin || index.name != name {
            return Err(damaged("another store's, or another segment's"));
        }
        // Each column's blocks follow one another through the file, and
        // their positions through the segment.
        let mut at = 0;
        for blocks in &index.columns {
            let mut next = name.first;
            for (i, block) in blocks.iter().enumerate() {
                if block.offset != at
                    || block.first > name.last
                    || if i == 0 {
                        block.first != next
                    } else {
                        block.first <= next
                    }
                {
                    return Err(damaged("blocks out of order"));
                }
                next = block.first;
                at += u64::from(block.bytes);
            }
            if blocks.is_empty() {
                return Err(damaged("a column with no block"));
            }
        }
        if at != blocks_end {
            return Err(damaged("its length"));
        }
        *self.opened().entry(file).or_default() += 1;
        Ok(Arc::new(Segment {
            store: self.clone(),
            index,
            superseded: AtomicBool::new(false),
        }))
    }

    /// The most positions a segment holds.
    pub(super) const fn positions(&self) -> u64 {
        self.positions
    }

    /// The store of the same domain's event log ([`super::events`]), in the
    /// same place: its files' names begin differently and carry another mark.
    pub(crate) fn of_events(&self) -> Arc<Self> {
        let origin = HashDomain::HistorySegment.digest(&[&self.origin.0, EVENTS.as_bytes()]);
        let files = Arc::new(EventFiles(self.files.clone()));
        Self::cut_at(files, origin, self.positions)
    }

    /// Remove every file but those of the segments that are open: what a crash
    /// left of segments no image names. Their rows are the image's, or the
    /// journal's above it, and the replay has written them again.
    pub(crate) fn remove_leftovers(&self) -> Result<usize, EngineError> {
        let io = |e: io::Error| {
            EngineError::new(ErrorClass::Io, format!("the history segments' files: {e}"))
        };
        // So no file is there of a segment that is written and not open yet.
        let _writing = self.writing.lock().unwrap_or_else(PoisonError::into_inner);
        if self.closed.load(Ordering::Acquire) {
            return Ok(0);
        }
        let mut removed = 0;
        for file in self.files.list().map_err(io)? {
            if file.starts_with(EVENTS) {
                // The event log's store's to say.
                continue;
            }
            if !self.opened().contains_key(&file) {
                self.files.remove(&file).map_err(io)?;
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Whether every segment `named` is a file here.
    pub(super) fn has(&self, named: &[SegmentName]) -> Result<(), EngineError> {
        if named.is_empty() {
            return Ok(());
        }
        let files: BTreeSet<String> = self
            .files
            .list()
            .map_err(|e| {
                EngineError::new(ErrorClass::Io, format!("the history segments' files: {e}"))
            })?
            .into_iter()
            .collect();
        match named.iter().find(|name| !files.contains(&name.file())) {
            None => Ok(()),
            Some(gone) => Err(corrupt(format!(
                "history segment {}: its file is gone",
                gone.file()
            ))),
        }
    }

    fn opened(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, usize>> {
        // A count is whole whenever the lock is free.
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn kept(&self) -> std::sync::MutexGuard<'_, VecDeque<Kept>> {
        // The blocks are whole whenever the lock is free.
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One segment: a run of positions' rows, in a file that never changes.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body)]
pub struct Segment {
    store: Arc<SegmentStore>,
    index: SegmentIndexV1,
    /// Written again since: its file goes with the last who names it.
    superseded: AtomicBool,
}

impl fmt::Debug for Draft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Draft").field(&self.name).finish()
    }
}

impl fmt::Debug for SegmentStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SegmentStore").field(&self.files).finish()
    }
}

impl fmt::Debug for Segment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Segment").field(&self.index.name).finish()
    }
}

impl Drop for Segment {
    fn drop(&mut self) {
        let file = self.index.name.file();
        if *self.superseded.get_mut() && !self.store.closed.load(Ordering::Acquire) {
            // A file left behind is removed after the next start.
            let _ = self.store.files.remove(&file);
        }
        let mut open = self.store.opened();
        if let Some(times) = open.get_mut(&file) {
            *times -= 1;
            if *times == 0 {
                open.remove(&file);
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Segment {
    /// Which it is.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r == self.named(),
    ))]
    pub const fn name(&self) -> SegmentName {
        self.index.name
    }

    /// The row of `column` at `position`, which the segment holds.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        requires
            column < COLUMNS,
            self.named().first <= position <= self.named().last,
        ensures
            r matches Ok(row) ==> told(row) == self.holds(column as int, position),
    ))]
    pub(super) fn row(&self, column: usize, position: u64) -> Result<Option<Vec<u8>>, EngineError> {
        let (first, block) = self.block(column, position)?;
        Ok(block.row(position - first)?.map(<[u8]>::to_vec))
    }

    /// It was written again: its file goes with the last who names it.
    #[cfg_attr(verus_keep_ghost, verifier::external_body)]
    pub(super) fn supersede(&self) {
        self.superseded.store(true, Ordering::Release);
    }
}

impl Segment {
    /// The block of `column` that holds `position`, which the segment
    /// does, with its first position.
    fn block(&self, column: usize, position: u64) -> Result<(u64, Arc<Block>), EngineError> {
        let name = self.index.name;
        let blocks = &self.index.columns[column];
        let at = blocks.partition_point(|b| b.first <= position) - 1;
        let block = &blocks[at];
        let is = |k: &Kept| (k.0, k.1, k.2) == (name, column, at);
        if let Some(kept) = self.store.kept().iter().find(|k| is(k)) {
            return Ok((block.first, kept.3.clone()));
        }
        let bytes = self
            .store
            .files
            .read(&name.file(), block.offset, block.bytes as usize)
            .map_err(|e| SegmentStore::failed(&name, "read", &e))?;
        if digest(&bytes) != block.digest {
            return Err(corrupt(format!(
                "history segment {}: a block's digest",
                name.file()
            )));
        }
        let read = Arc::new(Block::read(bytes)?);
        let mut kept = self.store.kept();
        kept.truncate(BLOCKS_KEPT - 1);
        kept.push_front((name, column, at, read.clone()));
        Ok((block.first, read))
    }
}

/// How the event log's files' names begin.
const EVENTS: &str = "events-";

/// The event log's files, beside executed history's.
#[derive(Debug)]
struct EventFiles(Arc<dyn SegmentFiles>);

impl EventFiles {
    fn name(name: &str) -> String {
        format!("{EVENTS}{name}")
    }
}

impl SegmentFiles for EventFiles {
    fn store(&self, name: &str, bytes: &[u8], over: Duration) -> io::Result<()> {
        self.0.store(&Self::name(name), bytes, over)
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        self.0.len(&Self::name(name))
    }

    fn read(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.0.read(&Self::name(name), offset, len)
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let files = self.0.list()?.into_iter();
        Ok(files
            .filter_map(|file| Some(file.strip_prefix(EVENTS)?.to_owned()))
            .collect())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.0.remove(&Self::name(name))
    }
}

/// Segments kept in memory: a store with no directory, and the tests'.
#[derive(Debug, Default)]
pub struct MemorySegments {
    files: Mutex<std::collections::BTreeMap<String, Vec<u8>>>,
}

impl MemorySegments {
    pub(super) fn files(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<String, Vec<u8>>> {
        self.files.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Change a file's bytes where they are: damage, for a test.
    pub fn damage(&self, name: &str, change: impl FnOnce(&mut Vec<u8>)) {
        change(self.files().get_mut(name).expect("a file kept"));
    }
}

impl SegmentFiles for MemorySegments {
    fn store(&self, name: &str, bytes: &[u8], _: Duration) -> io::Result<()> {
        self.files().insert(name.to_owned(), bytes.to_vec());
        Ok(())
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        let files = self.files();
        let file = files.get(name).ok_or(io::ErrorKind::NotFound)?;
        Ok(file.len() as u64)
    }

    fn read(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let files = self.files();
        let file = files.get(name).ok_or(io::ErrorKind::NotFound)?;
        usize::try_from(offset)
            .ok()
            .and_then(|from| file.get(from..from.checked_add(len)?))
            .map(<[u8]>::to_vec)
            .ok_or_else(|| io::ErrorKind::UnexpectedEof.into())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.files().keys().cloned().collect())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.files()
            .remove(name)
            .map(|_| ())
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}
