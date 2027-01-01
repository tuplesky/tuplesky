//! Executed history in immutable segments (task-d117, step 4; design
//! Section 17.17, point 3).
//!
//! What a voter keeps of each command it executed is three rows under the
//! command's position: its execution record (`execution_v1`), its payload
//! (`payload_v1`) and this node's decided record (`decided_v1`). Nothing
//! on the way to an answer reads them; a donor, a campaign, a stop and a
//! boot do. The journaled store writes none of them to its projection.
//! They are kept in the recovery map ([`crate::recovery_map`]) until a
//! *segment* holds them: a file of the rows of a run of positions, written
//! once, off the loop.
//!
//! **The map lies over the segments.** A row the map holds is the row; one
//! it doesn't is the segments'. So the rows a reader sees are the same
//! before a segment is written, while it is, and after the map let its
//! rows go. Two rules keep that so:
//!
//! * a row leaves the map only when a durable segment holds the same value
//!   ([`History::settle`]);
//! * a delete is a row of the map too, a tombstone, so it hides the
//!   segments' until a segment without the row is durable.
//!
//! **A segment is never changed.** A decided record can change after its
//! command executed (a later ballot's re-proposal names it). The change
//! stays in the map, over the segment, and the next write of segments
//! writes that segment again under its next *generation*, a file of its
//! own. The earlier file goes when nothing names it: neither a view nor the
//! local image the journal's pointer selects.
//!
//! The event rows are kept in the same way, in segments of their own by
//! revision ([`events`]).
//!
//! What a reader sees never changes by a segment being written, taken or
//! written again: [`layer`] is that part, and Verus proves it. [`file`] is
//! what its proofs take on trust of a segment on disk.
//!
//! **The file.** One column a collection, each cut into blocks of about
//! [`BLOCK_BYTES`], so that a boot reads the execution records without the
//! payloads, and a donor reads a page's payloads once. Then an index of
//! the blocks, with each block's digest, and a trailer with the index's
//! own. A block is checked when it is read, the index and the file's
//! length when the segment is opened.

use std::sync::Arc;
use std::time::Duration;

use coord_core::effect::CollectionId;
use coord_store_api::engine::EngineError;
use coord_store_api::registry::Collection;
use coord_types::LocalJournalSeq;
use serde::{Deserialize, Serialize};

pub mod events;
pub mod file;
pub mod layer;
pub mod rows;

pub use file::{
    BLOCK_BYTES, MemorySegments, SEGMENT_FORMAT_V1, SEGMENT_POSITIONS, Segment, SegmentFiles,
    SegmentName, SegmentStore,
};
pub(crate) use file::{COLUMNS, corrupt};
use layer::Layer;
pub use layer::{History, HistoryWritten, Refused, Segments};

/// The collections of executed history, in the order of a segment's
/// columns.
pub const HISTORY: [Collection; COLUMNS] = [
    Collection::PayloadV1,
    Collection::ExecutionV1,
    Collection::DecidedV1,
];

/// The execution records' column: every executed position has a row there,
/// and in no other for certain (a decided nothing has no payload).
const EXECUTION: usize = 1;

/// The bytes of rows a segment holds, give or take its last position's,
/// and how many the map holds above the last segment before the next is
/// due: large payloads are cut into more segments rather than larger ones.
pub const SEGMENT_BYTES: usize = 8 * 1024 * 1024;

/// How far behind the last executed position a frame log's rows may be, and how
/// many bytes of rows the memory may have, before a segment no longer waits for
/// them: a log that stopped moving must not keep the rest in memory. A voter drops
/// a command from memory well within this.
const MOVES_WITHIN: u64 = 2 * coord_consensus::frames::machine::KEEP as u64;
const MOVES_WITHIN_BYTES: usize = 4 * SEGMENT_BYTES;

/// The column `collection` is, if it is executed history.
pub(crate) fn column(collection: CollectionId) -> Option<usize> {
    HISTORY.iter().position(|c| c.id() == collection)
}

/// The segments a local image names, of executed history and of the event
/// log: while they are held, their files stay.
#[derive(Clone, Debug)]
pub struct ImageSegments([Segments; 2]);

impl ImageSegments {
    /// What the rows in memory of both lie over.
    pub(crate) fn under(history: &History, events: &events::EventLog) -> Self {
        ImageSegments([history, events.revisions()].map(|log| log.segments().clone()))
    }

    /// Remove the files that a crash left where these are kept
    /// ([`SegmentStore::remove_leftovers`]).
    pub(crate) fn remove_leftovers(&self) -> Result<usize, EngineError> {
        let stores = self.0.iter().filter_map(Segments::store);
        stores.map(|store| store.remove_leftovers()).sum()
    }

    /// Whether every one is still a file: an image that names one which is not
    /// would be refused when it is needed, with the journal below it retired.
    pub fn are_files(&self) -> Result<(), EngineError> {
        self.0
            .iter()
            .try_for_each(|segments| match segments.store() {
                Some(store) => store.has(&segments.names()),
                None => Ok(()),
            })
    }
}

/// The segments under each local image a crash now may boot from, by the
/// sequence the image represents: the published one's, and those of images
/// whose pointer may be in the journal. Holding them keeps their files.
#[derive(Debug)]
pub(crate) struct Imaged {
    held: Vec<(LocalJournalSeq, ImageSegments)>,
}

impl Imaged {
    /// The segments of the image an attach was made from.
    pub(crate) fn from(represented: LocalJournalSeq, segments: ImageSegments) -> Self {
        let mut imaged = Imaged { held: Vec::new() };
        imaged.hold(represented, segments);
        imaged
    }

    /// Hold those of an image at `represented`, whose pointer may be in the
    /// journal from here on.
    pub(crate) fn hold(&mut self, represented: LocalJournalSeq, segments: ImageSegments) {
        if cfg!(feature = "negative-control-forget-an-images-segments") {
            return;
        }
        self.held.push((represented, segments));
    }

    /// The pointer to the image at `represented` is durable: let go of
    /// every older image's.
    pub(crate) fn published(&mut self, represented: LocalJournalSeq) {
        self.held.retain(|(at, _)| *at >= represented);
    }
}

/// The domain goes, and its last image's segments stay: they are what the
/// next attach is made from.
impl Drop for Imaged {
    fn drop(&mut self) {
        for segments in self.held.iter().flat_map(|(_, held)| &held.0) {
            if let Some(store) = segments.store() {
                store.close();
            }
        }
    }
}

impl Segments {
    /// No segment yet, those to come kept in `store`.
    pub fn in_store(store: Arc<SegmentStore>) -> Self {
        Segments::none(Some(store))
    }

    /// The segments `names`, each opened: a local image's.
    pub fn open(store: Arc<SegmentStore>, names: &[SegmentName]) -> Result<Self, EngineError> {
        let mut segments = Segments::in_store(store.clone());
        for name in names {
            let run = name.first > 0 && name.first <= name.last;
            if !run || segments.take(store.open(*name)?).is_err() {
                return Err(corrupt("history segments with a gap or an overlap"));
            }
        }
        Ok(segments)
    }

    /// Where they are kept: nothing for a store that keeps its history in
    /// memory.
    pub const fn store(&self) -> Option<&Arc<SegmentStore>> {
        self.store.as_ref()
    }

    /// Their names, in order: what a local image carries.
    pub fn names(&self) -> Vec<SegmentName> {
        self.by_first.iter().map(|(_, s)| s.name()).collect()
    }

    /// Segments held.
    pub fn len(&self) -> usize {
        self.by_first.len()
    }

    /// Whether there is none.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Positions let go of a commit at least, once a segment holds them.
const SETTLED_A_COMMIT: usize = 16;

/// Rows alike: what a store recovers and what it left.
impl PartialEq for History {
    fn eq(&self, other: &Self) -> bool {
        self.now.tail == other.now.tail && self.now.segments.names() == other.now.segments.names()
    }
}

/// What of a history a local image carries beside the rows in memory.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryImageV1 {
    /// The segments under them, each durable already.
    pub segments: Vec<SegmentName>,
    /// The tombstones in memory: a collection and a position each.
    pub deleted: Vec<(u16, u64)>,
    /// The event log's.
    pub events: events::EventsImageV1,
}

impl HistoryImageV1 {
    /// Whether the image's row of `collection` under `key` is one of the
    /// projection's that an install writes. An image that says nothing of an
    /// event log has every event row there is, and an install writes them
    /// all.
    pub fn installs(&self, collection: CollectionId, key: &[u8]) -> bool {
        if collection == Collection::EventsV1.id() {
            self.events == events::EventsImageV1::default() || !self.logs(key)
        } else {
            !crate::recovery_map::diverted(collection)
        }
    }

    /// Whether the image's row of `collection` under `key` is one of the
    /// recovery map's.
    pub fn recovers(&self, collection: CollectionId, key: &[u8]) -> bool {
        if collection == Collection::EventsV1.id() {
            self.logs(key)
        } else {
            crate::recovery_map::diverted(collection)
        }
    }

    /// Whether the event row under `key` is from where the log begins on.
    fn logs(&self, key: &[u8]) -> bool {
        key >= self.events.from.key().as_slice()
    }

    /// Whether its rows lie over any segment.
    pub fn is_over_segments(&self) -> bool {
        let logs = [&self.segments, &self.events.over.segments];
        logs.iter().any(|segments| !segments.is_empty())
    }
}

/// Segments to write, off the loop: [`History::due`] made it, and
/// [`History::install`] takes what it wrote.
#[derive(Debug)]
pub struct HistoryJob {
    from: Arc<Layer>,
    store: Arc<SegmentStore>,
    /// The segments held that a later row lies over.
    again: Vec<(u64, u64)>,
    /// The first position no segment holds.
    first: u64,
    /// The last one that a segment may hold.
    last: u64,
}

impl HistoryJob {
    /// Write them, each durably, as fast as the disk takes them.
    pub fn run(self) -> Result<HistoryWritten, EngineError> {
        self.run_over(Duration::ZERO)
    }

    /// Write them, each durably, in up to `over` all told: a segment is
    /// megabytes, and at the disk's speed the journal's syncs wait behind it.
    pub fn run_over(self, over: Duration) -> Result<HistoryWritten, EngineError> {
        let mut runs = self.again;
        let positions = self.store.positions();
        runs.push((self.first, self.from.cut(self.first, self.last, positions)));
        let segments = u32::try_from(runs.len()).unwrap_or(u32::MAX);
        self.store.spread(over / segments);
        layer::write(&self.store, self.from, &runs)
    }
}

impl HistoryWritten {
    /// How many it wrote.
    pub const fn segments(&self) -> usize {
        self.segments.len()
    }
}

impl Layer {
    /// Where the segment from `first` ends: at `last`, or with as many as one
    /// holds.
    fn cut(&self, first: u64, last: u64, positions: u64) -> u64 {
        let most = last.min(first.saturating_add(positions - 1));
        let mut held = 0;
        for position in first..most {
            let row = |tail: &layer::Tail| tail.get(position).map_or(0, rows::bytes);
            held += self.tail.iter().map(row).sum::<usize>();
            if held >= SEGMENT_BYTES {
                return position;
            }
        }
        most
    }
}

impl History {
    /// The segments under the rows in memory.
    pub const fn segments(&self) -> &Segments {
        &self.now.segments
    }

    /// Rows in memory, tombstones and all.
    pub fn len(&self) -> usize {
        self.now.tail.iter().map(layer::Tail::len).sum()
    }

    /// Whether it holds no row, nor any segment.
    pub fn is_empty(&self) -> bool {
        self.len() == 0 && self.segments().is_empty()
    }

    /// Rows in memory of a column, tombstones and all.
    pub(crate) fn len_of(&self, column: usize) -> usize {
        self.now.tail[column].len()
    }

    /// Bytes of the rows in memory.
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// The rows in memory of a column, by position.
    pub(crate) fn rows(&self, column: usize) -> impl Iterator<Item = (u64, &[u8])> {
        self.now.tail[column]
            .iter()
            .filter_map(|(position, row)| Some((position, row.as_deref()?)))
    }

    /// The same rows, with none in memory that a segment holds as it does.
    pub fn settled(&self) -> Self {
        let mut settled = self.clone();
        settled.settle(usize::MAX);
        settled
    }

    /// The rows in memory alone, over no segment: what a local image
    /// carries as rows.
    pub(crate) fn tail_alone(&self) -> Self {
        let mut alone = History::default();
        alone.now.tail = self.now.tail.clone();
        alone.bytes = self.bytes;
        alone
    }

    /// What a local image carries beside those rows.
    pub fn image(&self) -> HistoryImageV1 {
        let deleted = HISTORY
            .iter()
            .zip(&self.now.tail)
            .flat_map(|(collection, tail)| {
                let id = collection.id().0;
                let gone = tail.iter().filter(|(_, row)| row.is_none());
                gone.map(move |(position, _)| (id, position))
            });
        HistoryImageV1 {
            segments: self.segments().names(),
            deleted: deleted.collect(),
            events: events::EventsImageV1::default(),
        }
    }

    /// The row of `column` at `position`.
    pub(crate) fn row(&self, column: usize, position: u64) -> Result<Option<Vec<u8>>, EngineError> {
        self.now.row(column, position)
    }

    /// The first position at or past `position` that may have a row, or
    /// going `back` the first at or before it.
    pub(crate) fn next_held(&self, column: usize, position: u64, back: bool) -> Option<u64> {
        self.now.next_held(column, position, back)
    }

    /// Put `value` at `position`, or a tombstone.
    pub(crate) fn put(&mut self, column: usize, position: u64, value: Option<&[u8]>) {
        self.put_row(column, position, value.map(Arc::from));
    }

    /// Whether a job that [`Self::due`] made is out.
    pub(crate) const fn is_writing(&self) -> bool {
        self.writing.is_some()
    }

    /// Segments to write, if enough of the memory's rows are past the last:
    /// every position executed since, or as many as a segment holds, and
    /// each segment that a later row lies over again. Nothing while a write
    /// is out, or the rows of the last are still being let go of, or with no
    /// place to write them. What it writes goes to [`Self::install`], or a
    /// failure to [`Self::give_up`].
    pub fn due(&mut self) -> Option<HistoryJob> {
        self.due_through(None)
    }

    /// [`Self::due`], when the rows of a frame log are here through `moved`
    /// (TIP-0003): those of later commands come once the voter drops them from
    /// memory, long after they executed. A segment cut past there would be
    /// written again for them.
    pub(crate) fn due_through(&mut self, moved: Option<u64>) -> Option<HistoryJob> {
        if self.writing.is_some() || self.settling.is_some() {
            return None;
        }
        let store = self.segments().store()?.clone();
        let executed = &self.now.tail[EXECUTION];
        let mut last = executed.last()?;
        let first = match self.segments().last() {
            Some(held) => held + 1,
            None => executed.first()?,
        };
        if let Some(moved) = moved
            && self.bytes < MOVES_WITHIN_BYTES
        {
            last = last.min(moved.max(last.saturating_sub(MOVES_WITHIN)));
        }
        let held = (last + 1).saturating_sub(first);
        if held == 0 {
            return None;
        }
        // Their part of the bytes, as if each position had as many: those held
        // back must not make a segment of every few positions due.
        let past = u128::from(executed.last()? - first) + 1;
        let bytes = self.bytes as u128 * u128::from(held) / past;
        if held < store.positions() && bytes < SEGMENT_BYTES as u128 {
            return None;
        }
        // Whatever is still in memory under them lies over a segment. Before
        // the first segment there is none to write again.
        let mut again: Vec<(u64, u64)> = Vec::new();
        for tail in &self.now.tail {
            let mut at = 0;
            while let Some((position, _)) = tail.at_or_after(at)
                && position < first
            {
                at = position + 1;
                if let Some(segment) = self.segments().holding(position) {
                    let name = segment.name();
                    again.push((name.first, name.last));
                    at = name.last + 1;
                }
            }
        }
        again.sort_unstable();
        again.dedup();
        Some(HistoryJob {
            from: self.begin()?,
            store,
            again,
            first,
            last,
        })
    }

    /// Take what the job that [`Self::due`] made wrote: its segments go
    /// under the rows in memory, which are let go of as commits come. What
    /// any other wrote is refused: its files are no part of this history.
    pub fn install(&mut self, written: HistoryWritten) -> Result<(), EngineError> {
        self.take(written).map_err(|refused| {
            corrupt(match refused {
                Refused::NotAsked => "history segments that were not asked for here",
                Refused::Misfit => "history segments with a gap or an overlap",
            })
        })
    }

    /// Let go of what the segments hold as a commit of `rows` rows is
    /// published: more than it brought, so the memory empties of a segment's
    /// rows well before the next is due.
    pub(crate) fn settle_a_commit(&mut self, rows: usize) {
        self.settle(rows.max(SETTLED_A_COMMIT));
    }

    /// Write what is due and take it, here: a boot's replay, or a store
    /// nothing else writes the segments of.
    pub fn write_due(&mut self) -> Result<usize, EngineError> {
        self.write_due_through(None)
    }

    /// [`Self::write_due`], as [`Self::due_through`] has it.
    pub(crate) fn write_due_through(&mut self, moved: Option<u64>) -> Result<usize, EngineError> {
        let mut written = 0;
        self.settle(usize::MAX);
        while let Some(job) = self.due_through(moved) {
            match job.run() {
                Ok(segments) => self.install(segments)?,
                Err(e) => {
                    self.give_up();
                    return Err(e);
                }
            }
            self.settle(usize::MAX);
            written += 1;
        }
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    use std::ops::RangeInclusive;

    use coord_store_api::engine::ErrorClass;
    use coord_types::identity::Digest32;

    use super::*;

    fn store() -> (Arc<MemorySegments>, Arc<SegmentStore>) {
        let files = Arc::new(MemorySegments::default());
        (files.clone(), SegmentStore::new(files, Digest32([7; 32])))
    }

    fn value(column: usize, position: u64) -> Option<Arc<[u8]>> {
        // Sizes that differ, a column with gaps, and a value past a block.
        (column != 2 || !position.is_multiple_of(3)).then(|| {
            let len = if position == 40 {
                BLOCK_BYTES + 9
            } else {
                100 * column + 7
            };
            vec![(position % 251) as u8; len].into()
        })
    }

    /// Write `run` as a segment of the rows `row` gives, as its `generation`.
    fn write(
        store: &Arc<SegmentStore>,
        run: RangeInclusive<u64>,
        generation: u32,
        row: impl Fn(usize, u64) -> Option<Arc<[u8]>>,
    ) -> Result<Arc<Segment>, EngineError> {
        let mut draft = file::Draft::new(SegmentName {
            first: *run.start(),
            last: *run.end(),
            generation,
        });
        for position in run {
            for column in 0..COLUMNS {
                draft.push(column, row(column, position).map(|row| row.to_vec()))?;
            }
        }
        store.write(draft)
    }

    #[test]
    fn a_segment_gives_back_every_row_it_was_written_with() {
        let (_, store) = store();
        let mut segments = Segments::in_store(store.clone());
        for run in [1..=700, 701..=701, 702..=2000u64] {
            let segment = write(&store, run, 0, value).unwrap();
            segments.take(segment).unwrap();
        }
        let opened = Segments::open(store, &segments.names()).unwrap();
        for segments in [&segments, &opened] {
            for column in 0..COLUMNS {
                for position in 1..=2000 {
                    assert_eq!(
                        segments.row(column, position).unwrap().as_deref(),
                        value(column, position).as_deref(),
                        "column {column} position {position}"
                    );
                }
                assert_eq!(segments.row(column, 2001).unwrap(), None);
            }
        }
        assert_eq!(segments.next_held(0, false), Some(1));
        assert_eq!(segments.next_held(2001, false), None);
        assert_eq!(segments.next_held(9000, true), Some(2000));
    }

    #[test]
    fn a_run_that_leaves_a_gap_or_an_overlap_is_refused() {
        let (_, store) = store();
        let mut segments = Segments::in_store(store.clone());
        let segment = write(&store, 5..=9, 0, value).unwrap();
        segments.take(segment.clone()).unwrap();
        assert!(segments.take(segment).is_err(), "the same writing twice");
        for run in [9..=12, 11..=12, 1..=4, 5..=8u64] {
            let segment = write(&store, run.clone(), 1, value).unwrap();
            assert!(segments.take(segment).is_err(), "{run:?}");
        }
        let mut names = segments.names();
        names.push(SegmentName {
            first: 11,
            last: 12,
            generation: 0,
        });
        assert_eq!(
            Segments::open(store, &names).unwrap_err().class,
            ErrorClass::Corrupt
        );
    }

    /// A file changed anywhere is refused, at the open or at the read of
    /// the row it touches, and never gives another value.
    #[test]
    fn a_damaged_segment_is_never_read_as_whole() {
        let (files, store) = store();
        let segment = write(&store, 1..=90, 0, value).unwrap();
        let name = segment.name();
        let whole = files.files()[&name.file()].clone();
        let read_all = || -> Result<(), EngineError> {
            // A store of its own, so that no block is kept from before.
            let store = SegmentStore::new(files.clone(), Digest32([7; 32]));
            let segments = Segments::open(store, &[name])?;
            for column in 0..COLUMNS {
                for position in 1..=90 {
                    assert_eq!(
                        segments.row(column, position)?.as_deref(),
                        value(column, position).as_deref()
                    );
                }
            }
            Ok(())
        };
        read_all().unwrap();
        for at in (0..whole.len())
            .step_by(211)
            .chain(whole.len() - 600..whole.len())
        {
            files.damage(&name.file(), |b| b[at] ^= 1);
            assert_eq!(
                read_all().unwrap_err().class,
                ErrorClass::Corrupt,
                "byte {at}"
            );
            files.damage(&name.file(), |b| b[at] ^= 1);
        }
        for len in [0, 10, 44, whole.len() / 2, whole.len() - 1] {
            files.damage(&name.file(), |b| b.truncate(len));
            assert_eq!(
                read_all().unwrap_err().class,
                ErrorClass::Corrupt,
                "length {len}"
            );
            files.damage(&name.file(), |b| whole.clone_into(b));
        }
        let other = SegmentStore::new(files.clone(), Digest32([8; 32]));
        assert!(Segments::open(other, &[name]).is_err(), "another store's");
        files.remove(&name.file()).unwrap();
        assert_eq!(
            read_all().unwrap_err().class,
            ErrorClass::Corrupt,
            "missing"
        );
    }

    /// A segment written again takes the place of the one held, whose file
    /// stays for as long as a version from before names it.
    #[test]
    fn a_superseded_file_goes_with_its_last_reader() {
        let (files, store) = store();
        let mut segments = Segments::in_store(store.clone());
        let segment = write(&store, 1..=9, 0, value).unwrap();
        segments.take(segment).unwrap();
        let pinned = segments.clone();
        let again = write(&store, 1..=9, 1, |_, _| Some(vec![1].into())).unwrap();
        segments.take(again).unwrap();
        assert_eq!(files.list().unwrap().len(), 2);
        assert_eq!(pinned.row(0, 3).unwrap().as_deref(), value(0, 3).as_deref());
        assert_eq!(segments.row(0, 3).unwrap(), Some(vec![1]));
        // So does an image's hold, until a later image is published.
        let at = |n| LocalJournalSeq::new(n).unwrap();
        let held = |segments| ImageSegments([segments, Segments::none(None)]);
        let mut imaged = Imaged::from(at(3), held(pinned));
        imaged.hold(at(5), held(segments.clone()));
        assert_eq!(
            files.list().unwrap().len(),
            2,
            "the published image names it"
        );
        imaged.published(at(5));
        assert_eq!(files.list().unwrap(), [segments.names()[0].file()]);
        files.store("something else", b"", Duration::ZERO).unwrap();
        // One that only the image names still is no leftover.
        let third = write(&store, 1..=9, 2, value).unwrap();
        segments.take(third).unwrap();
        assert_eq!(store.remove_leftovers().unwrap(), 1);
        assert_eq!(files.list().unwrap().len(), 2);

        // A domain that goes leaves what its last image names.
        drop(imaged);
        assert_eq!(files.list().unwrap().len(), 2);
        assert_eq!(store.remove_leftovers().unwrap(), 0, "nor removes any");
        assert!(write(&store, 10..=11, 0, value).is_err());
    }

    /// The names of the segments `positions` positions of `len` bytes a row
    /// end up in, the last ones still in memory, when the frame log's rows
    /// are here through `moved`.
    fn cut_into(positions: u64, len: usize, moved: Option<u64>) -> (Vec<SegmentName>, History) {
        let (_, store) = store();
        let mut history = History::over(Segments::in_store(store));
        for position in 1..=positions {
            history.put(EXECUTION, position, Some(&vec![position as u8; len]));
            history.settle_a_commit(1);
            if let Some(job) = history.due_through(moved) {
                history.install(job.run().unwrap()).unwrap();
            }
        }
        (history.segments().names(), history)
    }

    /// Large rows are cut by their bytes into more segments rather than
    /// larger ones.
    #[test]
    fn a_segment_ends_with_the_bytes_it_may_hold() {
        let len = SEGMENT_BYTES / 64;
        let (names, history) = cut_into(400, len, None);
        assert_eq!(names.len(), 6, "{names:?}");
        for name in &names {
            assert_eq!(name.last + 1 - name.first, 64, "{name:?}");
        }
        for position in 1..=400 {
            let row = history.row(EXECUTION, position).unwrap().unwrap();
            assert_eq!(row, vec![position as u8; len], "{position}");
        }
        // And the same of rows that waited, as they do for a write that failed.
        let mut late = History::over(Segments::in_store(store().1));
        for position in 1..=400 {
            let row = history.row(EXECUTION, position).unwrap();
            late.put(EXECUTION, position, row.as_deref());
        }
        late.write_due().unwrap();
        assert_eq!(late.segments().names(), names);
    }

    /// The positions held back behind a frame log that stopped moving have
    /// more bytes than a segment. Those before them are still cut into
    /// segments as large as any.
    #[test]
    fn rows_held_back_do_not_make_the_segments_before_them_small() {
        let len = 2 * SEGMENT_BYTES / MOVES_WITHIN as usize;
        let (names, history) = cut_into(4 * MOVES_WITHIN, len, Some(10));
        assert!(history.bytes() < MOVES_WITHIN_BYTES, "{}", history.bytes());
        let positions = MOVES_WITHIN / 2;
        for name in &names {
            let held = name.last + 1 - name.first;
            assert!(held * 10 > positions * 9, "{name:?} of {}", names.len());
        }
        let in_segments = names.last().unwrap().last;
        assert!(in_segments >= 2 * MOVES_WITHIN, "{in_segments}");
    }

    #[test]
    fn a_name_is_read_back_and_no_other_is() {
        let name = SegmentName {
            first: 1,
            last: 4096,
            generation: 3,
        };
        assert_eq!(SegmentName::parse(&name.file()), Some(name));
        for other in ["", "1-2.0.seg", "x.seg", &format!("{}.tmp", name.file())] {
            assert_eq!(SegmentName::parse(other), None, "{other}");
        }
    }
}
