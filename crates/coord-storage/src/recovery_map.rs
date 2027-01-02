//! The recovery map: live protocol state and the retry window in memory
//! (task-d117, steps 2 and 3; design Section 17.17, points 2 and 4).
//!
//! The journaled store's lowering no longer writes a command's protocol
//! rows to the projection: the dependency and proposal rows, the
//! promises, Syncs and seals (`protocol_v1`), and the payloads not yet
//! executed (`pending_payload_v1`). Nor, since step 3, the retry window:
//! each retained result (`retry_v1`) and each client's floor
//! (`retry_floor_v1`). They are copies of what the journal holds, kept so
//! that a restart, a retry or a resolve can read them, and each cost a row
//! write in the materializer's commit. They are kept here instead, keyed
//! exactly as the rows were, so every reader that read them through
//! [`OrderedRead`] reads them the same way ([`WithRecovery`]): every
//! snapshot the gate hands out pins the map as published at its stamp
//! (`GatedReader::snapshot`).
//!
//! * **Kept as the intake index is** (Section 17.1, rules (d) and (e)): a
//!   commit's changes are staged with the commit ([`RecoveryDelta`]),
//!   carried by the index's delta, and published when the commit returns
//!   OK, before the read gate moves. An uncertain commit holds them with
//!   its metadata, and they are published or dropped as the metadata read
//!   back says. A quarantine drops the map, and the next open rebuilds it.
//! * **A persistent ordered map** ([`imbl::OrdMap`]): each version shares
//!   what didn't change with the one before, so a reader that pins a
//!   version (a view, the local image's pin, the recovery cut) takes it
//!   whole for the cost of a pointer, and the lowering's next changes copy
//!   only the nodes they touch. That is how the retry window is
//!   versioned for views (point 4): a view reads the version published at
//!   its stamp, and a version no view pins is dropped with its last
//!   reference.
//! * **Durable in the local image and the journal above it.** The local
//!   image at `C` carries the map at `C` as the rows of its collections,
//!   and the attach rebuilds it from them and the records `(C, J]`
//!   (Section 17.17, point 6). The shared image carries the retry window
//!   as its rows, as before.
//!
//! * **Executed history too, over its segments** (step 4): a command's
//!   execution record, payload and decided record under its position. The
//!   map holds them until a segment does ([`crate::history`]), and reads
//!   the segments for a row it doesn't hold.
//! * **And the event rows compaction has not been past**, over segments of
//!   their own ([`crate::history::events`]): a view reads those before
//!   where the log begins in the projection, the rest here.
//!
//! The reference store ([`crate::worker::StoreWorker`]) has no journal to
//! recover from, so it keeps its rows, and its views read them there.

use std::borrow::Borrow;
use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU32;
use std::ops::Bound;
use std::sync::Arc;

use coord_consensus::frames::rows::{decode_log, log_epoch};
use coord_core::effect::{CollectionId, StoreUpdate};
use coord_store_api::engine::{
    Direction, EngineError, ErrorClass, OrderedRead, Row, RowPage, ScanRequest,
};
use coord_store_api::registry::Collection;
use coord_types::ids::ConfigurationEpoch;
use imbl::OrdMap;

use crate::cut::Overlay;
use crate::history::events::{EventAt, EventLog, EventsImageV1, Revisions};
use crate::history::{self, HISTORY, History, HistoryJob, HistoryWritten, ImageSegments};

/// The collections the journaled store keeps in the recovery map rather
/// than in the projection, in the order of their ids: the live protocol
/// state (step 2) and the retry window (step 3). Executed history
/// ([`HISTORY`], step 4) and the event log are beside them.
const DIVERTED: [Collection; 4] = [
    Collection::ProtocolV1,
    Collection::RetryV1,
    Collection::RetryFloorV1,
    Collection::PendingPayloadV1,
];

/// The map's table for `collection`, if it keeps one.
fn slot(collection: CollectionId) -> Option<usize> {
    DIVERTED.iter().position(|c| c.id() == collection)
}

/// The event rows, of which the map keeps those from where its log begins on
/// and the projection the ones before.
const EVENTS: Collection = Collection::EventsV1;

/// Whether the journaled store keeps `collection` in the recovery map
/// rather than in the projection: of the event rows, every one a record
/// writes.
pub fn diverted(collection: CollectionId) -> bool {
    slot(collection).is_some() || history::column(collection).is_some() || collection == EVENTS.id()
}

/// The collections the map keeps, in the order of their ids.
pub fn diverted_collections() -> impl Iterator<Item = Collection> {
    let ours = |c: &Collection| diverted(c.id());
    Collection::ALL.into_iter().filter(ours)
}

/// The position a row of executed history is under, if its key is one.
pub(crate) fn position(key: &[u8]) -> Option<u64> {
    key.try_into().ok().map(u64::from_be_bytes)
}

type Bytes = Arc<[u8]>;
type Table = OrdMap<Bytes, Bytes>;

/// The live protocol state of one domain at a commit's stamp.
///
/// Cloning it is a pointer copy a table: the clone and the original share
/// every node until one of them changes.
#[derive(Clone, Debug, Default)]
pub struct RecoveryMap {
    /// One table a collection, as [`DIVERTED`] orders them.
    tables: [Table; 4],
    /// Executed history.
    history: History,
    /// The event rows.
    events: EventLog,
    /// The newest epoch with a frame log, and the position through which that
    /// log's rows are in executed history: what its log row says (TIP-0003).
    moved: Option<(ConfigurationEpoch, u64)>,
    /// Key and value bytes held in the tables (diagnostic).
    bytes: usize,
    /// The journal sequence of the last commit published into it.
    stamp: u64,
}

impl PartialEq for RecoveryMap {
    fn eq(&self, other: &Self) -> bool {
        self.stamp == other.stamp
            && self.tables == other.tables
            && self.history == other.history
            && self.events == other.events
    }
}

impl Eq for RecoveryMap {}

impl RecoveryMap {
    /// An empty map at `stamp`.
    pub fn at(stamp: u64) -> Self {
        RecoveryMap {
            stamp,
            ..RecoveryMap::default()
        }
    }

    /// The map `rows` make at `stamp`: a local image's rows of the map's
    /// collections. A row of any other collection is refused.
    pub fn from_rows<I, K, V>(stamp: u64, rows: I) -> Result<Self, EngineError>
    where
        I: IntoIterator<Item = (CollectionId, K, V)>,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        let mut map = RecoveryMap::at(stamp);
        let mut events = BTreeMap::new();
        for (collection, key, value) in rows {
            if collection == EVENTS.id() {
                events.insert(key.as_ref().to_vec(), Some(value.as_ref().to_vec()));
                continue;
            }
            if !diverted(collection) {
                return Err(EngineError::new(
                    ErrorClass::Corrupt,
                    "a recovery map row of a collection the projection keeps",
                ));
            }
            if history::column(collection).is_some() && position(key.as_ref()).is_none() {
                return Err(EngineError::new(
                    ErrorClass::Corrupt,
                    "a row of executed history that is not under a position",
                ));
            }
            map.put(collection, key.as_ref(), Some(value.as_ref()));
        }
        let events = map.events.stage(events)?;
        map.events.publish(events);
        Ok(map)
    }

    /// Take the rows a restore wrote into a projection at the initial
    /// stamp (task-59): the retry window, bounded by the backup's retained
    /// results (task-d26), and executed history, whose segments are written
    /// as it is read, where there is a place for them.
    pub(crate) fn restore<V: OrderedRead>(&mut self, view: &V) -> Result<(), EngineError> {
        let retry = [Collection::RetryV1, Collection::RetryFloorV1];
        let history = [Collection::ExecutionV1];
        for collection in retry.into_iter().chain(history) {
            let mut request = ScanRequest::all(1024, 1 << 24);
            loop {
                let page = view.scan_page(collection.id(), &request)?;
                let last = page.rows.last().map(|row| row.key.clone());
                for row in page.rows {
                    self.put(collection.id(), &row.key, Some(&row.value));
                    if collection != Collection::ExecutionV1 {
                        continue;
                    }
                    for beside in [Collection::PayloadV1, Collection::DecidedV1] {
                        if let Some(value) = view.get(beside.id(), &row.key)? {
                            self.put(beside.id(), &row.key, Some(&value));
                        }
                    }
                }
                self.history.write_due()?;
                match last {
                    Some(last) if !page.exhausted => request.resume_after = Some(last),
                    _ => break,
                }
            }
        }
        Ok(())
    }

    /// With its executed history over `segments`, and the rows a local
    /// image says are deleted: `rows` of an image are the tail alone.
    pub fn over_history(
        mut self,
        segments: history::Segments,
        deleted: &[(u16, u64)],
    ) -> Result<Self, EngineError> {
        let mut over = History::over(segments);
        for (column, _) in HISTORY.iter().enumerate() {
            for (position, value) in self.history.rows(column) {
                over.put(column, position, Some(value));
            }
        }
        for (collection, position) in deleted {
            let column = history::column(CollectionId(*collection)).ok_or_else(|| {
                EngineError::new(ErrorClass::Corrupt, "a deleted row that is not history's")
            })?;
            over.put(column, *position, None);
        }
        self.history = over;
        Ok(self)
    }

    /// With its event log over `segments`, as `image` says: `rows` of an
    /// image are those in memory alone.
    pub(crate) fn over_events(self, segments: history::Segments, image: &EventsImageV1) -> Self {
        RecoveryMap {
            events: self.events.over(segments, image),
            ..self
        }
    }

    /// Begin the event log where `projection` says it does, which holds
    /// every row before. Nothing but a projection behind the map's says less
    /// than the map itself: refused, as rows would be in neither.
    pub(crate) fn begin_events<V: OrderedRead>(
        &mut self,
        projection: &V,
    ) -> Result<bool, EngineError> {
        let from = EventAt::first(projection)?;
        let whole = from >= self.events.from();
        self.events.begin_at(from);
        Ok(whole)
    }

    /// Executed history.
    pub const fn history(&self) -> &History {
        &self.history
    }

    /// The event rows from where the log begins on.
    pub const fn events(&self) -> &EventLog {
        &self.events
    }

    /// Segments due to be written, of executed history or of the event log,
    /// if any are and none is being. The rows are the same before, while they
    /// are and after.
    pub(crate) fn due(&mut self) -> Option<HistoryJob> {
        let revisions = self.events.revisions_mut();
        if self.history.is_writing() || revisions.is_writing() {
            return None;
        }
        let moved = self.moved.map(|(_, through)| through);
        let job = self.history.due_through(moved);
        job.or_else(|| revisions.due())
    }

    /// Take what the job [`Self::due`] made wrote.
    pub(crate) fn install(&mut self, written: HistoryWritten) -> Result<(), EngineError> {
        if self.events.revisions().is_writing() {
            self.events.revisions_mut().install(written)
        } else {
            self.history.install(written)
        }
    }

    /// The write of the job [`Self::due`] made failed.
    pub(crate) fn give_up(&mut self) {
        self.history.give_up();
        self.events.revisions_mut().give_up();
    }

    /// Write what is due and take it, here ([`History::write_due`]).
    pub(crate) fn write_due(&mut self) -> Result<usize, EngineError> {
        let moved = self.moved.map(|(_, through)| through);
        let history = self.history.write_due_through(moved)?;
        Ok(history + self.events.revisions_mut().write_due()?)
    }

    /// The segments under the map.
    pub(crate) fn segments(&self) -> ImageSegments {
        ImageSegments::under(&self.history, &self.events)
    }

    /// The map a local image is exported from, whose rows are those no
    /// segment holds, with what the image carries beside them.
    pub(crate) fn for_image(self) -> (Self, history::HistoryImageV1, ImageSegments) {
        let history = self.history.settled();
        let (events, events_alone) = self.events.settled();
        let image = history::HistoryImageV1 {
            events: events.image(),
            ..history.image()
        };
        let segments = ImageSegments::under(&history, &events);
        let alone = RecoveryMap {
            history: history.tail_alone(),
            events: events_alone,
            ..self
        };
        (alone, image, segments)
    }

    /// The journal sequence of the last commit published into it.
    pub const fn stamp(&self) -> u64 {
        self.stamp
    }

    /// Rows held, over every collection.
    pub fn len(&self) -> usize {
        self.tables.iter().map(OrdMap::len).sum::<usize>()
            + self.history.len()
            + self.events.revisions().len()
    }

    /// Rows held of `collection` (diagnostic): of the event rows, revisions.
    pub fn len_of(&self, collection: Collection) -> usize {
        if collection == EVENTS {
            return self.events.revisions().len();
        }
        match history::column(collection.id()) {
            Some(column) => self.history.len_of(column),
            None => self.table(collection.id()).map_or(0, OrdMap::len),
        }
    }

    /// Whether it holds no row.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Key and value bytes held (diagnostic).
    pub const fn bytes(&self) -> usize {
        self.bytes + self.history.bytes() + self.events.revisions().bytes()
    }

    fn table(&self, collection: CollectionId) -> Option<&Table> {
        slot(collection).map(|i| &self.tables[i])
    }

    fn table_mut(&mut self, collection: CollectionId) -> Option<&mut Table> {
        slot(collection).map(|i| &mut self.tables[i])
    }

    /// The row under `key`, if it holds one, of a collection other than
    /// executed history's.
    pub fn row(&self, collection: CollectionId, key: &[u8]) -> Option<&[u8]> {
        self.table(collection)?.get(key).map(|v| &**v)
    }

    /// Put `value` under `key`, or delete the row under it.
    fn put(&mut self, collection: CollectionId, key: &[u8], value: Option<&[u8]>) {
        if let Some(column) = history::column(collection) {
            // The lowering refuses any other key before it is staged.
            debug_assert!(position(key).is_some(), "history not under a position");
            if let Some(position) = position(key) {
                self.history.put(column, position, value);
            }
            return;
        }
        if collection == Collection::ProtocolV1.id()
            && let Some(epoch) = log_epoch(key)
            && self.moved.is_none_or(|(newest, _)| newest <= epoch)
        {
            // The lowering has read the row.
            let log = value.and_then(|row| decode_log(row).ok());
            self.moved = log.map(|log| (epoch, log.from.position.get()));
        }
        let Some(table) = self.table_mut(collection) else {
            debug_assert!(false, "a row of a collection the projection keeps");
            return;
        };
        let (added, removed) = match value {
            Some(value) => {
                let added = key.len() + value.len();
                let old = table.insert(Bytes::from(key), Bytes::from(value));
                (added, old.map_or(0, |old| key.len() + old.len()))
            }
            None => (0, table.remove(key).map_or(0, |old| key.len() + old.len())),
        };
        self.bytes = self.bytes + added - removed;
    }

    /// Publish `delta`, the changes of the commit stamped `stamp`.
    ///
    /// Debug builds check a delta that changes anything was made over the
    /// map at this stamp, as the index's are (#282's review).
    pub fn publish(&mut self, delta: RecoveryDelta, stamp: u64) {
        // A delta that changes nothing (the reference store's) may come
        // from anywhere.
        debug_assert!(
            delta.is_empty() || delta.base == self.stamp,
            "a recovery delta made over the map at {}, published onto it at {}",
            delta.base,
            self.stamp
        );
        debug_assert!(
            !delta.rows.keys().any(|(c, _)| *c == EVENTS.id()),
            "event rows not staged"
        );
        self.history.settle_a_commit(delta.rows.len());
        self.events.publish(delta.events);
        self.events.begin_at(delta.events_from);
        for ((collection, key), value) in delta.rows {
            self.put(collection, &key, value.as_deref());
        }
        self.stamp = stamp;
        // This build kept each key's tails through the commit (task-d116):
        // their mark says so, so an image an older build publishes later,
        // carrying it unchanged, is told apart (`tails::image_covered`).
        let protocol = Collection::ProtocolV1.id();
        let kept = crate::tails::kept_key();
        if let Some(Ok((past, covered))) = self.row(protocol, &kept).map(crate::tails::decode_kept)
            && covered != stamp
        {
            self.put(
                protocol,
                &kept,
                Some(&crate::tails::encode_kept(past, stamp)),
            );
        }
    }

    /// Drop every row: the store quarantined, and the next open rebuilds
    /// it from the local image and the journal.
    pub fn clear(&mut self) {
        *self = RecoveryMap::default();
    }

    /// The rows of `collection`, one other than executed history's.
    pub fn rows_of(&self, collection: Collection) -> impl Iterator<Item = (&[u8], &[u8])> {
        let table = self.table(collection.id());
        table.into_iter().flatten().map(|(k, v)| (&**k, &**v))
    }

    /// One page of `collection`'s rows, under the engines' paging contract:
    /// within the interval and past the cursor, in the request's
    /// direction, held to its row and byte budgets, and a next row larger
    /// than the byte budget with no row in the page refused.
    fn page(
        &self,
        collection: CollectionId,
        request: &ScanRequest,
    ) -> Result<RowPage, EngineError> {
        if collection == EVENTS.id() {
            let mut page = Page::new(request);
            let whole = self.fill_events(&mut page)?;
            return Ok(page.end(whole));
        }
        if let Some(column) = history::column(collection) {
            return self.history_page(column, request);
        }
        let Some(table) = self.table(collection) else {
            return Ok(Page::new(request).end(true));
        };
        table_page(table, request)
    }

    /// Fill `page` with the log's event rows. Returns whether it has room
    /// for them all.
    fn fill_events(&self, page: &mut Page<'_>) -> Result<bool, EngineError> {
        let (lower, upper) = interval(page.request);
        let back = page.request.direction == Direction::Reverse;
        self.events
            .walk(lower, upper, back, |key, value| page.take(key, value))
    }

    /// [`Self::page`] of a column of executed history: the tail's rows and
    /// the segments' under them, in one order.
    fn history_page(&self, column: usize, request: &ScanRequest) -> Result<RowPage, EngineError> {
        let back = request.direction == Direction::Reverse;
        let (lower, upper) = interval(request);
        let mut page = Page::new(request);
        let (Some(first), Some(last)) = (first_position(lower), last_position(upper)) else {
            return Ok(page.end(true));
        };
        let mut at = if back { last } else { first };
        while let Some(position) = self.history.next_held(column, at, back)
            && (first..=last).contains(&position)
        {
            if let Some(value) = self.history.row(column, position)?
                && !page.take(&position.to_be_bytes(), &value)?
            {
                return Ok(page.end(false));
            }
            let next = if back {
                position.checked_sub(1)
            } else {
                position.checked_add(1)
            };
            let Some(next) = next else { break };
            at = next;
        }
        Ok(page.end(true))
    }
}

/// One page of `table`, as [`RecoveryMap::page`] says.
fn table_page(table: &Table, request: &ScanRequest) -> Result<RowPage, EngineError> {
    // The cursor narrows the interval on the side the scan moves away
    // from, so the page starts past it.
    let (lower, upper) = interval(request);
    if empty_interval(lower, upper) {
        return Ok(Page::new(request).end(true));
    }
    let range = table.range::<_, [u8]>((lower, upper));
    let rows: Box<dyn Iterator<Item = (&Bytes, &Bytes)>> = match request.direction {
        Direction::Forward => Box::new(range),
        Direction::Reverse => Box::new(range.rev()),
    };
    let mut page = Page::new(request);
    for (key, value) in rows {
        if !page.take(key, value)? {
            return Ok(page.end(false));
        }
    }
    Ok(page.end(true))
}

/// The first position whose key `lower` lets in.
fn first_position(lower: Bound<&[u8]>) -> Option<u64> {
    let (Bound::Included(key) | Bound::Excluded(key)) = lower else {
        return Some(0);
    };
    let (at, whole) = position_near(key);
    // A key longer than a position's is past the one it starts with, and a
    // shorter one before every position that starts with it.
    let past = key.len() > whole || key.len() == whole && matches!(lower, Bound::Excluded(_));
    if past { at.checked_add(1) } else { Some(at) }
}

/// The last position whose key `upper` lets in.
fn last_position(upper: Bound<&[u8]>) -> Option<u64> {
    let (Bound::Included(key) | Bound::Excluded(key)) = upper else {
        return Some(u64::MAX);
    };
    let (at, whole) = position_near(key);
    let before = key.len() < whole || key.len() == whole && matches!(upper, Bound::Excluded(_));
    if before { at.checked_sub(1) } else { Some(at) }
}

/// The position `key` starts, or is a start of, and a position key's length.
fn position_near(key: &[u8]) -> (u64, usize) {
    let mut at = [0; 8];
    let len = key.len().min(at.len());
    at[..len].copy_from_slice(&key[..len]);
    (u64::from_be_bytes(at), at.len())
}

/// A page being filled, held to its request's budgets.
struct Page<'a> {
    request: &'a ScanRequest,
    rows: Vec<Row>,
    bytes: usize,
}

impl<'a> Page<'a> {
    fn new(request: &'a ScanRequest) -> Self {
        Page {
            request,
            rows: Vec::new(),
            bytes: 0,
        }
    }

    /// Rows it has room for, but for their bytes.
    fn room(&self) -> Option<NonZeroU32> {
        let taken = u32::try_from(self.rows.len()).unwrap_or(u32::MAX);
        NonZeroU32::new(self.request.max_rows.get().saturating_sub(taken))
    }

    /// Fill it with the projection's event rows, those before `from`.
    /// Returns whether it has room for them all.
    fn take_events_before<V: OrderedRead>(
        &mut self,
        from: EventAt,
        view: &V,
    ) -> Result<bool, EngineError> {
        let begins = from.key();
        let (lower, upper) = interval(self.request);
        let upper = match upper {
            Bound::Included(key) if key < begins.as_slice() => upper,
            Bound::Excluded(key) if key <= begins.as_slice() => upper,
            _ => Bound::Excluded(begins.as_slice()),
        };
        if empty_interval(lower, upper) {
            return Ok(true);
        }
        let Some(room) = self.room() else {
            return Ok(false);
        };
        let request = ScanRequest {
            lower: lower.map(<[u8]>::to_vec),
            upper: upper.map(<[u8]>::to_vec),
            resume_after: None,
            max_rows: room,
            ..self.request.clone()
        };
        let found = match view.scan_page(EVENTS.id(), &request) {
            // A row larger than any page is refused as the first of one.
            Err(e) if e.class == ErrorClass::Limit && !self.rows.is_empty() => return Ok(false),
            found => found?,
        };
        for row in found.rows {
            if !self.take(&row.key, &row.value)? {
                return Ok(false);
            }
        }
        Ok(found.exhausted)
    }

    /// Take the next row, or say it is the next page's.
    fn take(&mut self, key: &[u8], value: &[u8]) -> Result<bool, EngineError> {
        let bytes = self.bytes + key.len() + value.len();
        if self.rows.len() >= self.request.max_rows.get() as usize {
            return Ok(false);
        }
        if bytes > self.request.max_bytes.get() as usize {
            if self.rows.is_empty() {
                return Err(EngineError::new(
                    ErrorClass::Limit,
                    "next row exceeds page byte budget",
                ));
            }
            return Ok(false);
        }
        self.bytes = bytes;
        self.rows.push(Row {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        Ok(true)
    }

    fn end(self, exhausted: bool) -> RowPage {
        RowPage {
            rows: self.rows,
            exhausted,
        }
    }
}

/// The keys `request` asks for: its interval, on from its cursor.
fn interval(request: &ScanRequest) -> (Bound<&[u8]>, Bound<&[u8]>) {
    let (lower, upper) = (bound(&request.lower), bound(&request.upper));
    match (request.resume_after.as_deref(), request.direction) {
        (None, _) => (lower, upper),
        (Some(cursor), Direction::Forward) => (tighter_lower(lower, cursor), upper),
        (Some(cursor), Direction::Reverse) => (lower, tighter_upper(upper, cursor)),
    }
}

fn bound(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match b {
        Bound::Included(k) => Bound::Included(k.as_slice()),
        Bound::Excluded(k) => Bound::Excluded(k.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

/// The tighter of a lower bound and "above `cursor`".
fn tighter_lower<'a>(lower: Bound<&'a [u8]>, cursor: &'a [u8]) -> Bound<&'a [u8]> {
    match lower {
        Bound::Included(k) | Bound::Excluded(k) if k > cursor => lower,
        _ => Bound::Excluded(cursor),
    }
}

/// The tighter of an upper bound and "below `cursor`".
fn tighter_upper<'a>(upper: Bound<&'a [u8]>, cursor: &'a [u8]) -> Bound<&'a [u8]> {
    match upper {
        Bound::Included(k) | Bound::Excluded(k) if k < cursor => upper,
        _ => Bound::Excluded(cursor),
    }
}

/// Whether no key lies between `lower` and `upper`: a range over them
/// would panic in the map, as it would in a `BTreeMap`.
fn empty_interval(lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> bool {
    match (lower, upper) {
        (Bound::Included(l), Bound::Included(u)) => l > u,
        (Bound::Included(l) | Bound::Excluded(l), Bound::Excluded(u))
        | (Bound::Excluded(l), Bound::Included(u)) => l >= u,
        _ => false,
    }
}

impl OrderedRead for RecoveryMap {
    fn get(&self, collection: CollectionId, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        if collection == EVENTS.id() {
            return self.events.row(key);
        }
        match history::column(collection) {
            Some(column) => match position(key) {
                Some(position) => self.history.row(column, position),
                None => Ok(None),
            },
            None => Ok(self.row(collection, key).map(<[u8]>::to_vec)),
        }
    }

    fn scan_page(
        &self,
        collection: CollectionId,
        request: &ScanRequest,
    ) -> Result<RowPage, EngineError> {
        self.page(collection, request)
    }
}

/// One commit's changes to the map, staged until its outcome is known
/// (rule (d)). It rides in the index's delta, so it is published, held or
/// dropped with it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryDelta {
    /// Each row the commit changes, with its last value: `None` deletes.
    rows: BTreeMap<(CollectionId, Vec<u8>), Option<Vec<u8>>>,
    /// The revisions whose event rows it changes, once it is staged.
    events: Revisions,
    /// Where the event log begins after it, if later than before.
    events_from: EventAt,
    /// The stamp of the map it was made over.
    base: u64,
}

impl RecoveryDelta {
    /// No changes, over the map at `base`.
    pub fn over(base: u64) -> Self {
        RecoveryDelta {
            base,
            ..RecoveryDelta::default()
        }
    }

    /// Whether it changes nothing.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.events.is_empty() && self.events_from == EventAt::default()
    }

    /// Rows it changes: of the event rows, revisions.
    pub fn len(&self) -> usize {
        self.rows.len() + self.events.len()
    }

    /// Lay its event rows over those of `map`, the one it was made over, so
    /// that publishing it reads nothing, with the event log to begin at
    /// `from` after it.
    pub(crate) fn staged(mut self, map: &RecoveryMap, from: EventAt) -> Result<Self, EngineError> {
        let mut events = self.rows.split_off(&(EVENTS.id(), Vec::new()));
        let after = CollectionId(EVENTS.id().0 + 1);
        self.rows
            .append(&mut events.split_off(&(after, Vec::new())));
        // Compaction goes no further than a floor an earlier commit set. (What
        // is before the log's beginning already is a replay's, of rows that
        // compaction has been past.)
        let (was, is) = (map.events.from().key(), from.key());
        let own = |key: &[u8]| was.as_slice() <= key && key < is.as_slice();
        if events.keys().any(|(_, key)| own(key)) {
            return Err(EngineError::new(
                ErrorClass::Corrupt,
                "compaction past an event row of its own commit",
            ));
        }
        let events = events.into_iter().map(|((_, key), value)| (key, value));
        self.events = map.events.stage(events)?;
        self.events_from = from;
        Ok(self)
    }

    /// Its row under `key`: `Some(None)` is a delete, and `None` means it
    /// does not change the key.
    pub fn row(&self, collection: CollectionId, key: &[u8]) -> Option<Option<&[u8]>> {
        // A borrowed lookup would need a key type of its own; a commit's
        // reads of these rows are a few a command.
        self.rows
            .get(&(collection, key.to_vec()))
            .map(Option::as_deref)
    }

    /// Take `update`: a later change to a key replaces an earlier one.
    pub fn keep(&mut self, update: StoreUpdate) {
        debug_assert!(diverted(update.collection));
        self.rows
            .insert((update.collection, update.key), update.value);
    }
}

/// Its rows before they are staged: a record's own commit reads the event rows
/// of the records before it here.
impl Overlay for RecoveryDelta {
    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn row(&self, collection: CollectionId, key: &[u8]) -> Option<Option<Vec<u8>>> {
        let row = RecoveryDelta::row(self, collection, key)?;
        Some(row.map(<[u8]>::to_vec))
    }

    fn in_scan_order(
        &self,
        collection: CollectionId,
        request: &ScanRequest,
    ) -> VecDeque<(Vec<u8>, Option<Vec<u8>>)> {
        // A start scans for each record, so it takes the rows of the interval
        // and no others, and no more of them than a page can say there are.
        let from = match &request.lower {
            Bound::Included(key) | Bound::Excluded(key) => (collection, key.clone()),
            Bound::Unbounded => (collection, Vec::new()),
        };
        let to = match &request.upper {
            Bound::Included(key) | Bound::Excluded(key) => (collection, key.clone()),
            Bound::Unbounded => (CollectionId(collection.0 + 1), Vec::new()),
        };
        if from > to {
            return VecDeque::new();
        }
        let rows = self
            .rows
            .range(from..=to)
            .filter(|((c, key), _)| {
                *c == collection && request.contains(key) && request.past_cursor(key)
            })
            .map(|((_, key), value)| (key, value));
        match request.direction {
            Direction::Forward => one_past_a_page(request, rows),
            Direction::Reverse => one_past_a_page(request, rows.rev()),
        }
    }
}

/// The first of `rows`, up to one more with a value than a page of `request`
/// takes.
fn one_past_a_page<'a>(
    request: &ScanRequest,
    rows: impl Iterator<Item = (&'a Vec<u8>, &'a Option<Vec<u8>>)>,
) -> VecDeque<(Vec<u8>, Option<Vec<u8>>)> {
    let mut taken = VecDeque::new();
    let mut left = u64::from(request.max_rows.get()) + 1;
    for (key, value) in rows {
        taken.push_back((key.clone(), value.clone()));
        left -= u64::from(value.is_some());
        if left == 0 {
            break;
        }
    }
    taken
}

/// A view with the recovery map laid in for its collections: what every
/// reader of a projection reads under the journaled store.
///
/// `M` is the map: owned (a version pinned with a snapshot) or borrowed
/// (the lowering's, under the gate's lock).
#[derive(Clone, Debug)]
pub struct WithRecovery<V, M = RecoveryMap> {
    view: V,
    map: M,
    /// Whether the map stands in for the view's rows of its collections:
    /// the journaled store's views. The reference store keeps its rows,
    /// and its views read them from the view.
    diverting: bool,
}

impl<V, M: Borrow<RecoveryMap>> WithRecovery<V, M> {
    /// `view`, with `map` in place of its rows of the map's collections.
    pub const fn new(view: V, map: M) -> Self {
        WithRecovery {
            view,
            map,
            diverting: true,
        }
    }

    /// `view` as it is: a store that keeps every row in its projection
    /// (the reference store), whose map is empty.
    pub const fn passthrough(view: V, map: M) -> Self {
        WithRecovery {
            view,
            map,
            diverting: false,
        }
    }

    /// Whether the map stands in for the view's rows of its collections.
    pub const fn diverting(&self) -> bool {
        self.diverting
    }

    /// The view under the map.
    pub const fn view(&self) -> &V {
        &self.view
    }

    /// The map.
    pub fn map(&self) -> &RecoveryMap {
        self.map.borrow()
    }

    /// The view and the map, apart.
    pub fn into_parts(self) -> (V, M) {
        (self.view, self.map)
    }
}

impl<V: OrderedRead, M: Borrow<RecoveryMap>> OrderedRead for WithRecovery<V, M> {
    fn get(&self, collection: CollectionId, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        let map = self.map.borrow();
        let ours = || collection != EVENTS.id() || key >= map.events.from().key().as_slice();
        if self.diverting && diverted(collection) && ours() {
            map.get(collection, key)
        } else {
            self.view.get(collection, key)
        }
    }

    fn scan_page(
        &self,
        collection: CollectionId,
        request: &ScanRequest,
    ) -> Result<RowPage, EngineError> {
        let map = self.map.borrow();
        if !self.diverting || !diverted(collection) {
            return self.view.scan_page(collection, request);
        }
        if collection != EVENTS.id() {
            return map.scan_page(collection, request);
        }
        // The event rows before where the log begins are the projection's,
        // and the page goes on across the two.
        let mut page = Page::new(request);
        let from = map.events.from();
        let whole = match request.direction {
            Direction::Forward => {
                page.take_events_before(from, &self.view)? && map.fill_events(&mut page)?
            }
            Direction::Reverse => {
                map.fill_events(&mut page)? && page.take_events_before(from, &self.view)?
            }
        };
        Ok(page.end(whole))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn protocol() -> CollectionId {
        Collection::ProtocolV1.id()
    }

    fn pending() -> CollectionId {
        Collection::PendingPayloadV1.id()
    }

    fn update(collection: CollectionId, key: &[u8], value: Option<&[u8]>) -> StoreUpdate {
        StoreUpdate {
            collection,
            key: key.to_vec(),
            value: value.map(<[u8]>::to_vec),
        }
    }

    fn scan(map: &RecoveryMap, request: ScanRequest) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let mut request = request;
        loop {
            let page = map.scan_page(protocol(), &request).unwrap();
            out.extend(page.rows.iter().map(|r| r.key.clone()));
            match page.rows.last() {
                Some(last) if !page.exhausted => request.resume_after = Some(last.key.clone()),
                _ => return out,
            }
        }
    }

    #[test]
    fn a_published_delta_is_read_and_a_pinned_version_keeps_its_rows() {
        let mut map = RecoveryMap::at(4);
        let mut delta = RecoveryDelta::over(4);
        delta.keep(update(protocol(), b"a", Some(b"1")));
        delta.keep(update(pending(), b"a", Some(b"2")));
        delta.keep(update(protocol(), b"b", Some(b"3")));
        delta.keep(update(protocol(), b"b", None));
        map.publish(delta, 7);
        assert_eq!(map.stamp(), 7);
        assert_eq!(map.len(), 2);
        assert_eq!(map.bytes(), 4);
        assert_eq!(map.row(protocol(), b"a"), Some(&b"1"[..]));
        assert_eq!(map.row(pending(), b"a"), Some(&b"2"[..]));
        assert_eq!(map.row(protocol(), b"b"), None);
        let pinned = map.clone();
        let mut delta = RecoveryDelta::over(7);
        delta.keep(update(protocol(), b"a", None));
        map.publish(delta, 8);
        assert_eq!(map.row(protocol(), b"a"), None);
        assert_eq!(pinned.row(protocol(), b"a"), Some(&b"1"[..]));
        assert_eq!(map.bytes(), 2);
    }

    #[test]
    fn pages_follow_the_engines_contract_both_ways() {
        let rows: Vec<(CollectionId, Vec<u8>, Vec<u8>)> = (0u8..10)
            .map(|i| (protocol(), vec![i], vec![i; 3]))
            .collect();
        let map = RecoveryMap::from_rows(1, rows).unwrap();
        let all = ScanRequest::all(3, 1 << 20);
        assert_eq!(
            scan(&map, all.clone()),
            (0u8..10).map(|i| vec![i]).collect::<Vec<_>>()
        );
        let reverse = ScanRequest {
            direction: Direction::Reverse,
            ..all.clone()
        };
        assert_eq!(
            scan(&map, reverse.clone()),
            (0u8..10).rev().map(|i| vec![i]).collect::<Vec<_>>()
        );
        let bounded = ScanRequest {
            lower: Bound::Included(vec![2]),
            upper: Bound::Excluded(vec![6]),
            ..all.clone()
        };
        assert_eq!(
            scan(&map, bounded.clone()),
            vec![vec![2], vec![3], vec![4], vec![5]]
        );
        let bounded_reverse = ScanRequest {
            direction: Direction::Reverse,
            ..bounded
        };
        assert_eq!(
            scan(&map, bounded_reverse),
            vec![vec![5], vec![4], vec![3], vec![2]]
        );
        // A cursor past the interval's end: nothing, not a panic.
        let past = ScanRequest {
            upper: Bound::Included(vec![4]),
            resume_after: Some(vec![4]),
            ..all.clone()
        };
        assert!(map.scan_page(protocol(), &past).unwrap().rows.is_empty());
        // The byte budget: a page stops before it, and a first row past it
        // is refused.
        let small = ScanRequest::all(100, 9);
        let page = map.scan_page(protocol(), &small).unwrap();
        assert_eq!(page.rows.len(), 2);
        assert!(!page.exhausted);
        let tiny = ScanRequest::all(100, 3);
        assert_eq!(
            map.scan_page(protocol(), &tiny).unwrap_err().class,
            ErrorClass::Limit
        );
        // Another collection reads as empty.
        let other = map.scan_page(Collection::KvCurrentV1.id(), &all).unwrap();
        assert!(other.rows.is_empty() && other.exhausted);
    }

    #[test]
    fn a_view_with_the_map_reads_the_two_collections_from_it() {
        let map =
            RecoveryMap::from_rows(1, [(protocol(), b"k".to_vec(), b"map".to_vec())]).unwrap();
        let view = RecoveryMap::default();
        let with = WithRecovery::new(view, &map);
        assert_eq!(with.get(protocol(), b"k").unwrap(), Some(b"map".to_vec()));
        assert_eq!(with.get(Collection::KvCurrentV1.id(), b"k").unwrap(), None);
        assert!(RecoveryMap::from_rows(1, [(Collection::KvCurrentV1.id(), b"k", b"v")]).is_err());
    }

    /// Bits that look random, the same every run.
    struct Bits(u64);

    impl Bits {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 11) % n
        }
    }

    /// Executed history beside a table of the same rows, which knows no
    /// segments.
    #[derive(Clone)]
    struct Beside {
        map: RecoveryMap,
        /// Each column's rows, kept as three collections of the map's tables.
        table: RecoveryMap,
    }

    const TABLES: [Collection; history::COLUMNS] = [
        Collection::ProtocolV1,
        Collection::RetryV1,
        Collection::PendingPayloadV1,
    ];

    impl Beside {
        fn commit(&mut self, rows: &[(usize, u64, Option<Vec<u8>>)]) {
            self.commit_with(rows, None);
        }

        /// The same, with a voter's log row, which is no row of history.
        fn commit_with(
            &mut self,
            rows: &[(usize, u64, Option<Vec<u8>>)],
            log: Option<StoreUpdate>,
        ) {
            let at = self.map.stamp();
            let mut log = log.into_iter();
            for (map, collections) in [(&mut self.map, HISTORY), (&mut self.table, TABLES)] {
                let mut delta = RecoveryDelta::over(at);
                for (column, position, value) in rows {
                    delta.keep(StoreUpdate {
                        collection: collections[*column].id(),
                        key: position.to_be_bytes().to_vec(),
                        value: value.clone(),
                    });
                }
                log.by_ref().for_each(|row| delta.keep(row));
                map.publish(delta, at + 1);
            }
        }

        /// Pages of random bounds, directions, cursors and budgets, and
        /// rows by key: the same from both.
        fn check(&self, bits: &mut Bits, last: u64) {
            for _ in 0..12 {
                let column = bits.below(3) as usize;
                let key = |bits: &mut Bits| {
                    let mut key = bits.below(last + 3).to_be_bytes().to_vec();
                    // A bound need not be a position.
                    match bits.below(6) {
                        0 => key.truncate(bits.below(8) as usize),
                        1 => key.push(0),
                        _ => {}
                    }
                    key
                };
                let bound = |bits: &mut Bits| match bits.below(4) {
                    0 => Bound::Unbounded,
                    1 => Bound::Excluded(key(bits)),
                    _ => Bound::Included(key(bits)),
                };
                let (lower, upper) = (bound(bits), bound(bits));
                let request = ScanRequest {
                    lower,
                    upper,
                    direction: [Direction::Forward, Direction::Reverse][bits.below(2) as usize],
                    resume_after: (bits.below(2) == 0)
                        .then(|| bits.below(last + 3).to_be_bytes().to_vec()),
                    ..ScanRequest::all(1 + bits.below(40) as u32, 40 + bits.below(4000) as u32)
                };
                let (ours, plain) = (
                    self.map.scan_page(HISTORY[column].id(), &request),
                    self.table.scan_page(TABLES[column].id(), &request),
                );
                assert_eq!(ours.is_err(), plain.is_err(), "{request:?}");
                if let (Ok(ours), Ok(plain)) = (ours, plain) {
                    assert_eq!(ours, plain, "column {column} {request:?}");
                }
                let at = bits.below(last + 3).to_be_bytes();
                assert_eq!(
                    self.map.get(HISTORY[column].id(), &at).unwrap(),
                    self.table.get(TABLES[column].id(), &at).unwrap()
                );
            }
        }

        /// Every row, from both.
        fn check_all(&self) {
            for (ours, plain) in HISTORY.into_iter().zip(TABLES) {
                let all = ScanRequest::all(u32::MAX, u32::MAX);
                assert_eq!(
                    self.map.scan_page(ours.id(), &all).unwrap(),
                    self.table.scan_page(plain.id(), &all).unwrap()
                );
            }
        }
    }

    /// Commits that never stop, each of a full projection batch, and writes
    /// that take most of the time since the last one began, as the pacing
    /// has them: each log gives a segment's rows back well before the next
    /// one's have come, so what is in memory doesn't grow with the run.
    #[test]
    fn a_load_that_never_stops_leaves_no_more_in_memory_than_a_short_one() {
        const CUT: u64 = 1024;
        const BATCH: u64 = 128;
        let mark = coord_types::identity::Digest32([7; 32]);
        let store =
            history::SegmentStore::cut_at(Arc::<history::MemorySegments>::default(), mark, CUT);
        let events = history::Segments::in_store(store.of_events());
        let mut map = RecoveryMap::at(0)
            .over_history(history::Segments::in_store(store), &[])
            .unwrap()
            .over_events(events, &EventsImageV1::default());
        let mut out: Option<(HistoryJob, u64)> = None;
        let (mut began, mut written, mut most) = (0, 0, 0);
        for commit in 0..1500u64 {
            let mut delta = RecoveryDelta::over(commit);
            let mut rows = BTreeMap::new();
            for at in commit * BATCH + 1..=(commit + 1) * BATCH {
                for collection in HISTORY {
                    delta.keep(update(collection.id(), &at.to_be_bytes(), Some(&[1; 40])));
                }
                let key = EventAt {
                    revision: at,
                    ordinal: 0,
                }
                .key();
                rows.insert(key.to_vec(), Some(vec![2; 40]));
            }
            delta.events = map.events().stage(rows).unwrap();
            map.publish(delta, commit + 1);
            if out.as_ref().is_some_and(|(_, ends)| *ends <= commit) {
                let (job, _) = out.take().unwrap();
                map.install(job.run().unwrap()).unwrap();
                written += 1;
            }
            if out.is_none()
                && let Some(job) = map.due()
            {
                out = Some((job, commit + (commit - began) * 3 / 4));
                began = commit;
            }
            let revisions = map.events().revisions().len() as u64;
            for positions in [map.len_of(HISTORY[1]) as u64, revisions] {
                most = most.max(positions);
            }
        }
        assert!(written > 100, "{written}");
        assert!(most <= 2 * CUT, "{most} positions in memory");
    }

    /// Commits, segments written while more commits come, failed writes,
    /// segments written again over changed and deleted records, pinned
    /// versions and boots from an image, in a random order: the rows read
    /// are always those of a table that has no segments.
    #[test]
    fn history_over_segments_reads_as_one_table() {
        for seed in 1..=60u64 {
            let bits = &mut Bits(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let files = Arc::new(history::MemorySegments::default());
            let mark = coord_types::identity::Digest32([seed as u8; 32]);
            let cut = 1 + bits.below(30);
            let open = || history::SegmentStore::cut_at(files.clone(), mark, cut);
            let mut now = Beside {
                map: RecoveryMap::at(0)
                    .over_history(history::Segments::in_store(open()), &[])
                    .unwrap(),
                table: RecoveryMap::at(0),
            };
            // History need not begin at the first position.
            let mut last = bits.below(50);
            let (mut job, mut pinned) = (None, Vec::new());
            let (mut written, mut again, mut boots, mut most) = (0, 0, 0, 0);
            for _ in 0..400 {
                match bits.below(20) {
                    0..=9 => {
                        let mut rows = Vec::new();
                        for _ in 0..=bits.below(3) {
                            last += 1;
                            let size = 1 + bits.below(60) as usize;
                            let value = |tag: u64| Some(vec![(last + tag) as u8; size]);
                            rows.push((1, last, value(0)));
                            if bits.below(5) > 0 {
                                rows.push((0, last, value(1)));
                                rows.push((2, last, value(2)));
                            }
                        }
                        now.commit(&rows);
                    }
                    // A decided record changes or goes after its execution.
                    10..=11 if last > 0 => {
                        let at = 1 + last.saturating_sub(bits.below(80)).min(last - 1);
                        let value = (bits.below(3) > 0).then(|| vec![bits.below(256) as u8; 9]);
                        if now.map.history().row(1, at).unwrap().is_some() {
                            now.commit(&[(2, at, value)]);
                        }
                    }
                    // A thread starts writing, or ends, or fails.
                    12..=14 if job.is_none() => job = now.map.due(),
                    12..=14 => {
                        let job = job.take().expect("just seen");
                        if bits.below(8) > 0 {
                            let done = job.run().unwrap();
                            written += 1;
                            again += usize::from(done.segments() > 1);
                            now.map.install(done).unwrap();
                        } else {
                            now.map.give_up();
                        }
                    }
                    15 => pinned.push(now.clone()),
                    16 if !pinned.is_empty() => {
                        let at = bits.below(pinned.len() as u64) as usize;
                        pinned.swap_remove(at).check_all();
                    }
                    // A boot from the image of what was committed: its rows
                    // are the tail's, and the segments are its names.
                    17 if bits.below(4) == 0 => {
                        job = None;
                        pinned.clear();
                        let history = now.map.history();
                        let image = history.image();
                        let rows = HISTORY.into_iter().enumerate().flat_map(|(column, c)| {
                            let rows = history.rows(column);
                            rows.map(move |(at, row)| (c.id(), at.to_be_bytes(), row.to_vec()))
                        });
                        let map = RecoveryMap::from_rows(now.map.stamp(), rows).unwrap();
                        let store = open();
                        let segments =
                            history::Segments::open(store.clone(), &image.segments).unwrap();
                        store.remove_leftovers().unwrap();
                        let map = map.over_history(segments, &image.deleted).unwrap();
                        assert_eq!(map.history(), now.map.history());
                        now.map = map;
                        boots += 1;
                        now.check_all();
                    }
                    _ => now.check(bits, last),
                }
                most = most.max(now.map.history().len());
            }
            now.check_all();
            for pinned in &pinned {
                pinned.check_all();
            }
            assert!(written > 0 && boots > 0, "seed {seed}: {written} {boots}");
            assert!(seed > 1 || again > 0, "no segment was written again");
            // Whatever is held once nothing is due is under a segment's worth
            // and what lies over the segments.
            if job.take().is_some() {
                now.map.give_up();
            }
            now.map.write_due().unwrap();
            let history = now.map.history();
            assert!(history.len_of(1) < cut as usize, "seed {seed}");
        }
    }

    /// The log row of a voter whose entries rows are in `decided_v1` through
    /// `moved`.
    fn log_row(epoch: u64, moved: u64) -> StoreUpdate {
        use coord_consensus::frames::{rows::LogRowV1, wire::Place};
        let place = |position| Place {
            position: coord_types::ids::ExecutionPosition::new(position).unwrap(),
            digest: coord_types::identity::Digest32([7; 32]),
        };
        let epoch = ConfigurationEpoch::new(epoch).unwrap();
        let label = coord_types::ids::Ballot {
            epoch,
            number: 1,
            leader: coord_types::ids::ReplicaId([1; 16]),
        };
        let row = LogRowV1 {
            label,
            start: place(0),
            from: place(moved),
            accepted: place(moved),
            staged: None,
        };
        coord_consensus::frames::rows::log_update(epoch, &row).unwrap()
    }

    /// Commits of `each` commands by frame through `last`, whose log rows go
    /// to `decided_v1` once `kept` later commands executed. Returns the segments
    /// each job wrote.
    fn by_frame(
        now: &mut Beside,
        commands: std::ops::RangeInclusive<u64>,
        kept: u64,
    ) -> Vec<usize> {
        const EACH: u64 = 5;
        let mut wrote = Vec::new();
        for last in commands.step_by(EACH as usize) {
            let executed = |at| (1, at, Some(vec![at as u8; 20]));
            let mut rows: Vec<_> = (last..last + EACH).map(executed).collect();
            let moves = last.checked_sub(kept).filter(|first| *first > 0);
            rows.extend(moves.map(|first| (2, first, Some(vec![last as u8; 90]))));
            now.commit_with(&rows, moves.map(|first| log_row(1, first + EACH - 1)));
            if let Some(job) = now.map.due() {
                let done = job.run().unwrap();
                wrote.push(done.segments());
                now.map.install(done).unwrap();
            }
        }
        wrote
    }

    /// A frame log's rows come to executed history long after their commands
    /// executed. No segment is cut before they are there, so none is written
    /// again for them.
    #[test]
    fn a_segment_waits_for_a_frame_logs_rows() {
        let (cut, kept) = (50, 200);
        let files = Arc::new(history::MemorySegments::default());
        let mark = coord_types::identity::Digest32([3; 32]);
        let store = history::SegmentStore::cut_at(files, mark, cut);
        let over = history::Segments::in_store(store);
        let mut now = Beside {
            map: RecoveryMap::at(0).over_history(over, &[]).unwrap(),
            table: RecoveryMap::at(0),
        };
        now.commit_with(&[], Some(log_row(1, 0)));
        let wrote = by_frame(&mut now, 1..=2000, kept);
        assert!(wrote.len() > 30, "{wrote:?}");
        assert!(wrote.iter().all(|segments| *segments == 1), "{wrote:?}");
        now.check_all();
        // What waits is the rows kept, and under a segment's worth beside them.
        now.map.write_due().unwrap();
        let waits = now.map.history().len_of(1) as u64;
        assert!((kept..kept + cut).contains(&waits), "{waits}");

        // An older epoch's log says nothing of this one, and a log that is gone
        // holds nothing back.
        now.commit_with(&[], Some(log_row(2, 0)));
        now.map.write_due().unwrap();
        assert_eq!(now.map.history().len_of(1) as u64, waits);
        now.commit_with(&[], Some(log_row(1, 2000)));
        assert!(now.map.due().is_none());
        let gone = StoreUpdate {
            value: None,
            ..log_row(2, 0)
        };
        now.commit_with(&[], Some(gone));
        now.map.write_due().unwrap();
        assert!((now.map.history().len_of(1) as u64) < cut);
        now.check_all();
    }

    /// A log that stopped moving, as when the ballots after it decide by command,
    /// keeps so many positions in memory and no more, nor bytes.
    #[test]
    fn a_frame_log_that_stopped_does_not_hold_history_in_memory() {
        let most = 2 * coord_consensus::frames::machine::KEEP as u64;
        for (commands, size) in [(most + 500, 10), (600, 100_000)] {
            let files = Arc::new(history::MemorySegments::default());
            let mark = coord_types::identity::Digest32([4; 32]);
            let store = history::SegmentStore::cut_at(files, mark, 100);
            let over = history::Segments::in_store(store);
            let mut map = RecoveryMap::at(0).over_history(over, &[]).unwrap();
            map.put(
                Collection::ProtocolV1.id(),
                &log_row(1, 10).key,
                log_row(1, 10).value.as_deref(),
            );
            for at in 1..=commands {
                map.history.put(1, at, Some(&[1]));
                map.history.put(0, at, Some(&vec![at as u8; size]));
                map.write_due().unwrap();
                assert!(map.history().len_of(1) as u64 <= most + 100, "{at}");
                assert!(map.history().bytes() < 5 * history::SEGMENT_BYTES, "{at}");
            }
            assert!(map.history().segments().len() > 1);
        }
    }

    /// A projection of the event rows a log leaves to it and compaction's
    /// cursor: every other collection is empty.
    #[derive(Clone, Default)]
    struct Projection {
        events: Table,
        cursor: Option<Vec<u8>>,
    }

    impl Projection {
        fn apply(&mut self, updates: &[StoreUpdate]) {
            for update in updates {
                if update.collection != EVENTS.id() {
                    self.cursor.clone_from(&update.value);
                } else if let Some(value) = &update.value {
                    self.events.insert(update.key[..].into(), value[..].into());
                } else {
                    self.events.remove(&update.key[..]);
                }
            }
        }
    }

    impl OrderedRead for Projection {
        fn get(
            &self,
            collection: CollectionId,
            key: &[u8],
        ) -> Result<Option<Vec<u8>>, EngineError> {
            if collection == EVENTS.id() {
                Ok(self.events.get(key).map(|v| v.to_vec()))
            } else if key == crate::compaction::EVENTS_GC_FIELD {
                Ok(self.cursor.clone())
            } else {
                Ok(None)
            }
        }

        fn scan_page(
            &self,
            collection: CollectionId,
            request: &ScanRequest,
        ) -> Result<RowPage, EngineError> {
            assert_eq!(collection, EVENTS.id());
            table_page(&self.events, request)
        }
    }

    /// The event rows of a store, and of one that keeps them in one table.
    #[derive(Clone)]
    struct Logged {
        map: RecoveryMap,
        projection: Projection,
        table: Projection,
        /// Its last revision.
        last: u64,
    }

    impl Logged {
        fn commit(&mut self, rows: &[StoreUpdate], compaction: &[StoreUpdate]) {
            let at = self.map.stamp();
            let mut delta = RecoveryDelta::over(at);
            for row in rows {
                delta.keep(row.clone());
            }
            let collected = self.map.events().collect(compaction).unwrap();
            self.projection.apply(&collected.projection);
            for row in collected.log {
                delta.keep(row);
            }
            let delta = delta.staged(&self.map, collected.from).unwrap();
            self.map.publish(delta, at + 1);
            self.table.apply(rows);
            self.table.apply(compaction);
        }

        fn view(&self) -> WithRecovery<&Projection, &RecoveryMap> {
            WithRecovery::new(&self.projection, &self.map)
        }

        /// A place among the rows, or next to them.
        fn place(&self, bits: &mut Bits) -> EventAt {
            EventAt {
                revision: bits.below(self.last + 3),
                ordinal: bits.below(6) as u32,
            }
        }

        fn check(&self, bits: &mut Bits) {
            let view = self.view();
            for _ in 0..12 {
                let key = |bits: &mut Bits| {
                    let mut key = self.place(bits).key().to_vec();
                    match bits.below(6) {
                        0 => key.truncate(bits.below(12) as usize),
                        1 => key.push(0),
                        _ => {}
                    }
                    key
                };
                let bound = |bits: &mut Bits| match bits.below(4) {
                    0 => Bound::Unbounded,
                    1 => Bound::Excluded(key(bits)),
                    _ => Bound::Included(key(bits)),
                };
                let (lower, upper) = (bound(bits), bound(bits));
                let request = ScanRequest {
                    lower,
                    upper,
                    direction: [Direction::Forward, Direction::Reverse][bits.below(2) as usize],
                    resume_after: (bits.below(2) == 0).then(|| key(bits)),
                    ..ScanRequest::all(1 + bits.below(40) as u32, 40 + bits.below(4000) as u32)
                };
                let (ours, plain) = (
                    view.scan_page(EVENTS.id(), &request),
                    self.table.scan_page(EVENTS.id(), &request),
                );
                assert_eq!(ours.is_err(), plain.is_err(), "{request:?}");
                if let (Ok(ours), Ok(plain)) = (ours, plain) {
                    assert_eq!(ours.rows, plain.rows, "{request:?}");
                    // A page full to the last row need not know that it is
                    // the last.
                    assert!(plain.exhausted || !ours.exhausted, "{request:?}");
                    assert!(ours.exhausted || !ours.rows.is_empty(), "{request:?}");
                }
                let key = key(bits);
                assert_eq!(
                    view.get(EVENTS.id(), &key).unwrap(),
                    self.table.get(EVENTS.id(), &key).unwrap()
                );
            }
        }

        fn check_all(&self) {
            let all = ScanRequest::all(u32::MAX, u32::MAX);
            assert_eq!(
                self.view().scan_page(EVENTS.id(), &all).unwrap(),
                self.table.scan_page(EVENTS.id(), &all).unwrap()
            );
        }
    }

    /// Commits, compactions that stop anywhere, segments written meanwhile,
    /// failed writes, pinned versions, and boots from an image of some time
    /// ago with the commits since: the event rows read are always those of a
    /// store that keeps them in one table.
    #[test]
    fn the_event_log_and_the_projection_read_as_one_table() {
        for seed in 1..=60u64 {
            let bits = &mut Bits(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let files = Arc::new(history::MemorySegments::default());
            let mark = coord_types::identity::Digest32([seed as u8; 32]);
            let cut = 1 + bits.below(30);
            let open = || history::SegmentStore::cut_at(files.clone(), mark, cut).of_events();
            // A restored store has rows of before in its projection.
            let mut table = Projection::default();
            let mut last = bits.below(3) * 20;
            for revision in 1..=last {
                let at = EventAt {
                    revision,
                    ordinal: 0,
                };
                table.events.insert(at.key()[..].into(), [7; 20][..].into());
            }
            let mut map = RecoveryMap::at(0).over_events(
                history::Segments::in_store(open()),
                &EventsImageV1::default(),
            );
            assert!(map.begin_events(&table).unwrap());
            let mut now = Logged {
                map,
                projection: table.clone(),
                table,
                last,
            };
            // The image published last, with the commits since.
            let at = |map: &RecoveryMap| {
                coord_types::ids::LocalJournalSeq::new(map.stamp()).expect("bounded")
            };
            let (alone, under, segments) = now.map.clone().for_image();
            let mut imaged = history::Imaged::from(at(&now.map), segments);
            let mut image = (alone, under, Vec::new());
            let (mut job, mut pinned) = (None, Vec::new());
            let (mut written, mut boots, mut dropped) = (0, 0, 0);
            for _ in 0..400 {
                match bits.below(20) {
                    turn @ 0..=9 => {
                        let mut rows = Vec::new();
                        for _ in 0..=bits.below(3) {
                            // Not every command writes an event.
                            last += 1 + bits.below(2);
                            for ordinal in 0..=(bits.below(2) * bits.below(5)) as u32 {
                                let at = EventAt {
                                    revision: last,
                                    ordinal,
                                };
                                rows.push(StoreUpdate {
                                    collection: EVENTS.id(),
                                    key: at.key().to_vec(),
                                    value: Some(vec![last as u8; bits.below(90) as usize]),
                                });
                            }
                        }
                        now.last = last;
                        // A compaction rides with some.
                        let mut compaction = Vec::new();
                        if turn == 0 {
                            let from = now.map.events().from();
                            // At most to the rows of its own commit.
                            let own = EventAt::of_key(&rows[0].key).unwrap();
                            let to = now.place(bits).clamp(from, own);
                            let held = now.table.events.keys();
                            for key in held.filter(|key| ***key < to.key()[..]) {
                                if bits.below(4) > 0 {
                                    compaction.push(StoreUpdate {
                                        collection: EVENTS.id(),
                                        key: key.to_vec(),
                                        value: None,
                                    });
                                }
                            }
                            compaction.push(crate::compaction::events_cursor_at(to).unwrap());
                        }
                        now.commit(&rows, &compaction);
                        image.2.push(rows);
                    }
                    // A row goes, or is written again, which no command does.
                    10 => {
                        let at = now.place(bits);
                        if at >= now.map.events().from() && at.revision > 0 {
                            let row = StoreUpdate {
                                collection: EVENTS.id(),
                                key: at.key().to_vec(),
                                value: (bits.below(3) > 0).then(|| vec![5; 9]),
                            };
                            now.commit(std::slice::from_ref(&row), &[]);
                            image.2.push(vec![row]);
                        }
                    }
                    11..=14 if job.is_none() => job = now.map.due(),
                    11..=14 => {
                        let job: HistoryJob = job.take().expect("just seen");
                        if bits.below(8) > 0 {
                            now.map.install(job.run().unwrap()).unwrap();
                            written += 1;
                        } else {
                            now.map.give_up();
                        }
                    }
                    15 => pinned.push(now.clone()),
                    16 if !pinned.is_empty() => {
                        let at = bits.below(pinned.len() as u64) as usize;
                        pinned.swap_remove(at).check_all();
                    }
                    17 => {
                        let (alone, under, segments) = now.map.clone().for_image();
                        imaged.hold(at(&now.map), segments);
                        imaged.published(at(&now.map));
                        image = (alone, under, Vec::new());
                    }
                    18 if bits.below(4) == 0 => {
                        job = None;
                        pinned.clear();
                        let (alone, under, since) = &image;
                        let all = ScanRequest::all(u32::MAX, u32::MAX);
                        let rows = alone.scan_page(EVENTS.id(), &all).unwrap().rows;
                        let rows = rows.into_iter().map(|r| (EVENTS.id(), r.key, r.value));
                        let map = RecoveryMap::from_rows(alone.stamp(), rows).unwrap();
                        let store = open();
                        let named = &under.events.over.segments;
                        let segments = history::Segments::open(store.clone(), named).unwrap();
                        dropped += store.remove_leftovers().unwrap();
                        let map = map.over_events(segments, &under.events);
                        imaged = history::Imaged::from(at(&map), map.segments());
                        now.map = map;
                        assert!(now.map.begin_events(&now.projection).unwrap());
                        for rows in since {
                            let at = now.map.stamp();
                            let mut delta = RecoveryDelta::over(at);
                            for row in rows {
                                delta.keep(row.clone());
                            }
                            let from = now.map.events().from();
                            let delta = delta.staged(&now.map, from).unwrap();
                            now.map.publish(delta, at + 1);
                        }
                        boots += 1;
                        now.check_all();
                    }
                    _ => now.check(bits),
                }
            }
            now.check_all();
            for pinned in &pinned {
                pinned.check_all();
            }
            assert!(written > 0 && boots > 0, "seed {seed}: {written} {boots}");
            assert!(
                seed > 1 || dropped > 0,
                "a boot removes what no image names"
            );
            // No file is left of what compaction went through.
            if job.take().is_some() {
                now.map.give_up();
            }
            now.map.write_due().unwrap();
            let end = EventAt {
                revision: last + 1,
                ordinal: 0,
            };
            now.commit(&[], &[crate::compaction::events_cursor_at(end).unwrap()]);
            assert!(now.map.events().revisions().is_empty());
            pinned.clear();
            imaged.hold(at(&now.map), now.map.segments());
            imaged.published(at(&now.map));
            assert!(
                history::SegmentFiles::list(&*files).unwrap().is_empty(),
                "seed {seed}"
            );
        }
    }
}
