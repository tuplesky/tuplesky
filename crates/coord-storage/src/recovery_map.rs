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
//! The reference store ([`crate::worker::StoreWorker`]) has no journal to
//! recover from, so it keeps its rows, and its views read them there.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use coord_core::effect::{CollectionId, StoreUpdate};
use coord_store_api::engine::{
    Direction, EngineError, ErrorClass, OrderedRead, Row, RowPage, ScanRequest,
};
use coord_store_api::registry::Collection;
use imbl::OrdMap;

/// The collections the journaled store keeps in the recovery map rather
/// than in the projection, in the order of their ids: the live protocol
/// state (step 2) and the retry window (step 3).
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

/// Whether the journaled store keeps `collection` in the recovery map
/// rather than in the projection.
pub fn diverted(collection: CollectionId) -> bool {
    slot(collection).is_some()
}

/// The collections the map keeps, in the order of their ids.
pub fn diverted_collections() -> impl Iterator<Item = Collection> {
    DIVERTED.into_iter()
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
    /// Key and value bytes held (diagnostic).
    bytes: usize,
    /// The journal sequence of the last commit published into it.
    stamp: u64,
}

impl PartialEq for RecoveryMap {
    fn eq(&self, other: &Self) -> bool {
        self.stamp == other.stamp && self.tables == other.tables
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
        for (collection, key, value) in rows {
            if !diverted(collection) {
                return Err(EngineError::new(
                    ErrorClass::Corrupt,
                    "a recovery map row of a collection the projection keeps",
                ));
            }
            map.put(collection, key.as_ref(), Some(value.as_ref()));
        }
        Ok(map)
    }

    /// The journal sequence of the last commit published into it.
    pub const fn stamp(&self) -> u64 {
        self.stamp
    }

    /// Rows held, over every collection.
    pub fn len(&self) -> usize {
        self.tables.iter().map(OrdMap::len).sum()
    }

    /// Rows held of `collection` (diagnostic).
    pub fn len_of(&self, collection: Collection) -> usize {
        self.table(collection.id()).map_or(0, OrdMap::len)
    }

    /// Whether it holds no row.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Key and value bytes held (diagnostic).
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    fn table(&self, collection: CollectionId) -> Option<&Table> {
        slot(collection).map(|i| &self.tables[i])
    }

    fn table_mut(&mut self, collection: CollectionId) -> Option<&mut Table> {
        slot(collection).map(|i| &mut self.tables[i])
    }

    /// The row under `key`, if it holds one.
    pub fn row(&self, collection: CollectionId, key: &[u8]) -> Option<&[u8]> {
        self.table(collection)?.get(key).map(|v| &**v)
    }

    /// Put `value` under `key`, or delete the row under it.
    fn put(&mut self, collection: CollectionId, key: &[u8], value: Option<&[u8]>) {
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

    /// Every row, by collection then key: what the local image carries.
    pub fn rows(&self) -> impl Iterator<Item = (CollectionId, &[u8], &[u8])> + '_ {
        DIVERTED
            .iter()
            .zip(&self.tables)
            .flat_map(|(collection, table)| {
                let id = collection.id();
                table.iter().map(move |(k, v)| (id, &**k, &**v))
            })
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
        let Some(table) = self.table(collection) else {
            return Ok(RowPage {
                rows: Vec::new(),
                exhausted: true,
            });
        };
        // The cursor narrows the interval on the side the scan moves away
        // from, so the page starts past it.
        let (mut lower, mut upper) = (bound(&request.lower), bound(&request.upper));
        if let Some(cursor) = request.resume_after.as_deref() {
            match request.direction {
                Direction::Forward => lower = tighter_lower(lower, cursor),
                Direction::Reverse => upper = tighter_upper(upper, cursor),
            }
        }
        if empty_interval(lower, upper) {
            return Ok(RowPage {
                rows: Vec::new(),
                exhausted: true,
            });
        }
        let range = table.range::<_, [u8]>((lower, upper));
        let rows: Box<dyn Iterator<Item = (&Bytes, &Bytes)>> = match request.direction {
            Direction::Forward => Box::new(range),
            Direction::Reverse => Box::new(range.rev()),
        };
        let mut out = Vec::new();
        let mut bytes = 0usize;
        for (key, value) in rows {
            if out.len() >= request.max_rows.get() as usize {
                return Ok(RowPage {
                    rows: out,
                    exhausted: false,
                });
            }
            let cost = key.len() + value.len();
            if bytes + cost > request.max_bytes.get() as usize {
                if out.is_empty() {
                    return Err(EngineError::new(
                        ErrorClass::Limit,
                        "next row exceeds page byte budget",
                    ));
                }
                return Ok(RowPage {
                    rows: out,
                    exhausted: false,
                });
            }
            bytes += cost;
            out.push(Row {
                key: key.to_vec(),
                value: value.to_vec(),
            });
        }
        Ok(RowPage {
            rows: out,
            exhausted: true,
        })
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
        Ok(self.row(collection, key).map(<[u8]>::to_vec))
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
    /// The stamp of the map it was made over.
    base: u64,
}

impl RecoveryDelta {
    /// No changes, over the map at `base`.
    pub fn over(base: u64) -> Self {
        RecoveryDelta {
            rows: BTreeMap::new(),
            base,
        }
    }

    /// Whether it changes nothing.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Rows it changes.
    pub fn len(&self) -> usize {
        self.rows.len()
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
        if self.diverting && diverted(collection) {
            self.map.borrow().get(collection, key)
        } else {
            self.view.get(collection, key)
        }
    }

    fn scan_page(
        &self,
        collection: CollectionId,
        request: &ScanRequest,
    ) -> Result<RowPage, EngineError> {
        if self.diverting && diverted(collection) {
            self.map.borrow().scan_page(collection, request)
        } else {
            self.view.scan_page(collection, request)
        }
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
}
