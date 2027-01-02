//! The key index held in memory (task-d105, design Section 17.4 as
//! amended by its design step: one version row a revision).
//!
//! A put or a delete writes one event row a mutated key, keyed by revision
//! and ordinal (`EventsV1`). Those rows sit in revision order, so a read at
//! a revision needs, for each key it reads, that key's versions in key
//! order: this index, from each (namespace, key) to its retained
//! (revision, ordinal)s, oldest first, as etcd's `treeIndex` does.
//!
//! - **Built** at open from the retained event rows ([`KvIndex::build`]),
//!   and from a local image's at install.
//! - **Kept** by the materializer: each commit's event rows go through
//!   [`KvDelta::observe`] as they are lowered, and the delta is published
//!   with the commit, before the gate moves, as the intake index's is
//!   (task-d113). So a snapshot the gate hands out is never ahead of it.
//! - **Through.** The index says up to which KV revision it holds every
//!   event row ([`KvIndex::through`]). A view can be ahead of it: a
//!   recovery cut's overlay, or an execution group's application rows laid
//!   over the projection for planning. A reader takes the index's versions
//!   up to that revision and reads the view's own event rows above it
//!   ([`versions_at`]).
//!
//! A version removed from the index (an event row compaction deleted)
//! is superseded below the floor that compaction ran under, so no read at
//! or above that floor wants it. The index keeps the highest such floor
//! whose removals it has published ([`KvIndex::collected`]), and serves a
//! read from its versions only at or above it (task-d114).

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::ops::Bound;

use coord_core::effect::StoreUpdate;
use coord_state::plan::KvEventKind;
use coord_store_api::engine::{Direction, EngineError, ErrorClass, OrderedRead, ScanRequest};
use coord_store_api::registry::{Collection, meta_fields};
use coord_types::ids::{KvRevision, NamespaceId};

use crate::codecs;
use crate::compaction::rule::superseded;

/// One retained version of a key: the event row that holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// The revision that wrote it.
    pub revision: KvRevision,
    /// The event's ordinal in its revision.
    pub ordinal: u32,
}

impl Version {
    /// The event row's key.
    pub fn event_key(&self) -> Vec<u8> {
        codecs::event_key(self.revision, self.ordinal)
    }
}

/// Bytes a key is charged on top of its own bytes: the map's node share,
/// the key's and the versions' allocations and their headers. Review
/// measured 210 bytes for a key of 24 bytes with one version (#245), so
/// 210 less the key and one [`VERSION_BYTES`].
pub const KEY_ENTRY_BYTES: usize = 210 - 24 - VERSION_BYTES;

/// Bytes a retained version is charged: its revision and ordinal, and the
/// spare capacity its vector grows by. Review measured 17 to 21 bytes a
/// further version (#245); the charge is the top of that.
pub const VERSION_BYTES: usize = 21;

/// The index by key of the retained event rows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KvIndex {
    keys: BTreeMap<(NamespaceId, Vec<u8>), Vec<Version>>,
    /// Every event row at or below this revision is in the index.
    through: Option<KvRevision>,
    /// The retention floor of the newest commit published. Compaction
    /// removes a version only once a newer one at or below the floor it
    /// ran under exists, so the index answers every read at or above this
    /// floor as any view would; below it, a view pinned before compaction
    /// may hold versions the index has dropped.
    floor: Option<KvRevision>,
    /// The effective floor of the newest compaction batch whose removals
    /// are published here (task-d114). A version the index dropped is
    /// superseded at or below it, so the index answers every read at or
    /// above it as any view would. An index built from a view's rows
    /// takes the floor the view's last batch recorded: it isn't needed
    /// there, since the index then holds what the view holds, but the
    /// index the materializer keeps is then the one a build makes.
    collected: Option<KvRevision>,
    versions: usize,
    key_bytes: usize,
}

/// `meta_v1` field a compaction batch writes its effective floor to when
/// it deletes an event row (`compaction::GC_COLLECTED_FIELD`).
pub const GC_COLLECTED_FIELD: &[u8] = b"gc_collected";

impl KvIndex {
    /// Build the index from `view`'s event rows, through its KV revision.
    ///
    /// A store of format 3 or before, whose versions are history rows this index
    /// does not see, is refused before this by the recorded format
    /// ([`crate::intake::IntakeIndex::build`]); `kv_history_v1` is not
    /// read.
    pub fn build<V: OrderedRead>(view: &V) -> Result<Self, EngineError> {
        let mut index = KvIndex::default();
        let mut delta = KvDelta::default();
        scan_events(view, Bound::Unbounded, Bound::Unbounded, |key, value| {
            delta.add_row(key, value)
        })?;
        index.publish(delta);
        index.through = through_of(view)?;
        index.floor = Some(codecs::read_retention_floor(view)?);
        index.collected = collected_of(view)?;
        Ok(index)
    }

    /// Build the index of `view`'s event rows at or below `floor` only:
    /// what [`KvIndex::keeps_below_floor`] reads, without decoding a row
    /// above the floor (an export checks those against its boundary).
    pub fn build_at_or_below<V: OrderedRead>(
        view: &V,
        floor: KvRevision,
    ) -> Result<Self, EngineError> {
        let mut index = KvIndex::default();
        let mut delta = KvDelta::default();
        scan_events(
            view,
            Bound::Unbounded,
            Bound::Included(codecs::event_key(floor, u32::MAX)),
            |key, value| delta.add_row(key, value),
        )?;
        index.publish(delta);
        index.through = through_of(view)?.map(|t| t.min(floor));
        index.floor = Some(codecs::read_retention_floor(view)?);
        index.collected = collected_of(view)?;
        Ok(index)
    }

    /// Apply a commit's changes.
    ///
    /// A key's removals are applied together, once a key: compaction
    /// removes a hot key's oldest versions, and taking them one at a time
    /// from the front of its vector moved every later version each time,
    /// quadratic in the removals (review on #245: 1,024 removals from a key
    /// of 1,000,000 versions took 519 ms under the index's write lock).
    pub fn publish(&mut self, delta: KvDelta) {
        let mut removed: BTreeMap<(NamespaceId, Vec<u8>), Vec<Version>> = BTreeMap::new();
        for (namespace, key, version) in delta.removed {
            removed.entry((namespace, key)).or_default().push(version);
        }
        for (slot, mut gone) in removed {
            let Some(versions) = self.keys.get_mut(&slot) else {
                continue;
            };
            gone.sort_unstable();
            gone.dedup();
            let before = versions.len();
            // The oldest versions are the usual case: one drain of the
            // front. Anything else is one pass over the key's versions.
            let front = versions
                .iter()
                .zip(&gone)
                .take_while(|(have, drop)| have == drop)
                .count();
            if front == gone.len() {
                versions.drain(..front);
            } else {
                versions.retain(|v| gone.binary_search(v).is_err());
            }
            self.versions -= before - versions.len();
            if versions.is_empty() {
                self.key_bytes -= slot.1.len();
                self.keys.remove(&slot);
            }
        }
        for (namespace, key, version) in delta.added {
            let len = key.len();
            let versions = self.keys.entry((namespace, key)).or_insert_with(|| {
                self.key_bytes += len;
                Vec::new()
            });
            if let Err(at) = versions.binary_search(&version) {
                versions.insert(at, version);
                self.versions += 1;
            }
        }
        if let Some(through) = delta.through {
            self.through = Some(self.through.map_or(through, |t| t.max(through)));
        }
        if let Some(floor) = delta.floor {
            self.floor = Some(self.floor.map_or(floor, |f| f.max(floor)));
        }
        if let Some(collected) = delta.collected {
            self.collected = Some(self.collected.map_or(collected, |c| c.max(collected)));
        }
    }

    /// Drop everything (a quarantined store; the next open rebuilds it).
    pub fn clear(&mut self) {
        *self = KvIndex::default();
    }

    /// The revision through which every event row is in the index.
    pub fn through(&self) -> Option<KvRevision> {
        self.through
    }

    /// The retention floor of the newest commit published.
    pub fn floor(&self) -> KvRevision {
        self.floor.unwrap_or(KvRevision::ZERO)
    }

    /// The effective floor of the newest compaction batch whose removals
    /// are published (task-d114): the index answers a read at or above
    /// it from its versions.
    pub fn collected(&self) -> KvRevision {
        self.collected.unwrap_or(KvRevision::ZERO)
    }

    /// Retained versions held.
    pub fn versions(&self) -> usize {
        self.versions
    }

    /// Distinct keys held.
    pub fn keys(&self) -> usize {
        self.keys.len()
    }

    /// The keys' bytes held.
    pub fn key_bytes(&self) -> usize {
        self.key_bytes
    }

    /// Bytes the index is charged: its keys' bytes, [`KEY_ENTRY_BYTES`] a
    /// key and [`VERSION_BYTES`] a version.
    pub fn bytes(&self) -> usize {
        self.key_bytes + self.keys.len() * KEY_ENTRY_BYTES + self.versions * VERSION_BYTES
    }

    /// Each key of `namespace` in `[lower, upper)` with its newest version
    /// at or below `at`, in key order. A key whose versions are all above
    /// `at` is left out.
    pub fn newest_at<'a>(
        &'a self,
        namespace: NamespaceId,
        lower: &[u8],
        upper: Bound<&[u8]>,
        at: KvRevision,
    ) -> impl Iterator<Item = (&'a [u8], Version)> + 'a {
        let lower = Bound::Included((namespace, lower.to_vec()));
        let upper = match upper {
            Bound::Included(k) => Bound::Included((namespace, k.to_vec())),
            Bound::Excluded(k) => Bound::Excluded((namespace, k.to_vec())),
            // The rest of the namespace.
            Bound::Unbounded => match next_namespace(namespace) {
                Some(next) => Bound::Excluded((next, Vec::new())),
                None => Bound::Unbounded,
            },
        };
        self.keys
            .range((lower, upper))
            .filter_map(move |((_, key), versions)| {
                let n = versions.partition_point(|v| v.revision <= at);
                (n > 0).then(|| (key.as_slice(), versions[n - 1]))
            })
    }

    /// [`KvIndex::newest_at`] for one take of a bounded read (task-d114):
    /// it visits at most `max` of the index's keys from `start`, whatever
    /// their versions, and returns the ones with a version at or below
    /// `at`, the last key it visited, and whether it reached `upper`. A
    /// read at a revision below most keys' first version visits as many
    /// keys a take as one that keeps them all (review on #414).
    pub fn newest_at_bounded(
        &self,
        namespace: NamespaceId,
        start: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        at: KvRevision,
        max: usize,
    ) -> Take {
        let past_upper = |key: &[u8]| match upper {
            Bound::Included(u) => key > u,
            Bound::Excluded(u) => key >= u,
            Bound::Unbounded => false,
        };
        let lower = match start {
            Bound::Included(k) if past_upper(k) => return Take::past_end(),
            Bound::Included(k) => Bound::Included((namespace, k.to_vec())),
            // Past an inclusive end, or at an exclusive one, nothing is
            // left: the range below would start past its end.
            Bound::Excluded(k)
                if past_upper(k) || matches!(upper, Bound::Included(u) if k >= u) =>
            {
                return Take::past_end();
            }
            Bound::Excluded(k) => Bound::Excluded((namespace, k.to_vec())),
            Bound::Unbounded => Bound::Included((namespace, Vec::new())),
        };
        let upper = match upper {
            Bound::Included(k) => Bound::Included((namespace, k.to_vec())),
            Bound::Excluded(k) => Bound::Excluded((namespace, k.to_vec())),
            Bound::Unbounded => match next_namespace(namespace) {
                Some(next) => Bound::Excluded((next, Vec::new())),
                None => Bound::Unbounded,
            },
        };
        let mut found = Vec::new();
        let mut last = None;
        let mut visited = 0;
        for ((_, key), versions) in self.keys.range((lower, upper)).take(max) {
            visited += 1;
            let n = versions.partition_point(|v| v.revision <= at);
            if n > 0 {
                found.push((key.clone(), versions[n - 1]));
            }
            last = Some(key);
        }
        Take {
            found,
            last: last.cloned(),
            done: visited < max,
        }
    }

    /// Whether the event row (`key`, `value`), below `floor`, stays when
    /// compaction collects below it: it is its key's newest version at or
    /// below the floor, and a put. That is the version a read at or above
    /// the floor finds; any other row below the floor answers no read.
    pub fn keeps_below_floor(
        &self,
        key: &[u8],
        value: &[u8],
        floor: KvRevision,
    ) -> Result<bool, EngineError> {
        let (revision, ordinal) = codecs::decode_event_key(key)?;
        let record = codecs::decode_event(value)?;
        if record.kind != KvEventKind::Put {
            return Ok(false);
        }
        let versions = self.versions_of(record.namespace, &record.key);
        let Ok(at) = versions.binary_search(&Version { revision, ordinal }) else {
            return Ok(false);
        };
        let next = versions.get(at + 1).map(|next| next.revision);
        Ok(revision <= floor && !superseded(next, floor))
    }

    /// The versions of one key, oldest first (tests and diagnostics).
    pub fn versions_of(&self, namespace: NamespaceId, key: &[u8]) -> &[Version] {
        self.keys
            .get(&(namespace, key.to_vec()))
            .map_or(&[], Vec::as_slice)
    }
}

/// The namespace after `namespace` in key order, if any.
fn next_namespace(namespace: NamespaceId) -> Option<NamespaceId> {
    let mut bytes = *namespace.as_bytes();
    for byte in bytes.iter_mut().rev() {
        if *byte == u8::MAX {
            *byte = 0;
        } else {
            *byte += 1;
            return Some(NamespaceId(bytes));
        }
    }
    None
}

/// A commit's changes to the index, collected as its rows are lowered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KvDelta {
    added: Vec<(NamespaceId, Vec<u8>, Version)>,
    removed: Vec<(NamespaceId, Vec<u8>, Version)>,
    through: Option<KvRevision>,
    floor: Option<KvRevision>,
    collected: Option<KvRevision>,
}

impl KvDelta {
    /// Whether the commit changed nothing the index holds.
    pub fn is_empty(&self) -> bool {
        self.added.is_empty()
            && self.removed.is_empty()
            && self.through.is_none()
            && self.floor.is_none()
            && self.collected.is_none()
    }

    /// Take `update` into the delta, before it is written. A deleted event
    /// row names its key only in its value, which `old` reads from the rows
    /// as they stand before the delete.
    pub fn observe(
        &mut self,
        update: &StoreUpdate,
        old: impl FnOnce(&[u8]) -> Result<Option<Vec<u8>>, EngineError>,
    ) -> Result<(), EngineError> {
        if update.collection == Collection::EventsV1.id() {
            match &update.value {
                Some(value) => self.add_row(&update.key, value)?,
                None => {
                    if let Some(value) = old(&update.key)? {
                        let (namespace, key, version) = decode_row(&update.key, &value)?;
                        self.added
                            .retain(|(n, k, v)| !(*n == namespace && *k == key && *v == version));
                        self.removed.push((namespace, key, version));
                    }
                }
            }
        } else if update.collection == Collection::MetaV1.id()
            && update.key == meta_fields::KV_REVISION
            && let Some(value) = &update.value
        {
            let revision = KvRevision::new(codecs::decode_counter(value)?)
                .map_err(|_| EngineError::new(ErrorClass::Corrupt, "kv revision"))?;
            self.through = Some(self.through.map_or(revision, |t| t.max(revision)));
        } else if update.collection == Collection::MetaV1.id()
            && update.key == meta_fields::RETENTION_FLOOR
            && let Some(value) = &update.value
        {
            let floor = KvRevision::new(codecs::decode_counter(value)?)
                .map_err(|_| EngineError::new(ErrorClass::Corrupt, "retention floor"))?;
            self.floor = Some(self.floor.map_or(floor, |f| f.max(floor)));
        } else if update.collection == Collection::MetaV1.id()
            && update.key == GC_COLLECTED_FIELD
            && let Some(value) = &update.value
        {
            let collected = KvRevision::new(codecs::decode_counter(value)?)
                .map_err(|_| EngineError::new(ErrorClass::Corrupt, "collected floor"))?;
            self.collected = Some(self.collected.map_or(collected, |c| c.max(collected)));
        }
        Ok(())
    }

    fn add_row(&mut self, key: &[u8], value: &[u8]) -> Result<(), EngineError> {
        let (namespace, key, version) = decode_row(key, value)?;
        self.added.push((namespace, key, version));
        Ok(())
    }

    /// Lay `later` over this delta, as the two commits apply in order.
    pub fn absorb(&mut self, later: KvDelta) {
        // One pass over what this delta added, not one a removal: a
        // compaction's commit removes many versions at once (#245 review).
        if !later.removed.is_empty() {
            let gone: std::collections::BTreeSet<&(NamespaceId, Vec<u8>, Version)> =
                later.removed.iter().collect();
            self.added.retain(|a| !gone.contains(a));
        }
        self.removed.extend(later.removed);
        self.added.extend(later.added);
        if let Some(t) = later.through {
            self.through = Some(self.through.map_or(t, |s| s.max(t)));
        }
        if let Some(f) = later.floor {
            self.floor = Some(self.floor.map_or(f, |s| s.max(f)));
        }
        if let Some(c) = later.collected {
            self.collected = Some(self.collected.map_or(c, |s| s.max(c)));
        }
    }
}

fn decode_row(key: &[u8], value: &[u8]) -> Result<(NamespaceId, Vec<u8>, Version), EngineError> {
    let (revision, ordinal) = codecs::decode_event_key(key)?;
    let record = codecs::decode_event(value)?;
    Ok((record.namespace, record.key, Version { revision, ordinal }))
}

fn collected_of<V: OrderedRead>(view: &V) -> Result<Option<KvRevision>, EngineError> {
    match view.get(Collection::MetaV1.id(), GC_COLLECTED_FIELD)? {
        Some(value) => KvRevision::new(codecs::decode_counter(&value)?)
            .map(Some)
            .map_err(|_| EngineError::new(ErrorClass::Corrupt, "collected floor")),
        None => Ok(None),
    }
}

fn through_of<V: OrderedRead>(view: &V) -> Result<Option<KvRevision>, EngineError> {
    match view.get(Collection::MetaV1.id(), meta_fields::KV_REVISION)? {
        Some(_) => Ok(Some(codecs::read_kv_revision(view)?)),
        None => Ok(None),
    }
}

/// Hand each event row of `view` from `lower` on to `each`, page by page,
/// keeping no page past it.
fn scan_events<V: OrderedRead>(
    view: &V,
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    mut each: impl FnMut(&[u8], &[u8]) -> Result<(), EngineError>,
) -> Result<(), EngineError> {
    const PAGE_BYTES: u32 = 16 * 1024 * 1024;
    let mut request = ScanRequest {
        lower,
        upper,
        direction: Direction::Forward,
        resume_after: None,
        max_rows: NonZeroU32::new(1024).expect("nonzero"),
        max_bytes: NonZeroU32::new(PAGE_BYTES).expect("nonzero"),
    };
    loop {
        let page = view.scan_page(Collection::EventsV1.id(), &request)?;
        let last = page.rows.last().map(|r| r.key.clone());
        for row in &page.rows {
            each(&row.key, &row.value)?;
        }
        if page.exhausted {
            return Ok(());
        }
        match last {
            Some(key) => request.resume_after = Some(key),
            None => {
                return Err(EngineError::new(
                    ErrorClass::Corrupt,
                    "event scan made no progress",
                ));
            }
        }
    }
}

/// One take of a bounded read ([`KvIndex::newest_at_bounded`]).
#[derive(Debug, Default)]
pub struct Take {
    /// The keys visited that have a version at or below the read's
    /// revision, with that version, in key order.
    pub found: Vec<(Vec<u8>, Version)>,
    /// The last key visited, kept or not: the next take starts after it.
    pub last: Option<Vec<u8>>,
    /// Whether the take reached the end of the range.
    pub done: bool,
}

impl Take {
    fn past_end() -> Self {
        Take {
            done: true,
            ..Take::default()
        }
    }
}

/// What a key holds at a revision: its entry, or nothing (never written,
/// or deleted).
pub type Chosen = Option<coord_state::KvEntry>;

/// Keys of the index a read visits under one hold of its lock
/// (task-d114), whether it keeps them or not: the read drops the lock
/// before it fetches their event rows, so a slow read doesn't hold off a
/// publication.
pub const TAKE_KEYS: usize = 256;

/// Hand each key of `namespace` in `[lower, upper)` with what it holds at
/// `at` to `each`, in key order, read through the index `take` lends and
/// `view`'s event rows: the index's versions up to its
/// [`KvIndex::through`], the view's own event rows above it (an overlay,
/// or commits the index has not been handed yet). Each chosen version's
/// event row is read as it is handed on, so `each` returning `false` (or
/// an error) stops the read there: a caller's budget bounds the rows read,
/// not only the rows kept.
///
/// The index is taken for [`TAKE_KEYS`] keys at a time and let go before
/// their rows are read (task-d114), so a publication can land between two
/// takes. What it changes is never a version this read chooses: what it
/// adds is above the view, so above `at`, and what it removes is
/// superseded at or below [`KvIndex::collected`].
///
/// The index serves a read at `at` only while `at` is at or above
/// [`KvIndex::collected`]: below it, compaction has removed versions that
/// `view`, pinned before, still holds. Such a read takes the view's own
/// event rows at or below `at` instead, from the start or, when a batch
/// published between two takes passed `at`, for the keys not handed on
/// yet.
///
/// A key whose newest version at or below `at` is a delete is reported
/// with `None`; the caller decides whether to keep it.
pub fn versions_at<I, V, E>(
    mut take: impl FnMut() -> I,
    view: &V,
    namespace: NamespaceId,
    lower: &[u8],
    upper: Bound<&[u8]>,
    at: KvRevision,
    mut each: impl FnMut(Vec<u8>, Chosen) -> Result<bool, E>,
) -> Result<(), E>
where
    I: std::ops::Deref<Target = KvIndex>,
    V: OrderedRead,
    E: From<EngineError>,
{
    let mut taken: std::collections::VecDeque<(Vec<u8>, Version)> =
        std::collections::VecDeque::new();
    let mut index_done = false;
    // The last key a take visited, kept or not: the next take starts
    // after it. `handed` is the last key handed on, for the overlay's
    // order and the fallback to the view.
    let mut visited: Option<Vec<u8>> = None;
    let mut handed: Option<Vec<u8>> = None;
    // The view's event rows the index didn't cover at the first take, up
    // to `at`: each key's newest version among them. A later take may
    // cover some of them too, and the newer of the two is the key's.
    let mut overlay: Option<
        std::iter::Peekable<std::collections::btree_map::IntoIter<Vec<u8>, Version>>,
    > = None;
    loop {
        if taken.is_empty() && !index_done {
            let index = take();
            let through = match index.through() {
                Some(t) if at >= index.collected() => t,
                _ => {
                    drop(index);
                    return from_view(view, namespace, lower, upper, at, handed.as_deref(), each);
                }
            };
            let start = match &visited {
                Some(key) => Bound::Excluded(key.as_slice()),
                None => Bound::Included(lower),
            };
            let take = index.newest_at_bounded(namespace, start, upper, through.min(at), TAKE_KEYS);
            drop(index);
            taken.extend(take.found);
            index_done = take.done;
            if take.last.is_some() {
                visited = take.last;
            }
            if overlay.is_none() {
                let laid = if through >= at {
                    BTreeMap::new()
                } else {
                    newest_in_view(
                        view,
                        namespace,
                        lower,
                        upper,
                        Bound::Excluded(codecs::event_key(through, u32::MAX)),
                        at,
                        None,
                    )?
                };
                overlay = Some(laid.into_iter().peekable());
            }
        }
        // A take that visited keys and kept none: the next one comes
        // before any key of the overlay is handed on, since its keys may
        // come first.
        if taken.is_empty() && !index_done {
            continue;
        }
        let overlay = overlay.as_mut().expect("the first take lays it");
        let (key, version) = match (taken.front(), overlay.peek()) {
            (None, None) => return Ok(()),
            (Some((k, _)), Some((o, _))) if k == o => {
                let (key, indexed) = taken.pop_front().expect("peeked");
                let (_, laid) = overlay.next().expect("peeked");
                (key, indexed.max(laid))
            }
            (Some((k, _)), Some((o, _))) if k > o => overlay.next().expect("peeked"),
            (Some(_), _) => taken.pop_front().expect("peeked"),
            (None, Some(_)) => overlay.next().expect("peeked"),
        };
        handed = Some(key.clone());
        let chosen = read_version(view, namespace, &key, version)?;
        if !each(key, chosen)? {
            return Ok(());
        }
    }
}

/// Each key of `namespace` in `[lower, upper)` and after `after`, with its
/// newest version among `view`'s event rows from `from` through `at`.
fn newest_in_view<V: OrderedRead>(
    view: &V,
    namespace: NamespaceId,
    lower: &[u8],
    upper: Bound<&[u8]>,
    from: Bound<Vec<u8>>,
    at: KvRevision,
    after: Option<&[u8]>,
) -> Result<BTreeMap<Vec<u8>, Version>, EngineError> {
    let in_range = |key: &[u8]| {
        key >= lower
            && after.is_none_or(|a| key > a)
            && match upper {
                Bound::Included(u) => key <= u,
                Bound::Excluded(u) => key < u,
                Bound::Unbounded => true,
            }
    };
    let mut newest: BTreeMap<Vec<u8>, Version> = BTreeMap::new();
    let to = Bound::Included(codecs::event_key(at, u32::MAX));
    scan_events(view, from, to, |row_key, value| {
        let (revision, ordinal) = codecs::decode_event_key(row_key)?;
        let record = codecs::decode_event(value)?;
        if record.namespace == namespace && in_range(&record.key) {
            let version = Version { revision, ordinal };
            let slot = newest.entry(record.key).or_insert(version);
            *slot = (*slot).max(version);
        }
        Ok(())
    })?;
    Ok(newest)
}

/// [`versions_at`] from `view`'s event rows alone, for the keys after
/// `after`: a read the index can't serve.
fn from_view<V: OrderedRead, E: From<EngineError>>(
    view: &V,
    namespace: NamespaceId,
    lower: &[u8],
    upper: Bound<&[u8]>,
    at: KvRevision,
    after: Option<&[u8]>,
    mut each: impl FnMut(Vec<u8>, Chosen) -> Result<bool, E>,
) -> Result<(), E> {
    let newest = newest_in_view(view, namespace, lower, upper, Bound::Unbounded, at, after)?;
    for (key, version) in newest {
        let chosen = read_version(view, namespace, &key, version)?;
        if !each(key, chosen)? {
            break;
        }
    }
    Ok(())
}

/// What `key` holds at `version`: its current row, if nothing has written the
/// key since, or what the version's event row says. Most keys of a range
/// read a while back are the first kind, and their current rows are next to
/// each other, where event rows are spread over the event log's segments.
fn read_version<V: OrderedRead>(
    view: &V,
    namespace: NamespaceId,
    key: &[u8],
    version: Version,
) -> Result<Chosen, EngineError> {
    let current = codecs::current_key(&namespace, key);
    if let Some(row) = view.get(Collection::KvCurrentV1.id(), &current)? {
        let entry = codecs::decode_current(&row)?;
        if entry.mod_revision == version.revision {
            return Ok(Some(entry));
        }
    }
    let row = view
        .get(Collection::EventsV1.id(), &version.event_key())?
        .ok_or_else(|| {
            EngineError::new(ErrorClass::Corrupt, "an indexed version has no event row")
        })?;
    let record = codecs::decode_event(&row)?;
    if record.namespace != namespace || record.key != key {
        return Err(EngineError::new(
            ErrorClass::Corrupt,
            "an indexed version's event row names another key",
        ));
    }
    Ok(entry_of(record.kind, record.entry))
}

fn entry_of(kind: KvEventKind, entry: Option<coord_state::KvEntry>) -> Chosen {
    match kind {
        KvEventKind::Put => entry,
        KvEventKind::Delete => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(n: u64) -> Version {
        Version {
            revision: KvRevision::new(n).expect("positive"),
            ordinal: 0,
        }
    }

    fn one_key(namespace: NamespaceId, key: &[u8], versions: impl Iterator<Item = u64>) -> KvDelta {
        KvDelta {
            added: versions
                .map(|n| (namespace, key.to_vec(), version(n)))
                .collect(),
            ..KvDelta::default()
        }
    }

    /// Compaction removes a hot key's oldest versions in one commit. They
    /// are taken from the front once, not one at a time: one at a time
    /// moved every later version for each removal (review on #245: 1,024
    /// removals from a key of 1,000,000 versions, 519 ms).
    #[test]
    fn a_hot_keys_oldest_versions_are_removed_in_one_pass() {
        let namespace = NamespaceId([7; 16]);
        let key = b"hot".as_slice();
        let held = 400_000u64;
        let mut index = KvIndex::default();
        index.publish(one_key(namespace, key, 1..=held));
        assert_eq!(index.versions(), held as usize);

        let removed = KvDelta {
            removed: (1..=1_024)
                .map(|n| (namespace, key.to_vec(), version(n)))
                .collect(),
            ..KvDelta::default()
        };
        let started = std::time::Instant::now();
        index.publish(removed);
        let took = started.elapsed();
        assert_eq!(index.versions(), held as usize - 1_024);
        let versions = index.versions_of(namespace, key);
        assert_eq!(versions.first(), Some(&version(1_025)));
        assert_eq!(versions.last(), Some(&version(held)));
        // One drain of 400,000 versions is well under a millisecond; one
        // removal at a time moved about 400 million, seconds unoptimized.
        assert!(took < std::time::Duration::from_millis(200), "{took:?}");
    }

    /// Removals that are not the oldest, and one the index never held,
    /// leave exactly the rest; a key with none left is gone with its bytes.
    #[test]
    fn removals_anywhere_in_a_key_leave_exactly_the_rest() {
        let namespace = NamespaceId([1; 16]);
        let mut index = KvIndex::default();
        index.publish(one_key(namespace, b"a", 1..=10));
        index.publish(one_key(namespace, b"b", 1..=2));
        index.publish(KvDelta {
            removed: [3, 5, 5, 9, 42]
                .into_iter()
                .map(|n| (namespace, b"a".to_vec(), version(n)))
                .chain([1, 2].map(|n| (namespace, b"b".to_vec(), version(n))))
                .collect(),
            ..KvDelta::default()
        });
        let left: Vec<u64> = index
            .versions_of(namespace, b"a")
            .iter()
            .map(|v| v.revision.get())
            .collect();
        assert_eq!(left, vec![1, 2, 4, 6, 7, 8, 10]);
        assert_eq!(index.versions(), 7);
        assert_eq!(index.keys(), 1);
        assert_eq!(index.key_bytes(), 1);
    }

    /// The charge is what review measured (#245): 210 bytes for a key of
    /// 24 bytes with one version, and the top of 17 to 21 a further one.
    #[test]
    fn the_charge_is_what_review_measured() {
        let namespace = NamespaceId([2; 16]);
        let key = [b'k'; 24];
        let mut index = KvIndex::default();
        index.publish(one_key(namespace, &key, 1..=1));
        assert_eq!(index.bytes(), 210);
        index.publish(one_key(namespace, &key, 2..=11));
        assert_eq!(index.bytes(), 210 + 10 * 21);
    }

    /// A later commit's removals take back what an earlier one in the
    /// same delta added, in one pass.
    #[test]
    fn absorbing_removals_takes_back_the_versions_added_before() {
        let namespace = NamespaceId([3; 16]);
        let mut delta = one_key(namespace, b"k", 1..=5);
        delta.absorb(KvDelta {
            removed: [2, 4]
                .map(|n| (namespace, b"k".to_vec(), version(n)))
                .to_vec(),
            ..KvDelta::default()
        });
        let mut index = KvIndex::default();
        index.publish(delta);
        let left: Vec<u64> = index
            .versions_of(namespace, b"k")
            .iter()
            .map(|v| v.revision.get())
            .collect();
        assert_eq!(left, vec![1, 3, 5]);
    }
}
