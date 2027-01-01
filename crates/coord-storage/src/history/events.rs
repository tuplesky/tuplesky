//! Event rows in immutable segments (task-d117, step 4; design Section
//! 17.17, point 3).
//!
//! An event row (`events_v1`) is one version of one key: what a read at an
//! older revision, a watch that catches up and compaction read, and a
//! current read never does. The journaled store keeps the rows of the
//! revisions nothing has compacted in an [`EventLog`], a [`History`] of its
//! own beside executed history's: every row of a revision as one, at the
//! revision for its position. So an event row is written once more after
//! the journal, in a segment, and never in the projection's tree.
//!
//! **The rows compaction kept are the projection's.** Compaction deletes
//! versions that a later one supersedes, all over the log's oldest part, and
//! keeps the rest: a segment would have to be written again without them.
//! Instead the log begins somewhere ([`EventLog::from`]). Every row before
//! that is in the projection and every row from it on is in the log. The
//! commit that a compaction's step rides with moves the beginning past the
//! rows the step went through: those it keeps go to the projection in that
//! transaction, and the log lets go of its own, whole segments at a time
//! ([`EventLog::begin_at`], which `layer` proves shows a reader from there on
//! what it did before).
//!
//! **Where the log begins is the projection's to say** ([`EventAt::first`]):
//! past what compaction's cursor went through, and past the last row the
//! projection has. The cursor is in the same transaction as the rows the
//! step kept, so whatever of it a crash leaves, the two agree. The other
//! writers of event rows to a projection are a restore and an installed
//! baseline: they write all there is, and the log begins after it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coord_core::effect::StoreUpdate;
use coord_store_api::engine::{Direction, EngineError, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use serde::{Deserialize, Serialize};

use super::{EXECUTION, History, HistoryImageV1, Segments, corrupt};

/// A place among the event rows, in the order of their keys: a revision and
/// an ordinal in it.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct EventAt {
    /// The revision.
    pub revision: u64,
    /// The row's ordinal among the revision's.
    pub ordinal: u32,
}

impl EventAt {
    /// The place of the row under `key`.
    pub fn of_key(key: &[u8]) -> Result<Self, EngineError> {
        let (revision, ordinal) = crate::codecs::decode_event_key(key)?;
        Ok(EventAt {
            revision: revision.get(),
            ordinal,
        })
    }

    /// The key of the row there.
    pub fn key(self) -> [u8; 12] {
        let mut key = [0; 12];
        key[..8].copy_from_slice(&self.revision.to_be_bytes());
        key[8..].copy_from_slice(&self.ordinal.to_be_bytes());
        key
    }

    /// The place right after it.
    pub const fn next(self) -> Self {
        match self.ordinal.checked_add(1) {
            Some(ordinal) => EventAt { ordinal, ..self },
            None => EventAt {
                revision: self.revision.saturating_add(1),
                ordinal: 0,
            },
        }
    }

    /// Where the log over `projection` begins.
    pub(crate) fn first<V: OrderedRead>(projection: &V) -> Result<Self, EngineError> {
        let last = ScanRequest {
            direction: Direction::Reverse,
            ..ScanRequest::all(1, u32::MAX)
        };
        let last = projection.scan_page(Collection::EventsV1.id(), &last)?;
        let past = match last.rows.first() {
            Some(row) => EventAt::of_key(&row.key)?.next(),
            None => EventAt::default(),
        };
        let (_, cursor) = crate::compaction::cursors(projection)?;
        Ok(cursor.next().max(past))
    }
}

/// What of an event log a local image carries beside its rows in memory.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventsImageV1 {
    /// Where the log begins: the image's rows before it are the
    /// projection's.
    pub from: EventAt,
    /// The log's rows in memory lie over these.
    pub over: LogImageV1,
}

/// The segments a log's rows in memory lie over, and the revisions in memory
/// with no row left.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogImageV1 {
    /// Each segment, durable already.
    pub segments: Vec<super::SegmentName>,
    /// The revisions whose rows a segment holds and that have none.
    pub deleted: Vec<u64>,
}

/// One revision's rows, by ordinal, as they are kept: each its ordinal, its
/// length and its bytes.
fn unpack(mut packed: &[u8]) -> Result<Vec<(u32, &[u8])>, EngineError> {
    let mut rows = Vec::with_capacity(1);
    while let Some((head, rest)) = packed.split_first_chunk::<8>() {
        let ordinal = u32::from_be_bytes(head[..4].try_into().expect("four bytes"));
        let len = u32::from_be_bytes(head[4..].try_into().expect("four bytes")) as usize;
        let (row, rest) = rest
            .split_at_checked(len)
            .ok_or_else(|| corrupt("a revision's event rows end inside one"))?;
        rows.push((ordinal, row));
        packed = rest;
    }
    if packed.is_empty() {
        Ok(rows)
    } else {
        Err(corrupt("a revision's event rows end inside a length"))
    }
}

fn pack(packed: &mut Vec<u8>, ordinal: u32, row: &[u8]) -> Result<(), EngineError> {
    let len = u32::try_from(row.len()).map_err(|_| corrupt("an event row past 4 GiB"))?;
    packed.reserve(8 + row.len());
    packed.extend_from_slice(&ordinal.to_be_bytes());
    packed.extend_from_slice(&len.to_be_bytes());
    packed.extend_from_slice(row);
    Ok(())
}

/// Revisions as a commit leaves them: every row of each, packed, or none.
pub(crate) type Revisions = Vec<(u64, Option<Vec<u8>>)>;

/// A compaction's batch as the projection and an event log take it
/// ([`EventLog::collect`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Collected {
    /// The projection's part, and the rows the log hands it.
    pub(crate) projection: Vec<StoreUpdate>,
    /// Rows deleted from where the log begins after it on.
    pub(crate) log: Vec<StoreUpdate>,
    /// Where the log begins after it.
    pub(crate) from: EventAt,
}

/// The rows of the revision that one was last asked of: a compaction and a
/// read at an older revision ask for a wide one's rows each by its key.
#[derive(Debug, Default)]
struct Unpacked(Mutex<Option<Revision>>);

/// A revision, and its rows by ordinal.
type Revision = (u64, BTreeMap<u32, Vec<u8>>);

impl Unpacked {
    /// Nobody reads a file while holding it.
    fn lock(&self) -> MutexGuard<'_, Option<Revision>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A copy finds its own.
impl Clone for Unpacked {
    fn clone(&self) -> Self {
        Self::default()
    }
}

/// It says nothing the log doesn't.
impl PartialEq for Unpacked {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

/// The event rows from where it begins on.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EventLog {
    from: EventAt,
    revisions: History,
    unpacked: Unpacked,
}

/// Revisions let go of for each that comes, once a segment holds them.
const SETTLED_A_REVISION: usize = 4;

impl EventLog {
    /// Its rows in memory over the segments a local image names: `rows` of
    /// the image are those of the memory alone.
    pub(crate) fn over(self, segments: Segments, image: &EventsImageV1) -> Self {
        let mut revisions = History::over(segments);
        for (revision, packed) in self.revisions.rows(EXECUTION) {
            revisions.put(EXECUTION, revision, Some(packed));
        }
        for revision in &image.over.deleted {
            revisions.put(EXECUTION, *revision, None);
        }
        EventLog {
            from: image.from.max(self.from),
            revisions,
            unpacked: Unpacked::default(),
        }
    }

    /// Where it begins: every row before is the projection's.
    pub const fn from(&self) -> EventAt {
        self.from
    }

    /// The revisions, each a position.
    pub const fn revisions(&self) -> &History {
        &self.revisions
    }

    /// The revisions, to write their segments and take them.
    pub(crate) const fn revisions_mut(&mut self) -> &mut History {
        &mut self.revisions
    }

    /// What a local image carries beside the rows in memory.
    pub(crate) fn image(&self) -> EventsImageV1 {
        let HistoryImageV1 {
            segments, deleted, ..
        } = self.revisions.image();
        EventsImageV1 {
            from: self.from,
            over: LogImageV1 {
                segments,
                deleted: deleted.into_iter().map(|(_, revision)| revision).collect(),
            },
        }
    }

    /// The same rows, with none in memory that a segment holds as it does,
    /// and those left in memory alone.
    pub(crate) fn settled(&self) -> (Self, Self) {
        let with = |revisions| EventLog {
            from: self.from,
            revisions,
            unpacked: Unpacked::default(),
        };
        let settled = self.revisions.settled();
        let alone = settled.tail_alone();
        (with(settled), with(alone))
    }

    /// The row under `key`, if it is one from where the log begins on.
    pub(crate) fn row(&self, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        let Some(at) = EventAt::of_key(key).ok().filter(|at| *at >= self.from) else {
            return Ok(None);
        };
        if let Some((revision, rows)) = &*self.unpacked.lock()
            && *revision == at.revision
        {
            return Ok(rows.get(&at.ordinal).cloned());
        }
        let Some(packed) = self.revisions.row(EXECUTION, at.revision)? else {
            return Ok(None);
        };
        let rows = unpack(&packed)?;
        let row = rows.iter().find(|(ordinal, _)| *ordinal == at.ordinal);
        let row = row.map(|(_, row)| row.to_vec());
        if rows.len() > 1 {
            let rows = rows.into_iter().map(|(at, row)| (at, row.to_vec()));
            *self.unpacked.lock() = Some((at.revision, rows.collect()));
        }
        Ok(row)
    }

    /// Hand `each` the rows between `lower` and `upper` in the order of
    /// their keys, or going `back` against it, until it says no more. Returns
    /// whether it took them all.
    pub(crate) fn walk(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        back: bool,
        mut each: impl FnMut(&[u8], &[u8]) -> Result<bool, EngineError>,
    ) -> Result<bool, EngineError> {
        let begins = self.from.key();
        let lower = match lower {
            Bound::Included(key) | Bound::Excluded(key) if key >= begins.as_slice() => lower,
            _ => Bound::Included(begins.as_slice()),
        };
        let below = |key: &[u8]| match lower {
            Bound::Included(first) => key < first,
            Bound::Excluded(before) => key <= before,
            Bound::Unbounded => false,
        };
        let above = |key: &[u8]| match upper {
            Bound::Included(last) => key > last,
            Bound::Excluded(after) => key >= after,
            Bound::Unbounded => false,
        };
        // The revisions the bounds let in, one more than they do at most.
        let (first, last) = (revision_near(lower, 0), revision_near(upper, u8::MAX));
        let mut at = if back { last } else { first };
        while let Some(revision) = self.revisions.next_held(EXECUTION, at, back)
            && (first..=last).contains(&revision)
        {
            let packed = self.revisions.row(EXECUTION, revision)?;
            let mut rows = unpack(packed.as_deref().unwrap_or_default())?;
            if back {
                rows.reverse();
            }
            for (ordinal, row) in rows {
                let key = EventAt { revision, ordinal }.key();
                if !below(&key) && !above(&key) && !each(&key, row)? {
                    return Ok(false);
                }
            }
            let next = if back {
                revision.checked_sub(1)
            } else {
                revision.checked_add(1)
            };
            let Some(next) = next else { break };
            at = next;
        }
        Ok(true)
    }

    /// The revisions `rows` change, a commit's puts and deletes in the order
    /// of their keys, as it leaves them. Only a change to a revision the log
    /// already has reads it.
    pub(crate) fn stage(
        &self,
        rows: impl IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<Revisions, EngineError> {
        let held = self.revisions.next_held(EXECUTION, u64::MAX, true);
        let mut staged = Revisions::new();
        let mut rows = rows.into_iter().peekable();
        while let Some((key, _)) = rows.peek() {
            let revision = EventAt::of_key(key)?.revision;
            let mut of_it = Vec::with_capacity(1);
            while let Some((key, row)) =
                rows.next_if(|(key, _)| key.starts_with(&revision.to_be_bytes()))
            {
                of_it.push((EventAt::of_key(&key)?.ordinal, row));
            }
            let before = if held.is_some_and(|held| revision <= held) {
                self.revisions.row(EXECUTION, revision)?
            } else {
                None
            };
            let mut packed = Vec::new();
            if let Some(before) = &before {
                let mut merged: BTreeMap<u32, &[u8]> = unpack(before)?.into_iter().collect();
                for (ordinal, row) in &of_it {
                    match row {
                        Some(row) => merged.insert(*ordinal, row),
                        None => merged.remove(ordinal),
                    };
                }
                for (ordinal, row) in merged {
                    pack(&mut packed, ordinal, row)?;
                }
            } else {
                for (ordinal, row) in of_it {
                    if let Some(row) = row {
                        pack(&mut packed, ordinal, &row)?;
                    }
                }
            }
            if before.is_some() || !packed.is_empty() {
                staged.push((revision, (!packed.is_empty()).then_some(packed)));
            }
        }
        Ok(staged)
    }

    /// Take the revisions a commit changed, as [`Self::stage`] left them.
    pub(crate) fn publish(&mut self, revisions: Revisions) {
        self.unpacked = Unpacked::default();
        // Several times what comes, as executed history has several rows a
        // command: the next segment isn't written until the last one's rows
        // are gone, so at the rate they come the log would only grow.
        self.revisions
            .settle_a_commit(SETTLED_A_REVISION * revisions.len());
        for (revision, packed) in revisions {
            self.revisions
                .put_row(EXECUTION, revision, packed.map(Arc::from));
        }
    }

    /// Lay a compaction's `updates` over the projection and the log. Its
    /// cursor is where the log begins after them. The rows of the log before
    /// that which they do not delete are the projection's from here on, in the
    /// same transaction as the cursor, so there is no moment at which a crash
    /// leaves one in neither. The rest go as the log begins later.
    pub(crate) fn collect(&self, updates: &[StoreUpdate]) -> Result<Collected, EngineError> {
        let events = Collection::EventsV1.id();
        let cursor = crate::compaction::events_cursor_in(updates)?;
        let from = cursor.map_or(self.from, |cursor| cursor.next().max(self.from));
        let (was, is) = (self.from.key(), from.key());
        let mut gone = BTreeSet::new();
        let mut collected = Collected {
            projection: Vec::with_capacity(updates.len()),
            log: Vec::new(),
            from,
        };
        for update in updates {
            let key = update.key.as_slice();
            if update.collection != events || key < was.as_slice() {
                collected.projection.push(update.clone());
            } else if key < is.as_slice() {
                gone.insert(key);
            } else {
                collected.log.push(update.clone());
            }
        }
        let before = Bound::Excluded(is.as_slice());
        self.walk(Bound::Unbounded, before, false, |key, value| {
            if !gone.contains(key) {
                collected.projection.push(StoreUpdate {
                    collection: events,
                    key: key.to_vec(),
                    value: Some(value.to_vec()),
                });
            }
            Ok(true)
        })?;
        Ok(collected)
    }

    /// Begin at `from`, if it began before that: the rows it lets go of are
    /// the projection's, or nobody's.
    pub(crate) fn begin_at(&mut self, from: EventAt) {
        self.from = self.from.max(from);
        // The revision it begins in may have rows from there on. What a
        // write of segments still needs goes with a later commit.
        self.revisions.forget(self.from.revision);
    }
}

/// The revision `bound` is in, or next to: a key shorter than a revision
/// filled up with `fill`.
fn revision_near(bound: Bound<&[u8]>, fill: u8) -> u64 {
    let (Bound::Included(key) | Bound::Excluded(key)) = bound else {
        return u64::from_be_bytes([fill; 8]);
    };
    let mut at = [fill; 8];
    let len = key.len().min(at.len());
    at[..len].copy_from_slice(&key[..len]);
    u64::from_be_bytes(at)
}
