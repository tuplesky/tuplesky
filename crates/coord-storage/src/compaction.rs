//! Bounded MVCC compaction (task-14; design Sections 6.4, 17.5).
//!
//! The replicated retention floor (`Compact` commands, `RETENTION_FLOOR`)
//! says what history the domain no longer promises. Local garbage
//! collection is separate, incremental and bounded:
//!
//! * The **effective floor** is the replicated floor lowered to the oldest
//!   revision any active hold still needs: pinned pagination views and
//!   watches register [`RetentionHolds`] explicitly, so history they rely
//!   on is never removed under them.
//! * History GC keeps, for every key, the newest version or tombstone at or
//!   below the effective floor plus every newer version, and deletes the
//!   rest. Event GC deletes complete revisions below the effective floor.
//! * Each [`plan_gc`] call examines and deletes at most a budgeted number of
//!   rows and returns one batch of deletions plus persisted cursors, so the
//!   common layer chooses deletion in bounded steps and the engine reclaims
//!   space afterward. The cursor records the floor it was computed under; a
//!   higher floor restarts the pass.
//!
//! Protocol state is untouched: semantic forgetting is a different floor
//! with different rules (`coord_checkpoint::trim`, task-51). Engines own no
//! TTL or filter logic, and no exclusive live-file rewrite happens.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::ops::Bound;

use coord_core::effect::StoreUpdate;
use coord_store_api::engine::{Direction, EngineError, ErrorClass, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_types::ids::{KvRevision, NamespaceId};
use coord_types::ordered_key;
use serde::{Deserialize, Serialize};

use crate::codecs;
use crate::history::events::EventAt;
use crate::kv_index::{KvIndex, Version};
use crate::sync::{Arc, Mutex, lock};

pub(crate) mod rule;

/// Logical identity of a history row: `(namespace, key)`.
type HistoryKey = (NamespaceId, Vec<u8>);

/// `meta_v1` field holding the history GC cursor.
pub const HISTORY_GC_FIELD: &[u8] = b"history_gc_cursor";
/// `meta_v1` field holding the event GC frontier.
pub const EVENTS_GC_FIELD: &[u8] = b"events_gc_through";
/// `meta_v1` field holding the effective floor of the newest batch that
/// deleted an event row (task-d114): the key index answers a read from
/// its versions only at or above it ([`KvIndex::collected`]). It is
/// written in the batch's own commit, so the index learns it with the
/// removals it covers.
pub const GC_COLLECTED_FIELD: &[u8] = crate::kv_index::GC_COLLECTED_FIELD;
/// Record kind of the GC cursor rows.
pub const GC_RECORD_KIND: u16 = 0x0004;

/// Byte limit of one history scan page: the largest schema-valid history row
/// (an envelope payload plus its ordered key) always fits, so a
/// maximum-size value cannot stall collection with a `Limit` error.
const HISTORY_PAGE_BYTES: u32 = coord_store_api::envelope::MAX_ENVELOPE_PAYLOAD as u32 + 64 * 1024;

/// Persisted history GC cursor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryCursor {
    /// Effective floor the pass was computed under.
    pub floor: KvRevision,
    /// Last fully processed history row key; `None` before the first row.
    pub after: Option<Vec<u8>>,
    /// Whether the pass under `floor` completed.
    pub done: bool,
}

/// Persisted event GC frontier: every row before it has been through a pass,
/// and is kept or gone. A journaled store keeps the rows from it on in its
/// event log ([`crate::history::events`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventsCursor {
    /// Revisions at or below this are behind it.
    pub through: KvRevision,
    /// So are the rows of the revision after it with an ordinal below this.
    pub within: u32,
}

impl EventsCursor {
    /// The cursor whose first row not yet looked at is at `next`.
    fn before(next: EventAt) -> Result<Self, EngineError> {
        Ok(EventsCursor {
            through: KvRevision::new(next.revision.saturating_sub(1))
                .map_err(|_| EngineError::new(ErrorClass::Limit, "revision overflow"))?,
            within: next.ordinal,
        })
    }

    /// The place of the first row it has not been past.
    pub const fn next(&self) -> EventAt {
        EventAt {
            revision: self.through.get() + 1,
            ordinal: self.within,
        }
    }
}

/// Put the events cursor before the row at `next`, as a batch does whose
/// pass went that far.
pub fn events_cursor_at(next: EventAt) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::MetaV1.id(),
        key: EVENTS_GC_FIELD.to_vec(),
        value: Some(encode(&EventsCursor::before(next)?)?),
    })
}

/// Where the events cursor stands after a batch of `updates`, if they move
/// it.
pub(crate) fn events_cursor_in(
    updates: &[StoreUpdate],
) -> Result<Option<EventsCursor>, EngineError> {
    updates
        .iter()
        .filter(|u| u.collection == Collection::MetaV1.id() && u.key == EVENTS_GC_FIELD)
        .filter_map(|u| u.value.as_deref())
        .next_back()
        .map(decode)
        .transpose()
}

/// Explicit retention holds from active views and watches.
#[derive(Clone, Default)]
pub struct RetentionHolds {
    inner: Arc<Mutex<Holds>>,
}

#[derive(Default)]
struct Holds {
    next: u64,
    active: BTreeMap<u64, KvRevision>,
}

/// A held revision; dropping it releases the hold.
pub struct HoldGuard {
    holds: RetentionHolds,
    id: u64,
    revision: KvRevision,
}

impl HoldGuard {
    /// Held revision.
    pub fn revision(&self) -> KvRevision {
        self.revision
    }
}

impl Drop for HoldGuard {
    fn drop(&mut self) {
        lock(&self.holds.inner).active.remove(&self.id);
    }
}

impl RetentionHolds {
    /// Hold history at `revision` (and everything newer) until the guard drops.
    pub fn hold(&self, revision: KvRevision) -> HoldGuard {
        let mut h = lock(&self.inner);
        let id = h.next;
        h.next += 1;
        h.active.insert(id, revision);
        HoldGuard {
            holds: self.clone(),
            id,
            revision,
        }
    }

    /// Oldest held revision, if any.
    pub fn oldest(&self) -> Option<KvRevision> {
        lock(&self.inner).active.values().min().copied()
    }

    /// Number of active holds.
    pub fn len(&self) -> usize {
        lock(&self.inner).active.len()
    }

    /// Whether no hold is active.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Per-call work budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GcBudget {
    /// Maximum history rows examined per call.
    pub max_examined: usize,
    /// Maximum rows deleted per call (history plus events).
    pub max_deletes: usize,
    /// Maximum revisions the events pass reads per call (task-d114).
    ///
    /// The deletion budget alone doesn't bound a call: a run of revisions
    /// whose rows are all kept (each its key's newest at or below the
    /// floor) deletes nothing, and a floor raised over a million of them
    /// would be read in one call.
    pub max_revisions: usize,
    /// Maximum bytes of rows the events pass keeps per call. A journaled
    /// store writes them to its projection in the batch's commit (task-d117,
    /// step 4).
    pub max_kept_bytes: usize,
}

impl Default for GcBudget {
    fn default() -> Self {
        GcBudget {
            max_examined: 4096,
            max_deletes: 1024,
            max_revisions: 4096,
            max_kept_bytes: 4 << 20,
        }
    }
}

/// One bounded step of garbage collection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcPlan {
    /// Deletions and cursor updates to apply as one protocol batch.
    pub updates: Vec<StoreUpdate>,
    /// Effective floor this step was computed under.
    pub effective_floor: KvRevision,
    /// History rows examined.
    pub examined: usize,
    /// Revisions the events pass read (task-d114).
    pub revisions: usize,
    /// Rows deleted.
    pub deleted: usize,
    /// Whether history and events are fully collected up to the effective floor.
    pub done: bool,
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, EngineError> {
    coord_store_api::envelope::StoreEnvelopeV1::encode_value(
        GC_RECORD_KIND,
        1,
        value,
        "gc cursor encode",
    )
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, EngineError> {
    let env = coord_store_api::envelope::StoreEnvelopeV1::decode(bytes)?;
    if env.record_kind != GC_RECORD_KIND || env.schema_version != 1 {
        return Err(EngineError::new(ErrorClass::Corrupt, "gc cursor record"));
    }
    let (v, rest): (T, &[u8]) = postcard::take_from_bytes(&env.payload)
        .map_err(|_| EngineError::new(ErrorClass::Corrupt, "gc cursor decode"))?;
    if !rest.is_empty() {
        return Err(EngineError::new(ErrorClass::Corrupt, "gc cursor trailing"));
    }
    Ok(v)
}

/// Read the persisted cursors.
pub fn cursors<V: OrderedRead>(
    view: &V,
) -> Result<(Option<HistoryCursor>, EventsCursor), EngineError> {
    let meta = Collection::MetaV1.id();
    let history = match view.get(meta, HISTORY_GC_FIELD)? {
        Some(b) => Some(decode(&b)?),
        None => None,
    };
    let events = match view.get(meta, EVENTS_GC_FIELD)? {
        Some(b) => decode(&b)?,
        None => EventsCursor {
            through: KvRevision::ZERO,
            within: 0,
        },
    };
    Ok((history, events))
}

/// The floor GC may actually use right now.
pub fn effective_floor<V: OrderedRead>(
    view: &V,
    holds: &RetentionHolds,
) -> Result<KvRevision, EngineError> {
    let floor = codecs::read_retention_floor(view)?;
    Ok(rule::floor_in_use(floor, holds.oldest()))
}

/// Compute one bounded GC step from a gated snapshot.
///
/// `index` is the key index as published (task-d105). An event row below
/// the floor is deleted unless it is its key's newest version at or below
/// the floor and a put: a read at or above the floor finds that version
/// through the index and its event row. A tombstone there reads as no
/// entry with or without its row, and its key leaves the index.
///
/// The published index is never behind `view` (it moves before the
/// gate), and whatever it holds past `view` is above the floor, so its
/// newest version at or below the floor is `view`'s.
///
/// A row kept under one floor lies behind the events cursor when the floor
/// rises, so the pass does not visit it again; a newer row of its key that
/// the raised floor brings below it deletes it instead. A kept row whose
/// newer version is at or above the floor stays until the floor passes
/// that version: it answers no read, and an export leaves it out.
pub fn plan_gc<V: OrderedRead>(
    view: &V,
    index: &KvIndex,
    holds: &RetentionHolds,
    budget: GcBudget,
) -> Result<GcPlan, EngineError> {
    let floor = effective_floor(view, holds)?;
    let (history_cursor, events_cursor) = cursors(view)?;
    let mut updates = Vec::new();
    let mut examined = 0usize;
    let mut deleted = 0usize;
    let meta = Collection::MetaV1.id();

    // ---- history ----
    let mut cursor = match history_cursor {
        Some(c) if c.floor == floor => c,
        _ => HistoryCursor {
            floor,
            after: None,
            done: false,
        },
    };
    let mut history_done = cursor.done || floor == KvRevision::ZERO;
    if !history_done {
        // Stream rows in (namespace, key, revision) order and decide each
        // one on arrival: a version above the floor is kept; a version at or
        // below the floor is the candidate to keep for its key until a newer
        // version at or below the floor arrives, which deletes it. Only the
        // current candidate is undecided, so the budget is checked on every
        // row and the cursor rests on the last decided row: a hot key with
        // thousands of versions costs at most one re-examined row per step.
        let mut request = ScanRequest {
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
            direction: Direction::Forward,
            resume_after: cursor.after.clone(),
            max_rows: NonZeroU32::new(256).expect("nonzero"),
            max_bytes: NonZeroU32::new(HISTORY_PAGE_BYTES).expect("nonzero"),
        };
        // Newest version at or below the floor seen so far for the current
        // key: (row key, (namespace, key)).
        let mut candidate: Option<(Vec<u8>, HistoryKey)> = None;
        let mut last_decided: Option<Vec<u8>> = cursor.after.clone();
        let mut exhausted = false;
        'scan: loop {
            let page = view.scan_page(Collection::KvHistoryV1.id(), &request)?;
            for row in &page.rows {
                if examined >= budget.max_examined || deleted >= budget.max_deletes {
                    break 'scan;
                }
                let decoded = ordered_key::decode_history(&row.key)
                    .map_err(|_| EngineError::new(ErrorClass::Corrupt, "history key"))?;
                let revision = decoded.revision.expect("history key has revision");
                examined += 1;
                let this_key = (decoded.namespace, decoded.key);
                match candidate.take() {
                    Some((row_key, key)) if key == this_key && revision <= floor => {
                        // A newer version at or below the floor supersedes it.
                        updates.push(StoreUpdate {
                            collection: Collection::KvHistoryV1.id(),
                            key: row_key.clone(),
                            value: None,
                        });
                        deleted += 1;
                        last_decided = Some(row_key);
                        candidate = Some((row.key.clone(), this_key));
                    }
                    Some((row_key, _)) => {
                        // Key changed or this version is above the floor: the
                        // candidate is the kept version of its key.
                        last_decided = Some(row_key);
                        if revision <= floor {
                            candidate = Some((row.key.clone(), this_key));
                        } else {
                            last_decided = Some(row.key.clone());
                        }
                    }
                    None => {
                        if revision <= floor {
                            candidate = Some((row.key.clone(), this_key));
                        } else {
                            last_decided = Some(row.key.clone());
                        }
                    }
                }
            }
            if page.exhausted {
                if let Some((row_key, _)) = candidate.take() {
                    last_decided = Some(row_key);
                }
                exhausted = true;
                break;
            }
            request.resume_after = page.rows.last().map(|r| r.key.clone());
        }
        cursor.after = last_decided;
        cursor.done = exhausted;
        history_done = exhausted;
        updates.push(StoreUpdate {
            collection: meta,
            key: HISTORY_GC_FIELD.to_vec(),
            value: Some(encode(&cursor)?),
        });
    }

    // ---- events ----
    // The first row the pass has not been past, and where it started: the
    // rows before that are what earlier passes kept.
    let mut next = events_cursor.next();
    let started = next;
    let kept_before =
        |v: &Version| (v.revision.get(), v.ordinal) < (started.revision, started.ordinal);
    let mut superseded: std::collections::BTreeSet<Vec<u8>> = std::collections::BTreeSet::new();
    let mut events_done = true;
    let mut revisions = 0usize;
    let mut kept_bytes = 0usize;
    if floor > KvRevision::ZERO {
        'pass: while next.revision < floor.get() {
            if deleted >= budget.max_deletes
                || revisions >= budget.max_revisions
                || kept_bytes >= budget.max_kept_bytes
            {
                events_done = false;
                break;
            }
            revisions += 1;
            let last = EventAt {
                ordinal: u32::MAX,
                ..next
            };
            let request = ScanRequest {
                lower: Bound::Included(next.key().to_vec()),
                upper: Bound::Included(last.key().to_vec()),
                direction: Direction::Forward,
                resume_after: None,
                max_rows: NonZeroU32::new(u32::MAX).expect("nonzero"),
                max_bytes: NonZeroU32::new(u32::MAX).expect("nonzero"),
            };
            let page = view.scan_page(Collection::EventsV1.id(), &request)?;
            // The budgets apply inside a revision too: the cursor stops at
            // the row the next step takes up.
            for row in page.rows {
                let at = EventAt::of_key(&row.key)?;
                if deleted >= budget.max_deletes || kept_bytes >= budget.max_kept_bytes {
                    next = at;
                    events_done = false;
                    break 'pass;
                }
                // A version of this key before the place where this pass
                // started was kept by an earlier pass, as the newest at
                // or below that pass's floor; this row, newer and below the
                // floor, supersedes it.
                let record = codecs::decode_event(&row.value)?;
                let versions = index.versions_of(record.namespace, &record.key);
                let later = versions.iter().skip(1).map(|v| Some(v.revision));
                let mut owed: Vec<Vec<u8>> = versions
                    .iter()
                    .zip(later.chain([None]))
                    .take_while(|(v, _)| kept_before(v))
                    .filter(|(_, later)| rule::superseded(*later, floor))
                    .map(|(v, _)| codecs::event_key(v.revision, v.ordinal))
                    .filter(|key| !superseded.contains(key))
                    .collect();
                let bytes = row.key.len() + row.value.len();
                let keeps = index.keeps_below_floor(&row.key, &row.value, floor)?;
                if !keeps {
                    owed.push(row.key);
                }
                if deleted > 0 && deleted + owed.len() > budget.max_deletes {
                    next = at;
                    events_done = false;
                    break 'pass;
                }
                if keeps {
                    kept_bytes += bytes;
                }
                for key in owed {
                    superseded.insert(key.clone());
                    updates.push(StoreUpdate {
                        collection: Collection::EventsV1.id(),
                        key,
                        value: None,
                    });
                    deleted += 1;
                }
            }
            next = EventAt {
                revision: next.revision + 1,
                ordinal: 0,
            };
        }
        if deleted > 0 {
            updates.push(StoreUpdate {
                collection: meta,
                key: GC_COLLECTED_FIELD.to_vec(),
                value: Some(codecs::encode_counter(floor.get())?),
            });
        }
        if next != started {
            updates.push(events_cursor_at(next)?);
        }
    }
    Ok(GcPlan {
        updates,
        effective_floor: floor,
        examined,
        revisions,
        deleted,
        done: history_done && events_done,
    })
}

/// What one turn of the GC driver did (task-d114).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GcTurn {
    /// A batch is out, or the published floor hasn't passed the one the
    /// last pass finished under: nothing read.
    Idle,
    /// A batch was queued, deleting this many rows.
    Queued(usize),
    /// The pass found nothing to delete: the driver sleeps until the
    /// published floor passes this one.
    Done(KvRevision),
    /// The store takes no batch this way (nothing journaled): the driver
    /// stops asking.
    Off,
}

/// The GC driver of a node's domain (task-d114, design Section 17.5.1):
/// at most one bounded [`plan_gc`] batch a turn, queued to ride the
/// projection's next commit that carries records.
///
/// The target is the retention floor the published key index shows,
/// checked each turn, so a `Compact` whose commit is published turns after
/// it executes is collected once it is: a pass that ran on an earlier
/// snapshot finished the floor it saw, not this one. While the journal has
/// facts past the published image, it goes no further than the revision before
/// them ([`crate::GatedReader::held_revision`]), and goes on once an image has
/// them. At most one batch is
/// out at a time ([`crate::Persistence::maintenance_out`]), since
/// `plan_gc` reads its cursors from the snapshot and a second pass before
/// the first batch is published would plan the same rows again.
#[derive(Debug, Default)]
pub struct GcDriver {
    /// The floor of the last pass that found nothing to delete with no
    /// batch out. `None` at boot, so a boot whose cursors are behind
    /// collects.
    done_at: Option<KvRevision>,
    /// The floor a failed pass ran under: the driver tries again once
    /// the published floor passes it, not before (review on #414). Kept
    /// apart from `done_at`, which says collection is complete.
    failed_at: Option<KvRevision>,
    budget: GcBudget,
    off: bool,
    /// Batches queued since this boot.
    pub batches: u64,
    /// Rows those batches delete. A batch whose commit did not land is
    /// counted all the same, and planned again.
    pub rows_deleted: u64,
}

impl GcDriver {
    /// A driver taking batches of `budget`.
    pub fn new(budget: GcBudget) -> Self {
        GcDriver {
            budget,
            ..GcDriver::default()
        }
    }

    /// The floor under which the last pass found nothing left to delete,
    /// with no batch out: collection is complete through it. `None` until
    /// a pass has found that this boot.
    pub fn done_at(&self) -> Option<KvRevision> {
        self.done_at
    }

    /// One turn. Almost always two comparisons. Every reader in `coordd`
    /// takes one snapshot for its whole read, so none needs a hold.
    ///
    /// An error leaves the rows and their cursors as they are, and the
    /// caller says it. A busy snapshot is tried again on the next turn.
    /// Any other failure isn't, until the floor rises again, so a node
    /// whose store can't plan doesn't say so every turn. A failure never
    /// moves [`GcDriver::done_at`].
    pub fn turn<P: crate::Persistence>(&mut self, store: &mut P) -> Result<GcTurn, EngineError> {
        if self.off {
            return Ok(GcTurn::Off);
        }
        if store.maintenance_out() {
            return Ok(GcTurn::Idle);
        }
        let reader = store.reader();
        let (floor, _) = reader.kv_floors();
        let floor = rule::floor_in_use(floor, reader.held_revision());
        let asleep = |at: Option<KvRevision>| at.is_some_and(|at| floor <= at);
        if asleep(self.done_at) || asleep(self.failed_at) {
            return Ok(GcTurn::Idle);
        }
        let planned = reader
            .snapshot()
            .map_err(|e| match e {
                // The engine's own class says whether to try again.
                crate::view::ViewError::Engine(e) => e,
                crate::view::ViewError::Quarantined => {
                    EngineError::new(ErrorClass::Corrupt, "the projection is quarantined")
                }
                other => EngineError::new(ErrorClass::Busy, format!("no durable view: {other:?}")),
            })
            .and_then(|gated| {
                // Asked after the snapshot is taken, so that it knows the facts
                // of every record that the snapshot has.
                let holds = RetentionHolds::default();
                let _held = reader.held_revision().map(|held| holds.hold(held));
                gated.with_kv_index(|index| plan_gc(gated.view(), index, &holds, self.budget))?
            });
        let plan = match planned {
            Ok(plan) => plan,
            Err(e) => {
                if e.class != ErrorClass::Busy {
                    self.failed_at = Some(floor);
                }
                return Err(e);
            }
        };
        if plan.updates.is_empty() {
            if plan.done {
                self.done_at = Some(plan.effective_floor);
                return Ok(GcTurn::Done(plan.effective_floor));
            }
            return Ok(GcTurn::Idle);
        }
        let deleted = plan.deleted;
        match store.queue_maintenance(plan.updates) {
            Ok(true) => {
                self.batches += 1;
                self.rows_deleted += deleted as u64;
                Ok(GcTurn::Queued(deleted))
            }
            Ok(false) => {
                self.off = true;
                Ok(GcTurn::Off)
            }
            Err(e) => {
                self.failed_at = Some(floor);
                Err(e)
            }
        }
    }
}
