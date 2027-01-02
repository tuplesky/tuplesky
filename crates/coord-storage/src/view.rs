//! The durable-view gate.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard};

use coord_journal_api::{JournalRecordV1, RecordBody};
use coord_store_api::engine::{EngineError, OrderedRead, SnapshotSource};
use coord_store_api::seq::StoreSeq;
use coord_types::ids::{KvRevision, LocalJournalSeq};

use crate::compaction::rule::Hold;
use crate::history::{HistoryImageV1, ImageSegments};
use crate::intake::{IndexDelta, IntakeIndex};
use crate::kv_index::KvIndex;
use crate::recovery_map::{RecoveryMap, WithRecovery};

/// How many times [`GatedReader::snapshot`] pins a snapshot before it
/// gives up on finding the map's version at its stamp.
const RECOVERY_PIN_ATTEMPTS: usize = 64;

/// How many of the recovery map's latest versions the gate keeps beside
/// the current one, so a snapshot pinned a few commits before the map was
/// read still finds its own (task-d117, step 3). Each is a pointer a
/// table.
const RECOVERY_VERSIONS: usize = 8;
use crate::lowering::DurableMeta;

/// Why a view was not handed out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewError {
    /// Engine failure.
    Engine(EngineError),
    /// The snapshot's stamp is ahead of what this boot has completed
    /// (for example an unreconciled indeterminate commit); hold it.
    AheadOfCompletion {
        /// Stamp the snapshot carries.
        snapshot: StoreSeq,
        /// Sequence completed by the worker.
        completed: StoreSeq,
    },
    /// The worker quarantined the projection.
    Quarantined,
}

impl From<EngineError> for ViewError {
    fn from(e: EngineError) -> Self {
        ViewError::Engine(e)
    }
}

/// Shared frontier: completed store sequence and quarantine flag, and the
/// projection's index by command of its intake-keyed rows (task-d113).
///
/// The index lives here because it moves with the gate: a commit's
/// changes to it are published before the gate moves to the commit's
/// stamp, so a snapshot the gate hands out is never ahead of the index.
#[derive(Debug, Default)]
pub struct Frontier {
    completed: AtomicU64,
    /// The stamp of a projection commit that is running, or zero.
    committing: AtomicU64,
    quarantined: std::sync::atomic::AtomicBool,
    index: RwLock<IntakeIndex>,
    /// The key index of the retained event rows (task-d105). It moves
    /// with the intake index: one delta carries both.
    kv: RwLock<KvIndex>,
    /// The recovery map (task-d117, steps 2 and 3): the live protocol
    /// state and the retry window the journaled store keeps in memory, at
    /// the index's stamp. One delta
    /// carries it with the index.
    recovery: RwLock<RecoveryMap>,
    /// Whether the map stands in for the projection's rows of its
    /// collections: set by the journaled store's attach. The reference
    /// store keeps its rows, and its map only follows the stamp.
    diverting: AtomicBool,
    /// The map's versions before the current one, newest first, at most
    /// [`RECOVERY_VERSIONS`].
    versions: std::sync::Mutex<std::collections::VecDeque<RecoveryMap>>,
    /// Held by whoever is changing the map. A commit lowers over a copy of
    /// the map and makes its next version beside the current one, which
    /// readers go on taking: `recovery` is locked only to put it in place.
    changing: std::sync::Mutex<()>,
    /// The records of facts that no published image has yet.
    facts: std::sync::Mutex<FactsPastImage>,
}

/// What the gate knows of the records of facts in the journal that the
/// published image doesn't have (TIP-0003, phase F7).
#[derive(Debug, Default)]
struct FactsPastImage {
    /// Of those that wrote a key, for compaction.
    hold: Hold,
    /// The last of them all.
    last: Option<LocalJournalSeq>,
}

impl Frontier {
    /// Know those of `records` that have facts, until an image has them, and
    /// hold compaction for those that wrote a key.
    pub(crate) fn note_facts<'a>(&self, records: impl IntoIterator<Item = &'a JournalRecordV1>) {
        let facts = |record: &JournalRecordV1| match record.body() {
            RecordBody::ApplicationFacts { revision, .. } => Some((record.seq(), *revision)),
            _ => None,
        };
        let mut noted = records.into_iter().filter_map(facts).peekable();
        if noted.peek().is_some() {
            let mut facts = self.facts();
            for (seq, revision) in noted {
                facts.last = facts.last.max(Some(seq));
                if let Some(revision) = revision.filter(|wrote| *wrote > KvRevision::ZERO) {
                    facts.hold.note(seq, revision);
                }
            }
        }
    }

    /// The pointer to an image of everything through `represented` is durable:
    /// a start reads what follows it, and no record before.
    pub(crate) fn image_published(&self, represented: LocalJournalSeq) {
        let mut facts = self.facts();
        facts.hold.published(represented);
        facts.last = facts.last.filter(|last| *last > represented);
    }

    fn facts(&self) -> std::sync::MutexGuard<'_, FactsPastImage> {
        let held = self.facts.lock();
        held.unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn set_completed(&self, seq: StoreSeq) {
        self.completed
            .store(seq.journal_seq().get(), Ordering::Release);
    }

    /// A projection commit stamped `seq` is about to run (task-d52).
    ///
    /// Its rows can become visible to a snapshot an instant before the
    /// commit returns and [`Frontier::set_completed`] moves the gate. A
    /// reader that pins one in that instant waits for the commit to end
    /// rather than being refused: once the materializer commits on its
    /// own thread, that instant is no longer one no reader can see.
    pub(crate) fn begin_commit(&self, seq: StoreSeq) {
        self.committing
            .store(seq.journal_seq().get(), Ordering::Release);
    }

    /// The running commit has ended, whatever its outcome; the gate has
    /// moved already if it returned.
    pub(crate) fn end_commit(&self) {
        self.committing.store(0, Ordering::Release);
    }

    fn committing(&self) -> u64 {
        self.committing.load(Ordering::Acquire)
    }

    /// A quarantined store drops its index with it (rule (d)); the next
    /// open rebuilds it from the rows.
    pub(crate) fn quarantine(&self) {
        self.quarantined.store(true, Ordering::Release);
        self.index_mut().clear();
        self.kv_mut().clear();
        let _changing = self.changing();
        self.recovery_mut().clear();
        self.versions().clear();
    }

    /// Install the index an open built from the projection.
    pub(crate) fn install_index(&self, index: IntakeIndex) {
        *self.index_mut() = index;
    }

    /// Publish a commit's changes to the index. Called before the gate
    /// moves to `stamp`.
    pub(crate) fn publish_index(&self, mut delta: IndexDelta, stamp: StoreSeq) {
        let kv = std::mem::take(&mut delta.kv);
        self.kv_mut().publish(kv);
        // The reference store keeps its rows: its deltas carry no changes
        // to the map, which stays empty and only follows the stamp.
        let recovery = std::mem::take(&mut delta.recovery);
        {
            let _changing = self.changing();
            let current = self.recovery().clone();
            let mut next = current.clone();
            next.publish(recovery, stamp.journal_seq().get());
            // The version a snapshot pinned before this commit asks for is
            // among the earlier ones before it stops being the current one.
            // Those let go of are dropped below, under no lock a reader
            // takes.
            let _old = self.diverting().then(|| {
                let mut versions = self.versions();
                versions.push_front(current);
                let kept = versions.len().min(RECOVERY_VERSIONS);
                versions.split_off(kept)
            });
            let _replaced = std::mem::replace(&mut *self.recovery_mut(), next);
        }
        self.index_mut().publish(delta, stamp.journal_seq().get());
    }

    /// Install the recovery map an attach rebuilt (task-d117, step 2).
    pub(crate) fn install_recovery(&self, map: RecoveryMap) {
        let _changing = self.changing();
        self.versions().clear();
        *self.recovery_mut() = map;
        self.diverting.store(true, Ordering::Release);
    }

    /// Lay `delta` over the recovery map at its own stamp: an attach's
    /// rebuild of each key's tails (task-d116), before the domain serves
    /// anything, so no view has pinned the map it changes.
    pub(crate) fn amend_recovery(&self, delta: crate::recovery_map::RecoveryDelta) {
        let _changing = self.changing();
        self.versions().clear();
        let mut map = self.recovery_mut();
        let stamp = map.stamp();
        map.publish(delta, stamp);
    }

    /// Take the segments a job wrote of the executed history (task-d117,
    /// step 4). The map's rows are the same before and after, so it stays
    /// at its stamp, and the versions kept beside it stand.
    pub(crate) fn install_history(
        &self,
        written: crate::history::HistoryWritten,
    ) -> Result<(), EngineError> {
        let _changing = self.changing();
        self.recovery_mut().install(written)
    }

    /// Segments of the executed history or the event log that are due to be
    /// written, if any are and none is being. While another thread has the map none are:
    /// the caller asks at every turn, and waits for nobody.
    pub(crate) fn due_history(&self) -> Option<crate::history::HistoryJob> {
        use std::sync::TryLockError;
        let _changing = match self.changing.try_lock() {
            Ok(changing) => changing,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        let mut map = match self.recovery.try_write() {
            Ok(map) => map,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        map.due()
    }

    /// The write of the last [`Self::due_history`] failed.
    pub(crate) fn give_up_history(&self) {
        let _changing = self.changing();
        self.recovery_mut().give_up();
    }

    /// Write, here, the segments that are due: an attach's replay, before
    /// the domain serves anything.
    pub(crate) fn write_history(&self) -> Result<usize, EngineError> {
        let _changing = self.changing();
        self.recovery_mut().write_due()
    }

    /// Whether the recovery map stands in for the projection's rows of
    /// its collections (the journaled store).
    pub fn diverting(&self) -> bool {
        self.diverting.load(Ordering::Acquire)
    }

    /// The recovery map as published (task-d117, step 2).
    pub fn recovery(&self) -> RwLockReadGuard<'_, RecoveryMap> {
        self.recovery
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn versions(&self) -> std::sync::MutexGuard<'_, std::collections::VecDeque<RecoveryMap>> {
        self.versions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn changing(&self) -> std::sync::MutexGuard<'_, ()> {
        self.changing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The map's version at `stamp`: the current one, or one of the few
    /// before it.
    fn recovery_at(&self, stamp: u64) -> Option<RecoveryMap> {
        let current = self.recovery();
        if current.stamp() == stamp {
            return Some(current.clone());
        }
        drop(current);
        self.versions()
            .iter()
            .find(|version| version.stamp() == stamp)
            .cloned()
    }

    fn recovery_mut(&self) -> std::sync::RwLockWriteGuard<'_, RecoveryMap> {
        self.recovery
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Install the key index an open built from the projection
    /// (task-d105).
    pub(crate) fn install_kv_index(&self, index: KvIndex) {
        *self.kv_mut() = index;
    }

    /// The key index as published (task-d105).
    pub fn kv_index(&self) -> RwLockReadGuard<'_, KvIndex> {
        self.kv
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn kv_mut(&self) -> std::sync::RwLockWriteGuard<'_, KvIndex> {
        self.kv
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The index as published.
    pub(crate) fn index(&self) -> RwLockReadGuard<'_, IntakeIndex> {
        // Nothing that writes the index panics short of an allocation
        // failure, which aborts: publishing is map inserts and removes. The
        // executed part's readers settle each answer against the rows; the
        // intake part's answers are the command's own (#185, lead 17:43).
        self.index
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn index_mut(&self) -> std::sync::RwLockWriteGuard<'_, IntakeIndex> {
        self.index
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Entries the index holds (diagnostic).
    pub fn index_len(&self) -> usize {
        self.index().len()
    }

    /// Entries the index's executed part holds (diagnostic).
    pub fn index_executed_len(&self) -> usize {
        self.index().executed_len()
    }

    /// Completed sequence.
    pub fn completed(&self) -> u64 {
        self.completed.load(Ordering::Acquire)
    }

    /// Whether the projection is quarantined.
    pub fn is_quarantined(&self) -> bool {
        self.quarantined.load(Ordering::Acquire)
    }
}

/// A snapshot together with the stamp it proves.
pub struct GatedView<V> {
    view: V,
    meta: DurableMeta,
    /// The gate it came through, whose index by command it may ask about
    /// executed commands (rule (c)); `None` for a view made without one.
    gate: Option<Arc<Frontier>>,
}

impl<V> GatedView<WithRecovery<V>> {
    /// The view a local image is exported from: its rows of executed
    /// history and of the event log are those no segment holds, and what they
    /// lie over is beside it (task-d117, step 4), with the hold on its files.
    pub fn for_image(self) -> (Self, HistoryImageV1, ImageSegments) {
        let (view, map) = self.view.into_parts();
        let (map, history, segments) = map.for_image();
        let view = GatedView {
            view: WithRecovery::new(view, map),
            ..self
        };
        (view, history, segments)
    }
}

impl<V: OrderedRead> GatedView<V> {
    /// Bind a snapshot to the metadata it proves, with no gate behind it.
    /// Only the crate's own tests make one.
    #[cfg(test)]
    pub(crate) const fn new(view: V, meta: DurableMeta) -> Self {
        GatedView {
            view,
            meta,
            gate: None,
        }
    }

    /// Bind a snapshot to the metadata it proves, and to the gate whose
    /// index answers for it. Only the gate (and the crate's own tests) may
    /// claim that pairing.
    pub(crate) fn with_gate(view: V, meta: DurableMeta, gate: Option<Arc<Frontier>>) -> Self {
        GatedView { view, meta, gate }
    }

    /// The gate this view came through.
    pub(crate) fn gate(&self) -> Option<&Arc<Frontier>> {
        self.gate.as_ref()
    }

    /// The snapshot, the metadata it proves and its gate, apart.
    pub(crate) fn into_parts(self) -> (V, DurableMeta, Option<Arc<Frontier>>) {
        (self.view, self.meta, self.gate)
    }

    /// The snapshot.
    pub fn view(&self) -> &V {
        &self.view
    }

    /// Run `f` over the key index as published (task-d105), or over one
    /// built from this snapshot when the view has no gate.
    pub fn with_kv_index<T>(&self, f: impl FnOnce(&KvIndex) -> T) -> Result<T, EngineError>
    where
        V: OrderedRead,
    {
        match &self.gate {
            Some(gate) => Ok(f(&gate.kv_index())),
            None => Ok(f(&KvIndex::build(&self.view)?)),
        }
    }

    /// Durable metadata the snapshot reflects.
    pub fn meta(&self) -> &DurableMeta {
        &self.meta
    }

    /// Store sequence the snapshot covers.
    pub fn store_seq(&self) -> StoreSeq {
        self.meta.stamp.store_seq()
    }
}

/// Reader that only hands out snapshots covered by the completed frontier.
#[derive(Clone)]
pub struct GatedReader<R> {
    reader: R,
    frontier: Arc<Frontier>,
}

impl<R: SnapshotSource> GatedReader<R> {
    pub(crate) fn new(reader: R, frontier: Arc<Frontier>) -> Self {
        GatedReader { reader, frontier }
    }

    /// Entries the projection's index by command holds (task-d113;
    /// diagnostic, for the metrics line).
    pub fn index_len(&self) -> usize {
        self.frontier.index_len()
    }

    /// Entries the index's executed part holds (task-d113, step 2;
    /// diagnostic, for the metrics line).
    pub fn index_executed_len(&self) -> usize {
        self.frontier.index_executed_len()
    }

    /// The retention floor of the newest commit published, and the floor
    /// its key index has been collected down to (task-d114): what the GC
    /// driver checks each turn, with no snapshot pinned.
    pub fn kv_floors(&self) -> (coord_types::ids::KvRevision, coord_types::ids::KvRevision) {
        let index = self.frontier.kv_index();
        (index.floor(), index.collected())
    }

    /// The revision that compaction goes no further than, if the journal has
    /// facts past the published image (TIP-0003, phase F7). Of a snapshot taken
    /// before this was asked, it knows every record.
    pub fn held_revision(&self) -> Option<KvRevision> {
        if cfg!(feature = "negative-control-compact-past-facts") {
            return None;
        }
        self.frontier.facts().hold.held()
    }

    /// Whether a start would read records of facts from the journal: the
    /// projection has some that the published image doesn't. Compaction isn't
    /// held for all of them, since some wrote nothing.
    pub fn facts_past_image(&self) -> bool {
        self.frontier.facts().last.is_some()
    }

    /// Pin a snapshot and verify its stamp against the completed frontier,
    /// without the recovery map: the projection's rows alone.
    pub fn projection_snapshot(&self) -> Result<GatedView<R::View>, ViewError> {
        if self.frontier.is_quarantined() {
            return Err(ViewError::Quarantined);
        }
        let view = self.reader.snapshot()?;
        let meta = DurableMeta::read(&view)?;
        let stamp = meta.stamp.store_seq().journal_seq().get();
        let mut completed = self.frontier.completed();
        // A snapshot of a commit that is still returning: its rows are
        // visible and its gate is about to move. The commit is waited
        // out, not refused; the moment is the commit's own return, and a
        // commit that fails leaves `committing` without moving the gate.
        while stamp > completed && self.frontier.committing() == stamp {
            std::thread::yield_now();
            completed = self.frontier.completed();
        }
        // `end_commit` follows `set_completed`, so a commit that ended
        // between the two loads above has moved the gate by now.
        completed = self.frontier.completed();
        if stamp > completed {
            return Err(ViewError::AheadOfCompletion {
                snapshot: meta.stamp.store_seq(),
                completed: StoreSeq::from_journal(
                    coord_types::ids::LocalJournalSeq::new(completed).expect("bounded"),
                ),
            });
        }
        Ok(GatedView::with_gate(
            view,
            meta,
            Some(self.frontier.clone()),
        ))
    }

    /// Pin a snapshot and verify its stamp against the completed
    /// frontier, with the recovery map as published at its stamp laid in
    /// for the collections the journaled store keeps there (task-d117,
    /// steps 2 and 3): the protocol rows, the pending payloads and the
    /// retry window. Every reader of a projection reads through it, so
    /// each reads those rows where the store keeps them. Under the
    /// reference store, which keeps its rows, the view is the snapshot's.
    ///
    /// The map is published before the gate moves, so it is never behind
    /// a snapshot the gate hands out. It is ahead only when a commit
    /// published between the pin and the map's lock, and the pin is then
    /// taken again.
    pub fn snapshot(&self) -> Result<GatedView<WithRecovery<R::View>>, ViewError> {
        for _ in 0..RECOVERY_PIN_ATTEMPTS {
            let gated = self.projection_snapshot()?;
            if !self.frontier.diverting() {
                let (view, meta, gate) = gated.into_parts();
                return Ok(GatedView::with_gate(
                    WithRecovery::passthrough(view, RecoveryMap::default()),
                    meta,
                    gate,
                ));
            }
            if let Some(map) = self
                .frontier
                .recovery_at(gated.store_seq().journal_seq().get())
            {
                let (view, meta, gate) = gated.into_parts();
                return Ok(GatedView::with_gate(
                    WithRecovery::new(view, map),
                    meta,
                    gate,
                ));
            }
            // A commit publishes between its snapshot and its map in
            // moments; give the materializer the core to finish it.
            std::thread::yield_now();
        }
        Err(ViewError::Engine(EngineError::new(
            coord_store_api::engine::ErrorClass::Busy,
            "the projection moved on under every attempt to pin it with the recovery map",
        )))
    }

    /// [`GatedReader::snapshot`], by the name step 2 gave it.
    pub fn recovery_snapshot(&self) -> Result<GatedView<WithRecovery<R::View>>, ViewError> {
        self.snapshot()
    }

    /// A copy of the recovery map as published (task-d117, step 2): for
    /// checking it against what a replay rebuilds, and for diagnostics.
    /// Readers pin it with a snapshot ([`GatedReader::recovery_snapshot`]).
    pub fn recovery_map(&self) -> RecoveryMap {
        self.frontier.recovery().clone()
    }

    /// A copy of the index by command as published (task-d113): for
    /// checking it against the rows ([`IntakeIndex::build`]), and for
    /// diagnostics. Readers ask it through the view, never through this.
    pub fn intake_index(&self) -> IntakeIndex {
        self.frontier.index().clone()
    }

    /// The journal sequence the completed frontier has reached: a
    /// snapshot pinned now carries a stamp at or below it. One atomic
    /// load, no snapshot.
    ///
    /// Only a completed projection commit moves it, so while it reads
    /// what it read before a snapshot was pinned, a new snapshot would
    /// show what that one did (task-d58).
    pub fn completed(&self) -> u64 {
        self.frontier.completed()
    }
}

#[cfg(test)]
mod committing {
    //! The moment between a projection commit making its rows visible and
    //! the gate moving (task-d52). Once the materializer commits on a
    //! thread of its own, a reader on the domain thread can land in it.

    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use coord_store_api::engine::{LocalEngine, WriteTxn};
    use coord_store_api::envelope::AppliedStamp;
    use coord_store_api::seq::StoreSeq;
    use coord_store_testkit::model::ModelEngine;
    use coord_types::identity::Digest32;
    use coord_types::ids::LocalJournalSeq;

    use super::{Frontier, GatedReader, ViewError};
    use crate::lowering::{DurableMeta, ExecutionFrontier};

    fn stamp(n: u64) -> StoreSeq {
        StoreSeq::from_journal(LocalJournalSeq::new(n).unwrap())
    }

    /// A projection whose committed stamp is `n`, as the materializer's
    /// commit would have left it.
    fn committed_at(n: u64) -> ModelEngine {
        let mut engine = ModelEngine::new();
        let mut tx = engine.begin_write().unwrap();
        DurableMeta {
            stamp: AppliedStamp::new(stamp(n), Digest32([n as u8; 32])),
            frontier: ExecutionFrontier::INITIAL,
        }
        .write(&mut tx)
        .unwrap();
        tx.commit_durable().unwrap();
        engine
    }

    #[test]
    fn a_snapshot_of_a_commit_still_returning_waits_for_the_gate() {
        let engine = committed_at(5);
        let frontier = Arc::new(Frontier::default());
        frontier.set_completed(stamp(4));
        frontier.begin_commit(stamp(5));
        let reader = GatedReader::new(engine.reader(), frontier.clone());
        let started = Instant::now();
        let materializer = std::thread::spawn({
            let frontier = frontier.clone();
            move || {
                std::thread::sleep(Duration::from_millis(50));
                frontier.set_completed(stamp(5));
                frontier.end_commit();
            }
        });
        let view = reader.snapshot().expect("waited for the commit to return");
        assert_eq!(view.store_seq(), stamp(5));
        assert!(started.elapsed() >= Duration::from_millis(40));
        materializer.join().unwrap();
    }

    #[test]
    fn a_snapshot_of_a_commit_that_failed_is_refused() {
        let engine = committed_at(5);
        let frontier = Arc::new(Frontier::default());
        frontier.set_completed(stamp(4));
        frontier.begin_commit(stamp(5));
        let reader = GatedReader::new(engine.reader(), frontier.clone());
        let materializer = std::thread::spawn({
            let frontier = frontier.clone();
            move || {
                std::thread::sleep(Duration::from_millis(20));
                // An indeterminate commit: the gate does not move.
                frontier.end_commit();
            }
        });
        assert!(matches!(
            reader.snapshot(),
            Err(ViewError::AheadOfCompletion { .. })
        ));
        materializer.join().unwrap();
    }

    #[test]
    fn a_snapshot_ahead_of_the_gate_with_no_commit_running_is_refused_at_once() {
        let engine = committed_at(5);
        let frontier = Arc::new(Frontier::default());
        frontier.set_completed(stamp(4));
        let reader = GatedReader::new(engine.reader(), frontier);
        assert!(matches!(
            reader.snapshot(),
            Err(ViewError::AheadOfCompletion { .. })
        ));
    }
}

#[cfg(test)]
mod publishing {
    //! The recovery map's next version is made beside the current one
    //! (task-d117, step 4).

    use std::sync::Arc;

    use coord_types::ids::LocalJournalSeq;

    use super::*;

    fn stamp(n: u64) -> StoreSeq {
        StoreSeq::from_journal(LocalJournalSeq::new(n).expect("bounded"))
    }

    /// Publish commit `at`, of executed history's rows at `positions`.
    fn commit(frontier: &Frontier, at: u64, positions: std::ops::Range<u64>) {
        let mut recovery = crate::recovery_map::RecoveryDelta::over(at - 1);
        for position in positions {
            recovery.keep(coord_core::StoreUpdate {
                collection: crate::history::HISTORY[1].id(),
                key: position.to_be_bytes().to_vec(),
                value: Some(vec![7; 9]),
            });
        }
        let mut delta = crate::intake::Assigner::new(&frontier.index()).into_delta();
        delta.recovery = recovery;
        frontier.publish_index(delta, stamp(at));
    }

    /// While a commit is being published, or another thread reads the map,
    /// the loop's question whether history is due comes back at once with
    /// nothing, and what readers take is still the version before it.
    #[test]
    fn a_commit_being_published_holds_up_neither_the_loop_nor_a_reader() {
        let frontier = Frontier::default();
        let store = crate::history::SegmentStore::cut_at(
            Arc::new(crate::history::MemorySegments::default()),
            coord_types::identity::Digest32([3; 32]),
            4,
        );
        frontier.install_recovery(
            RecoveryMap::at(0)
                .over_history(crate::history::Segments::in_store(store), &[])
                .unwrap(),
        );
        commit(&frontier, 1, 1..6);
        let publishing = frontier.changing();
        assert!(frontier.due_history().is_none(), "asked again next turn");
        assert_eq!(frontier.recovery().stamp(), 1);
        assert!(frontier.recovery_at(1).is_some());
        drop(publishing);
        let reading = frontier.recovery();
        assert!(frontier.due_history().is_none(), "asked again next turn");
        drop(reading);
        let job = frontier.due_history().expect("five rows, four a segment");
        assert!(frontier.due_history().is_none(), "one at a time");
        commit(&frontier, 2, 6..7);
        frontier.install_history(job.run().unwrap()).unwrap();
        assert_eq!(frontier.recovery().stamp(), 2);
        assert_eq!(frontier.recovery().history().segments().names().len(), 1);
    }

    /// A reader finds the version it pinned however commits fall between:
    /// it is always the current one or among those kept, unless more
    /// commits than are kept have come since.
    #[test]
    fn a_version_is_never_missed_while_the_next_one_is_put_in_place() {
        let frontier = Arc::new(Frontier::default());
        frontier.install_recovery(RecoveryMap::at(0));
        let publisher = std::thread::spawn({
            let frontier = frontier.clone();
            move || {
                for n in 1..=20_000 {
                    commit(&frontier, n, n..n + 1);
                }
            }
        });
        let mut found = 0;
        while !publisher.is_finished() {
            let pinned = frontier.recovery().stamp();
            match frontier.recovery_at(pinned) {
                Some(map) => {
                    assert_eq!(map.stamp(), pinned);
                    found += 1;
                }
                None => assert!(frontier.recovery().stamp() >= pinned + RECOVERY_VERSIONS as u64),
            }
        }
        publisher.join().unwrap();
        assert!(found > 0);
    }
}
