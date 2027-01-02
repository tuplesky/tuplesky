//! Where a replica's durable batches go (design Sections 17.3, 19.3).
//!
//! Two coordinators make a batch durable and they are not
//! interchangeable in shape. [`StoreWorker`] writes it straight into the
//! domain's projection, which is then itself the durable record.
//! [`JournaledStore`] records it in the shared journal first and applies
//! it to the projection afterwards, in journal order, so the
//! authoritative transition survives even if the projection does not.
//!
//! What they are interchangeable in is everything the *application* path
//! needs, and that is what this trait says. Execution plans a command,
//! turns the plan into a batch and needs that batch to become durable;
//! it has no business knowing which of the two did it, and if it did
//! know there would be two copies of the planning and admission logic
//! with one of them quietly falling behind.
//!
//! The trait is deliberately narrow. It does not expose the journal, the
//! projection engine or a domain's attachment, because those are the
//! things that genuinely differ and that a caller reaching for them
//! would be reaching past the abstraction rather than through it.
//!
//! [`JournaledStore`]: crate::journaled::JournaledStore

use coord_core::effect::{ApplyBase, BootId, PersistBatch};
use coord_core::event::StorageEvent;
use coord_store_api::engine::EngineError;
use coord_types::ids::LocalJournalSeq;

use crate::facts::record::JournalFacts;
use crate::journaled::TransitionKind;
use crate::view::GatedReader;

/// Why a batch was not accepted for durability.
///
/// The two coordinators refuse for overlapping but differently named
/// reasons; what the application path has to distinguish is only what it
/// would *do* next, which is this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// The outcome of earlier work is unknown. Reconcile before anything
    /// else: neither "it happened" nor "it did not" may be assumed.
    NotReady(String),
    /// The base this batch carries no longer extends the frontier, so the
    /// plan was computed against state that has moved. Rebuild the view
    /// and plan again; it is not an error and not a retry of this batch.
    StaleBase,
    /// The queue is full. Flushing lowers it; the batch was not taken.
    QueueFull,
    /// The domain is fenced at a newer promise than the ballot this batch
    /// is stamped with, so it may not newly enter the journal (design
    /// Section 4.8). Definite, like [`Refused::Rejected`], but expected:
    /// a voter whose promise did not become durable goes back to the
    /// ballot it had while the fence stays, and what it does there is
    /// refused until it promises again. The barrier the batch carries is
    /// definitely not committed.
    Fenced,
    /// Refused for good: the batch may not become durable here at all.
    Rejected(String),
}

impl core::fmt::Display for Refused {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Refused::NotReady(why) => write!(f, "not ready: {why}"),
            Refused::StaleBase => f.write_str("the base no longer extends the frontier"),
            Refused::QueueFull => f.write_str("the queue is full"),
            Refused::Fenced => f.write_str("fenced at a newer promise"),
            Refused::Rejected(why) => write!(f, "refused: {why}"),
        }
    }
}

impl core::error::Error for Refused {}

/// What one lowering produced.
///
/// A flush of either coordinator reports the same three things the
/// application path acts on: the facts to feed the machines, whether the
/// outcome is in doubt, and nothing else.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Lowered {
    /// Storage facts, in the order they became true.
    pub events: Vec<StorageEvent>,
    /// Whether some outcome is unknown and reconciliation is required.
    ///
    /// It is not "failed": an indeterminate write may or may not have
    /// happened, and assuming either answer is how a durable prefix gets
    /// lost or a command gets applied twice.
    pub indeterminate: bool,
}

/// Somewhere a replica's batches become durable.
pub trait Persistence {
    /// The projection reader this coordinator hands out.
    type Reader: coord_store_api::engine::SnapshotSource;

    /// The boot this coordinator serves. A batch of another boot is not
    /// this process's to make durable.
    fn boot(&self) -> BootId;

    /// The base the next application batch must carry.
    fn application_base(&self) -> ApplyBase;

    /// A gated reader: it hands out a snapshot only together with the
    /// stamp that snapshot proves.
    fn reader(&self) -> GatedReader<Self::Reader>;

    /// Batches accepted and not yet lowered.
    fn queued(&self) -> usize;

    /// Records that are durable and that the projection still owes.
    ///
    /// Zero on a coordinator with no journal, where the projection *is*
    /// the record and there is no moment between the two. On the
    /// journal-first path this is what tells "the materialization has
    /// not happened yet" apart from "nothing is coming": the coordinator
    /// deliberately reports no event for a deferred materialization,
    /// because a durable journal record is never a failed batch.
    fn unmaterialized(&self) -> usize;

    /// The bytes those records encode to. Zero where nothing is owed.
    fn unmaterialized_bytes(&self) -> usize {
        0
    }

    /// Whether an application batch may be submitted while the one before
    /// it is still waiting to materialize (task-d47): whether
    /// [`Persistence::application_base`] already counts what is queued.
    ///
    /// The journal-first coordinator's base is its queued frontier, so an
    /// applier can plan a group of commands and lower them together. The
    /// reference worker's is its projection's own frontier, so there a
    /// command is applied, and lowered, before the next is planned.
    fn chains_applications(&self) -> bool {
        false
    }

    /// Whether the queue has room for `batch` now.
    ///
    /// Only the queue's own bounds, which is the refusal a caller can do
    /// something about: lowering what is queued makes the room. Every
    /// other guard is still [`Persistence::submit`]'s. A coordinator
    /// whose queue has no bound, or whose bound this does not model,
    /// says yes and lets `submit` answer.
    fn has_room(&self, batch: &PersistBatch) -> bool {
        let _ = batch;
        true
    }

    /// Take `batch` for durability, as a transition of `kind`.
    ///
    /// `kind` is what the journal records the transition as; a
    /// coordinator that keeps no journal has no use for it and ignores
    /// it. It is passed rather than inferred because only the caller
    /// knows whether a batch is an execution's redo or a protocol step,
    /// and inferring it from the batch's contents would make the
    /// journal's meaning depend on the shape of a row.
    fn submit(&mut self, batch: PersistBatch, kind: TransitionKind) -> Result<(), Refused>;

    /// [`Persistence::submit`] of an execution whose journal record is to have
    /// `facts`, if any, in place of its rows (TIP-0003, phase F7). A
    /// coordinator that keeps no journal has no use for them.
    fn submit_with_facts(
        &mut self,
        batch: PersistBatch,
        kind: TransitionKind,
        facts: Option<JournalFacts>,
    ) -> Result<(), Refused> {
        let _ = facts;
        self.submit(batch, kind)
    }

    /// Lower as much accepted work as one group allows.
    fn lower(&mut self) -> Result<Lowered, EngineError>;

    /// Make as much accepted work as one group allows durable, without
    /// necessarily applying it to the projection yet (task-d47). Where
    /// the projection is the record this is [`Persistence::lower`]. On
    /// the journal-first path it is the journal append alone: what it
    /// made durable is materialized by a later lowering, and a recovery
    /// cut includes it meanwhile.
    fn journal(&mut self) -> Result<Lowered, EngineError> {
        self.lower()
    }

    /// What lowering has cost since this coordinator opened (task-d45),
    /// or `None` when it does not count it.
    fn cost(&self) -> Option<StorageCost> {
        None
    }

    /// Whether projection commits leave the caller's thread (task-d52):
    /// whether [`Persistence::hand_off`] returns before what it hands
    /// over has materialized.
    fn pipelined(&self) -> bool {
        false
    }

    /// Whether a journal append is out on another thread now, its outcome
    /// not yet taken (task-d54). A [`Persistence::journal`] takes it back
    /// once it has finished and moves nothing before: what is queued
    /// meanwhile waits for the next group.
    fn appending(&self) -> bool {
        false
    }

    /// Take back a journal append that has finished on another thread,
    /// without waiting and without starting the next (task-d54); what it
    /// made durable is reported. Nothing is out where nothing is
    /// pipelined.
    fn take_back(&mut self) -> Result<Lowered, EngineError> {
        Ok(Lowered::default())
    }

    /// Whether journal appends go to another thread (task-d54): whether
    /// [`Persistence::journal`] lends the next group rather than waiting
    /// for its sync.
    fn journal_pipelined(&self) -> bool {
        false
    }

    /// Wait for a journal append out on another thread, if one is, and
    /// take it back without starting the next (task-d54); what it made
    /// durable is reported. Nothing is out where nothing is pipelined.
    fn finish_append(&mut self) -> Result<Lowered, EngineError> {
        Ok(Lowered::default())
    }

    /// Take back the projection commits that have finished, without
    /// waiting, and hand what is journaled and not materialized to the
    /// next one (task-d52). The facts of the commits taken back are
    /// reported; the rest come with a later call.
    ///
    /// Where nothing is pipelined this is [`Persistence::lower`].
    fn hand_off(&mut self) -> Result<Lowered, EngineError> {
        self.lower()
    }

    /// Wait for the one projection commit out, if any, and take it back,
    /// without waiting for an append or for what is not lent yet. Also how
    /// many records the projection took: none if it refused them. Nothing
    /// is out where nothing is pipelined.
    fn finish_commit(&mut self) -> Result<(Lowered, usize), EngineError> {
        Ok((Lowered::default(), 0))
    }

    /// Wait for every projection commit out and take it back (task-d52).
    /// Nothing is out where nothing is pipelined.
    fn drain(&mut self) -> Result<Lowered, EngineError> {
        Ok(Lowered::default())
    }

    /// Make the next projection commit a durable one, whatever the
    /// replay-backed profile's cadence says (task-j06). For a caller that
    /// bounds the time a working commit stays volatile; it waits for
    /// nothing. Every commit is durable under the strict profile, so
    /// there is nothing to ask for there.
    fn request_durable_projection(&mut self) {}

    /// Have the next projection commit go out at the next hand-off,
    /// whatever a commit hold says (task-d86): for a caller that waits
    /// for the projection to show a record. It waits for nothing. Nothing
    /// is held where nothing is pipelined, so there is nothing to ask.
    fn request_projection_commit(&mut self) {}

    /// [`Persistence::request_projection_commit`], saying who asks, for
    /// the count of what ended each hold (task-d86).
    fn request_projection_commit_for(&mut self, cause: crate::journaled::AskCause) {
        let _ = cause;
        self.request_projection_commit();
    }

    /// When a held projection commit is due to go out (task-d86), for a
    /// caller that hands off on events and must also hand off then.
    /// `None` when nothing is held.
    fn projection_commit_due(&self) -> Option<std::time::Instant> {
        None
    }

    /// Whether nothing waits for an executed command's record to be
    /// journaled, so that an append of such records alone may be held
    /// ([`crate::journaled::AppendHold`]). Off until told.
    fn hold_executions(&mut self, on: bool) {
        let _ = on;
    }

    /// Have what is queued now go out with the next
    /// [`Persistence::journal`], whatever an append hold says
    /// ([`crate::journaled::AppendHold`]): for a caller about to act on
    /// what the journal holds, or that needs the room. It waits for
    /// nothing. Nothing is held where nothing is pipelined.
    fn request_append(&mut self) {}

    /// When an append held for a larger group is to go out, for a caller
    /// that journals on events and must also journal then. `None` when
    /// nothing is held.
    fn append_due(&self) -> Option<std::time::Instant> {
        None
    }

    /// Whether [`Persistence::journal`] would hold what is queued: it is
    /// owed no journaling until [`Persistence::append_due`].
    fn append_held(&self) -> bool {
        false
    }

    /// Make durable now the working projection commits a request has
    /// been waiting on with no commit to take it (task-j06): the half of
    /// the time bound an idle domain needs, since it has no next commit.
    /// Nothing under the strict profile.
    fn sync_idle_projections(&mut self) -> Result<(), EngineError> {
        Ok(())
    }

    /// Queue a GC batch (task-d114, design Section 17.5.1) to ride the
    /// next projection commit that carries records. `Ok(false)` where the
    /// store takes no batch this way: nothing journaled, nothing to ride.
    fn queue_maintenance(
        &mut self,
        updates: Vec<coord_core::effect::StoreUpdate>,
    ) -> Result<bool, EngineError> {
        let _ = updates;
        Ok(false)
    }

    /// Whether a GC batch is queued or riding a commit out (task-d114).
    fn maintenance_out(&self) -> bool {
        false
    }

    /// Whether the projection holds working commits a crash would lose
    /// (task-j06). Never under the strict profile.
    fn projection_volatile(&self) -> bool {
        false
    }

    /// Make every working projection commit durable now (task-j06), for
    /// a clean stop: a commit or an append out on another thread is
    /// waited for and taken back first, and what it completed reported.
    /// Under the strict profile this is [`Persistence::drain`].
    fn sync_projections(&mut self) -> Result<Lowered, EngineError> {
        self.drain()
    }

    /// The journal sequence of the projection's last durable commit, if
    /// this persistence has one apart from what it has materialized
    /// (task-j06): what a crash would leave of the projection.
    fn projection_durable(&self) -> Option<LocalJournalSeq> {
        None
    }

    /// The execution position the projection has committed, as far as
    /// this coordinator has taken the outcome back: what a result may be
    /// released at (task-d52).
    fn materialized_through(&self) -> Result<coord_types::ids::ExecutionPosition, EngineError> {
        let gated = self.reader().snapshot().map_err(|e| match e {
            crate::view::ViewError::Engine(e) => e,
            other => EngineError::new(
                coord_store_api::engine::ErrorClass::Busy,
                format!("no durable view: {other:?}"),
            ),
        })?;
        Ok(gated.meta().frontier.execution_position)
    }

    /// Resolve an indeterminate outcome against what is actually durable.
    fn reconcile(&mut self) -> Result<Lowered, EngineError>;

    /// Everything a restarted replica wires its consensus machine from.
    ///
    /// This is on the seam, and it is the only way through it, because
    /// the difference between the two coordinators here is exactly the
    /// difference that a composition could get wrong without noticing.
    /// Where the projection *is* the record, its snapshot is the whole
    /// story. Where a journal is the record, the projection may lag it,
    /// and a promise or a vote that is durable in the journal but not
    /// materialized yet is still an obligation this replica owes: a
    /// summary built from the projection alone would omit it, and this
    /// replica would come back contradicting a vote it had already sent.
    ///
    /// So the journal-first implementation reads the authoritative cut
    /// (design Section 4.8) and never the projection snapshot, and a
    /// caller cannot ask for the other one because there is nothing here
    /// to ask.
    fn recovered(
        &self,
        epoch: coord_types::ids::ConfigurationEpoch,
        budget: crate::views::ViewBudget,
    ) -> Result<crate::protocol::RecoveredProtocol, EngineError>;

    /// [`Persistence::recovered`], reading only what a follower of
    /// `capacity` keeps (task-d116, [`crate::protocol::read_protocol_kept`]):
    /// the records not executed, the last `capacity` executed, each key's
    /// tails below them, and every executed identity. A store with no
    /// bounded read reads everything, which builds the same follower.
    fn recovered_kept(
        &self,
        epoch: coord_types::ids::ConfigurationEpoch,
        budget: crate::views::ViewBudget,
        capacity: usize,
    ) -> Result<crate::protocol::RecoveredProtocol, EngineError> {
        let _ = capacity;
        self.recovered(epoch, budget)
    }

    /// The replica's consensus machine is now at `ballot`, so what this
    /// coordinator records from here on is stamped with the ballot the
    /// transition was actually made under.
    ///
    /// A coordinator with no journal records no ballot and ignores it.
    /// The journal-first one stamps every transition, and a stamp that
    /// lagged the machine recorded a follower's promises and votes under
    /// a ballot it never entered -- its own replica as leader -- which a
    /// fence at the promised ballot, tie-broken on the leader, would then
    /// refuse as obsolete. It takes the machine's number and leader. The
    /// epoch stays the configuration epoch of the application base, which
    /// is what the record format checks every application transition
    /// against; that is the configuration the record extends, and it is
    /// not the machine's to move.
    fn follow_ballot(&mut self, ballot: coord_types::ids::Ballot) {
        let _ = ballot;
    }

    /// Stop admitting transitions of any ballot below `promised`, and
    /// report the queued ones refused because of it (design Section 4.8),
    /// so no barrier waits for ever on a transition that will never be
    /// journaled.
    ///
    /// Called when this replica promises a higher ballot, after its own
    /// promise row has been queued under that ballot. A coordinator with
    /// no journal and no queue has nothing to fence and reports nothing.
    fn fence(
        &mut self,
        promised: coord_types::ids::Ballot,
    ) -> Result<Vec<StorageEvent>, EngineError> {
        let _ = promised;
        Ok(Vec::new())
    }
}

/// The reference path: the projection is itself the durable record.
///
/// There is no journal, so the transition kind has nowhere to be
/// recorded and is dropped. That is not a loss of meaning here: without
/// a journal there is no separate authoritative record for the kind to
/// describe, and the batch's own ordering guard already carries what the
/// projection needs.
impl<E: coord_store_api::engine::LocalEngine> Persistence for crate::worker::StoreWorker<E> {
    type Reader = E::Reader;

    fn boot(&self) -> BootId {
        crate::worker::StoreWorker::boot(self)
    }

    fn application_base(&self) -> ApplyBase {
        crate::worker::StoreWorker::application_base(self)
    }

    fn reader(&self) -> GatedReader<Self::Reader> {
        crate::worker::StoreWorker::reader(self)
    }

    fn queued(&self) -> usize {
        crate::worker::StoreWorker::queued(self)
    }

    fn unmaterialized(&self) -> usize {
        // The projection is the record: there is nothing between them to
        // be owed.
        0
    }

    fn has_room(&self, batch: &PersistBatch) -> bool {
        crate::worker::StoreWorker::has_room(self, batch)
    }

    fn submit(&mut self, batch: PersistBatch, _kind: TransitionKind) -> Result<(), Refused> {
        crate::worker::StoreWorker::submit(self, batch).map_err(|e| match e {
            crate::worker::SubmitError::NotReady(state) => Refused::NotReady(format!("{state:?}")),
            crate::worker::SubmitError::QueueFull => Refused::QueueFull,
            other => Refused::Rejected(format!("{other:?}")),
        })
    }

    fn lower(&mut self) -> Result<Lowered, EngineError> {
        crate::worker::StoreWorker::flush(self).map(lowered_from_worker)
    }

    fn reconcile(&mut self) -> Result<Lowered, EngineError> {
        crate::worker::StoreWorker::reconcile(self).map(lowered_from_worker)
    }

    /// The projection is the record, so its snapshot is the whole story:
    /// there is no moment at which something is durable and not visible
    /// here, and therefore nothing a cut could add.
    fn recovered(
        &self,
        epoch: coord_types::ids::ConfigurationEpoch,
        budget: crate::views::ViewBudget,
    ) -> Result<crate::protocol::RecoveredProtocol, EngineError> {
        let gated = Persistence::reader(self).snapshot().map_err(|e| match e {
            crate::view::ViewError::Engine(e) => e,
            other => EngineError::new(
                coord_store_api::engine::ErrorClass::Busy,
                format!("no snapshot to recover from: {other:?}"),
            ),
        })?;
        crate::protocol::read_protocol(gated.view(), epoch, budget)
    }

    fn recovered_kept(
        &self,
        epoch: coord_types::ids::ConfigurationEpoch,
        budget: crate::views::ViewBudget,
        capacity: usize,
    ) -> Result<crate::protocol::RecoveredProtocol, EngineError> {
        let gated = Persistence::reader(self).snapshot().map_err(|e| match e {
            crate::view::ViewError::Engine(e) => e,
            other => EngineError::new(
                coord_store_api::engine::ErrorClass::Busy,
                format!("no snapshot to recover from: {other:?}"),
            ),
        })?;
        crate::protocol::read_protocol_kept(gated.view(), epoch, budget, capacity)
    }
}

fn lowered_from_worker(outcome: crate::worker::FlushOutcome) -> Lowered {
    Lowered {
        events: outcome.events,
        indeterminate: outcome.indeterminate,
    }
}

/// One domain's view of the journal-first coordinator.
///
/// [`JournaledStore`] serves several domains from one shared journal,
/// which is what lets a node hold many groups without a journal each.
/// The application path works on exactly one domain at a time, so it
/// sees this: the store, the domain it is applying to, and the ballot
/// the transitions it produces are bound to.
///
/// The ballot is held here rather than passed with each batch because it
/// is a property of the replica's current term, not of a batch: it
/// changes when the machine's ballot changes and not otherwise. Holding
/// a stale one is not silent -- the store fences on the promise it has
/// and refuses an obsolete ballot -- so the failure is a refusal rather
/// than a transition recorded under a term that has passed.
///
/// [`JournaledStore`]: crate::journaled::JournaledStore
pub struct JournaledDomain<
    J: coord_journal_api::JournalEngine,
    E: coord_store_api::engine::LocalEngine,
> {
    store: crate::journaled::JournaledStore<J, E>,
    domain: coord_types::ids::DomainId,
    ballot: coord_types::ids::Ballot,
}

impl<J: coord_journal_api::JournalEngine, E: coord_store_api::engine::LocalEngine>
    JournaledDomain<J, E>
{
    /// A view of `domain` in `store`, producing transitions at `ballot`.
    ///
    /// The domain must already be attached: attaching is where the
    /// projection's frontiers are checked against the journal's and where
    /// the suffix is replayed, and doing it implicitly here would let a
    /// caller serve a domain whose recovery had never been validated.
    pub fn new(
        store: crate::journaled::JournaledStore<J, E>,
        domain: coord_types::ids::DomainId,
        ballot: coord_types::ids::Ballot,
    ) -> Option<Self> {
        store.status(domain)?;
        Some(JournaledDomain {
            store,
            domain,
            ballot,
        })
    }

    /// The domain this view serves.
    pub const fn domain(&self) -> coord_types::ids::DomainId {
        self.domain
    }

    /// The ballot transitions are recorded under.
    pub const fn ballot(&self) -> coord_types::ids::Ballot {
        self.ballot
    }

    /// Record transitions under `ballot` from now on.
    pub const fn set_ballot(&mut self, ballot: coord_types::ids::Ballot) {
        self.ballot = ballot;
    }

    /// The shared store (diagnostics, maintenance, other domains).
    pub const fn store(&self) -> &crate::journaled::JournaledStore<J, E> {
        &self.store
    }

    /// The shared store, mutably.
    pub const fn store_mut(&mut self) -> &mut crate::journaled::JournaledStore<J, E> {
        &mut self.store
    }

    /// Give the store back.
    pub fn into_store(self) -> crate::journaled::JournaledStore<J, E> {
        self.store
    }
}

impl<J: coord_journal_api::JournalEngine, E: coord_store_api::engine::LocalEngine> Persistence
    for JournaledDomain<J, E>
{
    type Reader = E::Reader;

    fn boot(&self) -> BootId {
        self.store.boot()
    }

    fn application_base(&self) -> ApplyBase {
        self.store
            .application_base(self.domain)
            .expect("the domain is attached: checked at construction")
    }

    fn reader(&self) -> GatedReader<Self::Reader> {
        self.store
            .reader(self.domain)
            .expect("the domain is attached: checked at construction")
    }

    fn queued(&self) -> usize {
        self.store.queued(self.domain)
    }

    fn unmaterialized(&self) -> usize {
        self.store.unmaterialized(self.domain)
    }

    fn unmaterialized_bytes(&self) -> usize {
        self.store.unmaterialized_bytes(self.domain)
    }

    fn has_room(&self, batch: &PersistBatch) -> bool {
        self.store.has_room(self.domain, batch)
    }

    fn chains_applications(&self) -> bool {
        true
    }

    fn follow_ballot(&mut self, ballot: coord_types::ids::Ballot) {
        self.ballot = coord_types::ids::Ballot {
            epoch: self.application_base().configuration,
            ..ballot
        };
    }

    fn fence(
        &mut self,
        promised: coord_types::ids::Ballot,
    ) -> Result<Vec<StorageEvent>, EngineError> {
        // In the stamp's epoch, for the same reason `follow_ballot` uses
        // it: the fence is compared with the stamps, and a fence in the
        // machine's epoch would compare as incomparable with every one.
        let promised = coord_types::ids::Ballot {
            epoch: self.application_base().configuration,
            ..promised
        };
        self.store.fence(self.domain, promised).map_err(engine)
    }

    fn submit(&mut self, batch: PersistBatch, kind: TransitionKind) -> Result<(), Refused> {
        self.submit_with_facts(batch, kind, None)
    }

    fn submit_with_facts(
        &mut self,
        batch: PersistBatch,
        kind: TransitionKind,
        facts: Option<JournalFacts>,
    ) -> Result<(), Refused> {
        let submission = crate::journaled::Submission {
            domain: self.domain,
            ballot: self.ballot,
            kind,
            batch,
        };
        self.store
            .submit_with_facts(submission, facts)
            .map_err(|e| match e {
                // The plan was computed against a frontier that has moved.
                // Replanning is the answer, not retrying this batch: the
                // command would otherwise be applied at a position that
                // is no longer its own.
                crate::journaled::SubmitRefused::StaleBase { .. } => Refused::StaleBase,
                crate::journaled::SubmitRefused::QueueFull => Refused::QueueFull,
                crate::journaled::SubmitRefused::ObsoleteBallot { .. } => Refused::Fenced,
                crate::journaled::SubmitRefused::NotReady(status) => {
                    Refused::NotReady(format!("{status:?}"))
                }
                other => Refused::Rejected(format!("{other:?}")),
            })
    }

    fn lower(&mut self) -> Result<Lowered, EngineError> {
        self.store.flush().map(lowered_from_journal).map_err(engine)
    }

    fn journal(&mut self) -> Result<Lowered, EngineError> {
        self.store
            .append()
            .map(lowered_from_journal)
            .map_err(engine)
    }

    fn cost(&self) -> Option<StorageCost> {
        Some(StorageCost {
            lowering: self.store.cost(),
            journal_syncs: self.store.journal_syncs(),
        })
    }

    fn pipelined(&self) -> bool {
        self.store.pipelined()
    }

    fn appending(&self) -> bool {
        self.store.appending()
    }

    fn take_back(&mut self) -> Result<Lowered, EngineError> {
        self.store
            .take_back_append()
            .map(lowered_from_journal)
            .map_err(engine)
    }

    fn journal_pipelined(&self) -> bool {
        self.store.journal_pipelined()
    }

    fn finish_append(&mut self) -> Result<Lowered, EngineError> {
        self.store
            .finish_append()
            .map(lowered_from_journal)
            .map_err(engine)
    }

    fn hand_off(&mut self) -> Result<Lowered, EngineError> {
        self.store
            .hand_off()
            .map(lowered_from_journal)
            .map_err(engine)
    }

    fn finish_commit(&mut self) -> Result<(Lowered, usize), EngineError> {
        let report = self.store.finish_commit().map_err(engine)?;
        let taken = report.materialized;
        Ok((lowered_from_journal(report), taken))
    }

    fn drain(&mut self) -> Result<Lowered, EngineError> {
        self.store.drain().map(lowered_from_journal).map_err(engine)
    }

    fn request_durable_projection(&mut self) {
        self.store.request_durable_projection();
    }

    fn request_projection_commit(&mut self) {
        self.store.request_projection_commit();
    }

    fn request_projection_commit_for(&mut self, cause: crate::journaled::AskCause) {
        self.store.request_projection_commit_for(cause);
    }

    fn hold_executions(&mut self, on: bool) {
        self.store.hold_executions(on);
    }

    fn request_append(&mut self) {
        self.store.request_append();
    }

    fn append_due(&self) -> Option<std::time::Instant> {
        self.store.append_due()
    }

    fn append_held(&self) -> bool {
        self.store.append_held()
    }

    fn projection_commit_due(&self) -> Option<std::time::Instant> {
        self.store.projection_commit_due()
    }

    fn sync_projections(&mut self) -> Result<Lowered, EngineError> {
        self.store
            .sync_projections()
            .map(lowered_from_journal)
            .map_err(engine)
    }

    fn sync_idle_projections(&mut self) -> Result<(), EngineError> {
        self.store.sync_idle_projections().map_err(engine)
    }

    fn queue_maintenance(
        &mut self,
        updates: Vec<coord_core::effect::StoreUpdate>,
    ) -> Result<bool, EngineError> {
        self.store
            .queue_maintenance(self.domain, updates)
            .map(|()| true)
            .map_err(engine)
    }

    fn maintenance_out(&self) -> bool {
        self.store.maintenance_out(self.domain)
    }

    fn projection_volatile(&self) -> bool {
        self.store.projection_volatile(self.domain)
    }

    fn projection_durable(&self) -> Option<LocalJournalSeq> {
        match self.store.projection_profile() {
            crate::journaled::ProjectionProfile::Strict => None,
            crate::journaled::ProjectionProfile::Replay(_) => {
                self.store.projection_durable(self.domain)
            }
        }
    }

    fn materialized_through(&self) -> Result<coord_types::ids::ExecutionPosition, EngineError> {
        Ok(self
            .store
            .materialized_frontier(self.domain)
            .expect("the domain is attached: checked at construction")
            .execution_position)
    }

    fn reconcile(&mut self) -> Result<Lowered, EngineError> {
        self.store
            .reconcile(self.domain)
            .map(lowered_from_journal)
            .map_err(engine)
    }

    /// The authoritative cut, never the projection snapshot: the
    /// materialized state plus every obligation the journal already
    /// holds and the projection has not caught up with.
    fn recovered(
        &self,
        epoch: coord_types::ids::ConfigurationEpoch,
        budget: crate::views::ViewBudget,
    ) -> Result<crate::protocol::RecoveredProtocol, EngineError> {
        let cut = self.store.recovery_cut(self.domain).map_err(|e| {
            EngineError::new(
                coord_store_api::engine::ErrorClass::Corrupt,
                format!("no authoritative recovery cut: {e:?}"),
            )
        })?;
        crate::protocol::read_protocol(&cut, epoch, budget)
    }

    fn recovered_kept(
        &self,
        epoch: coord_types::ids::ConfigurationEpoch,
        budget: crate::views::ViewBudget,
        capacity: usize,
    ) -> Result<crate::protocol::RecoveredProtocol, EngineError> {
        let cut = self.store.recovery_cut(self.domain).map_err(|e| {
            EngineError::new(
                coord_store_api::engine::ErrorClass::Corrupt,
                format!("no authoritative recovery cut: {e:?}"),
            )
        })?;
        crate::protocol::read_protocol_kept(&cut, epoch, budget, capacity)
    }
}

/// What a coordinator's lowering has cost since it opened (task-d45).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageCost {
    /// Lowerings, journal appends and projection commits, as the store
    /// counted them.
    pub lowering: crate::journaled::LoweringCost,
    /// Synced writes as the journal counted them, or `None` when the
    /// journal does not count its own. More than the appends: mapping
    /// updates and compactions sync too.
    pub journal_syncs: Option<u64>,
}

fn lowered_from_journal(report: crate::journaled::FlushReport) -> Lowered {
    Lowered {
        events: report.events,
        indeterminate: report.indeterminate,
    }
}

fn engine(error: crate::journaled::JournaledError) -> EngineError {
    EngineError::new(
        coord_store_api::engine::ErrorClass::Io,
        format!("journal: {error:?}"),
    )
}
