//! Ordered application of learned commands through the common
//! materializer (task-24; design Sections 4.5, 17.4).
//!
//! The consensus machines decide *which* command executes next; the
//! [`Applier`] executes it deterministically: it rehashes the durable
//! payload against the command identity, admits the invocation through the
//! retry layer (a retained result is returned unchanged, never
//! re-executed), builds the authorized view at the established
//! predecessor, plans, applies the plan atomically with its retry binding,
//! and only after the durable commit publishes the revision's complete
//! event set to the watch hub. The outcome it reports is what the learner
//! seals into an `EstablishedResult`: nothing is established before the
//! application is irrevocable, and no watch event precedes it.

mod flights;

use coord_consensus::{AppliedOutcome, PayloadRecordV1};
use coord_core::capability::{AdmissionFacts, AdmissionPurpose};
use coord_core::outbox::BarrierAllocator;
use coord_state::{
    AdmissionReceiptV1, InternalCommand, PlanError, PlanLimits, RejectionReason,
    SESSION_RETRY_WINDOW, authorize_retained, decided_nothing_plan, plan, plan_internal,
    rejection_plan, rejection_plan_at,
};
use coord_store_api::engine::EngineError;
use coord_types::ids::{ExecutionPosition, KvRevision, NamespaceId};
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest};
use coord_types::{CommandId, RetryKey};

use std::sync::Arc;

use coord_core::effect::BarrierId;
use coord_core::event::StorageEvent;
use coord_state::KvEvent;
use coord_store_api::engine::{CollectionId, OrderedRead, RowPage, ScanRequest, SnapshotSource};

use self::flights::{Batches, Flights, lost};
use crate::authorizations::{AuthorizationCache, AuthorizationCacheStats};
use crate::cut::{CutOverlay, LayeredOverlay, RecoveryCut};
use crate::facts::puts_of;
use crate::facts::record::{self, Source};
use crate::lowering::ExecutionFrontier;
use crate::materialize::{
    ApplyOutcome, Pending, Submitted, land_prepared_sharing, prepare, submit_with_facts,
};
use crate::persistence::Persistence;
use crate::retry::{self, Admission, RetryBinding};
use crate::view::{GatedView, ViewError};
use crate::views::{
    ViewBudget, ViewBuildError, build_internal_view, build_view_under, load_authorization,
};
use crate::watch::{PublishError, WatchHub};

/// Whether `session` may still have the result `record` retained for
/// `request`, under the policy `view` holds now.
///
/// The one rule for a retained result, wherever it is handed out: at
/// execution, when an already-executed command is presented again, and at
/// a frontend that answers a retry from the durable record before
/// submitting anything. Losing a permission protects what it produced,
/// exactly as it would a fresh execution's.
///
/// At execution this decides a replicated result, so it is a function of
/// the replicated rows and nothing else (task-d95). A session whose
/// authorization is larger than the schema's view budget is refused, as
/// it is everywhere, since that is the same on every replica. A failure
/// to read this replica's own store, or a stored response that doesn't
/// decode, is not an answer: it is returned as an error, which stops a
/// voter at execution and leaves a frontend answering from consensus
/// instead. Turning it into `false` landed a `RetryUnauthorized` that a
/// replica without the fault would not produce.
pub fn retained_is_authorized<V: coord_store_api::engine::OrderedRead>(
    view: &V,
    session: &coord_types::ids::SessionId,
    request: &LogicalRequest,
    record: &crate::codecs::RetryRecordV1,
) -> Result<bool, EngineError> {
    let namespace = request.namespace;
    let auth = match load_authorization(view, namespace, session, ViewBudget::default()) {
        Ok(auth) => auth,
        Err(ViewBuildError::BudgetExceeded) => return Ok(false),
        Err(ViewBuildError::Engine(e)) => return Err(e),
    };
    let stored = postcard::from_bytes::<coord_state::Response>(&record.response).map_err(|_| {
        EngineError::new(
            coord_store_api::engine::ErrorClass::Corrupt,
            "a retained response does not decode",
        )
    })?;
    Ok(authorize_retained(&auth, &namespace, request, &stored.outcome).is_ok())
}

/// What `binding`'s acknowledgement retires and how it is admitted, read
/// from `view` row by row: [`retry::retirement`], then [`retry::admit`]
/// with that retirement. What a command's authorization context answers
/// ([`retry::retire_and_admit`]) when there is no context to answer from.
fn retire_and_admit_by_reads<V: coord_store_api::engine::OrderedRead>(
    view: &V,
    binding: &RetryBinding,
    ack_through: u64,
    authorize: impl FnOnce(&crate::codecs::RetryRecordV1) -> Result<bool, EngineError>,
) -> Result<(Option<retry::Retirement>, Admission), EngineError> {
    let retires = retry::retirement(view, &binding.retry_key, ack_through)?;
    let binding = RetryBinding {
        retires,
        ..binding.clone()
    };
    Ok((retires, retry::admit(view, &binding, authorize)?))
}

/// Why a command could not be applied.
#[derive(Debug)]
pub enum ApplyError {
    /// The payload does not decode to a canonical request.
    MalformedPayload,
    /// The payload rehashes to another identity.
    IdentityMismatch {
        /// Expected identity.
        expected: CommandId,
        /// Identity of the payload.
        actual: CommandId,
    },
    /// The invocation was not admitted (unknown/retired session, retired
    /// sequence, window, or a conflicting payload under the retry key).
    NotAdmitted(Admission),
    /// The view could not be built.
    View(ViewBuildError),
    /// The plan could not be produced.
    Plan(PlanError),
    /// Engine failure.
    Engine(EngineError),
    /// No durable view is available (ahead of completion or quarantined).
    Unavailable(ViewError),
    /// Replanning did not converge.
    Diverged,
    /// A durable revision could not be published to the watch hub.
    Publish(PublishError),
    /// A group's batches were definitely not journaled after the commands
    /// in it were reported applied (task-d47). Nothing of the group was
    /// released; the replica restarts from its journal.
    GroupLost,
    /// The applier was used after it reported [`ApplyError::GroupLost`].
    /// The lost group's commands took positions and revisions that no
    /// batch of this replica's will hold, so nothing more is planned,
    /// lowered or settled here: a command planned now would take them
    /// again, with results no other voter computed (#185, review
    /// 6861674000).
    AfterGroupLost,
    /// Within a group, the store has no room for the command's batch
    /// beside what is already queued (task-d47). Nothing was submitted or
    /// changed: the caller lowers the group and the queue, and applies the
    /// same command again.
    GroupFull,
}

impl From<EngineError> for ApplyError {
    fn from(e: EngineError) -> Self {
        ApplyError::Engine(e)
    }
}

impl From<ViewError> for ApplyError {
    fn from(e: ViewError) -> Self {
        ApplyError::Unavailable(e)
    }
}

/// The parts of an applied outcome a pending application already knows.
///
/// A command that has been planned and recorded knows what it did before
/// anyone can read it: the position it took, the revision it produced
/// and the digest of its exact result. Only the fact that it has
/// happened is still outstanding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppliedOutcomeParts {
    /// Execution position.
    pub position: coord_types::ids::ExecutionPosition,
    /// KV revision produced, if any.
    pub revision: Option<coord_types::ids::KvRevision>,
    /// Digest of the exact result bytes.
    pub result_digest: coord_types::identity::Digest32,
}

/// The application side of one replica.
///
/// `P` is where its batches become durable: [`StoreWorker`] on the
/// reference path, where the projection is itself the record, or
/// [`JournaledDomain`] on the journal-first one, where the record
/// reaches the shared journal before the projection. Planning,
/// admission, retry resolution and the watch hub are the same either
/// way, which is the point of the parameter: a second copy of them for
/// the journal would be a second copy to keep correct.
///
/// [`StoreWorker`]: crate::worker::StoreWorker
/// [`JournaledDomain`]: crate::persistence::JournaledDomain
pub struct Applier<P: Persistence> {
    store: P,
    alloc: BarrierAllocator,
    hub: WatchHub,
    /// Storage facts about batches that were not this applier's, met
    /// while it lowered or reconciled its own ([`Applier::take_foreign`]).
    /// Kept only once [`Applier::share_foreign`] says someone takes them.
    foreign: Vec<coord_core::event::StorageEvent>,
    sharing: bool,
    /// The commands applied since [`Applier::begin_group`] whose batches
    /// have not materialized yet (task-d47).
    group: Option<Group<Snapshot<P>>>,
    /// Groups handed to a pipelined store and not yet known to have
    /// materialized (task-d52), oldest first.
    inflight: Flights<InFlight>,
    /// The authorization contexts commands executed under, kept until a
    /// landing writes a row they read ([`crate::authorizations`]). In a
    /// cell because a command reads it while its planning view borrows
    /// the applier.
    authorizations: std::cell::RefCell<AuthorizationCache>,
    /// The position the projection was last seen committed through, by
    /// [`Applier::settle`] or a drain (task-d63).
    committed: Option<coord_types::ids::ExecutionPosition>,
    /// The position the projection had committed through when this
    /// applier opened it: what [`Applier::projected_through`] reports
    /// before any settle or drain has seen a commit (#320).
    opened: coord_types::ids::ExecutionPosition,
    /// Whether a group of this applier's was lost: met by the applier
    /// ([`ApplyError::GroupLost`]), or by a node's lowering and noted
    /// ([`Applier::note_journaled`]). Every use after it is refused
    /// ([`ApplyError::AfterGroupLost`]).
    lost: bool,
    /// Whether results go out as their commands execute
    /// ([`Applier::release_at_execution`]).
    release_at_execution: bool,
    /// Whether the journal gets what a command decided in place of its rows
    /// ([`Applier::journal_facts`]).
    journal_facts: bool,
    facts: FactsJournaled,
}

/// One command in so many that is journaled by its facts has its rows worked
/// out again on the spot, as a start would. In a debug build each has, whatever
/// the journal gets.
const FACTS_CHECKED: u64 = if cfg!(debug_assertions) { 1 } else { 64 };

/// The commands that an applier journaled by their facts
/// ([`Applier::journal_facts`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FactsJournaled {
    /// Records with facts in place of rows.
    pub records: u64,
    /// Commands whose rows were worked out again and compared.
    pub checked: u64,
    /// The first that came out otherwise. Records have rows from there on.
    pub mismatch_at: Option<ExecutionPosition>,
}

/// What a group handed off to a pipelined store's materializer (task-d52)
/// leaves here, beside its position and its batches ([`flights::Flight`]).
/// Their append may still be out when the group is handed off (task-d54),
/// so a lowering that takes it back later checks it for a lost batch. Once
/// all of them are reported `JournalDurable` (task-d63) the group's results
/// may be released, before its projection commit.
struct InFlight {
    /// The rows the group's own batches write.
    own: Arc<CutOverlay>,
    /// Watch publications owed once it has materialized, in order.
    publications: Vec<Publication>,
    /// Whether its results went out as its commands executed, so that a
    /// read may see them before the group is in the journal
    /// ([`Applier::release_at_execution`]).
    disclosed: bool,
}

/// Commands applied as one group: planned one after another, each over
/// what the ones before it wrote, and lowered together (task-d47).
struct Group<V> {
    /// On a pipelined store, the rows of the groups still in flight when
    /// it began, each group's own, oldest first (task-d52). A command
    /// planned in the group reads through them and then `own`, as layers:
    /// none is copied into another (#185, lead 17:43, the commit cadence).
    below: Vec<Arc<CutOverlay>>,
    /// Every row the group's own batches write, in order, a later write of
    /// a key winning (task-d52).
    own: Arc<CutOverlay>,
    /// The group's batches, and those not yet reported `JournalDurable`
    /// (task-d63): a flush may journal a staged group before it is handed
    /// off.
    batches: Batches,
    /// The application the group's last batch completes. The journal
    /// keeps the batches in order and the projection takes them in that
    /// order, so this one materialized means all of them did.
    last: Option<Pending>,
    /// Watch publications owed once the group has materialized, in order.
    publications: Vec<Publication>,
    /// It holds a command whose result waits for the group's journaling
    /// ([`Applier::withhold_group`]).
    withheld: bool,
    /// The projection's snapshot every command of the group is planned
    /// over, pinned by the first plan (task-d115): one read view a group,
    /// each table opened once in it, not one a command.
    ///
    /// A later snapshot would read the same. A plan reads only what
    /// applications write. While the group is open, those are its own
    /// batches and the groups in flight when it began, and `below` and
    /// `own` hold both. The groups in flight may commit meanwhile; a snapshot
    /// that holds them reads the same, as at [`Applier::begin_group`].
    /// Nothing else applies a command until the group is lowered or
    /// handed off, and that drops the snapshot.
    snapshot: std::cell::OnceCell<GatedView<V>>,
}

impl<V> Default for Group<V> {
    fn default() -> Self {
        Group {
            below: Vec::new(),
            own: Arc::default(),
            batches: Batches::new(),
            last: None,
            publications: Vec::new(),
            withheld: false,
            snapshot: std::cell::OnceCell::new(),
        }
    }
}

/// A watch publication held until its revision has materialized.
enum Publication {
    /// A revision this group produced, with its complete event set.
    Events {
        namespace: NamespaceId,
        revision: KvRevision,
        events: Vec<KvEvent>,
    },
    /// Every durable revision through this one, read back from storage.
    Through(KvRevision),
}

/// A snapshot of the projection `P` keeps, with the recovery map laid in
/// for the rows the journaled store keeps there (task-d117).
type Snapshot<P> =
    crate::recovery_map::WithRecovery<<<P as Persistence>::Reader as SnapshotSource>::View>;

/// What a command is planned against: the projection's snapshot, with a
/// group's own unmaterialized writes over it.
type PlanningView<'a, P> =
    GatedView<RecoveryCut<PlanningSnapshot<'a, Snapshot<P>>, LayeredOverlay>>;

/// What a read held at the barrier is planned against
/// ([`Applier::read_view`]): the projection's snapshot, with the rows of
/// the groups in flight above it that a release may disclose laid over it.
pub type ReadView<P> = GatedView<RecoveryCut<Snapshot<P>, LayeredOverlay>>;

/// The snapshot under a command's plan: its own outside a group, or the
/// one its group pinned (task-d115).
enum PlanningSnapshot<'a, V> {
    Own(V),
    Group(&'a V),
}

impl<V> PlanningSnapshot<'_, V> {
    const fn view(&self) -> &V {
        match self {
            PlanningSnapshot::Own(view) => view,
            PlanningSnapshot::Group(view) => view,
        }
    }
}

impl<V: OrderedRead> OrderedRead for PlanningSnapshot<'_, V> {
    fn get(&self, collection: CollectionId, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        self.view().get(collection, key)
    }

    fn scan_page(
        &self,
        collection: CollectionId,
        request: &ScanRequest,
    ) -> Result<RowPage, EngineError> {
        self.view().scan_page(collection, request)
    }
}

/// How many lowerings finishing a group may wait through (as
/// `materialize::complete` waits for one application).
const GROUP_LOWERINGS: usize = 64;

/// What [`Applier::land`] did with a plan.
enum Landed {
    /// Submitted, with what came of it.
    Outcome(ApplyOutcome),
    /// Not submitted: its batch can't be one journal record
    /// (`journaled::record_refusal`).
    TooLarge,
}

impl Landed {
    /// What came of landing a refusal. A refusal's batch always fits one
    /// record: no rows of state, a rejection's response, the executed row
    /// and a retirement of at most [`retry::MAX_RETIRE_PER_COMMAND`]
    /// sequences. One that didn't would be a codec's or a bound's mistake,
    /// so it stops the voter like any engine fault.
    fn refusal_fits(self) -> Result<ApplyOutcome, ApplyError> {
        match self {
            Landed::Outcome(outcome) => Ok(outcome),
            Landed::TooLarge => Err(ApplyError::Engine(EngineError::new(
                coord_store_api::engine::ErrorClass::Limit,
                "a refusal's batch exceeds one journal record",
            ))),
        }
    }
}

impl<P: Persistence> Applier<P> {
    /// An applier over an opened store; the watch hub starts at the
    /// durable KV revision.
    ///
    /// `alloc` is moved to the application's half of the barrier
    /// sequences ([`BarrierAllocator::for_application`]), so no barrier
    /// of this applier's is also one of the protocol machine's that
    /// shares its store and its boot.
    pub fn new(store: P, alloc: BarrierAllocator) -> Result<Self, EngineError> {
        let (published, floor, opened) = {
            let gated = store.reader().snapshot().map_err(|_| {
                EngineError::new(coord_store_api::engine::ErrorClass::Busy, "no durable view")
            })?;
            (
                crate::codecs::read_kv_revision(gated.view())?,
                crate::codecs::read_retention_floor(gated.view())?,
                gated.meta().frontier.execution_position,
            )
        };
        Ok(Applier {
            store,
            alloc: alloc.for_application(),
            hub: WatchHub::new(published, floor),
            foreign: Vec::new(),
            sharing: false,
            group: None,
            inflight: Flights::new(),
            committed: None,
            opened,
            authorizations: std::cell::RefCell::default(),
            lost: false,
            release_at_execution: false,
            journal_facts: false,
            facts: FactsJournaled::default(),
        })
    }

    /// Remember a lost group, met here or noted from a node's lowering.
    /// Every use after it is refused, and the authorization contexts are
    /// emptied: what the store took back may hold rows one was read over,
    /// and the cache does not rest on the refusal (#279's review, debt 2).
    fn mark_lost(&mut self) {
        self.lost = true;
        self.authorizations.get_mut().clear();
    }

    /// Refuse a use after a group was lost.
    const fn usable(&self) -> Result<(), ApplyError> {
        if self.lost {
            Err(ApplyError::AfterGroupLost)
        } else {
            Ok(())
        }
    }

    /// Whether a group of this applier's was lost. Its commands were
    /// reported applied and are not in the journal, so the applier plans,
    /// lowers and settles nothing more; the replica restarts from its
    /// journal.
    pub const fn lost(&self) -> bool {
        self.lost
    }

    /// Keep the storage facts about other batches for
    /// [`Applier::take_foreign`]. A node whose protocol machine shares
    /// this store calls it; an applier that stands alone (a tool, a
    /// test) does not, and keeps nothing it would never hand back.
    pub fn share_foreign(&mut self) {
        self.sharing = true;
    }

    /// The storage facts about other batches -- the protocol's votes,
    /// promises and adoptions -- that the store produced while this
    /// applier lowered or reconciled its own, in the order they came.
    ///
    /// Every one of them is owed to whoever submitted that batch. A
    /// lowering takes whatever is queued, and a reconcile settles
    /// whatever was uncertain, so the protocol's barriers become durable
    /// here as often as anywhere, and a send waiting on one that nobody
    /// was told of waits until a new ballot or a restart.
    pub fn take_foreign(&mut self) -> Vec<coord_core::event::StorageEvent> {
        let mut foreign = core::mem::take(&mut self.foreign);
        foreign.retain(|event| {
            !event
                .barrier()
                .is_some_and(|barrier| coord_core::outbox::is_application(&barrier))
        });
        foreign
    }

    /// Reconcile the store, keeping what it settles for other batches.
    ///
    /// A batch of the open group or of one in flight found definitely not
    /// journaled ends the applier: the commands it holds were already
    /// reported applied.
    fn reconcile(&mut self) -> Result<(), ApplyError> {
        let settled = self.settle_store()?;
        self.take_events(settled.events)
    }

    /// Note the storage facts that a call of the store's gave, hand on
    /// those about other batches, and refuse if a group was lost: the open
    /// one, or any in flight.
    fn take_events(&mut self, events: Vec<StorageEvent>) -> Result<(), ApplyError> {
        for event in &events {
            self.note_journaled(event);
        }
        if self.sharing {
            self.foreign.extend(events);
        }
        if self.lost {
            return Err(ApplyError::GroupLost);
        }
        Ok(())
    }

    /// Reconcile the store, emptying the authorization contexts first:
    /// what the store settles can take back writes a context was read
    /// over, so none is kept past an outcome that was unknown (#279's
    /// review, debt 2). Every reconcile the applier makes goes through
    /// here.
    fn settle_store(&mut self) -> Result<crate::persistence::Lowered, ApplyError> {
        self.authorizations.get_mut().clear();
        Ok(self.store.reconcile()?)
    }

    /// Apply the commands that follow as one group (task-d47), when the
    /// store can chain them ([`Persistence::chains_applications`]).
    ///
    /// Each is planned over the snapshot with the group's own writes laid
    /// over it, and submitted; [`Applier::apply`] returns its outcome
    /// without lowering anything. [`Applier::finish_group`] then lowers
    /// the group, one journal write and one projection transaction for
    /// all of it within the journal's group bounds, and only then
    /// publishes its revisions to watches. Until then nothing it applied
    /// is readable, and its caller must disclose none of it.
    ///
    /// Returns whether commands are now being grouped.
    pub fn begin_group(&mut self) -> bool {
        if self.group.is_none() && self.store.chains_applications() {
            // The projection may not hold the groups still in flight yet,
            // so a command planned now reads through their rows as well,
            // oldest first. A snapshot that already holds some of them
            // reads the same: those rows are the ones it holds, and every
            // later write is laid over them again. Each group's rows are
            // laid as they are, shared, not copied into one overlay.
            self.group = Some(Group {
                below: self
                    .inflight
                    .iter()
                    .map(|flight| Arc::clone(&flight.work.own))
                    .collect(),
                ..Group::default()
            });
        }
        self.group.is_some()
    }

    /// Whether a group is open ([`Applier::begin_group`]).
    pub const fn in_group(&self) -> bool {
        self.group.is_some()
    }

    /// Batches applied in the open group and not lowered yet.
    pub fn grouped(&self) -> usize {
        self.group
            .as_ref()
            .map_or(0, |group| group.batches.all().len())
    }

    /// Lower the open group until every batch in it has materialized, then
    /// publish its revisions to watches in order.
    ///
    /// A batch of the group definitely not journaled is
    /// [`ApplyError::GroupLost`]: its command was reported applied, so it
    /// cannot be planned again here. A batch journaled whose projection
    /// is still owed is not a failure; lowering goes on.
    pub fn finish_group(&mut self) -> Result<(), ApplyError> {
        self.usable()?;
        let Some(group) = self.group.as_mut() else {
            return Ok(());
        };
        // Nothing is planned over it any more, and the lowering below
        // moves the projection past it.
        group.snapshot.take();
        let last = group.last.as_ref().map(|last| last.position);
        // It stays open meanwhile, so what the lowering reports of it is
        // noted on it, as `hand_off_group` has it.
        let lowered = self.lower_group(last);
        let group = self.group.take().expect("open");
        lowered?;
        for publication in group.publications {
            match publication {
                Publication::Events {
                    namespace,
                    revision,
                    events,
                } => self.publish(namespace, revision, &events)?,
                Publication::Through(revision) => self.publish_through(revision)?,
            }
        }
        Ok(())
    }

    /// Lower the open group, whose last command is at `last`, and take back
    /// every group in flight.
    fn lower_group(
        &mut self,
        last: Option<coord_types::ids::ExecutionPosition>,
    ) -> Result<(), ApplyError> {
        if let Some(last) = last {
            let mut materialized = false;
            for _ in 0..GROUP_LOWERINGS {
                if self.materialized_position()? >= last {
                    materialized = true;
                    break;
                }
                let lowered = self.store.lower()?;
                let quiet = !lowered.indeterminate && lowered.events.is_empty();
                self.take_lowered(lowered)?;
                if quiet
                    && self.store.queued() == 0
                    && self.store.unmaterialized() == 0
                    && self.materialized_position()? < last
                {
                    return Err(ApplyError::Engine(EngineError::new(
                        coord_store_api::engine::ErrorClass::Corrupt,
                        "a group's last batch was neither materialized nor rejected",
                    )));
                }
            }
            if !materialized && self.materialized_position()? < last {
                return Err(ApplyError::Engine(EngineError::new(
                    coord_store_api::engine::ErrorClass::Busy,
                    "a group did not materialize within its bound",
                )));
            }
        }
        // Groups handed off before this one have materialized with it
        // (a pipelined store's lowering takes its commits back first), and
        // their revisions go out before this group's (task-d52).
        if self.inflight.len() > 0 {
            let drained = self.store.drain()?;
            self.take_lowered(drained)?;
            self.publish_materialized()?;
        }
        Ok(())
    }

    /// Whether the store's projection commits leave this thread
    /// (task-d52, [`Persistence::pipelined`]).
    pub fn pipelined(&self) -> bool {
        self.store.pipelined()
    }

    /// Groups handed off and not yet known to have materialized.
    pub fn in_flight(&self) -> usize {
        self.inflight.len()
    }

    /// Journal the open group and hand its projection commit to the
    /// pipelined store's materializer, without waiting for it (task-d52).
    ///
    /// Returns the execution position the group's commands are held to:
    /// the group's last command, or, for a group that submitted nothing,
    /// the last of the groups still in flight. `None` when nothing is
    /// owed. Their results may be disclosed once
    /// [`Applier::journaled_through`] reaches it (task-d63), and what else
    /// they led to once the projection has committed through it. Its
    /// watch publications are held to the commit, and go out from
    /// [`Applier::settle`].
    ///
    /// A store that is not pipelined materializes the group here, as
    /// [`Applier::finish_group`] does, and returns `None`.
    pub fn hand_off_group(
        &mut self,
    ) -> Result<Option<coord_types::ids::ExecutionPosition>, ApplyError> {
        self.usable()?;
        if !self.store.pipelined() {
            self.finish_group()?;
            return Ok(None);
        }
        let Some(open) = self.group.as_ref() else {
            return Ok(None);
        };
        let Some(position) = open.last.as_ref().map(|last| last.position) else {
            let mut group = self.group.take().expect("open");
            group.snapshot.take();
            // Nothing of its own to materialize; what it publishes may
            // still name a revision a group in flight wrote.
            if let Some((position, flight)) = self.inflight.last_mut() {
                // Its events wait for that group's commit (task-d86).
                if self.hub.open_watches() > 0
                    && group
                        .publications
                        .iter()
                        .any(|p| matches!(p, Publication::Events { .. }))
                {
                    self.store.request_projection_commit();
                }
                flight.publications.extend(group.publications);
                return Ok(Some(position));
            }
            self.publish_now(group.publications)?;
            return Ok(None);
        };
        // A flush journals a staged group with the protocol's batches;
        // a group closed between flushes is journaled here. One append
        // takes what fits a journal group, so this goes on until the
        // queue is empty or an append moves nothing. The group stays
        // open until it is in flight, so what these appends report of it
        // is noted on it (review of #163): taken first, it was in neither
        // place, kept every barrier unjournaled, and held every later
        // group's results to its own commit.
        let mut attempts = self.store.queued() + 1;
        while self.store.queued() > 0 && attempts > 0 {
            let before = self.store.queued();
            let journaled = self.store.journal()?;
            // The append this takes back may be an earlier group's.
            self.take_lowered(journaled)?;
            if self.store.queued() >= before {
                break;
            }
            attempts -= 1;
        }
        let mut group = self.group.take().expect("open");
        // Nothing is planned over its snapshot any more; the materializer
        // commits past it.
        group.snapshot.take();
        // A watch's events wait for their group's commit, so a group that
        // has some for an open watch is not held for a larger one
        // (task-d86).
        if self.hub.open_watches() > 0
            && group
                .publications
                .iter()
                .any(|p| matches!(p, Publication::Events { .. }))
        {
            self.store.request_projection_commit();
        }
        self.inflight.hand_off(
            position,
            group.batches,
            InFlight {
                own: group.own,
                publications: group.publications,
                disclosed: self.release_at_execution && !group.withheld,
            },
        );
        let handed = self.store.hand_off()?;
        self.take_lowered(handed)?;
        self.publish_materialized()?;
        Ok(Some(position))
    }

    /// Take back the projection commits a pipelined store's materializer
    /// has finished, without waiting, hand it the next, and publish the
    /// revisions of every group that has now materialized (task-d52).
    ///
    /// Returns the execution position the projection has committed:
    /// whatever was held to a position at or below it may go out.
    pub fn settle(&mut self) -> Result<coord_types::ids::ExecutionPosition, ApplyError> {
        self.usable()?;
        if self.store.pipelined() {
            let handed = self.store.hand_off()?;
            self.take_lowered(handed)?;
        }
        self.publish_materialized()
    }

    /// Wait for the projection commit out, if any, take it back, and hand
    /// the materializer what was journaled meanwhile, held for nothing
    /// larger. For a caller that owes the projection too much to go on: it
    /// waits for one commit, and not for the journal or for what that
    /// commit did not carry, as [`Applier::drain`] does. Returned with the
    /// position is how many records the projection took: with none, asking
    /// again gets no further.
    pub fn await_commit(
        &mut self,
    ) -> Result<(coord_types::ids::ExecutionPosition, usize), ApplyError> {
        self.usable()?;
        let mut taken = 0;
        if self.store.pipelined() {
            self.store.request_projection_commit();
            // One is out from here on, unless the store lends none.
            let handed = self.store.hand_off()?;
            self.take_lowered(handed)?;
            let (back, records) = self.store.finish_commit()?;
            taken = records;
            self.take_lowered(back)?;
            self.store.request_projection_commit();
            let handed = self.store.hand_off()?;
            self.take_lowered(handed)?;
        }
        Ok((self.publish_materialized()?, taken))
    }

    /// Wait until every group handed off has materialized (task-d52):
    /// the projection commit out is waited for, and what was journaled
    /// meanwhile is committed after it.
    pub fn drain(&mut self) -> Result<coord_types::ids::ExecutionPosition, ApplyError> {
        self.usable()?;
        if self.store.pipelined() {
            for _ in 0..GROUP_LOWERINGS {
                // A drain waits for every group, so none is held for a
                // larger commit (task-d86).
                self.store.request_projection_commit();
                let drained = self.store.drain()?;
                self.take_lowered(drained)?;
                // A group handed off while an append was out is still
                // queued (task-d54): it is journaled before it can
                // materialize.
                if self.store.queued() > 0 {
                    let journaled = self.store.journal()?;
                    self.take_lowered(journaled)?;
                    continue;
                }
                if self.store.unmaterialized() == 0 {
                    break;
                }
                let handed = self.store.hand_off()?;
                self.take_lowered(handed)?;
            }
        }
        let through = self.publish_materialized()?;
        if let Some(flight) = self.inflight.iter().next() {
            return Err(ApplyError::Engine(EngineError::new(
                coord_store_api::engine::ErrorClass::Busy,
                format!(
                    "a group handed off at position {:?} did not materialize while draining",
                    flight.position()
                ),
            )));
        }
        Ok(through)
    }

    /// Note a storage fact about one of this applier's batches, met by a
    /// lowering this applier did not run: a node's flush journals a staged
    /// group with the protocol's batches, and an append out on the
    /// appender's thread is taken back by the node (task-d54).
    /// `JournalDurable` is read (task-d63), and so is a batch of an open
    /// or in-flight group definitely not journaled: the group is lost, met
    /// where the node lowers, and the applier refuses to be used from
    /// here on as if it had met the loss itself (#185, review 6861674000,
    /// item 2).
    pub fn note_journaled(&mut self, event: &StorageEvent) {
        if self
            .group
            .as_ref()
            .is_some_and(|group| lost(event, group.batches.all()))
            || self.inflight.lose(event)
        {
            self.mark_lost();
            return;
        }
        if let Some(group) = self.group.as_mut() {
            group.batches.note(event);
        }
        self.inflight.note(event);
    }

    /// The execution position the committed projection is known to reach:
    /// the furthest a settle or a drain has seen it commit, or where it
    /// stood when this applier opened it (#320). A read of the store
    /// (not of [`Applier::read_view`]) sees at least this much, since the
    /// projection only moves forward under one applier. It lags
    /// [`Applier::journaled_through`].
    pub fn projected_through(&self) -> coord_types::ids::ExecutionPosition {
        self.committed
            .map_or(self.opened, |seen| seen.max(self.opened))
    }

    /// The execution position through which every group handed off is in
    /// the journal (task-d63): the projection's committed position, or
    /// further, through the groups in flight, oldest first, whose every
    /// batch was reported `JournalDurable`. A group's results may be
    /// released once it is here, without waiting for its projection
    /// commit (design Section 4.5); its watch publications, and every
    /// other effect, still wait for the commit. `None` when nothing has
    /// been seen committed or journaled.
    pub fn journaled_through(&self) -> Option<coord_types::ids::ExecutionPosition> {
        self.inflight.journaled(self.committed).1
    }

    /// Whether the domain releases a result as its command executes
    /// (task-d90, `ReleaseAtExecution`), not once its group is in the
    /// journal. Then a group handed off from here on may be read from its
    /// hand-off ([`Applier::read_view`]), and its append may wait for one
    /// that something waits on ([`crate::journaled::AppendHold`]).
    ///
    /// What executed before the switch keeps the rule it executed under:
    /// its results wait for its group. So a group open now is kept from
    /// reads too, and nothing queued is held.
    pub fn release_at_execution(&mut self, on: bool) {
        self.release_at_execution = on;
        self.store.hold_executions(on);
        if on {
            self.withhold_group();
            self.store.request_append();
        }
    }

    /// The open group holds a command whose result waits for the group to
    /// be in the journal, although the domain releases at execution (one
    /// the node held unexecuted when the rule was switched on): so does
    /// every read of the group.
    pub fn withhold_group(&mut self) {
        if let Some(group) = self.group.as_mut() {
            group.withheld = true;
            self.store.request_append();
        }
    }

    /// How many of the oldest groups in flight a read may see, if the
    /// projection has committed through `committed`, and the position they
    /// reach: those in the journal, and past them those whose results
    /// went out at execution.
    fn readable(
        &self,
        committed: Option<coord_types::ids::ExecutionPosition>,
    ) -> (usize, Option<coord_types::ids::ExecutionPosition>) {
        let (mut readable, mut through) = self.inflight.journaled(committed);
        for flight in self.inflight.iter().skip(readable) {
            if !flight.work.disclosed {
                break;
            }
            readable += 1;
            through = through.max(Some(flight.position()));
        }
        (readable, through)
    }

    /// The execution position [`Applier::read_view`] reaches:
    /// [`Applier::journaled_through`], or further where results are
    /// released at execution.
    pub fn readable_through(&self) -> Option<coord_types::ids::ExecutionPosition> {
        self.readable(self.committed).1
    }

    /// The view a read held at the barrier is planned against (#185,
    /// lead 17:43), at the execution position it reaches: the
    /// projection's snapshot, with the rows of the groups in flight above
    /// its frontier laid over it, oldest first, as far as their results
    /// may be released.
    ///
    /// - **What it shows** is what a release may already disclose (design
    ///   Section 4.5): executed, decided commands whose outcome is in the
    ///   journal ([`Applier::journaled_through`]), or, where the domain
    ///   releases at execution, those handed off since it does
    ///   ([`Applier::release_at_execution`]). A read served over it
    ///   discloses nothing a release has not, and rests on what one does:
    ///   there, on recovery reproducing the decision (task-d90), not on
    ///   this voter's journal.
    /// - **What it reads** is what a command planned at that position
    ///   reads: the same snapshot and the same rows laid over it, as
    ///   [`Applier::begin_group`] lays them. So the read is answered as
    ///   the ordered path would answer it there, without waiting for the
    ///   projection to commit those groups, and without asking it to.
    /// - **Only groups above the snapshot's frontier are laid.** One the
    ///   snapshot holds is read from it; laying it again under a later
    ///   group the snapshot holds too would hide that group's rows. A
    ///   group the snapshot holds in part is laid whole, and its rows
    ///   are a superset of that part.
    /// - **The open group is never laid:** it is not in flight until it
    ///   is handed off, so a read whose index falls in it waits for that.
    ///
    /// Without a pipelined store nothing is ever in flight, and this is
    /// the projection's snapshot as it is.
    ///
    /// **Refused once a group was lost** ([`ApplyError::AfterGroupLost`]):
    /// the groups in flight behind it will never be journaled, so none of
    /// them may be read, and neither may a barrier the gate reads from
    /// this view.
    pub fn read_view(&self) -> Result<ReadView<P>, ApplyError> {
        self.usable()?;
        let (view, meta, gate) = self.store.reader().snapshot()?.into_parts();
        let committed = meta.frontier.execution_position;
        let (readable, through) = self.readable(Some(committed));
        let mut overlay = LayeredOverlay::default();
        for flight in self.inflight.iter().take(readable) {
            if flight.position() > committed {
                overlay.push(Arc::clone(&flight.work.own));
            }
        }
        let mut reaches = meta;
        reaches.frontier.execution_position = through.unwrap_or(committed);
        let snapshot = GatedView::with_gate(view, meta, gate.clone());
        Ok(GatedView::with_gate(
            RecoveryCut::new(snapshot, overlay, meta.stamp.journal_seq()),
            reaches,
            gate,
        ))
    }

    /// Publish the revisions of the groups in flight that the projection
    /// has now committed, oldest first, and forget those groups. Returns
    /// the position it has committed through.
    fn publish_materialized(&mut self) -> Result<coord_types::ids::ExecutionPosition, ApplyError> {
        let through = self.store.materialized_through()?;
        self.committed = Some(self.committed.map_or(through, |seen| seen.max(through)));
        while let Some(flight) = self.inflight.land(through) {
            self.publish_now(flight.publications)?;
        }
        Ok(through)
    }

    /// Take what a lowering reports ([`Applier::take_events`]), and settle
    /// an outcome in doubt.
    fn take_lowered(&mut self, lowered: crate::persistence::Lowered) -> Result<(), ApplyError> {
        self.take_events(lowered.events)?;
        if lowered.indeterminate {
            self.reconcile()?;
        }
        Ok(())
    }

    /// Publish revisions that have materialized, in order.
    fn publish_now(&mut self, publications: Vec<Publication>) -> Result<(), ApplyError> {
        for publication in publications {
            match publication {
                Publication::Events {
                    namespace,
                    revision,
                    events,
                } => self.publish_to_hub(namespace, revision, &events)?,
                Publication::Through(revision) => self.publish_stored_through(revision)?,
            }
        }
        Ok(())
    }

    /// The execution position the projection has materialized through.
    fn materialized_position(&self) -> Result<coord_types::ids::ExecutionPosition, ApplyError> {
        Ok(self
            .store
            .reader()
            .snapshot()?
            .meta()
            .frontier
            .execution_position)
    }

    /// The view a command is planned against. Outside a group, a
    /// snapshot of the projection of its own. Within one, the snapshot the
    /// group pinned with the group's writes over it, at the frontier the
    /// group has reached, so the plan's base is the queued frontier the
    /// store will check.
    fn planning_view(&self) -> Result<PlanningView<'_, P>, ApplyError> {
        let Some(group) = &self.group else {
            let (view, meta, gate) = self.store.reader().snapshot()?.into_parts();
            let durable = meta.stamp.journal_seq();
            let snapshot = GatedView::with_gate(PlanningSnapshot::Own(view), meta, gate.clone());
            return Ok(GatedView::with_gate(
                RecoveryCut::new(snapshot, LayeredOverlay::default(), durable),
                meta,
                gate,
            ));
        };
        if group.snapshot.get().is_none() {
            let pinned = self.store.reader().snapshot()?;
            let _ = group.snapshot.set(pinned);
        }
        let pinned = group.snapshot.get().expect("pinned above");
        let snapshot_meta = *pinned.meta();
        let gate = pinned.gate().cloned();
        let mut meta = snapshot_meta;
        let base = self.store.application_base();
        meta.frontier = ExecutionFrontier {
            configuration: base.configuration,
            execution_position: base.execution_position,
        };
        let snapshot = GatedView::with_gate(
            PlanningSnapshot::Group(pinned.view()),
            snapshot_meta,
            gate.clone(),
        );
        Ok(GatedView::with_gate(
            RecoveryCut::new(
                snapshot,
                LayeredOverlay::new(
                    group
                        .below
                        .iter()
                        .cloned()
                        .chain(std::iter::once(Arc::clone(&group.own))),
                ),
                snapshot_meta.stamp.journal_seq(),
            ),
            meta,
            gate,
        ))
    }

    /// Make `plan` durable as its own batch, or, within a group, submit it
    /// and add it to the group. `source` is its command's. `refused` is the
    /// command a refusal records as executed
    /// ([`crate::materialize::apply_refused_plan`]).
    ///
    /// A batch that can't be one journal record is not submitted:
    /// [`Landed::TooLarge`] says so, and the caller lands the command's
    /// refusal instead ([`Applier::land_or_refuse`]). The measure is the
    /// batch's own (`journaled::record_refusal`), so every voter reaches
    /// it for the same command, whatever its store and role.
    fn land(
        &mut self,
        barrier: BarrierId,
        namespace: NamespaceId,
        plan: &coord_state::ApplyPlan,
        source: &Source<'_>,
        binding: Option<&RetryBinding>,
        refused: Option<&CommandId>,
    ) -> Result<Landed, ApplyError> {
        let (mut batch, kind, pending) = prepare(barrier, namespace, plan, binding)?;
        if let Some(command) = refused {
            batch.updates.push(crate::retry::executed_update(
                command,
                plan.position,
                plan.revision,
                pending.result_digest,
            )?);
        }
        if crate::journaled::record_refusal(&batch).is_some() {
            return Ok(Landed::TooLarge);
        }
        let mut facts = match refused.or(binding.map(|b| &b.command_id)) {
            Some(command) if self.facts_are_made() => {
                record::of(*command, plan, &source.puts, binding, &batch.updates)
            }
            _ => None,
        };
        // Of a command that wrote, the versions it replaced are needed too.
        let known = plan.events.is_empty() || source.replaced.is_some();
        if let Some(made) = &facts
            && known
            && self.facts_are_checked()
        {
            self.facts.checked += u64::from(self.journal_facts);
            let (digest, rows) = (pending.result_digest, &batch.updates);
            if !made.give_back(plan, digest, namespace, source, binding, rows) {
                assert!(self.journal_facts, "the facts of {plan:?}");
                // A start would stop here. What is wrong may be so for other
                // commands as well, so none gets facts from here on.
                self.facts.mismatch_at = Some(plan.position);
                self.journal_facts = false;
            }
        }
        if !self.journal_facts {
            facts = None;
        }
        let by_facts = u64::from(facts.is_some());
        // Before the plan lands, so that whatever its outcome no context
        // read before a write of its rows is used after it.
        self.authorizations.get_mut().landing(&plan.mutations);
        if self.group.is_none() {
            let others = self.sharing.then_some(&mut self.foreign);
            let store = &mut self.store;
            let outcome = land_prepared_sharing(store, batch, kind, facts, &pending, others)?;
            if matches!(outcome, ApplyOutcome::Applied(_)) {
                self.facts.records += by_facts;
            }
            return Ok(Landed::Outcome(outcome));
        }
        // A group's batches stay queued until it is lowered, so the queue
        // can fill -- in bytes as well as in batches -- before the group's
        // count does. Refused as full, the batch would fail the voter; the
        // caller lowers instead and comes back. With nothing queued and
        // nothing grouped, lowering would free nothing, and the submission
        // below reports what is wrong.
        let lowerable =
            self.group.as_ref().is_some_and(|g| g.last.is_some()) || self.store.queued() > 0;
        if lowerable && !self.store.has_room(&batch) {
            return Err(ApplyError::GroupFull);
        }
        let updates = batch.updates.clone();
        Ok(Landed::Outcome(
            match submit_with_facts(&mut self.store, batch, kind, facts)? {
                Submitted::Accepted => {
                    let group = self.group.as_mut().expect("checked above");
                    Arc::make_mut(&mut group.own).extend_owned(updates);
                    group.batches.submit(barrier);
                    group.last = Some(pending);
                    self.facts.records += by_facts;
                    ApplyOutcome::Applied(Vec::new())
                }
                Submitted::Replan => ApplyOutcome::Replan,
                Submitted::Indeterminate => ApplyOutcome::Indeterminate,
            },
        ))
    }

    /// [`Applier::land`] `planned`, or, when its batch can't be one journal
    /// record, its refusal as [`RejectionReason::TooManyEvents`] at the
    /// same position: the plan that landed, and how.
    ///
    /// Without this a command too large for one record was refused by the
    /// journal on submit, which `apply_bound` returned as an engine error:
    /// the voter stopped on it, every voter stopped on the same command,
    /// and replay reached it again. The refusal is a replicated result
    /// instead, measured from the batch alone, so every voter makes it.
    fn land_or_refuse(
        &mut self,
        barrier: BarrierId,
        namespace: NamespaceId,
        planned: coord_state::ApplyPlan,
        source: &Source<'_>,
        binding: Option<&RetryBinding>,
    ) -> Result<(coord_state::ApplyPlan, ApplyOutcome), ApplyError> {
        if let Landed::Outcome(outcome) =
            self.land(barrier, namespace, &planned, source, binding, None)?
        {
            return Ok((planned, outcome));
        }
        // The planning view the oversized plan was built on: nothing was
        // submitted since, so its revision is the plan's base revision.
        let revision = {
            let gated = self.planning_view()?;
            crate::codecs::read_kv_revision(gated.view())?
        };
        let refusal = rejection_plan_at(planned.base, revision, RejectionReason::TooManyEvents)
            .map_err(ApplyError::Plan)?;
        // The barrier was never submitted, so the refusal may take it.
        let outcome = self
            .land(
                barrier,
                namespace,
                &refusal,
                &Source::default(),
                binding,
                None,
            )?
            .refusal_fits()?;
        Ok((refusal, outcome))
    }

    /// Announce `revision`'s complete event set to watches, once it is
    /// durable: now, or within a group once the group has materialized.
    fn publish(
        &mut self,
        namespace: NamespaceId,
        revision: KvRevision,
        events: &[KvEvent],
    ) -> Result<(), ApplyError> {
        let publication = Publication::Events {
            namespace,
            revision,
            events: events.to_vec(),
        };
        if let Some(group) = self.group.as_mut() {
            group.publications.push(publication);
            return Ok(());
        }
        // Behind a group in flight, whose revisions come first (task-d52).
        if let Some((_, flight)) = self.inflight.last_mut() {
            flight.publications.push(publication);
            return Ok(());
        }
        self.publish_to_hub(namespace, revision, events)
    }

    /// Announce a materialized revision to watches now.
    fn publish_to_hub(
        &mut self,
        namespace: NamespaceId,
        revision: KvRevision,
        events: &[KvEvent],
    ) -> Result<(), ApplyError> {
        match self.hub.publish(namespace, revision, events) {
            Ok(()) => Ok(()),
            // The hub is behind, because an earlier revision was
            // established by reconciliation rather than by this path.
            // Replay the durable events of everything it missed; a gap is
            // never left behind, since every later publication would be
            // refused.
            Err(PublishError::Gap { .. }) => self.publish_stored_through(revision),
            Err(e) => Err(ApplyError::Publish(e)),
        }
    }

    /// How the authorization contexts kept between commands have been
    /// used ([`crate::authorizations`]).
    pub fn authorization_cache(&self) -> AuthorizationCacheStats {
        self.authorizations.borrow().stats()
    }

    /// Drop the authorization contexts kept between commands: what a
    /// write of a session or policy row around the applier, through
    /// [`Applier::store_mut`], calls before the next command. The
    /// applier's own landings need not.
    pub fn forget_authorizations(&mut self) {
        self.authorizations.get_mut().clear();
    }

    /// Journal what each command decided in place of the rows it wrote, where
    /// it can be (TIP-0003, phase F7). Off until told. One command in 64 has
    /// its rows worked out again on the spot, and the first that come out
    /// otherwise turn this off again.
    ///
    /// Compaction waits for an image of such records, so this is for a store
    /// that takes images.
    pub const fn journal_facts(&mut self, on: bool) {
        self.journal_facts = on;
    }

    /// Whether a command's facts are made: to journal them, and in a debug build
    /// to compare what they give back in any case.
    const fn facts_are_made(&self) -> bool {
        self.journal_facts || cfg!(debug_assertions)
    }

    /// Whether the next command that has facts is one of those that are worked
    /// out again. The first is, so that a mistake shows at once.
    const fn facts_are_checked(&self) -> bool {
        self.facts.records.is_multiple_of(FACTS_CHECKED)
    }

    /// What was journaled by facts since this applier was made.
    pub const fn facts_journaled(&self) -> FactsJournaled {
        self.facts
    }

    /// The watch hub fed by this applier.
    pub const fn hub(&self) -> &WatchHub {
        &self.hub
    }

    /// Where its batches become durable.
    pub const fn store(&self) -> &P {
        &self.store
    }

    /// The same, mutably (administration batches). A batch written
    /// through it that writes a session or policy row is followed by
    /// [`Applier::forget_authorizations`] before the next command.
    pub const fn store_mut(&mut self) -> &mut P {
        &mut self.store
    }

    /// Give the store back; this boot's application side ends.
    ///
    /// The watch hub goes with it. A hub belongs to one boot's view of
    /// the applied revision, and handing it to the next boot would let a
    /// subscriber carry a position across a recovery that may not have
    /// reached the same place.
    pub fn into_store(self) -> P {
        self.store
    }

    /// The barrier allocator.
    pub const fn alloc(&mut self) -> &mut BarrierAllocator {
        &mut self.alloc
    }

    /// Apply `command` from its durable payload.
    pub fn apply(
        &mut self,
        command: CommandId,
        payload: &PayloadRecordV1,
    ) -> Result<AppliedOutcome, ApplyError> {
        self.usable()?;
        // Outside a group a command is planned over the projection alone,
        // so whatever a pipelined store still has in flight lands first.
        if self.group.is_none() && self.inflight.len() > 0 {
            self.drain()?;
        }
        let request: LogicalRequest =
            postcard::from_bytes(&payload.logical).map_err(|_| ApplyError::MalformedPayload)?;
        let actual = CommandId::derive(&payload.retry_key, &request)
            .map_err(|_| ApplyError::MalformedPayload)?;
        if actual != command {
            return Err(ApplyError::IdentityMismatch {
                expected: command,
                actual,
            });
        }
        let binding = RetryBinding {
            retry_key: payload.retry_key,
            command_id: command,
            // Resolved per attempt against the view the attempt plans
            // against, in `apply_bound`. Nothing is retired for a
            // command the frontend originated.
            retires: None,
        };
        // Which planner runs is decided by the admission the command was
        // *accepted* under, never by the operation alone.
        //
        // The operation is the caller's; the admission is the
        // verifier's, bound into the accepted command and recovered here
        // from its own durable record. Reading the operation first and
        // trusting it to say "this creates a session" would let a
        // payload select the path that reads a principal. Reading the
        // admission first means an establishing receipt authorizes
        // exactly one action, and that action exists for nothing else.
        match (&request.operation, payload.admission) {
            (CanonicalOperation::ConsumeAdmission, Some(facts))
                if facts.purpose() == AdmissionPurpose::Establish =>
            {
                self.apply_establishment(&request, &binding, &facts)
            }
            // An establishing admission with any other operation, and
            // the establishing operation under anything else: neither
            // authorizes the other.
            (CanonicalOperation::ConsumeAdmission, _) => self.apply_refusal(
                command,
                request.namespace,
                RejectionReason::AdmissionMismatch,
            ),
            // A service operation, accepted with no admission because
            // no verifier admitted one: this is a voter's own proposal,
            // and it is the only kind of command that arrives without a
            // receipt. Every collector submission carries one, so a
            // caller naming one of these falls through to the arm below
            // and is refused whatever its session may do.
            (operation, None) if Self::is_service_operation(operation) => {
                let internal = coord_state::service_command(&request).expect("a service operation");
                self.apply_internal(request.namespace, &internal, &binding)
            }
            (operation, Some(_)) if Self::is_service_operation(operation) => self.apply_refusal(
                command,
                request.namespace,
                RejectionReason::AdmissionMismatch,
            ),
            (_, Some(facts)) if facts.purpose() == AdmissionPurpose::Establish => self
                .apply_refusal(
                    command,
                    request.namespace,
                    RejectionReason::AdmissionMismatch,
                ),
            // An ordinary submission. The receipt attests that the caller
            // is bound to the session the retry key names; a receipt
            // naming another session admits nothing under this one.
            (_, Some(facts)) if facts.attested.session != payload.retry_key.session_id => self
                .apply_refusal(
                    command,
                    request.namespace,
                    RejectionReason::AdmissionMismatch,
                ),
            _ => self.apply_bound(&request, &binding, payload.ack_through),
        }
    }

    /// Whether `operation` is one of the service's own.
    ///
    /// Named here rather than derived from `service_command`, because
    /// the dispatch has to answer it for an operation alone, before it
    /// decides which planner runs.
    fn is_service_operation(operation: &CanonicalOperation) -> bool {
        matches!(
            operation,
            CanonicalOperation::EstablishLeaseAuthority { .. }
                | CanonicalOperation::ExpireLease { .. }
                | CanonicalOperation::RetireSession { .. }
                | CanonicalOperation::EndConfiguration { .. }
        )
    }

    /// Create the session an accepted establishment receipt attests.
    ///
    /// This is the whole of session establishment: consuming the
    /// receipt, writing the session row and binding the outcome to the
    /// retry key happen in one batch, so a crash leaves either all of it
    /// or none of it, and the caller's credential is released only after
    /// that batch is durable.
    ///
    /// Nothing here consults a clock. The credential deadline the
    /// receipt carries was checked once, at admission; a replica
    /// applying the command -- now, or on a replay years later --
    /// decides only what current replicated policy says, which is what
    /// [`plan_internal`] rechecks.
    fn apply_establishment(
        &mut self,
        request: &LogicalRequest,
        binding: &RetryBinding,
        facts: &AdmissionFacts,
    ) -> Result<AppliedOutcome, ApplyError> {
        let namespace = request.namespace;
        // The receipt names the session it creates and the retry key
        // names the session its record belongs to. They must be the same
        // session, or the command would establish one identity while
        // recording its outcome under another.
        let Some(receipt) = AdmissionReceiptV1::of(facts) else {
            return self.apply_refusal(
                binding.command_id,
                namespace,
                RejectionReason::AdmissionMismatch,
            );
        };
        if receipt.session != binding.retry_key.session_id {
            return self.apply_refusal(
                binding.command_id,
                namespace,
                RejectionReason::AdmissionMismatch,
            );
        }
        let internal = InternalCommand::ConsumeAdmission {
            namespace,
            receipt,
            // Login grants are consumed by the exchange that issues the
            // credential, not by the binding that presents it.
            code: None,
            refresh_family: None,
            window: SESSION_RETRY_WINDOW,
        };
        self.apply_internal(namespace, &internal, binding)
    }

    /// Execute one internal command: the service's own transition,
    /// planned against replicated state and bound to its invocation.
    ///
    /// The ordinary admission path cannot answer for one of these. It
    /// asks a session whether the command may run, and an internal
    /// command has no session -- it is the service's, admitted by
    /// nobody, and what decides whether it changes anything is the
    /// planner rechecking every condition it carries against current
    /// replicated state. So a redelivery is resolved from the retry
    /// record directly, and everything else is the same batch an
    /// ordinary command gets: outcome, retry binding and state in one.
    fn apply_internal(
        &mut self,
        namespace: NamespaceId,
        internal: &InternalCommand,
        binding: &RetryBinding,
    ) -> Result<AppliedOutcome, ApplyError> {
        for _ in 0..8 {
            let gated = self.planning_view()?;
            match retry::lookup(gated.view(), &binding.retry_key)? {
                Some(record) if record.command_id == binding.command_id => {
                    drop(gated);
                    if let Some(revision) = record.revision {
                        self.publish_through(revision)?;
                    }
                    return Ok(AppliedOutcome {
                        position: record.position,
                        revision: record.revision,
                        result_digest: record.result_digest,
                        response: record.response.clone(),
                    });
                }
                Some(_) => {
                    drop(gated);
                    return self.apply_refusal(
                        binding.command_id,
                        namespace,
                        RejectionReason::RetryConflict,
                    );
                }
                None => {}
            }
            let planned = match build_internal_view(&gated, internal, ViewBudget::SCHEMA) {
                Ok(view) => match plan_internal(internal, &view, &PlanLimits::default()) {
                    Ok(planned) => planned,
                    Err(e) => match e.terminal() {
                        Some(reason) => rejection_plan(&view, reason).map_err(ApplyError::Plan)?,
                        None => return Err(ApplyError::Plan(e)),
                    },
                },
                Err(ViewBuildError::BudgetExceeded) => rejection_plan_at(
                    self.store.application_base(),
                    crate::codecs::read_kv_revision(gated.view())?,
                    RejectionReason::ViewTooLarge,
                )
                .map_err(ApplyError::Plan)?,
                Err(e) => return Err(ApplyError::View(e)),
            };
            drop(gated);
            let barrier = self.alloc.allocate();
            // The retry binding rides in the same batch as whatever the
            // command changed -- a session row and a consumed receipt,
            // an authority epoch, a deleted key -- so the outcome is
            // recoverable exactly when the change is.
            let (planned, landed) = self.land_or_refuse(
                barrier,
                namespace,
                planned,
                &Source::default(),
                Some(binding),
            )?;
            match landed {
                ApplyOutcome::Applied(_) => {
                    let response = postcard::to_allocvec(&planned.response)
                        .map_err(|_| ApplyError::MalformedPayload)?;
                    return Ok(AppliedOutcome {
                        position: planned.position,
                        revision: planned.revision,
                        result_digest: retry::result_digest(&response),
                        response,
                    });
                }
                ApplyOutcome::Replan => continue,
                ApplyOutcome::Indeterminate => {
                    self.reconcile()?;
                }
            }
        }
        Err(ApplyError::Diverged)
    }

    /// Execute `command`, decided as nothing (task-d121), as its canonical
    /// refusal: it takes its position, records that `command` executed
    /// with [`retry::decided_nothing_digest`] as its result, records
    /// nothing under a retry key, and changes nothing else. There is no
    /// payload: consensus decided the slot without one, so nothing here
    /// reads a request, a namespace or the state.
    pub fn apply_nothing(&mut self, command: CommandId) -> Result<AppliedOutcome, ApplyError> {
        self.usable()?;
        if self.group.is_none() && self.inflight.len() > 0 {
            self.drain()?;
        }
        // No mutation, so no key is written under it.
        const UNUSED: NamespaceId = NamespaceId([0; 16]);
        for _ in 0..8 {
            let gated = self.planning_view()?;
            let planned =
                decided_nothing_plan(self.store.application_base()).map_err(ApplyError::Plan)?;
            drop(gated);
            let barrier = self.alloc.allocate();
            match self
                .land(
                    barrier,
                    UNUSED,
                    &planned,
                    &Source::default(),
                    None,
                    Some(&command),
                )?
                .refusal_fits()?
            {
                ApplyOutcome::Applied(_) => {
                    let response = retry::decided_nothing_response();
                    debug_assert_eq!(
                        postcard::to_allocvec(&planned.response).ok().as_deref(),
                        Some(response.as_slice())
                    );
                    return Ok(AppliedOutcome {
                        position: planned.position,
                        revision: None,
                        result_digest: retry::result_digest(&response),
                        response,
                    });
                }
                ApplyOutcome::Replan => continue,
                ApplyOutcome::Indeterminate => {
                    self.reconcile()?;
                }
            }
        }
        Err(ApplyError::Diverged)
    }

    /// Execute `reason` as this command's whole result: it takes the
    /// position that is already its own, records that `command` executed,
    /// records nothing under the retry key, and changes nothing else.
    fn apply_refusal(
        &mut self,
        command: CommandId,
        namespace: NamespaceId,
        reason: RejectionReason,
    ) -> Result<AppliedOutcome, ApplyError> {
        for _ in 0..8 {
            let gated = self.planning_view()?;
            let planned = rejection_plan_at(
                self.store.application_base(),
                crate::codecs::read_kv_revision(gated.view())?,
                reason,
            )
            .map_err(ApplyError::Plan)?;
            drop(gated);
            let barrier = self.alloc.allocate();
            match self
                .land(
                    barrier,
                    namespace,
                    &planned,
                    &Source::default(),
                    None,
                    Some(&command),
                )?
                .refusal_fits()?
            {
                ApplyOutcome::Applied(_) => {
                    let response = postcard::to_allocvec(&planned.response)
                        .map_err(|_| ApplyError::MalformedPayload)?;
                    return Ok(AppliedOutcome {
                        position: planned.position,
                        revision: None,
                        result_digest: retry::result_digest(&response),
                        response,
                    });
                }
                ApplyOutcome::Replan => continue,
                ApplyOutcome::Indeterminate => {
                    self.reconcile()?;
                }
            }
        }
        Err(ApplyError::Diverged)
    }

    /// The terminal outcome of a semantic admission refusal.
    fn admission_rejection_of(admission: &Admission) -> RejectionReason {
        match admission {
            Admission::Conflict { .. } => RejectionReason::RetryConflict,
            Admission::TooOld { .. } => RejectionReason::RetryTooOld,
            Admission::OutOfWindow { .. } => RejectionReason::RetryOutOfWindow,
            Admission::UnknownSession | Admission::SessionRetired => {
                RejectionReason::SessionInvalid
            }
            Admission::Unauthorized => RejectionReason::RetryUnauthorized,
            // Handled above; never a refusal.
            Admission::New | Admission::Retry(_) => RejectionReason::Invalid,
        }
    }

    fn apply_bound(
        &mut self,
        request: &LogicalRequest,
        binding: &RetryBinding,
        payload_ack: u64,
    ) -> Result<AppliedOutcome, ApplyError> {
        let namespace: NamespaceId = request.namespace;
        let session = binding.retry_key.session_id;
        for _ in 0..8 {
            let gated = self.planning_view()?;
            // A retained result is handed back only if the request would
            // still be authorized now: losing a permission protects what
            // it produced, exactly as it would a fresh execution.
            let authorized = |record: &crate::codecs::RetryRecordV1| {
                retained_is_authorized(gated.view(), &session, request, record)
            };
            // What this command's acknowledgement retires, resolved
            // against the same view the plan is built on and applied in
            // the same batch. A client that is never told its results
            // were received cannot be told to stop asking for them:
            // nothing else advances the floor, so a client instance
            // would serve exactly one window of requests and then be
            // refused for ever. It is resolved before admission because
            // admission measures the window from the floor this very
            // acknowledgement establishes: the frame that first crosses
            // a filled window is the one that acknowledges everything
            // in it, and refusing it would leave the window shut for
            // good.
            //
            // Both read the session's record and its trust rule, which the
            // authorization context the command executes under holds, kept
            // between commands until a landing writes one of them
            // ([`crate::authorizations`]). So they are taken from it, and
            // the floor is read once for both. A context that can't be
            // loaded (over the schema's budget, or an engine failure) is
            // read around as before; the view build below meets it again.
            let loaded = self
                .authorizations
                .borrow_mut()
                .load(gated.view(), namespace, &session);
            let (retires, admission) = match &loaded {
                Ok(context) => {
                    let standing = context
                        .session
                        .as_ref()
                        .map(|record| (record, context.valid_session().is_some()));
                    let found = retry::retire_and_admit(
                        gated.view(),
                        binding,
                        payload_ack,
                        standing,
                        authorized,
                    )?;
                    // Every test that executes a command checks that the
                    // context answers as the rows do.
                    #[cfg(debug_assertions)]
                    {
                        let read = retire_and_admit_by_reads(
                            gated.view(),
                            binding,
                            payload_ack,
                            |record| {
                                retained_is_authorized(gated.view(), &session, request, record)
                            },
                        )?;
                        assert_eq!(
                            found, read,
                            "admission from the authorization context differs from the view's"
                        );
                    }
                    found
                }
                Err(_) => {
                    retire_and_admit_by_reads(gated.view(), binding, payload_ack, authorized)?
                }
            };
            let binding = &RetryBinding {
                retires,
                ..binding.clone()
            };
            match admission {
                Admission::New => {}
                Admission::Retry(record) => {
                    drop(gated);
                    // The command already executed: either earlier, or by
                    // the commit that reconciliation established after an
                    // indeterminate acknowledgement. Its revision is
                    // durable but may never have reached the hub, so it is
                    // published before the outcome is reported.
                    if let Some(revision) = record.revision {
                        self.publish_through(revision)?;
                    }
                    return Ok(AppliedOutcome {
                        position: record.position,
                        revision: record.revision,
                        result_digest: record.result_digest,
                        response: record.response.clone(),
                    });
                }
                // Every chosen command finishes. A semantic admission
                // refusal is an outcome, not a reason to leave the
                // command unexecuted: the position is already its own,
                // every successor conflicts with it, and retrying can
                // only refuse it again. The refusal takes the position
                // and records that the command executed, and records
                // nothing under the retry key, so the original binding
                // stands and a retired request is not resurrected.
                other => {
                    let reason = Self::admission_rejection_of(&other);
                    let planned = rejection_plan_at(
                        self.store.application_base(),
                        crate::codecs::read_kv_revision(gated.view())?,
                        reason,
                    )
                    .map_err(ApplyError::Plan)?;
                    drop(gated);
                    let barrier = self.alloc.allocate();
                    match self
                        .land(
                            barrier,
                            namespace,
                            &planned,
                            &Source::default(),
                            None,
                            Some(&binding.command_id),
                        )?
                        .refusal_fits()?
                    {
                        ApplyOutcome::Applied(_) => {
                            let response = postcard::to_allocvec(&planned.response)
                                .map_err(|_| ApplyError::MalformedPayload)?;
                            return Ok(AppliedOutcome {
                                position: planned.position,
                                revision: None,
                                result_digest: retry::result_digest(&response),
                                response,
                            });
                        }
                        ApplyOutcome::Replan => continue,
                        ApplyOutcome::Indeterminate => {
                            self.reconcile()?;
                            continue;
                        }
                    }
                }
            }
            // The budget here is the schema's, identical on every replica,
            // never a local setting: a command that overruns it overruns
            // it everywhere, so the rejection below is a replicated result
            // and not this node's resource limit leaking into the history.
            let built = loaded.and_then(|authorization| {
                build_view_under(
                    &gated,
                    namespace,
                    authorization,
                    request,
                    ViewBudget::SCHEMA,
                )
            });
            let planned = match built {
                Ok(view) => match plan(request, &view, &PlanLimits::default()) {
                    Ok(planned) => planned,
                    Err(e) => match e.terminal() {
                        // A command already chosen to execute cannot be
                        // left unexecuted because the request is impossible
                        // against this state: retrying can only reject it
                        // again, and every successor conflicts with it. The
                        // rejection is its result, taking its execution
                        // position, durable and retry-resolvable, changing
                        // nothing.
                        Some(reason) => rejection_plan(&view, reason).map_err(ApplyError::Plan)?,
                        None => return Err(ApplyError::Plan(e)),
                    },
                },
                // The same argument covers a command whose view cannot be
                // built at all: the state it would have to read is beyond
                // the schema's budget, retrying reads the same state, and
                // returning an error here would leave the command forever
                // unexecuted with every successor waiting behind it.
                Err(ViewBuildError::BudgetExceeded) => rejection_plan_at(
                    self.store.application_base(),
                    crate::codecs::read_kv_revision(gated.view())?,
                    RejectionReason::ViewTooLarge,
                )
                .map_err(ApplyError::Plan)?,
                // An engine failure is this node's, not the request's.
                Err(e) => return Err(ApplyError::View(e)),
            };
            let mut source = Source::default();
            if self.facts_are_made() {
                source.puts = puts_of(&request.operation);
                if self.facts_are_checked() && record::taken(&planned, &source.puts).is_some() {
                    let replaced = record::replaced(gated.view(), namespace, &planned)?;
                    source.replaced = Some(replaced);
                }
            }
            drop(gated);
            let barrier = self.alloc.allocate();
            let (planned, landed) =
                self.land_or_refuse(barrier, namespace, planned, &source, Some(binding))?;
            match landed {
                ApplyOutcome::Applied(_) => {
                    if let Some(revision) = planned.revision {
                        // Irrevocable now: the revision's complete event set
                        // becomes visible to watches only at this point (a
                        // group's, once the group has materialized).
                        self.publish(namespace, revision, &planned.events)?;
                    }
                    let response = postcard::to_allocvec(&planned.response)
                        .map_err(|_| ApplyError::MalformedPayload)?;
                    return Ok(AppliedOutcome {
                        position: planned.position,
                        revision: planned.revision,
                        result_digest: retry::result_digest(&response),
                        response,
                    });
                }
                ApplyOutcome::Replan => continue,
                ApplyOutcome::Indeterminate => {
                    self.reconcile()?;
                }
            }
        }
        Err(ApplyError::Diverged)
    }

    /// Publish every durable revision the hub has not announced yet, up to
    /// and including `through`, reading each revision's complete event set
    /// from storage. The hub requires contiguous revisions, so a revision
    /// established outside the applying path has to reach it this way
    /// before anything later can be published.
    fn publish_through(&mut self, through: KvRevision) -> Result<(), ApplyError> {
        // Within a group the revision may be one the group wrote, which
        // storage does not hold yet: it is published once the group has
        // materialized.
        if let Some(group) = self.group.as_mut() {
            group.publications.push(Publication::Through(through));
            return Ok(());
        }
        if let Some((_, flight)) = self.inflight.last_mut() {
            flight.publications.push(Publication::Through(through));
            return Ok(());
        }
        self.publish_stored_through(through)
    }

    /// [`Applier::publish_through`] now, from what storage holds.
    fn publish_stored_through(&mut self, through: KvRevision) -> Result<(), ApplyError> {
        loop {
            let published = self.hub.published();
            if published >= through {
                return Ok(());
            }
            let next = published
                .checked_next()
                .map_err(|_| ApplyError::Plan(PlanError::CounterOverflow))?;
            let stored = {
                let gated = self.store.reader().snapshot()?;
                crate::views::stored_events_at(gated.view(), next)?
            };
            let events = stored.unwrap_or_default();
            // Every event of one revision belongs to the command that
            // produced it, so they share a namespace.
            let namespace = events.first().map_or(NamespaceId([0; 16]), |e| e.namespace);
            let batch: Vec<_> = events.into_iter().map(|e| e.event).collect();
            self.hub
                .publish(namespace, next, &batch)
                .map_err(ApplyError::Publish)?;
        }
    }

    /// Durable KV revision.
    pub fn kv_revision(&self) -> Result<KvRevision, EngineError> {
        let gated = self.store.reader().snapshot().map_err(|_| {
            EngineError::new(coord_store_api::engine::ErrorClass::Busy, "no durable view")
        })?;
        crate::codecs::read_kv_revision(gated.view())
    }

    /// The retry key of a payload (convenience for drivers).
    pub fn retry_key_of(payload: &PayloadRecordV1) -> RetryKey {
        payload.retry_key
    }
}
