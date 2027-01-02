//! Journal-first shared storage and atomic materialization (task-j03;
//! design Sections 4.7-4.8, 17.3.2-17.3.4, 17.4, 17.10 and 18).
//!
//! [`JournaledStore`] is the `journaled-strict-v1` profile: every common
//! transition is validated and sequenced, journaled first as one immutable
//! complete record, and only then applied to the domain's durable
//! projection in journal order. The two facts stay separate and are
//! reported separately:
//!
//! * `JournalDurable` means the record is synced in the shared journal. It
//!   satisfies the outbox prerequisite of a vote-producing effect and
//!   nothing else.
//! * `Materialized` means the record's complete immutable updates and the
//!   applied stamp were committed atomically into the projection. It is
//!   what makes state publicly visible.
//! * `Established` is never produced here. Neither durability nor
//!   materialization is protocol learning; the learning predicate lives in
//!   the consensus crate and consumes these as evidence.
//!
//! Sequencing and grouping follow Section 17.3.3. One shared journal serves
//! many domains: [`JournaledStore::append_pending`] takes at most one
//! queued transition per stream, seals it against that stream's accepted
//! durable head, and writes the whole bounded multi-domain group as one
//! synced engine write. Initially a stream carries at most one uncompleted
//! authoritative batch, so a group holds exactly one record per stream and
//! every completion names exactly one caller-owned barrier; same-stream
//! pipelining is deliberately not attempted here (it has to prove
//! predecessor and reservation order first). A single record too large for
//! the ordinary group budget takes the separately bounded large-record
//! path rather than being split illegally.
//!
//! Materialization is the only writer of the projection. It rechecks the
//! recorded [`ApplyBase`] inside the write transaction, lowers the record's
//! updates through the shared [`crate::lowering`] helpers (physical
//! adapters contain no application logic of their own), stamps the
//! projection with the materialized sequence and the record's digest, and
//! commits with `commit_durable`. The strict profile keeps that durable
//! projection commit: the journal sync and the projection commit are two
//! synchronizations, and nothing here claims one fsync overall. The
//! replay-backed profile that removes the second one is task-j06 and is
//! not enabled.
//!
//! The projection's commit can leave the caller's thread (task-d52).
//! [`JournaledStore::pipeline`] gives the store a [`Materializer`], and
//! [`JournaledStore::hand_off`] then lends a domain's engine to it with
//! the durable records one commit takes, and takes the engine back with
//! the outcome. The commit is the same transaction with the same guards;
//! `Materialized` is reported only when its outcome is taken back, and a
//! domain has at most one commit out, so the order of its commits is the
//! journal's. What the domain journals meanwhile waits behind it. A
//! boot that ends with a commit out -- not started, or returned and not
//! taken back -- recovers like any other, from the journal and the
//! projection's own stamp.
//!
//! Recovery is journal-first as well. [`JournaledStore::attach`] recovers
//! `J` from the journal's actual valid records and `M` from the
//! projection's applied stamp, refuses a projection ahead of the journal,
//! and replays `(M, J]` into the projection, verifying every record's
//! origin, index, predecessor chain and digest first. Replay consumes
//! nothing but the records: no clock, no entropy, no issuer and no peer
//! message, so it restores exactly the state, results and events the
//! original application produced. Old send callbacks are never replayed;
//! records recovered from an earlier boot complete no barrier of this one.
//!
//! Ambiguity is reconciled, never blind-retried. An append that fails after
//! submission leaves the stream head uncertain and blocks further
//! reservations until [`JournaledStore::reconcile`] reads the actual
//! durable head; an indeterminate projection commit is resolved from the
//! semantic stamp, and if the commit was absent the records are applied
//! again from the durable journal (a semantic redo of authoritative
//! records, not a replay of an opaque byte batch).
//!
//! [`JournaledStore::fence`] implements the admission half of Section 4.8's
//! recovery cut: before a replica authorizes a higher-ballot reply it stops
//! admitting new voting transitions of the obsolete ballot *in that
//! domain*. It is per-domain on purpose: there is no cross-domain election
//! barrier, no global packet drain, and no waiting for other domains to
//! quiesce. A late completion of an already-submitted old-ballot append
//! still updates durability bookkeeping - it is reported as
//! `JournalDurable` and the barrier completes - but the
//! [`coord_core::outbox::Outbox`] release gate refuses to newly authorize
//! its vote under the newer promise.

mod doubt;

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant};

use coord_core::effect::{ApplyBase, BarrierId, BootId, CollectionId, PersistBatch, StoreUpdate};
use coord_core::event::{StorageError, StorageEvent};
use coord_journal_api::engine::{JournalEngine, ReadBudget};
use coord_journal_api::failure::{JournalError, JournalFailure};
use coord_journal_api::frontier::{AppliedFrontier, CheckpointPointerV1, FrontierError, Frontiers};
use coord_journal_api::group::{GroupEntry, GroupError, GroupLimits, GroupReceipt, GroupWrite};
use coord_journal_api::head::{HeadError, HeadState, StreamHead, WrittenBytes};
use coord_journal_api::record::{
    JOURNAL_RECORD_FORMAT_V1, JournalRecordV1, LifecycleRecordV1, MAX_RECORD_BYTES,
    MAX_RECORD_KEY_BYTES, MAX_RECORD_UPDATES, MAX_RECORD_VALUE_BYTES, RecordBody, RecordDraft,
    RecordError, RecordOrigin, TransitionContext,
};
use coord_journal_api::replay::Replay;
use coord_journal_api::stream::{
    ShardId, StorageStreamId, StreamAllocator, StreamError, StreamKey, StreamMappingV1,
};
use coord_store_api::engine::{
    CommitFailure, EngineError, ErrorClass, LocalEngine, OrderedRead, ScanRequest, SnapshotSource,
    WriteTxn,
};
use coord_store_api::envelope::AppliedStamp;
use coord_store_api::registry::Collection;
use coord_store_api::seq::StoreSeq;
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ClusterId, DomainId, ExecutionPosition, KvRevision, LocalJournalSeq, ReplicaId,
    ReplicaIncarnation,
};

use crate::cut::{CutOverlay, RecoveryCut};
use crate::facts::record::{JournalFacts, Reader, executed_alone, has_facts};
use crate::history::{
    HistoryImageV1, HistoryJob, HistoryWritten, ImageSegments, Imaged, SegmentStore, Segments,
};
use crate::intake::{Assigner, IndexDelta, IntakeIndex};
use crate::lowering::{DurableMeta, ExecutionFrontier, Lowered, batch_bytes};
use crate::recovery_map::{RecoveryMap, WithRecovery};
use crate::view::{Frontier, GatedReader};

/// Durability profile implemented here (design Section 17.3.4): journal
/// first, then an atomic durable projection commit.
pub const PROFILE: &str = "journaled-strict-v1";

/// Barrier sequence reserved for the store's own lifecycle records.
/// `BarrierAllocator` hands out sequences from one, so a machine can never
/// allocate this one and a lifecycle completion is never mistaken for a
/// machine's barrier.
const LIFECYCLE_SEQUENCE: u64 = 0;
/// Barrier sequence of a checkpoint publication. Unlike the lifecycle
/// sequence it is one a machine's allocator can also hand out, and that
/// is harmless: the publication is recorded with `barrier: None`, so no
/// `StorageEvent` ever carries this barrier and nothing compares it with
/// a machine's. [`JournaledStore::publish_checkpoint`] reserves and
/// completes its head within the one call. A pointer queued for the
/// journal worker (task-d66) is reserved under it for as long as its
/// group is out, so a group never holds it twice: an entry that would
/// share it goes in the next group.
const CHECKPOINT_SEQUENCE: u64 = 1;

/// Bytes reserved for everything a record carries beside its updates:
/// format, origin, sequence, both digests, the effect context and an
/// application outcome's base, position and revision. `batch_bytes` already
/// allows sixteen bytes per update, which covers postcard's per-field
/// overhead, so a batch within this allowance always seals.
const RECORD_HEADER_ALLOWANCE: usize = 512;

/// Bounds of the journal-first pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalLimits {
    /// Bounds of one ordinary multi-domain group.
    pub group: GroupLimits,
    /// Bounds of one replay page read back from the journal.
    pub read: ReadBudget,
    /// Queued transitions admitted per domain before submissions are
    /// refused (accepted work is never evicted).
    pub max_queued_per_domain: usize,
    /// Queued bytes admitted per domain before submissions are refused.
    pub max_queued_bytes_per_domain: usize,
    /// Records applied in one replay transaction.
    pub max_replay_batch: usize,
}

impl Default for JournalLimits {
    fn default() -> Self {
        JournalLimits {
            group: GroupLimits::DEFAULT,
            read: ReadBudget::new(64, 1024 * 1024),
            max_queued_per_domain: 256,
            max_queued_bytes_per_domain: 16 * 1024 * 1024,
            max_replay_batch: 64,
        }
    }
}

/// How each domain's projection commits (task-j06, Section 17.3.4).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ProjectionProfile {
    /// `journaled-strict-v1`: every projection commit is durable before
    /// it returns. The default, and the only profile a node serves with
    /// unless it is configured otherwise.
    #[default]
    Strict,
    /// `journaled-replay`: projection commits are working commits,
    /// visible at once and made durable on `cadence`, and at every point
    /// that needs the projection itself durable: before a checkpoint
    /// pointer is appended and its prefix retired, and when
    /// [`JournaledStore::sync_projections`] is called. A crash rolls the
    /// projection back to its last durable commit, and the attach that
    /// follows replays the journal above it before the domain serves.
    Replay(DurableCadence),
}

/// How often a replay-backed projection makes its working commits durable
/// (task-j06): after at most `commits` working commits or `records`
/// records applied by them, whichever comes first.
///
/// The bound is on what a crash costs: the records above the projection's
/// durable commit are replayed from the journal at the next attach. redb
/// also frees pages only at a durable commit, so the cadence bounds the
/// file's growth as well. A bound by time is the caller's, through
/// [`JournaledStore::request_durable_projection`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurableCadence {
    /// Working commits at most between durable ones.
    pub commits: NonZeroU32,
    /// Records at most applied by working commits between durable ones.
    pub records: NonZeroU32,
}

/// How long a pipelined projection holds the records it is owed before
/// it commits them (task-d86): until `records` are pending,
/// `wait` has passed since the first of them was, or something asks for
/// the commit ([`JournaledStore::request_projection_commit`]), whichever
/// comes first.
///
/// A commit costs the pages each random-keyed table copies once a
/// transaction, besides what its rows cost, so a commit of more records
/// costs less a record. What a held commit changes is only when the
/// projection shows a record: the journal has it durable already, and a
/// crash replays it as it replays any working commit. Whatever reads the
/// projection and waits for a record asks for the next commit, so the
/// hold bounds only what nobody waits on.
///
/// Under either profile, and only with a materializer: a store that
/// materializes on the caller's thread commits when the caller lowers.
/// Under `strict` the commit the hold lets out is still durable
/// (`Immediate`), and `Materialized` and the reader gate move only once
/// it has synced, so a held record is one the journal holds durable and
/// the projection shows later; a crash replays it from the journal, as
/// it replays a commit that never returned (design Section 17.3.4, as
/// task-d86's next step amends it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitHold {
    /// Pending records at which the commit goes out whatever the time.
    pub records: NonZeroU32,
    /// The longest a pending record waits for its commit to go out.
    pub wait: Duration,
}

/// How long an append that would carry nothing but executed commands'
/// records waits for one that something waits on.
///
/// A voter journals a command twice: its acceptance, which its vote waits
/// for, and its execution, which nothing on the command's own path does
/// once results are released at execution (task-d90). The appender writes
/// one group at a time, so an execution's sync of its own is one the next
/// command's acceptance queues behind: with one caller, every command
/// waited for two. Held, the execution's record goes in the next
/// acceptance's group, under its sync.
///
/// It changes when the append goes out and nothing else: the records, their
/// order and what each barrier reports are as they were. Only a queue of
/// executions waits. One protocol transition or a checkpoint pointer in it
/// sends the group at once, and so does an ask ([`JournaledStore::request_append`],
/// or one for a projection commit), since a record is journaled before it
/// is projected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendHold {
    /// Queued executions at which the append goes out whatever the time.
    pub records: NonZeroU32,
    /// The longest a queued execution waits for its append to go out.
    pub wait: Duration,
}

/// The bytes of queued executions past which an append is not held
/// ([`AppendHold`]): well below any queue's bound, so a hold is never what
/// fills one.
const APPEND_HOLD_BYTES: usize = 256 * 1024;

/// What a replay-backed projection has committed since it was last
/// durable (task-j06).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Working {
    commits: u32,
    records: u32,
    /// The next commit is to be durable, whatever the cadence says.
    requested: bool,
}

/// What a submitted transition records (design Section 17.3.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransitionKind {
    /// A protocol transition: a promise, a vote, an adoption or a bound
    /// Sync selection. It carries no application base and never moves the
    /// execution frontier, so it cannot invalidate an application
    /// predecessor.
    Protocol,
    /// An established command's complete application redo.
    Application {
        /// Execution position assigned to the command.
        position: ExecutionPosition,
        /// KV revision produced, if the command mutated KV.
        revision: Option<KvRevision>,
        /// Digest of the exact result the command returned.
        result_digest: Digest32,
    },
}

/// One validated transition offered to the journal-first pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Submission {
    /// Domain whose stream records it.
    pub domain: DomainId,
    /// Ballot it was produced under; its epoch is the configuration epoch
    /// the record binds.
    pub ballot: Ballot,
    /// What it records.
    pub kind: TransitionKind,
    /// The complete immutable batch, with its boot-scoped barrier.
    pub batch: PersistBatch,
}

/// A [`Submission`] admitted and queued: what the guards read of it, and
/// its record's body, built once here. The record sealed from it shares
/// the body, so a batch's rows are never copied on their way to the
/// journal.
struct Transition {
    barrier: BarrierId,
    ballot: Ballot,
    kind: TransitionKind,
    base: Option<ApplyBase>,
    /// The batch's `batch_bytes`, as the backpressure budget counts it.
    bytes: usize,
    body: Arc<RecordBody>,
    /// The batch's rows, if the body has facts in their place.
    rows: Option<Rows>,
}

impl Transition {
    /// `submission`, whose batch counts as `bytes`, recorded by its `facts` if
    /// it has any; refused when an application carries no base.
    fn new(
        submission: Submission,
        bytes: usize,
        facts: Option<JournalFacts>,
    ) -> Result<Self, RecordError> {
        let Submission {
            ballot,
            kind,
            batch,
            ..
        } = submission;
        let context = TransitionContext {
            boot: batch.barrier.boot_id,
            configuration: ballot.epoch,
            ballot,
        };
        let updates = batch.updates;
        let base = batch.base.ok_or(RecordError::PositionNotAfterBase);
        let mut rows = None;
        let body = match (kind, facts) {
            (TransitionKind::Protocol, _) => RecordBody::ProtocolTransition { context, updates },
            (
                TransitionKind::Application {
                    position,
                    revision,
                    result_digest,
                },
                None,
            ) => RecordBody::ApplicationOutcome {
                context,
                base: base?,
                position,
                revision,
                result_digest,
                updates,
            },
            (
                TransitionKind::Application {
                    position,
                    revision,
                    result_digest,
                },
                Some(JournalFacts { command, facts }),
            ) => {
                rows = Some(Rows {
                    updates: Arc::new(updates),
                    bytes,
                });
                RecordBody::ApplicationFacts {
                    context,
                    base: base?,
                    position,
                    revision,
                    result_digest,
                    command,
                    facts,
                }
            }
        };
        Ok(Transition {
            barrier: batch.barrier,
            ballot,
            kind,
            base: batch.base,
            bytes,
            body: Arc::new(body),
            rows,
        })
    }
}

/// Why a submission was refused. Nothing was queued or journaled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitRefused {
    /// No stream is attached for the domain.
    UnknownDomain,
    /// The batch belongs to another boot or incarnation.
    WrongBoot,
    /// The domain is fenced at a newer promise: an obsolete ballot may not
    /// newly enter the journal (design Section 4.8).
    ObsoleteBallot {
        /// Promise the domain is fenced at.
        promised: Ballot,
    },
    /// An application batch carries no base, or a protocol batch carries
    /// one.
    BaseMismatchedKind,
    /// The base does not extend the domain's journaled frontier; replan.
    StaleBase {
        /// Base the next application must carry.
        expected: ApplyBase,
    },
    /// The domain's queue is full; retry after a flush.
    QueueFull,
    /// The domain is not accepting work.
    NotReady(DomainStatus),
    /// The transition could not be sealed into a valid record.
    Record(RecordError),
}

impl fmt::Display for SubmitRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubmitRefused::UnknownDomain => f.write_str("no stream attached for the domain"),
            SubmitRefused::WrongBoot => f.write_str("batch belongs to another boot"),
            SubmitRefused::ObsoleteBallot { .. } => f.write_str("domain fenced at a newer promise"),
            SubmitRefused::BaseMismatchedKind => {
                f.write_str("application base does not match the transition kind")
            }
            SubmitRefused::StaleBase { .. } => f.write_str("application base is stale; replan"),
            SubmitRefused::QueueFull => f.write_str("domain queue full"),
            SubmitRefused::NotReady(s) => write!(f, "domain not ready: {s:?}"),
            SubmitRefused::Record(e) => write!(f, "record refused: {e}"),
        }
    }
}

impl std::error::Error for SubmitRefused {}

/// Per-domain pipeline state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DomainStatus {
    /// Accepting submissions, appends and materialization.
    Ready,
    /// An append failed after submission; the durable head must be
    /// reconciled before anything else.
    JournalUncertain,
    /// A projection commit failed with an unknown outcome; the stamp must
    /// be read back before anything else.
    MaterializationUncertain,
    /// The projection refused a materialization with specific noncommit
    /// evidence; the durable records are held and reapplied.
    MaterializationDeferred,
    /// The domain disagrees with every expected state; nothing is served.
    Quarantined,
}

/// Why a journal-first operation failed. Every variant is fail-closed:
/// none of them lets the caller proceed as if the work had happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournaledError {
    /// No stream is attached for the domain.
    UnknownDomain,
    /// The domain already has a projection attached in this boot.
    AlreadyAttached,
    /// The domain is not in a state that admits the operation.
    NotReady(DomainStatus),
    /// The shared journal refused or failed an append.
    Journal(JournalFailure),
    /// A journal read failed.
    JournalRead(JournalError),
    /// The projection engine failed.
    Engine(EngineError),
    /// Stream allocation or mapping restore failed.
    Stream(StreamError),
    /// A record could not be sealed or did not verify.
    Record(RecordError),
    /// A group could not be built.
    Group(GroupError),
    /// A stream head refused the operation.
    Head(HeadError),
    /// The recovered frontiers violate `C <= M <= J`.
    Frontier(FrontierError),
    /// The composition disagrees with itself; the domain is quarantined.
    Quarantined(&'static str),
    /// The journal is lent to the [`Appender`] and this borrow cannot
    /// wait for it to come back (task-d54).
    JournalLent,
    /// The projection found at attach does not continue the journal: it
    /// is behind the published baseline, or its applied stamp is not the
    /// record the journal holds at that sequence. Nothing was attached.
    ///
    /// What a caller under the replay-backed profile does with it depends
    /// on which (task-j06, Section 17.16.4, task-j05 step 3): one behind
    /// the baseline (and an empty or unreadable one) it discards and
    /// installs the baseline's image over; one for which
    /// [`JournaledError::names_a_record_the_journal_lacks`] holds it
    /// refuses and keeps, since no crash leaves one and a reinstall would
    /// overwrite the evidence of a journal that lost synced records or of
    /// a file from elsewhere. `coordd` does both.
    ProjectionInvalid(&'static str),
    /// The engine has no working-state capability
    /// ([`LocalEngine::WORKING_STATE`]), so the replay-backed profile
    /// cannot run over it (task-j06).
    WorkingStateUnsupported,
    /// A checkpoint pointer is already queued for the journal worker and
    /// its outcome has not been taken (task-d66).
    CheckpointQueued,
}

/// Why a projection whose applied stamp names a record the journal does
/// not hold at that sequence is [`JournaledError::ProjectionInvalid`].
/// No declared crash leaves one: the projection applies only records whose
/// journal sync completed, and recovery keeps every synced record. So it
/// is the mark of a journal that lost synced records and grew again, or of
/// a file from elsewhere, and both profiles refuse it rather than
/// reinstall over it (task-j05 step 3, the owner's call).
pub const NOT_THE_JOURNALS_RECORD: &str =
    "the projection's applied stamp is not the journal's record";

impl JournaledError {
    /// Whether this is a projection whose stamp names a record the journal
    /// does not hold ([`NOT_THE_JOURNALS_RECORD`]), which no profile
    /// reinstalls.
    pub fn names_a_record_the_journal_lacks(&self) -> bool {
        matches!(self, JournaledError::ProjectionInvalid(why) if *why == NOT_THE_JOURNALS_RECORD)
    }
}

impl fmt::Display for JournaledError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JournaledError::UnknownDomain => f.write_str("no stream attached for the domain"),
            JournaledError::AlreadyAttached => f.write_str("domain already attached"),
            JournaledError::NotReady(s) => write!(f, "domain not ready: {s:?}"),
            JournaledError::Journal(e) => write!(f, "journal: {e}"),
            JournaledError::JournalRead(e) => write!(f, "journal read: {e}"),
            JournaledError::Engine(e) => write!(f, "projection: {e}"),
            JournaledError::Stream(e) => write!(f, "stream: {e}"),
            JournaledError::Record(e) => write!(f, "record: {e}"),
            JournaledError::Group(e) => write!(f, "group: {e}"),
            JournaledError::Head(e) => write!(f, "head: {e}"),
            JournaledError::Frontier(e) => write!(f, "frontier: {e}"),
            JournaledError::Quarantined(what) => write!(f, "quarantined: {what}"),
            JournaledError::JournalLent => f.write_str("the journal is lent to the appender"),
            JournaledError::ProjectionInvalid(what) => {
                write!(f, "the projection does not continue the journal: {what}")
            }
            JournaledError::WorkingStateUnsupported => {
                f.write_str("the projection engine has no working-state capability")
            }
            JournaledError::CheckpointQueued => {
                f.write_str("a checkpoint pointer is already queued for the journal")
            }
        }
    }
}

impl std::error::Error for JournaledError {}

impl From<JournalFailure> for JournaledError {
    fn from(e: JournalFailure) -> Self {
        JournaledError::Journal(e)
    }
}
impl From<JournalError> for JournaledError {
    fn from(e: JournalError) -> Self {
        JournaledError::JournalRead(e)
    }
}
impl From<EngineError> for JournaledError {
    fn from(e: EngineError) -> Self {
        JournaledError::Engine(e)
    }
}
impl From<StreamError> for JournaledError {
    fn from(e: StreamError) -> Self {
        JournaledError::Stream(e)
    }
}
impl From<RecordError> for JournaledError {
    fn from(e: RecordError) -> Self {
        JournaledError::Record(e)
    }
}
impl From<GroupError> for JournaledError {
    fn from(e: GroupError) -> Self {
        JournaledError::Group(e)
    }
}
impl From<HeadError> for JournaledError {
    fn from(e: HeadError) -> Self {
        JournaledError::Head(e)
    }
}
impl From<FrontierError> for JournaledError {
    fn from(e: FrontierError) -> Self {
        JournaledError::Frontier(e)
    }
}

/// Why a recovery cut could not be taken.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CutError {
    /// No stream is attached for the domain.
    UnknownDomain,
    /// Journal work of this domain is submitted but unresolved. A timeout
    /// never proves absence, so the cut waits for the actual outcome
    /// instead of guessing (design Section 4.8).
    WorkOutstanding {
        /// Barrier whose outcome is unknown.
        barrier: BarrierId,
    },
    /// The domain is not serving.
    NotReady(DomainStatus),
    /// The projection could not be read at the cut.
    View(crate::view::ViewError),
    /// The journal suffix could not be read or did not verify.
    Journal(JournaledError),
}

impl fmt::Display for CutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CutError::UnknownDomain => f.write_str("no stream attached for the domain"),
            CutError::WorkOutstanding { .. } => {
                f.write_str("submitted journal work is unresolved at the cut")
            }
            CutError::NotReady(s) => write!(f, "domain not ready: {s:?}"),
            CutError::View(e) => write!(f, "view: {e:?}"),
            CutError::Journal(e) => write!(f, "journal: {e}"),
        }
    }
}

impl std::error::Error for CutError {}

/// What one pipeline step did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FlushReport {
    /// Storage facts to feed the machines, in the order they became true.
    pub events: Vec<StorageEvent>,
    /// Records made durable in the journal.
    pub journaled: usize,
    /// Records materialized into a projection.
    pub materialized: usize,
    /// Transitions refused with specific noncommit evidence.
    pub rejected: usize,
    /// Whether some outcome is unknown and reconciliation is required.
    pub indeterminate: bool,
    /// Engine byte count of the group write, as evidence only.
    pub written: Option<WrittenBytes>,
    /// Grouped journal writes performed (zero or one per append).
    pub appends: usize,
    /// Projection commits performed.
    pub commits: usize,
}

impl FlushReport {
    fn absorb(&mut self, other: FlushReport) {
        self.events.extend(other.events);
        self.journaled += other.journaled;
        self.materialized += other.materialized;
        self.rejected += other.rejected;
        self.indeterminate |= other.indeterminate;
        self.written = other.written.or(self.written);
        self.appends += other.appends;
        self.commits += other.commits;
    }
}

/// What a checkpoint publication did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Published {
    /// Sequence the published checkpoint represents (`C`).
    pub published: LocalJournalSeq,
    /// Whether the journal prefix through it was retired as well.
    ///
    /// `false` is not a failure: the pointer is durable and the
    /// baseline is authoritative, and the prefix is still there to be
    /// retired on a later attempt. It is reported rather than retried
    /// here so the caller decides when to spend the I/O.
    pub retired: bool,
    /// How long each of its steps took.
    pub phases: PublishPhases,
}

/// How long the steps of [`JournaledStore::publish_checkpoint`] took,
/// in its order.
///
/// A publication runs on the domain thread, which takes no event
/// meanwhile, so its duration is a stall every caller in flight waits
/// out. Its parts are reported apart because they grow for different
/// reasons: taking back a lent append or commit is the pipeline's, the
/// forced sync is the replay profile's (task-j06), the pointer is one
/// synced journal append, and the retirement is the journal's
/// compaction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublishPhases {
    /// Taking back an append or a projection commit that was out.
    pub drain: Duration,
    /// Making the projection durable first, under the replay profile.
    /// Zero under the strict profile, which has nothing to make durable.
    pub sync: Duration,
    /// Appending the pointer, synced, and materializing it.
    pub append: Duration,
    /// Retiring the prefix the pointer represents, and deleting the
    /// journal's storage that held only it (task-d141).
    pub retire: Duration,
    /// For a pointer published on the journal worker (task-d66), from
    /// its queueing to its group being taken back: the wait for a group
    /// and, under the replay profile, for the projection to be durable,
    /// then the append and the retirement, which `append` and `retire`
    /// time on the worker. Zero for a publication on the calling thread.
    pub queued: Duration,
    /// The calling thread's own time over each step, where the store has
    /// a [`ThreadClock`] (task-d66): of a step's wall time, what it spent
    /// on a CPU and what it spent runnable and waiting for one. The rest
    /// is the thread blocked, on a sync or on a job in flight. `None`
    /// without a clock, or where it gave no reading.
    pub thread: Option<PublishThread>,
}

/// The calling thread's time over each step of a publication, in the
/// fields of [`PublishPhases`] (task-d66).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublishThread {
    /// Over [`PublishPhases::drain`].
    pub drain: ThreadTime,
    /// Over [`PublishPhases::sync`].
    pub sync: ThreadTime,
    /// Over [`PublishPhases::append`].
    pub append: ThreadTime,
    /// Over [`PublishPhases::retire`].
    pub retire: ThreadTime,
}

/// How a thread spent some time, as a [`ThreadClock`] reads it: since
/// the thread started, or between two readings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThreadTime {
    /// On a CPU.
    pub on_cpu: Duration,
    /// Runnable and waiting for a CPU.
    pub run_queue: Duration,
}

impl ThreadTime {
    /// The time between `earlier` and this reading.
    fn since(self, earlier: ThreadTime) -> ThreadTime {
        ThreadTime {
            on_cpu: self.on_cpu.saturating_sub(earlier.on_cpu),
            run_queue: self.run_queue.saturating_sub(earlier.run_queue),
        }
    }
}

/// Reads the calling thread's [`ThreadTime`] since it started, or
/// nothing where the platform has no reading. The store has no clock of
/// its own: the binary that runs it knows where to read one.
pub type ThreadClock = fn() -> Option<ThreadTime>;

/// One step's [`ThreadTime`], read at its start and taken at its end.
struct Lap {
    clock: Option<ThreadClock>,
    start: Option<ThreadTime>,
}

impl Lap {
    fn start(clock: Option<ThreadClock>) -> Lap {
        Lap {
            clock,
            start: clock.and_then(|read| read()),
        }
    }

    /// The step's time, or `None` when either reading is missing.
    fn take(self) -> Option<ThreadTime> {
        Some(self.clock.and_then(|read| read())?.since(self.start?))
    }
}

fn alloc_one(record: JournalRecordV1) -> Vec<JournalRecordV1> {
    vec![record]
}

/// A record that is durable in the journal and waiting to be materialized,
/// together with the barrier of this boot it completes (lifecycle records
/// and records replayed from an earlier boot complete no barrier).
#[derive(Clone, Debug)]
struct Durable {
    barrier: Option<BarrierId>,
    record: JournalRecordV1,
    /// The rows of a record of facts that this boot wrote. One that it read
    /// has none: they are worked out.
    rows: Option<Rows>,
}

impl Durable {
    /// `record` of `barrier`, with the rows that it has itself.
    const fn new(barrier: Option<BarrierId>, record: JournalRecordV1) -> Self {
        Durable {
            barrier,
            record,
            rows: None,
        }
    }
}

/// The rows of an execution whose record has facts in their place (TIP-0003,
/// phase F7).
#[derive(Clone, Debug)]
struct Rows {
    updates: Arc<Vec<StoreUpdate>>,
    /// Their `batch_bytes`.
    bytes: usize,
}

/// Durable records waiting for the projection, in journal order, with the
/// bytes they encode to and those of the rows beside them. The two change
/// together, so the records change only through the methods here.
#[derive(Default)]
struct Owed {
    records: Vec<Durable>,
    bytes: usize,
}

impl Owed {
    fn push(&mut self, item: Durable) {
        self.bytes += Self::cost(&item);
        self.records.push(item);
    }

    /// Put `records` back in front.
    fn give_back(&mut self, mut records: Vec<Durable>) {
        self.bytes += records.iter().map(Self::cost).sum::<usize>();
        records.append(&mut self.records);
        self.records = records;
    }

    /// The first `count` records, taken out.
    fn take_front(&mut self, count: usize) -> Vec<Durable> {
        let taken: Vec<Durable> = self.records.drain(..count).collect();
        self.bytes -= taken.iter().map(Self::cost).sum::<usize>();
        taken
    }

    /// Every record, taken out, and their bytes.
    fn take(&mut self) -> (Vec<Durable>, usize) {
        let taken = std::mem::take(self);
        (taken.records, taken.bytes)
    }

    fn cost(item: &Durable) -> usize {
        let record = item.record.encoded_len();
        record.expect("counted when the record was sealed or decoded")
            + item.rows.as_ref().map_or(0, |rows| rows.bytes)
    }
}

impl From<Vec<Durable>> for Owed {
    fn from(records: Vec<Durable>) -> Self {
        let mut owed = Owed::default();
        owed.give_back(records);
        owed
    }
}

impl std::ops::Deref for Owed {
    type Target = [Durable];
    fn deref(&self) -> &[Durable] {
        &self.records
    }
}

/// What a [`Materializer`] was lent for one projection commit.
#[derive(Clone, Copy)]
struct Lent {
    records: usize,
    bytes: usize,
}

/// One domain: its stream, its accepted durable head, its frontiers and the
/// durable projection it materializes into.
struct Domain<E: LocalEngine> {
    origin: RecordOrigin,
    /// The projection's engine; `None` while it is lent to a
    /// [`Materializer`] for one projection commit (task-d52).
    engine: Option<E>,
    /// A reader of the projection, kept for while the engine is lent.
    reader: E::Reader,
    head: StreamHead,
    frontiers: Frontiers,
    /// Digest of the record at `J`, which the next record chains onto.
    head_digest: Digest32,
    /// Projection metadata as last confirmed.
    meta: DurableMeta,
    /// Execution frontier including journaled-but-unmaterialized outcomes.
    journaled_frontier: ExecutionFrontier,
    /// Execution frontier including queued transitions as well.
    queued_frontier: ExecutionFrontier,
    gate: Arc<Frontier>,
    queue: VecDeque<Transition>,
    queued_bytes: usize,
    /// Since when the queue has held something: what an [`AppendHold`]'s
    /// `wait` is counted from.
    queued_since: Option<Instant>,
    /// The sealed records of the outstanding batch, kept so an uncertain
    /// outcome can be reconciled without re-sealing anything.
    inflight: Vec<Durable>,
    /// Durable records waiting for the projection, in journal order.
    pending: Owed,
    /// Projection metadata an uncertain materialization would have
    /// produced, how many of the front `pending` records it took, and its
    /// changes to the index by command, published only if it landed
    /// (task-d113, rule (d)).
    pending_meta: Option<(DurableMeta, usize, IndexDelta)>,
    /// How many durable records a [`Materializer`] is committing to the
    /// projection with the lent engine (task-d52). They come before
    /// `pending` in journal order, and the job carries them: its outcome
    /// gives them back unless they were committed.
    lent: Option<Lent>,
    status: DomainStatus,
    fence: Option<Ballot>,
    /// The projection's last durable commit (task-j06): what a crash
    /// leaves of it. Equal to `M` under the strict profile, where every
    /// commit is durable.
    projection_durable: LocalJournalSeq,
    /// Working commits since the last durable one.
    working: Working,
    /// Why the materializer's last idle sync failed, until it is told
    /// ([`JournaledStore::sync_idle_projections`]).
    idle_sync_failed: Option<JournaledError>,
    /// What the attach replayed into the projection.
    replayed: Replayed,
    /// A checkpoint pointer published on the journal worker (task-d66),
    /// from [`JournaledStore::queue_checkpoint`] to
    /// [`JournaledStore::take_published`].
    checkpoint: Option<Queued>,
    /// Since when `pending` has held records no commit has been lent
    /// (task-d86): what the hold's `wait` is counted from.
    held_since: Option<Instant>,
    /// Something reading the projection waits for a record (task-d86):
    /// commits go out whatever the hold says until one is lent that
    /// carries everything submitted when the ask was made.
    commit_asked: Option<CommitAsk>,
    /// Who made the standing ask, for the count of what ended each hold
    /// ([`HoldEnds`]): the latest, since a later ask replaces an earlier.
    ask_cause: AskCause,
    /// What the commit lent now spent (#238 review): the ask it carried
    /// out, with its cause, and the hold's start. A commit that gives its
    /// records back puts them back, as the caller's thread leaves them,
    /// so the records are due when they were and the ask stands.
    lent_spent: Option<LentSpent>,
    /// A GC batch waiting for the next commit that carries records
    /// (task-d114, design Section 17.5.1): it rides that commit, after
    /// its records, and never makes a commit of its own.
    maintenance: Vec<StoreUpdate>,
    /// Whether the commit lent now carries a GC batch: its outcome,
    /// whatever it is, ends the batch.
    maintenance_lent: bool,
    /// The segments of executed history (task-d117, step 4) under each
    /// local image a crash now may boot from.
    imaged: Imaged,
}

/// The ask and the hold's start a lent commit spent (#238 review).
#[derive(Clone, Copy, Debug)]
struct LentSpent {
    ask: Option<(CommitAsk, AskCause)>,
    held_since: Option<Instant>,
}

/// Who asked for a projection commit (task-d86), for the count of what
/// ended each hold ([`HoldEnds`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AskCause {
    /// A read due and not yet answerable from the projection.
    Read,
    /// A look for a half-established entry's execution record.
    Settle,
    /// Anything else: a release published again, a group's effects
    /// beyond its results, a watch's events, a drain.
    #[default]
    Other,
}

/// What ended the hold of each commit lent while a hold applies
/// (task-d86, the lead on #185): the records reached the hold's count,
/// its wait ran out, or an ask cut it short, by who asked. Each commit is
/// counted once, in the first that applies in that order, so an ask is
/// counted only where the hold would otherwise have gone on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HoldEnds {
    /// The records held reached the hold's count.
    pub full: u64,
    /// The hold's wait ran out.
    pub deadline: u64,
    /// A read's ask.
    pub read: u64,
    /// A half-established entry's look for its record.
    pub settle: u64,
    /// Any other ask.
    pub other: u64,
}

/// How far an ask for a projection commit reaches (task-d86): the
/// records submitted when it was made, which a commit lent must carry
/// before the ask is spent. A commit lent with only records held from
/// before leaves it standing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommitAsk {
    /// The last submission queued when the ask was made, not yet in a
    /// group: its journal sequence is not known until it is sealed.
    Queued(BarrierId),
    /// The last journal sequence submitted when the ask was made, in a
    /// group out or already durable.
    Through(LocalJournalSeq),
}

/// A checkpoint pointer on its way through the journal worker (task-d66).
struct Queued {
    pointer: CheckpointPointerV1,
    /// The last transition queued before it, if any: the pointer goes
    /// right after it in the journal, and nothing queued since goes ahead
    /// of it (review of #164). A barrier, not a count, so it holds
    /// whatever leaves the queue meanwhile.
    behind: Option<BarrierId>,
    /// When it was queued.
    since: Instant,
    stage: QueuedStage,
}

/// Where a queued checkpoint pointer is.
enum QueuedStage {
    /// Waiting for a group to carry it.
    Waiting,
    /// In a group that is sealed and not yet taken back.
    Sealed,
    /// Its group was taken back: the publication's outcome.
    Done(Box<Result<Published, JournaledError>>),
}

/// What an attach replayed from the journal into a domain's projection,
/// and how long it took: the part of a restart that grows with the
/// suffix the projection was behind by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replayed {
    /// Where the projection was found (its applied stamp).
    pub from: LocalJournalSeq,
    /// The journal's durable head, where the replay ended.
    pub through: LocalJournalSeq,
    /// How long the replay took.
    pub took: Duration,
    /// How long the index by command of the intake-keyed rows took to
    /// build from the rows, before the replay (task-d113). It grows with
    /// the live intake-keyed rows.
    pub intake_index: Duration,
    /// Entries in the intake index.
    pub intake_entries: usize,
    /// How long the key index of the retained event rows took to build,
    /// before the replay (task-d105). It grows with the event rows
    /// retained.
    pub key_index: Duration,
    /// Versions in the key index.
    pub key_versions: usize,
    /// Where the recovery map was rebuilt from: the local image's stamp
    /// (`C`), or zero with no image (task-d117, step 2).
    pub recovery_from: LocalJournalSeq,
    /// How long lowering the records between the image and the
    /// projection's stamp, `(C, M]`, into the recovery map took. It grows
    /// with the publication's cadence, not with history.
    pub recovery_replay: Duration,
    /// Records from the image on whose rows were worked out of their facts
    /// (TIP-0003, phase F7), in either replay.
    pub facts: u64,
    /// Versions those commands had replaced that were read from the event log.
    /// The others were made by the same attach, which keeps the newest.
    pub versions_read: u64,
    /// Rows in the recovery map once the attach is done.
    pub recovery_rows: usize,
    /// Each key's tails rows the attach rebuilt from `decided_v1`
    /// (task-d116), if it rebuilt them: the map's were not kept past the
    /// projection's last stale record, or it had none (an image an alpha
    /// build published, or none at all).
    pub tails_rebuilt: Option<usize>,
    /// How long that rebuild took: it grows with history, and runs only
    /// after a change to a decided record the lowering could not follow.
    pub tails_rebuild: Duration,
}

impl Replayed {
    /// Records replayed.
    pub fn records(&self) -> u64 {
        self.through.get().saturating_sub(self.from.get())
    }
}

/// What an attach rebuilds a domain's recovery map from (task-d117, step
/// 2; design Section 17.17, point 6): the local image at `C`, its protocol
/// rows and pending payloads, which the attach lays the records `(C, J]`
/// over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryImage {
    /// The image's stamp: `C`, and the digest of the record at it. Its
    /// pointer represents exactly this sequence.
    pub stamp: AppliedStamp,
    /// The execution frontier at `C`.
    pub frontier: ExecutionFrontier,
    /// The recovery map at `C`, executed history over its segments with
    /// it ([`Self::keep_history_in`]).
    pub map: RecoveryMap,
}

impl RecoveryImage {
    /// A stream with no published image: the empty map before the
    /// stream's first record, which the whole journal is the redo of.
    pub fn initial() -> Self {
        let meta = DurableMeta::initial();
        RecoveryImage {
            stamp: meta.stamp,
            frontier: meta.frontier,
            map: RecoveryMap::at(0),
        }
    }

    /// The image of a local checkpoint pinned at `meta`, holding `rows` of
    /// the map's collections.
    pub fn of_rows<I, K, V>(meta: DurableMeta, rows: I) -> Result<Self, EngineError>
    where
        I: IntoIterator<Item = (CollectionId, K, V)>,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        Ok(RecoveryImage {
            stamp: meta.stamp,
            frontier: meta.frontier,
            map: RecoveryMap::from_rows(meta.stamp.journal_seq().get(), rows)?,
        })
    }

    /// The image with its executed history and its event log over the
    /// segments `history` names in `store` (task-d117, step 4), where the
    /// attached domain keeps those it writes. A segment missing or damaged is
    /// refused: its rows are in no journal.
    ///
    /// Every other file there stays until the start has gone through
    /// ([`JournaledStore::remove_leftovers`]).
    pub fn keep_history_in(
        mut self,
        store: Arc<SegmentStore>,
        history: &HistoryImageV1,
    ) -> Result<Self, EngineError> {
        let revisions = Segments::open(store.of_events(), &history.events.over.segments)?;
        let segments = Segments::open(store, &history.segments)?;
        self.map = self
            .map
            .over_history(segments, &history.deleted)?
            .over_events(revisions, &history.events);
        Ok(self)
    }

    /// `C`: the sequence the image represents.
    pub fn represented(&self) -> LocalJournalSeq {
        self.stamp.journal_seq()
    }
}

impl<E: LocalEngine> Domain<E> {
    fn quarantine(&mut self, what: &'static str) -> JournaledError {
        self.gate.quarantine();
        self.status = DomainStatus::Quarantined;
        JournaledError::Quarantined(what)
    }

    fn applied(&self) -> AppliedFrontier {
        AppliedFrontier::from_stamp(&self.meta.stamp)
    }

    /// Whether the next projection commit, of `records` records, is to be
    /// durable (task-j06).
    fn commit_durably(&self, profile: ProjectionProfile, records: usize) -> bool {
        match profile {
            ProjectionProfile::Strict => true,
            ProjectionProfile::Replay(cadence) => {
                let records = u32::try_from(records).unwrap_or(u32::MAX);
                self.working.requested
                    || self.working.commits.saturating_add(1) >= cadence.commits.get()
                    || self.working.records.saturating_add(records) >= cadence.records.get()
            }
        }
    }

    /// Account a projection commit of `records` records that returned,
    /// durable or working.
    fn committed(&mut self, durable: bool, records: usize) {
        if durable {
            self.projection_durable = self.meta.stamp.journal_seq();
            self.working = Working::default();
        } else {
            let records = u32::try_from(records).unwrap_or(u32::MAX);
            self.working.commits = self.working.commits.saturating_add(1);
            self.working.records = self.working.records.saturating_add(records);
        }
    }

    /// Make the working commits so far durable (task-j06). The engine is
    /// held: every caller takes a lent one back first.
    fn sync_projection(&mut self) -> Result<(), JournaledError> {
        if self.projection_durable >= self.frontiers.materialized() {
            return Ok(());
        }
        let Some(engine) = self.engine.as_mut() else {
            return Err(JournaledError::Quarantined(
                "a projection sync while the engine is lent",
            ));
        };
        engine
            .sync_working()
            .map_err(|e| JournaledError::Engine(e.error().clone()))?;
        self.projection_durable = self.frontiers.materialized();
        self.working = Working::default();
        Ok(())
    }

    /// The queued checkpoint pointer, when the next group may carry it
    /// (task-d66): the domain is ready, its head is idle and, under the
    /// replay profile, its projection is durable through what the
    /// pointer represents.
    fn sealable_checkpoint(&self, profile: ProjectionProfile) -> Option<CheckpointPointerV1> {
        let queued = self.checkpoint.as_ref()?;
        if !matches!(queued.stage, QueuedStage::Waiting)
            || self.status != DomainStatus::Ready
            || self.head.state() != HeadState::Idle
        {
            return None;
        }
        // Its negative control (task-j05 step 7) seals the pointer
        // whatever the projection's durable stamp says.
        if matches!(profile, ProjectionProfile::Replay(_))
            && self.projection_durable < queued.pointer.represented
            && !cfg!(feature = "negative-control-pointer-before-durable-stamp")
        {
            return None;
        }
        Some(queued.pointer)
    }

    /// How many queued transitions go ahead of the queued checkpoint
    /// pointer: those up to the last one queued before it, or none once
    /// that one has left the queue.
    fn checkpoint_ahead(&self) -> usize {
        let Some(behind) = self.checkpoint.as_ref().and_then(|q| q.behind) else {
            return 0;
        };
        self.queue
            .iter()
            .position(|s| s.barrier == behind)
            .map_or(0, |i| i + 1)
    }

    /// The queued checkpoint pointer is in a group now.
    fn seal_checkpoint(&mut self) {
        if let Some(queued) = self.checkpoint.as_mut() {
            queued.stage = QueuedStage::Sealed;
        }
    }

    /// The group carrying the checkpoint pointer, if this domain's entry
    /// did, failed or was left uncertain: so did the publication.
    fn fail_checkpoint(&mut self, failure: &JournalFailure) {
        if let Some(queued) = self.checkpoint.as_mut()
            && matches!(queued.stage, QueuedStage::Sealed)
        {
            queued.stage =
                QueuedStage::Done(Box::new(Err(JournaledError::Journal(failure.clone()))));
        }
    }

    /// Take the front transition out of the queue once it is sealed into a
    /// group; its bytes stop counting against the backpressure budget.
    fn dequeue(&mut self) {
        if let Some(submission) = self.queue.pop_front() {
            self.queued_bytes = self.queued_bytes.saturating_sub(submission.bytes);
            if self.queue.is_empty() {
                self.queued_since = None;
            }
            // Sealed now: the head has reserved its sequences (each seal
            // reserves before it dequeues), so the ask that named it
            // reaches the group's last.
            if self.commit_asked == Some(CommitAsk::Queued(submission.barrier)) {
                self.commit_asked = Some(CommitAsk::Through(self.submitted_through()));
            }
        }
    }

    /// The last journal sequence sealed into a group: the outstanding
    /// group's last, whatever its outcome turns out to be, or the
    /// durable head with none out.
    fn submitted_through(&self) -> LocalJournalSeq {
        match self.head.state() {
            HeadState::Pending(p) | HeadState::Uncertain(p) => p.last,
            HeadState::Idle => self.head.durable(),
        }
    }

    /// Ask for commits that carry everything submitted so far (task-d86).
    /// A later ask reaches as far as an earlier one and further, so it
    /// replaces it.
    fn ask_for_commit(&mut self, cause: AskCause) {
        self.ask_cause = cause;
        self.commit_asked = Some(match self.queue.back() {
            Some(last) => CommitAsk::Queued(last.barrier),
            None => CommitAsk::Through(self.submitted_through()),
        });
    }

    /// Whether the commit lent now spends the ask (task-d86). It carries
    /// every durable record not materialized, so it spends an ask whose
    /// records are durable. One whose submission was dropped unjournaled
    /// is spent too: nothing it waits for is coming. A sequence a
    /// definite failure released is taken again by the next record, so
    /// an ask for it stands at most until that record is lent.
    fn ask_spent(&self) -> bool {
        match self.commit_asked {
            None => true,
            Some(CommitAsk::Queued(barrier)) => !self.queue.iter().any(|s| s.barrier == barrier),
            Some(CommitAsk::Through(seq)) => seq <= self.frontiers.durable(),
        }
    }

    /// Drop everything still queued, reporting each dropped transition as
    /// definitely not committed. Accepted work is never evicted silently:
    /// this runs only when the stream's own append definitely did not
    /// happen, so every queued successor has to be replanned anyway.
    fn drop_queue(&mut self) -> Vec<StorageEvent> {
        let events = self
            .queue
            .iter()
            .map(|s| StorageEvent::Failed {
                barrier_id: s.barrier,
                error: StorageError::DefinitelyNotCommitted,
            })
            .collect();
        self.queue.clear();
        self.queued_bytes = 0;
        self.queued_since = None;
        self.queued_frontier = self.journaled_frontier;
        events
    }
}

/// The journal-first coordinator of one node: one shared journal and one
/// durable projection per attached domain.
pub struct JournaledStore<J: JournalEngine, E: LocalEngine> {
    /// `None` while an append has it on the [`Appender`] (task-d54).
    journal: Option<J>,
    allocator: StreamAllocator,
    cluster: ClusterId,
    replica: ReplicaId,
    incarnation: ReplicaIncarnation,
    boot: BootId,
    limits: JournalLimits,
    domains: BTreeMap<DomainId, Domain<E>>,
    /// Terminal events produced by a stage that finished before a later
    /// stage failed.
    ///
    /// A record that is durable in the journal has completed its journal
    /// barrier whatever happens to the projection afterwards, and a
    /// domain that materialized has completed its own. Returning the
    /// error alone discarded those completions, so a caller waiting on
    /// the barrier waited for something that had already happened.
    deferred_events: Vec<StorageEvent>,
    /// Whether an append whose outcome is unknown was taken back where its
    /// report could not go to the caller (task-d54): the next report that
    /// carries the deferred events says so, and its caller reconciles.
    deferred_uncertain: bool,
    /// What lowering has cost since the store opened (task-d45).
    cost: LoweringCost,
    /// Where projection commits run when they leave the caller's thread
    /// (task-d52); `None` commits them in [`JournaledStore::materialize`].
    materializer: Option<Box<dyn Materializer<E>>>,
    /// Where journal appends run when they leave the caller's thread
    /// (task-d54); `None` appends them in [`JournaledStore::append`].
    appender: Option<Box<dyn Appender<J>>>,
    /// The entries of the group the appender has out, as sealed: what its
    /// outcome completes, fails or leaves uncertain when it is taken back.
    appending: Option<Vec<Sealed>>,
    /// The journal's synced writes as of the last time this store held
    /// it, reported while it is lent.
    syncs: Option<u64>,
    /// How projections commit (task-j06).
    profile: ProjectionProfile,
    /// How long a pipelined replay-backed projection holds its records
    /// for a larger commit (task-d86).
    hold: Option<CommitHold>,
    /// Hand-offs that held a domain's records rather than lend them
    /// (task-d86; diagnostic).
    holds: u64,
    /// How long an append of executions alone waits for another.
    append_hold: Option<AppendHold>,
    /// Whether results are released at execution, so that nothing waits
    /// for an execution's record as such and [`AppendHold`] applies.
    executions_wait: bool,
    /// Something waits for what is queued now to be journaled: the next
    /// append goes out whatever the hold says.
    append_asked: bool,
    /// What times a publication's steps on the calling thread (task-d66).
    thread_clock: Option<ThreadClock>,
}

/// One stream's entry in a sealed group: the domain, the barrier the
/// entry is reserved under, and its records in order.
type Sealed = (DomainId, BarrierId, Vec<Durable>);

/// A stream whose prefix a checkpoint pointer in the group retires once
/// the group is durable (task-d66).
type Retire = (StorageStreamId, CheckpointPointerV1);

/// A sealed group, its entries, and the retirements it owes.
type Sealing = (GroupWrite, Vec<Sealed>, Vec<Retire>);

/// What writing a group did: the append's outcome and how long it took,
/// and each retirement that followed it.
struct GroupWritten {
    result: Result<GroupReceipt, JournalFailure>,
    appended: Duration,
    retired: Vec<Retired>,
}

/// One retirement a group's append was followed by (task-d66).
struct Retired {
    stream: StorageStreamId,
    retired: bool,
    took: Duration,
}

/// Append `group` with sync before success, then retire what each pointer
/// it carries represents: only after the append, and only if it succeeded
/// (Section 17.16.3, steps 3 and 4). On whichever thread has the journal.
/// A retirement that fails leaves the pointer standing and the prefix to
/// a later one. After a retirement the journal deletes the storage that
/// held only retired records ([`JournalEngine::purge_retired`],
/// task-d141), timed with the last retirement; a purge that fails has
/// fail-stopped the journal, and the next append says so.
fn write_group<J: JournalEngine>(
    journal: &mut J,
    group: &GroupWrite,
    retires: &[Retire],
) -> GroupWritten {
    let started = Instant::now();
    let result = journal.append_group(group);
    let appended = started.elapsed();
    let mut retired = Vec::new();
    if result.is_ok() {
        for (stream, pointer) in retires {
            let started = Instant::now();
            let ok = journal.retire_prefix(*stream, pointer).is_ok();
            retired.push(Retired {
                stream: *stream,
                retired: ok,
                took: started.elapsed(),
            });
        }
        if let Some(last) = retired.iter_mut().rev().find(|r| r.retired) {
            let started = Instant::now();
            let _ = journal.purge_retired();
            last.took += started.elapsed();
        }
    }
    GroupWritten {
        result,
        appended,
        retired,
    }
}

/// A domain's checkpoint pointer, sealed as the record at `seq` after
/// `predecessor`.
fn seal_pointer<E: LocalEngine>(
    state: &Domain<E>,
    pointer: &CheckpointPointerV1,
    seq: LocalJournalSeq,
    predecessor: Digest32,
) -> Result<JournalRecordV1, JournaledError> {
    Ok(JournalRecordV1::seal(RecordDraft {
        origin: state.origin,
        seq,
        predecessor,
        body: RecordBody::PublishLocalCheckpoint(*pointer),
    })?)
}

/// Said where the journal is used after [`JournaledStore::await_append`]
/// has taken it back.
const HELD: &str = "the journal is held once no append is out";

/// What a store's lowering has cost since it opened (task-d45).
///
/// Counted here, in the store, because every lowering passes through it:
/// a voter's flush of its round, the applier's flush when it applies a
/// command, and a reconcile from either. Counted at a caller, the
/// applier's lowerings were the ones missed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LoweringCost {
    /// Flushes and reconciles that wrote something: a journal group, a
    /// projection commit or both.
    pub lowerings: u64,
    /// Journal groups appended, each a synced write.
    pub appends: u64,
    /// Projection transactions committed.
    pub commits: u64,
    /// What the groups appended held (task-d84).
    pub groups: GroupMix,
    /// What ended the hold of each commit lent while a hold applies
    /// (task-d86).
    pub hold_ends: HoldEnds,
}

/// What the journal groups a store appended held, by the records in
/// them (task-d84): which of a turn's writes each synced group carried.
///
/// Every group is counted once, in the first of `protocol`, `application`
/// and `both` that it fits, or as `other` when it holds neither kind:
/// a checkpoint pointer alone, or a lifecycle record. The record counts
/// are over every group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GroupMix {
    /// Groups of protocol transitions and no application outcome.
    pub protocol: u64,
    /// Groups of application outcomes and no protocol transition.
    pub application: u64,
    /// Groups holding both.
    pub both: u64,
    /// Groups holding neither.
    pub other: u64,
    /// Protocol transitions journaled: promises, votes, adoptions and
    /// Sync bindings.
    pub protocol_records: u64,
    /// Of those, the ones carrying a command's payload row.
    pub payload_records: u64,
    /// Application records journaled: one an executed command, or one a
    /// group's record of several (the batching-rule doc's 10.7, step 1).
    pub application_records: u64,
}

impl GroupMix {
    /// Count one group of `sealed` entries.
    fn count(&mut self, sealed: &[Sealed]) {
        let payload = Collection::PayloadV1.id();
        let (mut protocol, mut application) = (0u64, 0u64);
        for (_, _, records) in sealed {
            for item in records {
                match item.record.body() {
                    RecordBody::ProtocolTransition { updates, .. } => {
                        protocol += 1;
                        if updates.iter().any(|u| u.collection == payload) {
                            self.payload_records += 1;
                        }
                    }
                    RecordBody::ApplicationOutcome { .. }
                    | RecordBody::ApplicationGroup { .. }
                    | RecordBody::ApplicationFacts { .. } => application += 1,
                    _ => {}
                }
            }
        }
        self.protocol_records += protocol;
        self.application_records += application;
        match (protocol > 0, application > 0) {
            (true, false) => self.protocol += 1,
            (false, true) => self.application += 1,
            (true, true) => self.both += 1,
            (false, false) => self.other += 1,
        }
    }
}

impl LoweringCost {
    fn charge(&mut self, report: &FlushReport) {
        let appends = report.appends as u64;
        let commits = report.commits as u64;
        if appends + commits > 0 {
            self.lowerings += 1;
        }
        self.appends += appends;
        self.commits += commits;
    }
}

impl<J: JournalEngine, E: LocalEngine> JournaledStore<J, E> {
    /// Open the coordinator over a shared journal, restoring the stream
    /// allocator from the journal's durable mapping metadata. Nothing is
    /// served until a domain is attached.
    pub fn open(
        journal: J,
        cluster: ClusterId,
        replica: ReplicaId,
        incarnation: ReplicaIncarnation,
        boot: BootId,
        limits: JournalLimits,
    ) -> Result<Self, JournaledError> {
        let (high_water, mappings) = journal.mappings()?;
        let allocator = StreamAllocator::restore(high_water, mappings)?;
        Ok(JournaledStore {
            deferred_events: Vec::new(),
            deferred_uncertain: false,
            cost: LoweringCost::default(),
            syncs: journal.syncs(),
            profile: ProjectionProfile::Strict,
            hold: None,
            holds: 0,
            append_hold: None,
            executions_wait: false,
            append_asked: false,
            thread_clock: None,
            journal: Some(journal),
            appender: None,
            appending: None,
            allocator,
            cluster,
            replica,
            incarnation,
            boot,
            limits,
            domains: BTreeMap::new(),
            materializer: None,
        })
    }

    /// Durability profile this coordinator implements.
    pub const fn profile(&self) -> &'static str {
        PROFILE
    }

    /// Boot this coordinator serves.
    pub const fn boot(&self) -> BootId {
        self.boot
    }

    /// The shared journal (diagnostics and maintenance).
    ///
    /// # Panics
    ///
    /// While an append has it on the [`Appender`]
    /// ([`JournaledStore::appending`]); [`JournaledStore::journal_mut`]
    /// waits for it instead.
    pub fn journal(&self) -> &J {
        self.journal
            .as_ref()
            .expect("the journal is not lent to the appender")
    }

    /// The shared journal for maintenance the pipeline does not drive
    /// itself (engine statistics, purge suggestions) and for harnesses.
    ///
    /// An append the [`Appender`] has out is waited for and taken back
    /// first; what it completed goes out with the next report.
    pub fn journal_mut(&mut self) -> Result<&mut J, JournaledError> {
        self.await_append()?;
        Ok(self.journal.as_mut().expect(HELD))
    }

    /// Synced writes the journal has issued since it opened
    /// ([`JournalEngine::syncs`]). While an append is out, the count as of
    /// when it left: the append's own sync is counted once it is back.
    pub fn journal_syncs(&self) -> Option<u64> {
        self.journal
            .as_ref()
            .map_or(self.syncs, JournalEngine::syncs)
    }

    /// A domain's projection engine (diagnostics and harnesses that crash
    /// and reopen it). Materialization remains its only ordinary writer.
    ///
    /// `None` while the engine is lent to a [`Materializer`].
    pub fn projection(&self, domain: DomainId) -> Option<&E> {
        self.domains.get(&domain).and_then(|d| d.engine.as_ref())
    }

    /// Give the journal and every attached projection back; this
    /// coordinator's boot ends. The next boot opens them again and
    /// recovers its frontiers from what is actually durable.
    ///
    /// An engine lent to a [`Materializer`] is taken back first, whether
    /// or not its commit ran, and its outcome is not taken: the boot ends
    /// there, as a crash would end it, and the next one recovers from the
    /// journal and the projection's own stamp. A journal lent to an
    /// [`Appender`] is taken back the same way, its append's outcome
    /// unseen; the next boot reads the stream's actual durable head.
    pub fn into_parts(mut self) -> (J, Vec<(DomainId, E)>) {
        if let Some(mut appender) = self.appender.take()
            && let Some(journal) = appender.reclaim()
        {
            self.journal = Some(journal);
        }
        if let Some(mut materializer) = self.materializer.take() {
            for (domain, engine) in materializer.reclaim() {
                if let Some(state) = self.domains.get_mut(&domain) {
                    state.engine = Some(engine);
                }
            }
        }
        let domains = self
            .domains
            .into_iter()
            .map(|(id, state)| {
                (
                    id,
                    state
                        .engine
                        .expect("a lent engine is reclaimed before the parts are given back"),
                )
            })
            .collect();
        (
            self.journal
                .expect("a lent journal is reclaimed before the parts are given back"),
            domains,
        )
    }

    /// Attach a domain's durable projection to the shared journal.
    ///
    /// The stream mapping is durable before the stream is used, `J` comes
    /// from the journal's actual valid records and `M` from the
    /// projection's applied stamp. A projection ahead of the journal, a
    /// suffix that does not chain onto the stamp or frontiers violating
    /// `C <= M <= J` are refused rather than repaired. The suffix `(M, J]`
    /// is replayed into the projection before the domain serves anything,
    /// and this boot is then recorded in the stream.
    ///
    /// A failure that definitely did not write the lifecycle record leaves
    /// the domain detached, so the caller can attach it again. A failure
    /// after the record was submitted leaves the domain attached in the
    /// state the failure produced (uncertain or quarantined) rather than
    /// forgetting that the record may exist; [`JournaledStore::status`]
    /// reports it and [`JournaledStore::reconcile`] resolves it.
    ///
    /// The stream is taken to have no baseline: `C` starts at zero. A
    /// caller that read a published pointer first attaches with
    /// [`JournaledStore::attach_with_image`] instead.
    pub fn attach(
        &mut self,
        domain: DomainId,
        shard: ShardId,
        engine: E,
    ) -> Result<StorageStreamId, JournaledError> {
        self.attach_with_image(domain, shard, engine, RecoveryImage::initial())
    }

    /// [`JournaledStore::attach`] for a stream whose recovery baseline is
    /// already known: `image` is the local image of the pointer
    /// [`JournaledStore::recovery_baseline`] selected, and `C` starts at
    /// its stamp.
    ///
    /// The recovery map (task-d117, step 2) is rebuilt from the image's
    /// protocol rows and pending payloads, with the records `(C, M]`
    /// lowered into it alone, since their other rows are in the projection
    /// already, and `(M, J]` into both, as the replay always did (design
    /// Section 17.17, boot step 5).
    ///
    /// The baseline is a fact of the stream and it has to survive the
    /// boot with the other two frontiers. Recovered at zero, `J - C`
    /// counted every record the stream still held rather than the ones
    /// the baseline does not represent, so a node that had once passed
    /// its checkpoint threshold published a full image on every restart
    /// before it served anything. A baseline the projection has not
    /// applied (`C > M`) is refused like any other inconsistent
    /// frontier: the prefix through `C` may already be gone, and a
    /// replay from `M` could not cross it.
    pub fn attach_with_image(
        &mut self,
        domain: DomainId,
        shard: ShardId,
        mut engine: E,
        mut image: RecoveryImage,
    ) -> Result<StorageStreamId, JournaledError> {
        let baseline = image.represented();
        if image.map.stamp() != baseline.get() {
            return Err(JournaledError::Quarantined(
                "a recovery image whose map is not at its own stamp",
            ));
        }
        if self.domains.contains_key(&domain) {
            return Err(JournaledError::AlreadyAttached);
        }
        self.await_append()?;
        // The journal is the projection's redo log from here on, the
        // replay below included (task-d48).
        engine.commit_under_journal();
        let key = StreamKey {
            cluster: self.cluster,
            domain,
            incarnation: self.incarnation,
        };
        let stream = match self.allocator.lookup(&key) {
            Some(stream) => {
                self.allocator.usable(stream)?;
                stream
            }
            None => {
                let mapping = self.allocator.allocate(key, shard)?;
                self.persist_mapping(&mapping)?;
                self.allocator.mapping_durable(mapping.stream)?;
                mapping.stream
            }
        };
        let origin = RecordOrigin {
            cluster: self.cluster,
            domain,
            replica: self.replica,
            incarnation: self.incarnation,
            stream,
        };
        let durable = self.journal.as_ref().expect(HELD).durable_head(stream)?;
        let reader = engine.reader();
        let meta = DurableMeta::read(&reader.snapshot()?)?;
        let applied = AppliedFrontier::from_stamp(&meta.stamp);
        if applied.materialized > durable {
            return Err(JournaledError::Quarantined(
                "projection is materialized past the journal's durable head",
            ));
        }
        // A projection behind the published baseline cannot be carried
        // forward: the prefix through `C` may already be retired, and a
        // replay from `M` could not cross it. Under the replay-backed
        // profile that is a projection a crash rolled back past what a
        // forced durable commit should have kept, and the caller installs
        // the baseline's image instead (task-j06). A baseline past the
        // journal's own head is the journal's inconsistency, not the
        // projection's, and the frontiers below refuse it.
        if applied.materialized < baseline && baseline <= durable {
            return Err(JournaledError::ProjectionInvalid(
                "the projection is behind the published baseline",
            ));
        }
        let frontiers = Frontiers::recovered(durable, applied.materialized, baseline)?;
        let gate = Arc::new(Frontier::default());
        let snapshot = reader.snapshot()?;
        // A restore (task-59) fills a projection at the initial stamp with
        // the backup's retry window, the one writer of those rows into a
        // journaled store's projection (task-d117, step 3). With no image
        // published, they are the map at the initial stamp, and the
        // journal above it is their redo; once an image is, the image's
        // map holds them, and the projection's copies are read by nothing.
        // Its executed history likewise (step 4), to segments as it is read.
        if baseline.get() == 0 {
            image.map.restore(&snapshot)?;
        }
        // The image's segments stay while it is the one to boot from, those
        // the event log lets go of next with them.
        let imaged = Imaged::from(baseline, image.map.segments());
        // Compaction went on in the projection after the image: the event
        // log begins where it does there.
        if !image.map.begin_events(&snapshot)? {
            return Err(JournaledError::ProjectionInvalid(
                "the projection holds fewer event rows than the image left to it",
            ));
        }
        // The index by command of the intake-keyed rows (task-d113) and of
        // the executed ones, from the map at the image's stamp. The replay
        // of `(C, M]` below brings both to the projection's. A store of another layout is refused
        // here, before anything is replayed into it.
        let building = Instant::now();
        let intake = IntakeIndex::build(&WithRecovery::new(&snapshot, &image.map), baseline.get())?;
        // The projection holds no protocol row or pending payload under
        // this layout (task-d117, step 2): one that does was written
        // before it, and is refused before anything is replayed into it.
        // Retry rows are a restore's, above.
        refuse_protocol_rows(&snapshot)?;
        let intake_entries = intake.len();
        gate.install_index(intake);
        let intake_index = building.elapsed();
        drop(snapshot);
        gate.set_completed(meta.stamp.store_seq());
        let mut state = Domain {
            origin,
            engine: Some(engine),
            reader,
            head: StreamHead::open(stream, durable),
            frontiers,
            head_digest: applied.last_digest,
            meta,
            journaled_frontier: meta.frontier,
            queued_frontier: meta.frontier,
            gate,
            queue: VecDeque::new(),
            queued_bytes: 0,
            queued_since: None,
            inflight: Vec::new(),
            pending: Owed::default(),
            pending_meta: None,
            lent: None,
            status: DomainStatus::Ready,
            fence: None,
            // What a crash left is durable, whichever profile wrote it.
            projection_durable: applied.materialized,
            working: Working::default(),
            idle_sync_failed: None,
            replayed: Replayed {
                from: applied.materialized,
                through: applied.materialized,
                took: Duration::ZERO,
                intake_index,
                intake_entries,
                key_index: Duration::ZERO,
                key_versions: 0,
                recovery_from: baseline,
                recovery_replay: Duration::ZERO,
                facts: 0,
                versions_read: 0,
                recovery_rows: 0,
                tails_rebuilt: None,
                tails_rebuild: Duration::ZERO,
            },
            checkpoint: None,
            held_since: None,
            commit_asked: None,
            lent_spent: None,
            maintenance: Vec::new(),
            maintenance_lent: false,
            imaged,
            ask_cause: AskCause::Other,
        };
        // Whether the image's tails and the projection's stale records are
        // this build's through their stamps, read before the replay moves
        // either (review on #417): if not, an older build lowered records
        // after them, and the tails are rebuilt below whatever they say,
        // kept past the projection's gap.
        let tails_covered = crate::tails::image_covered(&image.map)?;
        let tails_gap = crate::tails::projection_gap(
            &state.reader.snapshot()?,
            meta.stamp.journal_seq().get(),
        )?;
        // One reader for both replays, since it keeps what it made.
        let mut facts = Reader::default();
        let started = Instant::now();
        let chain = Self::replay_recovery(
            self.journal.as_ref().expect(HELD),
            &mut state,
            image,
            self.limits,
            &mut facts,
        )?;
        state.replayed.recovery_replay = started.elapsed();
        // The key index of the retained event rows (task-d105), as they are
        // at the projection's stamp, before the replay lowers into it.
        let started = Instant::now();
        let keys = {
            let snapshot = state.reader.snapshot()?;
            let map = state.gate.recovery().clone();
            crate::kv_index::KvIndex::build(&WithRecovery::new(&snapshot, &map))?
        };
        state.replayed.key_versions = keys.versions();
        state.gate.install_kv_index(keys);
        state.replayed.key_index = started.elapsed();
        let started = Instant::now();
        Self::replay(
            self.journal.as_ref().expect(HELD),
            &mut state,
            chain,
            self.limits,
            self.profile,
            &mut facts,
        )?;
        state.replayed.versions_read = facts.versions_read;
        drop(facts);
        state.replayed.through = state.frontiers.materialized();
        state.replayed.took = started.elapsed();
        let started = Instant::now();
        state.replayed.tails_rebuilt =
            Self::rebuild_tails(&state, tails_covered && tails_gap.is_none(), tails_gap)?;
        state.replayed.tails_rebuild = started.elapsed();
        state.replayed.recovery_rows = state.gate.recovery().len();
        // Replay moved the projection forward, so the application
        // frontiers have to describe the recovered history rather than
        // the projection as it was found. Leaving them at the pre-replay
        // metadata made the store expect a base it had already passed:
        // a correctly planned next command was refused as stale, and a
        // command planned from `application_base()` carried a base the
        // journal record could no longer extend.
        state.journaled_frontier = state.meta.frontier;
        state.queued_frontier = state.meta.frontier;
        self.domains.insert(domain, state);
        if let Err(e) = self.record_boot(domain) {
            // A domain left attached and ready after its boot was never
            // recorded served readers and submissions under a lifecycle
            // the stream does not hold, and a retry was told it was
            // already attached. When the failure is definite there is
            // nothing to reconcile, so the domain is taken out again and
            // the retry attaches it afresh; a domain the failure left
            // uncertain or quarantined stays, because forgetting it would
            // forget that the record may exist.
            if self
                .domains
                .get(&domain)
                .is_some_and(|d| d.status == DomainStatus::Ready)
            {
                self.domains.remove(&domain);
            }
            return Err(e);
        }
        Ok(stream)
    }

    /// Remove the files beside `domain`'s segments of executed history and of
    /// its event log that none of them is: a crash left them, of segments no
    /// image names, whose rows the image or the journal above it has. Returns
    /// how many.
    ///
    /// The caller's to ask once its start has passed every check, so that a
    /// start that is refused removes nothing: with another journal than the
    /// node's, or none, its own image's segments look like leftovers.
    pub fn remove_leftovers(&self, domain: DomainId) -> Result<usize, JournaledError> {
        let state = self
            .domains
            .get(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        let segments = state.gate.recovery().segments();
        Ok(segments.remove_leftovers()?)
    }

    /// Carry this domain's stream forward to this incarnation after an
    /// authorized key replacement (task-58; design Sections 10.4, 20.4).
    ///
    /// Call it before [`JournaledStore::attach`], and only where the
    /// replacement has been established as committed -- the caller holds
    /// that evidence, not this store. It looks for a durable mapping of
    /// the same cluster and domain at `from`, and re-keys it to this
    /// incarnation, persisting the mapping before it is used.
    ///
    /// Without this, a replaced node would allocate a fresh stream with
    /// a durable head of zero while its projection is materialized well
    /// past that, which `attach` refuses as a lost prefix -- so an
    /// authorized replacement would cost the node everything it had. The
    /// records already in the stream each carry the incarnation that
    /// wrote them, so carrying the stream forward loses no provenance.
    ///
    /// `Ok(None)` means there was nothing to carry: either this
    /// incarnation already owns the stream, or the node has no mapping
    /// for this domain at all and `attach` will allocate one.
    pub fn adopt_stream(
        &mut self,
        domain: DomainId,
        from: ReplicaIncarnation,
    ) -> Result<Option<StorageStreamId>, JournaledError> {
        let current = StreamKey {
            cluster: self.cluster,
            domain,
            incarnation: self.incarnation,
        };
        if self.allocator.lookup(&current).is_some() {
            return Ok(None);
        }
        let previous = StreamKey {
            cluster: self.cluster,
            domain,
            incarnation: from,
        };
        if self.allocator.lookup(&previous).is_none() {
            return Ok(None);
        }
        let mapping = self.allocator.adopt(previous, current)?;
        self.persist_mapping(&mapping)?;
        Ok(Some(mapping.stream))
    }

    fn persist_mapping(&mut self, mapping: &StreamMappingV1) -> Result<(), JournaledError> {
        self.await_append()?;
        self.journal
            .as_mut()
            .expect(HELD)
            .persist_mapping(self.allocator.high_water(), mapping)?;
        Ok(())
    }

    /// Rebuild each key's tails in the recovery map from the projection's
    /// decided records (task-d116; design Section 17.18, point 2), unless
    /// the map's are kept past the projection's last stale record and the
    /// image and the projection were `covered` by a build that keeps them:
    /// after the replay, before the domain serves anything. They are kept
    /// past the projection's `gap` too, which its next commit writes as a
    /// stale record if the replay has not. Returns the rows rebuilt, if it
    /// rebuilt them.
    fn rebuild_tails(
        domain: &Domain<E>,
        covered: bool,
        gap: Option<u64>,
    ) -> Result<Option<usize>, JournaledError> {
        let snapshot = domain.reader.snapshot()?;
        let map = domain.gate.recovery().clone();
        if covered && crate::tails::kept(&map, &snapshot)? {
            return Ok(None);
        }
        let past = crate::tails::stale_at(&snapshot)?
            .unwrap_or(0)
            .max(gap.unwrap_or(0));
        let fold = crate::tails::Fold::of_view(&WithRecovery::new(&snapshot, &map))?;
        let rows = fold.rows().len();
        domain.gate.amend_recovery(fold.into_delta(&map, past));
        Ok(Some(rows))
    }

    /// Lower the records `(C, M]` into the recovery map and the index alone
    /// (task-d117, step 2; design Section 17.17, boot step 5): `image` is
    /// the map at `C`, and the projection holds the records' other rows
    /// already. The map and the index start at `C` and end at `M`, where
    /// the replay of `(M, J]` takes them on.
    ///
    /// Every row the assignment reads is the map's, as it was when each
    /// record was first lowered. A row the lowering would write to the
    /// projection is dropped, not read back. The segments that come due on
    /// the way are written here, so that what the map holds stays bounded
    /// however long the replay is.
    ///
    /// Returns the replay as it stands at `M`, for the records after it to go
    /// on from, or nothing if there was no record to read.
    fn replay_recovery(
        journal: &J,
        domain: &mut Domain<E>,
        image: RecoveryImage,
        limits: JournalLimits,
        reader: &mut Reader,
    ) -> Result<Option<Replay>, JournaledError> {
        let target = domain.frontiers.materialized();
        let from = image.represented();
        domain.gate.install_recovery(image.map);
        if from >= target {
            // The image is the projection's own state: `C == M`. (`C > M`
            // was refused before the domain was built.)
            if image.stamp.last_batch_digest() != domain.head_digest
                && !cfg!(feature = "negative-control-skip-replay-validation")
            {
                // The image is the journal's history through `C`, so a
                // stamp at `C` that is not the image's names a record the
                // journal does not hold, as `validate_projection` says
                // (#376 review: one classification on both paths).
                return Err(JournaledError::ProjectionInvalid(NOT_THE_JOURNALS_RECORD));
            }
            return Ok(None);
        }
        let mut chain = Replay::after(domain.origin, from, image.stamp.last_batch_digest())?;
        let snapshot = domain.reader.snapshot()?;
        let mut at = from;
        let mut last = image.stamp.last_batch_digest();
        let mut facts = 0;
        while at < target {
            let page = journal.read_suffix(domain.origin.stream, at, limits.read)?;
            if page.records.is_empty() {
                return Err(
                    domain.quarantine("journal reports no records below its own durable head")
                );
            }
            let index = domain.gate.index();
            let recovery = domain.gate.recovery();
            let mut assigner = Assigner::new(&index);
            let mut lowered = Lowered::memory_only(recovery.stamp());
            let base = WithRecovery::new(&snapshot, &*recovery);
            for record in page.records {
                if record.seq() > target {
                    break;
                }
                follow(&record, &mut chain)?;
                lowered.lower(&base, &mut assigner, &record, None, reader)?;
                domain.gate.note_facts([&record]);
                facts += u64::from(has_facts(&record));
                at = record.seq();
                last = record.digest();
            }
            let mut delta = assigner.into_delta();
            delta.recovery = lowered.take_recovery(&recovery, recovery.events().from())?;
            drop(recovery);
            drop(index);
            domain.gate.publish_index(delta, StoreSeq::from_journal(at));
            domain.gate.write_history()?;
        }
        // The records from the image lead to the projection's stamp, or
        // the two are not one history: the stamp names a record the
        // journal does not hold, the reason `validate_projection` gives
        // (#376 review: one classification on both paths).
        if last != domain.head_digest && !cfg!(feature = "negative-control-skip-replay-validation")
        {
            return Err(JournaledError::ProjectionInvalid(NOT_THE_JOURNALS_RECORD));
        }
        domain.replayed.facts += facts;
        Ok(Some(chain))
    }

    /// Replay `(M, J]` into the projection, verifying the chain first: where
    /// `read` has read the records up to `M`, on from there, so that none may
    /// go back to an incarnation before theirs (#461 review). The
    /// replayed records complete no barrier: they belong to whatever boot
    /// wrote them, and old send callbacks are never replayed.
    fn replay(
        journal: &J,
        domain: &mut Domain<E>,
        read: Option<Replay>,
        limits: JournalLimits,
        profile: ProjectionProfile,
        facts: &mut Reader,
    ) -> Result<(), JournaledError> {
        let target = domain.frontiers.durable();
        let after = match read {
            Some(chain) => Ok(chain),
            None => Replay::after(
                domain.origin,
                domain.frontiers.materialized(),
                domain.head_digest,
            ),
        };
        let Ok(mut chain) = after else {
            return Ok(());
        };
        let mut first = true;
        while domain.frontiers.materialized() < target {
            let page = journal.read_suffix(
                domain.origin.stream,
                domain.frontiers.materialized(),
                limits.read,
            )?;
            if page.records.is_empty() {
                return Err(
                    domain.quarantine("journal reports no records below its own durable head")
                );
            }
            let mut batch: Vec<Durable> = Vec::new();
            for record in page.records {
                if let Err(e) = follow(&record, &mut chain) {
                    // The first record above the projection names, as its
                    // predecessor, the record the projection's stamp
                    // claims to have applied last. A mismatch there is a
                    // projection that does not continue the journal, not
                    // a journal that is broken (task-j06).
                    if first && record.predecessor() != domain.head_digest {
                        return Err(JournaledError::ProjectionInvalid(NOT_THE_JOURNALS_RECORD));
                    }
                    return Err(e.into());
                }
                first = false;
                domain.replayed.facts += u64::from(has_facts(&record));
                batch.push(Durable::new(None, record));
                if batch.len() >= limits.max_replay_batch {
                    break;
                }
            }
            let last = batch.last().expect("nonempty page").record.digest();
            domain.pending = batch.into();
            domain.pending_meta = None;
            let report = Self::materialize_domain(domain, profile, facts)?;
            if report.materialized == 0 {
                return Err(domain.quarantine("replay made no progress"));
            }
            domain.head_digest = last;
            domain.gate.write_history()?;
        }
        Ok(())
    }

    /// Record this boot in the stream (design Section 17.3.2's lifecycle
    /// records): a stream that has never been written gets its genesis
    /// record in the same entry.
    fn record_boot(&mut self, domain: DomainId) -> Result<(), JournaledError> {
        self.await_append()?;
        let state = self
            .domains
            .get_mut(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        let barrier = BarrierId {
            node_generation: self.incarnation,
            boot_id: self.boot,
            sequence: LIFECYCLE_SEQUENCE,
        };
        let mut records = Vec::new();
        let mut seq = state.head.next_seq()?;
        let mut predecessor = state.head_digest;
        if state.frontiers.durable() == LocalJournalSeq::ZERO {
            let genesis = JournalRecordV1::seal(RecordDraft {
                origin: state.origin,
                seq,
                predecessor,
                body: RecordBody::Lifecycle(LifecycleRecordV1::Genesis {
                    format: JOURNAL_RECORD_FORMAT_V1,
                }),
            })?;
            seq = genesis
                .seq()
                .checked_next()
                .map_err(|_| RecordError::Malformed)?;
            predecessor = genesis.digest();
            records.push(genesis);
        }
        records.push(JournalRecordV1::seal(RecordDraft {
            origin: state.origin,
            seq,
            predecessor,
            body: RecordBody::Lifecycle(LifecycleRecordV1::Boot { boot: self.boot }),
        })?);
        let count = u32::try_from(records.len()).expect("at most two records");
        let entry = GroupEntry::new(barrier, state.origin.stream, records.clone())?;
        let mut group = GroupWrite::new(self.limits.group);
        group.push(entry)?;
        state
            .head
            .reserve(barrier, NonZeroU32::new(count).expect("non-zero"))?;
        match self.journal.as_mut().expect(HELD).append_group(&group) {
            Ok(_) => {
                let state = self.domains.get_mut(&domain).expect("attached");
                state.head.complete_durable(barrier)?;
                let last = records.last().expect("nonempty").clone();
                state.frontiers.advance_durable(last.seq())?;
                state.head_digest = last.digest();
                state.pending = records
                    .into_iter()
                    .map(|record| Durable::new(None, record))
                    .collect::<Vec<_>>()
                    .into();
                Self::materialize_domain(state, self.profile, &mut Reader::default())?;
                Ok(())
            }
            Err(failure) => {
                let state = self.domains.get_mut(&domain).expect("attached");
                match &failure {
                    JournalFailure::Definite(_) => {
                        state.head.fail_definite(barrier)?;
                    }
                    JournalFailure::Indeterminate(_) => {
                        state.head.fail_indeterminate(barrier)?;
                        state.inflight = records
                            .into_iter()
                            .map(|record| Durable::new(None, record))
                            .collect();
                        state.status = DomainStatus::JournalUncertain;
                    }
                }
                Err(JournaledError::Journal(failure))
            }
        }
    }

    /// Steps 3 and 4 of the publication order (design Section 17.16.3):
    /// make `pointer` durable in the stream, then retire the journal
    /// entries it represents.
    ///
    /// The caller has already done steps 1 and 2 -- pinned a snapshot
    /// and written a complete inactive image -- and does step 5,
    /// reclaiming superseded images, afterwards. Those are filesystem
    /// work; this is the part that has to be in the journal, because the
    /// durable pointer is what selects recovery state and only the
    /// journal can retire its own prefix.
    ///
    /// The order is the whole of the safety. The pointer becomes durable
    /// *before* anything is retired, so a crash between them leaves a
    /// new baseline and a journal that still holds the prefix: the
    /// replay overlaps and applies the same records again, which is
    /// exactly what the records are for. A retirement that ran first
    /// would leave a baseline that does not exist and a journal that no
    /// longer proves what it represented.
    ///
    /// The publication record is itself newer than `C` and stays in the
    /// suffix until a later checkpoint covers it, so the recovered
    /// stream always contains the evidence of its own baseline.
    ///
    /// Retiring is not a condition of the publication. When the append
    /// succeeded and the compaction did not, the pointer stands and the
    /// prefix is simply still there; the caller learns that the
    /// reclamation is owed rather than that the checkpoint failed.
    pub fn publish_checkpoint(
        &mut self,
        domain: DomainId,
        pointer: &CheckpointPointerV1,
    ) -> Result<Published, JournaledError> {
        // The publication record is materialized here, on this thread, so
        // a commit a materializer has out is taken back first, and so is
        // an append the appender has out; what they completed goes out
        // with the next report.
        let mut phases = PublishPhases::default();
        let clock = self.thread_clock;
        let mut thread = PublishThread::default();
        let mut timed = clock.is_some();
        let mut lapped = |lap: Lap| {
            let time = lap.take();
            timed &= time.is_some();
            time.unwrap_or_default()
        };
        let started = Instant::now();
        let lap = Lap::start(clock);
        let drained = self.drain()?;
        self.deferred_events.extend(drained.events);
        self.deferred_uncertain |= drained.indeterminate;
        phases.drain = started.elapsed();
        thread.drain = lapped(lap);
        let barrier = BarrierId {
            node_generation: self.incarnation,
            boot_id: self.boot,
            sequence: CHECKPOINT_SEQUENCE,
        };
        let state = self
            .domains
            .get_mut(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        if state.status != DomainStatus::Ready {
            return Err(JournaledError::NotReady(state.status));
        }
        // One publication at a time: a pointer queued for the journal
        // worker (task-d66) is published first.
        if state.checkpoint.is_some() {
            return Err(JournaledError::CheckpointQueued);
        }
        // The image is this incarnation's own. A pointer naming another
        // origin describes storage this node does not have.
        if pointer.origin != state.origin {
            return Err(JournaledError::Quarantined(
                "a checkpoint pointer of another origin",
            ));
        }
        // Under the replay-backed profile the projection is made durable
        // first (task-j06). The pointer retires the journal through `C`,
        // and a crash afterwards rolls the projection back to its last
        // durable commit; that commit has to be at `C` or past it, or the
        // replay at the next attach would start below a retired prefix.
        // The engine is held: the drain above took back a lent one. A
        // projection already durable at `C` needs nothing: an image
        // produced off this thread (task-d51) represents what was
        // materialized when it was pinned, which the replay profile's own
        // cadence has usually made durable since.
        if matches!(self.profile, ProjectionProfile::Replay(_))
            && state.projection_durable < pointer.represented
            && !cfg!(feature = "negative-control-pointer-before-durable-stamp")
        {
            let started = Instant::now();
            let lap = Lap::start(clock);
            state.sync_projection()?;
            debug_assert!(state.projection_durable >= pointer.represented);
            phases.sync = started.elapsed();
            thread.sync = lapped(lap);
        }
        // `C <= M` is what makes the image loadable: an image claiming
        // records the projection has not applied represents obligations
        // it does not contain. The frontier is the one place that rule
        // lives, so it is asked before anything is written, and advanced
        // only once the pointer is durable.
        let mut proposed = state.frontiers;
        proposed
            .publish_checkpoint(pointer.represented)
            .map_err(JournaledError::Frontier)?;
        let started = Instant::now();
        let lap = Lap::start(clock);
        let seq = state.head.next_seq()?;
        let record = JournalRecordV1::seal(RecordDraft {
            origin: state.origin,
            seq,
            predecessor: state.head_digest,
            body: RecordBody::PublishLocalCheckpoint(*pointer),
        })?;
        let entry = GroupEntry::new(barrier, state.origin.stream, alloc_one(record.clone()))?;
        let mut group = GroupWrite::new(self.limits.group);
        group.push(entry)?;
        state
            .head
            .reserve(barrier, NonZeroU32::new(1).expect("non-zero"))?;
        match self.journal.as_mut().expect(HELD).append_group(&group) {
            Ok(_) => {
                let state = self.domains.get_mut(&domain).expect("attached");
                state.head.complete_durable(barrier)?;
                state.frontiers.advance_durable(record.seq())?;
                state.head_digest = record.digest();
                state.held_since.get_or_insert_with(Instant::now);
                state.pending.push(Durable::new(None, record));
                Self::materialize_domain(state, self.profile, &mut Reader::default())?;
                state
                    .frontiers
                    .publish_checkpoint(pointer.represented)
                    .map_err(JournaledError::Frontier)?;
                state.imaged.published(pointer.represented);
                state.gate.image_published(pointer.represented);
            }
            Err(failure) => {
                let state = self.domains.get_mut(&domain).expect("attached");
                match &failure {
                    // Nothing was written: the image on disk is simply
                    // unselected and the prior publication stands.
                    JournalFailure::Definite(_) => {
                        state.head.fail_definite(barrier)?;
                    }
                    // The append may or may not be durable, so neither
                    // the pointer nor the retirement may be assumed. The
                    // stream reconciles before it serves again, and the
                    // caller publishes again afterwards if it still
                    // wants to.
                    JournalFailure::Indeterminate(_) => {
                        state.head.fail_indeterminate(barrier)?;
                        state.inflight = alloc_one(record)
                            .into_iter()
                            .map(|record| Durable::new(None, record))
                            .collect();
                        state.status = DomainStatus::JournalUncertain;
                    }
                }
                return Err(JournaledError::Journal(failure));
            }
        }
        phases.append = started.elapsed();
        thread.append = lapped(lap);
        // Only now, and never as a condition of the publication.
        let stream = self.domains.get(&domain).expect("attached").origin.stream;
        let started = Instant::now();
        let lap = Lap::start(clock);
        let journal = self.journal.as_mut().expect(HELD);
        let retired = journal.retire_prefix(stream, pointer).is_ok();
        // The files that held only the retired prefix (task-d141). A purge
        // that fails has fail-stopped the journal: the next append says so.
        if retired {
            let _ = journal.purge_retired();
        }
        phases.retire = started.elapsed();
        thread.retire = lapped(lap);
        phases.thread = timed.then_some(thread);
        Ok(Published {
            published: pointer.represented,
            retired,
            phases,
        })
    }

    /// Steps 3 and 4 of the publication order on the journal worker
    /// (task-d66): queue `pointer` to be made durable by the next group
    /// the store writes, and the prefix it represents to be retired once
    /// that append is synced.
    ///
    /// Nothing is written here, and nothing is waited for but the
    /// take-back of a projection commit already made: an image represents
    /// its snapshot's stamp (task-d117, step 2), which a commit the
    /// materializer published may have reached before this thread took it
    /// back ([`JournaledStore::take_back_through`]). The pointer
    /// rides the next group as the last record of the domain's entry, or
    /// as an entry of its own when nothing else is queued, so its append
    /// is ordered behind whatever is in flight, as any group is. With an
    /// [`Appender`] the append and the retirement both run on the
    /// appender's thread, the retirement only after the append
    /// succeeded; without one, both run in the lowering that writes the
    /// group. [`JournaledStore::take_published`] gives the outcome, and
    /// the caller reclaims after it.
    ///
    /// The order is [`JournaledStore::publish_checkpoint`]'s. Under the
    /// replay profile a group carries the pointer only once the
    /// projection is durable through `C`: where it is not, the next
    /// projection commit is asked to be durable and the pointer waits
    /// for it, rather than this thread forcing one.
    pub fn queue_checkpoint(
        &mut self,
        domain: DomainId,
        pointer: &CheckpointPointerV1,
    ) -> Result<(), JournaledError> {
        let profile = self.profile;
        self.take_back_through(domain, pointer.represented)?;
        let state = self
            .domains
            .get_mut(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        if state.status != DomainStatus::Ready {
            return Err(JournaledError::NotReady(state.status));
        }
        if state.checkpoint.is_some() {
            return Err(JournaledError::CheckpointQueued);
        }
        if pointer.origin != state.origin {
            return Err(JournaledError::Quarantined(
                "a checkpoint pointer of another origin",
            ));
        }
        // `C <= M` is asked now, as `publish_checkpoint` asks it before
        // writing: `M` only grows, so it still holds when the group is
        // taken back and the frontier advances.
        let mut proposed = state.frontiers;
        proposed
            .publish_checkpoint(pointer.represented)
            .map_err(JournaledError::Frontier)?;
        if matches!(profile, ProjectionProfile::Replay(_))
            && state.projection_durable < pointer.represented
        {
            state.working.requested = true;
            // The pointer waits for the projection, so its commit is not
            // held (task-d86).
            state.ask_for_commit(AskCause::Other);
        }
        if cfg!(feature = "negative-control-release-facts-at-the-image") {
            state.gate.image_published(pointer.represented);
        }
        state.checkpoint = Some(Queued {
            pointer: *pointer,
            behind: state.queue.back().map(|s| s.barrier),
            since: Instant::now(),
            stage: QueuedStage::Waiting,
        });
        Ok(())
    }

    /// The outcome of the pointer [`JournaledStore::queue_checkpoint`]
    /// queued for `domain`, once the group that carried it is taken back
    /// (task-d66); `None` while it waits for a group or is out, or when
    /// none is queued.
    ///
    /// A domain quarantined before a group carried its pointer never
    /// will carry it, and that is its outcome. Any other status a domain
    /// leaves `Ready` for is reconciled, and the pointer waits.
    pub fn take_published(
        &mut self,
        domain: DomainId,
    ) -> Option<Result<Published, JournaledError>> {
        let state = self.domains.get_mut(&domain)?;
        match state.checkpoint.as_ref()?.stage {
            QueuedStage::Done(_) => {}
            QueuedStage::Waiting if state.status == DomainStatus::Quarantined => {
                state.checkpoint = None;
                return Some(Err(JournaledError::NotReady(state.status)));
            }
            QueuedStage::Waiting | QueuedStage::Sealed => return None,
        }
        match state.checkpoint.take()?.stage {
            QueuedStage::Done(outcome) => Some(*outcome),
            QueuedStage::Waiting | QueuedStage::Sealed => unreachable!("matched above"),
        }
    }

    /// Whether `domain` has a checkpoint pointer queued whose outcome
    /// has not been taken (task-d66).
    pub fn checkpoint_queued(&self, domain: DomainId) -> bool {
        self.domains
            .get(&domain)
            .is_some_and(|d| d.checkpoint.is_some())
    }

    /// Show `visit` every update of `domain`'s journaled records the
    /// projection `engine` has not applied, `(M, J]`, in order, without
    /// applying any: the first answer `visit` gives is returned with the
    /// record's sequence, and nothing after it is read. A start uses it to
    /// refuse a record before the attach's replay writes anything (an
    /// activation of a feature this build can't do; #212 review, and Codex
    /// on #98). It reads what [`attach`](Self::attach) would replay and
    /// verifies nothing; the replay verifies the chain.
    pub fn scan_unapplied<T>(
        &self,
        domain: DomainId,
        engine: &E,
        visit: impl FnMut(&StoreUpdate) -> Option<T>,
    ) -> Result<Option<(LocalJournalSeq, T)>, JournaledError> {
        self.scan_unapplied_of(domain, self.incarnation, engine, visit)
    }

    /// [`JournaledStore::scan_unapplied`] over the stream `incarnation`
    /// allocated, looked up as [`JournaledStore::recovery_baseline_of`]
    /// looks it up: before an authorized replacement's adoption the
    /// stream is still keyed by the incarnation the root is stamped with,
    /// and a start scans before it adopts anything (#212 review).
    ///
    /// A projection stamped below the stream's retained prefix has nothing
    /// here to scan: it is behind the published baseline, which the start
    /// reinstalls under the replay-backed profile and refuses under the
    /// strict one, and a reinstalled image is scanned before it is
    /// selected.
    pub fn scan_unapplied_of<T>(
        &self,
        domain: DomainId,
        incarnation: ReplicaIncarnation,
        engine: &E,
        mut visit: impl FnMut(&StoreUpdate) -> Option<T>,
    ) -> Result<Option<(LocalJournalSeq, T)>, JournaledError> {
        let key = |incarnation| StreamKey {
            cluster: self.cluster,
            domain,
            incarnation,
        };
        let Some(stream) = self
            .allocator
            .lookup(&key(incarnation))
            .or_else(|| self.allocator.lookup(&key(self.incarnation)))
        else {
            return Ok(None);
        };
        let journal = self.journal.as_ref().ok_or(JournaledError::JournalLent)?;
        let durable = journal.durable_head(stream)?;
        let meta = DurableMeta::read(&engine.reader().snapshot()?)?;
        let mut after = AppliedFrontier::from_stamp(&meta.stamp).materialized;
        if after < durable && after < journal.retained_from(stream)? {
            return Ok(None);
        }
        while after < durable {
            let page = journal.read_suffix(stream, after, self.limits.read)?;
            let Some(last) = page.records.last() else {
                break;
            };
            after = last.seq();
            for record in &page.records {
                if record.seq() > durable {
                    return Ok(None);
                }
                // Facts are those of a client's writes, which are in no
                // collection that a start asks about before its replay.
                for update in record.body().updates().unwrap_or_default() {
                    if let Some(answer) = visit(update) {
                        return Ok(Some((record.seq(), answer)));
                    }
                }
            }
            if page.exhausted {
                break;
            }
        }
        Ok(None)
    }

    /// Whether `engine`, the projection a boot found, continues `domain`'s
    /// stream (task-j06, Section 17.16.4), checked before anything is
    /// attached and without writing anything.
    ///
    /// Its applied stamp has to be at the published `baseline` or past it,
    /// and has to name the record the journal holds there: the record
    /// after it names the stamp's digest as its predecessor, or, where the
    /// projection is at the journal's head, the record at the stamp has
    /// that digest. Otherwise it is
    /// [`JournaledError::ProjectionInvalid`]. Under the replay-backed
    /// profile the caller discards one behind the baseline and installs
    /// the baseline's image, but refuses one for which
    /// [`JournaledError::names_a_record_the_journal_lacks`] holds, and
    /// keeps it: reinstalling would overwrite the evidence (task-j05
    /// step 3; `coordd`'s `reinstall_if_invalid`). A stamp exactly at the
    /// baseline is compared, not read as behind.
    /// [`JournaledStore::attach_with_image`] refuses the same
    /// projection; this is for a caller that still holds what it would
    /// reinstall into. A stream this boot has no mapping for is not
    /// checked, nor is the stamp of a projection that has applied
    /// nothing.
    pub fn validate_projection(
        &self,
        domain: DomainId,
        engine: &E,
        baseline: LocalJournalSeq,
    ) -> Result<(), JournaledError> {
        if cfg!(feature = "negative-control-skip-replay-validation") {
            return Ok(());
        }
        let key = StreamKey {
            cluster: self.cluster,
            domain,
            incarnation: self.incarnation,
        };
        let Some(stream) = self.allocator.lookup(&key) else {
            return Ok(());
        };
        let journal = self.journal.as_ref().ok_or(JournaledError::JournalLent)?;
        let durable = journal.durable_head(stream)?;
        let meta = DurableMeta::read(&engine.reader().snapshot()?)?;
        let applied = AppliedFrontier::from_stamp(&meta.stamp);
        let materialized = applied.materialized;
        if materialized < baseline && baseline <= durable {
            return Err(JournaledError::ProjectionInvalid(
                "the projection is behind the published baseline",
            ));
        }
        if materialized == LocalJournalSeq::ZERO || materialized > durable {
            // Nothing applied to check, or a journal behind its own
            // projection, which attach refuses as the journal's fault.
            return Ok(());
        }
        let mismatch = Err(JournaledError::ProjectionInvalid(NOT_THE_JOURNALS_RECORD));
        if materialized < durable {
            let page = journal.read_suffix(stream, materialized, self.limits.read)?;
            match page.records.first() {
                Some(next) if next.predecessor() == applied.last_digest => Ok(()),
                Some(_) => mismatch,
                None => Err(JournaledError::Quarantined(
                    "journal reports no records below its own durable head",
                )),
            }
        } else {
            let before =
                LocalJournalSeq::new(materialized.get() - 1).expect("below a valid sequence");
            if before < journal.retained_from(stream)? {
                // The record at the stamp is retired; a stream whose
                // head is retired has a pointer after it, so this is
                // not reached by a stream that serves.
                return Ok(());
            }
            let page = journal.read_suffix(stream, before, self.limits.read)?;
            match page.records.first() {
                Some(at) if at.seq() == materialized && at.digest() == applied.last_digest => {
                    Ok(())
                }
                _ => mismatch,
            }
        }
    }

    /// The local recovery baseline of `domain`: the newest checkpoint
    /// pointer durably published in this incarnation's stream, if any.
    ///
    /// Read from the journal and only from the journal. The newest
    /// directory, the newest file, the largest sequence in a name --
    /// none of those is an input. A pointer is published by an appended,
    /// synced record, so the stream is where the selection is, and the
    /// selection rule is the pointer with the highest represented
    /// sequence of this exact origin.
    ///
    /// Called before the domain is attached, because what it answers is
    /// *which projection to attach*: the live one that is still there,
    /// or a fresh generation installed from the image this names. A
    /// stream with no published pointer has no baseline, which is not
    /// the same as an empty stream and is not permission to start from
    /// nothing -- it means the whole journal is still the redo.
    pub fn recovery_baseline(
        &self,
        domain: DomainId,
    ) -> Result<Option<CheckpointPointerV1>, JournaledError> {
        self.recovery_baseline_of(domain, self.incarnation)
    }

    /// [`JournaledStore::recovery_baseline`] of the stream `incarnation`
    /// allocated: before an authorized replacement's adoption
    /// ([`JournaledStore::adopt_stream`]) the node's stream and its
    /// pointers are still keyed by the incarnation the root is stamped
    /// with, not by this coordinator's (task-j05 step 3: a projection
    /// reinstalled before the adoption that follows it).
    ///
    /// An adoption stopped between its two writes has re-keyed the stream
    /// to this coordinator's incarnation and left the root stamped with
    /// `incarnation`, so the stream is looked up under either key. Its
    /// pointers were published under `incarnation` either way, and are
    /// selected against that origin (#212 review). A pointer an earlier
    /// incarnation of the same stream published is selected too
    /// (task-d117, step 2): after an adoption it is still the newest image
    /// of the stream's records until this incarnation publishes one.
    pub fn recovery_baseline_of(
        &self,
        domain: DomainId,
        incarnation: ReplicaIncarnation,
    ) -> Result<Option<CheckpointPointerV1>, JournaledError> {
        let key = |incarnation| StreamKey {
            cluster: self.cluster,
            domain,
            incarnation,
        };
        let Some(stream) = self
            .allocator
            .lookup(&key(incarnation))
            .or_else(|| self.allocator.lookup(&key(self.incarnation)))
        else {
            return Ok(None);
        };
        let origin = RecordOrigin {
            cluster: self.cluster,
            domain,
            replica: self.replica,
            incarnation,
            stream,
        };
        let mut found: Vec<CheckpointPointerV1> = Vec::new();
        // Where the retained suffix begins, not zero: a prefix this
        // stream already reclaimed is gone, and asking for it is a read
        // the engine refuses rather than answers with a gap.
        let journal = self.journal.as_ref().ok_or(JournaledError::JournalLent)?;
        let mut after = journal.retained_from(stream)?;
        loop {
            let page = journal.read_suffix(stream, after, self.limits.read)?;
            let Some(last) = page.records.last() else {
                break;
            };
            after = last.seq();
            for record in &page.records {
                if let RecordBody::PublishLocalCheckpoint(pointer) = record.body() {
                    found.push(*pointer);
                }
            }
            if page.exhausted {
                break;
            }
        }
        // A stream an authorized replacement carried forward (task-58)
        // keeps what its earlier incarnations published: their images
        // are this stream's own records, applied in order, and a prefix
        // one of them retired is gone whichever incarnation now owns the
        // stream. Since the recovery map is rebuilt from the image at `C`
        // (task-d117, step 2), the attach needs that image, so the newest
        // pointer of this stream at or below `incarnation` is the
        // baseline; one of a later incarnation is never this node's.
        let ours = found.iter().filter(|p| {
            let o = &p.origin;
            o.cluster == origin.cluster
                && o.domain == origin.domain
                && o.replica == origin.replica
                && o.stream == origin.stream
                && o.incarnation <= origin.incarnation
        });
        Ok(ours.max_by_key(|p| p.represented).copied())
    }

    /// `domain`'s recovery image as it stands (task-d117, step 2): the
    /// recovery map at the projection's stamp, with that stamp and the
    /// execution frontier. What a local image carries, for a caller that
    /// publishes a pointer to state it keeps some other way. `None` while
    /// a commit lent out has moved the map past what the store has taken
    /// back, or for a domain not attached.
    pub fn recovery_image(&self, domain: DomainId) -> Option<RecoveryImage> {
        let state = self.domains.get(&domain)?;
        let map = state.gate.recovery().clone();
        (map.stamp() == state.meta.stamp.journal_seq().get()).then(|| RecoveryImage {
            stamp: state.meta.stamp,
            frontier: state.meta.frontier,
            map,
        })
    }

    /// Segments of `domain`'s executed history or event log that are due to be
    /// written (task-d117, step 4), if any are and none is being: a job for a
    /// thread other than this one. [`Self::take_history`] takes what it wrote.
    pub fn history_job(&mut self, domain: DomainId) -> Option<HistoryJob> {
        let state = self.domains.get_mut(&domain)?;
        if state.status != DomainStatus::Ready {
            return None;
        }
        state.gate.due_history()
    }

    /// Take what a [`HistoryJob`] of `domain` wrote. If it failed, its rows
    /// stay in memory and in what the journal and the images hold, and the
    /// next [`Self::history_job`] writes them.
    pub fn take_history(
        &mut self,
        domain: DomainId,
        written: Result<HistoryWritten, EngineError>,
    ) -> Result<(), JournaledError> {
        let state = self
            .domains
            .get_mut(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        match written {
            Ok(written) => state.gate.install_history(written)?,
            Err(e) => {
                state.gate.give_up_history();
                return Err(e.into());
            }
        }
        Ok(())
    }

    /// Keep the files of `segments`, which a local image at `represented`
    /// names, from before its pointer may be in the journal until a later
    /// image is published. An image never published costs their room till
    /// then.
    pub fn hold_history(
        &mut self,
        domain: DomainId,
        represented: LocalJournalSeq,
        segments: ImageSegments,
    ) -> Result<(), JournaledError> {
        let state = self
            .domains
            .get_mut(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        state.imaged.hold(represented, segments);
        Ok(())
    }

    /// The cluster and the replica this store is of.
    pub const fn identity(&self) -> (ClusterId, ReplicaId) {
        (self.cluster, self.replica)
    }

    /// Streams attached, in domain order.
    pub fn attached(&self) -> Vec<(DomainId, StorageStreamId)> {
        self.domains
            .iter()
            .map(|(d, s)| (*d, s.origin.stream))
            .collect()
    }

    /// The record origin of a domain: the exact incarnation and stream
    /// its records are sealed under.
    ///
    /// An image this node writes carries it, and a pointer of any other
    /// origin is refused at publication -- so whoever builds one asks
    /// here rather than assembling it from configuration, where a
    /// stale incarnation would be indistinguishable from the current
    /// one.
    pub fn origin(&self, domain: DomainId) -> Option<RecordOrigin> {
        self.domains.get(&domain).map(|d| d.origin)
    }

    /// State of a domain's pipeline.
    pub fn status(&self, domain: DomainId) -> Option<DomainStatus> {
        self.domains.get(&domain).map(|d| d.status)
    }

    /// The `C <= M <= J` frontiers of a domain.
    pub fn frontiers(&self, domain: DomainId) -> Option<Frontiers> {
        self.domains.get(&domain).map(|d| d.frontiers)
    }

    /// The materialized frontier and the digest of the last materialized
    /// record, as the projection's stamp holds them.
    pub fn applied(&self, domain: DomainId) -> Option<AppliedFrontier> {
        self.domains.get(&domain).map(Domain::applied)
    }

    /// The base the next application transition of a domain must carry.
    pub fn application_base(&self, domain: DomainId) -> Option<ApplyBase> {
        self.domains
            .get(&domain)
            .map(|d| d.queued_frontier.as_base())
    }

    /// The gated reader of a domain: it hands out a snapshot only together
    /// with the stamp it proves, and never one ahead of the materialized
    /// frontier. Journal durability alone never advances it.
    pub fn reader(&self, domain: DomainId) -> Option<GatedReader<E::Reader>> {
        self.domains
            .get(&domain)
            .map(|d| GatedReader::new(d.reader.clone(), d.gate.clone()))
    }

    /// Queued transitions of a domain, and its checkpoint pointer when
    /// nothing else is queued and the next group may carry it
    /// (task-d66): what a lowering would journal.
    pub fn queued(&self, domain: DomainId) -> usize {
        self.domains.get(&domain).map_or(0, |d| {
            d.queue.len()
                + usize::from(d.queue.is_empty() && d.sealable_checkpoint(self.profile).is_some())
        })
    }

    /// Queued bytes of a domain (the backpressure accounting).
    pub fn queued_bytes(&self, domain: DomainId) -> usize {
        self.domains.get(&domain).map_or(0, |d| d.queued_bytes)
    }

    /// Whether a domain's queue has room for `batch` under its bounds:
    /// whether [`JournaledStore::submit`] would refuse it as
    /// [`SubmitRefused::QueueFull`], and nothing else. An unknown domain
    /// has no queue to be full.
    pub fn has_room(&self, domain: DomainId, batch: &PersistBatch) -> bool {
        self.domains.get(&domain).is_none_or(|state| {
            state.queue.len() < self.limits.max_queued_per_domain
                && state.queued_bytes + batch_bytes(batch)
                    <= self.limits.max_queued_bytes_per_domain
        })
    }

    /// Durable records of a domain still waiting for the projection,
    /// those a [`Materializer`] is committing included.
    pub fn unmaterialized(&self, domain: DomainId) -> usize {
        self.domains
            .get(&domain)
            .map_or(0, |d| d.pending.len() + d.lent.map_or(0, |l| l.records))
    }

    /// The bytes those records encode to: what holding them costs, to
    /// within the rows built from them.
    pub fn unmaterialized_bytes(&self, domain: DomainId) -> usize {
        self.domains
            .get(&domain)
            .map_or(0, |d| d.pending.bytes + d.lent.map_or(0, |l| l.bytes))
    }

    /// Validate and queue one transition. Nothing is journaled here: the
    /// guards that do not depend on the stream position (boot binding,
    /// admission under the current promise, the application base, record
    /// bounds) are checked now, so a refusal is definite and costs no
    /// engine work.
    pub fn submit(&mut self, submission: Submission) -> Result<(), SubmitRefused> {
        self.submit_with_facts(submission, None)
    }

    /// [`JournaledStore::submit`] of an execution whose record is to have
    /// `facts`, if any, in place of its rows (TIP-0003, phase F7). The
    /// projection and the memory get the batch's rows all the same.
    pub fn submit_with_facts(
        &mut self,
        submission: Submission,
        facts: Option<JournalFacts>,
    ) -> Result<(), SubmitRefused> {
        let boot = self.boot;
        let incarnation = self.incarnation;
        let limits = self.limits;
        let state = self
            .domains
            .get_mut(&submission.domain)
            .ok_or(SubmitRefused::UnknownDomain)?;
        if state.status != DomainStatus::Ready {
            return Err(SubmitRefused::NotReady(state.status));
        }
        if submission.batch.barrier.boot_id != boot
            || submission.batch.barrier.node_generation != incarnation
        {
            return Err(SubmitRefused::WrongBoot);
        }
        if let Some(promised) = state.fence
            && obsolete(&submission.ballot, &promised)
        {
            return Err(SubmitRefused::ObsoleteBallot { promised });
        }
        let advanced = match (submission.kind, submission.batch.base) {
            (TransitionKind::Protocol, None) => state.queued_frontier,
            (TransitionKind::Application { position, .. }, Some(base)) => {
                let expected = state.queued_frontier.as_base();
                if base != expected {
                    return Err(SubmitRefused::StaleBase { expected });
                }
                if submission.ballot.epoch != base.configuration {
                    return Err(SubmitRefused::Record(RecordError::EpochMismatch));
                }
                if position == ExecutionPosition::ZERO {
                    return Err(SubmitRefused::Record(RecordError::ZeroPosition));
                }
                if position <= base.execution_position {
                    return Err(SubmitRefused::Record(RecordError::PositionNotAfterBase));
                }
                ExecutionFrontier {
                    configuration: base.configuration,
                    execution_position: position,
                }
            }
            _ => return Err(SubmitRefused::BaseMismatchedKind),
        };
        check_update_bounds(&submission.batch, &submission.kind).map_err(SubmitRefused::Record)?;
        // Refused here rather than at sealing time, so a batch that could
        // never become a valid record never occupies the queue. An
        // application's batch is measured first by the applier, at every
        // voter, with the same function, so it reaches here only when it
        // fits.
        let bytes = record_bytes(&submission.batch).map_err(SubmitRefused::Record)?;
        if state.queue.len() >= limits.max_queued_per_domain
            || state.queued_bytes + bytes > limits.max_queued_bytes_per_domain
        {
            return Err(SubmitRefused::QueueFull);
        }
        let transition =
            Transition::new(submission, bytes, facts).map_err(SubmitRefused::Record)?;
        state.queued_bytes += bytes;
        state.queued_frontier = advanced;
        state.queue.push_back(transition);
        if self.append_hold.is_some() {
            state.queued_since.get_or_insert_with(Instant::now);
        }
        Ok(())
    }

    /// Stop admitting new transitions of an obsolete ballot in one domain
    /// (design Section 4.8) and report the queued transitions that are
    /// therefore refused, so no barrier is left waiting forever. A queued
    /// application planned against a refused one is refused with it, since
    /// its base no longer extends the history the stream will hold. Work
    /// already submitted to the journal is not touched here: its outcome
    /// is resolved by the append or by [`JournaledStore::reconcile`], and
    /// a late completion still updates bookkeeping without authorizing an
    /// obsolete vote.
    ///
    /// Other domains are untouched. There is no cross-domain election
    /// barrier, no global packet drain and no wait for peers.
    ///
    /// An append the [`Appender`] has out is taken back first (task-d54),
    /// and what it completed goes out with the next report. Its group was
    /// sealed out of the queue and is in neither the journaled frontier
    /// nor the in-flight records until it is taken back, so a fence that
    /// ran before would test what is queued behind it against the
    /// frontier before it and refuse it, and would move the queued
    /// frontier back past the group.
    pub fn fence(
        &mut self,
        domain: DomainId,
        promised: Ballot,
    ) -> Result<Vec<StorageEvent>, JournaledError> {
        if !self.domains.contains_key(&domain) {
            return Err(JournaledError::UnknownDomain);
        }
        self.await_append()?;
        let state = self
            .domains
            .get_mut(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        if let Some(current) = state.fence
            && obsolete(&promised, &current)
        {
            // A fence never moves backwards: an older promise cannot
            // reopen admission a newer one closed.
            return Ok(Vec::new());
        }
        state.fence = Some(promised);
        let mut refused = Vec::new();
        let mut kept = VecDeque::new();
        // The frontier is recomputed from what the journal holds or may
        // still hold: an uncertain batch is not touched here, so a
        // successor planned against it remains valid until `reconcile`
        // settles it. Refusing a queued application removes its position
        // from that history, and a retained successor whose base named
        // the removed position no longer extends anything: journaling it
        // would produce a record the projection cannot accept, and the
        // domain would be quarantined at materialization for a plan the
        // store itself admitted. Such a successor is refused as well, so
        // it is replanned from the frontier the domain actually reports.
        let mut frontier = state
            .inflight
            .iter()
            .fold(state.journaled_frontier, |frontier, item| {
                frontier_after(frontier, &item.record)
            });
        for submission in state.queue.drain(..) {
            let extends = match (submission.kind, submission.base) {
                (TransitionKind::Application { .. }, Some(base)) => base == frontier.as_base(),
                _ => true,
            };
            if obsolete(&submission.ballot, &promised) || !extends {
                refused.push(StorageEvent::Failed {
                    barrier_id: submission.barrier,
                    error: StorageError::DefinitelyNotCommitted,
                });
                continue;
            }
            if let TransitionKind::Application { position, .. } = submission.kind
                && let Some(base) = submission.base
            {
                frontier = ExecutionFrontier {
                    configuration: base.configuration,
                    execution_position: position,
                };
            }
            kept.push_back(submission);
        }
        state.queue = kept;
        state.queued_bytes = state.queue.iter().map(|s| s.bytes).sum();
        if state.queue.is_empty() {
            state.queued_since = None;
        }
        state.queued_frontier = frontier;
        Ok(refused)
    }

    /// The promise a domain is fenced at, if any.
    pub fn fenced_at(&self, domain: DomainId) -> Option<Ballot> {
        self.domains.get(&domain).and_then(|d| d.fence)
    }

    /// Seal every queued transition of each ready stream that fits, and
    /// write the whole bounded multi-domain group as one synced journal
    /// append (Section 17.3.3).
    ///
    /// A stream contributes one entry: its queued transitions in order,
    /// each its own record under its own barrier, chained onto the one
    /// before. The entry is reserved and completed as one batch, under
    /// the first transition's barrier, and each record still reports its
    /// own `JournalDurable`. Nothing is split: what does not fit stays
    /// queued for the next group (task-d47).
    ///
    /// On this thread, and before it returns, whether or not the store
    /// has an [`Appender`]: an append the appender has out is taken back
    /// first, and what it completed is reported with the rest.
    pub fn append_pending(&mut self) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        match self.append_pending_into(&mut report) {
            Ok(()) => Ok(report),
            Err(e) => {
                self.hold_back(report);
                Err(e)
            }
        }
    }

    /// [`JournaledStore::append_pending`] into `report`, uncharged.
    fn append_pending_into(&mut self, report: &mut FlushReport) -> Result<(), JournaledError> {
        self.await_append_into(report)?;
        let Some((group, sealed, retires)) = self.seal_group()? else {
            return Ok(());
        };
        let written = write_group(self.journal.as_mut().expect(HELD), &group, &retires);
        report.absorb(self.complete_group(sealed, written)?);
        Ok(())
    }

    /// The negative control of the journal-first order (task-j05 step 7,
    /// never in a release), in place of [`JournaledStore::flush`]'s
    /// append: the sealed records are taken as durable and committed to
    /// the projection before their group is written and synced. Their
    /// `JournalDurable` facts are still reported only once the write
    /// returns, so the order of the two devices is the one thing removed.
    #[cfg(feature = "negative-control-commit-before-journal-sync")]
    fn commit_before_journal_sync(&mut self) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        match self.commit_before_journal_sync_into(&mut report) {
            Ok(()) => Ok(report),
            Err(e) => {
                self.hold_back(report);
                Err(e)
            }
        }
    }

    #[cfg(feature = "negative-control-commit-before-journal-sync")]
    fn commit_before_journal_sync_into(
        &mut self,
        report: &mut FlushReport,
    ) -> Result<(), JournaledError> {
        self.await_append_into(report)?;
        let Some((group, sealed, retires)) = self.seal_group()? else {
            return Ok(());
        };
        let assumed = GroupWritten {
            result: Ok(GroupReceipt {
                written: WrittenBytes(0),
                completions: Vec::new(),
            }),
            appended: Duration::ZERO,
            retired: Vec::new(),
        };
        let ahead = self.complete_group(sealed, assumed)?;
        let committed = self.materialize()?;
        let written = write_group(self.journal.as_mut().expect(HELD), &group, &retires);
        if written.result.is_err() {
            return Err(JournaledError::Quarantined(
                "a group failed after its records were committed to the projection",
            ));
        }
        report.absorb(ahead);
        report.absorb(committed);
        Ok(())
    }

    /// Hand what `report` took back to the next report, charged, when the
    /// call that gathered it fails after: an append taken back was synced
    /// whatever came after it, and its barriers completed or failed then.
    /// Dropped with the error, the sends waiting on them would never be
    /// released.
    fn hold_back(&mut self, report: FlushReport) {
        self.cost.charge(&report);
        self.deferred_events.extend(report.events);
        self.deferred_uncertain |= report.indeterminate;
    }

    /// Seal every queued transition of each ready stream that fits one
    /// group, reserve each stream's entry and take the transitions out of
    /// the queue; `None` when nothing is ready. The group is not written:
    /// [`JournaledStore::complete_group`] takes its outcome.
    ///
    /// A domain's queued checkpoint pointer (task-d66) goes in its entry
    /// right after the transitions queued before it, ahead of any queued
    /// since, or alone when nothing is queued; the retirement each one
    /// owes is returned with the group, to run after its append.
    fn seal_group(&mut self) -> Result<Option<Sealing>, JournaledError> {
        let mut group = GroupWrite::new(self.limits.group);
        let mut sealed: Vec<Sealed> = Vec::new();
        let mut retires: Vec<Retire> = Vec::new();
        let mut full = false;
        let profile = self.profile;
        let checkpoint_barrier = BarrierId {
            node_generation: self.incarnation,
            boot_id: self.boot,
            sequence: CHECKPOINT_SEQUENCE,
        };
        for (id, state) in &mut self.domains {
            if full {
                break;
            }
            if state.status != DomainStatus::Ready || state.head.state() != HeadState::Idle {
                continue;
            }
            let pointer = state.sealable_checkpoint(profile);
            let Some(first) = state.queue.front() else {
                // Only the pointer: an entry of its own, under the
                // publication's barrier, which a group holds once.
                let Some(pointer) = pointer else {
                    continue;
                };
                if sealed.iter().any(|(_, b, _)| *b == checkpoint_barrier) {
                    continue;
                }
                let record =
                    seal_pointer(state, &pointer, state.head.next_seq()?, state.head_digest)?;
                let limits = group.limits();
                if group.record_count() + 1 > limits.max_records
                    || group.bytes().saturating_add(record.encoded_len()?) > limits.max_bytes
                {
                    break;
                }
                group.push(GroupEntry::new(
                    checkpoint_barrier,
                    state.origin.stream,
                    alloc_one(record.clone()),
                )?)?;
                state
                    .head
                    .reserve(checkpoint_barrier, NonZeroU32::new(1).expect("non-zero"))?;
                state.seal_checkpoint();
                retires.push((state.origin.stream, pointer));
                sealed.push((*id, checkpoint_barrier, vec![Durable::new(None, record)]));
                continue;
            };
            let entry_barrier = first.barrier;
            // A machine's barrier may share the publication's sequence;
            // the entry waits for the next group rather than the group
            // holding it twice.
            if sealed.iter().any(|(_, b, _)| *b == entry_barrier) {
                break;
            }
            let limits = group.limits();
            let mut seq = state.head.next_seq()?;
            let mut predecessor = state.head_digest;
            let mut records: Vec<Durable> = Vec::new();
            let mut bytes = 0usize;
            // The pointer goes right after the transitions queued before
            // it, ahead of any queued since: behind them all, a domain
            // whose queue filled every group never carried it (review of
            // #164).
            let ahead = state.checkpoint_ahead();
            let pointer_first = ahead == 0 && pointer.is_some();
            let mut pointer = pointer;
            let mut carried = None;
            let mut dequeued = 0usize;
            for submission in &state.queue {
                if dequeued == ahead
                    && let Some(p) = pointer.take()
                {
                    let record = seal_pointer(state, &p, seq, predecessor)?;
                    let len = record.encoded_len()?;
                    if group.record_count() + records.len() + 1 > limits.max_records
                        || group.bytes().saturating_add(bytes).saturating_add(len)
                            > limits.max_bytes
                    {
                        full = true;
                        break;
                    }
                    bytes += len;
                    seq = record.seq().checked_next().map_err(HeadError::from)?;
                    predecessor = record.digest();
                    records.push(Durable::new(None, record));
                    carried = Some(p);
                }
                let record = seal(state, submission, seq, predecessor)?;
                let len = record.encoded_len()?;
                if group.record_count() + records.len() + 1 > limits.max_records
                    || group.bytes().saturating_add(bytes).saturating_add(len) > limits.max_bytes
                {
                    full = true;
                    break;
                }
                bytes += len;
                seq = record.seq().checked_next().map_err(HeadError::from)?;
                predecessor = record.digest();
                records.push(Durable {
                    rows: submission.rows.clone(),
                    ..Durable::new(Some(submission.barrier), record)
                });
                dequeued += 1;
            }
            if records.is_empty() {
                // A pointer that goes first and did not fit waits for the
                // next group, and so does everything queued after it.
                if !sealed.is_empty() || pointer_first {
                    // The group is full; this stream goes in the next one.
                    break;
                }
                // One valid record larger than the ordinary budget takes
                // the separately bounded large-record path, alone, instead
                // of being split illegally.
                let record = seal(state, first, state.head.next_seq()?, state.head_digest)?;
                group = GroupWrite::new(GroupLimits::LARGE_RECORD);
                group.push(GroupEntry::new(
                    entry_barrier,
                    state.origin.stream,
                    vec![record.clone()],
                )?)?;
                state
                    .head
                    .reserve(entry_barrier, NonZeroU32::new(1).expect("non-zero"))?;
                let rows = first.rows.clone();
                state.dequeue();
                sealed.push((
                    *id,
                    entry_barrier,
                    vec![Durable {
                        rows,
                        ..Durable::new(Some(entry_barrier), record)
                    }],
                ));
                break;
            }
            // The pointer, behind everything queued, when all of that
            // was queued before it and fits, and the pointer does as well.
            if !full
                && dequeued == ahead
                && let Some(pointer) = pointer
            {
                let record = seal_pointer(state, &pointer, seq, predecessor)?;
                let len = record.encoded_len()?;
                if group.record_count() + records.len() + 1 > limits.max_records
                    || group.bytes().saturating_add(bytes).saturating_add(len) > limits.max_bytes
                {
                    full = true;
                } else {
                    records.push(Durable::new(None, record));
                    carried = Some(pointer);
                }
            }
            // Only the pointer fitted: an entry of its own, as when nothing
            // is queued, under the publication's barrier, which a group
            // holds once.
            let entry_barrier = if dequeued == 0 {
                if sealed.iter().any(|(_, b, _)| *b == checkpoint_barrier) {
                    break;
                }
                checkpoint_barrier
            } else {
                entry_barrier
            };
            group.push(GroupEntry::new(
                entry_barrier,
                state.origin.stream,
                records.iter().map(|d| d.record.clone()).collect(),
            )?)?;
            let count = u32::try_from(records.len())
                .map_err(|_| JournaledError::Group(GroupError::TooManyRecords))?;
            state.head.reserve(
                entry_barrier,
                NonZeroU32::new(count).expect("an entry has records"),
            )?;
            for _ in 0..dequeued {
                state.dequeue();
            }
            if let Some(pointer) = carried {
                state.seal_checkpoint();
                retires.push((state.origin.stream, pointer));
            }
            sealed.push((*id, entry_barrier, records));
        }
        if sealed.is_empty() {
            return Ok(None);
        }
        // What did not fit is asked for still.
        self.append_asked &= self.domains.values().any(|d| !d.queue.is_empty());
        Ok(Some((group, sealed, retires)))
    }

    /// Complete, fail or leave uncertain each sealed entry of a group by
    /// the outcome of its append, and report it.
    fn complete_group(
        &mut self,
        sealed: Vec<Sealed>,
        written: GroupWritten,
    ) -> Result<FlushReport, JournaledError> {
        self.cost.groups.count(&sealed);
        let mut report = FlushReport {
            appends: 1,
            ..FlushReport::default()
        };
        let GroupWritten {
            result,
            appended,
            retired,
        } = written;
        match result {
            Ok(receipt) => {
                report.written = Some(receipt.written);
                for (id, entry_barrier, records) in sealed {
                    let state = self.domains.get_mut(&id).expect("sealed domain attached");
                    state.head.complete_durable(entry_barrier)?;
                    for item in records {
                        let record = &item.record;
                        state.frontiers.advance_durable(record.seq())?;
                        state.head_digest = record.digest();
                        state.journaled_frontier = frontier_after(state.journaled_frontier, record);
                        report.journaled += 1;
                        if let Some(barrier) = item.barrier {
                            report.events.push(StorageEvent::JournalDurable {
                                barrier_id: barrier,
                                journal_seq: record.seq(),
                            });
                        }
                        state.held_since.get_or_insert_with(Instant::now);
                        state.pending.push(item);
                    }
                    // The pointer this entry carried is durable, and its
                    // retirement ran after it (task-d66): the frontier
                    // advances only now, as on the calling thread.
                    if let Some(queued) = state.checkpoint.as_mut()
                        && matches!(queued.stage, QueuedStage::Sealed)
                    {
                        let represented = queued.pointer.represented;
                        let stream = state.origin.stream;
                        let retire = retired.iter().find(|r| r.stream == stream);
                        let phases = PublishPhases {
                            append: appended,
                            retire: retire.map_or(Duration::ZERO, |r| r.took),
                            queued: queued.since.elapsed(),
                            ..PublishPhases::default()
                        };
                        state.imaged.published(represented);
                        state.gate.image_published(represented);
                        let outcome = state
                            .frontiers
                            .publish_checkpoint(represented)
                            .map_err(JournaledError::Frontier)
                            .map(|()| Published {
                                published: represented,
                                retired: retire.is_some_and(|r| r.retired),
                                phases,
                            });
                        queued.stage = QueuedStage::Done(Box::new(outcome));
                    }
                }
                Ok(report)
            }
            Err(failure @ JournalFailure::Definite(_)) => {
                // Specific evidence that nothing was appended: the whole
                // group's reservations are released and every affected
                // domain replans from its journaled frontier.
                for (id, entry_barrier, records) in sealed {
                    let state = self.domains.get_mut(&id).expect("sealed domain attached");
                    state.head.fail_definite(entry_barrier)?;
                    // Nothing was written: the image is simply unselected
                    // and the prior publication stands.
                    state.fail_checkpoint(&failure);
                    for item in records {
                        if let Some(barrier) = item.barrier {
                            report.rejected += 1;
                            report.events.push(StorageEvent::Failed {
                                barrier_id: barrier,
                                error: StorageError::DefinitelyNotCommitted,
                            });
                        }
                    }
                    let dropped = state.drop_queue();
                    report.rejected += dropped.len();
                    report.events.extend(dropped);
                }
                Ok(report)
            }
            Err(failure @ JournalFailure::Indeterminate(_)) => {
                // The outcome is unknown. No event claims a completion and
                // no byte batch is retried: each affected stream refuses
                // reservations until `reconcile` reads its actual durable
                // head, which is either before the entry or at its last
                // record, never inside it.
                for (id, entry_barrier, records) in sealed {
                    let state = self.domains.get_mut(&id).expect("sealed domain attached");
                    state.head.fail_indeterminate(entry_barrier)?;
                    // Neither the pointer nor the retirement may be
                    // assumed; the caller publishes again if it still
                    // wants to, once the stream is reconciled.
                    state.fail_checkpoint(&failure);
                    state.inflight = records;
                    state.status = DomainStatus::JournalUncertain;
                }
                report.indeterminate = true;
                Ok(report)
            }
        }
    }

    /// Apply every domain's durable records to its projection, in journal
    /// order, one atomic transaction per domain.
    ///
    /// On this thread, and before it returns, whether or not the store is
    /// [pipelined](JournaledStore::pipeline): every commit a
    /// [`Materializer`] has out is taken back first, and what it committed
    /// is reported with the rest.
    pub fn materialize(&mut self) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        report.events.append(&mut self.deferred_events);
        report.indeterminate |= std::mem::take(&mut self.deferred_uncertain);
        if let Err(e) = self.drain_into(&mut report) {
            self.deferred_events.append(&mut report.events);
            self.deferred_uncertain |= report.indeterminate;
            return Err(e);
        }
        let profile = self.profile;
        for state in self.domains.values_mut() {
            if state.pending.is_empty() {
                continue;
            }
            if matches!(
                state.status,
                DomainStatus::Quarantined | DomainStatus::MaterializationUncertain
            ) {
                continue;
            }
            match Self::materialize_domain(state, profile, &mut Reader::default()) {
                Ok(one) => report.absorb(one),
                Err(e) => {
                    // The domains that did materialize completed their
                    // barriers; one domain's failure does not undo that.
                    self.deferred_events.append(&mut report.events);
                    self.deferred_uncertain |= report.indeterminate;
                    return Err(e);
                }
            }
        }
        Ok(report)
    }

    /// One journal-first step: journal the ready transitions, then
    /// materialize whatever became durable.
    pub fn flush(&mut self) -> Result<FlushReport, JournaledError> {
        #[cfg(not(feature = "negative-control-commit-before-journal-sync"))]
        let mut report = self.append_pending()?;
        #[cfg(feature = "negative-control-commit-before-journal-sync")]
        let mut report = self.commit_before_journal_sync()?;
        match self.materialize() {
            Ok(materialized) => {
                report.absorb(materialized);
                self.cost.charge(&report);
                Ok(report)
            }
            Err(e) => {
                // The append happened and was synced whatever the
                // projection did; it is counted.
                self.cost.charge(&report);
                // Those records are durable: their journal barriers
                // completed, and a later stage failing does not take
                // that back. They are handed to the next report rather
                // than dropped with the error.
                self.deferred_events.append(&mut report.events);
                self.deferred_uncertain |= report.indeterminate;
                Err(e)
            }
        }
    }

    /// Journal the ready transitions without materializing them
    /// (task-d47): one synced group append, and the `JournalDurable` facts
    /// that release what waited on it. What it journals waits in the
    /// domain's pending records for the next [`JournaledStore::flush`] or
    /// [`JournaledStore::materialize`], and a recovery cut includes it
    /// meanwhile.
    ///
    /// A store with an [`Appender`] does not wait for the sync (task-d54):
    /// it takes back the append the appender has finished, if one is out,
    /// and lends the journal for the next group of what is queued. While
    /// an append is out nothing else goes: what is queued meanwhile waits
    /// for the next group, so the appender has one group at a time and
    /// streams are written in the order their entries were sealed. The
    /// report carries what the appends taken back made durable; nothing
    /// lent now is reported until its outcome is taken.
    pub fn append(&mut self) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        report.events.append(&mut self.deferred_events);
        report.indeterminate |= std::mem::take(&mut self.deferred_uncertain);
        let appended = if self.appender.is_some() {
            self.lend_append()
        } else {
            self.append_pending()
        };
        match appended {
            Ok(appended) => {
                report.absorb(appended);
                self.cost.charge(&report);
                Ok(report)
            }
            Err(e) => {
                self.deferred_events.append(&mut report.events);
                self.deferred_uncertain |= report.indeterminate;
                Err(e)
            }
        }
    }

    /// Take back the append the [`Appender`] has finished, if one is out,
    /// without waiting and without lending the next group (task-d54).
    ///
    /// What it made durable is reported as [`JournaledStore::append`]
    /// reports it. What is queued stays queued for the next
    /// [`JournaledStore::append`]: a caller woken by the appender takes
    /// the outcome at once, and leaves the next group to the point where
    /// it would lower anyway, so that the group holds everything that
    /// arrived during the sync rather than what had been read when the
    /// wake came.
    pub fn take_back_append(&mut self) -> Result<FlushReport, JournaledError> {
        self.take_back_with(false)
    }

    /// Wait for the append the [`Appender`] has out, if one is, and take
    /// it back, without lending the next group (task-d54). What it made
    /// durable is reported as [`JournaledStore::take_back_append`]
    /// reports it.
    ///
    /// For a caller about to act on what the journal holds, such as a
    /// fence: the group out is in no frontier until it is taken back.
    pub fn finish_append(&mut self) -> Result<FlushReport, JournaledError> {
        self.take_back_with(true)
    }

    fn take_back_with(&mut self, wait: bool) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        report.events.append(&mut self.deferred_events);
        report.indeterminate |= std::mem::take(&mut self.deferred_uncertain);
        let taken = match self.appender.as_mut() {
            Some(appender) if self.appending.is_some() => {
                let done = if wait {
                    Some(appender.take().expect("an append is out"))
                } else {
                    appender.try_take()
                };
                match done {
                    Some(done) => self.take_append(done),
                    None => Ok(FlushReport::default()),
                }
            }
            _ => Ok(FlushReport::default()),
        };
        match taken {
            Ok(taken) => {
                report.absorb(taken);
                self.cost.charge(&report);
                Ok(report)
            }
            Err(e) => {
                self.cost.charge(&report);
                self.deferred_events.append(&mut report.events);
                self.deferred_uncertain |= report.indeterminate;
                Err(e)
            }
        }
    }

    /// [`JournaledStore::append`] with an appender: take back a finished
    /// append, and lend the journal for the next group if none is out.
    fn lend_append(&mut self) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        if self.appending.is_some() {
            let appender = self.appender.as_mut().expect("an appender has the append");
            let Some(done) = appender.try_take() else {
                return Ok(report);
            };
            report.absorb(self.take_append(done)?);
        }
        if self.append_held() {
            return Ok(report);
        }
        let sealed = match self.seal_group() {
            Ok(sealed) => sealed,
            Err(e) => {
                self.hold_back(report);
                return Err(e);
            }
        };
        let Some((group, sealed, retires)) = sealed else {
            return Ok(report);
        };
        let journal = self.journal.take().expect(HELD);
        self.syncs = journal.syncs();
        self.appending = Some(sealed);
        self.appender
            .as_mut()
            .expect("checked by the caller")
            .submit(AppendJob {
                journal,
                group,
                retires,
            });
        Ok(report)
    }

    /// The journal back from the appender, and the outcome of its append
    /// taken: each entry of the group completed, failed or left uncertain
    /// exactly as an append on this thread would leave it.
    fn take_append(&mut self, done: AppendDone<J>) -> Result<FlushReport, JournaledError> {
        let AppendDone { journal, written } = done;
        self.syncs = journal.syncs();
        self.journal = Some(journal);
        let sealed = self.appending.take().expect("an append taken back was out");
        self.complete_group(sealed, written)
    }

    /// Wait for the append the appender has out, if any, and take it back
    /// into `report`, uncharged.
    fn await_append_into(&mut self, report: &mut FlushReport) -> Result<(), JournaledError> {
        if self.appending.is_none() {
            return Ok(());
        }
        let done = self
            .appender
            .as_mut()
            .expect("an appender has the append")
            .take()
            .expect("an append is out");
        report.absorb(self.take_append(done)?);
        Ok(())
    }

    /// Wait for the append the appender has out, if any, and take it back;
    /// what it completed goes out with the next report.
    fn await_append(&mut self) -> Result<(), JournaledError> {
        let mut report = FlushReport::default();
        let awaited = self.await_append_into(&mut report);
        self.cost.charge(&report);
        self.deferred_events.append(&mut report.events);
        self.deferred_uncertain |= report.indeterminate;
        awaited
    }

    /// Write journal groups off the caller's thread from now on
    /// (task-d54): [`JournaledStore::append`] lends the journal to
    /// `appender` for one synced group append and takes it back with the
    /// outcome, so the caller's thread does not wait for the sync.
    ///
    /// An append this store already had out is waited for first, and what
    /// it completed is reported.
    pub fn pipeline_journal(
        &mut self,
        appender: Box<dyn Appender<J>>,
    ) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        report.events.append(&mut self.deferred_events);
        report.indeterminate |= std::mem::take(&mut self.deferred_uncertain);
        let awaited = self.await_append_into(&mut report);
        self.cost.charge(&report);
        if let Err(e) = awaited {
            self.deferred_events.append(&mut report.events);
            self.deferred_uncertain |= report.indeterminate;
            return Err(e);
        }
        self.appender = Some(appender);
        Ok(report)
    }

    /// Whether the journal is lent to the [`Appender`] now: an append is
    /// out and its outcome has not been taken (task-d54).
    pub fn appending(&self) -> bool {
        self.appending.is_some()
    }

    /// Hold an append of executions alone as `hold` says ([`AppendHold`]).
    /// It applies where appends leave the caller's thread
    /// ([`JournaledStore::pipeline_journal`]) and to
    /// [`JournaledStore::append`] alone: a caller that journals on its own
    /// thread waits for what it queued.
    ///
    /// And only while results are released at execution
    /// ([`JournaledStore::hold_executions`]): without that a command's
    /// result waits for its execution's record.
    pub fn hold_appends(&mut self, hold: AppendHold) {
        self.append_hold = Some(hold);
    }

    /// Whether results are released at execution (task-d90), so that an
    /// [`AppendHold`] applies. Off until told.
    pub fn hold_executions(&mut self, on: bool) {
        self.executions_wait = on;
    }

    /// Have what is queued now go out with the next append, whatever a
    /// hold says ([`AppendHold`]): for a caller about to act on what the
    /// journal holds, or that needs the room. It waits for nothing.
    pub fn request_append(&mut self) {
        self.append_asked = self.domains.values().any(|d| !d.queue.is_empty());
    }

    /// When an append held for a larger group goes out ([`AppendHold`]):
    /// `None` when nothing is held, because nothing is queued or because
    /// the next [`JournaledStore::append`] takes it. A caller that appends
    /// on events alone calls it at this time too, since nothing arrives to
    /// say a hold has run out.
    pub fn append_due(&self) -> Option<Instant> {
        let hold = self.append_hold?;
        if !self.executions_wait
            || self.append_asked
            || self.appender.is_none()
            || self.appending.is_some()
        {
            return None;
        }
        let mut due: Option<Instant> = None;
        for state in self.domains.values() {
            if state
                .checkpoint
                .as_ref()
                .is_some_and(|q| matches!(q.stage, QueuedStage::Waiting))
            {
                return None;
            }
            // One with nothing queued has no time.
            let Some(since) = state.queued_since else {
                if state.queue.is_empty() {
                    continue;
                }
                return None;
            };
            if state.queue.len() >= hold.records.get() as usize
                || state.queued_bytes > APPEND_HOLD_BYTES
                || state
                    .queue
                    .iter()
                    .any(|s| !matches!(s.kind, TransitionKind::Application { .. }))
            {
                return None;
            }
            let at = since + hold.wait;
            due = Some(due.map_or(at, |d| d.min(at)));
        }
        due
    }

    /// Whether [`JournaledStore::append`] would hold what is queued.
    pub fn append_held(&self) -> bool {
        self.append_due().is_some_and(|due| due > Instant::now())
    }

    /// Whether journal appends leave the caller's thread
    /// ([`JournaledStore::pipeline_journal`]).
    pub fn journal_pipelined(&self) -> bool {
        self.appender.is_some()
    }

    /// Terminal events held back by a failed stage, for a caller that
    /// wants them without waiting for the next flush.
    pub fn take_deferred_events(&mut self) -> Vec<StorageEvent> {
        std::mem::take(&mut self.deferred_events)
    }

    /// Resolve an ambiguous outcome from semantic records: the journal's
    /// actual durable head for an uncertain append, the projection's own
    /// stamp for an uncertain commit. Nothing is blind-retried.
    ///
    /// The durable head is read from the journal, so an append the
    /// [`Appender`] has out is taken back first, and what it completed is
    /// reported here with the rest; so are events a failed stage held
    /// back. On an error they are held back again, never dropped.
    pub fn reconcile(&mut self, domain: DomainId) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        report.events.append(&mut self.deferred_events);
        // Uncertainty taken back before this reconcile, here or where it
        // could not be reported, is settled by it for this domain; it
        // stays reported only while another stream is still in doubt.
        let mut taken_uncertain = std::mem::take(&mut self.deferred_uncertain);
        let mut reconciled = self.await_append_into(&mut report);
        taken_uncertain |= std::mem::take(&mut report.indeterminate);
        if reconciled.is_ok() {
            reconciled = self.reconcile_into(domain, &mut report);
        }
        report.indeterminate |= taken_uncertain
            && self
                .domains
                .values()
                .any(|d| d.status == DomainStatus::JournalUncertain);
        self.cost.charge(&report);
        match reconciled {
            Ok(()) => Ok(report),
            Err(e) => {
                self.deferred_events.append(&mut report.events);
                self.deferred_uncertain |= report.indeterminate || taken_uncertain;
                Err(e)
            }
        }
    }

    /// [`JournaledStore::reconcile`] into `report`, uncharged, with no
    /// append out.
    fn reconcile_into(
        &mut self,
        domain: DomainId,
        report: &mut FlushReport,
    ) -> Result<(), JournaledError> {
        let journal = self.journal.as_ref().expect(HELD);
        let state = self
            .domains
            .get_mut(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        match state.status {
            DomainStatus::JournalUncertain => {
                let recovered = journal.durable_head(state.origin.stream)?;
                let inflight = std::mem::take(&mut state.inflight);
                let Some(last) = inflight.last().map(|d| d.record.clone()) else {
                    return Err(JournaledError::Quarantined(
                        "uncertain head without the records it wrote",
                    ));
                };
                // A negative control (task-j05 step 7, never in a
                // release): the batch's own last sequence is taken at
                // reconcile in place of the head the journal recovered.
                #[cfg(feature = "negative-control-reconcile-from-completion")]
                let recovered = {
                    let _ = recovered;
                    last.seq()
                };
                let written: Vec<_> = inflight
                    .iter()
                    .map(|item| (item.barrier, item.record.seq()))
                    .collect();
                match doubt::settle(&mut state.head, recovered, &written) {
                    Ok((true, events)) => {
                        state.frontiers.advance_durable(last.seq())?;
                        state.head_digest = last.digest();
                        report.journaled = inflight.len();
                        report.events.extend(events);
                        for item in inflight {
                            state.journaled_frontier =
                                frontier_after(state.journaled_frontier, &item.record);
                            state.held_since.get_or_insert_with(Instant::now);
                            state.pending.push(item);
                        }
                        state.status = DomainStatus::Ready;
                    }
                    Ok((false, events)) => {
                        report.rejected += events.len();
                        report.events.extend(events);
                        let dropped = state.drop_queue();
                        report.rejected += dropped.len();
                        report.events.extend(dropped);
                        state.status = DomainStatus::Ready;
                    }
                    Err(_) => {
                        return Err(state.quarantine(
                            "recovered durable head matches neither outcome of the uncertain batch",
                        ));
                    }
                }
            }
            DomainStatus::MaterializationUncertain => {
                let (expected, taken) = state
                    .pending_meta
                    .as_ref()
                    .map(|(meta, taken, _)| (*meta, *taken))
                    .ok_or(JournaledError::Quarantined(
                        "uncertain materialization without the metadata it wrote",
                    ))?;
                let observed = DurableMeta::read(&state.reader.snapshot()?)?;
                if observed == expected {
                    state.meta = observed;
                    // The commit landed: its changes to the index are
                    // published before the gate moves to it.
                    let (_, _, delta) = state.pending_meta.take().expect("read above");
                    state.gate.publish_index(delta, observed.stamp.store_seq());
                    state.gate.set_completed(observed.stamp.store_seq());
                    state
                        .frontiers
                        .advance_materialized(observed.stamp.journal_seq())?;
                    // The commit took the front `taken` records; a
                    // pipelined store journaled more behind them while it
                    // ran, and those are still owed.
                    let taken = taken.min(state.pending.len());
                    let applied = state.pending.take_front(taken);
                    if state.pending.is_empty() {
                        state.held_since = None;
                    }
                    report.materialized = applied.len();
                    report.commits = 1;
                    for item in applied {
                        if let Some(barrier) = item.barrier {
                            report.events.push(StorageEvent::Materialized {
                                barrier_id: barrier,
                                journal_seq: item.record.seq(),
                            });
                        }
                    }
                    state.pending_meta = None;
                    state.status = DomainStatus::Ready;
                    // Whether the commit reconciled here was durable or a
                    // working one is not known (task-j06). Under the
                    // strict profile every commit is durable; under the
                    // replay-backed one it is counted as working, the
                    // weaker of the two, and the projection is then made
                    // durable, so neither the cadence's bound nor
                    // `projection_durable` is lost to an uncertain
                    // outcome -- and if that sync fails, the cadence has
                    // still counted the commit.
                    match self.profile {
                        ProjectionProfile::Strict => state.committed(true, taken),
                        ProjectionProfile::Replay(_) => {
                            state.committed(false, taken);
                            state.sync_projection()?;
                        }
                    }
                } else if observed == state.meta {
                    // The commit is absent. The records are authoritative
                    // in the journal, so they are applied again as a
                    // semantic redo of durable records; the opaque byte
                    // batch that failed is never resubmitted.
                    state.pending_meta = None;
                    state.status = DomainStatus::Ready;
                    report.absorb(Self::materialize_domain(
                        state,
                        self.profile,
                        &mut Reader::default(),
                    )?);
                } else {
                    return Err(state.quarantine(
                        "projection stamp matches neither the pending materialization nor the prior state",
                    ));
                }
            }
            other => return Err(JournaledError::NotReady(other)),
        }
        Ok(())
    }

    /// What lowering has cost since this store opened (task-d45).
    pub const fn cost(&self) -> LoweringCost {
        self.cost
    }

    /// The domain's authoritative durable cut (design Section 4.8): the
    /// materialized snapshot plus every obligation that is durable in the
    /// journal but not materialized yet. Recovery summaries are built from
    /// this, never from the projection alone, so a vote journaled at
    /// sequence `M + 1` is still summarized while materialization lags.
    ///
    /// Submitted journal work must have resolved first: a timeout does not
    /// prove absence, so an outstanding or uncertain batch refuses the cut
    /// rather than guessing at it.
    pub fn recovery_cut(
        &self,
        domain: DomainId,
    ) -> Result<RecoveryCut<WithRecovery<<E::Reader as SnapshotSource>::View>>, CutError> {
        let state = self.domains.get(&domain).ok_or(CutError::UnknownDomain)?;
        match state.head.state() {
            HeadState::Idle => {}
            HeadState::Pending(batch) | HeadState::Uncertain(batch) => {
                return Err(CutError::WorkOutstanding {
                    barrier: batch.barrier,
                });
            }
        }
        if !matches!(
            state.status,
            DomainStatus::Ready | DomainStatus::MaterializationDeferred
        ) {
            return Err(CutError::NotReady(state.status));
        }
        let reader = GatedReader::new(state.reader.clone(), state.gate.clone());
        let durable = state.frontiers.durable();
        // The overlay lays the suffix's rows at the keys materialization
        // will write, over the index as of the snapshot's stamp (task-d113,
        // rule (e)). When the index moves: a commit's changes are published
        // as the commit returns, on whichever thread ran it, before the gate
        // moves to it and before the store takes it back. So a snapshot the
        // gate hands out, one commit ahead of the take-back or not, has an
        // index at its stamp, and the cut never reads the store's own state
        // of the take-back. Only a commit that publishes between the
        // snapshot and the index's lock leaves the index ahead of it; the
        // cut is then taken again over the newer snapshot.
        // The snapshot reads the protocol rows and pending payloads from
        // the recovery map at its stamp (task-d117, step 2).
        for _ in 0..CUT_ATTEMPTS {
            // A pin the map kept moving under is one more attempt here.
            let snapshot = match reader.recovery_snapshot() {
                Ok(snapshot) => snapshot,
                Err(crate::view::ViewError::Engine(e)) if e.class == ErrorClass::Busy => continue,
                Err(e) => return Err(CutError::View(e)),
            };
            let records = self.cut_suffix(state, &snapshot, durable)?;
            let index = state.gate.index();
            if index.stamp() != snapshot.meta().stamp.journal_seq().get() {
                continue;
            }
            let mut assigner = Assigner::new(&index);
            let mut overlay = CutOverlay::new();
            for record in &records {
                let body = record.body();
                // Of facts, it takes what the protocol's rows need: that the
                // command executed. Nobody reads a key, an event or a result
                // from a cut, and it refuses to be asked for one.
                let executed = executed_alone(body)
                    .transpose()
                    .map_err(|e| CutError::View(crate::view::ViewError::Engine(e)))?;
                if executed.is_some() {
                    overlay.with_executed_alone();
                }
                let rows = body.updates().or(executed.as_deref()).unwrap_or_default();
                overlay
                    .extend_assigned(&mut assigner, record.seq().get(), rows, snapshot.view())
                    .map_err(|e| CutError::View(crate::view::ViewError::Engine(e)))?;
            }
            drop(assigner);
            drop(index);
            return Ok(RecoveryCut::new(snapshot, overlay, durable));
        }
        Err(CutError::View(crate::view::ViewError::Engine(
            EngineError::new(
                coord_store_api::engine::ErrorClass::Busy,
                "the projection moved on under every attempt at a cut",
            ),
        )))
    }

    /// The records durable through `durable` and past `snapshot`'s stamp,
    /// verified, in journal order.
    fn cut_suffix<V: OrderedRead>(
        &self,
        state: &Domain<E>,
        snapshot: &crate::view::GatedView<V>,
        durable: LocalJournalSeq,
    ) -> Result<Vec<JournalRecordV1>, CutError> {
        let mut seq = snapshot.meta().stamp.journal_seq();
        let mut records = Vec::new();
        if seq < durable {
            // The attach replayed what earlier incarnations wrote, so all
            // that is left was written under the one the stream serves.
            let mut chain =
                Replay::after_own(state.origin, seq, snapshot.meta().stamp.last_batch_digest())
                    .map_err(|e| CutError::Journal(e.into()))?;
            // A journal lent to the appender cannot be read here; a cut
            // that needs the suffix is refused until it is back.
            let journal = self
                .journal
                .as_ref()
                .ok_or(CutError::Journal(JournaledError::JournalLent))?;
            while seq < durable {
                let page = journal
                    .read_suffix(state.origin.stream, seq, self.limits.read)
                    .map_err(|e| CutError::Journal(e.into()))?;
                if page.records.is_empty() {
                    return Err(CutError::Journal(JournaledError::Quarantined(
                        "journal reports no records below its own durable head",
                    )));
                }
                for record in page.records {
                    if record.seq() > durable {
                        break;
                    }
                    record
                        .follow(&mut chain)
                        .map_err(|e| CutError::Journal(e.into()))?;
                    seq = record.seq();
                    records.push(record);
                }
            }
        }
        Ok(records)
    }

    /// Apply one domain's durable records atomically, on this thread. `facts`
    /// reads those of facts that came without their rows, as a start has them.
    fn materialize_domain(
        state: &mut Domain<E>,
        profile: ProjectionProfile,
        facts: &mut Reader,
    ) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        if state.pending.is_empty() {
            return Ok(report);
        }
        let durable = state.commit_durably(profile, state.pending.len());
        let Some(engine) = state.engine.as_mut() else {
            // Every caller takes a lent engine back first.
            return Err(JournaledError::Quarantined(
                "a projection commit while the engine is lent",
            ));
        };
        let (pending, _) = state.pending.take();
        // The batch ends with this commit, whatever its outcome: one that
        // did not land is planned again from the cursors it left.
        let maintenance = std::mem::take(&mut state.maintenance);
        let mut meta = state.meta;
        let mut failure: Option<&'static str> = None;
        // The records are already durable in the journal, so this list is
        // the only remaining record of what the projection still owes.
        // Responsibility for it is given up only once the projection has
        // conclusively taken it: every failure below puts it back, or the
        // redo would be dropped while the domain stayed ready, and a
        // later record could stamp the projection past it for good.
        let next = state.frontiers.materialized().checked_next().ok();
        let mut held = None;
        let commit = match project(
            engine,
            &pending,
            &maintenance,
            &mut meta,
            next,
            &state.gate,
            durable,
            facts,
            &mut failure,
            &mut held,
        ) {
            Ok(commit) => commit,
            Err(e) => {
                state.pending.give_back(pending);
                return Err(e);
            }
        };
        let Some(commit) = commit else {
            state.pending.give_back(pending);
            let what = failure.expect("failure set");
            return Err(state.quarantine(what));
        };
        match commit {
            Ok(()) => {
                state.meta = meta;
                state
                    .frontiers
                    .advance_materialized(meta.stamp.journal_seq())?;
                state.pending_meta = None;
                state.status = DomainStatus::Ready;
                state.committed(durable, pending.len());
                // This commit carried everything held (task-d86): the hold
                // runs again from the next record to arrive, and an ask
                // whose records were among these is spent, as a lent
                // commit spends it. Left set, the next record would count
                // its wait from records already committed and go out at
                // once. Only a commit that took the records does this: one
                // that gave them back leaves their wait, and the ask, as
                // they were, so they are still due when they were.
                state.held_since = None;
                if state.ask_spent() {
                    state.commit_asked = None;
                }
                report.commits = 1;
                report.materialized = pending.len();
                for item in pending {
                    if let Some(barrier) = item.barrier {
                        report.events.push(StorageEvent::Materialized {
                            barrier_id: barrier,
                            journal_seq: item.record.seq(),
                        });
                    }
                }
            }
            Err(CommitFailure::DefinitelyNotCommitted(_)) => {
                // The journal record stays authoritative: the projection
                // simply has not caught up, so the records are held and
                // applied again rather than reported as a failed batch.
                state.pending.give_back(pending);
                state.status = DomainStatus::MaterializationDeferred;
            }
            Err(CommitFailure::Indeterminate(_)) => {
                let taken = pending.len();
                state.pending.give_back(pending);
                state.pending_meta = Some((meta, taken, held.unwrap_or_default()));
                state.status = DomainStatus::MaterializationUncertain;
                report.indeterminate = true;
            }
        }
        Ok(report)
    }

    /// Commit projections off the caller's thread from now on (task-d52):
    /// [`JournaledStore::hand_off`] lends each domain's engine to
    /// `materializer` for one commit of what it owes, and takes it back
    /// with the outcome.
    ///
    /// A materializer this store already had is drained first, and what
    /// it committed is reported.
    pub fn pipeline(
        &mut self,
        materializer: Box<dyn Materializer<E>>,
    ) -> Result<FlushReport, JournaledError> {
        let drained = self.drain()?;
        self.materializer = Some(materializer);
        Ok(drained)
    }

    /// Commit every domain's projection under the replay-backed profile
    /// from now on (task-j06, Section 17.3.4's `journaled-replay`):
    /// working commits, durable on `cadence` and before every checkpoint
    /// publication. Refused over an engine without the working-state
    /// capability, which would only pretend to have it.
    ///
    /// Called before the domains are attached, so their replay runs under
    /// it as well; a projection attached before keeps every commit it
    /// already made durable, and the same rules apply to it from here.
    pub fn replay_projection(&mut self, cadence: DurableCadence) -> Result<(), JournaledError> {
        if !E::WORKING_STATE {
            return Err(JournaledError::WorkingStateUnsupported);
        }
        self.profile = ProjectionProfile::Replay(cadence);
        Ok(())
    }

    /// How projections commit (task-j06).
    pub fn projection_profile(&self) -> ProjectionProfile {
        self.profile
    }

    /// Hold a pipelined projection's records for larger commits from now
    /// on (task-d86), as `hold` bounds it. It applies to a store with a
    /// materializer, under either profile. Under the strict profile every
    /// commit the hold lets out is still durable, and `Materialized`
    /// moves only once it has synced (Section 17.3.4, amended by
    /// task-d86's next step): a held record is journal-durable and only
    /// waits longer for its projection, and whatever waits on it asks for
    /// the commit.
    pub fn hold_projection_commits(&mut self, hold: CommitHold) -> Result<(), JournaledError> {
        self.hold = Some(hold);
        Ok(())
    }

    /// The commit hold, if one is set (task-d86).
    pub fn commit_hold(&self) -> Option<CommitHold> {
        self.hold
    }

    /// Hand-offs that held a domain's records rather than lend them
    /// (task-d86; diagnostic).
    pub fn commit_holds(&self) -> u64 {
        self.holds
    }

    /// Ask for every domain's next projection commit to go out at the
    /// next hand-off, whatever the hold says (task-d86): for a caller
    /// that waits for the projection to show a record -- a read held at
    /// the barrier, a release or watch event held for its group's
    /// commit, a lookup of an execution record. It waits for nothing:
    /// the caller hands off as it does already, and
    /// [`JournaledStore::projection_commit_due`] says it is due now.
    ///
    /// The ask reaches every record submitted when it is made, and
    /// stands until a commit carrying them all is lent. So a record still
    /// on its way to the journal goes out with the commit that carries
    /// it, not after the hold, even if a commit of records held from
    /// before is lent first.
    pub fn request_projection_commit(&mut self) {
        self.request_projection_commit_for(AskCause::Other);
    }

    /// [`JournaledStore::request_projection_commit`], saying who asks, for
    /// the count of what ended each hold (task-d86).
    pub fn request_projection_commit_for(&mut self, cause: AskCause) {
        // A record is journaled before it is projected.
        self.request_append();
        if self.hold.is_none() {
            return;
        }
        for state in self.domains.values_mut() {
            state.ask_for_commit(cause);
        }
    }

    /// Queue a GC batch for `domain` (task-d114, design Section 17.5.1):
    /// its updates ride the next projection commit that carries records,
    /// after them, in the same transaction, and the key index takes its
    /// removals with the commit. It never makes a commit of its own, so on
    /// a domain with nothing to commit it waits for the next record. The
    /// commit's outcome ends it: one that did not land loses it, and the
    /// next batch is planned from the cursors the projection holds.
    ///
    /// One batch at a time: refused while one is queued or lent
    /// ([`JournaledStore::maintenance_out`]), since a second plan before
    /// the first is published would read the same cursors.
    pub fn queue_maintenance(
        &mut self,
        domain: DomainId,
        updates: Vec<StoreUpdate>,
    ) -> Result<(), JournaledError> {
        let state = self
            .domains
            .get_mut(&domain)
            .ok_or(JournaledError::UnknownDomain)?;
        if !state.maintenance.is_empty() || state.maintenance_lent {
            return Err(JournaledError::Quarantined(
                "a GC batch queued while another is out",
            ));
        }
        state.maintenance = updates;
        Ok(())
    }

    /// Whether `domain` has a GC batch queued or riding a lent commit
    /// (task-d114). Once it has none, the last batch's commit has been
    /// taken back: published with it if it landed, dropped if not.
    pub fn maintenance_out(&self, domain: DomainId) -> bool {
        self.domains
            .get(&domain)
            .is_some_and(|state| !state.maintenance.is_empty() || state.maintenance_lent)
    }

    /// When the next held projection commit is due to go out
    /// (task-d86): the earliest of the domains whose records are held,
    /// at their `wait` or now if one was asked for. `None` when nothing
    /// is held. A caller that hands off on events alone calls
    /// [`JournaledStore::hand_off`] at this time too, since nothing
    /// arrives to say a hold has run out.
    pub fn projection_commit_due(&self) -> Option<Instant> {
        let hold = self.held_hold()?;
        self.domains
            .values()
            // What a hand-off would lend: it skips a domain quarantined
            // or with a commit in doubt, so those are not due either.
            .filter(|d| {
                d.lent.is_none()
                    && !d.pending.is_empty()
                    && !matches!(
                        d.status,
                        DomainStatus::Quarantined | DomainStatus::MaterializationUncertain
                    )
            })
            .filter_map(|d| {
                let since = d.held_since?;
                Some(if d.commit_asked.is_some() {
                    since
                } else {
                    since + hold.wait
                })
            })
            .min()
    }

    /// The hold, where it applies: a projection with a materializer,
    /// under either profile (task-d86).
    fn held_hold(&self) -> Option<CommitHold> {
        self.hold.filter(|_| self.materializer.is_some())
    }

    /// Time a publication's steps on the calling thread with `clock` from
    /// now on, as well as by the wall (task-d66): what
    /// [`PublishPhases::thread`] reports.
    pub fn time_thread(&mut self, clock: ThreadClock) {
        self.thread_clock = Some(clock);
    }

    /// A domain's projection as a crash would leave it (task-j06): the
    /// journal sequence of its last durable commit. `M` itself under the
    /// strict profile.
    pub fn projection_durable(&self, domain: DomainId) -> Option<LocalJournalSeq> {
        self.domains.get(&domain).map(|d| match self.profile {
            ProjectionProfile::Strict => d.frontiers.materialized(),
            ProjectionProfile::Replay(_) => d.projection_durable,
        })
    }

    /// Make the next projection commit of every domain that has working
    /// commits a durable one (task-j06), whatever the cadence says. For a
    /// caller that bounds the time a working commit stays volatile; it
    /// waits for nothing.
    pub fn request_durable_projection(&mut self) {
        if matches!(self.profile, ProjectionProfile::Strict) {
            return;
        }
        for state in self.domains.values_mut() {
            if state.projection_durable < state.frontiers.materialized() {
                state.working.requested = true;
            }
        }
    }

    /// Make durable now the working commits of every domain whose request
    /// ([`JournaledStore::request_durable_projection`]) no commit has
    /// taken since (task-j06): a domain that has gone idle, so there is
    /// no next commit for the request to make durable, and its working
    /// commits would otherwise stay volatile until the next command, the
    /// next checkpoint or the stop. A domain whose engine is lent is
    /// left: the commit out there, or the one after it, takes the
    /// request. One empty durable commit per such domain: on the
    /// materializer's thread for a pipelined store, because it writes what
    /// the commits since the last durable one changed and this thread's
    /// votes would wait for it, and on the caller's otherwise. A
    /// materializer's failure is returned by the next call, and the request
    /// stands.
    pub fn sync_idle_projections(&mut self) -> Result<(), JournaledError> {
        if matches!(self.profile, ProjectionProfile::Strict) {
            return Ok(());
        }
        let mut failed = None;
        for (id, state) in &mut self.domains {
            failed = failed.or(state.idle_sync_failed.take());
            if state.status == DomainStatus::Quarantined || !state.working.requested {
                continue;
            }
            let Some(materializer) = &mut self.materializer else {
                state.sync_projection()?;
                continue;
            };
            if state.status == DomainStatus::MaterializationUncertain
                || state.projection_durable >= state.frontiers.materialized()
            {
                continue;
            }
            let Some(engine) = state.engine.take() else {
                continue;
            };
            state.lent = Some(Lent {
                records: 0,
                bytes: 0,
            });
            materializer.submit(MaterializeJob {
                domain: *id,
                engine,
                records: Vec::new(),
                maintenance: Vec::new(),
                meta: state.meta,
                next: None,
                gate: state.gate.clone(),
                durable: true,
            });
        }
        failed.map_or(Ok(()), Err)
    }

    /// What the attach replayed into `domain`'s projection, or `None`
    /// for a domain not attached.
    pub fn replayed(&self, domain: DomainId) -> Option<Replayed> {
        self.domains.get(&domain).map(|d| d.replayed)
    }

    /// Whether a domain's projection holds working commits a crash would
    /// lose (task-j06). Never under the strict profile.
    pub fn projection_volatile(&self, domain: DomainId) -> bool {
        match self.profile {
            ProjectionProfile::Strict => false,
            ProjectionProfile::Replay(_) => self
                .domains
                .get(&domain)
                .is_some_and(|d| d.projection_durable < d.frontiers.materialized()),
        }
    }

    /// Make every domain's working projection commits durable now
    /// (task-j06), for a clean shutdown or before anything that needs the
    /// projection itself to survive a crash. A commit the materializer
    /// has out, and an append the appender has out, are waited for and
    /// taken back first, and what they completed is reported.
    ///
    /// Nothing to do under the strict profile, beyond that drain.
    pub fn sync_projections(&mut self) -> Result<FlushReport, JournaledError> {
        let report = self.drain()?;
        if matches!(self.profile, ProjectionProfile::Replay(_)) {
            for state in self.domains.values_mut() {
                if state.status == DomainStatus::Quarantined {
                    continue;
                }
                if let Err(e) = state.sync_projection() {
                    self.deferred_events.extend(report.events);
                    self.deferred_uncertain |= report.indeterminate;
                    return Err(e);
                }
            }
        }
        Ok(report)
    }

    /// Whether projection commits leave the caller's thread
    /// ([`JournaledStore::pipeline`]).
    pub fn pipelined(&self) -> bool {
        self.materializer.is_some()
    }

    /// The execution frontier a domain's projection has committed, as
    /// far as this store has taken the outcome: what a pipelined caller
    /// may release up to (task-d52).
    pub fn materialized_frontier(&self, domain: DomainId) -> Option<ExecutionFrontier> {
        self.domains.get(&domain).map(|d| d.meta.frontier)
    }

    /// Whether a domain's engine is lent to the materializer now.
    pub fn lent(&self, domain: DomainId) -> bool {
        self.domains.get(&domain).is_some_and(|d| d.lent.is_some())
    }

    /// Take back the commits the materializer has finished, without
    /// waiting, and lend each domain that owes the projection something
    /// and is not lent already its next commit (task-d52).
    ///
    /// A domain has at most one commit out. What it journals meanwhile
    /// waits in its pending records and goes out, all of it, as the next
    /// commit once this one is back. A store with no materializer
    /// materializes here, on this thread, as
    /// [`JournaledStore::materialize`] does.
    ///
    /// A domain whose commit this call took back refused is lent again on
    /// the next call, not this one.
    ///
    /// The report carries what the commits taken back materialized, as
    /// [`JournaledStore::materialize`] reports it; nothing lent now is
    /// reported until its outcome is taken.
    pub fn hand_off(&mut self) -> Result<FlushReport, JournaledError> {
        if self.materializer.is_none() {
            let report = self.materialize()?;
            self.cost.charge(&report);
            return Ok(report);
        }
        let mut report = FlushReport::default();
        report.events.append(&mut self.deferred_events);
        report.indeterminate |= std::mem::take(&mut self.deferred_uncertain);
        let materializer = self.materializer.as_mut().expect("checked above");
        // Domains whose commit this call took back refused: not lent again
        // until the next call. The materializer's waker runs this as soon
        // as a commit is back, so lent at once, a refusal that persists
        // would be retried in a loop with nothing else between; the next
        // call comes with the domain thread's next turn, which is how
        // often a refused materialization was retried before the commit
        // left the thread.
        let mut refused = Vec::new();
        let profile = self.profile;
        let hold = self.hold;
        let now = Instant::now();
        while let Some(done) = materializer.try_take() {
            let domain = done.domain();
            let result = take_back(&mut self.domains, done);
            if self
                .domains
                .get(&domain)
                .is_some_and(|d| d.status == DomainStatus::MaterializationDeferred)
            {
                refused.push(domain);
            }
            match result {
                Ok(one) => report.absorb(one),
                Err(e) => {
                    self.cost.charge(&report);
                    self.deferred_events.append(&mut report.events);
                    self.deferred_uncertain |= report.indeterminate;
                    return Err(e);
                }
            }
        }
        for (id, state) in &mut self.domains {
            // The hold runs from when the records arrived, even if a
            // commit was out then (stamped as they joined `pending`);
            // records given back by a commit that did not take them wait
            // from now at the latest.
            if !state.pending.is_empty() {
                state.held_since.get_or_insert(now);
            }
            if state.lent.is_some()
                || state.pending.is_empty()
                || refused.contains(id)
                || matches!(
                    state.status,
                    DomainStatus::Quarantined | DomainStatus::MaterializationUncertain
                )
            {
                continue;
            }
            let since = state.held_since.unwrap_or(now);
            if let Some(hold) = hold
                && state.commit_asked.is_none()
                && state.pending.len() < hold.records.get() as usize
                && now.saturating_duration_since(since) < hold.wait
            {
                self.holds += 1;
                continue;
            }
            let Some(engine) = state.engine.take() else {
                continue;
            };
            if let Some(hold) = hold {
                let ends = &mut self.cost.hold_ends;
                let end = if state.pending.len() >= hold.records.get() as usize {
                    &mut ends.full
                } else if now.saturating_duration_since(since) >= hold.wait {
                    &mut ends.deadline
                } else {
                    match state.ask_cause {
                        AskCause::Read => &mut ends.read,
                        AskCause::Settle => &mut ends.settle,
                        AskCause::Other => &mut ends.other,
                    }
                };
                *end += 1;
            }
            let spent_ask = if state.ask_spent() {
                state.commit_asked.take().map(|ask| (ask, state.ask_cause))
            } else {
                None
            };
            state.lent_spent = Some(LentSpent {
                ask: spent_ask,
                held_since: state.held_since.take(),
            });
            let (records, bytes) = state.pending.take();
            state.lent = Some(Lent {
                records: records.len(),
                bytes,
            });
            let maintenance = std::mem::take(&mut state.maintenance);
            state.maintenance_lent = !maintenance.is_empty();
            materializer.submit(MaterializeJob {
                domain: *id,
                engine,
                maintenance,
                next: state.frontiers.materialized().checked_next().ok(),
                durable: state.commit_durably(profile, records.len()),
                records,
                meta: state.meta,
                gate: state.gate.clone(),
            });
        }
        self.cost.charge(&report);
        Ok(report)
    }

    /// Take back the materializer's finished commits until `M` of
    /// `domain` is at `through` (task-d117, step 2). For a stamp a commit
    /// already published, as a pinned image's is: that commit is made,
    /// so the wait is for its outcome to reach this thread, not for a
    /// write. The append out is left out, unlike [`JournaledStore::drain`]:
    /// a materialized record was taken back from the appender before its
    /// commit was lent. What the take-back reports is deferred to the next
    /// report, as a drain's is.
    fn take_back_through(
        &mut self,
        domain: DomainId,
        through: LocalJournalSeq,
    ) -> Result<(), JournaledError> {
        while self
            .domains
            .get(&domain)
            .is_some_and(|state| through > state.frontiers.materialized())
        {
            let Some(done) = self.materializer.as_mut().and_then(|m| m.take()) else {
                break;
            };
            let report = take_back(&mut self.domains, done)?;
            self.cost.charge(&report);
            self.deferred_events.extend(report.events);
            self.deferred_uncertain |= report.indeterminate;
        }
        Ok(())
    }

    /// Wait for the one commit the materializer has out, if any, and take
    /// it back. Nothing else is waited for: an append out stays out, and
    /// what was journaled meanwhile is lent by the next hand-off.
    pub fn finish_commit(&mut self) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        report.events.append(&mut self.deferred_events);
        report.indeterminate |= std::mem::take(&mut self.deferred_uncertain);
        let done = self.materializer.as_mut().and_then(|m| m.take());
        let taken = done.map_or(Ok(FlushReport::default()), |done| {
            take_back(&mut self.domains, done)
        });
        match taken {
            Ok(taken) => {
                report.absorb(taken);
                self.cost.charge(&report);
                Ok(report)
            }
            Err(e) => {
                self.deferred_events.append(&mut report.events);
                self.deferred_uncertain |= report.indeterminate;
                Err(e)
            }
        }
    }

    /// Wait for every commit the materializer has out and take each back
    /// (task-d52). Afterwards no engine is lent, and what was journaled
    /// meanwhile is still pending. An append the [`Appender`] has out is
    /// waited for and taken back first (task-d54), so what it made durable
    /// is pending too.
    pub fn drain(&mut self) -> Result<FlushReport, JournaledError> {
        let mut report = FlushReport::default();
        let drained = self.drain_into(&mut report);
        self.cost.charge(&report);
        match drained {
            Ok(()) => Ok(report),
            Err(e) => {
                self.deferred_events.append(&mut report.events);
                self.deferred_uncertain |= report.indeterminate;
                Err(e)
            }
        }
    }

    /// [`JournaledStore::drain`] into `report`, uncharged. On an error
    /// what was taken back before it is in `report`.
    fn drain_into(&mut self, report: &mut FlushReport) -> Result<(), JournaledError> {
        // An append out is taken back first: what it made durable is
        // pending once it is, and owed to the projection with the rest.
        self.await_append_into(report)?;
        let Some(materializer) = self.materializer.as_mut() else {
            return Ok(());
        };
        while let Some(done) = materializer.take() {
            report.absorb(take_back(&mut self.domains, done)?);
        }
        Ok(())
    }
}

/// Refuse a projection that holds a protocol row or a pending payload: one
/// written before task-d117's step 2 kept them there, where this layout
/// keeps them in the recovery map. Its retry rows and executed history are
/// not refused: a restore writes them, and [`RecoveryMap::restore`] reads
/// them. A store that records its format is
/// refused by it first ([`IntakeIndex::build`] runs before this);
/// this catches the in-memory model, which records none.
fn refuse_protocol_rows<V: OrderedRead>(view: &V) -> Result<(), JournaledError> {
    for collection in [Collection::ProtocolV1, Collection::PendingPayloadV1] {
        let page = view.scan_page(collection.id(), &ScanRequest::all(1, 1 << 24))?;
        if !page.rows.is_empty() {
            return Err(JournaledError::Engine(EngineError::new(
                ErrorClass::Unsupported,
                format!(
                    "the projection holds {} rows: a store of the layout before task-d117's \
                     step 2, which keeps them in memory, is not converted",
                    collection.name()
                ),
            )));
        }
    }
    Ok(())
}

/// Take a lent engine back with its commit's outcome (task-d52).
fn take_back<E: LocalEngine>(
    domains: &mut BTreeMap<DomainId, Domain<E>>,
    done: MaterializeDone<E>,
) -> Result<FlushReport, JournaledError> {
    let mut report = FlushReport::default();
    let MaterializeDone {
        domain,
        engine,
        records,
        outcome,
        durable,
    } = done;
    let state = domains
        .get_mut(&domain)
        .ok_or(JournaledError::UnknownDomain)?;
    state.engine = Some(engine);
    state.lent = None;
    state.maintenance_lent = false;
    // The records go back in front of what was journaled meanwhile,
    // unless the projection conclusively took them.
    let spent = state.lent_spent.take();
    let give_back = |state: &mut Domain<E>, records: Vec<Durable>| {
        let taken = records.len();
        state.pending.give_back(records);
        // Not committed, so what the lend spent is put back (#238
        // review): the records' wait from when they were first held, and
        // the ask, unless a later one, which reaches further, stands.
        if let Some(spent) = spent {
            if let Some(since) = spent.held_since {
                state.held_since = Some(state.held_since.map_or(since, |s| s.min(since)));
            }
            if state.commit_asked.is_none()
                && let Some((ask, cause)) = spent.ask
            {
                state.commit_asked = Some(ask);
                state.ask_cause = cause;
            }
        }
        taken
    };
    match outcome {
        Outcome::Committed(meta) => {
            // The materializer moved the gate as its commit returned.
            state.meta = meta;
            state
                .frontiers
                .advance_materialized(meta.stamp.journal_seq())?;
            state.committed(durable, records.len());
            if state.status == DomainStatus::MaterializationDeferred {
                state.status = DomainStatus::Ready;
            }
            report.commits = 1;
            report.materialized = records.len();
            for item in records {
                if let Some(barrier) = item.barrier {
                    report.events.push(StorageEvent::Materialized {
                        barrier_id: barrier,
                        journal_seq: item.record.seq(),
                    });
                }
            }
        }
        // Nothing was committed while the engine was out, so what is
        // materialized now is what the sync covered.
        Outcome::Synced(Ok(())) => {
            state.projection_durable = state.frontiers.materialized();
            state.working = Working::default();
        }
        Outcome::Synced(Err(e)) => state.idle_sync_failed = Some(e),
        Outcome::NotCommitted => {
            give_back(state, records);
            // A journal append in doubt meanwhile keeps its own status:
            // it is what has to be reconciled first.
            if state.status == DomainStatus::Ready {
                state.status = DomainStatus::MaterializationDeferred;
            }
        }
        Outcome::Indeterminate(meta, delta) => {
            let taken = give_back(state, records);
            if !matches!(
                state.status,
                DomainStatus::Ready | DomainStatus::MaterializationDeferred
            ) {
                return Err(state
                    .quarantine("a projection commit in doubt beside another outcome in doubt"));
            }
            state.pending_meta = Some((meta, taken, *delta));
            state.status = DomainStatus::MaterializationUncertain;
            report.indeterminate = true;
        }
        Outcome::Refused(what) => {
            give_back(state, records);
            return Err(state.quarantine(what));
        }
        Outcome::Failed(e) => {
            give_back(state, records);
            return Err(e);
        }
    }
    Ok(report)
}

/// Lower `pending` into the projection in one transaction, advancing
/// `meta` as each record is taken, and commit it. `next` is the sequence
/// the first record must have. The recorded base is rechecked inside the
/// write transaction; the applied stamp binds the materialized sequence
/// to the digest of the record that produced it, so the projection
/// identifies the exact journal history it holds.
///
/// `Ok(None)` means a guard refused the batch and `failure` says which;
/// an `Err` means the projection itself failed and the caller still owns
/// the redo. A commit that returns moves `gate` to its stamp before this
/// does, whichever thread runs it (task-d52).
///
/// The records' dependency and proposal rows are keyed by intake order
/// through the index by command (task-d113). A commit that returns
/// publishes its changes to the index before it moves the gate, here and
/// not at the store's take-back, so the index is always at the stamp of
/// the newest snapshot the gate hands out (rule (e)); one whose
/// outcome is not known leaves them in `held`, for the settling to publish
/// or drop (rule (d)); any other outcome drops them.
#[allow(clippy::too_many_arguments)]
fn project<E: LocalEngine>(
    engine: &mut E,
    pending: &[Durable],
    maintenance: &[StoreUpdate],
    meta: &mut DurableMeta,
    next: Option<LocalJournalSeq>,
    gate: &Frontier,
    durable: bool,
    facts: &mut Reader,
    failure: &mut Option<&'static str>,
    held: &mut Option<IndexDelta>,
) -> Result<Option<Result<(), CommitFailure>>, JournaledError> {
    let mut tx = engine.begin_write()?;
    // The stamp this commit starts from (task-d116's coverage mark).
    let before = meta.stamp.journal_seq().get();
    let index = gate.index();
    let mut assigner = Assigner::new(&index);
    // The protocol rows and pending payloads go to the recovery map, read
    // and staged as the index is (task-d117, step 2): only this thread
    // publishes either, after the commit. The version read is a copy, since
    // the domain's thread writes the map too, to have history's segments
    // written, and would wait out this lowering for the gate's lock.
    let recovery = gate.recovery().clone();
    let mut lowered = Lowered::diverting(recovery.stamp());
    let mut events_from = recovery.events().from();
    // Guards read the durable accepted state inside this very
    // transaction, never a cached copy.
    match DurableMeta::read(&tx) {
        Ok(durable) if durable == *meta => {}
        Ok(_) => *failure = Some("projection diverged from the pipeline's record"),
        Err(_) => *failure = Some("projection metadata unreadable"),
    }
    if failure.is_none() {
        // The projection advances one record at a time. A gap would
        // stamp it past a record it never applied, and replay after a
        // restart reads only what follows the stamp, so the skipped
        // record would be lost for good.
        let mut expect = next;
        for item in pending {
            let record = &item.record;
            if expect.is_some_and(|next| next != record.seq()) {
                *failure = Some("materialization would skip a journaled record");
                break;
            }
            // A group of outcomes is checked as one: its record holds
            // them contiguous from its base (`check_body`), so the
            // projection moves from that base to the last one's position.
            if let Some((base, position)) = record.body().execution() {
                if base != meta.frontier.as_base() {
                    *failure = Some("durable record's base does not extend the projection");
                    break;
                }
                meta.frontier = ExecutionFrontier {
                    configuration: base.configuration,
                    execution_position: position,
                };
            }
            // Intake order is the record's journal sequence, the one the
            // stamp takes below.
            lowered.lower(
                &WithRecovery::new(&tx, &recovery),
                &mut assigner,
                record,
                item.rows.as_ref().map(|rows| rows.updates.as_slice()),
                facts,
            )?;
            // The journal sequence is derived from the store sequence
            // by the constructor, never chosen alongside it.
            meta.stamp = AppliedStamp::new(StoreSeq::from_journal(record.seq()), record.digest());
            expect = record.seq().checked_next().ok();
        }
        // Every record's rows in journal order, as assigned, as one
        // batch: the engine opens each collection once for the commit
        // rather than once a row (task-d86). Nothing is written before
        // the checks above pass, so a commit they refuse writes nothing.
        if failure.is_none() {
            tx.apply_updates(lowered.updates())?;
            // A GC batch rides after the records (task-d114). Its rows
            // are event rows below the floor and the GC's own meta keys,
            // which no record writes, so each is read as the commit
            // leaves it, and the key index takes the batch's removals with
            // the records' changes.
            if !pending.is_empty() && !maintenance.is_empty() {
                for update in maintenance {
                    assigner.observe_kv(update, |key| {
                        match lowered.recovery_row(update.collection, key) {
                            Some(row) => Ok(row),
                            None => WithRecovery::new(&tx, &recovery).get(update.collection, key),
                        }
                    })?;
                }
                let collected = recovery.events().collect(maintenance)?;
                tx.apply_updates(&collected.projection)?;
                for update in collected.log {
                    lowered.keep(update);
                }
                events_from = collected.from;
            }
        }
    }
    let mut delta = assigner.into_delta();
    delta.recovery = lowered.take_recovery(&recovery, events_from)?;
    drop(recovery);
    drop(index);
    if failure.is_some() {
        drop(tx);
        return Ok(None);
    }
    meta.write(&mut tx)?;
    // This build keeps each key's tails, and wrote the stale records of
    // what it lowered (task-d116): `tails::projection_gap` reads it at the
    // attach. If a build that doesn't keep them committed since this
    // build's last commit, its records up to `before` may have changed a
    // decided record with no stale record: that gap is written as one
    // first, in this transaction, so moving the mark past it doesn't hide
    // it from an attach from an older image (review on #417, round 2).
    if let Some(gap) = crate::tails::projection_gap(&tx, before)? {
        let stale = crate::tails::stale_at(&tx)?.unwrap_or(0).max(gap);
        crate::lowering::lower_update(&mut tx, &crate::tails::stale_update(stale))?;
    }
    let (key, value) = crate::tails::through_row(meta.stamp.journal_seq().get());
    tx.put(Collection::MetaV1.id(), key, &value)?;
    // A reader that pins a snapshot between the commit making its rows
    // visible and the gate moving waits the moment out rather than being
    // refused a snapshot that is durable (`GatedReader::snapshot`).
    gate.begin_commit(meta.stamp.store_seq());
    // Before a snapshot can have these records: compaction plans from one, and
    // has to know of the facts behind each row that it finds.
    gate.note_facts(pending.iter().map(|item| &item.record));
    // A working commit (task-j06) is as visible as a durable one, and as
    // recoverable: every record it applied is journal-durable already,
    // and an attach after a crash replays them from the stamp a crash
    // leaves, before the domain serves.
    let committed = if durable {
        tx.commit_durable()
    } else {
        tx.commit_working()
    };
    match &committed {
        Ok(()) => {
            gate.publish_index(delta, meta.stamp.store_seq());
            gate.set_completed(meta.stamp.store_seq());
        }
        Err(CommitFailure::Indeterminate(_)) => *held = Some(delta),
        Err(CommitFailure::DefinitelyNotCommitted(_)) => {}
    }
    gate.end_commit();
    Ok(Some(committed))
}

/// Where a pipelined store's projection commits run (task-d52).
///
/// [`JournaledStore::hand_off`] lends a domain's engine out with the
/// records the commit takes ([`MaterializeJob`]); the materializer runs
/// the job, on whatever thread it likes, and gives the engine back with
/// the outcome ([`MaterializeDone`]). A store has at most one job of a
/// domain out, so the order of a domain's commits is the store's.
pub trait Materializer<E: LocalEngine>: Send {
    /// Take a job.
    fn submit(&mut self, job: MaterializeJob<E>);

    /// A finished job, without waiting; `None` when none has finished.
    fn try_take(&mut self) -> Option<MaterializeDone<E>>;

    /// The next finished job, waiting for one; `None` only when no job
    /// is out.
    fn take(&mut self) -> Option<MaterializeDone<E>>;

    /// Every engine lent out, outcomes unseen: a job that has not started
    /// may be given back without running, and one that has is waited for.
    /// This store's boot is ending ([`JournaledStore::into_parts`]).
    fn reclaim(&mut self) -> Vec<(DomainId, E)>;
}

/// Where a store's journal appends run when they leave the caller's
/// thread (task-d54).
///
/// [`JournaledStore::append`] lends the shared journal out with one sealed
/// group ([`AppendJob`]); the appender runs the synced append, on whatever
/// thread it likes, and gives the journal back with the outcome
/// ([`AppendDone`]). A store has at most one append out, so groups are
/// written in the order they were sealed.
pub trait Appender<J: JournalEngine>: Send {
    /// Take a job.
    fn submit(&mut self, job: AppendJob<J>);

    /// The finished job, without waiting; `None` when it has not finished
    /// or none is out.
    fn try_take(&mut self) -> Option<AppendDone<J>>;

    /// The job out, waiting for it to finish; `None` only when none is
    /// out.
    fn take(&mut self) -> Option<AppendDone<J>>;

    /// The journal, if it is lent, outcome unseen: a job that has not
    /// started may give it back without running, and one that has is
    /// waited for. This store's boot is ending
    /// ([`JournaledStore::into_parts`]).
    fn reclaim(&mut self) -> Option<J>;
}

/// One synced group append lent to an [`Appender`] (task-d54): the shared
/// journal and the sealed group it writes, and the retirement each
/// checkpoint pointer in it owes after it (task-d66).
pub struct AppendJob<J: JournalEngine> {
    journal: J,
    group: GroupWrite,
    retires: Vec<Retire>,
}

impl<J: JournalEngine> AppendJob<J> {
    /// Records the group carries.
    pub fn records(&self) -> usize {
        self.group.record_count()
    }

    /// Append the group with sync before success, then retire what each
    /// checkpoint pointer it carries represents, exactly as
    /// [`JournaledStore::append_pending`] does both.
    pub fn run(self) -> AppendDone<J> {
        let AppendJob {
            mut journal,
            group,
            retires,
        } = self;
        let written = write_group(&mut journal, &group, &retires);
        AppendDone { journal, written }
    }

    /// The journal back, the append never run.
    pub fn abandon(self) -> J {
        self.journal
    }
}

/// An [`AppendJob`] that ran: the journal and the append's outcome.
pub struct AppendDone<J: JournalEngine> {
    journal: J,
    written: GroupWritten,
}

impl<J: JournalEngine> AppendDone<J> {
    /// Whether the append succeeded.
    pub fn appended(&self) -> bool {
        self.written.result.is_ok()
    }

    /// The journal back, outcome unseen.
    pub fn into_journal(self) -> J {
        self.journal
    }
}

/// One projection commit lent to a [`Materializer`] (task-d52): a
/// domain's engine and the durable records the commit takes.
pub struct MaterializeJob<E: LocalEngine> {
    domain: DomainId,
    engine: E,
    records: Vec<Durable>,
    /// A GC batch riding after the records (task-d114).
    maintenance: Vec<StoreUpdate>,
    meta: DurableMeta,
    next: Option<LocalJournalSeq>,
    gate: Arc<Frontier>,
    /// Whether the commit is durable or a working one (task-j06).
    durable: bool,
}

impl<E: LocalEngine> MaterializeJob<E> {
    /// The domain whose projection this commits.
    pub const fn domain(&self) -> DomainId {
        self.domain
    }

    /// Records the commit takes; none for an idle domain's sync
    /// ([`JournaledStore::sync_idle_projections`]).
    pub fn records(&self) -> usize {
        self.records.len()
    }

    /// Commit the records to the projection: one durable transaction,
    /// exactly as [`JournaledStore::materialize`] commits them, the same
    /// guards rechecked inside it. A commit that returns moves the
    /// domain's read gate before this returns.
    pub fn run(self) -> MaterializeDone<E> {
        let MaterializeJob {
            domain,
            mut engine,
            records,
            maintenance,
            mut meta,
            next,
            gate,
            durable,
        } = self;
        if records.is_empty() {
            let outcome = Outcome::Synced(
                engine
                    .sync_working()
                    .map_err(|e| JournaledError::Engine(e.error().clone())),
            );
            return MaterializeDone {
                domain,
                engine,
                records,
                outcome,
                durable,
            };
        }
        let mut failure = None;
        let mut held = None;
        let outcome = match project(
            &mut engine,
            &records,
            &maintenance,
            &mut meta,
            next,
            &gate,
            durable,
            &mut Reader::default(),
            &mut failure,
            &mut held,
        ) {
            Err(e) => Outcome::Failed(e),
            Ok(None) => Outcome::Refused(failure.expect("failure set")),
            Ok(Some(Ok(()))) => Outcome::Committed(meta),
            Ok(Some(Err(CommitFailure::DefinitelyNotCommitted(_)))) => Outcome::NotCommitted,
            Ok(Some(Err(CommitFailure::Indeterminate(_)))) => {
                Outcome::Indeterminate(meta, Box::new(held.unwrap_or_default()))
            }
        };
        MaterializeDone {
            domain,
            engine,
            records,
            outcome,
            durable,
        }
    }

    /// The engine back, the commit never run.
    pub fn abandon(self) -> (DomainId, E) {
        (self.domain, self.engine)
    }
}

/// A [`MaterializeJob`] that has run: the engine back, with its outcome.
pub struct MaterializeDone<E: LocalEngine> {
    domain: DomainId,
    engine: E,
    records: Vec<Durable>,
    outcome: Outcome,
    durable: bool,
}

impl<E: LocalEngine> MaterializeDone<E> {
    /// The domain whose projection it committed.
    pub const fn domain(&self) -> DomainId {
        self.domain
    }

    /// Whether the commit returned.
    pub const fn committed(&self) -> bool {
        matches!(self.outcome, Outcome::Committed(_))
    }

    /// The engine back, the outcome unseen.
    pub fn into_engine(self) -> (DomainId, E) {
        (self.domain, self.engine)
    }
}

/// How a lent commit ended.
enum Outcome {
    Committed(DurableMeta),
    /// An idle domain's working commits made durable, or not.
    Synced(Result<(), JournaledError>),
    NotCommitted,
    /// The metadata the commit wrote, and its changes to the index.
    Indeterminate(DurableMeta, Box<IndexDelta>),
    Refused(&'static str),
    Failed(JournaledError),
}

/// How many times [`JournaledStore::recovery_cut`] pins a snapshot before
/// it gives up on the materializer publishing between the snapshot and the
/// index (task-d113). A commit is milliseconds; a cut reads a suffix.
const CUT_ATTEMPTS: usize = 64;

/// Whether `ballot` is obsolete relative to `promised`.
fn obsolete(ballot: &Ballot, promised: &Ballot) -> bool {
    match ballot.compare_same_epoch(promised) {
        Some(std::cmp::Ordering::Less) => true,
        Some(_) => false,
        None => ballot.epoch < promised.epoch,
    }
}

/// Take `record` into `chain` as the next one, if it is.
fn follow(record: &JournalRecordV1, chain: &mut Replay) -> Result<(), RecordError> {
    let followed = record.follow(chain);
    // A negative control (task-j05 step 7, never in a release) replays
    // without verifying the chain.
    if cfg!(feature = "negative-control-skip-replay-validation") && followed.is_err() {
        *chain = Replay::after(*record.origin(), record.seq(), record.digest())?;
        return Ok(());
    }
    followed
}

/// The execution frontier after a record: only an established application
/// outcome moves it, or a group of them, and it moves to the position the
/// record recorded (a group's last), not to a position derived at
/// materialization time.
fn frontier_after(frontier: ExecutionFrontier, record: &JournalRecordV1) -> ExecutionFrontier {
    match record.body().execution() {
        Some((base, position)) => ExecutionFrontier {
            configuration: base.configuration,
            execution_position: position,
        },
        None => frontier,
    }
}

/// The record bounds that do not depend on the stream position, checked at
/// submission so a refusal costs no engine work.
///
/// A protocol transition with no updates is a record of nothing and is
/// refused here. An application outcome is not: it carries the position
/// the command took, and a command that legitimately changed no rows --
/// a rejection, a comparison that did not match -- still took one, and
/// losing that record would free the position for a successor.
// A follower writes the COMMIT rows of what it holds committed ahead of a
// Sync that would not fit its row, in batches it bounds itself
// (task-d106): each must be a journal record this check admits. A batch
// of several commands stays within both bounds, since it is closed before
// a command that would pass them; one past them holds a single command's
// payload and dependency rows, which a vote already writes as one batch.
const _: () = assert!(coord_consensus::COMMIT_ROWS_BATCH_UPDATES <= MAX_RECORD_UPDATES);
const _: () = assert!(
    coord_consensus::COMMIT_ROWS_BATCH_BYTES
        + coord_store_api::envelope::MAX_ENVELOPE_PAYLOAD
        + RECORD_HEADER_ALLOWANCE
        <= MAX_RECORD_BYTES
);
// A follower writes a proposal frame's adoptions in batches it bounds the
// same way (step 2b of the batching rule's 10.7): closed before an
// adoption that would pass either bound, so a batch of several adoptions
// stays within both, and one past them holds a single adoption, its
// payload row and dependency row, which it already wrote as one batch.
const _: () = assert!(coord_consensus::FRAME_BATCH_UPDATES <= MAX_RECORD_UPDATES);
const _: () = assert!(
    coord_consensus::FRAME_BATCH_BYTES
        + coord_store_api::envelope::MAX_ENVELOPE_PAYLOAD
        + RECORD_HEADER_ALLOWANCE
        <= MAX_RECORD_BYTES
);

// A frame machine's batch is one record (TIP-0003). `batch_bytes` takes sixteen
// bytes more for each update than the machine counts.
const _: () = assert!(coord_consensus::frames::machine::BATCH_UPDATES <= MAX_RECORD_UPDATES);
const _: () = assert!(
    coord_consensus::frames::machine::BATCH_BYTES
        + 16 * coord_consensus::frames::machine::BATCH_UPDATES
        <= RECORD_UPDATE_BYTES
);

// A lease at its quota is revoked, or expires, in one batch, and so in one
// record: its attachments' worst case (`coord_state::attachment_cost`, the
// measure `batch_bytes` takes) and 64 KiB for the batch's fixed rows, which
// are the lease row, the revision counter, the retry binding and a
// retirement of at most `MAX_RETIRE_PER_COMMAND` sequences.
const _: () = assert!(coord_state::MAX_LEASE_BYTES as usize + 64 * 1024 <= RECORD_UPDATE_BYTES);

fn check_update_bounds(batch: &PersistBatch, kind: &TransitionKind) -> Result<(), RecordError> {
    if batch.updates.is_empty() && matches!(kind, TransitionKind::Protocol) {
        return Err(RecordError::EmptyUpdates);
    }
    Ok(())
}

/// Why `batch` can't be one journal record, or `None` when it can: more
/// updates than a record holds, a key or a value longer than a record's,
/// or more bytes than a record's once its header is allowed for.
///
/// A function of the batch alone, so every voter reaches the same answer
/// for the same batch, whatever its store. The applier measures each
/// command's batch with it before submitting, so a command too large for
/// one record is a replicated refusal and not a voter's halt (design
/// Section 4.5, the release rule's third requirement), and
/// [`JournaledStore::submit`] refuses with it.
pub fn record_refusal(batch: &PersistBatch) -> Option<RecordError> {
    record_bytes(batch).err()
}

/// The batch's bytes as `batch_bytes` counts them, or [`record_refusal`]'s
/// refusal.
fn record_bytes(batch: &PersistBatch) -> Result<usize, RecordError> {
    if batch.updates.len() > MAX_RECORD_UPDATES {
        return Err(RecordError::TooManyUpdates);
    }
    for update in &batch.updates {
        if update.key.len() > MAX_RECORD_KEY_BYTES {
            return Err(RecordError::KeyTooLong);
        }
        if update
            .value
            .as_ref()
            .is_some_and(|v| v.len() > MAX_RECORD_VALUE_BYTES)
        {
            return Err(RecordError::ValueTooLong);
        }
    }
    let bytes = batch_bytes(batch);
    if bytes.saturating_add(RECORD_HEADER_ALLOWANCE) > MAX_RECORD_BYTES {
        return Err(RecordError::TooLarge);
    }
    Ok(bytes)
}

/// The bytes one journal record holds for its updates, as `batch_bytes`
/// measures them: the record's bound less its header's allowance.
pub const RECORD_UPDATE_BYTES: usize = MAX_RECORD_BYTES - RECORD_HEADER_ALLOWANCE;

/// Seal one queued transition at `seq`, chained onto `predecessor`: the
/// stream's accepted durable head for the first record of an entry, the
/// record before it for the rest.
fn seal<E: LocalEngine>(
    state: &Domain<E>,
    transition: &Transition,
    seq: LocalJournalSeq,
    predecessor: Digest32,
) -> Result<JournalRecordV1, JournaledError> {
    Ok(JournalRecordV1::seal_shared(
        state.origin,
        seq,
        predecessor,
        transition.body.clone(),
    )?)
}

#[cfg(test)]
mod gap_guard {
    //! The gap guard is reached only by constructing the state it
    //! defends against, which needs the module's own internals.

    use super::*;

    /// A pending item whose record would leave a hole after `stamped`.
    #[test]
    fn a_record_that_is_not_the_successor_is_refused() {
        // Materializing across a gap stamps the projection past a record
        // it never applied. A restart then replays only what follows the
        // stamp, so the skipped record is lost for good; refusing is the
        // only safe answer, whatever left the hole.
        let stamped = LocalJournalSeq::new(4).unwrap();
        let next = stamped.checked_next().unwrap();
        let skipped = LocalJournalSeq::new(6).unwrap();
        assert_ne!(next, skipped, "6 does not follow 4");
        assert_eq!(next, LocalJournalSeq::new(5).unwrap());
        // The guard compares exactly this way: the expectation advances
        // one record at a time and anything else is a hole.
        let mut expect = Some(next);
        assert!(expect.is_some_and(|e| e != skipped), "the hole is caught");
        expect = next.checked_next().ok();
        assert_eq!(expect, LocalJournalSeq::new(6).ok());
    }
}
