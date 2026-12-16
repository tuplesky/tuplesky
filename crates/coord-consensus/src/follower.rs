//! Normal-operation follower (task-23; design Sections 4.3, 4.7, 5.1, 18;
//! prototype `handlePropose` on a follower, `fastAckFromLeader`,
//! `afterPropagate`, `handleLightSlowAck`).
//!
//! A follower is a [`DeterministicMachine`]. For an admitted request it
//! initializes the command atomically (payload binding, local
//! dependencies, path evidence, conflict index), persists payload and
//! dependency rows in one batch and, when it belongs to the ballot's
//! fast set, publishes its fast acknowledgement to every other voter and
//! the frontend requiring that batch (Section 5.1: payload, vote, path
//! evidence, prerequisite dependencies). A leader proposal that arrives
//! before the payload is held against a placeholder that no lookup or
//! guard can see; once the payload arrives, the leader's order is adopted
//! only when every direct dependency is at least ACCEPT (explicit guard,
//! not the prototype's `TODO`), the adopted order is persisted, and the
//! slow acknowledgement is published requiring that batch. Duplicate and
//! reordered messages converge. After a crash the table is rebuilt from
//! the durable rows, so a vote that was durable is a fact and one that
//! was not was never sent.
//!
//! Acknowledgements from peers are collected; learning is not decided
//! here (task-24), and equal direct dependencies prove nothing by
//! themselves.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::capability::{AdmissionFacts, admission_digest};
use coord_core::effect::{BarrierId, BootId, Effect, PeerId, PersistBatch, StoreUpdate};
use coord_core::event::{Event, StorageEvent};
use coord_core::machine::DeterministicMachine;
use coord_core::outbox::{BarrierAllocator, Outbox, PendingSend};
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ExecutionPosition, LocalJournalSeq, ReplicaId, ReplicaIncarnation};
use coord_types::wire_v1::{MessageV1, decode_stream};
use coord_types::{CommandId, RetryKey};

use crate::ballot::{
    BallotState, ConfigurationIdentity, PromiseOutcome, PromiseRejection, ReplicaRole,
};
use crate::campaign::Campaign;
use crate::catch_up::{
    CatchUp, CatchUpDivergence, CatchUpPaths, DonorExecution, OwnExecution, Running, SinceBoot,
};
use crate::commands::{
    CommandRecord, CommandTable, InitError, NOTHING_ADMISSION, RelayRoom, is_nothing,
};
use crate::learner::{AppliedOutcome, LearnError, Learner, LearningMode};
use crate::messages::{
    CatchUpEntry, MAX_CATCH_UP_BYTES, MAX_CATCH_UP_COMMANDS, MAX_PAYLOAD_TRANSFER,
    MAX_PROPOSAL_ASK, ProtocolMessage, SubmissionRefusal,
};
use crate::phase::Phase;
use crate::quorum::BallotConfiguration;
use crate::recovery::{RecoveryError, SyncDecision, SyncEntry};
use crate::recovery::{RecoveryReport, ReportEntry};
use crate::role::RecoveredState;
use crate::rows::promise_update;
use crate::rows::{
    PayloadRecordV1, PromiseRecordV1, dependency_delete, dependency_update, nothing_purge,
    payload_update,
};
use crate::summary::DurableLedger;
use crate::summary::PageError;
use crate::vote::{
    FastAck, FastPathCounts, MissedFast, MissedLog, SlowAck, Vote, VoteError, VoteSet,
};

/// Static configuration of a follower.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FollowerConfig {
    /// Configuration identity of this replica.
    pub identity: ConfigurationIdentity,
    /// The current ballot and its fixed fast set.
    pub quorum: BallotConfiguration,
    /// Genesis ballot of the epoch.
    pub genesis: Ballot,
    /// The trusted frontend acknowledgements also go to.
    pub frontend: PeerId,
    /// Command table capacity.
    pub capacity: usize,
}

/// A refused or dropped input, recorded for the caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FollowerRejection {
    /// The request frame did not decode to exactly one request.
    MalformedRequest,
    /// The retry key is already bound to another payload.
    RequestIdentityConflict {
        /// Retry key.
        retry_key: RetryKey,
        /// Command bound first.
        bound: CommandId,
    },
    /// The same command was presented again under the same facts. Not a
    /// fault: what this replica already produced for it is offered to
    /// the submitter again (task-c02).
    Duplicate(CommandId),
    /// The retry key is bound to this command, but the presentation
    /// carries other admission facts or another acknowledged floor. The
    /// identity is shared; the request is not, and nothing is replayed
    /// for it.
    RequestFactsConflict {
        /// Command.
        command: CommandId,
        /// Digest of the facts this replica accepted the command under.
        accepted: coord_types::identity::Digest32,
    },
    /// The command table holds this command under another payload
    /// digest. Nothing is replayed for it.
    PayloadConflict(CommandId),
    /// An exact duplicate could not repair delivery of this replica's
    /// evidence, and why. The command itself is unaffected.
    ReplayRefused {
        /// Command.
        command: CommandId,
        /// Why.
        why: crate::replay::ReplayRefusal,
    },
    /// The command table is full.
    Backpressure,
    /// A vote or adoption batch failed; the command stays where it was.
    BatchFailed(CommandId),
    /// A proposal for another ballot or from a non-leader.
    ForeignProposal,
    /// The leader's proposal of a command arrived again while this
    /// replica still holds the first copy unadopted, and what the held
    /// proposal waits on: the command itself (its payload, or facts to
    /// rebind), or a dependency not yet at ACCEPT here, with its phase
    /// here (`None`: unknown). Said so that a held proposal the leader
    /// keeps sending names what stops it.
    HeldWaiting {
        /// Command.
        command: CommandId,
        /// What it waits on.
        on: CommandId,
        /// `on`'s phase here.
        phase: Option<Phase>,
    },
    /// The leader's proposal of a command arrived again while this
    /// replica held the first copy with nothing left to wait on and
    /// nothing due to look at it again: a wake-up was missed. It is
    /// looked at, and adopted, now.
    HeldUnexamined(CommandId),
    /// Another voter's fast acknowledgement, not counted (task-d98). Only
    /// a build from before task-d74 sends one to a follower. Counted with
    /// a proposal that left before the leader's batch was durable, it
    /// could make a fast quorum over a vote the leader may yet lose.
    /// Apart from the three-voter fast-set follower, whose proposal waits
    /// for the leader's batch and which counts its own acknowledgement
    /// with it, a follower takes fast decisions from the leader's commit
    /// frontier, whatever the other voters run.
    PeerFastAck,
    /// A Sync named a ballot at or below the synchronized one, or from
    /// another epoch: the record never regresses.
    SyncRegression(crate::ballot::SyncRejection),
    /// The synchronized-ballot row of a Sync failed; nothing was
    /// activated.
    SyncNotDurable(Ballot),
    /// A higher ballot was promised before the synchronized row became
    /// durable; that cut supersedes this Sync.
    SyncSuperseded(Ballot),
    /// A batch of the COMMIT rows written ahead of this ballot's Sync, to
    /// keep the Sync within its row, failed (task-d106): the Sync was not
    /// installed, and is installed when it is sent again.
    CommitRowsNotDurable(Ballot),
    /// A Sync that does not fit the row it would be written in (task-d20):
    /// refused before anything of it was marked.
    SyncTooLarge {
        /// Its ballot.
        ballot: Ballot,
        /// Its encoded size.
        bytes: usize,
        /// The smaller of the row and frame limits.
        limit: usize,
        /// Entries the Sync was sent with.
        given: usize,
        /// Entries this voter carried into it from the Sync it replaces,
        /// pending at COMMIT and not installed (task-d80, task-d106).
        carried_pending: usize,
        /// Entries this voter carried into it from records it holds at
        /// COMMIT and has not executed (task-d80, task-d106).
        carried_held: usize,
    },
    /// A selection held a dependency cycle among its entries, an
    /// invariant violation (task-d21): this replica's own, before binding
    /// it, or one it was sent or restarted from, before installing any of
    /// it. It halted.
    RecoveryCycle {
        /// Every entry no order keeps, in identity order.
        commands: Vec<CommandId>,
    },
    /// A higher promise is in flight or durable, so the configured ballot
    /// no longer votes; the work belongs to the new leader.
    FencedByPromise {
        /// The ballot promised now.
        promised: Ballot,
    },
    /// A peer vote was rejected.
    Vote(VoteError),
    /// A leader proposal named this command under an admission this
    /// replica did not accept it under. The identity is shared; the
    /// command is not. Below ACCEPT the proposal is held and the leader's
    /// payload asked for, and the record is rebound to it when it arrives
    /// (task-d09); past it, the proposal is refused.
    AdmissionConflict {
        /// Command.
        command: CommandId,
        /// What this replica accepted the command under.
        accepted: coord_types::identity::Digest32,
    },
    /// A `NewLeader` was rejected.
    Promise(PromiseRejection),
    /// A `SealRequest` was rejected (task-55).
    Seal(crate::ballot::SealRejection),
    /// The configuration is sealed (or a seal row is in flight): nothing
    /// is adopted or acknowledged, because ordinary voting of this
    /// configuration is over (task-55).
    Sealed {
        /// The transition the seal is for.
        transition: crate::handoff::Transition,
    },
    /// A peer frame did not decode.
    MalformedPeerMessage,
    /// A proposal of a ballot this replica no longer votes in.
    /// A payload response that does not rehash to its identity.
    PayloadIdentityMismatch(CommandId),
    /// A report page was refused.
    Page(PageError),
    /// The campaign stopped: the selection failed with this evidence.
    Campaign(RecoveryError),
    /// A Sync for a ballot other than the promised one, or not from its
    /// leader.
    SyncRejected {
        /// Sync ballot.
        ballot: Ballot,
        /// Promised ballot.
        promised: Ballot,
    },
    /// A campaign was requested for a ballot this replica cannot lead.
    CannotLead,
    /// This replica is further behind than recovery carries anyone: a
    /// selection it was about to bind depends on `missing`, which the
    /// selection does not carry and this replica has not committed. The
    /// campaign was abandoned, and this replica does not campaign again
    /// this boot (task-d05).
    Behind {
        /// The dependency the selection leaves this replica without.
        missing: CommandId,
    },
    /// A campaign was not started: this replica's own report holds
    /// `command` accepted with no payload anywhere, so every selection of
    /// its ballot fails on it (task-d79). It does not campaign again until
    /// it installs a Sync, which another voter's campaign selects and
    /// which releases that acceptance.
    Unbacked {
        /// The acceptance no reporter holds a payload for.
        command: CommandId,
    },
    /// A campaign was not started: a window of pulled commands is
    /// installed and not yet executed, and its comparison with the donor
    /// is the follower's to make (task-d25). It executes first.
    CatchingUp,
    /// A voter refused to promise this replica's campaign: it executed
    /// through `executed`, more than a table ahead of this replica. The
    /// campaign was abandoned (task-d10).
    CampaignRefused {
        /// The refusing voter.
        by: ReplicaId,
        /// What it executed through.
        executed: ExecutionPosition,
    },
    /// A campaign was requested while this replica is still behind the
    /// position a voter refused it at: it executed through `executed`,
    /// and does not campaign again until it reaches `needed` (task-d10).
    BehindVoters {
        /// What this replica executed through.
        executed: ExecutionPosition,
        /// The position it has to reach first.
        needed: ExecutionPosition,
    },
    /// A Sync names other admission facts for a command this replica
    /// committed or executed: two decisions of one command (task-d14).
    /// The entry is not installed, and this replica stops voting and
    /// executing, as a selection stops on `IncompatibleAccepted`.
    IncompatibleAdmission {
        /// Command.
        command: CommandId,
        /// The digest this replica holds it under.
        held: Digest32,
        /// The digest the Sync named.
        selected: Digest32,
    },
    /// A catch-up page from a peer that is not a voter of this
    /// configuration, or answered at a ballot this replica is not
    /// synchronized at (task-d08). Dropped whole.
    CatchUpDropped {
        /// The peer.
        from: ReplicaId,
        /// The ballot it answered at.
        ballot: Ballot,
    },
    /// A pulled command this replica could not install as decided: its
    /// decided dependencies are not executed here (task-d08). The rest of
    /// the page is dropped and asked for again.
    CatchUpNotInstalled(CommandId),
    /// A submission of a command decided here as nothing (task-d121):
    /// refused as [`SubmissionRefusal::DecidedNothing`].
    DecidedNothing(CommandId),
    /// A submission of a command this replica holds as nothing below
    /// COMMIT (task-d121): neither refused nor admitted, and answered by
    /// the command's release.
    HeldOverNothing(CommandId),
}

/// A report owed once every batch submitted before the cut is durable.
/// A recovery report this replica owes a candidate.
type ReportDue = crate::role::PendingReport;

/// Report each selected entry in its record's place: the selected phase,
/// order and facts supersede a record at or below them, and an entry with
/// no record here is reported as selected with its payload outstanding
/// (task-d30, task-d34). A follower overlays the Sync it is installing; a
/// leader overlays the selection it leads from, whose entries it may not
/// have proposed.
pub(crate) fn overlay_selected<'a>(
    report: &mut RecoveryReport,
    entries: impl Iterator<Item = (&'a CommandId, &'a SyncEntry)>,
) {
    let mut known: BTreeSet<CommandId> = report.entries.iter().map(|e| e.command).collect();
    for (command, entry) in entries {
        if known.contains(command) {
            // Known here at or below the selection, or with another
            // order: a record older than the Sync, which the report
            // must not present as this ballot's state. The selected
            // entry is what this replica durably accepted at the
            // synchronized ballot (a restart resumes installing it
            // from the row), so it is reported in the record's place
            // (task-d30), whatever the record agrees with it on.
            if let Some(e) = report.entries.iter_mut().find(|e| e.command == *command)
                && (e.phase <= entry.phase || !crate::vote::same_set(&e.deps, &entry.deps))
            {
                e.phase = entry.phase;
                e.deps = entry.deps.clone();
                e.path = entry.path;
                e.paths = entry.paths.clone();
                e.seqnum = entry.seqnum;
                // Selected under other facts than the record's: the
                // payload held here is another presentation's, and
                // the selected one is still to be fetched and rebound
                // (task-d14). Claiming it present would count this
                // replica as a supplier of a payload it cannot serve.
                if let Some(named) = entry.admission
                    && e.admission != Some(named)
                {
                    e.admission = Some(named);
                    e.payload_present = false;
                }
            }
            continue;
        }
        report.entries.push(ReportEntry {
            command: *command,
            phase: entry.phase,
            deps: entry.deps.clone(),
            path: entry.path,
            paths: entry.paths.clone(),
            seqnum: entry.seqnum,
            // The conflict keys come from the payload, which is
            // exactly what has not arrived. The per-key digests the
            // selection installed name the keys the selected order
            // was recorded against, which is what a reader of this
            // entry can rely on.
            keys: entry.paths.iter().map(|(k, _)| k.clone()).collect(),
            payload_present: false,
            // The facts the selection named: the payload that arrives
            // has to be the one under them (task-d14).
            admission: entry.admission,
        });
        // A selected entry still pending comes twice, from the pending
        // set and from the selection: reported once.
        known.insert(*command);
    }
}

/// Report every command this replica executed as committed (task-d05).
///
/// A commit is not written as a row, so a durable record says ACCEPT for
/// a command long executed. Reported as ACCEPT, the selection had the new
/// leader propose it again and wait for votes -- from voters that had
/// executed and retired it and had no record left to vote from. Executing
/// a command means it was committed, under the dependencies its record
/// holds, so that is what the report says, and the selection installs it
/// as committed wherever it goes.
/// A report names a payload present only where its row is durable here
/// (task-d90, design Section 4.5, point 4): `served` is what this replica
/// holds durable payload rows of. The ledger reports from dependency rows,
/// and a dependency row can be durable without its payload's: adopted over
/// a record a Sync installed, or restored without a payload row. Claimed
/// present, the replica counted as a supplier of a payload it cannot
/// serve, and as a holder of a fast pre-acceptance no recovery could
/// re-execute from.
pub(crate) fn report_durable_payloads(report: &mut RecoveryReport, served: &BTreeSet<CommandId>) {
    for e in &mut report.entries {
        if !served.contains(&e.command) {
            e.payload_present = false;
        }
    }
}

pub(crate) fn report_executed_as_committed(report: &mut RecoveryReport, table: &CommandTable) {
    for entry in &mut report.entries {
        if entry.phase < Phase::Commit && table.phase_of(&entry.command) == Some(Phase::Executed) {
            entry.phase = Phase::Commit;
        }
    }
}

/// How many times the command table's capacity the durable ledger may
/// hold before the records of forgotten commands are swept.
pub(crate) const HISTORY_SWEEP: usize = 4;

/// Forgotten commands whose history an execution drops at most, from the
/// front of the forget queue (task-d111's cut (d)). More than one, so a
/// queue that fell behind (a burst of retirements late against the
/// executions that let them be forgotten) catches up.
pub(crate) const FORGET_PER_EXECUTION: usize = 4;

/// Executions between two debug checks that every forgotten command left
/// in a map keyed by history is still in the forget queue.
#[cfg(debug_assertions)]
pub(crate) const FORGET_CHECK_EVERY: u64 = 64;

/// How many times the command table's own capacity of leader proposals
/// this replica will hold while it has no room to record them.
///
/// Holding is what keeps a full table from becoming a permanent one: the
/// order in a proposal is the only copy this replica is ever offered, so
/// a proposal dropped for want of a table slot is a command it can never
/// adopt, and with a conservative key making the chain total, neither is
/// anything ordered after it. The slack is generous for that reason, and
/// bounded because a peer's proposals are still a peer's input.
pub const HELD_PROPOSAL_SLACK: usize = 8;

/// The bytes of relayed payloads a follower keeps beside the proposals it
/// holds for want of table room (the follower trap on #185).
///
/// A relayed proposal carries the only copy of its payload this replica
/// is sent: the collector relayed the submission to the leader alone. A
/// table with no room for the command used to drop the payload and hold
/// the proposal without it, so the payload was asked for at once, and
/// again at the runtime's pace, `MAX_PAYLOAD_TRANSFER` an ask, while the
/// table that refused it was still full, and an answer that came back
/// before the room did was refused in its turn. Kept, the payload is
/// taken as the room comes, with no ask. Bounded because a peer's frames
/// are still a peer's input: four catch-up pages' worth, beside the
/// `HELD_PROPOSAL_SLACK` tables of proposals held. A payload past the
/// bound goes the old way and is asked for. It bounds the records and
/// their bytes ([`kept_relayed_size`]), not the maps around them: each
/// one's key, sequence number and index entry, and its tree nodes' empty
/// slots, a constant factor more for the smallest payloads.
pub const MAX_KEPT_RELAYED_BYTES: usize = 4 * MAX_CATCH_UP_BYTES;

/// What a kept relayed payload counts against
/// [`MAX_KEPT_RELAYED_BYTES`]: its request bytes and the record around
/// them.
pub fn kept_relayed_size(payload: &PayloadRecordV1) -> usize {
    core::mem::size_of::<PayloadRecordV1>() + payload.logical.len()
}

/// What became of a relayed proposal's payload
/// (`Follower::take_relayed_payload`).
enum Relayed {
    /// Taken: the command is initialized from it.
    Took,
    /// The command is known here already, in some form: the proposal
    /// path decides.
    Known,
    /// Not the payload its proposal names.
    Mismatch,
    /// No room in the table for its command now: handed back, to be kept.
    /// Boxed, as the rare case: the other outcomes carry nothing.
    NoRoom(alloc::boxed::Box<PayloadRecordV1>),
}

/// A leader proposal not yet adopted: held until the payload arrives and
/// every dependency is at least ACCEPT.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldProposal {
    /// The leader's proposal.
    pub proposal: FastAck,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Pending {
    /// Payload/dependency batch of a vote.
    Vote(CommandId),
    /// Adoption batch; a catch-up window's names its first command.
    Adoption(CommandId),
    /// A proposal frame's adoption batch (step 2b of the batching rule's
    /// 10.7): every adoption it holds, in the order taken, each with the
    /// vote counted once the batch is durable.
    Adoptions(Vec<DeferredVote>),
    /// Rows written again of records whose batch failed, before they
    /// execute (#197 review); names the first.
    Carry(CommandId),
    /// COMMIT rows of records committed here, written ahead of a Sync
    /// that would not fit its row with them carried (task-d106); names
    /// the first.
    CommitRows(CommandId),
}

/// The entries `Follower::carry_commits` carried into a Sync, by where
/// they came from (task-d106).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Carried {
    /// Pending COMMIT entries of the Sync it replaces.
    pending: Vec<CommandId>,
    /// Records held at COMMIT and not executed.
    held: Vec<CommandId>,
}

/// A batch of COMMIT rows being filled (task-d106).
#[derive(Default)]
struct CommitRowsBatch {
    updates: Vec<StoreUpdate>,
    staged: Vec<(CommandId, CommandRecord)>,
    payloads: Vec<CommandId>,
    bytes: usize,
}

/// A Sync waiting for the COMMIT rows written ahead of it (task-d106).
#[derive(Clone, Debug)]
struct SyncBehindRows {
    /// Its leader.
    from: ReplicaId,
    /// The Sync as it was sent.
    decision: SyncDecision,
    /// The batches still in flight.
    barriers: BTreeSet<BarrierId>,
    /// Whether one of them failed.
    failed: bool,
}

/// What became of a carried Sync over its row (task-d106).
enum Fitted {
    /// It fits once the records durable at COMMIT are left out of it.
    Row(SyncDecision, StoreUpdate),
    /// Their COMMIT rows are being written; it is taken again once they
    /// are durable.
    Writing(Vec<Effect>),
    /// Nothing written would make it fit.
    No,
}

/// The encoded rows one batch of COMMIT rows written ahead of a Sync may
/// hold (task-d106): well inside a journal record (`MAX_RECORD_BYTES`,
/// 4 MiB) beside the batch's framing. `coord-storage` checks it against
/// the journal's bound at compile time.
pub const COMMIT_ROWS_BATCH_BYTES: usize = 1024 * 1024;

/// The updates one batch of COMMIT rows may hold (task-d106): within a
/// journal record's (`MAX_RECORD_UPDATES`, 4,096), which a batch of small
/// rows reaches long before its bytes do (Codex review). `coord-storage`
/// checks it against the journal's bound at compile time.
pub const COMMIT_ROWS_BATCH_UPDATES: usize = 1024;

/// The payload row of `command`, which is never written for a command
/// this replica holds as nothing (task-d121): a nothing has no payload, and
/// a payload row under one is facts a recovery would read as decided.
fn payload_write(
    table: &CommandTable,
    command: &CommandId,
    payload: &PayloadRecordV1,
) -> Result<StoreUpdate, coord_store_api::engine::EngineError> {
    debug_assert!(
        !table.record(command).is_some_and(CommandRecord::is_nothing),
        "a payload row under a nothing: {command:?}"
    );
    payload_update(command, payload)
}

/// What a retired command was executed under, as far as this replica
/// can tell now (task-d121).
#[derive(Clone, Copy)]
enum RetiredFacts {
    /// Under these facts, or the nothing marker.
    Under(Digest32),
    /// No row kept, so no telling.
    WithoutRow,
    /// Its dependency row is still to be read.
    Unread,
}

/// What became of one pulled command offered to a window (task-d25).
enum Pulled {
    /// Installed in the window.
    Installed,
    /// Not in this window: the first of the next.
    EndsWindow(alloc::boxed::Box<CatchUpEntry>),
    /// The window's first, and what stops a page: nothing more of it is
    /// installed.
    Stopped,
}

/// A vote this replica produced whose supporting batch is not durable
/// yet. It counts toward learning only once that batch is durable:
/// evidence this replica has not made a fact must never make a command
/// executable, because the batch may still fail.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DeferredVote {
    command: CommandId,
    vote: Vote,
}

/// The rows one batch of a proposal frame's adoptions may hold (step 2b
/// of the batching rule's 10.7): task-d106's bound for COMMIT rows. A
/// batch is closed before an adoption whose rows would take it past this
/// or [`FRAME_BATCH_UPDATES`], and an adoption past either goes alone.
/// `coord-storage` checks it against the journal's bound at compile time.
pub const FRAME_BATCH_BYTES: usize = COMMIT_ROWS_BATCH_BYTES;

/// The updates one batch of a proposal frame's adoptions may hold (step
/// 2b): task-d106's bound for COMMIT rows, well within a journal
/// record's.
pub const FRAME_BATCH_UPDATES: usize = COMMIT_ROWS_BATCH_UPDATES;

/// The batch a proposal frame's adoptions are being written in (step 2b):
/// its barrier, whose `pending` entry names the adoptions, and its rows.
#[derive(Debug)]
struct FrameBatch {
    barrier: BarrierId,
    updates: Vec<StoreUpdate>,
    /// The encoded rows' keys and values, as task-d106 counts them.
    bytes: usize,
}

/// The bytes task-d106's bounds count for a row: its key and its value.
fn row_bytes(update: &StoreUpdate) -> usize {
    update.key.len() + update.value.as_ref().map_or(0, Vec::len)
}

/// The payload rows in flight: the batches writing them, each with the
/// commands whose rows it holds, and an index from a command to those
/// batches (step 2b). A frame's batch holds up to a frame's payload
/// rows, and each adoption asks whether its command's row is being
/// written; the index answers that without a scan of every batch.
#[derive(Debug)]
struct PayloadsInFlight {
    by_barrier: BTreeMap<BarrierId, Vec<CommandId>>,
    /// Each command's batches, in barrier order, without repeats.
    by_command: crate::digest::DigestMap<CommandId, Vec<BarrierId>>,
}

impl PayloadsInFlight {
    fn new() -> Self {
        Self {
            by_barrier: BTreeMap::new(),
            by_command: crate::digest::map(),
        }
    }

    /// `barrier`'s batch holds `command`'s payload row.
    fn push(&mut self, barrier: BarrierId, command: CommandId) {
        self.by_barrier.entry(barrier).or_default().push(command);
        let barriers = self.by_command.entry(command).or_default();
        if let Err(at) = barriers.binary_search(&barrier) {
            barriers.insert(at, barrier);
        }
    }

    /// `barrier`'s batch is durable or failed: its rows are no longer in
    /// flight. Returns the commands whose rows it held.
    fn remove(&mut self, barrier: &BarrierId) -> Option<Vec<CommandId>> {
        let written = self.by_barrier.remove(barrier)?;
        for command in &written {
            if let Some(barriers) = self.by_command.get_mut(command) {
                barriers.retain(|b| b != barrier);
                if barriers.is_empty() {
                    self.by_command.remove(command);
                }
            }
        }
        Some(written)
    }

    /// The batches writing `command`'s payload row.
    fn writing(&self, command: &CommandId) -> &[BarrierId] {
        self.by_command.get(command).map_or(&[], Vec::as_slice)
    }
}

/// The follower machine of one domain.
#[derive(Debug)]
pub struct Follower {
    config: FollowerConfig,
    boot: Option<BootId>,
    alloc: Option<BarrierAllocator>,
    outbox: Option<Outbox>,
    ballots: BallotState,
    table: CommandTable,
    bindings: BTreeMap<RetryKey, CommandId>,
    held: BTreeMap<CommandId, HeldProposal>,
    /// Adopted commands: leader sequence number and whether durable.
    adopted: crate::digest::DigestMap<CommandId, (u64, bool)>,
    /// The adopted commands with no payload here (task-d46): the part of
    /// [`Follower::missing_payloads`] that `adopted` contributes, kept as
    /// the two maps change. `adopted` keeps executed commands until the
    /// history sweep, so reading it whole each turn cost the history.
    adopted_lacking: alloc::collections::BTreeSet<CommandId>,
    /// The held proposals with no payload here, kept like
    /// `adopted_lacking` (task-d46). A replica that falls behind holds up
    /// to `HELD_PROPOSAL_SLACK` tables of proposals, and reading them all
    /// on every turn kept it behind.
    held_lacking: alloc::collections::BTreeSet<CommandId>,
    /// Every held proposal that awaits a rebind ([`Follower::awaits_rebind`]),
    /// and perhaps some that no longer do (task-d46). A held command
    /// starts awaiting one only when it is held or its record's payload
    /// is bound, and each of those is followed by `note_lacking`; it
    /// stops when it is rebound, released, adopted or committed, which
    /// is why the set is filtered when it is read.
    rebinds: alloc::collections::BTreeSet<CommandId>,
    /// The commands pending a Sync's installation with no payload here
    /// (task-d109): the part of [`Follower::missing_payloads`] that
    /// `sync_pending` contributes, kept as it and `payloads` change. Read
    /// by walking `sync_pending` whole, twice a call and twice a turn, it
    /// held a restarted voter's loop at a full core (#98, run
    /// 42933821595).
    sync_lacking: alloc::collections::BTreeSet<CommandId>,
    /// Every command pending a Sync's installation that this replica
    /// holds below COMMIT under other facts than the last Sync named
    /// ([`Follower::awaits_named_facts`]), and perhaps some that no
    /// longer do (task-d109). It starts to only when the Sync names its
    /// facts, when it is pending again, or when its record's payload is
    /// bound, and each of those notes it; the set is filtered when read,
    /// as `rebinds` is.
    sync_refacts: alloc::collections::BTreeSet<CommandId>,
    /// Commands [`Follower::missing_payload_count`] looked at (task-d109),
    /// for the tests that bound it.
    #[cfg(test)]
    missing_examined: core::cell::Cell<u64>,
    /// Commands read from a campaign's unbound selection while looking
    /// for missing payloads, for the test that bounds it (audit item 5 on
    /// #98).
    #[cfg(test)]
    selection_read: core::cell::Cell<u64>,
    /// Entries the history sweep looked at, for the test that measures
    /// it (audit on #98, item 1).
    #[cfg(test)]
    swept: core::cell::Cell<u64>,
    /// The held proposals to examine at the next `advance_pending`: the
    /// ones held since, and the ones whose blocker the table noted a
    /// change for (task-d46). Every held proposal that can be adopted is
    /// here or in `held_waiters` under a command whose change is noted.
    held_check: alloc::collections::BTreeSet<CommandId>,
    /// The held proposals that cannot be adopted yet, under the one
    /// command each waits on first (`held_blocker`), as task-d26 keeps
    /// pending Sync entries: adopting no longer reads every held proposal
    /// on every event, which kept a replica that had fallen behind there.
    /// An entry may name a proposal no longer held; it is dropped when
    /// read, and at the history sweep.
    held_waiters: BTreeMap<CommandId, alloc::collections::BTreeSet<CommandId>>,
    pending: BTreeMap<BarrierId, Pending>,
    deferred: BTreeMap<BarrierId, DeferredVote>,
    votes: crate::digest::DigestMap<CommandId, VoteSet>,
    payloads: BTreeMap<CommandId, PayloadRecordV1>,
    durable_payloads: PayloadsInFlight,
    /// Commands whose record here is ahead of every row written of it,
    /// durable or in flight, because the batch that wrote it failed
    /// (#197 review): written again before they execute or a vote names
    /// them. See [`Follower::carry_stale`].
    unwritten: BTreeSet<CommandId>,
    /// Commands whose payload is held here with no payload row durable
    /// or in flight: the batch that wrote the row failed, or no batch
    /// wrote one, as for a Sync entry whose payload came relayed (marked
    /// in [`Follower::advance_sync`], seed 275). Held back by
    /// [`Follower::stale`] and written by [`Follower::carry_stale`] once
    /// a dependency row of theirs is written without it.
    payload_unwritten: BTreeSet<CommandId>,
    /// A Sync entry's installation batch in flight, under its barrier,
    /// with the synchronized ballot it was installed at: a failed one is
    /// put back with the entries pending installation (#197 review).
    installs: BTreeMap<BarrierId, (Ballot, CommandId, SyncEntry)>,
    /// A failed installation was put back: installation resumes at the
    /// next event that is not a failure.
    sync_reinstall: bool,
    /// A proposal was adopted while Sync entries wait to be installed:
    /// they are examined again at the end of the step (task-d119). The
    /// entry a re-proposal unblocks is otherwise examined only when a
    /// payload or a Sync next arrives, which in a quiet domain is never.
    sync_examine: bool,
    /// A catch-up window whose batch failed is still in hand, with its
    /// commands committed in the table and no row of theirs durable or in
    /// flight: its rows are written again at the next event that is not a
    /// failure (`Follower::rewrite_window`), not at the failure itself, so
    /// a store that refuses every batch fails one window a delivery
    /// rather than looping (#197 review).
    catch_up_reinstall: bool,
    served_payloads: alloc::collections::BTreeSet<CommandId>,
    /// Where the next bounded payload ask starts in the missing set, so
    /// that a bound on how many are asked for at once does not mean the
    /// same few are asked for every time and the rest never.
    payload_cursor: usize,
    /// How many payload transfers a peer has answered this replica with.
    ///
    /// The count of *answers*, not of what is still missing. A replica
    /// catching up wants to know whether its last ask was replied to,
    /// and the missing count cannot say: under load it moves because
    /// new commands arrive by identity, whether or not anything came
    /// back. This only moves when a peer sent a payload.
    ///
    /// And only a payload that answers the outstanding ask: one named in
    /// `payloads_asked` that this replica now holds. A delayed or
    /// duplicated answer -- to an ask the retry floor already repeated,
    /// or to one a later ask superseded -- is still taken if it is new,
    /// but it does not count, so it cannot satisfy the next ask's
    /// threshold and put a second batch on the lane while one is
    /// outstanding.
    payloads_answered: u64,
    /// What this replica's fast path did, until the driver takes it
    /// (task-d62).
    fast_counts: FastPathCounts,
    /// Why each command established on the slow path missed the fast
    /// one, until the driver counts it (task-d62).
    missed: MissedLog,
    /// The commands the outstanding payload ask named that have not been
    /// answered yet. Each ask replaces it.
    payloads_asked: alloc::collections::BTreeSet<CommandId>,
    /// How many payload requests were sent ([`Follower::payload_asks`]).
    payload_requests: u64,
    /// How many times a campaign of this replica read its whole
    /// selection after selecting it ([`Follower::campaign_selection_reads`]).
    campaign_selection_reads: u64,
    ledger: DurableLedger,
    learner: Learner,
    campaign: Option<Campaign>,
    /// The rules its campaigns select under (task-d90): the default until
    /// the runtime says the domain's voters all support more.
    selection_rules: crate::recovery::SelectionRules,
    /// Durable dependency rows of commands this replica executed and
    /// forgot, as the runtime read them for the campaign's selection
    /// (task-d77); `None` for one with no row. Read again by each campaign.
    executed_rows: BTreeMap<CommandId, Option<CommandRecord>>,
    /// Commands this replica executed and retired, holds neither the
    /// payload nor a ledger record of, and was handed a Sync entry or a
    /// proposal for: their durable dependency rows are read, as a
    /// campaign's are (task-d77), to check the decision against what they
    /// were executed under before the entry installs (task-d121).
    retired_wanted: BTreeSet<CommandId>,
    /// Proposals of such commands held until the read (task-d121), and
    /// taken again then if their ballot is still this replica's.
    retired_proposals: BTreeMap<CommandId, (ReplicaId, FastAck)>,
    /// Set when a selection showed this replica further behind than
    /// recovery carries anyone; it does not campaign again this boot.
    behind: Option<CommandId>,
    /// Whether a campaign about to be given up as `Behind` first waits
    /// for the reports it hasn't read (task-d120). On unless a test
    /// switches it off.
    report_wait: bool,
    /// Waits counted by [`Follower::report_waits`].
    report_waits: u64,
    /// Selections refused as `Behind` on a COMMIT entry's dependency
    /// that they only re-propose ([`Follower::reproposed_commit_dependency_refusals`]).
    reproposed_commit_dependency_refusals: u64,
    /// Whether this replica's forgetting floor is above genesis
    /// ([`Follower::set_floor_above_genesis`]): its campaigns then decide
    /// no new nothing (task-d121).
    floor_above_genesis: bool,
    /// Commands its bound selections decided as nothing (task-d121).
    nothing_decided: u64,
    /// Selections task-d121's condition 5 kept the rule off in.
    nothing_kept_by_drop: u64,
    /// Set when a selection failed on this replica's own acceptance of a
    /// command with no payload anywhere, every voter answered (task-d79);
    /// cleared when it installs a Sync.
    unbacked: Option<CommandId>,
    /// The highest position a voter refused this replica's campaign at
    /// (task-d10): it does not campaign again until it has executed that
    /// far. Not durable; a restart campaigns and is refused again.
    behind_voters: Option<ExecutionPosition>,
    report_due: Option<ReportDue>,
    /// The pages of the last report sent a candidate, which a lost page
    /// is answered from (task-d28).
    served_report: Option<crate::summary::ServedReport>,
    /// The refusal sent a candidate at a report's cut in place of the
    /// report, which a lost one is answered from (task-d119).
    served_refusal: Option<crate::role::ServedRefusal>,
    /// The ballot this replica last reported for and the commands its
    /// report named (task-d24).
    report_cut: Option<(Ballot, BTreeSet<CommandId>)>,
    sync_pending: BTreeMap<CommandId, SyncEntry>,
    /// The Sync entries not yet installable, under the one command each
    /// waits on first: its own record or facts, or a dependency below
    /// ACCEPT (task-d26). A change the table notes for that command
    /// re-examines them, and nothing else does, so a Sync installs in
    /// time linear in its entries and edges rather than rescanning every
    /// pending entry each round.
    sync_waiters: BTreeMap<CommandId, BTreeSet<CommandId>>,
    /// Every pending entry is to be examined at the next pass: set when
    /// the entries were replaced or restored, before any waits on
    /// anything.
    sync_rescan: bool,
    /// How many times a pending Sync entry was examined for
    /// installation, ever: what installing a Sync cost (task-d26).
    sync_examined: u64,
    /// The entries and edges `carry_commits` added to the Sync this
    /// replica installs, ever (task-d80): installation work it gives
    /// itself, bounded by what it holds committed and not executed.
    sync_carried: u64,
    /// The admission digest the synchronized selection named for each of
    /// its entries (task-d14). Kept past installation: a payload that
    /// arrives for an entry installed over a placeholder has to be the
    /// one under these facts. Replaced with each Sync.
    named_facts: BTreeMap<CommandId, Digest32>,
    /// A command a Sync named other facts for than this replica committed
    /// or executed it under (task-d14): it votes and executes nothing more.
    halted: Option<CommandId>,
    /// The selected entries a selection could not order, when it held a
    /// dependency cycle (task-d21): this replica's own, a Sync it was
    /// sent, or its Sync row at a restart. `halted` is set too, so
    /// nothing more is voted or executed.
    recovery_cycle: Option<Vec<CommandId>>,
    /// The Sync whose synchronized-ballot row is in flight: the new ballot
    /// is activated only when that row is durable.
    sync_barrier: Option<(BarrierId, SyncDecision)>,
    /// The acceptances of earlier ballots the in-flight Sync demotes, in
    /// the batch of its synchronized-ballot row (task-d11), and the
    /// pre-acceptances it does not release (task-d74).
    sync_demoted: Vec<CommandId>,
    /// The undecided records the marker in flight releases (task-d24):
    /// released from the table once that batch is durable.
    sync_released: Vec<CommandId>,
    /// A ballot whose marker batch failed (task-d24 review): synchronized
    /// in memory, with nothing of it durable, so a Sync of it sent again
    /// installs again, marker, demotions and releases, rather than
    /// activating over rows that were never written.
    sync_unwritten: Option<Ballot>,
    /// The synchronized ballot before the marker in flight: what a failed
    /// marker puts back.
    synced_before: Option<Ballot>,
    won: Option<SyncDecision>,
    /// Voting messages of the promised ballot that arrived before its Sync
    /// (delivery is not ordered across peers); replayed once synchronized.
    awaiting_sync: Vec<(ReplicaId, ProtocolMessage)>,
    /// A selection read back from durable state that this replica had
    /// synchronized to but not finished installing.
    resumed: Option<SyncDecision>,
    /// A Sync from its ballot's leader that arrived before this replica
    /// promised that ballot, kept until it does.
    ///
    /// The Sync is published once, to every voter, as soon as the new
    /// leader's selection is durable, and nothing publishes it again. A
    /// voter whose promise is still on its way -- the leader counted a
    /// majority without it, or this replica was answering another
    /// candidate first -- used to refuse it and was then left promised to
    /// a ballot it could never synchronize to, holding every proposal of
    /// that ballot for ever. Kept, it is installed the moment the promise
    /// is made, which is the order the protocol meant (task-d05).
    early_sync: Option<(ReplicaId, SyncDecision)>,
    /// A Sync of the promised ballot that arrived while a higher promise
    /// was still in flight, held until that promise resolves (task-d18).
    ///
    /// Installing it then would queue the promise row `{promised: P1,
    /// synced: P1}` behind the in-flight row `{P3}`; the journal applies
    /// rows in order, so the durable promise would fall back to P1 after
    /// this replica told P3's candidate it votes in nothing below P3, and
    /// a crash would bring it back willing to vote in P1. Held, it is
    /// installed only if every higher promise's row fails, and dropped
    /// once one of them is durable.
    sync_behind_promise: Option<(ReplicaId, SyncDecision)>,
    /// A Sync held while the COMMIT rows written ahead of it become
    /// durable (task-d106).
    sync_behind_rows: Option<SyncBehindRows>,
    /// A Sync of another leader held until this replica has executed
    /// every dependency of a COMMIT entry that the Sync leaves out
    /// (task-d147, the installer-side rule): the leader, and the command
    /// it waits on first. Catch-up brings it ([`Self::sync_execution_wait`]).
    sync_behind_execution: Option<(ReplicaId, SyncDecision, CommandId)>,
    /// The Syncs held behind an execution, each counted once (task-d147).
    syncs_held_for_execution: u64,
    /// Whether the installer-side rule holds such a Sync (task-d147): on
    /// unless a test turns it off ([`Self::set_installer_rule`]).
    installer_rule: bool,
    /// The selection of the synchronized ballot, once its Sync row is
    /// durable (or read back from that row after a restart): what this
    /// replica accepted at the ballot its reports are labelled with
    /// (task-d30). A report takes each of its entries over a durable
    /// record that is behind it, whatever installation has reached.
    synced_selection: Option<SyncDecision>,
    /// The stores each Sync whose row became durable here counted, with
    /// its ballot, until the driver takes them
    /// ([`Follower::take_durable_counted`], task-d121, C1). A superseded
    /// Sync's are among them: one whose row lands in the flush that also
    /// installs a higher Sync is never the synchronized selection when
    /// the driver looks, and what it counted is as true (Astra on #326's
    /// five-voter case, again on #327). Filled from every durable Sync
    /// row at a restart.
    durable_counted: Vec<(Ballot, BTreeMap<ReplicaId, crate::recovery::CountedStore>)>,
    /// The commit frontier the leader of the current ballot announced:
    /// every proposal of the ballot up to this sequence number is
    /// committed there (task-d09). Reset with the ballot.
    leader_committed: Option<u64>,
    /// Where the next bounded proposal ask starts among the adoptions
    /// with no sequence number of this ballot, as `payload_cursor` does
    /// for payloads (task-d09).
    proposal_cursor: usize,
    rejections: Vec<FollowerRejection>,
    /// The command the last admitted request became, once derived
    /// (task-d60, step 3): the voter files where its evidence is owed
    /// under it instead of decoding the request a second time.
    admitted: Option<CommandId>,
    /// Whether the next admitted request's command is marked as answered
    /// on the leader's release alone once it is derived (task-d100, step
    /// A): the submission carried the mark, and the voter set this
    /// before stepping it, so the command is derived once, here (#204
    /// review).
    mark_next_admitted: bool,
    /// Whether the next admitted request was relayed to this voter alone
    /// as its ballot's leader (task-d102): a follower refuses it with
    /// [`SubmissionRefusal::NotLeading`] and holds nothing.
    mark_next_relayed: bool,
    /// The catch-up page in hand, if any (task-d08).
    catch_up: CatchUp,
    /// A pulled command whose execution here disagreed with the donor's
    /// (task-d08): this replica executes nothing more.
    diverged: Option<CatchUpDivergence>,
    /// What this replica published to the frontend for each command it
    /// still remembers, kept so an exact duplicate submission can offer
    /// it to the submitter again (task-c02). Never recovered: the outbox
    /// it went through is this boot's.
    replay: crate::replay::EvidenceStore,
    /// The commands whose collector answers on the leader's release
    /// alone (task-d100, step A), marked by the voter before each
    /// submission of one is stepped: this replica's acknowledgements of
    /// them go to the leader only, and it keeps nothing to repair.
    answer_on_release: BTreeSet<CommandId>,
    /// Relayed proposals whose payload this replica took (task-d102):
    /// initialized from the proposal rather than fetched.
    relayed_taken: u64,
    /// Proposal frames taken (task-d102).
    frames_taken: u64,
    /// Whether a proposal frame is being taken: its adoptions share the
    /// frame's batches (step 2b).
    taking_frame: bool,
    /// The frame's batch being filled, written at the frame's end or
    /// before an adoption that would take it past its bounds.
    frame_batch: Option<FrameBatch>,
    /// Adoption batches proposal frames wrote (step 2b).
    frame_batches: u64,
    /// Adoptions in them.
    frame_adoptions: u64,
    /// Relayed proposals whose command this replica knew already, so the
    /// proposal path decided and nothing was fetched (#224 review).
    relayed_known: u64,
    /// Relayed proposals whose payload this replica didn't take: not from
    /// the leader at its ballot, a payload that didn't match the vote, or
    /// no room past the bound on kept payloads. Each such command's
    /// payload is fetched, if it is wanted (#224 review).
    relayed_not_taken: u64,
    /// While a proposal frame's entries or a step of storage events are
    /// taken, once a full learning pass was made in it: the commands an
    /// entry or event has since given a vote, adopted, or whose adoption
    /// it made durable. `None` makes the next pass a full one, as it is
    /// outside a frame or a step. See [`Follower::learn`] (lever 2, step
    /// 1).
    learn_touched: Option<Vec<CommandId>>,
    /// Whether a proposal frame's entries or a step of storage events
    /// ([`Follower::step_storage`]) are being taken.
    learn_scope: Option<LearnScope>,
    /// Learning passes made and passed over (lever 2, step 1).
    learn_passes: LearnPasses,
    /// What its campaigns' selections dropped behind a command no report
    /// holds (task-d119).
    unreported_drops: UnreportedDrops,
    /// What its campaigns' selections dropped on the path check alone
    /// (task-d123).
    prefix_drops: PrefixDrops,
    /// Durable adoptions with a sequence number of their ballot, by that
    /// number: what [`Follower::commit_through_leader`] reads instead of
    /// every accepted command (lever 2, step 1). An entry names its
    /// command's adoption as `adopted` holds it: it goes when the frontier
    /// passes its command committed, and with the adoption, wherever
    /// `adopted` drops or replaces it (forgetting, the sweep, a release, a
    /// proposal taken again), whether or not a frontier comes (Codex on
    /// #269). One whose command is below ACCEPT stays. So it is never
    /// larger than `adopted`, which forgetting bounds.
    frontier_ready: BTreeSet<(u64, CommandId)>,
    /// Relayed payloads kept beside the proposals held for want of table
    /// room ([`MAX_KEPT_RELAYED_BYTES`]), with each proposal's sequence
    /// number. Every one is of a held proposal.
    kept: BTreeMap<CommandId, (u64, PayloadRecordV1)>,
    /// The same commands in the leader's order: the order their turns
    /// come in.
    kept_order: BTreeSet<(u64, CommandId)>,
    /// What they count against the bound ([`kept_relayed_size`]).
    kept_bytes: usize,
    /// The bound: [`MAX_KEPT_RELAYED_BYTES`] unless lowered.
    kept_bound: usize,
    /// Relayed payloads kept for want of room.
    relayed_kept: u64,
    /// Kept payloads taken as the room came, with no ask.
    relayed_kept_taken: u64,
}

/// What a follower did with the payloads relayed proposals carried
/// (task-d102, #224 review): whether it took them from the proposals or
/// had to fetch them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RelayTaken {
    /// Proposal frames taken.
    pub frames: u64,
    /// Payloads taken from relayed proposals.
    pub taken: u64,
    /// Relayed proposals for a command known here already.
    pub known: u64,
    /// Relayed proposals whose payload wasn't taken, to be fetched.
    pub not_taken: u64,
    /// Relayed proposals whose payload was kept beside the held proposal
    /// for want of table room (the follower trap on #185), to be taken as
    /// the room comes rather than fetched.
    pub kept: u64,
    /// Kept payloads taken as the room came, with no ask.
    pub kept_taken: u64,
    /// Adoption batches the frames wrote (step 2b): one a frame unless a
    /// frame's adoptions passed a batch's bounds, or the frame wrote a
    /// batch of another kind between two of them.
    pub frame_batches: u64,
    /// Adoptions in those batches.
    pub frame_adoptions: u64,
}

impl RelayTaken {
    /// Add `other`'s counts to these.
    pub fn add(&mut self, other: &Self) {
        self.frames = self.frames.saturating_add(other.frames);
        self.taken = self.taken.saturating_add(other.taken);
        self.known = self.known.saturating_add(other.known);
        self.not_taken = self.not_taken.saturating_add(other.not_taken);
        self.kept = self.kept.saturating_add(other.kept);
        self.kept_taken = self.kept_taken.saturating_add(other.kept_taken);
        self.frame_batches = self.frame_batches.saturating_add(other.frame_batches);
        self.frame_adoptions = self.frame_adoptions.saturating_add(other.frame_adoptions);
    }
}

/// A follower's learning passes (lever 2, step 1): the passes made over
/// every accepted command, and the ones a proposal frame or a step of
/// storage events passed over because nothing since its last pass gave a
/// vote, adopted or made an adoption durable for a command that pass
/// could commit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LearnPasses {
    /// Passes made over every accepted command.
    pub full: u64,
    /// Passes a frame passed over.
    pub skipped: u64,
    /// Passes a step of storage events passed over.
    pub skipped_storage: u64,
    /// Of those, the ones passed over while this replica campaigned.
    pub skipped_storage_campaigning: u64,
    /// Of those, the ones passed over at a catch-up window's batch made
    /// durable.
    pub skipped_storage_window: u64,
}

/// What a follower's campaigns' selections dropped behind a command no
/// report holds (task-d119; see [`Follower::unreported_drops`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnreportedDrops {
    /// Possible-fast candidates a selection dropped whose dependencies
    /// reach a command no report holds and this replica doesn't hold
    /// decided. Every selection made counts, bound or not.
    pub undecided: u64,
    /// Selections bound that dropped a possible-fast candidate whose
    /// dependencies reach a command no report holds, where every such
    /// command is one this replica holds decided: it executed it and
    /// forgot it, and the drop is right.
    pub bound_decided: u64,
    /// Selections bound that dropped a possible-fast candidate whose
    /// dependencies reach a command no report holds and this replica
    /// doesn't hold decided. The simulator fails a run where it isn't
    /// zero and the journal fails a failed batch's queue with it, as
    /// `coordd`'s does (task-d119's note).
    pub bound_undecided: u64,
    /// Campaigns given up as `Behind` whose selection dropped a
    /// possible-fast candidate whose dependencies reach a command no
    /// report holds and this replica doesn't hold decided: the
    /// selections task-d121's condition 5 keeps the rule off (its C0
    /// measurement).
    pub behind_undecided: u64,
}

/// Possible-fast candidates a follower's campaigns' selections dropped on
/// the path check alone (task-d123; see [`Follower::prefix_drops`]):
/// ordered after every adopted command and closing no cycle, but with a
/// command the member's records put before them that the selection
/// neither holds, keeps nor waits on. Every selection made counts, bound
/// or not.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrefixDrops {
    /// Those whose member's walk read its own record of a command the
    /// selection holds at ACCEPT under another path: the reading the
    /// one-conflict-key premise rests on (design Section 4.9).
    pub other_path: u64,
    /// The rest.
    pub same_path: u64,
}

/// What a follower is taking while it learns once for many inputs
/// (lever 2, step 1; see [`Follower::learn`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LearnScope {
    /// A proposal frame's entries.
    Frame,
    /// A step of storage events ([`Follower::step_storage`]).
    Storage,
}

/// The retry-key bindings a restart restores from the payload rows
/// (task-d33).
///
/// A replica can hold two payload rows under one retry key: the payload
/// fetched for a leader's proposal, a Sync entry or its own selection
/// takes the binding over from a presentation this replica took first,
/// and a pulled decision is written beside one it holds. The binding goes
/// to the command the table holds furthest along. A tie is left unbound:
/// the next exact presentation of either command binds it again
/// (`on_request`, `AlreadyInitialized`). Collected in identity order, the
/// binding went to whichever command sorted last, and a restart could
/// restore the presentation the leader's had displaced and refuse exact
/// retries of the leader's command as another command's.
/// The commands of `known` with no payload (task-d46).
///
/// A command `nothing` names is carried, held or adopted as nothing
/// (task-d121): it has no payload to lack.
fn lacking<'a>(
    known: impl Iterator<Item = &'a CommandId>,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    nothing: impl Fn(&CommandId) -> bool,
) -> alloc::collections::BTreeSet<CommandId> {
    known
        .filter(|c| !payloads.contains_key(c) && !nothing(c))
        .copied()
        .collect()
}

/// Whether `table` holds `command` as nothing (task-d121).
fn holds_nothing(table: &CommandTable, command: &CommandId) -> bool {
    table.record(command).is_some_and(CommandRecord::is_nothing)
}

/// Whether an adopted `command` has no payload to lack as a nothing
/// (task-d121): its record a nothing, or the record retired as one. A
/// nothing executed and retired stays adopted until the table forgets
/// it, and the index of adopted commands lacking a payload must not take
/// it back in the meantime.
fn adopted_as_nothing(table: &CommandTable, command: &CommandId) -> bool {
    table
        .record(command)
        .map_or_else(|| table.decided_nothing(command), CommandRecord::is_nothing)
}

/// Whether a held proposal is of a nothing (task-d121).
fn proposes_nothing(held: &BTreeMap<CommandId, HeldProposal>, command: &CommandId) -> bool {
    held.get(command)
        .is_some_and(|h| is_nothing(&h.proposal.admission))
}

/// Whether a pending Sync entry carries a nothing (task-d121).
fn carries_nothing(pending: &BTreeMap<CommandId, SyncEntry>, command: &CommandId) -> bool {
    pending
        .get(command)
        .is_some_and(|e| e.admission.as_ref().is_some_and(is_nothing))
}

/// Whether `adopted` holds `command`'s durable adoption under `seqnum`:
/// what an entry of the commit frontier's index names (Codex on #269).
fn names_adoption(
    adopted: &crate::digest::DigestMap<CommandId, (u64, bool)>,
    seqnum: u64,
    command: &CommandId,
) -> bool {
    matches!(adopted.get(command), Some(&(s, true)) if s == seqnum)
}

fn restored_bindings<'a>(
    table: &CommandTable,
    payloads: impl IntoIterator<Item = (&'a CommandId, &'a PayloadRecordV1)>,
) -> BTreeMap<RetryKey, CommandId> {
    let mut furthest: BTreeMap<RetryKey, (Option<Phase>, Option<CommandId>)> = BTreeMap::new();
    for (c, p) in payloads {
        let phase = table.phase_of(c);
        match furthest.get_mut(&p.retry_key) {
            None => {
                furthest.insert(p.retry_key, (phase, Some(*c)));
            }
            Some((at, bound)) => {
                if phase > *at {
                    *at = phase;
                    *bound = Some(*c);
                } else if phase == *at {
                    *bound = None;
                }
            }
        }
    }
    furthest
        .into_iter()
        .filter_map(|(key, (_, c))| c.map(|c| (key, c)))
        .collect()
}

impl Follower {
    /// A follower from its configuration, the recovered promise row, the
    /// durable dependency rows of the epoch and the durable payload rows.
    /// The payload rows carry the retry key each command was derived from,
    /// so the one-key-one-payload binding survives a restart: a client
    /// reusing a durable retry key with other bytes is a conflict, never a
    /// second command.
    /// `executed_through` is the application's durable execution
    /// position: the learner resumes from it, so the next command it
    /// establishes is the one the applier will plan, not position one.
    ///
    /// Recovers *unsealed*: a replica whose configuration may have been
    /// sealed comes back through [`Follower::recover_with_syncs`], which
    /// takes the seal row. The two are separate so that recovering a
    /// sealed configuration is something a caller writes down rather
    /// than something it gets by default (task-55).
    pub fn recover(
        config: FollowerConfig,
        durable_promise: Option<PromiseRecordV1>,
        rows: impl IntoIterator<Item = (CommandId, CommandRecord)>,
        payloads: impl IntoIterator<Item = (CommandId, PayloadRecordV1)>,
        executed_through: ExecutionPosition,
    ) -> Self {
        Follower::recover_with_syncs(
            config,
            durable_promise,
            None,
            rows,
            payloads,
            core::iter::empty(),
            executed_through,
        )
    }

    /// Recover with the epoch's durable Sync rows as well. The row of the
    /// ballot this replica synchronized to is the selection it accepted:
    /// its installation resumes here, so a restart between the marker and
    /// the last installed entry cannot report a completed synchronization
    /// over an incomplete ledger.
    pub fn recover_with_syncs(
        config: FollowerConfig,
        durable_promise: Option<PromiseRecordV1>,
        durable_seal: Option<crate::rows::SealRecordV1>,
        rows: impl IntoIterator<Item = (CommandId, CommandRecord)>,
        payloads: impl IntoIterator<Item = (CommandId, PayloadRecordV1)>,
        syncs: impl IntoIterator<Item = (Ballot, SyncDecision)>,
        executed_through: ExecutionPosition,
    ) -> Self {
        let payloads: BTreeMap<CommandId, PayloadRecordV1> = payloads.into_iter().collect();
        let ballots = BallotState::recover_sealed(
            config.identity.clone(),
            config.genesis,
            durable_promise,
            durable_seal,
        );
        let syncs: Vec<(Ballot, SyncDecision)> = syncs.into_iter().collect();
        let durable_counted = syncs
            .iter()
            .filter(|(_, d)| !d.counted.is_empty())
            .map(|(b, d)| (*b, d.counted.clone()))
            .collect();
        let resumed: Option<SyncDecision> = syncs
            .into_iter()
            .find(|(b, _)| *b == ballots.synced())
            .map(|(_, d)| d);
        let rows: Vec<(CommandId, CommandRecord)> = rows.into_iter().collect();
        let ledger = DurableLedger::restore(rows.iter().cloned());
        let table = CommandTable::restore(Some(config.capacity), rows);
        // A promise not yet synchronized owes the Sync of its ballot its
        // cut (task-d24). The report that named it went with the process,
        // but nothing is admitted or adopted after a promise, so the
        // undecided durable records are the ones it named.
        let report_cut = (ballots.promised() != ballots.synced())
            .then(|| (ballots.promised(), table.undecided().copied().collect()));
        let bindings = restored_bindings(&table, payloads.iter());
        let adopted: crate::digest::DigestMap<CommandId, (u64, bool)> = table
            .records()
            .filter(|(_, r)| r.phase >= Phase::Accept)
            .map(|(c, _)| (*c, (u64::MAX, true)))
            .collect();
        let adopted_lacking = lacking(adopted.keys(), &payloads, |c| adopted_as_nothing(&table, c));
        Follower {
            replay: crate::replay::EvidenceStore::new(config.capacity),
            answer_on_release: BTreeSet::new(),
            relayed_taken: 0,
            frames_taken: 0,
            taking_frame: false,
            frame_batch: None,
            frame_batches: 0,
            frame_adoptions: 0,
            relayed_known: 0,
            relayed_not_taken: 0,
            learn_touched: None,
            learn_scope: None,
            learn_passes: LearnPasses::default(),
            unreported_drops: UnreportedDrops::default(),
            prefix_drops: PrefixDrops::default(),
            frontier_ready: BTreeSet::new(),
            kept: BTreeMap::new(),
            kept_order: BTreeSet::new(),
            kept_bytes: 0,
            kept_bound: MAX_KEPT_RELAYED_BYTES,
            relayed_kept: 0,
            relayed_kept_taken: 0,
            catch_up: CatchUp::default(),
            diverged: None,
            config,
            sync_barrier: None,
            sync_demoted: Vec::new(),
            sync_released: Vec::new(),
            sync_unwritten: None,
            synced_before: None,
            boot: None,
            alloc: None,
            outbox: None,
            ballots,
            table,
            bindings,
            held: BTreeMap::new(),
            adopted,
            adopted_lacking,
            held_lacking: alloc::collections::BTreeSet::new(),
            rebinds: alloc::collections::BTreeSet::new(),
            sync_lacking: alloc::collections::BTreeSet::new(),
            sync_refacts: alloc::collections::BTreeSet::new(),
            #[cfg(test)]
            missing_examined: core::cell::Cell::new(0),
            #[cfg(test)]
            selection_read: core::cell::Cell::new(0),
            #[cfg(test)]
            swept: core::cell::Cell::new(0),
            held_check: alloc::collections::BTreeSet::new(),
            held_waiters: BTreeMap::new(),
            pending: BTreeMap::new(),
            deferred: BTreeMap::new(),
            votes: crate::digest::map(),
            // A payload this replica made durable stays servable after a
            // restart: a report claiming the payload is present must be one
            // this replica can honour.
            served_payloads: payloads.keys().copied().collect(),
            payload_cursor: 0,
            payloads_answered: 0,
            fast_counts: FastPathCounts::default(),
            missed: MissedLog::default(),
            payloads_asked: alloc::collections::BTreeSet::new(),
            payload_requests: 0,
            campaign_selection_reads: 0,
            payloads,
            durable_payloads: PayloadsInFlight::new(),
            unwritten: BTreeSet::new(),
            payload_unwritten: BTreeSet::new(),
            installs: BTreeMap::new(),
            sync_reinstall: false,
            sync_examine: false,
            catch_up_reinstall: false,
            ledger,
            learner: Learner::new(executed_through),
            campaign: None,
            selection_rules: crate::recovery::SelectionRules::default(),
            executed_rows: BTreeMap::new(),
            retired_wanted: BTreeSet::new(),
            retired_proposals: BTreeMap::new(),
            behind: None,
            report_wait: true,
            report_waits: 0,
            reproposed_commit_dependency_refusals: 0,
            floor_above_genesis: false,
            nothing_decided: 0,
            nothing_kept_by_drop: 0,
            unbacked: None,
            behind_voters: None,
            report_due: None,
            served_report: None,
            served_refusal: None,
            report_cut,
            sync_pending: BTreeMap::new(),
            sync_waiters: BTreeMap::new(),
            sync_rescan: false,
            sync_examined: 0,
            sync_carried: 0,
            named_facts: BTreeMap::new(),
            halted: None,
            recovery_cycle: None,
            won: None,
            awaiting_sync: Vec::new(),
            rejections: Vec::new(),
            admitted: None,
            mark_next_admitted: false,
            mark_next_relayed: false,
            synced_selection: resumed.clone(),
            durable_counted,
            resumed,
            early_sync: None,
            sync_behind_promise: None,
            sync_behind_rows: None,
            sync_behind_execution: None,
            syncs_held_for_execution: 0,
            installer_rule: true,
            leader_committed: None,
            proposal_cursor: 0,
        }
        .resume_sync()
    }

    /// Queue the entries of a resumed selection that this replica has not
    /// installed yet. Installation itself waits for boot, like everything
    /// else that needs a barrier allocator.
    fn resume_sync(mut self) -> Self {
        let Some(decision) = self.resumed.take() else {
            return self;
        };
        // A durable selection with a cycle was written by another build:
        // nothing of it is installed, and the replica stays halted
        // (task-d21).
        if let Err(cycle) = crate::recovery::entry_order(&decision) {
            self.halt_on_cycle(cycle);
            return self;
        }
        self.named_facts = named_facts(&decision);
        for (c, e) in &decision.entries {
            if self.table.phase_of(c).is_none() {
                self.table.expect_beyond_capacity(*c);
            }
            if self.table.phase_of(c) < Some(Phase::Commit) {
                self.sync_pending.insert(*c, e.clone());
            }
        }
        self.note_sync_all();
        self.sync_rescan = true;
        self.table.watch_raises(!self.sync_pending.is_empty());
        self.won = None;
        self
    }

    /// The executed commands of the history, restored by
    /// [`Follower::restore_execution`], that executed as a decided nothing
    /// (task-d121): read from their executed rows, since their dependency
    /// rows are gone. A submission of one is refused as decided, as before
    /// the restart, rather than answered `Forgotten` (#328's item 6).
    pub fn restore_nothing_history(
        mut self,
        nothings: impl IntoIterator<Item = CommandId>,
    ) -> Self {
        for c in nothings {
            self.table.restore_retired_nothing(&c);
            // Restored as executed and still in the window, it was adopted
            // and read as lacking its payload; a decided nothing has none
            // to lack (task-d116's test found the index left stale).
            self.note_lacking(c);
        }
        self
    }

    /// Restore the durable execution frontier: the commands whose executed
    /// identity rows exist are marked executed and the learner resumes
    /// after `through`. Called before boot on a recovered follower; the
    /// rows are the materializer's, written in the same batch as the
    /// application rows (Section 6.5), so this never invents execution.
    ///
    /// The executed records are then retired, in the order they executed,
    /// and what that leaves forgotten is swept (task-d05). Every durable
    /// dependency row comes back as a record, so a voter restarted after
    /// a long history held all of it as live records, and reported all of
    /// it to the first candidate that asked -- which after a kill is
    /// straight away.
    pub fn restore_execution(
        mut self,
        through: ExecutionPosition,
        executed: impl IntoIterator<Item = CommandId>,
    ) -> Self {
        let executed: Vec<CommandId> = executed.into_iter().collect();
        for c in &executed {
            self.table.restore_executed(c);
            // An identity whose record is gone (deleted at its execution,
            // or by a trim, or left out of a bounded read) is history, not
            // an adoption: adopted, it was read as lacking its payload and
            // asked of peers, whose answer is refused as a duplicate, for
            // good (#420 review).
            if self.table.record(c).is_some() {
                self.adopted.entry(*c).or_insert((u64::MAX, true));
            }
        }
        for c in &executed {
            let _ = self.table.retire(c);
        }
        // A resumed selection queued what the table did not hold then
        // (`resume_sync`). A bounded read (task-d116) leaves out the
        // records of commands executed below its window, so an entry
        // naming one was queued, and would keep asking for a payload the
        // sweep below forgets. Executed now, it is dropped, as a read of
        // the whole history never queued it.
        let table = &self.table;
        self.sync_pending
            .retain(|c, _| table.phase_of(c) < Some(Phase::Commit));
        self.table.watch_raises(!self.sync_pending.is_empty());
        self.sweep_history();
        // What is not forgotten yet is dropped as the table forgets it,
        // as if it had executed after the restart (task-d111's cut (d)).
        // What the sweep just dropped is not queued: queued, the whole
        // history would wait at the front for the first execution to let
        // all but the queue's bound go, unforgotten as far as the queue
        // knows, and owed to a sweep (#221 review).
        let table = &self.table;
        self.ledger
            .executed_before(executed.iter().copied().filter(|c| !table.forgotten(c)));
        self.learner = Learner::with_mode(through, self.learner.mode());
        // What executes from here on is compared with a donor's by the
        // first ask, which starts here (task-d25).
        let restored = self
            .table
            .records()
            .filter(|(_, r)| r.phase == Phase::Commit)
            .map(|(c, _)| *c)
            .collect();
        self.catch_up.since_boot = SinceBoot::at(through, restored);
        self
    }

    /// Restore the durable payloads of recovered commands (their
    /// `payload_v1` rows, written in the same batch as the dependency row)
    /// so the materializer and payload requests are served after a
    /// restart. Called before boot; unknown commands are ignored.
    pub fn restore_payloads(
        mut self,
        payloads: impl IntoIterator<Item = (CommandId, PayloadRecordV1)>,
    ) -> Self {
        let mut touched: BTreeSet<RetryKey> = BTreeSet::new();
        for (c, p) in payloads {
            if self.table.phase_of(&c).is_none() {
                continue;
            }
            // History stays swept: `restore_execution` has just forgotten
            // it, and reloading it here would hold a payload per command
            // ever executed until the next sweep (task-d05), and a binding
            // per command ever executed for good (task-d26).
            if self.table.forgotten(&c) {
                continue;
            }
            touched.insert(p.retry_key);
            self.payloads.insert(c, p);
            self.note_lacking(c);
            self.served_payloads.insert(c);
        }
        let restored = restored_bindings(
            &self.table,
            self.payloads
                .iter()
                .filter(|(_, p)| touched.contains(&p.retry_key)),
        );
        for key in touched {
            match restored.get(&key) {
                Some(c) => {
                    self.bindings.insert(key, *c);
                }
                None => {
                    self.bindings.remove(&key);
                }
            }
        }
        self
    }

    /// A follower from state carried across a role change, under `quorum`.
    pub fn from_recovered(state: RecoveredState, quorum: BallotConfiguration) -> Self {
        // The selection of the ballot this replica is synchronized to, as a
        // restart reads it from the durable Sync row: a deposed leader's
        // own, whose entries it may not have installed (task-d34). Without
        // it, a selected command whose payload the leader lacked was
        // pre-accepted afresh when the payload came, and reported so under
        // the synchronized ballot.
        let selection = state
            .synced_selection
            .filter(|d| d.ballot == state.ballots.synced());
        // A payload held here, of a command not yet executed, with no
        // payload row known durable: a deposed leader's batch that writes
        // it may still be in flight, and this follower does not track the
        // leader's batches. Durable, it never marks the row served; failed,
        // it never marks it unwritten. Of a command already committed, no
        // later vote or installation writes it again, so the command
        // executed with its row tracked nowhere (protocol_sim row 21,
        // three voters, seed 1853: node 2's own payload batch failed, it
        // led, wrote the row again as a leader does for a payload it does
        // not serve, and was deposed with that batch in flight: by another
        // voter's campaign, since only a follower campaigns). So the row is
        // written again in a batch this follower tracks before the command
        // executes, as after a failed payload batch ([`Follower::stale`],
        // [`Follower::carry_stale`]).
        let payload_unwritten = state
            .payloads
            .keys()
            .filter(|c| {
                !state.served_payloads.contains(c)
                    && state.table.phase_of(c).is_some_and(|p| p < Phase::Executed)
            })
            .copied()
            .collect();
        Follower {
            config: FollowerConfig {
                identity: state.identity,
                genesis: quorum.ballot(),
                quorum,
                frontend: state.frontend,
                capacity: state.capacity,
            },
            boot: state.boot,
            alloc: state.alloc,
            outbox: state.outbox,
            ballots: state.ballots,
            table: state.table,
            bindings: state.bindings,
            held: BTreeMap::new(),
            adopted: crate::digest::map(),
            adopted_lacking: alloc::collections::BTreeSet::new(),
            held_lacking: alloc::collections::BTreeSet::new(),
            rebinds: alloc::collections::BTreeSet::new(),
            sync_lacking: alloc::collections::BTreeSet::new(),
            sync_refacts: alloc::collections::BTreeSet::new(),
            #[cfg(test)]
            missing_examined: core::cell::Cell::new(0),
            #[cfg(test)]
            selection_read: core::cell::Cell::new(0),
            #[cfg(test)]
            swept: core::cell::Cell::new(0),
            held_check: alloc::collections::BTreeSet::new(),
            held_waiters: BTreeMap::new(),
            pending: BTreeMap::new(),
            votes: crate::digest::map(),
            payloads: state.payloads,
            durable_payloads: PayloadsInFlight::new(),
            unwritten: BTreeSet::new(),
            payload_unwritten,
            installs: BTreeMap::new(),
            sync_reinstall: false,
            sync_examine: false,
            catch_up_reinstall: false,
            served_payloads: state.served_payloads,
            payload_cursor: 0,
            payloads_answered: 0,
            fast_counts: FastPathCounts::default(),
            missed: MissedLog::default(),
            payloads_asked: alloc::collections::BTreeSet::new(),
            payload_requests: 0,
            campaign_selection_reads: 0,
            ledger: state.ledger,
            learner: state.learner,
            deferred: BTreeMap::new(),
            campaign: None,
            selection_rules: crate::recovery::SelectionRules::default(),
            executed_rows: BTreeMap::new(),
            retired_wanted: BTreeSet::new(),
            retired_proposals: BTreeMap::new(),
            behind: None,
            report_wait: true,
            report_waits: 0,
            reproposed_commit_dependency_refusals: 0,
            floor_above_genesis: false,
            nothing_decided: 0,
            nothing_kept_by_drop: 0,
            unbacked: None,
            behind_voters: None,
            // A report owed to a candidate is an obligation of the replica,
            // not of the role it held when the request arrived: dropping it
            // would stall a candidate that needs this replica's majority.
            report_due: state.report_due,
            served_report: state.served_report,
            served_refusal: state.served_refusal,
            report_cut: state.report_cut,
            sync_pending: BTreeMap::new(),
            sync_waiters: BTreeMap::new(),
            sync_rescan: false,
            sync_examined: 0,
            sync_carried: 0,
            named_facts: BTreeMap::new(),
            halted: None,
            recovery_cycle: None,
            sync_barrier: None,
            sync_demoted: Vec::new(),
            sync_released: Vec::new(),
            sync_unwritten: None,
            synced_before: None,
            won: None,
            awaiting_sync: Vec::new(),
            rejections: Vec::new(),
            admitted: None,
            mark_next_admitted: false,
            mark_next_relayed: false,
            resumed: selection.clone(),
            early_sync: None,
            sync_behind_promise: None,
            sync_behind_rows: None,
            sync_behind_execution: None,
            syncs_held_for_execution: 0,
            installer_rule: true,
            synced_selection: selection,
            durable_counted: Vec::new(),
            leader_committed: None,
            proposal_cursor: 0,
            replay: crate::replay::EvidenceStore::new(state.capacity),
            answer_on_release: BTreeSet::new(),
            relayed_taken: 0,
            frames_taken: 0,
            taking_frame: false,
            frame_batch: None,
            frame_batches: 0,
            frame_adoptions: 0,
            relayed_known: 0,
            relayed_not_taken: 0,
            learn_touched: None,
            learn_scope: None,
            learn_passes: LearnPasses::default(),
            unreported_drops: UnreportedDrops::default(),
            prefix_drops: PrefixDrops::default(),
            frontier_ready: BTreeSet::new(),
            kept: BTreeMap::new(),
            kept_order: BTreeSet::new(),
            kept_bytes: 0,
            kept_bound: MAX_KEPT_RELAYED_BYTES,
            relayed_kept: 0,
            relayed_kept_taken: 0,
            catch_up: CatchUp::default(),
            diverged: None,
        }
        .resume_sync()
    }

    /// Give up the role: everything durable or learned, nothing
    /// ballot-scoped.
    pub fn into_recovered(mut self) -> RecoveredState {
        // Held proposals are ballot-scoped and stay here; what the table
        // noted for them would only grow under the next role.
        self.table.watch_moves(false);
        // Taken in after the campaign cut its own report: pre-accepted
        // here and fenced from any acknowledgement (`on_admitted`), so no
        // ballot decided them and no selection of this campaign names
        // them. A retry finds them initialized and is answered as a
        // duplicate, so unless the leader proposes them nothing does
        // (task-d33, protocol_sim row 5, three voters, seed 3).
        let arrived: BTreeSet<CommandId> = self
            .campaign
            .as_ref()
            .and_then(Campaign::own)
            .map(|own| {
                let named: BTreeSet<CommandId> = own.entries.iter().map(|e| e.command).collect();
                self.table
                    .records()
                    .filter(|(c, r)| {
                        r.phase == Phase::PreAccept && r.payload.is_some() && !named.contains(c)
                    })
                    .map(|(c, _)| *c)
                    .collect()
            })
            .unwrap_or_default();
        RecoveredState {
            identity: self.config.identity,
            ballots: self.ballots,
            table: self.table,
            ledger: self.ledger,
            payloads: self.payloads,
            bindings: self.bindings,
            served_payloads: self.served_payloads,
            learner: self.learner,
            boot: self.boot,
            alloc: self.alloc,
            outbox: self.outbox,
            report_due: self.report_due,
            served_report: self.served_report,
            served_refusal: self.served_refusal,
            report_cut: self.report_cut,
            frontend: self.config.frontend,
            capacity: self.config.capacity,
            synced_selection: self.synced_selection,
            arrived,
        }
    }

    /// The current ballot configuration.
    pub const fn quorum(&self) -> &BallotConfiguration {
        &self.config.quorum
    }

    /// The Sync this replica selected and activated as the new leader, if
    /// its campaign won.
    pub const fn won(&self) -> Option<&SyncDecision> {
        self.won.as_ref()
    }

    /// The campaign in progress.
    pub const fn campaign_state(&self) -> Option<&Campaign> {
        self.campaign.as_ref()
    }

    /// Switch task-d120's wait for the unread reports on or off. On by
    /// default; off, a campaign refused as `Behind` is given up at once,
    /// as before the wait.
    pub const fn set_report_wait(&mut self, on: bool) {
        self.report_wait = on;
    }

    /// The ballot and dependency of a campaign waiting for the reports
    /// it hasn't read before it gives up as `Behind` (task-d120). The
    /// runtime times the wait from when it first sees it, and calls
    /// [`Follower::end_report_wait`] once the bound passes.
    pub fn report_wait(&self) -> Option<(Ballot, CommandId)> {
        let c = self.campaign.as_ref()?;
        Some((c.ballot(), c.report_wait()?))
    }

    /// Campaigns that waited for the reports they hadn't read rather than
    /// give up as `Behind` at once (task-d120): each wait counted once.
    pub const fn report_waits(&self) -> u64 {
        self.report_waits
    }

    /// Selections this replica's campaigns refused as `Behind` on a
    /// dependency of a COMMIT entry that the selection only re-proposes
    /// (task-d125): each refusal counted, the ones the campaign then
    /// waits on among them. Proposed again, such a dependency would be
    /// decided a second time. A count that keeps rising with no leader is
    /// the stall the release notes list: no voter that executed it is
    /// back.
    pub const fn reproposed_commit_dependency_refusals(&self) -> u64 {
        self.reproposed_commit_dependency_refusals
    }

    /// The bound on the wait for the unread reports passed (task-d120):
    /// select once more from the reports in hand, and give the campaign
    /// up as `Behind` if the selection is still refused.
    pub fn end_report_wait(&mut self) -> Vec<Effect> {
        let Some(c) = self.campaign.as_mut() else {
            return Vec::new();
        };
        if !c.end_report_wait() {
            return Vec::new();
        }
        self.advance_campaign()
    }

    /// Start a campaign for `ballot` (this replica must be its leader):
    /// promise to itself durably, then ask every other voter.
    pub fn campaign(&mut self, ballot: Ballot) -> Vec<Effect> {
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        if ballot.leader != self.config.identity.replica {
            self.rejections.push(FollowerRejection::CannotLead);
            return Vec::new();
        }
        if let Some(missing) = self.behind {
            self.rejections.push(FollowerRejection::Behind { missing });
            return Vec::new();
        }
        if let Some(command) = self.unbacked {
            self.rejections
                .push(FollowerRejection::Unbacked { command });
            return Vec::new();
        }
        if !self.catch_up.running.is_empty() {
            // A window's comparison with its donor is the follower's, and
            // the role change a won campaign is would drop it: the window
            // executes first, which takes no longer than its batch
            // (task-d25).
            self.rejections.push(FollowerRejection::CatchingUp);
            return Vec::new();
        }
        if let Some(needed) = self.behind_voters {
            let executed = self.executed_through();
            if executed.get() < needed.get() {
                self.rejections
                    .push(FollowerRejection::BehindVoters { executed, needed });
                return Vec::new();
            }
            self.behind_voters = None;
        }
        let Ok(config) = BallotConfiguration::c2_default(
            self.config.identity.epoch,
            ballot,
            self.config.identity.voters.clone(),
        ) else {
            self.rejections.push(FollowerRejection::CannotLead);
            return Vec::new();
        };
        let outstanding: Vec<BarrierId> = self.outstanding_for_cut();
        let alloc = self.alloc.as_mut().expect("booted");
        // A replica campaigning for itself: its own authenticated identity.
        let me = PeerId {
            replica: self.config.identity.replica,
            incarnation: self.config.identity.incarnation,
        };
        let effects = match self
            .ballots
            .on_new_leader(me, ballot, boot, alloc, &outstanding)
        {
            Ok(e) => e,
            Err(e) => {
                self.rejections.push(FollowerRejection::Promise(e));
                return Vec::new();
            }
        };
        let Effect::Persist(batch) = &effects.persist else {
            unreachable!("promise persists")
        };
        let promise_barrier = batch.barrier;
        self.report_due = Some(ReportDue {
            ballot,
            to: PeerId {
                replica: self.config.identity.replica,
                incarnation: self.config.identity.incarnation,
            },
            requires: effects.reply.requires.clone(),
            candidate: None,
        });
        let context = self.ballots.context(boot, ballot, LocalJournalSeq::ZERO);
        let outbox = self.outbox.as_mut().expect("booted");
        for voter in &self.config.identity.voters {
            if *voter == self.config.identity.replica {
                continue;
            }
            outbox.publish(PendingSend {
                context,
                requires: alloc::vec![promise_barrier],
                to: PeerId {
                    replica: *voter,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                frame: ProtocolMessage::NewLeader {
                    ballot,
                    executed: self.learner.executed_through(),
                    store: self.ballots.identity().store,
                }
                .encode(),
            });
        }
        // The ballot this replica ran under is the likeliest source of the
        // selection: its fast set is the one recovery must look for fast
        // decisions of, whatever it is (task-d31).
        self.executed_rows.clear();
        self.campaign = Some(
            Campaign::new(config)
                .bounded(crate::recovery::MAX_REPORT_ENTRIES)
                .knowing(self.config.quorum.clone())
                .ruled(self.campaign_rules()),
        );
        let mut out = alloc::vec![effects.persist];
        out.extend(self.release());
        out
    }

    /// Ask the voters that promised this replica's campaign for the report
    /// pages that have not arrived (task-d28): a page is published once,
    /// on a lane that drops when full, and one lost page used to cost the
    /// whole ballot. And ask the voters that have not promised for their
    /// promise again (task-d82): a `NewLeader` is published once too.
    /// Driven on an interval while the campaign selects; nothing is asked
    /// once the selection is made, but for one kept through a payload
    /// wait (task-d121).
    pub fn request_report_pages(&mut self) -> Vec<Effect> {
        let (Some(campaign), Some(boot)) = (self.campaign.as_ref(), self.boot) else {
            return Vec::new();
        };
        let asks = campaign.missing_pages();
        let unpromised = campaign.unpromised();
        if asks.is_empty() && unpromised.is_empty() {
            return Vec::new();
        }
        let ballot = campaign.ballot();
        let context = self.ballots.context(boot, ballot, LocalJournalSeq::ZERO);
        let executed = self.learner.executed_through();
        let store = self.ballots.identity().store;
        let outbox = self.outbox.as_mut().expect("booted");
        for voter in unpromised {
            outbox.publish(PendingSend {
                context,
                requires: Vec::new(),
                to: PeerId {
                    replica: voter,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                frame: ProtocolMessage::NewLeader {
                    ballot,
                    executed,
                    store,
                }
                .encode(),
            });
        }
        for (voter, pages) in asks {
            outbox.publish(PendingSend {
                context,
                requires: Vec::new(),
                to: PeerId {
                    replica: voter,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                frame: ProtocolMessage::ReportPageRequest { ballot, pages }.encode(),
            });
        }
        self.release()
    }

    /// Report pages this replica holds: its campaign's, and those of the
    /// report it last sent a candidate (task-d28).
    pub fn report_pages_held(&self) -> usize {
        self.campaign.as_ref().map_or(0, Campaign::pages_held)
            + self.served_report.as_ref().map_or(0, |s| s.pages.len())
    }

    /// Resume a campaign whose selection was durably bound before a crash:
    /// the same decision is published again; nothing is reselected.
    pub fn resume_campaign(&mut self, decision: SyncDecision) -> Vec<Effect> {
        if decision.ballot.leader != self.config.identity.replica
            || self.ballots.promised() != decision.ballot
        {
            self.rejections.push(FollowerRejection::CannotLead);
            return Vec::new();
        }
        let Ok(config) = BallotConfiguration::c2_default(
            self.config.identity.epoch,
            decision.ballot,
            self.config.identity.voters.clone(),
        ) else {
            self.rejections.push(FollowerRejection::CannotLead);
            return Vec::new();
        };
        self.campaign = Some(Campaign::resumed(config, decision).ruled(self.campaign_rules()));
        self.advance_campaign()
    }

    /// Send `from` again the pages of the report this replica sent it
    /// for `ballot` that it asks for (task-d28), from the same version;
    /// or the refusal it sent in place of that report (task-d119).
    fn answer_report_pages(
        &mut self,
        from: ReplicaId,
        ballot: Ballot,
        asked: &[u32],
    ) -> Vec<Effect> {
        if let (Some(refused), Some(boot)) = (self.served_refusal, self.boot)
            && refused.answers(from, ballot)
        {
            let reply = self
                .ballots
                .refusal(refused.to, ballot, boot, refused.executed);
            if let Some(outbox) = self.outbox.as_mut() {
                outbox.publish(reply);
            }
            return self.release();
        }
        let (Some(served), Some(boot)) = (self.served_report.as_ref(), self.boot) else {
            return Vec::new();
        };
        let pages = served.answer(from, ballot, asked);
        if pages.is_empty() {
            return Vec::new();
        }
        let to = served.to;
        let context = self.ballots.context(boot, ballot, LocalJournalSeq::ZERO);
        let outbox = self.outbox.as_mut().expect("booted");
        for page in pages {
            outbox.publish(PendingSend {
                context,
                requires: Vec::new(),
                to,
                frame: ProtocolMessage::ReportPage(page).encode(),
            });
        }
        self.release()
    }

    /// Deliver a report once every batch before its cut is durable: pages
    /// to a candidate, or the own report to this replica's campaign.
    fn deliver_due_report(&mut self) -> Vec<Effect> {
        let Some(due) = self.report_due.clone() else {
            return Vec::new();
        };
        let all_durable = self
            .outbox
            .as_ref()
            .is_some_and(|o| due.requires.iter().all(|b| o.is_durable(b)));
        if !all_durable {
            return Vec::new();
        }
        self.report_due = None;
        let own = self.learner.executed_through();
        if let Some(refused) = due.behind(own, self.config.capacity as u64) {
            let Some(boot) = self.boot else {
                return Vec::new();
            };
            self.rejections.push(FollowerRejection::Promise(refused));
            self.served_refusal = Some(crate::role::ServedRefusal {
                ballot: due.ballot,
                to: due.to,
                executed: own,
            });
            let reply = self.ballots.refusal(due.to, due.ballot, boot, own);
            if let Some(outbox) = self.outbox.as_mut() {
                outbox.publish(reply);
            }
            return self.release();
        }
        let report = self.report(due.ballot);
        self.report_cut = Some((
            due.ballot,
            report.entries.iter().map(|e| e.command).collect(),
        ));
        if due.to.replica == self.config.identity.replica {
            if let Some(c) = self.campaign.as_mut()
                && c.ballot() == due.ballot
            {
                c.own_store(
                    self.config.identity.incarnation,
                    self.ballots.identity().store,
                );
                c.own_report(report);
            }
            return self.advance_campaign();
        }
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        let context = self
            .ballots
            .context(boot, due.ballot, LocalJournalSeq::ZERO);
        let outbox = self.outbox.as_mut().expect("booted");
        // The pages are kept: one that is lost is asked for again, and
        // answered from this version, never a regenerated one (task-d28).
        let served =
            crate::summary::ServedReport::new(due.to, &report, self.ballots.identity().store);
        for page in &served.pages {
            outbox.publish(PendingSend {
                context,
                requires: Vec::new(),
                to: due.to,
                frame: ProtocolMessage::ReportPage(page.clone()).encode(),
            });
        }
        self.served_report = Some(served);
        self.release()
    }

    /// Select once a majority of complete reports is in, bind the result
    /// durably, then publish and activate it.
    fn advance_campaign(&mut self) -> Vec<Effect> {
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        let Some(campaign) = self.campaign.as_mut() else {
            return Vec::new();
        };
        if campaign.decision().is_none() {
            let (table, payloads) = (&self.table, &self.payloads);
            // A payload under other facts than the ones the reporters
            // name supplies nothing the selection can bind: it is fetched
            // like a missing one (task-d14).
            //
            // Under task-d121's rule what this candidate supplies is read
            // from the payloads it holds, not from a record's digest: the
            // rule reads the same answer, and a record whose payload never
            // arrived supplies nothing (#335 review).
            let ruled = campaign.rules().ruled();
            let supplied = |c: &CommandId, named: Option<Digest32>| {
                if ruled {
                    return table.phase_of(c) == Some(Phase::Executed)
                        || payloads
                            .get(c)
                            .is_some_and(|p| named.is_none_or(|d| p.admission_digest() == d));
                }
                match named {
                    Some(d) => {
                        table.phase_of(c) == Some(Phase::Executed)
                            || table.record(c).and_then(|r| r.payload) == Some(d)
                    }
                    None => table.phase_of(c).is_some(),
                }
            };
            // What this candidate decided itself, executed long ago and
            // forgotten included: a re-proposal of one is not chained
            // after the recovered order (task-d71).
            let decided = OwnDecisions {
                table,
                ledger: &self.ledger,
                rows: &self.executed_rows,
                payloads: &self.payloads,
            };
            let waited = campaign.waited();
            let selected = campaign
                .try_select_decided(crate::recovery::MAX_REPORT_ENTRIES, supplied, decided)
                .map(|d| d.is_some());
            self.unreported_drops.undecided += campaign.take_unreported_undecided();
            let (other_path, same_path) = campaign.take_prefix_drops();
            self.prefix_drops.other_path += other_path;
            self.prefix_drops.same_path += same_path;
            self.nothing_kept_by_drop += campaign.take_kept_by_drop();
            // The rule decides no new nothing above a floor.
            debug_assert!(
                !self.floor_above_genesis || campaign.decided_nothing() == 0,
                "a nothing decided above the forgetting floor"
            );
            // A selection that failed as `HalfInitialized` waits too, under
            // task-d121's rule. Where the runtime doesn't wait, that wait
            // passes at once and the campaign selects again under the
            // rule, as a `Behind` wait and a payload wait do (#335
            // review): nothing would end it.
            if !self.report_wait && campaign.report_wait().is_some() && campaign.pass_report_wait()
            {
                return self.advance_campaign();
            }
            // Counted once, as a `Behind` one is.
            self.report_waits = self
                .report_waits
                .saturating_add(u64::from(!waited && campaign.waited()));
            match selected {
                Ok(false) => return Vec::new(),
                Ok(true) => {}
                Err(e) => {
                    // Its own acceptance of a command whose payload no
                    // voter holds, every voter answered: every selection
                    // of a ballot it leads fails the same way, and its
                    // rising ballots fenced every other voter's campaign,
                    // so nobody led (protocol_sim row 10, five voters,
                    // seed 540, with every acknowledgement to a follower
                    // lost, catch-up on). It gives the campaign up until a
                    // Sync another voter selects releases the acceptance.
                    // Not campaigning is safe by construction; dropping
                    // the acceptance from its own report instead would
                    // change what a selection may release.
                    if let RecoveryError::HalfInitialized { replica, command } = &e
                        && *replica == self.config.identity.replica
                    {
                        self.unbacked = Some(*command);
                    }
                    self.rejections.push(FollowerRejection::Campaign(e));
                    self.campaign = None;
                    return Vec::new();
                }
            }
        }
        if campaign.binding().is_none() && !campaign.is_durable() {
            let (table, payloads) = (&self.table, &self.payloads);
            // The whole-selection checks and what the selection lacks are
            // read once per decision, not on every payload frame (the
            // takeover gap on #98): a candidate behind by P commands was
            // sent each payload by every promised voter, and each frame
            // ran this whole section over the selection again, about 15 ms
            // of its domain thread a missing command.
            if campaign.awaited().is_none() {
                let decision = campaign.decision().expect("selected");
                // The gap, the conflicts, the order and what is missing.
                self.campaign_selection_reads += 4;
                if let Some(refusal) = Self::refusal(table, payloads, decision, true) {
                    return self.refuse_or_wait(refusal);
                }
                let missing = Self::selection_missing(table, payloads, decision).collect();
                campaign.await_payloads(missing);
            }
            campaign.settle_awaited(None, |d, c| Self::still_awaited(table, payloads, d, c));
            let mut waiting = campaign.awaited().is_some_and(|a| !a.is_empty());
            if !waiting {
                // Nothing left of what was missing at the check: read the
                // selection once more before binding, since a record can
                // move by more than a payload's arrival.
                let decision = campaign.decision().expect("selected");
                // What is missing, the gap and the conflicts.
                self.campaign_selection_reads += 3;
                let missing: BTreeSet<CommandId> =
                    Self::selection_missing(table, payloads, decision).collect();
                waiting = !missing.is_empty();
                if waiting {
                    campaign.await_payloads(missing);
                } else if let Some(refusal) = Self::refusal(table, payloads, decision, false) {
                    // What the check at selection found nothing in, read
                    // again against the state the binding rests on: the
                    // table moved while the payloads were fetched.
                    return self.refuse_or_wait(refusal);
                }
            }
            // A selected command this replica never stored (it was down
            // while the request was admitted) needs its payload before the
            // result is bound: the new leader re-proposes from payloads,
            // never from identities alone. The reporting voters hold them
            // durably (they reported the command).
            if waiting {
                // Under task-d121's rule, a payload nobody can send is
                // decided as nothing once task-d120's wait has passed: the
                // wait starts here, and the asks go on meanwhile. With
                // every voter answered, or the runtime not waiting, it has
                // passed already.
                //
                // A wait already running ends too once the last voter
                // answers: no report is left that could hold the payload,
                // and the selection is made again under the rule rather
                // than wait out the bound (#335 review).
                if campaign.rules().ruled() && !campaign.report_wait_passed() {
                    if self.report_wait && !campaign.all_reported() {
                        if campaign.report_wait().is_none() {
                            let first = campaign
                                .awaited()
                                .and_then(|a| a.iter().next().copied())
                                .expect("waiting on a payload");
                            let started = !campaign.waited();
                            campaign.wait_for_payload_holders(first);
                            self.report_waits =
                                self.report_waits.saturating_add(u64::from(started));
                        }
                    } else if campaign.pass_report_wait() {
                        return self.advance_campaign();
                    }
                }
                // Ask for the next batch once the last ask was answered in
                // full: an ask carries at most `MAX_PAYLOAD_TRANSFER`
                // payloads back, so a candidate that asked once for
                // everything it lacked got one batch and then waited for
                // the rest for ever. An ask that is not answered in full
                // is the runtime's to repeat (`request_payloads`), to
                // every promised voter.
                if campaign.asked_payloads() && !self.payloads_asked.is_empty() {
                    return Vec::new();
                }
                return self.ask_campaign_payloads(false);
            }
            let table = &self.table;
            campaign.commit_executed(|c| match table.phase_of(c) {
                Some(Phase::Executed) => Some(table.record(c).map(|r| r.deps.clone())),
                _ => None,
            });
            let decision = campaign.decision().expect("selected").clone();
            // A selection whose Sync does not fit its row or its frame
            // refuses the campaign, named, rather than ending the process
            // at the write (task-d20).
            let update =
                match crate::rows::bounded_sync_update(self.config.identity.epoch, &decision) {
                    Ok(update) => update,
                    Err(e) => {
                        self.rejections.push(FollowerRejection::Campaign(e));
                        self.campaign = None;
                        return Vec::new();
                    }
                };
            // The campaign is borrowed: the check `allocate` makes, by field.
            assert!(
                self.frame_batch.is_none(),
                "a barrier allocated while a proposal frame's batch is open"
            );
            let barrier = self.alloc.as_mut().expect("booted").allocate();
            campaign.bound(barrier);
            self.nothing_decided += campaign.decided_nothing();
            if campaign.selected_past_undecided() {
                self.unreported_drops.bound_undecided += 1;
            } else if campaign.selected_past_unreported() {
                self.unreported_drops.bound_decided += 1;
            }
            return alloc::vec![Effect::Persist(PersistBatch {
                barrier,
                base: None,
                updates: alloc::vec![update],
            })];
        }
        if campaign.is_durable() && !campaign.is_published() {
            let decision = campaign.decision().expect("selected").clone();
            campaign.mark_published();
            let context = self
                .ballots
                .context(boot, decision.ballot, LocalJournalSeq::ZERO);
            let outbox = self.outbox.as_mut().expect("booted");
            for voter in &self.config.identity.voters {
                if *voter == self.config.identity.replica {
                    continue;
                }
                outbox.publish(PendingSend {
                    context,
                    requires: Vec::new(),
                    to: PeerId {
                        replica: *voter,
                        incarnation: ReplicaIncarnation::ZERO,
                    },
                    frame: ProtocolMessage::Sync(decision.clone()).encode(),
                });
            }
            let leader = decision.ballot.leader;
            let mut out = self.on_sync(leader, decision.clone());
            if self.ballots.synced() == decision.ballot {
                // Becoming the leader is part of activating the ballot,
                // which waits for the synchronized row (see `activate`).
                // A resumed campaign whose row is already durable and whose
                // ballot is already active takes the role here instead,
                // since there is nothing left to wait for.
                if self.config.quorum.ballot() == decision.ballot {
                    self.won = Some(decision);
                }
            } else {
                // A higher ballot was promised while the row was becoming
                // durable: the bound Sync is void here and the campaign is
                // lost; the new ballot's leader recovers from the rows.
                self.campaign = None;
            }
            out.extend(self.release());
            return out;
        }
        Vec::new()
    }

    /// Whether a voting message belongs to the promised ballot whose Sync
    /// has not arrived yet: it is held (bounded by the table capacity)
    /// rather than rejected, since the leader publishes its re-proposals
    /// right after the Sync and peers may deliver them first.
    fn stash_until_sync(&self, message: &ProtocolMessage) -> bool {
        let ballot = match message {
            ProtocolMessage::Proposal(a)
            | ProtocolMessage::FastAck(a)
            | ProtocolMessage::RelayedProposal { vote: a, .. } => a.ballot,
            ProtocolMessage::SlowAck(a) => a.ballot,
            ProtocolMessage::ProposalFrame { ballot, .. } => *ballot,
            _ => return false,
        };
        ballot == self.ballots.promised()
            && ballot != self.config.quorum.ballot()
            && self.ballots.in_flight().is_none()
            && self.awaiting_sync.len() < self.config.capacity
    }

    /// Take a leader's frame of proposals (task-d102): each entry as the
    /// `Proposal` or `RelayedProposal` it stands for, in order, in this
    /// one step, so the adoptions they lead to share the node's next
    /// journal group. One this follower refuses leaves the others as
    /// they are.
    ///
    /// The adoptions the frame leads to are written in as few batches as
    /// the frame's bounds allow, each with one barrier and one `pending`
    /// entry (step 2b of the batching rule's 10.7). Each is still taken
    /// entry by entry, in the order taken today, so the path logs and the
    /// held proposals come out as they did; only where its rows go
    /// changes. No acknowledgement leaves before its batch is durable, as
    /// before, so none leaves between two of the frame's adoptions.
    fn on_proposal_frame(
        &mut self,
        from: ReplicaId,
        replica: ReplicaId,
        ballot: Ballot,
        proposals: Vec<crate::messages::FramedProposal>,
    ) -> Vec<Effect> {
        self.frames_taken = self.frames_taken.saturating_add(1);
        debug_assert!(
            !self.taking_frame && self.frame_batch.is_none(),
            "a proposal frame is taken whole, within one step"
        );
        self.taking_frame = true;
        let mut effects = Vec::new();
        // Learning once a frame (lever 2, step 1): see `learn`. The
        // frame's first pass is a full one.
        self.learn_touched = None;
        self.learn_scope = Some(LearnScope::Frame);
        for entry in proposals {
            let (vote, payload) = entry.into_vote(replica, ballot);
            effects.extend(match payload {
                Some(payload) => self.on_relayed_proposal(from, vote, payload),
                None => self.on_proposal(from, vote),
            });
        }
        self.learn_scope = None;
        self.learn_touched = None;
        self.taking_frame = false;
        effects.extend(self.close_frame_batch());
        effects
    }

    /// Write the frame's batch being filled, if any (step 2b). Its
    /// barrier was allocated at its first adoption, and nothing else was
    /// allocated since, so the journal takes the batches in their
    /// barriers' order.
    fn close_frame_batch(&mut self) -> Option<Effect> {
        let batch = self.frame_batch.take()?;
        self.frame_batches = self.frame_batches.saturating_add(1);
        Some(Effect::Persist(PersistBatch {
            barrier: batch.barrier,
            base: None,
            updates: batch.updates,
        }))
    }

    /// The barrier of the frame's batch an adoption with `updates` joins
    /// (step 2b): the open batch's, unless they would take it past
    /// [`FRAME_BATCH_BYTES`] or [`FRAME_BATCH_UPDATES`], in which case
    /// that batch is written first, to `effects`, and a new one opened.
    /// An adoption past either bound alone opens a batch the next
    /// adoption closes, so it goes alone.
    fn frame_barrier(&mut self, updates: &[StoreUpdate], effects: &mut Vec<Effect>) -> BarrierId {
        let bytes: usize = updates.iter().map(row_bytes).sum();
        if self.frame_batch.as_ref().is_some_and(|batch| {
            batch.bytes + bytes > FRAME_BATCH_BYTES
                || batch.updates.len() + updates.len() > FRAME_BATCH_UPDATES
        }) {
            effects.extend(self.close_frame_batch());
        }
        if let Some(batch) = &self.frame_batch {
            return batch.barrier;
        }
        let barrier = self.alloc.as_mut().expect("booted").allocate();
        self.frame_batch = Some(FrameBatch {
            barrier,
            updates: Vec::new(),
            bytes: 0,
        });
        self.pending.insert(barrier, Pending::Adoptions(Vec::new()));
        barrier
    }

    /// A barrier for a batch of its own, outside the frame's: the frame's
    /// batch being filled is written first, to `effects`, so the journal
    /// still takes batches in their barriers' order.
    fn barrier_outside_frame(&mut self, effects: &mut Vec<Effect>) -> Option<BarrierId> {
        effects.extend(self.close_frame_batch());
        self.alloc.as_mut().map(BarrierAllocator::allocate)
    }

    /// A barrier for a batch of its own, where no proposal frame's batch
    /// is open (step 2b). One allocated while a frame's batch is open
    /// would have a newer barrier than that batch yet be written ahead of
    /// it, at the frame's end; a path a frame can reach takes
    /// [`Follower::barrier_outside_frame`] instead.
    ///
    /// The check holds in a release build too (#290's review): a crash
    /// keeping a prefix of a frame's batches, and the ledger's view of the
    /// newest record in flight, both rest on batches going out in their
    /// barriers' order. A miss stops the voter, as a refused batch does
    /// (#280), rather than reorder its journal unseen. It costs one
    /// `is_none()` a batch.
    fn allocate(&mut self) -> BarrierId {
        assert!(
            self.frame_batch.is_none(),
            "a barrier allocated while a proposal frame's batch is open"
        );
        self.alloc.as_mut().expect("booted").allocate()
    }

    /// Take a step of storage events in order, each as
    /// [`DeterministicMachine::step`] takes it, learning once the step
    /// rather than once an event where an event changes nothing a pass
    /// would commit (lever 2, step 1).
    ///
    /// A node hands over at once what one journal group made durable:
    /// about one vote or adoption batch a command, each event ending in a
    /// learning pass. Within the step, once a full pass was made, an
    /// event that only makes a vote or adoption batch durable
    /// ([`Follower::storage_touches_only`]) touches the command whose
    /// vote or adoption it made a fact, and the pass it ends in is made
    /// only if that command is one it would commit. Any other event makes
    /// its own pass, and the next one, full. See [`Follower::learn`].
    pub fn step_storage(&mut self, events: Vec<StorageEvent>) -> Vec<Effect> {
        let mut effects = Vec::new();
        self.learn_touched = None;
        self.learn_scope = Some(LearnScope::Storage);
        for event in events {
            let touches_only = self.storage_touches_only(&event);
            if !touches_only {
                self.learn_touched = None;
            }
            // Two cases the rule needs no clause for, counted apart so the
            // simulator shows its checks reach them: a campaign in
            // progress, and a catch-up window's batch.
            let campaigning = touches_only && self.campaign.is_some();
            let window = touches_only
                && event
                    .barrier()
                    .is_some_and(|b| self.catch_up.running.iter().any(|r| r.barrier == b));
            let skipped = self.learn_passes.skipped_storage;
            effects.extend(self.step(Event::Storage(event)));
            if self.learn_passes.skipped_storage > skipped {
                let passes = &mut self.learn_passes;
                if campaigning {
                    passes.skipped_storage_campaigning =
                        passes.skipped_storage_campaigning.saturating_add(1);
                }
                if window {
                    passes.skipped_storage_window = passes.skipped_storage_window.saturating_add(1);
                }
            }
            if !touches_only {
                self.learn_touched = None;
            }
        }
        self.learn_scope = None;
        self.learn_touched = None;
        effects
    }

    /// Whether a storage event changes what a learning pass reads only
    /// for the command its batch carried (lever 2, step 1): a vote or
    /// adoption batch made durable, at a follower with nothing else
    /// waiting on a storage event.
    ///
    /// Such an event marks the command's adoption durable or adds its
    /// deferred vote, and moves the ledger and the payloads served, which
    /// a pass doesn't read. It commits nothing, so no other command's
    /// dependencies become committed. Everything else a storage event
    /// can set off is ruled out here: the Sync's own row, a report due, a
    /// Sync held behind rows or a promise, a reinstall owed, and rows to
    /// write again after a failure.
    ///
    /// Two cases need no clause (#269 review):
    /// - A catch-up window's batch: the window's commands were committed
    ///   in the table when it was installed, so its batch made durable
    ///   only marks the window runnable and its payloads served, which a
    ///   pass doesn't read.
    /// - A campaign: the storage events it acts on are its promise row
    ///   and its selection's binding row, neither a vote or adoption
    ///   batch, and the batches its report waits on, which a report due
    ///   rules out. A Sync entry installed or a vote made while it runs
    ///   is such a batch, and made durable it is the same fact as at any
    ///   other time.
    ///
    /// The simulator's steps pass passes over in both, and its debug
    /// check holds there (`rows_with_storage_steps_learn_once_a_step`).
    fn storage_touches_only(&self, event: &StorageEvent) -> bool {
        let (StorageEvent::JournalDurable { .. }, Some(barrier)) = (event, event.barrier()) else {
            return false;
        };
        self.pending.contains_key(&barrier)
            && self
                .sync_barrier
                .as_ref()
                .is_none_or(|(b, _)| *b != barrier)
            && self.report_due.is_none()
            && self.sync_behind_rows.is_none()
            && self.sync_behind_execution.is_none()
            && self.early_sync.is_none()
            && self.sync_behind_promise.is_none()
            && !self.sync_reinstall
            && !self.catch_up_reinstall
            && self.unwritten.is_empty()
            && self.payload_unwritten.is_empty()
    }

    /// This follower's learning passes (lever 2, step 1).
    pub const fn learn_passes(&self) -> LearnPasses {
        self.learn_passes
    }

    /// What this follower's campaigns' selections dropped behind a
    /// command no report holds (task-d119).
    pub const fn unreported_drops(&self) -> UnreportedDrops {
        self.unreported_drops
    }

    /// What this follower's campaigns' selections dropped on the path
    /// check alone (task-d123).
    pub const fn prefix_drops(&self) -> PrefixDrops {
        self.prefix_drops
    }

    /// Proposal frames this follower took (task-d102).
    pub fn frames_taken(&self) -> u64 {
        self.frames_taken
    }

    /// What this follower did with relayed payloads (#224 review).
    pub const fn relay_taken(&self) -> RelayTaken {
        RelayTaken {
            frames: self.frames_taken,
            taken: self.relayed_taken,
            known: self.relayed_known,
            not_taken: self.relayed_not_taken,
            kept: self.relayed_kept,
            kept_taken: self.relayed_kept_taken,
            frame_batches: self.frame_batches,
            frame_adoptions: self.frame_adoptions,
        }
    }

    /// Replay the messages held for the ballot just synchronized.
    fn replay_awaiting(&mut self) -> Vec<Effect> {
        let held = core::mem::take(&mut self.awaiting_sync);
        let mut effects = Vec::new();
        for (from, message) in held {
            effects.extend(match message {
                ProtocolMessage::Proposal(p) => self.on_proposal(from, p),
                ProtocolMessage::RelayedProposal { vote, payload } => {
                    self.on_relayed_proposal(from, vote, payload)
                }
                ProtocolMessage::ProposalFrame {
                    replica,
                    ballot,
                    proposals,
                } => self.on_proposal_frame(from, replica, ballot, proposals),
                ProtocolMessage::FastAck(a) => self.collect(from, Vote::Fast(a)),
                ProtocolMessage::SlowAck(a) => self.collect(from, Vote::Slow(a)),
                _ => Vec::new(),
            });
        }
        effects
    }

    /// The Syncs this follower holds to install later, without a frame
    /// arriving: ahead of its promise, behind a promise in flight, or
    /// behind the COMMIT rows written ahead of it. The runtime checks
    /// each one's leader store again when it records a peer's store, since
    /// it checked them as they arrived (task-d121, C4; #332 review).
    pub fn held_syncs(&self) -> impl Iterator<Item = &SyncDecision> {
        self.early_sync
            .iter()
            .map(|(_, decision)| decision)
            .chain(
                self.sync_behind_promise
                    .iter()
                    .map(|(_, decision)| decision),
            )
            .chain(self.sync_behind_rows.iter().map(|held| &held.decision))
            .chain(
                self.sync_behind_execution
                    .iter()
                    .map(|(_, decision, _)| decision),
            )
    }

    /// Drop every Sync of `ballot` this follower holds to install later,
    /// as the runtime refused it (task-d121, C4): its leader's store
    /// disagrees with the one recorded since it arrived. The runtime logs
    /// and counts the refusal. Rows already written for a Sync held
    /// behind them are facts either way, as when another Sync replaces it.
    pub fn refuse_held_sync(&mut self, ballot: Ballot) {
        self.early_sync.take_if(|(_, kept)| kept.ballot == ballot);
        self.sync_behind_promise
            .take_if(|(_, kept)| kept.ballot == ballot);
        self.sync_behind_rows
            .take_if(|held| held.decision.ballot == ballot);
        self.sync_behind_execution
            .take_if(|(_, kept, _)| kept.ballot == ballot);
    }

    /// The first dependency of a COMMIT entry of `decision` that the
    /// Sync leaves out and this replica has not executed (task-d147).
    fn execution_wait(&self, decision: &SyncDecision) -> Option<CommandId> {
        decision
            .entries
            .values()
            .filter(|e| e.phase == Phase::Commit)
            .flat_map(|e| e.deps.iter())
            .find(|d| {
                !decision.entries.contains_key(d) && self.table.phase_of(d) != Some(Phase::Executed)
            })
            .copied()
    }

    /// The Sync held behind an execution, if any (task-d147): its ballot
    /// and the command it waits on first. The catch-up pacer reads this
    /// replica as behind while one is held
    /// ([`Self::decided_unexecuted_held`]).
    pub fn sync_execution_wait(&self) -> Option<(Ballot, CommandId)> {
        self.sync_behind_execution
            .as_ref()
            .map(|(_, decision, wait)| (decision.ballot, *wait))
    }

    /// How many Syncs were held behind an execution (task-d147).
    pub const fn syncs_held_for_execution(&self) -> u64 {
        self.syncs_held_for_execution
    }

    /// Take the Sync held behind an execution again once the command it
    /// waited on is executed here, or drop it once this replica promised
    /// another ballot (task-d147).
    fn retry_sync_behind_execution(&mut self) -> Vec<Effect> {
        let Some((_, held, wait)) = &self.sync_behind_execution else {
            return Vec::new();
        };
        if held.ballot != self.ballots.promised() {
            let (_, held, _) = self.sync_behind_execution.take().expect("held");
            self.rejections
                .push(FollowerRejection::SyncSuperseded(held.ballot));
            return Vec::new();
        }
        if self.table.phase_of(wait) != Some(Phase::Executed) {
            return Vec::new();
        }
        let (from, decision, _) = self.sync_behind_execution.take().expect("held");
        self.on_sync(from, decision)
    }

    /// Adopt a Sync: only for the ballot this replica promised and from
    /// its leader. The synchronized ballot is persisted, the entries are
    /// installed under the guards (missing payloads are fetched first),
    /// the ballot's fast set is activated and ballot-scoped votes reset.
    pub fn on_sync(&mut self, from: ReplicaId, decision: SyncDecision) -> Vec<Effect> {
        let promised = self.ballots.promised();
        if from == decision.ballot.leader
            && decision.ballot.compare_same_epoch(&promised) == Some(core::cmp::Ordering::Greater)
        {
            // Ahead of this replica's promise: kept, not refused. Only the
            // highest such Sync is worth keeping, since a promise for it
            // would void every lower one.
            let higher = self.early_sync.as_ref().is_none_or(|(_, kept)| {
                decision.ballot.compare_same_epoch(&kept.ballot)
                    == Some(core::cmp::Ordering::Greater)
            });
            if higher {
                self.early_sync = Some((from, decision));
            }
            return Vec::new();
        }
        if decision.ballot != promised || from != decision.ballot.leader {
            self.rejections.push(FollowerRejection::SyncRejected {
                ballot: decision.ballot,
                promised,
            });
            return Vec::new();
        }
        // A selection this replica cannot order is refused before any of
        // it is kept or made durable, whoever bound it: a leader of this
        // build halts on it before binding, so only another build or a
        // corrupt peer sends one, and installing its acyclic part would
        // execute what the rest of the domain may never (task-d21).
        if let Err(cycle) = crate::recovery::entry_order(&decision) {
            self.halt_on_cycle(cycle);
            return Vec::new();
        }
        let already_synced = self.ballots.synced() == decision.ballot
            && self.sync_unwritten != Some(decision.ballot);
        if already_synced && self.config.quorum.ballot() == decision.ballot {
            // Duplicate Sync of the active ballot: converges without change,
            // and is not held behind a promise in flight, which would only
            // report it superseded later.
            return Vec::new();
        }
        if already_synced
            && self
                .sync_barrier
                .as_ref()
                .is_some_and(|(_, d)| d.ballot == decision.ballot)
        {
            // The same Sync again while its marker is being written: the
            // ballot is synchronized in memory only, and the marker's
            // durability activates it (task-d85). Activated here, this
            // replica adopted and acknowledged the new ballot's held
            // proposals before its row was durable, and the release at
            // the marker's durability then dropped what it had just
            // accepted. Its acknowledgement still counted, so a later
            // selection read a fresh pre-acceptance of a decided command
            // (protocol_sim row 10, three voters, seed 986).
            return Vec::new();
        }
        if self.ballots.promises_in_flight().iter().any(|p| {
            p.ballot.compare_same_epoch(&decision.ballot) == Some(core::cmp::Ordering::Greater)
        }) {
            // Behind a promise in flight: held, not installed (task-d18).
            self.sync_behind_promise = Some((from, decision));
            return Vec::new();
        }
        if !already_synced {
            if let Some(held) = &self.sync_behind_rows {
                if held.decision.ballot == decision.ballot {
                    // Sent again while the rows ahead of it are written:
                    // the copy held is taken once they are durable.
                    return Vec::new();
                }
                // Another ballot's Sync replaces the one held; the rows
                // written for it are facts either way.
                let superseded = held.decision.ballot;
                self.sync_behind_rows = None;
                self.rejections
                    .push(FollowerRejection::SyncSuperseded(superseded));
            }
            // The installer-side rule (task-d147, design Section 4.9): a
            // COMMIT entry whose dependency the Sync leaves out was
            // ordered after a command its selection took as executed. A
            // voter that has not executed that command would install the
            // entry over nothing, and its next report, under this ballot,
            // no longer speaks for the acceptance it holds of the command
            // below it: with every executor gone the command is then only
            // re-proposed, and task-d125's check refuses every campaign
            // (seed 19/3/507). Held instead, this voter keeps reporting
            // under its synchronized ballot, and catch-up brings the
            // command from a voter that executed it: one of the quorum
            // that bound the ballot did (the model's `InstallWaitServed`).
            // A candidate's own Sync is never held: what it leaves out it
            // executed, or the order it carries came from a reporter that
            // did (`LeaderNeverWaits`).
            if self.installer_rule
                && from != self.config.identity.replica
                && let Some(wait) = self.execution_wait(&decision)
            {
                match self.sync_behind_execution.take() {
                    Some((_, held, _)) if held.ballot == decision.ballot => {}
                    Some((_, held, _)) => {
                        self.rejections
                            .push(FollowerRejection::SyncSuperseded(held.ballot));
                        self.syncs_held_for_execution += 1;
                    }
                    None => self.syncs_held_for_execution += 1,
                }
                self.sync_behind_execution = Some((from, decision, wait));
                return Vec::new();
            }
            if let Some((_, held, _)) = self.sync_behind_execution.take()
                && held.ballot != decision.ballot
            {
                self.rejections
                    .push(FollowerRejection::SyncSuperseded(held.ballot));
            }
            // What this replica holds decided goes down with the Sync it
            // installs, whichever ballot decided it (task-d80).
            let given = sync_work(&decision);
            let given_entries = decision.entries.len();
            let given_ballot = decision.ballot;
            let (decision, carried) = self.carry_commits(decision);
            if let Err(cycle) = crate::recovery::entry_order(&decision) {
                self.halt_on_cycle(cycle);
                return Vec::new();
            }
            // A Sync that does not fit its row is refused before anything
            // of it is marked (task-d20). A candidate of this build never
            // binds one; installing it ended the process at the write.
            let (decision, sync_row) =
                match crate::rows::bounded_sync_update(self.config.identity.epoch, &decision) {
                    Ok(update) => (decision, update),
                    Err(RecoveryError::SyncTooLarge { bytes, limit, .. }) => {
                        // Carried past its row: what this voter holds
                        // committed goes down in rows of its own first
                        // (task-d106).
                        match self.fit_carried(from, decision, &carried) {
                            Fitted::Row(decision, update) => (decision, update),
                            Fitted::Writing(effects) => return effects,
                            Fitted::No => {
                                // What it was given and what this voter
                                // carried, so a refusal says which of the
                                // two outgrew the row (task-d106).
                                self.rejections.push(FollowerRejection::SyncTooLarge {
                                    ballot: given_ballot,
                                    bytes,
                                    limit,
                                    given: given_entries,
                                    carried_pending: carried.pending.len(),
                                    carried_held: carried.held.len(),
                                });
                                return Vec::new();
                            }
                        }
                    }
                    Err(_) => return Vec::new(),
                };
            // The synchronized ballot becomes a fact before anything of the
            // new ballot happens: activating first would let adoption rows
            // and acknowledgements of the new ballot become durable while
            // the synchronized ballot exists only in memory, so a crash in
            // that window would recover the old source state next to new
            // ballot votes.
            self.synced_before = Some(self.ballots.synced());
            let record = match self.ballots.mark_synced(decision.ballot) {
                Ok(record) => record,
                Err(rejection) => {
                    self.rejections
                        .push(FollowerRejection::SyncRegression(rejection));
                    return Vec::new();
                }
            };
            // Counted for the Sync installed only: one refused, or held
            // while rows ahead of it are written and then taken again,
            // carried nothing (#213 review).
            self.sync_carried += sync_work(&decision).saturating_sub(given);
            let barrier = self.allocate();
            // The selection goes down with the marker, in the one batch.
            // A marker without it would let this replica restart claiming
            // it had synchronized ballot B while its command ledger still
            // held the old state, and recovery selection treats the
            // highest synchronized ballot as the authoritative source of
            // accepted state. Either both rows are durable or neither is,
            // and a restart resumes the installation from the row.
            let mut updates = alloc::vec![
                sync_row,
                promise_update(self.config.identity.epoch, &record).expect("bounded"),
            ];
            // An acceptance of an earlier ballot that the selection does
            // not carry is not this ballot's, and it goes down with the
            // marker too (task-d11). A report is labelled with the
            // synchronized ballot, so kept at ACCEPT it would read as the
            // new ballot's acceptance: beside a voter that adopted the
            // command again under the new ballot, with other dependencies,
            // every later selection fails as `IncompatibleAccepted`, and
            // without one, a selection installs dependencies no quorum of
            // the new ballot agreed on. The selection re-proposes such a
            // command, or omits it because a majority executed it; either
            // way this replica's acceptance decides nothing more. Demoted
            // to PRE-ACCEPT, it keeps its payload and dependencies, and
            // adoption under the new ballot replaces them. In the same
            // batch, so a restart cannot bring the acceptance back beside
            // the new marker; only here, at the first installation, since
            // an acceptance written after it is the new ballot's own.
            let epoch = self.config.identity.epoch;
            // A record the selection neither selected nor re-proposed,
            // and no selected entry depends on, was decided nowhere
            // (task-d24). The dependency clause is redundant and kept as
            // a guard: a record a kept entry depends on is itself kept, a
            // followed re-proposal, or executed and retired, so it changes
            // no outcome, unless a selection-completeness bug would turn
            // into a lost payload. The selection is taken from a majority's
            // reports and keeps every command a quorum of an earlier
            // ballot could have decided, so a command it leaves out was
            // not decided below this ballot. Kept, it held its slot until
            // the command was decided somewhere, which may be never; with
            // one voter gone for good the table filled with them. It is
            // released in this batch, as the demotions are. A restart
            // resumes the installation from the Sync row, so nothing
            // proposed after it is released this way. A later
            // decision of the command reaches this voter as any command
            // does, through the leader or catch-up. Its payload goes too:
            // kept beside no record, a later proposal of the command would
            // find the payload present and never bind it again.
            let named: BTreeSet<CommandId> = decision
                .entries
                .values()
                .flat_map(|e| e.deps.iter().copied())
                .chain(decision.entries.keys().copied())
                .chain(decision.reproposed.iter().copied())
                .collect();
            // Only what this replica's own report for the ballot named:
            // a command the new leader proposes after its Sync can reach
            // this voter, as a payload, before the Sync does, and it is
            // no record the selection could speak for.
            // Kept until the marker's batch is durable (review): taken
            // here, a failed batch lost it, and the Sync sent again
            // released nothing for the rest of the boot.
            let cut = self
                .report_cut
                .as_ref()
                .filter(|(b, _)| *b == decision.ballot)
                .map(|(_, cut)| cut.clone())
                .unwrap_or_default();
            let released: Vec<CommandId> = self
                .table
                .undecided()
                .filter(|c| cut.contains(c) && !named.contains(c))
                .copied()
                .collect();
            for command in &released {
                // A record whose batch is still in flight too: written
                // after this deletion was decided, it became durable
                // beside the marker, and every later report named an
                // acceptance the Sync had released (task-d33,
                // protocol_sim row 4, five voters, seed 6).
                if self.ledger.written(command) {
                    updates.push(dependency_delete(epoch, command));
                    self.ledger.stage_removal(barrier, *command);
                }
                if self.payloads.contains_key(command) {
                    updates.push(crate::rows::payload_delete(command));
                }
            }
            // An earlier ballot's acceptance the Sync does not carry as it
            // stands, and every pre-acceptance it does not release: the
            // report after the marker labels them with this ballot, and the
            // next selection must not read their paths as its order
            // (task-d11, task-d34). Nothing pre-accepted before this ballot
            // is active was a vote in it, and one an earlier ballot's
            // leader never ordered, kept, was adopted as a fast decision of
            // this ballot by a majority that left out its leader (task-d74,
            // found by the protocol simulator once acknowledgements went to
            // the leader only). A carried entry is installed over it.
            let demoted: Vec<(CommandId, CommandRecord)> = self
                .table
                .records()
                .filter(|(c, r)| {
                    r.payload.is_some()
                        && !released.contains(c)
                        && (r.phase == Phase::Accept
                            && decision
                                .entries
                                .get(c)
                                .is_none_or(|e| !crate::vote::same_set(&e.deps, &r.deps))
                            || r.phase == Phase::PreAccept
                                && r.path != crate::graph::demoted_path())
                })
                .map(|(c, r)| {
                    let mut r = r.clone();
                    r.demote();
                    (*c, r)
                })
                .collect();
            for (command, demoted) in &demoted {
                // With its payload row where none is durable or being
                // written: a record whose own batch failed is demoted
                // here too, and its dependency row alone left a record
                // durable without its payload, which a later vote named
                // and a selection then re-proposed with no supplier
                // (protocol_sim row 21, five voters, seed 609).
                // The row first (task-d121), as everywhere a record's
                // rows go down together.
                updates.push(self.dependency_row(command, demoted));
                updates.extend(nothing_purge(command, demoted));
                if self.payload_row(command).is_none()
                    && let Some(payload) = self.payloads.get(command)
                {
                    updates.push(payload_write(&self.table, command, payload).expect("bounded"));
                    self.durable_payloads.push(barrier, *command);
                }
                self.ledger.stage(barrier, *command, demoted.clone());
            }
            self.sync_demoted = demoted.into_iter().map(|(c, _)| c).collect();
            self.sync_released = released;
            self.sync_barrier = Some((barrier, decision));
            return alloc::vec![Effect::Persist(PersistBatch {
                barrier,
                base: None,
                updates,
            })];
        }
        // The promise row already records this synchronized ballot (a
        // recovered replica, or the row just became durable): activating
        // and installing are idempotent.
        self.activate(decision)
    }

    /// Activate `decision`'s ballot: its fast set, its entries, and the
    /// messages held while the cut was open. Called only once the
    /// synchronized-ballot row is durable.
    fn activate(&mut self, decision: SyncDecision) -> Vec<Effect> {
        let mut effects = Vec::new();
        // A Sync installed releases what it leaves out, an acceptance no
        // payload backed among them (task-d79).
        self.unbacked = None;
        // The replica that selected this Sync leads the new ballot from
        // here: the role changes only once the ballot is this replica's.
        if decision.ballot.leader == self.config.identity.replica && self.campaign.is_some() {
            self.won = Some(decision.clone());
        }
        self.config.quorum = BallotConfiguration::c2_default(
            self.config.identity.epoch,
            decision.ballot,
            self.config.identity.voters.clone(),
        )
        .expect("valid ballot");
        self.votes.clear();
        self.held.clear();
        self.kept.clear();
        self.kept_order.clear();
        self.kept_bytes = 0;
        self.held_lacking.clear();
        self.rebinds.clear();
        self.held_check.clear();
        self.held_waiters.clear();
        self.adopted.clear();
        self.frontier_ready.clear();
        self.adopted_lacking.clear();
        self.leader_committed = None;
        self.named_facts = named_facts(&decision);
        self.replace_sync_pending(&decision);
        effects.extend(self.advance_sync());
        effects.extend(self.replay_awaiting());
        effects
    }

    /// Hold `command` as nothing (task-d121), for a Sync entry or a
    /// proposal that carries it so: a record it doesn't hold yet is made,
    /// and one below COMMIT under facts is replaced, its payload dropped
    /// as a release drops it. The payload row on disk goes with every
    /// batch that writes the nothing's row ([`crate::rows::nothing_purge`]).
    ///
    /// A record at COMMIT or executed is left as it is: under facts, the
    /// nothing is a second decision, which the caller's admission check
    /// stops on.
    fn take_nothing(&mut self, command: CommandId) {
        match self.table.phase_of(&command) {
            None => {
                let keys = alloc::vec![crate::leader::CONSERVATIVE_KEY.to_vec()];
                // Recovery work, bounded by the Sync or the proposal that
                // carries it, as a selected entry's payload is.
                let _ = self
                    .table
                    .initialize_beyond_capacity(command, NOTHING_ADMISSION, keys);
            }
            Some(phase)
                if phase < Phase::Commit
                    && self.table.record(&command).is_some_and(|r| !r.is_nothing()) =>
            {
                self.table.rebind(&command, NOTHING_ADMISSION);
                if let Some(payload) = self.payloads.remove(&command)
                    && self.bindings.get(&payload.retry_key) == Some(&command)
                {
                    self.bindings.remove(&payload.retry_key);
                }
                self.served_payloads.remove(&command);
                self.payload_unwritten.remove(&command);
                self.note_lacking(command);
            }
            Some(_) => {}
        }
    }

    /// Drop what this replica holds of an undecided command a durable Sync
    /// released (task-d24): its table slot, its payload and binding, and
    /// ballot-scoped state, as if it had never held it.
    fn release_undecided(&mut self, command: &CommandId) {
        if !self.table.release(command) {
            return;
        }
        if let Some(payload) = self.payloads.remove(command) {
            self.bindings.remove(&payload.retry_key);
        }
        if let Some(key) = self.ledger.unbind_bare(command)
            && self.bindings.get(&key) == Some(command)
        {
            self.bindings.remove(&key);
        }
        self.served_payloads.remove(command);
        self.votes.remove(command);
        if let Some((seqnum, _)) = self.adopted.remove(command) {
            self.frontier_ready.remove(&(seqnum, *command));
        }
        self.held.remove(command);
        self.unkeep(command);
        self.note_lacking(*command);
        // Nothing waits on a released command: it will not move here
        // again, and the sweep that pruned such an entry is rare now
        // (task-d111's cut (d)).
        if let Some(waiting) = self.held_waiters.remove(command) {
            let held = &self.held;
            self.held_check
                .extend(waiting.into_iter().filter(|c| held.contains_key(c)));
        }
    }

    /// `decision` with every command this replica holds committed that it
    /// leaves out, carried at COMMIT under the facts it was committed with
    /// (task-d80): a pending COMMIT entry of the Sync it replaces, or a
    /// record committed here and not yet executed.
    ///
    /// A commit is a decision, whichever ballot carried it, and nothing
    /// else keeps it here. It is not written as a row, so a restart reads
    /// the acceptance back and knows the commit only from the Sync row it
    /// resumes; the next Sync replaces that row and its pending entries,
    /// and its marker demotes the acceptance it does not carry and
    /// releases what it does not name. A Sync leaves such a command out
    /// when its majority executed and forgot it, or never held it, and
    /// without catch-up nothing serves it here again. Left so, the voter
    /// reported a decided command at PRE-ACCEPT, without the one it was
    /// decided after, and a later selection from voters as far behind
    /// re-proposed it under other dependencies (protocol_sim row 9, three
    /// voters, seed 296, with three acknowledgements in four to a
    /// follower lost and catch-up off). Carried, it is named, so the
    /// marker neither releases it nor demotes an acceptance under the
    /// same dependencies; it is written in the Sync row, so a restart
    /// resumes it; and it is reported at COMMIT, which every later
    /// selection keeps by the source rule's commit exception.
    ///
    /// Only this replica's copy changes. The Sync each voter installs is
    /// its own row, and no other voter reads it: a candidate's sources are
    /// fast sets, and its selection is from the reports.
    ///
    /// Returned with how many entries of each kind were carried
    /// (task-d106).
    fn carry_commits(&self, mut decision: SyncDecision) -> (SyncDecision, Carried) {
        let mut carried: BTreeMap<CommandId, SyncEntry> = self
            .sync_pending
            .iter()
            .filter(|(c, e)| e.phase == Phase::Commit && !decision.entries.contains_key(c))
            .map(|(c, e)| (*c, e.clone()))
            .collect();
        let pending: Vec<CommandId> = carried.keys().copied().collect();
        let mut held = Vec::new();
        for (c, r) in self.table.records() {
            if r.phase == Phase::Commit
                && !decision.entries.contains_key(c)
                && !carried.contains_key(c)
            {
                held.push(*c);
                carried.insert(
                    *c,
                    SyncEntry {
                        command: *c,
                        phase: Phase::Commit,
                        deps: r.deps.clone(),
                        path: r.path,
                        paths: r.paths.clone(),
                        seqnum: r.synced_seq.unwrap_or(0),
                        admission: r.payload,
                    },
                );
            }
        }
        decision.entries.extend(carried);
        (decision, Carried { pending, held })
    }

    /// `decision`, carried past its row, made to fit by what this
    /// replica holds committed going down in rows of its own (task-d106).
    ///
    /// A record held at COMMIT and carried (task-d80) is carried for one
    /// reason: its dependency row says ACCEPT, since learning a commit
    /// writes no row, so after a restart only the Sync row says it was
    /// committed. One whose row is durable at COMMIT needs no carrying: a
    /// restart reads the commit from the row, the marker releases only
    /// undecided records and demotes only acceptances and
    /// pre-acceptances, and the report names it at COMMIT from the
    /// table. Its dependencies are committed (`guard_commit`), so leaving
    /// it out names nothing less that the release could take.
    ///
    /// So the records durable at COMMIT are left out first. If that is
    /// not enough, the COMMIT rows of the others are written, in batches
    /// within a journal record, and the Sync as sent is held until every
    /// one is durable, then taken again. Waiting matters: a batch refused
    /// or failed while a later marker's batch is durable would leave the
    /// commit known nowhere after a restart. A record whose payload this
    /// replica holds neither durably nor in memory is not written, since a
    /// dependency row naming a payload needs its payload row; it stays
    /// carried. Only on this path: a Sync that fits with everything
    /// carried is installed as task-d80 installs it.
    fn fit_carried(
        &mut self,
        from: ReplicaId,
        mut decision: SyncDecision,
        carried: &Carried,
    ) -> Fitted {
        let epoch = self.config.identity.epoch;
        let durable_commit = |ledger: &DurableLedger, c: &CommandId| {
            ledger.record(c).is_some_and(|r| r.phase == Phase::Commit)
        };
        // Left out only while every dependency stays protected: executed,
        // durable at COMMIT itself, still in the Sync, which names it, or
        // not held here, which the marker cannot release or demote. A
        // later Sync judges again, and one that fits carries the record.
        // A record durable at COMMIT over a dependency whose commit is in
        // memory only, as a crash between these rows and the marker
        // leaves it, stays carried: left out, nothing named the
        // dependency, and the marker released it under a command durable
        // at COMMIT (Codex review).
        let leave_out: Vec<CommandId> = carried
            .held
            .iter()
            .filter(|c| {
                durable_commit(&self.ledger, c)
                    && self.table.record(c).is_some_and(|r| {
                        r.deps.iter().all(|d| {
                            matches!(self.table.phase_of(d), None | Some(Phase::Executed))
                                || durable_commit(&self.ledger, d)
                                || decision.entries.contains_key(d)
                        })
                    })
            })
            .copied()
            .collect();
        let left_out = !leave_out.is_empty();
        for c in &leave_out {
            decision.entries.remove(c);
        }
        if left_out && let Ok(update) = crate::rows::bounded_sync_update(epoch, &decision) {
            return Fitted::Row(decision, update);
        }
        let writable: Vec<CommandId> = carried
            .held
            .iter()
            .filter(|c| !durable_commit(&self.ledger, c) && self.commit_row_writable(c))
            .copied()
            .collect();
        if writable.is_empty() || self.alloc.is_none() {
            return Fitted::No;
        }
        // The Sync as it was sent: taken again, it carries afresh.
        for c in carried.pending.iter().chain(&carried.held) {
            decision.entries.remove(c);
        }
        let effects = self.write_commit_rows(&writable);
        let barriers = effects
            .iter()
            .filter_map(|e| match e {
                Effect::Persist(batch) => Some(batch.barrier),
                _ => None,
            })
            .collect();
        self.sync_behind_rows = Some(SyncBehindRows {
            from,
            decision,
            barriers,
            failed: false,
        });
        Fitted::Writing(effects)
    }

    /// Whether `command`, held at COMMIT, can have its COMMIT row written
    /// (task-d106): its payload row is durable or its payload is held to
    /// write beside it, or it names no payload.
    fn commit_row_writable(&self, command: &CommandId) -> bool {
        self.table.record(command).is_some_and(|r| {
            r.phase == Phase::Commit
                && (r.facts().is_none()
                    || self.served_payloads.contains(command)
                    || self.payloads.contains_key(command))
        })
    }

    /// Write the COMMIT rows of `commands`, held at COMMIT, in batches of
    /// at most [`COMMIT_ROWS_BATCH_BYTES`] of rows and
    /// [`COMMIT_ROWS_BATCH_UPDATES`] updates (task-d106), each with the
    /// payload row of a command whose payload row is not durable.
    ///
    /// A command's rows go down together, and a batch is closed before a
    /// command whose rows would take it past either bound (Codex review).
    /// So a batch of several commands stays within both, and one past them
    /// holds a single command's payload and dependency rows, the pair a
    /// vote already writes in one batch.
    fn write_commit_rows(&mut self, commands: &[CommandId]) -> Vec<Effect> {
        let mut effects = Vec::new();
        let mut batch = CommitRowsBatch::default();
        for command in commands {
            let record = self.table.record(command).expect("held").clone();
            let dependencies = self.dependency_row(command, &record);
            // The dependency row first: a store refuses a payload put while
            // the command's latest row is a nothing (task-d121). A nothing
            // has no payload: its dependency row alone.
            let mut rows = alloc::vec![dependencies];
            rows.extend(nothing_purge(command, &record));
            let payload = record.facts().is_some() && !self.served_payloads.contains(command);
            if payload {
                let held = self.payloads.get(command).expect("writable");
                rows.push(payload_write(&self.table, command, held).expect("bounded"));
            }
            let bytes: usize = rows.iter().map(row_bytes).sum();
            if !batch.updates.is_empty()
                && (batch.bytes + bytes > COMMIT_ROWS_BATCH_BYTES
                    || batch.updates.len() + rows.len() > COMMIT_ROWS_BATCH_UPDATES)
            {
                effects.push(self.persist_commit_rows(core::mem::take(&mut batch)));
            }
            batch.bytes += bytes;
            batch.updates.extend(rows);
            if payload {
                batch.payloads.push(*command);
            }
            batch.staged.push((*command, record));
        }
        if !batch.updates.is_empty() {
            effects.push(self.persist_commit_rows(batch));
        }
        effects
    }

    /// Persist one batch of COMMIT rows (task-d106), staging its records
    /// and payloads under its barrier.
    fn persist_commit_rows(&mut self, batch: CommitRowsBatch) -> Effect {
        let CommitRowsBatch {
            updates,
            staged,
            payloads,
            ..
        } = batch;
        let barrier = self.allocate();
        let first = staged.first().map(|(c, _)| *c).expect("one");
        for (c, r) in staged {
            self.ledger.stage(barrier, c, r);
        }
        for c in payloads {
            self.durable_payloads.push(barrier, c);
        }
        self.pending.insert(barrier, Pending::CommitRows(first));
        Effect::Persist(PersistBatch {
            barrier,
            base: None,
            updates,
        })
    }

    /// Hold `decision`'s entries for installation, in place of whatever an
    /// earlier Sync left pending (task-d20).
    ///
    /// The Sync whose row is durable is the synchronized ballot's
    /// selection, and it supersedes every earlier one: a decision of an
    /// earlier ballot was accepted by a majority there, which the later
    /// selection's reports intersect, so a voter there reports it unless
    /// it executed and retired it past its window. An earlier entry the
    /// later selection leaves out was therefore never decided, or was
    /// executed by a reporter and retired, which catch-up serves; its
    /// acceptance, if any, was demoted with the later marker (task-d11).
    /// Without catch-up nothing serves it, so an earlier entry this
    /// replica holds at COMMIT is not left to this: `carry_commits` merged
    /// it into `decision` before the marker (task-d80).
    /// Kept, the earlier entries went into every report after it, so a
    /// voter behind across failed ballots reported more each time, and
    /// the Sync selected from its report grew with them.
    ///
    /// What an earlier Sync left uninstalled is not this ballot's, and
    /// installing one of its entries would write an acceptance the new
    /// selection re-proposed or left out, back over the demotion
    /// (task-d34: a restart resumed an older Sync, took a newer one, and
    /// the older entry's ACCEPT came back at the new synchronized
    /// ballot).
    fn replace_sync_pending(&mut self, decision: &SyncDecision) {
        // The placeholders the superseded entries made go with them,
        // unless a proposal held here is waiting on the command: kept,
        // repeated failed ballots with entries whose payloads never came
        // filled the table with slots nothing would ever fill (Codex
        // review).
        let superseded: Vec<CommandId> = self
            .sync_pending
            .keys()
            .filter(|c| !decision.entries.contains_key(c) && !self.held.contains_key(c))
            .copied()
            .collect();
        for command in superseded {
            self.table.forget_placeholder(&command);
        }
        self.sync_pending.clear();
        for (c, e) in &decision.entries {
            if self.table.phase_of(c).is_none() {
                self.table.expect_beyond_capacity(*c);
            }
            self.sync_pending.insert(*c, e.clone());
        }
        self.note_sync_all();
        self.sync_waiters.clear();
        self.sync_rescan = true;
        self.table.watch_raises(!self.sync_pending.is_empty());
    }

    /// What a pending Sync entry waits on before it can be installed, or
    /// `None` if it can be installed now: the entry itself while it has
    /// no record here or awaits the selected facts, else its first
    /// dependency below ACCEPT.
    ///
    /// A nothing entry (task-d121) waits on neither: it has no payload to
    /// fetch, and it replaces whatever this replica holds below COMMIT.
    fn sync_blocker(&self, command: &CommandId, entry: &SyncEntry) -> Option<CommandId> {
        // Retired here, with what it was executed under still to be read:
        // the entry waits for the read, and is checked against it
        // (task-d121).
        if entry.admission.is_some() && self.retired_unread(command) {
            return Some(*command);
        }
        // Committed or executed here under other facts than the entry
        // names: a second decision of one command, which `advance_sync`
        // stops on. Nothing the entry waits for can change that, and held
        // behind a dependency it never reported while the replica went on
        // executing its own facts (Astra on #327).
        if let (Some(selected), Some(held)) = (
            entry.admission,
            self.table
                .record(command)
                .filter(|r| r.phase >= Phase::Commit)
                .and_then(|r| r.payload),
        ) && held != selected
        {
            return None;
        }
        let nothing = entry.admission.as_ref().is_some_and(is_nothing);
        if !nothing
            && (self.table.phase_of(command).is_none() || self.awaits_selected_facts(command))
        {
            return Some(*command);
        }
        match crate::phase::guard_accept(&entry.deps, |d| self.table.phase_of(d)) {
            Ok(()) => None,
            Err(
                crate::phase::GuardViolation::DependencyUnknown { dep }
                | crate::phase::GuardViolation::DependencyNotAccepted { dep }
                | crate::phase::GuardViolation::DependencyNotCommitted { dep }
                | crate::phase::GuardViolation::DependencyNotExecuted { dep },
            ) => Some(dep),
        }
    }

    /// The pending Sync entries to examine now: every one after a
    /// replacement or a restart, else the ones waiting on a command the
    /// table noted a change for, and each such command's own entry.
    fn sync_candidates(&mut self) -> BTreeSet<CommandId> {
        let raised = self.table.take_raised();
        if core::mem::take(&mut self.sync_rescan) {
            self.sync_waiters.clear();
            return self.sync_pending.keys().copied().collect();
        }
        let mut out = BTreeSet::new();
        for command in raised {
            if let Some(waiting) = self.sync_waiters.remove(&command) {
                out.extend(waiting);
            }
            if self.sync_pending.contains_key(&command) {
                out.insert(command);
            }
        }
        out
    }

    /// Install every Sync entry whose payload is known and whose
    /// dependencies are at least ACCEPT; repeat while progress is made.
    ///
    /// Only the entries a change could have made installable are examined
    /// (task-d26): each entry that cannot be installed yet waits under the
    /// one command it waits on first, and a change the table notes for
    /// that command is what brings it back.
    fn advance_sync(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();
        loop {
            // Nothing installs while a Sync's marker is not durable. Its
            // demotions were computed when the marker was issued, so an
            // older Sync's entry installed now, from a payload arriving
            // in the window, would be journaled after the marker and
            // undemoted: an acceptance the next report names at the new
            // ballot, which the guard keeps as decided (task-d20 review).
            // Activation replaces what is pending anyway and examines
            // every entry again (`sync_rescan`); what the table noted
            // meanwhile stays noted, since nothing takes it here.
            if self.sync_barrier.is_some() {
                self.learn();
                return effects;
            }
            let mut ready = Vec::new();
            for command in self.sync_candidates() {
                let Some(entry) = self.sync_pending.get(&command) else {
                    continue;
                };
                self.sync_examined += 1;
                match self.sync_blocker(&command, entry) {
                    None => ready.push(command),
                    Some(blocker) => {
                        if blocker == command && self.retired_unread(&command) {
                            self.retired_wanted.insert(command);
                        }
                        self.sync_waiters
                            .entry(blocker)
                            .or_default()
                            .insert(command);
                    }
                }
            }
            if ready.is_empty() {
                if self.sync_pending.is_empty() {
                    self.sync_waiters.clear();
                    self.table.watch_raises(false);
                }
                self.learn();
                return effects;
            }
            for command in ready {
                let entry = self.sync_pending.remove(&command).expect("ready");
                self.note_sync(command);
                if entry.admission.as_ref().is_some_and(is_nothing) {
                    // Taken only where the selection's acceptance then
                    // takes, so the nothing is in memory only with its row
                    // (#327 review A3). Otherwise the entry is skipped as
                    // one whose acceptance is refused below, facts intact.
                    if !self.table.accepts(&command, &entry.deps) {
                        continue;
                    }
                    self.take_nothing(command);
                }
                if self.table.record(&command).is_none() {
                    // Executed here and already retired: `phase_of` answers
                    // EXECUTED from the tombstone, and there is no record
                    // left to install the selection over or to write a row
                    // for. Its place in every key's order is covered by the
                    // log's prefix digest, as for any retired command, and
                    // realigning a log to it would leave an anchor that no
                    // append ever claims. A voter that led, retired what it
                    // executed, was killed and came back as a follower
                    // receives exactly these entries in the next leader's
                    // Sync, and installing them was a panic.
                    //
                    // Its payload row, where it is still kept, is what it
                    // was executed under: other facts in the selection are
                    // a second decision, as for a record (task-d14). Past
                    // that, its ledger record or its dependency row, read
                    // before the entry was ready, says it, and a nothing
                    // against facts either way round is one too
                    // (task-d121).
                    let facts = self.retired_facts(&command);
                    if self.campaign.is_none() {
                        self.executed_rows.remove(&command);
                    }
                    if let (Some(selected), RetiredFacts::Under(held)) = (entry.admission, facts)
                        && held != selected
                    {
                        self.rejections
                            .push(FollowerRejection::IncompatibleAdmission {
                                command,
                                held,
                                selected,
                            });
                        self.halted = Some(command);
                    }
                    continue;
                }
                // Committed or executed here under other facts than the
                // selection names: a second decision of one command, which
                // no rebinding may paper over (task-d14). Only a record
                // below COMMIT is rebound (`awaits_selected_facts`).
                if let (Some(selected), Some(held)) = (
                    entry.admission,
                    self.table.record(&command).and_then(|r| r.payload),
                ) && held != selected
                {
                    self.rejections
                        .push(FollowerRejection::IncompatibleAdmission {
                            command,
                            held,
                            selected,
                        });
                    self.halted = Some(command);
                    continue;
                }
                // Installing the selection means installing its whole
                // evidence, not only the combined digest: the per-key
                // logs are realigned to the selected order first, so a
                // later command derives its dependencies from the chosen
                // tail rather than this replica's pre-accept one. The
                // realignment is idempotent and monotone in the sequence
                // number, so it also runs for a record already committed
                // here, whose dependencies are then left alone.
                self.table
                    .record_leader_path(command, entry.seqnum, None, &entry.paths);
                // The selected order replaces a local one that is merely
                // accepted: an ACCEPT record from a lower synchronized
                // ballot may legally disagree with the chosen entry, and
                // keeping it would execute against another dependency
                // graph than the replicas that installed the selection.
                // Committed and executed records keep their dependencies.
                if self.table.phase_of(&command) < Some(Phase::Commit)
                    && self
                        .table
                        .adopt(command, entry.deps.clone(), Some(&entry.paths), entry.path)
                        .is_err()
                {
                    continue;
                }
                if entry.phase == Phase::Commit
                    && self.table.phase_of(&command) < Some(Phase::Commit)
                {
                    let _ = self.table.commit(command);
                }
                let record = self.table.record(&command).expect("installed").clone();
                let row = self.dependency_row(&command, &record);
                let barrier = self.allocate();
                let mut updates = alloc::vec![row];
                // The payload row of the record the nothing replaced goes
                // in the same batch as the nothing's row, as a release's
                // does (task-d121).
                updates.extend(nothing_purge(&command, &record));
                // Its own payload row, where its payload is held here with
                // none durable or in flight (seed 275 of `relayed_rows`):
                // taken from a relayed proposal (`take_relayed_payload`),
                // whose adoption's batch would have written it, and the
                // ballot changed before this replica adopted it. The walk
                // below writes the payload rows of the entry's dependencies
                // but starts with the entry itself as seen, so the row of
                // the last entry of a chain was in no batch, and it
                // executed with its payload held only in memory.
                //
                // Marked, not added to this batch: the gate in
                // [`Follower::next_executable`] holds it back and
                // [`Follower::carry_stale`] writes the row at the end of
                // this step, in a batch of its own. The dependency row
                // durable without the payload row is a state a crash may
                // leave already, which protocol_sim row 21 cuts at; written
                // in this batch, no run reached it any more (#185).
                if self.payloads.contains_key(&command) && self.payload_row(&command).is_none() {
                    self.payload_unwritten.insert(command);
                }
                self.carry_unwritten(barrier, command, &record.deps, &mut updates);
                effects.push(Effect::Persist(PersistBatch {
                    barrier,
                    base: None,
                    updates,
                }));
                self.pending.insert(barrier, Pending::Adoption(command));
                self.ledger.stage(barrier, command, record);
                self.installs
                    .insert(barrier, (self.ballots.synced(), command, entry));
            }
        }
    }

    /// How many times a pending Sync entry was examined for installation
    /// (task-d26): linear in a Sync's entries and edges, however its
    /// payloads arrive.
    pub const fn sync_examinations(&self) -> u64 {
        self.sync_examined
    }

    /// The entries and edges this replica carried into the Syncs it
    /// installed (task-d80), counted as `sync_examinations` is bounded:
    /// each entry and each of its dependencies once.
    pub const fn sync_carried(&self) -> u64 {
        self.sync_carried
    }

    /// The command this replica holds two decisions of, if it found one
    /// (task-d14): a Sync, or its own selection, named other admission
    /// facts than it committed or executed the command under. It votes
    /// and executes nothing more, and the process running it is to stop.
    pub const fn halted(&self) -> Option<CommandId> {
        self.halted
    }

    /// The selected entries a selection could not order (task-d21): a
    /// dependency cycle, the invariant violation this replica halted on,
    /// in its own campaign's selection, a Sync it was sent, or the Sync
    /// row it restarted from.
    pub fn recovery_cycle(&self) -> Option<&[CommandId]> {
        self.recovery_cycle.as_deref()
    }

    /// Halt on a selection whose entries hold a dependency cycle: nothing
    /// more is voted or executed, and the commands are named.
    fn halt_on_cycle(&mut self, cycle: Vec<CommandId>) {
        self.rejections.push(FollowerRejection::RecoveryCycle {
            commands: cycle.clone(),
        });
        self.halted = cycle.first().copied();
        self.recovery_cycle = Some(cycle);
    }

    /// The next command to execute through the materializer, if any.
    ///
    /// A window of pulled commands installed by catch-up goes first, one
    /// command at a time in position order: its first is the command at
    /// this replica's next position, and nothing else may take that
    /// position while it waits (task-d08, task-d25).
    pub fn next_executable(&self) -> Option<CommandId> {
        if self.halted.is_some() || self.diverged.is_some() {
            return None;
        }
        if let Some(running) = self.catch_up.running.front() {
            return (running.durable
                && self.table.phase_of(&running.command) == Some(Phase::Commit))
            .then_some(running.command);
        }
        let next = self
            .learner
            .next_executable(&self.table, |c| self.adopted.get(c).map(|(s, _)| *s))
            .filter(|c| !self.stale(c));
        debug_assert!(
            next.is_none_or(|c| !self.payloads.contains_key(&c) || self.payload_row(&c).is_some()),
            "{next:?} is executable with its payload held and no payload row durable or in a \
             batch submitted"
        );
        next
    }

    /// Whether the newest row written here of `command`, durable or in
    /// flight, holds what its record does: its dependencies and its
    /// payload. A commit is not a row of its own, so the phase may be
    /// ahead. A command without a record has nothing to write.
    fn row_current(&self, command: &CommandId) -> bool {
        let Some(record) = self.table.record(command) else {
            return true;
        };
        self.ledger.newest(command).is_some_and(|row| {
            row.payload == record.payload && crate::vote::same_set(&row.deps, &record.deps)
        })
    }

    /// Whether `command`'s record is ahead of its rows because the batch
    /// that wrote it failed, and is not yet written again.
    ///
    /// Or its payload is (#243 review): held in memory with no row
    /// durable or in flight, because the batch that wrote its row failed
    /// or, for a Sync entry whose payload came relayed, because no batch
    /// wrote one (seed 275, [`Follower::advance_sync`]). The
    /// store's lowering moves a command's pending payload to its position
    /// when it executes, and refuses an execution with none (task-d113's
    /// rule (b)); executed here, the voter would be lost until its state
    /// is cleared. Held back only where [`Follower::carry_stale`] writes
    /// the row again at the next event that is not a failure: a
    /// dependency row of it is written, or its record is itself due.
    fn stale(&self, command: &CommandId) -> bool {
        (self.unwritten.contains(command) && !self.row_current(command))
            || (self.payload_unwritten.contains(command)
                && self.payloads.contains_key(command)
                && self.payload_row(command).is_none()
                && (self.ledger.written(command) || self.unwritten.contains(command)))
    }

    /// Write again, in a batch of their own, the records the gate in
    /// [`Follower::next_executable`] holds back: committed here, and ahead
    /// of their rows since the batch that wrote them failed (#197 review).
    ///
    /// Executed over an older row, a command's durable record contradicts
    /// its execution: a report, and a restart, give the row, and committed
    /// it names dependencies the decision never had. So a commit executes
    /// only over a row of its own decision, durable or in flight, as a
    /// command executes over its row in flight (task-d90).
    ///
    /// Not at the failure: a fenced queue refuses every batch, and a write
    /// there would be refused and written again for ever. Each event other
    /// than a failure writes at most one such batch, so a fenced replica
    /// writes one a message, and holds the commands back meanwhile: it
    /// could not apply them either. A record not committed is left to the
    /// vote that names it ([`Follower::carry_unwritten`]).
    fn carry_stale(&mut self) -> Vec<Effect> {
        if (self.unwritten.is_empty() && self.payload_unwritten.is_empty()) || self.alloc.is_none()
        {
            return Vec::new();
        }
        let table = &self.table;
        let ledger = &self.ledger;
        self.unwritten.retain(|c| {
            table.record(c).is_some_and(|record| {
                ledger.newest(c).is_none_or(|row| {
                    row.payload != record.payload || !crate::vote::same_set(&row.deps, &record.deps)
                })
            })
        });
        let due: Vec<CommandId> = self
            .unwritten
            .iter()
            .copied()
            .filter(|c| self.table.phase_of(c) >= Some(Phase::Commit))
            .collect();
        // A payload row whose batch failed while a later batch, an
        // adoption waiting on it say, wrote the record's dependency row
        // alone: the acceptance is durable and its payload durable
        // nowhere here, and a selection holding that acceptance alone
        // finds no supplier. The rewrite at the failure wrote it; now the
        // next event that is not a failure does
        // (`a_failed_payload_batch_is_written_again_by_the_next_adoption`).
        // One no row names is left to the batch that names it.
        let pending_payloads: Vec<CommandId> = self.payload_unwritten.iter().copied().collect();
        let mut payloads_due = Vec::new();
        for c in pending_payloads {
            if self.payload_row(&c).is_some() || !self.payloads.contains_key(&c) {
                self.payload_unwritten.remove(&c);
            } else if self.ledger.written(&c) && !due.contains(&c) {
                payloads_due.push(c);
            }
        }
        let Some(first) = due.first().or(payloads_due.first()).copied() else {
            return Vec::new();
        };
        let barrier = self.allocate();
        let mut updates = Vec::new();
        for c in payloads_due {
            updates.extend(self.row_over_nothing(barrier, &c));
            let payload = self.payloads.get(&c).expect("held");
            updates.push(payload_write(&self.table, &c, payload).expect("bounded"));
            self.durable_payloads.push(barrier, c);
            self.payload_unwritten.remove(&c);
        }
        for c in due {
            self.unwritten.remove(&c);
            let record = self.table.record(&c).expect("retained").clone();
            // The row before the payload (task-d121): a store refuses a
            // payload put while the command's latest row is a nothing.
            updates.push(self.dependency_row(&c, &record));
            updates.extend(nothing_purge(&c, &record));
            if record.payload.is_some()
                && let Some(payload) = self.payloads.get(&c)
            {
                updates.push(payload_write(&self.table, &c, payload).expect("bounded"));
                self.durable_payloads.push(barrier, c);
            }
            self.ledger.stage(barrier, c, record);
        }
        self.pending.insert(barrier, Pending::Carry(first));
        alloc::vec![Effect::Persist(PersistBatch {
            barrier,
            base: None,
            updates,
        })]
    }

    /// The durable ledger (journal-durable records only).
    pub const fn ledger(&self) -> &DurableLedger {
        &self.ledger
    }

    /// What this replica keeps of its history beside the ledger, map by
    /// map (#221 review).
    pub fn history_maps(&self) -> crate::summary::HistoryMaps {
        crate::summary::HistoryMaps {
            payloads: self.payloads.len(),
            served_payloads: self.served_payloads.len(),
            votes: self.votes.len(),
            adopted: self.adopted.len(),
            frontier_ready: self.frontier_ready.len(),
            bindings: self.bindings.len(),
            bare_bindings: self.ledger.bare_bindings(),
            answer_on_release: self.answer_on_release.len(),
            relayed: 0,
            held_waiters: self.held_waiters.len(),
            proposals: 0,
        }
    }

    /// Retry keys bound to a command here (task-d26): the commands still
    /// live or recently retired, never every key submitted.
    pub fn bindings_held(&self) -> usize {
        self.bindings.len()
    }

    /// The recovery report for `ballot` from durable state at this cut.
    /// The barriers the report cut must wait for.
    ///
    /// The Sync persistence barrier belongs in it: the report states the
    /// synchronized ballot, which that batch is what makes durable, so a
    /// report published before it could claim a ballot this replica
    /// would not have after a restart.
    fn outstanding_for_cut(&self) -> Vec<BarrierId> {
        self.pending
            .keys()
            .copied()
            .chain(self.sync_barrier.as_ref().map(|(b, _)| *b))
            .collect()
    }

    /// This replica's recovery report for `ballot`: its durable ledger,
    /// plus any Sync selection it accepted durably and has not finished
    /// installing.
    pub fn report(&self, ballot: Ballot) -> RecoveryReport {
        let mut report =
            self.ledger
                .report(self.config.identity.replica, ballot, self.ballots.synced());
        report_durable_payloads(&mut report, &self.served_payloads);
        // A command executed and retired here while the batch writing its
        // newest row is still in flight: execution runs ahead of the
        // journal (task-d90), so the table can let the record go before
        // that row is durable. The durable row is then an older one -- a
        // pre-acceptance from before the Sync that committed the command,
        // say -- and reported as committed below, it named dependencies
        // the decision never had, which a selection found beside the
        // decision's own (protocol_sim row 22 with early proposals, five
        // voters, seed 120, without catch-up). The row in flight is the
        // record as this replica executed it, and the one a restart
        // restores beside the execution, which the journal makes durable
        // after it.
        for (command, record) in self.ledger.in_flight_records() {
            if record.payload.is_none()
                || self.table.record(&command).is_some()
                || self.table.phase_of(&command) != Some(Phase::Executed)
            {
                continue;
            }
            let entry = ReportEntry {
                command,
                phase: record.phase,
                deps: record.deps.clone(),
                path: record.path,
                paths: record.paths.clone(),
                seqnum: record.synced_seq.unwrap_or(0),
                keys: record.keys.clone(),
                payload_present: self.served_payloads.contains(&command),
                admission: record.payload,
            };
            match report.entries.iter_mut().find(|e| e.command == command) {
                Some(e) => *e = entry,
                None => report.entries.push(entry),
            }
        }
        // A Sync this replica accepted durably but has not finished
        // installing is part of what it knows, and the report is taken at
        // the synchronized ballot that Sync established. Reporting that
        // ballot while omitting its selected commands said this replica
        // had authoritative state for the ballot and that those commands
        // were never accepted: a candidate reading it as the source could
        // drop a selected command entirely. The entries are reported for
        // what they are — selected, with their order, payload still
        // outstanding — so the selection preserves them.
        //
        // The whole synchronized selection, not only the commands the
        // ledger names: an entry whose late payload let it install has
        // left the pending set, and until its row is durable the ledger
        // does not name it either (task-d34, protocol_sim row 10, three
        // voters, seed 58). Left out, a candidate reading the report
        // re-proposed a command its own synchronized selection held at
        // ACCEPT. What this replica executed and forgot is left out below.
        let selected = self
            .synced_selection
            .as_ref()
            .filter(|d| d.ballot == self.ballots.synced())
            .into_iter()
            .flat_map(|d| d.entries.iter());
        // Not over a decision taken here since: a command this replica
        // committed -- a later ballot's decision it pulled, whose
        // dependencies can differ from the acceptance its own selection
        // held -- is reported as committed, under the dependencies it was
        // decided with (task-d33, protocol_sim row 5, three voters, seed
        // 39). Overlaid, the report presented the selection's acceptance
        // as this replica's commit, and the next selection found two
        // decisions of one command.
        //
        // Only over another decision, though: a command committed from
        // the selection itself keeps its ledger record until the
        // installation writes its own row, so the ledger can still hold
        // the pre-acceptance from before the Sync (task-d33, row 2, three
        // voters, seed 12). Left out of the overlay, a deposed candidate
        // reported that stale record at the ballot its own selection
        // established, and the next selection re-proposed commands it had
        // committed.
        let table = &self.table;
        overlay_selected(
            &mut report,
            self.sync_pending
                .iter()
                .chain(selected)
                .filter(|(c, selected)| {
                    table.phase_of(c) < Some(Phase::Commit)
                        || table
                            .record(c)
                            .is_some_and(|r| crate::vote::same_set(&r.deps, &selected.deps))
                }),
        );
        // History is left out: a command this replica executed and keeps
        // nothing else about. Every command a report names is one the
        // candidate may need to install or fetch, and reporting the whole
        // history made a report, and the Sync selected from reports, grow
        // without bound (task-d05).
        report.entries.retain(|e| !self.table.forgotten(&e.command));
        report_executed_as_committed(&mut report, &self.table);
        report.entries.sort_by_key(|e| e.command);
        report
    }

    /// Commands this replica executed and forgot whose durable dependency
    /// rows its campaign's selection waits on (task-d77). The machine does
    /// not hold them; the runtime reads them from its store, as it serves
    /// catch-up from them (task-d08), and hands them back with
    /// [`Follower::executed_rows`].
    ///
    /// So are those of retired commands a Sync entry or a proposal named
    /// (task-d121): a decision is checked against what the command was
    /// executed under before this replica installs or answers it.
    pub fn executed_rows_wanted(&self) -> Vec<CommandId> {
        let campaign = self
            .campaign
            .as_ref()
            .filter(|c| c.decision().is_none())
            .map_or(&[][..], Campaign::rows_wanted);
        let mut out: Vec<CommandId> = campaign
            .iter()
            .chain(self.retired_wanted.iter())
            .filter(|c| !self.executed_rows.contains_key(c))
            .copied()
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// The durable dependency rows of commands
    /// [`Follower::executed_rows_wanted`] named, `None` for one with no
    /// row, and the campaign tried again with them (task-d77).
    ///
    /// The Sync entries waiting on a retired command's row are examined
    /// again with it (task-d121).
    pub fn executed_rows(
        &mut self,
        rows: impl IntoIterator<Item = (CommandId, Option<CommandRecord>)>,
    ) -> Vec<Effect> {
        let rows: Vec<(CommandId, Option<CommandRecord>)> = rows.into_iter().collect();
        let retired = rows.iter().any(|(c, _)| self.retired_wanted.contains(c));
        if self.campaign.is_none() && !retired {
            return Vec::new();
        }
        self.executed_rows.extend(rows);
        let mut effects = Vec::new();
        if retired {
            let read = &self.executed_rows;
            self.retired_wanted.retain(|c| !read.contains_key(c));
            let ready: Vec<CommandId> = self
                .retired_proposals
                .keys()
                .filter(|c| read.contains_key(c))
                .copied()
                .collect();
            self.sync_rescan = true;
            effects.extend(self.advance_sync());
            for command in ready {
                let (from, proposal) = self.retired_proposals.remove(&command).expect("held");
                if proposal.ballot == self.config.quorum.ballot()
                    && from == self.config.quorum.leader()
                {
                    effects.extend(self.on_proposal(from, proposal));
                }
            }
        }
        if let Some(campaign) = self.campaign.as_mut() {
            campaign.supply_moved();
            effects.extend(self.advance_campaign());
        }
        effects
    }

    /// What a command this replica executed and retired was executed
    /// under: its payload where still kept (task-d14), else its ledger
    /// record, else its durable dependency row once read (task-d121).
    fn retired_facts(&self, command: &CommandId) -> RetiredFacts {
        if let Some(payload) = self.payloads.get(command) {
            return RetiredFacts::Under(payload.admission_digest());
        }
        let row = match self.ledger.record(command) {
            Some(record) => Some(record),
            None => match self.executed_rows.get(command) {
                None => return RetiredFacts::Unread,
                Some(row) => row.as_ref(),
            },
        };
        row.and_then(|r| r.payload)
            .map_or(RetiredFacts::WithoutRow, RetiredFacts::Under)
    }

    /// Whether `command` was executed and retired here, and what it was
    /// executed under is still to be read.
    fn retired_unread(&self, command: &CommandId) -> bool {
        self.table.record(command).is_none()
            && self.table.phase_of(command) == Some(Phase::Executed)
            && matches!(self.retired_facts(command), RetiredFacts::Unread)
    }

    /// Commands known by identity (a held proposal) without a payload, or
    /// with one under other attested facts than the proposal's.
    pub fn missing_payloads(&self) -> Vec<CommandId> {
        // Held by identity and not by content. A command this replica
        // has a record for may still have no payload: a proposal that
        // arrived before its submission leaves a placeholder, and a
        // command the leader proposed out of its own scheduler has no
        // submission coming at all.
        let mut out: Vec<CommandId> = self
            .sync_missing()
            .chain(self.adopted_lacking.iter())
            .chain(self.held_missing())
            .copied()
            .chain(self.campaign_missing())
            .collect();
        out.sort();
        out.dedup();
        #[cfg(debug_assertions)]
        debug_assert_eq!(
            out,
            self.missing_payloads_walked(),
            "the missing payloads read from the indexes"
        );
        // No payload is asked for under a nothing (task-d121): one held as
        // nothing is asked for only as facts a selection or a held
        // proposal names over it.
        debug_assert!(
            out.iter().all(|c| {
                !proposes_nothing(&self.held, c)
                    && !carries_nothing(&self.sync_pending, c)
                    && (!holds_nothing(&self.table, c)
                        || self.awaits_selected_facts(c)
                        || self.awaits_rebind(c))
            }),
            "a payload asked for under a nothing"
        );
        out
    }

    /// [`Follower::missing_payloads`] by walking `sync_pending` whole, as
    /// it was read before task-d109: what the indexes are checked against.
    #[cfg(debug_assertions)]
    fn missing_payloads_walked(&self) -> Vec<CommandId> {
        let mut out: Vec<CommandId> = self
            .sync_pending
            .keys()
            .filter(|c| !self.payloads.contains_key(c) && !carries_nothing(&self.sync_pending, c))
            .chain(self.adopted_lacking.iter())
            .chain(self.held_missing())
            .copied()
            .chain(
                self.sync_pending
                    .keys()
                    .filter(|c| self.awaits_selected_facts(c))
                    .copied(),
            )
            .chain(self.campaign_missing())
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// How many commands [`Follower::missing_payloads`] names, counted to
    /// `limit` and no further (task-d109). The runtime asks this on every
    /// turn, to know whether to ask for payloads and how many one ask is
    /// for, which is never more than [`MAX_PAYLOAD_TRANSFER`]: built
    /// whole and sorted for that, the list cost a restarted voter's loop
    /// a full core (#98, run 42933821595).
    pub fn missing_payload_count(&self, limit: usize) -> usize {
        let mut seen = BTreeSet::new();
        let mut note = |c: &CommandId| {
            #[cfg(test)]
            self.missing_examined.set(self.missing_examined.get() + 1);
            seen.insert(*c);
            seen.len() >= limit
        };
        if limit == 0
            || self.sync_missing().any(&mut note)
            || self.adopted_lacking.iter().any(&mut note)
            || self.held_missing().any(&mut note)
            || self.campaign_missing_iter().any(|c| note(&c))
        {
            return limit;
        }
        seen.len()
    }

    /// The commands a selection names that this replica holds nothing
    /// for: what it needs before the selection can be bound. Read lazily,
    /// so a count that stops at its limit walks no further (audit item 5
    /// on #98).
    ///
    /// A command the selection carries as nothing, or that this replica
    /// holds as nothing where the selection names no facts, has no payload
    /// to lack (task-d121).
    fn selection_missing<'a>(
        table: &'a CommandTable,
        payloads: &'a BTreeMap<CommandId, PayloadRecordV1>,
        decision: &'a SyncDecision,
    ) -> impl Iterator<Item = CommandId> + 'a {
        decision
            .entries
            .keys()
            .chain(decision.reproposed.iter())
            .filter(|c| table.phase_of(c).is_none() && !Self::wants_no_payload(table, decision, c))
            .copied()
            // Held by a record alone, not executed: its payload batch
            // failed, or the replica crashed while writing it, and came
            // back with the dependency row only. The new leader
            // re-proposes every selected command it has not executed,
            // committed ones included, and re-proposed so, its own vote
            // rested on no payload row (task-d90, point 4; protocol_sim
            // row 21, three voters, seeds 3 and 4, and five voters, seed
            // 35): the payload is fetched first, from a reporter that
            // holds it, and the proposal batch writes it.
            .chain(
                decision
                    .entries
                    .keys()
                    .chain(decision.reproposed.iter())
                    .copied()
                    .filter(|c| {
                        table.record(c).is_some_and(|r| r.phase < Phase::Executed)
                            && !payloads.contains_key(c)
                            && !Self::wants_no_payload(table, decision, c)
                    }),
            )
            // Held below COMMIT under other facts than the selection
            // names: the payload under the named ones is fetched and the
            // record rebound before binding, so the re-proposal carries
            // the facts a quorum accepted (task-d14).
            .chain(decision.entries.values().filter_map(|e| {
                let selected = e.admission.filter(|d| !is_nothing(d))?;
                let r = table.record(&e.command)?;
                (r.phase < Phase::Commit && r.payload.is_some_and(|p| p != selected))
                    .then_some(e.command)
            }))
    }

    /// Whether `decision` needs no payload of `command` (task-d121): it
    /// carries the command as nothing, as an entry or a re-proposal, or
    /// names no facts for it while this replica holds it as nothing.
    fn wants_no_payload(
        table: &CommandTable,
        decision: &SyncDecision,
        command: &CommandId,
    ) -> bool {
        let named = decision.entries.get(command).and_then(|e| e.admission);
        named.as_ref().is_some_and(is_nothing)
            || decision.nothing.contains(command)
            || (named.is_none() && holds_nothing(table, command))
    }

    /// Whether `command`, which `decision` names, is still something the
    /// selection lacks: [`Follower::selection_missing`] for one command.
    fn still_awaited(
        table: &CommandTable,
        payloads: &BTreeMap<CommandId, PayloadRecordV1>,
        decision: &SyncDecision,
        command: &CommandId,
    ) -> bool {
        let Some(record) = table.record(command) else {
            return table.phase_of(command).is_none();
        };
        if table.phase_of(command).is_none() {
            return true;
        }
        if record.phase < Phase::Executed
            && !payloads.contains_key(command)
            && !Self::wants_no_payload(table, decision, command)
        {
            return true;
        }
        decision
            .entries
            .get(command)
            .and_then(|e| e.admission)
            .filter(|d| !is_nothing(d))
            .is_some_and(|selected| {
                record.phase < Phase::Commit && record.payload.is_some_and(|p| p != selected)
            })
    }

    /// Why a selection cannot be bound, if it cannot: a dependency it
    /// does not carry and this replica has not committed (task-d05), a
    /// command decided here under other facts (task-d14), or, with
    /// `order`, a dependency cycle among its entries (task-d21). The
    /// order rests on the decision alone, so it is read once.
    fn refusal(
        table: &CommandTable,
        payloads: &BTreeMap<CommandId, PayloadRecordV1>,
        decision: &SyncDecision,
        order: bool,
    ) -> Option<CampaignRefusal> {
        if let Some(missing) = Self::selection_gap(table, decision) {
            return Some(CampaignRefusal::Behind(missing));
        }
        if let Some((command, held, selected)) = Self::admission_conflict(table, payloads, decision)
        {
            return Some(CampaignRefusal::Conflict {
                command,
                held,
                selected,
            });
        }
        if order && let Err(cycle) = crate::recovery::entry_order(decision) {
            return Some(CampaignRefusal::Cycle(cycle));
        }
        None
    }

    /// [`Follower::refuse_campaign`], except that a campaign refused as
    /// `Behind` while a voter's report is still unread waits for it
    /// first (task-d120).
    ///
    /// The refusal reads the selection, and a selection reads only the
    /// reports in hand. In task-d119's traces most give-ups had a voter
    /// up that held the dependency, whose report the selection never
    /// read: in seed 754 its pages reached the candidate and its promise
    /// was lost, so [`Campaign::reports`] left them out. The candidate
    /// then never campaigned again this boot. Waiting drops the unbound
    /// selection, so the campaign asks again for the promises and pages
    /// it lacks (task-d82, task-d28), and selects again with each report
    /// that completes. The wait ends when every voter has answered, or
    /// when the runtime's bound passes ([`Follower::end_report_wait`]),
    /// and the campaign is then given up as before.
    ///
    /// A selection from more reports than a quorum is as sound as one
    /// from a quorum: design Section 4.9 says why.
    ///
    /// Under task-d121's rule a selection made once the wait has passed
    /// may decide `missing` as nothing, so where every voter has answered,
    /// or the runtime doesn't wait, the wait passes at once and the
    /// campaign selects again before it gives up.
    fn refuse_or_wait(&mut self, refusal: CampaignRefusal) -> Vec<Effect> {
        if let CampaignRefusal::Behind(missing) = refusal
            && self
                .campaign
                .as_ref()
                .and_then(Campaign::decision)
                .is_some_and(|d| Self::reproposed_commit_dependency(d, &missing))
        {
            self.reproposed_commit_dependency_refusals += 1;
        }
        if let CampaignRefusal::Behind(missing) = refusal
            && let Some(c) = self.campaign.as_mut()
        {
            let first = !c.waited();
            if self.report_wait && c.wait_for_reports(missing) {
                self.report_waits = self.report_waits.saturating_add(u64::from(first));
                return Vec::new();
            }
            if c.pass_report_wait() {
                return self.advance_campaign();
            }
        }
        self.refuse_campaign(refusal)
    }

    /// Give the campaign up for `refusal`.
    fn refuse_campaign(&mut self, refusal: CampaignRefusal) -> Vec<Effect> {
        // Read before the campaign and its selection are dropped.
        if matches!(refusal, CampaignRefusal::Behind(_))
            && self
                .campaign
                .as_ref()
                .is_some_and(Campaign::selected_past_undecided)
        {
            self.unreported_drops.behind_undecided += 1;
        }
        self.campaign = None;
        match refusal {
            // A candidate further behind than every reporter's window
            // would win and then never execute again: the selection names
            // what it lacks only as a dependency, since every reporter
            // executed it long ago and leaves it out, and nothing it binds
            // brings it. It is not this replica's to lead; another voter
            // is, and this one waits to be brought up (task-d05).
            CampaignRefusal::Behind(missing) => {
                self.rejections.push(FollowerRejection::Behind { missing });
                self.behind = Some(missing);
            }
            CampaignRefusal::Conflict {
                command,
                held,
                selected,
            } => {
                self.rejections.push(FollowerRejection::Campaign(
                    RecoveryError::IncompatibleAdmission {
                        command,
                        first: selected,
                        second: held,
                    },
                ));
                self.halted = Some(command);
            }
            // A dependency cycle among the selected entries is an
            // invariant violation, not a failed campaign (task-d21): every
            // later campaign sees the same reports, so retrying would only
            // stall louder. Nothing is bound or proposed; the node halts
            // and says which commands.
            CampaignRefusal::Cycle(cycle) => self.halt_on_cycle(cycle),
        }
        Vec::new()
    }

    /// A selected entry this replica committed or executed under other
    /// facts than the selection names (task-d14): two decisions of one
    /// command, as `(command, held, selected)`.
    ///
    /// A command executed and retired here has no record left; its
    /// payload row, where it is still kept, is what it was executed under.
    fn admission_conflict(
        table: &CommandTable,
        payloads: &BTreeMap<CommandId, PayloadRecordV1>,
        decision: &SyncDecision,
    ) -> Option<(CommandId, Digest32, Digest32)> {
        decision.entries.values().find_map(|e| {
            let selected = e.admission?;
            let held = match table.record(&e.command) {
                Some(r) if r.phase >= Phase::Commit => r.payload?,
                Some(_) => return None,
                None if table.phase_of(&e.command) == Some(Phase::Executed) => {
                    payloads.get(&e.command)?.admission_digest()
                }
                None => return None,
            };
            (held != selected).then_some((e.command, held, selected))
        })
    }

    /// A dependency of a selected entry that the selection does not carry
    /// and this replica has not committed (task-d05).
    ///
    /// The premise: a reporter that adopted an entry held its
    /// dependencies at ACCEPT or beyond, so a dependency no majority
    /// report names is one every such reporter executed and forgot. A
    /// replica without it committed cannot get it from this selection,
    /// and cannot execute past it.
    ///
    /// A reporter can also hold an entry through a durable Sync it has
    /// not finished installing, whose entry waits on a command that Sync
    /// re-proposes and this reporter never received (task-d119's way
    /// (2), seed 147). Its report names the entry and not the command, so
    /// the premise breaks: the dependency may be one no voter executed.
    /// The selection is refused all the same, and nothing is bound. That
    /// is what keeps a fast decision chained behind such an entry from
    /// being re-proposed under other dependencies (the known-gap test in
    /// `recovery.rs`); its cost is a stall, since this replica does not
    /// campaign again this boot and no catch-up brings a command no
    /// voter executed.
    ///
    /// Where task-d121's rule is on, a selection made once task-d120's
    /// wait has passed carries such a dependency of an entry below COMMIT
    /// as a nothing re-proposal instead, and finds no gap here: design
    /// Section 4.9 argues why no ballot decided it. It doesn't where the
    /// order check dropped a possible-fast candidate it couldn't rule out
    /// (condition 5), which is the case above, so the give-up still keeps
    /// that decision. That argument does not hold for a dependency of a
    /// COMMIT entry, which was decided with the entry: the rule never
    /// decides one as nothing (`decide_nothing`, task-d125), so it reaches
    /// this check and is refused here.
    ///
    /// Each link of an entry to a dependency `d` the selection does not
    /// carry as an entry (task-d125):
    /// - this replica committed or executed `d`: no gap, whatever the
    ///   entry's phase. `d` keeps the dependencies it was decided with,
    ///   and the leader does not propose it again;
    /// - the entry is below COMMIT (an ACCEPT at or below the source):
    ///   a re-proposal of `d` stands in for it (task-d33), since the
    ///   entry is undecided too. Design Section 4.9 keeps one residual
    ///   here: a `d` decided and forgotten by every reporter that held it
    ///   committed, named only by such an uncommitted acceptance, is
    ///   re-proposed and decided a second time;
    /// - the entry is at COMMIT: a re-proposal does not stand in. The
    ///   entry's dependencies were decided with it (`phase.rs`), so a `d`
    ///   the selection only re-proposes was decided, and executed and
    ///   forgotten by the reporters that held it: proposed again, it is
    ///   decided a second time, under whatever dependencies this leader
    ///   chains it after (seeds 19/3/507 and 19/3/2564). The selection is
    ///   refused as `Behind` and counted
    ///   ([`Follower::reproposed_commit_dependency_refusals`]); a voter
    ///   that executed `d` carries it at COMMIT from its row.
    fn selection_gap(table: &CommandTable, decision: &SyncDecision) -> Option<CommandId> {
        decision
            .entries
            .values()
            .flat_map(|e| e.deps.iter().map(move |d| (e.phase, d)))
            .find(|(phase, d)| {
                !decision.entries.contains_key(d)
                    && (*phase >= Phase::Commit || !decision.reproposed.contains(d))
                    && table.phase_of(d) < Some(Phase::Commit)
            })
            .map(|(_, d)| *d)
    }

    /// Whether `missing` is a dependency of a COMMIT entry of `decision`
    /// that `decision` only re-proposes: the gap task-d125 adds.
    fn reproposed_commit_dependency(decision: &SyncDecision, missing: &CommandId) -> bool {
        decision.reproposed.contains(missing)
            && !decision.entries.contains_key(missing)
            && decision
                .entries
                .values()
                .any(|e| e.phase >= Phase::Commit && e.deps.contains(missing))
    }

    /// What this replica's own campaign is waiting for before it can bind
    /// its selection. Counted as missing like any other payload, so the
    /// runtime's paced asks cover it: an ask its peers could not answer
    /// yet is asked again rather than waited on for ever.
    fn campaign_missing(&self) -> Vec<CommandId> {
        self.campaign_missing_iter().collect()
    }

    /// [`Follower::campaign_missing`], read lazily: the count stops at its
    /// limit rather than build the list over a whole selection (audit
    /// item 5 on #98: 0.40 ms a call at 2,000 entries, twice a turn).
    fn campaign_missing_iter(&self) -> impl Iterator<Item = CommandId> + '_ {
        let (table, payloads) = (&self.table, &self.payloads);
        let campaign = self
            .campaign
            .as_ref()
            .filter(|c| c.binding().is_none() && !c.is_durable());
        let decision = campaign.and_then(|c| c.decision());
        // Once the decision is checked, what it waits for is read from
        // the set the check made, not from the whole selection again.
        let awaited = campaign.and_then(|c| c.awaited()).zip(decision);
        let whole = decision.filter(|_| awaited.is_none());
        awaited
            .into_iter()
            .flat_map(move |(a, d)| {
                a.iter()
                    .filter(move |c| Self::still_awaited(table, payloads, d, c))
                    .copied()
            })
            .chain(
                whole
                    .into_iter()
                    .flat_map(move |d| Self::selection_missing(table, payloads, d)),
            )
            .inspect(|_| {
                #[cfg(test)]
                self.selection_read.set(self.selection_read.get() + 1);
            })
    }

    /// The next bounded batch of missing payloads to ask for.
    ///
    /// Bounded because the ask repeats on a timer and the answer travels
    /// on a shared, bounded lane; rotating because a bound that always
    /// took the same prefix would leave the rest of the set unasked for
    /// ever. See [`MAX_PAYLOAD_TRANSFER`].
    fn payload_batch(&mut self, mut missing: Vec<CommandId>, room: usize) -> Vec<CommandId> {
        if missing.len() <= room {
            return missing;
        }
        let start = self.payload_cursor % missing.len();
        self.payload_cursor = start.wrapping_add(room);
        missing.rotate_left(start);
        missing.truncate(room);
        missing
    }

    /// Ask `from` for the payloads this replica lacks; the request has no
    /// durable prerequisite and is released at once.
    ///
    /// A candidate whose selection is waiting for payloads asks for
    /// those, and asks the voters that promised it instead of `from`:
    /// they reported the commands, so they hold them durably, while
    /// `from` -- the leader of the ballot this replica follows -- is
    /// usually the voter whose loss started the campaign.
    pub fn request_payloads(&mut self, from: ReplicaId) -> Vec<Effect> {
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        if self.campaign_missing_iter().next().is_some() {
            return self.ask_campaign_payloads(true);
        }
        let sources = alloc::vec![from];
        let commands = {
            // What the leader has committed comes first, in its order: a
            // replica behind it executes nothing until the command whose
            // turn it is arrives, and a rotation through thousands of
            // missing payloads reaches that one once per pass (task-d09).
            // Half the ask, so the rotation still moves.
            let mut due = self.due_payloads();
            due.truncate(MAX_PAYLOAD_TRANSFER / 2);
            let missing: Vec<CommandId> = self
                .missing_payloads()
                .into_iter()
                .filter(|c| !due.contains(c))
                .collect();
            let room = MAX_PAYLOAD_TRANSFER - due.len();
            due.extend(self.payload_batch(missing, room));
            due
        };
        self.send_payload_request(boot, commands, sources)
    }

    /// Ask for the payloads this replica's own campaign waits for.
    ///
    /// The next batch goes to one promised voter, in turn: asked of every
    /// promised voter, each payload came back once from each, and every
    /// frame cost the candidate a pass over its selection (the takeover
    /// gap on #98). With `again`, the runtime asks, and its ask while one
    /// is out is its retry floor's: the outstanding ask was not answered
    /// in full, so what is left of it goes to every promised voter, as
    /// every ask did before, and the voter it went to is passed over from
    /// then on. A voter gone or lacking a payload so holds nothing up for
    /// longer than the retry floor. The runtime counts the campaign's own
    /// asks as its own ([`Follower::payload_asks`]), so it does not ask
    /// again in the turn the campaign asked the next batch.
    fn ask_campaign_payloads(&mut self, again: bool) -> Vec<Effect> {
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        let me = self.config.identity.replica;
        let missing = self.campaign_missing();
        let outstanding: Vec<CommandId> = missing
            .iter()
            .filter(|c| self.payloads_asked.contains(c))
            .copied()
            .collect();
        let Some(campaign) = self.campaign.as_mut() else {
            return Vec::new();
        };
        let (commands, sources) = if again && campaign.asked_payloads() && !outstanding.is_empty() {
            campaign.payload_source_failed();
            let every: Vec<ReplicaId> = campaign
                .promised()
                .iter()
                .filter(|v| **v != me)
                .copied()
                .collect();
            (outstanding, every)
        } else {
            let Some(source) = campaign.next_payload_source(me) else {
                return Vec::new();
            };
            (
                self.payload_batch(missing, MAX_PAYLOAD_TRANSFER),
                alloc::vec![source],
            )
        };
        self.send_payload_request(boot, commands, sources)
    }

    /// How many times a campaign of this replica read its whole selection
    /// once it was made, one for each check or read of what it lacks
    /// (the takeover gap on #98): a constant few a decision, where it was
    /// four on every payload frame.
    pub const fn campaign_selection_reads(&self) -> u64 {
        self.campaign_selection_reads
    }

    /// How many payload requests this replica sent, each counted once
    /// whatever voters it went to: the runtime paces its own asks by
    /// answers, and an ask the machine made by itself (a campaign's next
    /// batch, once the last was answered in full) is its ask too.
    pub const fn payload_asks(&self) -> u64 {
        self.payload_requests
    }

    /// Send one payload request for `commands` to each of `sources`, and
    /// make it the outstanding ask.
    fn send_payload_request(
        &mut self,
        boot: BootId,
        commands: Vec<CommandId>,
        sources: Vec<ReplicaId>,
    ) -> Vec<Effect> {
        if commands.is_empty() || sources.is_empty() {
            return Vec::new();
        }
        self.payloads_asked = commands.iter().copied().collect();
        self.payload_requests = self.payload_requests.wrapping_add(1);
        // Payload transfer is not a voting transition: it is published
        // under the promised ballot so a promise for a higher ballot never
        // fences it (the candidate needs payloads to recover).
        let context = self
            .ballots
            .context(boot, self.ballots.promised(), LocalJournalSeq::ZERO);
        let frame = ProtocolMessage::PayloadRequest { commands }.encode();
        if let Some(outbox) = self.outbox.as_mut() {
            for to in sources {
                outbox.publish(PendingSend {
                    context,
                    requires: Vec::new(),
                    to: PeerId {
                        replica: to,
                        incarnation: ReplicaIncarnation::ZERO,
                    },
                    frame: frame.clone(),
                });
            }
        }
        self.release()
    }

    /// How many payload transfers a peer has answered this replica with,
    /// counting only answers to the outstanding ask, each once.
    pub const fn payloads_answered(&self) -> u64 {
        self.payloads_answered
    }

    /// Why `command`, established on the slow path, missed the fast one,
    /// from the votes this replica counted (task-d62). None in a run
    /// forced onto the slow path, or for a command it holds no proposal
    /// of: one it executed from a commit it did not learn itself.
    fn missed_fast(&self, command: &CommandId) -> Option<MissedFast> {
        if self.learner.mode() != LearningMode::Full {
            return None;
        }
        self.votes.get(command)?.missed_fast()
    }

    /// Why `command` missed the fast path, taken once its establishment
    /// is counted (task-d62); None if it was not held.
    pub fn take_missed_fast(&mut self, command: &CommandId) -> Option<MissedFast> {
        self.missed.take(command)
    }

    /// What this replica's fast path did since
    /// [`Follower::take_fast_path_counts`] was last called (task-d62).
    pub const fn fast_path_counts(&self) -> FastPathCounts {
        self.fast_counts
    }

    /// What this replica's fast path did since this was last called
    /// (task-d62).
    pub fn take_fast_path_counts(&mut self) -> FastPathCounts {
        core::mem::take(&mut self.fast_counts)
    }

    /// Whether `command` executes as a decided nothing (task-d121): its
    /// record holds the marker, so it has no payload, and the runtime
    /// executes it as the canonical refusal rather than waiting for one.
    pub fn executes_as_nothing(&self, command: &CommandId) -> bool {
        self.table
            .record(command)
            .is_some_and(CommandRecord::is_nothing)
    }

    /// The durable payload of an initialized command.
    pub fn payload(&self, command: &CommandId) -> Option<&PayloadRecordV1> {
        self.payloads.get(command)
    }

    /// The execution frontier.
    pub const fn executed_through(&self) -> ExecutionPosition {
        self.learner.executed_through()
    }

    /// Select under `rules` in this replica's campaigns, the one running
    /// now included (task-d90). `coordd` sets it from the node's own
    /// durable activation record: [`crate::recovery::SelectionRules`]
    /// says what each rule rests on.
    pub fn set_selection_rules(&mut self, rules: crate::recovery::SelectionRules) {
        self.selection_rules = rules;
        let rules = self.campaign_rules();
        if let Some(c) = self.campaign.as_mut() {
            c.set_rules(rules);
        }
    }

    /// Hold a Sync whose COMMIT entry depends on a command it leaves out
    /// until this replica has executed that command, or install it at
    /// once (task-d147). On by default and in `coordd`; tests turn it off
    /// to build the histories it prevents, the ones task-d125's check
    /// refuses.
    pub fn set_installer_rule(&mut self, on: bool) {
        self.installer_rule = on;
    }

    /// The rules this replica's campaigns select under.
    pub const fn selection_rules(&self) -> crate::recovery::SelectionRules {
        self.selection_rules
    }

    /// Say whether this replica's forgetting floor is above genesis
    /// (task-d27). Above it, its campaigns decide no new nothing
    /// (task-d121): the trim drops an executed command's identity with its
    /// rows, so a missing row there is no evidence that the candidate
    /// never executed a command, which condition 3 reads it as. Carrying a
    /// nothing a selection's copy already holds is unaffected. Nothing
    /// trims yet (`plan_trim` has no caller), so no runtime sets it, and
    /// alpha's floor stays at genesis.
    pub fn set_floor_above_genesis(&mut self, above: bool) {
        self.floor_above_genesis = above;
        let rules = self.campaign_rules();
        if let Some(c) = self.campaign.as_mut() {
            c.set_rules(rules);
        }
    }

    /// The rules a campaign of this replica selects under: the domain's,
    /// without task-d121's rule above a floor.
    const fn campaign_rules(&self) -> crate::recovery::SelectionRules {
        let mut rules = self.selection_rules;
        if self.floor_above_genesis {
            rules.decide_nothing = false;
        }
        rules
    }

    /// Commands this replica's bound selections decided as nothing
    /// (task-d121).
    pub const fn nothing_decided(&self) -> u64 {
        self.nothing_decided
    }

    /// Selections in which task-d121's condition 5 kept the rule off: the
    /// order check dropped a possible-fast candidate it couldn't rule out.
    pub const fn nothing_kept_by_drop(&self) -> u64 {
        self.nothing_kept_by_drop
    }

    /// Count this replica's executions durable only as its runtime says
    /// they are ([`Self::executions_durable_through`]), not when they are
    /// applied (task-d90). For a runtime whose execution groups reach
    /// the journal after their outcomes are taken.
    pub fn track_execution_durability(&mut self) {
        self.table.track_execution_durability();
    }

    /// This replica's journal holds its executions through `position`
    /// (task-d90): those may now be forgotten, in their turn.
    pub fn executions_durable_through(&mut self, position: ExecutionPosition) {
        let undurable = self
            .learner
            .executed_through()
            .get()
            .saturating_sub(position.get());
        self.table.executions_durable_except(undurable);
    }

    /// The materializer applied `command`: seal and publish the established
    /// result, then learn whatever the new phase enables.
    pub fn applied(
        &mut self,
        command: CommandId,
        outcome: &AppliedOutcome,
    ) -> Result<Vec<Effect>, LearnError> {
        let result = self.learner.established(
            &mut self.table,
            command,
            self.config.identity.epoch,
            self.config.quorum.ballot(),
            outcome,
        )?;
        // Read before the history sweep can take its votes.
        if !result.fast_path() {
            let reason = self.missed_fast(&command);
            self.missed.note(command, reason, self.config.capacity);
        }
        let mut effects = alloc::vec![Effect::Established(result)];
        // Executed is supplied: a selection that waited on it may go on.
        if let Some(c) = self.campaign.as_mut() {
            c.supply_moved();
        }
        self.check_pulled(command, outcome);
        self.learn();
        self.forget_history(command);
        // Executed, the record is room once reclaimed: the payloads kept
        // for want of it are taken first, in the leader's order, and each
        // is adopted as its turn comes (the follower trap on #185).
        effects.extend(self.retake_kept());
        if self.diverged.is_none() && self.catch_up.running.is_empty() {
            effects.extend(self.install_catch_up());
            effects.extend(self.continue_catch_up());
        }
        // The command a held Sync waits on, executed: the Sync is taken
        // again (task-d147). Not left to the next event, which in a quiet
        // domain may be a timer's.
        if self
            .sync_behind_execution
            .as_ref()
            .is_some_and(|(_, _, wait)| *wait == command)
        {
            effects.extend(self.retry_sync_behind_execution());
        }
        Ok(effects)
    }

    /// Compare this replica's execution of a pulled command with the
    /// donor's (task-d08). A difference stops this replica.
    ///
    /// Anything else it executes is kept for the first page after a boot
    /// to compare (task-d25).
    fn check_pulled(&mut self, command: CommandId, outcome: &AppliedOutcome) {
        let own = OwnExecution {
            position: outcome.position,
            revision: outcome.revision,
            result_digest: outcome.result_digest,
            response_len: outcome.response.len(),
        };
        let pulled = match self.catch_up.running.front() {
            Some(r) if r.command == command => self.catch_up.running.pop_front(),
            _ => None,
        };
        let Some(Running { donor, entry, .. }) = pulled else {
            self.catch_up.since_boot.note(command, own);
            return;
        };
        // Every command a window runs was decided under the dependencies
        // it was served with or committed with here: a window never
        // installs an entry with no decided record (seed 73, #185).
        debug_assert!(
            entry.decided.is_some(),
            "a window ran {command:?} with no decided record"
        );
        // Compared with the donor here, so a commit restored at boot and
        // executed in a pulled window waits for nothing more. Left
        // expected, it kept every later ask starting where the last page
        // stopped rather than at this replica's frontier, and a donor with
        // nothing past that page answers nothing that would end it (#213
        // review).
        let since_boot = &mut self.catch_up.since_boot;
        if since_boot.expected.remove(&command) && !since_boot.waiting() {
            since_boot.done();
        }
        if own.position != donor.position
            || own.revision != donor.revision
            || own.result_digest != donor.result_digest
        {
            self.diverge(command, donor, Some(own));
            return;
        }
        self.catch_up.executed += 1;
        // Retired as soon as it is executed: pulled commands are let into
        // the table past its capacity, and one left behind each would grow
        // it by the whole missed history, since installation does not
        // reclaim. Its row stays in the durable ledger until the history
        // sweep, as any executed command's does.
        let _ = self.table.retire(&command);
    }

    fn diverge(&mut self, command: CommandId, donor: DonorExecution, own: Option<OwnExecution>) {
        self.diverged = Some(CatchUpDivergence {
            command,
            donor,
            own,
        });
        self.catch_up.queue.clear();
        self.catch_up.running.clear();
        self.catch_up.continue_from = None;
        self.catch_up.chain_open = false;
        self.catch_up.since_boot.done();
    }

    /// A pulled command whose execution here disagreed with the donor's,
    /// if one did (task-d08). This replica executes nothing more, and the
    /// process running it is to stop.
    pub const fn catch_up_divergence(&self) -> Option<&CatchUpDivergence> {
        self.diverged.as_ref()
    }

    /// Whether this replica's catch-up chain is owed more (#226 review):
    /// the last page answering it stopped short of its donor's frontier,
    /// no page has reached a frontier since, and this replica has not
    /// executed that far by itself (task-d25 review); or that page left
    /// executions since its boot to compare. The caller asks again while
    /// it holds, since a lost ask or page of the chain leaves nothing else
    /// to.
    pub fn catch_up_chain_open(&self) -> bool {
        self.catch_up.chain_open
            && self.halted.is_none()
            && self.diverged.is_none()
            && (self.catch_up.since_boot.from.is_some()
                || self
                    .catch_up
                    .owed_through
                    .is_none_or(|through| self.learner.executed_through() < through))
    }

    /// Whether an ask for catch-up made now would be published
    /// (`Self::request_catch_up`): this replica has booted, has not
    /// stopped, has a catch-up ballot ([`Self::catch_up_ballot`]) and
    /// has no page in hand.
    /// The caller's pacer counts an ask only when it goes (#312 finding
    /// 3): one declined here, while an election runs for instance, was
    /// counted as unanswered and could end the probe that a restarted
    /// voter's catch-up depends on.
    pub fn can_ask_catch_up(&self) -> bool {
        self.boot.is_some()
            && self.outbox.is_some()
            && self.halted.is_none()
            && self.diverged.is_none()
            && !self.catch_up.busy()
            && self.catch_up_ballot().is_some()
    }

    /// The ballot this replica asks for catch-up at and takes a page
    /// under (task-d08): the ballot it is active at, while it is
    /// synchronized there too.
    ///
    /// Or while it holds a Sync behind an execution (task-d147), whatever
    /// it synchronized to since: a Sync that became durable after a
    /// higher promise is not activated (task-d30), so the ballot it is
    /// synchronized at can stay ahead of the one it is active at, and the
    /// held Sync, which waits for a command only catch-up brings, would
    /// otherwise wait for ever (Astra on #422). Catch-up is not a voting
    /// transition: a page is valid at the requester whatever ballot its
    /// donor is at (`serves_catch_up_at`), and this one ballot, unchanged
    /// until a Sync is activated, is only what an ask and its page are
    /// matched by. Voting stays fenced by the ballots as it was.
    fn catch_up_ballot(&self) -> Option<Ballot> {
        let at = self.config.quorum.ballot();
        (self.ballots.synced() == at || self.sync_behind_execution.is_some()).then_some(at)
    }

    /// Whether a catch-up page is in hand (task-d08).
    pub fn catching_up(&self) -> bool {
        self.catch_up.busy()
    }

    /// Catch-up pages taken and pulled commands executed, since this
    /// replica started (task-d08).
    pub const fn catch_up_counts(&self) -> (u64, u64) {
        (self.catch_up.pages, self.catch_up.executed)
    }

    /// How this replica's catch-up asks and pages went, by path, since
    /// it started (task-d106 step 0).
    pub const fn catch_up_paths(&self) -> CatchUpPaths {
        self.catch_up.paths
    }

    /// The table's size and its oldest unexecuted record's wait, in this
    /// follower's adoption order, and the pulled commands a catch-up
    /// window holds in hand, which execute first (task-d25, #98).
    pub fn table_waits(&self) -> (crate::TableWaits, usize) {
        (
            self.table.waits(|c| self.adopted.get(c).map(|(s, _)| *s)),
            self.catch_up.running.len(),
        )
    }

    /// Whether this replica holds work it has not executed: a record
    /// below EXECUTED, a proposal it holds, a Sync entry it has not
    /// installed, or a Sync held behind an execution (task-d147). A replica that holds such work and does not execute it
    /// is one a caller may bring up from a peer (task-d08).
    pub fn holds_unexecuted(&self) -> bool {
        // A voter refused a promise as behind knows there is history
        // past it to fetch, whether or not it holds any of it: without
        // this it held nothing, asked for nothing, and its next campaign
        // was refused the same way for ever (task-d33).
        self.behind_voters
            .is_some_and(|needed| self.learner.executed_through() < needed)
            // A Sync held until catch-up brings what it waits on
            // (task-d147).
            || self.sync_behind_execution.is_some()
            || !self.held.is_empty()
            || !self.sync_pending.is_empty()
            // A count the table keeps (task-d107): the pacer reads this
            // every pass, and a walk of the records cost the whole table
            // whenever nothing was left to execute.
            || self.table.holds_unexecuted()
    }

    /// How much work this replica holds and has not executed, counted
    /// as [`Self::holds_unexecuted`] reads it: the records below EXECUTED
    /// with their payload, the proposals it holds and the Sync entries it
    /// has not installed (task-d94). A voter refused a promise as behind
    /// counts as holding without bound, since how far behind it is isn't
    /// known here. The catch-up pacer reads it to tell a voter that is
    /// behind from one with a few commands in flight, on a turn that may
    /// ask.
    pub fn unexecuted_held(&self) -> usize {
        if self
            .behind_voters
            .is_some_and(|needed| self.learner.executed_through() < needed)
            || self.sync_behind_execution.is_some()
        {
            return usize::MAX;
        }
        self.held.len() + self.sync_pending.len() + self.table.unexecuted_records()
    }

    /// How much decided work this replica holds and has not executed:
    /// what a donor could give it (#236 review). The records at COMMIT,
    /// placeholders whose payload is missing included; the Sync entries
    /// not installed; and the held proposals within the leader's commit
    /// frontier, committed there and waiting here for a payload or a
    /// dependency. Not the proposals and records still undecided: a
    /// follower at full load holds hundreds of those, and a donor has
    /// nothing to give for them. A voter refused a promise as behind counts
    /// as holding without bound, as in [`Self::unexecuted_held`].
    ///
    /// One walk of the table and of the held proposals: the catch-up
    /// pacer reads it once a page of progress and on a turn that may ask,
    /// not on every pass.
    pub fn decided_unexecuted_held(&self) -> usize {
        if self
            .behind_voters
            .is_some_and(|needed| self.learner.executed_through() < needed)
            || self.sync_behind_execution.is_some()
        {
            return usize::MAX;
        }
        let committed_held = self.leader_committed.map_or(0, |through| {
            self.held
                .values()
                .filter(|h| h.proposal.seqnum.is_some_and(|s| s <= through))
                .count()
        });
        committed_held + self.sync_pending.len() + self.table.committed_records()
    }

    /// Ask `donor` for the commands it executed after this replica's own
    /// frontier (task-d08).
    ///
    /// Nothing is asked here while a page is in hand: the page asked
    /// ahead of it is this replica's own ask ([`Self::continue_catch_up`]),
    /// never its caller's. Nor by a replica that has no catch-up ballot
    /// ([`Self::catch_up_ballot`]), has stopped, or would ask itself or a peer that is not
    /// a voter of this configuration. Published under the promised
    /// ballot, as payload transfer is: it is not a voting transition.
    pub fn request_catch_up(&mut self, donor: ReplicaId) -> Vec<Effect> {
        if self.catch_up.busy() {
            self.catch_up.paths.declined_busy += 1;
            return Vec::new();
        }
        // After a boot, from the boot frontier until a page has covered
        // what executed since (task-d25).
        let after = self
            .catch_up
            .since_boot
            .from
            .unwrap_or_else(|| self.learner.executed_through());
        self.ask_catch_up(donor, after)
    }

    /// Go on with the chain of asks a full page left owed
    /// (`continue_from`, task-d25): from this replica's frontier once
    /// nothing is in hand, or, ahead, from the end of what it holds once
    /// that is one page. So while one page executes the next is on its
    /// way, and a page costs its execution rather than its execution and a
    /// round trip. What is in hand is at most two pages, the one it holds
    /// when it asks and the one it asks for, each at most
    /// `MAX_CATCH_UP_COMMANDS` commands and `MAX_CATCH_UP_BYTES` unless it
    /// is one command; and one ask is out: the continuation is one slot,
    /// taken once.
    ///
    /// Pages, not commands (task-d25 review): asked ahead while at most a
    /// page's worth of commands was held, a donor whose byte bound cut its
    /// pages to one large command each was asked for the next on every
    /// arrival, 126 pages in hand with nothing executed.
    ///
    /// Nothing is asked ahead after a boot while executions wait to be
    /// compared: those asks go on from where the last page stopped.
    fn continue_catch_up(&mut self) -> Vec<Effect> {
        if !self.catch_up.busy() {
            return match self.catch_up.continue_from.take() {
                Some(donor) => self.request_catch_up(donor),
                None => Vec::new(),
            };
        }
        let Some(tail) = self.catch_up.tail() else {
            return Vec::new();
        };
        if self.catch_up.since_boot.from.is_some() || self.catch_up.pages_held() > 1 {
            return Vec::new();
        }
        let Some(donor) = self.catch_up.continue_from.take() else {
            return Vec::new();
        };
        let asked = self.catch_up.paths.asked;
        let effects = self.ask_catch_up(donor, tail);
        if self.catch_up.paths.asked > asked {
            self.catch_up.paths.asked_ahead += 1;
        }
        effects
    }

    /// Publish an ask to `donor` for what it executed after `after`.
    fn ask_catch_up(&mut self, donor: ReplicaId, after: ExecutionPosition) -> Vec<Effect> {
        type Path = fn(&mut CatchUpPaths) -> &mut u64;
        let Some(boot) = self.boot else {
            self.catch_up.paths.declined_unbooted += 1;
            return Vec::new();
        };
        let ballot = self.config.quorum.ballot();
        let declined: Option<Path> = if self.halted.is_some() || self.diverged.is_some() {
            Some(|p| &mut p.declined_stopped)
        } else if self.catch_up_ballot() != Some(ballot) {
            Some(|p| &mut p.declined_unsynced)
        } else if donor == self.config.identity.replica
            || !self.config.identity.voters.contains(&donor)
        {
            Some(|p| &mut p.declined_donor)
        } else {
            None
        };
        if let Some(path) = declined {
            *path(&mut self.catch_up.paths) += 1;
            return Vec::new();
        }
        let context = self
            .ballots
            .context(boot, self.ballots.promised(), LocalJournalSeq::ZERO);
        let frame = ProtocolMessage::CatchUpRequest { ballot, after }.encode();
        self.catch_up.asked_after = Some(after);
        if let Some(outbox) = self.outbox.as_mut() {
            outbox.publish(PendingSend {
                context,
                requires: Vec::new(),
                to: PeerId {
                    replica: donor,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                frame,
            });
            self.catch_up.paths.asked += 1;
        }
        self.release()
    }

    /// A catch-up page from `from` (task-d08).
    ///
    /// Taken only from a voter of this configuration, answered at this
    /// replica's catch-up ballot ([`Self::catch_up_ballot`]), following exactly where
    /// this replica asked from, and only when no page is in hand and no
    /// campaign of its own is running. Its commands are kept while they
    /// are contiguous and whole: a payload that rehashes to its identity,
    /// and a decided record, if any, bound to that payload's admission.
    /// The first that is not ends the page.
    ///
    /// The first ask after a boot starts at the frontier read at boot
    /// (task-d25): each command of its page this replica has executed
    /// since is compared with what it executed there, and only the rest
    /// is installed.
    fn on_catch_up_page(
        &mut self,
        from: ReplicaId,
        ballot: Ballot,
        after: ExecutionPosition,
        through: ExecutionPosition,
        entries: Vec<CatchUpEntry>,
    ) -> Vec<Effect> {
        type Path = fn(&mut CatchUpPaths) -> &mut u64;
        let at = self.config.quorum.ballot();
        let dropped: Option<Path> = if ballot != at {
            Some(|p| &mut p.dropped_ballot)
        } else if self.catch_up_ballot() != Some(at) {
            Some(|p| &mut p.dropped_unsynced)
        } else if from == self.config.identity.replica
            || !self.config.identity.voters.contains(&from)
        {
            Some(|p| &mut p.dropped_sender)
        } else {
            None
        };
        if let Some(path) = dropped {
            *path(&mut self.catch_up.paths) += 1;
            self.rejections
                .push(FollowerRejection::CatchUpDropped { from, ballot });
            return Vec::new();
        }
        // A donor with nothing past where this replica asked from answers
        // with no command and its own frontier (#312 finding 3): positive
        // evidence that it has nothing more, where its silence before
        // could as well have been an ask or a page lost. It changes
        // nothing here -- not the chain, not the comparison after a boot,
        // which another donor may still answer -- and counts as an answer
        // only to this replica's latest ask: the caller's pacer reads the
        // count to end its probe.
        if entries.is_empty() && through <= after {
            if self.catch_up.asked_after == Some(after) {
                self.catch_up.paths.level += 1;
            } else {
                self.catch_up.paths.ignored_after += 1;
            }
            return Vec::new();
        }
        let executed = self.learner.executed_through();
        // A page that starts below the frontier, outside the comparison
        // after a boot: this replica executed past where it asked from
        // while the page was on its way, from what the leader's traffic
        // decided. What it carries past the frontier is taken; dropped
        // whole, as before, the chain of asks broke and waited for the
        // pacer, a second each time, which held a voter behind the
        // domain's rate under load (#98, 6799183006).
        let stale = self.catch_up.since_boot.from.is_none() && after < executed;
        // The answer to the ask made ahead (task-d25): it follows exactly
        // what is in hand, and is queued after it, outside the table.
        let ahead = self.catch_up.busy()
            && self.catch_up.since_boot.from.is_none()
            && self.catch_up.tail() == Some(after)
            && self.catch_up.asked_after == Some(after);
        let ignored: Option<Path> = if self.catch_up.busy() && !ahead {
            Some(|p| &mut p.ignored_busy)
        } else if self.halted.is_some() || self.diverged.is_some() {
            Some(|p| &mut p.ignored_stopped)
        } else if self.campaign.is_some() {
            Some(|p| &mut p.ignored_campaign)
        } else if after != self.catch_up.since_boot.from.unwrap_or(executed) && !stale && !ahead {
            Some(|p| &mut p.ignored_after)
        } else {
            None
        };
        if let Some(path) = ignored {
            *path(&mut self.catch_up.paths) += 1;
            if self.catch_up.busy() && self.catch_up.asked_after == Some(after) {
                // The answer to the latest ask, while a window is still in
                // hand: a late page of an earlier ask, taken and asking
                // nothing. Dropped here, nothing would ask again once that
                // window ran, and the chain would wait for the pacer. The
                // next ask goes out when the window has executed, from the
                // frontier, as one owed by this page.
                self.catch_up.continue_from.get_or_insert(from);
            }
            return Vec::new();
        }
        let offered = entries.len();
        let mut next = after;
        let mut taken = 0usize;
        // A page is bounded here as the donor bounds it, in commands and
        // in bytes unless it is one command, whatever the donor sent: what
        // is in hand is two pages at most, in both (task-d25 review). A
        // page cut at these bounds and nowhere else goes on as a full page
        // does, so a donor of a later build with a larger page is followed
        // at full pace rather than at the pacer's.
        let mut bytes = 0usize;
        let mut at_bound = false;
        let mut newest = None;
        for entry in entries {
            if taken == MAX_CATCH_UP_COMMANDS {
                at_bound = true;
                break;
            }
            let Ok(position) = next.checked_next() else {
                break;
            };
            if entry.position != position || !pulled_entry_is_whole(&entry) {
                break;
            }
            let len = entry.encoded_len();
            if taken > 0 && bytes.saturating_add(len) > MAX_CATCH_UP_BYTES {
                at_bound = true;
                break;
            }
            bytes = bytes.saturating_add(len);
            next = position;
            taken += 1;
            if position <= executed {
                self.compare_since_boot(from, ballot, &entry);
                if self.diverged.is_some() {
                    return Vec::new();
                }
                continue;
            }
            newest.get_or_insert(position);
            self.catch_up.queue.push_back((from, ballot, entry));
        }
        if newest.is_some() {
            self.catch_up.newest_page = newest;
        }
        if self.catch_up.since_boot.from.is_some() {
            if taken == 0 {
                // A donor that cannot show those rows any more, which
                // nothing asked again would change.
                self.catch_up.since_boot.done();
            } else if self.catch_up.since_boot.waiting() {
                // Something kept is past this page, or something expected
                // has not executed yet: the next ask goes on from where
                // this page stopped.
                self.catch_up.since_boot.from = Some(next);
            } else {
                self.catch_up.since_boot.done();
            }
        }
        if taken == 0 {
            self.catch_up.paths.empty += 1;
            return Vec::new();
        }
        if taken < offered {
            self.catch_up.paths.cut_short += 1;
        }
        self.catch_up.pages += 1;
        // A page taken whole that stops short of what the donor executed
        // -- it hit the command bound or the byte bound -- is followed by
        // the next ask as soon as it is executed: a replica thousands of
        // commands behind should not wait a timer's period per page.
        self.catch_up.continue_from =
            ((taken == offered || at_bound) && next < through).then_some(from);
        if self.catch_up.since_boot.from.is_some() && next < executed {
            // Executions this replica has made past the page are still to
            // be compared: asked for at once, as a full page's rest is.
            self.catch_up.continue_from = Some(from);
        }
        if stale {
            self.catch_up.paths.taken_stale += 1;
            // One ask a page: only the answer to the last ask goes on.
            // A late answer to an earlier one leaves the asking to the
            // page the last ask brings.
            if self.catch_up.asked_after != Some(after) {
                self.catch_up.paths.stale_unasked += 1;
                self.catch_up.continue_from = None;
            }
        }
        // The page answering this replica's own chain says whether more
        // is owed: open until a page reaches its donor's frontier (#226
        // review). A late answer to an earlier ask says nothing of it.
        //
        // What it is owed through is the furthest any donor said while
        // the chain was open, not this page's own donor's: a donor that is
        // itself behind answers a chain another donor left open with a
        // page that reaches its own frontier, short of what the first said
        // (#236 review).
        if !stale || self.catch_up.asked_after == Some(after) {
            let owed = match self.catch_up.owed_through {
                Some(said) if self.catch_up.chain_open => said.max(through),
                _ => through,
            };
            self.catch_up.chain_open = next < owed || self.catch_up.continue_from.is_some();
            self.catch_up.owed_through = Some(owed);
        }
        if ahead {
            self.catch_up.paths.taken_ahead += 1;
        }
        // Nothing to execute is a page of comparisons only, and asks again
        // from the frontier; otherwise its first window is installed, if
        // none is running, and the next page asked ahead of it.
        let mut effects = self.install_catch_up();
        effects.extend(self.continue_catch_up());
        effects
    }

    /// Compare a page's command at a position this replica executed since
    /// its boot with what it executed there (task-d25). A difference, or
    /// another command there, stops this replica as a pulled command's
    /// does.
    fn compare_since_boot(&mut self, donor: ReplicaId, ballot: Ballot, entry: &CatchUpEntry) {
        let expected = DonorExecution {
            donor,
            ballot,
            position: entry.position,
            revision: entry.revision,
            result_digest: entry.result_digest,
        };
        let Some((command, own)) = self.catch_up.since_boot.outcomes.remove(&entry.position) else {
            // Not an execution of a commit restored at boot: nothing a
            // window of an earlier boot could have left behind.
            return;
        };
        if command != entry.command
            || own.revision != expected.revision
            || own.result_digest != expected.result_digest
        {
            self.diverge(entry.command, expected, Some(own));
        }
    }

    /// Install the next window of pulled commands as decided commits, in
    /// one batch (task-d08, task-d25).
    ///
    /// Each command under the same rules as a Sync's COMMIT entry
    /// (task-d14): a record here committed or executed under other
    /// admission facts is a second decision and stops this replica; one
    /// below COMMIT under other facts is rebound to the donor's. The
    /// donor's decided dependencies replace whatever this replica had
    /// recorded -- an acceptance of its own, a placeholder -- so nothing
    /// is ever reported as committed with other dependencies than the
    /// decided ones. It is let into a full table: it is decided, and its
    /// turn has come.
    ///
    /// A command the donor keeps no decided record of is not installed:
    /// the page ends before it, and the next ask goes to another donor
    /// (seed 73, #185). Within an epoch every voter that executed a
    /// command holds its decided record, so one of them serves it. A
    /// donor serves no record for a command decided in another epoch, or
    /// at or below a restore's boundary (a shared checkpoint carries no
    /// node-private row), so no window runs one of those: a voter behind
    /// such a boundary needs a checkpoint (task-d32; task-d27 and
    /// task-d41 in the plan).
    ///
    /// The window is as many of the page's commands, from its head, as
    /// install cleanly in one batch: each is at the next position, is
    /// executed under dependencies executed here already or earlier in
    /// the window, and after the window's first names the command before
    /// it among them. That last is what makes a window a restart executes
    /// through the ordinary learner run in the donor's positions. A
    /// command that does not install cleanly ends the window and is dealt
    /// with as the first of the next, where what stops a page stops it.
    fn install_catch_up(&mut self) -> Vec<Effect> {
        if !self.catch_up.running.is_empty() || self.boot.is_none() {
            return Vec::new();
        }
        let mut batch: Option<(BarrierId, Vec<StoreUpdate>)> = None;
        let mut bytes = 0usize;
        // A window is at most one page, whatever is in hand: the table's
        // recovery reserve is sized for one (`RECOVERY_RESERVE_PARTS`).
        while self.catch_up.running.len() < MAX_CATCH_UP_COMMANDS
            && let Some((donor, ballot, entry)) = self.catch_up.queue.pop_front()
        {
            let first = self.catch_up.running.is_empty();
            if !first {
                bytes = bytes.saturating_add(entry.encoded_len());
                if bytes > MAX_CATCH_UP_BYTES {
                    self.catch_up.queue.push_front((donor, ballot, entry));
                    break;
                }
            } else {
                bytes = entry.encoded_len();
            }
            match self.install_pulled(donor, ballot, entry, &mut batch) {
                Pulled::Installed => {}
                Pulled::EndsWindow(entry) => {
                    self.catch_up.queue.push_front((donor, ballot, *entry));
                    break;
                }
                Pulled::Stopped => {
                    self.catch_up.queue.clear();
                    self.catch_up.continue_from = None;
                    // The page's rest is dropped, so the next ask starts
                    // no later than this replica's frontier. Left at the
                    // page's end, every ask after it started past the
                    // frontier, every page answered was stopped as stale,
                    // and the positions between were never asked for
                    // again (#213 review).
                    let executed = self.learner.executed_through();
                    let since_boot = &mut self.catch_up.since_boot;
                    if since_boot.from.is_some_and(|from| from > executed) {
                        since_boot.from = Some(executed);
                    }
                    break;
                }
            }
        }
        let Some((barrier, updates)) = batch else {
            return Vec::new();
        };
        let first = self.catch_up.running.front().expect("installed").command;
        self.pending.insert(barrier, Pending::Adoption(first));
        alloc::vec![Effect::Persist(PersistBatch {
            barrier,
            base: None,
            updates,
        })]
    }

    /// Write again, in one batch, the rows of the window in hand whose
    /// batch failed (`catch_up_reinstall`): each command's payload row,
    /// and its dependency row as the first installation wrote it, the
    /// record it is committed with here. Nothing is checked again: what
    /// the installation checked is in the table already, and a ballot
    /// activated since changes none of it.
    fn rewrite_window(&mut self) -> Vec<Effect> {
        if self.catch_up.running.is_empty() || self.diverged.is_some() {
            return Vec::new();
        }
        assert!(
            self.frame_batch.is_none(),
            "a barrier allocated while a proposal frame's batch is open"
        );
        let barrier = self.alloc.as_mut().expect("booted").allocate();
        let mut updates = Vec::new();
        let mut staged = Vec::new();
        for running in &self.catch_up.running {
            let command = running.command;
            let record = self
                .table
                .record(&command)
                .expect("committed until executed")
                .clone();
            // The row before the payload, as the installation writes them.
            updates.push(self.dependency_row(&command, &record));
            updates.extend(nothing_purge(&command, &record));
            if let Some(payload) = &running.entry.payload {
                updates.push(payload_write(&self.table, &command, payload).expect("bounded"));
            }
            staged.push((command, record));
        }
        for (command, record) in staged {
            self.ledger.stage(barrier, command, record);
        }
        for running in &mut self.catch_up.running {
            running.barrier = barrier;
        }
        let first = self.catch_up.running.front().expect("in hand").command;
        self.pending.insert(barrier, Pending::Adoption(first));
        alloc::vec![Effect::Persist(PersistBatch {
            barrier,
            base: None,
            updates,
        })]
    }

    /// Install one pulled command into the window `batch` is writing,
    /// allocating its barrier for the first (task-d25). What would stop a
    /// page ends the window instead, unless this is the window's first.
    fn install_pulled(
        &mut self,
        donor: ReplicaId,
        ballot: Ballot,
        entry: CatchUpEntry,
        batch: &mut Option<(BarrierId, Vec<StoreUpdate>)>,
    ) -> Pulled {
        let previous = self
            .catch_up
            .running
            .back()
            .map(|r| (r.command, r.donor.position));
        let ends = |entry: CatchUpEntry| Pulled::EndsWindow(alloc::boxed::Box::new(entry));
        if self.catch_up_ballot() != Some(ballot) {
            // The page was answered at a ballot this replica has left.
            return if previous.is_some() {
                ends(entry)
            } else {
                self.catch_up.paths.stopped_ballot += 1;
                Pulled::Stopped
            };
        }
        let command = entry.command;
        // A nothing (task-d121) has no payload: its decided record says it.
        let digest = entry.admission().expect("whole");
        let expected = DonorExecution {
            donor,
            ballot,
            position: entry.position,
            revision: entry.revision,
            result_digest: entry.result_digest,
        };
        let after = previous.map_or_else(|| self.learner.executed_through(), |(_, p)| p);
        if after.checked_next().ok() != Some(entry.position) {
            // This replica moved on by itself: the page is stale.
            return if previous.is_some() {
                ends(entry)
            } else {
                self.catch_up.paths.stopped_stale += 1;
                Pulled::Stopped
            };
        }
        if entry.decided.is_none() {
            // The donor kept no record of the command's decision. Within an
            // epoch every voter that executed it holds one, so the page ends
            // here and the next ask goes to another donor (seed 73, #185).
            // Installed with no dependencies of its own, the command ran at
            // the donor's position and left this voter's report: a vote the
            // voter had given it was gone from the selections that needed
            // it, and its place in the voter's order from the ones that
            // read a command missing from a report as executed before
            // everything the report holds (task-d33's `from_below`).
            //
            // Each of the two holds within an epoch but for one case, and
            // neither case is a window's. The first: a Sync's release
            // (`on_sync`) drops a vote unexecuted, and the selection that
            // released it read that vote. The second: a voter can accept a
            // Sync entry naming a command it never held (node 1 at seed
            // 147, #305); #305 covers it where another report holds the
            // command, and task-d119 is open for where none does.
            return if previous.is_some() {
                ends(entry)
            } else {
                self.catch_up.paths.stopped_undecided += 1;
                Pulled::Stopped
            };
        }
        if self.table.phase_of(&command) == Some(Phase::Executed) {
            if previous.is_some() {
                return ends(entry);
            }
            // Executed here already, so at a position before the one the
            // donor executed it at: the two executed the domain's commands
            // in different orders.
            self.diverge(command, expected, None);
            return Pulled::Stopped;
        }
        let held = self.table.record(&command).and_then(|r| r.payload);
        let committed = self.table.phase_of(&command) >= Some(Phase::Commit);
        if let Some(held) = held
            && held != digest
            && committed
        {
            if previous.is_some() {
                return ends(entry);
            }
            self.rejections
                .push(FollowerRejection::IncompatibleAdmission {
                    command,
                    held,
                    selected: digest,
                });
            self.halted = Some(command);
            return Pulled::Stopped;
        }
        let decided = entry.decided.as_ref().expect("refused above");
        let (deps, path) = (decided.deps.clone(), decided.path);
        let paths = Some(decided.paths.clone());
        // A command committed here already keeps the dependencies it was
        // committed with: a decision is not taken twice. Either way, what
        // it is executed under must be executed here already or earlier
        // in the window, and name the command before it in the window.
        let under = match self.table.record(&command) {
            Some(record) if committed => record.deps.clone(),
            _ => deps.clone(),
        };
        let window = &self.catch_up.running;
        let executable = under.iter().all(|d| {
            self.table.phase_of(d) == Some(Phase::Executed)
                || window.iter().any(|r| r.command == *d)
        }) && previous.is_none_or(|(before, _)| under.contains(&before));
        if !executable {
            if previous.is_some() {
                return ends(entry);
            }
            self.rejections
                .push(FollowerRejection::CatchUpNotInstalled(command));
            return Pulled::Stopped;
        }
        if is_nothing(&digest) {
            // Decided as nothing: it replaces what is held below COMMIT
            // under facts, payload and all, as a Sync's entry does, and
            // its batch deletes the payload row (task-d121).
            self.take_nothing(command);
        } else if let Some(held) = held
            && held != digest
        {
            self.table.rebind(&command, digest);
            self.served_payloads.remove(&command);
        }
        if self.table.phase_of(&command).is_none() {
            let keys = alloc::vec![crate::leader::CONSERVATIVE_KEY.to_vec()];
            let _ = self.table.initialize_installed(command, digest, keys);
        }
        let installed = committed
            || (self
                .table
                .adopt(command, deps, paths.as_deref(), path)
                .is_ok()
                && self.table.commit(command).is_ok());
        if !installed {
            if previous.is_some() {
                return ends(entry);
            }
            self.rejections
                .push(FollowerRejection::CatchUpNotInstalled(command));
            return Pulled::Stopped;
        }
        // Decided here now: nothing the leader or a Sync offers for it is
        // to be adopted over the decision.
        self.held.remove(&command);
        self.unkeep(&command);
        self.sync_pending.remove(&command);
        if let Some(payload) = &entry.payload {
            self.bindings.entry(payload.retry_key).or_insert(command);
            self.payloads.insert(command, payload.clone());
        }
        self.note_lacking(command);
        assert!(
            self.frame_batch.is_none(),
            "a barrier allocated while a proposal frame's batch is open"
        );
        let (barrier, updates) = batch
            .get_or_insert_with(|| (self.alloc.as_mut().expect("booted").allocate(), Vec::new()));
        let barrier = *barrier;
        let record = self.table.record(&command).expect("installed").clone();
        // The row before the payload: a store refuses a payload row put
        // while the command's latest row is a nothing (task-d121), and
        // facts pulled over a nothing held here replace it in this batch.
        updates.push(self.dependency_row(&command, &record));
        updates.extend(nothing_purge(&command, &record));
        if let Some(payload) = &entry.payload {
            updates.push(payload_write(&self.table, &command, payload).expect("bounded"));
        }
        self.ledger.stage(barrier, command, record);
        self.catch_up.running.push_back(Running {
            command,
            donor: expected,
            barrier,
            durable: false,
            entry,
        });
        Pulled::Installed
    }

    /// Drop the durable records and payloads of commands this replica
    /// keeps nothing else about ([`CommandTable::forgotten`]), once there
    /// are enough of them to be worth a pass (task-d05).
    ///
    /// Neither is reported or served for such a command any more, so
    /// keeping them made the memory of a long-running voter grow with its
    /// history. The sweep runs when the ledger has outgrown a multiple of
    /// the table, and the records added and the commands executed since
    /// the last sweep come to more than half of what it kept
    /// ([`DurableLedger::sweep_due`]). So it is amortized over the work
    /// that made it necessary, also at a voter behind, whose ledger holds
    /// more than that the table does not forget (task-d110).
    ///
    /// Each execution first drops the history of what the table has
    /// forgotten since, in the order it executed (task-d111's cut (d)):
    /// the entries of a few commands, not a walk of every map. In steady
    /// state that keeps the ledger under the sweep's threshold, so the
    /// sweep is a backstop, for what the queue let go unforgotten.
    fn forget_history(&mut self, executed: CommandId) {
        self.ledger.executed(executed);
        self.forget_in_order();
        #[cfg(debug_assertions)]
        if self.ledger.executions().is_multiple_of(FORGET_CHECK_EVERY) {
            self.check_forgetting();
        }
        let owed = self
            .ledger
            .owed_sweep()
            .is_some_and(|c| self.table.forgotten(c));
        if !owed
            && !self
                .ledger
                .sweep_due(self.config.capacity.saturating_mul(HISTORY_SWEEP))
        {
            return;
        }
        self.sweep_history();
    }

    /// Drop the history of the commands at the front of the forget queue
    /// that the table has forgotten (task-d111's cut (d)).
    fn forget_in_order(&mut self) {
        let table = &self.table;
        let gone = self.ledger.take_forgotten(
            |c| table.forgotten(c),
            FORGET_PER_EXECUTION,
            self.config.capacity.saturating_mul(HISTORY_SWEEP),
        );
        for c in gone {
            self.forget_one(c);
        }
    }

    /// Drop what this replica keeps about `command`, which the table has
    /// forgotten, from every map the sweep walks: what
    /// [`Follower::sweep_history`] does for it, and the indexes kept with
    /// those maps updated for it alone.
    fn forget_one(&mut self, command: CommandId) {
        if let Some(key) = self.ledger.forget(&command)
            && self.bindings.get(&key) == Some(&command)
        {
            self.bindings.remove(&key);
        }
        let payload = self.payloads.remove(&command);
        self.served_payloads.remove(&command);
        self.votes.remove(&command);
        self.answer_on_release.remove(&command);
        if let Some((seqnum, _)) = self.adopted.remove(&command) {
            self.adopted_lacking.remove(&command);
            self.frontier_ready.remove(&(seqnum, command));
        }
        if let Some(payload) = payload {
            if self.bindings.get(&payload.retry_key) == Some(&command) {
                self.bindings.remove(&payload.retry_key);
            }
            if self.held.contains_key(&command) && !self.kept.contains_key(&command) {
                self.held_lacking.insert(command);
            }
        }
        self.note_sync(command);
        // Held proposals waiting on a command forgotten here wait on
        // nothing that will move again: looked at again at the next
        // adoption, as the sweep's pruning would leave them.
        if let Some(waiting) = self.held_waiters.remove(&command) {
            let held = &self.held;
            self.held_check
                .extend(waiting.into_iter().filter(|c| held.contains_key(c)));
        }
    }

    /// Debug check of cut (d) against the sweep it replaces: every entry
    /// the sweep would drop now is of a command still in the forget queue,
    /// or one the queue let go unforgotten that no sweep has dropped yet,
    /// so that a sweep is still owed (#221 review). One left out of both
    /// would be left to the threshold's sweep alone.
    #[cfg(debug_assertions)]
    fn check_forgetting(&self) {
        let queued = self.ledger.forget_queued();
        let kept = |c: &CommandId| {
            !self.table.forgotten(c) || queued.contains(c) || self.ledger.sweep_owes(c)
        };
        let stray = [
            (
                "ledger",
                self.ledger.records().map(|(c, _)| *c).find(|c| !kept(c)),
            ),
            ("payloads", self.payloads.keys().copied().find(|c| !kept(c))),
            (
                "served payloads",
                self.served_payloads.iter().copied().find(|c| !kept(c)),
            ),
            ("votes", self.votes.keys().copied().find(|c| !kept(c))),
            ("adopted", self.adopted.keys().copied().find(|c| !kept(c))),
            (
                "bindings",
                self.bindings.values().copied().find(|c| !kept(c)),
            ),
        ]
        .into_iter()
        .find_map(|(map, c)| c.map(|c| (map, c)));
        debug_assert!(
            stray.is_none(),
            "a forgotten command's history was kept and is not in the forget queue: {stray:?}"
        );
        // The commit frontier's index names only adoptions `adopted`
        // holds, so forgetting bounds it as it bounds `adopted` (Codex on
        // #269).
        let unnamed = self
            .frontier_ready
            .iter()
            .find(|(seqnum, c)| !names_adoption(&self.adopted, *seqnum, c));
        debug_assert!(
            unnamed.is_none(),
            "the commit frontier's index names an adoption not held: {unnamed:?}"
        );
    }

    /// The sweep itself, whatever the ledger's size.
    fn sweep_history(&mut self) {
        #[cfg(test)]
        self.swept.set(
            self.swept.get()
                + (self.ledger.len()
                    + self.payloads.len()
                    + self.votes.len()
                    + self.adopted.len()
                    + self.bindings.len()) as u64,
        );
        let table = &self.table;
        self.ledger.retain(|c| !table.forgotten(c));
        self.payloads.retain(|c, _| !table.forgotten(c));
        self.served_payloads.retain(|c| !table.forgotten(c));
        self.votes.retain(|c, _| !table.forgotten(c));
        self.answer_on_release.retain(|c| table.record(c).is_some());
        // The adoption order of a forgotten command decides nothing more,
        // and kept without its payload it would read as a payload still
        // missing.
        self.adopted.retain(|c, _| !table.forgotten(c));
        let adopted = &self.adopted;
        self.frontier_ready
            .retain(|(seqnum, c)| names_adoption(adopted, *seqnum, c));
        // A retry of a forgotten command is refused from the table's
        // executed answer (`on_request`), so its binding is not needed for
        // that, and kept it grew with every key ever submitted -- at boot,
        // with every payload row there is (task-d26).
        self.bindings.retain(|_, c| !table.forgotten(c));
        let table = &self.table;
        self.adopted_lacking = lacking(self.adopted.keys(), &self.payloads, |c| {
            adopted_as_nothing(table, c)
        });
        let kept = &self.kept;
        let held = &self.held;
        self.held_lacking = lacking(
            self.held.keys().filter(|c| !kept.contains_key(c)),
            &self.payloads,
            |c| proposes_nothing(held, c),
        );
        self.note_sync_all();
        let held = &self.held;
        self.held_waiters.retain(|_, waiting| {
            waiting.retain(|c| held.contains_key(c));
            !waiting.is_empty()
        });
        self.ledger.swept();
    }

    /// Re-read whether `command` is adopted or held here with no
    /// payload, and whether it awaits a rebind, after `adopted`, `held`,
    /// `payloads` or its record's payload changed for it (task-d46).
    fn note_lacking(&mut self, command: CommandId) {
        let lacks = !self.payloads.contains_key(&command);
        if lacks
            && self.adopted.contains_key(&command)
            && !adopted_as_nothing(&self.table, &command)
        {
            self.adopted_lacking.insert(command);
        } else {
            self.adopted_lacking.remove(&command);
        }
        if lacks
            && self.held.contains_key(&command)
            && !self.kept.contains_key(&command)
            && !proposes_nothing(&self.held, &command)
        {
            self.held_lacking.insert(command);
        } else {
            self.held_lacking.remove(&command);
        }
        if self.awaits_rebind(&command) {
            self.rebinds.insert(command);
        } else {
            self.rebinds.remove(&command);
        }
        self.note_sync(command);
    }

    /// Re-read whether `command`, pending a Sync's installation, has no
    /// payload here or is held under other facts than the Sync named,
    /// after `sync_pending`, `payloads` or its record's payload changed
    /// for it (task-d109).
    fn note_sync(&mut self, command: CommandId) {
        let pending = self.sync_pending.contains_key(&command);
        if pending
            && !self.payloads.contains_key(&command)
            && !carries_nothing(&self.sync_pending, &command)
        {
            self.sync_lacking.insert(command);
        } else {
            self.sync_lacking.remove(&command);
        }
        if pending && self.awaits_named_facts(&command) {
            self.sync_refacts.insert(command);
        } else {
            self.sync_refacts.remove(&command);
        }
    }

    /// [`Follower::note_sync`] for every command pending a Sync's
    /// installation, after `sync_pending` or the named facts were
    /// replaced whole: a Sync's installation, or a sweep of `payloads`.
    fn note_sync_all(&mut self) {
        let pending = &self.sync_pending;
        self.sync_lacking = lacking(self.sync_pending.keys(), &self.payloads, |c| {
            carries_nothing(pending, c)
        });
        self.sync_refacts = self
            .sync_pending
            .keys()
            .filter(|c| self.awaits_named_facts(c))
            .copied()
            .collect();
    }

    /// The commands pending a Sync's installation that this replica lacks
    /// a payload for or holds under other facts than the selection names,
    /// read from the indexes `note_sync` keeps (task-d109), and from the
    /// campaign's selection while it is unbound.
    fn sync_missing(&self) -> impl Iterator<Item = &CommandId> {
        debug_assert_eq!(
            self.sync_lacking,
            lacking(self.sync_pending.keys(), &self.payloads, |c| {
                carries_nothing(&self.sync_pending, c)
            }),
            "the commands pending installation lacking a payload were not kept with the maps"
        );
        debug_assert!(
            self.sync_pending
                .keys()
                .filter(|c| self.awaits_named_facts(c))
                .all(|c| self.sync_refacts.contains(c)),
            "a command pending installation under other facts than the Sync named was not noted"
        );
        // A selection the campaign has not bound names facts of its own,
        // which come before the Sync's (`selected_admission`).
        let selected = self
            .campaign
            .as_ref()
            .filter(|c| c.binding().is_none() && !c.is_durable())
            .and_then(Campaign::decision)
            .into_iter()
            .flat_map(|d| d.entries.iter())
            .filter(|(c, e)| e.admission.is_some() && self.sync_pending.contains_key(c))
            .map(|(c, _)| c);
        self.sync_lacking.iter().chain(
            selected
                .chain(self.sync_refacts.iter())
                .filter(|c| self.sync_pending.contains_key(c) && self.awaits_selected_facts(c)),
        )
    }

    /// The held proposals whose payload this replica lacks or must
    /// rebind, read from the indexes `note_lacking` keeps (task-d46).
    fn held_missing(&self) -> impl Iterator<Item = &CommandId> {
        debug_assert_eq!(
            self.adopted_lacking,
            lacking(self.adopted.keys(), &self.payloads, |c| {
                adopted_as_nothing(&self.table, c)
            }),
            "the adopted commands lacking a payload were not kept with the maps"
        );
        debug_assert_eq!(
            self.held_lacking,
            lacking(
                self.held.keys().filter(|c| !self.kept.contains_key(c)),
                &self.payloads,
                |c| proposes_nothing(&self.held, c),
            ),
            "the held commands lacking a payload were not kept with the maps"
        );
        debug_assert!(
            self.kept.keys().all(|c| self.held.contains_key(c))
                && self.kept.len() == self.kept_order.len()
                && self.kept_bytes
                    == self
                        .kept
                        .values()
                        .map(|(_, p)| kept_relayed_size(p))
                        .sum::<usize>(),
            "a kept payload outlived its held proposal, or its count drifted"
        );
        debug_assert!(
            self.held
                .keys()
                .filter(|c| self.awaits_rebind(c))
                .all(|c| self.rebinds.contains(c)),
            "a held command awaiting a rebind was not noted"
        );
        self.held_lacking
            .iter()
            .chain(self.rebinds.iter().filter(|c| self.awaits_rebind(c)))
    }

    /// Commit what this replica has learned: what its votes decide
    /// ([`Learner::commit_learned`]) and what it adopted up to the
    /// leader's commit frontier ([`Follower::commit_through_leader`]),
    /// until neither commits more.
    ///
    /// Each entry of a proposal frame ends in a pass, and a pass walks
    /// every accepted command (`commit_learned`) and the durable
    /// adoptions at or below the leader's frontier
    /// (`commit_through_leader`). Within a frame, once the frame has
    /// made one full pass, a pass is made only if a command an entry has
    /// since given a vote or adopted is one it would commit now
    /// ([`Follower::learnable`]); otherwise it is passed over, as one
    /// that would commit nothing (lever 2, step 1). That holds because
    /// the full pass left no accepted command it could commit, and an
    /// entry changes what a pass reads only for those commands:
    /// - it adds the leader's proposal to its command's votes, and adopts
    ///   held proposals, at ACCEPT, with an adoption not yet durable;
    /// - it commits nothing, marks no adoption durable and moves no
    ///   frontier, so no other command's dependencies become committed,
    ///   and an adoption at ACCEPT doesn't let a dependent commit;
    /// - the rest it changes (holds, placeholders, payloads taken, paths)
    ///   is below ACCEPT or not read by a pass.
    ///
    /// So a pass passed over would have committed nothing, and every
    /// state the frame passes through is the one taking each entry with
    /// a full pass leaves.
    ///
    /// A step of storage events is taken the same way
    /// ([`Follower::step_storage`]): each event ends in a pass, and the
    /// common one, a vote or adoption batch made durable
    /// ([`Follower::storage_touches_only`]), changes what a pass reads
    /// only for the command whose adoption it marks durable or whose
    /// deferred vote it adds. Any other event makes its own pass and the
    /// next one full.
    ///
    /// Debug builds check each pass passed over against every accepted
    /// command.
    fn learn(&mut self) {
        if let Some(mut touched) = self.learn_touched.take()
            && !touched.iter().any(|c| self.learnable(c))
        {
            debug_assert!(
                !self.table.in_accept().iter().any(|c| self.learnable(c)),
                "a learning pass passed over would have committed"
            );
            if self.learn_scope == Some(LearnScope::Storage) {
                self.learn_passes.skipped_storage =
                    self.learn_passes.skipped_storage.saturating_add(1);
            } else {
                self.learn_passes.skipped = self.learn_passes.skipped.saturating_add(1);
            }
            touched.clear();
            self.learn_touched = Some(touched);
            return;
        }
        self.learn_passes.full = self.learn_passes.full.saturating_add(1);
        loop {
            let learned = self
                .learner
                .commit_learned(&mut self.table, |c| self.votes.get(c));
            if !self.commit_through_leader() && learned.is_empty() {
                break;
            }
        }
        if self.learn_scope.is_some() {
            self.learn_touched = Some(Vec::new());
        }
    }

    /// Whether a learning pass would commit `command` now, on its first
    /// walk: at ACCEPT, every dependency committed, and decided by its
    /// votes or adopted durably at or below the leader's commit frontier
    /// (lever 2, step 1).
    fn learnable(&self, command: &CommandId) -> bool {
        let Some(record) = self.table.record(command) else {
            return false;
        };
        if record.phase != Phase::Accept {
            return false;
        }
        let by_votes = self
            .votes
            .get(command)
            .is_some_and(|v| match self.learner.mode() {
                LearningMode::Full => v.learned_by().is_some(),
                LearningMode::SlowOnly => v.learned_slow_by().is_some(),
            });
        let by_frontier = self.leader_committed.is_some_and(|through| {
            matches!(self.adopted.get(command), Some((seqnum, true)) if *seqnum <= through)
        });
        (by_votes || by_frontier)
            && crate::phase::guard_commit(&record.deps, |d| self.table.phase_of(d)).is_ok()
    }

    /// Note that `command` was given a vote, adopted, or its adoption
    /// made durable, for the next learning pass of a frame or a step of
    /// storage events (see [`Follower::learn`]).
    fn touch_learning(&mut self, command: CommandId) {
        if let Some(touched) = self.learn_touched.as_mut() {
            touched.push(command);
        }
    }

    /// Commit what this replica adopted from the current ballot's leader
    /// up to the frontier that leader announced (task-d09). Returns
    /// whether anything was committed.
    ///
    /// Sound because the leader's commit is a decision under the
    /// crash-fault model, and an adoption here took the dependencies of
    /// that leader's proposal for that sequence number, which is the one
    /// its commit was over. Only a durable adoption counts, as only a
    /// durable adoption counts as this replica's vote. An adoption
    /// restored from before a restart has no sequence number of this
    /// ballot, so it waits for the re-sent proposal to be adopted again.
    /// Sequence order, because a dependency needs to be committed first
    /// and was proposed first.
    ///
    /// The candidates come from the durable adoptions by sequence number
    /// at or below the frontier (`frontier_ready`), not a walk of every
    /// accepted command (lever 2, step 1): the same commands, those at
    /// ACCEPT whose adoption is durable at or below the frontier, in the
    /// same order. An adoption with no sequence number of its ballot
    /// (`u64::MAX`, restored) is never at or below a frontier, so it isn't
    /// indexed. Debug builds check the candidates against the walk.
    fn commit_through_leader(&mut self) -> bool {
        let Some(through) = self.leader_committed else {
            return false;
        };
        let mut ready: Vec<(u64, CommandId)> = Vec::new();
        let mut dropped: Vec<(u64, CommandId)> = Vec::new();
        for &(seqnum, c) in self
            .frontier_ready
            .iter()
            .take_while(|(seqnum, _)| *seqnum <= through)
        {
            match (self.adopted.get(&c), self.table.phase_of(&c)) {
                (Some(&(s, true)), Some(phase)) if s == seqnum => match phase {
                    Phase::Accept => ready.push((seqnum, c)),
                    // Committed: a commit is final.
                    p if p > Phase::Accept => dropped.push((seqnum, c)),
                    // Below ACCEPT (demoted, released): it may be
                    // raised again under the same adoption.
                    _ => {}
                },
                // The table forgot it ahead of its history: the adoption
                // goes with that history, and the entry with it.
                _ => dropped.push((seqnum, c)),
            }
        }
        #[cfg(debug_assertions)]
        {
            let mut walked: Vec<(u64, CommandId)> = self
                .table
                .in_accept()
                .into_iter()
                .filter_map(|c| match self.adopted.get(&c) {
                    Some((seqnum, true)) if *seqnum <= through => Some((*seqnum, c)),
                    _ => None,
                })
                .collect();
            walked.sort_unstable();
            debug_assert_eq!(
                ready, walked,
                "the commit frontier's index and the walk it replaces"
            );
        }
        for key in &dropped {
            self.frontier_ready.remove(key);
        }
        let mut progressed = false;
        for key in ready {
            if self.table.commit_accepted(key.1) {
                self.frontier_ready.remove(&key);
                progressed = true;
            }
        }
        progressed
    }

    /// Whether `command` is one this replica can adopt next: a held
    /// proposal of this ballot, under the admission given, with every
    /// dependency at least ACCEPT here (task-d09).
    ///
    /// Such a command is let into a table full for new admission: into
    /// the recovery reserve, and one past the capacity (task-d71). The table fills with later commands while this replica
    /// is behind -- their payloads arrive by submission and transfer in no
    /// particular order -- and none of them can be adopted before the
    /// command whose turn it is.
    /// Refused, that command held every one of them for ever. Admitted,
    /// it is adopted at once, and its adoption is the vote the leader may
    /// be waiting for.
    ///
    /// Not only once the leader has committed it. The first version
    /// waited for the commit frontier, and with a majority of followers
    /// full that frontier never moved: the leader could not commit the
    /// command without their votes, and they would not adopt it until it
    /// had. In the five-node Jepsen run the whole domain stopped with no
    /// fault active, three followers refusing every proposal as
    /// backpressure. Admitting what can be adopted is what breaks that.
    ///
    /// Each command it admits is adopted at once and is the one execution
    /// needs next, so committing and executing it is what makes room for
    /// the next. One past the capacity, so a table recovery work filled
    /// still lets the next one in: the room is counted from the table, not
    /// remembered, so a restart that restores a full table changes nothing.
    /// Let in whenever its turn came, the chain of them was bounded only by
    /// the held proposals (`HELD_PROPOSAL_SLACK` tables' worth), and a
    /// follower behind under backpressure held more records than its
    /// capacity allows (protocol_sim row 3, five voters, seed 158; three
    /// voters, seed 800, across a restart).
    ///
    /// Only for the admission the proposal carries: a payload under other
    /// attested facts could not be adopted anyway.
    fn turn_has_come(
        &self,
        command: &CommandId,
        admission: coord_types::identity::Digest32,
    ) -> bool {
        self.held.get(command).is_some_and(|h| {
            h.proposal.admission == admission
                && crate::phase::guard_accept(&h.proposal.deps, |d| self.table.phase_of(d)).is_ok()
        })
    }

    /// The held proposals whose payload this replica lacks and whose turn
    /// has come -- every dependency adopted here, or within the leader's
    /// commit frontier -- in the leader's order (task-d09).
    fn due_payloads(&self) -> Vec<CommandId> {
        let through = self.leader_committed;
        let mut due: Vec<(u64, CommandId)> = self
            .held_missing()
            .filter_map(|c| self.held.get(c).map(|h| (c, h)))
            .filter(|(_, h)| {
                through.is_some_and(|t| h.proposal.seqnum.is_some_and(|s| s <= t))
                    || crate::phase::guard_accept(&h.proposal.deps, |d| self.table.phase_of(d))
                        .is_ok()
            })
            .filter_map(|(c, h)| h.proposal.seqnum.map(|s| (s, *c)))
            .collect();
        due.sort_unstable();
        due.dedup();
        due.into_iter().map(|(_, c)| c).collect()
    }

    /// Whether `command` is held under an admission other than the one
    /// its record was initialized under, and can still be rebound to the
    /// proposal's (task-d09).
    ///
    /// Every presentation of a command mints its own admission receipt,
    /// so a submitter that presents again after a lost link reaches the
    /// voters under facts the leader never saw, and a voter that took
    /// that presentation first holds the leader's proposal under facts it
    /// did not accept. Refused, that voter never adopted the command, and
    /// with the chain total, nothing after it. The proposal is kept, the
    /// leader's payload is asked for as missing, and `on_payload` rebinds
    /// the record to it while nothing has been accepted over it.
    ///
    /// Never for a proposal of a nothing (task-d121): it has no payload to
    /// fetch, and it replaces the record at adoption.
    fn awaits_rebind(&self, command: &CommandId) -> bool {
        self.held.get(command).is_some_and(|h| {
            !is_nothing(&h.proposal.admission)
                && self.table.record(command).is_some_and(|r| {
                    r.phase < Phase::Commit && r.payload.is_some_and(|p| p != h.proposal.admission)
                })
        })
    }

    /// The admission digest a selection names for `command` (task-d14):
    /// this replica's own before it binds it, or the synchronized one.
    fn selected_admission(&self, command: &CommandId) -> Option<Digest32> {
        self.campaign
            .as_ref()
            .filter(|c| c.binding().is_none() && !c.is_durable())
            .and_then(Campaign::decision)
            .and_then(|d| d.entries.get(command))
            .and_then(|e| e.admission)
            .or_else(|| self.named_facts.get(command).copied())
    }

    /// Whether this replica holds `command` below COMMIT under other facts
    /// than a selection names (task-d14). It fetches the payload under the
    /// named facts and rebinds before installing or binding the entry:
    /// what it accepted under its own facts was not decided, since a
    /// decision has one digest and the selection names it.
    fn awaits_selected_facts(&self, command: &CommandId) -> bool {
        // A nothing named is no facts to fetch: it replaces the record
        // (task-d121).
        let Some(selected) = self.selected_admission(command).filter(|d| !is_nothing(d)) else {
            return false;
        };
        self.table
            .record(command)
            .is_some_and(|r| r.phase < Phase::Commit && r.payload.is_some_and(|p| p != selected))
    }

    /// Whether this replica holds `command` below COMMIT under other facts
    /// than the last Sync it installed named (task-d14, task-d109): the
    /// part of [`Follower::awaits_selected_facts`] a selection the
    /// campaign has not bound does not override.
    fn awaits_named_facts(&self, command: &CommandId) -> bool {
        let Some(named) = self.named_facts.get(command).filter(|d| !is_nothing(d)) else {
            return false;
        };
        self.table
            .record(command)
            .is_some_and(|r| r.phase < Phase::Commit && r.payload.is_some_and(|p| p != *named))
    }

    /// The leader of the current ballot announced its commit frontier.
    fn on_committed(&mut self, from: ReplicaId, ballot: Ballot, through: u64) -> Vec<Effect> {
        if from != self.config.quorum.leader() || ballot != self.config.quorum.ballot() {
            return Vec::new();
        }
        if self.leader_committed.is_none_or(|known| through > known) {
            self.leader_committed = Some(through);
            self.learn();
        }
        self.ask_for_proposals(from)
    }

    /// Adoptions at ACCEPT whose sequence number in this ballot this
    /// replica does not know (task-d09).
    ///
    /// Restored from the rows after a restart: the row names no ballot,
    /// and a ballot numbers its proposals from zero, so nothing durable
    /// can say which of the leader's sequence numbers an adoption was.
    /// The frontier cannot commit them, and with the chain total nothing
    /// after them either.
    fn unsequenced_adoptions(&self) -> Vec<CommandId> {
        // In identity order, as the ordered map gave them.
        let mut unsequenced: Vec<CommandId> = self
            .adopted
            .iter()
            .filter(|(c, (seqnum, _))| {
                *seqnum == u64::MAX && self.table.phase_of(c) == Some(Phase::Accept)
            })
            .map(|(c, _)| *c)
            .collect();
        unsequenced.sort_unstable();
        unsequenced
    }

    /// Commands a pending entry of the Sync this replica follows waits
    /// on, which that Sync re-proposes and whose proposal this replica
    /// never took (task-d119).
    ///
    /// Seed 147's node 1 refused three of ballot 7's re-proposals under a
    /// promise to an older ballot (`FencedByPromise`), then installed
    /// ballot 7's Sync, whose entry `9d97` names one of them. The leader
    /// counted the voter's later adoptions and never sent it again, so
    /// the entry waited for ever, and a later campaign whose reports held
    /// no other copy found a dependency no report holds
    /// (`selection_gap`). The voter asks for them as it asks for its
    /// unsequenced adoptions: the leader answers with its durable
    /// proposals of the ballot, which this replica votes on now that it
    /// follows the ballot.
    fn sync_reproposals_lacking(&self) -> Vec<CommandId> {
        let ballot = self.config.quorum.ballot();
        let Some(selection) = self
            .synced_selection
            .as_ref()
            .filter(|d| d.ballot == ballot)
        else {
            return Vec::new();
        };
        self.sync_waiters
            .keys()
            .copied()
            .filter(|d| {
                selection.reproposed.contains(d)
                    && !self.held.contains_key(d)
                    && !self.adopted.contains_key(d)
                    && self.table.phase_of(d) < Some(Phase::Accept)
            })
            .collect()
    }

    /// Ask `leader` for its proposals of the adoptions this replica holds
    /// without a sequence number of the ballot (task-d09), and, while it
    /// may vote in the ballot, of the re-proposals a pending Sync entry
    /// waits on that it never took (task-d119).
    ///
    /// Paced by the frontier it answers, which the leader sends on its
    /// re-send timer, and bounded per ask, rotating through the set. The
    /// answer is taken as any duplicate proposal is: an adoption with
    /// nothing kept to acknowledge again is adopted again, this time with
    /// the sequence number, and the frontier commits it. A command the
    /// leader did not propose in this ballot gets no answer and waits for
    /// the next Sync, as before.
    fn ask_for_proposals(&mut self, leader: ReplicaId) -> Vec<Effect> {
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        let mut unsequenced = self.unsequenced_adoptions();
        // Only while it can vote on the answer: a voter that promised a
        // later ballot refuses every proposal of this one
        // (`FencedByPromise`), so it would ask on every frontier and
        // refuse every answer (#309 review).
        if self.may_vote() {
            unsequenced.extend(self.sync_reproposals_lacking());
        }
        if unsequenced.is_empty() {
            return Vec::new();
        }
        if unsequenced.len() > MAX_PROPOSAL_ASK {
            let start = self.proposal_cursor % unsequenced.len();
            self.proposal_cursor = start.wrapping_add(MAX_PROPOSAL_ASK);
            unsequenced.rotate_left(start);
            unsequenced.truncate(MAX_PROPOSAL_ASK);
        }
        let ballot = self.config.quorum.ballot();
        let context = self.ballots.context(boot, ballot, LocalJournalSeq::ZERO);
        let frame = ProtocolMessage::ProposalRequest {
            ballot,
            commands: unsequenced,
        }
        .encode();
        let Some(outbox) = self.outbox.as_mut() else {
            return Vec::new();
        };
        outbox.publish(PendingSend {
            context,
            requires: Vec::new(),
            to: PeerId {
                replica: leader,
                incarnation: ReplicaIncarnation::ZERO,
            },
            frame,
        });
        self.release()
    }

    /// Choose the learning predicates (full, or the forced slow path for
    /// comparison runs); carried across role changes and restarts.
    pub const fn set_learning(&mut self, mode: LearningMode) {
        self.learner.set_mode(mode);
    }

    /// The learning mode in effect.
    pub const fn learning(&self) -> LearningMode {
        self.learner.mode()
    }

    /// A fresh follower with nothing durable.
    pub fn new(config: FollowerConfig) -> Self {
        Self::recover(
            config,
            None,
            core::iter::empty(),
            core::iter::empty(),
            ExecutionPosition::ZERO,
        )
    }

    /// The command table.
    pub const fn table(&self) -> &CommandTable {
        &self.table
    }

    /// The promise state.
    pub const fn ballots(&self) -> &BallotState {
        &self.ballots
    }

    /// The selection of the ballot this replica is synchronized to, once
    /// its Sync row is journal-durable or was read back at a restart
    /// (task-d121, C1), whether or not a higher promise kept the ballot
    /// from being activated. It is ahead of the projection.
    pub fn synced_selection(&self) -> Option<&SyncDecision> {
        self.synced_selection
            .as_ref()
            .filter(|d| d.ballot == self.ballots.synced())
    }

    /// The stores every Sync whose row became durable here since the last
    /// call counted, with its ballot, in the order they became durable
    /// (task-d121, C1): a superseded Sync's included, which
    /// [`Follower::synced_selection`] never names. After a restart, every
    /// durable Sync row's, as the rows were read. Learning them is
    /// idempotent, so the order is not a rule.
    pub fn take_durable_counted(
        &mut self,
    ) -> Vec<(Ballot, BTreeMap<ReplicaId, crate::recovery::CountedStore>)> {
        core::mem::take(&mut self.durable_counted)
    }

    /// Proposals held for a payload or lagging dependencies.
    pub fn held(&self) -> &BTreeMap<CommandId, HeldProposal> {
        &self.held
    }

    /// Collected acknowledgements for a command.
    pub fn votes(&self, command: &CommandId) -> Option<&VoteSet> {
        self.votes.get(command)
    }

    /// Take the rejections recorded since the last call.
    pub fn take_rejections(&mut self) -> Vec<FollowerRejection> {
        core::mem::take(&mut self.rejections)
    }

    /// Sends still waiting for durability.
    pub fn pending_sends(&self) -> usize {
        self.outbox.as_ref().map_or(0, |o| o.held())
    }

    /// Whether this follower may still vote in the configured ballot: it
    /// votes in this epoch at all, has promised exactly that ballot, and
    /// no higher promise is in flight. A promise for a higher ballot is
    /// the recovery cut: nothing of the old ballot may be adopted or
    /// acknowledged after it starts, whichever row becomes durable first.
    /// A seal is the same cut for every ballot of the configuration, so a
    /// durable seal, or a seal row in flight, ends voting too (task-55).
    fn may_vote(&self) -> bool {
        self.halted.is_none()
            && !self.ballots.is_fenced()
            && self.config.identity.role == ReplicaRole::Voter
            && self.ballots.promised() == self.config.quorum.ballot()
            && self.ballots.in_flight().is_none()
    }

    /// Mark `command` as answered by its collector on the leader's
    /// release alone (task-d100, step A).
    pub fn mark_answer_on_release(&mut self, command: CommandId) {
        self.answer_on_release.insert(command);
    }

    /// Mark the command the next admitted request becomes as answered on
    /// the release alone, once this replica derives it (task-d100, step
    /// A). The voter calls this before stepping a marked submission, so
    /// the mark is in place for the proposal or acknowledgement that
    /// step leads to, and the command is derived only here (#204
    /// review). A request refused before its command is held marks
    /// nothing.
    pub fn mark_next_admitted(&mut self) {
        self.mark_next_admitted = true;
    }

    /// Mark the next admitted request as relayed to this voter alone as
    /// its ballot's leader (task-d102): a follower isn't, and says so.
    pub fn mark_next_relayed(&mut self) {
        self.mark_next_admitted = true;
        self.mark_next_relayed = true;
    }

    /// How many relayed proposals' payloads this replica took
    /// (task-d102): commands it learned from the proposal alone.
    pub const fn relayed_taken(&self) -> u64 {
        self.relayed_taken
    }

    /// Whether `command`'s collector answers it on the release alone.
    pub fn answers_on_release(&self, command: &CommandId) -> bool {
        self.answer_on_release.contains(command)
    }

    /// Drop `command`'s mark unless this replica's table holds it: the
    /// submission that marked it was refused before the command was
    /// initialized (#204 review). A later submission marks it again.
    pub fn keep_mark_if_held(&mut self, command: &CommandId) {
        if self.table.record(command).is_none() {
            self.answer_on_release.remove(command);
        }
    }

    /// Whether this replica may send fast acknowledgements in this ballot.
    fn in_fast_set(&self) -> bool {
        self.config
            .quorum
            .fast_eligible(&self.config.identity.replica)
    }

    /// Publish an acknowledgement that waits for `barrier` and for every
    /// batch still outstanding: the payload batch of this command and the
    /// acceptance batches of its prerequisites are all part of what the
    /// acknowledgement claims, so none of them may still be volatile when
    /// it leaves. (The outbox drops a send whose barrier fails.)
    fn publish_to_leader_and_frontend(
        &mut self,
        command: CommandId,
        barrier: BarrierId,
        message: ProtocolMessage,
    ) {
        let Some(boot) = self.boot else {
            return;
        };
        let ballot = self.config.quorum.ballot();
        let context = self.ballots.context(boot, ballot, LocalJournalSeq::ZERO);
        let mut requires: Vec<BarrierId> = self.pending.keys().copied().collect();
        if !requires.contains(&barrier) {
            requires.push(barrier);
        }
        // The batch writing the command's payload row, which need not be
        // a vote's (task-d90): a payload sent for a record already
        // initialized is written in a batch of its own.
        for b in self.payload_row(&command).unwrap_or_default() {
            if !requires.contains(&b) {
                requires.push(b);
            }
        }
        let frame = message.encode();
        let leader = self.config.quorum.leader();
        let outbox = self.outbox.as_mut().expect("booted");
        // The leader counts it; no other voter does (task-d74). A
        // follower learns from the leader's commit frontier, which the
        // leader announces in the step that moves it, so a copy to every
        // other voter was a message per voter a command that nothing
        // decided on.
        if leader != self.config.identity.replica {
            outbox.publish(PendingSend {
                context,
                requires: requires.clone(),
                to: PeerId {
                    replica: leader,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                frame: frame.clone(),
            });
        }
        // A command answered on the leader's release alone (task-d100,
        // step A): its collector counts nothing, so nothing goes to the
        // frontend, and nothing is kept to offer it again.
        if self.answer_on_release.contains(&command) {
            return;
        }
        outbox.publish(PendingSend {
            context,
            requires: requires.clone(),
            to: self.config.frontend,
            frame: frame.clone(),
        });
        // The frontend's copy is the one a submission can ask for again:
        // it is the one that may have been held and let go before the
        // submitter was known (task-c02).
        self.replay.retain(
            command,
            crate::replay::RetainedEvidence {
                barrier,
                ballot,
                context,
                requires,
                frame,
            },
            &self.table,
        );
    }

    /// Offer the submitter the evidence this replica already published
    /// for `command`, because a submission naming it arrived again.
    ///
    /// The ordinary way a submission arrives after this replica has
    /// acknowledged the command: the acknowledgement went to a frontend
    /// that did not yet know which collector had asked, and that frontend
    /// has stopped holding it. The collector is one voter short; the
    /// command, ordered and perhaps executed, is unaffected. So the same
    /// acknowledgement -- the bytes that were published, under the
    /// context they were published in, requiring the barriers they
    /// required -- is published again, to the frontend only, through the
    /// same outbox. The boot fence, the durable prerequisites and the
    /// promise are checked at release exactly as they were the first
    /// time, and the release is driven here so there is no gap between
    /// the publication and the check.
    fn repair_evidence(&mut self, command: CommandId) -> Vec<Effect> {
        let why = if !self.may_vote() {
            crate::replay::ReplayRefusal::Fenced
        } else {
            let Some(outbox) = self.outbox.as_mut() else {
                self.rejections.push(FollowerRejection::ReplayRefused {
                    command,
                    why: crate::replay::ReplayRefusal::Fenced,
                });
                return Vec::new();
            };
            match self.replay.plan(
                command,
                outbox,
                self.config.quorum.ballot(),
                self.config.frontend,
                &self.table,
            ) {
                Ok(sends) => {
                    for send in sends {
                        outbox.publish(send);
                    }
                    return self.release();
                }
                Err(why) => why,
            }
        };
        self.rejections
            .push(FollowerRejection::ReplayRefused { command, why });
        Vec::new()
    }

    /// Tell the frontend that submitted `command` why this replica did
    /// nothing with it (task-d22): a refusal that produced no effect left
    /// the collector's entry pending for good. Not durable, and not
    /// needed to be: a collector that misses it solicits again.
    fn refuse(&mut self, command: CommandId, refusal: SubmissionRefusal) -> Vec<Effect> {
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        let ballot = self.config.quorum.ballot();
        let context = self
            .ballots
            .context(boot, self.ballots.promised(), LocalJournalSeq::ZERO);
        let frame = ProtocolMessage::Refused {
            ballot,
            command,
            refusal,
        }
        .encode();
        if let Some(outbox) = self.outbox.as_mut() {
            outbox.publish(PendingSend {
                context,
                requires: Vec::new(),
                to: self.config.frontend,
                frame,
            });
        }
        self.release()
    }

    /// How often `command`'s evidence has been published again this boot
    /// (diagnostic).
    pub fn evidence_repairs(&self, command: &CommandId) -> u32 {
        self.replay.repairs_of(command)
    }

    fn on_admitted(&mut self, frame: &[u8], admission: AdmissionFacts) -> Vec<Effect> {
        let effects = if core::mem::take(&mut self.mark_next_relayed) {
            // Relayed to this voter as the leader, which it isn't
            // (task-d102): its collector re-routes at once. Nothing is
            // held, so nothing stays marked.
            // The command is named, so the voter knows which collector
            // the refusal is owed to.
            self.admitted = crate::leader::relayed_command(frame);
            match self.admitted {
                Some(command) if self.boot.is_some() => {
                    self.refuse(command, SubmissionRefusal::NotLeading)
                }
                _ => Vec::new(),
            }
        } else {
            self.admit(frame, admission)
        };
        if core::mem::take(&mut self.mark_next_admitted)
            && let Some(command) = self.admitted
        {
            self.keep_mark_if_held(&command);
        }
        effects
    }

    fn admit(&mut self, frame: &[u8], admission: AdmissionFacts) -> Vec<Effect> {
        self.admitted = None;
        if self.boot.is_none() {
            return Vec::new();
        }
        if let Some(transition) = self.ballots.seal_held() {
            self.rejections
                .push(FollowerRejection::Sealed { transition });
            return Vec::new();
        }
        if !self.may_vote() {
            self.rejections.push(FollowerRejection::FencedByPromise {
                promised: self.ballots.promised(),
            });
            return Vec::new();
        }
        let request = match decode_stream(frame).as_deref() {
            Ok([MessageV1::Request(r)]) => r.clone(),
            _ => {
                self.rejections.push(FollowerRejection::MalformedRequest);
                return Vec::new();
            }
        };
        self.on_request(
            request.retry_key,
            request.logical.as_slice().to_vec(),
            Some(admission),
            request.ack_through,
        )
    }

    /// Whether an admitted request reaches the derivation of its command
    /// here: the checks [`Follower::on_admitted`] makes before it decodes.
    pub fn takes_admission(&self) -> bool {
        self.boot.is_some() && self.ballots.seal_held().is_none() && self.may_vote()
    }

    /// The command the last admitted request became, if it was derived.
    pub const fn admitted(&self) -> Option<CommandId> {
        self.admitted
    }

    /// A canonical request reached this replica (from the frontend, or as
    /// a transferred payload): initialize, persist, vote.
    fn on_request(
        &mut self,
        retry_key: RetryKey,
        logical: Vec<u8>,
        admission: Option<AdmissionFacts>,
        ack_through: u64,
    ) -> Vec<Effect> {
        let Ok((request, rest)) =
            postcard::take_from_bytes::<coord_types::logical_v1::LogicalRequest>(&logical)
        else {
            self.rejections.push(FollowerRejection::MalformedRequest);
            return Vec::new();
        };
        if !rest.is_empty() {
            self.rejections.push(FollowerRejection::MalformedRequest);
            return Vec::new();
        }
        // The bytes are taken only as the canonical encoding of the request
        // they decode to, as the frontend and the leader's `propose` take
        // them (`RequestV1::logical`). A decode alone takes more: a varint
        // written long decodes to the same request. The payload is held as
        // these bytes, and relayed as them if this replica leads, and a
        // follower takes relayed bytes only as the digest of the encoding
        // its command names (`take_relayed_payload`).
        if request.canonical_bytes().ok().as_deref() != Some(logical.as_slice()) {
            self.rejections.push(FollowerRejection::MalformedRequest);
            return Vec::new();
        }
        let command = CommandId::from_canonical(&retry_key, &logical);
        self.admitted = Some(command);
        if self.mark_next_admitted {
            self.answer_on_release.insert(command);
        }
        let payload = PayloadRecordV1 {
            retry_key,
            logical,
            admission,
            ack_through,
        };
        // A nothing (task-d121, #325). Decided, the submission is refused
        // as `DecidedNothing`, which its collector takes as definite.
        // Below COMMIT it is neither refused nor admitted: a later ballot
        // can still recover the payload and commit the command. Its
        // origin is remembered as a duplicate's is (task-d100), the
        // answer is the command's release, and the payload isn't taken.
        if self.table.decided_nothing(&command) {
            self.rejections
                .push(FollowerRejection::DecidedNothing(command));
            return self.refuse(command, SubmissionRefusal::DecidedNothing);
        }
        if self.table.undecided_nothing(&command) {
            self.rejections
                .push(FollowerRejection::HeldOverNothing(command));
            return Vec::new();
        }
        match self.bindings.get(&retry_key) {
            Some(bound) if *bound != command => {
                let bound = *bound;
                self.rejections
                    .push(FollowerRejection::RequestIdentityConflict { retry_key, bound });
                // Said only once the binding is durable: one a crash could
                // still undo is no answer about the key.
                if self.served_payloads.contains(&bound) {
                    return self.refuse(command, SubmissionRefusal::OtherCommand { bound });
                }
                return Vec::new();
            }
            // The same identity again. Whether it is the same *request*
            // is decided by everything that travelled beside the identity
            // -- the attested admission and the acknowledged floor --
            // against what this replica accepted the command under. Only
            // an exact match is a duplicate, and a duplicate is not
            // nothing: the submitter presenting it may never have
            // received what this replica already said about the command.
            Some(_) => {
                let accepted = self
                    .payloads
                    .get(&command)
                    .map(PayloadRecordV1::admission_digest);
                return match accepted {
                    Some(accepted) if accepted == payload.admission_digest() => {
                        self.rejections.push(FollowerRejection::Duplicate(command));
                        self.repair_evidence(command)
                    }
                    Some(accepted) => {
                        self.rejections
                            .push(FollowerRejection::RequestFactsConflict { command, accepted });
                        self.refuse(command, SubmissionRefusal::OtherFacts { accepted })
                    }
                    // Bound but no payload row to compare against: nothing
                    // here can vouch for the facts, so nothing is replayed
                    // and nothing is re-initialized over the binding. The
                    // command went to history, and what it did is in the
                    // durable record.
                    None => {
                        self.rejections.push(FollowerRejection::Duplicate(command));
                        self.refuse(command, SubmissionRefusal::Forgotten)
                    }
                };
            }
            None => {}
        }
        // Executed and retired: forgotten, its binding with it (task-d26),
        // or inside the window with its key left unbound by a restart that
        // found two executed presentations under it (task-d33). The same
        // answer as a bound command whose payload went to history; the
        // table holds no record, so initializing would take it as new.
        if self.table.retired(&command) {
            self.rejections.push(FollowerRejection::Duplicate(command));
            return self.refuse(command, SubmissionRefusal::Forgotten);
        }
        // Atomic initialization; the placeholder of an early proposal (if
        // any) becomes the record in this same transition. What is bound
        // beside the identity is the admission: a second presentation of
        // this command under different attested facts conflicts here
        // instead of quietly replacing what this replica accepted.
        let keys = alloc::vec![crate::leader::CONSERVATIVE_KEY.to_vec()];
        // A command a Sync selected enters a full table as a pulled one
        // does (task-d24): it finishes admitted work. So does one this
        // replica's own campaign selected and is fetching before it binds
        // (task-d33): refused, the campaign waits for it for ever, and a
        // domain whose voters all hold full tables elects no one.
        let recovering = self.sync_pending.contains_key(&command)
            || self.campaign.as_ref().is_some_and(|c| {
                c.binding().is_none()
                    && !c.is_durable()
                    && c.decision().is_some_and(|d| {
                        d.entries.contains_key(&command) || d.reproposed.contains(&command)
                    })
            });
        let digest = payload.admission_digest();
        let initialized = if recovering {
            self.table.initialize_beyond_capacity(command, digest, keys)
        } else if self.turn_has_come(&command, digest) {
            // The new leader's re-proposal of a command its synchronized
            // selection names is recovery work, bounded by that Sync, and
            // goes past the capacity as the Sync's entries do (task-d71):
            // let in one at a time, a domain whose re-proposals were
            // decided and not yet executed stopped adopting them.
            let synced = self.ballots.synced();
            let reproposed = self
                .synced_selection
                .as_ref()
                .filter(|d| d.ballot == synced)
                .is_some_and(|d| {
                    d.entries.contains_key(&command) || d.reproposed.contains(&command)
                });
            if reproposed {
                self.table.initialize_beyond_capacity(command, digest, keys)
            } else {
                self.table.initialize_in_reserve(command, digest, keys)
            }
        } else {
            self.table.initialize(command, digest, keys)
        };
        let init = match initialized {
            Ok(i) => {
                if let Some(c) = self.campaign.as_mut() {
                    c.supply_moved();
                }
                i
            }
            Err(InitError::Backpressure) => {
                // No room for this command -- and returning here would
                // also skip `advance_pending`, which is what adopts the
                // records whose turn has come and so what makes room. A
                // replica that stopped adopting while its table was full
                // would keep it full, and the submitter's retry would
                // meet the same refusal for ever.
                self.rejections.push(FollowerRejection::Backpressure);
                return self.advance_pending();
            }
            // Initialized, but the retry key was not bound: the record
            // exists without a payload row this replica can name (an
            // earlier boot's rows, or a transferred payload whose binding
            // was not kept). The table compared the digest, so
            // `AlreadyInitialized` is an exact duplicate and
            // `PayloadConflict` is not.
            Err(InitError::AlreadyInitialized) => {
                self.bindings.insert(retry_key, command);
                if !self.payloads.contains_key(&command) {
                    self.ledger.bound_bare(command, retry_key);
                }
                self.rejections.push(FollowerRejection::Duplicate(command));
                return self.repair_evidence(command);
            }
            Err(InitError::PayloadConflict) => {
                self.rejections
                    .push(FollowerRejection::PayloadConflict(command));
                return match self.table.record(&command).and_then(|r| r.payload) {
                    Some(accepted) => {
                        self.refuse(command, SubmissionRefusal::OtherFacts { accepted })
                    }
                    None => Vec::new(),
                };
            }
        };
        self.bindings.insert(retry_key, command);
        self.payloads.insert(command, payload.clone());
        self.note_lacking(command);
        // The leader's proposal came first, under other attested facts:
        // held, and waiting for the leader's payload (`awaits_rebind`).
        if self.awaits_rebind(&command) {
            self.rejections.push(FollowerRejection::AdmissionConflict {
                command,
                accepted: init.payload,
            });
        }
        // No fast vote, no path evidence (task-d74): a payload recorded
        // while this replica may not vote -- after a higher promise, or
        // before its ballot is active -- is reported under its synchronized
        // ballot like any record, and kept with its path it read as a
        // fast-set member's pre-acceptance in that ballot.
        if !(self.in_fast_set() && self.may_vote()) {
            self.table.demote(&command);
        }
        let record = self
            .table
            .record(&command)
            .expect("just initialized")
            .clone();
        let row = self.dependency_row(&command, &record);
        let barrier = self.allocate();
        // The row first (task-d121), as a rebind writes them.
        let mut updates = alloc::vec![
            row,
            payload_write(&self.table, &command, &payload).expect("bounded")
        ];
        self.carry_unwritten(barrier, command, &record.deps, &mut updates);
        let mut effects = alloc::vec![Effect::Persist(PersistBatch {
            barrier,
            base: None,
            updates,
        })];
        self.pending.insert(barrier, Pending::Vote(command));
        self.ledger.stage(barrier, command, record);
        self.durable_payloads.push(barrier, command);
        // Own vote joins whatever evidence (a held proposal) already
        // arrived for this command; it never replaces it.
        self.votes
            .entry(command)
            .or_insert_with(|| VoteSet::new(self.config.quorum.clone(), command));
        // A payload can still arrive after a higher promise: fetched for a
        // held proposal or for a campaign's selection. It is recorded, so
        // the command can be installed or executed later, and it is not
        // acknowledged: an acknowledgement in the ballot this replica
        // promised away is an acceptance the candidate's selection cannot
        // see (task-d12). Admission itself is fenced in `on_admitted`.
        if self.in_fast_set() && self.may_vote() {
            self.fast_counts.acks += 1;
            let ack = FastAck {
                replica: self.config.identity.replica,
                ballot: self.config.quorum.ballot(),
                command,
                deps: init.deps.clone(),
                paths: init.paths.clone(),
                path: init.path,
                admission: init.payload,
                seqnum: None,
            };
            // Counted once the payload and dependency rows are durable.
            self.deferred.insert(
                barrier,
                DeferredVote {
                    command,
                    vote: Vote::Fast(ack.clone()),
                },
            );
            self.publish_to_leader_and_frontend(command, barrier, ProtocolMessage::FastAck(ack));
        }
        // A proposal (or Sync entry) that arrived before the payload can now
        // be adopted (once its dependencies allow it).
        effects.extend(self.advance_sync());
        effects.extend(self.advance_pending());
        effects
    }

    /// A proposal that carries its command's payload (task-d102,
    /// task-d100's step B): the collector relayed the submission to the
    /// leader alone, so this replica learns the command here.
    ///
    /// The payload is checked against the proposal -- the identity it
    /// rehashes to and the admission it carries -- and taken as a
    /// submission's would be, under the same bound, except that nothing
    /// is pre-accepted, written or acknowledged for it: the record is
    /// initialized outside this replica's suffix
    /// ([`CommandTable::initialize_relayed`]), and the proposal is then
    /// handled as any, so its adoption writes the payload row with the
    /// dependency row in one batch (`advance_pending`) and the one
    /// acknowledgement, a slow one, goes to the leader alone. The
    /// collector answers the command on the leader's release, as in
    /// step A. Anything this replica would not take -- a proposal it
    /// refuses, a payload that does not match, a command it already
    /// knows or has bound to another presentation -- leaves the payload
    /// aside, and the proposal goes the way a proposal without one goes,
    /// fetching the payload if it is missing.
    fn on_relayed_proposal(
        &mut self,
        from: ReplicaId,
        proposal: FastAck,
        payload: PayloadRecordV1,
    ) -> Vec<Effect> {
        let takes = self.boot.is_some()
            && self.ballots.seal_held().is_none()
            && self.may_vote()
            && from == self.config.quorum.leader()
            && proposal.replica == from
            && proposal.ballot == self.config.quorum.ballot()
            && proposal.seqnum.is_some();
        let command = proposal.command;
        let seqnum = proposal.seqnum.unwrap_or(u64::MAX);
        let held = self.held.contains_key(&command);
        // Facts proposed over a nothing held below COMMIT (task-d121): the
        // proposal is held for its payload, and the payload this copy
        // brought is that payload. `take_relayed_payload` finds the
        // command known and leaves it to the proposal path, so it rebinds
        // below, as a `PayloadResponse` has it rebind. Dropped, it was
        // asked for again (Astra on #327).
        let over_nothing = (takes
            && !is_nothing(&proposal.admission)
            && self.table.phase_of(&command) < Some(Phase::Commit)
            && holds_nothing(&self.table, &command)
            && !self.payloads.contains_key(&command))
        .then(|| payload.clone());
        let mut known = false;
        let mut kept = None;
        let took = if takes {
            match self.take_relayed_payload(&proposal, payload, false) {
                Relayed::Took => {
                    self.relayed_taken = self.relayed_taken.saturating_add(1);
                    true
                }
                Relayed::Known => {
                    self.relayed_known = self.relayed_known.saturating_add(1);
                    known = true;
                    false
                }
                Relayed::Mismatch => {
                    self.relayed_not_taken = self.relayed_not_taken.saturating_add(1);
                    false
                }
                Relayed::NoRoom(payload) => {
                    self.rejections.push(FollowerRejection::Backpressure);
                    kept = Some(*payload);
                    false
                }
            }
        } else {
            self.relayed_not_taken = self.relayed_not_taken.saturating_add(1);
            false
        };
        // A proposal held for want of its payload, whose payload this copy
        // brought: the hold is examined at once, as a `PayloadResponse`
        // has it examined. Left, it waited on itself for ever (task-d102's
        // frames sweep, row 1 at 3 voters, seed 11). Not through
        // `on_proposal`, whose every check `takes` has made: there this
        // copy is a duplicate of one held whose blocker it just cleared,
        // and would be reported as a missed wake-up (Astra on #416).
        let mut effects = if took && held {
            self.advance_pending()
        } else {
            self.on_proposal(from, proposal)
        };
        // No room for the command: the proposal is held, and the payload
        // it brought is kept with it rather than asked for again (the
        // follower trap on #185).
        if let Some(payload) = kept {
            self.keep_relayed(command, seqnum, payload);
        }
        if let Some(payload) = over_nothing.filter(|_| known) {
            effects.extend(self.on_payload(command, payload));
        }
        effects
    }

    /// Initialize the command a relayed proposal names from the payload
    /// it carries, where this replica would take it (see
    /// `on_relayed_proposal`), or a payload kept for want of room
    /// (`take_kept`). The caller counts what became of it. `checked`: the
    /// payload's identity was found to be its command's when it was kept,
    /// so it is not hashed again at each retry; its admission is still
    /// compared with the proposal held now.
    fn take_relayed_payload(
        &mut self,
        proposal: &FastAck,
        payload: PayloadRecordV1,
        checked: bool,
    ) -> Relayed {
        let command = proposal.command;
        // The payload's identity is the digest of its retry key and its
        // logical bytes as they came, not of a decode encoded again (cost
        // pass row 16). Every command's identity is derived from bytes
        // checked to be a valid request's canonical encoding where it was
        // derived (`RequestV1::logical`, `CommandId::derive`). So, under
        // the digest's collision resistance, bytes that hash to this
        // proposal's command are those bytes, and a decode here would
        // find nothing more. Bytes that aren't canonical never match.
        let identity = if checked {
            command
        } else {
            CommandId::from_canonical(&payload.retry_key, &payload.logical)
        };
        debug_assert!(
            checked
                || identity != command
                || postcard::from_bytes::<coord_types::logical_v1::LogicalRequest>(
                    &payload.logical
                )
                .ok()
                .and_then(|r| CommandId::derive(&payload.retry_key, &r).ok())
                    == Some(command),
            "a relayed payload that hashes to its command decodes to it"
        );
        if identity != command || payload.admission_digest() != proposal.admission {
            self.rejections
                .push(FollowerRejection::PayloadIdentityMismatch(command));
            return Relayed::Mismatch;
        }
        // Known here already, in any form: the proposal path decides.
        if self.table.is_initialized(&command)
            || self.table.retired(&command)
            || self.table.phase_of(&command) == Some(Phase::Executed)
            || self.payloads.contains_key(&command)
            || self.bindings.contains_key(&payload.retry_key)
            || (self.sync_barrier.is_some() && self.sync_released.contains(&command))
            || self
                .selected_admission(&command)
                .is_some_and(|d| d != proposal.admission)
        {
            return Relayed::Known;
        }
        let recovering = self.sync_pending.contains_key(&command)
            || self.campaign.as_ref().is_some_and(|c| {
                c.binding().is_none()
                    && !c.is_durable()
                    && c.decision().is_some_and(|d| {
                        d.entries.contains_key(&command) || d.reproposed.contains(&command)
                    })
            });
        // The room a submission's initialization takes (`on_request`):
        // a command whose dependencies are all adopted here has its turn,
        // and the proposal is what would be held for it.
        let room = if recovering {
            RelayRoom::Unbounded
        } else if crate::phase::guard_accept(&proposal.deps, |d| self.table.phase_of(d)).is_ok() {
            RelayRoom::Reserve
        } else {
            RelayRoom::Admission
        };
        let keys = alloc::vec![crate::leader::CONSERVATIVE_KEY.to_vec()];
        if self
            .table
            .initialize_relayed(command, proposal.admission, keys, room)
            .is_err()
        {
            // No room: the proposal is held, and the payload is handed
            // back to be kept with it (`keep_relayed`).
            return Relayed::NoRoom(alloc::boxed::Box::new(payload));
        }
        if let Some(c) = self.campaign.as_mut() {
            c.supply_moved();
        }
        // Never pre-accepted here, so no path evidence is kept for it.
        self.table.demote(&command);
        self.bindings.insert(payload.retry_key, command);
        self.payloads.insert(command, payload);
        self.answer_on_release.insert(command);
        // A copy kept from an earlier relay of it is not wanted now.
        self.unkeep(&command);
        self.note_lacking(command);
        Relayed::Took
    }

    /// Keep `payload` beside its held proposal, for whose command the
    /// table had no room (the follower trap on #185), under the bound
    /// ([`MAX_KEPT_RELAYED_BYTES`]). A payload past the bound, or of a
    /// proposal not held, is left, and fetched as any held proposal's is.
    fn keep_relayed(&mut self, command: CommandId, seqnum: u64, payload: PayloadRecordV1) {
        if self.kept.contains_key(&command) {
            // Sent again (task-d07) while the first copy is kept.
            self.relayed_known = self.relayed_known.saturating_add(1);
            return;
        }
        let size = kept_relayed_size(&payload);
        if !self.held.contains_key(&command)
            || self.payloads.contains_key(&command)
            || self.kept_bytes.saturating_add(size) > self.kept_bound
        {
            self.relayed_not_taken = self.relayed_not_taken.saturating_add(1);
            return;
        }
        self.kept_bytes += size;
        self.kept_order.insert((seqnum, command));
        self.kept.insert(command, (seqnum, payload));
        self.relayed_kept = self.relayed_kept.saturating_add(1);
        self.note_lacking(command);
    }

    /// Drop the payload kept for `command`, if any: taken, or its held
    /// proposal is gone. The caller notes what the command lacks.
    fn unkeep(&mut self, command: &CommandId) {
        if let Some((seqnum, payload)) = self.kept.remove(command) {
            self.kept_order.remove(&(seqnum, *command));
            self.kept_bytes -= kept_relayed_size(&payload);
        }
    }

    /// Take the kept payloads the table has room for now (the follower
    /// trap on #185), in the leader's order, as a relayed payload is taken
    /// on arrival, and stop at the first it has no room for: the ones
    /// after it are ordered after it. Each one taken is examined by the
    /// next `advance_pending`, which adopts it once its turn comes, and
    /// the next one's turn comes with that adoption. Returns whether any
    /// was taken.
    ///
    /// Kept payloads are never asked for, so each is taken here or
    /// dropped with its proposal. The guard leaves none waiting for ever:
    /// - a higher promise made durable ends voting at this ballot until a
    ///   new one is activated, and activating it drops what is kept;
    /// - a halt is the end of this replica, a durable seal the end of
    ///   voting in this configuration, and the role is the
    ///   configuration's: none adopts a held proposal again, kept or not;
    /// - a promise or seal row in flight ends either way: made durable,
    ///   it is one of the above; failed, this replica votes at its ballot
    ///   again with no new ballot to drop them and maybe no execution to
    ///   come, so they are taken at the failure
    ///   (`on_storage_event`, `retake_kept`).
    fn take_kept(&mut self) -> bool {
        if self.boot.is_none() || self.ballots.seal_held().is_some() || !self.may_vote() {
            return false;
        }
        let mut took = false;
        while let Some(&(seqnum, command)) = self.kept_order.first() {
            let (_, payload) = self.kept.remove(&command).expect("kept in order");
            self.kept_order.remove(&(seqnum, command));
            self.kept_bytes -= kept_relayed_size(&payload);
            let Some(proposal) = self.held.get(&command).map(|h| h.proposal.clone()) else {
                continue;
            };
            match self.take_relayed_payload(&proposal, payload, true) {
                Relayed::Took => {
                    self.relayed_kept_taken = self.relayed_kept_taken.saturating_add(1);
                    self.held_check.insert(command);
                    took = true;
                }
                Relayed::NoRoom(payload) => {
                    self.kept_bytes += kept_relayed_size(&payload);
                    self.kept_order.insert((seqnum, command));
                    self.kept.insert(command, (seqnum, *payload));
                    break;
                }
                // Known here another way meanwhile: the proposal goes the
                // way a held one without a payload of its own goes.
                Relayed::Known | Relayed::Mismatch => self.note_lacking(command),
            }
        }
        took
    }

    /// Take the kept payloads there is room for, and adopt each as its
    /// turn comes, until one is not taken.
    fn retake_kept(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();
        while !self.kept.is_empty() && self.take_kept() {
            effects.extend(self.advance_pending());
        }
        effects
    }

    /// Set the bound on kept relayed payloads' bytes,
    /// [`MAX_KEPT_RELAYED_BYTES`] unless set: lowered by tests, and by a
    /// runtime that would hold less for a peer.
    pub fn set_kept_relayed_bound(&mut self, bytes: usize) {
        self.kept_bound = bytes;
    }

    /// The relayed payloads kept for want of room, and their bytes as the
    /// bound counts them (the follower trap on #185).
    pub fn kept_relayed(&self) -> (usize, usize) {
        (self.kept.len(), self.kept_bytes)
    }

    /// Whether a proposal of `command` under `admission` meets it decided
    /// here, at COMMIT or executed, with a nothing against facts either
    /// way round (task-d121): a second decision of one command. Reported,
    /// and this replica stops.
    fn stops_on_decided(&mut self, command: CommandId, admission: Digest32) -> bool {
        let Some(accepted) = self.table.record(&command).and_then(|r| r.payload) else {
            return false;
        };
        if accepted == admission
            || self.table.phase_of(&command) < Some(Phase::Commit)
            || !(is_nothing(&admission) || is_nothing(&accepted))
        {
            return false;
        }
        self.rejections
            .push(FollowerRejection::IncompatibleAdmission {
                command,
                held: accepted,
                selected: admission,
            });
        self.halted = Some(command);
        true
    }

    fn on_proposal(&mut self, from: ReplicaId, proposal: FastAck) -> Vec<Effect> {
        if let Some(transition) = self.ballots.seal_held() {
            self.rejections
                .push(FollowerRejection::Sealed { transition });
            return Vec::new();
        }
        if !self.may_vote() {
            self.rejections.push(FollowerRejection::FencedByPromise {
                promised: self.ballots.promised(),
            });
            return Vec::new();
        }
        if from != self.config.quorum.leader()
            || proposal.replica != from
            || proposal.ballot != self.config.quorum.ballot()
            || proposal.seqnum.is_none()
        {
            self.rejections.push(FollowerRejection::ForeignProposal);
            return Vec::new();
        }
        let command = proposal.command;
        if let Some(held) = self.held.get(&command) {
            // Duplicate proposal of one still held: nothing acknowledged
            // yet. The leader sends a proposal again only while it lacks
            // this replica's adoption, and a service command's is sent
            // again for as long as it stays unlearned, so what keeps the
            // first copy held is said: an operator, and a test whose
            // quorum stops committing, can see what it waits on.
            return match self.held_blocker(&command, held) {
                Some(on) => {
                    let phase = self.table.phase_of(&on);
                    self.rejections
                        .push(FollowerRejection::HeldWaiting { command, on, phase });
                    Vec::new()
                }
                // Nothing to wait on: it is adopted once it is looked at,
                // and only a change the table noted for what it waited on
                // looks at it again. With that change missed, the leader's
                // copies were dropped here for as long as it led, and a
                // quorum of this replica and the leader committed nothing
                // more. Looked at now.
                None => {
                    self.rejections
                        .push(FollowerRejection::HeldUnexamined(command));
                    self.held_check.insert(command);
                    self.advance_pending()
                }
            };
        }
        // A nothing against what this replica decided, either way round,
        // stops it before anything is acknowledged again, a duplicate of
        // an adoption included: replayed, the acknowledgement reported the
        // old facts and the replica went on executing them (Astra on
        // #327).
        if self.stops_on_decided(command, proposal.admission) {
            return Vec::new();
        }
        if self.adopted.contains_key(&command) {
            // Duplicate proposal: converges without change -- except that
            // the leader sends a proposal again only when it has no vote
            // from this replica for it (task-d07). An acknowledgement that
            // was lost on the way is published to the leader again, as it
            // was published the first time.
            if self.kept_evidence(&command) {
                return self.reacknowledge(command, from);
            }
            // Nothing kept to publish again: adopted before a restart --
            // the evidence store is this boot's, so the acknowledgement,
            // if it was ever sent, went with it -- or kept past the
            // store's bound. Without an answer the leader re-sent it for
            // ever and, with a voter down, never learned it.
            //
            // A command decided here is answered from its durable record,
            // to the leader alone (below). One only accepted is taken as
            // the first proposal was: adopted again, which writes the
            // same row and publishes the acknowledgement once it is
            // durable.
            if self.table.phase_of(&command) >= Some(Phase::Commit) {
                return self.acknowledge_decided(&proposal, from);
            }
            if let Some((seqnum, _)) = self.adopted.remove(&command) {
                self.frontier_ready.remove(&(seqnum, command));
            }
            self.note_lacking(command);
        }
        if self.table.record(&command).is_none()
            && self.table.phase_of(&command) == Some(Phase::Executed)
        {
            // Executed here and retired: there is no record to adopt the
            // order into and nothing left to decide. Held, it would wait
            // for ever for an adoption that cannot happen (task-d05).
            //
            // A nothing against what it was executed under, either way
            // round, is a second decision, and this replica stops
            // (task-d121). Where that is still to be read, the proposal
            // is held, unanswered, and taken again after the read.
            match self.retired_facts(&command) {
                RetiredFacts::Unread => {
                    self.retired_wanted.insert(command);
                    self.retired_proposals.insert(command, (from, proposal));
                    return Vec::new();
                }
                RetiredFacts::Under(held)
                    if held != proposal.admission
                        && (is_nothing(&held) || is_nothing(&proposal.admission)) =>
                {
                    self.rejections
                        .push(FollowerRejection::IncompatibleAdmission {
                            command,
                            held,
                            selected: proposal.admission,
                        });
                    self.halted = Some(command);
                    return Vec::new();
                }
                RetiredFacts::Under(_) | RetiredFacts::WithoutRow => {}
            }
            if self.campaign.is_none() {
                self.executed_rows.remove(&command);
            }
            return self.acknowledge_decided(&proposal, from);
        }
        // A proposal asserts something about a command, including the
        // attested facts it was admitted under. Where this replica
        // accepted the command under other facts, adopting the proposal
        // would execute facts this replica never admitted. Reported,
        // either way.
        //
        // Past PRE-ACCEPT the record's facts are the ones this replica
        // acknowledged, so nothing is held or counted. Below it they are
        // only a presentation this replica took first -- each
        // presentation mints its own receipt, so a submitter's second one
        // routinely differs from the one the leader proposed -- and the
        // proposal is held while the leader's payload is fetched and
        // bound in its place (`awaits_rebind`, task-d09). Dropped, the
        // command sat at PRE-ACCEPT here for ever, and with the chain
        // total, so did everything after it.
        let mut rebinding = false;
        // A proposal of a nothing (task-d121) replaces what this replica
        // holds below COMMIT at adoption, payload and all: Paxos lets a
        // ballot's proposal replace an acceptance at a lower one. At
        // COMMIT or executed, a nothing against facts either way round is
        // a second decision of one command, and this replica stopped
        // above, as at a Sync's installation (`stops_on_decided`).
        let nothing = is_nothing(&proposal.admission);
        if let Some(accepted) = self.table.record(&command).and_then(|r| r.payload)
            && accepted != proposal.admission
            && !nothing
        {
            self.rejections
                .push(FollowerRejection::AdmissionConflict { command, accepted });
            // At ACCEPT the record's facts were accepted, but not decided,
            // when the Sync names the proposal's: the payload is fetched
            // and rebound as below (task-d14).
            let named = self.table.phase_of(&command) == Some(Phase::Accept)
                && self.selected_admission(&command) == Some(proposal.admission);
            if self.table.phase_of(&command) != Some(Phase::PreAccept) && !named {
                return Vec::new();
            }
            rebinding = true;
        }
        // The leader's order goes into the path logs only when this replica
        // takes it as its own, at adoption (`advance_pending`) or a Sync's
        // installation, not on arrival as the prototype's
        // `recordLeaderHash` does (task-d34, F7): a command pre-accepted
        // after an arrival-time alignment took the leader's path over this
        // replica's own history, so an equal path no longer meant an equal
        // history, and with the leader absent recovery could not rebuild a
        // fast decision's ancestors from this replica's records. A missing
        // payload only makes a placeholder that nothing can see.
        if self.table.phase_of(&command).is_none() && self.table.expect(command).is_err() {
            // No room for a placeholder. That is a reason to wait, and it
            // is emphatically not a reason to return: what this function
            // ends with is `advance_pending`, which adopts the records
            // whose turn has come -- and adoption is what lets them
            // execute, retire, and make the room that was missing. A
            // replica that stopped adopting the moment its table filled
            // could never empty it again, and nothing would prompt it to
            // try: the leader does not re-propose, and there is no
            // message to ask it for an order it already sent.
            //
            // So the refusal is recorded and the proposal is held rather
            // than dropped. Held, because the order it carries is the
            // only copy this replica is ever offered; dropped, the
            // command would sit at PRE-ACCEPT for ever once its payload
            // did arrive, and with a conservative key making the chain
            // total, so would everything ordered after it.
            self.rejections.push(FollowerRejection::Backpressure);
            if self.held.len() >= self.config.capacity.saturating_mul(HELD_PROPOSAL_SLACK) {
                return self.advance_pending();
            }
        }
        // Not counted yet when the record is to be rebound: the vote set
        // may have bound the facts being replaced, and `rebind` starts it
        // again from this proposal.
        if !rebinding {
            if let Some(set) = self.votes.get_mut(&command) {
                if let Err(e) = set.add(Vote::Fast(proposal.clone())) {
                    self.rejections.push(FollowerRejection::Vote(e));
                }
            } else {
                let mut set = VoteSet::new(self.config.quorum.clone(), command);
                let _ = set.add(Vote::Fast(proposal.clone()));
                self.votes.insert(command, set);
            }
            self.touch_learning(command);
        }
        self.held.insert(command, HeldProposal { proposal });
        // Nothing is held before this, so nothing waits on a change the
        // table did not note.
        self.table.watch_moves(true);
        self.held_check.insert(command);
        self.note_lacking(command);
        self.advance_pending()
    }

    /// Answer a proposal for a command decided here -- committed or
    /// executed, retired or not -- with an adoption acknowledgement, to
    /// `leader` alone (task-d07).
    ///
    /// The leader sends a proposal again only while it lacks this
    /// replica's adoption, and a replica that decided the command may be
    /// what it lacks: it learned the command from the leader's proposal
    /// and its own acknowledgement, which then went missing, and a
    /// restart took the evidence it could have published again. Decided
    /// here, the command's dependencies are those of its durable record,
    /// and a commit does not change them. The acknowledgement goes only
    /// when the proposal carries those dependencies and the admission the
    /// record holds, so it claims nothing this replica did not adopt;
    /// without a durable record (none yet, or swept as history) nothing is
    /// sent. The record is durable, so the acknowledgement waits only for
    /// the payload row, while its batch is in flight, and is not sent
    /// without one (task-d90); and it goes to the leader only, since no
    /// submitter is waiting on it.
    fn acknowledge_decided(&mut self, proposal: &FastAck, leader: ReplicaId) -> Vec<Effect> {
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        let Some(record) = self.ledger.record(&proposal.command) else {
            return Vec::new();
        };
        if !crate::vote::same_set(&record.deps, &proposal.deps)
            || record.payload != Some(proposal.admission)
        {
            return Vec::new();
        }
        // Its payload row too (task-d90): a decided record whose payload
        // is not written here is no vote a recovery can re-execute from.
        // A nothing has none, and its ledger record is its durable row
        // (task-d121).
        let nothing = is_nothing(&proposal.admission);
        if !nothing
            && self
                .payloads
                .get(&proposal.command)
                .is_none_or(|p| p.admission_digest() != proposal.admission)
        {
            return Vec::new();
        }
        // Held with no row durable or in flight (its batch failed): the row
        // is written again, and the answer waits on it (#195 review).
        let mut effects = Vec::new();
        let requires = match (nothing, self.payload_row(&proposal.command)) {
            (true, _) => Vec::new(),
            (false, Some(requires)) => requires,
            (false, None) => {
                let Some(barrier) = self.barrier_outside_frame(&mut effects) else {
                    return effects;
                };
                let mut updates: Vec<StoreUpdate> = self
                    .row_over_nothing(barrier, &proposal.command)
                    .into_iter()
                    .collect();
                let payload = &self.payloads[&proposal.command];
                updates
                    .push(payload_write(&self.table, &proposal.command, payload).expect("bounded"));
                effects.push(Effect::Persist(PersistBatch {
                    barrier,
                    base: None,
                    updates,
                }));
                self.durable_payloads.push(barrier, proposal.command);
                alloc::vec![barrier]
            }
        };
        let ballot = self.config.quorum.ballot();
        let ack = SlowAck {
            replica: self.config.identity.replica,
            ballot,
            command: proposal.command,
            admission: proposal.admission,
        };
        let context = self.ballots.context(boot, ballot, LocalJournalSeq::ZERO);
        let Some(outbox) = self.outbox.as_mut() else {
            return Vec::new();
        };
        outbox.publish(PendingSend {
            context,
            requires,
            to: PeerId {
                replica: leader,
                incarnation: ReplicaIncarnation::ZERO,
            },
            frame: ProtocolMessage::SlowAck(ack).encode(),
        });
        effects.extend(self.release());
        effects
    }

    /// Put into the batch under `barrier`, beside `command`'s own rows,
    /// the payload and dependency rows of every record `deps` reach that
    /// this replica holds with its payload and has no row of, durable or
    /// in flight (task-d90). Such a record is one whose own batch failed:
    /// it stays in the table, and every later batch on its keys names it.
    /// Written with the batch that names it, it is durable with that
    /// batch or fails with it, so no durable row here names a command
    /// this replica holds no row of. Before, a restart lost it while the
    /// later vote's row kept naming it, the member's records stopped short
    /// of what the leader had ordered before that vote, and a recovery
    /// re-proposed under other dependencies a command a fast quorum had
    /// decided (protocol_sim row 21, five voters, seed 608).
    ///
    /// Nothing is written at the failure itself: a fenced queue refuses
    /// every batch, and a write there would be refused and written again
    /// for ever (#197 review). Keyed on the record, not on the batch that
    /// failed, it covers a vote batch failed and then an adoption batch,
    /// in the order a journal failure fails a queue.
    fn carry_unwritten(
        &mut self,
        barrier: BarrierId,
        command: CommandId,
        deps: &[CommandId],
        updates: &mut Vec<StoreUpdate>,
    ) {
        let carried = self.unwritten(command, deps, updates);
        self.stage_unwritten(barrier, carried);
    }

    /// [`Follower::carry_unwritten`]'s rows, appended to `updates`, and
    /// the records they carry, to be staged under the batch's barrier
    /// once it is chosen ([`Follower::stage_unwritten`]). Staging changes
    /// nothing the walk reads for another command, so gathering first and
    /// staging after is the same as staging as it goes.
    fn unwritten(
        &self,
        command: CommandId,
        deps: &[CommandId],
        updates: &mut Vec<StoreUpdate>,
    ) -> Vec<(CommandId, CommandRecord)> {
        let mut carried = Vec::new();
        let mut seen = BTreeSet::from([command]);
        let mut stack: Vec<CommandId> = deps.to_vec();
        while let Some(d) = stack.pop() {
            // Its payload row too: a later vote's batch can write the
            // dependency row alone, waiting on the payload row in an
            // earlier batch that then fails (task-d90). Named by a vote
            // with the dependency row alone, a command whose payload no
            // voter held durably was one a selection had to re-propose
            // for that vote's sake, and the candidate waited on its
            // payload for ever (protocol_sim row 21 with its queue
            // failed, five voters, seed 378).
            if !seen.insert(d)
                || (self.ledger.written(&d) && !self.stale(&d) && self.payload_row(&d).is_some())
            {
                continue;
            }
            let Some(record) = self.table.record(&d) else {
                continue;
            };
            // A nothing's row is its dependency row alone (task-d121).
            let payload = match self.payloads.get(&d) {
                Some(payload) => Some(payload),
                None if record.is_nothing() => None,
                None => continue,
            };
            if record.payload.is_none() {
                continue;
            }
            let record = record.clone();
            // The row before the payload (task-d121).
            updates.push(self.dependency_row(&d, &record));
            updates.extend(nothing_purge(&d, &record));
            if let Some(payload) = payload {
                updates.push(payload_write(&self.table, &d, payload).expect("bounded"));
            }
            stack.extend(record.deps.iter().copied());
            carried.push((d, record));
        }
        carried
    }

    /// The dependency row of `command` as `record` holds it. Every row of
    /// a record's dependencies this follower writes is made here: a Sync's
    /// installation and its demotions, a carried commit's rows, a stale
    /// record's, a vote's and an adoption's, the rows a batch carries for
    /// what it names, a window's, a submission's and a rebinding's.
    /// The dependency row a payload row of `command` goes after in the
    /// batch at `barrier`, staged there: the record the table holds, where
    /// a row written of it here, durable or in flight, is a decided
    /// nothing (task-d121, #328 review). The store refuses a payload row
    /// put while the command's latest dependency row is the marker,
    /// reading the batch's own rows first, so a payload over one never
    /// goes alone: a rebind whose batch failed leaves the facts in memory
    /// and the marker on disk, and the payload's next writer would be
    /// refused at every attempt and at every replay.
    fn row_over_nothing(&mut self, barrier: BarrierId, command: &CommandId) -> Option<StoreUpdate> {
        let over = self
            .ledger
            .record(command)
            .is_some_and(CommandRecord::is_nothing)
            || self
                .ledger
                .newest(command)
                .is_some_and(CommandRecord::is_nothing);
        if !over {
            return None;
        }
        let record = self.table.record(command)?.clone();
        if record.is_nothing() {
            return None;
        }
        let row = self.dependency_row(command, &record);
        self.ledger.stage(barrier, *command, record);
        Some(row)
    }

    fn dependency_row(&self, command: &CommandId, record: &CommandRecord) -> StoreUpdate {
        dependency_update(self.config.identity.epoch, command, record).expect("bounded")
    }

    /// Stage under `barrier` the records [`Follower::unwritten`] carried,
    /// with their payload rows.
    fn stage_unwritten(&mut self, barrier: BarrierId, carried: Vec<(CommandId, CommandRecord)>) {
        for (d, record) in carried {
            self.ledger.stage(barrier, d, record);
            self.durable_payloads.push(barrier, d);
        }
    }

    /// What a vote for `command` waits on for its payload row here
    /// (task-d90, design Section 4.5, point 4): nothing once the row is
    /// durable, the batches writing it while they are in flight, and
    /// `None` when no row is durable or being written, such as a record
    /// a Sync installed, or a dependency row restored without its payload
    /// row.
    ///
    /// Recovery re-executes a decided command, so every vote that counts
    /// toward a decision has to rest on the command's payload at the
    /// voter, not only on its admission digest: else a crash of every
    /// voter can leave a released command's payload durable nowhere.
    ///
    /// A nothing (task-d121) has no payload row to wait on: what makes its
    /// acknowledgement safe is its dependency row, which the batch the
    /// acknowledgement follows writes.
    fn payload_row(&self, command: &CommandId) -> Option<Vec<BarrierId>> {
        if self.served_payloads.contains(command)
            || self
                .table
                .record(command)
                .is_some_and(CommandRecord::is_nothing)
        {
            return Some(Vec::new());
        }
        if !self.payloads.contains_key(command) {
            return None;
        }
        let failed = |b: &BarrierId| self.outbox.as_ref().is_some_and(|o| o.is_failed(b));
        let writing: Vec<BarrierId> = self
            .durable_payloads
            .writing(command)
            .iter()
            .filter(|b| !failed(b))
            .copied()
            .chain(
                self.catch_up
                    .running
                    .iter()
                    .filter(|r| r.command == *command && !r.durable && !failed(&r.barrier))
                    .map(|r| r.barrier),
            )
            .collect();
        (!writing.is_empty()).then_some(writing)
    }

    /// Whether this boot kept what this replica acknowledged for `command`
    /// in the current ballot.
    fn kept_evidence(&self, command: &CommandId) -> bool {
        let ballot = self.config.quorum.ballot();
        self.replay.kept(command).iter().any(|e| e.ballot == ballot)
    }

    /// Publish to `leader` again what this replica acknowledged for
    /// `command` in the current ballot.
    ///
    /// The same frames, under the context and barriers they were first
    /// published with, so the outbox judges them exactly as it did then.
    /// Nothing is recomputed or voted again. Bounded by the leader's
    /// pacing: it re-sends a proposal only while a vote is missing.
    fn reacknowledge(&mut self, command: CommandId, leader: ReplicaId) -> Vec<Effect> {
        let ballot = self.config.quorum.ballot();
        let sends: Vec<PendingSend> = self
            .replay
            .kept(&command)
            .iter()
            .filter(|e| e.ballot == ballot)
            .map(|e| PendingSend {
                context: e.context,
                requires: e.requires.clone(),
                to: PeerId {
                    replica: leader,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                frame: e.frame.clone(),
            })
            .collect();
        if sends.is_empty() {
            return Vec::new();
        }
        let Some(outbox) = self.outbox.as_mut() else {
            return Vec::new();
        };
        for send in sends {
            outbox.publish(send);
        }
        self.release()
    }

    /// What a held proposal waits on before it can be adopted, or `None`
    /// if it can be adopted now: the command itself while its record is
    /// not initialized or awaits a rebind, else its first dependency
    /// below ACCEPT.
    ///
    /// Initialized, not merely known. A proposal that arrived before the
    /// payload leaves a placeholder, and a placeholder cannot be
    /// accepted: there is nothing to accept an order *for* yet. It stays
    /// held until the payload arrives -- from the submission, or from the
    /// leader that proposed it. Nor under other facts than the
    /// proposal's: that one waits for the leader's payload to be bound.
    ///
    /// Nor with the admission digest alone (task-d90): a record a Sync
    /// installed, or restored from a dependency row whose payload row was
    /// never written, is initialized with no payload here, and adopted it
    /// was a slow vote no recovery could re-execute from. It waits for
    /// the payload, which `held_missing` asks for.
    ///
    /// A proposal of a nothing (task-d121) waits on neither: it has no
    /// payload, and adoption makes or replaces its record.
    fn held_blocker(&self, command: &CommandId, held: &HeldProposal) -> Option<CommandId> {
        if !is_nothing(&held.proposal.admission)
            && (!self.table.is_initialized(command)
                || self.awaits_rebind(command)
                || !self.payloads.contains_key(command))
        {
            return Some(*command);
        }
        match crate::phase::guard_accept(&held.proposal.deps, |d| self.table.phase_of(d)) {
            Ok(()) => None,
            Err(
                crate::phase::GuardViolation::DependencyUnknown { dep }
                | crate::phase::GuardViolation::DependencyNotAccepted { dep }
                | crate::phase::GuardViolation::DependencyNotCommitted { dep }
                | crate::phase::GuardViolation::DependencyNotExecuted { dep },
            ) => Some(dep),
        }
    }

    /// The held proposals that can be adopted now, in identity order
    /// (task-d46): of the ones held since the last call and the ones
    /// waiting on a command the table noted a change for. Each that
    /// cannot waits again, under what it waits on now.
    fn held_ready(&mut self) -> Vec<CommandId> {
        for command in self.table.take_moved() {
            if let Some(waiting) = self.held_waiters.remove(&command) {
                self.held_check.extend(waiting);
            }
            if self.held.contains_key(&command) {
                self.held_check.insert(command);
            }
        }
        let mut ready = Vec::new();
        for command in core::mem::take(&mut self.held_check) {
            let Some(held) = self.held.get(&command) else {
                continue;
            };
            match self.held_blocker(&command, held) {
                None => ready.push(command),
                Some(blocker) => {
                    self.held_waiters
                        .entry(blocker)
                        .or_default()
                        .insert(command);
                }
            }
        }
        ready
    }

    /// Adopt every held proposal whose payload is initialized and whose
    /// dependencies are all at least ACCEPT; repeat while progress is made.
    fn advance_pending(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();
        // A proposal held before the seal (its payload had not arrived)
        // stays held: adopting it now would acknowledge after the cut the
        // seal report was built over.
        if self.ballots.is_fenced() {
            self.learn();
            return effects;
        }
        // Nor after a higher promise. A held proposal is the old leader's
        // offer in the ballot this replica has promised away, and the
        // report it sent the candidate was taken without it. Adopted now,
        // this replica's own acceptance joined the old leader's proposal
        // as a quorum here and it executed the command -- while the
        // candidate, which never heard of it, chained its first command
        // after the same predecessor (task-d12, stress runs d12c-1, -7,
        // -9 and -11). Activating the new ballot drops what is held.
        if !self.may_vote() {
            self.learn();
            return effects;
        }
        loop {
            let ready = self.held_ready();
            if ready.is_empty() {
                debug_assert!(
                    self.held
                        .iter()
                        .all(|(c, h)| self.held_blocker(c, h).is_some()),
                    "a held proposal that can be adopted was not examined"
                );
                self.learn();
                return effects;
            }
            for command in ready {
                let held = self.held.remove(&command).expect("ready");
                self.unkeep(&command);
                self.note_lacking(command);
                // A nothing replaces what is held below COMMIT, and its
                // payload row goes in this adoption's batch (task-d121).
                if is_nothing(&held.proposal.admission) {
                    // As a Sync's entry (#327 review A3): replaced only
                    // where the adoption below then takes.
                    if !self.table.accepts(&command, &held.proposal.deps) {
                        continue;
                    }
                    self.take_nothing(command);
                }
                // The proposal asserts the admission it was ordered under.
                // Adopted under other attested facts, this replica would
                // execute a command the quorum never admitted as such --
                // once committed, from the leader's frontier or from its
                // peers' acknowledgements, which match the leader's
                // (task-d09). Below ACCEPT such a proposal is not ready
                // (`awaits_rebind`); this is a record past it, whose facts
                // this replica acknowledged, and the proposal is refused.
                if let Some(accepted) = self.table.record(&command).and_then(|r| r.payload)
                    && accepted != held.proposal.admission
                {
                    self.rejections
                        .push(FollowerRejection::AdmissionConflict { command, accepted });
                    continue;
                }
                // Taken as this replica's own order now, so its logs follow
                // the leader's from here (task-d34, F7), as a Sync's
                // installation aligns them beside `adopt`.
                self.table.record_leader_path(
                    command,
                    held.proposal.seqnum.unwrap_or(0),
                    held.proposal.seqnum.map(|_| held.proposal.ballot),
                    &held.proposal.paths,
                );
                // A command already learned or executed (installed from a
                // Sync, or durable across a restart) keeps its phase: the
                // re-proposal only supplies the new ballot's order.
                if self.table.phase_of(&command) < Some(Phase::Commit)
                    && self
                        .table
                        .adopt(
                            command,
                            held.proposal.deps.clone(),
                            Some(&held.proposal.paths),
                            held.proposal.path,
                        )
                        .is_err()
                {
                    continue;
                }
                // An acceptance of the new ballot, taken while the Sync's
                // marker was still in flight (a duplicate Sync activates
                // early): it is not the earlier ballot's acceptance the
                // marker's batch demotes, and its own row follows that
                // batch, so the table must not be demoted under it.
                self.sync_demoted.retain(|c| *c != command);
                if let Some((seqnum, _)) = self
                    .adopted
                    .insert(command, (held.proposal.seqnum.unwrap_or(u64::MAX), false))
                {
                    self.frontier_ready.remove(&(seqnum, command));
                }
                self.touch_learning(command);
                self.note_lacking(command);
                let record = self.table.record(&command).expect("adopted").clone();
                let admission = record.payload.unwrap_or_else(|| admission_digest(None, 0));
                let mut updates = alloc::vec![self.dependency_row(&command, &record)];
                updates.extend(nothing_purge(&command, &record));
                // The payload row with it, where none is durable or being
                // written here (task-d90): its batch failed, or it was
                // never written. The acknowledgement waits on the batch
                // that writes it either way.
                let mut payload_written = false;
                if self.payload_row(&command).is_none()
                    && let Some(payload) = self.payloads.get(&command)
                {
                    updates.push(payload_write(&self.table, &command, payload).expect("bounded"));
                    payload_written = true;
                }
                let carried = self.unwritten(command, &record.deps, &mut updates);
                // Within a frame, the frame's batch, sized by the rows just
                // gathered (step 2b); otherwise a batch of its own.
                let barrier = if self.taking_frame {
                    self.frame_barrier(&updates, &mut effects)
                } else {
                    self.allocate()
                };
                if payload_written {
                    self.durable_payloads.push(barrier, command);
                }
                self.stage_unwritten(barrier, carried);
                let ack = SlowAck {
                    replica: self.config.identity.replica,
                    ballot: self.config.quorum.ballot(),
                    command,
                    admission,
                };
                // Counted once the adoption row is durable, like the
                // acknowledgement itself, which waits for the same batch.
                let deferred = DeferredVote {
                    command,
                    vote: Vote::Slow(ack.clone()),
                };
                if self.taking_frame {
                    let batch = self.frame_batch.as_mut().expect("opened");
                    batch.bytes += updates.iter().map(row_bytes).sum::<usize>();
                    batch.updates.extend(updates);
                    match self.pending.get_mut(&barrier) {
                        Some(Pending::Adoptions(adoptions)) => adoptions.push(deferred),
                        _ => unreachable!("a frame's batch is pending as its adoptions"),
                    }
                    self.frame_adoptions = self.frame_adoptions.saturating_add(1);
                } else {
                    effects.push(Effect::Persist(PersistBatch {
                        barrier,
                        base: None,
                        updates,
                    }));
                    self.pending.insert(barrier, Pending::Adoption(command));
                    self.deferred.insert(barrier, deferred);
                }
                self.ledger.stage(barrier, command, record);
                self.publish_to_leader_and_frontend(
                    command,
                    barrier,
                    ProtocolMessage::SlowAck(ack),
                );
                if !self.sync_pending.is_empty() {
                    self.sync_examine = true;
                }
            }
        }
    }

    fn on_storage(&mut self, event: &StorageEvent) -> Vec<Effect> {
        let mut out = self.on_storage_event(event);
        // A Sync held behind the COMMIT rows written ahead of it is taken
        // again once every batch of them is settled (task-d106). If one
        // failed, it waits to be sent again, as a Sync whose marker failed
        // does: written again at a failure, the rows would be written at
        // every failure after it.
        if let Some(barrier) = event.barrier()
            && let Some(held) = self.sync_behind_rows.as_mut()
            && held.barriers.remove(&barrier)
        {
            if matches!(event, StorageEvent::Failed { .. }) {
                held.failed = true;
            }
            if held.barriers.is_empty() {
                let held = self.sync_behind_rows.take().expect("held");
                if held.failed {
                    self.rejections
                        .push(FollowerRejection::CommitRowsNotDurable(
                            held.decision.ballot,
                        ));
                } else {
                    out.extend(self.on_sync(held.from, held.decision));
                }
            }
        }
        // A Sync that arrived ahead of this replica's promise is installed
        // once the promise is this replica's: its row is durable, so the
        // promised ballot is the Sync's.
        let promised = self.ballots.promised();
        if let Some((leader, decision)) =
            self.early_sync.take_if(|(_, kept)| kept.ballot == promised)
        {
            out.extend(self.on_sync(leader, decision));
        }
        // A Sync held behind a promise in flight: dropped once a higher
        // promise is durable, installed once every higher one failed.
        if let Some((_, held)) = &self.sync_behind_promise {
            let ballot = held.ballot;
            if promised != ballot {
                self.sync_behind_promise = None;
                self.rejections
                    .push(FollowerRejection::SyncSuperseded(ballot));
            } else if !self
                .ballots
                .promises_in_flight()
                .iter()
                .any(|p| p.ballot.compare_same_epoch(&ballot) == Some(core::cmp::Ordering::Greater))
            {
                let (leader, decision) = self.sync_behind_promise.take().expect("held");
                out.extend(self.on_sync(leader, decision));
            }
        }
        out
    }

    fn on_storage_event(&mut self, event: &StorageEvent) -> Vec<Effect> {
        if let Some(outbox) = self.outbox.as_mut() {
            outbox.observe(event);
        }
        let promise = self.ballots.on_storage(event);
        // Ledger bookkeeping covers every batch staged, as the leader's
        // does, and not only the ones this follower is waiting on: a batch
        // this replica staged while it led, and that completes after it
        // was deposed, is what its recovery report must show. Left
        // staged, the ledger kept the older record, and a later commit
        // landed on dependencies the command was never decided with
        // (task-d30). A batch applied here is applied once.
        if let Some(barrier) = event.barrier() {
            match event {
                StorageEvent::JournalDurable { journal_seq, .. } => {
                    self.ledger
                        .durable_noting(barrier, *journal_seq, &mut self.table);
                }
                StorageEvent::Failed { .. } => {
                    // What the batch wrote is still in the table: a Sync's
                    // installation commits there before its rows are
                    // durable, so the rows can be left behind a commit it
                    // goes on to execute. Executed, the command was
                    // reported from the older row, committed under the
                    // dependencies of a pre-acceptance it was never decided
                    // with (protocol_sim row 21 with its queue failed,
                    // three voters, seed 39).
                    //
                    // An execution over the batch's row, where that row was
                    // the newest written, is over a row the journal will
                    // not hold: noted for the table's check that it never
                    // goes durable (task-d124).
                    for (c, _) in self.ledger.failed_noting(barrier, &mut self.table) {
                        if !self.row_current(&c) {
                            self.unwritten.insert(c);
                        }
                    }
                    // A Sync entry whose installation failed is still
                    // selected, and durable in the Sync's own row: it goes
                    // back with the entries pending installation, which a
                    // report names at the synchronized ballot, as a
                    // restart would resume installing it. Installed in the
                    // table alone, the report gave the older row at that
                    // ballot, an acceptance other than the selection's,
                    // and the next selection found two (protocol_sim row
                    // 21 with its queue failed, three voters, seed 26).
                    if let Some((at, command, entry)) = self.installs.remove(&barrier)
                        && at == self.ballots.synced()
                    {
                        self.sync_pending.entry(command).or_insert(entry);
                        self.note_sync(command);
                        self.sync_rescan = true;
                        self.table.watch_raises(true);
                        self.sync_reinstall = true;
                    }
                }
                _ => {}
            }
            self.installs.remove(&barrier);
        }
        // A payload row's batch, a vote's or one of its own: a payload
        // sent for a record already initialized is written in a batch no
        // vote stages (task-d90). Left to the votes' batches, it was never
        // served and never counted durable.
        if let Some(barrier) = event.barrier()
            && let Some(written) = self.durable_payloads.remove(&barrier)
        {
            for c in written {
                if matches!(event, StorageEvent::Failed { .. }) {
                    self.payload_unwritten.insert(c);
                }
                match event {
                    StorageEvent::JournalDurable { .. }
                        if self.payloads.contains_key(&c)
                            && self.durable_payloads.writing(&c).is_empty() =>
                    {
                        self.served_payloads.insert(c);
                    }
                    // A payload batch of its own: an acknowledgement that
                    // waited on it was dropped, and published again it would
                    // be dropped again. Forgotten, the leader's next proposal
                    // is answered afresh: adopted again, which writes the
                    // payload row again, or answered from the decided record,
                    // which does (#195 review). A vote's own batch failing is
                    // that vote never made, and keeps its refusal.
                    StorageEvent::Failed { .. } if !self.pending.contains_key(&barrier) => {
                        self.replay.drop_requiring(&c, &barrier);
                    }
                    _ => {}
                }
            }
        }
        // The synchronized-ballot row carries its own barrier, which is not
        // one of the pending vote or adoption batches: the new ballot
        // becomes this replica's only when that row is a fact.
        if let Some(barrier) = event.barrier()
            && self
                .sync_barrier
                .as_ref()
                .is_some_and(|(b, _)| *b == barrier)
        {
            let (_, decision) = self.sync_barrier.take().expect("checked");
            let mut out = match event {
                StorageEvent::JournalDurable { journal_seq, .. } => {
                    // The demotions are durable with the marker, whether or
                    // not this ballot is still the one to activate: the
                    // table follows its rows.
                    self.ledger.durable(barrier, *journal_seq);
                    if !decision.counted.is_empty() {
                        self.durable_counted
                            .push((decision.ballot, decision.counted.clone()));
                    }
                    if self.ballots.synced() == decision.ballot {
                        self.synced_selection = Some(decision.clone());
                    }
                    if self
                        .report_cut
                        .as_ref()
                        .is_some_and(|(b, _)| *b == decision.ballot)
                    {
                        self.report_cut = None;
                    }
                    if self.sync_unwritten == Some(decision.ballot) {
                        self.sync_unwritten = None;
                    }
                    for command in core::mem::take(&mut self.sync_demoted) {
                        self.table.demote(&command);
                    }
                    for command in core::mem::take(&mut self.sync_released) {
                        self.release_undecided(&command);
                    }
                    // Unless a higher ballot was promised while the row was
                    // becoming durable: that cut supersedes this one and its
                    // leader recovers from the rows.
                    if self.ballots.promised() == decision.ballot {
                        self.activate(decision)
                    } else {
                        // The row is durable all the same: this replica is
                        // synchronized to the selection, a restart would
                        // resume installing it from the row, and the next
                        // candidate reads a report labelled with its
                        // ballot. So its entries are held for
                        // installation, and reported, as an activated
                        // Sync's are; only the ballot is not taken up
                        // (task-d30). What an older Sync left pending is
                        // superseded by this one, as at activation.
                        self.replace_sync_pending(&decision);
                        self.rejections
                            .push(FollowerRejection::SyncSuperseded(decision.ballot));
                        Vec::new()
                    }
                }
                StorageEvent::Failed { .. } => {
                    self.ledger.failed(barrier);
                    self.sync_demoted.clear();
                    self.sync_released.clear();
                    self.sync_unwritten = Some(decision.ballot);
                    if let Some(previous) = self.synced_before.take() {
                        self.ballots.unmark_synced(decision.ballot, previous);
                    }
                    self.rejections
                        .push(FollowerRejection::SyncNotDurable(decision.ballot));
                    Vec::new()
                }
                _ => {
                    self.sync_barrier = Some((barrier, decision));
                    Vec::new()
                }
            };
            out.extend(self.release());
            return out;
        }
        let mut reinstall = false;
        if let Some(barrier) = event.barrier()
            && matches!(
                event,
                StorageEvent::JournalDurable { .. } | StorageEvent::Failed { .. }
            )
            && let Some(pending) = self.pending.remove(&barrier)
        {
            match event {
                StorageEvent::JournalDurable { journal_seq, .. } => {
                    self.ledger.durable(barrier, *journal_seq);
                    if let Pending::Adoption(c) = &pending
                        && let Some(entry) = self.adopted.get_mut(c)
                    {
                        entry.1 = true;
                        if entry.0 != u64::MAX {
                            self.frontier_ready.insert((entry.0, *c));
                        }
                        self.touch_learning(*c);
                    }
                    // A frame's batch (step 2b): each adoption as one
                    // batch of its own is taken here, indexed for the
                    // frontier and touched for the learning pass alike.
                    if let Pending::Adoptions(adoptions) = pending {
                        for deferred in adoptions {
                            let command = deferred.command;
                            if let Some(entry) = self.adopted.get_mut(&command) {
                                entry.1 = true;
                                if entry.0 != u64::MAX {
                                    self.frontier_ready.insert((entry.0, command));
                                }
                            }
                            if let Some(set) = self.votes.get_mut(&command) {
                                let _ = set.add(deferred.vote);
                            }
                            self.touch_learning(command);
                        }
                    }
                    // A window is one batch: every command of it is
                    // decided here now, and its payload is on disk.
                    for running in &mut self.catch_up.running {
                        if running.barrier == barrier {
                            running.durable = true;
                            // A nothing has no payload to serve (task-d121).
                            if running.entry.payload.is_some() {
                                self.served_payloads.insert(running.command);
                            }
                        }
                    }
                    // The evidence this replica produced is a fact now.
                    if let Some(deferred) = self.deferred.remove(&barrier)
                        && let Some(set) = self.votes.get_mut(&deferred.command)
                    {
                        let _ = set.add(deferred.vote);
                        self.touch_learning(deferred.command);
                    }
                }
                StorageEvent::Failed { .. } => {
                    // A window whose batch failed stays in hand and its
                    // rows are written again, rather than left waiting on
                    // a batch that will never be durable (task-d08,
                    // task-d25): at the next event that is not a failure
                    // (`catch_up_reinstall`), as nothing else is written
                    // at a failure (#197 review). Its front is not durable
                    // meanwhile, so nothing executes (`next_executable`),
                    // no campaign starts (`Follower::campaign`), and no
                    // further page is asked for.
                    //
                    // Not put back on the queue to be installed again, as
                    // it was: its commands are committed in the table from
                    // the first installation, and with no window in hand
                    // the learner's order ran the front with no payload
                    // row (protocol_sim row 21 with storage steps, three
                    // voters, seed 260), a campaign could start, and an
                    // installation after a Sync of a new ballot stopped
                    // the page as one of a ballot left, which left the
                    // commands committed with no rows at all.
                    if self
                        .catch_up
                        .running
                        .front()
                        .is_some_and(|r| r.barrier == barrier)
                    {
                        reinstall = true;
                    }
                    // The batch never happened: its vote is not evidence.
                    self.deferred.remove(&barrier);
                    self.ledger.failed(barrier);
                    match pending {
                        Pending::Vote(c)
                        | Pending::Adoption(c)
                        | Pending::Carry(c)
                        | Pending::CommitRows(c) => {
                            self.rejections.push(FollowerRejection::BatchFailed(c));
                        }
                        // Each adoption of a frame's batch, as one batch of
                        // its own would be.
                        Pending::Adoptions(adoptions) => {
                            for deferred in adoptions {
                                self.rejections
                                    .push(FollowerRejection::BatchFailed(deferred.command));
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        let mut out = Vec::new();
        if let (Some(barrier), StorageEvent::JournalDurable { .. }) = (event.barrier(), event)
            && let Some(c) = self.campaign.as_mut()
            && c.binding() == Some(barrier)
        {
            c.on_durable(barrier);
            out.extend(self.advance_campaign());
        }
        out.extend(self.deliver_due_report());
        // A promise or seal row that failed leaves this replica voting at
        // its ballot again, if no other is in flight: the guard on kept
        // payloads clears with no new ballot to drop them, and if the
        // table's room came while the row was in flight, no execution may
        // follow to take them (`take_kept`). Taken at the failure itself,
        // not deferred as a reinstall is: their adoptions' batches failing
        // in turn bring no promise outcome, so a store that refuses every
        // batch can't loop it.
        if matches!(
            promise,
            Some(PromiseOutcome::Failed(_) | PromiseOutcome::SealFailed(_))
        ) {
            out.extend(self.retake_kept());
        }
        self.learn();
        if reinstall {
            self.catch_up_reinstall = true;
        }
        out.extend(self.release());
        out
    }

    fn release(&mut self) -> Vec<Effect> {
        let promised = self.ballots.promised();
        self.outbox
            .as_mut()
            .map_or_else(Vec::new, |o| o.release(&promised))
    }

    fn on_peer(&mut self, from: PeerId, frame: &[u8]) -> Vec<Effect> {
        let Ok(message) = ProtocolMessage::decode(frame) else {
            self.rejections
                .push(FollowerRejection::MalformedPeerMessage);
            return Vec::new();
        };
        match message {
            ProtocolMessage::NewLeader {
                ballot, executed, ..
            } => {
                let (Some(boot), Some(alloc)) = (self.boot, self.alloc.as_mut()) else {
                    return Vec::new();
                };
                let own = self.learner.executed_through();
                if let Some(refused) = self.ballots.refuses_behind(
                    from.replica,
                    ballot,
                    executed,
                    own,
                    self.config.capacity as u64,
                ) {
                    self.rejections.push(FollowerRejection::Promise(refused));
                    let reply = self.ballots.refusal(from, ballot, boot, own);
                    if let Some(outbox) = self.outbox.as_mut() {
                        outbox.publish(reply);
                    }
                    return self.release();
                }
                let outstanding: Vec<BarrierId> = self
                    .pending
                    .keys()
                    .copied()
                    .chain(self.sync_barrier.as_ref().map(|(b, _)| *b))
                    .collect();
                match self
                    .ballots
                    .on_new_leader(from, ballot, boot, alloc, &outstanding)
                {
                    Ok(effects) => {
                        self.awaiting_sync.clear();
                        // A campaign of this replica's own for a lower
                        // ballot can no longer win: the promise just made
                        // fences it. Kept, it went on standing in for a
                        // campaign in progress, and a voter holding one
                        // takes no catch-up page, so it stayed behind for
                        // ever once the domain went quiet (task-d33).
                        if self.campaign.as_ref().is_some_and(|c| c.ballot() != ballot) {
                            self.campaign = None;
                        }
                        // The frontier the new leader executed through is
                        // history this replica has to fetch: a voter that
                        // joins a ballot late holds none of what the
                        // leader executed and retired before it joined
                        // (task-d33).
                        if executed > own {
                            self.behind_voters =
                                Some(self.behind_voters.map_or(executed, |p| p.max(executed)));
                        }
                        self.report_due = Some(ReportDue {
                            ballot,
                            to: from,
                            requires: effects.reply.requires.clone(),
                            candidate: Some(executed),
                        });
                        if let Some(outbox) = self.outbox.as_mut() {
                            outbox.publish(effects.reply);
                        }
                        let mut out = alloc::vec![effects.persist];
                        out.extend(self.release());
                        out
                    }
                    Err(e) => {
                        // Asked again for a ballot this replica promised
                        // and has not synchronized to: the leader's Sync
                        // was lost, and the leader asks until this replica
                        // follows (task-d33). Refused, it stayed promised
                        // and unsynchronized, and held every proposal of
                        // the ballot for ever.
                        if let Some(reply) = self.ballots.promise_again(from, ballot, boot) {
                            if let Some(outbox) = self.outbox.as_mut() {
                                outbox.publish(reply);
                            }
                            return self.release();
                        }
                        // Asked again for the ballot this replica already
                        // follows: the leader asks every voter it has not
                        // yet heard vote in its ballot, and one that
                        // installed the Sync with nothing to vote on yet is
                        // one of them (task-d33). Nothing to answer, and
                        // nothing refused.
                        if self.ballots.promised() == ballot
                            && self.ballots.synced() == ballot
                            && ballot.leader == from.replica
                        {
                            return Vec::new();
                        }
                        self.rejections.push(FollowerRejection::Promise(e));
                        Vec::new()
                    }
                }
            }
            // A voter more than a table ahead refused this replica's
            // campaign (task-d10). Abandoned at once unless the selection
            // is already being bound: a promise refused is a promise the
            // campaign will not get, and a leader that far behind could
            // not serve. It campaigns again only once it has executed as
            // far as the refuser.
            ProtocolMessage::CatchUpPage {
                ballot,
                after,
                through,
                entries,
            } => self.on_catch_up_page(from.replica, ballot, after, through, entries),
            // Answered by the runtime, from this replica's durable rows:
            // the machine keeps no executed history to answer from.
            ProtocolMessage::CatchUpRequest { .. } => Vec::new(),
            ProtocolMessage::PromiseRefused {
                ballot,
                replica,
                executed,
            } => {
                // Only a voter of this configuration can refuse: an
                // observer or learner on the peer plane has no promise to
                // withhold, and honouring it would let it stop a campaign.
                if replica != from.replica || !self.config.identity.voters.contains(&replica) {
                    return Vec::new();
                }
                let abandon = self.campaign.as_ref().is_some_and(|c| {
                    c.ballot() == ballot && c.binding().is_none() && !c.is_durable()
                });
                if abandon {
                    self.campaign = None;
                    let needed = self.behind_voters.map_or(executed, |p| {
                        if p.get() > executed.get() {
                            p
                        } else {
                            executed
                        }
                    });
                    self.behind_voters = Some(needed);
                    self.rejections.push(FollowerRejection::CampaignRefused {
                        by: replica,
                        executed,
                    });
                }
                Vec::new()
            }
            // Sealing the old configuration (task-55). The row and the
            // report follow the promise's rule exactly: the report is
            // published requiring the row and every batch submitted
            // before the cut, so work this replica learned immediately
            // before sealing is inside it even if the report is
            // delayed.
            ProtocolMessage::SealRequest { transition } => {
                let outstanding = self.outstanding_for_cut();
                let (Some(boot), Some(alloc)) = (self.boot, self.alloc.as_mut()) else {
                    return Vec::new();
                };
                match self
                    .ballots
                    .seal(transition, from, boot, alloc, &outstanding)
                {
                    Ok(effects) => {
                        if let Some(outbox) = self.outbox.as_mut() {
                            outbox.publish(effects.report);
                        }
                        let mut out = alloc::vec![effects.persist];
                        out.extend(self.release());
                        out
                    }
                    Err(e) => {
                        self.rejections.push(FollowerRejection::Seal(e));
                        Vec::new()
                    }
                }
            }
            // A seal report is a coordinator's to count, never a
            // voter's to act on.
            // Only a leader answers for proposals.
            ProtocolMessage::Sealed { .. } | ProtocolMessage::ProposalRequest { .. } => Vec::new(),
            ProtocolMessage::Committed { ballot, through } => {
                self.on_committed(from.replica, ballot, through)
            }
            ProtocolMessage::Promise {
                ballot,
                replica,
                store,
                ..
            } => {
                if let Some(c) = self.campaign.as_mut()
                    && c.ballot() == ballot
                    && replica == from.replica
                {
                    c.promise_from(from, store);
                }
                self.advance_campaign()
            }
            ProtocolMessage::ReportPageRequest { ballot, pages } => {
                self.answer_report_pages(from.replica, ballot, &pages)
            }
            ProtocolMessage::ReportPage(page) => {
                if let Some(c) = self.campaign.as_mut()
                    && let Err(e) = c.page(page)
                {
                    self.rejections.push(FollowerRejection::Page(e));
                    // A verified page that names its report past the bound
                    // is that voter's answer, as a last page is: the
                    // campaign is asked again, so one waiting for reports
                    // (task-d120) ends once every voter has answered,
                    // whichever of its promise and its pages came last
                    // (#331 review). Asked again on a later page of the
                    // same report, the campaign assembles nothing new.
                    if e != PageError::PastBound {
                        return Vec::new();
                    }
                }
                self.advance_campaign()
            }
            ProtocolMessage::Sync(decision) => self.on_sync(from.replica, decision),
            ProtocolMessage::Proposal(_)
            | ProtocolMessage::RelayedProposal { .. }
            | ProtocolMessage::ProposalFrame { .. }
            | ProtocolMessage::FastAck(_)
            | ProtocolMessage::SlowAck(_)
                if self.stash_until_sync(&message) =>
            {
                self.awaiting_sync.push((from.replica, message));
                Vec::new()
            }
            ProtocolMessage::Proposal(p) => self.on_proposal(from.replica, p),
            ProtocolMessage::RelayedProposal { vote, payload } => {
                self.on_relayed_proposal(from.replica, vote, payload)
            }
            ProtocolMessage::ProposalFrame {
                replica,
                ballot,
                proposals,
            } => self.on_proposal_frame(from.replica, replica, ballot, proposals),
            ProtocolMessage::FastAck(ack) => self.collect(from.replica, Vote::Fast(ack)),
            ProtocolMessage::SlowAck(ack) => self.collect(from.replica, Vote::Slow(ack)),
            ProtocolMessage::PayloadRequest { commands } => {
                self.serve_payloads(from.replica, &commands)
            }
            ProtocolMessage::PayloadResponse { command, payload } => {
                let asked = self.payloads_asked.contains(&command);
                let mut out = self.on_payload(command, payload);
                // Counted only as an answer to the outstanding ask, and
                // once: see `payloads_answered`.
                if asked
                    && self.payloads.contains_key(&command)
                    && !self.awaits_rebind(&command)
                    && !self.awaits_selected_facts(&command)
                {
                    self.payloads_asked.remove(&command);
                    self.payloads_answered = self.payloads_answered.saturating_add(1);
                }
                if let Some(c) = self.campaign.as_mut() {
                    // A campaign waiting for this payload can select or
                    // bind now.
                    c.supply_moved();
                    let (table, payloads) = (&self.table, &self.payloads);
                    c.settle_awaited(Some(&command), |d, x| {
                        Self::still_awaited(table, payloads, d, x)
                    });
                    out.extend(self.advance_campaign());
                }
                out
            }
            // The runtime's to record, not the machine's (task-d27).
            ProtocolMessage::LeaderReply { .. }
            | ProtocolMessage::Refused { .. }
            | ProtocolMessage::FloorReadiness { .. }
            // The runtime answers a read confirmation from the promise it
            // can see (task-d50): it is not a machine transition.
            | ProtocolMessage::ReadConfirm { .. }
            | ProtocolMessage::ReadConfirmed { .. }
            | ProtocolMessage::FeatureSupport { .. }
            | ProtocolMessage::FeaturePrepare { .. }
            | ProtocolMessage::FeaturePrepared { .. }
            | ProtocolMessage::FeatureActivated { .. }
            | ProtocolMessage::FeatureHeld { .. } => Vec::new(),
        }
    }

    /// Serve durable payloads to a peer; an undurable payload is not
    /// served (it is not yet a fact).
    fn serve_payloads(&mut self, to: ReplicaId, commands: &[CommandId]) -> Vec<Effect> {
        let Some(boot) = self.boot else {
            return Vec::new();
        };
        // Served under the promised ballot: see `request_payloads`.
        let context = self
            .ballots
            .context(boot, self.ballots.promised(), LocalJournalSeq::ZERO);
        let responses: Vec<ProtocolMessage> = commands
            .iter()
            .filter(|c| self.served_payloads.contains(c))
            .filter_map(|c| {
                self.payloads
                    .get(c)
                    .map(|p| ProtocolMessage::PayloadResponse {
                        command: *c,
                        payload: p.clone(),
                    })
            })
            // A peer cannot make this replica flood its own lane, even
            // by asking for more than the protocol's own bound.
            .take(MAX_PAYLOAD_TRANSFER)
            .collect();
        if let Some(outbox) = self.outbox.as_mut() {
            for m in responses {
                outbox.publish(PendingSend {
                    context,
                    requires: Vec::new(),
                    to: PeerId {
                        replica: to,
                        incarnation: ReplicaIncarnation::ZERO,
                    },
                    frame: m.encode(),
                });
            }
        }
        self.release()
    }

    /// A transferred payload: it must rehash to the identity it claims;
    /// then it is treated exactly like an admitted request.
    fn on_payload(&mut self, command: CommandId, payload: PayloadRecordV1) -> Vec<Effect> {
        let request: Result<coord_types::logical_v1::LogicalRequest, _> =
            postcard::from_bytes(&payload.logical);
        let ok = request
            .ok()
            .and_then(|r| CommandId::derive(&payload.retry_key, &r).ok())
            .is_some_and(|id| id == command);
        if !ok {
            self.rejections
                .push(FollowerRejection::PayloadIdentityMismatch(command));
            return Vec::new();
        }
        // A selection names the facts the command was accepted under; a
        // payload under others is not the command a quorum decided, and
        // taking it would install or execute a presentation nobody
        // accepted (task-d14).
        if self
            .selected_admission(&command)
            .is_some_and(|d| d != payload.admission_digest())
        {
            return Vec::new();
        }
        // A command the Sync whose marker is being written releases is not
        // taken meanwhile (task-d24 review). Taken, its payload and
        // dependency rows land after the batch that deletes them, and the
        // release at durability drops it from the table but not from the
        // ledger or the disk, so the slot came back at the next restart.
        // A payload asks no promise fence, so this is the only gate; the
        // command is asked for again if a later selection names it.
        if self.sync_barrier.is_some() && self.sync_released.contains(&command) {
            return Vec::new();
        }
        // A nothing this replica holds below COMMIT, which a selection
        // names facts over (task-d121): the payload replaces it, as a
        // rebind replaces other facts.
        //
        // So does a proposal held under facts over it. A payload for a
        // nothing nothing asks facts for is not taken: no payload row is
        // written under a nothing, and none admits a command a proposal or
        // a Sync entry carries as nothing.
        if !self.payloads.contains_key(&command) && holds_nothing(&self.table, &command) {
            let for_proposal = self
                .held
                .get(&command)
                .is_some_and(|h| h.proposal.admission == payload.admission_digest());
            if !for_proposal && !self.awaits_selected_facts(&command) {
                return Vec::new();
            }
            let mut effects = self.rebind(command, payload);
            effects.extend(self.advance_sync());
            return effects;
        }
        if proposes_nothing(&self.held, &command) || carries_nothing(&self.sync_pending, &command) {
            return Vec::new();
        }
        if self.payloads.contains_key(&command) {
            let for_proposal = self.awaits_rebind(&command)
                && self
                    .held
                    .get(&command)
                    .is_some_and(|h| h.proposal.admission == payload.admission_digest());
            if for_proposal || self.awaits_selected_facts(&command) {
                // A Sync entry waiting on the same rebind installs now too,
                // whichever of the two asked for the payload (task-d14).
                let mut effects = self.rebind(command, payload);
                effects.extend(self.advance_sync());
                return effects;
            }
            return Vec::new();
        }
        // The admission travels with the payload, so a replica that
        // recovered a command from a peer executes it under the same
        // attested facts as the replica that accepted it first.
        //
        // A placeholder left by an early proposal becomes the record in
        // that same transition, which is what initialization has always
        // done. Nothing has been accepted over the placeholder -- a
        // placeholder cannot be accepted -- so there is no order here to
        // overwrite.
        // Its identity bound here to another presentation, one this
        // replica took first: the order it was fetched for -- a leader's
        // proposal, a Sync, or this replica's own campaign's selection --
        // binds the identity to this one, and first presentation wins at
        // the leader, not here. Refused as an identity conflict, the
        // payload never arrived, and the proposal and everything after it
        // waited for ever, or the campaign never bound (task-d33,
        // protocol_sim row 14, three voters, seeds 3 and 5).
        if !self.table.is_initialized(&command)
            && self
                .bindings
                .get(&payload.retry_key)
                .is_some_and(|bound| *bound != command)
            && (self.held.contains_key(&command)
                || self.sync_pending.contains_key(&command)
                || self.adopted.contains_key(&command)
                || self.campaign.as_ref().is_some_and(|c| {
                    c.decision().is_some_and(|d| {
                        d.entries.contains_key(&command) || d.reproposed.contains(&command)
                    })
                }))
        {
            self.bindings.remove(&payload.retry_key);
        }
        if !self.table.is_initialized(&command) {
            return self.on_request(
                payload.retry_key,
                payload.logical,
                payload.admission,
                payload.ack_through,
            );
        }
        // A record already exists, so this replica heard the leader's
        // evidence before the payload and holds a placeholder -- or has
        // adopted the leader's order over it. Initializing now would
        // recompute dependencies this replica has already been told, and
        // would reset an adoption it has already acknowledged, so the
        // payload is bound beside the record rather than through it.
        //
        // This is the ordinary case for the service's own commands. A
        // caller's command reaches every voter as a submission, so a
        // voter that has one has its payload; a command a leader
        // proposes out of its own scheduler reaches the others as
        // evidence alone, and the payload has to follow.
        //
        // Written as well as remembered: a payload only in memory is one
        // a restart loses, and the command would then be unexecutable
        // with every later command waiting behind it.
        if self.boot.is_none() {
            return Vec::new();
        }
        self.bindings.insert(payload.retry_key, command);
        self.payloads.insert(command, payload.clone());
        self.note_lacking(command);
        let barrier = self.allocate();
        self.durable_payloads.push(barrier, command);
        let mut updates: Vec<StoreUpdate> = self
            .row_over_nothing(barrier, &command)
            .into_iter()
            .collect();
        updates.push(payload_write(&self.table, &command, &payload).expect("bounded"));
        let mut effects = alloc::vec![Effect::Persist(PersistBatch {
            barrier,
            base: None,
            updates,
        })];
        // A proposal held for this payload is adopted now, its
        // acknowledgement waiting on this batch (task-d90).
        if self.held.contains_key(&command) {
            self.held_check.insert(command);
            effects.extend(self.advance_pending());
        }
        effects
    }

    /// Bind the leader's payload in place of the one this replica took
    /// first under other attested facts, then adopt (task-d09; see
    /// `awaits_rebind`).
    ///
    /// Nothing was accepted over the record, so what is replaced is this
    /// replica's local order and a fast acknowledgement no quorum counts:
    /// every learning predicate needs the leader's proposal, whose facts
    /// differ. The payload and dependency rows are written again under
    /// the new facts in one batch, so a restart restores the record as
    /// rebound. The old payload is no longer served; the new one is once
    /// its batch is durable. The vote set is started again from the
    /// proposal, as it may have bound the other facts from this replica's
    /// own acknowledgement or a peer's.
    fn rebind(&mut self, command: CommandId, payload: PayloadRecordV1) -> Vec<Effect> {
        if self.boot.is_none() || !self.table.rebind(&command, payload.admission_digest()) {
            return Vec::new();
        }
        self.bindings.insert(payload.retry_key, command);
        self.payloads.insert(command, payload.clone());
        self.note_lacking(command);
        self.served_payloads.remove(&command);
        if let Some(held) = self.held.get(&command) {
            let mut set = VoteSet::new(self.config.quorum.clone(), command);
            let _ = set.add(Vote::Fast(held.proposal.clone()));
            self.votes.insert(command, set);
        }
        let record = self.table.record(&command).expect("rebound").clone();
        let row = self.dependency_row(&command, &record);
        let barrier = self.allocate();
        // The row first: a store refuses a payload put while the record
        // it holds is a decided nothing (task-d121), and a rebind may be
        // over one.
        let mut updates = alloc::vec![
            row,
            payload_write(&self.table, &command, &payload).expect("bounded")
        ];
        self.carry_unwritten(barrier, command, &record.deps, &mut updates);
        let mut effects = alloc::vec![Effect::Persist(PersistBatch {
            barrier,
            base: None,
            updates,
        })];
        self.pending.insert(barrier, Pending::Vote(command));
        self.ledger.stage(barrier, command, record);
        self.durable_payloads.push(barrier, command);
        effects.extend(self.advance_pending());
        effects
    }

    fn collect(&mut self, from: ReplicaId, vote: Vote) -> Vec<Effect> {
        // A follower counts its own fast acknowledgement (deferred until
        // durable) and the leader's proposal, never another voter's fast
        // acknowledgement (task-d98, design Section 4.3). Since task-d74
        // only an older build sends one here, and with an early proposal
        // it could complete a fast quorum the leader's restarted report
        // would deny. An adoption is a durable ACCEPT copy whatever it
        // is counted with (task-d19), so slow acknowledgements still are.
        if matches!(vote, Vote::Fast(_)) {
            self.rejections.push(FollowerRejection::PeerFastAck);
            return Vec::new();
        }
        if vote.replica() != from {
            self.rejections
                .push(FollowerRejection::Vote(VoteError::NotAVoter));
            return Vec::new();
        }
        let command = vote.command();
        // A vote for a command this replica forgot comes too late to
        // teach it anything, and a set started for it would be dropped
        // only by a history sweep, which forgetting in order leaves rare
        // (task-d111 item 4 (d)).
        if self.table.forgotten(&command) {
            return Vec::new();
        }
        let set = self
            .votes
            .entry(command)
            .or_insert_with(|| VoteSet::new(self.config.quorum.clone(), command));
        if let Err(e) = set.add(vote) {
            // Nothing was counted, so there is nothing new to learn: a
            // refusal costs the lookup that found it (task-d49).
            self.rejections.push(FollowerRejection::Vote(e));
            return Vec::new();
        }
        self.learn();
        Vec::new()
    }
}

/// Whether a pulled command is whole (task-d08): its payload rehashes to
/// the identity it claims, and the decided record that came with it, if
/// any, is bound to that payload's admission. A command decided as
/// nothing (task-d121) comes with no payload, and is whole only with a
/// decided record that is a nothing: nothing else says it has none.
fn pulled_entry_is_whole(entry: &CatchUpEntry) -> bool {
    let Some(payload) = &entry.payload else {
        return entry
            .decided
            .as_ref()
            .is_some_and(CommandRecord::is_nothing);
    };
    let request: Result<(coord_types::logical_v1::LogicalRequest, &[u8]), _> =
        postcard::take_from_bytes(&payload.logical);
    let identity = request
        .ok()
        .filter(|(_, rest)| rest.is_empty())
        .and_then(|(r, _)| CommandId::derive(&payload.retry_key, &r).ok());
    identity == Some(entry.command)
        && entry
            .decided
            .as_ref()
            .is_none_or(|r| r.payload == Some(payload.admission_digest()))
}

/// The admission digest a selection names for each of its entries.
fn named_facts(decision: &SyncDecision) -> BTreeMap<CommandId, Digest32> {
    decision
        .entries
        .iter()
        .filter_map(|(c, e)| e.admission.map(|d| (*c, d)))
        .collect()
}

/// A selection's entries and their dependency edges, one unit each.
fn sync_work(decision: &SyncDecision) -> u64 {
    decision
        .entries
        .values()
        .map(|e| 1 + e.deps.len() as u64)
        .sum()
}

impl DeterministicMachine for Follower {
    type Event = Event;
    type Effect = Effect;

    fn step(&mut self, event: Event) -> Vec<Effect> {
        let failure = matches!(event, Event::Storage(StorageEvent::Failed { .. }));
        let mut effects = self.step_event(event);
        if self.sync_behind_execution.is_some() {
            effects.extend(self.retry_sync_behind_execution());
        }
        if !failure {
            let examine = core::mem::take(&mut self.sync_examine);
            if core::mem::take(&mut self.sync_reinstall) || examine {
                effects.extend(self.advance_sync());
            }
            // What the entries installed now unblock among the held
            // proposals.
            if examine {
                effects.extend(self.advance_pending());
            }
            if core::mem::take(&mut self.catch_up_reinstall) {
                effects.extend(self.rewrite_window());
            }
            effects.extend(self.carry_stale());
        }
        effects
    }
}

impl Follower {
    fn step_event(&mut self, event: Event) -> Vec<Effect> {
        match event {
            Event::Boot {
                boot_id,
                incarnation,
            } => {
                self.boot = Some(boot_id);
                self.alloc = Some(BarrierAllocator::new(incarnation, boot_id));
                self.outbox = Some(Outbox::new(boot_id));
                Vec::new()
            }
            Event::Admitted(request) => self.on_admitted(&request.frame, request.receipt.facts()),
            Event::Storage(event) => self.on_storage(&event),
            Event::Peer(message) => {
                // The authenticated sender at the exact incarnation the
                // transport bound; replies are addressed to it.
                let from = PeerId {
                    replica: message.provenance().from(),
                    incarnation: message.provenance().incarnation(),
                };
                self.on_peer(from, message.frame())
            }
            Event::Timer(_)
            | Event::Clock(_)
            | Event::ViewReady { .. }
            | Event::Entropy { .. }
            | Event::ConnectionClosed { .. } => Vec::new(),
        }
    }
}

/// Why a candidate gives its campaign up at binding
/// ([`Follower::refusal`]).
enum CampaignRefusal {
    /// A dependency the selection does not carry and this replica has
    /// not committed (task-d05).
    Behind(CommandId),
    /// A command this replica decided under other facts (task-d14).
    Conflict {
        command: CommandId,
        held: Digest32,
        selected: Digest32,
    },
    /// A dependency cycle among the selected entries (task-d21).
    Cycle(Vec<CommandId>),
}

/// A candidate's own decisions, from its table (task-d71), and what it
/// executed them with: its records while it holds them, then its durable
/// ledger, then the rows the runtime read (task-d77).
struct OwnDecisions<'a> {
    table: &'a CommandTable,
    ledger: &'a DurableLedger,
    rows: &'a BTreeMap<CommandId, Option<CommandRecord>>,
    /// Its payloads, in memory or durable: task-d121's condition 3 reads
    /// them, not a record's admission digest.
    payloads: &'a BTreeMap<CommandId, PayloadRecordV1>,
}

impl crate::recovery::CandidateDecisions for OwnDecisions<'_> {
    fn decided(&self, command: &CommandId) -> bool {
        self.table.phase_of(command) >= Some(Phase::Commit)
    }

    fn executed_before(&self, first: &CommandId, then: &CommandId) -> bool {
        self.table.executed_before(first, then)
    }

    fn executed(&self, command: &CommandId) -> crate::recovery::ExecutedFacts {
        use crate::recovery::ExecutedFacts;
        if let Some(record) = self.table.record(command) {
            return if record.phase >= Phase::Commit && record.payload.is_some() {
                ExecutedFacts::With(record.clone())
            } else {
                ExecutedFacts::No
            };
        }
        if !self.table.retired(command) {
            return ExecutedFacts::No;
        }
        // A commit is not written as a row, so the row of an executed
        // command can say ACCEPT; its dependencies are the ones it was
        // committed and executed with (`report_executed_as_committed`).
        let row = match self.ledger.record(command) {
            Some(record) => Some(record),
            None => match self.rows.get(command) {
                None => return ExecutedFacts::Unread,
                Some(row) => row.as_ref(),
            },
        };
        match row {
            Some(record) if record.payload.is_some() => ExecutedFacts::With(record.clone()),
            _ => ExecutedFacts::WithoutRow,
        }
    }

    fn holds_payload(&self, command: &CommandId, facts: Option<Digest32>) -> bool {
        self.payloads
            .get(command)
            .is_some_and(|p| facts.is_none_or(|d| p.admission_digest() == d))
    }
}

#[cfg(test)]
mod tests {
    //! The follower's next command (task-d107), counted: what a restarted
    //! voter behind the others holds is thousands of commits blocked on a
    //! command it lacks.

    use alloc::collections::BTreeSet;

    use coord_types::ids::{ClusterId, ConfigurationEpoch, DomainId, ReplicaIncarnation};

    use super::*;

    fn r(i: u8) -> ReplicaId {
        ReplicaId([i; 16])
    }

    /// With 2,000 commits restored behind a root no row names and one
    /// ready, a call examines one record.
    #[test]
    fn the_next_command_is_chosen_among_the_ready_records_only() {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let voters: BTreeSet<ReplicaId> = (0..3).map(r).collect();
        let genesis = Ballot {
            epoch,
            number: 0,
            leader: r(0),
        };
        let config = FollowerConfig {
            identity: ConfigurationIdentity {
                cluster: ClusterId([1; 16]),
                domain: DomainId([2; 16]),
                epoch,
                voters: voters.clone(),
                replica: r(1),
                incarnation: ReplicaIncarnation::new(1).unwrap(),
                store: coord_types::ids::StoreInstanceId(r(1).0),
                role: ReplicaRole::Voter,
            },
            quorum: BallotConfiguration::c2(epoch, genesis, voters, [r(0), r(1)].into()).unwrap(),
            genesis,
            frontend: PeerId {
                replica: ReplicaId([0xf0; 16]),
                incarnation: ReplicaIncarnation::ZERO,
            },
            capacity: 8,
        };
        let (rows, ready) = crate::commands::tests::blocked_behind_a_root(2_000);
        let follower =
            Follower::recover_with_syncs(config, None, None, rows, [], [], ExecutionPosition::ZERO);
        follower.table.take_examined();
        assert_eq!(follower.next_executable(), Some(ready));
        assert_eq!(follower.table.take_examined(), 1);
        assert!(follower.holds_unexecuted());
        assert_eq!(follower.unexecuted_held(), 2_001);
    }

    /// What a donor could give a follower (#236 review): of 700 commands
    /// in flight, undecided, and 5 committed and not executed, only the
    /// 5. Counted, the 700 made a follower at full load look behind to
    /// the catch-up pacer.
    #[test]
    fn work_in_flight_is_not_what_a_donor_could_give() {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let voters: BTreeSet<ReplicaId> = (0..3).map(r).collect();
        let genesis = Ballot {
            epoch,
            number: 0,
            leader: r(0),
        };
        let config = FollowerConfig {
            identity: ConfigurationIdentity {
                cluster: ClusterId([1; 16]),
                domain: DomainId([2; 16]),
                epoch,
                voters: voters.clone(),
                replica: r(1),
                incarnation: ReplicaIncarnation::new(1).unwrap(),
                store: coord_types::ids::StoreInstanceId(r(1).0),
                role: ReplicaRole::Voter,
            },
            quorum: BallotConfiguration::c2(epoch, genesis, voters, [r(0), r(1)].into()).unwrap(),
            genesis,
            frontend: PeerId {
                replica: ReplicaId([0xf0; 16]),
                incarnation: ReplicaIncarnation::ZERO,
            },
            capacity: 8,
        };
        let rows = crate::commands::tests::in_flight_beside_decided(700, 5);
        let follower =
            Follower::recover_with_syncs(config, None, None, rows, [], [], ExecutionPosition::ZERO);
        assert_eq!(follower.unexecuted_held(), 705);
        assert_eq!(follower.decided_unexecuted_held(), 5);
    }

    /// A voter's configuration and a selection of 2,000 ACCEPT entries it
    /// holds nothing for, for the tests that count what it lacks.
    fn lacking_two_thousand() -> (FollowerConfig, Ballot, BTreeMap<CommandId, SyncEntry>) {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let voters: BTreeSet<ReplicaId> = (0..3).map(r).collect();
        let genesis = Ballot {
            epoch,
            number: 0,
            leader: r(0),
        };
        let config = FollowerConfig {
            identity: ConfigurationIdentity {
                cluster: ClusterId([1; 16]),
                domain: DomainId([2; 16]),
                epoch,
                voters: voters.clone(),
                replica: r(1),
                incarnation: ReplicaIncarnation::new(1).unwrap(),
                store: coord_types::ids::StoreInstanceId(r(1).0),
                role: ReplicaRole::Voter,
            },
            quorum: BallotConfiguration::c2(epoch, genesis, voters, [r(0), r(1)].into()).unwrap(),
            genesis,
            frontend: PeerId {
                replica: ReplicaId([0xf0; 16]),
                incarnation: ReplicaIncarnation::ZERO,
            },
            capacity: 8,
        };
        let id = |n: u64| {
            let mut d = [0u8; 32];
            d[..8].copy_from_slice(&n.to_be_bytes());
            d[8] = 9;
            CommandId(Digest32(d))
        };
        let entries: BTreeMap<CommandId, SyncEntry> = (0..2_000u64)
            .map(|n| {
                let key = alloc::vec![(n % 5) as u8];
                (
                    id(n),
                    SyncEntry {
                        command: id(n),
                        phase: Phase::Accept,
                        deps: Vec::new(),
                        path: Digest32([3; 32]),
                        paths: alloc::vec![(key, Digest32([3; 32]))],
                        seqnum: n + 1,
                        admission: None,
                    },
                )
            })
            .collect();
        (config, genesis, entries)
    }

    /// A voter restarted behind a Sync of 2,000 entries it holds no
    /// payload for (task-d109). The runtime asks every turn how many
    /// payloads are missing, to at most an ask's worth: the count stops at
    /// that many commands, where the list it was read from walked every
    /// pending entry twice and sorted them all.
    #[test]
    fn the_missing_count_stops_at_an_asks_worth() {
        let (config, genesis, entries) = lacking_two_thousand();
        let decision = SyncDecision {
            ballot: genesis,
            source_ballot: genesis,
            entries,
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        let follower = Follower::recover_with_syncs(
            config,
            None,
            None,
            [],
            [],
            [(genesis, decision)],
            ExecutionPosition::ZERO,
        );
        assert_eq!(follower.missing_payloads().len(), 2_000);
        follower.missing_examined.set(0);
        let limit = crate::messages::MAX_PAYLOAD_TRANSFER;
        assert_eq!(follower.missing_payload_count(limit), limit);
        assert_eq!(follower.missing_examined.get(), limit as u64);
        assert_eq!(follower.missing_payload_count(5_000), 2_000);
    }

    /// Audit item 5 on #98: a candidate whose selection waits for
    /// payloads it lacks. The count read the campaign's part as a list
    /// built over the whole selection (0.40 ms a call at 2,000 entries,
    /// twice a turn). It stops at its limit there too.
    #[test]
    fn the_missing_count_stops_at_an_asks_worth_at_a_candidate() {
        let (config, genesis, entries) = lacking_two_thousand();
        let ballot = Ballot {
            number: 1,
            leader: r(1),
            ..genesis
        };
        let quorum = BallotConfiguration::c2_default(
            config.identity.epoch,
            ballot,
            config.identity.voters.clone(),
        )
        .unwrap();
        let decision = SyncDecision {
            ballot,
            source_ballot: genesis,
            entries,
            reproposed: BTreeSet::new(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        let mut follower =
            Follower::recover_with_syncs(config, None, None, [], [], [], ExecutionPosition::ZERO);
        follower.campaign = Some(Campaign::selected(quorum, decision));
        assert_eq!(follower.missing_payloads().len(), 2_000);
        follower.missing_examined.set(0);
        follower.selection_read.set(0);
        let limit = crate::messages::MAX_PAYLOAD_TRANSFER;
        assert_eq!(follower.missing_payload_count(limit), limit);
        assert_eq!(follower.missing_examined.get(), limit as u64);
        // Read from the selection no further than the count needed: built
        // whole first, it read all 2,000.
        assert_eq!(follower.selection_read.get(), limit as u64);
        assert_eq!(follower.missing_payload_count(5_000), 2_000);
    }

    /// task-d125 (seeds 19/3/507 and 19/3/2564): a re-proposal stands in
    /// for a dependency of an ACCEPT entry (task-d33), never of a COMMIT
    /// entry. The COMMIT entry's dependency was decided with it; proposed
    /// again it is decided a second time, so the selection is refused as
    /// `Behind`, whether the candidate holds it at PRE-ACCEPT or not at
    /// all. A candidate that committed it binds.
    #[test]
    fn a_commit_entry_naming_a_reproposal_is_behind() {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let ballot = Ballot {
            epoch,
            number: 12,
            leader: r(0),
        };
        let id = |n: u8| CommandId(Digest32([n; 32]));
        let (x, y) = (id(1), id(2));
        let held = |phase: Option<Phase>| {
            CommandTable::restore(
                None,
                phase.map(|phase| {
                    (
                        x,
                        crate::commands::CommandRecord {
                            phase,
                            deps: Vec::new(),
                            keys: alloc::vec![alloc::vec![1]],
                            payload: Some(Digest32([7; 32])),
                            paths: Vec::new(),
                            synced_seq: None,
                            path: crate::graph::empty_path(),
                        },
                    )
                }),
            )
        };
        let selection = |phase: Phase| SyncDecision {
            ballot,
            source_ballot: Ballot {
                number: 4,
                ..ballot
            },
            entries: [(
                y,
                SyncEntry {
                    command: y,
                    phase,
                    deps: alloc::vec![x],
                    path: Digest32([3; 32]),
                    paths: alloc::vec![(alloc::vec![2], Digest32([3; 32]))],
                    seqnum: 2,
                    admission: None,
                },
            )]
            .into(),
            reproposed: [x].into(),
            counted: Default::default(),
            nothing: Default::default(),
        };
        let refusal = |table: &CommandTable, phase: Phase| {
            Follower::refusal(table, &BTreeMap::new(), &selection(phase), true)
        };
        for holding in [Some(Phase::PreAccept), Some(Phase::Accept), None] {
            assert!(
                matches!(refusal(&held(holding), Phase::Commit), Some(CampaignRefusal::Behind(m)) if m == x),
                "COMMIT entry, x held at {holding:?}"
            );
            // The control: an ACCEPT entry's re-proposed dependency is
            // carried by the re-proposal (task-d33).
            assert!(
                refusal(&held(holding), Phase::Accept).is_none(),
                "ACCEPT entry, x held at {holding:?}"
            );
        }
        // A candidate that committed x binds: x keeps the dependencies it
        // was decided with, and the leader does not propose it again.
        for holding in [Phase::Commit, Phase::Executed] {
            assert!(
                refusal(&held(Some(holding)), Phase::Commit).is_none(),
                "{holding:?}"
            );
        }
    }

    /// task-d110 (audit item 1 on #98): the ledger sheds only what the
    /// table forgets, which is executed history, so a voter behind by more
    /// than the sweep's threshold holds that much committed and
    /// unexecuted through every sweep. Measured from a fixed size, every
    /// `applied` (which calls `forget_history`) then swept all of it: ten
    /// executions looked at 10,000, 20,000 and 40,000 entries at 500,
    /// 1,000 and 2,000 behind. Measured from what the last sweep left, the
    /// first execution sweeps once and the next nine sweep nothing,
    /// however far behind. The next sweep comes once half of what that one
    /// kept has been added or executed.
    #[test]
    fn a_voter_behind_sweeps_once_per_growth_of_half_what_it_keeps_not_per_execution() {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let voters: BTreeSet<ReplicaId> = (0..3).map(r).collect();
        let genesis = Ballot {
            epoch,
            number: 0,
            leader: r(0),
        };
        let config = FollowerConfig {
            identity: ConfigurationIdentity {
                cluster: ClusterId([1; 16]),
                domain: DomainId([2; 16]),
                epoch,
                voters: voters.clone(),
                replica: r(1),
                incarnation: ReplicaIncarnation::new(1).unwrap(),
                store: coord_types::ids::StoreInstanceId(r(1).0),
                role: ReplicaRole::Voter,
            },
            quorum: BallotConfiguration::c2(epoch, genesis, voters, [r(0), r(1)].into()).unwrap(),
            genesis,
            frontend: PeerId {
                replica: ReplicaId([0xf0; 16]),
                incarnation: ReplicaIncarnation::ZERO,
            },
            capacity: 8,
        };
        let id = |n: u64| {
            let mut d = [0u8; 32];
            d[..8].copy_from_slice(&n.to_be_bytes());
            d[8] = 7;
            CommandId(Digest32(d))
        };
        let mut swept = Vec::new();
        for behind in [500u64, 1_000, 2_000] {
            // Committed and waiting for their payloads: nothing here can
            // execute, so the table forgets none of it.
            let rows: Vec<(CommandId, CommandRecord)> = (0..behind)
                .map(|n| {
                    let key = alloc::vec![(n % 5) as u8];
                    (
                        id(n),
                        CommandRecord {
                            phase: Phase::Commit,
                            deps: Vec::new(),
                            keys: alloc::vec![key.clone()],
                            payload: Some(Digest32([4; 32])),
                            paths: alloc::vec![(key, Digest32([3; 32]))],
                            synced_seq: Some(n + 1),
                            path: Digest32([3; 32]),
                        },
                    )
                })
                .collect();
            let mut follower = Follower::recover_with_syncs(
                config.clone(),
                None,
                None,
                rows,
                [],
                [],
                ExecutionPosition::ZERO,
            );
            assert_eq!(follower.ledger.len(), behind as usize);
            follower.swept.set(0);
            // The first execution after the recovery: the ledger has
            // grown past the threshold from nothing, so it is swept once.
            follower.forget_history(id(u64::MAX));
            let first = follower.swept.get();
            assert!(first >= behind, "{first} entries over {behind} behind");
            // Nine more executions' worth of the call `applied` makes.
            for _ in 0..9 {
                follower.forget_history(id(u64::MAX));
            }
            assert_eq!(
                follower.ledger.len(),
                behind as usize,
                "nothing was forgotten"
            );
            swept.push(follower.swept.get() - first);
            // Executions alone bring the next sweep, half of what the
            // first kept later: a backlog that drains is reclaimed.
            for _ in 0..behind / 2 {
                follower.forget_history(id(u64::MAX));
            }
            assert_eq!(follower.swept.get(), 2 * first, "one more sweep");
        }
        // Before task-d110 each call looked at everything held, ten times
        // the ledger over ten calls. Now none of the nine after the first
        // looks at anything, at any distance behind.
        assert_eq!(swept, [0, 0, 0]);
    }
}
