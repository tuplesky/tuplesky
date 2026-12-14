//! The collector contract (design Sections 3.2, 4.3, 4.4; frozen in
//! `spec/collector-v1.md`).
//!
//! * **Fan-out** is parallel and direct: the canonical command goes to
//!   every voter of the configuration at once. The leader is one target
//!   among them, never a relay; nothing waits for a leader reply before
//!   the followers hear the command.
//! * **Evidence** is counted by voter identity through
//!   [`coord_consensus::VoteSet`]: the sender bound at negotiation must be
//!   the replica the acknowledgement claims, a second connection of the
//!   same identity is a duplicate, non-voters and out-of-fast-set fast
//!   acknowledgements are rejected, and only the ballot's leader may
//!   publish a release.
//! * **Release** needs both halves: the collector's own learning
//!   predicate over counted votes (fast: leader proposal plus path-equal
//!   fast-set members; slow: adoption by a majority including the
//!   leader) *and* the leader's release-gate result for the same epoch,
//!   ballot and command. A lone leader reply, a lone release, or a
//!   majority without the leader never releases tentative data.
//! * **Cancellation** detaches the caller and nothing else: the entry
//!   keeps collecting, its identity stays bound and the outcome, once
//!   established, is resolvable by `ResolveRequest`.
//! * **Dissemination** is the collector's obligation, not the caller's.
//!   Every voter is offered the submission, independently and without
//!   blocking; a destination whose queue is full or whose link is down
//!   refuses *delivery*, which is neither a rejection of the command nor
//!   a change of membership. While the command is unresolved this
//!   collector re-offers what could not be queued. All-voter targeting
//!   is required; all-voter acceptance is not, and nothing waits for it:
//!   release is the learning predicate plus the leader's release gate,
//!   exactly as before.
//! * **Bounds**: pending commands per domain are capped and unresolved
//!   entries are never evicted to make room; the retained submission
//!   envelopes are capped in bytes; resolved outcomes are kept in a
//!   bounded window. Capacity for both is reserved *before* anything is
//!   offered, so a refusal means nothing was sent by this attempt --
//!   and a destination refusing its queue afterwards never turns into
//!   "not executed".

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use coord_consensus::{
    BallotConfiguration, FastAck, Learned, ProtocolMessage, SubmissionRefusal, Vote, VoteError,
    VoteSet,
};
use coord_core::capability::{ReleasedResult, admission_digest};
use coord_core::event::{AdmittedRequest, PeerProvenance};
use coord_types::identity::Digest32;
use coord_types::ids::{
    Ballot, ConfigurationEpoch, ExecutionPosition, KvRevision, ReplicaId, SessionId,
};
use coord_types::wire_v1::{
    BoundedBytes, MessageV1, OutcomeV1, ResolveRequestV1, ResponseV1, decode_stream,
};
use coord_types::{CommandId, RetryKey};

use crate::clock::MonotonicMillis;
use crate::codes;

use crate::trace::{CollectorEvent, command_hex, replica_hex};
use crate::wire::{SubmitV1, submit_frame, submit_frame_answer_on_release, submit_frame_relayed};

/// The largest result a client can actually be handed: an API-class
/// frame, less room for the response's own fields and the frame header.
pub(crate) const MAX_DELIVERABLE_RESULT_BYTES: usize =
    (coord_types::wire_v1::KindRange::Api.max_frame_length() as usize) - 64 * 1024;

/// What a submission envelope may carry beyond its request's own bytes.
///
/// The undelivered-bytes budget is sized from the request limit, but
/// what the collector holds is the whole `Submit` frame: the request's
/// canonical encoding -- which the wire lets run up to 64 KiB past the
/// request limit, for the encoding's own tags and lengths -- inside a
/// `SubmitV1` beside the admission facts, with the retry key, deadline
/// and acknowledged floor, and the frame header. Those come to a few
/// hundred bytes; the allowance is the wire's 64 KiB twice over, so a
/// request at the limit always fits the slot it was admitted into.
pub const SUBMIT_ENVELOPE_ALLOWANCE: usize = 128 * 1024;

/// The undelivered-bytes budget of a collector that may hold
/// `max_pending` commands of requests up to `max_request_bytes`: one
/// whole submission envelope for each, request and allowance together.
///
/// Budgeting the request alone refused a legal request near the limit
/// when only one command may be pending -- the envelope around it is
/// what is held, and it is larger than the request by a constant.
pub const fn undelivered_budget(max_pending: usize, max_request_bytes: usize) -> usize {
    max_pending.saturating_mul(max_request_bytes.saturating_add(SUBMIT_ENVELOPE_ALLOWANCE))
}

/// Configuration of one domain's collector.
#[derive(Clone, Debug)]
pub struct CollectorConfig {
    /// The current ballot configuration (voters, leader, fast set).
    pub quorum: BallotConfiguration,
    /// Commands pending at once (per domain).
    pub max_pending: usize,
    /// Resolved outcomes retained for retries and resolution.
    pub max_resolved: usize,
    /// Submission envelope bytes this collector will hold at once for
    /// commands it still owes a destination.
    ///
    /// The second half of the admission reservation, and the one a
    /// count alone cannot express: what re-offering costs is the
    /// envelopes, and one large command is not one small one. Reserved
    /// before any destination is offered and released the moment the
    /// command owes nobody -- either because every voter took it or
    /// because it settled.
    pub max_undelivered_bytes: usize,
}

/// The parallel fan-out of one submission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FanOut {
    /// Command.
    pub command: CommandId,
    /// Retry key.
    pub retry_key: RetryKey,
    /// The voters this offer is for.
    ///
    /// Every voter of the configuration on the first offer. A re-offer
    /// names only the destinations that still owe an enqueue, which is
    /// what keeps a repeat from costing the voters that already took it.
    pub targets: Vec<ReplicaId>,
    /// The `Submit` frame.
    ///
    /// Shared rather than owned, because the collector keeps this exact
    /// envelope for as long as it may have to offer it again. A
    /// re-offer is another delivery attempt for the original
    /// submission: the same command identity, retry key, canonical
    /// request, admission facts and acknowledged sequence floor. It is
    /// never rebuilt from current session state, which would mint fresh
    /// admission facts for a command already submitted under others.
    pub frame: Arc<[u8]>,
}

/// What one destination did with one offer of a submission.
///
/// This is delivery, not consensus. `Queued` says an ingress accepted
/// responsibility for the frame; it is not a vote, not durability and
/// not application, and a destination that later fails or makes no
/// progress is still the same-identity retry and recovery problem it
/// always was. The reasons are kept apart because they need different
/// treatment, which is the whole point of reporting them separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OfferOutcome {
    /// The destination's ingress took the frame.
    Queued,
    /// The destination is a live voter with no room right now. Delivery
    /// backpressure: offer it again.
    Saturated,
    /// There is no route to the destination at the moment. A network
    /// fact, and also transient: offer it again.
    Unreachable,
    /// The committed configuration does not name this replica as a
    /// voter of this domain. A disagreement between the plan and the
    /// configuration, which repeating cannot fix: it is not retried on
    /// the congestion schedule, and only a reconfiguration revisits it.
    NotACommittedVoter,
    /// The frame can never reach this destination as it stands -- it
    /// does not fit what the route may carry. Permanent for this
    /// envelope, so retrying it forever would be a busy loop with a
    /// known answer.
    Undeliverable,
}

impl OfferOutcome {
    /// Whether offering this destination again could plausibly differ.
    const fn worth_repeating(self) -> bool {
        matches!(self, OfferOutcome::Saturated | OfferOutcome::Unreachable)
    }
}

/// What an offer of one command's submission actually achieved.
///
/// Handed back to the collector by whoever holds the sockets, so the
/// obligation to re-offer lives beside the pending command rather than
/// in the runtime that happened to make the attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offered {
    /// The command the offer was for.
    pub command: CommandId,
    /// One outcome per destination the offer named.
    pub outcomes: Vec<(ReplicaId, OfferOutcome)>,
}

/// What one destination still owes this command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owed {
    /// The ingress took it. Nothing further is owed by delivery.
    Queued,
    /// Not taken, and worth offering again at `next` with `attempts`
    /// behind it.
    Missed {
        attempts: u32,
        next: MonotonicMillis,
        why: OfferOutcome,
    },
    /// Not taken, and not on the congestion schedule: a configuration
    /// disagreement or an envelope this route can never carry. Held so
    /// it can be reported at settlement rather than forgotten, and
    /// revisited only by a reconfiguration.
    Stalled(OfferOutcome),
}

/// The delivery state of one pending command's submission.
struct Dissemination {
    /// The exact envelope that was submitted, kept while anything is
    /// owed. `None` once every destination has taken it, which is what
    /// releases the bytes reserved for it.
    envelope: Option<Arc<[u8]>>,
    /// Bytes this command has reserved against the byte budget. Held
    /// separately from `envelope` so releasing is a single subtraction
    /// that cannot drift from what was added.
    reserved: usize,
    /// What each planned destination owes, in replica order.
    owed: BTreeMap<ReplicaId, Owed>,
}

/// Reported by its shape, never its contents: the envelope is a
/// caller's request, and a debug format that printed it would put one
/// in every log line that ever formats a collector.
impl core::fmt::Debug for Dissemination {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Dissemination")
            .field("envelope_bytes", &self.envelope.as_ref().map(|e| e.len()))
            .field("reserved", &self.reserved)
            .field("owed", &self.owed)
            .finish()
    }
}

impl Dissemination {
    /// Destinations that have not taken the frame, for any reason.
    fn missing(&self) -> Vec<ReplicaId> {
        self.owed
            .iter()
            .filter(|(_, owed)| !matches!(owed, Owed::Queued))
            .map(|(r, _)| *r)
            .collect()
    }

    /// Whether anything is still owed and worth another offer.
    fn outstanding(&self) -> bool {
        self.owed
            .values()
            .any(|owed| matches!(owed, Owed::Missed { .. }))
    }
}

/// How long a destination waits before the first repeat, in
/// milliseconds.
///
/// Milliseconds of a **monotonic** reading ([`MonotonicMillis`]), the
/// same reading the deadline path takes, and deliberately not the wall
/// clock that authenticates a token: a retry schedule built on a clock
/// that can step is a retry schedule that can stall or stampede. The
/// caller supplies it; this crate holds no clock of its own.
///
/// A floor, not a rate. A queue that was full a moment ago is often
/// free a moment later, so the first repeat is soon; what must not
/// happen is a repeat per turn, which would spend the lane on the
/// retries instead of on the drain that ends them.
const OFFER_FLOOR_MILLIS: u64 = 25;

/// The longest a destination waits between repeats, in milliseconds.
///
/// Doubling stops here. A destination that has refused many times in a
/// row is congested or gone, and the cost of finding out is one frame a
/// second rather than a frame per floor for as long as it lasts.
///
/// Public because a voter's side has to outlast it. A voter that
/// acknowledged a command before the submission naming its submitter
/// arrived holds that evidence for the submission to place it, and a
/// hold shorter than this schedule would expire between two repeats --
/// so the frame would land on a voter with nothing left to hand over,
/// and the acknowledgement would be lost for good.
pub const OFFER_CEILING_MILLIS: u64 = 1_000;

/// How long a pending command may hold neither half of a release --
/// neither the learning predicate nor the leader's release -- before it
/// is submitted to every voter again, in milliseconds (task-d22).
///
/// A voter answers a submission it already holds by publishing its
/// evidence again, or by saying why it refuses it, so asking again is how
/// an entry whose evidence was lost, dropped with a closed connection or
/// voided by a ballot change gets it back. Well past the offer ceiling,
/// so an ordinary command whose evidence is on its way is never asked
/// twice. From the second time on, the entry may also be settled from
/// this node's durable record of the command, if it has one.
pub const SOLICIT_AFTER_MILLIS: u64 = 5 * OFFER_CEILING_MILLIS;

/// How long a command answered on the release alone (task-d100, step A)
/// may hold neither half of a release before it is submitted again to
/// its ballot's leader only, once, in milliseconds (#204 review).
///
/// Such a command has no votes at this collector, so a lost release is
/// what it waits on, and only the leader can publish that again. One
/// frame, once a command, bounds what this costs under overload; the
/// all-voter solicit at [`SOLICIT_AFTER_MILLIS`] stays as it is, and this
/// one doesn't count toward settling from the record, so a collector
/// whose view of the leader is stale ends as it would without it.
pub const SOLICIT_LEADER_AFTER_MILLIS: u64 = OFFER_CEILING_MILLIS;

/// How long a relayed entry (task-d102, task-d100's step B) waits on its
/// leader before the collector acts on it, in milliseconds: at the first
/// bound it asks a leader that took the entry again, and otherwise, or at
/// the next bound, it fans out.
///
/// A relayed submission reaches one voter, so a leader that went away,
/// or a view of the leader that is stale, would hold it until the
/// all-voter solicit -- and that one goes to the leader alone too.
///
/// At this bound, an entry whose leader took the relayed frame is
/// submitted to that leader alone again, once (storm fix 3 on #185). The
/// leader is the one voter that can publish a lost release again: an
/// exact duplicate makes it do so once it has executed the command. One
/// frame, where fanning out is a frame to every follower and their
/// evidence back, and the followers are where a full table drops
/// relayed payloads.
///
/// Past the bound again, or at the first bound for an entry its leader
/// never took (the link refused it or went away), the entry is submitted
/// as it would have been without the relay, and the voters' own
/// acknowledgements to their leader decide it. A leader that answers
/// that it isn't leading ([`SubmissionRefusal::NotLeading`]) brings the
/// fan-out forward to at once, without asking it again.
pub const RELAY_FALLBACK_MILLIS: u64 = OFFER_CEILING_MILLIS;

/// What a submission produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Submitted {
    /// New work: fan out.
    FanOut(FanOut),
    /// A retry of a pending command: the caller is re-attached, nothing
    /// is sent again.
    Attached {
        /// Command.
        command: CommandId,
    },
    /// A retry of a resolved command: the retained outcome.
    Resolved(ResponseV1),
}

/// Why a submission was refused. Nothing was sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitRefusal {
    /// The admitted frame is not a canonical request.
    Malformed,
    /// The retry key is bound to another payload.
    RequestIdentityConflict {
        /// Identity bound first.
        bound: CommandId,
    },
    /// The domain is at its pending bound.
    Backpressure {
        /// Commands pending.
        pending: usize,
    },
}

/// Why evidence was not counted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvidenceError {
    /// The acknowledgement claims a replica other than the bound sender.
    SenderMismatch {
        /// Bound sender.
        sender: ReplicaId,
        /// Claimed replica.
        claimed: ReplicaId,
    },
    /// No pending command of that identity.
    UnknownCommand,
    /// A release from someone other than the ballot's leader.
    NotLeader {
        /// Sender.
        sender: ReplicaId,
    },
    /// A release for another epoch.
    WrongEpoch,
    /// A release for another ballot.
    WrongBallot,
    /// The vote set rejected the acknowledgement.
    Vote(VoteError),
    /// Not an evidence message (a recovery or transfer message).
    NotEvidence,
    /// A second, different release for the command.
    ReleaseMismatch,
    /// Evidence from a replica that is not a voter of the current
    /// configuration (task-d22), or from a link bound under any role but
    /// a voter's (design Section 10.1).
    NotAVoter {
        /// Sender.
        sender: ReplicaId,
    },
    /// The leader's release of a command this collector already answered
    /// says something else than the answer it gave (task-d12).
    ///
    /// The answer came from this node's own record of the command, before
    /// the release arrived. The two disagree only if this node executed the
    /// command in another order than the leader, and then the caller was
    /// told something the domain did not decide. The node stops, as it does
    /// when a record contradicts a release it holds, and says what it
    /// compared (task-d17).
    ///
    /// Also a voter's `DecidedNothing` against a final release of
    /// anything else, held or answered from, in whichever order the two
    /// arrive (task-d121, [`MismatchCheck::DecidedNothingAgainstRelease`]).
    AnsweredOtherwise(Box<Mismatch>),
}

/// What a release still waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HoldReason {
    /// The learning predicate does not hold over counted votes.
    AwaitingVotes,
    /// The leader's release-gate result has not arrived.
    AwaitingRelease,
    /// A voter refused the submission in a way only the command's
    /// durable record can answer: it holds the command under other
    /// admission facts, or executed it long ago and forgot its payload
    /// (task-d22). The entry is settled from this node's record.
    AwaitingRecord,
    /// A command answered on the release alone holds a release it may
    /// not be answered on (task-d100, step A): a speculative one, or one
    /// naming another admission than the one it was submitted under. It
    /// is settled from this node's record against that release, or by a
    /// voter's refusal, as one holding a release without learning is.
    ReleaseNotAnswerable,
}

/// A released result for a caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Release {
    /// Retry key.
    pub retry_key: RetryKey,
    /// Command.
    pub command: CommandId,
    /// Session that submitted it.
    pub session: SessionId,
    /// The response frame payload.
    pub response: ResponseV1,
    /// Whether it preceded materialization.
    pub speculative: bool,
    /// Whether the collector learned on the fast path.
    pub fast: bool,
    /// Whether a caller is still attached.
    pub attached: bool,
}

/// Progress after evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Progress {
    /// Still pending.
    Held(HoldReason),
    /// Released now.
    Released(Release),
    /// Already released earlier; the evidence changed nothing.
    Settled,
}

/// Resolution of an identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution {
    /// The established outcome.
    Outcome(ResponseV1),
    /// Bound and still collecting.
    Pending,
    /// The retry key is bound to another payload.
    Conflict {
        /// Identity bound.
        bound: CommandId,
    },
    /// Never seen here, or beyond the retained window.
    Unknown,
}

/// A command whose client deadline passed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Expired {
    /// Retry key.
    pub retry_key: RetryKey,
    /// Command.
    pub command: CommandId,
    /// Session.
    pub session: SessionId,
}

/// Why the durable record of a command's execution did not settle it
/// here (task-c02).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SettleError {
    /// Not pending here: never submitted through this collector, or
    /// already resolved and beyond the retained window.
    NotPending,
    /// Nothing of this collector's own corroborates the record -- neither
    /// the learning predicate nor the leader's release. The record alone
    /// is deliberately not enough here; a caller's retry is answered from
    /// it directly, before anything is submitted, and that is the path
    /// for a command this collector holds nothing for.
    Uncorroborated,
    /// The release this collector holds and the record disagree on what
    /// the command produced. Neither is believed over the other, and both
    /// are carried out, for the stop to say what it compared (task-d17).
    Mismatch(Box<Mismatch>),
}

/// A leader's release of a command and this node's own execution of it,
/// disagreeing (task-d17).
///
/// This node's side is its own record of the command, or the answer this
/// collector already gave from a record or an earlier release. Both are
/// carried whole, so a node that stops on the disagreement can say what
/// it compared rather than only that the comparison failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    /// The command.
    pub command: CommandId,
    /// Which comparison it was.
    pub check: MismatchCheck,
    /// What the leader's release says.
    pub release: Said,
    /// What this node's record, or the answer it gave, says.
    pub own: Said,
    /// Which of the compared fields differ.
    pub differs: Differs,
}

/// Which comparison a [`Mismatch`] comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MismatchCheck {
    /// A release this collector holds, against this node's own record of
    /// the command (task-d06).
    HeldReleaseAgainstRecord,
    /// A release that arrived after this collector answered, against the
    /// answer it gave (task-d12).
    LateReleaseAgainstAnswer,
    /// A command this node pulled from a peer's executed history, its own
    /// execution against the one the peer served with it (task-d08). The
    /// release side is the donor's execution.
    CatchUpAgainstDonor,
    /// A voter's word that the command was decided as nothing (task-d121),
    /// against a final release this collector held or answered from that
    /// says something else, in either order (Astra on #328). The own side
    /// is the canonical refusal at the release's position.
    DecidedNothingAgainstRelease,
}

/// What one side of a [`Mismatch`] says the command produced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Said {
    /// The release it came from; `None` for this node's own record of the
    /// command, which nobody released.
    pub release: Option<ReleaseOrigin>,
    /// Execution position.
    pub position: ExecutionPosition,
    /// KV revision.
    pub revision: Option<KvRevision>,
    /// Result digest.
    pub result_digest: Digest32,
    /// Length in bytes of the response it carries.
    pub response_len: usize,
}

/// Where a released result came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReleaseOrigin {
    /// The replica that sent the release.
    pub sender: ReplicaId,
    /// Its configuration epoch.
    pub epoch: ConfigurationEpoch,
    /// Its ballot.
    pub ballot: Ballot,
    /// Whether it preceded materialization.
    pub speculative: bool,
}

/// Which compared fields of a [`Mismatch`] differ. The release's sender,
/// epoch, ballot and speculative flag are shown, not compared.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Differs {
    /// The execution positions.
    pub position: bool,
    /// The KV revisions.
    pub revision: bool,
    /// The result digests.
    pub result_digest: bool,
    /// The response bytes.
    pub response: bool,
}

impl Differs {
    /// Whether any compared field differs.
    pub const fn any(&self) -> bool {
        self.position || self.revision || self.result_digest || self.response
    }

    /// The names of the fields that differ, in a fixed order.
    pub fn names(&self) -> Vec<&'static str> {
        [
            (self.position, "position"),
            (self.revision, "revision"),
            (self.result_digest, "result digest"),
            (self.response, "response"),
        ]
        .into_iter()
        .filter_map(|(differs, name)| differs.then_some(name))
        .collect()
    }
}

impl Said {
    fn released(sender: ReplicaId, released: &ReleasedResult) -> Self {
        let established = released.established();
        Said {
            release: Some(ReleaseOrigin {
                sender,
                epoch: established.epoch(),
                ballot: established.ballot(),
                speculative: released.speculative(),
            }),
            position: established.position(),
            revision: established.revision(),
            result_digest: established.result_digest(),
            response_len: released.response().len(),
        }
    }

    /// The canonical refusal of a decided nothing (task-d121) at
    /// `position`: what a voter's `DecidedNothing` says, compared at the
    /// position a release names, since the refusal names none.
    fn decided_nothing(position: ExecutionPosition) -> Self {
        Said {
            release: None,
            position,
            revision: None,
            result_digest: coord_storage::retry::decided_nothing_digest(),
            response_len: coord_storage::retry::decided_nothing_response().len(),
        }
    }

    /// The fields of `self` and `other` that differ, the response bytes
    /// aside: `Said` carries only their length, and the caller compares
    /// the bytes.
    fn differs(&self, other: &Said) -> Differs {
        Differs {
            position: self.position != other.position,
            revision: self.revision != other.revision,
            result_digest: self.result_digest != other.result_digest,
            response: false,
        }
    }
}

#[derive(Debug)]
struct Pending {
    retry_key: RetryKey,
    session: SessionId,
    /// Digest of the admission this collector submitted the command
    /// with. Evidence counted for the command must agree with it: a
    /// voter that acknowledged the same identity under other attested
    /// facts did not acknowledge this request.
    admission: coord_types::identity::Digest32,
    votes: VoteSet,
    /// The leader's release, with the replica it came from.
    released: Option<(ReplicaId, ReleasedResult)>,
    attached: bool,
    deadline: Option<MonotonicMillis>,
    timed_out: bool,
    /// What each voter still owes this command by way of taking the
    /// submission. Independent of `votes`: a destination that took the
    /// frame has not voted, and a destination that never took it may
    /// still have learned the command from the leader.
    ///
    /// Bound to the *command*, not to the caller: a caller that times
    /// out or disconnects is detached and this obligation stays, which
    /// is the rule that keeps a client deadline from silently becoming
    /// the lifetime of work the domain has accepted.
    dissemination: Dissemination,
    /// The submission, kept until the command settles so it can be sent
    /// again to ask for evidence (task-d22). `dissemination` lets go of
    /// its copy once every voter has taken it; this is the same bytes.
    frame: Arc<[u8]>,
    /// When the entry is next submitted again if it still holds neither
    /// half of a release (task-d22).
    solicit_at: MonotonicMillis,
    /// How many times it has been.
    solicited: u32,
    /// When a marked entry is submitted again to its ballot's leader
    /// alone, once, if it still holds neither half of a release
    /// ([`SOLICIT_LEADER_AFTER_MILLIS`]); `None` for an unmarked entry
    /// and once it has been.
    solicit_leader_at: Option<MonotonicMillis>,
    /// Whether this node's durable record of the command may settle it
    /// with nothing of the collector's own to corroborate it: a voter
    /// refused it in a way only the record answers, it was asked for
    /// more than once, or a ballot change voided what it held (task-d22).
    from_record: bool,
    /// Whether it was submitted as answered on the leader's release
    /// alone (task-d100, step A): the voters send this frontend no
    /// evidence for it, so it is answered on a final release whose
    /// admission is the one it was submitted under.
    marked: bool,
    /// Whether it is still relayed to its ballot's leader alone
    /// (task-d102, task-d100's step B): `frame` is the relayed
    /// submission, and every voter but the leader is no destination.
    relayed: bool,
    /// When a relayed entry still waiting is next acted on
    /// ([`RELAY_FALLBACK_MILLIS`]): asked of its leader again, or fanned
    /// out as a step-A submission. `None` once it has been fanned out,
    /// and for an entry never relayed.
    relay_fallback_at: Option<MonotonicMillis>,
    /// Whether a relayed entry's leader was asked again at the bound, or
    /// said it isn't leading: either way, the next bound fans it out.
    relay_asked_leader: bool,
    /// The step-A submission a relayed entry falls back to: the same
    /// payload under the answer-on-release version.
    fanout_frame: Option<Arc<[u8]>>,
}

/// The collector of one domain.
#[derive(Debug)]
pub struct Collector {
    config: CollectorConfig,
    pending: BTreeMap<CommandId, Pending>,
    bindings: BTreeMap<RetryKey, CommandId>,
    /// Answers given, for retries and resolution, with the execution
    /// they were given from: a late release is compared with both
    /// (task-d12), and a stop on the comparison shows both (task-d17).
    ///
    /// The response alone does not say where the command executed. Two
    /// executions at different positions can answer with the same bytes,
    /// and an answer over the deliverable bound is the same
    /// `RESULT_TOO_LARGE` whatever it replaced.
    ///
    /// The execution is `None` for a decided nothing settled from one
    /// voter's `DecidedNothing` (task-d121): its canonical refusal names
    /// no position, and nothing here learned one.
    resolved: BTreeMap<RetryKey, (CommandId, ResponseV1, Option<Said>)>,
    resolved_order: VecDeque<RetryKey>,
    /// The golden event trace, kept only by a collector made with
    /// [`Collector::traced`]: it grows with every transition and nothing
    /// in the daemon reads it.
    trace: Option<Vec<CollectorEvent>>,
    /// Envelope bytes reserved by commands that still owe a
    /// destination. The sum of every pending entry's `reserved`, kept
    /// incrementally so admission is a comparison rather than a walk.
    undelivered_bytes: usize,
    /// Where the next round of repeats starts looking, so one
    /// destination's congestion cannot spend the whole budget on the
    /// same command every turn.
    offer_cursor: usize,
    /// Whether new submissions are marked as answered on the leader's
    /// release alone (task-d100, step A): while this collector's node
    /// reads `Feature::AnswerOnRelease` active.
    answer_on_release: bool,
    /// Evidence frames taken for commands submitted as answered on the
    /// release alone (diagnostic, #204 review): what a voter that learned
    /// such a command from the leader's proposal alone still sends.
    evidence_for_marked: u64,
    /// Early solicits sent to the leader alone for marked entries still
    /// waiting at [`SOLICIT_LEADER_AFTER_MILLIS`] (diagnostic, #204
    /// review): the commands whose release took over a second.
    early_solicits: u64,
    /// Whether marked submissions are relayed to the leader alone
    /// (task-d102, task-d100's step B): while this collector's node reads
    /// `Feature::BatchedRound` active. Only beside `answer_on_release`.
    relay: bool,
    /// Relayed entries fanned out to every voter (diagnostic, task-d102):
    /// at [`RELAY_FALLBACK_MILLIS`], or at once on a `NotLeading`.
    relay_fallbacks: u64,
    /// Relayed entries asked of their leader alone again at
    /// [`RELAY_FALLBACK_MILLIS`] (diagnostic, storm fix 3).
    relay_leader_asks: u64,
    /// `NotLeading` refusals taken for relayed entries (diagnostic).
    not_leading: u64,
    /// Submissions sent to the leader alone (diagnostic, task-d102).
    relayed: u64,
}

impl Collector {
    /// A collector under `config`.
    pub const fn new(config: CollectorConfig) -> Self {
        Collector {
            config,
            pending: BTreeMap::new(),
            bindings: BTreeMap::new(),
            resolved: BTreeMap::new(),
            resolved_order: VecDeque::new(),
            trace: None,
            undelivered_bytes: 0,
            offer_cursor: 0,
            answer_on_release: false,
            evidence_for_marked: 0,
            early_solicits: 0,
            relay: false,
            relay_fallbacks: 0,
            relay_leader_asks: 0,
            not_leading: 0,
            relayed: 0,
        }
    }

    /// The current ballot configuration.
    pub const fn quorum(&self) -> &BallotConfiguration {
        &self.config.quorum
    }

    /// Commands pending.
    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// The admission digest `command` was submitted under, while it is
    /// outstanding: what evidence for it has to agree with.
    pub fn admission(&self, command: &CommandId) -> Option<coord_types::identity::Digest32> {
        self.pending.get(command).map(|p| p.admission)
    }

    /// Mark the commands submitted from now on as answered on the
    /// leader's release alone, or stop (task-d100, step A). Entries
    /// already pending keep what they were submitted as, so marked and
    /// unmarked commands mix while the feature activates and neither
    /// waits for evidence nobody sends.
    pub fn set_answer_on_release(&mut self, on: bool) {
        self.answer_on_release = on;
    }

    /// Whether new submissions are marked as answered on the release.
    pub const fn answers_on_release(&self) -> bool {
        self.answer_on_release
    }

    /// Relay the marked submissions made from now on to the ballot's
    /// leader alone, or stop (task-d102, task-d100's step B). Only marked
    /// ones: a submission relayed is answered on the release alone, so
    /// this does nothing while [`Collector::set_answer_on_release`] is
    /// off. Entries already pending keep how they were submitted.
    pub fn set_relay(&mut self, on: bool) {
        self.relay = on;
    }

    /// Whether new marked submissions are relayed to the leader alone.
    pub const fn relays(&self) -> bool {
        self.relay && self.answer_on_release
    }

    /// Relayed entries fanned out to every voter (task-d102): at
    /// [`RELAY_FALLBACK_MILLIS`] or on a leader's `NotLeading`.
    pub const fn relay_fallbacks(&self) -> u64 {
        self.relay_fallbacks
    }

    /// Relayed entries asked of their leader alone again at
    /// [`RELAY_FALLBACK_MILLIS`], before any fan-out (storm fix 3): one
    /// frame each, where a fan-out is one to every follower.
    pub const fn relay_leader_asks(&self) -> u64 {
        self.relay_leader_asks
    }

    /// `NotLeading` refusals this collector took for relayed entries.
    pub const fn not_leading(&self) -> u64 {
        self.not_leading
    }

    /// Submissions this collector sent to the leader alone (task-d102).
    pub const fn relayed(&self) -> u64 {
        self.relayed
    }

    /// Evidence frames this collector took for commands it submitted as
    /// answered on the release alone, while they were pending (#204
    /// review): the acknowledgements that still reach a frontend for
    /// them, from voters that learned them from the leader's proposal
    /// alone. One that arrives after the answer is counted as settled
    /// evidence, not here.
    pub const fn evidence_for_marked(&self) -> u64 {
        self.evidence_for_marked
    }

    /// Early solicits this collector sent to its ballot's leader alone,
    /// one at most for each marked entry (#204 review): how many commands
    /// waited past [`SOLICIT_LEADER_AFTER_MILLIS`] for their release,
    /// which is the frames the early solicit costs under overload.
    pub const fn early_solicits(&self) -> u64 {
        self.early_solicits
    }

    /// Whether `command` is outstanding here.
    pub fn is_pending(&self, command: &CommandId) -> bool {
        self.pending.contains_key(command)
    }

    /// A collector under `config` that keeps its golden event trace,
    /// for the tests and differential runs that read it.
    pub fn traced(config: CollectorConfig) -> Self {
        Collector {
            trace: Some(Vec::new()),
            ..Collector::new(config)
        }
    }

    /// The transitions so far: empty unless made with
    /// [`Collector::traced`].
    pub fn trace(&self) -> &[CollectorEvent] {
        self.trace.as_deref().unwrap_or_default()
    }

    /// Take the transitions so far: empty unless made with
    /// [`Collector::traced`].
    pub fn take_trace(&mut self) -> Vec<CollectorEvent> {
        self.trace.as_mut().map(std::mem::take).unwrap_or_default()
    }

    /// Submit an admitted request at `now`, the monotonic reading its
    /// deadline is measured from.
    pub fn submit(
        &mut self,
        now: MonotonicMillis,
        admitted: &AdmittedRequest,
    ) -> Result<Submitted, SubmitRefusal> {
        self.submit_since(now, now, admitted)
    }

    /// Whether `key` is bound to a command here: one being collected, or
    /// one whose result is retained.
    pub fn is_bound(&self, key: &RetryKey) -> bool {
        self.bindings.contains_key(key)
    }

    /// Whether `key`'s outcome is retained here for retries and
    /// resolution: a frame naming it is answered from what the command
    /// produced, not from anything still to happen.
    pub fn retains(&self, key: &RetryKey) -> bool {
        self.resolved.contains_key(key)
    }

    /// Retry keys bound to a command here: being collected, or retained.
    pub fn bound(&self) -> usize {
        self.bindings.len()
    }

    /// Submit at `now` a request admitted at `since`, its client deadline
    /// measured from `since`: a read that waited on its leader first
    /// (task-d50) keeps the deadline it was admitted with.
    pub fn submit_since(
        &mut self,
        now: MonotonicMillis,
        since: MonotonicMillis,
        admitted: &AdmittedRequest,
    ) -> Result<Submitted, SubmitRefusal> {
        let request = match decode_stream(&admitted.frame).as_deref() {
            Ok([MessageV1::Request(r)]) => r.clone(),
            _ => return Err(SubmitRefusal::Malformed),
        };
        let (_, command) = request.command().map_err(|_| SubmitRefusal::Malformed)?;
        let key = request.retry_key;
        let sequence = key.request_sequence.get();
        if let Some(bound) = self.bindings.get(&key).copied() {
            if bound != command {
                record(&mut self.trace, || CollectorEvent::Refused {
                    sequence,
                    reason: "request-identity-conflict".into(),
                });
                return Err(SubmitRefusal::RequestIdentityConflict { bound });
            }
            if let Some((_, response, _)) = self.resolved.get(&key) {
                record(&mut self.trace, || CollectorEvent::Retained {
                    command: command_hex(&command),
                    sequence,
                });
                return Ok(Submitted::Resolved(response.clone()));
            }
            if let Some(entry) = self.pending.get_mut(&command) {
                entry.attached = true;
                entry.timed_out = false;
                entry.deadline = deadline(since, request.deadline_ms);
                record(&mut self.trace, || CollectorEvent::Attached {
                    command: command_hex(&command),
                    sequence,
                });
                return Ok(Submitted::Attached { command });
            }
            // Bound but neither pending nor resolved: the retained window
            // moved past it; it is new work again under the same identity.
        }
        if self.pending.len() >= self.config.max_pending {
            record(&mut self.trace, || CollectorEvent::Refused {
                sequence,
                reason: "backpressure".into(),
            });
            return Err(SubmitRefusal::Backpressure {
                pending: self.pending.len(),
            });
        }
        let marked = self.answer_on_release;
        let relayed = marked && self.relay;
        let submit = SubmitV1 {
            receipt: admitted.receipt.facts(),
            request: request.clone(),
        };
        let frame = if relayed {
            submit_frame_relayed(&submit)
        } else if marked {
            submit_frame_answer_on_release(&submit)
        } else {
            submit_frame(&submit)
        }
        .map_err(|_| SubmitRefusal::Malformed)?;
        // What a relayed entry falls back to: the step-A submission.
        let fanout_frame = if relayed {
            let f =
                submit_frame_answer_on_release(&submit).map_err(|_| SubmitRefusal::Malformed)?;
            Some(Arc::<[u8]>::from(f.into_boxed_slice()))
        } else {
            None
        };
        // The second half of the reservation, and the last point at
        // which refusing is honest. Accepting a command means owing its
        // dissemination until it settles, and that obligation is the
        // envelope: reserve it here, before a single destination has
        // been offered anything, so a refusal is a statement that
        // nothing was sent by this attempt. Past this line no
        // destination's answer may turn into a refusal of the command,
        // because by then it may be anywhere.
        let bytes = frame.len();
        if self.undelivered_bytes.saturating_add(bytes) > self.config.max_undelivered_bytes {
            record(&mut self.trace, || CollectorEvent::Refused {
                sequence,
                reason: "undelivered-bytes".into(),
            });
            return Err(SubmitRefusal::Backpressure {
                pending: self.pending.len(),
            });
        }
        let frame: Arc<[u8]> = Arc::from(frame.into_boxed_slice());
        // A relayed submission goes to its ballot's leader alone.
        let targets: Vec<ReplicaId> = if relayed {
            self.relayed += 1;
            vec![self.config.quorum.leader()]
        } else {
            self.config.quorum.voters().iter().copied().collect()
        };
        self.undelivered_bytes += bytes;
        self.bindings.insert(key, command);
        self.pending.insert(
            command,
            Pending {
                retry_key: key,
                session: admitted.receipt.session(),
                admission: admission_digest(Some(&admitted.receipt.facts()), request.ack_through),
                votes: VoteSet::new(self.config.quorum.clone(), command),
                released: None,
                attached: true,
                deadline: deadline(since, request.deadline_ms),
                timed_out: false,
                frame: Arc::clone(&frame),
                solicit_at: now.plus(SOLICIT_AFTER_MILLIS),
                solicited: 0,
                // A relayed entry goes to the leader alone already; it
                // falls back to fan-out instead.
                solicit_leader_at: (marked && !relayed)
                    .then(|| now.plus(SOLICIT_LEADER_AFTER_MILLIS)),
                from_record: false,
                marked,
                relayed,
                relay_fallback_at: relayed.then(|| now.plus(RELAY_FALLBACK_MILLIS)),
                relay_asked_leader: false,
                fanout_frame,
                dissemination: Dissemination {
                    envelope: Some(Arc::clone(&frame)),
                    reserved: bytes,
                    // Every voter is a planned destination from the
                    // start, and stays one until it takes the frame.
                    // Nothing here is scheduled yet: the offer about to
                    // be made is the first attempt, and its answer is
                    // what puts a destination on the repeat schedule.
                    owed: targets
                        .iter()
                        .map(|t| (*t, Owed::Stalled(OfferOutcome::Unreachable)))
                        .collect(),
                },
            },
        );
        record(&mut self.trace, || CollectorEvent::Submitted {
            command: command_hex(&command),
            sequence,
            targets: targets.iter().map(replica_hex).collect(),
        });
        Ok(Submitted::FanOut(FanOut {
            command,
            retry_key: key,
            targets,
            frame,
        }))
    }

    /// Record what an offer of `report.command` achieved, destination by
    /// destination.
    ///
    /// The one way delivery state moves. Whoever holds the sockets makes
    /// the attempt and says what happened; the obligation that follows
    /// from it lives here, beside the pending command, because that is
    /// what survives the caller going away and the runtime moving on.
    ///
    /// Nothing here can fail a command. A destination that refused its
    /// queue has said something about itself and nothing about whether
    /// the command will be established: the learning predicate and the
    /// leader's release gate decide that, over however many voters did
    /// take it.
    pub fn offered(&mut self, now: MonotonicMillis, report: &Offered) {
        let Some(entry) = self.pending.get_mut(&report.command) else {
            // Settled, or never ours. Either way there is nothing left
            // to owe, and a late report about it is not an error.
            return;
        };
        for (replica, outcome) in &report.outcomes {
            // Only planned destinations. A report naming a replica this
            // command never targeted is not permission to start owing
            // it one.
            let Some(owed) = entry.dissemination.owed.get_mut(replica) else {
                continue;
            };
            *owed = match outcome {
                OfferOutcome::Queued => Owed::Queued,
                why if why.worth_repeating() => {
                    let attempts = match owed {
                        Owed::Missed { attempts, .. } => attempts.saturating_add(1),
                        _ => 1,
                    };
                    Owed::Missed {
                        attempts,
                        next: now.plus(backoff_millis(attempts)),
                        why: *why,
                    }
                }
                // A configuration disagreement or an envelope this
                // route can never carry. Repeating it on the congestion
                // schedule would be a busy loop with a known answer, so
                // it waits for the only thing that could change it.
                why => Owed::Stalled(*why),
            };
        }
        // Owing nobody is the other way the reservation ends, and the
        // common one: every voter took it, so the envelope is not
        // needed again and its bytes go back to the budget now rather
        // than when the command settles.
        if entry.dissemination.missing().is_empty() {
            self.undelivered_bytes = self
                .undelivered_bytes
                .saturating_sub(entry.dissemination.reserved);
            entry.dissemination.reserved = 0;
            entry.dissemination.envelope = None;
        }
    }

    /// The re-offers that are due, newest obligations last, bounded by
    /// `budget` destinations in total.
    ///
    /// Fair across commands rather than in command order: the cursor
    /// advances past whatever was served, so one congested destination's
    /// command cannot take the whole budget on every turn while the
    /// commands behind it wait.
    ///
    /// Bounded in what it *does*, never in what it *owes*. There is no
    /// attempt limit after which an accepted, unresolved command is
    /// forgotten: what the bounds cap is memory and retry pressure, and
    /// a command stops being re-offered when it settles or when the
    /// destination stops being one, not when it has been difficult
    /// enough times.
    pub fn due_offers(&mut self, now: MonotonicMillis, budget: usize) -> Vec<FanOut> {
        if budget == 0 || self.pending.is_empty() {
            return Vec::new();
        }
        let commands: Vec<CommandId> = self.pending.keys().copied().collect();
        let start = self.offer_cursor % commands.len();
        let mut out = Vec::new();
        let mut spent = 0usize;
        let mut examined = 0usize;
        for i in 0..commands.len() {
            if spent >= budget {
                break;
            }
            examined = i + 1;
            let command = commands[(start + i) % commands.len()];
            let Some(entry) = self.pending.get_mut(&command) else {
                continue;
            };
            let Some(envelope) = entry.dissemination.envelope.clone() else {
                continue;
            };
            let mut targets = Vec::new();
            for (replica, owed) in &mut entry.dissemination.owed {
                if spent >= budget {
                    break;
                }
                if let Owed::Missed { next, .. } = owed
                    && *next <= now
                {
                    targets.push(*replica);
                    spent += 1;
                    // Marked as offered before the offer is made. The
                    // answer will overwrite this, and until it does the
                    // destination must not be picked again -- an
                    // in-flight attempt is not a free slot.
                    *next = now.plus(OFFER_CEILING_MILLIS);
                }
            }
            if targets.is_empty() {
                continue;
            }
            record(&mut self.trace, || CollectorEvent::Reoffered {
                command: command_hex(&command),
                targets: targets.iter().map(replica_hex).collect(),
            });
            out.push(FanOut {
                command,
                retry_key: entry.retry_key,
                targets,
                frame: envelope,
            });
        }
        self.offer_cursor = start.wrapping_add(examined);
        out
    }

    /// Commands that have held neither half of a release -- neither the
    /// learning predicate nor the leader's release -- for
    /// [`SOLICIT_AFTER_MILLIS`], submitted to every voter again, at most
    /// `budget` destinations in total (task-d22).
    ///
    /// A voter answers a submission it holds by publishing its evidence
    /// again or by saying why it refuses it, so this is how an entry whose
    /// evidence was lost, dropped with a closed connection or voided by a
    /// ballot change gets it back. It is not delivery: the offer schedule
    /// ([`Collector::due_offers`]) is about a voter taking the frame at
    /// all, and this is about what a voter that took it said. From the
    /// second time on the entry may be settled from this node's durable
    /// record ([`Collector::settle_from_record`]).
    ///
    /// A marked entry (task-d100, step A) is also submitted once, at
    /// [`SOLICIT_LEADER_AFTER_MILLIS`], to its ballot's leader alone: one
    /// destination of the budget. That one leaves the all-voter schedule
    /// and the count toward the record as they are.
    ///
    /// A relayed entry (task-d102) still waiting at
    /// [`RELAY_FALLBACK_MILLIS`] is asked of its leader alone again, once,
    /// if that leader took it, and fanned out to every voter a bound later
    /// -- at once if the leader never took it or said it isn't leading.
    pub fn due_solicits(&mut self, now: MonotonicMillis, budget: usize) -> Vec<FanOut> {
        let voters: Vec<ReplicaId> = self.config.quorum.voters().iter().copied().collect();
        let leader = self.config.quorum.leader();
        let mut out = Vec::new();
        let mut spent = 0usize;
        for (command, entry) in &mut self.pending {
            let waiting = entry.released.is_none() && entry.votes.learned().is_none();
            // A relayed entry its leader took and hasn't answered within
            // the bound is asked of that leader alone again, once: the
            // leader is the one voter that can publish a lost release
            // again (storm fix 3).
            if waiting
                && entry.relay_fallback_at.is_some_and(|at| at <= now)
                && !entry.relay_asked_leader
                && matches!(entry.dissemination.owed.get(&leader), Some(Owed::Queued))
            {
                if spent + 1 > budget {
                    break;
                }
                entry.relay_asked_leader = true;
                entry.relay_fallback_at = Some(now.plus(RELAY_FALLBACK_MILLIS));
                spent += 1;
                self.relay_leader_asks += 1;
                record(&mut self.trace, || CollectorEvent::RelayAskedLeader {
                    command: command_hex(command),
                    to: replica_hex(&leader),
                });
                out.push(FanOut {
                    command: *command,
                    retry_key: entry.retry_key,
                    targets: vec![leader],
                    frame: Arc::clone(&entry.frame),
                });
                continue;
            }
            // One its leader still hasn't answered a bound after that, or
            // never took, or whose leader said it isn't leading, is
            // submitted as a step-A one to every voter (task-d102).
            if waiting && entry.relay_fallback_at.is_some_and(|at| at <= now) {
                if spent + voters.len() > budget {
                    break;
                }
                let targets = fall_back(entry, &voters, now, &mut self.undelivered_bytes);
                spent += targets.len();
                self.relay_fallbacks += 1;
                record(&mut self.trace, || CollectorEvent::RelayFellBack {
                    command: command_hex(command),
                    targets: targets.iter().map(replica_hex).collect(),
                });
                out.push(FanOut {
                    command: *command,
                    retry_key: entry.retry_key,
                    targets,
                    frame: Arc::clone(&entry.frame),
                });
                continue;
            }
            if waiting
                && entry.solicit_leader_at.is_some_and(|at| at <= now)
                && entry.solicit_at > now
            {
                if spent + 1 > budget {
                    break;
                }
                entry.solicit_leader_at = None;
                spent += 1;
                self.early_solicits += 1;
                record(&mut self.trace, || CollectorEvent::SolicitedLeader {
                    command: command_hex(command),
                    to: replica_hex(&leader),
                });
                out.push(FanOut {
                    command: *command,
                    retry_key: entry.retry_key,
                    targets: vec![leader],
                    frame: Arc::clone(&entry.frame),
                });
                continue;
            }
            if spent + voters.len() > budget {
                break;
            }
            if entry.solicit_at > now || !waiting {
                continue;
            }
            // The all-voter solicit covers the leader too.
            entry.solicit_leader_at = None;
            entry.solicit_at = now.plus(SOLICIT_AFTER_MILLIS);
            entry.solicited = entry.solicited.saturating_add(1);
            if entry.solicited >= 2 {
                entry.from_record = true;
            }
            // Still relayed: asked of the leader alone, as it was
            // submitted (task-d102).
            let targets = if entry.relayed {
                vec![leader]
            } else {
                voters.clone()
            };
            spent += targets.len();
            record(&mut self.trace, || CollectorEvent::Solicited {
                command: command_hex(command),
                times: entry.solicited,
            });
            out.push(FanOut {
                command: *command,
                retry_key: entry.retry_key,
                targets,
                frame: Arc::clone(&entry.frame),
            });
        }
        out
    }

    /// A destination's link has come back: what it is owed on the
    /// congestion schedule falls due at `now` rather than at its own next
    /// attempt (task-d03).
    ///
    /// The schedule backs off while a destination refuses, so a voter
    /// that was away for a while is owed its submissions up to a ceiling
    /// later than it could take them. The runtime that holds the sockets
    /// is the one that sees the link return; this is how it says so.
    /// Nothing is owed that was not before, and a destination stalled for
    /// a reason repeating cannot change stays stalled. Returns how many
    /// commands moved.
    ///
    /// It cannot tell an entry waiting out its backoff from one
    /// [`Collector::due_offers`] marked in flight, since both are `Missed`
    /// with a later `next`, so it must not be called between those two:
    /// between choosing an offer and reporting how it went
    /// ([`Collector::offered`]). The serving loop makes and reports its
    /// offers in one synchronous step, before it looks at its links, so
    /// nothing is in flight when it calls this.
    pub fn reachable_again(&mut self, replica: &ReplicaId, now: MonotonicMillis) -> usize {
        let mut moved = 0;
        for entry in self.pending.values_mut() {
            if entry.dissemination.envelope.is_none() {
                continue;
            }
            if let Some(Owed::Missed { next, .. }) = entry.dissemination.owed.get_mut(replica)
                && *next > now
            {
                *next = now;
                moved += 1;
            }
        }
        moved
    }

    /// When the next re-offer falls due, on the clock `due_offers` is
    /// given, or `None` when nothing is owed on the congestion schedule.
    ///
    /// For the runtime to wake on. The schedule lives here, but nothing
    /// here runs on its own: a runtime that waits only on its sockets
    /// would carry out a due re-offer only when unrelated traffic woke
    /// it, and on a quiet domain -- exactly when the destination that
    /// was busy is free again -- that is never. A destination stalled
    /// for a reason repeating cannot change is not on the schedule and
    /// is not counted.
    pub fn next_due(&self) -> Option<MonotonicMillis> {
        self.pending
            .values()
            .filter(|entry| entry.dissemination.envelope.is_some())
            .flat_map(|entry| entry.dissemination.owed.values())
            .filter_map(|owed| match owed {
                Owed::Missed { next, .. } => Some(*next),
                Owed::Queued | Owed::Stalled(_) => None,
            })
            .min()
    }

    /// When the next command holding neither half of a release is due to
    /// be asked for again ([`Collector::due_solicits`]), for the runtime
    /// to wake on (task-d22).
    pub fn next_solicit(&self) -> Option<MonotonicMillis> {
        self.pending
            .values()
            .filter(|entry| entry.released.is_none() && entry.votes.learned().is_none())
            .map(|entry| {
                let at = entry
                    .solicit_leader_at
                    .map_or(entry.solicit_at, |at| at.min(entry.solicit_at));
                entry.relay_fallback_at.map_or(at, |f| f.min(at))
            })
            .min()
    }

    /// Commands that still owe a destination an enqueue (diagnostic).
    pub fn undelivered(&self) -> usize {
        self.pending
            .values()
            .filter(|p| p.dissemination.outstanding())
            .count()
    }

    /// Submission envelope bytes held for commands that owe a
    /// destination (diagnostic).
    pub const fn undelivered_bytes(&self) -> usize {
        self.undelivered_bytes
    }

    /// Count protocol evidence from a bound voter identity.
    pub fn on_evidence(
        &mut self,
        from: PeerProvenance,
        message: ProtocolMessage,
    ) -> Result<Progress, EvidenceError> {
        let sender = from.from();
        // An observer's or learner's link names a replica too, and may
        // name any; only a voter's is a vote.
        if !from.is_voter() {
            return Err(EvidenceError::NotAVoter { sender });
        }
        let (kind, vote) = match message {
            ProtocolMessage::LeaderReply {
                ballot,
                command,
                seqnum,
                deps,
                path,
            } => (
                "leader-reply",
                Vote::Fast(FastAck {
                    replica: sender,
                    ballot,
                    command,
                    deps,
                    paths: Vec::new(),
                    path,
                    // A compact leader reply carries no evidence of the
                    // admission, so what this vote is counted under is
                    // what this collector submitted. That is the
                    // stricter reading: every voter acknowledgement
                    // afterwards is compared against the facts the
                    // frontend actually sent, not against whatever the
                    // first arrival happened to claim.
                    admission: self
                        .pending
                        .get(&command)
                        .map_or_else(|| admission_digest(None, 0), |p| p.admission),
                    seqnum: Some(seqnum),
                }),
            ),
            ProtocolMessage::FastAck(ack) => ("fast-ack", Vote::Fast(ack)),
            ProtocolMessage::SlowAck(ack) => ("slow-ack", Vote::Slow(ack)),
            ProtocolMessage::Refused {
                command, refusal, ..
            } => return self.on_refused(sender, command, refusal),
            _ => return Err(EvidenceError::NotEvidence),
        };
        let command = vote.command();
        let claimed = vote.replica();
        let result = if claimed != sender {
            Err(EvidenceError::SenderMismatch { sender, claimed })
        } else if let Some(entry) = self.pending.get_mut(&command) {
            if entry.marked {
                self.evidence_for_marked += 1;
            }
            entry.votes.add(vote).map_err(EvidenceError::Vote)
        } else if self.is_resolved(&command) {
            record(&mut self.trace, || {
                evidence_event(&command, &sender, kind, true, None)
            });
            return Ok(Progress::Settled);
        } else {
            Err(EvidenceError::UnknownCommand)
        };
        match result {
            Ok(()) => {
                record(&mut self.trace, || {
                    evidence_event(&command, &sender, kind, true, None)
                });
                Ok(self.try_release(command))
            }
            Err(e) => {
                record(&mut self.trace, || {
                    evidence_event(&command, &sender, kind, false, Some(format!("{e:?}")))
                });
                Err(e)
            }
        }
    }

    /// A voter refused `command` and said why (task-d22).
    ///
    /// A retry key the voter holds bound to another command ends the
    /// entry with a conflict: the caller named another request under a
    /// key that already has one, which no amount of waiting changes. The
    /// answer is not kept for the key, so a later release of the command
    /// is never compared with it; it is what this collector learned, not
    /// what the domain decided. A command the voter holds under other
    /// admission facts, or executed so long ago it kept no payload, is
    /// one only its durable record can answer: the entry is settled from
    /// this node's record.
    fn on_refused(
        &mut self,
        sender: ReplicaId,
        command: CommandId,
        refusal: SubmissionRefusal,
    ) -> Result<Progress, EvidenceError> {
        let reason = match refusal {
            SubmissionRefusal::OtherCommand { .. } => "other-command",
            SubmissionRefusal::OtherFacts { .. } => "other-facts",
            SubmissionRefusal::Forgotten => "forgotten",
            SubmissionRefusal::NotLeading => "not-leading",
            SubmissionRefusal::DecidedNothing => "decided-nothing",
        };
        if !self.config.quorum.voters().contains(&sender) {
            record(&mut self.trace, || {
                evidence_event(
                    &command,
                    &sender,
                    "refused",
                    false,
                    Some("not a voter".into()),
                )
            });
            return Err(EvidenceError::NotAVoter { sender });
        }
        if !self.pending.contains_key(&command) {
            // Answered from a release or a record of anything but the
            // nothing: a voter's `DecidedNothing` contradicts it, as the
            // release would contradict the voter's answer in the other
            // order (Astra on #328).
            if matches!(refusal, SubmissionRefusal::DecidedNothing) {
                let answered = self
                    .resolved
                    .values()
                    .find(|(c, _, _)| *c == command)
                    .and_then(|(_, _, own)| *own);
                if let Some(answered) = answered {
                    let own = Said {
                        release: Some(self.refusal_origin(sender)),
                        ..Said::decided_nothing(answered.position)
                    };
                    let differs = answered.differs(&own);
                    if differs.any() {
                        return Err(EvidenceError::AnsweredOtherwise(Box::new(Mismatch {
                            command,
                            check: MismatchCheck::DecidedNothingAgainstRelease,
                            release: answered,
                            own,
                            differs,
                        })));
                    }
                }
            }
            return if self.is_resolved(&command) {
                Ok(Progress::Settled)
            } else {
                Err(EvidenceError::UnknownCommand)
            };
        }
        record(&mut self.trace, || CollectorEvent::VoterRefused {
            command: command_hex(&command),
            from: replica_hex(&sender),
            reason: reason.into(),
        });
        // One voter's word settles nothing, whichever refusal it is. A
        // voter that bound the key to another request may be a minority
        // that saw the other presentation first, while a quorum binds and
        // executes this one (Codex review): only the domain's decided
        // outcome, this node's durable record of the key, answers it
        // ([`Collector::settle_from_record`] for this command's own
        // record, [`Collector::settle_conflict_from_record`] for another's).
        // But one answer is a decision, not a voter's view: the command
        // was decided as nothing (task-d121, #325). A voter gives it only
        // from a nothing committed or executed there, or its tombstone,
        // never from a binding a minority could hold or a nothing below
        // COMMIT, which a later ballot can still replace with the
        // payload. Held instead, a caller whose release was lost waited
        // after the outcome was final: an executed nothing writes no
        // record under the key to settle from.
        if matches!(refusal, SubmissionRefusal::DecidedNothing) {
            // A final release the entry holds of anything but the nothing
            // says otherwise (#328 reviews): a divergence, not an answer.
            // The entry stays as it is, and the node stops on it as it
            // does when the release comes second.
            let voter = sender;
            if let Some((leader, released)) = self
                .pending
                .get(&command)
                .and_then(|entry| entry.released.as_ref())
                .filter(|(_, released)| !released.speculative() && !releases_a_nothing(released))
            {
                let release = Said::released(*leader, released);
                let own = Said {
                    release: Some(self.refusal_origin(voter)),
                    ..Said::decided_nothing(release.position)
                };
                let differs = Differs {
                    response: released.response()
                        != coord_storage::retry::decided_nothing_response().as_slice(),
                    ..release.differs(&own)
                };
                return Err(EvidenceError::AnsweredOtherwise(Box::new(Mismatch {
                    command,
                    check: MismatchCheck::DecidedNothingAgainstRelease,
                    release,
                    own,
                    differs,
                })));
            }
            return Ok(self.settle_decided_nothing(command));
        }
        let entry = self.pending.get_mut(&command).expect("present");
        // A voter that isn't leading says nothing about the command
        // (task-d102): a relayed entry falls back to fan-out at once, and
        // any other is waiting on voters that are deciding it.
        if matches!(refusal, SubmissionRefusal::NotLeading) {
            if entry.relayed {
                self.not_leading += 1;
                entry.relay_fallback_at = Some(MonotonicMillis::ZERO);
                // Asking it again would get the same answer.
                entry.relay_asked_leader = true;
            }
            return Ok(Progress::Held(HoldReason::AwaitingRelease));
        }
        entry.from_record = true;
        Ok(Progress::Held(HoldReason::AwaitingRecord))
    }

    /// Take the leader's release-gate result.
    pub fn on_release(
        &mut self,
        from: PeerProvenance,
        released: ReleasedResult,
    ) -> Result<Progress, EvidenceError> {
        let sender = from.from();
        if !from.is_voter() {
            return Err(EvidenceError::NotAVoter { sender });
        }
        let command = released.established().command();
        let result = self.check_release(sender, &released);
        match result {
            Ok(settled) => {
                record(&mut self.trace, || {
                    evidence_event(&command, &sender, "release", true, None)
                });
                if settled {
                    return Ok(Progress::Settled);
                }
                Ok(self.try_release(command))
            }
            Err(e) => {
                record(&mut self.trace, || {
                    evidence_event(&command, &sender, "release", false, Some(format!("{e:?}")))
                });
                Err(e)
            }
        }
    }

    /// `Ok(true)` when the command was already released.
    fn check_release(
        &mut self,
        sender: ReplicaId,
        released: &ReleasedResult,
    ) -> Result<bool, EvidenceError> {
        let quorum = &self.config.quorum;
        if sender != quorum.leader() {
            return Err(EvidenceError::NotLeader { sender });
        }
        let established = released.established();
        if established.epoch() != quorum.epoch() {
            return Err(EvidenceError::WrongEpoch);
        }
        if established.ballot() != quorum.ballot() {
            return Err(EvidenceError::WrongBallot);
        }
        let command = established.command();
        let Some(entry) = self.pending.get_mut(&command) else {
            // Already answered. A late release is still evidence: the
            // answer may have come from this node's own record, which
            // agrees with the leader's only if this node executed the
            // command where the leader did (task-d12).
            let answered = self
                .resolved
                .values()
                .find(|(c, _, _)| *c == command)
                .map(|(_, response, own)| (response.clone(), *own));
            return match answered {
                Some((answered, own)) => {
                    let response =
                        self.answer_of(command, established.revision(), released.response());
                    let release = Said::released(sender, released);
                    // A decided nothing answered from one voter named no
                    // position: the release is compared with the
                    // canonical refusal at the position it names, and the
                    // first final one that agrees fixes that position for
                    // every later one (Astra on #328).
                    let unplaced = own.is_none();
                    let own = own.unwrap_or_else(|| Said::decided_nothing(established.position()));
                    let differs = Differs {
                        response: response != answered,
                        ..release.differs(&own)
                    };
                    if differs.any() {
                        Err(EvidenceError::AnsweredOtherwise(Box::new(Mismatch {
                            command,
                            check: MismatchCheck::LateReleaseAgainstAnswer,
                            release,
                            own,
                            differs,
                        })))
                    } else {
                        if unplaced
                            && !released.speculative()
                            && let Some((_, _, kept)) =
                                self.resolved.values_mut().find(|(c, _, _)| *c == command)
                        {
                            *kept = Some(own);
                        }
                        Ok(true)
                    }
                }
                None => Err(EvidenceError::UnknownCommand),
            };
        };
        if let Some((_, previous)) = &entry.released {
            // A final release may follow a speculative one; anything else
            // that differs is a mismatch.
            if previous.established().result_digest() != established.result_digest()
                || previous.established().position() != established.position()
                || previous.response() != released.response()
            {
                return Err(EvidenceError::ReleaseMismatch);
            }
        }
        entry.released = Some((sender, released.clone()));
        Ok(false)
    }

    /// Where a voter's `DecidedNothing` came from, shown on its side of a
    /// [`MismatchCheck::DecidedNothingAgainstRelease`]: it is not a
    /// release, but the stop names the voter that said it.
    fn refusal_origin(&self, voter: ReplicaId) -> ReleaseOrigin {
        ReleaseOrigin {
            sender: voter,
            epoch: self.config.quorum.epoch(),
            ballot: self.config.quorum.ballot(),
            speculative: false,
        }
    }

    fn is_resolved(&self, command: &CommandId) -> bool {
        self.resolved.values().any(|(c, _, _)| c == command)
    }

    /// The release rule: both the collector's learning predicate and the
    /// leader's release must hold. For a marked entry (task-d100, step
    /// A), the leader's release alone, once it is final and names the
    /// admission the entry was submitted under: the leader released it
    /// only after learning it over the same acknowledgements, and a
    /// release under other facts, or a speculative one, is held as one
    /// without learning is held.
    fn try_release(&mut self, command: CommandId) -> Progress {
        let Some(entry) = self.pending.get(&command) else {
            return Progress::Settled;
        };
        // A decided nothing's final release (task-d121, #325): the answer
        // to a submission voters held while the command was a nothing
        // below COMMIT. They never voted for it, so no learning predicate
        // holds, and the release names the marker rather than the
        // admission it was submitted under. Its response is the canonical
        // refusal, which no other execution produces: it is definite from
        // the leader alone, as one voter's `DecidedNothing` is.
        let nothing = entry
            .released
            .as_ref()
            .is_some_and(|(_, released)| releases_a_nothing(released));
        if (entry.marked || nothing) && entry.votes.learned().is_none() {
            let Some((sender, released)) = entry.released.clone() else {
                record(&mut self.trace, || CollectorEvent::Held {
                    command: command_hex(&command),
                    reason: "awaiting-release".into(),
                });
                return Progress::Held(HoldReason::AwaitingRelease);
            };
            if !nothing && (released.speculative() || released.admission() != Some(entry.admission))
            {
                record(&mut self.trace, || CollectorEvent::Held {
                    command: command_hex(&command),
                    reason: "release-not-answerable".into(),
                });
                return Progress::Held(HoldReason::ReleaseNotAnswerable);
            }
            let entry = self.pending.remove(&command).expect("present");
            self.undelivered_bytes = self
                .undelivered_bytes
                .saturating_sub(entry.dissemination.reserved);
            let established = released.established();
            let fast = established.fast_path();
            let response = self.answer_of(command, established.revision(), released.response());
            let executed = Said::released(sender, &released);
            return self.finish(command, entry, (response, executed), false, fast);
        }
        let Some(learned) = entry.votes.learned() else {
            record(&mut self.trace, || CollectorEvent::Held {
                command: command_hex(&command),
                reason: "awaiting-votes".into(),
            });
            return Progress::Held(HoldReason::AwaitingVotes);
        };
        let Some((sender, released)) = entry.released.clone() else {
            record(&mut self.trace, || CollectorEvent::Held {
                command: command_hex(&command),
                reason: "awaiting-release".into(),
            });
            return Progress::Held(HoldReason::AwaitingRelease);
        };
        let entry = self.pending.remove(&command).expect("present");
        // Settled, so the dissemination obligation ends here. A command
        // may legitimately be established by the quorum it needed
        // before a saturated voter ever took its submission, and
        // holding this collector's capacity open for an unreachable
        // minority after the answer exists would be paying for a
        // delivery nobody is waiting on. What that minority missed is
        // the replication and recovery path's to close, which is what
        // it is for; what is owed here is to say so rather than let it
        // pass unrecorded.
        self.undelivered_bytes = self
            .undelivered_bytes
            .saturating_sub(entry.dissemination.reserved);
        let missed = entry.dissemination.missing();
        if !missed.is_empty() {
            record(&mut self.trace, || CollectorEvent::Undisseminated {
                command: command_hex(&command),
                missed: missed.iter().map(replica_hex).collect(),
            });
        }
        let fast = matches!(learned, Learned::Fast { .. });
        let established = released.established();
        let response = self.answer_of(command, established.revision(), released.response());
        let executed = Said::released(sender, &released);
        self.finish(
            command,
            entry,
            (response, executed),
            released.speculative(),
            fast,
        )
    }

    /// The response a caller is handed for a result, bounded by what
    /// can be delivered.
    ///
    /// Bounded by the API frame class, not by the storage result bound:
    /// a result between the two is real but undeliverable, and saying so
    /// is an answer while silence is not.
    fn answer_of(
        &self,
        command: CommandId,
        revision: Option<KvRevision>,
        result: &[u8],
    ) -> ResponseV1 {
        let deliverable = result.len() <= MAX_DELIVERABLE_RESULT_BYTES;
        match BoundedBytes::new(result.to_vec()) {
            Ok(result) if deliverable => ResponseV1 {
                command_id: command,
                outcome: OutcomeV1::Ok { revision, result },
            },
            _ => codes::error_response(command, codes::RESULT_TOO_LARGE, "result bound"),
        }
    }

    /// Retire a pending entry with its answer: retain the outcome for
    /// resolution, record the release, hand back what the caller gets.
    fn finish(
        &mut self,
        command: CommandId,
        entry: Pending,
        (response, executed): (ResponseV1, Said),
        speculative: bool,
        fast: bool,
    ) -> Progress {
        let revision = match &response.outcome {
            OutcomeV1::Ok { revision, .. } => revision.map(|r| r.get()),
            _ => None,
        };
        self.retain(entry.retry_key, command, response.clone(), Some(executed));
        record(&mut self.trace, || CollectorEvent::Released {
            command: command_hex(&command),
            speculative,
            fast,
            voters: entry.votes.voted().iter().map(replica_hex).collect(),
            revision,
            delivered: entry.attached,
        });
        Progress::Released(Release {
            retry_key: entry.retry_key,
            command,
            session: entry.session,
            response,
            speculative,
            fast,
            attached: entry.attached,
        })
    }

    /// Pending commands that hold half of what a release needs: the
    /// learning predicate without the leader's release, or the release
    /// without the predicate (task-c02).
    ///
    /// A fresh command has neither and a releasable one has both. These
    /// are the ones something arrived for and something else did not,
    /// which is the shape a lost frontend delivery leaves behind, and the
    /// only shape the durable record is consulted for.
    ///
    /// Also every entry the record may settle alone (task-d22): one a
    /// voter refused in a way only the record answers, one asked for
    /// more than once, and every one a ballot change voided.
    pub fn half_established(&self) -> Vec<(CommandId, RetryKey)> {
        self.pending
            .iter()
            .filter(|(_, e)| e.from_record || e.votes.learned().is_some() != e.released.is_some())
            .map(|(c, e)| (*c, e.retry_key))
            .collect()
    }

    /// Settle `command` from the durable record its execution left
    /// behind on this node (task-c02).
    ///
    /// The record is not evidence and is not a release. It is this
    /// node's own committed state -- the same thing that answers a
    /// caller's retry before anything is submitted -- and it is trusted
    /// here only to complete what the collector already half holds. When
    /// the release is held, the record must agree with it on the digest,
    /// the bytes, the position and the revision, and then it confirms what the missing votes would
    /// have: the command executed. When the learning predicate holds, the
    /// record supplies the response the missing release would have
    /// carried. With neither, the record is not used, deliberately: a
    /// collector that answered from local state alone would be a
    /// different component under a different contract.
    ///
    /// Never counted as a vote, never `speculative`, and never fast: what
    /// this collector learned is recorded as whatever it actually
    /// counted, and the trace says the record completed it.
    pub fn settle_from_record(
        &mut self,
        command: CommandId,
        result_digest: Digest32,
        position: ExecutionPosition,
        revision: Option<KvRevision>,
        response: &[u8],
    ) -> Result<Progress, SettleError> {
        let own = Said {
            release: None,
            position,
            revision,
            result_digest,
            response_len: response.len(),
        };
        let Some(entry) = self.pending.get(&command) else {
            return if self.is_resolved(&command) {
                Ok(Progress::Settled)
            } else {
                Err(SettleError::NotPending)
            };
        };
        let learned = entry.votes.learned();
        let fast = matches!(learned, Some(Learned::Fast { .. }));
        let corroborated = match (&entry.released, learned.is_some()) {
            (Some((sender, released)), _) => {
                let release = Said::released(*sender, released);
                let differs = Differs {
                    response: released.response() != response,
                    ..release.differs(&own)
                };
                if differs.any() {
                    return Err(SettleError::Mismatch(Box::new(Mismatch {
                        command,
                        check: MismatchCheck::HeldReleaseAgainstRecord,
                        release,
                        own,
                        differs,
                    })));
                }
                "release"
            }
            (None, true) => "votes",
            (None, false) if entry.from_record => "record",
            (None, false) => return Err(SettleError::Uncorroborated),
        };
        let entry = self.pending.remove(&command).expect("present");
        record(&mut self.trace, || CollectorEvent::SettledFromRecord {
            command: command_hex(&command),
            corroborated: corroborated.into(),
        });
        let response = self.answer_of(command, revision, response);
        Ok(self.finish(command, entry, (response, own), false, fast))
    }

    /// Settle `command` from this node's durable record of its retry key
    /// naming `bound`, another command (task-d22).
    ///
    /// The record is the domain's decision about the key: `bound` was
    /// executed under it, and a command presented under it with another
    /// payload is rejected wherever it executes, with nothing mutated. So
    /// the entry ends with `REQUEST_IDENTITY_CONFLICT`, as a retry of it
    /// would have been answered before submission. Only an entry the
    /// record may settle is ended: one a voter refused, or one asked for
    /// again. The answer is not kept in the resolved window: a release of
    /// the command, which reports its rejection at its own position, is
    /// never compared with it.
    pub fn settle_conflict_from_record(
        &mut self,
        command: CommandId,
        bound: CommandId,
    ) -> Result<Progress, SettleError> {
        let Some(entry) = self.pending.get(&command) else {
            return if self.is_resolved(&command) {
                Ok(Progress::Settled)
            } else {
                Err(SettleError::NotPending)
            };
        };
        if bound == command || !entry.from_record {
            return Err(SettleError::Uncorroborated);
        }
        let entry = self.pending.remove(&command).expect("present");
        self.undelivered_bytes = self
            .undelivered_bytes
            .saturating_sub(entry.dissemination.reserved);
        self.bindings.remove(&entry.retry_key);
        record(&mut self.trace, || CollectorEvent::SettledFromRecord {
            command: command_hex(&command),
            corroborated: "other-command".into(),
        });
        let response = codes::error_response(
            command,
            codes::REQUEST_IDENTITY_CONFLICT,
            "the retry key is bound to another request",
        );
        Ok(Progress::Released(Release {
            retry_key: entry.retry_key,
            command,
            session: entry.session,
            response,
            speculative: false,
            fast: false,
            attached: entry.attached,
        }))
    }

    /// End `command`, pending, with the canonical refusal of a decided
    /// nothing (task-d121): the answer its execution gives, revision none
    /// and [`coord_storage::retry::decided_nothing_response`]'s bytes, the
    /// same at every voter and against every state, so the caller gets
    /// what a release of it would have handed over.
    ///
    /// Kept in the resolved window, with no execution (Astra on #328): a
    /// caller whose reply was lost resolves the invocation, or sends it
    /// again, and gets the same refusal, not `Unknown` or new work. A
    /// late release is compared with the canonical refusal at the
    /// position the release names, since nothing here says where it
    /// executed.
    fn settle_decided_nothing(&mut self, command: CommandId) -> Progress {
        let entry = self.pending.remove(&command).expect("present");
        self.undelivered_bytes = self
            .undelivered_bytes
            .saturating_sub(entry.dissemination.reserved);
        record(&mut self.trace, || CollectorEvent::SettledFromRecord {
            command: command_hex(&command),
            corroborated: "decided-nothing".into(),
        });
        let response = self.answer_of(
            command,
            None,
            &coord_storage::retry::decided_nothing_response(),
        );
        self.retain(entry.retry_key, command, response.clone(), None);
        Progress::Released(Release {
            retry_key: entry.retry_key,
            command,
            session: entry.session,
            response,
            speculative: false,
            fast: false,
            attached: entry.attached,
        })
    }

    fn retain(
        &mut self,
        key: RetryKey,
        command: CommandId,
        response: ResponseV1,
        executed: Option<Said>,
    ) {
        self.resolved.insert(key, (command, response, executed));
        self.resolved_order.push_back(key);
        while self.resolved_order.len() > self.config.max_resolved {
            let old = self.resolved_order.pop_front().expect("non-empty");
            self.resolved.remove(&old);
            self.bindings.remove(&old);
        }
    }

    /// The caller of `retry_key` went away. The command keeps collecting;
    /// returns it when it was pending.
    pub fn cancel(&mut self, retry_key: &RetryKey) -> Option<CommandId> {
        let command = *self.bindings.get(retry_key)?;
        let entry = self.pending.get_mut(&command)?;
        entry.attached = false;
        record(&mut self.trace, || CollectorEvent::Cancelled {
            command: command_hex(&command),
        });
        Some(command)
    }

    /// Resolve an identity.
    pub fn resolve(&mut self, request: &ResolveRequestV1) -> Resolution {
        let sequence = request.retry_key.request_sequence.get();
        let resolution = match self.bindings.get(&request.retry_key) {
            None => Resolution::Unknown,
            Some(bound) if *bound != request.command_id => Resolution::Conflict { bound: *bound },
            Some(bound) => match self.resolved.get(&request.retry_key) {
                Some((_, response, _)) => Resolution::Outcome(response.clone()),
                None if self.pending.contains_key(bound) => Resolution::Pending,
                None => Resolution::Unknown,
            },
        };
        record(&mut self.trace, || CollectorEvent::Resolved {
            sequence,
            result: match &resolution {
                Resolution::Outcome(_) => "outcome",
                Resolution::Pending => "pending",
                Resolution::Conflict { .. } => "conflict",
                Resolution::Unknown => "unknown",
            }
            .into(),
        });
        resolution
    }

    /// Commands whose client deadline passed at `now`; each is reported
    /// once and stays pending for resolution.
    pub fn expire(&mut self, now: MonotonicMillis) -> Vec<Expired> {
        let mut out = Vec::new();
        for (command, entry) in &mut self.pending {
            if entry.timed_out {
                continue;
            }
            if let Some(deadline) = entry.deadline
                && now >= deadline
            {
                entry.timed_out = true;
                out.push(Expired {
                    retry_key: entry.retry_key,
                    command: *command,
                    session: entry.session,
                });
            }
        }
        for e in &out {
            record(&mut self.trace, || CollectorEvent::TimedOut {
                command: command_hex(&e.command),
            });
        }
        out
    }

    /// The ballot changed (recovery): evidence and releases of the old
    /// ballot are void; pending commands collect afresh under the new
    /// configuration. Full epoch integration is task-m02.
    pub fn reconfigure(&mut self, quorum: BallotConfiguration) {
        let reset = self.pending.len();
        let voters: Vec<ReplicaId> = quorum.voters().iter().copied().collect();
        let mut released = 0usize;
        for (command, entry) in &mut self.pending {
            entry.votes = VoteSet::new(quorum.clone(), *command);
            entry.released = None;
            // What it held is void and nothing sends it again by itself:
            // a command that executed under the old ballot produces no
            // evidence under the new one. So every entry is asked for
            // again at once, and may be settled from this node's record
            // (task-d22).
            entry.solicit_at = MonotonicMillis::ZERO;
            entry.from_record = true;
            // Delivery follows the committed configuration, the same as
            // evidence does. A replica that is no longer a voter is no
            // longer a destination and stops being owed anything; one
            // that has become a voter is owed the submission and is due
            // it now. Saturation never got a say in either: this is the
            // configuration changing, not a busy queue being
            // reinterpreted as a membership change.
            // A relayed entry's one destination is the new leader
            // (task-d102), which the solicit due at once asks too.
            let leader = quorum.leader();
            let destinations: &[ReplicaId] = if entry.relayed {
                core::slice::from_ref(&leader)
            } else {
                &voters
            };
            entry
                .dissemination
                .owed
                .retain(|r, _| destinations.contains(r));
            let held = entry.dissemination.envelope.is_some();
            for voter in destinations {
                let owed = entry
                    .dissemination
                    .owed
                    .entry(*voter)
                    .or_insert(Owed::Stalled(OfferOutcome::Unreachable));
                // A destination held off the congestion schedule was
                // waiting for exactly this. One that has taken the
                // frame keeps that; re-offering a voter that already
                // has it would be work with no question behind it.
                //
                // And only while there is something to offer. A command
                // every voter had taken released its envelope, so a
                // voter that joins afterwards has genuinely missed this
                // submission and cannot be handed it: saying it is due
                // would leave it owed for ever with nothing to send.
                // It stays recorded, and settlement reports it.
                if matches!(owed, Owed::Stalled(_)) && held {
                    *owed = Owed::Missed {
                        attempts: 1,
                        next: MonotonicMillis::ZERO,
                        why: OfferOutcome::Unreachable,
                    };
                }
            }
            // A command that owes nothing again gives its bytes back,
            // and one that owes something after the reconciliation
            // keeps holding them: the reservation tracks the
            // obligation, never the other way round.
            if entry.dissemination.missing().is_empty() {
                released += entry.dissemination.reserved;
                entry.dissemination.reserved = 0;
                entry.dissemination.envelope = None;
            }
        }
        self.undelivered_bytes = self.undelivered_bytes.saturating_sub(released);
        record(&mut self.trace, || CollectorEvent::Reconfigured {
            ballot: quorum.ballot().number,
            reset,
        });
        self.config.quorum = quorum;
    }
}

/// Fan a relayed entry out to every voter as a step-A submission
/// (task-d102): its frame becomes the step-A one, every voter but those
/// that took the relayed one becomes a destination, due at once, and its
/// bytes are reserved again if the leader's taking the relayed frame had
/// given them back. Returns the voters to offer it to now.
fn fall_back(
    entry: &mut Pending,
    voters: &[ReplicaId],
    now: MonotonicMillis,
    undelivered_bytes: &mut usize,
) -> Vec<ReplicaId> {
    entry.relayed = false;
    entry.relay_fallback_at = None;
    let frame = entry
        .fanout_frame
        .take()
        .expect("a relayed entry keeps its fallback");
    if entry.dissemination.envelope.is_none() {
        *undelivered_bytes += frame.len();
    } else {
        *undelivered_bytes =
            undelivered_bytes.saturating_sub(entry.dissemination.reserved) + frame.len();
    }
    entry.dissemination.reserved = frame.len();
    entry.dissemination.envelope = Some(Arc::clone(&frame));
    entry.frame = frame;
    // Answered on the release alone from here, as any step-A entry.
    entry.solicit_leader_at = Some(now.plus(SOLICIT_LEADER_AFTER_MILLIS));
    let mut targets = Vec::new();
    for voter in voters {
        let owed = entry
            .dissemination
            .owed
            .entry(*voter)
            .or_insert(Owed::Stalled(OfferOutcome::Unreachable));
        if !matches!(owed, Owed::Queued) {
            targets.push(*voter);
        }
    }
    targets
}

/// How long the `attempts`-th repeat waits, in milliseconds.
///
/// Exponential from the floor to the ceiling. The point is not to find
/// the fastest schedule -- it is that a destination which keeps
/// refusing costs less and less, so sustained congestion cannot be
/// turned into sustained retry traffic by the retries themselves.
const fn backoff_millis(attempts: u32) -> u64 {
    let shift = if attempts > 8 { 8 } else { attempts - 1 };
    let wait = OFFER_FLOOR_MILLIS << shift;
    if wait > OFFER_CEILING_MILLIS {
        OFFER_CEILING_MILLIS
    } else {
        wait
    }
}

/// The reading at which a request presented at `now` with `deadline_ms`
/// expires; none for a request that named no deadline.
fn deadline(now: MonotonicMillis, deadline_ms: u32) -> Option<MonotonicMillis> {
    (deadline_ms > 0).then(|| now.plus(u64::from(deadline_ms)))
}

/// Record a transition, building it only if the trace is kept. A free
/// function over the field, so recording borrows the trace alone.
fn record(trace: &mut Option<Vec<CollectorEvent>>, event: impl FnOnce() -> CollectorEvent) {
    if let Some(trace) = trace {
        trace.push(event());
    }
}

fn evidence_event(
    command: &CommandId,
    from: &ReplicaId,
    kind: &str,
    accepted: bool,
    reason: Option<String>,
) -> CollectorEvent {
    CollectorEvent::Evidence {
        command: command_hex(command),
        from: replica_hex(from),
        kind: kind.into(),
        accepted,
        reason,
    }
}

/// Whether `released` is a decided nothing's final release (task-d121):
/// the canonical refusal's bytes under its digest, which no other
/// execution's result reaches.
fn releases_a_nothing(released: &ReleasedResult) -> bool {
    !released.speculative()
        && released.established().result_digest() == coord_storage::retry::decided_nothing_digest()
        && released.response() == coord_storage::retry::decided_nothing_response().as_slice()
}
