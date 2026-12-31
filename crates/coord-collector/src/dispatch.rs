//! Native dispatch at the frontend (design Sections 4.3, 6.4): unary
//! requests and resolution through admission and the collector, watches
//! through the storage watch hub, which publishes applied revisions only.
//!
//! The runtime hands every frame of an API-class connection to
//! [`Dispatcher::on_frame`] with the connection's verified caller and
//! takes back an [`Action`]: a fan-out to perform, a response frame for
//! that connection, a watch to replay, or a protocol violation to close
//! on. Evidence and releases from voters come through
//! [`Dispatcher::on_evidence`] and [`Dispatcher::on_release`] and yield
//! the delivery for the attached caller, if any. A closed connection
//! cancels its requests (identity and outcome resolution stay) and its
//! watches.

use std::collections::{BTreeMap, BTreeSet};

use coord_consensus::ProtocolMessage;
use coord_core::capability::ReleasedResult;
use coord_core::event::PeerProvenance;
use coord_state::plan::{KvEvent, KvEventKind};
use coord_storage::watch::Registration;
use coord_storage::{CloseReason, WatchBatch, WatchHub, WatchId, WatchItem, WatchSpec};
use coord_types::ids::KvRevision;
use coord_types::wire_v1::{
    BoundedBytes, BoundedVec, EventKindV1, EventV1, Frame, KindRange, MAX_EVENTS_PER_BATCH,
    MessageV1, WatchCloseReasonV1, WatchCloseV1, WatchEventsV1, WatchOpenV1, WatchProgressV1,
    decode,
};
use coord_types::{CommandId, RetryKey};

use coord_core::event::AdmittedRequest;
use coord_types::ids::{Ballot, ReplicaId};
use coord_types::logical_v1::{BranchOp, CanonicalOperation, LogicalRequest, RangeOp};
use coord_types::wire_v1::{OutcomeV1, RequestV1, ResponseV1};

use crate::admission::{Admission, AdmissionRefusal, Caller};
use crate::clock::MonotonicMillis;
use crate::codes;
use crate::collector::{
    Collector, EvidenceError, Progress, Release, Resolution, SubmitRefusal, Submitted,
};
use crate::wire::{ReadAnswerV1, ReadOutcomeV1, ReadV1, read_frame};

/// A response for a connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivery {
    /// Connection the caller is attached on.
    pub connection: u64,
    /// Retry key.
    pub retry_key: RetryKey,
    /// Complete response frame.
    pub frame: Vec<u8>,
}

/// How long a frontend waits for the leader's answer to a read before it
/// orders the read instead, in milliseconds (task-d50). Longer than the
/// leader holds one (`coord_daemon::reads::READ_WAIT_MILLIS`), so a
/// leader that is still answering is heard first.
pub const READ_FALLBACK_MILLIS: u64 = 1_500;

/// Whether the leader read barrier serves `request` (task-d50; design
/// Section 6.3): a range with no explicit revision, or a transaction with
/// no compares and no failure branch whose every branch is one (task-d83).
/// A historical read is not current, and every other operation changes
/// state or decides on one.
pub fn servable(request: &LogicalRequest) -> bool {
    let current = |r: &RangeOp| r.revision.is_none();
    match &request.operation {
        CanonicalOperation::Range(r) => current(r),
        CanonicalOperation::Txn(t) => {
            t.compares.is_empty()
                && t.failure.is_empty()
                && t.success
                    .iter()
                    .all(|op| matches!(op, BranchOp::Range(r) if current(r)))
        }
        _ => false,
    }
}

/// A read for the leader the collector follows (task-d50).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadPlan {
    /// The command the request derives to.
    pub command: CommandId,
    /// The invocation.
    pub retry_key: RetryKey,
    /// The leader it goes to.
    pub leader: ReplicaId,
    /// The encoded `ReadV1` frame.
    pub frame: Vec<u8>,
}

/// A read waiting on its leader's answer.
#[derive(Clone, Debug)]
struct PendingRead {
    connection: u64,
    command: CommandId,
    leader: ReplicaId,
    admitted: AdmittedRequest,
    reserved: bool,
    /// When it was presented: a fallback's client deadline is measured
    /// from here, not from the fallback.
    since: MonotonicMillis,
    /// When the leader's answer stops being waited for.
    fallback_at: MonotonicMillis,
    /// The client's own deadline, if it named one.
    client_deadline: Option<MonotonicMillis>,
}

impl PendingRead {
    /// The earlier of the fallback and the client's deadline.
    fn deadline(&self) -> MonotonicMillis {
        self.client_deadline
            .map_or(self.fallback_at, |d| d.min(self.fallback_at))
    }
}

/// What a leader's answer to a read, or its absence, came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadResolution {
    /// Served: the response for the caller, still to be gated.
    Answer(Delivery),
    /// Not served by the barrier: the read is ordered instead, and this
    /// is what ordering it asks the runtime to do.
    Ordered(Action),
}

/// What the runtime does next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Fan the submission out to every target in parallel.
    FanOut(crate::collector::FanOut),
    /// Send a current read to the leader the collector follows; the
    /// stream stays open until its answer, or until it is ordered
    /// instead (task-d50).
    Read(ReadPlan),
    /// Write this frame back on the request's stream.
    Respond(Delivery),
    /// The request is pending; the stream stays open until a delivery.
    Pending {
        /// Command.
        command: CommandId,
    },
    /// A watch was registered: replay `registration.replay` from a
    /// durable view (the hub gates live delivery until
    /// `replay_complete`), then pump it.
    WatchOpened {
        /// Connection.
        connection: u64,
        /// Client watch identifier.
        watch_id: u64,
        /// Hub registration.
        registration: Registration,
    },
    /// A frame the connection may not send: close with a protocol code.
    Violation {
        /// Connection.
        connection: u64,
        /// Kind seen.
        kind: u16,
    },
}

/// The frontend dispatcher of one domain.
#[derive(Debug)]
pub struct Dispatcher {
    admission: Admission,
    collector: Collector,
    owner: BTreeMap<RetryKey, u64>,
    by_connection: BTreeMap<u64, BTreeSet<RetryKey>>,
    watches: BTreeMap<(u64, u64), WatchId>,
    watch_queue: usize,
    /// Whether current reads go to the leader read barrier (task-d50).
    leader_reads: bool,
    /// Reads waiting on their leader's answer.
    reads: BTreeMap<RetryKey, PendingRead>,
}

impl Dispatcher {
    /// A dispatcher over an admission gate and a collector.
    pub const fn new(admission: Admission, collector: Collector, watch_queue: usize) -> Self {
        Dispatcher {
            admission,
            collector,
            owner: BTreeMap::new(),
            by_connection: BTreeMap::new(),
            watches: BTreeMap::new(),
            watch_queue,
            leader_reads: false,
            reads: BTreeMap::new(),
        }
    }

    /// Send current reads to the leader read barrier, or order them
    /// (task-d50). Off until the runtime turns it on: a frontend that
    /// follows no voter's ballot does not know who leads.
    pub fn set_leader_reads(&mut self, on: bool) {
        self.leader_reads = on;
    }

    /// Mark the commands submitted from now on as answered on the
    /// leader's release alone, or stop (task-d100, step A; see
    /// [`crate::Collector::set_answer_on_release`]).
    pub fn set_answer_on_release(&mut self, on: bool) {
        self.collector.set_answer_on_release(on);
    }

    /// Relay marked submissions to the ballot's leader alone, or stop
    /// (task-d102; [`crate::Collector::set_relay`]).
    pub fn set_relay(&mut self, on: bool) {
        self.collector.set_relay(on);
    }

    /// Reads waiting on their leader's answer.
    pub fn reads_waiting(&self) -> usize {
        self.reads.len()
    }

    /// Whether a result for `key` can still come from here: a read
    /// waiting on its leader, a command being collected, or one whose
    /// result is retained for resolution. Each is bounded by this
    /// dispatcher's own limits.
    pub fn holds(&self, key: &RetryKey) -> bool {
        self.reads.contains_key(key) || self.collector.is_bound(key)
    }

    /// How many keys [`Dispatcher::holds`] is true for.
    pub fn held(&self) -> usize {
        self.reads.len() + self.collector.bound()
    }

    /// The collector.
    pub const fn collector(&self) -> &Collector {
        &self.collector
    }

    /// The collector, mutably (reconfiguration, traces).
    pub const fn collector_mut(&mut self) -> &mut Collector {
        &mut self.collector
    }

    /// The admission gate.
    pub const fn admission(&self) -> &Admission {
        &self.admission
    }

    /// Submit an establishment the binding boundary admitted itself.
    ///
    /// It does not pass through the admission gate, and that is the
    /// point: the gate asks what a caller's session admits, and this is
    /// the command that creates the session. Asking it here would
    /// require the very session being established. What authorizes the
    /// submission is the receipt, minted by the boundary that verified
    /// the credential; what decides whether the session exists is
    /// replicated execution.
    ///
    /// The connection is attached to the invocation exactly as an
    /// ordinary request is, so the outcome comes back on the stream
    /// that asked for it.
    pub fn establish(
        &mut self,
        now: MonotonicMillis,
        connection: u64,
        admitted: &coord_core::event::AdmittedRequest,
        retry_key: RetryKey,
    ) -> Result<Action, SubmitRefusal> {
        match self.collector.submit(now, admitted)? {
            Submitted::FanOut(fan_out) => {
                self.attach(connection, retry_key);
                Ok(Action::FanOut(fan_out))
            }
            Submitted::Attached { command } => {
                self.attach(connection, retry_key);
                Ok(Action::Pending { command })
            }
            Submitted::Resolved(response) => Ok(Action::Respond(Delivery {
                connection,
                retry_key,
                frame: MessageV1::Response(response).encode().expect("bounded"),
            })),
        }
    }

    /// Dispatch one frame of `connection` from `caller`.
    ///
    /// Two readings of time, for two different questions. `now_ticks`
    /// is the authentication wall clock the admission gate stamps the
    /// receipt with; `now` is the monotonic reading the request's
    /// deadline is measured from. Neither stands in for the other.
    pub fn on_frame(
        &mut self,
        now_ticks: u64,
        now: MonotonicMillis,
        connection: u64,
        caller: &Caller,
        frame: &Frame,
        hub: &WatchHub,
    ) -> Action {
        let message = match decode(frame) {
            Ok(m) => m,
            Err(_) => {
                return Action::Violation {
                    connection,
                    kind: frame.kind,
                };
            }
        };
        match message {
            MessageV1::Request(request) => {
                let key = request.retry_key;
                let admitted = match self.admission.admit_at(now_ticks, now, caller, &request) {
                    Ok(a) => a,
                    Err(refusal) => {
                        let (code, detail) = match refusal {
                            AdmissionRefusal::Malformed => (codes::MALFORMED_REQUEST, "malformed"),
                            AdmissionRefusal::SessionBusy { .. } => {
                                (codes::BACKPRESSURE, "session busy")
                            }
                            AdmissionRefusal::RateLimited { .. } => {
                                (codes::BACKPRESSURE, "admission rate")
                            }
                            AdmissionRefusal::RequestTooLarge { .. } => {
                                (codes::REQUEST_TOO_LARGE, "request too large")
                            }
                            AdmissionRefusal::RoleNotAdmitted(_)
                            | AdmissionRefusal::WrongCluster
                            | AdmissionRefusal::WrongDomain
                            | AdmissionRefusal::SessionMismatch => {
                                (codes::NOT_ADMITTED, "not admitted")
                            }
                        };
                        // The invocation's own command identity wherever the
                        // request is well formed -- a size refusal above all,
                        // which is decided only after it is -- so the caller
                        // can match the answer to what it asked. Only a
                        // request whose logical part does not decode falls
                        // back to an identity of the retry key alone.
                        let command = request
                            .logical()
                            .ok()
                            .and_then(|logical| CommandId::derive(&key, &logical).ok())
                            .unwrap_or_else(|| command_of(&key));
                        return self.respond(connection, key, command, code, detail);
                    }
                };
                let reserved = admitted.reserved;
                // A retry key whose read is waiting on its leader is bound
                // to that read: another payload under it is a conflict,
                // as it would be under an ordered command.
                if let Some(waiting) = self.reads.get(&key) {
                    let command = request
                        .logical()
                        .ok()
                        .and_then(|logical| CommandId::derive(&key, &logical).ok());
                    if command != Some(waiting.command) {
                        self.admission.settled_reservation(&key, reserved);
                        return self.respond(
                            connection,
                            key,
                            command.unwrap_or_else(|| command_of(&key)),
                            codes::REQUEST_IDENTITY_CONFLICT,
                            "retry key bound to another payload",
                        );
                    }
                }
                if let Some(read) = self.read_for(&request) {
                    return self.send_read(now, connection, read, admitted.request, reserved);
                }
                self.order(now, now, connection, key, &admitted.request, reserved)
            }
            MessageV1::ResolveRequest(resolve) => {
                if caller.role != coord_types::wire_v1::PeerRole::Client
                    || resolve.retry_key.session_id != caller.session
                {
                    return self.respond(
                        connection,
                        resolve.retry_key,
                        resolve.command_id,
                        codes::NOT_ADMITTED,
                        "not admitted",
                    );
                }
                let response = match self.collector.resolve(&resolve) {
                    Resolution::Outcome(r) => r,
                    Resolution::Pending => codes::pending_response(resolve.command_id),
                    Resolution::Conflict { .. } => codes::error_response(
                        resolve.command_id,
                        codes::REQUEST_IDENTITY_CONFLICT,
                        "retry key bound to another payload",
                    ),
                    Resolution::Unknown => codes::unknown_response(resolve.command_id),
                };
                Action::Respond(Delivery {
                    connection,
                    retry_key: resolve.retry_key,
                    frame: MessageV1::Response(response).encode().expect("bounded"),
                })
            }
            MessageV1::WatchOpen(open) => self.open_watch(connection, open, hub),
            MessageV1::WatchClose(close) => {
                if let Some(id) = self.watches.remove(&(connection, close.watch_id)) {
                    drop_watch(hub, id);
                }
                let frame = close_frame(close.watch_id, WatchCloseReasonV1::Cancelled, None);
                Action::Respond(Delivery {
                    connection,
                    retry_key: null_key(),
                    frame,
                })
            }
            MessageV1::Hello(_)
            | MessageV1::HelloAck(_)
            | MessageV1::Close(_)
            | MessageV1::Response(_)
            | MessageV1::WatchEvents(_)
            | MessageV1::WatchProgress(_) => Action::Violation {
                connection,
                kind: frame.kind,
            },
        }
    }

    fn open_watch(&mut self, connection: u64, open: WatchOpenV1, hub: &WatchHub) -> Action {
        if self.watches.contains_key(&(connection, open.watch_id)) {
            return Action::Violation {
                connection,
                kind: coord_types::wire_v1::MessageKind::WatchOpen.as_u16(),
            };
        }
        let spec = WatchSpec {
            namespace: open.namespace,
            key: open.key.as_slice().to_vec(),
            range_end: open.range_end.as_ref().map(|e| e.as_slice().to_vec()),
            start_revision: open.start_revision,
            prev_kv: open.prev_kv,
            progress_notify: open.progress_notify,
            queue_capacity: self.watch_queue,
        };
        match hub.register(spec) {
            Ok(registration) => {
                self.watches
                    .insert((connection, open.watch_id), registration.id);
                Action::WatchOpened {
                    connection,
                    watch_id: open.watch_id,
                    registration,
                }
            }
            Err(reason) => Action::Respond(Delivery {
                connection,
                retry_key: null_key(),
                frame: close_frame(open.watch_id, close_reason(reason), None),
            }),
        }
    }

    /// Take up to `max_items` items the hub has for a watch into frames:
    /// complete-revision batches chunked with `complete` on the last
    /// chunk, progress, and the close. `authorize` is the output
    /// authorization of each selected batch (task-37 binds it to one
    /// fresh policy barrier per bounded pump). A batch it denies closes
    /// the watch as unauthorized; one it cannot decide closes it as
    /// source-lost, at the same last complete revision.
    pub fn pump_watch(
        &mut self,
        hub: &WatchHub,
        connection: u64,
        watch_id: u64,
        max_items: usize,
        mut authorize: impl FnMut(&WatchBatch) -> BatchVerdict,
    ) -> Vec<Vec<u8>> {
        let Some(id) = self.watches.get(&(connection, watch_id)).copied() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let mut taken = 0;
        let mut undecided = false;
        while taken < max_items
            && let Some(item) = hub.next(id, |batch| match authorize(batch) {
                BatchVerdict::Permit => true,
                BatchVerdict::Deny => false,
                BatchVerdict::Undecided => {
                    undecided = true;
                    false
                }
            })
        {
            taken += 1;
            match item {
                WatchItem::Batch(batch) => {
                    match watch_frames(watch_id, &batch) {
                        Ok(frames) => out.extend(frames),
                        Err(()) => {
                            // A revision that cannot be framed at all is
                            // not something to panic on after the hub has
                            // already handed it over: the watch is closed
                            // at its last complete revision and the client
                            // reopens from there.
                            self.watches.remove(&(connection, watch_id));
                            out.push(close_frame(
                                watch_id,
                                WatchCloseReasonV1::SourceLost,
                                batch
                                    .revision
                                    .get()
                                    .checked_sub(1)
                                    .and_then(|r| KvRevision::new(r).ok()),
                            ));
                            break;
                        }
                    }
                }
                WatchItem::Progress(revision) => out.push(
                    MessageV1::WatchProgress(WatchProgressV1 { watch_id, revision })
                        .encode()
                        .expect("bounded"),
                ),
                WatchItem::Closed {
                    reason,
                    last_complete_revision,
                } => {
                    self.watches.remove(&(connection, watch_id));
                    // The hub closes a batch that was not permitted as
                    // unauthorized. One that could not be decided is not
                    // a refusal: the caller is told the source is lost,
                    // and resumes from the same revision.
                    let reason = if undecided && matches!(reason, CloseReason::Unauthorized) {
                        WatchCloseReasonV1::SourceLost
                    } else {
                        close_reason(reason)
                    };
                    out.push(close_frame(
                        watch_id,
                        reason,
                        (last_complete_revision.get() > 0).then_some(last_complete_revision),
                    ));
                    break;
                }
            }
        }
        out
    }

    /// Whether `connection`'s watch `watch_id` is still a subscription
    /// here: opened, and not yet cancelled by its caller or ended.
    pub fn holds_watch(&self, connection: u64, watch_id: u64) -> bool {
        self.watches.contains_key(&(connection, watch_id))
    }

    /// Cancel a watch this dispatcher opened, so both the hub and this
    /// dispatcher forget the subscription. Answers whether there was
    /// one.
    ///
    /// The client's own cancel arrives as a frame and is acknowledged;
    /// this is the other way a subscription can end -- its output
    /// stream is gone, so there is nobody to deliver to and nothing to
    /// acknowledge. Leaving the hub's watcher behind would be a queue
    /// filling for a consumer that no longer exists.
    pub fn cancel_watch(&mut self, connection: u64, watch_id: u64, hub: &WatchHub) -> bool {
        match self.watches.remove(&(connection, watch_id)) {
            Some(id) => {
                drop_watch(hub, id);
                true
            }
            None => false,
        }
    }

    /// Evidence from a voter identity.
    pub fn on_evidence(
        &mut self,
        from: PeerProvenance,
        message: ProtocolMessage,
    ) -> Result<Option<Delivery>, EvidenceError> {
        let progress = self.collector.on_evidence(from, message)?;
        Ok(self.deliver(progress))
    }

    /// Record what an offer of a submission achieved, destination by
    /// destination.
    ///
    /// Delivery only: nothing here answers a caller, and nothing here
    /// can fail a command.
    pub fn offered(&mut self, now: MonotonicMillis, report: &crate::collector::Offered) {
        self.collector.offered(now, report);
    }

    /// The re-offers that are due, bounded by `budget` destinations.
    pub fn due_offers(
        &mut self,
        now: MonotonicMillis,
        budget: usize,
    ) -> Vec<crate::collector::FanOut> {
        self.collector.due_offers(now, budget)
    }

    /// Commands that have held neither half of a release long enough,
    /// submitted to every voter again (task-d22); see
    /// [`crate::Collector::due_solicits`].
    pub fn due_solicits(
        &mut self,
        now: MonotonicMillis,
        budget: usize,
    ) -> Vec<crate::collector::FanOut> {
        self.collector.due_solicits(now, budget)
    }

    /// When the next of those falls due; see
    /// [`crate::Collector::next_solicit`].
    pub fn next_solicit(&self) -> Option<MonotonicMillis> {
        self.collector.next_solicit()
    }

    /// A destination's link has come back; its re-offers fall due now
    /// (see [`crate::collector::Collector::reachable_again`]).
    pub fn reachable_again(
        &mut self,
        replica: &coord_types::ids::ReplicaId,
        now: MonotonicMillis,
    ) -> usize {
        self.collector.reachable_again(replica, now)
    }

    /// The ballot evidence is counted under changed: see
    /// [`crate::Collector::reconfigure`] (task-d01).
    pub fn reconfigure(&mut self, quorum: coord_consensus::BallotConfiguration) {
        self.collector.reconfigure(quorum);
    }

    /// The ballot evidence is counted under.
    pub fn ballot(&self) -> coord_types::ids::Ballot {
        self.collector.quorum().ballot()
    }

    /// When the next re-offer falls due, on the clock `due_offers` is
    /// given; see [`crate::Collector::next_due`].
    pub fn next_due(&self) -> Option<MonotonicMillis> {
        self.collector.next_due()
    }

    /// Commands that still owe a destination an enqueue (diagnostic).
    pub fn undelivered(&self) -> usize {
        self.collector.undelivered()
    }

    /// A release from the leader.
    pub fn on_release(
        &mut self,
        from: PeerProvenance,
        released: ReleasedResult,
    ) -> Result<Option<Delivery>, EvidenceError> {
        let progress = self.collector.on_release(from, released)?;
        Ok(self.deliver(progress))
    }

    /// What the voter beside the collector executed
    /// ([`crate::Collector::on_own_result`]).
    pub fn on_own_result(
        &mut self,
        me: coord_types::ids::ReplicaId,
        released: ReleasedResult,
    ) -> Result<Option<Delivery>, EvidenceError> {
        let progress = self.collector.on_own_result(me, released)?;
        Ok(self.deliver(progress))
    }

    /// Pending commands the collector holds half of a release for
    /// (task-c02), and those the record may settle alone (task-d22): the
    /// ones a durable record is consulted for.
    pub fn half_established(&self) -> Vec<(CommandId, RetryKey)> {
        self.collector.half_established()
    }

    /// Settle a half-held command from the durable record of its
    /// execution on this node (task-c02).
    pub fn settle_from_record(
        &mut self,
        command: CommandId,
        result_digest: coord_types::identity::Digest32,
        position: coord_types::ids::ExecutionPosition,
        revision: Option<coord_types::ids::KvRevision>,
        response: &[u8],
    ) -> Result<Option<Delivery>, crate::collector::SettleError> {
        let progress = self.collector.settle_from_record(
            command,
            result_digest,
            position,
            revision,
            response,
        )?;
        Ok(self.deliver(progress))
    }

    /// [`crate::Collector::settle_conflict_from_record`], then account the
    /// release as any other: the session slot is freed and the attached
    /// caller answered.
    pub fn settle_conflict_from_record(
        &mut self,
        command: CommandId,
        bound: CommandId,
    ) -> Result<Option<Delivery>, crate::collector::SettleError> {
        let progress = self.collector.settle_conflict_from_record(command, bound)?;
        Ok(self.deliver(progress))
    }

    fn deliver(&mut self, progress: Progress) -> Option<Delivery> {
        let Progress::Released(release) = progress else {
            return None;
        };
        self.settle_release(&release)
    }

    /// Account a release the collector produced (when the runtime drove
    /// the collector directly): frees the session slot, detaches the
    /// owner and yields the delivery for the attached caller, if any.
    pub fn settle_release(&mut self, release: &Release) -> Option<Delivery> {
        self.admission.settled(&release.retry_key);
        let connection = self.owner.remove(&release.retry_key);
        if let Some(c) = connection
            && let Some(set) = self.by_connection.get_mut(&c)
        {
            set.remove(&release.retry_key);
        }
        let connection = connection.filter(|_| release.attached)?;
        Some(Delivery {
            connection,
            retry_key: release.retry_key,
            frame: MessageV1::Response(release.response.clone())
                .encode()
                .expect("bounded"),
        })
    }

    /// Client deadlines that passed: the attached callers hear that the
    /// outcome is pending (never failed) and resolvable by identity; the
    /// commands keep collecting.
    pub fn expire(&mut self, now: MonotonicMillis) -> Vec<Delivery> {
        let mut out = Vec::new();
        for expired in self.collector.expire(now) {
            if let Some(connection) = self.owner.remove(&expired.retry_key) {
                if let Some(set) = self.by_connection.get_mut(&connection) {
                    set.remove(&expired.retry_key);
                }
                self.collector.cancel(&expired.retry_key);
                self.admission.settled(&expired.retry_key);
                out.push(Delivery {
                    connection,
                    retry_key: expired.retry_key,
                    frame: MessageV1::Response(codes::pending_response(expired.command))
                        .encode()
                        .expect("bounded"),
                });
            }
        }
        out
    }

    /// A connection closed: its requests are cancelled (they keep
    /// collecting and stay resolvable), its watches are cancelled.
    pub fn on_connection_closed(&mut self, connection: u64, hub: &WatchHub) -> Vec<CommandId> {
        let mut cancelled = Vec::new();
        // A read nobody waits for is not ordered: it changes nothing.
        let reads: Vec<RetryKey> = self
            .reads
            .iter()
            .filter(|(_, r)| r.connection == connection)
            .map(|(k, _)| *k)
            .collect();
        for key in reads {
            self.reads.remove(&key);
            self.admission.settled(&key);
        }
        for key in self.by_connection.remove(&connection).unwrap_or_default() {
            self.owner.remove(&key);
            if let Some(command) = self.collector.cancel(&key) {
                cancelled.push(command);
            }
        }
        let watches: Vec<(u64, u64)> = self
            .watches
            .keys()
            .filter(|(c, _)| *c == connection)
            .copied()
            .collect();
        for k in watches {
            if let Some(id) = self.watches.remove(&k) {
                drop_watch(hub, id);
            }
        }
        cancelled
    }

    /// Submit an admitted request for ordering: the path every request
    /// that is not a leader read takes, and the one a refused read takes
    /// after.
    ///
    /// `since` is when the request was presented, which its client
    /// deadline is measured from.
    fn order(
        &mut self,
        now: MonotonicMillis,
        since: MonotonicMillis,
        connection: u64,
        key: RetryKey,
        admitted: &AdmittedRequest,
        reserved: bool,
    ) -> Action {
        match self.collector.submit_since(now, since, admitted) {
            Ok(Submitted::FanOut(fan_out)) => {
                self.attach(connection, key);
                Action::FanOut(fan_out)
            }
            Ok(Submitted::Attached { command }) => {
                self.attach(connection, key);
                Action::Pending { command }
            }
            Ok(Submitted::Resolved(response)) => {
                // Resolved: the invocation is finished, so its slot
                // frees whoever presented it.
                self.admission.settled(&key);
                Action::Respond(Delivery {
                    connection,
                    retry_key: key,
                    frame: MessageV1::Response(response).encode().expect("bounded"),
                })
            }
            Err(refusal) => {
                // Only if this presentation took the slot. A conflicting
                // payload under a pending retry key is refused while the
                // original request is still outstanding and still holds
                // its reservation.
                self.admission.settled_reservation(&key, reserved);
                let (code, detail) = match refusal {
                    SubmitRefusal::Malformed => (codes::MALFORMED_REQUEST, "malformed"),
                    SubmitRefusal::RequestIdentityConflict { .. } => (
                        codes::REQUEST_IDENTITY_CONFLICT,
                        "retry key bound to another payload",
                    ),
                    SubmitRefusal::Backpressure { .. } => {
                        self.admission.refused_at_collection_bound();
                        (codes::BACKPRESSURE, "domain at its collection bound")
                    }
                };
                self.respond(connection, key, command_of(&key), code, detail)
            }
        }
    }

    /// The leader and the request of a read the barrier would serve, if
    /// `request` is one and this collector is sending reads there.
    ///
    /// Not an invocation the collector has bound, being collected or
    /// retained: a retry of a read that went the ordered way waits for
    /// that answer, or is given it, since the command may already have
    /// executed -- whether or not a caller is still attached to it.
    fn read_for(&self, request: &RequestV1) -> Option<(Ballot, CommandId, RequestV1)> {
        if !self.leader_reads
            || self.owner.contains_key(&request.retry_key)
            || self.collector.is_bound(&request.retry_key)
        {
            return None;
        }
        let (logical, command) = request.command().ok()?;
        if !servable(&logical) {
            return None;
        }
        Some((self.collector.quorum().ballot(), command, request.clone()))
    }

    /// Send `read` to the leader of `ballot`, holding what ordering it
    /// would need until the answer.
    fn send_read(
        &mut self,
        now: MonotonicMillis,
        connection: u64,
        (ballot, command, request): (Ballot, CommandId, RequestV1),
        admitted: AdmittedRequest,
        reserved: bool,
    ) -> Action {
        let key = request.retry_key;
        let client_deadline =
            (request.deadline_ms > 0).then(|| now.plus(u64::from(request.deadline_ms)));
        // The same read presented again before its answer (its payload
        // checked by the caller): this caller waits for that one, under
        // the deadline it presented, as an attach to an ordered command
        // does.
        if let Some(waiting) = self.reads.get_mut(&key) {
            debug_assert_eq!(waiting.command, command);
            waiting.connection = connection;
            waiting.since = now;
            waiting.client_deadline = client_deadline;
            return Action::Pending { command };
        }
        let Ok(frame) = read_frame(&ReadV1 { ballot, request }) else {
            return self.order(now, now, connection, key, &admitted, reserved);
        };
        self.reads.insert(
            key,
            PendingRead {
                connection,
                command,
                leader: ballot.leader,
                admitted,
                reserved,
                since: now,
                fallback_at: now.plus(READ_FALLBACK_MILLIS),
                client_deadline,
            },
        );
        Action::Read(ReadPlan {
            command,
            retry_key: key,
            leader: ballot.leader,
            frame,
        })
    }

    /// The leader's answer to a read (task-d50), by the provenance the
    /// transport bound its link to.
    ///
    /// Only the voter the read was sent to answers it, and only on a
    /// voter's link: an observer's or learner's, bound under the leader's
    /// replica, answers nothing, and the read keeps waiting for the
    /// leader (design Section 10.1). A served result is the caller's,
    /// still to pass the frontend's output gate; a refusal orders the
    /// read instead.
    pub fn on_read_answer(
        &mut self,
        now: MonotonicMillis,
        from: PeerProvenance,
        answer: ReadAnswerV1,
    ) -> Option<ReadResolution> {
        if !from.is_voter() {
            return None;
        }
        let from = from.from();
        let key = answer.retry_key;
        if self.reads.get(&key)?.leader != from {
            return None;
        }
        let waiting = self.reads.remove(&key)?;
        if let ReadOutcomeV1::Served { response } = answer.outcome
            && response.len() <= crate::collector::MAX_DELIVERABLE_RESULT_BYTES
            && let Ok(result) = BoundedBytes::new(response)
        {
            self.admission.settled(&key);
            return Some(ReadResolution::Answer(Delivery {
                connection: waiting.connection,
                retry_key: key,
                frame: MessageV1::Response(ResponseV1 {
                    command_id: waiting.command,
                    outcome: OutcomeV1::Ok {
                        revision: None,
                        result,
                    },
                })
                .encode()
                .expect("bounded"),
            }));
        }
        Some(ReadResolution::Ordered(self.order(
            now,
            waiting.since,
            waiting.connection,
            key,
            &waiting.admitted,
            waiting.reserved,
        )))
    }

    /// Reads whose leader has not answered by their deadline (task-d50).
    ///
    /// One whose client deadline passed is answered as an ordered
    /// command is at its deadline: pending, resolvable by identity. A
    /// read never ordered changed nothing, and resolving it finds
    /// nothing. Any other is ordered instead, under the deadline it was
    /// presented with.
    pub fn expire_reads(&mut self, now: MonotonicMillis) -> Vec<Action> {
        let due: Vec<RetryKey> = self
            .reads
            .iter()
            .filter(|(_, r)| r.deadline() <= now)
            .map(|(k, _)| *k)
            .collect();
        let mut out = Vec::new();
        for key in due {
            let waiting = self.reads.remove(&key).expect("listed");
            if waiting.client_deadline.is_some_and(|d| d <= now) {
                self.admission.settled(&key);
                out.push(Action::Respond(Delivery {
                    connection: waiting.connection,
                    retry_key: key,
                    frame: MessageV1::Response(codes::pending_response(waiting.command))
                        .encode()
                        .expect("bounded"),
                }));
                continue;
            }
            out.push(self.order(
                now,
                waiting.since,
                waiting.connection,
                key,
                &waiting.admitted,
                waiting.reserved,
            ));
        }
        out
    }

    /// Order the read `key` now, without waiting for its deadline: its
    /// leader could not be reached at all (task-d50).
    pub fn order_read(&mut self, now: MonotonicMillis, key: &RetryKey) -> Option<Action> {
        let waiting = self.reads.remove(key)?;
        Some(self.order(
            now,
            waiting.since,
            waiting.connection,
            *key,
            &waiting.admitted,
            waiting.reserved,
        ))
    }

    /// The earliest deadline of a read waiting on its leader.
    pub fn next_read_deadline(&self) -> Option<MonotonicMillis> {
        self.reads.values().map(PendingRead::deadline).min()
    }

    fn attach(&mut self, connection: u64, key: RetryKey) {
        // A retry can arrive on a new connection. Leaving the key in the
        // old connection's set would make that connection's close remove
        // the new owner and cancel the request, so the release would
        // never reach the connection now waiting for it.
        if let Some(previous) = self.owner.insert(key, connection)
            && previous != connection
            && let Some(keys) = self.by_connection.get_mut(&previous)
        {
            keys.remove(&key);
            if keys.is_empty() {
                self.by_connection.remove(&previous);
            }
        }
        self.by_connection
            .entry(connection)
            .or_default()
            .insert(key);
    }

    fn respond(
        &mut self,
        connection: u64,
        key: RetryKey,
        command: CommandId,
        code: u16,
        detail: &str,
    ) -> Action {
        Action::Respond(Delivery {
            connection,
            retry_key: key,
            frame: MessageV1::Response(codes::error_response(command, code, detail))
                .encode()
                .expect("bounded"),
        })
    }
}

/// The identity a refusal names when no canonical command exists: the
/// retry key's own canonical digest under the command domain, so a
/// client can correlate the refusal with its invocation.
fn command_of(key: &RetryKey) -> CommandId {
    CommandId(coord_types::identity::HashDomain::CommandId.digest(&[&key.canonical_bytes()]))
}

/// Cancel a watch and drain it so the hub forgets it: queued batches are
/// discarded (the client cancelled) and the close is consumed here.
fn drop_watch(hub: &WatchHub, id: WatchId) {
    hub.cancel(id);
    while let Some(item) = hub.next(id, |_| true) {
        if matches!(item, WatchItem::Closed { .. }) {
            break;
        }
    }
}

fn null_key() -> RetryKey {
    RetryKey {
        cluster_id: coord_types::ids::ClusterId([0; 16]),
        domain_id: coord_types::ids::DomainId([0; 16]),
        session_id: coord_types::ids::SessionId([0; 16]),
        client_instance_id: coord_types::ids::ClientInstanceId([0; 16]),
        request_sequence: coord_types::ids::RequestSequence::new(1).expect("non-zero"),
    }
}

fn close_frame(watch_id: u64, reason: WatchCloseReasonV1, last: Option<KvRevision>) -> Vec<u8> {
    MessageV1::WatchClose(WatchCloseV1 {
        watch_id,
        reason,
        last_complete_revision: last,
    })
    .encode()
    .expect("bounded")
}

/// What a watch's output authorization decided for one selected batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchVerdict {
    /// The batch may be delivered.
    Permit,
    /// Current policy does not permit it: the watch closes as
    /// unauthorized.
    Deny,
    /// This node cannot decide now (its policy may be behind the
    /// domain's, #312): nothing is delivered, and the watch closes as
    /// source-lost at its last complete revision, which the caller
    /// resumes from.
    Undecided,
}

const fn close_reason(reason: CloseReason) -> WatchCloseReasonV1 {
    match reason {
        CloseReason::Cancelled => WatchCloseReasonV1::Cancelled,
        CloseReason::Compacted => WatchCloseReasonV1::Compacted,
        CloseReason::SlowConsumer => WatchCloseReasonV1::SlowConsumer,
        CloseReason::Unauthorized => WatchCloseReasonV1::Unauthorized,
        CloseReason::HubClosed => WatchCloseReasonV1::SourceLost,
    }
}

/// The encoded size a watch frame may take: the class limit of the watch
/// kind range, less room for the frame header and the message's own
/// fields. Fragmenting by event count alone was not enough — a batch of
/// fewer than [`MAX_EVENTS_PER_BATCH`] large events still overran the
/// limit, and the encode that discovered it did so after the hub had
/// dequeued the batch.
const MAX_WATCH_PAYLOAD: usize = (KindRange::Watch.max_frame_length() as usize) - 64 * 1024;

/// What one event costs in an encoded frame: its bytes plus room for the
/// length prefixes, revisions and version around them. Deliberately an
/// over-estimate, so a fragment built to this budget always encodes.
fn event_cost(event: &KvEvent) -> usize {
    event.key.len()
        + event.entry.as_ref().map_or(0, |e| e.value.len())
        + event.prev.as_ref().map_or(0, |p| p.value.len())
        + 64
}

/// Frame one complete revision, fragmented by both event count and
/// encoded size. `Err` means even a single event does not fit, which the
/// caller answers by closing the watch rather than by panicking.
fn watch_frames(watch_id: u64, batch: &WatchBatch) -> Result<Vec<Vec<u8>>, ()> {
    let mut fragments: Vec<Vec<&KvEvent>> = Vec::new();
    let mut current: Vec<&KvEvent> = Vec::new();
    let mut bytes = 0usize;
    for event in &batch.events {
        let cost = event_cost(event);
        if cost > MAX_WATCH_PAYLOAD {
            return Err(());
        }
        if !current.is_empty()
            && (current.len() == MAX_EVENTS_PER_BATCH || bytes + cost > MAX_WATCH_PAYLOAD)
        {
            fragments.push(core::mem::take(&mut current));
            bytes = 0;
        }
        bytes += cost;
        current.push(event);
    }
    // A revision with no events still yields one complete fragment.
    fragments.push(current);
    let last = fragments.len() - 1;
    let mut out = Vec::with_capacity(fragments.len());
    for (i, events) in fragments.into_iter().enumerate() {
        let events: Vec<EventV1> = events
            .into_iter()
            .map(|e| event_v1(e, batch.revision))
            .collect();
        out.push(
            MessageV1::WatchEvents(WatchEventsV1 {
                watch_id,
                revision: batch.revision,
                events: BoundedVec::new(events).map_err(|_| ())?,
                complete: i == last,
            })
            .encode()
            .map_err(|_| ())?,
        );
    }
    Ok(out)
}

fn event_v1(event: &KvEvent, revision: KvRevision) -> EventV1 {
    let entry = event.entry.as_ref();
    // A delete has no new entry: its metadata is the removed one's, which
    // the event still carries. Reporting zero would lose the deleted
    // key's creation revision although it is right there.
    let prev = event.prev.as_ref();
    EventV1 {
        kind: match event.kind {
            KvEventKind::Put => EventKindV1::Put,
            KvEventKind::Delete => EventKindV1::Delete,
        },
        key: BoundedBytes::new(event.key.clone()).expect("stored keys are bounded"),
        value: BoundedBytes::new(entry.map(|e| e.value.clone()).unwrap_or_default())
            .expect("stored values are bounded"),
        create_revision: entry
            .or(prev)
            .map(|e| e.create_revision)
            .unwrap_or(KvRevision::ZERO),
        mod_revision: entry.map(|e| e.mod_revision).unwrap_or(revision),
        version: entry.map(|e| e.version).unwrap_or(0),
        prev_value: prev
            .map(|p| BoundedBytes::new(p.value.clone()).expect("stored values are bounded")),
    }
}

#[cfg(test)]
mod tests {
    use coord_state::KvEntry;
    use coord_storage::watch::WatchBatch;

    use super::*;

    fn rev(n: u64) -> KvRevision {
        KvRevision::new(n).expect("non-zero")
    }

    fn entry(value: Vec<u8>, created: u64, modified: u64) -> KvEntry {
        KvEntry {
            value,
            create_revision: rev(created),
            mod_revision: rev(modified),
            version: 1,
            lease: None,
            lease_generation: None,
        }
    }

    #[test]
    fn a_revision_of_large_events_is_fragmented_by_encoded_size() {
        // Fragmenting by event count alone let a batch of fewer than
        // MAX_EVENTS_PER_BATCH large events exceed the watch class limit,
        // and the encode that discovered it ran after the hub had already
        // handed the batch over.
        let events: Vec<KvEvent> = (0..32u32)
            .map(|i| KvEvent {
                kind: KvEventKind::Put,
                key: i.to_be_bytes().to_vec(),
                entry: Some(entry(vec![7u8; 1024 * 1024], 1, 2)),
                prev: None,
            })
            .collect();
        let batch = WatchBatch {
            revision: rev(2),
            events,
        };
        let frames = watch_frames(9, &batch).expect("every event fits on its own");
        assert!(
            frames.len() > 1,
            "32 MiB of events is more than one frame: {}",
            frames.len()
        );
        for frame in &frames {
            assert!(
                frame.len() <= KindRange::Watch.max_frame_length() as usize,
                "a fragment stays within the class limit: {}",
                frame.len()
            );
        }
    }

    #[test]
    fn an_empty_revision_is_still_one_complete_fragment() {
        let batch = WatchBatch {
            revision: rev(5),
            events: Vec::new(),
        };
        assert_eq!(watch_frames(9, &batch).expect("framed").len(), 1);
    }

    #[test]
    fn a_delete_event_reports_the_removed_entry_creation_revision() {
        // The removed entry is in `prev`, so reading only `entry` reported
        // zero and native watch clients lost the deleted key's creation
        // metadata although the event still carried it.
        let event = KvEvent {
            kind: KvEventKind::Delete,
            key: b"k".to_vec(),
            entry: None,
            prev: Some(entry(b"v".to_vec(), 3, 7)),
        };
        let encoded = event_v1(&event, rev(9));
        assert_eq!(encoded.kind, EventKindV1::Delete);
        assert_eq!(encoded.create_revision, rev(3));
        assert_eq!(encoded.mod_revision, rev(9), "the delete's own revision");
        assert_eq!(
            encoded.prev_value.as_ref().map(|v| v.as_slice()),
            Some(&b"v"[..])
        );
        assert!(encoded.value.as_slice().is_empty());
    }
}
