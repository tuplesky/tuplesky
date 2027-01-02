//! The serving loop: transport in, frontend decision, storage out
//! (design Sections 3.2, 4.3, 22.1).
//!
//! Every piece this joins was built to hold none of the others.
//! `coord-transport` negotiates and frames and does not know what a
//! session is. `coord-session` decides what a frame of a bound
//! connection means and holds no sockets. `coord-collector` plans a
//! submission and does not send it. `coord-daemon` says what each
//! decision does to the stream it arrived on, and drives one voter's
//! effects, and owns neither the endpoint nor the store.
//!
//! This is where they meet, and it is deliberately the only place they
//! do: a join that happened in several places would be several
//! opportunities for one of them to answer the wrong caller.

use std::collections::BTreeMap;

use coord_authn::ClockHealth;
use coord_checkpoint::local::LocalLimits;
use coord_checkpoint::{
    BaselineError, ImagePace, LocalBaseline, LocalCheckpointStore, Publication, Written,
};
use coord_collector::ingress::is_collector;
use coord_collector::wire::{
    KIND_EVIDENCE, KIND_FRESHNESS, KIND_FRESHNESS_ANSWER, KIND_READ, KIND_READ_ANSWER,
    KIND_RELEASE, KIND_SUBMIT, decode_evidence, decode_freshness_answer, decode_read_answer,
    decode_release,
};
use coord_collector::{
    Admission, AdmissionLimits, Collector, CollectorConfig, Dispatcher, MonotonicMillis,
};
use coord_core::event::PeerProvenance;
use coord_daemon::mailbox::LocalRoute;
use coord_daemon::metrics::Stage;
use coord_daemon::node::DriveError;
use coord_daemon::pending::Pending;
use coord_daemon::serve::{Step, step};
use coord_daemon::voter::Voter;
use coord_daemon::{Config, fanout};
use coord_membership::membership::Membership;
use coord_session::{
    AuthorizationBarrier, BindError, BindingConfig, BoundFrontend, Delivered, Ingress, PolicyError,
    PolicySource, StorePolicySource, ViewPolicySource,
};
use coord_storage::JournaledError;
use coord_storage::history::HistoryWritten;
use coord_storage::views::ViewBudget;
use coord_storage::{Applier, Persistence};
use coord_store_api::{EngineError, ErrorClass};
use coord_transport::{Responder, Transport, TransportEvent};
use coord_types::ids::{NamespaceId, ReplicaId, SessionId};
use coord_types::wire_v1::{Frame, MessageV1, decode};
use coord_types::{CommandId, RetryKey};

/// Why the loop could not be built.
#[derive(Debug)]
pub enum ServeError {
    /// The configuration does not name the token service this process
    /// needs to verify its callers.
    NoTokenService,
    /// The issuer's published keys could not be read.
    Jwks {
        /// Where this node looked.
        path: String,
        /// Why.
        reason: String,
    },
    /// The committed configuration does not describe a quorum.
    Quorum(String),
}

impl core::fmt::Display for ServeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ServeError::NoTokenService => f.write_str(
                "this process serves clients but names no token service to verify them against",
            ),
            ServeError::Jwks { path, reason } => {
                write!(f, "cannot read the issuer's keys at {path}: {reason}")
            }
            ServeError::Quorum(why) => {
                write!(f, "the committed configuration is not a quorum: {why}")
            }
        }
    }
}

impl core::error::Error for ServeError {}

/// A caller's stream held for its answer, and whether it asked a current
/// read: which of the frontend's two distributions its wait goes in
/// (task-d97).
struct Held {
    responder: Responder,
    read: bool,
}

/// A caller's frame naming a past invocation, held for a cut (#312
/// finding 1, task-d145): handled as if it arrived again once this
/// voter's store has reached an answer to a freshness ask sent after it
/// arrived, or once the allowance from its arrival has run, when the
/// policy it is handled under is stale and discloses nothing.
struct Fenced {
    arrival: std::time::Instant,
    connection: u64,
    event: TransportEvent,
}

impl Frontend {
    /// `responder`'s request is answered now: from its arrival to here
    /// goes into the writes' or the reads' distribution (task-d97, #191
    /// review). An answer from consensus, the read barrier or a retained
    /// result; an answer at the door, a refusal or a binding, is not an
    /// operation's and is not counted.
    fn answered(&mut self, responder: &Responder, read: bool) {
        let waited = responder.received().elapsed();
        if read {
            self.answered.reads.record(waited);
        } else {
            self.answered.writes.record(waited);
        }
    }
}

/// The frontend of one domain: what a caller's frame means, and where a
/// submission goes.
///
/// It holds no store. The store belongs to whatever is writing it --
/// a voter in this process, or, for a process that only serves, the
/// applier itself -- and is passed in for the one decision that needs
/// it. That is not a style choice: a frontend with its own handle on
/// the store would be a second writer's worth of opportunity, and the
/// profile has exactly one.
pub struct Frontend {
    frontend: BoundFrontend,
    membership: Membership,
    pending: Pending<Held>,
    /// From a request's arrival to its answer, writes and reads apart
    /// (task-d97, #191 review).
    answered: coord_daemon::metrics::Answered,
    /// The ingress of a voter running in this process, where there is
    /// one. A frontend-only process has `None` here and reaches every
    /// voter over the wire.
    local: Option<LocalRoute>,
    /// The output stream of every live watch, by the connection and the
    /// client's own identifier for the subscription, each written by a
    /// worker of its own off the domain loop (#312 finding 2).
    ///
    /// A watch is the one shape whose stream outlives the frame that
    /// opened it: the caller opens it once and the events, the progress
    /// notifications and finally the close are written onto that same
    /// stream for as long as the subscription lasts. So the responder is
    /// kept here rather than in `pending`, which holds a stream until
    /// one result arrives and then lets it go.
    watches: crate::delivery::Deliveries,
    /// What the loop has done, for the readiness report. Counts, not
    /// contents: a diagnostic that carried a caller's data would be a
    /// disclosure by another name.
    counts: Counts,
}

/// What a serving loop has seen.
///
/// Every submission count below says an ingress accepted responsibility
/// for a frame. None of them says a voter processed it, that anything
/// became durable, or that a command was applied: evidence is counted by
/// the collector, by voter identity, and nowhere else.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// Frames taken by a voter running in this process.
    pub queued_local: u64,
    /// Frames the transport admitted for a voter elsewhere.
    pub queued_remote: u64,
    /// Targets the committed configuration does not name as voters of
    /// this domain: the plan and the configuration disagree.
    pub not_a_voter: u64,
    /// Destinations whose ingress was full. A live voter under load, not
    /// an absent one.
    pub saturated: u64,
    /// Destinations there was no route to. Not a failure of the
    /// submission: only the quorum rule decides that.
    pub unavailable: u64,
    /// Destinations an envelope could not reach as it stood. Permanent
    /// for that frame, so it is not repeated on the congestion
    /// schedule.
    pub undeliverable: u64,
    /// Offers of a submission this node made again, to destinations
    /// that had not taken it. Not second submissions: the same
    /// envelope, the same command identity.
    pub reoffered: u64,
    /// Submissions of pending commands that held neither half of a
    /// release, sent to every voter again to ask for their evidence
    /// (task-d22).
    pub solicited: u64,
    /// Submissions this node's own voter refused at its door.
    pub refused: u64,
    /// Results the collector released to a waiting caller.
    pub released: u64,
    /// Evidence and releases this voter sent back to the collector in
    /// another process that submitted the command.
    pub returned: u64,
    /// Evidence this voter could not return: the collector that
    /// submitted is no longer reachable. The command is unaffected --
    /// it is established and durable by the quorum rule, not by whether
    /// one submitter heard about it.
    pub unreturnable: u64,
    /// Hand-offs to the transport that carried `returned` and
    /// `unreturnable`: one a collector's connection for each round this
    /// voter carried, whatever it held for that collector (task-d115,
    /// lever 4). `returned` over this is the frames a hand-off.
    pub returned_sends: u64,
    /// Evidence and releases kept to be offered again: refused because
    /// the collector's lane queue was full, or made while frames for that
    /// collector were kept, and queued behind them
    /// ([`coord_daemon::unreturned`]).
    pub kept_returns: u64,
    /// Of `returned`, frames that had been kept first.
    pub returned_again: u64,
    /// Watches opened.
    pub watches: u64,
    /// The api plane's frames by kind (task-d88's R3).
    pub api_frames: coord_daemon::metrics::ApiFrames,
    /// Frames written onto a watch's own stream: events, progress and
    /// closes. A watch that was opened and never pumped is the
    /// difference between this and `watches`.
    pub watch_frames: u64,
    /// Watches whose stream ended before the subscription did: the
    /// caller stopped reading, or the connection went. The subscription
    /// is forgotten with the stream; nothing is retained for a consumer
    /// that is no longer there.
    pub watches_lost: u64,
    /// Frames and effects this build has no loop for yet, counted rather
    /// than discarded so what arrives is visible.
    pub unserved: u64,
    /// Evidence this voter produced for a command whose submitter it did
    /// not know yet, held until it does.
    pub parked: u64,
    /// Held evidence let go because the submission naming it did not
    /// arrive inside the window the race can take.
    ///
    /// Ordinary under load, and the ordinary cause is named: a
    /// collector's fan-out that the peer's lane could not queue is
    /// dropped by the transport, so this voter is never told where that
    /// command's evidence belongs. The command is decided and durable
    /// on a quorum that did get the submission, and the caller resolves
    /// it by identity.
    pub unclaimed: u64,
    /// Held evidence dropped because the hold itself was full.
    ///
    /// Not ordinary. The hold is bounded by the commands that can be in
    /// this state at once, and reaching it means more were than the
    /// bound allows for -- an operator wants to know that the bound and
    /// the traffic have diverged, which is a different thing from a
    /// submission that never came.
    pub crowded_out: u64,
    /// Commands the collector completed from this node's own durable
    /// record of their execution, because half of what a release needs
    /// had arrived and the other half had not (task-c02).
    pub settled_from_record: u64,
}

impl Frontend {
    /// Count evidence under `active`, the ballot the voter beside this
    /// collector votes in (task-d01). A ballot change voids what was
    /// counted under the old one. Only this process's own collector: a
    /// frontend with no voter beside it has nothing to follow (the
    /// task-d01 plan entry records the gap).
    ///
    /// The voter's node also says whether `Feature::AnswerOnRelease` is
    /// active (task-d100, step A); while it is, this collector marks the
    /// commands it submits as answered on the leader's release alone. And
    /// whether `Feature::BatchedRound` is (task-d102, task-d100's step B):
    /// while both are, it relays them to the ballot's leader alone.
    fn follow(&mut self, active: coord_types::ids::Ballot, answer_on_release: bool, relay: bool) {
        self.frontend
            .dispatcher_mut()
            .set_answer_on_release(answer_on_release);
        self.frontend.dispatcher_mut().set_relay(relay);
        if self.frontend.dispatcher_mut().ballot() != active
            && let Ok(quorum) = coord_consensus::BallotConfiguration::c2_default(
                active.epoch,
                active,
                self.membership.voters().map(|v| v.node).collect(),
            )
        {
            self.frontend.dispatcher_mut().reconfigure(quorum);
        }
    }
    /// Build the frontend this configuration describes.
    ///
    /// `local` is the ingress of a voter running in this process, where
    /// there is one. It is a capability the voter's runtime hands over,
    /// not something the frontend may decide it has; which target it
    /// applies to is still the committed configuration's answer, checked
    /// on every submission.
    pub fn new(
        config: &Config,
        membership: Membership,
        local: Option<LocalRoute>,
    ) -> Result<Self, ServeError> {
        let sts = config.sts.as_ref().ok_or(ServeError::NoTokenService)?;
        let jwks = verification_keys(&sts.jwks)?;

        // The quorum is the committed configuration's, never a setting:
        // a frontend that could be told its own quorum could be told a
        // smaller one, and would then release results on less evidence
        // than the cluster agreed on.
        let quorum = quorum_of(&membership)?;

        let collector = Collector::new(CollectorConfig {
            quorum,
            max_pending: config.limits.max_outstanding_per_session,
            max_resolved: config.limits.max_outstanding_per_session,
            // Derived from the two bounds that already govern this
            // domain rather than given a number of its own: what the
            // collector may owe at once is at most one whole submission
            // envelope for each command it may hold pending -- the
            // request, and the admission facts, request fields and
            // frame header the envelope carries around it
            // (`SUBMIT_ENVELOPE_ALLOWANCE`). The request alone is not
            // what is held, and budgeting only it refused a legal
            // request near the limit when one command may be pending. A
            // separate setting here could be raised past either bound
            // and would stop meaning anything.
            max_undelivered_bytes: coord_collector::undelivered_budget(
                config.limits.max_outstanding_per_session,
                config.limits.max_request_bytes,
            ),
        });
        let admission = Admission::new(
            membership.cluster(),
            membership.domain(),
            AdmissionLimits {
                max_pending_per_session: config.limits.max_outstanding_per_session,
                // Enforced here, at the door, and not only budgeted: the
                // setting used to size the collector's undelivered bytes
                // and bound nothing a caller sent.
                max_request_bytes: config.limits.max_request_bytes,
                max_admitted_per_second: Some(config.limits.max_admitted_per_second),
            },
        );
        let mut dispatcher =
            Dispatcher::new(admission, collector, config.limits.max_live_subscriptions);
        // A frontend with a voter beside it follows that voter's ballot,
        // so it knows who leads; one without does not, and orders every
        // read (task-d50).
        dispatcher.set_leader_reads(
            local.is_some() && config.reads.path == coord_daemon::ReadPath::Leader,
        );
        if cfg!(feature = "skip-read-confirmation") {
            eprintln!(
                "coordd: built with skip-read-confirmation, the register check's negative \
                 control: a leader serves reads without confirming its ballot, and they are \
                 not linearizable"
            );
        }
        let frontend = BoundFrontend::new(
            dispatcher,
            BindingConfig {
                issuer: sts.issuer.clone(),
                resource: sts.resource.clone(),
                jwks,
                cluster: membership.cluster(),
                domain: membership.domain(),
            },
            PUMP_BOUND,
            config.limits.max_outstanding_per_session,
        );
        Ok(Frontend {
            frontend,
            membership,
            pending: Pending::new(),
            answered: coord_daemon::metrics::Answered::default(),
            local,
            watches: crate::delivery::Deliveries::default(),
            counts: Counts::default(),
        })
    }
}

/// The ballot every replica of this epoch starts at.
///
/// Derived from the committed configuration and from nothing else, so
/// the voter that leads it and the frontend that counts evidence for it
/// cannot come to different answers -- which they would, silently, if
/// each worked it out its own way.
pub fn genesis_ballot(membership: &Membership) -> Result<coord_types::ids::Ballot, ServeError> {
    Ok(coord_types::ids::Ballot {
        epoch: membership.epoch(),
        number: 0,
        leader: membership
            .voters()
            .map(|v| v.node)
            .next()
            .ok_or_else(|| ServeError::Quorum("no voters".into()))?,
    })
}

/// The quorum rule of the committed configuration.
pub fn quorum_of(
    membership: &Membership,
) -> Result<coord_consensus::BallotConfiguration, ServeError> {
    let voters = membership.voters().map(|v| v.node).collect();
    let ballot = genesis_ballot(membership)?;
    coord_consensus::BallotConfiguration::c2_default(membership.epoch(), ballot, voters)
        .map_err(|e| ServeError::Quorum(format!("{e:?}")))
}

/// The usable verification keys at `path`.
///
/// "The frontend is up" has to mean the frontend can verify a caller,
/// not that a file parsed. A JWKS that is syntactically fine and
/// contains no key this build can verify with refuses every caller, and
/// a process that announced itself ready with one would look, from
/// outside, exactly like a client problem.
fn verification_keys(path: &str) -> Result<serde_json::Value, ServeError> {
    let bytes = std::fs::read(path).map_err(|e| ServeError::Jwks {
        path: path.to_owned(),
        reason: e.to_string(),
    })?;
    let jwks: serde_json::Value = serde_json::from_slice(&bytes).map_err(|e| ServeError::Jwks {
        path: path.to_owned(),
        reason: e.to_string(),
    })?;
    let usable = coord_session::usable_verification_keys(&jwks);
    if usable == 0 {
        return Err(ServeError::Jwks {
            path: path.to_owned(),
            reason: "no key in this set can verify a caller's token".into(),
        });
    }
    Ok(jwks)
}

/// Who is writing the one store this domain has.
///
/// A voter writes its own protocol and application transitions; a
/// process that runs no voter still reads, and still holds the applier
/// that would do the writing if it did. Either way there is one.
pub enum Backing<P: Persistence> {
    /// A voter of this domain runs here.
    Voting(Box<Voter<P>>),
    /// No voter runs here: this process serves and reads only.
    Serving(Box<Applier<P>>),
}

impl<P: Persistence> Backing<P> {
    /// The applier, whoever holds it.
    pub fn applier(&self) -> &Applier<P> {
        match self {
            Backing::Voting(v) => v.node().applier(),
            Backing::Serving(a) => a,
        }
    }

    /// The applier, mutably. One store, one writer: this is the same
    /// handle, and local maintenance goes through it rather than
    /// through a second one.
    pub fn applier_mut(&mut self) -> &mut Applier<P> {
        match self {
            Backing::Voting(v) => v.node_mut().applier_mut(),
            Backing::Serving(a) => a,
        }
    }
}

/// How much work each side of this process gets per turn.
///
/// Local is not free, and neither is the frontend. These are the two
/// sides' own budgets: what a voter takes from its ingress in one turn,
/// and what the frontend may hold. Charging one side's work to the
/// other's limit is how a busy caller starves a voter's recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budgets {
    /// Local submissions a voter takes in one turn.
    pub local_per_turn: usize,
}

impl Default for Budgets {
    fn default() -> Self {
        Budgets { local_per_turn: 32 }
    }
}

/// What became of one frame handed to [`PeerPlane::send_turn`].
type Sent = (
    coord_core::effect::PeerId,
    Result<(), coord_transport::SendError>,
);

/// A voter and the lane a turn's frames go to it on.
type Route = (coord_core::effect::PeerId, coord_transport::Lane);

/// The other voters of this domain, and the connections held to them.
///
/// Dialling is best effort and never a precondition. A voter this
/// process cannot reach right now contributes no evidence and nothing
/// else: it does not fail a submission, it does not stop the others from
/// receiving one, and it does not change the quorum rule. So a failed
/// dial is counted and retried, not reported as an error.
pub struct PeerPlane {
    transport: Transport,
    domain: coord_types::ids::DomainId,
    me: coord_types::ids::ReplicaIncarnation,
    peers: Vec<crate::peers::Peer>,
    /// Dials attempted and dials that reached a voter (diagnostic).
    pub dialled: (u64, u64),
    /// The control and bulk counts last reported on stderr, so the report is
    /// repeated when it changes and not on every connection event.
    reported: Option<(usize, usize)>,
    /// When each voter is dialled again after the first time (task-d03).
    redial: crate::redial::Redial,
    /// Whether each voter's control lane was held when last looked at,
    /// so one that comes back is welcomed once (task-d01).
    control_held: Vec<bool>,
}

impl PeerPlane {
    /// What this node's transport carried between voters (task-d62).
    pub fn traffic(&self) -> coord_transport::PeerTraffic {
        self.transport.peer_traffic()
    }

    /// Each open connection's path to another voter, as QUIC estimates
    /// it (the lead's item 2 on #185).
    pub fn path_readings(&self) -> Vec<coord_transport::PathReading> {
        self.transport.path_readings()
    }

    /// The plane over `transport`, for the voters in `peers`.
    pub fn new(
        transport: Transport,
        domain: coord_types::ids::DomainId,
        me: coord_types::ids::ReplicaIncarnation,
        peers: Vec<crate::peers::Peer>,
    ) -> Self {
        let redial =
            crate::redial::Redial::new(peers.iter().map(|p| crate::redial::salt(&p.replica.0)));
        let control_held = vec![false; peers.len()];
        PeerPlane {
            transport,
            domain,
            me,
            peers,
            dialled: (0, 0),
            reported: None,
            redial,
            control_held,
        }
    }

    /// Say on stderr how many voters this node holds a link to, when
    /// that differs from what it last said.
    ///
    /// Reachability is not settled by the startup dial. Both ends of a
    /// pair dial, the connection that loses the collision is closed,
    /// and the one that won may still be finishing its handshake at
    /// this end when the loser goes: a count taken at that instant is
    /// one short, and a count reported only once would stay so for
    /// whoever reads it. So the line follows the mesh instead.
    ///
    /// Stderr, not stdout: this happens after the startup report, and
    /// a process must not die because whoever read its startup report
    /// has stopped reading.
    fn report(&mut self) {
        let reachable = (self.reachable(), self.reachable_bulk());
        if self.reported == Some(reachable) {
            return;
        }
        self.reported = Some(reachable);
        eprintln!(
            "peers connected={} of {} attempts={} bulk={}",
            reachable.0,
            self.peers.len(),
            self.dialled.0,
            reachable.1
        );
    }

    /// Voters currently reachable: those whose control lane a
    /// connection is holding, whichever end dialled it.
    ///
    /// Not the dials that succeeded. Both ends of a pair dial, one of
    /// the two connections is closed as soon as they meet, and a node
    /// that counted its own successful dials would report a link it no
    /// longer holds and miss one it holds only because the peer dialled.
    pub fn reachable(&self) -> usize {
        self.peers.iter().filter(|p| self.holds(p)).count()
    }

    /// Voters whose bulk lane a connection is holding.
    pub fn reachable_bulk(&self) -> usize {
        self.peers
            .iter()
            .filter(|p| self.holds_lane(p, coord_transport::Lane::Bulk))
            .count()
    }

    /// Whether a connection is holding this peer's control lane.
    fn holds(&self, peer: &crate::peers::Peer) -> bool {
        self.holds_lane(peer, coord_transport::Lane::Control)
    }

    /// Whether connections are holding both of this peer's lanes, which
    /// is what the re-dial schedule keeps up.
    fn holds_both(&self, peer: &crate::peers::Peer) -> bool {
        self.holds(peer) && self.holds_lane(peer, coord_transport::Lane::Bulk)
    }

    /// Whether a connection is holding one of this peer's lanes.
    fn holds_lane(&self, peer: &crate::peers::Peer, lane: coord_transport::Lane) -> bool {
        self.transport.linked(peer.replica, peer.incarnation, lane)
    }

    /// Queue one turn's protocol frames for the voters they name, each
    /// with its own result.
    ///
    /// What the turn has for one voter on one lane is handed to the
    /// transport in one call, in the order the turn made it, so a link
    /// that carries several frames a stream sends it together (task-d61).
    /// Each frame is still admitted, and refused, on its own.
    fn send_turn(&self, frames: Vec<(coord_core::effect::PeerId, Vec<u8>)>) -> Vec<Sent> {
        let mut results = Vec::with_capacity(frames.len());
        let mut turn: Vec<(Route, Vec<Vec<u8>>)> = Vec::new();
        for (to, message) in frames {
            // A machine publishes the consensus message; the frame around
            // it is the transport's vocabulary, put on here. A peer stream
            // carries exactly this kind, and the reader on the other end
            // refuses anything else rather than handing it to consensus.
            let Ok(frame) = coord_transport::evidence_frame(&message) else {
                results.push((to, Err(coord_transport::SendError::NotConnected)));
                continue;
            };
            // Catch-up traffic goes down the bulk lane, and everything the
            // protocol needs to make progress goes down the control one.
            // They are separated because they compete: a replica fetching
            // the content of commands it missed moves whole payloads, and
            // sharing a queue with proposals and acknowledgements means
            // the frames it drops when that queue fills are the ones it is
            // catching up *with*. That is not a hypothesis -- it is what
            // one voter of three did under a benchmark, permanently.
            let lane = if coord_consensus::is_payload_transfer(&message) {
                coord_transport::Lane::Bulk
            } else {
                coord_transport::Lane::Control
            };
            match turn.iter_mut().find(|(key, _)| *key == (to, lane)) {
                Some((_, queued)) => queued.push(frame),
                None => turn.push(((to, lane), vec![frame])),
            }
        }
        for ((to, lane), queued) in turn {
            let sent = self.transport.send_many(
                coord_transport::Destination::Replica {
                    replica: to.replica,
                    incarnation: to.incarnation,
                    lane,
                },
                self.domain,
                queued,
            );
            results.extend(sent.into_iter().map(|result| (to, result)));
        }
        results
    }
}

/// The other voters, as this domain's collector sees them.
///
/// A submission is the *collector's*, not the voter's: it carries
/// admission claims minted for a client's session, and only a principal
/// this domain trusts to speak for clients may make one. So these links
/// are API-class -- the same kind an out-of-process Kine collector
/// holds -- and this process presents its collector credential on them,
/// not the node certificate it votes with.
///
/// They share the API endpoint rather than having their own. One
/// endpoint serves callers and dials voters, because a connection's
/// direction already says which of the two a peer is: a stream a caller
/// opens is a request to serve, and a stream a voter opens on a link
/// this process dialled is that voter's evidence.
pub struct CollectorLinks {
    peers: Vec<crate::peers::Peer>,
    /// Dials attempted and dials that reached a voter (diagnostic).
    pub dialled: (u64, u64),
    /// The count last reported on stderr (see [`PeerPlane`]'s report).
    reported: Option<usize>,
    /// When each voter is dialled again after the first time (task-d03).
    redial: crate::redial::Redial,
}

impl CollectorLinks {
    /// Links to `peers`, none of them held yet.
    pub fn new(peers: Vec<crate::peers::Peer>) -> Self {
        let redial =
            crate::redial::Redial::new(peers.iter().map(|p| crate::redial::salt(&p.replica.0)));
        CollectorLinks {
            peers,
            dialled: (0, 0),
            reported: None,
            redial,
        }
    }

    /// Say on stderr how many voters this process can submit to, when
    /// that differs from what it last said.
    fn report(&mut self, api: &Transport) {
        if self.peers.is_empty() {
            return;
        }
        let reachable = self.reachable(api);
        if self.reported == Some(reachable) {
            return;
        }
        self.reported = Some(reachable);
        eprintln!(
            "voters submittable={} of {} attempts={}",
            reachable,
            self.peers.len(),
            self.dialled.0
        );
    }

    /// Voters currently reachable for a submission: those whose unary
    /// lane a link this process dialled is holding.
    pub fn reachable(&self, api: &Transport) -> usize {
        self.peers.iter().filter(|p| Self::holds(api, p)).count()
    }

    /// Whether this process holds a submission link to `peer`.
    fn holds(api: &Transport, peer: &crate::peers::Peer) -> bool {
        api.linked(peer.replica, peer.incarnation, coord_transport::Lane::Unary)
    }
}

/// Which credential a [`Renewing`] keeps valid (task-d02).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Principal {
    /// The node's own leaf: what both planes serve as, and what a voter
    /// dials its peers as.
    Node,
    /// The collector's leaf (`collector_certificate`): what this
    /// process's frontend presents when it submits to another voter. It
    /// names the same node as `Frontend`, and is another principal's.
    Collector,
}

impl Principal {
    /// How reports name its renewal.
    pub const fn label(self) -> &'static str {
        match self {
            Principal::Node => "renewal",
            Principal::Collector => "collector renewal",
        }
    }

    /// How reports name its leaf.
    pub const fn leaf(self) -> &'static str {
        match self {
            Principal::Node => "this node's leaf",
            Principal::Collector => "this node's collector leaf",
        }
    }

    /// Put `credential` into service on `transport` for handshakes that
    /// start from now on.
    fn present(
        self,
        transport: &Transport,
        credential: &crate::enroll::Credential,
    ) -> Result<(), coord_transport::TransportError> {
        match self {
            Principal::Node => {
                transport.set_identity(credential.chain.clone(), credential.key.clone_key())
            }
            Principal::Collector => {
                transport.set_api_client(credential.chain.clone(), credential.key.clone_key())
            }
        }
    }
}

/// One of this process's leaves, renewed while it serves (task-d02).
///
/// The schedule ([`crate::renewal`]) says when; the enroller
/// ([`crate::enroll`]) asks the issuer and decides whether the answer may
/// be presented; this holds the two together with the credential being
/// served on and the one attempt that may be out. The attempt runs beside
/// the loop, as a dial does -- it is a network round trip to a service
/// that may be down -- in a set the domain drops with it.
pub struct Renewing {
    /// Whose leaf.
    principal: Principal,
    schedule: crate::renewal::Schedule,
    enroller: std::sync::Arc<crate::enroll::Enroller>,
    current: std::sync::Arc<crate::enroll::Credential>,
    attempt: tokio::task::JoinSet<Result<crate::enroll::Credential, crate::enroll::Failure>>,
    /// The leaf reached its deadline and the loop ended on it.
    expired: bool,
    /// The `notAfter` of the leaf being served on, in unix milliseconds,
    /// for [`leaf_expired`] to wait on outside the loop.
    deadline: tokio::sync::watch::Sender<u64>,
}

/// What renewal has done so far, for the report a stopping node makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RenewalReport {
    /// Whose leaf.
    pub principal: Principal,
    /// Leaves put into service.
    pub renewed: u64,
    /// Enrollments started.
    pub attempts: u64,
    /// Enrollments that put nothing into service.
    pub failed: u64,
    /// The `notAfter` of the leaf being served on (unix seconds).
    pub expires_at: u64,
    /// Whether serving ended because that leaf expired.
    pub expired: bool,
}

impl Renewing {
    /// Renew `principal`'s leaf `current` through `enroller` under
    /// `policy`.
    pub fn new(
        principal: Principal,
        enroller: crate::enroll::Enroller,
        current: crate::enroll::Credential,
        policy: coord_node_issuer::RenewalPolicy,
    ) -> Self {
        let seed = crate::renewal::seed(&current.identity.node);
        let (deadline, _) =
            tokio::sync::watch::channel(current.leaf.expires_at.saturating_mul(1000));
        Renewing {
            principal,
            schedule: crate::renewal::Schedule::new(policy, current.leaf, seed),
            enroller: std::sync::Arc::new(enroller),
            current: std::sync::Arc::new(current),
            attempt: tokio::task::JoinSet::new(),
            expired: false,
            deadline,
        }
    }

    /// Stop serving on the leaf: it has reached its `notAfter`. The
    /// attempt in flight, if any, is aborted and never looked at again.
    fn expire(&mut self) {
        if self.expired {
            return;
        }
        self.expired = true;
        self.attempt.abort_all();
        eprintln!(
            "{} expired expires_at={} attempts={} failed={}: {} is no longer valid and \
             this node stops serving on it; restart it on a renewed leaf",
            self.principal.label(),
            self.schedule.leaf().expires_at,
            self.schedule.attempts,
            self.schedule.failures,
            self.principal.leaf(),
        );
    }

    /// The leaf's validity, its due point and the policy's answer now, for
    /// the startup report.
    pub fn describe(&self, now_ms: u64) -> String {
        let leaf = self.schedule.leaf();
        format!(
            "{} configured issued_at={} expires_at={} due_at={} state={}",
            self.principal.label(),
            leaf.issued_at,
            leaf.expires_at,
            self.schedule.due_at(),
            crate::renewal_state(&self.schedule.decide(now_ms)),
        )
    }

    fn report(&self) -> RenewalReport {
        RenewalReport {
            principal: self.principal,
            renewed: self.schedule.renewals,
            attempts: self.schedule.attempts,
            failed: self.schedule.failures,
            expires_at: self.schedule.leaf().expires_at,
            expired: self.expired,
        }
    }
}

/// Wall-clock milliseconds. A leaf's validity is stated in wall-clock
/// seconds, so its schedule is too.
fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Resolves once the wall clock reaches the deadline `deadline` holds,
/// following it as a renewal moves it; never, once nothing can move it
/// and it has not been reached.
///
/// This is what bounds serving on a leaf, and it runs beside the serving
/// loop rather than inside it (see `main`). The loop checks the leaf at
/// the top of every pass, but a pass can wait inside itself -- a slow
/// watch holding `Responder::admit`, a response that cannot be written
/// -- and while it waits nothing in it looks at the time. Raced against
/// the whole loop, the deadline ends it wherever it is waiting.
pub async fn leaf_expired(mut deadline: tokio::sync::watch::Receiver<u64>) {
    loop {
        let at = *deadline.borrow_and_update();
        let now = unix_millis();
        if now >= at {
            return;
        }
        let sleep = tokio::time::sleep(std::time::Duration::from_millis(at - now));
        tokio::select! {
            () = sleep => {}
            changed = deadline.changed() => {
                if changed.is_err() {
                    // Nothing can move it any more: wait it out.
                    tokio::time::sleep(std::time::Duration::from_millis(
                        at.saturating_sub(unix_millis()),
                    ))
                    .await;
                }
            }
        }
    }
}

/// Resolves once the first of `deadlines` is reached (see
/// [`leaf_expired`]), and says whose it was.
///
/// Every leaf this process presents bounds its serving: the node's, and
/// the collector's where it holds one (task-d02). `deadlines` is never
/// empty -- the node always has a leaf -- and one that is would resolve
/// at once, as the node's own.
pub async fn first_leaf_expired(
    deadlines: Vec<(Principal, tokio::sync::watch::Receiver<u64>)>,
) -> Principal {
    let mut racing = tokio::task::JoinSet::new();
    for (principal, deadline) in deadlines {
        racing.spawn(async move {
            leaf_expired(deadline).await;
            principal
        });
    }
    racing
        .join_next()
        .await
        .and_then(Result::ok)
        .unwrap_or(Principal::Node)
}

/// Resolves when `materialized` is notified; never, without one
/// (task-d52).
async fn notified(materialized: Option<&tokio::sync::Notify>) {
    match materialized {
        Some(notify) => notify.notified().await,
        None => std::future::pending().await,
    }
}

/// A renewal attempt that ended, and which of `renewals` it was; or
/// nothing for ever while none is out -- a `select!` arm that resolved at
/// once would spin the loop.
async fn next_attempt(
    renewals: &mut [Renewing],
) -> (
    usize,
    Result<Result<crate::enroll::Credential, crate::enroll::Failure>, tokio::task::JoinError>,
) {
    std::future::poll_fn(|cx| {
        for (i, r) in renewals.iter_mut().enumerate() {
            if let std::task::Poll::Ready(Some(done)) = r.attempt.poll_join_next(cx) {
                return std::task::Poll::Ready((i, done));
            }
        }
        std::task::Poll::Pending
    })
    .await
}

/// When this voter asks for a durable projection commit: twice in the
/// interval that bounds one (task-j06), and at its own turn among the
/// voters.
///
/// A durable commit writes seconds of pages, and this voter's journal waits
/// beside it. Voters that start together would all make theirs at once,
/// and a write would find no quorum clear of one; on turns spread over the
/// half interval, one voter is at it at a time. The turns are the wall
/// clock's, which the voters share well enough, whenever each started. A
/// clock that is wrong costs only the spread.
struct DurableTurns {
    half: std::time::Duration,
    next: std::time::Instant,
}

impl DurableTurns {
    /// The `at`th of `of` turns, `clock` after the epoch at `now`.
    fn new(
        every: std::time::Duration,
        (at, of): (u32, u32),
        clock: std::time::Duration,
        now: std::time::Instant,
    ) -> Self {
        let half = (every / 2).max(std::time::Duration::from_nanos(1));
        let period = half.as_nanos();
        let turn = period * u128::from(at) / u128::from(of.max(1));
        let wait = (turn + period - clock.as_nanos() % period) % period;
        DurableTurns {
            half,
            next: now + std::time::Duration::from_nanos(u64::try_from(wait).unwrap_or(0)),
        }
    }

    /// Whether a turn has come by `now`. The next is a later one of this
    /// voter's, however late this was taken.
    fn take(&mut self, now: std::time::Instant) -> bool {
        let Some(late) = now.checked_duration_since(self.next) else {
            return false;
        };
        let missed = late.as_nanos() / self.half.as_nanos();
        self.next += self.half * u32::try_from(missed + 1).unwrap_or(u32::MAX);
        true
    }
}

/// One domain running in this process: the voter that writes its store,
/// and the frontend in front of it.
///
/// One task, one domain: the frontend, the voter, the store and the held
/// streams are all the same `&mut`, so there is no lock between a
/// decision and the state it was made against, and no window in which a
/// second task could answer the same caller.
pub struct Domain<P: Persistence> {
    backing: Backing<P>,
    frontend: Frontend,
    /// This node's own recovery baseline, where it keeps one.
    housekeeping: Option<Housekeeping>,
    /// Segments of executed history being written off this thread, and
    /// when to try again after a failure (task-d117, step 4).
    history: HistoryWriter,
    /// When a durable projection commit is next asked for under the
    /// replay-backed profile (task-j06). `None` under the strict profile.
    durable_projection: Option<DurableTurns>,
    /// The GC driver (task-d114, design Section 17.5.1).
    gc: coord_storage::compaction::GcDriver,
    /// What was said of facts that did not give a command's rows back.
    facts_said: FactsSaid,
    /// The other voters, where this process votes. `None` for a process
    /// that does not, and for a domain with nobody else in it.
    plane: Option<PeerPlane>,
    /// What the api plane's transport carried, read beside the peer
    /// plane's (task-d70). Taken when the loop starts serving on it.
    api_traffic: Option<coord_transport::TrafficReader>,
    /// The other voters, as somewhere to submit to. Empty for a domain
    /// with nobody else in it, and for a process whose frontend holds no
    /// collector credential to submit with.
    links: CollectorLinks,
    /// Operators' requests over this node's admin socket (task-d99).
    admin: Option<tokio::sync::mpsc::Receiver<AdminRequest>>,
    /// Alive while a state digest an operator asked for is computed off
    /// this thread, at most one at a time (task-d152). Its worker drops it
    /// before it answers, so whoever has an answer can ask again.
    digesting: std::sync::Weak<()>,
    /// When the voters marked for replacement were last named in the log
    /// (task-d173): once a minute while any is.
    replace_said: Option<std::time::Instant>,
    /// Lease and private-TTL expiry, where this process votes. A node
    /// that runs no voter schedules nothing: an expiry is a command,
    /// and proposing one is a leader's.
    expiry: Option<crate::leases::Expiry>,
    /// Sessions operators asked this node to end while it leads
    /// (task-d157), where this process votes.
    retirements: Option<crate::retire::Retirements>,
    /// When this node last asked for a payload it lacks, and how many
    /// payload transfers a peer had answered it with by then. A time
    /// and not a turn count: a domain with nothing else happening takes
    /// no turns, and that is exactly when the asking has to go on. The
    /// count beside it makes the ask a window rather than a rate -- a
    /// batch answered in full moves it, and the next ask goes at once
    /// -- and it counts answers rather than what is missing, because
    /// what is missing also moves when a command arrives by identity,
    /// which under load is every turn. The third field is how many
    /// that ask was for, so a partial answer is not mistaken for a
    /// complete one.
    asked: Option<(std::time::Instant, u64, u64)>,
    /// How many payload requests the machine had sent when this loop
    /// last looked. One it sent by itself since (a campaign's next
    /// batch, once the last was answered in full) is this loop's ask
    /// too: asked again in the same turn, the batch went out twice.
    payload_asks_seen: u64,
    /// When this leader last sent its voters the proposals they had not
    /// voted on (task-d07).
    resent: Option<std::time::Instant>,
    /// When this leader last re-sent its feature prepares and
    /// activations (task-d99); `None` before this voter said what it
    /// supports and holds at start.
    features_resent: Option<std::time::Instant>,
    /// Whether this voter has said, at start, what it supports and holds
    /// (task-d99).
    features_started: bool,
    /// How long those calls took, in all and the longest (task-d59).
    resend_time: (std::time::Duration, std::time::Duration),
    /// When this voter's campaign last asked for the report pages it
    /// lacks (task-d28).
    pages_asked: Option<std::time::Instant>,
    /// The ballot of this voter's campaign waiting for the reports it
    /// hasn't read before giving up as `Behind`, and since when
    /// (task-d120).
    report_wait: Option<(coord_types::ids::Ballot, std::time::Instant)>,
    /// Evidence this voter has produced for commands whose submitter it
    /// does not know yet, oldest first.
    parked: coord_daemon::parked::Parked,
    /// Evidence and releases owed to collectors in other processes that
    /// their lanes would not take yet, kept to be offered again.
    unreturned: coord_daemon::unreturned::Unreturned,
    /// Where the last turn's look at the collector's half-held commands
    /// left off, so a command that cannot settle here does not keep the
    /// ones behind it from being looked at.
    settle_cursor: usize,
    /// The store's records for those commands, read once a turn and not
    /// again for what had none at the same projection (task-d75).
    settle_reads: coord_daemon::settle::RecordReads,
    /// A command whose late release contradicted the answer this node
    /// already gave from its own record (task-d12), with what was
    /// compared (task-d17). The serve loop stops on it as it stops on a
    /// record contradicting a held release.
    answered_otherwise: Option<Box<coord_collector::Mismatch>>,
    /// A command this voter holds two decisions of (task-d14). The serve
    /// loop stops on it as it stops on a release-record mismatch.
    admission_halt: Option<CommandId>,
    /// The entries of a selection no order keeps (task-d21).
    cycle_halt: Option<Vec<CommandId>>,
    /// A command this voter pulled from a peer's executed history and
    /// executed otherwise than that peer (task-d08). The serve loop stops
    /// on it as it stops on a release-record mismatch.
    caught_up_otherwise: Option<Box<coord_collector::Mismatch>>,
    /// When this voter asks a peer for what it is missing (task-d08).
    catch_up: coord_daemon::catch_up::Pacer,
    /// Catch-up pages taken, as last said (task-d08).
    catch_up_said: u64,
    /// The catch-up paths line as last said, and when (task-d106 step 0).
    catch_up_paths_said: Option<(std::time::Instant, CatchUpCounts)>,
    /// Peers this node currently cannot queue a frame for, and how many
    /// frames it has dropped for each since it last could. Kept so the
    /// condition is said once when it starts and once when it ends,
    /// rather than once per frame.
    undeliverable: BTreeMap<ReplicaId, u64>,
    /// Whether this node has already said it has no peer plane. The
    /// same reason: it is a standing condition, not an event.
    no_plane_said: bool,
    /// Refusals this node keeps saying, so that it says them less.
    recurring: Recurring,
    /// When this domain's loop started, as the base of the monotonic
    /// milliseconds the collector schedules re-offers against.
    ///
    /// Not the wall clock the deadline path uses. A retry schedule on a
    /// clock that can step is a schedule that can stall or stampede,
    /// and a node whose time source is corrected must not answer that
    /// by re-offering everything at once.
    started: std::time::Instant,
    /// Peer events taken since the last caller's event, so the peer
    /// plane's priority cannot become the caller plane's starvation.
    peer_streak: u32,
    /// Events taken since the voter last flushed (task-d47).
    since_flush: u32,
    /// Of those, the API plane's (task-d102).
    since_flush_api: u32,
    /// How many events the loop took between its flushes (task-d102).
    flushes: coord_daemon::metrics::Flushes,
    /// The loop's hand-offs to the runtime, by what made each (#256
    /// review).
    hand_offs: coord_daemon::metrics::HandOffs,
    /// Why the loop flushed (task-d73).
    flush_causes: coord_daemon::metrics::FlushCauses,
    budgets: Budgets,
    /// This run's stage accounting (task-61), shared with the voter's
    /// node so the journal and materialization points record into the
    /// same cells the snapshot reads.
    recorder: std::sync::Arc<coord_daemon::metrics::Recorder>,
    /// How long this loop has waited, and when it next prints a
    /// snapshot (task-d45).
    pacing: Pacing,
    /// The pre-acceptances the voter held that the leader had not ordered,
    /// at the last interval snapshot (task-d62).
    unordered: coord_daemon::metrics::UnorderedPreAcceptances,
    /// Notified by the voter's materializer thread each time a projection
    /// commit finishes (task-d52), so the loop takes it back and releases
    /// what waited on it. `None` where commits run on this thread.
    materialized: Option<std::sync::Arc<tokio::sync::Notify>>,
    /// Where the loop's blocking takes from the appender's and the
    /// materializer's threads are counted (task-d54), in that order.
    /// `None` where neither thread runs.
    pipeline_waits: Option<(
        std::sync::Arc<coord_storage::Waits>,
        std::sync::Arc<coord_storage::Waits>,
    )>,
    /// What reads the leader read barrier did not serve came to, waiting
    /// for a turn that can send it (task-d50).
    read_orders: Vec<coord_collector::Action>,
    /// Connections whose held bind ended with no session, waiting for a
    /// turn to close them with the reason a refused bind gets (#323
    /// review).
    unbound_closes: Vec<(u64, BindError)>,
    /// Whether a connection opened or closed on either plane since the
    /// loop last looked at its links, and when it last did (task-d115).
    links_moved: bool,
    links_checked: Option<std::time::Instant>,
    /// Callers answered since the loop's last hand-off to the runtime,
    /// and when the first was (task-d115, lever 8).
    answering: Vec<(Responder, Vec<u8>)>,
    answering_since: Option<std::time::Instant>,
    /// The task that writes the answers each hand-off carries
    /// ([`drive_answers`], task-d129): started at the first hand-off, and
    /// ended once this domain is dropped and it has written what it holds.
    answer_writer: Option<tokio::sync::mpsc::UnboundedSender<Answers>>,
    /// Frames naming a past invocation, waiting for a cut taken after
    /// they arrived (#312 finding 1, task-d145).
    fenced: Vec<Fenced>,
    /// Watches opened on a voter and not yet past their cut, by when each
    /// was asked for (#312 finding 1, task-d145): nothing is delivered on
    /// one, replay or live, until its cut. With each, the revision it
    /// resumes after, which its close names if the cut never comes.
    watch_cuts: BTreeMap<(u64, u64), (std::time::Instant, Option<coord_types::ids::KvRevision>)>,
    /// Dials out after the first ones, one task each (task-d03). A dial is
    /// mostly waiting -- an absent voter costs a whole handshake timeout
    /// -- so it runs beside the loop rather than inside it, and ends with
    /// the domain: a set aborts what it still holds when it is dropped.
    dials: tokio::task::JoinSet<Dialled>,
    /// Which plane and voter each dial in `dials` is for, so one that
    /// ends without an answer still frees its voter's schedule.
    dialling: BTreeMap<tokio::task::Id, (Plane, usize)>,
    /// The renewal of each leaf this process presents, where it is
    /// configured (task-d02): the node's, and the collector's where it
    /// holds one.
    renewals: Vec<Renewing>,
    /// When this voter campaigns (task-d01); `None` where no voter runs.
    election: Option<crate::election::Election>,
    /// The freshness asks this voter has out, and the send time of the
    /// last one its leader confirmed and its store reached, which bounds
    /// how long its frontend answers from its own policy (#312, #320).
    recency: Recency,
    /// The ballot and role this voter last said it had, so the line is
    /// said when either changes and not on every turn.
    role_said: Option<(coord_types::ids::Ballot, bool)>,
    /// Whether the voter decided by frame (TIP-0003), as last said.
    by_frame_said: bool,
    /// How many fenced transitions this voter has said it refused.
    fenced_said: u64,
    /// The floor's counts last reported (task-d27).
    floor_said: coord_daemon::floor::FloorCounts,
    /// Why the voter stops, met on a path that answers a peer, a
    /// collector or an operator rather than ending the loop itself: a
    /// peer's frame, a collector's submission, a new link, a feature
    /// activation. Any `DriveError` there stops the voter, as on a turn:
    /// the stop is recorded here and the loop ends at the top of its next
    /// pass, before it takes another event (#185, review 6861674000).
    stopping: Option<Stopping>,
}

/// Why a voter stops, recorded by a path that cannot end the loop itself.
#[derive(Debug)]
enum Stopping {
    /// Refused by this voter's own fence (`DriveError::Fenced`).
    Fenced(String),
    /// Any other failure to carry out a step: an engine failure, or a
    /// lost execution group, whose commands took positions this replica
    /// will not journal. What is said, whole.
    Failed(String),
}

/// The two planes a voter is dialled on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plane {
    /// The peer plane, as a voter.
    Peer,
    /// The api plane, as this domain's collector.
    Collector,
}

/// How one dial out ended.
struct Dialled {
    plane: Plane,
    /// The voter's place in its plane's list.
    index: usize,
    /// Whether the connection it opened was registered; on the peer plane,
    /// the control lane's.
    reached: bool,
    /// Why not, when it was not.
    error: Option<String>,
}

/// The least time between two catch-up paths lines (task-d106 step 0).
const CATCH_UP_PATHS_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

/// What the catch-up paths line says (task-d106 step 0), copied out of
/// the node to be compared as values on every turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CatchUpCounts {
    pacer_asks: u64,
    pages: u64,
    pulled: u64,
    paths: coord_consensus::CatchUpPaths,
    served: u64,
    /// Serving those pages, in all and the longest.
    serve_time: (std::time::Duration, std::time::Duration),
    unserved: coord_daemon::node::Unserved,
}

impl CatchUpCounts {
    /// `node`'s counts, beside its pacer's `asks`.
    fn of<P: Persistence>(node: &coord_daemon::Node<P>, asks: u64) -> Self {
        let (pages, pulled, paths) = node.catch_up_since_start();
        CatchUpCounts {
            pacer_asks: asks,
            pages,
            pulled,
            paths,
            served: node.pages_served,
            serve_time: node.serve_time,
            unserved: node.unserved,
        }
    }

    /// The catch-up paths line: the pacer's asks, pages taken and
    /// commands pulled, every path that ended an ask or a page without a
    /// word, and what this node, as a donor, served and answered with
    /// nothing.
    fn text(&self) -> String {
        let CatchUpCounts {
            pacer_asks,
            pages,
            pulled,
            paths: p,
            served,
            serve_time: (serve_total, serve_longest),
            unserved: u,
        } = self;
        format!(
            "catch-up paths: pacer_asks={pacer_asks} asked={} pages={pages} pulled={pulled} \
asked_ahead={} taken_ahead={} declined_unbooted={} declined_busy={} declined_stopped={} declined_unsynced={} \
declined_donor={} dropped_ballot={} dropped_unsynced={} dropped_sender={} \
ignored_busy={} ignored_stopped={} ignored_campaign={} ignored_after={} taken_stale={} \
stale_unasked={} empty={} level={} cut_short={} stopped_ballot={} stopped_stale={} stopped_undecided={} \
served={served} \
serve_us={} serve_longest_us={} unserved_sender={} \
unserved_ballot={} unserved_stopped={} unserved_nothing_after={} unserved_no_order={} \
unserved_order_above={} unserved_no_snapshot={} unserved_first_row={}",
            p.asked,
            p.asked_ahead,
            p.taken_ahead,
            p.declined_unbooted,
            p.declined_busy,
            p.declined_stopped,
            p.declined_unsynced,
            p.declined_donor,
            p.dropped_ballot,
            p.dropped_unsynced,
            p.dropped_sender,
            p.ignored_busy,
            p.ignored_stopped,
            p.ignored_campaign,
            p.ignored_after,
            p.taken_stale,
            p.stale_unasked,
            p.empty,
            p.level,
            p.cut_short,
            p.stopped_ballot,
            p.stopped_stale,
            p.stopped_undecided,
            serve_total.as_micros(),
            serve_longest.as_micros(),
            u.sender,
            u.ballot,
            u.stopped,
            u.nothing_after,
            u.no_order,
            u.order_above,
            u.no_snapshot,
            u.first_row,
        )
    }
}

/// Whether the admission stage refused a frame: the stream closed, or
/// the gate's refusal count moved while it was decided. That count holds
/// the admission rate, which the caller sees as `BACKPRESSURE` and
/// retries, and the collector's own bound behind the gate (#228 review).
fn refused_at_admission(closed: bool, refused_before: u64, refused_now: u64) -> bool {
    closed || refused_now > refused_before
}

/// The admission line (task-d26): the frontend's rate, `none` where it
/// has none, and its refusals by why.
fn admission_text(
    per_second: Option<u32>,
    r: coord_collector::AdmissionRefusals,
    domain_per_second: Option<u32>,
) -> String {
    let rate = |n: Option<u32>| n.map_or_else(|| "none".to_owned(), |n| n.to_string());
    format!(
        "admission: per_second={} rate_limited={} session_busy={} other={} \
         collection_bound={} domain_per_second={}",
        rate(per_second),
        r.rate_limited,
        r.session_busy,
        r.other,
        r.collection_bound,
        rate(domain_per_second)
    )
}

/// The stages this daemon has an instrumentation point for (task-61).
///
/// Admission is recorded where the frontend decides a caller's frame;
/// the journal and materialization are recorded by the voter's node,
/// around the flush of a round's protocol transitions and around the
/// application of each executable command. A checkpoint is recorded
/// around each local publication, and recovery is the boot's replay of
/// the journal into the projection, one sample a start (task-d55). Every
/// other stage has no point in this build and is reported as not
/// instrumented rather than as a zero: a count nobody took is not a
/// count of nothing.
pub const INSTRUMENTED: [coord_daemon::metrics::Stage; 5] = [
    coord_daemon::metrics::Stage::Admission,
    coord_daemon::metrics::Stage::Checkpoint,
    coord_daemon::metrics::Stage::Recovery,
    coord_daemon::metrics::Stage::Journal,
    coord_daemon::metrics::Stage::Materialization,
];

/// A recorder for this daemon: nothing observed yet, and the stages it
/// does not instrument stated as such.
///
/// What is instrumented follows what runs here, not the roles alone. The
/// journal and materialization points are the voter's node's, so a
/// process with no voter (`voting` false) records neither, and reports
/// both as not instrumented rather than as observed zeroes -- which they
/// would be the day its serving applier materializes something. Every
/// process attaches its storage and keeps its own checkpoints.
pub fn recorder(voting: bool) -> coord_daemon::metrics::Recorder {
    if voting {
        coord_daemon::metrics::Recorder::instrumenting(&INSTRUMENTED)
    } else {
        coord_daemon::metrics::Recorder::instrumenting(&INSTRUMENTED[..3])
    }
}

/// How long evidence waits for the submission that says where it goes.
///
/// The race this covers is short: the submission and the proposal leave
/// the collector's node at nearly the same moment, and the proposal
/// arriving first is a matter of scheduling, not of distance. A second
/// is orders of magnitude past it.
///
/// A performance control, not a correctness boundary (task-c02). What
/// is let go here is not lost: the voter that produced it keeps what it
/// published, and the submission that eventually names the command --
/// a collector's repeat, or a retry -- has the voter publish it again.
/// The hold exists so that the ordinary race, won in microseconds, is
/// served from here rather than from that repair, and so that a loaded
/// voter holds a window's evidence rather than a whole depth of it.
///
/// The window is sized against the collector's repeat schedule. A
/// submission a destination's lane could not queue is offered again by
/// the collector that owns it, on a schedule that backs off to
/// [`coord_collector::OFFER_CEILING_MILLIS`] between repeats; a hold
/// that spans that schedule serves the repeat from here, and a hold
/// shorter than it serves the repeat from the voter's repair -- correct
/// either way, but the repair is bounded per command and per boot, and
/// spending it on the ordinary case is spending it on the wrong one.
/// Twice the ceiling is what the schedule actually needs: the first
/// repeat goes at the floor and the wait doubles from there, so two
/// ceilings covers six consecutive refusals of the same destination
/// before the wait is at the ceiling at all. Sizing it for the ceiling
/// *itself* would be sizing the common case for the rare one -- the
/// hold's volume is the ordinary race, which resolves in microseconds,
/// and every millisecond of window costs a domain's whole offered rate
/// in entries.
const PARKED_HOLD: core::time::Duration =
    core::time::Duration::from_millis(coord_collector::OFFER_CEILING_MILLIS * 2);

/// How much evidence a node holds for want of a submitter.
///
/// The ceiling on what the window above can cost. The two are one
/// bound, not two: a node holds roughly its offered rate times the
/// window, so a window that grows and a depth that does not is a depth
/// that starts being reached. This covers a couple of seconds of a
/// domain running at hundreds of commands a second, in frames that are
/// one vote each.
///
/// With the hold above this is a ceiling rather than the working bound:
/// what is normally in here is one second's worth of a race that is won
/// in microseconds. Reaching it is a signal in its own right, counted
/// and said apart from the hold expiring. Like the hold, what it drops
/// is recoverable the same way (task-c02).
const PARKED_EVIDENCE: usize = 1024;

/// How many frames owed to collectors one domain keeps for want of room
/// in their lanes, across every collector of the domain
/// ([`coord_daemon::unreturned`]).
///
/// Per domain, not per node: the store is a [`Domain`]'s, so a node
/// serving several domains keeps up to this many for each.
///
/// Sixty-four lanes' queues: a domain that has this many kept is not
/// waiting out full queues but serving collectors that have stopped
/// reading, and what a bound lets go a collector gets back by asking
/// again.
const UNRETURNED_FRAMES: usize = 64 * 64;

/// How many bytes of frames owed to collectors one domain keeps, across
/// every collector of the domain. Evidence and releases are small; this
/// is the ceiling a large read answer would meet first.
const UNRETURNED_BYTES: usize = 4 * 1024 * 1024;

/// The most frames one domain keeps for any one collector's connection:
/// four of its unary lane's queues, a sixteenth of the domain's bound.
/// A collector that has stopped reading fills its own share and no more,
/// so what another collector's full queue refuses is still kept: it
/// takes sixteen stopped collectors to fill the store (#298 review).
const UNRETURNED_CONNECTION_FRAMES: usize = UNRETURNED_FRAMES / 16;

/// The most bytes one domain keeps for any one collector's connection, a
/// sixteenth of the domain's bound, for the same reason.
const UNRETURNED_CONNECTION_BYTES: usize = UNRETURNED_BYTES / 16;

/// Held evidence is due to be let go when the oldest of it has waited
/// the whole hold.
///
/// The hold is applied only when a turn runs, and on a domain that has
/// gone quiet nothing else would run one: evidence parked just before
/// the last submission would sit past the hold, and `unclaimed` would
/// not be said, until unrelated traffic arrived. Registered here, the
/// loop takes a turn when the oldest hold runs out, and that turn lets
/// it go -- which moves this deadline on to the next oldest, or away.
impl Deadline for coord_daemon::parked::Parked {
    fn next_deadline(&self) -> Option<std::time::Instant> {
        self.next_expiry()
    }
}

/// The domain loop's own accounting (task-d45): how long it has waited
/// for something to do, and when it next prints a snapshot.
///
/// Busy time is the loop's running time less its waits, which is what a
/// voter's domain thread is doing: its work and the syncs it waits on.
/// Measured as waits rather than as work because the waits are the one
/// place the loop yields, so no path through a pass can be missed.
#[derive(Default)]
struct Pacing {
    /// Time spent waiting for an event since the loop started.
    idle: std::time::Duration,
    /// When the current wait began, while the loop is waiting.
    waiting_since: Option<std::time::Instant>,
    /// Between printed snapshots, and the roles they are printed for.
    every: Option<(std::time::Duration, coord_daemon::role::RoleSet)>,
    /// When the next snapshot is due.
    due: Option<std::time::Instant>,
    /// The last printed snapshot's instant, busy time, executed count
    /// and the domain thread's CPU time: where the current interval
    /// began.
    last: Option<(
        std::time::Instant,
        std::time::Duration,
        u64,
        Option<std::time::Duration>,
    )>,
    /// When the last sampled pass started (task-d97).
    sampled_at: Option<std::time::Instant>,
    /// Passes started since the last sampled one (#254 review).
    passes_since_sample: u32,
    /// The run-queue time and the commands executed, read at the start
    /// of a sampled pass, until the next pass starts.
    sampled_from: Option<(std::time::Duration, u64)>,
    /// The run-queue time of each sampled pass, to the next pass's start.
    run_queue_per_pass: coord_daemon::metrics::Distribution,
    /// The same, over the sampled passes that executed a command (#191
    /// review).
    run_queue_per_working_pass: coord_daemon::metrics::Distribution,
}

impl Pacing {
    /// The loop is about to wait.
    fn wait(&mut self) {
        self.waiting_since = Some(std::time::Instant::now());
    }

    /// The loop is working again; a wait that was running ends here.
    fn woke(&mut self) {
        if let Some(since) = self.waiting_since.take() {
            self.idle += since.elapsed();
        }
    }

    /// A pass of the domain loop starts: called once a pass, at the top
    /// of the loop, and nowhere else. [`woke`] is also called after the
    /// event select, so a pass can call it more than once.
    ///
    /// The first pass to start both [`RUN_QUEUE_SAMPLE_PERIOD`] and
    /// [`RUN_QUEUE_SAMPLE_PASSES`] passes or more after the last sampled
    /// one has its run-queue time read from here to the next pass's start
    /// (task-d97): its own preemptions, and the wait to run once something
    /// woke it, which the snapshot's run-queue total only gives as a sum.
    /// The period bounds a busy loop's reads and the count an idle one's
    /// (task-d115; #254 review).
    ///
    /// [`woke`]: Pacing::woke
    /// [`RUN_QUEUE_SAMPLE_PERIOD`]: coord_daemon::metrics::RUN_QUEUE_SAMPLE_PERIOD
    /// [`RUN_QUEUE_SAMPLE_PASSES`]: coord_daemon::metrics::RUN_QUEUE_SAMPLE_PASSES
    ///
    /// `executed` is the commands the loop has executed so far: a sample
    /// whose pass executed one also goes into the working passes'
    /// distribution. `now` is when the pass started.
    fn pass_started(&mut self, executed: u64, now: std::time::Instant) {
        self.pass_started_with(executed, now, crate::cpu::this_thread_run_queue);
    }

    /// [`Pacing::pass_started`], reading the run-queue time from `read`.
    fn pass_started_with(
        &mut self,
        executed: u64,
        now: std::time::Instant,
        read: impl Fn() -> Option<std::time::Duration>,
    ) {
        if let Some((from, executed_from)) = self.sampled_from.take()
            && let Some(now) = read()
        {
            let waited = now.saturating_sub(from);
            self.run_queue_per_pass.record(waited);
            if executed > executed_from {
                self.run_queue_per_working_pass.record(waited);
            }
        }
        self.passes_since_sample = self.passes_since_sample.saturating_add(1);
        let passes = self.passes_since_sample;
        if self.sampled_at.is_none_or(|at| {
            passes >= coord_daemon::metrics::RUN_QUEUE_SAMPLE_PASSES
                && now.saturating_duration_since(at)
                    >= coord_daemon::metrics::RUN_QUEUE_SAMPLE_PERIOD
        }) {
            self.sampled_at = Some(now);
            self.passes_since_sample = 0;
            self.sampled_from = read().map(|run_queue| (run_queue, executed));
        }
    }

    /// Time spent working between `started` and `now`.
    fn busy(&self, started: std::time::Instant, now: std::time::Instant) -> std::time::Duration {
        now.saturating_duration_since(started)
            .saturating_sub(self.idle)
    }
}

/// How often a node repeats a request for a payload it is waiting on.
///
/// Bounded by time rather than by events for the same reason the ask
/// exists at all: the replica that can answer may not have been able to
/// the first time -- its own proposal was not durable yet -- and nothing
/// else is going to happen on an idle domain to prompt a second try.
const PAYLOAD_RETRY: std::time::Duration = std::time::Duration::from_millis(50);

/// The longest the domain loop goes without looking at its links when
/// nothing has said they moved (task-d115).
///
/// The loop looks when a connection opens or closes on either plane, when
/// a dial ends and when a re-dial is due; this bounds a change that came
/// some other way. A lost link waits a re-dial floor (250 ms) anyway.
const REDIAL_CHECK_EVERY: std::time::Duration = std::time::Duration::from_millis(100);

/// The longest the domain loop holds what it owes the runtime -- lane
/// senders' wake-ups and callers' answers -- before it hands them off
/// (task-d115, lever 8).
///
/// It hands off when no event is waiting, which on a busy leader is
/// about once a turn, and before every flush. A pass never waits on a
/// caller's stream (#312 finding 2). This bounds a loop that never runs
/// out of events: what it held waits a millisecond at most.
const HAND_OFF_WITHIN: std::time::Duration = std::time::Duration::from_millis(1);

/// How often a leader sends its voters, again, the proposals they have
/// not voted on (task-d07). Longer than a round trip on any link this
/// serves, so a vote on its way is not answered with a second copy, and
/// short enough that a voter that missed a proposal is not held long.
const RESEND_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

/// How often a leader re-sends the feature prepares and activations its
/// voters have not answered (task-d99). An operator's request, not the
/// domain's traffic: a second is soon enough, and a voter that cannot
/// answer -- an older build -- costs no more than that.
const FEATURE_RESEND_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Something in a domain that has work due at a time rather than on an
/// event.
///
/// The domain loop otherwise waits only on its sockets, so work that
/// becomes due while nothing arrives -- a lease whose deadline passes on
/// a quiet domain -- would wait for unrelated traffic to be noticed. The
/// loop instead sleeps until the earliest deadline any component
/// registers ([`Domain::next_deadline`]) and gives the voter a turn when
/// it passes. Lease expiry, the expiry of held evidence and the
/// collector's re-offers all register here rather than adding arms of
/// their own to the loop.
pub trait Deadline {
    /// The earliest instant this component has work due, if it has any.
    ///
    /// It must move past a deadline once the turn that deadline wakes has
    /// done the work due at it; a deadline that stays in the past would
    /// wake the loop again at once, for ever.
    fn next_deadline(&self) -> Option<std::time::Instant>;
}

/// How many half-held commands one turn consults the durable record for
/// (task-c02). A bound on one turn's reads, not on the obligation: what
/// is not reached this turn is reached on a later one, because the turns
/// rotate through the list rather than each starting at its head.
const SETTLE_PER_TURN: usize = 16;

/// The collector's re-offer schedule, on this domain's clock.
///
/// The collector decides when a destination that could not take a
/// submission is due again, and `Domain::reoffer` makes the offers that
/// are due on every pass of the loop. What was missing is the pass: a
/// rejected fan-out is usually recorded before the retry floor has
/// elapsed, so that pass finds nothing due, and a domain with no other
/// traffic -- a frontend-only one above all -- then waited on its
/// sockets and never re-offered, which is the caller retry the collector
/// exists to make unnecessary. Registered here, the loop wakes when the
/// next re-offer falls due, and the offer it makes moves the schedule on.
struct Reoffers<'a> {
    dispatcher: &'a Dispatcher,
    /// The instant the collector's millisecond clock counts from.
    started: std::time::Instant,
}

impl Deadline for Reoffers<'_> {
    fn next_deadline(&self) -> Option<std::time::Instant> {
        // A re-offer, or a command due to be asked for again (task-d22).
        [self.dispatcher.next_due(), self.dispatcher.next_solicit()]
            .into_iter()
            .flatten()
            .min()
            .map(|at| self.started + std::time::Duration::from_millis(at.get()))
    }
}

/// How many times a recurring condition is said in full before it is
/// said only at each doubling.
const SAID_IN_FULL: u64 = 8;

/// How many distinct recurring reasons this node tracks separately.
///
/// The reasons come from bounded enums, so this is headroom rather than
/// a policy. Past it everything new is folded together, because a map
/// keyed by something a peer influences is a map a peer can grow.
const RECURRING_REASONS: usize = 64;

/// Conditions this node says over and over, kept so that it says them
/// less.
///
/// A refusal under sustained load is not an event, it is a condition,
/// and the loop that produces it runs as fast as the runtime turns. A
/// line each time is a line every few microseconds: it fills a disk, it
/// buries the line an operator was meant to read, and it costs the node
/// the turns it should be spending on the work that would end the
/// condition. One voter of three wrote a 106 MB log saying
/// `Backpressure` while the payloads it was waiting for went
/// undelivered, which is the failure this exists to stop being part of.
///
/// Each reason is said in full the first `SAID_IN_FULL` times -- an
/// operator debugging a handful of refusals wants all of them -- and
/// after that at each doubling, so the lines are logarithmic in the
/// occurrences and the last one is within a factor of two of the truth.
#[derive(Default)]
struct Recurring {
    counts: BTreeMap<String, u64>,
}

impl Recurring {
    /// Record one occurrence of `reason`, and say how many there have
    /// been if this one should be printed.
    fn seen(&mut self, reason: &str) -> Option<u64> {
        // The head, because a reason carrying a command identity is a
        // different string every time and would defeat the point.
        let head = reason.split('(').next().unwrap_or(reason);
        let key = if self.counts.contains_key(head) || self.counts.len() < RECURRING_REASONS {
            head
        } else {
            "other"
        };
        let n = self.counts.entry(key.to_string()).or_insert(0);
        *n += 1;
        (*n <= SAID_IN_FULL || n.is_power_of_two()).then_some(*n)
    }
}

/// How many frames this node must fail to queue for one peer before it
/// says so.
///
/// A queue that fills and drains again is what backpressure looks like
/// when it is working, and saying so would be a line per turn about a
/// domain that is fine. What an operator needs to hear about is a lane
/// that stays full, which is a peer too far behind to take what this
/// node has for it.
const UNDELIVERABLE_SAID_AT: u64 = 64;

/// Destinations one turn will re-offer a submission to.
///
/// A repeat is delivery work, and delivery work must never be able to
/// crowd out the work it exists to enable. This is the whole of what a
/// turn spends on it; what is still owed after that is owed on the next
/// turn, on the collector's schedule.
///
/// Solicitation spends the same number of destinations a turn on its own
/// (`due_solicits`), an entry's voters all at once or not at all: a
/// configuration of more than 16 voters would never solicit. Voter counts
/// are three or five (task-d31), so this is moot today, and has to change
/// with this bound if that does.
const OFFERS_PER_TURN: usize = 16;

/// How many peer events in a row are taken before the caller's plane is
/// polled first for one turn.
///
/// High enough that the ordering still holds in the case it is for -- a
/// burst of votes for one command is a handful of frames, and a
/// recovery summary is not much more -- and low enough that a caller's
/// request waits for a bounded number of peer frames rather than for
/// the domain to go quiet.
///
/// Bounded is not enough: it is also the caller's plane's *share* when
/// the peer plane never goes quiet, which is what a replica catching up
/// does to it. At 64 a voter taking 200 to 400 peer events a second
/// took 2 to 7 of its callers', and those include its collector's
/// submissions from the other frontends and the evidence coming back to
/// its own; a request then sat 36 seconds in the transport before this
/// loop read it (task-d33).
const PEER_BEFORE_API: u32 = 8;

/// Queued batches at which the loop lowers before it takes another event
/// (task-d47), where no append is out. While one is, what is queued waits
/// for the next, up to a journal group (`GroupLimits::DEFAULT`).
const FLUSH_QUEUED: usize = 64;

/// Events the loop takes before it flushes what they left owed, however
/// many more are ready (task-d47).
const FLUSH_EVENTS: u32 = 64;

/// The most ready events one pass handles before the loop's next turn: as
/// many of a frontend's own submissions as a turn serves
/// ([`Budgets::local_per_turn`]), so a drain leaves none for a later one.
///
/// A pass costs a voter the same whatever it carries -- the turn, the
/// deadlines, the select over every source -- and it used to carry one
/// event. A burst's events are handled back to back instead, in the order
/// the select would have taken them.
const DRAIN_EVENTS: u32 = 32;

/// Whether a pass that has handled `taken` events, over `spent`, handles
/// another that is ready: not past [`DRAIN_EVENTS`], nor once a flush is due
/// ([`flush_due`]), nor for longer than the loop holds what it
/// owes the runtime ([`HAND_OFF_WITHIN`]). Whatever a pass looks at once --
/// a leaf's expiry, a deadline, a held hand-off -- waits that much longer
/// at most.
fn drains_on(taken: u32, flush_due: bool, spent: std::time::Duration) -> bool {
    taken < DRAIN_EVENTS && !flush_due && spent < HAND_OFF_WITHIN
}

/// Whether the domain loop looks at its links this pass (task-d115):
/// something said they moved -- a connection opened or closed, a dial
/// ended -- or a re-dial is `due` by `now`, or the loop last looked
/// [`REDIAL_CHECK_EVERY`] ago or more, or never has.
fn redial_now(
    moved: bool,
    due: Option<std::time::Instant>,
    checked: Option<std::time::Instant>,
    now: std::time::Instant,
) -> bool {
    moved
        || due.is_some_and(|at| at <= now)
        || checked.is_none_or(|at| now.saturating_duration_since(at) >= REDIAL_CHECK_EVERY)
}

/// Whether what the domain loop holds for the runtime has waited
/// [`HAND_OFF_WITHIN`] by `now`: `lanes` is when the oldest lane wake-up
/// was held and `answers` when the oldest answer was (task-d115, lever 8).
fn hand_off_due(
    lanes: Option<std::time::Instant>,
    answers: Option<std::time::Instant>,
    now: std::time::Instant,
) -> bool {
    lanes
        .into_iter()
        .chain(answers)
        .min()
        .is_some_and(|since| now.saturating_duration_since(since) >= HAND_OFF_WITHIN)
}

/// The answers one hand-off carries: each caller's responder and frame.
type Answers = Vec<(Responder, Vec<u8>)>;

/// Write every answer the loop hands off, on one task (task-d129).
///
/// Each answer is its own future, polled once as it arrives: most are
/// written there, since an answer is one frame on the stream its caller
/// asked on. One that has to wait, for budget or for the stream's flow
/// control, is kept and polled again when this task is woken, beside the
/// others; it holds up no other answer, and ends by its responder's
/// deadline at the latest, as it did as a task of its own. The task ends
/// once its domain has dropped the sender and it has written what it
/// holds.
async fn drive_answers(mut answers: tokio::sync::mpsc::UnboundedReceiver<Answers>) {
    type Writing = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;
    let mut writing: Vec<Writing> = Vec::new();
    let mut open = true;
    std::future::poll_fn(|cx| {
        writing.retain_mut(|w| w.as_mut().poll(cx).is_pending());
        while open {
            match answers.poll_recv(cx) {
                std::task::Poll::Ready(Some(batch)) => {
                    for (responder, frame) in batch {
                        let mut w: Writing = Box::pin(async move {
                            let _ = responder.respond(frame).await;
                        });
                        if w.as_mut().poll(cx).is_pending() {
                            writing.push(w);
                        }
                    }
                }
                std::task::Poll::Ready(None) => open = false,
                std::task::Poll::Pending => break,
            }
        }
        if open || !writing.is_empty() {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    })
    .await;
}

/// Why the loop lowered (task-d73's reading).
#[derive(Clone, Copy, Debug)]
enum Flush {
    /// Nothing more was ready.
    Idle,
    /// `FLUSH_EVENTS` events since the last flush.
    Events,
    /// `FLUSH_QUEUED` batches queued.
    Queued,
}

/// Whether the loop lowers before it takes another event: a full journal
/// group's worth is queued, or a run of events left a flush owed.
///
/// Nothing queued can be journaled while an append is out on the
/// appender's thread (task-d54), so a full group behind one is not a
/// reason to flush: the flush would move nothing, and with events still
/// arriving it would run after every one of them. The appender's wake
/// takes the append back, and the flush after it lends the group.
const fn flush_due(queued: usize, appending: bool, owed: bool, since_flush: u32) -> bool {
    (queued >= FLUSH_QUEUED && !appending) || (owed && since_flush >= FLUSH_EVENTS)
}

/// Whether the caller's plane is polled before the peer plane this
/// turn, given how many peer events have been taken since the last
/// caller's event.
///
/// The peer plane keeps its priority -- it is what lets a caller's
/// request finish -- but only for a bounded run. A priority with
/// nothing behind it is starvation, and on a busy domain the peer plane
/// is ready on every poll, so a loop that always prefers it never polls
/// the caller's plane at all.
const fn poll_api_first(peer_streak: u32) -> bool {
    peer_streak >= PEER_BEFORE_API
}

/// How many payloads one ask is for, given how many are missing.
///
/// The protocol's own bound, applied here so the runtime knows what a
/// complete answer to its ask looks like without the machine having to
/// tell it.
const fn payload_batch_size(missing: usize) -> u64 {
    let bound = coord_consensus::messages::MAX_PAYLOAD_TRANSFER;
    if missing < bound {
        missing as u64
    } else {
        bound as u64
    }
}

/// Whether a replica lacking payloads should ask for them now.
///
/// `asked` is what the last ask was: when it went, how many payload
/// transfers had been answered by then, and how many it was for.
/// `answered` is how many have been answered since boot.
///
/// Two rules, and the second is the one that was missing. The ask goes
/// again at once when the last one was answered **in full**, so a
/// replica behind by more than one batch catches up at a batch per
/// round trip rather than a batch per interval. And it goes again on
/// the interval when it was not, so an ask nobody could answer -- part
/// of a batch the peer does not hold durably yet -- does not stop the
/// asking for good.
///
/// What it must not do is treat *part* of an answer as the whole. An
/// ask is worth up to `MAX_PAYLOAD_TRANSFER` frames on the bulk lane,
/// so re-asking when the first of them lands puts a fresh batch of
/// eight on that lane for every payload that arrives. On a peer that is
/// already behind -- which is the only peer that asks -- the lane fills,
/// the answers are dropped, and the replica falls further behind for
/// having asked: the loop `MAX_PAYLOAD_TRANSFER` exists to prevent, one
/// lane over. The same goes for pacing by how many payloads are still
/// missing, which moves whenever a command arrives by identity and so,
/// under load, moves on nearly every turn.
fn ask_for_payloads_now(
    asked: Option<(std::time::Instant, u64, u64)>,
    answered: u64,
    now: std::time::Instant,
) -> bool {
    asked.is_none_or(|(last, then, batch)| {
        answered >= then.saturating_add(batch) || now.duration_since(last) >= PAYLOAD_RETRY
    })
}

/// Where this node's local recovery images live, and when it makes one.
///
/// A local checkpoint is not a replicated fact and not a protocol step:
/// it is how this node stops its own journal growing without bound. So
/// the trigger is a local setting, the work happens between turns, and
/// a failure costs disk rather than correctness.
struct Housekeeping {
    images: LocalCheckpointStore,
    /// Journal records past the baseline that this node tolerates
    /// before publishing a new one. Zero publishes none, but for one that
    /// records of facts wait for ([`Housekeeping::off`]).
    after: u64,
    /// The gap this node next attempts at.
    ///
    /// `after` normally, and raised past the current gap after a
    /// failure. Without it a node that cannot publish -- a full disk is
    /// the obvious way -- would attempt a complete export on every turn
    /// for as long as the condition lasted, which is the one shape of
    /// housekeeping that can make an incident worse. Raised, it retries
    /// as the journal grows instead.
    floor: u64,
    /// The least time between two publications, beside `after`: under
    /// the replay profile both have to have passed (task-d51). An image
    /// copies the whole projection, so a cadence by records alone costs
    /// a run time quadratic in its length; by time as well, a busy
    /// domain publishes once an interval and a restart replays at most
    /// an interval's records.
    every: Option<std::time::Duration>,
    /// When the last publication completed, or this domain was composed.
    last: std::time::Instant,
    limits: LocalLimits,
    /// How fast the images are written, under a cadence by time. Gone once
    /// one was abandoned: the next may need all the disk gives.
    pace: Option<ImagePace>,
    /// The image being produced off the domain thread, at most one.
    export: Option<Export>,
    /// Publications and failures so far (diagnostic).
    done: (u64, u64),
}

impl Housekeeping {
    fn new(images: LocalCheckpointStore, after: u64, every: Option<std::time::Duration>) -> Self {
        Housekeeping {
            images,
            after,
            floor: after,
            every,
            last: std::time::Instant::now(),
            limits: LocalLimits::default(),
            pace: every.map(|_| IMAGE_PACE),
            export: None,
            done: (0, 0),
        }
    }

    /// Whether no image is to be written: they are turned off, none is in
    /// progress, and the published one has every record of `facts` in the
    /// journal. A voter that wrote facts and then had its images turned off
    /// publishes one more, or its compaction would wait for good, and an
    /// older release could never open its journal (TIP-0003, phase F7).
    fn off(&self, facts: bool) -> bool {
        self.after == 0 && self.export.is_none() && !facts
    }

    /// The next attempt, after one that failed with `gap` records
    /// unrepresented, waits for as many more. That is never none: a voter with
    /// its images turned off waits for as many as the default.
    fn wait_from(&mut self, gap: u64) {
        let more = match self.after {
            0 => coord_daemon::config::DEFAULT_CHECKPOINT_AFTER_RECORDS,
            after => after,
        };
        self.floor = gap.saturating_add(more);
    }

    /// Account a publication that failed with `gap` records unrepresented.
    fn failed(&mut self, gap: u64, e: &BaselineError) {
        self.done.1 += 1;
        self.wait_from(gap);
        if matches!(e, BaselineError::Abandoned) {
            self.pace = None;
        }
    }
}

/// What a start of this voter would read of its facts, after some came out
/// wrong ([`Domain::wrong_facts`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WrongFacts {
    /// None: the published image has them, or none came out wrong.
    None,
    /// The projection doesn't have all of them yet.
    Arriving,
    /// It has, and the published image doesn't.
    PastImage,
}

/// What a voter has said of facts that came out wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FactsSaid {
    Nothing,
    Wrong,
    /// That an image has those written before.
    Imaged,
}

/// A publication in progress off the domain thread (task-d51).
struct Export {
    /// When the snapshot was pinned.
    started: std::time::Instant,
    /// What it has cost the domain thread so far: the pin, then the
    /// pointer and the retirement.
    on_loop: std::time::Duration,
    job: Job,
}

/// The step of a publication that is running off the domain thread.
enum Job {
    /// Steps 1 and 2: producing the image and writing it.
    Write(std::thread::JoinHandle<Result<Written, BaselineError>>),
    /// Steps 3 and 4 on the store's journal worker (task-d66): the
    /// pointer is queued for the next group, and the retirement follows
    /// its append there.
    Pointer(Box<coord_checkpoint::QueuedPointer>),
    /// Step 5, once the pointer is durable: removing what it supersedes.
    /// The publication is kept here as well, so that a reclaimer that
    /// panics still leaves it accounted as the durable one it is.
    Reclaim(
        std::thread::JoinHandle<(Publication, Result<(), BaselineError>)>,
        Box<Publication>,
    ),
}

impl Job {
    fn is_finished(&self) -> bool {
        match self {
            Job::Write(worker) => worker.is_finished(),
            // Only the store knows: `Domain::publish` asks it.
            Job::Pointer(_) => true,
            Job::Reclaim(worker, _) => worker.is_finished(),
        }
    }
}

/// The thread writing segments of executed history (task-d117, step 4). Not
/// the checkpoint's: an image is paced over many seconds, and the rows wait
/// in memory for their segment.
#[derive(Default)]
struct HistoryWriter {
    out: Option<std::thread::JoinHandle<Result<HistoryWritten, EngineError>>>,
    /// A write failed: none before this.
    not_before: Option<std::time::Instant>,
    /// When the last write began.
    began: Option<std::time::Instant>,
}

impl HistoryWriter {
    /// How long the write that begins `now` may take: three quarters of the
    /// time since the last one began. The rows of a segment take that long to
    /// come, so the writes keep up with them, and the disk gets a segment's
    /// megabytes spread over most of the time until the next. At its own
    /// speed, the segments of five voters on one disk, each due at the same
    /// position, added half to the p99 of a write.
    fn over(&mut self, now: std::time::Instant) -> std::time::Duration {
        match self.began.replace(now) {
            Some(began) => (now - began) * 3 / 4,
            None => std::time::Duration::MAX,
        }
    }
}

/// How long after a failed write of history's segments the next is tried.
const HISTORY_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// Run step 5 on a thread of its own: removing an image is a directory
/// tree's worth of unlinks and a sync, tens of milliseconds at 65,536
/// records, and nothing on the domain thread waits for it.
fn spawn_reclaim(
    images: LocalCheckpointStore,
    mut publication: Publication,
) -> std::io::Result<std::thread::JoinHandle<(Publication, Result<(), BaselineError>)>> {
    std::thread::Builder::new()
        .name("checkpoint".into())
        .spawn(move || {
            let reclaimed = coord_checkpoint::reclaim_local(&images, &mut publication);
            (publication, reclaimed)
        })
}

/// How long an image may take to produce before it is abandoned
/// (task-d51). The snapshot is held while it is produced, and the
/// engine cannot reuse pages freed meanwhile, so the file grows with
/// what is written for as long as it takes; an export that has not
/// finished in this long is given up rather than left to grow it. The
/// longest seen on the Jepsen runner was 2.5 s, at 365,000 records.
const EXPORT_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);

/// How fast an image is written where the cadence is by time, so that the
/// next is not due while this one is out. At the disk's own speed, the
/// images of five voters on one of the CI runners' disks took it for 3 to 6 s
/// in every 30, and the journals got a tenth of their writes meanwhile.
const IMAGE_PACE: ImagePace = ImagePace {
    bytes_a_second: std::num::NonZeroU64::new(16 << 20).unwrap(),
    doubles_every: std::time::Duration::from_secs(5),
};

/// How long a state digest may hold its snapshot (task-d152), for the
/// reason [`EXPORT_DEADLINE`] bounds an image's.
const DIGEST_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);

impl<P: Persistence + LocalBaseline> Domain<P> {
    /// Compose `frontend` over `backing`.
    pub fn new(frontend: Frontend, mut backing: Backing<P>, budgets: Budgets) -> Self {
        let recorder = std::sync::Arc::new(recorder(matches!(backing, Backing::Voting(_))));
        let election = match &backing {
            Backing::Voting(voter) => Some(crate::election::Election::new(crate::redial::salt(
                &voter.provenance().from().0,
            ))),
            Backing::Serving(_) => None,
        };
        if let Backing::Voting(voter) = &mut backing {
            voter
                .node_mut()
                .record_into(std::sync::Arc::clone(&recorder));
        }
        Domain {
            backing,
            frontend,
            housekeeping: None,
            history: HistoryWriter::default(),
            durable_projection: None,
            gc: coord_storage::compaction::GcDriver::default(),
            facts_said: FactsSaid::Nothing,
            plane: None,
            api_traffic: None,
            links: CollectorLinks::new(Vec::new()),
            admin: None,
            digesting: std::sync::Weak::new(),
            replace_said: None,
            expiry: None,
            retirements: None,
            asked: None,
            payload_asks_seen: 0,
            resent: None,
            features_resent: None,
            features_started: false,
            resend_time: Default::default(),
            pages_asked: None,
            report_wait: None,
            parked: coord_daemon::parked::Parked::new(PARKED_HOLD, PARKED_EVIDENCE),
            unreturned: coord_daemon::unreturned::Unreturned::new(
                UNRETURNED_FRAMES,
                UNRETURNED_BYTES,
                PARKED_HOLD,
            )
            .per_connection(UNRETURNED_CONNECTION_FRAMES, UNRETURNED_CONNECTION_BYTES),
            settle_cursor: 0,
            settle_reads: Default::default(),
            answered_otherwise: None,
            admission_halt: None,
            cycle_halt: None,
            caught_up_otherwise: None,
            catch_up: coord_daemon::catch_up::Pacer::default(),
            catch_up_said: 0,
            catch_up_paths_said: None,
            undeliverable: BTreeMap::new(),
            no_plane_said: false,
            recurring: Recurring::default(),
            started: std::time::Instant::now(),
            dials: tokio::task::JoinSet::new(),
            dialling: BTreeMap::new(),
            renewals: Vec::new(),
            election,
            recency: Recency::new(std::time::Duration::from_millis(
                coord_daemon::config::DEFAULT_MAX_POLICY_STALENESS_MILLIS,
            )),
            role_said: None,
            by_frame_said: false,
            fenced_said: 0,
            floor_said: coord_daemon::floor::FloorCounts::default(),
            stopping: None,
            peer_streak: 0,
            since_flush: 0,
            since_flush_api: 0,
            flushes: coord_daemon::metrics::Flushes::default(),
            hand_offs: coord_daemon::metrics::HandOffs::default(),
            flush_causes: coord_daemon::metrics::FlushCauses::default(),
            budgets,
            recorder,
            pacing: Pacing::default(),
            unordered: coord_daemon::metrics::UnorderedPreAcceptances::default(),
            materialized: None,
            pipeline_waits: None,
            read_orders: Vec::new(),
            unbound_closes: Vec::new(),
            links_moved: false,
            links_checked: None,
            answering: Vec::new(),
            answering_since: None,
            answer_writer: None,
            fenced: Vec::new(),
            watch_cuts: BTreeMap::new(),
        }
    }

    /// Answer from this voter's own policy for at most `allowance` after
    /// the send time of the last freshness ask whose answer its store
    /// reached (#312, #320; `[limits] max_policy_staleness_millis`).
    #[must_use]
    pub fn policy_staleness(mut self, allowance: std::time::Duration) -> Self {
        self.recency = Recency::new(allowance);
        self
    }

    /// [`Self::policy_fresh_at`] now; the serving paths read the clock
    /// once through [`Self::policy_open`] instead.
    #[cfg(test)]
    fn policy_fresh(&self) -> bool {
        self.policy_fresh_at(std::time::Instant::now())
    }

    /// Whether this node's policy may still be read for an answer at
    /// `now` (#312, #320): a voter's while it is within its allowance of
    /// the last confirmed freshness ask its store reached.
    ///
    /// A process with no voter (`Backing::Serving`) follows no ballot,
    /// so no leader confirms anything to it, and its policy is never
    /// fresh: it answers nothing from its policy (#320, the owner's
    /// uniform rule). Its callers are refused as unavailable and retry
    /// at a voter.
    fn policy_fresh_at(&self, now: std::time::Instant) -> bool {
        self.election.is_some() && self.recency.fresh(now)
    }

    /// Until when [`Self::policy_fresh_at`] holds as far as this loop
    /// knows now, for the transport's pre-bind gate (task-d122); `None`
    /// where it does not hold now. Looking at the projection again
    /// ([`Self::policy_open`]) may move it later, never earlier, so the
    /// gate errs only towards saying a bind is unavailable, which the
    /// caller retries.
    fn policy_fresh_until(&self) -> Option<std::time::Instant> {
        self.election.as_ref()?;
        self.recency.fresh_until()
    }

    /// Whether this node's policy may be read for an answer now, looking
    /// again first at how far the committed projection has reached if
    /// the policy is stale (#320). An answer the store had not reached
    /// when it came may be reached by now: the projection commits on
    /// the materializer's thread, between the loop's turns. So each
    /// place that builds a barrier asks here, right before it builds
    /// one: an answer and a held answer's release (task-d93), a frame's
    /// admission, a retained answer and a watch's batch. Asks go out on
    /// the turn, which the loop wakes for (`Recency::next_ask_at`).
    ///
    /// One clock read serves both the look and the check (#320 review):
    /// read twice, a short allowance could lapse between them and close
    /// a voter that had just looked.
    fn policy_open(&mut self) -> bool {
        let now = std::time::Instant::now();
        self.refresh_recency(now);
        self.policy_fresh_at(now)
    }

    /// Take the committed projection's position at `now` if the policy
    /// is stale there: an answer it has reached since the turn stamps.
    fn refresh_recency(&mut self, now: std::time::Instant) {
        if self.recency.fresh(now) {
            return;
        }
        let Backing::Voting(voter) = &mut self.backing else {
            return;
        };
        reach_projected(&mut self.recency, voter.node_mut().applier_mut(), now);
        self.recency.say(now);
    }

    /// Wake when `materialized` is notified, and take back what the
    /// voter's materializer committed (task-d52).
    #[must_use]
    pub fn wake_on_materialized(
        mut self,
        materialized: std::sync::Arc<tokio::sync::Notify>,
    ) -> Self {
        self.materialized = Some(materialized);
        self
    }

    /// Report the loop's blocking takes from the voter's appender and
    /// materializer threads in its cost (task-d54).
    #[must_use]
    pub fn count_pipeline_waits(
        mut self,
        appender: std::sync::Arc<coord_storage::Waits>,
        materializer: std::sync::Arc<coord_storage::Waits>,
    ) -> Self {
        self.pipeline_waits = Some((appender, materializer));
        self
    }

    /// Print a snapshot every `every` while serving, for `roles`
    /// (task-d45). Without it the only snapshots are the ones at start
    /// and at a clean end, and a killed daemon's log has neither.
    pub fn report_every(&mut self, every: std::time::Duration, roles: coord_daemon::role::RoleSet) {
        let now = std::time::Instant::now();
        self.pacing.every = Some((every, roles));
        self.pacing.due = Some(now + every);
    }

    /// What this voter's work has cost since the loop started, with the
    /// interval since the last printed snapshot (task-d45).
    fn cost(&self) -> coord_daemon::metrics::Measure<coord_daemon::metrics::Cost> {
        use coord_daemon::metrics::{
            Cost, Cpu, Interval, Jobs, Measure, PipelineWaits, Scheduling, Traffic, Unavailable,
            Wait,
        };
        let Backing::Voting(voter) = &self.backing else {
            // A process without a voter applies what it serves, but the
            // cost this reports is a voter's: per command it executed in
            // the domain's order.
            return Measure::Unavailable(Unavailable::NotThisRole);
        };
        let Some(storage) = self.backing.applier().store().cost() else {
            return Measure::Unavailable(Unavailable::NotInstrumented);
        };
        let now = std::time::Instant::now();
        let executed = voter.node().executed;
        let busy = self.pacing.busy(self.started, now);
        // This runs on the domain loop's thread, so the calling thread's
        // CPU time is the loop's.
        let domain_cpu = crate::cpu::this_thread();
        let recent = match self.pacing.last {
            Some((at, busy_then, executed_then, cpu_then)) => Measure::Observed(Interval {
                span: now.saturating_duration_since(at),
                busy: busy.saturating_sub(busy_then),
                executed: executed.saturating_sub(executed_then),
                domain_cpu: match (domain_cpu, cpu_then) {
                    (Some(cpu), Some(then)) => Measure::Observed(cpu.saturating_sub(then)),
                    _ => Measure::Unavailable(Unavailable::NotInstrumented),
                },
            }),
            None => Measure::Unavailable(Unavailable::NoSamples),
        };
        let cpu = match (domain_cpu, crate::cpu::process()) {
            (Some(domain), Some(process)) => Measure::Observed(Cpu {
                domain,
                process,
                domain_scheduling: crate::cpu::this_thread_scheduling().map_or(
                    Measure::Unavailable(Unavailable::NotInstrumented),
                    |s| {
                        Measure::Observed(Scheduling {
                            run_queue: s.run_queue,
                            voluntary: s.voluntary,
                            involuntary: s.involuntary,
                            run_queue_per_pass: self.pacing.run_queue_per_pass,
                            run_queue_per_working_pass: self.pacing.run_queue_per_working_pass,
                        })
                    },
                ),
            }),
            _ => Measure::Unavailable(Unavailable::NotInstrumented),
        };
        Measure::Observed(Cost {
            executed,
            lowerings: storage.lowering.lowerings,
            journal_appends: storage.lowering.appends,
            journal_syncs: storage.journal_syncs.map_or(
                Measure::Unavailable(Unavailable::NotInstrumented),
                Measure::Observed,
            ),
            projection_commits: storage.lowering.commits,
            hold_ends: coord_daemon::metrics::HoldEnds::of(storage.lowering.hold_ends),
            journal_groups: journal_groups(&storage.lowering.groups),
            history: {
                let ledger = voter.node().machine().ledger();
                let maps = voter.node().machine().history_maps();
                coord_daemon::metrics::History {
                    records: ledger.map_or(0, |l| l.len() as u64),
                    kept: ledger.map_or(0, |l| l.swept_at() as u64),
                    sweeps: ledger.map_or(0, |l| l.sweeps()),
                    entries: maps.total() as u64,
                    largest_map: maps.largest() as u64,
                }
            },
            gc: {
                let reader = voter.node().applier().store().reader();
                let (floor, collected) = reader.kv_floors();
                coord_daemon::metrics::Gc {
                    batches: self.gc.batches,
                    rows_deleted: self.gc.rows_deleted,
                    floor: floor.get(),
                    collected: collected.get(),
                    done: self.gc.done_at().map_or(0, |done| done.get()),
                    held: reader.held_revision().map(|held| held.get()),
                }
            },
            facts: {
                let facts = voter.node().applier().facts_journaled();
                coord_daemon::metrics::Facts {
                    records: facts.records,
                    checked: facts.checked,
                    mismatch_at: facts.mismatch_at.map(|at| at.get()),
                    image_due: self.wrong_facts() != WrongFacts::None,
                }
            },
            table: voter.node().machine().table_waits().map_or(
                // A voter of a frame ballot has a log in place of a table.
                coord_daemon::metrics::Table::default(),
                |(waits, window)| coord_daemon::metrics::Table {
                    records: waits.records as u64,
                    capacity: waits.capacity.unwrap_or(0) as u64,
                    unexecuted: waits.unexecuted as u64,
                    ready: waits.ready as u64,
                    catch_up_window: window as u64,
                    oldest_wait: waits
                        .oldest
                        .map(|(_, wait)| coord_daemon::metrics::OldestWait::of(wait)),
                },
            ),
            intake_index: {
                let reader = voter.node().applier().store().reader();
                let entries = reader.index_len() as u64;
                let executed = reader.index_executed_len() as u64;
                coord_daemon::metrics::IntakeIndexSize {
                    entries,
                    bytes: entries.saturating_mul(coord_storage::intake::ENTRY_BYTES),
                    executed,
                    executed_bytes: executed
                        .saturating_mul(coord_storage::intake::EXECUTED_ENTRY_BYTES),
                }
            },
            table_full: voter.node().table_full(),
            reproposed_commit_dependency_refusals: voter
                .node()
                .reproposed_commit_dependency_refusals(),
            domain_rate_limited: voter
                .domain_rate()
                .map_or(0, coord_daemon::domain_rate::DomainRate::refused),
            reserve_per_second: voter.reserve_reading(std::time::Instant::now()).0,
            reserves_started: voter
                .reserve()
                .map_or(0, coord_daemon::reserve::CatchUpReserve::started),
            reserves_expired: voter
                .reserve()
                .map_or(0, coord_daemon::reserve::CatchUpReserve::expired),
            reserve_limited: voter.reserve_reading(std::time::Instant::now()).1,
            progress_reports: voter.progress_counts().0,
            progress_reports_refused: voter.progress_counts().1,
            replace_marked: voter
                .catch_up_reading(std::time::Instant::now())
                .map_or(0, |r| r.replace.len() as u64),
            flush_causes: self.flush_causes,
            busy,
            uptime: now.saturating_duration_since(self.started),
            recent,
            resends: resends(&voter.resend_counts(), self.resend_time),
            established_fast: voter.node().established.fast,
            established_slow: voter.node().established.slow,
            reads: reads(&voter.read_counts()),
            fast_path: fast_path(&voter.node().fast_path_counts()),
            unordered: self.unordered,
            release: release(&voter.node().release_split()),
            answered: self.frontend.answered,
            gate: coord_daemon::metrics::Gate {
                denied: self.frontend.frontend.denied,
                deferred: self.frontend.frontend.deferred,
                remembered: u64::try_from(self.frontend.frontend.remembered()).unwrap_or(u64::MAX),
                holds: self.frontend.frontend.holds,
            },
            evidence_for_marked: self
                .frontend
                .frontend
                .dispatcher()
                .collector()
                .evidence_for_marked(),
            early_solicits: self
                .frontend
                .frontend
                .dispatcher()
                .collector()
                .early_solicits(),
            flushes: self.flushes,
            hand_offs: self.hand_offs,
            proposals: {
                let sent = voter.node().sent_bytes();
                coord_daemon::metrics::ProposalBytes {
                    proposals: sent.proposals,
                    proposal_bytes: sent.proposal_bytes,
                    payload_bytes: sent.payload_bytes,
                    frames: sent.frames,
                    framed: sent.framed,
                    frontiers: sent.frontiers,
                    frontier_bytes: sent.frontier_bytes,
                }
            },
            relay: {
                let collector = self.frontend.frontend.dispatcher().collector();
                let taken = voter.node().relay_taken_since_start();
                coord_daemon::metrics::Relay {
                    relayed: collector.relayed(),
                    fallbacks: collector.relay_fallbacks(),
                    not_leading: collector.not_leading(),
                    asked_leader: collector.relay_leader_asks(),
                    frames_taken: taken.frames,
                    payloads_taken: taken.taken,
                    known: taken.known,
                    not_taken: taken.not_taken,
                    kept: taken.kept,
                    kept_taken: taken.kept_taken,
                    frame_batches: taken.frame_batches,
                    frame_adoptions: taken.frame_adoptions,
                }
            },
            traffic: self.plane.as_ref().map_or(
                Measure::Unavailable(Unavailable::NotInstrumented),
                |plane| {
                    let t = plane.traffic();
                    let api = self
                        .api_traffic
                        .as_ref()
                        .map(|reader| reader.read().api)
                        .unwrap_or_default();
                    Measure::Observed(Traffic {
                        sent_frames: t.sent_frames,
                        sent_bytes: t.sent_bytes,
                        sent_streams: t.sent_streams,
                        sent_lost: t.sent_lost,
                        sent_lost_streams: t.sent_lost_streams,
                        datagrams_sent: t.datagrams_sent,
                        datagrams_received: t.datagrams_received,
                        send_calls: t.send_calls,
                        acks_sent: t.acks_sent,
                        acks_received: t.acks_received,
                        received_frames: t.received_frames,
                        received_bytes: t.received_bytes,
                        received_streams: t.received_streams,
                        refused_voter_names: t.refused_voter_names,
                        api: coord_daemon::metrics::Datagrams {
                            datagrams_sent: api.datagrams_sent,
                            datagrams_received: api.datagrams_received,
                            send_calls: api.send_calls,
                            acks_sent: api.acks_sent,
                            acks_received: api.acks_received,
                        },
                        api_frames: self.frontend.counts.api_frames,
                    })
                },
            ),
            cpu,
            waits: self.pipeline_waits.as_ref().map_or(
                Measure::Unavailable(Unavailable::NotInstrumented),
                |(appender, materializer)| {
                    let wait = |waits: &coord_storage::Waits| {
                        let (count, time) = waits.read();
                        Wait { count, time }
                    };
                    let jobs = |waits: &coord_storage::Waits| {
                        let times = waits.jobs();
                        Jobs {
                            count: times.jobs,
                            queued: times.queued,
                            served: times.served,
                            completed: times.completed,
                            queued_each: times.queued_each.into(),
                            served_each: times.served_each.into(),
                        }
                    };
                    Measure::Observed(PipelineWaits {
                        appender: wait(appender),
                        materializer: wait(materializer),
                        appender_jobs: jobs(appender),
                        materializer_jobs: jobs(materializer),
                    })
                },
            ),
        })
    }

    /// Print a snapshot if one is due, and start the next interval.
    fn report_if_due(&mut self) {
        let now = std::time::Instant::now();
        let Some((every, roles)) = self.pacing.every.clone() else {
            return;
        };
        if self.pacing.due.is_some_and(|due| now < due) {
            return;
        }
        if let Backing::Voting(voter) = &mut self.backing {
            let seen = voter.node_mut().observe_unordered(now);
            self.unordered = coord_daemon::metrics::UnorderedPreAcceptances {
                pending: seen.pending,
                reordered: seen.reordered,
                oldest: seen.oldest,
                leader_log: seen.leader_log,
            };
        }
        let snapshot = self.metrics(&roles);
        match serde_json::to_string(&snapshot) {
            Ok(rendered) => eprintln!("metrics {rendered}"),
            Err(e) => eprintln!("the metrics snapshot could not be rendered: {e}"),
        }
        eprintln!("{}", self.admission_line());
        let executed = match &self.backing {
            Backing::Voting(voter) => voter.node().executed,
            Backing::Serving(_) => 0,
        };
        self.pacing.last = Some((
            now,
            self.pacing.busy(self.started, now),
            executed,
            crate::cpu::this_thread(),
        ));
        self.pacing.due = Some(now + every);
    }

    /// A bounded, secret-free metrics snapshot of this node (task-61).
    ///
    /// Assembled from what the store and the transport already measure,
    /// rather than from a parallel set of counters: a second accounting
    /// of the same work is a second thing that can be wrong, and the
    /// one an operator reads would be the one nobody validates.
    ///
    /// Everything this node does not have reports *why*, never zero. A
    /// gap in a dashboard is a question; a zero is an answer, and a
    /// wrong one. The stage counts are this domain's own recorder,
    /// which the frontend and the voter's node record into as they work
    /// (see [`INSTRUMENTED`]).
    pub fn metrics(
        &self,
        roles: &coord_daemon::role::RoleSet,
    ) -> coord_daemon::metrics::MetricsSnapshot {
        let recorder = &*self.recorder;
        use coord_daemon::metrics::{
            Frontiers, Lane, LaneReading, Measure, MetricsSnapshot, ShardIndex, ShardReading,
            Unavailable,
        };

        let frontiers = match self.backing.applier().store().frontiers() {
            Some((journal, materialized, checkpoint)) => Measure::Observed(Frontiers {
                journal,
                materialized,
                checkpoint,
                projection_durable: self
                    .backing
                    .applier()
                    .store()
                    .projection_durable()
                    .map(|seq| seq.get()),
            }),
            None => Measure::Unavailable(Unavailable::Quarantined),
        };
        // The transport does not account per lane in this build: no
        // wait is timed and no frame is counted. So every lane reading
        // is "not instrumented" -- "no samples" would claim the lane was
        // measured and idle, and a zero count that it carried nothing,
        // on a node that may have served all day.
        let lanes = Lane::ALL
            .iter()
            .map(|lane| LaneReading {
                lane: *lane,
                queue_wait: Measure::Unavailable(Unavailable::NotInstrumented),
                credit_wait: Measure::Unavailable(Unavailable::NotInstrumented),
                frames: Measure::Unavailable(Unavailable::NotInstrumented),
                refused: Measure::Unavailable(Unavailable::NotInstrumented),
                headroom: Measure::Unavailable(Unavailable::NoBound),
            })
            .collect();
        // Shard zero for the single-domain preview; task-j07 is where a
        // node spreads domains over a shard set and reports each.
        let shards = ShardIndex::new(0)
            .map(|shard| {
                vec![ShardReading {
                    shard,
                    headroom: Measure::Unavailable(Unavailable::NoBound),
                    pressure_permille: Measure::Unavailable(Unavailable::NoBound),
                }]
            })
            .unwrap_or_default();
        // Both planes' connections to voters and collectors: the peer
        // plane's, and the api plane's this node's collector dialed or a
        // collector elsewhere dialed to it. The peer plane's come first,
        // so a cap reached by many collectors leaves the voters' in.
        let (paths, paths_unreported) = coord_daemon::metrics::Path::bounded(
            self.plane.iter().flat_map(PeerPlane::path_readings).chain(
                self.api_traffic
                    .iter()
                    .flat_map(coord_transport::TrafficReader::path_readings),
            ),
        );
        let offers = {
            let counts = &self.frontend.counts;
            coord_daemon::metrics::Offers {
                reoffered: counts.reoffered,
                solicited: counts.solicited,
                refused: counts.refused,
                returned: counts.returned,
                unreturnable: counts.unreturnable,
                kept: counts.kept_returns,
                returned_again: counts.returned_again,
                kept_now: self.unreturned.frames() as u64,
            }
        };
        MetricsSnapshot {
            stages: recorder.snapshot_stages(roles),
            lanes,
            shards,
            // Neither the three durability quantities nor the age of a
            // pinned view is timed by this build, whatever the node did.
            durability: Measure::Unavailable(Unavailable::NotInstrumented),
            frontiers,
            view_age: Measure::Unavailable(Unavailable::NotInstrumented),
            engine_pressure: Measure::Unavailable(Unavailable::NoBound),
            cost: self.cost(),
            paths,
            paths_unreported,
            offers,
        }
    }

    /// Publish this node's recovery baseline into `images` once the
    /// journal has run `after` records past the last one.
    /// Under the replay profile, `every` is the least time between two
    /// (task-d51).
    pub fn with_checkpoints(
        mut self,
        images: LocalCheckpointStore,
        after: u64,
        every: Option<std::time::Duration>,
    ) -> Self {
        self.housekeeping = Some(Housekeeping::new(images, after, every));
        self
    }

    /// Record the boot's replay of the journal into the projection, which
    /// ran before this domain existed, as its recovery stage (task-d55).
    #[must_use]
    pub fn recovered_in(self, took: std::time::Duration) -> Self {
        use coord_daemon::metrics::Stage;
        self.recorder.entered(Stage::Recovery);
        self.recorder.completed(Stage::Recovery, took);
        self
    }

    /// Ask for a durable projection commit at least every `every` under
    /// the replay-backed profile (task-j06): the time bound beside the
    /// store's own count of commits and records. This voter asks at the
    /// `turn.0`th of `turn.1` turns ([`DurableTurns`]).
    pub fn with_durable_projection_every(
        mut self,
        every: std::time::Duration,
        turn: (u32, u32),
    ) -> Self {
        let clock = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let turns = DurableTurns::new(every, turn, clock, std::time::Instant::now());
        self.durable_projection = Some(turns);
        self
    }

    /// Make every working projection commit durable, for a clean stop
    /// (task-j06): a start after it replays nothing the projection had
    /// applied. A failure is said and left: the journal still holds every
    /// record, and the next start replays them.
    pub fn sync_projections(&mut self) {
        if let Err(e) = self.backing.applier_mut().store_mut().sync_projections() {
            eprintln!("the projection could not be made durable at the stop: {e}");
        }
    }

    /// Baselines published, and cycles that failed.
    pub fn checkpoints(&self) -> (u64, u64) {
        self.housekeeping.as_ref().map_or((0, 0), |h| h.done)
    }

    /// Take operators' requests from `admin` (task-d99).
    pub fn with_admin(mut self, admin: tokio::sync::mpsc::Receiver<AdminRequest>) -> Self {
        self.admin = Some(admin);
        self
    }

    /// One operator's request: `feature activate <name>` or `feature
    /// status` (task-d99), `state digest` (task-d152), `session list
    /// [<after>]` or `session revoke <session>` (task-d157), `catch-up
    /// status` (task-d173). The answer's first line is `ok` or `refused:`
    /// with the reason.
    fn on_admin(&mut self, api: &Transport, request: AdminRequest) {
        let words: Vec<&str> = request.line.split_whitespace().collect();
        if words == ["state", "digest"] {
            self.state_digest(request.reply);
            return;
        }
        if let ["session", "revoke", session] = words[..] {
            self.revoke_session(session, request.reply);
            return;
        }
        if words == ["catch-up", "status"] {
            let answer = match &self.backing {
                Backing::Serving(_) => "refused: this node does not vote\n".to_owned(),
                Backing::Voting(voter) => {
                    let now = std::time::Instant::now();
                    format!(
                        "ok\n{}",
                        catch_up_status_text(voter.catch_up_reading(now).as_ref(), now)
                    )
                }
            };
            let _ = request.reply.send(answer);
            return;
        }
        let answer = match (&mut self.backing, words.as_slice()) {
            (Backing::Serving(_), _) => "refused: this node does not vote\n".to_owned(),
            (Backing::Voting(voter), ["feature", "status"]) => match voter.feature_status() {
                Some(status) => format!("ok\n{}", feature_status_text(&status)),
                None => "refused: this voter does not take part in features\n".to_owned(),
            },
            (Backing::Voting(voter), ["feature", "activate", name]) => {
                match coord_types::formats::Feature::from_name(name) {
                    None => format!("refused: no feature is named {name}\n"),
                    Some(feature) => match voter.activate_feature(feature) {
                        Ok(Ok((activation, out))) => {
                            let provenance = voter.provenance();
                            self.carry(api, out, provenance);
                            match activation {
                                coord_daemon::feature::Activation::Started => format!(
                                    "ok\n{} is being prepared at every voter; \
                                     `coordctl feature status` shows where it stands\n",
                                    feature.name()
                                ),
                                coord_daemon::feature::Activation::AlreadyActive => format!(
                                    "ok\n{} is active at this leader; the voters that do \
                                     not hold it yet are sent it again\n",
                                    feature.name()
                                ),
                            }
                        }
                        Ok(Err(refusal)) => format!("refused: {refusal}\n"),
                        Err(DriveError::Fenced(what)) => {
                            let said = format!("refused: this voter is fenced: {what}\n");
                            self.stop_on(DriveError::Fenced(what), "");
                            said
                        }
                        Err(e) => {
                            let said = format!("refused: {e}; this voter stops\n");
                            self.stop_on(e, "this voter cannot activate a feature");
                            said
                        }
                    },
                }
            }
            (Backing::Voting(voter), ["session", "list"]) => {
                session_list_text(voter.node().applier().store(), None)
            }
            (Backing::Voting(voter), ["session", "list", after]) => {
                match crate::retire::parse(after) {
                    Some(after) => session_list_text(voter.node().applier().store(), Some(after)),
                    None => format!("refused: {after} is not a session\n"),
                }
            }
            _ => "refused: expected `feature activate <name>`, `feature status`, \
                  `state digest`, `session list`, `session revoke <session>` \
                  or `catch-up status`\n"
                .to_owned(),
        };
        let _ = request.reply.send(answer);
    }

    /// Answer `reply` with the digest of the common state this voter's
    /// projection has materialized, and the position it is at (task-d152).
    ///
    /// The snapshot is pinned here, a moment's work; the walk over the
    /// whole state is another thread's, so the domain goes on serving. One
    /// walk at a time, each bounded by [`DIGEST_DEADLINE`], since the
    /// snapshot keeps the engine from reusing pages while it is held.
    fn state_digest(&mut self, reply: tokio::sync::oneshot::Sender<String>) {
        if self.digesting.strong_count() > 0 {
            let _ = reply.send("refused: a state digest is already being computed\n".to_owned());
            return;
        }
        let Backing::Voting(voter) = &self.backing else {
            let _ = reply.send("refused: this node does not vote\n".to_owned());
            return;
        };
        let view = match voter.node().applier().store().pin_state() {
            Ok(view) => view,
            Err(e) => {
                let _ = reply.send(format!("refused: the state could not be read: {e}\n"));
                return;
            }
        };
        let origin = coord_checkpoint::CheckpointOrigin {
            cluster: self.frontend.membership.cluster(),
            domain: self.frontend.membership.domain(),
        };
        let deadline = std::time::Instant::now() + DIGEST_DEADLINE;
        let running = std::sync::Arc::new(());
        self.digesting = std::sync::Arc::downgrade(&running);
        let worker = std::thread::Builder::new()
            .name("state-digest".into())
            .spawn(move || {
                let limits = coord_checkpoint::ExportLimits::default();
                let root =
                    coord_checkpoint::state_root(view.view(), origin, &limits, Some(deadline));
                drop(view);
                drop(running);
                let _ = reply.send(match root {
                    Ok(root) => format!("ok\n{}", state_digest_text(&root)),
                    Err(e) => format!("refused: the state could not be digested: {e}\n"),
                });
            });
        if let Err(e) = worker {
            // The reply went with the closure: the operator's connection
            // closes without an answer, and this says why.
            eprintln!("this node could not start a state digest: {e}");
        }
    }

    /// End a session (task-d157): the leader's to order, once every voter's
    /// build can read the command. The next turn proposes it, and answers
    /// `reply` when this node's store shows the session ended.
    fn revoke_session(&mut self, session: &str, reply: tokio::sync::oneshot::Sender<String>) {
        use crate::retire::Standing;
        use coord_types::formats::Feature;

        let refused = match (&self.backing, &mut self.retirements) {
            (Backing::Voting(voter), Some(retirements)) => {
                let node = voter.node();
                let ballot = node.machine().active();
                if !voter.leads() {
                    coord_daemon::feature::ActivateRefusal::NotLeader {
                        leader: ballot.leader,
                    }
                    .to_string()
                } else if !node
                    .features()
                    .is_some_and(|f| f.active().contains(&Feature::SessionRetirement))
                {
                    format!(
                        "{} is not active: once every voter runs this build, \
                         `coordctl feature activate {}`",
                        Feature::SessionRetirement.name(),
                        Feature::SessionRetirement.name()
                    )
                } else {
                    match crate::retire::parse(session) {
                        None => format!("{session} is not a session"),
                        Some(id) => match crate::retire::standing(node.applier().store(), &id) {
                            None => "this voter's store cannot be read".to_owned(),
                            Some(Standing::Unknown) => format!("there is no session {session}"),
                            Some(Standing::Active | Standing::Retired) => {
                                retirements.ask(id, std::time::Instant::now(), reply);
                                return;
                            }
                        },
                    }
                }
            }
            _ => "this node does not vote".to_owned(),
        };
        let _ = reply.send(format!("refused: {refused}\n"));
    }

    /// Submit to the other voters over `links`.
    pub fn with_links(mut self, links: CollectorLinks) -> Self {
        self.links = links;
        self
    }

    /// Voters this process can currently submit to.
    pub fn submittable(&self, api: &Transport) -> usize {
        self.links.reachable(api)
    }

    /// Reach the other voters through `plane`.
    pub fn with_peers(mut self, plane: PeerPlane) -> Self {
        self.plane = Some(plane);
        self
    }

    /// Voters this process is currently connected to.
    pub fn reachable(&self) -> usize {
        self.plane.as_ref().map_or(0, PeerPlane::reachable)
    }

    /// What this loop has seen.
    pub const fn counts(&self) -> Counts {
        self.frontend.counts
    }

    /// What this frontend's admission gate has refused, by why.
    pub fn admission_refusals(&self) -> coord_collector::AdmissionRefusals {
        self.frontend.frontend.dispatcher().admission().refusals()
    }

    /// The admission line: this frontend's admission rate and what its
    /// gate refused, by why, and the domain's rate its voter keeps when
    /// it leads (task-d170). Said with every metrics snapshot, so a
    /// reading carries the bounds it was taken under and whether the
    /// frontend's refused anything; the domain rate's refusals are the
    /// metrics line's `domain_rate_limited`.
    pub fn admission_line(&self) -> String {
        let admission = self.frontend.frontend.dispatcher().admission();
        let domain = match &self.backing {
            Backing::Voting(voter) => voter
                .domain_rate()
                .map(coord_daemon::domain_rate::DomainRate::per_second),
            Backing::Serving(_) => None,
        };
        admission_text(
            admission.limits().max_admitted_per_second,
            admission.refusals(),
            domain,
        )
    }

    /// How this voter's catch-up went, by path, and how it answered its
    /// peers' asks (task-d106 step 0). `None` for a node that does not
    /// vote.
    pub fn catch_up_line(&self) -> Option<String> {
        let Backing::Voting(voter) = &self.backing else {
            return None;
        };
        Some(CatchUpCounts::of(voter.node(), self.catch_up.asks).text())
    }

    /// Streams held open for results that do not exist yet.
    pub fn waiting(&self) -> usize {
        self.frontend.pending.len()
    }

    /// Serve `transport` until it ends.
    ///
    /// The voter goes first, every time round. A frontend under load
    /// must not be able to decide how long the voter goes without its
    /// own turn -- its timers, its peers, its recovery -- so the loop
    /// only waits on a socket once the voter has nothing left to do.
    pub async fn run(
        &mut self,
        transport: &mut Transport,
        clock: impl Fn() -> u64 + Clone + Send + Sync + 'static,
    ) {
        // Every lane wake-up this loop's sends make is held for its
        // hand-offs (task-d115, lever 8). What it still holds when it
        // stops goes then, as it would have at the next hand-off: the
        // answers here, and the wake-ups as the hold is dropped.
        let hold = coord_transport::WakeHold::new();
        self.serve(transport, clock, &hold).await;
        self.hand_off();
    }

    /// [`Domain::run`]'s passes, under its hold.
    async fn serve(
        &mut self,
        transport: &mut Transport,
        clock: impl Fn() -> u64 + Clone + Send + Sync + 'static,
        hold: &coord_transport::WakeHold,
    ) {
        // Reach the other voters. The first dials are the re-dial
        // schedule's, due at once, and go out on the loop's first pass
        // as tasks of their own (task-d03): serving does not wait for
        // them. It used to. Every absent voter then cost a whole
        // handshake timeout per lane before this node served anything,
        // so a voter restarted while another was down sat ten seconds
        // deaf to the domain it had come back to -- and a submission
        // arriving first was always correct anyway, since an unreachable
        // voter contributes nothing and the quorum rule decides.
        self.api_traffic = Some(transport.traffic_reader());
        // A connection without a certificate has its first bind's token
        // checked on its own task, against this frontend's keys and under
        // this loop's clock, before anything of it reaches this loop; and
        // a node that does not take binds says so before checking one
        // (task-d122).
        transport.publish_fresh_until(self.policy_fresh_until());
        transport.set_bind_gate(std::sync::Arc::new(TokenGate {
            config: self.frontend.frontend.shared_config(),
            clock: Box::new(clock.clone()),
        }));
        let now = std::time::Instant::now();
        if let Some(plane) = &mut self.plane {
            plane.redial.start(now);
        }
        self.links.redial.start(now);
        // An operator moves leadership by asking a voter to campaign
        // (task-d01). Only where a voter runs, and a process that cannot
        // register for the signal serves without it: it is a convenience,
        // not something the domain's progress depends on.
        let mut operator = if self.election.is_some() {
            operator_signal()
        } else {
            None
        };
        loop {
            // Whatever woke the loop, it is working again; and a snapshot
            // due goes out before the work, so a pass that never ends
            // does not take the interval's counters with it.
            self.pacing.woke();
            // Until when this node takes binds, for the transport's gate
            // (task-d122).
            transport.publish_fresh_until(self.policy_fresh_until());
            let executed = match &self.backing {
                Backing::Voting(voter) => voter.node().executed,
                _ => 0,
            };
            let started = std::time::Instant::now();
            self.pacing.pass_started(executed, started);
            // What the loop held goes once it has waited its bound,
            // however busy the loop still is (task-d115, lever 8).
            self.hand_off_if_due(hold, started);
            self.report_if_due();
            // The leaf this node presents first, every pass: a node whose
            // leaf has expired serves nothing more on it, however much
            // work is queued (task-d02).
            if self.renew() {
                return;
            }
            // A failure the event paths met since the last pass stops the
            // voter here, as one met on a turn does below.
            if let Some(stopping) = self.stopping.take() {
                match stopping {
                    Stopping::Fenced(what) => say_fenced_stop(&what),
                    Stopping::Failed(said) => eprintln!("{said}"),
                }
                return;
            }
            // A full journal group's worth queued is lowered now, whatever
            // else is ready, and so is whatever a run of events left owed:
            // events that queue nothing -- votes the leader counts, a
            // busy follower's acknowledgements -- would otherwise keep a
            // command that is ready from executing for as long as they
            // kept arriving (task-d47).
            if self.flush_due() {
                // What the events so far owe the runtime goes before the
                // flush, not after it (task-d115, lever 8).
                self.hand_off_for(coord_daemon::metrics::HandOff::Flush);
                let appending = matches!(&self.backing, Backing::Voting(v) if v.appending());
                let cause = if self.queued() >= FLUSH_QUEUED && !appending {
                    Flush::Queued
                } else {
                    Flush::Events
                };
                if self.stops_on_flush(transport, cause) {
                    return;
                }
            }
            let progressed = match self.turn(transport).await {
                Ok(p) => p,
                Err(coord_daemon::DriveError::Fenced(what)) => {
                    say_fenced_stop(&what);
                    return;
                }
                Err(e) => {
                    eprintln!("this voter cannot make its transitions durable: {e}");
                    return;
                }
            };
            // Whatever applying produced for a watch is handed to its
            // worker before this loop waits on anything: a subscriber is
            // not an event source, so nothing will wake the loop on its
            // behalf.
            let health = ClockHealth::healthy(clock(), CLOCK_UNCERTAINTY_SECONDS);
            self.pump_watches(&health);
            // A frame naming a past invocation whose cut this pass
            // reached, or whose allowance ran out (task-d145).
            self.release_fenced(transport, &clock);
            // A release this node's own execution contradicts stops it
            // here, before anything else this pass can answer a caller
            // from that execution (task-d06).
            if let Some(mismatch) = self.settle_from_records() {
                say_diverged(&self.divergence(&mismatch));
                return;
            }
            // The same, found the other way round: a release that came
            // after this node had already answered from its record, and
            // says something else (task-d12). The caller was already told
            // the wrong thing; nothing more is.
            if let Some(mismatch) = self.answered_otherwise.take() {
                say_diverged(&self.divergence(&mismatch));
                return;
            }
            // A command pulled from a peer's executed history that this
            // voter executed otherwise than that peer (task-d08).
            if let Some(mismatch) = self.caught_up_otherwise.take() {
                say_diverged(&self.divergence(&mismatch));
                return;
            }
            // Two decisions of one command, found at a Sync or in this
            // voter's own selection (task-d14).
            if let Some(cycle) = self.cycle_halt.take() {
                say_recovery_cycle(&cycle);
                return;
            }
            if let Some(command) = self.admission_halt.take() {
                say_two_decisions(&short_hex(&command));
                return;
            }
            // A submission a destination could not take is offered
            // again here, on the collector's schedule and within a
            // per-turn budget. It goes after the voter's own turn and
            // before the loop waits. No socket wakes this loop on a
            // re-offer's behalf, and a domain that has gone quiet is
            // exactly when the destination that was busy is free again,
            // so the collector's next due re-offer is registered as a
            // deadline (`Reoffers`) and the loop wakes for it.
            self.reoffer(transport);
            // A link that went down is dialled again, and one that came
            // back lets what was waiting for it go (task-d03).
            if self.redial_due(started) {
                self.redial(transport);
            }
            // Two planes and one voter. The peer plane is polled first:
            // a vote, an adoption or a recovery summary from a peer is
            // the work that lets a caller's request finish, and a
            // frontend under load must not be able to hold it up.
            //
            // Which plane an event arrived on is not a detail: a
            // connection identity is unique within its own transport and
            // nowhere else, so an api connection and a peer connection
            // can share a number. Handling them through one arm would
            // let a caller's closing stream look like a voter's.
            // Work due at a time rather than on an event. Last in the
            // order, so it never holds up a frame that is already here;
            // when it fires the loop simply takes another turn, which is
            // where the component whose deadline it was does its work.
            let wake = self.next_deadline();
            let sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(
                wake.unwrap_or_else(std::time::Instant::now),
            ));
            // A replica waiting for the content of a command it knows
            // by identity is waiting on a message no socket here will
            // deliver on its own: the peer it asked may not have been
            // able to answer -- its own proposal was not durable yet --
            // and on an idle domain nothing else will prompt a second
            // ask. So it comes back on a timer rather than waiting for
            // an event that is not coming. Every command after the one
            // it lacks is queued behind it, and so is every caller
            // whose stream this node is holding.
            let waiting_for_content = match &self.backing {
                Backing::Voting(v) => v.awaiting().is_some() || v.missing_payloads() > 0,
                Backing::Serving(_) => false,
            };
            // The peer plane goes first, and not for ever. A vote, an
            // adoption or a recovery summary is the work that lets a
            // caller's request finish, so a frontend under load must
            // not be able to hold it up -- but a biased select is a
            // priority, and a priority with nothing behind it is
            // starvation. A busy domain keeps the peer plane ready on
            // every poll, and this loop then never polls the caller's
            // plane at all: measured on a three-voter domain, one
            // voter served 4560 api events and then not one more while
            // its peer arm took another 80000, so every caller bound
            // to that frontend waited out its deadline against a node
            // that was working perfectly.
            //
            // So the bias is a budget. After `PEER_BEFORE_API`
            // consecutive peer events the caller's plane is polled
            // first for one turn, which is enough to guarantee it a
            // share without giving up the ordering that makes the
            // domain progress.
            let api_first = poll_api_first(self.peer_streak);
            // No event is waiting and the voter has no more to do: the
            // burst is over, and what it held for the runtime goes in one
            // hand-off before the loop waits or flushes (task-d115, lever
            // 8). A follower's turn has about one such gap. A leader's
            // has several: before and after its flush, after each burst
            // of votes and after each commit's results (#256 review).
            self.hand_off_before_waiting(hold, progressed, transport);
            let owes_flush = matches!(&self.backing, Backing::Voting(v) if v.owes_flush());
            let materialized = self.materialized.clone();
            // Watches left owed output by a pass that stopped short, and
            // what wakes the loop when a watch's worker has room for more
            // or lost its stream (#312 finding 2).
            let watch_backlog = self.frontend.watches.backlog();
            let watch_wake = self.frontend.watches.wake();
            // Waiting from here: the select below returns at once when
            // there is work, and otherwise this is the loop's idle time.
            self.pacing.wait();
            let arrived = if api_first {
                tokio::select! {
                    biased;
                    // Voter work that is still outstanding pre-empts
                    // waiting on anything. This branch is taken only
                    // when the last turn actually did something, so a
                    // voter that cannot progress waits rather than
                    // spins.
                    () = std::future::ready(()), if progressed => continue,
                    // A projection commit has finished: what waited on it
                    // -- a group's results and watch events -- goes out,
                    // and the materializer gets the next (task-d52).
                    () = notified(materialized.as_deref()) => {
                        self.pacing.woke();
                        if self.stops_on_settle(transport) {
                            return;
                        }
                        continue;
                    }
                    () = tokio::time::sleep(PAYLOAD_RETRY), if waiting_for_content => continue,
                    event = transport.next_event() => event.map(Arrived::Api),
                    peer = next_peer_event(self.plane.as_mut()) => peer.map(Arrived::Peer),
                    // No event is ready: what the events so far queued is
                    // lowered as one group before the loop waits (task-d47).
                    () = std::future::ready(()), if owes_flush => {
                        // Work, not waiting: it is counted as busy.
                        self.pacing.woke();
                        if self.stops_on_flush(transport, Flush::Idle) {
                            return;
                        }
                        continue;
                    }
                    Some(done) = self.dials.join_next_with_id(), if !self.dials.is_empty() => {
                        self.dialled(done);
                        continue;
                    }
                    (i, done) = next_attempt(&mut self.renewals) => {
                        self.attempted(transport, i, done);
                        continue;
                    }
                    Some(()) = next_signal(operator.as_mut()) => {
                        self.requested();
                        continue;
                    }
                    Some(request) = next_admin(self.admin.as_mut()) => {
                        self.on_admin(transport, request);
                        continue;
                    }
                    // Output a watch is owed, after every event that is
                    // waiting: a pass that stopped short or selected some
                    // goes again, and so does one a watch's worker woke
                    // (#312 finding 2).
                    () = std::future::ready(()), if watch_backlog => continue,
                    () = watch_wake.notified() => continue,
                    () = sleep, if wake.is_some() => continue,
                }
            } else {
                tokio::select! {
                    biased;
                    () = std::future::ready(()), if progressed => continue,
                    // A projection commit has finished: what waited on it
                    // -- a group's results and watch events -- goes out,
                    // and the materializer gets the next (task-d52).
                    () = notified(materialized.as_deref()) => {
                        self.pacing.woke();
                        if self.stops_on_settle(transport) {
                            return;
                        }
                        continue;
                    }
                    () = tokio::time::sleep(PAYLOAD_RETRY), if waiting_for_content => continue,
                    peer = next_peer_event(self.plane.as_mut()) => peer.map(Arrived::Peer),
                    event = transport.next_event() => event.map(Arrived::Api),
                    () = std::future::ready(()), if owes_flush => {
                        // Work, not waiting: it is counted as busy.
                        self.pacing.woke();
                        if self.stops_on_flush(transport, Flush::Idle) {
                            return;
                        }
                        continue;
                    }
                    Some(done) = self.dials.join_next_with_id(), if !self.dials.is_empty() => {
                        self.dialled(done);
                        continue;
                    }
                    (i, done) = next_attempt(&mut self.renewals) => {
                        self.attempted(transport, i, done);
                        continue;
                    }
                    Some(()) = next_signal(operator.as_mut()) => {
                        self.requested();
                        continue;
                    }
                    Some(request) = next_admin(self.admin.as_mut()) => {
                        self.on_admin(transport, request);
                        continue;
                    }
                    // Output a watch is owed, after every event that is
                    // waiting: a pass that stopped short or selected some
                    // goes again, and so does one a watch's worker woke
                    // (#312 finding 2).
                    () = std::future::ready(()), if watch_backlog => continue,
                    () = watch_wake.notified() => continue,
                    () = sleep, if wake.is_some() => continue,
                }
            };
            self.pacing.woke();
            // The event, and those ready behind it: a burst is one pass, not
            // a pass an event (`DRAIN_EVENTS`).
            let began = std::time::Instant::now();
            let mut arrived = arrived;
            let mut taken = 0;
            loop {
                // An endpoint is gone.
                let Some(event) = arrived else { return };
                self.since_flush = self.since_flush.saturating_add(1);
                match event {
                    Arrived::Api(event) => {
                        self.peer_streak = 0;
                        self.since_flush_api = self.since_flush_api.saturating_add(1);
                        self.on_transport(transport, event, &clock);
                    }
                    Arrived::Peer(event) => {
                        self.peer_streak = self.peer_streak.saturating_add(1);
                        self.on_peer_plane(transport, event);
                    }
                }
                taken += 1;
                if !self.goes_on(taken, began.elapsed()) {
                    break;
                }
                let peer_ready = self.plane.as_ref().is_some_and(|p| p.transport.has_event());
                let api_first = poll_api_first(self.peer_streak);
                arrived = if transport.has_event() && (api_first || !peer_ready) {
                    transport.next_event().await.map(Arrived::Api)
                } else if peer_ready {
                    next_peer_event(self.plane.as_mut())
                        .await
                        .map(Arrived::Peer)
                } else {
                    break;
                };
            }
        }
    }

    /// Whether a pass that has handled `taken` events over `spent` handles
    /// another that is ready.
    fn goes_on(&self, taken: u32, spent: std::time::Duration) -> bool {
        drains_on(taken, self.flush_due(), spent) && !self.owes_a_check()
    }

    /// Whether what an event left has to be looked at before the next one
    /// is handled: a reason to stop, or a release this node's own record is
    /// still to be compared with (task-d06). The top of the pass looks at
    /// each, and answers nothing more where one stops the node, so a pass
    /// takes no further event past one ([`drains_on`]).
    fn owes_a_check(&self) -> bool {
        self.stopping.is_some()
            || self.answered_otherwise.is_some()
            || self.admission_halt.is_some()
            || self.cycle_halt.is_some()
            || self.caught_up_otherwise.is_some()
            || self.machine_halted()
            || self
                .frontend
                .frontend
                .dispatcher()
                .collector()
                .any_half_established()
    }

    /// Whether the last event halted the protocol machine. The turn reads why
    /// it did and stops the node ([`Domain::turn`]), so it comes next.
    fn machine_halted(&self) -> bool {
        let Backing::Voting(voter) = &self.backing else {
            return false;
        };
        let machine = voter.node().machine();
        machine.halted().is_some()
            || machine.recovery_cycle().is_some()
            || machine.catch_up_divergence().is_some()
    }

    /// Whether [`Domain::redial`] has anything to look at this pass
    /// (task-d115): it used to run on every pass, and a busy leader's
    /// loop takes some sixty a turn.
    ///
    /// Dials that have ended are taken here, on every pass, and not only
    /// by the loop's select: that arm is polled after the voter's own work
    /// and after both planes' sockets, so on a busy domain it may never be
    /// reached, and a dial whose end is never taken leaves its voter in
    /// flight -- never dialled again. One that ended is a change
    /// ([`Domain::dialled`] marks it).
    fn redial_due(&mut self, now: std::time::Instant) -> bool {
        while let Some(done) = self.dials.try_join_next_with_id() {
            self.dialled(done);
        }
        let due = [
            self.plane.as_ref().and_then(|p| p.redial.next_deadline()),
            self.links.redial.next_deadline(),
        ]
        .into_iter()
        .flatten()
        .min();
        redial_now(self.links_moved, due, self.links_checked, now)
    }

    /// Hand the runtime what the loop held since its last hand-off, at
    /// once (task-d115, lever 8): the wake-ups of the lane senders its
    /// sends queued frames for, and the callers it answered.
    ///
    /// One hand-off is one wake-up of a parked worker, however many
    /// lanes and answers it carries: the answers go to one task that
    /// writes every answer of every hand-off ([`drive_answers`],
    /// task-d129), where they used to go in a task that started one task
    /// an answer. Each answer is still written on its own, so a slow
    /// reader holds up no other caller and not the voter's next turn.
    /// Whether it carried anything.
    fn hand_off(&mut self) -> bool {
        let woken = coord_transport::WakeHold::release_this_thread();
        self.answering_since = None;
        if self.answering.is_empty() {
            return woken > 0;
        }
        let answers = std::mem::take(&mut self.answering);
        let writer = self.answer_writer.get_or_insert_with(|| {
            let (writer, answers) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(drive_answers(answers));
            writer
        });
        if let Err(tokio::sync::mpsc::error::SendError(answers)) = writer.send(answers) {
            // The writer is gone, which only its task's end does: these
            // go as they did before task-d129, and the next hand-off
            // starts a writer again.
            self.answer_writer = None;
            tokio::spawn(async move {
                for (responder, frame) in answers {
                    tokio::spawn(async move {
                        let _ = responder.respond(frame).await;
                    });
                }
            });
        }
        true
    }

    /// [`Domain::hand_off`], counted under `cause` when it carried
    /// anything (#256 review).
    fn hand_off_for(&mut self, cause: coord_daemon::metrics::HandOff) {
        if self.hand_off() {
            self.hand_offs.count(cause);
        }
    }

    /// Answer a caller from inside a pass (#312 finding 2): the answer
    /// joins those the loop hands to the runtime, and is written at the
    /// next hand-off by the task that writes every handed-off answer
    /// ([`drive_answers`]), as a released result is. That task polls each
    /// answer on its own, so one waiting for room holds up no other.
    ///
    /// It used to be written inline when it could go at once. One that
    /// had to wait for room under the budgets or on the stream's flow
    /// control held the pass for up to the responder's deadline, and the
    /// wait for room had no deadline at all.
    fn respond_from_pass(&mut self, responder: Responder, frame: Vec<u8>) {
        self.answering_since
            .get_or_insert_with(std::time::Instant::now);
        self.answering.push((responder, frame));
    }

    /// Whether the loop holds anything for the runtime.
    fn holds_hand_off(&self, hold: &coord_transport::WakeHold) -> bool {
        hold.held_since().is_some() || !self.answering.is_empty()
    }

    /// Whether the oldest thing the loop holds for the runtime has waited
    /// [`HAND_OFF_WITHIN`] by `now`.
    fn hand_off_due(&self, hold: &coord_transport::WakeHold, now: std::time::Instant) -> bool {
        hand_off_due(hold.held_since(), self.answering_since, now)
    }

    /// The bound's hand-off, at a pass's start (task-d115, lever 8): what
    /// the loop holds goes once its oldest has waited [`HAND_OFF_WITHIN`],
    /// whatever else is waiting. On a loop that never runs out of events
    /// it is the only release. Whether it handed off.
    fn hand_off_if_due(
        &mut self,
        hold: &coord_transport::WakeHold,
        now: std::time::Instant,
    ) -> bool {
        let due = self.hand_off_due(hold, now);
        if due {
            self.hand_off_for(coord_daemon::metrics::HandOff::Bound);
        }
        due
    }

    /// The idle hand-off, just before the loop waits (task-d115, lever 8):
    /// with no event waiting on either plane and nothing more the voter
    /// can do, the burst is over, and what it held goes in one hand-off.
    /// The loop never waits with anything held, so a frame or an answer
    /// never waits on the loop's timers. Whether it handed off.
    fn hand_off_before_waiting(
        &mut self,
        hold: &coord_transport::WakeHold,
        progressed: bool,
        api: &Transport,
    ) -> bool {
        let idle = !progressed
            && self.holds_hand_off(hold)
            && !api.has_event()
            && !self.plane.as_ref().is_some_and(|p| p.transport.has_event());
        if idle {
            self.hand_off_for(coord_daemon::metrics::HandOff::Idle);
        }
        idle
    }

    /// Keep both planes' links to the other voters up (task-d03).
    ///
    /// Looks at which voters a connection is holding, starts the dials the
    /// schedule says are due, and tells the collector about a voter whose
    /// submission link has come back, so what it is owed goes on the next
    /// pass rather than at the backed-off time it had reached. Cheap when
    /// nothing is due: a look at a handful of links.
    fn redial(&mut self, api: &Transport) {
        let now = std::time::Instant::now();
        self.links_moved = false;
        self.links_checked = Some(now);
        let mut returned = Vec::new();
        let mut relinked = false;
        if let Some(plane) = &mut self.plane {
            for i in 0..plane.peers.len() {
                // A voter whose control lane came back is welcomed into
                // the ballot this node leads (task-d01): that lane is the
                // one NewLeader and Sync travel on.
                let control = plane.holds(&plane.peers[i]);
                let was = std::mem::replace(&mut plane.control_held[i], control);
                if control && !was {
                    returned.push(plane.peers[i].replica);
                }
                // Both lanes: a voter whose bulk lane alone went is not
                // held, or it would never be dialled again and payload
                // transfer to it would stay down.
                let held =
                    control && plane.holds_lane(&plane.peers[i], coord_transport::Lane::Bulk);
                if plane.redial.observe(i, held, now) == crate::redial::Change::Returned {
                    relinked = true;
                }
            }
            for i in plane.redial.due(now) {
                let peer = plane.peers[i].clone();
                // Only the lanes that are down: a bulk lane still up is
                // not dialled again because the control lane went.
                let lanes: Vec<coord_transport::Lane> =
                    [coord_transport::Lane::Control, coord_transport::Lane::Bulk]
                        .into_iter()
                        .filter(|lane| !plane.holds_lane(&peer, *lane))
                        .collect();
                plane.dialled.0 += 1;
                let dialer = plane.transport.dialer();
                let me = plane.me;
                let task = self.dials.spawn(async move {
                    let mut outcome = Dialled {
                        plane: Plane::Peer,
                        index: i,
                        reached: true,
                        error: None,
                    };
                    for lane in lanes {
                        let result = dial(
                            &dialer,
                            &peer,
                            Some(me),
                            coord_types::wire_v1::PeerRole::Voter,
                            lane,
                        )
                        .await;
                        if let Err(e) = result {
                            outcome.reached = false;
                            outcome
                                .error
                                .get_or_insert_with(|| format!("{lane:?}: {e}"));
                        }
                    }
                    outcome
                });
                self.dialling.insert(task.id(), (Plane::Peer, i));
            }
            plane.report();
        }
        let links = &mut self.links;
        for i in 0..links.peers.len() {
            let held = CollectorLinks::holds(api, &links.peers[i]);
            if links.redial.observe(i, held, now) == crate::redial::Change::Returned {
                let replica = links.peers[i].replica;
                let at = MonotonicMillis::new(
                    u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
                );
                self.frontend
                    .frontend
                    .dispatcher_mut()
                    .reachable_again(&replica, at);
            }
        }
        for i in links.redial.due(now) {
            let peer = links.peers[i].clone();
            links.dialled.0 += 1;
            let dialer = api.dialer();
            let task = self.dials.spawn(async move {
                let result = dial(
                    &dialer,
                    &peer,
                    None,
                    coord_types::wire_v1::PeerRole::Frontend,
                    coord_transport::Lane::Unary,
                )
                .await;
                Dialled {
                    plane: Plane::Collector,
                    index: i,
                    reached: result.is_ok(),
                    error: result.err().map(|e| e.to_string()),
                }
            });
            self.dialling.insert(task.id(), (Plane::Collector, i));
        }
        links.report(api);
        // A voter whose links to another voter came back, both lanes,
        // probes for executed history again (#312 finding 3): it heard
        // nothing while they were down, and may be behind with nothing
        // held to show it.
        if relinked && matches!(self.backing, Backing::Voting(_)) {
            self.catch_up.reconnected(now);
        }
        // A voter that was away when this one won its ballot never heard
        // the campaign, and is told now (task-d01).
        if let Backing::Voting(voter) = &self.backing {
            let mut out = coord_daemon::Outbound::default();
            for replica in returned {
                out.absorb(voter.welcome(replica));
            }
            if !out.is_empty() {
                let provenance = voter.provenance();
                self.carry(api, out, provenance);
            }
        }
    }

    /// An operator asked this voter to campaign (`SIGUSR1`, task-d01).
    fn requested(&mut self) {
        match self.election.as_mut() {
            Some(election) => {
                election.request();
                eprintln!("this voter was asked to campaign");
            }
            None => eprintln!("this process runs no voter to campaign"),
        }
    }

    /// A dial started by [`Domain::redial`] has ended.
    fn dialled(&mut self, done: Result<(tokio::task::Id, Dialled), tokio::task::JoinError>) {
        // A dial that ended, whichever path took it, is a change the next
        // look at the links acts on (task-d115).
        self.links_moved = true;
        let now = std::time::Instant::now();
        let (plane, index, reached, error) = match done {
            Ok((id, d)) => {
                self.dialling.remove(&id);
                (d.plane, d.index, d.reached, d.error)
            }
            // A dial task that did not finish -- aborted, or it panicked
            // -- still frees its voter's schedule, or the voter would be
            // left in flight and never dialled again.
            Err(e) => match self.dialling.remove(&e.id()) {
                Some((plane, index)) => (plane, index, false, Some(format!("{e}"))),
                None => return,
            },
        };
        let (name, held) = match plane {
            Plane::Peer => {
                let Some(p) = &mut self.plane else { return };
                p.redial.finished(index, reached, now);
                if reached {
                    p.dialled.1 += 1;
                }
                let held = p.peers.get(index).is_some_and(|peer| p.holds_both(peer));
                (p.peers.get(index).map(|peer| peer.replica), held)
            }
            Plane::Collector => {
                self.links.redial.finished(index, reached, now);
                if reached {
                    self.links.dialled.1 += 1;
                }
                // Whether it is held is known on the next pass; a failed
                // dial is said below only when the link is not up.
                (self.links.peers.get(index).map(|peer| peer.replica), false)
            }
        };
        // A voter that stays away is dialled for as long as it does, so
        // this is a condition and is said less as it goes on.
        if let (Some(error), Some(replica), false) = (error, name, held) {
            let what = match plane {
                Plane::Peer => "cannot reach a voter on the peer plane",
                Plane::Collector => "cannot reach a voter to submit to it",
            };
            if let Some(n) = self.recurring.seen(what) {
                eprintln!("{what}: voter {} {error} ({n} so far)", hex4(&replica));
            }
        }
    }

    /// Renew one of this process's leaves while it serves (task-d02).
    pub fn with_renewal(mut self, renewal: Renewing) -> Self {
        self.renewals.push(renewal);
        self
    }

    /// What renewal has done, for each leaf it is configured for.
    pub fn renewals(&self) -> Vec<RenewalReport> {
        self.renewals.iter().map(Renewing::report).collect()
    }

    /// The deadline of `principal`'s leaf, where its renewal is
    /// configured, for [`first_leaf_expired`] to race against
    /// [`Domain::run`].
    pub fn leaf_deadline(&self, principal: Principal) -> Option<tokio::sync::watch::Receiver<u64>> {
        self.renewals
            .iter()
            .find(|r| r.principal == principal)
            .map(|r| r.deadline.subscribe())
    }

    /// `principal`'s leaf reached its deadline while [`Domain::run`] was
    /// waiting inside a pass, and the run was dropped there.
    pub fn leaf_expired_while_serving(&mut self, principal: Principal) {
        for r in &mut self.renewals {
            if r.principal == principal {
                r.expire();
            }
        }
    }

    /// Act on each leaf's schedule: start the enrollment that is due, or
    /// end serving on a leaf that has expired.
    ///
    /// Returns whether a leaf has expired, which ends the loop -- the
    /// collector's as much as the node's, because a frontend whose
    /// collector cannot reach another voter is half a node. Nothing that
    /// happens afterwards -- an attempt that was in flight answering, the
    /// issuer coming back -- is looked at again: the attempts are aborted
    /// with the loop, and the process stops. A leaf is never served on
    /// past its `notAfter`, and the deadline is not something an answer
    /// can move.
    fn renew(&mut self) -> bool {
        let now = unix_millis();
        let mut expired = false;
        for r in &mut self.renewals {
            if r.expired {
                expired = true;
                continue;
            }
            match r.schedule.step(now) {
                crate::renewal::Step::Expired => {
                    r.expire();
                    expired = true;
                }
                crate::renewal::Step::Enroll => {
                    let enroller = std::sync::Arc::clone(&r.enroller);
                    let current = std::sync::Arc::clone(&r.current);
                    r.attempt
                        .spawn(async move { enroller.renew(&current).await });
                }
                crate::renewal::Step::Wait { .. } | crate::renewal::Step::InFlight { .. } => {}
            }
        }
        expired
    }

    /// The renewal attempt of `self.renewals[i]` started by
    /// [`Domain::renew`] has ended.
    ///
    /// A renewed leaf is already checked and already written where a
    /// restart reads it; here it goes into service on both planes, for
    /// the handshakes that begin from now on -- the node's leaf as what
    /// they serve and dial peers as, the collector's as what an api-class
    /// dial presents. Nothing already connected is touched: those links
    /// were authenticated under the old leaf and end where they always
    /// would, at its end, at the deadline their peers hold for it, or at
    /// the age cap, and are dialled again under the new one.
    fn attempted(
        &mut self,
        api: &Transport,
        i: usize,
        done: Result<
            Result<crate::enroll::Credential, crate::enroll::Failure>,
            tokio::task::JoinError,
        >,
    ) {
        let now = unix_millis();
        let Some(r) = self.renewals.get_mut(i) else {
            return;
        };
        if r.expired {
            return;
        }
        // An answer that lands at or past the leaf's end changes nothing:
        // the deadline is the leaf's and an answer cannot move it. The
        // renewed leaf is already on disk, so a restart comes back on it.
        if now >= r.schedule.leaf().expires_at.saturating_mul(1000) {
            r.expire();
            return;
        }
        let principal = r.principal;
        let failure = match done {
            Ok(Ok(renewed)) => {
                // Both planes present one leaf. If the peer plane refuses
                // the renewed one, the api plane goes back to the current
                // one, and the attempt fails like any other.
                let presented =
                    principal
                        .present(api, &renewed)
                        .and_then(|()| match &self.plane {
                            Some(plane) => principal
                                .present(&plane.transport, &renewed)
                                .inspect_err(|_| {
                                    if let Err(e) = principal.present(api, &r.current) {
                                        eprintln!(
                                            "{}: the api plane could not go back to the current \
                                     leaf after the peer plane refused the renewed one: {e:?}",
                                            principal.label()
                                        );
                                    }
                                }),
                            None => Ok(()),
                        });
                match presented {
                    Ok(()) => {
                        let previous = r.schedule.leaf();
                        r.schedule.renewed(renewed.leaf);
                        r.deadline
                            .send_replace(renewed.leaf.expires_at.saturating_mul(1000));
                        r.current = std::sync::Arc::new(renewed);
                        eprintln!(
                            "{} renewed expires_at={} previous={} due_at={} attempts={}",
                            principal.label(),
                            r.schedule.leaf().expires_at,
                            previous.expires_at,
                            r.schedule.due_at(),
                            r.schedule.attempts,
                        );
                        return;
                    }
                    Err(e) => format!("the renewed leaf could not be presented: {e:?}"),
                }
            }
            Ok(Err(failure)) => failure.to_string(),
            Err(e) => format!("the attempt did not finish: {e}"),
        };
        r.schedule.failed(now);
        // An issuer that stays away is retried for as long as the leaf
        // lasts, so this is a condition and is said less as it goes on.
        let what = match principal {
            Principal::Node => "renewal attempt failed",
            Principal::Collector => "collector renewal attempt failed",
        };
        if let Some(n) = self.recurring.seen(what) {
            let retry = r.schedule.wake_at(now).saturating_sub(now) / 1000;
            let left = r.schedule.leaf().expires_at.saturating_sub(now / 1000);
            eprintln!(
                "{what}: {failure} ({n} so far); next in {retry}s, the leaf expires in {left}s"
            );
        }
    }

    /// End sessions for operators from this node's leader (task-d157).
    pub fn with_retirements(mut self, retirements: crate::retire::Retirements) -> Self {
        self.retirements = Some(retirements);
        self
    }

    /// Schedule lease and private-TTL expiry from this node's leader.
    pub fn with_expiry(mut self, expiry: crate::leases::Expiry) -> Self {
        self.expiry = Some(expiry);
        self
    }

    /// The earliest deadline any component of this domain has
    /// registered: when the loop has to take a turn even if nothing
    /// arrives (see [`Deadline`]).
    ///
    /// Expiry counts only where this replica leads, because only then
    /// does a turn run it; a follower's driver has nothing due. Held
    /// evidence counts on any voter, since every voter's turn applies
    /// the hold. The collector's re-offers count on every domain, a
    /// frontend-only one included, since every pass of the loop makes
    /// the re-offers that are due. Further components are folded into
    /// the same minimum.
    pub fn next_deadline(&self) -> Option<std::time::Instant> {
        let (expiry, parked) = match &self.backing {
            Backing::Voting(voter) => (
                self.expiry
                    .as_ref()
                    .filter(|_| voter.leads())
                    .and_then(Deadline::next_deadline),
                [
                    Deadline::next_deadline(&self.parked),
                    self.unreturned.next_due(),
                ]
                .into_iter()
                .flatten()
                .min(),
            ),
            Backing::Serving(_) => (None, None),
        };
        let reoffer = Reoffers {
            dispatcher: self.frontend.frontend.dispatcher(),
            started: self.started,
        }
        .next_deadline();
        // A voter whose link is down is dialled again on a schedule, and
        // nothing arrives to say the schedule has come due.
        let redial = self
            .plane
            .as_ref()
            .and_then(|p| p.redial.next_deadline())
            .into_iter()
            .chain(self.links.redial.next_deadline())
            .min();
        // The leaf turns due, an attempt is retried, or the leaf expires
        // -- all on a quiet domain as much as a busy one (task-d02).
        let now = unix_millis();
        let renewal = self
            .renewals
            .iter()
            .filter(|r| !r.expired)
            .map(|r| {
                std::time::Instant::now()
                    + std::time::Duration::from_millis(r.schedule.wake_at(now).saturating_sub(now))
            })
            .min();
        // A voter without a leader campaigns when its patience runs out,
        // and nothing arrives to say it has.
        let election = self
            .election
            .as_ref()
            .and_then(crate::election::Election::next_deadline);
        // A leader re-sends on its interval whether or not anything
        // arrives: the voter it is re-sending to is the one not sending.
        let resend = match &self.backing {
            Backing::Voting(voter) if voter.leads() => self.resent.map(|at| at + RESEND_INTERVAL),
            _ => None,
        };
        // A follower holding work it does not execute asks a peer once
        // its frontier has been still for a while, and again if nobody
        // answers; on an idle domain nothing else would wake it to
        // (task-d08).
        let catch_up = match &self.backing {
            Backing::Voting(voter) if !voter.leads() => self.catch_up.next_deadline(),
            _ => None,
        };
        // A campaign asks again for the report pages it lacks on the same
        // interval, and a lost page or answer leaves nothing to arrive
        // (task-d28, Codex review).
        let pages = match &self.backing {
            Backing::Voting(voter) if voter.node().machine().campaigning() => {
                self.pages_asked.map(|at| at + RESEND_INTERVAL)
            }
            _ => None,
        };
        // A snapshot is due on its interval, and an idle domain is the
        // one whose counters an operator is asking about (task-d45).
        let report = self.pacing.due.filter(|_| self.pacing.every.is_some());
        // A read whose leader has not answered is ordered at its deadline
        // (task-d50), and nothing arrives to say the deadline has passed.
        let read = self
            .frontend
            .frontend
            .dispatcher()
            .next_read_deadline()
            .map(|at| self.started + std::time::Duration::from_millis(at.get()));
        // A disclosure the gate holds is answered `Pending` at its
        // deadline, and nothing arrives to say it has passed (task-d93).
        let held = self
            .frontend
            .frontend
            .next_hold_deadline()
            .map(|at| self.started + std::time::Duration::from_millis(at.get()));
        // A voter asks its leader for freshness on its period, and on an
        // idle domain nothing else arrives to say the period has run
        // (#320).
        let freshness = self
            .election
            .as_ref()
            .and_then(|_| self.recency.next_ask_at());
        // A frame held for a cut is handled once the allowance from its
        // arrival has run, and nothing arrives to say it has (task-d145).
        let fenced = self.fenced_deadline();
        // A held read's round starts once the round out is
        // `ROUND_SPACING_MILLIS` old, and on an idle domain nothing else
        // arrives to start it.
        let read_round = match &self.backing {
            Backing::Voting(voter) => voter
                .next_read_round_at()
                .map(|at| self.started + std::time::Duration::from_millis(at.get())),
            Backing::Serving(_) => None,
        };
        // A working projection commit is made durable within its bound
        // on an idle domain too, and nothing arrives to say it is due
        // (task-j06).
        let durable_projection = self
            .durable_projection
            .as_ref()
            .filter(|_| self.backing.applier().store().projection_volatile())
            .map(|turns| turns.next);
        // A held projection commit goes out at its bound on a quiet
        // domain too, and nothing arrives to say it is due (task-d86).
        let held_commit = self.backing.applier().store().projection_commit_due();
        // Executions whose append is held for a larger one are journaled at
        // its bound: the flush after the wake takes them.
        let held_append = self.backing.applier().store().append_due();
        // An operator waiting for a session's end is answered from what
        // the store shows next, or told that nothing was confirmed.
        let retirements = self
            .retirements
            .as_ref()
            .and_then(crate::retire::Retirements::next_deadline);
        [
            expiry,
            retirements,
            parked,
            reoffer,
            redial,
            renewal,
            election,
            resend,
            catch_up,
            pages,
            report,
            read,
            held,
            read_round,
            freshness,
            fenced,
            durable_projection,
            held_commit,
            held_append,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Authority epochs proposed, expiry candidates proposed, and leases
    /// currently armed.
    pub fn expiries(&self) -> (u64, u64, usize) {
        self.expiry
            .as_ref()
            .map_or((0, 0, 0), |e| (e.done.0, e.done.1, e.armed()))
    }

    /// Whether the voter flushes before it takes another event
    /// ([`flush_due`]). A node that doesn't vote never does.
    fn flush_due(&self) -> bool {
        match &self.backing {
            Backing::Voting(voter) => flush_due(
                voter.queued(),
                voter.appending(),
                voter.owes_flush(),
                self.since_flush,
            ),
            Backing::Serving(_) => false,
        }
    }

    /// Batches the voter's rounds left queued for a flush (task-d47).
    fn queued(&self) -> usize {
        match &self.backing {
            Backing::Voting(voter) => voter.queued(),
            Backing::Serving(_) => 0,
        }
    }

    /// Lower what the voter's rounds left queued as one group and send
    /// what that released (task-d47). Returns whether the voter must
    /// stop: it cannot make its transitions durable, or it is fenced.
    fn stops_on_flush(&mut self, api: &Transport, cause: Flush) -> bool {
        let taken = u64::from(self.since_flush);
        let from_api = u64::from(self.since_flush_api);
        self.flushes.count(from_api, taken.saturating_sub(from_api));
        self.since_flush = 0;
        self.since_flush_api = 0;
        let Backing::Voting(voter) = &mut self.backing else {
            return false;
        };
        match cause {
            Flush::Idle => self.flush_causes.idle += 1,
            Flush::Events => self.flush_causes.events += 1,
            Flush::Queued => self.flush_causes.queued += 1,
        }
        if voter.appending() {
            self.flush_causes.appending += 1;
        }
        // What the journal append released goes out before the execution
        // group's projection commit, and the group's results after it.
        let journaled = voter.flush();
        if self.stops_on(api, journaled) {
            return true;
        }
        let Backing::Voting(voter) = &mut self.backing else {
            unreachable!("checked above");
        };
        let finished = voter.finish();
        self.stops_on(api, finished)
    }

    /// Take back what the voter's materializer committed and send what
    /// that released (task-d52). Returns whether the voter must stop.
    fn stops_on_settle(&mut self, api: &Transport) -> bool {
        let Backing::Voting(voter) = &mut self.backing else {
            return false;
        };
        let settled = voter.settle();
        self.stops_on(api, settled)
    }

    /// Send one step of a flush's output, or report why the voter stops.
    fn stops_on(
        &mut self,
        api: &Transport,
        step: Result<coord_daemon::Outbound, DriveError>,
    ) -> bool {
        let now = self.now_millis();
        let Backing::Voting(voter) = &mut self.backing else {
            return false;
        };
        match step {
            Ok(mut out) => {
                // A flush or a materialization may be what a held read
                // waited for (task-d50).
                out.absorb(voter.pump_reads(now));
                let provenance = voter.provenance();
                self.frontend.follow(
                    voter.node().machine().active(),
                    voter.node().answer_on_release(),
                    voter.node().batched_round(),
                );
                self.carry(api, out, provenance);
                // And what a disclosure the gate held waited for: the
                // projection may now show its caller's session
                // (task-d93).
                self.release_held();
                false
            }
            Err(DriveError::Fenced(what)) => {
                say_fenced_stop(&what);
                true
            }
            Err(e) => {
                eprintln!("this voter cannot make its transitions durable: {e}");
                true
            }
        }
    }

    /// Give the voter its turn: the local submissions it is owed, then
    /// whatever applying those produced.
    ///
    /// Returns whether anything happened, which is what tells the loop
    /// to come back rather than wait.
    async fn turn(&mut self, api: &Transport) -> Result<bool, DriveError> {
        self.maintain();
        // Reads whose leader did not answer in time are ordered instead
        // (task-d50), on a serving node as on a voting one.
        let now = self.now_millis();
        let expired = self.frontend.frontend.dispatcher_mut().expire_reads(now);
        self.read_orders.extend(expired);
        self.send_read_orders(api);
        self.close_unbound(api);
        // A held disclosure whose session the projection now shows, or
        // whose hold has run out (task-d93).
        self.release_held();
        let Backing::Voting(voter) = &mut self.backing else {
            return Ok(false);
        };
        let (mut out, refused) = voter.serve_local(self.budgets.local_per_turn)?;
        // A projection commit held past its bound, or asked for, goes out
        // now (task-d86): the hand-off is what lends it.
        if voter
            .node()
            .applier()
            .store()
            .projection_commit_due()
            .is_some_and(|due| due <= std::time::Instant::now())
        {
            out.absorb(voter.settle()?);
        }
        // Leadership (task-d01): campaign when this voter has had no
        // leader for its patience, or an operator asked, and follow
        // whatever ballot the machine has moved to by any path.
        if let Some(election) = self.election.as_mut() {
            let now = std::time::Instant::now();
            let (led, majority) = led_and_majority(election, voter, self.plane.as_ref(), now);
            let campaigning = voter.node().machine().campaigning();
            if let Some(why) =
                election.observe(led, majority, campaigning, std::time::Instant::now())
                && let Some((campaigned, o)) = voter.campaign()?
            {
                let why = match why {
                    crate::election::Why::Leaderless => "no leader",
                    crate::election::Why::Requested => "asked to",
                };
                eprintln!(
                    "this voter campaigns for ballot {} ({why})",
                    campaigned.number
                );
                out.absorb(o);
            }
        }
        out.absorb(voter.follow_machine()?);
        // The catch-up reserve runs by this voter's clock, reported to or
        // not (task-d172).
        let at = std::time::Instant::now();
        voter.tick_reserve(at);
        log_reserve(voter, at);
        if self
            .replace_said
            .is_none_or(|said| at.saturating_duration_since(said) >= REPLACE_EVERY)
            // Look for a mark before building a whole reading each turn
            // (#479 review); the reading checks the ballot.
            && voter.reserve().is_some_and(|r| !r.replace().is_empty())
            && let Some(reading) = voter.catch_up_reading(at)
            && !reading.replace.is_empty()
        {
            for line in replace_lines(&reading, at) {
                println!("coordd: {line}");
            }
            self.replace_said = Some(at);
        }
        // Freshness (#320): stamp what the committed projection has
        // reached, and ask the leader of the ballot this voter follows
        // again when an ask is due.
        if self.election.is_some() {
            let at = std::time::Instant::now();
            reach_projected(&mut self.recency, voter.node_mut().applier_mut(), at);
            let ballot = voter.node().machine().promised();
            if self.recency.due(at, ballot) {
                let ask = self.recency.ask(at, ballot.leader, ballot);
                let sent =
                    match coord_collector::freshness_frame(&coord_collector::FreshnessAskV1 {
                        ballot,
                        ask,
                    }) {
                        // This voter's own ballot: asked here, if it leads it.
                        // A candidate has nobody to ask yet.
                        Ok(bytes) if ballot.leader == voter.provenance().from() => {
                            match one_frame(&bytes) {
                                Ok(frame) if voter.leads() => {
                                    out.absorb(voter.on_freshness_ask(
                                        &frame,
                                        coord_daemon::voter::Origin::Local,
                                        now,
                                    ));
                                    true
                                }
                                _ => false,
                            }
                        }
                        // Over the link to its leader, as a read goes,
                        // with how far this voter has executed where the
                        // leader reads it (task-d172): the leader keeps a
                        // catch-up reserve from these.
                        Ok(bytes) => self
                            .frontend
                            .membership
                            .voter_incarnation(&ballot.leader)
                            .is_some_and(|incarnation| {
                                let domain = self.frontend.membership.domain();
                                let target = [(ballot.leader, incarnation)];
                                let sent =
                                    fanout::PeerFanOut::fan_out(api, &target, domain, &bytes)
                                        .iter()
                                        .all(Result::is_ok);
                                if api.grants(
                                    ballot.leader,
                                    incarnation,
                                    coord_transport::Lane::Unary,
                                    coord_types::wire_v1::CAPABILITY_FRESHNESS_PROGRESS,
                                ) && let Ok(progress) =
                                    coord_collector::progress_frame(&coord_collector::ProgressV1 {
                                        replica: voter.provenance().from(),
                                        ballot,
                                        executed: voter.node().machine().executed_through(),
                                    })
                                {
                                    // Best effort: a report lost here is
                                    // sent again on the next ask.
                                    let _ = fanout::PeerFanOut::fan_out(
                                        api, &target, domain, &progress,
                                    );
                                }
                                sent
                            }),
                        Err(_) => false,
                    };
                if !sent {
                    self.recency.unsent(ask);
                }
            }
            self.recency.say(at);
        }
        // Lowering in groups, commands are applied when the loop flushes,
        // with whatever else became executable by then (task-d47).
        if !voter.node().lowers_in_groups() {
            out.absorb(voter.execute()?);
        }
        // A command whose identity this replica learned from evidence
        // and whose content nobody sent it. Execution stops at it
        // rather than going past it, so what unblocks the domain is
        // asking the leader for the payload; the request carries no
        // durable prerequisite and goes out at once.
        //
        // Asked on an interval rather than on every turn: the request
        // has no durable prerequisite and goes out at once, so one is
        // enough until the answer comes, and a busy domain must not
        // turn one missing payload into a request per event.
        let missing = voter.missing_payloads();
        if voter.awaiting().is_some() || missing > 0 {
            let now = std::time::Instant::now();
            // One ask outstanding at a time, and the next one goes the
            // moment the last was answered. The interval is the floor
            // for an ask nobody answered, not the rate a replica catches
            // up at: an ask is bounded at `MAX_PAYLOAD_TRANSFER`
            // commands, so an interval alone would cap catching up at
            // that many per interval -- and a replica behind by more
            // than the domain produces in an interval would never close
            // the gap, however long it ran.
            //
            // What says the last ask was answered is the count of
            // answers to it -- the machine counts an answer only when it
            // names a command the outstanding ask named, and once -- not
            // the count of what is still missing. The
            // missing count moves for two reasons -- a payload arrived,
            // or a command arrived by identity -- and under load the
            // second happens on nearly every turn, so a replica pacing
            // itself by it asks continuously. That is not a wasted
            // message: an ask is answered with up to
            // `MAX_PAYLOAD_TRANSFER` payload frames on the bulk lane,
            // so asking on every turn fills that lane with answers to
            // asks already superseded, the lane drops them, and the
            // replica falls further behind for having asked -- the same
            // loop `MAX_PAYLOAD_TRANSFER` exists to prevent, one lane
            // over.
            let answered = voter.payloads_answered();
            let want = payload_batch_size(missing);
            if voter.payload_asks() != self.payload_asks_seen {
                self.payload_asks_seen = voter.payload_asks();
                self.asked = Some((now, answered, want));
            }
            if ask_for_payloads_now(self.asked, answered, now) {
                self.asked = Some((now, answered, want));
                out.absorb(voter.request_payloads()?);
                self.payload_asks_seen = voter.payload_asks();
            }
        } else {
            self.asked = None;
        }
        // A proposal a voter never received -- not linked yet, refused by
        // a full lane, or ahead of its Sync -- is sent again by the
        // leader, paced, until the voter has voted on it (task-d07). A voter
        // of a frame ballot says again what it is owed an answer to, whatever
        // its role (TIP-0003).
        if voter.node().resends() {
            let now = std::time::Instant::now();
            if self
                .resent
                .is_none_or(|at| now.duration_since(at) >= RESEND_INTERVAL)
            {
                self.resent = Some(now);
                let sends = voter.resend_proposals();
                let took = now.elapsed();
                self.resend_time.0 += took;
                self.resend_time.1 = self.resend_time.1.max(took);
                out.absorb(sends?);
            }
        } else {
            self.resent = None;
        }
        // What this voter supports, said to every peer, and what it holds,
        // said to its leader, once at start; a link that comes up later
        // is told again (task-d99). Then a leader re-sends the prepares
        // and the activations its voters have not answered, paced: a
        // voter that never answers costs one message a second.
        if !self.features_started {
            self.features_started = true;
            out.absorb(voter.feature_start()?);
        }
        if voter.leads() {
            let now = std::time::Instant::now();
            if self
                .features_resent
                .is_none_or(|at| now.duration_since(at) >= FEATURE_RESEND_INTERVAL)
            {
                self.features_resent = Some(now);
                out.absorb(voter.resend_features()?);
            }
        } else {
            self.features_resent = None;
        }
        // A report page is published once, on a lane that drops when
        // full: a campaign asks the voters that promised it for the pages
        // that have not arrived, paced like the re-send (task-d28).
        if voter.node().machine().campaigning() {
            let now = std::time::Instant::now();
            // A campaign about to give up as `Behind` waits for the
            // reports it hasn't read, asking again below, for the base
            // election timeout before jitter and backoff (task-d120): it
            // is then given up if a selection from every report in hand
            // is still refused. Woken on the asks' interval.
            match (voter.node().machine().report_wait(), self.report_wait) {
                (Some((ballot, _)), Some((waiting, since))) if waiting == ballot => {
                    if now.duration_since(since) >= crate::election::PATIENCE {
                        self.report_wait = None;
                        out.absorb(voter.end_report_wait()?);
                    }
                }
                (Some((ballot, _)), _) => self.report_wait = Some((ballot, now)),
                (None, _) => self.report_wait = None,
            }
            if self
                .pages_asked
                .is_none_or(|at| now.duration_since(at) >= RESEND_INTERVAL)
            {
                self.pages_asked = Some(now);
                out.absorb(voter.request_report_pages()?);
            }
        } else {
            self.pages_asked = None;
            self.report_wait = None;
        }
        // A voter that holds work it does not execute, and has not moved
        // for a while, asks a peer for the commands it executed after
        // this voter's frontier: the leader first, then the others
        // (task-d08). One page at a time; a full one is followed by the
        // next ask as soon as it is executed, by the machine itself.
        out.absorb(voter.catch_up(&mut self.catch_up, std::time::Instant::now())?);
        let (pages, pulled) = voter.node().machine().catch_up_counts();
        if pages > self.catch_up_said {
            if self.catch_up_said == 0 || pages % 64 == 0 {
                eprintln!(
                    "this voter is catching up from a peer's executed history: \
                     {pages} page(s), {pulled} command(s) so far, executed through {}",
                    voter.node().machine().executed_through()
                );
            }
            self.catch_up_said = pages;
        }
        // How its asks and pages went, by path, when that changed and at
        // most once every `CATCH_UP_PATHS_EVERY` (task-d106 step 0): the
        // paths that stop a catch-up are otherwise silent.
        // The clock first, then the counts as values: the line is
        // formatted only when it is said (#213 review).
        {
            let now = std::time::Instant::now();
            let said = self.catch_up_paths_said;
            if said.is_none_or(|(at, _)| now.duration_since(at) >= CATCH_UP_PATHS_EVERY) {
                let counts = CatchUpCounts::of(voter.node(), self.catch_up.asks);
                if said.is_none_or(|(_, last)| last != counts) {
                    eprintln!("{}", counts.text());
                    self.catch_up_paths_said = Some((now, counts));
                }
            }
        }
        // Expiry is the leader's to schedule, and every candidate it
        // produces is conditional: nothing here decides that a key
        // goes, only that the cluster should be asked.
        if voter.leads()
            && let Some(expiry) = self.expiry.as_mut()
        {
            // A leader that has proposed nothing in its ballot answers no
            // freshness ask, so it takes lease authority again: that
            // epoch is its first proposal (#320).
            if voter.leads_with_nothing_proposed() {
                expiry.renew();
            }
            let applied = voter.node().executed;
            let frames = expiry.due(voter.node().applier().store(), applied);
            for frame in frames {
                out.absorb(voter.propose_service(&frame)?);
            }
        }
        // A session an operator asked to end is ordered the same way, and
        // the operator is answered once this store shows it.
        if let Some(retirements) = self.retirements.as_mut() {
            if voter.leads() {
                let frames = {
                    let store = voter.node().applier().store();
                    retirements.due(std::time::Instant::now(), |session| {
                        crate::retire::standing(store, session)
                    })
                };
                for frame in frames {
                    out.absorb(voter.propose_service(&frame)?);
                }
            } else {
                retirements.stand_down();
            }
        }
        let provenance = voter.provenance();
        self.frontend.follow(
            voter.node().machine().active(),
            voter.node().answer_on_release(),
            voter.node().batched_round(),
        );
        // Work queued under a ballot this voter has left can no longer be
        // made durable, and the store refuses it rather than holding it.
        // So is work stamped under a ballot below its promise, after a
        // promise that did not become durable took the voter back.
        let fenced = voter.fenced + voter.node().fenced;
        if fenced > self.fenced_said {
            eprintln!(
                "this voter refused {} transition(s) under a ballot below its promise: \
                 definitely not committed",
                fenced - self.fenced_said
            );
            self.fenced_said = fenced;
        }
        // A floor boundary refused is said with its reason, and a promise
        // or an activation with where the floor stands (task-d27).
        if let Some(floor) = voter.node().floor()
            && floor.counts != self.floor_said
        {
            let counts = floor.counts;
            if counts.refused > self.floor_said.refused
                && let Some(refusal) = floor.last_refusal()
            {
                eprintln!("this voter refused a floor boundary: {refusal}");
            }
            if counts.promised > self.floor_said.promised
                || counts.activated > self.floor_said.activated
            {
                eprintln!(
                    "floor promised={} activated={} heard={} rejected={}",
                    floor.promised().map_or(0, |p| p.get()),
                    floor
                        .activated()
                        .map_or(0, |a| a.boundary.execution_position.get()),
                    counts.heard,
                    counts.rejected,
                );
            }
            self.floor_said = counts;
        }
        if voter.node().by_frame() != self.by_frame_said {
            self.by_frame_said = !self.by_frame_said;
            eprintln!(
                "this voter decides by {} from ballot {}, executed through {}",
                if self.by_frame_said {
                    "frame"
                } else {
                    "command"
                },
                voter.ballot().number,
                voter.node().machine().executed_through()
            );
        }
        let role = (voter.ballot(), voter.leads());
        if self.role_said != Some(role) {
            self.role_said = Some(role);
            let (ballot, leads) = role;
            if leads {
                eprintln!("this voter leads ballot {}", ballot.number);
            } else if ballot.leader == provenance.from() {
                eprintln!("this voter is a candidate for ballot {}", ballot.number);
            } else {
                eprintln!(
                    "this voter follows ballot {} led by {}",
                    ballot.number,
                    hex4(&ballot.leader)
                );
            }
        }
        let did = !refused.is_empty() || !out.is_empty();
        // A refusal at the voter's door is silent to the caller, whose
        // stream is held for an answer that is not coming. The reason is
        // a bounded enum, so this node says it rather than leaving an
        // operator with a counter -- and says it less as it repeats, so
        // a domain under sustained backpressure is described rather
        // than transcribed.
        for why in &refused {
            let said = format!("{why:?}");
            if let Some(n) = self.recurring.seen(&said) {
                eprintln!("this voter refused a submission: {said} ({n} so far)");
            }
        }
        self.frontend.counts.refused += refused.len() as u64;
        // What the protocol machine itself refused. Drained every turn
        // rather than left to grow: a refusal nobody reads is a list
        // that lives as long as the process and a reason an operator
        // never sees.
        for why in voter.take_rejections() {
            if let Some(n) = self.recurring.seen(&why) {
                eprintln!("this voter's machine refused: {why} ({n} so far)");
            }
        }
        // Two decisions of one command: the machine votes and executes
        // nothing more, and the serve loop stops rather than leave a node
        // up that answers nothing (task-d14).
        // A dependency cycle in a selection is an invariant violation, not
        // a failed campaign (task-d21): it stops the node like two
        // decisions do, and says which commands.
        if let Some(cycle) = voter.node().machine().recovery_cycle() {
            self.cycle_halt = Some(cycle.to_vec());
        } else if let Some(command) = voter.node().machine().halted() {
            self.admission_halt = Some(command);
        }
        // A pulled command this voter executed otherwise than its donor:
        // the machine executes nothing more, and the serve loop stops
        // (task-d08).
        if self.caught_up_otherwise.is_none()
            && let Some(divergence) = voter.node().machine().catch_up_divergence()
        {
            self.caught_up_otherwise = Some(Box::new(coord_daemon::catch_up::mismatch(
                voter.node().applier(),
                divergence,
                voter.node().machine().identity().epoch,
            )));
        }
        // What this turn executed may be what a held read waited for.
        out.absorb(voter.pump_reads(now));
        self.carry(api, out, provenance);
        // A submission is the only thing that can say where this voter's
        // evidence for a command belongs, so whatever was waiting for
        // one is tried again here.
        self.route_parked(api);
        // And what a collector's full lane would not take is offered
        // again once its turn has come.
        self.offer_unreturned(api);
        Ok(did)
    }

    /// Keep this node's own recovery baseline current.
    ///
    /// Checked every turn and almost always a comparison: the trigger
    /// is `J - C`, which the store already knows, and only crossing it
    /// spends any I/O. Deliberately not counted as progress -- a
    /// publication is not work a caller is waiting for, and a loop that
    /// treated it as such would keep itself awake to do housekeeping.
    ///
    /// Nothing here can fail the node. An image that could not be
    /// written or a pointer that was refused leaves the previous
    /// baseline selected and the journal holding a longer prefix than
    /// it needs, so the failure is reported on stderr and the domain
    /// goes on serving. The one thing it must not do is go quiet: a
    /// node whose checkpoints have been failing for a week is a node
    /// whose disk is filling, and that is an operator's to see.
    fn maintain(&mut self) {
        // The time bound on a working projection commit (task-j06), in
        // two halves. Every half interval the next projection commit is
        // asked to be durable, which costs nothing: whichever thread
        // makes it, a busy domain makes it soon. A request still waiting
        // at the next half has met no commit at all, so the domain is
        // idle, and the materializer makes the projection durable with an
        // empty commit: it writes up to half an interval of load, which
        // this thread's next votes must not wait for. Either way a working
        // commit is durable within the interval, and the time that takes.
        if let Some(turns) = &mut self.durable_projection
            && turns.take(std::time::Instant::now())
        {
            let store = self.backing.applier_mut().store_mut();
            // A failure is said, a turn late where the materializer met
            // it, and left, as at the stop: the journal holds every
            // record, and the next commit says whether the engine can
            // still commit at all.
            if let Err(e) = store.sync_idle_projections() {
                eprintln!("the idle projection could not be made durable: {e}");
            }
            store.request_durable_projection();
        }
        self.collect();
        self.say_of_facts();
        self.keep_history();
        let Some(mut housekeeping) = self.housekeeping.take() else {
            return;
        };
        self.publish(&mut housekeeping);
        self.housekeeping = Some(housekeeping);
    }

    /// The GC driver's turn (task-d114, design Section 17.5.1): at most
    /// one bounded `plan_gc` batch, queued to ride the projection's next
    /// commit that carries records. A failure is said and left, as the
    /// checkpoint's is: the rows stay, their cursors with them, and the
    /// next floor tries again.
    fn collect(&mut self) {
        if let Err(e) = self.gc.turn(self.backing.applier_mut().store_mut()) {
            eprintln!("the GC pass failed: {e}");
        }
    }

    /// What the journal has past the published image of the facts that this
    /// voter wrote before one came out wrong (TIP-0003, phase F7). All of those
    /// are of earlier commands. So once the projection has the command that was
    /// wrong, the gate knows each record of them.
    fn wrong_facts(&self) -> WrongFacts {
        let applier = self.backing.applier();
        let Some(at) = applier.facts_journaled().mismatch_at else {
            return WrongFacts::None;
        };
        let store = applier.store();
        if !store
            .materialized_through()
            .is_ok_and(|through| through >= at)
        {
            WrongFacts::Arriving
        } else if store.reader().facts_past_image() {
            WrongFacts::PastImage
        } else {
            WrongFacts::None
        }
    }

    /// Say that the facts of a command did not give its rows back, and then when
    /// this node can be started again. Until an image has them, a start reads
    /// the records of the commands before it, and may stop at one with the
    /// same mistake. And the next start writes facts again, unless it is
    /// configured not to.
    fn say_of_facts(&mut self) {
        let Some(at) = self.backing.applier().facts_journaled().mismatch_at else {
            return;
        };
        if self.facts_said == FactsSaid::Nothing {
            self.facts_said = FactsSaid::Wrong;
            eprintln!(
                "the facts of the command at position {} do not give its rows back: this node \
                 journals rows until it is started again, and publishes an image of what it \
                 has; keep it running until it says that the image is there, set \
                 `execution_records = \"rows\"` in its `[journal]` before the next start, and \
                 report this",
                at.get()
            );
        }
        if self.facts_said == FactsSaid::Wrong && self.wrong_facts() == WrongFacts::None {
            self.facts_said = FactsSaid::Imaged;
            eprintln!(
                "an image has every record of facts that this node wrote: it can be started again"
            );
        }
    }

    /// The turn of executed history and the event log (task-d117, step 4): take the segments
    /// a thread has written, or start it on those that are due. Neither is
    /// waited for. A failure is said and tried again: the rows stay in
    /// memory, in the journal and in the images, so nothing is lost by it,
    /// and memory grows until one succeeds. None will where a segment that
    /// has to be written again is damaged, so that stops the voter.
    fn keep_history(&mut self) {
        let store = self.backing.applier_mut().store_mut();
        let taken = match self.history.out.take() {
            Some(out) if !out.is_finished() => {
                self.history.out = Some(out);
                return;
            }
            Some(out) => store.take_history(out.join().unwrap_or_else(|_| {
                Err(EngineError::new(
                    ErrorClass::Io,
                    "the thread writing them panicked",
                ))
            })),
            None => Ok(()),
        };
        if let Err(BaselineError::Journal(JournaledError::Engine(e))) = &taken
            && e.class == ErrorClass::Corrupt
            && self.stopping.is_none()
        {
            self.stopping = Some(Stopping::Failed(format!(
                "this voter cannot write its history: {e}; this voter stops"
            )));
            return;
        }
        let now = std::time::Instant::now();
        let started = taken.map_err(|e| e.to_string()).and_then(|()| {
            if self.history.not_before.is_some_and(|at| now < at) {
                return Ok(());
            }
            self.history.not_before = None;
            let Some(job) = store.history_job() else {
                return Ok(());
            };
            let writer = std::thread::Builder::new().name("history".into());
            let over = self.history.over(now);
            match writer.spawn(move || job.run_over(over)) {
                Ok(out) => {
                    self.history.out = Some(out);
                    Ok(())
                }
                Err(e) => {
                    let e = EngineError::new(ErrorClass::Io, format!("no thread for them: {e}"));
                    store.take_history(Err(e)).map_err(|e| e.to_string())
                }
            }
        });
        if let Err(e) = started {
            self.history.not_before = Some(now + HISTORY_RETRY);
            eprintln!("this node could not write segments of its history: {e}");
        }
    }

    /// The local checkpoint's turn (task-j04, task-d51, task-d66):
    /// collect an image that has been written or a pointer that has been
    /// published, or start an image that is due.
    ///
    /// The image is produced and written on a thread of its own from a
    /// snapshot pinned here, and the domain goes on serving meanwhile.
    /// Once the image and its directory are durable, a voter queues the
    /// pointer for its store's journal worker, which appends it with the
    /// next group and retires the prefix after it (task-d66), and this
    /// thread takes the outcome on a later turn. The reclaim then runs
    /// off it again. task-j04's order is unchanged: image, pointer,
    /// retirement, reclaim. A node that serves without voting lowers
    /// only when it applies, so it appends the pointer and retires here,
    /// as before. A publication costs this thread a pin and a queue, or
    /// a pin and a pointer's sync, not the projection's size.
    fn publish(&mut self, housekeeping: &mut Housekeeping) {
        use coord_daemon::metrics::Stage;
        let reader = self.backing.applier().store().reader();
        if housekeeping.off(reader.facts_past_image()) {
            return;
        }
        // Until it is there, a crash may leave a journal that no start can read.
        let at_once = self.wrong_facts() == WrongFacts::PastImage;
        if let Some(export) = &housekeeping.export {
            if !export.job.is_finished() {
                return;
            }
            let Export {
                started,
                mut on_loop,
                job,
            } = housekeeping.export.take().expect("just seen");
            match job {
                // The image is durable: the pointer, queued for the
                // journal worker or published here.
                Job::Write(worker) => {
                    let written = worker.join().unwrap_or_else(|_| {
                        eprintln!("the checkpoint writer panicked");
                        Err(BaselineError::Abandoned)
                    });
                    let finishing = std::time::Instant::now();
                    // A queued pointer goes with the next group, which an idle
                    // domain may not write for long.
                    let queue = matches!(self.backing, Backing::Voting(_)) && !at_once;
                    let store = self.backing.applier_mut().store_mut();
                    if queue {
                        let queued = written.and_then(|written| store.queue_local(written));
                        on_loop += finishing.elapsed();
                        match queued {
                            Ok(queued) => {
                                housekeeping.export = Some(Export {
                                    started,
                                    on_loop,
                                    job: Job::Pointer(Box::new(queued)),
                                });
                            }
                            Err(e) => self.unpublished(housekeeping, started, &e),
                        }
                    } else {
                        let outcome = written.and_then(|written| store.finish_local(written));
                        on_loop += finishing.elapsed();
                        self.pointer_published(housekeeping, outcome, started, on_loop);
                    }
                }
                // The pointer's group may be back.
                Job::Pointer(queued) => {
                    let taking = std::time::Instant::now();
                    let taken = self.backing.applier_mut().store_mut().take_local(&queued);
                    on_loop += taking.elapsed();
                    match taken {
                        Some(outcome) => {
                            self.pointer_published(housekeeping, outcome, started, on_loop);
                        }
                        None => {
                            housekeeping.export = Some(Export {
                                started,
                                on_loop,
                                job: Job::Pointer(queued),
                            });
                        }
                    }
                }
                // The pointer is durable whatever the reclaim did: a
                // failure, or a reclaimer that panicked, leaves images on
                // disk for the next publication to remove, not a failed
                // publication.
                Job::Reclaim(worker, unreclaimed) => {
                    let publication = match worker.join() {
                        Ok((publication, Ok(()))) => publication,
                        Ok((publication, Err(e))) => {
                            eprintln!("the superseded images were not reclaimed: {e}");
                            publication
                        }
                        Err(_) => {
                            eprintln!(
                                "the superseded images were not reclaimed: the reclaimer panicked"
                            );
                            *unreclaimed
                        }
                    };
                    self.published(housekeeping, publication, started, on_loop);
                }
            }
            return;
        }
        let gap = self.backing.applier().store().unreclaimed();
        // After one that failed, the next waits for more records in any case.
        let failed = housekeeping.floor != housekeeping.after;
        if gap < housekeeping.floor && (failed || !at_once) {
            return;
        }
        if !at_once
            && housekeeping
                .every
                .is_some_and(|every| housekeeping.last.elapsed() < every)
        {
            return;
        }
        let started = std::time::Instant::now();
        let pinned = self.backing.applier_mut().store_mut().pin_local();
        match pinned {
            Ok(Some(pinned)) => {
                let pinned = pinned.paced(housekeeping.pace);
                self.recorder.entered(Stage::Checkpoint);
                let pin = started.elapsed();
                let (images, limits) = (housekeeping.images.clone(), housekeeping.limits);
                let deadline = started + EXPORT_DEADLINE;
                let worker = std::thread::Builder::new()
                    .name("checkpoint".into())
                    .spawn(move || pinned.write(&images, &limits, Some(deadline)));
                match worker {
                    Ok(worker) => {
                        housekeeping.export = Some(Export {
                            started,
                            on_loop: pin,
                            job: Job::Write(worker),
                        });
                    }
                    Err(e) => {
                        self.recorder.refused(Stage::Checkpoint);
                        housekeeping.done.1 += 1;
                        housekeeping.wait_from(gap);
                        eprintln!("this node could not start a recovery checkpoint: {e}");
                    }
                }
            }
            // Nothing new to represent: the projection has materialized
            // nothing since the last baseline, so an image would select
            // the same state and retire nothing. Not a failure, and not
            // worth a line.
            Ok(None) => housekeeping.floor = housekeeping.after,
            Err(e) => {
                self.recorder.entered(Stage::Checkpoint);
                self.recorder.refused(Stage::Checkpoint);
                housekeeping.done.1 += 1;
                housekeeping.wait_from(gap);
                eprintln!(
                    "this node could not publish a recovery checkpoint after {} ms: {e}",
                    started.elapsed().as_millis()
                );
            }
        }
    }

    /// Steps 3 and 4 are done, here or on the journal worker: the reclaim
    /// goes off this thread, or the failure is accounted.
    fn pointer_published(
        &self,
        housekeeping: &mut Housekeeping,
        outcome: Result<Publication, BaselineError>,
        started: std::time::Instant,
        on_loop: std::time::Duration,
    ) {
        match outcome {
            Ok(publication) => {
                match spawn_reclaim(housekeeping.images.clone(), publication.clone()) {
                    Ok(worker) => {
                        housekeeping.export = Some(Export {
                            started,
                            on_loop,
                            job: Job::Reclaim(worker, Box::new(publication)),
                        });
                    }
                    // No thread to spare: the images stay until the next
                    // publication reclaims them, which is the safe
                    // direction.
                    Err(e) => {
                        eprintln!("the superseded images were not reclaimed: {e}");
                        self.published(housekeeping, publication, started, on_loop);
                    }
                }
            }
            Err(e) => self.unpublished(housekeeping, started, &e),
        }
    }

    /// Account a publication that failed before its pointer was durable:
    /// the prior one stands, and the next is due once as much more is
    /// unrepresented.
    fn unpublished(
        &self,
        housekeeping: &mut Housekeeping,
        started: std::time::Instant,
        e: &BaselineError,
    ) {
        use coord_daemon::metrics::Stage;
        self.recorder.refused(Stage::Checkpoint);
        housekeeping.failed(self.backing.applier().store().unreclaimed(), e);
        eprintln!(
            "this node could not publish a recovery checkpoint after {} ms: {e}",
            started.elapsed().as_millis()
        );
    }

    /// Account a completed publication and say what it cost.
    fn published(
        &self,
        housekeeping: &mut Housekeeping,
        published: Publication,
        started: std::time::Instant,
        on_loop: std::time::Duration,
    ) {
        use coord_daemon::metrics::Stage;
        let ms = |d: std::time::Duration| d.as_secs_f64() * 1000.0;
        // The stage samples what the publication held this thread for;
        // `took_ms` is the whole of it, most of it on other threads.
        self.recorder.completed(Stage::Checkpoint, on_loop);
        housekeeping.done.0 += 1;
        housekeeping.floor = housekeeping.after;
        housekeeping.last = std::time::Instant::now();
        let phases = &published.phases;
        // The domain thread's own time over the journal's steps, on a CPU
        // and waiting for one, beside each step's wall time: a step
        // stretched by waiting for a core is told from one doing the
        // journal's work (task-d66). `-` where there is no reading.
        let step = |name: &str, time: Option<coord_storage::ThreadTime>| match time {
            Some(t) => format!(
                "{name}_cpu_ms={:.1} {name}_runq_ms={:.1}",
                ms(t.on_cpu),
                ms(t.run_queue)
            ),
            None => format!("{name}_cpu_ms=- {name}_runq_ms=-"),
        };
        let thread = phases.journal.thread;
        let thread = [
            step("drain", thread.map(|t| t.drain)),
            step("sync", thread.map(|t| t.sync)),
            step("append", thread.map(|t| t.append)),
            step("retire", thread.map(|t| t.retire)),
        ]
        .join(" ");
        eprintln!(
            "checkpoint represented={} retired={} reclaimed={} took_ms={} \
             loop_ms={:.1} pin_ms={:.1} export_ms={:.1} write_ms={:.1} \
             drain_ms={:.1} sync_ms={:.1} append_ms={:.1} retire_ms={:.1} \
             queued_ms={:.1} reclaim_ms={:.1} {thread}",
            published.represented.get(),
            published.retired,
            published.reclaimed,
            started.elapsed().as_millis(),
            ms(on_loop),
            ms(phases.pin),
            ms(phases.export),
            ms(phases.write),
            ms(phases.journal.drain),
            ms(phases.journal.sync),
            ms(phases.journal.append),
            ms(phases.journal.retire),
            ms(phases.journal.queued),
            ms(phases.reclaim),
        );
    }

    /// Carry out what a voter's round asked for.
    ///
    /// Its evidence and releases go to the collector under this voter's
    /// committed identity, through the same calls a peer's frame makes:
    /// there is no local acknowledgement, and one co-located voter is
    /// one voter's worth of evidence.
    fn carry(&mut self, api: &Transport, out: coord_daemon::Outbound, provenance: PeerProvenance) {
        // What this round owes each collector in another process goes to
        // the transport together, one hand-off a collector (task-d115,
        // lever 4): a flush's releases come out of one round, so a turn's
        // releases to a collector share the lane's wake-up and its
        // packets instead of taking one each.
        let mut returning = Returning::default();
        // A read's answer goes to the collector that sent the read, and
        // to no other (task-d50).
        for (origin, bytes) in out.reads {
            match origin {
                coord_daemon::voter::Origin::Connection(id) => returning.push(id, bytes),
                coord_daemon::voter::Origin::Local => match one_frame(&bytes) {
                    Ok(frame) => self.on_frame_from_voter(provenance, &frame),
                    Err(_) => self.frontend.counts.unserved += 1,
                },
            }
        }
        for frame in out.frontend {
            self.hand_to_collector(provenance, frame, &mut returning);
        }
        self.return_to_collectors(api, returning);
        let mut turn = Vec::with_capacity(out.peer.len());
        for (to, frame) in out.peer {
            // Which generation of that node may receive it is the
            // committed configuration's answer, settled here on the way
            // out.
            //
            // A machine addresses a peer by replica and leaves the
            // generation open, as `ReplicaIncarnation::ZERO`. That is
            // deliberate: a sender does not know which incarnation of
            // another node is current, and it is not the sender's to
            // decide -- what binds an incarnation is the receiver's own
            // certificate, checked when the link was bound. So the
            // runtime resolves it against the committed configuration,
            // exactly as a submission's fan-out does, and a machine that
            // did name a generation is held to the committed one rather
            // than believed.
            let Some(to) = addressed(&self.frontend.membership, to) else {
                self.frontend.counts.not_a_voter += 1;
                continue;
            };
            turn.push((to, frame));
        }
        // The turn's frames for one voter go to the transport together
        // (task-d61); what became of each is counted as before.
        let sent: Vec<_> = match self.plane.as_ref() {
            Some(plane) => plane
                .send_turn(turn)
                .into_iter()
                .map(|(to, result)| (to, Some(result)))
                .collect(),
            None => turn.into_iter().map(|(to, _)| (to, None)).collect(),
        };
        for (to, result) in sent {
            match result {
                // Admitted to the lane's queue. Not a vote and not a
                // delivery: what the peer does with it is the peer's,
                // and the collector counts the evidence.
                Some(Ok(())) => {
                    self.frontend.counts.queued_remote += 1;
                    // Coming back is as much an operator's business as
                    // going away, and it is what closes the episode
                    // above. Said only when the going away was said,
                    // so a lane that fills and drains inside one turn
                    // -- ordinary backpressure -- stays quiet in both
                    // directions.
                    if let Some(lost) = self.undeliverable.remove(&to.replica)
                        && lost >= UNDELIVERABLE_SAID_AT
                    {
                        eprintln!(
                            "this voter can send to {} again, after {lost} frames it could not",
                            hex4(&to.replica)
                        );
                    }
                }
                // No route right now. The voter contributes nothing
                // through this process until there is one; the quorum
                // rule decides what that costs.
                //
                // Said, not only counted. A vote this node produced and
                // could not send is the difference between a quorum
                // that forms and one that does not, and it is invisible
                // from every other node.
                //
                // Not once per frame, though, and not once per
                // episode either. A lane that is full stays full for as
                // long as the peer is behind, and this loop runs as
                // fast as the runtime turns: a line each time is a line
                // every few microseconds, which fills a disk and buries
                // the line an operator was meant to read. A lane that
                // fills and drains inside a turn is ordinary
                // backpressure and says nothing at all, and once an
                // episode is long enough to matter it is said at each
                // doubling -- so the lines are logarithmic in the
                // frames lost and the last one an operator reads is
                // within a factor of two of the truth.
                Some(Err(e)) => {
                    let lost = self.undeliverable.entry(to.replica).or_insert(0);
                    *lost += 1;
                    if *lost >= UNDELIVERABLE_SAID_AT && lost.is_power_of_two() {
                        eprintln!(
                            "this voter could not send to {}: {e:?} ({lost} frames and counting)",
                            hex4(&to.replica)
                        );
                    }
                    self.frontend.counts.unavailable += 1;
                }
                None => {
                    if !self.no_plane_said {
                        self.no_plane_said = true;
                        eprintln!("this voter has no peer plane to send on");
                    }
                    self.frontend.counts.unavailable += 1;
                }
            }
        }
        // Timers, read views and entropy are the runtime's, and this
        // build has no loop for them yet. They are counted rather than
        // dropped silently, so what this process cannot do is visible in
        // its own report.
        self.frontend.counts.unserved +=
            (out.arm.len() + out.cancel.len() + out.views.len() + out.entropy.len()) as u64;
        self.send_read_orders(api);
    }

    /// Send a read to the leader its collector follows (task-d50): to
    /// the voter in this process when it leads, and otherwise over the
    /// link to the leader, as a submission goes. A read that cannot be
    /// sent is ordered at once rather than left to its deadline.
    fn send_read(&mut self, api: &Transport, plan: coord_collector::ReadPlan) {
        let now = self.now_millis();
        if let Backing::Voting(voter) = &mut self.backing
            && voter.provenance().from() == plan.leader
        {
            let out = match one_frame(&plan.frame) {
                Ok(frame) => voter.on_read(&frame, coord_daemon::voter::Origin::Local, now),
                Err(_) => coord_daemon::Outbound::default(),
            };
            let provenance = voter.provenance();
            self.carry(api, out, provenance);
            return;
        }
        let fan_out = coord_collector::FanOut {
            command: plan.command,
            retry_key: plan.retry_key,
            targets: vec![plan.leader],
            frame: plan.frame.into(),
        };
        let out = fanout::dispatch(&self.frontend.membership, api, None, &fan_out);
        self.frontend.counts.api_frames.reads += out.queued_remote() as u64;
        if out.queued.is_empty()
            && let Some(action) = self
                .frontend
                .frontend
                .dispatcher_mut()
                .order_read(now, &plan.retry_key)
        {
            self.read_orders.push(action);
            self.send_read_orders(api);
        }
    }

    /// Carry out what ordering a read the barrier did not serve asked for
    /// (task-d50): a submission to fan out, or an answer.
    /// Close each connection whose held bind ended with no session, as a
    /// bind refused before it was held is closed: the same code and
    /// reason, from the same mapping (#323 review).
    fn close_unbound(&mut self, api: &Transport) {
        for (connection, reason) in std::mem::take(&mut self.unbound_closes) {
            if let Step::Close { code, reason } = step(Ingress::Rejected(reason), None) {
                api.disconnect(coord_transport::ConnectionId(connection), code, reason);
            }
        }
    }

    fn send_read_orders(&mut self, api: &Transport) {
        for action in std::mem::take(&mut self.read_orders) {
            match action {
                coord_collector::Action::FanOut(plan) => {
                    let command = plan.command;
                    let out = fanout::dispatch(
                        &self.frontend.membership,
                        api,
                        self.frontend
                            .local
                            .as_ref()
                            .map(|l| l as &dyn fanout::LocalIngress),
                        &plan,
                    );
                    self.record_offer(command, &out);
                }
                coord_collector::Action::Respond(delivery) => self.answer(delivery),
                // Attached to an ordering already under way: its release
                // finds the stream.
                _ => {}
            }
        }
    }

    /// A current read a collector in another process sent this voter as
    /// the leader it follows (task-d50).
    fn on_remote_read(
        &mut self,
        api: &Transport,
        frame: &Frame,
        from: coord_transport::ConnectionId,
    ) {
        let now = self.now_millis();
        let Backing::Voting(voter) = &mut self.backing else {
            self.frontend.counts.unserved += 1;
            return;
        };
        let out = voter.on_read(frame, coord_daemon::voter::Origin::Connection(from.0), now);
        let provenance = voter.provenance();
        self.carry(api, out, provenance);
    }

    /// A freshness ask the frontend beside another voter sent this voter
    /// as the leader that voter follows (#320).
    fn on_remote_freshness_ask(
        &mut self,
        api: &Transport,
        frame: &Frame,
        from: coord_transport::ConnectionId,
    ) {
        let now = self.now_millis();
        let Backing::Voting(voter) = &mut self.backing else {
            self.frontend.counts.unserved += 1;
            return;
        };
        let out =
            voter.on_freshness_ask(frame, coord_daemon::voter::Origin::Connection(from.0), now);
        let provenance = voter.provenance();
        self.carry(api, out, provenance);
    }

    /// A voter's report of how far it has executed, sent beside its
    /// freshness ask to this voter as the leader it follows (task-d172).
    /// Read only from the replica the connection is bound to.
    fn on_remote_progress(
        &mut self,
        collector_of: Option<(ReplicaId, coord_types::ids::ReplicaIncarnation)>,
        frame: &Frame,
    ) {
        let Backing::Voting(voter) = &mut self.backing else {
            return;
        };
        let Ok(progress) = coord_collector::decode_progress(frame) else {
            voter.refuse_progress();
            return;
        };
        let membership = &self.frontend.membership;
        if !reported_by_its_voter(collector_of, &progress, |node| {
            membership.voter_incarnation(node)
        }) {
            voter.refuse_progress();
            return;
        }
        let now = std::time::Instant::now();
        voter.on_progress(&progress, now);
        log_reserve(voter, now);
    }

    /// The answer to a freshness ask this voter sent, from the voter
    /// `provenance` names (#320): it stamps once the committed
    /// projection reaches the position it gives.
    fn on_freshness_answer(&mut self, provenance: PeerProvenance, frame: &Frame) {
        let (Ok(answer), Backing::Voting(voter)) =
            (decode_freshness_answer(frame), &mut self.backing)
        else {
            self.frontend.counts.unserved += 1;
            return;
        };
        let now = std::time::Instant::now();
        self.recency.on_answer(
            provenance.from(),
            &answer,
            voter.node().applier().projected_through(),
            now,
        );
        ask_commit_reaching(&mut self.recency, voter.node_mut().applier_mut());
        self.recency.say(now);
    }

    /// One frame a voter addressed to the trusted collector: to
    /// whichever collector submitted the command it is about.
    ///
    /// A voter's evidence belongs to the collector that asked for the
    /// work, not to whichever collector shares its process. In a
    /// deployment where every node runs a frontend, delivering it here
    /// would leave the caller's collector with nothing to count and
    /// hand a second collector evidence for a request it never made.
    ///
    /// Where this voter admitted the command locally, the frame goes to
    /// the collector in this process. The bytes are the same bytes
    /// either way: what changes is which process counts them, and the
    /// identity they are counted under is this voter's committed one in
    /// both cases.
    ///
    /// Where it cannot say at all, the frame is held rather than
    /// delivered here. A voter learns a command's content from a
    /// submission *or* from a peer, and when it learns it from a peer it
    /// acknowledges a command no collector has yet asked it for. That
    /// acknowledgement belongs to whichever collector did the asking,
    /// and the submission naming it is usually already in flight; giving
    /// it to the collector in this process instead loses it, because
    /// that collector has never heard of the command. So it waits for
    /// the submission to say where it goes.
    fn hand_to_collector(
        &mut self,
        provenance: PeerProvenance,
        bytes: Vec<u8>,
        returning: &mut Returning,
    ) {
        let Ok(frame) = one_frame(&bytes) else {
            self.frontend.counts.unserved += 1;
            return;
        };
        match self.owed_to(&frame) {
            Some(coord_daemon::voter::Origin::Connection(id)) => returning.push(id, bytes),
            Some(coord_daemon::voter::Origin::Local) => {
                self.on_frame_from_voter(provenance, &frame);
            }
            None => match command_of_frame(&frame) {
                Some(command) => self.park(command, provenance, &bytes),
                // Not about a command at all: nothing can arrive later to
                // say where it belongs, so this process is where it ends.
                None => self.on_frame_from_voter(provenance, &frame),
            },
        }
    }

    /// Send what a round owes collectors in other processes: each
    /// collector's frames in one hand-off, in the order the round made
    /// them (task-d115, lever 4). The transport admits each frame on its
    /// own, as one `send` did, and wakes the connection's sender once.
    ///
    /// What the transport refuses for a full queue is kept and offered
    /// again (the +loss1 reading's fix 2): it was the collector's only
    /// copy of a release. A collector with frames kept gets the round's
    /// frames behind them (see [`coord_daemon::unreturned`]).
    fn return_to_collectors(&mut self, api: &Transport, returning: Returning) {
        let domain = self.frontend.membership.domain();
        let now = std::time::Instant::now();
        for (id, frames) in returning.0 {
            let counts = &mut self.frontend.counts.api_frames;
            let offered = self.unreturned.send(id, frames, now, |frames| {
                offer_returned(api, domain, id, frames, counts)
            });
            self.count_returns(offered);
        }
    }

    /// Offer again what is kept for collectors whose turn has come.
    ///
    /// Called at the end of every turn. On a quiet domain the next one's
    /// time is registered as a deadline (see [`Deadline`]), so the loop
    /// takes a turn when it comes.
    fn offer_unreturned(&mut self, api: &Transport) {
        if self.unreturned.is_empty() {
            return;
        }
        let domain = self.frontend.membership.domain();
        let counts = &mut self.frontend.counts.api_frames;
        let offered = self
            .unreturned
            .offer_due(std::time::Instant::now(), |id, frames| {
                offer_returned(api, domain, id, frames, counts)
            });
        self.count_returns(offered);
    }

    fn count_returns(&mut self, offered: coord_daemon::unreturned::Offered) {
        let counts = &mut self.frontend.counts;
        counts.returned_sends += offered.handoffs;
        counts.returned += offered.returned;
        counts.returned_again += offered.returned_again;
        counts.kept_returns += offered.kept;
        counts.unreturnable += offered.unreturnable;
    }

    /// Hold a frame until the submission that says where it belongs
    /// arrives.
    ///
    /// Bounded in depth as well as in time, and past the depth the
    /// oldest goes, which is the one whose submission is least likely
    /// still coming. Neither bound loses anything a caller needs: the
    /// command is decided and durable either way, and the submission
    /// that names it has this voter publish its evidence again
    /// (task-c02).
    fn park(&mut self, command: CommandId, provenance: PeerProvenance, bytes: &[u8]) {
        let crowded_out = self.parked.park(
            command,
            provenance,
            bytes.to_vec(),
            std::time::Instant::now(),
        );
        self.frontend.counts.parked += 1;
        // Said once, not once per frame. That this happens at all is
        // ordinary -- it is a command this voter heard about from a
        // peer before the collector asked it -- and an operator wants
        // to know the path is in use without a line per acknowledgement.
        if self.frontend.counts.parked == 1 {
            eprintln!("this voter is holding evidence for a submitter it does not know yet");
        }
        if crowded_out > 0 {
            // Said once, and not the same thing as the hold expiring:
            // this is the bound itself being reached, which it should
            // not be while the hold is doing the releasing.
            if self.frontend.counts.crowded_out == 0 {
                eprintln!("this voter dropped held evidence for want of room");
            }
            self.frontend.counts.crowded_out += crowded_out as u64;
        }
    }

    /// Monotonic milliseconds since this domain's loop started: the
    /// reading a request's deadline and a destination's repeat schedule
    /// are measured on. Not the wall clock the caller's token is judged
    /// by, and never stands in for it.
    fn now_millis(&self) -> MonotonicMillis {
        MonotonicMillis::new(u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX))
    }

    /// Record one offer's outcome with the collector, and count it.
    ///
    /// Every offer goes through here, the first and every repeat, so
    /// the delivery state the collector re-offers from is the state
    /// this process actually produced rather than a plan it was
    /// assumed to have carried out.
    fn record_offer(&mut self, command: CommandId, out: &fanout::Dispatched) {
        let counts = &mut self.frontend.counts;
        counts.queued_local += out.queued_local() as u64;
        counts.queued_remote += out.queued_remote() as u64;
        counts.api_frames.submissions += out.queued_remote() as u64;
        counts.not_a_voter += out.not_a_committed_voter() as u64;
        counts.saturated += out.saturated() as u64;
        counts.unavailable += out.unavailable() as u64;
        counts.undeliverable += out.undeliverable() as u64;
        let now = self.now_millis();
        self.frontend
            .frontend
            .dispatcher_mut()
            .offered(now, &out.offered(command));
    }

    /// Offer again what a destination could not take, for commands this
    /// collector still owes one.
    ///
    /// Bounded in two ways that matter. `OFFERS_PER_TURN` caps what one
    /// turn spends on repeats, so a congested destination cannot
    /// displace new work, protocol traffic or recovery; and the
    /// collector's own schedule decides which destinations are due, so
    /// the budget is spread across commands rather than poured into the
    /// first one. Neither bound ever gives up on an accepted command:
    /// what they bound is the rate, and the obligation ends at
    /// settlement.
    fn reoffer(&mut self, transport: &Transport) {
        let now = self.now_millis();
        let due = self
            .frontend
            .frontend
            .dispatcher_mut()
            .due_offers(now, OFFERS_PER_TURN);
        // And the commands that have held neither half of a release long
        // enough, submitted to every voter again to ask for what they
        // said (task-d22). The same fan-out and the same offer report: a
        // voter that took the submission answers it again.
        let solicits = self
            .frontend
            .frontend
            .dispatcher_mut()
            .due_solicits(now, OFFERS_PER_TURN);
        let plans = due
            .into_iter()
            .map(|plan| (plan, false))
            .chain(solicits.into_iter().map(|plan| (plan, true)));
        for (plan, solicit) in plans {
            let command = plan.command;
            let out = fanout::dispatch(
                &self.frontend.membership,
                transport,
                self.frontend
                    .local
                    .as_ref()
                    .map(|l| l as &dyn fanout::LocalIngress),
                &plan,
            );
            if solicit {
                self.frontend.counts.solicited += 1;
            } else {
                self.frontend.counts.reoffered += 1;
            }
            self.record_offer(command, &out);
            // Said, and said less as it goes on: a re-offer is delivery
            // backpressure being worked off, which an operator wants to
            // know is happening without a line per attempt.
            if !solicit && let Some(n) = self.recurring.seen("reoffered") {
                eprintln!(
                    "this collector offered a submission again to a voter that could not take it ({n} so far)"
                );
            }
        }
    }
    /// Deliver held evidence whose submitter this voter now knows, and
    /// let go of what has waited longer than the race can take.
    ///
    /// Called after submissions are taken in, which is the only thing
    /// that can supply the answer, and at the end of every turn. On a
    /// node nobody is submitting to no turn would come, so the oldest
    /// evidence's hold is registered as a deadline (see [`Deadline`]):
    /// the loop wakes when it runs out and the turn it takes lets that
    /// evidence go and says `unclaimed`.
    fn route_parked(&mut self, api: &Transport) {
        if self.parked.is_empty() {
            return;
        }
        let Backing::Voting(voter) = &self.backing else {
            return;
        };
        let routed = self.parked.route(std::time::Instant::now(), |command| {
            voter.origin_of(command)
        });
        if routed.unclaimed > 0 {
            if self.frontend.counts.unclaimed == 0 {
                eprintln!("this voter let go of evidence no submission named inside the window");
            }
            self.frontend.counts.unclaimed += routed.unclaimed as u64;
        }
        let mut returning = Returning::default();
        for (origin, provenance, bytes) in routed.ready {
            match origin {
                coord_daemon::voter::Origin::Connection(id) => returning.push(id, bytes),
                coord_daemon::voter::Origin::Local => {
                    if let Ok(frame) = one_frame(&bytes) {
                        self.on_frame_from_voter(provenance, &frame);
                    }
                }
            }
        }
        self.return_to_collectors(api, returning);
    }

    /// Complete what the collector half holds from this node's own
    /// durable record of the command's execution (task-c02).
    ///
    /// A collector that holds the leader's release but not the votes, or
    /// the votes but not the release, is the shape a lost frontend
    /// delivery leaves behind: the acknowledgement or the release went to
    /// a frontend that did not yet know which collector had asked, and
    /// that frontend stopped holding it. A voter repairs the first case
    /// when the submission reaches it again; this closes both when the
    /// command has executed *here*, because then this node's committed
    /// state says what the missing half would have said. It is the same
    /// record that answers a caller's retry before anything is
    /// submitted, read the same way, and trusted for the same reason.
    ///
    /// Bounded per turn, and cheap when nothing is half held, which is
    /// nearly always.
    ///
    /// Returns what was compared for the command whose leader's release
    /// and this node's own execution record disagree, if one does
    /// (task-d06, task-d17). That is replicas
    /// executing the same committed commands in different orders, and
    /// every answer this node's frontend gives from its own record -- a
    /// retry, a delivery whose half was lost -- then comes from a state
    /// the domain did not decide. So nothing this pass settled goes out,
    /// and the caller stops the node.
    #[must_use]
    fn settle_from_records(&mut self) -> Option<Box<coord_collector::Mismatch>> {
        let half = self.frontend.frontend.dispatcher_mut().half_established();
        // What the reads remember is what is still half held (Codex
        // review of #168).
        self.settle_reads
            .retain(half.iter().map(|(command, _)| *command));
        if half.is_empty() {
            return None;
        }
        // A half-established entry's record shows once a commit carries
        // it, so that commit is not held for a larger one (task-d86).
        self.backing
            .applier_mut()
            .store_mut()
            .request_projection_commit_for(coord_storage::AskCause::Settle);
        // Bounded per turn and rotated across turns: the bound is on
        // this turn's reads, and the rotation is what keeps it from
        // becoming a bound on which commands are ever read.
        let (this_turn, cursor) =
            coord_daemon::settle::window(half, self.settle_cursor, SETTLE_PER_TURN);
        self.settle_cursor = cursor;
        let coord_daemon::settle::Records { records, conflicts } =
            self.settle_reads.read(self.backing.applier(), this_turn);
        // The release this collector holds and what this node executed
        // disagreeing is not an ordinary outcome: every replica executes
        // the committed commands in one order, and this node's frontend
        // answers from its own record of that order. So the node stops
        // (task-d06) rather than go on answering from it, and nothing
        // this pass read from the same record goes out.
        let dispatcher = self.frontend.frontend.dispatcher_mut();
        match coord_daemon::settle::offer(records, |command, record| {
            dispatcher.settle_from_record(
                command,
                record.result_digest,
                record.position,
                record.revision,
                &record.response,
            )
        }) {
            coord_daemon::settle::Settled::Offered {
                settled,
                deliveries,
            } => {
                self.frontend.counts.settled_from_record += settled;
                for delivery in deliveries {
                    self.answer(delivery);
                }
                // A key this node's record binds to another command: the
                // domain executed that one under it (task-d22).
                for (command, bound) in conflicts {
                    let dispatcher = self.frontend.frontend.dispatcher_mut();
                    if let Ok(delivery) = dispatcher.settle_conflict_from_record(command, bound) {
                        self.frontend.counts.settled_from_record += 1;
                        if let Some(delivery) = delivery {
                            self.answer(delivery);
                        }
                    }
                }
                None
            }
            coord_daemon::settle::Settled::Diverged(mismatch) => Some(mismatch),
        }
    }

    /// What a node that stops on `mismatch` says (task-d17): what was
    /// compared, this node's ballot, leader and execution frontier at the
    /// stop, and its own executed rows around both positions.
    fn divergence(&self, mismatch: &coord_collector::Mismatch) -> String {
        let (ballot, executed_through) = match &self.backing {
            Backing::Voting(voter) => (
                voter.ballot(),
                Some(voter.node().machine().executed_through()),
            ),
            Backing::Serving(_) => (self.frontend.frontend.dispatcher().ballot(), None),
        };
        let rows = coord_daemon::settle::executed_near(self.backing.applier(), mismatch);
        describe_divergence(mismatch, ballot, executed_through, &rows)
    }

    /// Which collector this voter owes a frame to, where it knows.
    ///
    /// The command the frame is about is what says so, and it is read
    /// from the frame's own payload rather than tracked alongside it: a
    /// second bookkeeping of which frame belongs to which command is a
    /// second thing that can be wrong.
    fn owed_to(&self, frame: &Frame) -> Option<coord_daemon::voter::Origin> {
        let Backing::Voting(voter) = &self.backing else {
            return None;
        };
        voter.origin_of(&command_of_frame(frame)?)
    }

    /// One frame of a voter's evidence, for the collector in this
    /// process.
    ///
    /// The same call for a voter running here and for one on the other
    /// end of a link: the provenance is the committed identity the
    /// frame's sender was bound to, and the collector validates and
    /// deduplicates by that identity either way.
    fn on_frame_from_voter(&mut self, provenance: PeerProvenance, frame: &Frame) {
        let delivered = match frame.kind {
            KIND_EVIDENCE => decode_evidence(frame).ok().and_then(|message| {
                match self
                    .frontend
                    .frontend
                    .dispatcher_mut()
                    .on_evidence(provenance, message)
                {
                    Ok(delivery) => delivery,
                    // A voter's `DecidedNothing` against a final release
                    // held or answered from (task-d121): the same stop as
                    // the release arriving second (Astra on #328).
                    Err(coord_collector::collector::EvidenceError::AnsweredOtherwise(mismatch)) => {
                        self.answered_otherwise = Some(mismatch);
                        None
                    }
                    Err(_) => None,
                }
            }),
            KIND_RELEASE => decode_release(frame).ok().and_then(|released| {
                match self
                    .frontend
                    .frontend
                    .dispatcher_mut()
                    .on_release(provenance, released)
                {
                    Ok(delivery) => delivery,
                    Err(coord_collector::collector::EvidenceError::AnsweredOtherwise(mismatch)) => {
                        self.answered_otherwise = Some(mismatch);
                        None
                    }
                    Err(_) => None,
                }
            }),
            KIND_FRESHNESS_ANSWER => {
                self.on_freshness_answer(provenance, frame);
                return;
            }
            KIND_READ_ANSWER => {
                let now = self.now_millis();
                let resolved = decode_read_answer(frame).ok().and_then(|answer| {
                    self.frontend
                        .frontend
                        .dispatcher_mut()
                        .on_read_answer(now, provenance, answer)
                });
                match resolved {
                    Some(coord_collector::ReadResolution::Answer(delivery)) => Some(delivery),
                    // Ordered instead: sent on the next pass that holds
                    // the transport.
                    Some(coord_collector::ReadResolution::Ordered(action)) => {
                        self.read_orders.push(action);
                        None
                    }
                    None => None,
                }
            }
            _ => {
                self.frontend.counts.unserved += 1;
                return;
            }
        };
        if let Some(delivery) = delivered {
            self.answer(delivery);
        }
    }

    /// The answer this domain's durable record already holds for the
    /// invocation `frame` names, if it holds one for this exact command.
    ///
    /// It is answered under the same authorization a live result is.
    /// The record is resolved through `retry::resolve`, which refuses a
    /// session that can no longer execute -- retired, or its rule
    /// disabled or regenerated -- and a result the request would no
    /// longer be authorized for (`retained_is_authorized`, the rule
    /// execution applies to a retained result too). Those are answered
    /// with a refusal rather than the result, and rather than submitted
    /// again: the command has executed, so there is nothing new to order.
    /// What is handed out then goes through the frontend's output gate
    /// with the request's own metadata, which is recorded from this
    /// request because a retry answered here never reached the
    /// dispatcher that records it for a live one.
    fn retained(
        &mut self,
        health: &ClockHealth,
        connection: u64,
        frame: &Frame,
    ) -> Option<Vec<u8>> {
        let fresh = self.policy_open();
        retained_answer(
            &mut self.frontend.frontend,
            self.backing.applier().store(),
            fresh,
            health,
            connection,
            frame,
        )
    }

    /// The frontend's decision about a caller's frame, under this
    /// node's policy as it stands right now: looked at again if the
    /// last look is past the allowance (#320).
    fn admit(
        &mut self,
        health: &ClockHealth,
        now: MonotonicMillis,
        connection: u64,
        frame: &Frame,
    ) -> coord_session::Ingress {
        let fresh = self.policy_open();
        let policy = Fresh {
            source: StorePolicySource {
                store: self.backing.applier().store(),
                budget: ViewBudget::default(),
            },
            fresh,
            until: None,
        };
        self.frontend.frontend.on_frame(
            health,
            now,
            connection,
            frame,
            self.backing.applier().hub(),
            &policy,
        )
    }

    /// Answer the caller a delivery belongs to, gated against a fresh
    /// barrier.
    fn answer(&mut self, delivery: coord_collector::Delivery) {
        // A late release has contradicted an answer this node gave from
        // its own record (task-d12), or this voter holds two decisions of
        // one command (task-d14), and the pass ends in the stop. Until it
        // does, nothing more goes out: not the rest of the voter's batch,
        // and not what the parked frames or the records settle.
        if self.answered_otherwise.is_some()
            || self.admission_halt.is_some()
            || self.cycle_halt.is_some()
            || self.caught_up_otherwise.is_some()
        {
            return;
        }
        let fresh = self.policy_open();
        let policy = answer_policy(self.backing.applier(), fresh, self.policy_fresh_until());
        let now = self.now_millis();
        let delivery = match self.frontend.frontend.deliver_at(now, delivery, &policy) {
            Delivered::Answer(delivery) => delivery,
            // This node has not projected the caller's session yet
            // (task-d93). The caller's stream stays held, and
            // `release_held` answers it once the projection shows the
            // session or the hold's deadline passes.
            Delivered::Held => return,
            // The session this caller's credential named was not
            // established. Its bind stream ends with no answer, and the
            // connection closes at the next turn as a bind refused at
            // once does (`close_unbound`): left open, the caller waited
            // out its whole bind timeout for the close that says why,
            // holding its dial (#323 review).
            Delivered::Unbound {
                connection,
                retry_key,
                reason,
            } => {
                // Said on this node's log for the same reason a refused
                // bind is: the caller is told only that it has no
                // session, so an operator who cannot see why has nothing
                // to go on.
                eprintln!("a session was not established: {reason:?}");
                if let Ok(held) = self.frontend.pending.take(connection, &retry_key) {
                    drop(held);
                }
                self.frontend.counts.unreturnable += 1;
                self.unbound_closes.push((connection, reason));
                return;
            }
        };
        self.write_answer(delivery);
    }

    /// The disclosures the frontend's gate held for this node's
    /// projection that can go out now (task-d93): once the projection
    /// shows the caller's session, or at the hold's deadline as
    /// `Pending`.
    ///
    /// A held disclosure is gated again against the barrier `answer`
    /// gates with ([`answer_policy`]), looked at again now.
    fn release_held(&mut self) {
        if !self.frontend.frontend.holds_any() {
            return;
        }
        if self.answered_otherwise.is_some()
            || self.admission_halt.is_some()
            || self.cycle_halt.is_some()
            || self.caught_up_otherwise.is_some()
        {
            return;
        }
        let fresh = self.policy_open();
        let policy = answer_policy(self.backing.applier(), fresh, self.policy_fresh_until());
        let now = self.now_millis();
        for delivery in self.frontend.frontend.release_held(now, &policy) {
            self.write_answer(delivery);
        }
    }

    /// Whether a caller's frame that arrived at `arrival` and names a
    /// past invocation waits for a cut before anything answers it (#312
    /// finding 1, task-d145): this process votes, no ask sent at or after
    /// `arrival` has been answered into its store, and the allowance from
    /// `arrival` has not run.
    ///
    /// A revocation the domain completed before the caller asked is in
    /// this voter's policy once such an ask's answer is, however fresh
    /// the policy otherwise looks; past the allowance with no cut, the
    /// policy is stale ([`Recency::fresh`] stamps the same asks), so what
    /// is answered then discloses nothing. A process with no voter has
    /// no cut to take, and its policy is never fresh.
    fn owes_cut(&self, arrival: std::time::Instant) -> bool {
        self.election.is_some()
            && !self.recency.cut(arrival)
            && arrival.elapsed() <= self.recency.allowance
    }

    /// Hold `event`, a caller's frame naming a past invocation, for its
    /// cut ([`Self::owes_cut`]), and have an ask go out for one.
    fn fence(&mut self, arrival: std::time::Instant, connection: u64, event: TransportEvent) {
        self.recency.want_cut(arrival);
        self.fenced.push(Fenced {
            arrival,
            connection,
            event,
        });
    }

    /// Handle again the frames held for a cut (task-d145) that no longer
    /// owe one: their cut is reached, and they are answered under the
    /// policy as it is now, or their allowance has run, and the policy
    /// they are answered under is stale.
    ///
    /// Handled again rather than answered from what was read at
    /// arrival: the cut is what makes a revocation the domain completed
    /// before the caller asked visible here, so only a read after it may
    /// disclose.
    fn release_fenced(&mut self, transport: &mut Transport, clock: &impl Fn() -> u64) {
        if self.fenced.is_empty() {
            return;
        }
        self.refresh_recency(std::time::Instant::now());
        let (due, waiting): (Vec<Fenced>, Vec<Fenced>) = std::mem::take(&mut self.fenced)
            .into_iter()
            .partition(|fenced| !self.owes_cut(fenced.arrival));
        self.fenced = waiting;
        for fenced in due {
            self.on_transport(transport, fenced.event, clock);
        }
    }

    /// When the first frame or watch held for a cut runs out of its
    /// allowance (task-d145).
    fn fenced_deadline(&self) -> Option<std::time::Instant> {
        self.fenced
            .iter()
            .map(|f| f.arrival)
            .chain(self.watch_cuts.values().map(|&(arrival, _)| arrival))
            .min()
            .map(|arrival| arrival + self.recency.allowance)
    }

    /// Write a gated delivery on the stream its caller is waiting on.
    fn write_answer(&mut self, delivery: coord_collector::Delivery) {
        match self
            .frontend
            .pending
            .take(delivery.connection, &delivery.retry_key)
        {
            Ok(Held { responder, read }) => {
                self.frontend.counts.released += 1;
                self.frontend.answered(&responder, read);
                // The caller is answered on the stream it asked on, at
                // the loop's next hand-off (task-d115, lever 8).
                self.answering_since
                    .get_or_insert_with(std::time::Instant::now);
                self.answering.push((responder, delivery.frame));
            }
            Err(_) => {
                // Nothing is waiting: the caller went away, or resolved
                // the result by identity instead. The release stands.
                self.frontend.counts.unserved += 1;
            }
        }
    }

    fn on_transport(
        &mut self,
        transport: &mut Transport,
        event: TransportEvent,
        clock: &impl Fn() -> u64,
    ) {
        match event {
            TransportEvent::ApiRequest {
                connection,
                lane,
                identity,
                frame,
                responder,
            } => {
                // A collector's submission is a voter's work, not a
                // caller's request, and it takes the same door a local
                // one does. Everything else is a client's frame.
                if (frame.kind == KIND_SUBMIT
                    || frame.kind == KIND_READ
                    || frame.kind == KIND_FRESHNESS)
                    && is_collector(identity.role)
                {
                    self.frontend.counts.api_frames.from_collectors += 1;
                }
                if frame.kind == KIND_SUBMIT && is_collector(identity.role) {
                    self.on_remote_submission(transport, identity.role, &frame, connection);
                    drop(responder);
                    return;
                }
                // A collector's read for this voter as the leader it
                // follows (task-d50): answered on the link, like evidence.
                if frame.kind == KIND_READ && is_collector(identity.role) {
                    self.on_remote_read(transport, &frame, connection);
                    drop(responder);
                    return;
                }
                // A voter's progress report for this voter as the leader
                // it follows (task-d172): read, never answered.
                if frame.kind == KIND_FRESHNESS
                    && frame.version == coord_collector::VERSION_PROGRESS
                    && is_collector(identity.role)
                {
                    self.on_remote_progress(identity.collector_of, &frame);
                    drop(responder);
                    return;
                }
                // A voter's freshness ask for this voter as the leader it
                // follows (#320): answered on the link, as a read is.
                if frame.kind == KIND_FRESHNESS && is_collector(identity.role) {
                    self.on_remote_freshness_ask(transport, &frame, connection);
                    drop(responder);
                    return;
                }
                let health = ClockHealth::healthy(clock(), CLOCK_UNCERTAINTY_SECONDS);
                // Only a bound connection's frame names an invocation this
                // node acts on: an unbound one's is refused whatever it
                // names, so it is not decoded for it (task-d122).
                let retry_key = self
                    .frontend
                    .frontend
                    .binding(connection.0)
                    .and_then(|_| invocation_of(&frame));
                // A frame naming a past invocation is answered from what
                // that invocation produced, and a voter answers that only
                // past a cut taken after the frame arrived (#312 finding
                // 1, task-d145). A resolve always names one; a request
                // does when this process's collector retains its outcome,
                // or (below) when this voter's store holds its record.
                let arrival = responder.received();
                let owes_cut = self.owes_cut(arrival);
                if owes_cut
                    && retry_key.is_some_and(|key| {
                        frame.kind == coord_types::wire_v1::MessageKind::ResolveRequest as u16
                            || self
                                .frontend
                                .frontend
                                .dispatcher()
                                .collector()
                                .retains(&key)
                    })
                {
                    self.fence(
                        arrival,
                        connection.0,
                        TransportEvent::ApiRequest {
                            connection,
                            lane,
                            identity,
                            frame,
                            responder,
                        },
                    );
                    return;
                }
                // A request this domain has already executed is answered
                // from its durable record rather than submitted again.
                //
                // The collector's retained results live in one process's
                // memory, so after a restart an ordinary client retry
                // would be new work to it: it would be proposed a second
                // time, and a replica that has executed it already has
                // nothing new to order -- the applier would hand back the
                // outcome at the position the command already has, which
                // is not the position the replica's learner is waiting
                // to fill. The record the command left behind is what
                // answers, before anything is submitted, and it is gated
                // on the way out exactly as a fresh result is: a
                // permission lost since it executed protects what it
                // produced.
                let retained = self.retained(&health, connection.0, &frame);
                // Answered from its record only past a cut (#312 finding
                // 1, task-d145): what was read here is dropped, and read
                // again when the frame is handled again.
                if owes_cut && retained.is_some() {
                    self.fence(
                        arrival,
                        connection.0,
                        TransportEvent::ApiRequest {
                            connection,
                            lane,
                            identity,
                            frame,
                            responder,
                        },
                    );
                    return;
                }
                // Counted once, when it is handled for good.
                self.frontend.counts.api_frames.requests += 1;
                if let Some(answer) = retained {
                    self.frontend.counts.released += 1;
                    self.frontend.answered(&responder, false);
                    self.respond_from_pass(responder, answer);
                    return;
                }
                // Admission is the frontend's decision about this frame:
                // verified and admitted, answered, or refused at the door.
                self.recorder.entered(Stage::Admission);
                let started = std::time::Instant::now();
                let now = self.now_millis();
                let refused_before = self.admission_refusals().total();
                let ingress = self.admit(&health, now, connection.0, &frame);
                // A refused binding is the one refusal an operator
                // cannot diagnose from the outside: the caller is told
                // only that it was refused, deliberately, because
                // whether a token was wrong or merely late is not
                // something an unbound caller may distinguish. The
                // reason is a bounded enum with nothing of the caller
                // in it, so this node says it on its own log.
                if let coord_session::Ingress::Rejected(reason) = &ingress {
                    eprintln!("a binding was refused: {reason:?}");
                }
                let decided = step(ingress, retry_key);
                // Refused at the door: the stream closed, or the gate
                // answered with a refusal (the admission rate above all,
                // which the caller sees as `BACKPRESSURE` and retries).
                if refused_at_admission(
                    matches!(decided, Step::Close { .. }),
                    refused_before,
                    self.admission_refusals().total(),
                ) {
                    self.recorder.refused(Stage::Admission);
                } else {
                    self.recorder.completed(Stage::Admission, started.elapsed());
                }
                self.carry_out(transport, connection, decided, responder);
            }
            // A connection closed before negotiation reached a lane never
            // had a `Connected`, so there is nothing of it to forget; and
            // anyone can cause one with a handshake, so it costs the loop
            // nothing (task-d122).
            TransportEvent::Closed { lane: None, .. } => {}
            TransportEvent::Closed { connection, .. } => {
                self.links_moved = true;
                // Both sides of the same closing: the frontend forgets
                // the binding and the watches, and every stream this
                // connection held is released rather than dropped, so
                // nothing waits out a deadline for an answer that is no
                // longer coming.
                self.frontend
                    .frontend
                    .on_connection_closed(connection.0, self.backing.applier().hub());
                for held in self.frontend.pending.close(connection.0) {
                    drop(held);
                }
                self.frontend.watches.close_connection(connection.0);
                self.fenced
                    .retain(|fenced| fenced.connection != connection.0);
                self.watch_cuts.retain(|(c, _), _| *c != connection.0);
            }
            // A voter answering a submission this process's collector
            // made. It is evidence, and it is counted by the identity
            // the transport bound the link to -- never by anything the
            // frame says about itself.
            TransportEvent::ApiDelivery {
                provenance, frame, ..
            } => match provenance {
                Some(provenance) if provenance.is_voter() => {
                    self.on_frame_from_voter(provenance, &frame);
                    self.send_read_orders(transport);
                }
                // A peer holding no replica identity is not a voter, so
                // what it delivered is not evidence of anything; nor is
                // an observer's or learner's, whose replica may be any.
                _ => self.frontend.counts.unserved += 1,
            },
            // A caller's plane carries no protocol traffic.
            TransportEvent::PeerFrame { .. } => {
                self.frontend.counts.unserved += 1;
            }
            TransportEvent::Connected { .. } => self.links_moved = true,
        }
    }

    /// One event from the peer plane.
    ///
    /// Everything here belongs to a voter: a proposal, a vote, an
    /// adoption, a recovery summary. There is no caller's stream to
    /// answer and no session to forget, which is why it is a different
    /// handler and not a branch of the api one.
    fn on_peer_plane(&mut self, api: &Transport, event: TransportEvent) {
        match event {
            TransportEvent::PeerFrame {
                provenance,
                payload,
                ..
            } => {
                let Backing::Voting(voter) = &mut self.backing else {
                    // A process that runs no voter has no use for
                    // protocol traffic, and should not have a peer plane
                    // at all.
                    self.frontend.counts.unserved += 1;
                    return;
                };
                // Peer access is never a vote (design Section 10.1): an
                // observer's or learner's frame is counted and dropped
                // here, as `Voter::on_peer` would drop it, never read as
                // the voter its replica names.
                if !provenance.is_voter() {
                    self.frontend.counts.unserved += 1;
                    return;
                }
                // The payload as it arrived, not re-framed. A machine
                // consumes the consensus message itself; the frame
                // around it is the transport's, and the transport has
                // already refused any kind or version that is not this
                // build's peer evidence.
                let now = MonotonicMillis::new(
                    u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
                );
                match voter.on_peer(provenance, payload) {
                    Ok(mut out) => {
                        // A confirmation, or what the frame executed, may
                        // be what a held read waited for (task-d50).
                        out.absorb(voter.pump_reads(now));
                        let provenance = voter.provenance();
                        // Before the frame's output reaches the collector
                        // beside this voter: evidence the step that
                        // activated a ballot produced is counted under
                        // that ballot, not refused as the old one's.
                        self.frontend.follow(
                            voter.node().machine().active(),
                            voter.node().answer_on_release(),
                            voter.node().batched_round(),
                        );
                        self.carry(api, out, provenance);
                    }
                    Err(e) => self.stop_on(e, "this voter cannot carry out a peer's frame"),
                }
            }
            // A connection ended. Nothing is remembered about which one:
            // whether this process can still reach a voter is the
            // transport's own answer, from whether a connection is
            // holding that link's lane, and in a full mesh one
            // connection of every pair is closed as soon as the two
            // meet. Re-dialling here would answer that with a storm, so
            // it is the re-dial schedule's (`Domain::redial`, on the
            // loop's next pass): a voter whose link is still held after
            // this close costs nothing, and one that lost it is dialled
            // at the floor, jittered. What does happen here is the
            // report: the count of voters held
            // is what an operator reads to see a mesh form, and it is
            // said again whenever a connection's coming or going
            // changed it.
            // A new link from or to a voter: what it said about features
            // before is forgotten -- a restart draws only new links -- and
            // it is told this voter's (task-d99).
            TransportEvent::Connected { identity, .. } => {
                self.links_moved = true;
                if let Some(plane) = &mut self.plane {
                    plane.report();
                }
                // Only a voter's link: an observer or learner holds a
                // link of its own, and what it says is no voter's.
                if let (Some(peer), Backing::Voting(voter)) =
                    (linked_voter(&identity), &mut self.backing)
                {
                    match voter.peer_linked(peer) {
                        Ok(out) => {
                            let provenance = voter.provenance();
                            self.carry(api, out, provenance);
                        }
                        Err(e) => self.stop_on(e, "this voter cannot answer a new link"),
                    }
                }
            }
            TransportEvent::Closed { .. } => {
                self.links_moved = true;
                if let Some(plane) = &mut self.plane {
                    plane.report();
                }
            }
            // A voter's plane carries no requests and no deliveries.
            TransportEvent::ApiRequest { .. } | TransportEvent::ApiDelivery { .. } => {
                self.frontend.counts.unserved += 1;
            }
        }
    }

    /// Record that the voter stops on `error`, met while `doing` on a path
    /// that cannot end the loop itself; the loop ends at the top of its
    /// next pass. The first reason recorded is the one said.
    fn stop_on(&mut self, error: DriveError, doing: &str) {
        if self.stopping.is_some() {
            return;
        }
        self.stopping = Some(match error {
            DriveError::Fenced(what) => Stopping::Fenced(what),
            other => Stopping::Failed(format!("{doing}: {other}; this voter stops")),
        });
    }

    /// A submission a collector in another process made.
    ///
    /// The same door the local route uses: the role is the one the
    /// transport bound to that peer's certificate, and the frame is
    /// admitted or refused by the same boundary.
    fn on_remote_submission(
        &mut self,
        api: &Transport,
        role: coord_types::wire_v1::PeerRole,
        frame: &Frame,
        from: coord_transport::ConnectionId,
    ) {
        let Backing::Voting(voter) = &mut self.backing else {
            self.frontend.counts.unserved += 1;
            return;
        };
        // The connection is remembered, not the responder: a submission
        // is not a request and its evidence is not a reply. The stream
        // it arrived on is closed at once, and what this voter
        // eventually has to say goes back on the link as its own
        // delivery, whenever the outbox releases it.
        match voter.on_submission(role, frame, coord_daemon::voter::Origin::Connection(from.0)) {
            Ok(Ok(out)) => {
                let provenance = voter.provenance();
                self.carry(api, out, provenance);
            }
            // A refusal at the machine's door still told this voter
            // where the command came from -- a duplicate submission is
            // exactly the case where the evidence went out before the
            // submitter was known -- so what was held is tried again
            // either way.
            Ok(Err(why)) => {
                let said = format!("{why:?}");
                if let Some(n) = self.recurring.seen(&said) {
                    eprintln!("this voter refused a collector's submission: {said} ({n} so far)");
                }
                self.frontend.counts.refused += 1;
            }
            Err(e) => self.stop_on(e, "this voter cannot carry out a submission"),
        }
        self.route_parked(api);
    }

    fn carry_out(
        &mut self,
        transport: &Transport,
        connection: coord_transport::ConnectionId,
        decided: Step,
        responder: Responder,
    ) {
        match decided {
            Step::Answer(frame) => {
                self.respond_from_pass(responder, frame);
            }
            Step::Hold(key) => {
                // A retry held behind its invocation in flight, counted
                // with the writes.
                let held = Held {
                    responder,
                    read: false,
                };
                if let Some(displaced) = self.frontend.pending.hold(connection.0, key, held) {
                    drop(displaced);
                }
            }
            Step::Submit(plan) => {
                // The stream is held before the frame goes out, not
                // after: evidence can come back faster than this task
                // returns, and a delivery that arrived first would find
                // nothing waiting and be dropped.
                let held = Held {
                    responder,
                    read: false,
                };
                if let Some(displaced) =
                    self.frontend
                        .pending
                        .hold(connection.0, plan.retry_key, held)
                {
                    drop(displaced);
                }
                let command = plan.command;
                let out = fanout::dispatch(
                    &self.frontend.membership,
                    transport,
                    self.frontend
                        .local
                        .as_ref()
                        .map(|l| l as &dyn fanout::LocalIngress),
                    &plan,
                );
                self.record_offer(command, &out);
            }
            Step::Read(plan) => {
                // Held before the read goes out, as a submission is: the
                // leader beside this collector answers within this call.
                let held = Held {
                    responder,
                    read: true,
                };
                if let Some(displaced) =
                    self.frontend
                        .pending
                        .hold(connection.0, plan.retry_key, held)
                {
                    drop(displaced);
                }
                self.send_read(transport, *plan);
            }
            Step::Watch {
                watch_id,
                registration,
            } => {
                self.frontend.counts.watches += 1;
                self.open_watch(connection.0, watch_id, registration, responder);
            }
            Step::Close { code, reason } => {
                drop(responder);
                transport.disconnect(connection, code, reason);
            }
        }
    }

    /// Take over the stream a watch was opened on: replay what the
    /// registration named from a snapshot, then keep the stream for the
    /// life of the subscription.
    ///
    /// The hub attached the watch at the frontier it had when the open
    /// was decided and queued everything above it from that moment.
    /// What is below the frontier is not the hub's to produce -- it is
    /// history, and it is read here out of one pinned snapshot, in
    /// revision order, into the same watch. Only when that is done does
    /// the subscription become live, so the caller sees one gap-free
    /// sequence across the handover rather than the live tail first and
    /// the backlog after it.
    ///
    /// A replay that cannot be completed ends the subscription rather
    /// than starting it live: a watch that silently began above its
    /// requested revision would be a skipped change, which is exactly
    /// what a resumable stream may not do.
    fn open_watch(
        &mut self,
        connection: u64,
        watch_id: u64,
        registration: coord_storage::watch::Registration,
        responder: Responder,
    ) {
        let hub = self.backing.applier().hub().clone();
        // The namespace the open named, from the frontend that admitted
        // it. A watch this frontend does not know is not one this
        // process may serve output for.
        let Some(namespace) = self.frontend.frontend.watch_namespace(connection, watch_id) else {
            self.frontend.counts.unserved += 1;
            drop(responder);
            return;
        };
        if let Some((from, through)) = registration.replay {
            use coord_storage::watch::ReplayFromViewError;
            use coord_types::wire_v1::WatchCloseReasonV1;
            // One snapshot for the whole replay. Reading history out of
            // several would be reading it at several execution points,
            // and a watch that spanned them would be neither a complete
            // history nor a resumable one.
            let failure = match self.backing.applier().store().reader().snapshot() {
                Err(e) => Some((WatchCloseReasonV1::SourceLost, format!("{e:?}"))),
                Ok(gated) => match coord_storage::watch::replay_from_view(
                    &hub,
                    gated.view(),
                    registration.id,
                    namespace,
                    from,
                    through,
                ) {
                    Ok(()) => None,
                    // The revision was retained when the hub attached
                    // the watch and compacted before it was read. The
                    // client is told which, because the two have
                    // different resumptions: a compacted start needs a
                    // fresh list, a lost source needs another replica.
                    Err(ReplayFromViewError::Compacted { floor }) => Some((
                        WatchCloseReasonV1::Compacted,
                        format!("below the retention floor {}", floor.get()),
                    )),
                    Err(e) => Some((WatchCloseReasonV1::SourceLost, format!("{e:?}"))),
                },
            };
            if let Some((reason, why)) = failure {
                eprintln!("a watch could not be replayed from {}: {why}", from.get());
                self.forget_watch(connection, watch_id, &hub);
                let close = MessageV1::WatchClose(coord_types::wire_v1::WatchCloseV1 {
                    watch_id,
                    reason,
                    last_complete_revision: None,
                })
                .encode()
                .expect("bounded");
                // Written off the loop, as every watch frame is.
                self.frontend.watches.close_with(responder, vec![close]);
                return;
            }
        }
        // A watch that replays history delivers nothing on a voter,
        // history or live, until a cut taken after it was asked for
        // (task-d145): the history was produced before the caller asked,
        // as a retained result was. One that starts at the frontier is
        // live output, under the allowance's bound.
        if let (true, Some((from, _))) = (self.election.is_some(), registration.replay) {
            let arrival = responder.received();
            self.recency.want_cut(arrival);
            // Nothing is delivered before the cut, so the watch resumes
            // where it asked to start: after the revision before it.
            let resume = coord_types::ids::KvRevision::new(from.get().saturating_sub(1)).ok();
            self.watch_cuts
                .insert((connection, watch_id), (arrival, resume));
        }
        if self
            .frontend
            .watches
            .start((connection, watch_id), responder)
        {
            // The frontend refuses a second open under a live
            // identifier, so this cannot be a live subscription's
            // stream. The displaced worker drains the frames it was
            // handed and finishes the stream.
            self.frontend.counts.watches_lost += 1;
        }
    }

    /// Cancel a watch at the hub and drain it, so both the hub and the
    /// frontend forget the subscription.
    ///
    /// The frames the drain produces are discarded deliberately: this is
    /// the path where the daemon has its own close to write, and a
    /// client that received two closes for one watch would have to
    /// decide which one to resume from.
    /// One bounded pump of a watch, under this node's policy as it
    /// stands right now. Each pump looks again: the pass's earlier pumps
    /// take time too (#320, Codex review).
    fn pump_watch(
        &mut self,
        health: &ClockHealth,
        connection: u64,
        watch_id: u64,
        hub: &coord_storage::WatchHub,
    ) -> Vec<Vec<u8>> {
        // Before its cut a watch gets nothing, and the hub keeps what it
        // is owed (task-d145). Past the allowance with no cut, it ends
        // here as source-lost at the revision it resumes after, whether
        // or not anything it matches has happened since: a stale policy
        // closes a watch only when a batch reaches authorization, so an
        // empty replay would otherwise stay open, or get progress (Astra
        // on #418).
        if let Some(&(arrival, resume)) = self.watch_cuts.get(&(connection, watch_id)) {
            // Cancelled by its caller while it waited, which was
            // answered `Cancelled` on the caller's own stream: nothing
            // more is said on this one, and the frontend forgets it so
            // the worker ends the stream now (Astra on #418).
            if !self
                .frontend
                .frontend
                .dispatcher()
                .holds_watch(connection, watch_id)
            {
                self.watch_cuts.remove(&(connection, watch_id));
                self.frontend
                    .frontend
                    .cancel_watch(connection, watch_id, hub);
                return Vec::new();
            }
            if !self.recency.cut(arrival) {
                if arrival.elapsed() <= self.recency.allowance {
                    return Vec::new();
                }
                self.watch_cuts.remove(&(connection, watch_id));
                // Ended here, if it is still a subscription at all.
                if !self
                    .frontend
                    .frontend
                    .cancel_watch(connection, watch_id, hub)
                {
                    return Vec::new();
                }
                let close = MessageV1::WatchClose(coord_types::wire_v1::WatchCloseV1 {
                    watch_id,
                    reason: coord_types::wire_v1::WatchCloseReasonV1::SourceLost,
                    last_complete_revision: resume,
                })
                .encode()
                .expect("bounded");
                return vec![close];
            }
            self.watch_cuts.remove(&(connection, watch_id));
        }
        let fresh = self.policy_open();
        let policy = Fresh {
            source: StorePolicySource {
                store: self.backing.applier().store(),
                budget: ViewBudget::default(),
            },
            fresh,
            until: None,
        };
        self.frontend
            .frontend
            .pump_watch(health, connection, watch_id, hub, &policy)
    }

    fn forget_watch(&mut self, connection: u64, watch_id: u64, hub: &coord_storage::WatchHub) {
        self.watch_cuts.remove(&(connection, watch_id));
        self.frontend
            .frontend
            .cancel_watch(connection, watch_id, hub);
        self.frontend.watches.end((connection, watch_id));
    }

    /// Hand what the hub has for each live watch to the watch's worker,
    /// which writes it onto the watch's stream off this loop (#312
    /// finding 2).
    ///
    /// Called every time round the loop rather than when something looks
    /// like it produced events. A revision reaches the hub from applying
    /// a command, and a follower applies commands it learned from its
    /// peers, which is not work this process's own turn reports; a pump
    /// conditioned on local progress would deliver a follower's watches
    /// only when that node happened to have business of its own.
    ///
    /// One bounded pump reads one fresh authorization barrier and
    /// authorizes exactly the batches it selected under it, so a
    /// permission lost mid-subscription stops the very next batch.
    ///
    /// Nothing here waits. A watch whose worker is still writing what it
    /// was handed is not pumped: what it is owed stays in the hub, whose
    /// queue is bounded per watch and closes a watch that overflows it as
    /// a slow consumer, and the worker wakes the loop once it has room. A
    /// pass pumps each watch once at most, and stops after
    /// [`crate::delivery::PUMPS_PER_PASS`] pumps that selected output; a
    /// pass that stopped short, or selected anything, has the loop take
    /// another at once, so a backlog drains without waiting for the next
    /// event and without holding up the voter's turns.
    fn pump_watches(&mut self, health: &ClockHealth) {
        let hub = self.backing.applier().hub().clone();
        // A watch whose write failed has nobody to deliver to. The
        // subscription ends with its stream: a hub that kept queueing for
        // it would be a queue filling on behalf of a consumer that is
        // gone.
        for (connection, watch_id) in self.frontend.watches.take_lost() {
            self.frontend.counts.watches_lost += 1;
            self.forget_watch(connection, watch_id, &hub);
        }
        self.frontend.counts.watch_frames = self.frontend.watches.written();
        if self.frontend.watches.is_empty() {
            return;
        }
        let order = self.frontend.watches.order();
        let mut selected = 0;
        let mut reached = None;
        let mut short = false;
        for (connection, watch_id) in order {
            if selected == crate::delivery::PUMPS_PER_PASS {
                short = true;
                break;
            }
            reached = Some((connection, watch_id));
            if let Some(room) = self.frontend.watches.room((connection, watch_id)) {
                let frames = self.pump_watch(health, connection, watch_id, &hub);
                if !frames.is_empty() {
                    selected += 1;
                    room.send(frames);
                }
            }
            // Whether the subscription is over is the frontend's answer:
            // the close went out in what was just handed over, or the
            // client cancelled on a stream of its own, and the close it
            // was acknowledged with is written there. Either way the
            // worker ends the stream orderly, once it has written what
            // it holds, rather than as a reset.
            if self
                .frontend
                .frontend
                .watch_namespace(connection, watch_id)
                .is_none()
            {
                self.frontend.watches.end((connection, watch_id));
            }
        }
        self.frontend.watches.passed(reached, short, selected > 0);
    }
}

/// Dial `peer` as `role` on `lane`, trying each address it lists.
///
/// A catalog entry names every address a node can be found at, and a
/// node has two listeners. Which address serves which plane is settled
/// here: the planes negotiate different ALPNs, so an address that is the
/// wrong one for this role simply fails to negotiate and the next is
/// tried. The identity expected on the other end is the committed one
/// throughout, so a certificate that is not this domain's voter at its
/// committed incarnation fails the handshake whichever address answered.
///
/// A dial that reaches no address keeps every address's error, so that
/// what is said is why the address that serves this plane failed, and
/// not the other listener's refusal of it (task-d16).
async fn dial(
    transport: &coord_transport::Dialer,
    peer: &crate::peers::Peer,
    me: Option<coord_types::ids::ReplicaIncarnation>,
    role: coord_types::wire_v1::PeerRole,
    lane: coord_transport::Lane,
) -> Result<coord_transport::ConnectionId, Unreached> {
    let expected = coord_transport::BoundIdentity {
        role: coord_types::wire_v1::PeerRole::Voter,
        replica: Some(peer.replica),
        incarnation: Some(peer.incarnation),
        collector_of: None,
        capabilities: Vec::new(),
    };
    let mut failed = Vec::new();
    for (address, server_name) in &peer.addresses {
        match transport
            .connect(*address, server_name, role, me, lane, expected.clone())
            .await
        {
            Ok(connection) => return Ok(connection),
            Err(e) => failed.push((*address, e)),
        }
    }
    Err(Unreached(failed))
}

/// Why a dial reached none of a peer's addresses: each address's own
/// error, in the order they were tried (task-d16).
#[derive(Debug)]
struct Unreached(Vec<(std::net::SocketAddr, coord_transport::TransportError)>);

impl std::fmt::Display for Unreached {
    /// The failures of the addresses that could have served this dial.
    ///
    /// An address that answered for the other plane is left out: a node
    /// lists both of its listeners without saying which is which, so one
    /// of them refuses every dial by design, and its refusal says nothing
    /// about whether the node can be reached. Said in its place, it hid
    /// the error that did.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0.is_empty() {
            return f.write_str("no address listed");
        }
        let failures: Vec<_> = self
            .0
            .iter()
            .filter(|(_, e)| !matches!(e, coord_transport::TransportError::WrongPlane))
            .collect();
        if failures.is_empty() {
            return f.write_str("every address listed serves the other plane");
        }
        for (i, (address, e)) in failures.into_iter().enumerate() {
            if i > 0 {
                f.write_str("; ")?;
            }
            write!(f, "{address}: {e:?}")?;
        }
        Ok(())
    }
}

/// The peer a protocol frame may actually be sent to.
///
/// `None` when the committed configuration does not name that replica a
/// voter of this domain, or names it at another generation than the one
/// the machine asked for. Either way the frame is not sent: a protocol
/// frame reaching a generation the cluster has replaced is a vote from
/// a node that is no longer this node.
fn addressed(
    membership: &Membership,
    to: coord_core::effect::PeerId,
) -> Option<coord_core::effect::PeerId> {
    let incarnation = membership.voter_incarnation(&to.replica)?;
    let open = to.incarnation == coord_types::ids::ReplicaIncarnation::ZERO;
    (open || to.incarnation == incarnation).then_some(coord_core::effect::PeerId {
        replica: to.replica,
        incarnation,
    })
}

/// The first four bytes of a command identity, as the stop names it.
fn short_hex(command: &CommandId) -> String {
    command.as_bytes()[..4]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Why a node stopped on a release its own execution contradicts.
fn say_diverged(description: &str) {
    eprintln!("{description}");
}

/// What a node that stops on `mismatch` prints (task-d17).
///
/// The first line keeps the prefix every earlier stop printed,
/// `this node stopped: release-record-mismatch(<8 hex>)`, so what
/// searches for it still finds it; everything after it says what was
/// compared. "In another order" is said only when the two positions
/// differ: a disagreement at one position is the command producing
/// something else there, not the commands being ordered otherwise.
fn describe_divergence(
    mismatch: &coord_collector::Mismatch,
    ballot: coord_types::ids::Ballot,
    executed_through: Option<coord_types::ids::ExecutionPosition>,
    rows: &[(CommandId, coord_storage::codecs::ExecutedRecordV1)],
) -> String {
    use coord_collector::MismatchCheck;
    use std::fmt::Write as _;
    let (check, own_is, theirs, whose) = match mismatch.check {
        MismatchCheck::HeldReleaseAgainstRecord => (
            "the leader's release this node held, against this node's own record of the command",
            "record",
            "the leader's release of that command",
            "the leader",
        ),
        MismatchCheck::LateReleaseAgainstAnswer => (
            "a release that arrived after this node answered, against the answer it gave",
            "answer",
            "the leader's release of that command",
            "the leader",
        ),
        MismatchCheck::CatchUpAgainstDonor => (
            "catch-up: the execution a peer served this node with the command, against this \
             node's own execution of it",
            "own execution",
            "the execution of that command a peer served this node to catch up from",
            "that peer",
        ),
        MismatchCheck::DecidedNothingAgainstRelease => (
            "a voter's word that the command was decided as nothing, against the final release \
             or record this node held or answered from",
            "decided nothing",
            "the final release or record of that command",
            "the voter",
        ),
    };
    let why = if mismatch.differs.position {
        format!("so this node executed the domain's commands in another order than {whose}")
    } else {
        format!(
            "at the same position, so this node's execution of that command produced something \
             else than {whose}'s"
        )
    };
    let mut out = format!(
        "this node stopped: release-record-mismatch({}): {theirs} and this node's own execution \
         of it disagree, {why}. Its store holds a history the domain did not decide, and this \
         node does not answer from it",
        short_hex(&mismatch.command)
    );
    let differs = mismatch.differs.names();
    let _ = write!(
        out,
        "\n  compared: {check}\n  command: {}\n  release: {}\n  {own_is}: {}\n  differs: {}",
        coord_collector::trace::command_hex(&mismatch.command),
        said(&mismatch.release),
        said(&mismatch.own),
        if differs.is_empty() {
            "nothing".to_string()
        } else {
            differs.join(", ")
        },
    );
    let _ = write!(
        out,
        "\n  this node: ballot {} leader {} executed_through {}",
        ballot.number,
        hex4(&ballot.leader),
        executed_through.map_or_else(
            || "unknown (no voter runs here)".to_string(),
            |p| p.to_string()
        ),
    );
    let _ = write!(
        out,
        "\n  execution_v1 within {} of positions {} and {} (position revision digest command):",
        coord_daemon::settle::NEAR_POSITIONS,
        mismatch.own.position,
        mismatch.release.position,
    );
    if rows.is_empty() {
        out.push_str("\n    none");
    }
    for (command, record) in rows {
        let _ = write!(
            out,
            "\n    {} {} {} {}",
            record.position,
            revision_text(record.revision),
            digest_hex(&record.result_digest),
            coord_collector::trace::command_hex(command),
        );
    }
    out
}

/// One side of a mismatch, on one line.
fn said(said: &coord_collector::Said) -> String {
    let origin = said.release.map_or_else(
        || "from this node's record".to_string(),
        |r| {
            format!(
                "sender {} epoch {} ballot {} (leader {}) speculative {}",
                hex4(&r.sender),
                r.epoch,
                r.ballot.number,
                hex4(&r.ballot.leader),
                r.speculative,
            )
        },
    );
    format!(
        "{origin} position {} revision {} digest {} response {} bytes",
        said.position,
        revision_text(said.revision),
        digest_hex(&said.result_digest),
        said.response_len,
    )
}

/// A revision as a stop prints it: `-` for none.
fn revision_text(revision: Option<coord_types::ids::KvRevision>) -> String {
    revision.map_or_else(|| "-".to_string(), |r| r.to_string())
}

/// Hex of a digest.
fn digest_hex(digest: &coord_types::identity::Digest32) -> String {
    digest.0.iter().map(|b| format!("{b:02x}")).collect()
}

/// Why a node stopped on two decisions of one command.
fn say_recovery_cycle(commands: &[CommandId]) {
    eprintln!("{}", describe_recovery_cycle(commands));
}

/// What a node that halts on a dependency cycle in a selection prints
/// (task-d21): the prefix, how many entries no order keeps, and the first
/// eight of them in full.
fn describe_recovery_cycle(commands: &[CommandId]) -> String {
    let first = commands.first().map_or_else(String::new, short_hex);
    let named: Vec<String> = commands
        .iter()
        .take(8)
        .map(|c| c.as_bytes().iter().map(|b| format!("{b:02x}")).collect())
        .collect();
    format!(
        "this node stopped: recovery-cycle({first}): the selection it recovered holds a \
         dependency cycle among its entries, which no quorum's order can produce. {} entr{} \
         could not be ordered: {}{}. This node proposes, votes and executes nothing more; the \
         reports it selected from are in its peers' stores",
        commands.len(),
        if commands.len() == 1 { "y" } else { "ies" },
        named.join(", "),
        if commands.len() > 8 { ", ..." } else { "" }
    )
}

fn say_two_decisions(command: &str) {
    eprintln!(
        "this node stopped: incompatible-admission({command}): a selection names other \
         admission facts for that command than this node committed or executed it under, so \
         the domain decided it twice. This node votes, executes and answers nothing more; \
         its store is to be rebuilt from a peer's checkpoint"
    );
}

/// Why a voter stopped on its own fence, and what heals it.
fn say_fenced_stop(what: &str) {
    eprintln!(
        "this voter stopped: {what} was refused by its store's fence, \
         which is at a promise above this voter's ballot. \
         A restart resumes at the promised ballot, as a follower that campaigns"
    );
}

/// The snapshot's reading of a leader's re-send counts (task-d49).
fn resends(
    counts: &coord_consensus::ResendCounts,
    (time, longest): (std::time::Duration, std::time::Duration),
) -> coord_daemon::metrics::Resends {
    coord_daemon::metrics::Resends {
        calls: counts.calls,
        scanned: counts.scanned,
        time,
        longest,
        deferred: counts.deferred,
        topped_up: counts.topped_up,
        decided: counts.decided,
        acknowledged: counts.acknowledged,
        unanswered: counts.unanswered,
        lost: counts.lost(),
        late: counts.late,
        handed_off: counts.handed_off,
        duplicate_votes: counts.duplicate_votes,
        early: counts.early,
    }
}

/// The snapshot's reading of what the fast path did (task-d62).
fn fast_path(counts: &coord_consensus::FastPathCounts) -> coord_daemon::metrics::FastPath {
    coord_daemon::metrics::FastPath {
        missed_path: counts.missed_path,
        missed_deps: counts.missed_deps,
        missed_missing: counts.missed_missing,
        missed_slow_first: counts.missed_slow_first,
        missed_unclassified: counts.missed_unclassified,
        acks: counts.acks,
        acks_reordered: counts.acks_reordered,
    }
}

/// The snapshot's reading of the leader's waits from learned to released
/// (task-d62).
fn release(split: &coord_daemon::learned::ReleaseSplit) -> coord_daemon::metrics::Release {
    coord_daemon::metrics::Release {
        commands: split.commands,
        predecessors: split.predecessors,
        group: split.group,
        journal: split.journal,
        distributions: split.distributions,
    }
}

/// The snapshot's reading of what the journal groups held (task-d84).
fn journal_groups(mix: &coord_storage::GroupMix) -> coord_daemon::metrics::JournalGroups {
    coord_daemon::metrics::JournalGroups {
        protocol: mix.protocol,
        application: mix.application,
        both: mix.both,
        other: mix.other,
        protocol_records: mix.protocol_records,
        payload_records: mix.payload_records,
        application_records: mix.application_records,
    }
}

/// The snapshot's reading of the read barrier's counts (task-d50).
fn reads(counts: &coord_daemon::reads::ReadCounts) -> coord_daemon::metrics::Reads {
    coord_daemon::metrics::Reads {
        served: counts.served,
        refused: counts.refused,
        rounds: counts.rounds,
        confirmed: counts.confirmed,
        waited_confirm_ms: counts.waited_confirm_ms,
        waited_index_ms: counts.waited_index_ms,
        waited_ms: counts.waited_ms,
        waited: counts.waited,
        snapshots: counts.snapshots,
        behind: counts.behind,
    }
}

/// How often the voters marked for replacement are named in the log.
const REPLACE_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

/// The log's lines for the voters marked for replacement (task-d173).
fn replace_lines(
    reading: &coord_daemon::voter::CatchUpReading,
    now: std::time::Instant,
) -> Vec<String> {
    reading
        .replace
        .iter()
        .map(|(voter, mark)| {
            format!(
                "replace: voter {} ran its catch-up reserve out {} s ago and is {} commands \
                 behind; the domain runs one fault short until it catches up. Restart it on \
                 faster hardware or a better link, keeping its store",
                coord_daemon::feature::hex(voter),
                now.saturating_duration_since(mark.since).as_secs(),
                mark.behind
            )
        })
        .collect()
}

/// `coordctl catch-up status`'s text (task-d173): this voter's view, the
/// domain's where it leads.
pub fn catch_up_status_text(
    reading: Option<&coord_daemon::voter::CatchUpReading>,
    now: std::time::Instant,
) -> String {
    use coord_daemon::feature::hex;
    use std::fmt::Write as _;
    let Some(reading) = reading else {
        return "this voter does not lead, or keeps no catch-up reserve: ask the leader\n"
            .to_owned();
    };
    let mut out = String::new();
    let _ = writeln!(
        out,
        "reserve {}",
        reading
            .rate
            .map_or_else(|| "none".to_owned(), |r| format!("{r}/s"))
    );
    for (voter, behind) in &reading.lagging {
        let _ = writeln!(out, "voter {} lagging behind {behind}", hex(voter));
    }
    for (voter, mark) in &reading.replace {
        let _ = writeln!(
            out,
            "voter {} replace behind {} since {} s",
            hex(voter),
            mark.behind,
            now.saturating_duration_since(mark.since).as_secs()
        );
    }
    out
}

/// Whether a progress report came from the collector beside the voter it
/// names (task-d172): the connection's collector certificate names that
/// node, at the incarnation the membership holds for it as a voter now. A
/// connection with no such name, a report for another node, or a
/// collector of a replaced generation is not read.
fn reported_by_its_voter(
    collector_of: Option<(ReplicaId, coord_types::ids::ReplicaIncarnation)>,
    progress: &coord_collector::ProgressV1,
    current: impl Fn(&ReplicaId) -> Option<coord_types::ids::ReplicaIncarnation>,
) -> bool {
    collector_of.is_some_and(|(node, incarnation)| {
        node == progress.replica && current(&node) == Some(incarnation)
    })
}

/// Log what the catch-up reserve changed (task-d172), each with the rate
/// it holds the domain to afterwards, which another voter's reserve may
/// still set.
fn log_reserve<P: Persistence>(voter: &mut Voter<P>, now: std::time::Instant) {
    let changes = voter.take_reserve_changes();
    if changes.is_empty() {
        return;
    }
    let rate = voter.reserve_reading(now).0;
    for change in changes {
        println!("coordd: catch-up reserve: {}", reserve_line(change, rate));
    }
}

/// One reserve change, and the rate the domain is held to after it.
fn reserve_line(change: coord_daemon::reserve::ReserveChange, rate: Option<u32>) -> String {
    use coord_daemon::reserve::ReserveChange;
    let held = rate.map_or_else(
        || "no reserve holds the domain now".to_owned(),
        |r| format!("the domain is held to {r} new commands a second"),
    );
    match change {
        ReserveChange::Started { voter, behind } => format!(
            "voter {} is {behind} commands behind; {held}",
            coord_daemon::feature::hex(&voter)
        ),
        ReserveChange::Closed { voter } => format!(
            "voter {} caught up; {held}",
            coord_daemon::feature::hex(&voter)
        ),
        ReserveChange::Expired { voter, behind } => format!(
            "voter {} still {behind} commands behind after the reserve's bound, and runs \
             behind until it catches up or is replaced; {held}",
            coord_daemon::feature::hex(&voter)
        ),
    }
}

fn hex4(replica: &coord_types::ids::ReplicaId) -> String {
    replica.0[..4].iter().map(|b| format!("{b:02x}")).collect()
}

/// The peer plane's next event, or nothing for ever when there is no
/// peer plane.
///
/// The command a voter's frame is about, where it is about one.
///
/// Read from the frame's own payload rather than tracked beside it, for
/// the same reason [`Domain::owed_to`] does: a second bookkeeping of
/// which frame belongs to which command is a second thing that can be
/// wrong.
fn command_of_frame(frame: &Frame) -> Option<CommandId> {
    match frame.kind {
        KIND_EVIDENCE => coord_consensus::ProtocolMessage::decode(&frame.payload)
            .ok()?
            .command(),
        KIND_RELEASE => decode_release(frame)
            .ok()
            .map(|r| r.established().command()),
        _ => None,
    }
}

/// The signal an operator asks a voter to campaign with (`SIGUSR1`),
/// where the platform has one.
#[cfg(unix)]
type OperatorSignal = tokio::signal::unix::Signal;
/// No such signal off Unix: leadership moves only by election there.
#[cfg(not(unix))]
type OperatorSignal = std::convert::Infallible;

#[cfg(unix)]
fn operator_signal() -> Option<OperatorSignal> {
    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1()) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!("this voter cannot be asked to campaign: {e}");
            None
        }
    }
}

#[cfg(not(unix))]
fn operator_signal() -> Option<OperatorSignal> {
    None
}

/// The next operator request, or never where there is no signal to wait
/// on: a `select!` arm needs a future either way.
/// An operator's request over a node's admin socket (task-d99): one
/// line, answered with text whose first line is `ok` or `refused: ...`.
#[derive(Debug)]
pub struct AdminRequest {
    /// The request line.
    pub line: String,
    /// Where the answer goes.
    pub reply: tokio::sync::oneshot::Sender<String>,
}

/// The longest request line an admin connection may send.
const ADMIN_LINE_BYTES: u64 = 4096;

/// Listen for operators on a Unix socket at `path` (task-d99): local
/// only, and only to whoever the socket's permissions let in, which are
/// set to the owner's alone. A stale socket a crash left is replaced.
#[cfg(unix)]
pub fn listen_admin(
    path: &std::path::Path,
) -> std::io::Result<tokio::sync::mpsc::Receiver<AdminRequest>> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

    if let Ok(meta) = std::fs::symlink_metadata(path)
        && meta.file_type().is_socket()
    {
        std::fs::remove_file(path)?;
    }
    // Bound inside a directory only the owner may enter, made private
    // before the socket exists, and then moved into place: the socket is
    // never reachable under the process's umask (the state directory's
    // own mode is not this node's to set).
    let parent = path.parent().unwrap_or_else(|| std::path::Path::new("."));
    let private = parent.join(format!(".admin-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&private);
    std::fs::create_dir(&private)?;
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700))?;
    let staged = private.join("admin.sock");
    let bound = tokio::net::UnixListener::bind(&staged).and_then(|listener| {
        std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o600))?;
        std::fs::rename(&staged, path)?;
        Ok(listener)
    });
    let _ = std::fs::remove_dir_all(&private);
    let listener = bound?;
    let (requests, admin) = tokio::sync::mpsc::channel(8);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                // A persistent error (out of descriptors) is not retried
                // in a spin.
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            };
            let requests = requests.clone();
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let mut line = String::new();
                let mut reader = tokio::io::BufReader::new(read.take(ADMIN_LINE_BYTES));
                if reader.read_line(&mut line).await.is_err() {
                    return;
                }
                let (reply, answer) = tokio::sync::oneshot::channel();
                if requests
                    .send(AdminRequest {
                        line: line.trim().to_owned(),
                        reply,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
                if let Ok(answer) = answer.await {
                    let _ = write.write_all(answer.as_bytes()).await;
                }
                let _ = write.shutdown().await;
            });
        }
    });
    Ok(admin)
}

/// `coordctl state digest`'s text: one line, the boundary and the root.
fn state_digest_text(root: &coord_checkpoint::StateRoot) -> String {
    use std::fmt::Write as _;

    let mut hex = String::with_capacity(64);
    for byte in root.root.0 {
        let _ = write!(hex, "{byte:02x}");
    }
    format!(
        "position {} revision {} floor {} lease-authority {} rows {} root {hex}\n",
        root.boundary.execution_position.get(),
        root.boundary.kv_revision.get(),
        root.boundary.retention_floor.get(),
        root.boundary.lease_authority.get(),
        root.rows,
    )
}

/// The most sessions one answer lists.
const SESSIONS_LISTED: usize = 1_000;

/// `session list`'s answer: the active sessions as `store` has them, and
/// `more <after>` when there are more than one answer holds.
fn session_list_text<P: Persistence>(
    store: &P,
    after: Option<coord_types::ids::SessionId>,
) -> String {
    use std::fmt::Write as _;

    let Ok(gated) = store.reader().snapshot() else {
        return "refused: this voter's store cannot be read\n".to_owned();
    };
    let page = coord_storage::views::active_sessions_page(gated.view(), after, SESSIONS_LISTED);
    let page = match page {
        Ok(page) => page,
        Err(e) => return format!("refused: this voter's store cannot be read: {e:?}\n"),
    };
    let mut out = String::from("ok\n");
    for (id, record) in page.sessions {
        let principal: String = record
            .principal
            .0
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let _ = writeln!(
            out,
            "session {} principal {principal} expires {}",
            crate::retire::hex(&id),
            record.expires_at
        );
    }
    if let Some(after) = page.next {
        let _ = writeln!(out, "more {}", crate::retire::hex(&after));
    }
    out
}

/// `coordctl feature status`'s text.
pub fn feature_status_text(status: &coord_daemon::feature::FeatureStatus) -> String {
    use coord_daemon::feature::hex;
    use std::fmt::Write as _;

    fn names(set: &std::collections::BTreeSet<coord_types::formats::Feature>) -> String {
        if set.is_empty() {
            return "-".to_owned();
        }
        set.iter().map(|f| f.name()).collect::<Vec<_>>().join(",")
    }
    let mut out = String::new();
    let _ = writeln!(
        out,
        "epoch {} leader {}{}",
        status.epoch.get(),
        status.leader.as_ref().map_or_else(|| "-".to_owned(), hex),
        if status.leading {
            " (this node)"
        } else {
            " (not this node: its view is not the domain's)"
        }
    );
    let _ = writeln!(out, "active {}", names(&status.active));
    let _ = writeln!(
        out,
        "activating {}",
        status.activating.map_or("-", |f| f.name())
    );
    for voter in &status.voters {
        let _ = writeln!(
            out,
            "voter {} advertised {} prepared {} held {}",
            hex(&voter.voter),
            voter
                .advertised
                .as_ref()
                .map_or_else(|| "?".to_owned(), names),
            names(&voter.prepared),
            voter.held.as_ref().map_or_else(|| "?".to_owned(), names),
        );
    }
    out
}

/// The next operator request, or never where there is no admin socket.
async fn next_admin(
    admin: Option<&mut tokio::sync::mpsc::Receiver<AdminRequest>>,
) -> Option<AdminRequest> {
    match admin {
        Some(admin) => admin.recv().await,
        None => std::future::pending().await,
    }
}

async fn next_signal(signal: Option<&mut OperatorSignal>) -> Option<()> {
    match signal {
        #[cfg(unix)]
        Some(s) => s.recv().await,
        #[cfg(not(unix))]
        Some(never) => match *never {},
        None => std::future::pending().await,
    }
}

/// A `select!` arm needs a future either way. A process with no peers
/// must not have its arm resolve immediately -- that would spin the loop
/// -- so it gets one that never completes and the other arms decide.
async fn next_peer_event(plane: Option<&mut PeerPlane>) -> Option<TransportEvent> {
    match plane {
        Some(plane) => plane.transport.next_event().await,
        None => std::future::pending().await,
    }
}

/// Which plane an event arrived on.
enum Arrived {
    /// The api plane: callers and collectors.
    Api(TransportEvent),
    /// The peer plane: this domain's other voters.
    Peer(TransportEvent),
}

/// What one round owes collectors in other processes, by the connection
/// each submitted on, each connection's frames in the order the round
/// made them (task-d115, lever 4). A round reaches a handful of collectors,
/// so a list is searched rather than hashed.
#[derive(Default)]
struct Returning(Vec<(u64, Vec<Vec<u8>>)>);

impl Returning {
    fn push(&mut self, id: u64, frame: Vec<u8>) {
        match self.0.iter_mut().find(|(at, _)| *at == id) {
            Some((_, frames)) => frames.push(frame),
            None => self.0.push((id, vec![frame])),
        }
    }
}

/// Offer frames to the collector on the other end of `id`, and count
/// each one the transport admits by its kind (task-d88's R3).
///
/// Every offer goes through here, a round's first and every repeat of
/// what was kept, so a frame is counted once, when the transport takes
/// it; one it refuses is counted when a later offer is admitted.
fn offer_returned(
    api: &Transport,
    domain: coord_types::DomainId,
    id: u64,
    frames: Vec<Vec<u8>>,
    counts: &mut coord_daemon::metrics::ApiFrames,
) -> Vec<Result<(), coord_transport::Refused>> {
    let kinds: Vec<Returned> = frames.iter().map(|bytes| returned_kind(bytes)).collect();
    let results = api.offer_many(
        coord_transport::Destination::Connection(coord_transport::ConnectionId(id)),
        domain,
        frames,
    );
    for (kind, result) in kinds.iter().zip(&results) {
        if result.is_ok() {
            kind.count(counts);
        }
    }
    results
}

/// The kind of a frame returned to a collector elsewhere, read before
/// the transport takes the bytes (task-d88's R3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Returned {
    FastAck,
    SlowAck,
    LeaderReply,
    OtherEvidence,
    Release,
    ReadAnswer,
    Other,
}

impl Returned {
    fn count(self, counts: &mut coord_daemon::metrics::ApiFrames) {
        let count = match self {
            Returned::FastAck => &mut counts.fast_acks,
            Returned::SlowAck => &mut counts.slow_acks,
            Returned::LeaderReply => &mut counts.leader_replies,
            Returned::OtherEvidence => &mut counts.other_evidence,
            Returned::Release => &mut counts.releases,
            Returned::ReadAnswer => &mut counts.read_answers,
            Returned::Other => &mut counts.other_returned,
        };
        *count += 1;
    }
}

fn returned_kind(bytes: &[u8]) -> Returned {
    use coord_consensus::ProtocolMessage as M;
    let Ok(frame) = one_frame(bytes) else {
        return Returned::Other;
    };
    match frame.kind {
        KIND_EVIDENCE => match M::decode(&frame.payload) {
            Ok(M::FastAck(_)) => Returned::FastAck,
            Ok(M::SlowAck(_)) => Returned::SlowAck,
            Ok(M::LeaderReply { .. }) => Returned::LeaderReply,
            _ => Returned::OtherEvidence,
        },
        KIND_RELEASE => Returned::Release,
        KIND_READ_ANSWER => Returned::ReadAnswer,
        _ => Returned::Other,
    }
}

/// One frame from bytes, through the reader the transport uses.
fn one_frame(bytes: &[u8]) -> Result<Frame, coord_types::wire_v1::WireError> {
    let mut reader = coord_types::wire_v1::FrameReader::new();
    reader.push(bytes)?;
    let frame =
        reader
            .next_frame()?
            .ok_or(coord_types::wire_v1::WireError::LengthBelowMinimum {
                length: bytes.len() as u32,
            })?;
    reader.finish()?;
    Ok(frame)
}

/// A refusal to admit a request the record says may not execute.
fn refusal(command: coord_types::CommandId, detail: &str) -> Option<Vec<u8>> {
    status(command, coord_collector::codes::NOT_ADMITTED, detail)
}

/// An executed command's retained result withheld, in the shape the
/// output gate withholds a live one (task-d23).
fn withheld(command: coord_types::CommandId, detail: &str) -> Option<Vec<u8>> {
    status(command, coord_collector::codes::OUTPUT_WITHHELD, detail)
}

/// A response carrying one frozen code.
fn status(command: coord_types::CommandId, code: u16, detail: &str) -> Option<Vec<u8>> {
    MessageV1::Response(coord_collector::codes::error_response(
        command, code, detail,
    ))
    .encode()
    .ok()
}

/// The invocation a frame names, where it names one.
fn invocation_of(frame: &coord_types::wire_v1::Frame) -> Option<RetryKey> {
    match decode(frame) {
        Ok(MessageV1::Request(request)) => Some(request.retry_key),
        Ok(MessageV1::ResolveRequest(resolve)) => Some(resolve.retry_key),
        _ => None,
    }
}

/// Items one watch pump moves under a single barrier read.
const PUMP_BOUND: usize = 64;

/// How far the local clock may be out before a binding is refused.
const CLOCK_UNCERTAINTY_SECONDS: u64 = 5;

/// Build the peer-plane endpoint on the socket already bound.
///
/// The same binder as the API plane, because the question is the same
/// one: whoever is on the other end is a voter of this domain because
/// the committed configuration says the certificate they presented is,
/// or they are nobody. What differs is the role this node presents and
/// therefore the lanes and the ALPN: a peer connection carries protocol
/// traffic and a client's never does.
pub fn peer_endpoint(
    config: &Config,
    membership: &Membership,
    socket: std::net::UdpSocket,
    me: coord_types::ids::ReplicaId,
) -> Result<Transport, TransportError> {
    endpoint(
        config,
        membership,
        socket,
        coord_types::wire_v1::PeerRole::Voter,
        Some(me),
    )
}

/// Build the API-plane endpoint on the socket already bound.
///
/// The socket is taken rather than re-bound: binding again from the
/// address that was reported would either collide with the socket this
/// process is still holding, or leave a window in which the port was
/// free for another process to take.
///
/// The binder is the committed membership's, so what a peer may act as
/// is decided by the configuration the cluster agreed on and not by what
/// the peer says about itself.
pub fn api_endpoint(
    config: &Config,
    membership: &Membership,
    socket: std::net::UdpSocket,
) -> Result<Transport, TransportError> {
    // No replica identity: an api link is keyed by its connection, so
    // two of them never contend for one lane slot and there is nothing
    // for an identity to settle.
    endpoint(
        config,
        membership,
        socket,
        coord_types::wire_v1::PeerRole::Frontend,
        None,
    )
}

fn endpoint(
    config: &Config,
    membership: &Membership,
    socket: std::net::UdpSocket,
    role: coord_types::wire_v1::PeerRole,
    me: Option<coord_types::ids::ReplicaId>,
) -> Result<Transport, TransportError> {
    let identity = coord_daemon::load_identity(
        &config.identity,
        membership.cluster(),
        membership.domain(),
        coord_transport::role_lanes(role)
            .iter()
            .map(|lane| lane.capability())
            .collect(),
        // One listener, one plane. A voter's listener offers the peer
        // ALPN and a caller's offers the api one, so an address that is
        // the wrong one for the plane a caller wants fails to negotiate
        // and the next is tried -- which is what lets a catalog list
        // both of a node's addresses without saying which is which.
        coord_transport::role_class(role),
        me,
    )
    .map_err(|e| TransportError::Identity(e.to_string()))?;
    let binder = coord_membership::binder::PeerBinder::new(membership.clone());
    // The transport's limits are its own (streams, windows, deadlines);
    // the semantic limits the configuration states are the frontend's,
    // and are enforced where the meaning is, not at the framing.
    let mut limits = coord_transport::Limits::node();
    // A test build can shorten the connection age cap, so the test that
    // shows a capped connection is dialled again (task-d03) does not wait
    // the twelve hours a real one lasts. Compiled out of a release build:
    // the cap there is the transport's, and is not configuration.
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("COORDD_TEST_CONNECTION_AGE_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        limits.max_connection_age = std::time::Duration::from_millis(ms);
    }
    // How many frames a peer stream carries (task-d61), set from the
    // environment so one binary measures with and without batching: a
    // measurement lever, like the runtime's worker count, and not
    // configuration. One is a stream a frame, as before task-d61; a peer
    // that batches then sends this node one frame a stream too.
    if let Some(frames) = std::env::var("COORDD_PEER_STREAM_FRAMES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
    {
        limits.stream_frames = frames.max(1);
    }
    // The acknowledgement cadence asked of every peer and caller
    // (task-d70), overridden from the environment for the same reason, on
    // both planes: `<threshold>`, `<threshold>,<max delay in
    // microseconds>`, or `off` for QUIC's own cadence, the control.
    // Unset, the transport's default.
    if let Ok(value) = std::env::var("COORDD_ACK_FREQUENCY") {
        match ack_frequency(&value) {
            Some(ack) => limits.ack_frequency = ack,
            None => eprintln!(
                "COORDD_ACK_FREQUENCY={value:?} is not <threshold>, \
                 <threshold>,<max delay in microseconds> or off: \
                 the default acknowledgement cadence is kept"
            ),
        }
    }
    // The loss thresholds, the congestion controller and the round trip
    // assumed before one is measured, overridden from the environment for
    // the same reason, on both planes: each is measured on a lossy,
    // jittery path before a default moves (#185). Unset, the transport's
    // defaults, which are QUIC's and quinn's.
    //
    // How far out of order a packet may arrive before loss detection calls
    // it lost: `<packets>,<eighths of the round trip>`, `time` for loss by
    // time alone at 7/4, or `quic` for QUIC's own three packets and 9/8.
    if let Ok(value) = std::env::var("COORDD_REORDERING") {
        match reordering(&value) {
            Some(reordering) => limits.reordering = reordering,
            None => eprintln!(
                "COORDD_REORDERING={value:?} is not <packets>,<eighths of the \
                 round trip> (at least 3, and 9 to 32 eighths), time or quic: \
                 the default reordering thresholds are kept"
            ),
        }
    }
    // `cubic`, `bbr` or `newreno`.
    if let Ok(value) = std::env::var("COORDD_CONGESTION") {
        match congestion(&value) {
            Some(congestion) => limits.congestion = congestion,
            None => eprintln!(
                "COORDD_CONGESTION={value:?} is not cubic, bbr or newreno: \
                 the default congestion controller is kept"
            ),
        }
    }
    // What a loss never cuts the congestion window of a link to another node
    // below: `<bytes>`, 0 for the controller's own least, at most 4 MiB.
    if let Ok(value) = std::env::var("COORDD_WINDOW_FLOOR") {
        match window_floor(&value) {
            Some(floor) => limits.window_floor = floor,
            None => eprintln!(
                "COORDD_WINDOW_FLOOR={value:?} is not a whole number of bytes \
                 up to 4194304: the default floor is kept"
            ),
        }
    }
    // `<milliseconds>`, from 1 to 1000.
    if let Ok(value) = std::env::var("COORDD_INITIAL_RTT") {
        match initial_rtt(&value) {
            Some(rtt) => limits.initial_rtt = Some(rtt),
            None => eprintln!(
                "COORDD_INITIAL_RTT={value:?} is not a whole number of \
                 milliseconds from 1 to 1000: quinn's initial round trip is kept"
            ),
        }
    }
    let transport = Transport::with_socket(socket, identity, std::sync::Arc::new(binder), limits)
        .map_err(|e| TransportError::Endpoint(format!("{e:?}")))?;
    // What the kernel gave the socket, against what was asked: a host
    // whose `net.core.rmem_max` is still the default caps the receive
    // buffer near 208 KiB, where a loaded node drops datagrams.
    let plane = match role {
        coord_types::wire_v1::PeerRole::Voter => "peer",
        _ => "api",
    };
    eprintln!("{plane} endpoint: {}", transport.socket_buffers());
    Ok(transport)
}

/// An acknowledgement cadence written `<threshold>`, which keeps the
/// peer's own delay, `<threshold>,<max delay in microseconds>`, or `off`,
/// which asks nothing (task-d70). `None` is a malformed value.
fn ack_frequency(value: &str) -> Option<Option<coord_transport::AckFrequency>> {
    let value = value.trim();
    if value == "off" {
        return Some(None);
    }
    let (threshold, delay) = match value.split_once(',') {
        Some((threshold, delay)) => (
            threshold,
            Some(std::time::Duration::from_micros(delay.trim().parse().ok()?)),
        ),
        None => (value, None),
    };
    Some(Some(coord_transport::AckFrequency {
        threshold: threshold.trim().parse().ok()?,
        max_delay: delay,
    }))
}

/// Reordering thresholds written `<packets>,<eighths of the round trip>`,
/// at least QUIC's three and nine and at most
/// [`Reordering::MAX_TIME_EIGHTHS`](coord_transport::Reordering::MAX_TIME_EIGHTHS)
/// eighths, `time` for loss by time alone, or `quic` for QUIC's own.
/// `None` is a malformed value, or one out of those bounds.
fn reordering(value: &str) -> Option<coord_transport::Reordering> {
    let value = value.trim();
    match value {
        "quic" => return Some(coord_transport::Reordering::QUIC),
        "time" => return Some(coord_transport::Reordering::BY_TIME),
        _ => {}
    }
    let (packets, eighths) = value.split_once(',')?;
    let reordering = coord_transport::Reordering {
        packets: packets.trim().parse().ok()?,
        time_eighths: eighths.trim().parse().ok()?,
    };
    let quic = coord_transport::Reordering::QUIC;
    (reordering.packets >= quic.packets
        && (quic.time_eighths..=coord_transport::Reordering::MAX_TIME_EIGHTHS)
            .contains(&reordering.time_eighths))
    .then_some(reordering)
}

/// A congestion controller written `cubic`, `bbr` or `newreno`. `None` is
/// any other value.
fn congestion(value: &str) -> Option<coord_transport::Congestion> {
    match value.trim() {
        "cubic" => Some(coord_transport::Congestion::Cubic),
        "bbr" => Some(coord_transport::Congestion::Bbr),
        "newreno" => Some(coord_transport::Congestion::NewReno),
        _ => None,
    }
}

/// An initial round trip written in whole milliseconds, from 1 to 1000.
/// `None` is a malformed value or one outside that range.
fn initial_rtt(value: &str) -> Option<std::time::Duration> {
    let ms: u64 = value.trim().parse().ok()?;
    (1..=1000)
        .contains(&ms)
        .then(|| std::time::Duration::from_millis(ms))
}

/// A floor under the congestion window written in bytes, up to what a control
/// lane may have under way. `None` is a malformed value or one above that.
fn window_floor(value: &str) -> Option<u64> {
    let bytes: u64 = value.trim().parse().ok()?;
    (bytes <= coord_transport::LaneLimits::CONTROL.send_window).then_some(bytes)
}

/// Why the endpoint could not be built.
#[derive(Debug)]
pub enum TransportError {
    /// This node's credentials could not be loaded.
    Identity(String),
    /// The endpoint refused the socket or the configuration.
    Endpoint(String),
}

impl core::fmt::Display for TransportError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            TransportError::Identity(e) => write!(f, "cannot present an identity: {e}"),
            TransportError::Endpoint(e) => write!(f, "cannot serve on the bound socket: {e}"),
        }
    }
}

/// Whether a voter has a leader and reaches a majority of the voters,
/// itself included, as its election reads them (task-d01): it leads,
/// or holds a link to the voter its promised ballot names; and the peer
/// links its plane holds make a majority.
fn led_and_majority<P: Persistence>(
    election: &mut crate::election::Election,
    voter: &Voter<P>,
    plane: Option<&PeerPlane>,
    now: std::time::Instant,
) -> (bool, bool) {
    let me = voter.provenance().from();
    let (held, voters) = plane.map_or((0, 1), |p| (p.reachable(), p.peers.len() + 1));
    let machine = voter.node().machine();
    let promised = machine.promised();
    let linked = plane.is_some_and(|p| {
        p.peers
            .iter()
            .any(|peer| peer.replica == promised.leader && p.holds(peer))
    });
    let synchronized = voter.node().synchronized();
    let led = election.led(voter.leads(), me, promised, synchronized, linked, now);
    (led, (held + 1) * 2 > voters)
}

/// When a voter last knew its policy current, and how long after that
/// its own policy may still answer (#312, #320).
///
/// A voter cut off from the domain stops learning what the domain
/// decides, revocations among them, and its store goes on saying what
/// it last learned. Its frontend reads policy from that store. So a
/// caller bound to it, or binding to it, would go on being authorized
/// from a policy the domain has since revoked. A voter that is linked
/// but behind, back from a partition, or restarted is the same until it
/// has caught up.
///
/// So the voter asks the leader of the ballot it follows, about every
/// half allowance, how far the domain has executed: a freshness ask
/// (`FreshnessAskV1`). The leader holds it at its read barrier as it
/// holds a current read (task-d50), and answers once a round started
/// after the ask arrived has confirmed its ballot and everything it
/// proposed below its read index has executed, with the position it
/// has executed through then. Everything the domain committed before
/// the ask reached the leader is at or below that position, in the
/// execution order every voter shares (task-d06). Once this voter's
/// committed projection, which is what its policy reads, has reached
/// that position, its policy reflects everything committed before the
/// ask was sent, and the ask's send time is its stamp: the policy
/// answers while it is within the allowance of the latest stamp. Both
/// ends of that are this voter's own clock; no clock is compared
/// across nodes.
///
/// A voter that has no such stamp since it started answers nothing from
/// its policy; one cut off, behind, or not yet caught up after a heal
/// or a restart stops answering within the allowance of the last ask
/// whose answer its store reached.
#[derive(Clone, Debug)]
struct Recency {
    /// The send time of the latest ask whose answer this voter's store
    /// has reached.
    last: Option<std::time::Instant>,
    /// How long after it the policy may still answer.
    allowance: std::time::Duration,
    /// The next ask's number.
    next: u64,
    /// The asks out, by number: when each was sent, and to which voter.
    asked: BTreeMap<u64, (std::time::Instant, ReplicaId)>,
    /// Answers taken whose position the store had not reached: each
    /// ask's send time and the position its answer gave.
    reaching: Vec<(std::time::Instant, coord_types::ids::ExecutionPosition)>,
    /// When the last ask went out, and the ballot it followed.
    last_ask: Option<(std::time::Instant, coord_types::ids::Ballot)>,
    /// Whether the last ask could not be sent or was refused: the next
    /// goes after an eighth of the allowance rather than half.
    unanswered: bool,
    /// Whether the policy was fresh when that was last said on the log.
    said_fresh: bool,
    /// The furthest answer's position a projection commit was asked for
    /// ([`Recency::wants_commit`]).
    commit_asked: Option<coord_types::ids::ExecutionPosition>,
    /// The latest instant a disclosure fenced at a cut arrived at
    /// (#312 finding 1): an ask sent at or after it is due at once.
    cut_wanted: Option<std::time::Instant>,
}

impl Recency {
    const fn new(allowance: std::time::Duration) -> Self {
        Recency {
            last: None,
            allowance,
            next: 0,
            asked: BTreeMap::new(),
            reaching: Vec::new(),
            last_ask: None,
            unanswered: false,
            said_fresh: false,
            commit_asked: None,
            cut_wanted: None,
        }
    }

    /// How long after the last ask the next one goes: half the
    /// allowance, so one lost ask or answer still leaves time for the
    /// next before the stamp runs out; an eighth after an ask that went
    /// nowhere or was refused.
    fn period(&self) -> std::time::Duration {
        if self.unanswered {
            self.allowance / 8
        } else {
            self.allowance / 2
        }
    }

    /// Whether an ask is due at `now` for a voter following `ballot`: it
    /// has never asked, its ballot moved since it last asked, or the
    /// period since has run.
    /// A disclosure waiting for a cut that no ask yet covers makes one
    /// due at once ([`Recency::want_cut`]).
    fn due(&self, now: std::time::Instant, ballot: coord_types::ids::Ballot) -> bool {
        self.cut_uncovered()
            || self.last_ask.is_none_or(|(at, asked)| {
                asked != ballot || now.saturating_duration_since(at) >= self.period()
            })
    }

    /// When the next ask is due, if this voter has asked before or a
    /// disclosure waits for a cut; the loop wakes then, since on an idle
    /// domain nothing else arrives.
    fn next_ask_at(&self) -> Option<std::time::Instant> {
        if self.cut_uncovered() {
            return self.cut_wanted;
        }
        self.last_ask.map(|(at, _)| at + self.period())
    }

    /// A disclosure that arrived at `arrival` waits for a cut (#312
    /// finding 1): an answer to an ask sent at or after it, which this
    /// voter's store has reached ([`Recency::cut`]). An ask goes out at
    /// once if none has since `arrival`.
    fn want_cut(&mut self, arrival: std::time::Instant) {
        self.cut_wanted = self.cut_wanted.max(Some(arrival));
    }

    /// Whether a disclosure that arrived at `arrival` has its cut: the
    /// last ask whose answer this voter's store reached was sent at or
    /// after it. Everything the domain committed before the ask reached
    /// the leader is then in this voter's policy, a revocation completed
    /// before the disclosure was asked for among it, whatever the
    /// allowance says.
    fn cut(&self, arrival: std::time::Instant) -> bool {
        self.last.is_some_and(|last| last >= arrival)
    }

    /// Whether a cut is wanted that no ask sent so far covers.
    fn cut_uncovered(&self) -> bool {
        self.cut_wanted
            .is_some_and(|wanted| self.last_ask.is_none_or(|(at, _)| at < wanted))
    }

    /// Number an ask sent at `now` to `leader`, which leads `ballot`.
    /// Asks older than the allowance are forgotten: an answer to one
    /// would stamp a time already past it.
    fn ask(
        &mut self,
        now: std::time::Instant,
        leader: ReplicaId,
        ballot: coord_types::ids::Ballot,
    ) -> u64 {
        let allowance = self.allowance;
        self.asked
            .retain(|_, (sent, _)| now.saturating_duration_since(*sent) <= allowance);
        let ask = self.next;
        self.next += 1;
        self.asked.insert(ask, (now, leader));
        self.last_ask = Some((now, ballot));
        self.unanswered = false;
        ask
    }

    /// The ask just numbered could not be sent: the next goes sooner.
    fn unsent(&mut self, ask: u64) {
        self.asked.remove(&ask);
        self.unanswered = true;
    }

    /// An answer `from` a voter, with this voter's committed projection
    /// at `projected`. Taken only from the voter the ask went to; one
    /// from anyone else, or to an ask forgotten or answered, is dropped.
    fn on_answer(
        &mut self,
        from: ReplicaId,
        answer: &coord_collector::FreshnessAnswerV1,
        projected: coord_types::ids::ExecutionPosition,
        now: std::time::Instant,
    ) {
        let Some(&(sent, to)) = self.asked.get(&answer.ask) else {
            return;
        };
        if to != from {
            return;
        }
        self.asked.remove(&answer.ask);
        match answer.outcome {
            coord_collector::FreshnessOutcomeV1::Through { position } => {
                self.reaching.push((sent, position));
                self.reach(projected, now);
            }
            coord_collector::FreshnessOutcomeV1::Refused { .. } => self.unanswered = true,
        }
    }

    /// The committed projection is at `projected` at `now`: every answer
    /// it has reached stamps its ask's send time, and an answer whose
    /// ask is past the allowance is let go, since it could stamp nothing
    /// fresh.
    fn reach(&mut self, projected: coord_types::ids::ExecutionPosition, now: std::time::Instant) {
        let allowance = self.allowance;
        let mut last = self.last;
        self.reaching.retain(|&(sent, position)| {
            if position <= projected {
                last = last.max(Some(sent));
                false
            } else {
                now.saturating_duration_since(sent) <= allowance
            }
        });
        self.last = last;
    }

    /// Whether to ask for a projection commit (#320): an answer still
    /// reaching gives a position this voter has executed through and
    /// whose records are in the journal or, where results are released at
    /// execution, on their way to it
    /// ([`Applier::readable_through`]). So it waits only on their append,
    /// which an append hold can keep back, and on the projection commit
    /// that carries them, which a hold for a larger commit (task-d86) can,
    /// each for its whole wait. Asked once a position: a commit
    /// asked for carries every record submitted by then (task-d86),
    /// this one among them.
    fn wants_commit(&mut self, executed: Option<coord_types::ids::ExecutionPosition>) -> bool {
        let Some(furthest) = executed.and_then(|executed| {
            self.reaching
                .iter()
                .map(|&(_, position)| position)
                .filter(|&position| position <= executed)
                .max()
        }) else {
            return false;
        };
        if self.commit_asked.is_some_and(|asked| asked >= furthest) {
            return false;
        }
        self.commit_asked = Some(furthest);
        true
    }

    /// Whether the policy may answer at `now`.
    fn fresh(&self, now: std::time::Instant) -> bool {
        self.last
            .is_some_and(|at| now.saturating_duration_since(at) <= self.allowance)
    }

    /// The last instant at which [`Self::fresh`] holds, where it holds at
    /// any (task-d122).
    fn fresh_until(&self) -> Option<std::time::Instant> {
        self.last.map(|at| at + self.allowance)
    }

    /// Say on the log when the policy turns fresh or stale at `now`, once
    /// a turn (#320 review): an operator, and a test, can see when this
    /// voter answers from its policy.
    fn say(&mut self, now: std::time::Instant) {
        let fresh = self.fresh(now);
        if fresh == self.said_fresh {
            return;
        }
        self.said_fresh = fresh;
        if fresh {
            eprintln!("this voter's policy is fresh: its store reached what its leader confirmed");
        } else {
            eprintln!(
                "this voter's policy is stale: no confirmed freshness in the last {} ms, so \
                 it answers nothing from its policy until it has one",
                self.allowance.as_millis()
            );
        }
    }
}

/// [`Recency::reach`] at `now`, against how far `applier`'s committed
/// projection has reached (#320), then [`ask_commit_reaching`].
fn reach_projected<P: Persistence>(
    recency: &mut Recency,
    applier: &mut Applier<P>,
    now: std::time::Instant,
) {
    recency.reach(applier.projected_through(), now);
    ask_commit_reaching(recency, applier);
}

/// Ask `applier`'s store for its next projection commit now where an
/// answer waits only on that commit ([`Recency::wants_commit`]), as a
/// read held at the barrier asks for one: the policy reads the
/// committed projection, and nothing else would end the hold.
fn ask_commit_reaching<P: Persistence>(recency: &mut Recency, applier: &mut Applier<P>) {
    if recency.wants_commit(applier.readable_through()) {
        applier
            .store_mut()
            .request_projection_commit_for(coord_storage::AskCause::Other);
    }
}

/// The pre-bind gate this node's API transport checks the first bind of
/// a connection without a client certificate with (task-d122): its
/// token verified against the frontend's keys, issuer and audience, as
/// the frontend verifies it, on the connection's own task. A token this
/// refuses, the frontend would refuse too; one it passes, the frontend
/// still decides.
///
/// It holds the frontend's own configuration, shared, so a key rotation
/// through `BoundFrontend::set_jwks` reaches it too (#334 review).
struct TokenGate {
    config: coord_session::SharedBindingConfig,
    clock: Box<dyn Fn() -> u64 + Send + Sync>,
}

impl coord_transport::BindGate for TokenGate {
    fn check(&self, frame: &Frame) -> coord_transport::BindCheck {
        let health = ClockHealth::healthy((self.clock)(), CLOCK_UNCERTAINTY_SECONDS);
        match coord_session::check_bind(&self.config.load(), frame, &health) {
            Ok(()) => coord_transport::BindCheck::Pass,
            Err(_) => coord_transport::BindCheck::Refused,
        }
    }
}

/// A policy source that reads nothing once its node's policy may be
/// stale (#312): every barrier is [`PolicyError::Stale`]. Nothing is
/// disclosed on one, and no caller takes it as a denial (#320 review):
/// a bind or an establishment is refused as unavailable, output is held
/// as pending, and a watch closes as source-lost at its last complete
/// revision. The caller retries each, here once the voter is fresh
/// again or at another node.
///
/// Where `until` is set, the policy is also read as stale from that
/// instant on, looked at on each barrier: a source that gates many
/// disclosures in one go, as a release of held ones does, stops at the
/// allowance's end rather than at the end of the batch (#186 review).
struct Fresh<S> {
    source: S,
    fresh: bool,
    until: Option<std::time::Instant>,
}

impl<S> Fresh<S> {
    /// Whether the policy may be read now.
    fn open(&self) -> bool {
        self.fresh
            && self
                .until
                .is_none_or(|until| std::time::Instant::now() <= until)
    }
}

impl<S: PolicySource> PolicySource for Fresh<S> {
    fn barrier(
        &self,
        namespace: NamespaceId,
        session: &SessionId,
    ) -> Result<AuthorizationBarrier, PolicyError> {
        if !self.open() {
            return Err(PolicyError::Stale);
        }
        self.source.barrier(namespace, session)
    }

    fn fresh(&self) -> bool {
        self.open() && self.source.fresh()
    }
}

/// Barriers over the view a read is served from (#281): the projection's
/// snapshot with the journaled groups still in flight laid over it.
///
/// A read's output is reauthorized at a position no older than the one it
/// was read at. So a session created in a group the projection hasn't
/// committed yet is one this node has seen, and a grant revoked in such a
/// group is seen too. The view is taken only when the gate reads a
/// barrier, so an answer that discloses nothing doesn't pay for it.
struct ReadViewPolicy<'a, P: Persistence> {
    applier: &'a Applier<P>,
    budget: ViewBudget,
}

impl<P: Persistence> PolicySource for ReadViewPolicy<'_, P> {
    fn barrier(
        &self,
        namespace: NamespaceId,
        session: &SessionId,
    ) -> Result<AuthorizationBarrier, PolicyError> {
        let view = self
            .applier
            .read_view()
            .map_err(|_| PolicyError::Unavailable)?;
        ViewPolicySource {
            view: &view,
            budget: self.budget,
        }
        .barrier(namespace, session)
    }
}

/// The barrier an answer is gated against, and a disclosure the gate held
/// is gated against again at its release (task-d93): over the applier's
/// read view, so a revoke in a group the projection hasn't committed yet
/// is seen (#281), and only while this voter's policy is fresh, so a stale
/// one answers `Pending` (#320). Both build it here, so a release
/// can't authorize from an older view, or a staler policy, than an answer.
/// `until` is when the allowance ends, looked at on each barrier: a
/// release gates every held disclosure with one source (#186 review).
fn answer_policy<P: Persistence>(
    applier: &Applier<P>,
    fresh: bool,
    until: Option<std::time::Instant>,
) -> Fresh<ReadViewPolicy<'_, P>> {
    Fresh {
        source: ReadViewPolicy {
            applier,
            budget: ViewBudget::default(),
        },
        fresh,
        until,
    }
}

/// What the durable record answers for a request or a resolve, ahead of
/// admission and of the collector's memory: the retained result, gated
/// as a fresh one is, or a status from the record. `None` sends the frame
/// on: a request to admission, a resolve to the collector.
///
/// [`Domain::retained`] with what it reads named: the frontend that holds
/// the caller's binding, this node's store, and whether its policy may
/// still be read (#312). Split out so it can be asked of a frontend bound
/// on a node whose projection is behind.
///
/// A resolve is answered from the record too (task-d23). The collector
/// remembers a bounded window of outcomes, and only those it collected
/// itself, so an outcome evicted from it, or asked of a frontend that
/// never saw the request, was `Unknown` while this node held the executed
/// record. A resolve names no request, and a result is gated against the
/// request it answers; this node's payload row says what the request was
/// while it keeps one. Without it, only a retirement is answered here,
/// or an executed nothing's canonical refusal, which reads no state
/// (task-d121).
fn retained_answer<P: Persistence>(
    frontend: &mut BoundFrontend,
    store: &P,
    fresh: bool,
    health: &ClockHealth,
    connection: u64,
    frame: &Frame,
) -> Option<Vec<u8>> {
    use coord_storage::retry::Resolution;

    // The connection must be bound, and bound to the session whose
    // invocation this is. A retained result belongs to a session,
    // and reading one is not something an unbound caller -- or a
    // caller of another session -- may do. Whether it is bound is asked
    // first, so an unbound caller's frame is not even decoded here
    // (task-d122).
    let session = {
        let binding = frontend.binding(connection)?;
        if !binding.active(health) {
            return None;
        }
        binding.session
    };
    let (key, command, logical, resolving) = match decode(frame).ok()? {
        MessageV1::Request(request) => {
            let logical = request.logical().ok()?;
            let command = coord_types::CommandId::derive(&request.retry_key, &logical).ok()?;
            (request.retry_key, command, Some(logical), false)
        }
        MessageV1::ResolveRequest(resolve) => (resolve.retry_key, resolve.command_id, None, true),
        _ => return None,
    };
    if session != key.session_id {
        return None;
    }
    let (logical, resolved, executed, below_floor, nothing) = {
        let gated = store.reader().snapshot().ok()?;
        let view = gated.view();
        let logical = logical.or_else(|| requested(view, key, command));
        let resolved = match &logical {
            Some(logical) => resolve_retained(view, key, command, logical).ok()??,
            // Nothing to gate a result against: whatever the record holds
            // is not handed out, and only a retirement, which needs no
            // request, is answered -- the floor's own, or one read below
            // for a session that may no longer execute.
            None => match resolve_retained_unread(view, key, command).ok()?? {
                known @ (Resolution::Retired { .. } | Resolution::NoSession) => known,
                // An executed nothing keeps no payload row, and writes no
                // record under its key, which a later command may then
                // take (Astra on #328): a resolve its record leaves
                // pending, or names another command for, is looked up by
                // command id.
                other @ (Resolution::Pending | Resolution::Conflict { .. })
                    if resolving
                        && coord_daemon::settle::nothing_record(&gated, &command).is_some() =>
                {
                    other
                }
                _ => return None,
            },
        };
        // A session that may no longer execute is answered `NoSession`
        // before its floor is read, and retirement deleted the rows it
        // covered. The floor row is still durable, and a sequence at or
        // below it was retired: that is known here, whatever the
        // collector still remembers. To a request as to a resolve: a
        // sequence at or below the floor never executes again (`admit`
        // answers it `TooOld`), and one that did executed with its row
        // deleted, so `NOT_ADMITTED` could name a command that ran.
        // Read first: a decided nothing's execution row is kept by
        // command id after its sequence is acknowledged, so a covered
        // sequence is retired even when that row is still there (Astra
        // on #330).
        let below_floor = matches!(resolved, Resolution::NoSession)
            && coord_storage::retry::floor(view, &key.session_id, &key.client_instance_id, 0)
                .ok()
                .is_some_and(|floor| key.request_sequence <= floor.floor);
        // Executed here, above the floor, by its record under the key or,
        // for a decided nothing, which writes none, by its command id
        // (Astra on #328).
        let executed = matches!(resolved, Resolution::NoSession)
            && !below_floor
            && (coord_storage::retry::lookup(view, &key)
                .ok()
                .flatten()
                .is_some_and(|record| record.command_id == command)
                || coord_daemon::settle::nothing_record(&gated, &command).is_some());
        // An executed nothing (task-d121) writes no record under its key
        // and keeps no payload row, so its record reads as pending, or as
        // another command's once a later one takes the key. Found by
        // command id, its canonical refusal answers a resolve (Astra on
        // #328). The session's checks have run: `Pending` and `Conflict`
        // are a live session's, above its floor.
        let nothing = resolving
            && matches!(resolved, Resolution::Pending | Resolution::Conflict { .. })
            && coord_daemon::settle::nothing_record(&gated, &command).is_some();
        (logical, resolved, executed, below_floor, nothing)
    };
    // A stale voter's store may not hold what the domain's policy says
    // now (#320): a result it reads as unauthorized may be permitted, and
    // a session it reads as no longer executing may execute. Those are
    // refusals read from its policy, so while it is stale they are "not
    // yet", as at the output gate: answered pending and counted as
    // deferred, with nothing disclosed. A retirement at or below the
    // floor is not read from the policy and stays an answer.
    let refused_by_policy = match &resolved {
        Resolution::Unauthorized => true,
        Resolution::NoSession => executed || !(below_floor || resolving),
        _ => false,
    };
    if !fresh && refused_by_policy {
        frontend.deferred += 1;
        return MessageV1::Response(coord_collector::codes::pending_response(command))
            .encode()
            .ok();
    }
    // The canonical refusal reads no state, so it is not gated: the
    // collector answers a resolve with it ungated as well.
    if nothing {
        return MessageV1::Response(coord_types::wire_v1::ResponseV1 {
            command_id: command,
            outcome: coord_types::wire_v1::OutcomeV1::Ok {
                revision: None,
                result: coord_types::wire_v1::BoundedBytes::new(
                    coord_storage::retry::decided_nothing_response(),
                )
                .ok()?,
            },
        })
        .encode()
        .ok();
    }
    let record = match resolved {
        Resolution::Result(record) => record,
        // The command executed, and this caller may not have what it
        // produced -- or may not execute at all any more. The status the
        // output gate gives a live result it will not disclose; the
        // command is not proposed a second time, and it is not reported
        // as never admitted (task-d23).
        Resolution::Unauthorized => {
            return withheld(command, "output not authorized by current policy");
        }
        Resolution::NoSession if executed => {
            return withheld(command, "the session may no longer read this result");
        }
        // The session may no longer execute, and nothing says this
        // command ran: at or below the floor it is retired, to a request
        // and to a resolve; above it, a request is not admitted and a
        // resolve is left to the collector's memory.
        Resolution::NoSession if below_floor => {
            return status(
                command,
                coord_collector::codes::RESULT_RETIRED,
                "retired: the result is no longer kept",
            );
        }
        Resolution::NoSession if resolving => return None,
        Resolution::NoSession => {
            return refusal(command, "the session may no longer execute");
        }
        // Retired below the floor: to a resolve, the outcome is no longer
        // retrievable (task-d23). A request goes on to admission, which
        // decides a retired sequence at the command's own position.
        Resolution::Retired { .. } if resolving => {
            return status(
                command,
                coord_collector::codes::RESULT_RETIRED,
                "retired: the result is no longer kept",
            );
        }
        // Not executed, or a retry key bound to another payload:
        // replicated execution, or the collector for a resolve, decides
        // each of those, not this node from a record that is not this
        // command's.
        Resolution::Pending | Resolution::Retired { .. } | Resolution::Conflict { .. } => {
            return None;
        }
    };
    let logical = logical?;
    let response = coord_types::wire_v1::ResponseV1 {
        command_id: command,
        outcome: coord_types::wire_v1::OutcomeV1::Ok {
            revision: record.revision,
            result: coord_types::wire_v1::BoundedBytes::new(record.response.clone()).ok()?,
        },
    };
    let delivery = coord_collector::Delivery {
        connection,
        retry_key: key,
        frame: MessageV1::Response(response).encode().ok()?,
    };
    let policy = Fresh {
        source: StorePolicySource {
            store,
            budget: ViewBudget::default(),
        },
        fresh,
        until: None,
    };
    match frontend.deliver_retained(delivery, command, &logical, &policy) {
        Delivered::Answer(delivery) => Some(delivery.frame),
        // A retained result is answered at once, never held.
        Delivered::Unbound { .. } | Delivered::Held => None,
    }
}

/// The request an invocation made, from this node's payload row for
/// `command` (task-d23): only a row under the invocation's own retry key,
/// whose request derives the command's identity again.
///
/// An executed command's payload is keyed by its position (task-d113,
/// step 2), which the retry row of the invocation names; a command not
/// executed has no retained result to read the request for.
///
/// The row's `admission` is not consulted: re-deriving the identity from
/// the key and the request binds the bytes, whichever admission carried
/// them.
fn requested<V: coord_store_api::OrderedRead>(
    view: &V,
    key: RetryKey,
    command: CommandId,
) -> Option<coord_types::logical_v1::LogicalRequest> {
    let retry = coord_storage::retry::lookup(view, &key).ok()??;
    if retry.command_id != command {
        return None;
    }
    let entry = coord_storage::protocol::executed_entry(view, retry.position).ok()??;
    let coord_consensus::frames::wire::LogEntry::Command(payload) = entry else {
        return None;
    };
    if payload.retry_key != key {
        return None;
    }
    let logical: coord_types::logical_v1::LogicalRequest =
        postcard::from_bytes(&payload.logical).ok()?;
    (CommandId::derive(&key, &logical).ok()? == command).then_some(logical)
}

/// [`resolve_retained`] without the request: nothing is authorized, so a
/// retained result reads as `Unauthorized` and is never handed out.
fn resolve_retained_unread<V: coord_store_api::OrderedRead>(
    view: &V,
    key: RetryKey,
    command: CommandId,
) -> Result<Option<coord_storage::retry::Resolution>, coord_store_api::EngineError> {
    use coord_storage::retry::RetryBinding;
    if view
        .get(
            coord_store_api::Collection::SessionV1.id(),
            &coord_storage::codecs::session_key(&key.session_id),
        )?
        .is_none()
    {
        return Ok(None);
    }
    coord_storage::retry::resolve(
        view,
        &RetryBinding {
            retry_key: key,
            command_id: command,
            retires: None,
        },
        |_| Ok(false),
    )
    .map(Some)
}

/// What this node's record says about the invocation `key` names, before
/// admission: `None` where it says nothing yet (task-j09).
///
/// A session this node has not projected yet is not a session that may
/// no longer execute. A caller's binding is established from a committed
/// session-creation command, and a replica that is behind -- one
/// restarted a moment ago, above all -- reads no row for it until it
/// catches up. `retry::resolve` answers `NoSession` for an absent row
/// and for a present one that cannot execute alike; refusing on the
/// first would tell a caller its session is gone on a domain that has
/// just made it. So an absent row is `None`: the request goes on to
/// admission, and execution decides it at its own position, as for any
/// request with no record here. A present row is resolved as before, and
/// one that can no longer execute -- retired, or its rule disabled or
/// regenerated -- is still `NoSession`.
///
/// Absent is "not yet" rather than "gone" because a session row, once
/// written, is never deleted within a cluster: every `SessionWrite` the
/// planner makes carries a record (the type would let `None` delete the
/// row; nothing plans one), retirement is a flag on the record,
/// compaction does not touch `SessionV1`, and a local checkpoint carries
/// every collection. Were a row ever deleted, the request would reach
/// admission, `retry::admit` would answer `UnknownSession` and nothing
/// would be recorded: a wasted round trip, not a second execution.
fn resolve_retained<V: coord_store_api::OrderedRead>(
    view: &V,
    key: RetryKey,
    command: CommandId,
    logical: &coord_types::logical_v1::LogicalRequest,
) -> Result<Option<coord_storage::retry::Resolution>, coord_store_api::EngineError> {
    use coord_storage::retry::RetryBinding;
    if view
        .get(
            coord_store_api::Collection::SessionV1.id(),
            &coord_storage::codecs::session_key(&key.session_id),
        )?
        .is_none()
    {
        return Ok(None);
    }
    coord_storage::retry::resolve(
        view,
        &RetryBinding {
            retry_key: key,
            command_id: command,
            retires: None,
        },
        |record| {
            coord_storage::apply::retained_is_authorized(view, &key.session_id, logical, record)
        },
    )
    .map(Some)
}

impl core::error::Error for TransportError {}

/// The voter a new link is with, if it is a voter's: a connection bound
/// as a voter, and nothing else. An observer's or learner's link under a
/// voter's replica is a link of its own (design Section 10.1), so it
/// neither resets that voter's feature state nor draws this voter's
/// features (task-d99).
fn linked_voter(identity: &coord_transport::BoundIdentity) -> Option<ReplicaId> {
    match identity.role {
        coord_types::wire_v1::PeerRole::Voter => identity.replica,
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    /// Images are paced where the cadence is by time, until one runs out of
    /// it: a pace may not be why a large projection has no baseline.
    #[test]
    fn an_abandoned_image_ends_the_pacing() {
        use super::{BaselineError, Housekeeping, IMAGE_PACE, LocalCheckpointStore};
        let dir = std::env::temp_dir().join(format!("coordd-images-{}", std::process::id()));
        let images = LocalCheckpointStore::open(&dir).unwrap();
        let minute = std::time::Duration::from_secs(60);
        assert_eq!(Housekeeping::new(images.clone(), 10, None).pace, None);
        let mut housekeeping = Housekeeping::new(images, 10, Some(minute));
        assert_eq!(housekeeping.pace, Some(IMAGE_PACE));
        housekeeping.failed(25, &BaselineError::Superseded);
        assert_eq!((housekeeping.floor, housekeeping.done), (35, (0, 1)));
        assert_eq!(housekeeping.pace, Some(IMAGE_PACE));
        housekeeping.failed(50, &BaselineError::Abandoned);
        assert_eq!((housekeeping.floor, housekeeping.done), (60, (0, 2)));
        assert_eq!(housekeeping.pace, None);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// With images turned off, one is written only where records of facts
    /// wait for it, and a failure of that one is not tried again at once.
    #[test]
    fn with_images_off_one_is_written_for_the_facts_before() {
        use super::{BaselineError, Housekeeping, LocalCheckpointStore};
        let dir = std::env::temp_dir().join(format!("coordd-images-off-{}", std::process::id()));
        let images = LocalCheckpointStore::open(&dir).unwrap();
        let on = Housekeeping::new(images.clone(), 10, None);
        assert!(!on.off(false) && !on.off(true));
        let mut off = Housekeeping::new(images, 0, None);
        assert!(off.off(false) && !off.off(true));
        assert_eq!(off.floor, 0, "due at once");
        off.failed(25, &BaselineError::Superseded);
        assert_eq!(off.floor, 25 + 65_536);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A write of history's segments takes less than the time their rows took
    /// to come, so the rows in memory don't pile up behind it.
    #[test]
    fn historys_segments_are_written_as_fast_as_their_rows_come() {
        use std::time::{Duration, Instant};
        let mut writer = super::HistoryWriter::default();
        let start = Instant::now();
        assert_eq!(writer.over(start), Duration::MAX);
        let second = Duration::from_secs(1);
        assert_eq!(writer.over(start + second), second * 3 / 4);
        assert_eq!(writer.over(start + second * 3), second * 3 / 2);
    }

    /// Five voters that start within a moment of each other take turns a
    /// fifth of the half interval apart, whatever the wall clock says, and
    /// each keeps its own through a turn it was late for (task-j06).
    #[test]
    fn voters_take_turns_at_a_durable_projection() {
        use std::time::{Duration, Instant};
        let every = Duration::from_secs(2);
        let started = Instant::now();
        for clock in [0, 1, 199, 200, 999_999, 1_767_000_123_456] {
            let mut offsets: Vec<u64> = (0..5)
                .map(|at| {
                    // Started 7 ms apart, as their clocks also say.
                    let after = Duration::from_millis(7 * u64::from(at));
                    let clock = Duration::from_millis(clock) + after;
                    let mut turns =
                        super::DurableTurns::new(every, (at, 5), clock, started + after);
                    let first = turns.next;
                    let wait = first - (started + after);
                    assert!(wait < every / 2, "the first turn is past the bound's half");
                    assert!(!turns.take(first - Duration::from_nanos(1)));
                    assert!(turns.take(first));
                    assert_eq!(turns.next, first + every / 2);
                    // Late by two and a half turns: one is taken, and the
                    // next is this voter's own again.
                    assert!(turns.take(first + every / 2 * 7 / 2));
                    assert_eq!(turns.next, first + every / 2 * 4);
                    u64::try_from((clock + wait).as_millis() % 1000).unwrap()
                })
                .collect();
            offsets.sort_unstable();
            assert_eq!(offsets, [0, 200, 400, 600, 800]);
        }
        // The least a configuration allows, and a process that is no voter.
        let mut least =
            super::DurableTurns::new(Duration::from_millis(1), (0, 0), Duration::ZERO, started);
        assert!(least.take(started));
        assert_eq!(least.next, started + Duration::from_micros(500));
    }

    /// A progress report is read only from the collector beside the voter
    /// it names, at that voter's current generation (task-d172, #476
    /// review): not from a connection whose certificate names no node, nor
    /// for another node, nor from a collector of a replaced generation.
    #[test]
    fn a_progress_report_is_read_only_from_its_voters_collector() {
        let inc = |i: u64| ReplicaIncarnation::new(i).unwrap();
        let progress = coord_collector::ProgressV1 {
            replica: ReplicaId([1; 16]),
            ballot: coord_types::ids::Ballot {
                epoch: coord_types::ids::ConfigurationEpoch::new(1).unwrap(),
                number: 0,
                leader: ReplicaId([0; 16]),
            },
            executed: coord_types::ids::ExecutionPosition::new(9).unwrap(),
        };
        let current = |node: &ReplicaId| (*node == ReplicaId([1; 16])).then(|| inc(2));
        assert!(super::reported_by_its_voter(
            Some((ReplicaId([1; 16]), inc(2))),
            &progress,
            current
        ));
        for (what, collector_of) in [
            ("no node named", None),
            ("another node", Some((ReplicaId([2; 16]), inc(2)))),
            ("a replaced generation", Some((ReplicaId([1; 16]), inc(1)))),
        ] {
            assert!(
                !super::reported_by_its_voter(collector_of, &progress, current),
                "{what}"
            );
        }
        // A node the membership holds as no voter.
        assert!(!super::reported_by_its_voter(
            Some((ReplicaId([1; 16]), inc(2))),
            &progress,
            |_| None
        ));
    }

    /// `coordctl catch-up status` names the reserve's rate, the voters it
    /// runs for and the voters marked for replacement (task-d173), and a
    /// voter that keeps no reserve sends the operator to the leader; the
    /// log names each marked voter with what to do.
    #[test]
    fn catch_up_status_names_lagging_and_marked_voters() {
        use coord_daemon::reserve::Replace;
        use coord_daemon::voter::CatchUpReading;
        let now = std::time::Instant::now();
        let reading = CatchUpReading {
            rate: Some(640),
            lagging: vec![(ReplicaId([1; 16]), 5000)],
            replace: vec![(
                ReplicaId([2; 16]),
                Replace {
                    since: now - std::time::Duration::from_secs(90),
                    behind: 9000,
                },
            )],
        };
        let text = super::catch_up_status_text(Some(&reading), now);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "reserve 640/s");
        assert!(lines[1].starts_with("voter 0101") && lines[1].ends_with("lagging behind 5000"));
        assert!(
            lines[2].starts_with("voter 0202")
                && lines[2].ends_with("replace behind 9000 since 90 s"),
            "{text}"
        );
        assert!(super::catch_up_status_text(None, now).contains("ask the leader"));
        let said = super::replace_lines(&reading, now);
        assert_eq!(said.len(), 1);
        assert!(
            said[0].contains("90 s ago") && said[0].contains("9000 commands behind"),
            "{}",
            said[0]
        );
        assert!(said[0].contains("Restart it on faster hardware or a better link"));
    }

    /// The reserve's log line names the rate the domain is held to after
    /// the change, which another voter's reserve may still set (#476
    /// review), and never says "full rate" while one does.
    #[test]
    fn a_reserve_line_names_the_rate_after_it() {
        use coord_daemon::reserve::ReserveChange;
        let closed = ReserveChange::Closed {
            voter: ReplicaId([1; 16]),
        };
        let line = super::reserve_line(closed, Some(400));
        assert!(
            line.contains("caught up; the domain is held to 400"),
            "{line}"
        );
        let line = super::reserve_line(closed, None);
        assert!(line.ends_with("no reserve holds the domain now"), "{line}");
        let line = super::reserve_line(
            ReserveChange::Expired {
                voter: ReplicaId([1; 16]),
                behind: 5000,
            },
            Some(800),
        );
        assert!(
            line.contains("5000 commands behind") && line.contains("held to 800"),
            "{line}"
        );
    }

    /// Only a link bound as a voter is a voter's new link (#272 review):
    /// one bound as anything else names no voter, whatever replica its
    /// certificate carries.
    #[test]
    fn only_a_link_bound_as_a_voter_is_a_voters_new_link() {
        use coord_types::ids::{ReplicaId, ReplicaIncarnation};
        use coord_types::wire_v1::PeerRole;
        let bound = |role| coord_transport::BoundIdentity {
            role,
            replica: Some(ReplicaId([1; 16])),
            incarnation: Some(ReplicaIncarnation::new(1).unwrap()),
            collector_of: None,
            capabilities: Vec::new(),
        };
        assert_eq!(
            super::linked_voter(&bound(PeerRole::Voter)),
            Some(ReplicaId([1; 16]))
        );
        for role in [
            PeerRole::Observer,
            PeerRole::Learner,
            PeerRole::Frontend,
            PeerRole::KineCollector,
            PeerRole::Client,
        ] {
            assert_eq!(super::linked_voter(&bound(role)), None, "{role:?}");
        }
    }

    /// A round's frames for one collector go to the transport together,
    /// in the order the round made them, and each collector's apart from
    /// every other's (task-d115, lever 4): a release that overtook an
    /// earlier frame to the same collector, or went to another collector's
    /// connection, would be a different answer.
    #[test]
    fn a_rounds_frames_are_grouped_by_collector_in_the_rounds_order() {
        let mut returning = super::Returning::default();
        for (id, frame) in [(7, 1u8), (3, 2), (7, 3), (9, 4), (3, 5), (7, 6)] {
            returning.push(id, vec![frame]);
        }
        assert_eq!(
            returning.0,
            vec![
                (7, vec![vec![1], vec![3], vec![6]]),
                (3, vec![vec![2], vec![5]]),
                (9, vec![vec![4]]),
            ]
        );
    }

    /// A frame the gate (or the collector behind it) refused is refused at
    /// the admission stage though its stream stays open, as a closed
    /// stream is; one that moved no refusal count completed (#228 review:
    /// without the count, a rate refusal read as a completed admission).
    #[test]
    fn a_refusal_the_gate_counted_is_refused_at_the_admission_stage() {
        assert!(super::refused_at_admission(false, 4, 5));
        assert!(super::refused_at_admission(true, 4, 4));
        assert!(!super::refused_at_admission(false, 4, 4));
    }

    /// The admission line names the rate and every refusal count, each
    /// with its own value, and says `none` for a frontend with no rate.
    #[test]
    fn the_admission_line_names_the_rate_and_every_refusal() {
        let refusals = coord_collector::AdmissionRefusals {
            rate_limited: 7,
            session_busy: 3,
            other: 1,
            collection_bound: 5,
        };
        assert_eq!(
            super::admission_text(Some(1000), refusals, Some(3000)),
            "admission: per_second=1000 rate_limited=7 session_busy=3 other=1 collection_bound=5 \
             domain_per_second=3000"
        );
        assert_eq!(
            super::admission_text(None, coord_collector::AdmissionRefusals::default(), None),
            "admission: per_second=none rate_limited=0 session_busy=0 other=0 collection_bound=0 \
             domain_per_second=none"
        );
    }

    /// task-d106 step 0: the catch-up paths line names every count, each
    /// with its own value.
    #[test]
    fn the_catch_up_paths_line_names_every_count() {
        let paths = coord_consensus::CatchUpPaths {
            asked: 2,
            declined_unbooted: 3,
            declined_busy: 4,
            declined_stopped: 5,
            declined_unsynced: 6,
            declined_donor: 7,
            dropped_ballot: 8,
            dropped_unsynced: 9,
            dropped_sender: 10,
            ignored_busy: 11,
            ignored_stopped: 12,
            ignored_campaign: 13,
            ignored_after: 14,
            taken_stale: 28,
            stale_unasked: 29,
            empty: 15,
            level: 37,
            cut_short: 16,
            stopped_ballot: 17,
            stopped_stale: 18,
            stopped_undecided: 36,
            asked_ahead: 32,
            taken_ahead: 33,
        };
        let unserved = coord_daemon::node::Unserved {
            sender: 20,
            ballot: 21,
            stopped: 22,
            nothing_after: 23,
            no_order: 24,
            order_above: 25,
            no_snapshot: 26,
            first_row: 27,
        };
        let line = super::CatchUpCounts {
            pacer_asks: 1,
            pages: 30,
            pulled: 31,
            paths,
            served: 19,
            serve_time: (
                std::time::Duration::from_micros(34),
                std::time::Duration::from_micros(35),
            ),
            unserved,
        }
        .text();
        let expected = "catch-up paths: pacer_asks=1 asked=2 pages=30 pulled=31 \
asked_ahead=32 taken_ahead=33 declined_unbooted=3 declined_busy=4 declined_stopped=5 declined_unsynced=6 \
declined_donor=7 dropped_ballot=8 dropped_unsynced=9 dropped_sender=10 \
ignored_busy=11 ignored_stopped=12 ignored_campaign=13 ignored_after=14 taken_stale=28 \
stale_unasked=29 empty=15 level=37 cut_short=16 stopped_ballot=17 stopped_stale=18 stopped_undecided=36 \
served=19 \
serve_us=34 serve_longest_us=35 unserved_sender=20 \
unserved_ballot=21 unserved_stopped=22 unserved_nothing_after=23 unserved_no_order=24 \
unserved_order_above=25 unserved_no_snapshot=26 unserved_first_row=27";
        assert_eq!(line, expected);
    }

    use coord_membership::genesis::{GenesisManifest, VoterSeed};
    use coord_types::ids::{ReplicaId, ReplicaIncarnation};

    use super::{
        DRAIN_EVENTS, FLUSH_EVENTS, FLUSH_QUEUED, HAND_OFF_WITHIN, PAYLOAD_RETRY, PEER_BEFORE_API,
        RECURRING_REASONS, Recurring, SAID_IN_FULL, addressed, ask_for_payloads_now, drains_on,
        flush_due, payload_batch_size, poll_api_first,
    };

    /// A pass is sampled once a period and sixteen passes have both gone
    /// by since the last sampled one, and only passes start or end a
    /// sample: the event paths' extra `woke` calls neither (task-d97,
    /// #191 review). The period bounds a busy loop's reads (task-d115) and
    /// the count an idle one's (#254 review).
    #[test]
    fn the_run_queue_is_sampled_once_a_period_and_sixteen_passes() {
        let period = coord_daemon::metrics::RUN_QUEUE_SAMPLE_PERIOD;
        assert_eq!(coord_daemon::metrics::RUN_QUEUE_SAMPLE_PASSES, 16);
        let start = std::time::Instant::now();
        // Busy: a hundred passes a period, for two and a half periods.
        let mut pacing = super::Pacing::default();
        for pass in 0..250u32 {
            pacing.woke();
            // A command executed in every pass but pass 101.
            let executed = u64::from(pass - u32::from(pass > 100));
            pacing.pass_started_with(executed, start + period * pass / 100, || {
                Some(std::time::Duration::ZERO)
            });
            pacing.woke();
            pacing.woke();
        }
        // The period binds: passes 0, 100 and 200 start a sample, and 1,
        // 101 and 201 end them.
        assert_eq!(pacing.run_queue_per_pass.count(), 3);
        assert!(pacing.sampled_from.is_none());
        // Pass 101 executed nothing, so two samples worked.
        assert_eq!(pacing.run_queue_per_working_pass.count(), 2);

        // Idle: a pass every half period, for twenty periods. The count
        // binds: passes 0, 16 and 32 start a sample, where the period
        // alone would sample every other pass, twenty in all.
        let mut pacing = super::Pacing::default();
        for pass in 0..40u32 {
            pacing.pass_started_with(0, start + period * pass / 2, || {
                Some(std::time::Duration::ZERO)
            });
        }
        assert_eq!(pacing.run_queue_per_pass.count(), 3);
    }

    /// The loop looks at its links when something said they moved, when a
    /// re-dial is due, and otherwise once its bound has passed; not on
    /// every pass (task-d115).
    #[test]
    fn the_links_are_looked_at_on_a_change_a_due_redial_or_the_bound() {
        let at = std::time::Instant::now();
        let bound = super::REDIAL_CHECK_EVERY;
        let soon = at + bound / 2;
        // Never looked: look.
        assert!(super::redial_now(false, None, None, at));
        // Looked just now, nothing moved or due: not this pass.
        assert!(!super::redial_now(false, None, Some(at), soon));
        assert!(!super::redial_now(false, Some(at + bound), Some(at), soon));
        // A change, a re-dial due, or the bound passed: look.
        assert!(super::redial_now(true, None, Some(at), soon));
        assert!(super::redial_now(false, Some(soon), Some(at), soon));
        assert!(super::redial_now(false, None, Some(at), at + bound));
    }

    /// What the loop holds goes once the oldest of it has waited the
    /// bound, lane wake-ups or answers alike, and not before; nothing
    /// held is never due (task-d115, lever 8).
    #[test]
    fn a_hand_off_is_due_once_the_oldest_held_has_waited_its_bound() {
        let at = std::time::Instant::now();
        let bound = super::HAND_OFF_WITHIN;
        let later = at + bound / 2;
        assert!(!super::hand_off_due(None, None, at + 10 * bound));
        assert!(!super::hand_off_due(Some(at), None, at + bound / 2));
        assert!(super::hand_off_due(Some(at), None, at + bound));
        assert!(super::hand_off_due(None, Some(at), at + bound));
        assert!(super::hand_off_due(Some(later), Some(at), at + bound));
        assert!(!super::hand_off_due(Some(later), Some(later), at + bound));
    }

    /// A session this node has not projected yet is "not yet", not a
    /// session that may no longer execute; one that is present and
    /// retired is still refused (task-j09).
    ///
    /// A replica that is behind reads no row for a session the domain
    /// has just created, and a caller bound to it asks at once. Before,
    /// the lookup ahead of admission took `retry::resolve`'s `NoSession`
    /// for that and refused the request; the multi-host test caught it
    /// only under load. Here the three states are made directly on a
    /// store: no row, a live row, a retired row.
    #[test]
    fn a_session_this_node_has_not_projected_is_not_yet_and_a_retired_one_is_refused() {
        use coord_core::effect::{BootId, PersistBatch};
        use coord_core::outbox::BarrierAllocator;
        use coord_storage::retry::{self, Resolution, RetryBinding};
        use coord_storage::{GroupLimits, StoreWorker};
        use coord_store_testkit::model::ModelEngine;
        use coord_types::ids::{
            ClientInstanceId, ClusterId, DomainId, NamespaceId, PrincipalId, RequestSequence,
            SessionId,
        };
        use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
        use coord_types::{CommandId, RetryKey};

        let incarnation = ReplicaIncarnation::new(1).unwrap();
        let boot = BootId([1; 16]);
        let mut worker = StoreWorker::open(
            ModelEngine::new(),
            boot,
            incarnation,
            GroupLimits::default(),
        )
        .unwrap();
        let mut barriers = BarrierAllocator::new(incarnation, boot);
        let session = SessionId([0x51; 16]);
        let key = RetryKey {
            cluster_id: ClusterId([1; 16]),
            domain_id: DomainId([2; 16]),
            session_id: session,
            client_instance_id: ClientInstanceId([0xc1; 16]),
            request_sequence: RequestSequence::new(1).unwrap(),
        };
        let mut logical = LogicalRequest::new(
            NamespaceId([0x11; 16]),
            CanonicalOperation::Put(PutOp {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                lease: None,
                prev_kv: false,
            }),
        );
        logical.canonicalize();
        let command = CommandId::derive(&key, &logical).unwrap();
        let ask = |worker: &StoreWorker<ModelEngine>| {
            let gated = worker.reader().snapshot().unwrap();
            let retained = super::resolve_retained(gated.view(), key, command, &logical).unwrap();
            let resolved = retry::resolve(
                gated.view(),
                &RetryBinding {
                    retry_key: key,
                    command_id: command,
                    retires: None,
                },
                |_| Ok(true),
            )
            .unwrap();
            (retained, resolved)
        };
        let mut session_row = |worker: &mut StoreWorker<ModelEngine>, executable: bool| {
            let updates = coord_storage::policy::bootstrap_session(
                &session,
                PrincipalId([0xaa; 16]),
                4,
                executable,
            )
            .unwrap();
            worker
                .submit(PersistBatch {
                    barrier: barriers.allocate(),
                    base: Some(worker.application_base()),
                    updates,
                })
                .unwrap();
            assert_eq!(worker.flush().unwrap().committed, 1);
        };

        // Behind: no row. `resolve` alone says `NoSession`, which is what
        // was refused; the lookup says nothing, and admission decides.
        assert_eq!(ask(&worker), (None, Resolution::NoSession));
        // Projected and live, the request not executed: nothing retained.
        session_row(&mut worker, true);
        assert_eq!(
            ask(&worker),
            (Some(Resolution::Pending), Resolution::Pending)
        );
        // Present and retired: still refused from the record.
        session_row(&mut worker, false);
        assert_eq!(
            ask(&worker),
            (Some(Resolution::NoSession), Resolution::NoSession)
        );
    }

    /// A caller bound on a node whose projection lacks its session row,
    /// through the frontend's own establishment, is not refused when it
    /// asks; once the row is there and retired, it is (task-j09).
    ///
    /// The binding comes from the session-creation command's outcome
    /// (`settle`), which is how a caller binds on a replica that is
    /// behind: nothing on this node has shown the row. The request it
    /// then sends is asked of the lookup ahead of admission, which used
    /// to answer `NOT_ADMITTED`, and then of admission itself.
    #[test]
    fn a_caller_bound_on_a_node_that_is_behind_is_admitted_not_refused() {
        use coord_authn::ClockHealth;
        use coord_collector::{
            Action, Admission, AdmissionLimits, Collector, CollectorConfig, Delivery, Dispatcher,
            MonotonicMillis,
        };
        use coord_core::effect::{BootId, PersistBatch};
        use coord_core::outbox::BarrierAllocator;
        use coord_session::{BindingConfig, BoundFrontend, Delivered, Ingress};
        use coord_state::Response;
        use coord_state::plan::Outcome;
        use coord_state::policy::Action as PolicyAction;
        use coord_storage::{GroupLimits, StoreWorker, WatchHub};
        use coord_store_testkit::model::ModelEngine;
        use coord_sts::{KeyRing, ServiceClaims, SigningKey};
        use coord_types::ids::{
            Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, KvRevision,
            NamespaceId, PrincipalId, RequestSequence, SessionId,
        };
        use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
        use coord_types::wire_v1::{
            BoundedBytes, Frame, FrameReader, MessageV1, OutcomeV1, RequestV1, ResponseV1,
            decode_stream,
        };
        use coord_types::{CommandId, RetryKey};

        const CLUSTER: ClusterId = ClusterId([1; 16]);
        const DOMAIN: DomainId = DomainId([2; 16]);
        const SESSION: SessionId = SessionId([3; 16]);
        const ALICE: PrincipalId = PrincipalId([0xa; 16]);
        const NOW: u64 = 1_700_000_000;
        const CONNECTION: u64 = 7;
        let frame_of = |bytes: &[u8]| -> Frame {
            let mut reader = FrameReader::new();
            reader.push(bytes).unwrap();
            reader.next_frame().unwrap().unwrap()
        };
        let health = ClockHealth::healthy(NOW, 5);

        // This node's store: nothing of the session projected.
        let incarnation = ReplicaIncarnation::new(1).unwrap();
        let boot = BootId([1; 16]);
        let mut store = StoreWorker::open(
            ModelEngine::new(),
            boot,
            incarnation,
            GroupLimits::default(),
        )
        .unwrap();
        let hub = WatchHub::new(KvRevision::ZERO, KvRevision::ZERO);
        fn policy(
            store: &StoreWorker<ModelEngine>,
        ) -> coord_session::StorePolicySource<'_, StoreWorker<ModelEngine>> {
            coord_session::StorePolicySource {
                store,
                budget: coord_storage::views::ViewBudget::default(),
            }
        }

        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let ring = KeyRing::new(SigningKey::from_pkcs8_der("sts-1", &key.serialize_der()).unwrap());
        let config = BindingConfig {
            issuer: "https://sts.cluster-1".into(),
            resource: "tuplesky://cluster-1".into(),
            jwks: ring.jwks(),
            cluster: CLUSTER,
            domain: DOMAIN,
        };
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let voters: Vec<_> = (0..3u8).map(|i| ReplicaId([i; 16])).collect();
        let quorum = coord_consensus::BallotConfiguration::c2_default(
            epoch,
            Ballot {
                epoch,
                number: 0,
                leader: voters[0],
            },
            voters.into_iter().collect(),
        )
        .unwrap();
        let mut frontend = BoundFrontend::new(
            Dispatcher::new(
                Admission::new(CLUSTER, DOMAIN, AdmissionLimits::default()),
                Collector::new(CollectorConfig {
                    quorum,
                    max_pending: 64,
                    max_resolved: 16,
                    max_undelivered_bytes: usize::MAX,
                }),
                16,
            ),
            config.clone(),
            4,
            64,
        );

        // Bind: the credential names a session this node has no row
        // for, so the frontend establishes it by command...
        let credential = ring
            .sign(&ServiceClaims {
                iss: config.issuer.clone(),
                sub: hex(&ALICE.0),
                aud: config.resource.clone(),
                sid: hex(&SESSION.0),
                scope: PolicyAction::FULL_CEILING,
                rule: hex(&SESSION.0),
                generation: 1,
                jti: hex(&[9u8; 32]),
                iat: NOW,
                exp: NOW + 1000,
            })
            .unwrap()
            .into_bytes();
        let bind = frame_of(&coord_session::bind_frame(&credential).unwrap());
        assert!(matches!(
            frontend.on_frame(
                &health,
                MonotonicMillis::new(0),
                CONNECTION,
                &bind,
                &hub,
                &policy(&store)
            ),
            Ingress::Establishing(_)
        ));
        // ...and settles it from the command's outcome, which is the one
        // way a binding exists before the projection has the row.
        let establishment = coord_session::verify_bind(&config, &credential, &health, None)
            .unwrap()
            .establishment_key(&config);
        let created = Response {
            revision: KvRevision::new(1).unwrap(),
            outcome: Outcome::SessionCreated { session: SESSION },
        };
        let created = Delivery {
            connection: CONNECTION,
            retry_key: establishment,
            frame: MessageV1::Response(ResponseV1 {
                command_id: CommandId(coord_types::identity::Digest32([0xee; 32])),
                outcome: OutcomeV1::Ok {
                    revision: Some(KvRevision::new(1).unwrap()),
                    result: BoundedBytes::new(postcard::to_allocvec(&created).unwrap()).unwrap(),
                },
            })
            .encode()
            .unwrap(),
        };
        assert!(matches!(
            frontend.deliver(created, &policy(&store)),
            Delivered::Answer(_)
        ));
        assert!(frontend.binding(CONNECTION).is_some(), "not bound");

        // The bound caller asks at once.
        let mut logical = LogicalRequest::new(
            NamespaceId([5; 16]),
            CanonicalOperation::Put(PutOp {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                lease: None,
                prev_kv: false,
            }),
        );
        logical.canonicalize();
        let retry = RetryKey {
            cluster_id: CLUSTER,
            domain_id: DOMAIN,
            session_id: SESSION,
            client_instance_id: ClientInstanceId([4; 16]),
            request_sequence: RequestSequence::new(1).unwrap(),
        };
        let command = CommandId::derive(&retry, &logical).unwrap();
        let request = frame_of(
            &MessageV1::Request(RequestV1::new(retry, &logical, 0, 0).unwrap())
                .encode()
                .unwrap(),
        );
        let answered =
            super::retained_answer(&mut frontend, &store, true, &health, CONNECTION, &request);
        assert!(
            answered.is_none(),
            "a session this node has not projected was refused ahead of admission: {:?}",
            answered.as_deref().map(decode_stream)
        );
        assert!(matches!(
            frontend.on_frame(
                &health,
                MonotonicMillis::new(0),
                CONNECTION,
                &request,
                &hub,
                &policy(&store)
            ),
            Ingress::Action(Action::FanOut(_))
        ));

        // Projected and retired, the same question is refused from the
        // record, under the request's own command.
        let mut barriers = BarrierAllocator::new(incarnation, boot);
        store
            .submit(PersistBatch {
                barrier: barriers.allocate(),
                base: Some(store.application_base()),
                updates: coord_storage::policy::bootstrap_session(&SESSION, ALICE, 4, false)
                    .unwrap(),
            })
            .unwrap();
        assert_eq!(store.flush().unwrap().committed, 1);
        let refused =
            super::retained_answer(&mut frontend, &store, true, &health, CONNECTION, &request)
                .expect("a retired session is refused");
        let messages = decode_stream(&refused).unwrap();
        let [MessageV1::Response(response)] = messages.as_slice() else {
            panic!("not one response")
        };
        assert_eq!(response.command_id, command);
        assert!(
            matches!(&response.outcome, OutcomeV1::Err { code, .. }
                if *code == coord_collector::codes::NOT_ADMITTED),
            "{:?}",
            response.outcome
        );

        // task-d23: a resolve is answered from the record too.
        let answer = |frontend: &mut BoundFrontend,
                      store: &StoreWorker<ModelEngine>,
                      frame: &Frame|
         -> Option<OutcomeV1> {
            let bytes = super::retained_answer(frontend, store, true, &health, CONNECTION, frame)?;
            match decode_stream(&bytes).unwrap().as_slice() {
                [MessageV1::Response(response)] => Some(response.outcome.clone()),
                other => panic!("{other:?}"),
            }
        };
        let code_of = |outcome: Option<OutcomeV1>| match outcome {
            Some(OutcomeV1::Err { code, .. }) => Some(code),
            other => panic!("{other:?}"),
        };
        let invocation = |sequence: u64| {
            let key = RetryKey {
                request_sequence: RequestSequence::new(sequence).unwrap(),
                ..retry
            };
            (key, CommandId::derive(&key, &logical).unwrap())
        };
        let resolve_frame = |key: RetryKey, command: CommandId| {
            frame_of(
                &MessageV1::ResolveRequest(coord_types::wire_v1::ResolveRequestV1 {
                    retry_key: key,
                    command_id: command,
                })
                .encode()
                .unwrap(),
            )
        };
        let request_frame = |key: RetryKey| {
            frame_of(
                &MessageV1::Request(RequestV1::new(key, &logical, 0, 0).unwrap())
                    .encode()
                    .unwrap(),
            )
        };
        let mut write = |store: &mut StoreWorker<ModelEngine>, updates| {
            store
                .submit(PersistBatch {
                    barrier: barriers.allocate(),
                    base: Some(store.application_base()),
                    updates,
                })
                .unwrap();
            assert_eq!(store.flush().unwrap().committed, 1);
        };
        // The executed record of an invocation this frontend never saw,
        // and the payload row that says what it asked: put, then moved to
        // the command's position by its executed row (task-d113, step 2).
        // The retained outcome is a denial, which any caller may have
        // replayed.
        let executed = |key: RetryKey, command: CommandId, payload: bool| {
            let response = postcard::to_allocvec(&Response {
                revision: KvRevision::new(3).unwrap(),
                outcome: Outcome::ErrPermissionDenied,
            })
            .unwrap();
            let digest = coord_storage::retry::result_digest(&response);
            let mut updates = vec![coord_core::StoreUpdate {
                collection: coord_store_api::Collection::RetryV1.id(),
                key: coord_storage::codecs::retry_key(&key),
                value: Some(
                    coord_storage::codecs::encode_retry(&coord_storage::codecs::RetryRecordV1 {
                        command_id: command,
                        position: coord_types::ids::ExecutionPosition::new(3).unwrap(),
                        revision: None,
                        result_digest: coord_storage::retry::result_digest(&response),
                        response,
                    })
                    .unwrap(),
                ),
            }];
            if payload {
                updates.push(
                    coord_consensus::rows::payload_update(
                        &command,
                        &coord_consensus::PayloadRecordV1 {
                            retry_key: key,
                            logical: logical.canonical_bytes().unwrap(),
                            admission: None,
                            ack_through: 0,
                        },
                    )
                    .unwrap(),
                );
                updates.push(
                    coord_storage::retry::executed_update(
                        &command,
                        coord_types::ids::ExecutionPosition::new(3).unwrap(),
                        None,
                        digest,
                    )
                    .unwrap(),
                );
            }
            updates
        };
        write(
            &mut store,
            coord_storage::policy::bootstrap_session(&SESSION, ALICE, 4, true).unwrap(),
        );
        let (key2, command2) = invocation(2);
        write(&mut store, executed(key2, command2, true));
        // Asked of a frontend that never saw the request: the executed
        // result, from the record, through the output gate.
        let resolved = answer(&mut frontend, &store, &resolve_frame(key2, command2));
        assert!(
            matches!(&resolved, Some(OutcomeV1::Ok { .. })),
            "{resolved:?}"
        );
        // Without the payload row nothing can be gated, and the collector
        // answers from its memory.
        let (key3, command3) = invocation(3);
        write(&mut store, executed(key3, command3, false));
        assert_eq!(
            answer(&mut frontend, &store, &resolve_frame(key3, command3)),
            None
        );
        // An executed nothing (task-d121) writes no record under its key
        // and has no payload row to gate against. Found by command id, its
        // canonical refusal is the answer to a resolve: it reads no state,
        // and the same bytes are every voter's (Astra on #328). A request
        // of the invocation goes on to admission, where the voters' gate
        // answers it.
        let (key7, command7) = invocation(7);
        write(
            &mut store,
            vec![
                coord_consensus::rows::dependency_update(
                    coord_types::ids::ConfigurationEpoch::new(1).unwrap(),
                    &command7,
                    &coord_consensus::CommandRecord {
                        phase: coord_consensus::Phase::Commit,
                        deps: Vec::new(),
                        keys: Vec::new(),
                        payload: Some(coord_consensus::commands::NOTHING_ADMISSION),
                        paths: Vec::new(),
                        synced_seq: None,
                        path: coord_types::identity::Digest32([0; 32]),
                    },
                )
                .unwrap(),
            ],
        );
        write(
            &mut store,
            vec![
                coord_storage::retry::executed_update(
                    &command7,
                    coord_types::ids::ExecutionPosition::new(7).unwrap(),
                    None,
                    coord_storage::retry::decided_nothing_digest(),
                )
                .unwrap(),
            ],
        );
        match answer(&mut frontend, &store, &resolve_frame(key7, command7)) {
            Some(OutcomeV1::Ok {
                revision: None,
                result,
            }) => assert_eq!(
                result.as_slice(),
                coord_storage::retry::decided_nothing_response().as_slice()
            ),
            other => panic!("{other:?}"),
        }
        assert_eq!(answer(&mut frontend, &store, &request_frame(key7)), None);
        // Another command's resolve under that key is not this nothing's.
        let (_, command8) = invocation(8);
        assert_eq!(
            answer(&mut frontend, &store, &resolve_frame(key7, command8)),
            None
        );
        // A nothing writes no record under its key, so a later command
        // may take it (Astra on #328): the nothing's resolve is still
        // answered from its own execution.
        write(&mut store, executed(key7, command8, false));
        match answer(&mut frontend, &store, &resolve_frame(key7, command7)) {
            Some(OutcomeV1::Ok {
                revision: None,
                result,
            }) => assert_eq!(
                result.as_slice(),
                coord_storage::retry::decided_nothing_response().as_slice()
            ),
            other => panic!("{other:?}"),
        }
        // Past the retirement floor: retired, not unknown.
        write(
            &mut store,
            vec![coord_core::StoreUpdate {
                collection: coord_store_api::Collection::RetryFloorV1.id(),
                key: coord_storage::codecs::retry_floor_key(&SESSION, &retry.client_instance_id),
                value: Some(
                    coord_storage::codecs::encode_retry_floor(
                        &coord_storage::codecs::RetryFloorV1 {
                            floor: RequestSequence::new(4).unwrap(),
                            width: 4,
                        },
                    )
                    .unwrap(),
                ),
            }],
        );
        let (key4, command4) = invocation(4);
        assert_eq!(
            code_of(answer(
                &mut frontend,
                &store,
                &resolve_frame(key4, command4)
            )),
            Some(coord_collector::codes::RESULT_RETIRED)
        );
        // Retired again, the session may not read what the command it
        // executed produced: withheld, to a request and to a resolve,
        // and never reported as not admitted.
        write(
            &mut store,
            coord_storage::policy::bootstrap_session(&SESSION, ALICE, 4, false).unwrap(),
        );
        let (key5, command5) = invocation(5);
        write(&mut store, executed(key5, command5, true));
        assert_eq!(
            code_of(answer(&mut frontend, &store, &request_frame(key5))),
            Some(coord_collector::codes::OUTPUT_WITHHELD)
        );
        assert_eq!(
            code_of(answer(
                &mut frontend,
                &store,
                &resolve_frame(key5, command5)
            )),
            Some(coord_collector::codes::OUTPUT_WITHHELD)
        );
        // And an executed nothing, which writes no record under its key,
        // found by its command id (Astra on #328): withheld, not "not
        // admitted" and not left to the collector.
        let (key9, command9) = invocation(9);
        write(
            &mut store,
            vec![
                coord_consensus::rows::dependency_update(
                    coord_types::ids::ConfigurationEpoch::new(1).unwrap(),
                    &command9,
                    &coord_consensus::CommandRecord {
                        phase: coord_consensus::Phase::Commit,
                        deps: Vec::new(),
                        keys: Vec::new(),
                        payload: Some(coord_consensus::commands::NOTHING_ADMISSION),
                        paths: Vec::new(),
                        synced_seq: None,
                        path: coord_types::identity::Digest32([0; 32]),
                    },
                )
                .unwrap(),
                coord_storage::retry::executed_update(
                    &command9,
                    coord_types::ids::ExecutionPosition::new(9).unwrap(),
                    None,
                    coord_storage::retry::decided_nothing_digest(),
                )
                .unwrap(),
            ],
        );
        assert_eq!(
            code_of(answer(&mut frontend, &store, &request_frame(key9))),
            Some(coord_collector::codes::OUTPUT_WITHHELD)
        );
        assert_eq!(
            code_of(answer(
                &mut frontend,
                &store,
                &resolve_frame(key9, command9)
            )),
            Some(coord_collector::codes::OUTPUT_WITHHELD)
        );
        // A nothing executed at or below the floor keeps its execution
        // row by command id after acknowledgement, but its sequence is
        // retired: retired to a request and to a resolve, not withheld
        // (Astra on #330). The nothing above the floor stays withheld.
        let (key1, command1) = invocation(1);
        write(
            &mut store,
            vec![
                coord_consensus::rows::dependency_update(
                    coord_types::ids::ConfigurationEpoch::new(1).unwrap(),
                    &command1,
                    &coord_consensus::CommandRecord {
                        phase: coord_consensus::Phase::Commit,
                        deps: Vec::new(),
                        keys: Vec::new(),
                        payload: Some(coord_consensus::commands::NOTHING_ADMISSION),
                        paths: Vec::new(),
                        synced_seq: None,
                        path: coord_types::identity::Digest32([0; 32]),
                    },
                )
                .unwrap(),
                coord_storage::retry::executed_update(
                    &command1,
                    coord_types::ids::ExecutionPosition::new(1).unwrap(),
                    None,
                    coord_storage::retry::decided_nothing_digest(),
                )
                .unwrap(),
            ],
        );
        assert_eq!(
            code_of(answer(&mut frontend, &store, &request_frame(key1))),
            Some(coord_collector::codes::RESULT_RETIRED)
        );
        assert_eq!(
            code_of(answer(
                &mut frontend,
                &store,
                &resolve_frame(key1, command1)
            )),
            Some(coord_collector::codes::RESULT_RETIRED)
        );
        assert_eq!(
            code_of(answer(&mut frontend, &store, &request_frame(key9))),
            Some(coord_collector::codes::OUTPUT_WITHHELD)
        );
        // A session that may no longer execute is refused before its
        // floor is read, and retirement deleted the row: what the floor
        // covers is still retired, not left to the collector's memory.
        assert_eq!(
            code_of(answer(
                &mut frontend,
                &store,
                &resolve_frame(key4, command4)
            )),
            Some(coord_collector::codes::RESULT_RETIRED)
        );
        // And to a request re-sent at or below the floor, say by a client
        // restored from before its acknowledgement: retired too. Not
        // admitted would tell it a write that may have happened did not.
        assert_eq!(
            code_of(answer(&mut frontend, &store, &request_frame(key4))),
            Some(coord_collector::codes::RESULT_RETIRED)
        );
        // Above the floor, with no record, nothing is known here; a
        // request there is not admitted, since the session may no longer
        // execute.
        let (key6, command6) = invocation(6);
        assert_eq!(
            answer(&mut frontend, &store, &resolve_frame(key6, command6)),
            None
        );
        assert_eq!(
            code_of(answer(&mut frontend, &store, &request_frame(key6))),
            Some(coord_collector::codes::NOT_ADMITTED)
        );

        // The same questions of a voter whose policy is stale (#320):
        // each refusal read from its policy is pending, counted as
        // deferred, not denied; a retirement by the floor, and what is
        // left to the collector, are as before.
        let stale = |frontend: &mut BoundFrontend,
                     store: &StoreWorker<ModelEngine>,
                     frame: &Frame|
         -> Option<OutcomeV1> {
            let bytes = super::retained_answer(frontend, store, false, &health, CONNECTION, frame)?;
            match decode_stream(&bytes).unwrap().as_slice() {
                [MessageV1::Response(response)] => Some(response.outcome.clone()),
                other => panic!("{other:?}"),
            }
        };
        let (denied, deferred) = (frontend.denied, frontend.deferred);
        for frame in [
            request_frame(key5),
            resolve_frame(key5, command5),
            request_frame(key6),
        ] {
            let answered = stale(&mut frontend, &store, &frame);
            assert!(matches!(answered, Some(OutcomeV1::Pending)), "{answered:?}");
        }
        assert_eq!(
            (frontend.denied, frontend.deferred),
            (denied, deferred + 3),
            "deferred, not denied"
        );
        assert_eq!(
            code_of(stale(&mut frontend, &store, &resolve_frame(key4, command4))),
            Some(coord_collector::codes::RESULT_RETIRED)
        );
        assert_eq!(
            code_of(stale(&mut frontend, &store, &request_frame(key4))),
            Some(coord_collector::codes::RESULT_RETIRED)
        );
        assert_eq!(
            stale(&mut frontend, &store, &resolve_frame(key6, command6)),
            None
        );
    }

    /// A voter cut off from the domain stops authorizing from its own
    /// policy once the allowance of its last confirmed ask has passed
    /// (#312, #320).
    ///
    /// The follower here keeps a live, bound client connection. The
    /// domain revokes the caller's read through a majority the follower
    /// is not part of, so the follower's own store goes on granting it.
    /// Within the allowance it still answers from that store: that is the
    /// bound, not zero. Past it, the same question is answered with
    /// nothing -- pending, not withheld, since the caller's credential
    /// was not refused (#320 review) -- and a new bind is refused as
    /// unavailable. An ask that went nowhere, a refused one, and an
    /// answer from a voter not asked stamp nothing. Linked again, an
    /// answer past what its store has applied stamps nothing either,
    /// until the store reaches it; then it answers from a policy that
    /// has the revoke, and withholds the read.
    #[test]
    fn a_cut_off_voter_stops_answering_from_its_policy_after_the_allowance() {
        use coord_authn::ClockHealth;
        use coord_collector::{
            Admission, AdmissionLimits, Collector, CollectorConfig, Dispatcher, MonotonicMillis,
        };
        use coord_core::effect::{BootId, PersistBatch};
        use coord_core::outbox::BarrierAllocator;
        use coord_session::{BindError, BindingConfig, BoundFrontend, Ingress, PolicySource as _};
        use coord_state::Response;
        use coord_state::plan::Outcome;
        use coord_state::policy::{Action as PolicyAction, KeyInterval, PolicyRule};
        use coord_storage::{GroupLimits, StoreWorker, WatchHub};
        use coord_store_testkit::model::ModelEngine;
        use coord_sts::{KeyRing, ServiceClaims, SigningKey};
        use coord_types::ids::{
            Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, KvRevision,
            NamespaceId, PolicyRuleId, PrincipalId, ReplicaId, ReplicaIncarnation, RequestSequence,
            SessionId,
        };
        use coord_types::logical_v1::{CanonicalOperation, KeyRange, LogicalRequest, RangeOp};
        use coord_types::wire_v1::{
            Frame, FrameReader, MessageV1, OutcomeV1, RequestV1, decode_stream,
        };
        use coord_types::{CommandId, RetryKey};
        use std::time::{Duration, Instant};

        const CLUSTER: ClusterId = ClusterId([1; 16]);
        const DOMAIN: DomainId = DomainId([2; 16]);
        const SESSION: SessionId = SessionId([3; 16]);
        const ALICE: PrincipalId = PrincipalId([0xa; 16]);
        const NS: NamespaceId = NamespaceId([5; 16]);
        const NOW: u64 = 1_700_000_000;
        const CONNECTION: u64 = 7;
        let frame_of = |bytes: &[u8]| -> Frame {
            let mut reader = FrameReader::new();
            reader.push(bytes).unwrap();
            reader.next_frame().unwrap().unwrap()
        };
        let health = ClockHealth::healthy(NOW, 5);
        fn policy(
            store: &StoreWorker<ModelEngine>,
            fresh: bool,
        ) -> super::Fresh<coord_session::StorePolicySource<'_, StoreWorker<ModelEngine>>> {
            super::Fresh {
                source: coord_session::StorePolicySource {
                    store,
                    budget: coord_storage::views::ViewBudget::default(),
                },
                fresh,
                until: None,
            }
        }

        // The caller's read of `k`, and the rule that grants it.
        let mut logical = LogicalRequest::new(
            NS,
            CanonicalOperation::Range(RangeOp {
                range: KeyRange::exact(b"k".to_vec()),
                revision: None,
                limit: 0,
                keys_only: false,
                count_only: false,
            }),
        );
        logical.canonicalize();
        let rule = PolicyRuleId([1; 16]);
        let grant = coord_storage::policy::rule_update(
            &rule,
            &PolicyRule {
                principal: ALICE,
                action: PolicyAction::Read,
                namespace: NS,
                interval: KeyInterval {
                    lower: vec![],
                    upper: Some(b"z".to_vec()),
                },
            },
        )
        .unwrap();
        let retry = RetryKey {
            cluster_id: CLUSTER,
            domain_id: DOMAIN,
            session_id: SESSION,
            client_instance_id: ClientInstanceId([4; 16]),
            request_sequence: RequestSequence::new(2).unwrap(),
        };
        let command = CommandId::derive(&retry, &logical).unwrap();
        // The read executed: its retained result, with the payload row
        // that says what it asked (task-d23).
        let response = postcard::to_allocvec(&Response {
            revision: KvRevision::new(3).unwrap(),
            outcome: Outcome::Range {
                items: vec![],
                count: 0,
                more: false,
            },
        })
        .unwrap();
        let digest = coord_storage::retry::result_digest(&response);
        let position = coord_types::ids::ExecutionPosition::new(3).unwrap();
        let mut updates =
            coord_storage::policy::bootstrap_session(&SESSION, ALICE, 4, true).unwrap();
        updates.push(grant.clone());
        updates.push(coord_core::StoreUpdate {
            collection: coord_store_api::Collection::RetryV1.id(),
            key: coord_storage::codecs::retry_key(&retry),
            value: Some(
                coord_storage::codecs::encode_retry(&coord_storage::codecs::RetryRecordV1 {
                    command_id: command,
                    position,
                    revision: None,
                    result_digest: digest,
                    response,
                })
                .unwrap(),
            ),
        });
        updates.push(
            coord_consensus::rows::payload_update(
                &command,
                &coord_consensus::PayloadRecordV1 {
                    retry_key: retry,
                    logical: logical.canonical_bytes().unwrap(),
                    admission: None,
                    ack_through: 0,
                },
            )
            .unwrap(),
        );
        updates
            .push(coord_storage::retry::executed_update(&command, position, None, digest).unwrap());

        // The follower, and a voter of the majority, with the same state.
        let incarnation = ReplicaIncarnation::new(1).unwrap();
        let boot = BootId([1; 16]);
        let mut barriers = BarrierAllocator::new(incarnation, boot);
        let mut open = |updates: Vec<coord_core::StoreUpdate>| {
            let mut store = StoreWorker::open(
                ModelEngine::new(),
                boot,
                incarnation,
                GroupLimits::default(),
            )
            .unwrap();
            store
                .submit(PersistBatch {
                    barrier: barriers.allocate(),
                    base: Some(store.application_base()),
                    updates,
                })
                .unwrap();
            assert_eq!(store.flush().unwrap().committed, 1);
            store
        };
        let mut follower = open(updates.clone());
        let majority = open(updates);
        let hub = WatchHub::new(KvRevision::ZERO, KvRevision::ZERO);

        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let ring = KeyRing::new(SigningKey::from_pkcs8_der("sts-1", &key.serialize_der()).unwrap());
        let config = BindingConfig {
            issuer: "https://sts.cluster-1".into(),
            resource: "tuplesky://cluster-1".into(),
            jwks: ring.jwks(),
            cluster: CLUSTER,
            domain: DOMAIN,
        };
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let voters: Vec<_> = (0..3u8).map(|i| ReplicaId([i; 16])).collect();
        let quorum = coord_consensus::BallotConfiguration::c2_default(
            epoch,
            Ballot {
                epoch,
                number: 0,
                leader: voters[0],
            },
            voters.into_iter().collect(),
        )
        .unwrap();
        let mut frontend = BoundFrontend::new(
            Dispatcher::new(
                Admission::new(CLUSTER, DOMAIN, AdmissionLimits::default()),
                Collector::new(CollectorConfig {
                    quorum,
                    max_pending: 64,
                    max_resolved: 16,
                    max_undelivered_bytes: usize::MAX,
                }),
                16,
            ),
            config.clone(),
            4,
            64,
        );
        let credential = ring
            .sign(&ServiceClaims {
                iss: config.issuer.clone(),
                sub: hex(&ALICE.0),
                aud: config.resource.clone(),
                sid: hex(&SESSION.0),
                scope: PolicyAction::FULL_CEILING,
                rule: hex(&SESSION.0),
                generation: 1,
                jti: hex(&[9u8; 32]),
                iat: NOW,
                exp: NOW + 1000,
            })
            .unwrap()
            .into_bytes();
        let bind = frame_of(&coord_session::bind_frame(&credential).unwrap());
        let request = frame_of(
            &MessageV1::Request(RequestV1::new(retry, &logical, 0, 0).unwrap())
                .encode()
                .unwrap(),
        );
        let ask = |frontend: &mut BoundFrontend,
                   follower: &StoreWorker<ModelEngine>,
                   fresh: bool|
         -> OutcomeV1 {
            let bytes =
                super::retained_answer(frontend, follower, fresh, &health, CONNECTION, &request)
                    .expect("the record answers");
            match decode_stream(&bytes).unwrap().as_slice() {
                [MessageV1::Response(response)] => response.outcome.clone(),
                other => panic!("{other:?}"),
            }
        };

        // A confirmed ask (#320): the follower asks its leader, which
        // answers with the position its read round confirmed. The
        // follower's store is at it, so the ask's send time is the
        // stamp: the caller binds on the follower, a live connection,
        // and its read is answered.
        let allowance = Duration::from_secs(5);
        let mut recency = super::Recency::new(allowance);
        assert!(!recency.fresh(Instant::now()), "nothing seen yet");
        let leader = ReplicaId([0; 16]);
        let ballot = Ballot {
            epoch,
            number: 1,
            leader,
        };
        let through = |ask: u64, position| coord_collector::FreshnessAnswerV1 {
            ballot,
            ask,
            outcome: coord_collector::FreshnessOutcomeV1::Through { position },
        };
        let refused = |ask: u64| coord_collector::FreshnessAnswerV1 {
            ballot,
            ask,
            outcome: coord_collector::FreshnessOutcomeV1::Refused {
                reason: coord_collector::ReadRefusal::Expired,
            },
        };
        let applied = coord_types::ids::ExecutionPosition::new(3).unwrap();
        let led = Instant::now();
        let first = recency.ask(led, leader, ballot);
        recency.on_answer(
            leader,
            &through(first, applied),
            applied,
            led + Duration::from_millis(3),
        );
        assert!(recency.fresh(led), "stamped at the ask's send time");
        assert!(matches!(
            frontend.on_frame(
                &health,
                MonotonicMillis::new(0),
                CONNECTION,
                &bind,
                &hub,
                &policy(&follower, recency.fresh(led))
            ),
            Ingress::Bound(_)
        ));
        assert!(matches!(
            ask(&mut frontend, &follower, recency.fresh(led)),
            OutcomeV1::Ok { .. }
        ));

        // The follower is cut off. Its next ask goes nowhere, the one
        // after is refused, and an answer from a voter it did not ask
        // is dropped: none of them stamps.
        let unsent = recency.ask(led + Duration::from_secs(1), leader, ballot);
        recency.unsent(unsent);
        let second = recency.ask(led + Duration::from_secs(2), leader, ballot);
        recency.on_answer(
            leader,
            &refused(second),
            applied,
            led + Duration::from_secs(2),
        );
        let third = recency.ask(led + Duration::from_secs(3), leader, ballot);
        recency.on_answer(
            ReplicaId([1; 16]),
            &through(third, applied),
            applied,
            led + Duration::from_secs(3),
        );
        // The majority revokes the read. The follower never learns it:
        // its store still grants what the majority's no longer does.
        let mut revoke = grant;
        revoke.value = None;
        let mut majority = majority;
        majority
            .submit(PersistBatch {
                barrier: barriers.allocate(),
                base: Some(majority.application_base()),
                updates: vec![revoke.clone()],
            })
            .unwrap();
        assert_eq!(majority.flush().unwrap().committed, 1);
        let read_granted = |store: &StoreWorker<ModelEngine>| {
            policy(store, true)
                .barrier(NS, &SESSION)
                .unwrap()
                .permits_read(b"k")
        };
        assert!(!read_granted(&majority), "the majority revoked it");
        assert!(read_granted(&follower), "the follower never learned it");

        // Within the allowance of the last stamp, the follower still
        // answers from its store.
        let edge = led + allowance;
        assert!(matches!(
            ask(&mut frontend, &follower, recency.fresh(edge)),
            OutcomeV1::Ok { .. }
        ));
        // Past it, nothing more: the read is held as pending, which the
        // caller asks again about rather than taking as a refusal of its
        // credential, and a new bind is refused as unavailable.
        let past = edge + Duration::from_millis(1);
        assert!(!recency.fresh(past));
        let (denied, deferred) = (frontend.denied, frontend.deferred);
        let answered = ask(&mut frontend, &follower, recency.fresh(past));
        assert!(matches!(answered, OutcomeV1::Pending), "{answered:?}");
        assert_eq!(
            (frontend.denied, frontend.deferred),
            (denied, deferred + 1),
            "deferred, not denied"
        );
        assert!(matches!(
            frontend.on_frame(
                &health,
                MonotonicMillis::new(0),
                CONNECTION + 1,
                &bind,
                &hub,
                &policy(&follower, recency.fresh(past))
            ),
            Ingress::Rejected(BindError::Stale)
        ));
        // Control: the follower's store alone would have answered.
        assert!(matches!(
            ask(&mut frontend, &follower, true),
            OutcomeV1::Ok { .. }
        ));

        // Linked again, but behind (#320 review, finding 1): its leader
        // answers with a position past what the follower has applied, so
        // the answer does not stamp, and the follower still answers
        // nothing from its policy.
        let back = past + Duration::from_secs(1);
        let fourth = recency.ask(back, leader, ballot);
        let revoked = applied.checked_next().unwrap();
        recency.on_answer(leader, &through(fourth, revoked), applied, back);
        assert!(!recency.fresh(back), "its store is behind the answer");
        assert!(matches!(
            ask(&mut frontend, &follower, recency.fresh(back)),
            OutcomeV1::Pending
        ));
        // It applies the revoke and reaches that position: the ask's
        // send time is its stamp, and its policy, now current, refuses
        // the read.
        follower
            .submit(PersistBatch {
                barrier: barriers.allocate(),
                base: Some(follower.application_base()),
                updates: vec![revoke],
            })
            .unwrap();
        assert_eq!(follower.flush().unwrap().committed, 1);
        let caught_up = back + Duration::from_millis(10);
        recency.reach(revoked, caught_up);
        assert!(recency.fresh(caught_up), "stamped at the ask's send time");
        let deferred = frontend.deferred;
        let answered = ask(&mut frontend, &follower, recency.fresh(caught_up));
        assert!(
            matches!(
                answered,
                OutcomeV1::Err { code, .. } if code == coord_collector::codes::OUTPUT_WITHHELD
            ),
            "withheld under the current policy: {answered:?}"
        );
        assert_eq!(frontend.deferred, deferred, "not deferred");
    }

    /// A disclosure that names a past invocation waits for a cut (#312
    /// finding 1, task-d145): an answer to an ask sent at or after it
    /// arrived, reached by this voter's store. A policy fresh by the
    /// allowance is not enough, an ask sent before the arrival does not
    /// cut however late its answer comes, and wanting a cut makes an ask
    /// due at once rather than at the period.
    #[test]
    fn a_disclosure_waits_for_an_ask_sent_after_it_arrived() {
        use coord_collector::{FreshnessAnswerV1, FreshnessOutcomeV1};
        use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition};
        use std::time::{Duration, Instant};

        let allowance = Duration::from_secs(8);
        let mut recency = super::Recency::new(allowance);
        let leader = ReplicaId([0; 16]);
        let ballot = Ballot {
            epoch: ConfigurationEpoch::new(1).unwrap(),
            number: 1,
            leader,
        };
        let through = |ask: u64, position| FreshnessAnswerV1 {
            ballot,
            ask,
            outcome: FreshnessOutcomeV1::Through { position },
        };
        let three = ExecutionPosition::new(3).unwrap();
        let five = ExecutionPosition::new(5).unwrap();
        let ms = Duration::from_millis(1);

        let t0 = Instant::now();
        let first = recency.ask(t0, leader, ballot);
        recency.on_answer(leader, &through(first, three), three, t0 + ms);
        // An ask in flight when the frame arrives: sent before it.
        let early = recency.ask(t0 + ms, leader, ballot);

        let arrival = t0 + 2 * ms;
        assert!(recency.fresh(arrival), "fresh by the allowance");
        assert!(!recency.cut(arrival), "but no ask after it");
        assert!(!recency.due(arrival, ballot), "nor one due by the period");
        recency.want_cut(arrival);
        assert!(recency.due(arrival, ballot), "wanting a cut: due at once");
        assert_eq!(recency.next_ask_at(), Some(arrival));

        // The early ask's answer is reached: it stamps, but does not cut.
        recency.on_answer(leader, &through(early, three), three, arrival + ms);
        assert!(!recency.cut(arrival));

        let asked = arrival + ms;
        let after = recency.ask(asked, leader, ballot);
        assert!(!recency.due(asked, ballot), "the cut is asked for");
        assert_eq!(recency.next_ask_at(), Some(asked + allowance / 2));

        // Its answer names a position the store has not reached: no cut
        // yet, until the store reaches it.
        recency.on_answer(leader, &through(after, five), three, asked + ms);
        assert!(!recency.cut(arrival));
        recency.reach(five, asked + 2 * ms);
        assert!(recency.cut(arrival));
        assert!(!recency.cut(asked + ms), "a later arrival wants its own");
    }

    /// When a voter asks its leader again (#320): never having asked, at
    /// once; after an answered ask, half the allowance later, so one lost
    /// ask or answer still leaves time before the stamp runs out; after
    /// an ask refused or never sent, an eighth; and at once when the
    /// ballot it follows moves.
    #[test]
    fn the_next_freshness_ask_is_paced_by_how_the_last_one_went() {
        use coord_collector::{FreshnessAnswerV1, FreshnessOutcomeV1, ReadRefusal};
        use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition};
        use std::time::{Duration, Instant};

        let allowance = Duration::from_secs(8);
        let mut recency = super::Recency::new(allowance);
        let leader = ReplicaId([0; 16]);
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let ballot = Ballot {
            epoch,
            number: 1,
            leader,
        };
        let applied = ExecutionPosition::new(3).unwrap();
        let through = |ask: u64| FreshnessAnswerV1 {
            ballot,
            ask,
            outcome: FreshnessOutcomeV1::Through { position: applied },
        };
        let refused = |ask: u64| FreshnessAnswerV1 {
            ballot,
            ask,
            outcome: FreshnessOutcomeV1::Refused {
                reason: ReadRefusal::Expired,
            },
        };
        let ms = Duration::from_millis(1);

        let t0 = Instant::now();
        assert!(recency.due(t0, ballot), "never asked: due at once");
        assert_eq!(recency.next_ask_at(), None);

        let first = recency.ask(t0, leader, ballot);
        recency.on_answer(leader, &through(first), applied, t0);
        assert!(recency.fresh(t0));
        assert_eq!(recency.next_ask_at(), Some(t0 + allowance / 2));
        assert!(!recency.due(t0 + allowance / 2 - ms, ballot));
        assert!(recency.due(t0 + allowance / 2, ballot));
        // The ballot it follows moves: due at once, period or not.
        let moved = Ballot {
            number: 2,
            ..ballot
        };
        assert!(recency.due(t0 + ms, moved));

        let t1 = t0 + allowance / 2;
        let second = recency.ask(t1, leader, ballot);
        recency.on_answer(leader, &refused(second), applied, t1);
        assert_eq!(recency.next_ask_at(), Some(t1 + allowance / 8), "refused");
        assert!(recency.due(t1 + allowance / 8, ballot));

        let t2 = t1 + allowance / 8;
        let third = recency.ask(t2, leader, ballot);
        recency.unsent(third);
        assert_eq!(recency.next_ask_at(), Some(t2 + allowance / 8), "unsent");
        // An answer to an ask never sent stamps nothing.
        let stamped = recency.last;
        recency.on_answer(leader, &through(third), applied, t2);
        assert_eq!(recency.last, stamped, "an unsent ask was answered");
        assert_eq!(recency.last, Some(t0));

        // Asked and answered again: back to half the allowance, and
        // stamped at that ask's send time.
        let t3 = t2 + allowance / 8;
        let fourth = recency.ask(t3, leader, ballot);
        assert_eq!(recency.next_ask_at(), Some(t3 + allowance / 2));
        recency.on_answer(leader, &through(fourth), applied, t3 + ms);
        assert!(recency.fresh(t3 + allowance));
        assert!(!recency.fresh(t3 + allowance + ms));
    }

    /// An answer to an ask sent under one ballot stamps the voter even
    /// when it arrives after the ballot it follows has moved (#320
    /// follow-up). `Recency` keeps no ballot with an ask, and needs none.
    ///
    /// The answer says that a round the leader started after the ask
    /// arrived was confirmed by a quorum still in the ask's ballot, and
    /// that everything the leader proposed below the ask's index had
    /// executed. A later ballot's commits need a quorum that has left the
    /// ask's ballot, and that quorum shares a voter with the confirming
    /// one, which left after it confirmed: after the ask arrived. So what
    /// a later ballot commits is after the ask too, and is what the
    /// allowance after the ask's send time bounds, as for any answer. An
    /// answer covers everything committed before its ask arrived, and
    /// nothing after, whichever ballot the voter follows by then.
    #[test]
    fn an_answer_after_the_ballot_moved_still_stamps_its_send_time() {
        use coord_collector::{FreshnessAnswerV1, FreshnessOutcomeV1};
        use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition};
        use std::time::{Duration, Instant};

        let allowance = Duration::from_secs(8);
        let mut recency = super::Recency::new(allowance);
        let leader = ReplicaId([0; 16]);
        let next = ReplicaId([1; 16]);
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let ballot = Ballot {
            epoch,
            number: 1,
            leader,
        };
        let moved = Ballot {
            epoch,
            number: 2,
            leader: next,
        };
        let applied = ExecutionPosition::new(3).unwrap();
        let ms = Duration::from_millis(1);

        let t0 = Instant::now();
        let first = recency.ask(t0, leader, ballot);
        // The ballot moves before the answer comes back, and the voter
        // asks the new leader at once.
        assert!(recency.due(t0 + ms, moved));
        let second = recency.ask(t0 + ms, next, moved);
        // The old leader's answer, under the old ballot, stamps the
        // first ask's send time.
        recency.on_answer(
            leader,
            &FreshnessAnswerV1 {
                ballot,
                ask: first,
                outcome: FreshnessOutcomeV1::Through { position: applied },
            },
            applied,
            t0 + 2 * ms,
        );
        assert_eq!(recency.last, Some(t0));
        assert!(recency.fresh(t0 + allowance));
        assert!(!recency.fresh(t0 + allowance + ms));
        // An answer is taken only from the voter its ask went to: the
        // new leader can't answer the old leader's ask.
        recency.on_answer(
            next,
            &FreshnessAnswerV1 {
                ballot: moved,
                ask: first,
                outcome: FreshnessOutcomeV1::Through { position: applied },
            },
            applied,
            t0 + 3 * ms,
        );
        assert_eq!(recency.last, Some(t0));
        // The new leader's answer to the ask sent to it stamps later.
        recency.on_answer(
            next,
            &FreshnessAnswerV1 {
                ballot: moved,
                ask: second,
                outcome: FreshnessOutcomeV1::Through { position: applied },
            },
            applied,
            t0 + 3 * ms,
        );
        assert_eq!(recency.last, Some(t0 + ms));
    }

    /// Held evidence registers when it is due to be let go.
    ///
    /// The hold is applied only when a turn runs. Without a deadline an
    /// idle voter never runs one, so evidence parked just before the
    /// domain went quiet sat past the hold and `unclaimed` was not said
    /// until unrelated traffic arrived. What the domain registers is the
    /// held evidence's own next expiry; that it is the oldest hold, and
    /// moves on once the turn it wakes lets that evidence go, is tested
    /// with the type itself in coord-daemon
    /// (`the_next_expiry_is_the_oldest_hold_and_moves_on_when_it_goes`),
    /// which is also the only crate allowed to mint the voter provenance
    /// a held frame carries.
    #[test]
    fn held_evidence_registers_its_own_next_expiry() {
        use super::{Deadline, PARKED_EVIDENCE, PARKED_HOLD};

        let parked = coord_daemon::parked::Parked::new(PARKED_HOLD, PARKED_EVIDENCE);
        assert_eq!(parked.next_deadline(), None, "nothing held, nothing due");
        assert_eq!(parked.next_deadline(), parked.next_expiry());
    }

    /// A pass drains a burst, and stops where the loop has something else to
    /// do: a flush due, a hand-off due, or a turn's worth of events taken.
    #[test]
    fn a_pass_drains_a_burst_within_the_loops_other_bounds() {
        use std::time::Duration;
        let spent = Duration::from_micros(10);
        assert!(drains_on(DRAIN_EVENTS - 1, false, spent));
        assert!(!drains_on(DRAIN_EVENTS, false, spent));
        assert!(!drains_on(1, true, spent), "a flush is due");
        assert!(!drains_on(1, false, HAND_OFF_WITHIN), "a hand-off is due");
        // What a pass's own submissions leave for the voter's turn, that
        // turn serves.
        assert!(DRAIN_EVENTS as usize <= super::Budgets::default().local_per_turn);
        // The caller's plane keeps its share within a drain.
        const { assert!(DRAIN_EVENTS > PEER_BEFORE_API) };
    }

    /// The peer plane's priority is a budget, not a licence.
    ///
    /// Without the budget a busy domain keeps the peer plane ready on
    /// every poll and the caller's plane is never polled: measured on a
    /// three-voter domain under the benchmark's load, one voter served
    /// 4560 api events and then not one more while its peer arm took
    /// another 80000, and every caller bound to that frontend waited
    /// out its deadline against a node that was otherwise working.
    /// A full group queued behind an append that is out is not a flush
    /// (task-d54): it could move nothing until the append is back.
    #[test]
    fn a_full_group_behind_an_append_out_is_not_flushed() {
        assert!(flush_due(FLUSH_QUEUED, false, false, 0));
        assert!(!flush_due(FLUSH_QUEUED, true, false, 0));
        assert!(!flush_due(FLUSH_QUEUED * 4, true, false, 0));
        assert!(!flush_due(FLUSH_QUEUED - 1, false, false, FLUSH_EVENTS));
        // A flush owed after a run of events is owed whatever is out:
        // `owes_flush` already leaves out what waits on the append.
        assert!(flush_due(0, true, true, FLUSH_EVENTS));
        assert!(!flush_due(0, false, true, FLUSH_EVENTS - 1));
    }

    #[test]
    fn an_acknowledgement_cadence_is_a_threshold_and_a_delay_or_off() {
        use coord_transport::AckFrequency;
        assert_eq!(
            super::ack_frequency("4, 2000"),
            Some(Some(AckFrequency {
                threshold: 4,
                max_delay: Some(std::time::Duration::from_millis(2)),
            }))
        );
        // A threshold alone keeps the peer's own delay.
        assert_eq!(
            super::ack_frequency("8"),
            Some(Some(AckFrequency {
                threshold: 8,
                max_delay: None,
            }))
        );
        assert_eq!(super::ack_frequency("8"), Some(Some(AckFrequency::DEFAULT)));
        // `off` asks nothing: QUIC's own cadence, the control.
        assert_eq!(super::ack_frequency(" off "), Some(None));
        for malformed in [
            "",
            "4,",
            ",2000",
            "four,2000",
            "4,2ms",
            "-1,2000",
            "of",
            "none",
        ] {
            assert_eq!(super::ack_frequency(malformed), None, "{malformed:?}");
        }
    }

    #[test]
    fn reordering_thresholds_parse_from_the_environments_spelling() {
        use coord_transport::Reordering;
        assert_eq!(
            super::reordering(" 16, 10 "),
            Some(Reordering {
                packets: 16,
                time_eighths: 10,
            })
        );
        // `quic` is QUIC's own thresholds, the default; `time` is loss by
        // time alone.
        assert_eq!(super::reordering("quic"), Some(Reordering::QUIC));
        assert_eq!(super::reordering("3,9"), Some(Reordering::QUIC));
        assert_eq!(super::reordering(" time "), Some(Reordering::BY_TIME));
        assert_eq!(
            super::reordering("3,32"),
            Some(Reordering {
                packets: 3,
                time_eighths: Reordering::MAX_TIME_EIGHTHS,
            })
        );
        // Below QUIC's is refused: the setting tolerates more, never less.
        // Past four round trips is refused too: a loss would wait for the
        // probe timeout.
        for refused in [
            "",
            "16",
            "16,",
            ",10",
            "2,10",
            "16,8",
            "3,33",
            "3,100000",
            "sixteen,10",
            "16,1.25",
            "off",
        ] {
            assert_eq!(super::reordering(refused), None, "{refused:?}");
        }
    }

    #[test]
    fn congestion_and_initial_round_trip_parse_from_the_environments_spelling() {
        use coord_transport::Congestion;
        assert_eq!(super::congestion("cubic"), Some(Congestion::Cubic));
        assert_eq!(super::congestion(" bbr "), Some(Congestion::Bbr));
        assert_eq!(super::congestion("newreno"), Some(Congestion::NewReno));
        for refused in ["", "BBR", "reno", "bbr2", "cubic,bbr"] {
            assert_eq!(super::congestion(refused), None, "{refused:?}");
        }
        assert_eq!(
            super::initial_rtt(" 140 "),
            Some(std::time::Duration::from_millis(140))
        );
        assert_eq!(
            super::initial_rtt("1000"),
            Some(std::time::Duration::from_secs(1))
        );
        for refused in ["", "0", "1001", "140ms", "-1", "0.5"] {
            assert_eq!(super::initial_rtt(refused), None, "{refused:?}");
        }
        assert_eq!(super::window_floor("0"), Some(0));
        assert_eq!(super::window_floor(" 262144 "), Some(256 << 10));
        assert_eq!(super::window_floor("4194304"), Some(4 << 20));
        for refused in ["", "4194305", "64K", "-1", "1.5"] {
            assert_eq!(super::window_floor(refused), None, "{refused:?}");
        }
    }

    #[test]
    fn the_peer_planes_priority_is_bounded_so_a_caller_is_never_starved() {
        // Ordinary: the peer plane goes first, which is the ordering
        // that makes a caller's own request finish.
        assert!(!poll_api_first(0));
        assert!(!poll_api_first(1));
        assert!(!poll_api_first(PEER_BEFORE_API - 1));
        // And a run of peer events cannot go on for ever.
        assert!(poll_api_first(PEER_BEFORE_API));
        assert!(poll_api_first(u32::MAX));
        // The budget is big enough that the ordering still holds for
        // what it is for -- a burst of votes for one command, or a
        // recovery summary -- and small enough that a caller waits for
        // a bounded number of frames rather than for the domain to go
        // quiet.
        //
        // And it is the caller's plane's share when the peer plane never
        // goes quiet: one event in `PEER_BEFORE_API + 1`. At 64 a
        // catching-up replica's callers got 2 to 7 events a second and
        // waited out their deadlines on answers already on the wire.
        assert!((8..=16).contains(&PEER_BEFORE_API));
    }

    /// A condition that keeps happening is said in full a few times and
    /// then logarithmically, so a node under sustained backpressure
    /// describes itself instead of transcribing itself.
    ///
    /// The number that matters is the last one: 100_000 occurrences
    /// must cost tens of lines, not 100_000. A voter of three spent a
    /// 106 MB log and the turns it needed to catch up saying
    /// `Backpressure` once per refusal, and the domain lost it.
    #[test]
    fn a_condition_that_keeps_happening_is_said_less_as_it_does() {
        let mut said = Recurring::default();
        let mut lines = 0;
        let mut last = 0;
        for _ in 0..100_000 {
            if let Some(n) = said.seen("Backpressure") {
                lines += 1;
                last = n;
            }
        }
        assert!(
            lines < 32,
            "100000 occurrences cost {lines} lines, which is not logarithmic"
        );
        assert!(
            last * 2 > 100_000,
            "the last line said {last}, which is not within a factor of two of 100000"
        );
        // The first few are said in full, because an operator chasing a
        // handful of refusals wants all of them.
        let mut fresh = Recurring::default();
        for n in 1..=SAID_IN_FULL {
            assert_eq!(fresh.seen("Duplicate"), Some(n));
        }
    }

    /// Reasons are counted apart, and a reason carrying a command
    /// identity is still one reason.
    #[test]
    fn a_reason_is_its_head_and_the_set_of_them_is_bounded() {
        let mut said = Recurring::default();
        // Two reasons, counted separately.
        assert_eq!(said.seen("Backpressure"), Some(1));
        assert_eq!(said.seen("Duplicate(CommandIdDigest32(aa))"), Some(1));
        assert_eq!(said.seen("Backpressure"), Some(2));
        // A different digest is the same reason, which is the whole
        // point: keyed by the full string this would never repeat and
        // would never be folded.
        assert_eq!(said.seen("Duplicate(CommandIdDigest32(bb))"), Some(2));
        // And a build that started producing unbounded reason heads
        // costs a fold rather than a growing map.
        let mut many = Recurring::default();
        for n in 0..(RECURRING_REASONS * 4) {
            many.seen(&format!("reason{n}"));
        }
        assert!(many.counts.len() <= RECURRING_REASONS + 1);
    }

    /// A replica catching up asks a batch at a time, and a partial
    /// answer is not a complete one.
    ///
    /// The negative control is the third case: with the old rule -- ask
    /// again as soon as anything came back -- it is true, and one
    /// payload landing puts another whole batch on the bulk lane. That
    /// is what made a replica behind by a few hundred commands ask
    /// thousands of times a second, fill the lane its answers travel
    /// on, and never catch up.
    #[test]
    fn a_replica_asks_again_when_its_batch_is_answered_in_full_and_not_before() {
        let t0 = std::time::Instant::now();
        // Nothing asked yet: ask.
        assert!(ask_for_payloads_now(None, 0, t0));
        // A batch of eight asked, none answered, no time passed.
        let asked = Some((t0, 0, 8));
        assert!(!ask_for_payloads_now(asked, 0, t0));
        // Seven of eight back. Still outstanding -- this is the case
        // the old rule got wrong.
        assert!(!ask_for_payloads_now(asked, 7, t0));
        // All eight back: ask again at once, without waiting out the
        // interval. This is what lets a replica behind by more than one
        // batch catch up at a batch per round trip.
        assert!(ask_for_payloads_now(asked, 8, t0));
        // A late or duplicated answer -- to an ask the retry floor
        // repeated, or one a later ask superseded -- never reaches the
        // count: the machine counts only answers to the outstanding ask,
        // each once (coord-consensus's
        // `a_late_or_duplicated_payload_answer_does_not_count_as_answering_the_ask`).
        // So the count cannot pass the ask's own size, and a duplicate of
        // the seventh answer is still seven.
        assert!(!ask_for_payloads_now(asked, 7, t0));
        // Not answered, but the interval has passed: ask again, so a
        // batch the peer cannot answer does not stop the asking.
        assert!(ask_for_payloads_now(
            asked,
            3,
            t0 + PAYLOAD_RETRY + std::time::Duration::from_millis(1)
        ));
    }

    /// One ask is for at most the protocol's bound, and for no more
    /// than is missing -- so a replica missing three does not wait for
    /// eight answers that are not coming.
    #[test]
    fn an_ask_is_for_what_is_missing_up_to_the_protocol_bound() {
        assert_eq!(payload_batch_size(0), 0);
        assert_eq!(payload_batch_size(3), 3);
        assert_eq!(
            payload_batch_size(coord_consensus::messages::MAX_PAYLOAD_TRANSFER),
            coord_consensus::messages::MAX_PAYLOAD_TRANSFER as u64
        );
        assert_eq!(
            payload_batch_size(10_000),
            coord_consensus::messages::MAX_PAYLOAD_TRANSFER as u64
        );
        // And a short ask is answered in full by its own size, not by
        // the bound: a replica missing three that gets three asks again
        // at once.
        let t0 = std::time::Instant::now();
        assert!(ask_for_payloads_now(
            Some((t0, 0, payload_batch_size(3))),
            3,
            t0
        ));
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn b64url(bytes: &[u8]) -> String {
        const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let b = [
                chunk[0],
                *chunk.get(1).unwrap_or(&0),
                *chunk.get(2).unwrap_or(&0),
            ];
            let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(A[((n >> (18 - 6 * i)) & 0x3f) as usize] as char);
                }
            }
        }
        out
    }

    fn membership() -> coord_membership::membership::Membership {
        let manifest = GenesisManifest {
            cluster: hex(&[0x11; 16]),
            domain: hex(&[0x22; 16]),
            epoch: 1,
            voters: (1u8..=3)
                .map(|n| VoterSeed {
                    node: hex(&[n; 16]),
                    incarnation: u64::from(n) * 7,
                    public_key: b64url(&[n; 32]),
                })
                .collect(),
            issuer_roots: vec![b64url(&[0xca; 8])],
            wif_rules: vec![serde_json::json!({ "issuer": "test" })],
            admin: hex(&[0xa; 16]),
            protocol_version: 1,
            features: Vec::new(),
            restores: None,
        };
        coord_membership::membership::Membership::from_genesis(&manifest).expect("membership")
    }

    fn peer(replica: u8, incarnation: ReplicaIncarnation) -> coord_core::effect::PeerId {
        coord_core::effect::PeerId {
            replica: ReplicaId([replica; 16]),
            incarnation,
        }
    }

    /// A machine leaves the generation open, and the committed
    /// configuration fills it in.
    ///
    /// This is the same rule a submission's fan-out follows, and it has
    /// to be: a sender does not know which incarnation of another node
    /// is current, so a runtime that passed the open value through
    /// would address a generation that exists nowhere and reach nobody.
    #[test]
    fn an_open_generation_is_resolved_to_the_committed_one() {
        let membership = membership();

        assert_eq!(
            addressed(&membership, peer(2, ReplicaIncarnation::ZERO)),
            Some(peer(2, ReplicaIncarnation::new(14).unwrap())),
            "voter 2 is committed at incarnation 14"
        );
    }

    /// And a generation a machine did name is held to the committed one
    /// rather than believed.
    ///
    /// A protocol frame reaching a generation the cluster has replaced
    /// is a frame from a node that is no longer this node, so it is not
    /// sent at all -- the alternative is a vote counted for a replica
    /// that the configuration has moved on from.
    #[test]
    fn a_generation_the_configuration_replaced_is_not_addressed() {
        let membership = membership();

        assert_eq!(
            addressed(&membership, peer(2, ReplicaIncarnation::new(13).unwrap())),
            None,
            "voter 2 is committed at 14, not 13"
        );
        assert_eq!(
            addressed(&membership, peer(9, ReplicaIncarnation::ZERO)),
            None,
            "replica 9 is not a committed voter of this domain"
        );
    }

    /// The stages a recorder reports as instrumented follow what runs
    /// in the process. An observer journals and materializes its own
    /// storage, so both stages apply to it, but only a voter's node
    /// records them; without a voter they are not instrumented, not
    /// observed zeroes.
    #[test]
    fn journal_and_materialization_are_instrumented_only_where_a_voter_records_them() {
        use coord_daemon::metrics::{Measure, Stage, Unavailable};
        use coord_daemon::role::RoleSet;

        let reading = |voting: bool, roles: &str, stage: Stage| {
            super::recorder(voting)
                .snapshot_stages(&RoleSet::parse(roles).expect("roles"))
                .into_iter()
                .find(|r| r.stage == stage)
                .expect("every stage is reported")
                .metrics
        };
        for stage in [Stage::Journal, Stage::Materialization] {
            assert!(
                matches!(
                    reading(true, "voter-frontend-observer", stage),
                    Measure::Observed(_)
                ),
                "{stage:?} is recorded by a voter"
            );
            for roles in ["frontend-observer", "observer"] {
                assert_eq!(
                    reading(false, roles, stage),
                    Measure::Unavailable(Unavailable::NotInstrumented),
                    "{stage:?} reported as observed with no voter to record it ({roles})"
                );
            }
        }
        // Admission is the frontend's, and is recorded wherever one runs.
        assert!(matches!(
            reading(false, "frontend-observer", Stage::Admission),
            Measure::Observed(_)
        ));
    }

    /// The leaf's deadline ends serving wherever the loop is waiting, and
    /// follows a renewal that moves it.
    #[tokio::test]
    async fn the_leaf_deadline_ends_a_pass_that_is_waiting_and_follows_a_renewal() {
        let now = super::unix_millis();
        let (deadline, receiver) = tokio::sync::watch::channel(now + 150);
        // A pass that never finishes on its own: expiry still wins.
        let started = std::time::Instant::now();
        let expired = tokio::select! {
            () = std::future::pending::<()>() => false,
            () = super::leaf_expired(receiver.clone()) => true,
        };
        assert!(expired);
        assert!(started.elapsed() >= std::time::Duration::from_millis(140));
        assert!(started.elapsed() < std::time::Duration::from_secs(5));

        // Renewed before the old deadline: the old one passes unnoticed,
        // the new one ends it.
        let now = super::unix_millis();
        deadline.send_replace(now + 150);
        let waiting = tokio::spawn(super::leaf_expired(receiver));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        deadline.send_replace(now + 600);
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            !waiting.is_finished(),
            "ended at the deadline a renewal moved"
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
            .await
            .expect("ends at the moved deadline")
            .expect("no panic");
        assert!(super::unix_millis() >= now + 600);
    }

    /// A dial that reaches none of a voter's addresses says why the one
    /// that serves its plane failed, whichever order they are listed in
    /// (task-d16).
    ///
    /// The voter's api address answers every peer dial with the other
    /// plane's refusal (TLS alert 120). A dial kept only the last
    /// address's error, so a catalog that listed the peer address first
    /// logged that refusal and discarded why the peer address itself had
    /// failed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_dial_names_the_peer_addresss_error_not_the_api_listeners_refusal() {
        use coord_transport::{Class, Lane, Limits, Transport, TransportError};
        use coord_transport_testkit::{TestBinder, TestCa};
        use coord_types::ids::{ClusterId, DomainId};
        use coord_types::wire_v1::PeerRole;
        use std::sync::Arc;
        use std::time::Duration;

        const CLUSTER: ClusterId = ClusterId([1; 16]);
        const DOMAIN: DomainId = DomainId([2; 16]);
        let limits = Limits {
            handshake_timeout: Duration::from_millis(500),
            ..Limits::default()
        };
        let ca = TestCa::new();
        let target = ca.issue(
            "node-0",
            ReplicaId([0; 16]),
            ReplicaIncarnation::new(1).unwrap(),
            PeerRole::Voter,
        );
        let me = ca.issue(
            "node-1",
            ReplicaId([1; 16]),
            ReplicaIncarnation::new(1).unwrap(),
            PeerRole::Voter,
        );
        let mut binder = TestBinder::new(CLUSTER, DOMAIN);
        binder.register(&target);
        binder.register(&me);
        let binder = Arc::new(binder);
        // The target's api listener, and a peer address nothing answers.
        let mut local = target.local(&ca, CLUSTER, DOMAIN, vec![1, 2]);
        local.serves = Some(Class::Api);
        let api = Transport::bind(
            "127.0.0.1:0".parse().unwrap(),
            local,
            binder.clone(),
            limits,
        )
        .unwrap();
        let api_address = api.local_addr().unwrap();
        let closed = std::net::UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let dialer = Transport::bind(
            "127.0.0.1:0".parse().unwrap(),
            me.local(&ca, CLUSTER, DOMAIN, vec![1, 2]),
            binder,
            limits,
        )
        .unwrap();

        for addresses in [[closed, api_address], [api_address, closed]] {
            let peer = crate::peers::Peer {
                replica: target.replica,
                incarnation: target.incarnation,
                addresses: addresses
                    .iter()
                    .map(|a| (*a, target.name.clone()))
                    .collect(),
            };
            let unreached = super::dial(
                &dialer.dialer(),
                &peer,
                Some(me.incarnation),
                PeerRole::Voter,
                Lane::Control,
            )
            .await
            .expect_err("nothing serves the peer plane");
            // Both addresses were tried, and the api listener's answer
            // was the refusal of the other plane.
            assert_eq!(unreached.0.len(), 2);
            assert!(
                unreached
                    .0
                    .iter()
                    .any(|(address, e)| *address == api_address
                        && matches!(e, TransportError::WrongPlane))
            );
            let said = unreached.to_string();
            assert!(
                said.starts_with(&format!("{closed}: ")),
                "{addresses:?}: {said}"
            );
            assert!(!said.contains(&api_address.to_string()), "{said}");
        }

        // A voter all of whose addresses serve the other plane is said to
        // be that, not a connection failure.
        let peer = crate::peers::Peer {
            replica: target.replica,
            incarnation: target.incarnation,
            addresses: vec![(api_address, target.name.clone())],
        };
        let unreached = super::dial(
            &dialer.dialer(),
            &peer,
            Some(me.incarnation),
            PeerRole::Voter,
            Lane::Control,
        )
        .await
        .expect_err("the api listener serves no peer dial");
        assert_eq!(
            unreached.to_string(),
            "every address listed serves the other plane"
        );
    }

    /// The pieces of a divergence stop's description (task-d17).
    /// A [`Fresh`] with an end reads its policy as stale from that end on,
    /// looked at on each barrier and not once when it was built (#186
    /// review): a release of many held disclosures can outlast the
    /// allowance it started inside.
    #[test]
    fn a_fresh_source_with_an_end_is_stale_past_it() {
        use coord_session::PolicySource as _;
        // A source that would answer every barrier: whatever is not
        // `Stale` came from it, so the wrapper let the read through.
        struct Answers;
        impl coord_session::PolicySource for Answers {
            fn barrier(
                &self,
                _: coord_types::ids::NamespaceId,
                _: &coord_types::ids::SessionId,
            ) -> Result<coord_session::AuthorizationBarrier, coord_session::PolicyError>
            {
                Err(coord_session::PolicyError::Unavailable)
            }
        }
        let read = |fresh: &super::Fresh<Answers>| {
            fresh
                .barrier(
                    coord_types::ids::NamespaceId([5; 16]),
                    &coord_types::ids::SessionId([3; 16]),
                )
                .err()
        };
        let now = std::time::Instant::now();
        let ahead = super::Fresh {
            source: Answers,
            fresh: true,
            until: Some(now + std::time::Duration::from_secs(3600)),
        };
        assert_eq!(read(&ahead), Some(coord_session::PolicyError::Unavailable));
        assert!(ahead.fresh());
        let lapsed = super::Fresh {
            source: Answers,
            fresh: true,
            until: Some(now),
        };
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert_eq!(read(&lapsed), Some(coord_session::PolicyError::Stale));
        assert!(!lapsed.fresh());
        let open_ended = super::Fresh {
            source: Answers,
            fresh: true,
            until: None,
        };
        assert_eq!(
            read(&open_ended),
            Some(coord_session::PolicyError::Unavailable)
        );
        let stale = super::Fresh {
            source: Answers,
            fresh: false,
            until: Some(now + std::time::Duration::from_secs(3600)),
        };
        assert_eq!(read(&stale), Some(coord_session::PolicyError::Stale));
    }

    mod divergence {
        use coord_collector::{Differs, Mismatch, MismatchCheck, ReleaseOrigin, Said};
        use coord_storage::codecs::ExecutedRecordV1;
        use coord_types::CommandId;
        use coord_types::identity::Digest32;
        use coord_types::ids::{
            Ballot, ConfigurationEpoch, ExecutionPosition, KvRevision, ReplicaId,
        };

        pub(super) const COMMAND: CommandId = CommandId(Digest32([0xab; 32]));

        fn ballot(number: u64, leader: u8) -> Ballot {
            Ballot {
                epoch: ConfigurationEpoch::new(1).unwrap(),
                number,
                leader: ReplicaId([leader; 16]),
            }
        }

        fn at(position: u64) -> ExecutionPosition {
            ExecutionPosition::new(position).unwrap()
        }

        /// A mismatch on `check`, where the release and this node agree
        /// except on what `fork` changes on this node's side.
        pub(super) fn mismatch(check: MismatchCheck, fork: impl FnOnce(&mut Said)) -> Mismatch {
            let release = Said {
                release: Some(ReleaseOrigin {
                    sender: ReplicaId([5; 16]),
                    epoch: ConfigurationEpoch::new(1).unwrap(),
                    ballot: ballot(2, 5),
                    speculative: true,
                }),
                position: at(122),
                revision: Some(KvRevision::new(40).unwrap()),
                result_digest: Digest32([0x11; 32]),
                response_len: 9,
            };
            let mut own = Said {
                release: None,
                ..release
            };
            fork(&mut own);
            Mismatch {
                command: COMMAND,
                check,
                release,
                own,
                differs: Differs {
                    position: release.position != own.position,
                    revision: release.revision != own.revision,
                    result_digest: release.result_digest != own.result_digest,
                    response: release.response_len != own.response_len,
                },
            }
        }

        pub(super) fn describe(mismatch: &Mismatch) -> String {
            let rows = [120, 121, 122, 123].map(|p| {
                (
                    CommandId(Digest32([u8::try_from(p).unwrap(); 32])),
                    ExecutedRecordV1 {
                        position: at(p),
                        revision: None,
                        result_digest: Digest32([0x22; 32]),
                    },
                )
            });
            super::super::describe_divergence(mismatch, ballot(2, 5), Some(at(123)), &rows)
        }
    }

    /// A stop whose release and record disagree only on the position says
    /// the commands were executed in another order, and says which field
    /// differs (task-d17).
    #[test]
    fn a_position_only_mismatch_says_another_order_and_names_the_position() {
        use coord_collector::MismatchCheck;
        let m = divergence::mismatch(MismatchCheck::HeldReleaseAgainstRecord, |own| {
            own.position = coord_types::ids::ExecutionPosition::new(121).unwrap();
        });
        let said = divergence::describe(&m);
        let first = said.lines().next().unwrap();
        assert!(first.contains("in another order than the leader"), "{said}");
        assert!(said.contains("\n  differs: position\n"), "{said}");
        assert!(
            said.contains(
                "\n  compared: the leader's release this node held, against this node's own \
                 record of the command\n"
            ),
            "{said}"
        );
        assert!(
            said.contains(&format!(
                "\n  command: {}\n",
                coord_collector::trace::command_hex(&divergence::COMMAND)
            )),
            "{said}"
        );
        // Both sides, the release with where it came from and the record
        // with nothing to say about that.
        assert!(
            said.contains(
                "\n  release: sender 05050505 epoch 1 ballot 2 (leader 05050505) speculative \
                 true position 122 revision 40 digest 1111"
            ),
            "{said}"
        );
        assert!(
            said.contains("\n  record: from this node's record position 121 revision 40"),
            "{said}"
        );
        assert!(said.contains(" response 9 bytes"), "{said}");
        assert!(
            said.contains("\n  this node: ballot 2 leader 05050505 executed_through 123\n"),
            "{said}"
        );
        assert!(
            said.contains(
                "\n  execution_v1 within 8 of positions 121 and 122 (position revision digest \
                 command):\n    120 - 2222"
            ),
            "{said}"
        );
        assert_eq!(said.lines().filter(|l| l.starts_with("    12")).count(), 4);
    }

    /// A stop whose release and answer disagree only on the result digest
    /// does not say the commands were ordered otherwise: at one position,
    /// the command produced something else (task-d17).
    #[test]
    fn a_digest_only_mismatch_does_not_say_another_order() {
        use coord_collector::MismatchCheck;
        let m = divergence::mismatch(MismatchCheck::LateReleaseAgainstAnswer, |own| {
            own.result_digest = coord_types::identity::Digest32([0x33; 32]);
        });
        let said = divergence::describe(&m);
        assert!(!said.contains("another order"), "{said}");
        assert!(
            said.lines()
                .next()
                .unwrap()
                .contains("disagree, at the same position,"),
            "{said}"
        );
        assert!(said.contains("\n  differs: result digest\n"), "{said}");
        assert!(
            said.contains(
                "\n  compared: a release that arrived after this node answered, against the \
                 answer it gave\n"
            ),
            "{said}"
        );
        assert!(
            said.contains("\n  answer: from this node's record "),
            "{said}"
        );
    }

    /// A command pulled from a peer's executed history that this node
    /// executed otherwise stops it under the same prefix, and the stop
    /// names catch-up as what was compared and the peer as the other side
    /// (task-d08).
    #[test]
    fn a_catch_up_mismatch_names_the_catch_up_check() {
        use coord_collector::MismatchCheck;
        let m = divergence::mismatch(MismatchCheck::CatchUpAgainstDonor, |own| {
            own.result_digest = coord_types::identity::Digest32([0x33; 32]);
        });
        let said = divergence::describe(&m);
        let first = said.lines().next().unwrap();
        assert!(
            first.starts_with("this node stopped: release-record-mismatch(abababab): "),
            "{said}"
        );
        assert!(
            first.contains("the execution of that command a peer served this node to catch up"),
            "{said}"
        );
        assert!(first.contains("something else than that peer's"), "{said}");
        assert!(said.contains("\n  compared: catch-up: "), "{said}");
        assert!(said.contains("\n  differs: result digest\n"), "{said}");
        assert!(said.contains("\n  release: sender 05050505 "), "{said}");
        assert!(
            said.contains("\n  own execution: from this node's record "),
            "{said}"
        );
    }

    /// Whatever the stop goes on to say, its first line starts as every
    /// earlier stop's did, so what searches logs for it still finds it
    /// (task-d17).
    #[test]
    fn a_divergence_stop_keeps_its_prefix() {
        use coord_collector::MismatchCheck;
        for check in [
            MismatchCheck::HeldReleaseAgainstRecord,
            MismatchCheck::LateReleaseAgainstAnswer,
            MismatchCheck::CatchUpAgainstDonor,
            MismatchCheck::DecidedNothingAgainstRelease,
        ] {
            let m = divergence::mismatch(check, |own| own.response_len += 1);
            let said = divergence::describe(&m);
            assert!(
                said.starts_with("this node stopped: release-record-mismatch(abababab): "),
                "{said}"
            );
            assert!(said.contains("\n  differs: response\n"), "{said}");
        }
    }

    /// task-d21: a recovery-cycle stop names its prefix, how many entries
    /// could not be ordered, and the first eight in full.
    #[test]
    fn a_recovery_cycle_stop_names_the_commands() {
        let commands: Vec<super::CommandId> = (0..10u8)
            .map(|i| super::CommandId(coord_types::identity::Digest32([0xc0 + i; 32])))
            .collect();
        let said = super::describe_recovery_cycle(&commands[..2]);
        assert!(
            said.starts_with("this node stopped: recovery-cycle(c0c0c0c0): "),
            "{said}"
        );
        assert!(said.contains("2 entries could not be ordered"), "{said}");
        assert!(said.contains(&"c1".repeat(32)), "{said}");
        let said = super::describe_recovery_cycle(&commands);
        assert!(said.contains("10 entries"), "{said}");
        assert!(said.contains(&"c7".repeat(32)), "{said}");
        assert!(!said.contains(&"c8".repeat(32)), "{said}");
        assert!(said.contains(", ..."), "{said}");
    }

    /// The projection commit hold (task-d86) as the serve loop drives it:
    /// a lone leader over the journal-first store, its projection commits
    /// lent to a manual materializer under the replay profile and held.
    mod held_commits {
        use coord_collector::{
            Admission, AdmissionLimits, Collector, CollectorConfig, Dispatcher, MonotonicMillis,
            Progress, Submitted,
        };
        use coord_core::capability::AttestedAdmission;
        use coord_core::effect::{BootId, PeerId};
        use coord_core::event::AdmittedRequest;
        use coord_core::outbox::BarrierAllocator;
        use coord_daemon::mailbox::{Ingress, IngressBudget};
        use coord_daemon::node::{Machine, Node};
        use coord_daemon::voter::{Origin, Voter};
        use coord_state::policy::{Action as PolicyAction, KeyInterval, PolicyRule};
        use coord_storage::Persistence as _;
        use coord_storage::journaled::{
            CommitHold, DurableCadence, JournalLimits, JournaledStore, Submission, TransitionKind,
        };
        use coord_storage::policy::{bootstrap_session, rule_update};
        use coord_storage::{Applier, JournaledDomain, ManualHandle};
        use coord_store_testkit::journal::ModelJournal;
        use coord_store_testkit::model::ModelEngine;
        use coord_types::RetryKey;
        use coord_types::identity::Digest32;
        use coord_types::ids::{
            Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, NamespaceId,
            PolicyRuleId, PrincipalId, ReplicaId, ReplicaIncarnation, RequestSequence, SessionId,
        };
        use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
        use coord_types::wire_v1::{FrameReader, MessageV1, PeerRole, RequestV1};
        use std::time::{Duration, Instant};

        /// The cluster and domain of the test module's `membership`.
        const CLUSTER: ClusterId = ClusterId([0x11; 16]);
        const DOMAIN: DomainId = DomainId([0x22; 16]);
        const NS: NamespaceId = NamespaceId([5; 16]);
        const SESSION: SessionId = SessionId([3; 16]);
        const ALICE: PrincipalId = PrincipalId([0xa; 16]);
        const FRONTEND: PeerId = PeerId {
            replica: ReplicaId([0xf0; 16]),
            incarnation: ReplicaIncarnation::ZERO,
        };

        type Journaled = JournaledDomain<ModelJournal, ModelEngine>;

        /// Voter 1 of the test module's `membership`, at its committed
        /// incarnation.
        fn me() -> ReplicaId {
            ReplicaId([1; 16])
        }

        fn inc() -> ReplicaIncarnation {
            ReplicaIncarnation::new(7).unwrap()
        }

        fn epoch() -> ConfigurationEpoch {
            ConfigurationEpoch::new(1).unwrap()
        }

        fn ballot() -> Ballot {
            Ballot {
                epoch: epoch(),
                number: 0,
                leader: me(),
            }
        }

        fn retry_key(sequence: u64) -> RetryKey {
            RetryKey {
                cluster_id: CLUSTER,
                domain_id: DOMAIN,
                session_id: SESSION,
                client_instance_id: ClientInstanceId([4; 16]),
                request_sequence: RequestSequence::new(sequence).unwrap(),
            }
        }

        fn admitted(sequence: u64) -> AdmittedRequest {
            admitted_op(
                sequence,
                CanonicalOperation::Put(PutOp {
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                    lease: None,
                    prev_kv: false,
                }),
            )
        }

        /// [`admitted`], for `operation` instead of a put of `k`.
        fn admitted_op(sequence: u64, operation: CanonicalOperation) -> AdmittedRequest {
            let mut logical = LogicalRequest::new(NS, operation);
            logical.canonicalize();
            let request = RequestV1::new(retry_key(sequence), &logical, 0, 0).unwrap();
            AdmittedRequest {
                receipt: coord_store_testkit::admission::submitting(AttestedAdmission {
                    cluster: CLUSTER,
                    domain: DOMAIN,
                    session: SESSION,
                    rule_generation: 1,
                    scope_ceiling: u32::MAX,
                    receipt_id: Digest32([7; 32]),
                    admitted_at_ticks: 0,
                }),
                frame: MessageV1::Request(request).encode().unwrap(),
            }
        }

        fn frame(bytes: &[u8]) -> coord_types::wire_v1::Frame {
            let mut reader = FrameReader::new();
            reader.push(bytes).unwrap();
            reader.next_frame().unwrap().unwrap()
        }

        /// One session and the policy rules for it.
        fn bootstrap_updates() -> Vec<coord_core::effect::StoreUpdate> {
            let mut updates = bootstrap_session(&SESSION, ALICE, 64, true).unwrap();
            for (i, action) in PolicyAction::ALL.iter().enumerate() {
                updates.push(
                    rule_update(
                        &PolicyRuleId([i as u8 + 1; 16]),
                        &PolicyRule {
                            principal: ALICE,
                            action: *action,
                            namespace: NS,
                            interval: KeyInterval {
                                lower: vec![],
                                upper: Some(b"z".to_vec()),
                            },
                        },
                    )
                    .unwrap(),
                );
            }
            updates
        }

        /// A lone leader -- the only voter of its ballot -- over the
        /// journal-first store, lowering in groups, its projection
        /// commits lent to a manual materializer under the replay profile
        /// and held for `wait` or 2^32 records.
        fn held_leader(wait: Duration) -> (Voter<Journaled>, ManualHandle<ModelEngine>) {
            held_voter(me(), wait, [me()].into_iter().collect())
        }

        /// A lone leader, as [`held_leader`] with no hold, that has
        /// executed one command (`admitted(1)`) and committed its
        /// projection through it (#320): it has proposed, so it answers
        /// a freshness ask, and its store is at the position it answers
        /// with.
        fn proposed_leader() -> (Voter<Journaled>, ManualHandle<ModelEngine>) {
            proposed_leader_with(&[])
        }

        /// [`proposed_leader`], having also executed `then` from
        /// connection 7, in order, after `admitted(1)`.
        fn proposed_leader_with(
            then: &[AdmittedRequest],
        ) -> (Voter<Journaled>, ManualHandle<ModelEngine>) {
            let (mut leader, handle) = held_leader(Duration::ZERO);
            execute(&mut leader, &mut collector());
            for request in then {
                execute_admitted(
                    &mut leader,
                    &mut collector(),
                    request,
                    Origin::Connection(7),
                );
            }
            let executed = match leader.node().machine() {
                Machine::Leader(l) => l.executed_through(),
                _ => unreachable!("a lone leader"),
            };
            for _ in 0..8 {
                if leader.node().applier().projected_through() >= executed {
                    break;
                }
                handle.run();
                leader.settle().expect("settled");
            }
            assert_eq!(leader.node().applier().projected_through(), executed);
            (leader, handle)
        }

        /// Turn `domain` until its policy is fresh, at most `turns` times,
        /// a read round's spacing apart; whether it turned fresh.
        async fn turn_until_fresh(
            domain: &mut super::super::Domain<Journaled>,
            api: &coord_transport::Transport,
            turns: usize,
        ) -> bool {
            for _ in 0..turns {
                domain.turn(api).await.expect("a turn");
                if domain.policy_fresh() {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            false
        }

        /// Voter `replica` of a ballot of `voters` that voter 1 leads
        /// ([`ballot`]), set up as [`held_leader`] is: the leader if
        /// `replica` is voter 1, a follower otherwise.
        fn held_voter(
            replica: ReplicaId,
            wait: Duration,
            voters: std::collections::BTreeSet<ReplicaId>,
        ) -> (Voter<Journaled>, ManualHandle<ModelEngine>) {
            held_voter_within(replica, wait, voters, JournalLimits::default())
        }

        /// [`held_voter`], its store's queue bounded by `limits`.
        fn held_voter_within(
            replica: ReplicaId,
            wait: Duration,
            voters: std::collections::BTreeSet<ReplicaId>,
            limits: JournalLimits,
        ) -> (Voter<Journaled>, ManualHandle<ModelEngine>) {
            let boot = BootId([replica.0[0]; 16]);
            let incarnation = incarnation_of(replica);
            let mut store = JournaledStore::open(
                ModelJournal::new(),
                CLUSTER,
                replica,
                incarnation,
                boot,
                limits,
            )
            .unwrap();
            store
                .attach(
                    DOMAIN,
                    coord_journal_api::stream::ShardId::new(0).unwrap(),
                    ModelEngine::new(),
                )
                .unwrap();
            let mut alloc = BarrierAllocator::new(incarnation, boot);
            let base = store.application_base(DOMAIN).unwrap();
            let genesis = Ballot {
                epoch: base.configuration,
                number: 0,
                leader: me(),
            };
            store
                .submit(Submission {
                    domain: DOMAIN,
                    ballot: genesis,
                    kind: TransitionKind::Application {
                        position: base.execution_position.checked_next().unwrap(),
                        revision: None,
                        result_digest: Digest32([0; 32]),
                    },
                    batch: coord_core::effect::PersistBatch {
                        barrier: alloc.allocate(),
                        base: Some(base),
                        updates: bootstrap_updates(),
                    },
                })
                .unwrap();
            store.flush().unwrap();
            store
                .replay_projection(DurableCadence {
                    commits: std::num::NonZeroU32::MAX,
                    records: std::num::NonZeroU32::MAX,
                })
                .expect("the model engine has working state");
            store
                .hold_projection_commits(CommitHold {
                    records: std::num::NonZeroU32::MAX,
                    wait,
                })
                .expect("the replay profile");
            let (materializer, handle) = coord_storage::ManualMaterializer::new();
            store
                .pipeline(Box::new(materializer))
                .expect("nothing out yet");
            let domain = JournaledDomain::new(store, DOMAIN, genesis).expect("attached");
            let applier = Applier::new(domain, alloc).unwrap();
            let bootstrapped = applier.store().application_base().execution_position;
            let identity = coord_consensus::ConfigurationIdentity {
                cluster: CLUSTER,
                domain: DOMAIN,
                epoch: epoch(),
                voters: voters.clone(),
                replica,
                incarnation,
                store: coord_types::ids::StoreInstanceId(replica.0),
                role: coord_consensus::ReplicaRole::Voter,
            };
            let quorum =
                coord_consensus::BallotConfiguration::c2_default(epoch(), ballot(), voters)
                    .unwrap();
            let machine = if replica == me() {
                let mut leader = coord_consensus::Leader::new(
                    coord_consensus::LeaderConfig {
                        identity,
                        quorum,
                        genesis: ballot(),
                        frontend: FRONTEND,
                        capacity: 64,
                    },
                    None,
                    bootstrapped,
                );
                leader.set_learning(coord_consensus::LearningMode::Full);
                Machine::Leader(Box::new(leader))
            } else {
                let mut follower =
                    coord_consensus::Follower::new(coord_consensus::FollowerConfig {
                        identity,
                        quorum,
                        genesis: ballot(),
                        frontend: FRONTEND,
                        capacity: 64,
                    })
                    .restore_execution(bootstrapped, []);
                follower.set_learning(coord_consensus::LearningMode::Full);
                Machine::Follower(Box::new(follower))
            };
            let mut node = Node::new(machine, applier, FRONTEND);
            node.lower_in_groups();
            let ingress = Ingress::new(
                &super::membership(),
                replica,
                PeerRole::Frontend,
                IngressBudget::default(),
            )
            .expect("a committed voter");
            let mut voter = Voter::new(node, ingress, (CLUSTER, DOMAIN), ballot());
            voter.boot(boot, incarnation).expect("boot");
            (voter, handle)
        }

        /// Voter `replica`'s committed incarnation in `membership`.
        fn incarnation_of(replica: ReplicaId) -> ReplicaIncarnation {
            ReplicaIncarnation::new(u64::from(replica.0[0]) * 7).unwrap()
        }

        /// A collector over the three voters of `membership`.
        fn collector() -> Collector {
            Collector::new(CollectorConfig {
                quorum: coord_consensus::BallotConfiguration::c2_default(
                    epoch(),
                    ballot(),
                    (1..=3u8).map(|n| ReplicaId([n; 16])).collect(),
                )
                .unwrap(),
                max_pending: 16,
                max_resolved: 16,
                max_undelivered_bytes: usize::MAX,
            })
        }

        /// `collector` submits command 1 on connection 7 and `voter`
        /// executes it and hands its group off, its commit held. Returns
        /// the frames the voter sent the collector.
        fn execute(voter: &mut Voter<Journaled>, collector: &mut Collector) -> Vec<Vec<u8>> {
            execute_from(voter, collector, 1, Origin::Connection(7))
        }

        /// `collector` submits command `sequence` from `origin` and
        /// `voter` executes it and hands its group off, its commit held.
        /// Returns the frames the voter made for the collector.
        fn execute_from(
            voter: &mut Voter<Journaled>,
            collector: &mut Collector,
            sequence: u64,
            origin: Origin,
        ) -> Vec<Vec<u8>> {
            execute_admitted(voter, collector, &admitted(sequence), origin)
        }

        /// [`execute_from`], for the admitted request `request`.
        fn execute_admitted(
            voter: &mut Voter<Journaled>,
            collector: &mut Collector,
            request: &AdmittedRequest,
            origin: Origin,
        ) -> Vec<Vec<u8>> {
            let executed = voter.node().executed;
            let Submitted::FanOut(fan_out) = collector
                .submit(MonotonicMillis::ZERO, request)
                .expect("submitted")
            else {
                panic!("not new work")
            };
            let mut frames = voter
                .on_submission(PeerRole::Frontend, &frame(&fan_out.frame), origin)
                .expect("driven")
                .expect("admitted")
                .frontend;
            for _ in 0..8 {
                if voter.node().executed == executed + 1 {
                    break;
                }
                frames.extend(voter.flush().expect("journaled").frontend);
            }
            assert_eq!(voter.node().executed, executed + 1);
            frames.extend(voter.finish().expect("handed off").frontend);
            frames.extend(voter.settle().expect("settled").frontend);
            frames
        }

        /// A domain serving over `voter`, its frontend's collector
        /// `collector`.
        fn domain(
            voter: Voter<Journaled>,
            collector: Collector,
        ) -> super::super::Domain<Journaled> {
            domain_trusting(voter, collector, serde_json::json!({ "keys": [] }))
        }

        /// [`domain`], its frontend trusting the token keys `jwks`.
        fn domain_trusting(
            voter: Voter<Journaled>,
            collector: Collector,
            jwks: serde_json::Value,
        ) -> super::super::Domain<Journaled> {
            let membership = super::membership();
            let dispatcher = Dispatcher::new(
                Admission::new(CLUSTER, DOMAIN, AdmissionLimits::default()),
                collector,
                16,
            );
            let frontend = super::super::Frontend {
                frontend: coord_session::BoundFrontend::new(
                    dispatcher,
                    coord_session::BindingConfig {
                        issuer: "https://sts.cluster-1".into(),
                        resource: "tuplesky://cluster-1".into(),
                        jwks,
                        cluster: CLUSTER,
                        domain: DOMAIN,
                    },
                    super::super::PUMP_BOUND,
                    16,
                ),
                membership,
                pending: coord_daemon::pending::Pending::new(),
                answered: coord_daemon::metrics::Answered::default(),
                local: None,
                watches: crate::delivery::Deliveries::default(),
                counts: super::super::Counts::default(),
            };
            super::super::Domain::new(
                frontend,
                super::super::Backing::Voting(Box::new(voter)),
                super::super::Budgets::default(),
            )
        }

        fn voter(domain: &mut super::super::Domain<Journaled>) -> &mut Voter<Journaled> {
            match &mut domain.backing {
                super::super::Backing::Voting(voter) => voter,
                super::super::Backing::Serving(_) => unreachable!("a voting domain"),
            }
        }

        /// An api-plane transport for a turn to send through; nothing in
        /// these tests reaches it.
        /// A connection whose held bind ended with no session is closed at
        /// the next turn, with the code and reason a bind refused at once
        /// gets (#323 review): left open, its client waited out its whole
        /// bind timeout for a close.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_held_bind_that_ends_unbound_closes_its_connection_on_the_next_turn() {
            use coord_transport::{ALPN_API, CloseCode, Lane, TransportEvent};
            use coord_transport_testkit::{TestBinder, TestCa};
            use coord_types::wire_v1::{BoundedVec, HelloV1, MessageV1, PeerRole};
            use quinn::crypto::rustls::QuicClientConfig;
            let ca = TestCa::new();
            let node = ca.issue("node-1", me(), inc(), PeerRole::Voter);
            let client = ca.issue("client-1", ReplicaId([9; 16]), inc(), PeerRole::Client);
            let mut binder = TestBinder::new(CLUSTER, DOMAIN);
            binder.register(&node);
            binder.register(&client);
            let mut local = node.local(&ca, CLUSTER, DOMAIN, vec![1, 2]);
            local.serves = Some(coord_transport::Class::Api);
            let mut api = coord_transport::Transport::bind(
                "127.0.0.1:0".parse().unwrap(),
                local,
                std::sync::Arc::new(binder),
                coord_transport::Limits::default(),
            )
            .unwrap();
            // A client with a certificate, past `Hello`.
            let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let mut config = rustls::ClientConfig::builder_with_provider(provider)
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_root_certificates(ca.roots())
                .with_client_auth_cert(client.chain.clone(), client.key.clone_key())
                .unwrap();
            config.alpn_protocols = vec![ALPN_API.to_vec()];
            let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
            endpoint.set_default_client_config(quinn::ClientConfig::new(std::sync::Arc::new(
                QuicClientConfig::try_from(config).unwrap(),
            )));
            let conn = endpoint
                .connect(api.local_addr().unwrap(), &node.name)
                .unwrap()
                .await
                .unwrap();
            let (mut control, _recv) = conn.open_bi().await.unwrap();
            let hello = MessageV1::Hello(HelloV1 {
                role: PeerRole::Client,
                cluster_id: CLUSTER,
                domain_id: DOMAIN,
                incarnation: None,
                capabilities: BoundedVec::new(vec![Lane::Unary.capability()]).unwrap(),
            })
            .encode()
            .unwrap();
            control.write_all(&hello).await.unwrap();
            let connection = loop {
                match tokio::time::timeout(Duration::from_secs(5), api.next_event())
                    .await
                    .expect("an event within the deadline")
                    .expect("the endpoint is alive")
                {
                    TransportEvent::Connected { connection, .. } => break connection,
                    _ => continue,
                }
            };
            let (leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut domain = domain(leader, collector());
            // What `answer` queues for a `Delivered::Unbound`.
            domain
                .unbound_closes
                .push((connection.0, coord_session::BindError::Unavailable));
            domain.turn(&api).await.expect("a turn");
            assert!(domain.unbound_closes.is_empty(), "the turn took the close");
            match tokio::time::timeout(Duration::from_secs(5), conn.closed())
                .await
                .expect("closed within the deadline")
            {
                quinn::ConnectionError::ApplicationClosed(close) => {
                    assert_eq!(
                        close.error_code.into_inner(),
                        CloseCode::Rejected as u64,
                        "closed as a refused bind is"
                    );
                    assert_eq!(
                        close.reason.as_ref(),
                        coord_transport::BIND_UNAVAILABLE.as_bytes()
                    );
                }
                other => panic!("not closed by the application: {other:?}"),
            }
        }

        /// A voter whose images are turned off publishes one where its
        /// journal still has records of facts, for compaction waits for
        /// that, and none after it (TIP-0003, phase F7).
        #[tokio::test(flavor = "multi_thread")]
        async fn with_images_off_the_facts_in_the_journal_get_one_more() {
            let (mut leader, handle) = held_leader(Duration::ZERO);
            leader.node_mut().applier_mut().journal_facts(true);
            for sequence in 1..=3 {
                execute_from(
                    &mut leader,
                    &mut collector(),
                    sequence,
                    Origin::Connection(7),
                );
            }
            leader.node_mut().applier_mut().journal_facts(false);
            // The commit that has a record notes its facts.
            for _ in 0..8 {
                handle.run();
                leader.settle().expect("settled");
            }
            let held = |domain: &super::super::Domain<Journaled>| {
                domain.backing.applier().store().reader().held_revision()
            };
            let dir =
                std::env::temp_dir().join(format!("coordd-images-one-{}", std::process::id()));
            let images = super::super::LocalCheckpointStore::open(&dir).unwrap();
            let mut domain = domain(leader, collector()).with_checkpoints(images, 0, None);
            assert!(held(&domain).is_some(), "three puts of one key, as facts");
            let api = transport();
            // From here on it writes rows, and one of those records takes the
            // image's pointer along.
            let mut sequence = 3;
            let mut write = |domain: &mut super::super::Domain<Journaled>| {
                sequence += 1;
                let origin = Origin::Connection(7);
                execute_from(voter(domain), &mut collector(), sequence, origin);
            };
            let until = Instant::now() + Duration::from_secs(60);
            while held(&domain).is_some() || domain.checkpoints() == (0, 0) {
                assert!(Instant::now() < until, "no image came");
                let export = domain.housekeeping.as_ref().unwrap().export.as_ref();
                if export.is_some_and(|e| matches!(e.job, super::super::Job::Pointer(_))) {
                    write(&mut domain);
                }
                handle.run();
                domain.turn(&api).await.expect("a turn");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for _ in 0..10 {
                write(&mut domain);
                handle.run();
                domain.turn(&api).await.expect("a turn");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(held(&domain), None);
            assert_eq!(domain.checkpoints(), (1, 0), "images are off");
            std::fs::remove_dir_all(dir).unwrap();
        }

        /// Facts that came out wrong get an image of those written before them,
        /// long before one is due and with no write to take its pointer along,
        /// and the voter knows when a start reads none of them (TIP-0003, phase
        /// F7).
        #[cfg(debug_assertions)] // A release checks one command in 64.
        #[tokio::test(flavor = "multi_thread")]
        async fn facts_that_came_out_wrong_get_an_image_at_once() {
            use super::super::{FactsSaid, WrongFacts};
            use coord_store_api::registry::Collection;
            let (mut leader, handle) = held_leader(Duration::ZERO);
            leader.node_mut().applier_mut().journal_facts(true);
            let run = |leader: &mut Voter<Journaled>, sequence, operation| {
                let request = admitted_op(sequence, operation);
                let origin = Origin::Connection(7);
                execute_admitted(leader, &mut collector(), &request, origin);
            };
            let put = |key: &[u8]| {
                CanonicalOperation::Put(PutOp {
                    key: key.to_vec(),
                    value: b"v".to_vec(),
                    lease: None,
                    prev_kv: false,
                })
            };
            run(&mut leader, 1, put(b"k"));
            // A version without an event row, which no execution leaves.
            let entry = coord_state::KvEntry {
                value: b"by hand".to_vec(),
                create_revision: coord_types::ids::KvRevision::new(1).unwrap(),
                mod_revision: coord_types::ids::KvRevision::new(1).unwrap(),
                version: 1,
                lease: None,
                lease_generation: None,
            };
            let applier = leader.node_mut().applier_mut();
            let batch = coord_core::effect::PersistBatch {
                barrier: applier.alloc().allocate(),
                base: None,
                updates: vec![coord_core::effect::StoreUpdate {
                    collection: Collection::KvCurrentV1.id(),
                    key: coord_storage::codecs::current_key(&NS, b"by hand"),
                    value: Some(coord_storage::codecs::encode_current(&entry).unwrap()),
                }],
            };
            let store = applier.store_mut();
            store.submit(batch, TransitionKind::Protocol).unwrap();
            store.lower().unwrap();
            // The plan reads it from the projection.
            for _ in 0..8 {
                handle.run();
                leader.settle().expect("settled");
            }

            let dir =
                std::env::temp_dir().join(format!("coordd-images-wrong-{}", std::process::id()));
            let images = super::super::LocalCheckpointStore::open(&dir).unwrap();
            let hour = Some(Duration::from_secs(3600));
            let mut domain = domain(leader, collector()).with_checkpoints(images, 1 << 20, hour);
            let api = transport();
            let turn = async |domain: &mut super::super::Domain<Journaled>| {
                // The commit that is out, and what its wake does.
                handle.run();
                voter(domain).settle().expect("settled");
                domain.turn(&api).await.expect("a turn");
                tokio::time::sleep(Duration::from_millis(5)).await;
            };
            for _ in 0..20 {
                turn(&mut domain).await;
            }
            assert_eq!(domain.checkpoints(), (0, 0), "none is due");
            assert_eq!(domain.wrong_facts(), WrongFacts::None);
            assert_eq!(domain.facts_said, FactsSaid::Nothing);

            run(voter(&mut domain), 2, put(b"by hand"));
            let journaled = domain.backing.applier().facts_journaled();
            assert!(journaled.mismatch_at.is_some(), "{journaled:?}");
            assert_eq!(
                domain.wrong_facts(),
                WrongFacts::Arriving,
                "its commit is held"
            );
            // From here on nobody writes.
            let until = Instant::now() + Duration::from_secs(60);
            while domain.facts_said != FactsSaid::Imaged {
                assert!(Instant::now() < until, "no image came");
                turn(&mut domain).await;
            }
            assert_eq!(domain.wrong_facts(), WrongFacts::None);
            for _ in 0..20 {
                turn(&mut domain).await;
            }
            assert_eq!(domain.checkpoints(), (1, 0), "and no other is due");
            std::fs::remove_dir_all(dir).unwrap();
        }

        fn transport() -> coord_transport::Transport {
            use coord_transport_testkit::{TestBinder, TestCa};
            let ca = TestCa::new();
            let node = ca.issue("node-1", me(), inc(), coord_types::wire_v1::PeerRole::Voter);
            let mut binder = TestBinder::new(CLUSTER, DOMAIN);
            binder.register(&node);
            let mut local = node.local(&ca, CLUSTER, DOMAIN, vec![1, 2]);
            local.serves = Some(coord_transport::Class::Api);
            coord_transport::Transport::bind(
                "127.0.0.1:0".parse().unwrap(),
                local,
                std::sync::Arc::new(binder),
                coord_transport::Limits::default(),
            )
            .unwrap()
        }

        /// This voter's api plane, and a collector's endpoint in another
        /// process that dialled it as a collector link does: the plane,
        /// the endpoint, and the link's connection at each end.
        async fn collector_link() -> (
            coord_transport::Transport,
            coord_transport::Transport,
            coord_transport::ConnectionId,
            coord_transport::ConnectionId,
        ) {
            let (api, mut links) = collector_links(1).await;
            let (far, accepted, dialled) = links.remove(0);
            (api, far, accepted, dialled)
        }

        /// This voter's api plane, and `count` collectors' endpoints in
        /// other processes, each a replica of its own that dialled it as a
        /// collector link does: the plane, and for each collector its
        /// endpoint and the link's connection at each end. The first is
        /// [`FRONTEND`].
        async fn collector_links(
            count: u8,
        ) -> (
            coord_transport::Transport,
            Vec<(
                coord_transport::Transport,
                coord_transport::ConnectionId,
                coord_transport::ConnectionId,
            )>,
        ) {
            use coord_transport::{Class, Lane, Limits, Transport, TransportEvent};
            use coord_transport_testkit::{TestBinder, TestCa};

            let ca = TestCa::new();
            let node = ca.issue("node-1", me(), inc(), PeerRole::Voter);
            let others: Vec<_> = (0..count)
                .map(|n| {
                    let replica = if n == 0 {
                        FRONTEND.replica
                    } else {
                        let mut id = [0xe0; 16];
                        id[15] = n;
                        ReplicaId(id)
                    };
                    ca.issue(
                        &format!("collector-{}", n + 1),
                        replica,
                        ReplicaIncarnation::new(1).unwrap(),
                        PeerRole::Frontend,
                    )
                })
                .collect();
            let mut binder = TestBinder::new(CLUSTER, DOMAIN);
            binder.register(&node);
            for other in &others {
                binder.register(other);
            }
            let binder = std::sync::Arc::new(binder);
            let mut local = node.local(&ca, CLUSTER, DOMAIN, vec![1, 2]);
            local.serves = Some(Class::Api);
            let address = "127.0.0.1:0".parse().unwrap();
            let mut api = Transport::bind(address, local, binder.clone(), Limits::default())
                .expect("the api plane");
            let mut links = Vec::new();
            for other in &others {
                let far = Transport::bind(
                    address,
                    other.local(&ca, CLUSTER, DOMAIN, vec![1, 2]),
                    binder.clone(),
                    Limits::default(),
                )
                .expect("the collector's endpoint");
                let dialled = far
                    .connect(
                        api.local_addr().unwrap(),
                        &node.name,
                        PeerRole::Frontend,
                        None,
                        Lane::Unary,
                        node.expected(),
                    )
                    .await
                    .expect("the collector dialled");
                let accepted = loop {
                    let event = tokio::time::timeout(Duration::from_secs(5), api.next_event())
                        .await
                        .expect("the dial arrives")
                        .expect("the api plane is open");
                    if let TransportEvent::Connected { connection, .. } = event {
                        break connection;
                    }
                };
                links.push((far, accepted, dialled));
            }
            (api, links)
        }

        /// What `far` hears from this voter until `enough` says it has
        /// heard enough.
        async fn hear_until(
            far: &mut coord_transport::Transport,
            enough: impl Fn(&[coord_types::wire_v1::Frame]) -> bool,
        ) -> Vec<coord_types::wire_v1::Frame> {
            let mut heard = Vec::new();
            while !enough(&heard) {
                match far.next_event().await {
                    Some(coord_transport::TransportEvent::ApiDelivery { frame, .. }) => {
                        heard.push(frame);
                    }
                    Some(_) => {}
                    None => panic!("the collector's endpoint closed"),
                }
            }
            heard
        }

        /// Drive `domain`'s loop on this thread, under `hold`, until
        /// `until` is ready (task-d115, lever 8; #256 review); and how
        /// many times the loop waited meanwhile. Every time it waits, it
        /// holds no lane sender's wake-up: a frame it held then would go
        /// only on its next pass, at whatever time its timers or another
        /// event set.
        ///
        /// The loop goes first, so it makes a pass even if `until` is ready
        /// from the start. A hold keeps back wake-ups and not frames: a lane
        /// sender that has not waited yet, as on a link just made on a busy
        /// machine, takes what is queued without one.
        async fn serve_until<T>(
            domain: &mut super::super::Domain<Journaled>,
            api: &mut coord_transport::Transport,
            hold: &coord_transport::WakeHold,
            until: impl std::future::Future<Output = T>,
        ) -> (T, u32) {
            let clock = || {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs())
            };
            let mut serving = std::pin::pin!(domain.serve(api, clock, hold));
            let mut until = std::pin::pin!(until);
            let mut waits = 0;
            let done = std::future::poll_fn(|cx| {
                assert!(serving.as_mut().poll(cx).is_pending(), "the loop stopped");
                waits += 1;
                assert_eq!(
                    hold.held_since(),
                    None,
                    "the loop waits holding a lane sender's wake-up"
                );
                until.as_mut().poll(cx)
            });
            let done = tokio::time::timeout(Duration::from_secs(10), done)
                .await
                .expect("heard in time");
            (done, waits)
        }

        /// Every frame a round owes a collector in another process reaches
        /// that collector, in one hand-off a collector (task-d115, lever 4;
        /// review on #253). A collector re-offers what it has not heard
        /// back about, and the re-offer is answered, so a hand-off that
        /// carried only a collector's first frame still completed every
        /// command of every other test. Here nothing re-offers: a frame is
        /// what reaches the collector's end of the link, or nothing does.
        ///
        /// Three commands are submitted on a collector's connection and a
        /// fourth on a connection that has gone, and their frames are
        /// carried as one round.
        #[tokio::test(flavor = "multi_thread")]
        async fn every_frame_a_round_owes_a_collector_reaches_it_in_one_hand_off() {
            use coord_transport::TransportEvent;

            let (api, mut far, accepted, _) = collector_link().await;
            let open = Origin::Connection(accepted.0);
            let gone = Origin::Connection(accepted.0 + 1000);

            let (mut leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut collector = collector();
            let mut frames = Vec::new();
            for sequence in 1..=3 {
                frames.extend(execute_from(&mut leader, &mut collector, sequence, open));
            }
            frames.extend(execute_from(&mut leader, &mut collector, 4, gone));
            let provenance = leader.provenance();
            let mut domain = domain(leader, collector);
            let owed = |to: Origin| {
                frames
                    .iter()
                    .filter(|bytes| domain.owed_to(&frame(bytes)) == Some(to))
                    .map(|bytes| frame(bytes))
                    .collect::<Vec<_>>()
            };
            let (mut owed_open, owed_gone) = (owed(open), owed(gone));
            // A release for each command at least, so the open
            // connection's group is several frames.
            assert!(owed_open.len() >= 3, "{} frames", owed_open.len());
            assert!(!owed_gone.is_empty());
            assert_eq!(owed_open.len() + owed_gone.len(), frames.len());

            domain.carry(
                &api,
                coord_daemon::Outbound {
                    frontend: frames,
                    ..Default::default()
                },
                provenance,
            );
            let counts = &domain.frontend.counts;
            assert_eq!(
                (counts.returned, counts.unreturnable, counts.returned_sends),
                (owed_open.len() as u64, owed_gone.len() as u64, 2),
                "every frame handed off, one hand-off a collector"
            );
            // Counted by kind only where the transport took the frame:
            // the gone connection's are not (task-d88's R3).
            assert_eq!(
                returned_by_kind(&counts.api_frames),
                owed_open.len() as u64,
                "{counts:?}"
            );

            // The collector's end hears every frame owed to it. One frame
            // a stream on the api plane, so the streams may be read in
            // any order.
            let mut heard = Vec::new();
            while heard.len() < owed_open.len() {
                let event = tokio::time::timeout(Duration::from_secs(5), far.next_event())
                    .await
                    .unwrap_or_else(|_| {
                        panic!("heard {} of {} frames", heard.len(), owed_open.len())
                    })
                    .expect("the collector's endpoint is open");
                if let TransportEvent::ApiDelivery { frame, .. } = event {
                    heard.push(frame);
                }
            }
            // And nothing else: not the gone collector's frames.
            let more = tokio::time::timeout(Duration::from_millis(200), async {
                loop {
                    match far.next_event().await {
                        Some(TransportEvent::ApiDelivery { frame, .. }) => return Some(frame),
                        Some(_) => {}
                        None => return None,
                    }
                }
            })
            .await;
            assert!(matches!(more, Err(_) | Ok(None)), "{more:?}");
            let key = |f: &coord_types::wire_v1::Frame| (f.kind, f.version, f.payload.clone());
            heard.sort_by_key(key);
            owed_open.sort_by_key(key);
            assert_eq!(heard, owed_open);
        }

        /// What a collector's full lane refuses is kept and offered again,
        /// and reaches the collector as the lane drains: nothing is let go
        /// (the +loss1 reading's fix 2, #185).
        ///
        /// The frames counted as returned to a collector, every kind
        /// summed (task-d88's R3).
        fn returned_by_kind(frames: &coord_daemon::metrics::ApiFrames) -> u64 {
            frames.fast_acks
                + frames.slow_acks
                + frames.leader_replies
                + frames.other_evidence
                + frames.releases
                + frames.read_answers
                + frames.other_returned
        }

        /// One round owes the collector twice what its lane's queue holds.
        /// The hand-off admits what the queue takes and the transport
        /// refuses the rest for a full queue. That rest is kept, the loop
        /// registers a wake for it, and offered again at its turn it
        /// reaches the collector: every frame the round owed, and nothing
        /// counted `unreturnable`.
        #[tokio::test(flavor = "multi_thread")]
        async fn frames_a_full_lane_refuses_are_kept_and_reach_the_collector_as_it_drains() {
            use coord_transport::TransportEvent;

            let (api, mut far, accepted, _) = collector_link().await;
            let open = Origin::Connection(accepted.0);
            let (mut leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut collector = collector();
            let made = execute_from(&mut leader, &mut collector, 1, open);
            let mut domain = domain(leader, collector);
            let owed: Vec<Vec<u8>> = made
                .into_iter()
                .filter(|bytes| domain.owed_to(&frame(bytes)) == Some(open))
                .collect();
            assert!(!owed.is_empty());
            let depth = coord_transport::LaneLimits::UNARY.queue_depth;
            let round: Vec<Vec<u8>> = owed.iter().cycle().take(2 * depth).cloned().collect();
            let total = round.len();
            let mut sent: Vec<_> = round.iter().map(|bytes| frame(bytes)).collect();

            // The collector's end reads as the lane drains, as a collector
            // does.
            let listener = tokio::spawn(async move {
                let mut heard = Vec::new();
                while heard.len() < total {
                    match tokio::time::timeout(Duration::from_secs(10), far.next_event()).await {
                        Ok(Some(TransportEvent::ApiDelivery { frame, .. })) => heard.push(frame),
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    }
                }
                heard
            });

            domain.return_to_collectors(&api, super::super::Returning(vec![(accepted.0, round)]));
            let counts = domain.frontend.counts;
            assert_eq!(counts.unreturnable, 0, "{counts:?}");
            assert!(
                counts.kept_returns > 0,
                "the queue took the whole round, so this shows nothing: {counts:?}"
            );
            assert_eq!(counts.returned + counts.kept_returns, total as u64);
            assert_eq!(domain.unreturned.frames() as u64, counts.kept_returns);
            // Counted by kind where the transport admits a frame, and only
            // there (task-d88's R3): what is kept is not counted yet.
            assert_eq!(
                returned_by_kind(&counts.api_frames),
                counts.returned,
                "{counts:?}"
            );
            // What is kept registers a wake, so a quiet domain takes the
            // turn that offers it again.
            let due = domain.unreturned.next_due().expect("kept frames are due");
            assert!(domain.next_deadline().is_some_and(|at| at <= due));

            // Offered again at their turn, as the loop's turns do.
            let give_up = std::time::Instant::now() + Duration::from_secs(10);
            while !domain.unreturned.is_empty() {
                assert!(
                    std::time::Instant::now() < give_up,
                    "kept frames never left: {:?}",
                    domain.frontend.counts
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
                domain.offer_unreturned(&api);
            }
            let counts = domain.frontend.counts;
            assert_eq!(
                (counts.returned, counts.returned_again, counts.unreturnable),
                (total as u64, counts.kept_returns, 0),
                "{counts:?}"
            );
            // A kept frame is counted once, when an offer of it is
            // admitted, and by its own kind.
            assert_eq!(
                returned_by_kind(&counts.api_frames),
                total as u64,
                "{counts:?}"
            );
            assert_eq!(
                counts.api_frames.releases,
                sent.iter()
                    .filter(|f| f.kind == coord_collector::KIND_RELEASE)
                    .count() as u64,
                "{counts:?}"
            );

            let mut heard = listener.await.expect("the listener");
            assert_eq!(heard.len(), total, "the collector heard every frame");
            let key = |f: &coord_types::wire_v1::Frame| (f.kind, f.version, f.payload.clone());
            heard.sort_by_key(key);
            sent.sort_by_key(key);
            assert_eq!(heard, sent);
        }

        /// A failure a peer's frame meets stops the voter, as one a turn
        /// meets does (#185, review 6861674000, item 3).
        ///
        /// Voters 1 and 2 of three execute a command; voter 1 leads. Its
        /// group is open, and the append that journals the group's batch
        /// with the protocol's is out on the appender's thread, not yet
        /// run, when voter 2's `NewLeader` for a higher ballot arrives.
        /// Taking the frame waits for that append, which the model journal
        /// refuses, so the group is lost on the frame's path. The path
        /// records the stop, and the loop ends at the top of its next pass,
        /// before it takes another event. The applier refuses to be used
        /// again, so nothing is planned at the lost group's positions.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_group_lost_on_a_peers_frame_that_changes_the_ballot_stops_the_voter() {
            use coord_store_testkit::journal::AppendScript;
            use coord_transport::{ConnectionId, Lane, TransportEvent};
            use coord_transport_testkit::bound_provenance;

            let two = ReplicaId([2; 16]);
            let voters: std::collections::BTreeSet<ReplicaId> =
                (1..=3u8).map(|n| ReplicaId([n; 16])).collect();
            let wait = Duration::from_secs(3600);
            let (mut leader, _commits) = held_voter(me(), wait, voters.clone());
            let (mut follower, _its_commits) = held_voter(two, wait, voters);
            let mut collector = collector();
            let Submitted::FanOut(fan_out) = collector
                .submit(MonotonicMillis::ZERO, &admitted(1))
                .expect("submitted")
            else {
                panic!("not new work")
            };
            // The fan-out reaches voters 1 and 2; voter 3 is down. Their
            // frames go between them, each under its sender's own
            // provenance, until the leader has executed.
            let (from_leader, from_follower) = (leader.provenance(), follower.provenance());
            let mut queue = std::collections::VecDeque::new();
            for (from, voter) in [(from_leader, &mut leader), (from_follower, &mut follower)] {
                let out = voter
                    .on_submission(
                        PeerRole::Frontend,
                        &frame(&fan_out.frame),
                        Origin::Connection(7),
                    )
                    .expect("driven")
                    .expect("admitted");
                queue.extend(out.peer.into_iter().map(|(to, f)| (from, to.replica, f)));
            }
            let executed = leader.node().executed;
            let at = leader.ballot();
            for _ in 0..32 {
                while let Some((from, to, bytes)) = queue.pop_front() {
                    let voter = if to == me() {
                        &mut leader
                    } else if to == two {
                        &mut follower
                    } else {
                        continue;
                    };
                    let sender = voter.provenance();
                    let out = voter.on_peer(from, bytes).expect("stepped");
                    queue.extend(
                        out.peer
                            .into_iter()
                            .map(|(next, f)| (sender, next.replica, f)),
                    );
                }
                // The leader's flush in its two steps: what is ready is
                // staged, then the queue is journaled. The loop stops
                // between them once the command has executed, so its
                // group's batch is still queued.
                let out = leader.node_mut().stage(&at).expect("staged");
                queue.extend(
                    out.peer
                        .into_iter()
                        .map(|(next, f)| (from_leader, next.replica, f)),
                );
                if leader.node().executed > executed {
                    break;
                }
                let out = leader.node_mut().flush(&at).expect("journaled");
                queue.extend(
                    out.peer
                        .into_iter()
                        .map(|(next, f)| (from_leader, next.replica, f)),
                );
                let out = follower.flush().expect("journaled");
                queue.extend(
                    out.peer
                        .into_iter()
                        .map(|(next, f)| (from_follower, next.replica, f)),
                );
            }
            assert_eq!(leader.node().executed, executed + 1);
            assert!(
                leader.node().applier().grouped() > 0
                    && leader.node().applier().store().queued() > 0,
                "the command's group is open and its batch queued"
            );
            // The journal will refuse the next append, and it is lent to an
            // appender that runs an append only when told. The flush lends
            // the append that journals the group: it is out when the frame
            // arrives.
            let store = leader.node_mut().applier_mut().store_mut().store_mut();
            store
                .journal_mut()
                .expect("the model journal")
                .script_append(AppendScript::DefinitelyNotCommitted);
            let (appender, appends) = coord_storage::ManualAppender::new();
            store
                .pipeline_journal(Box::new(appender))
                .expect("nothing out yet");
            leader.node_mut().flush(&at).expect("lent");
            assert!(
                leader.node().applier().store().appending() && appends.waiting(),
                "the group's append is out"
            );

            let mut domain = domain(leader, collector);
            let api = transport();
            let higher = Ballot {
                epoch: epoch(),
                number: 1,
                leader: ReplicaId([2; 16]),
            };
            domain.on_peer_plane(
                &api,
                TransportEvent::PeerFrame {
                    connection: ConnectionId(7),
                    lane: Lane::Control,
                    provenance: bound_provenance(
                        ReplicaId([2; 16]),
                        ReplicaIncarnation::new(14).unwrap(),
                        PeerRole::Voter,
                        7,
                    ),
                    kind: coord_transport::KIND_PEER_EVIDENCE,
                    version: coord_transport::frames::PEER_EVIDENCE_VERSION,
                    payload: coord_consensus::ProtocolMessage::NewLeader {
                        ballot: higher,
                        executed: coord_types::ids::ExecutionPosition::ZERO,
                        store: coord_types::ids::StoreInstanceId([0; 16]),
                    }
                    .encode(),
                },
            );
            assert!(
                !appends.waiting(),
                "the frame's path took the append's outcome"
            );
            match &domain.stopping {
                Some(super::super::Stopping::Failed(said)) => {
                    assert!(said.contains("peer's frame"), "{said}");
                    assert!(said.contains("not journaled"), "{said}");
                }
                other => panic!("the voter does not stop: {other:?}"),
            }
            // Used again, as by a voter that only logged the loss, the
            // applier refuses: nothing is planned or lowered at the lost
            // group's positions.
            let applier = voter(&mut domain).node_mut().applier_mut();
            assert!(applier.lost());
            assert!(matches!(
                applier.settle(),
                Err(coord_storage::ApplyError::AfterGroupLost)
            ));
        }

        /// A lone leader that has executed a command and holds its group
        /// open. The group's batch is the one batch its store queues, at a
        /// bound of one, and the model journal refuses the next append. A
        /// step that queues another batch makes room by journaling what is
        /// queued, so the group is lost on that step's path, as on a
        /// peer's frame above. With the collector that made the command,
        /// for the next.
        fn leader_at_a_full_queue() -> (Voter<Journaled>, ManualHandle<ModelEngine>, Collector) {
            use coord_store_testkit::journal::AppendScript;

            let limits = JournalLimits {
                max_queued_per_domain: 1,
                ..JournalLimits::default()
            };
            let (mut leader, commits) = held_voter_within(
                me(),
                Duration::from_secs(3600),
                [me()].into_iter().collect(),
                limits,
            );
            let mut collector = collector();
            let Submitted::FanOut(fan_out) = collector
                .submit(MonotonicMillis::ZERO, &admitted(1))
                .expect("submitted")
            else {
                panic!("not new work")
            };
            leader
                .on_submission(
                    PeerRole::Frontend,
                    &frame(&fan_out.frame),
                    Origin::Connection(7),
                )
                .expect("driven")
                .expect("admitted");
            // The flush in its two steps, as above, until the command has
            // executed: staged, its group open, its batch queued.
            let executed = leader.node().executed;
            let at = leader.ballot();
            for _ in 0..32 {
                leader.node_mut().stage(&at).expect("staged");
                if leader.node().executed > executed {
                    break;
                }
                leader.node_mut().flush(&at).expect("journaled");
            }
            assert_eq!(leader.node().executed, executed + 1);
            assert!(
                leader.node().applier().grouped() > 0,
                "the command's group is open"
            );
            assert_eq!(
                leader.node().applier().store().queued(),
                1,
                "the group's batch fills the queue"
            );
            leader
                .node_mut()
                .applier_mut()
                .store_mut()
                .store_mut()
                .journal_mut()
                .expect("the model journal")
                .script_append(AppendScript::DefinitelyNotCommitted);
            (leader, commits, collector)
        }

        /// A failure on a collector's submission stops the voter (#280
        /// review 6863462741). The submission's batch meets the full queue,
        /// and the room is made by journaling the group, which the journal
        /// refuses.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_failure_on_a_collectors_submission_stops_the_voter() {
            use coord_transport::ConnectionId;

            let (leader, _commits, mut collector) = leader_at_a_full_queue();
            let Submitted::FanOut(next) = collector
                .submit(MonotonicMillis::ZERO, &admitted(2))
                .expect("submitted")
            else {
                panic!("not new work")
            };
            let mut domain = domain(leader, collector);
            let api = transport();
            domain.on_remote_submission(
                &api,
                PeerRole::Frontend,
                &frame(&next.frame),
                ConnectionId(8),
            );
            match &domain.stopping {
                Some(super::super::Stopping::Failed(said)) => {
                    assert!(said.contains("cannot carry out a submission"), "{said}");
                    assert!(said.contains("not journaled"), "{said}");
                }
                other => panic!("the voter does not stop: {other:?}"),
            }
            assert!(voter(&mut domain).node().applier().lost());
        }

        /// A failure activating a feature stops the voter (#280 review
        /// 6863462741). The leader's own prepared row meets the full queue,
        /// as the submission above does, and the operator is told the
        /// voter stops.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_failure_activating_a_feature_stops_the_voter() {
            use coord_types::formats::Feature;

            let (mut leader, _commits, collector) = leader_at_a_full_queue();
            let features = {
                let gated = leader
                    .node()
                    .applier()
                    .store()
                    .reader()
                    .snapshot()
                    .expect("a snapshot");
                coord_daemon::feature::Features::open(
                    CLUSTER,
                    DOMAIN,
                    me(),
                    coord_consensus::EpochVoters::new(epoch(), [me()].into_iter().collect())
                        .expect("voters"),
                    gated.view(),
                    incarnation_of(me()),
                    BootId([me().0[0]; 16]),
                )
                .expect("the feature rows")
            };
            leader.node_mut().keep_features(features);
            let mut domain = domain(leader, collector);
            let api = transport();
            let (reply, answer) = tokio::sync::oneshot::channel();
            domain.on_admin(
                &api,
                super::super::AdminRequest {
                    line: format!("feature activate {}", Feature::AnswerOnRelease.name()),
                    reply,
                },
            );
            let said = answer.await.expect("answered");
            assert!(
                said.starts_with("refused: ") && said.contains("this voter stops"),
                "{said}"
            );
            match &domain.stopping {
                Some(super::super::Stopping::Failed(said)) => {
                    assert!(said.contains("cannot activate a feature"), "{said}");
                    assert!(said.contains("not journaled"), "{said}");
                }
                other => panic!("the voter does not stop: {other:?}"),
            }
        }

        /// A frame from a peer can halt the machine: here a Sync whose
        /// entries depend on each other. The turn says why and stops the
        /// node, so the pass takes no event before it, such as a retry it
        /// would answer from its own record. Nothing stops a pass before.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_pass_stops_at_a_frame_that_halts_the_machine() {
            use coord_consensus::{Phase, ProtocolMessage, SyncDecision, SyncEntry, empty_path};
            use coord_transport::{ConnectionId, Lane, TransportEvent};
            use coord_transport_testkit::bound_provenance;
            let two = ReplicaId([2; 16]);
            let voters = [me(), two, ReplicaId([3; 16])].into_iter().collect();
            let (voter_one, _commits) = held_voter(me(), Duration::ZERO, voters);
            let mut domain = domain(voter_one, collector());
            let api = transport();
            let higher = Ballot {
                epoch: epoch(),
                number: 1,
                leader: two,
            };
            let from_two = |message: ProtocolMessage| {
                let incarnation = ReplicaIncarnation::new(14).unwrap();
                TransportEvent::PeerFrame {
                    connection: ConnectionId(7),
                    lane: Lane::Control,
                    provenance: bound_provenance(two, incarnation, PeerRole::Voter, 7),
                    kind: coord_transport::KIND_PEER_EVIDENCE,
                    version: coord_transport::frames::PEER_EVIDENCE_VERSION,
                    payload: message.encode(),
                }
            };
            let campaign = ProtocolMessage::NewLeader {
                ballot: higher,
                executed: coord_types::ids::ExecutionPosition::ZERO,
                store: coord_types::ids::StoreInstanceId([0; 16]),
            };
            domain.on_peer_plane(&api, from_two(campaign));
            voter(&mut domain).flush().expect("journaled");
            assert_eq!(voter(&mut domain).node().machine().promised(), higher);
            let _ = domain.turn(&api).await.expect("a turn");
            assert!(!domain.owes_a_check(), "a promise is no reason to stop");
            // Nor is a run of events that leaves no flush owed.
            domain.since_flush = 10 * super::super::FLUSH_EVENTS;
            assert!(!domain.flush_due());

            let id = |b: u8| super::super::CommandId(Digest32([b; 32]));
            let entry = |command: u8, behind: u8| {
                let entry = SyncEntry {
                    command: id(command),
                    phase: Phase::Accept,
                    deps: vec![id(behind)],
                    path: empty_path(),
                    paths: Vec::new(),
                    seqnum: 0,
                    admission: None,
                };
                (entry.command, entry)
            };
            let sync = SyncDecision {
                ballot: higher,
                source_ballot: ballot(),
                entries: [entry(0xa1, 0xb2), entry(0xb2, 0xa1)].into_iter().collect(),
                reproposed: Default::default(),
                counted: Default::default(),
                nothing: Default::default(),
            };
            domain.on_peer_plane(&api, from_two(ProtocolMessage::Sync(sync)));
            assert!(domain.owes_a_check(), "the halt is not seen");
            assert!(!domain.goes_on(1, Duration::ZERO), "the pass goes on");
            let _ = domain.turn(&api).await.expect("a turn");
            assert!(domain.cycle_halt.is_some(), "the turn says why");
        }

        /// A pass ends at an event that makes a flush due, and the flush comes
        /// before the next event: here for a voter that has owed one for a run of
        /// events.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_pass_stops_where_a_flush_is_due() {
            let (leader, _commits, collector) = leader_at_a_full_queue();
            let mut domain = domain(leader, collector);
            assert!(voter(&mut domain).owes_flush());
            domain.since_flush = super::super::FLUSH_EVENTS - 1;
            assert!(domain.goes_on(1, Duration::ZERO), "no flush is due yet");
            domain.since_flush += 1;
            assert!(!domain.goes_on(1, Duration::ZERO), "a flush is due");
        }

        /// A segment of history that is damaged stays so, and no later one
        /// is written: the voter stops. Any other failure is tried again.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_damaged_segment_of_history_stops_the_voter() {
            use coord_store_api::engine::{EngineError, ErrorClass};
            let (leader, _commits) = held_leader(Duration::from_secs(3600));
            let mut domain = domain(leader, collector());
            for (class, stops) in [(ErrorClass::Io, false), (ErrorClass::Corrupt, true)] {
                let failed = Err(EngineError::new(class, "a test's failure"));
                let writer = std::thread::spawn(move || failed);
                while !writer.is_finished() {
                    std::thread::yield_now();
                }
                domain.history.out = Some(writer);
                domain.keep_history();
                assert!(domain.history.out.is_none(), "{class:?}");
                match &domain.stopping {
                    None => assert!(!stops, "{class:?} does not stop the voter"),
                    Some(super::super::Stopping::Failed(said)) => {
                        assert!(stops && said.contains("a test's failure"), "{said}");
                    }
                    other => panic!("{class:?}: {other:?}"),
                }
            }
        }

        /// A stop a path recorded ends the loop at the top of its next
        /// pass, before it takes another event (#280 review 6863462741).
        /// An operator's request waiting is not answered, and the loop
        /// returns.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_recorded_stop_ends_the_loop_before_it_takes_another_event() {
            let (leader, _commits) = held_leader(Duration::from_secs(3600));
            let (requests, admin) = tokio::sync::mpsc::channel(1);
            let mut domain = domain(leader, collector()).with_admin(admin);
            let (reply, mut answer) = tokio::sync::oneshot::channel();
            requests
                .send(super::super::AdminRequest {
                    line: "feature status".into(),
                    reply,
                })
                .await
                .expect("queued");
            domain.stopping = Some(super::super::Stopping::Failed(
                "this voter cannot carry out a submission: a test's failure; this voter stops"
                    .into(),
            ));
            let mut api = transport();
            let clock = || {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs())
            };
            tokio::time::timeout(Duration::from_secs(30), domain.run(&mut api, clock))
                .await
                .expect("the loop ends");
            assert!(domain.stopping.is_none(), "the loop took the stop");
            assert!(
                matches!(
                    answer.try_recv(),
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                ),
                "the operator's request was not taken"
            );
        }

        /// coordd's own guards on a non-voter's link (#272 review,
        /// 6849212225). A peer frame, and an api delivery of each kind a
        /// voter sends a collector -- evidence, a release, a read answer,
        /// a freshness answer (#320) -- on a link bound as an observer or
        /// a learner is counted unserved here and handed to nothing,
        /// though the replica it names is a voter's. The voter's ballot
        /// does not move.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_non_voters_frames_are_counted_unserved_and_reach_nothing() {
            use coord_collector::wire::{
                KIND_EVIDENCE, KIND_FRESHNESS_ANSWER, KIND_READ_ANSWER, KIND_RELEASE,
            };
            use coord_transport::{BoundIdentity, ConnectionId, Lane, TransportEvent};
            use coord_transport_testkit::bound_provenance;

            let (leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut domain = domain(leader, collector());
            let mut api = transport();
            let ballot = voter(&mut domain).ballot();
            let named = ReplicaId([2; 16]);
            for role in [PeerRole::Observer, PeerRole::Learner] {
                let provenance = bound_provenance(named, inc(), role, 7);
                let unserved = domain.frontend.counts.unserved;
                domain.on_peer_plane(
                    &api,
                    TransportEvent::PeerFrame {
                        connection: ConnectionId(7),
                        lane: Lane::Control,
                        provenance,
                        kind: coord_transport::KIND_PEER_EVIDENCE,
                        version: coord_transport::frames::PEER_EVIDENCE_VERSION,
                        payload: b"never read".to_vec(),
                    },
                );
                assert_eq!(
                    domain.frontend.counts.unserved,
                    unserved + 1,
                    "a peer frame on a {role:?} link"
                );
                for kind in [
                    KIND_EVIDENCE,
                    KIND_RELEASE,
                    KIND_READ_ANSWER,
                    KIND_FRESHNESS_ANSWER,
                ] {
                    let unserved = domain.frontend.counts.unserved;
                    domain.on_transport(
                        &mut api,
                        TransportEvent::ApiDelivery {
                            connection: ConnectionId(8),
                            lane: Lane::Unary,
                            identity: BoundIdentity {
                                role,
                                replica: Some(named),
                                incarnation: Some(inc()),
                                collector_of: None,
                                capabilities: Vec::new(),
                            },
                            provenance: Some(provenance),
                            frame: coord_types::wire_v1::Frame {
                                kind,
                                version: 1,
                                payload: b"never read".to_vec(),
                            },
                        },
                        &|| 0,
                    );
                    assert_eq!(
                        domain.frontend.counts.unserved,
                        unserved + 1,
                        "a delivery of kind {kind:#06x} on a {role:?} link"
                    );
                }
            }
            assert_eq!(voter(&mut domain).ballot(), ballot);
        }

        /// The loop wakes when a held projection commit is due, and the
        /// turn it takes then lends it (task-d86): on a quiet domain
        /// nothing else arrives, so these two are what bound a record's
        /// wait by the hold's. The deadline is the held commit's due time
        /// and nothing earlier; before it a turn lends nothing, and at it
        /// a turn lends the commit.
        #[tokio::test]
        async fn the_loop_wakes_when_a_held_commit_is_due_and_its_turn_lends_it() {
            let wait = Duration::from_secs(1);
            let started = Instant::now();
            let (mut leader, handle) = held_leader(wait);
            let mut collector = collector();
            execute(&mut leader, &mut collector);
            assert_eq!(handle.waiting(), 0, "the group's commit is held");
            let due = leader
                .node()
                .applier()
                .store()
                .projection_commit_due()
                .expect("records are held");
            assert!(due >= started + wait);
            let mut domain = domain(leader, collector);
            let api = transport();
            assert_eq!(
                domain.next_deadline(),
                Some(due),
                "the loop wakes at the held commit's due time"
            );
            // A turn well before then lends nothing.
            if Instant::now() + wait / 2 < due {
                domain.turn(&api).await.expect("a turn");
                assert_eq!(handle.waiting(), 0, "not lent before it is due");
            }
            while Instant::now() < due {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            domain.turn(&api).await.expect("a turn");
            assert_eq!(handle.waiting(), 1, "the turn at the due time lends it");
            assert_eq!(
                voter(&mut domain)
                    .node()
                    .applier()
                    .store()
                    .projection_commit_due(),
                None
            );
        }

        /// The loop wakes when a held append is due, and owes a flush then
        /// and not before: with no write coming, nothing else sends the
        /// execution's record to the journal. Owed one while it is held,
        /// the loop would flush, move nothing, and flush again.
        #[tokio::test]
        async fn the_loop_wakes_when_a_held_append_is_due_and_flushes_it() {
            let wait = Duration::from_secs(1);
            let started = Instant::now();
            let (mut leader, _commits) = held_leader(Duration::from_secs(3600));
            let (appender, appends) = coord_storage::ManualAppender::new();
            let store = leader.node_mut().applier_mut().store_mut().store_mut();
            store
                .pipeline_journal(Box::new(appender))
                .expect("nothing out yet");
            store.hold_appends(coord_storage::AppendHold {
                records: std::num::NonZeroU32::MAX,
                wait,
            });
            leader.node_mut().set_release_at_execution(true);
            let mut collector = collector();
            let Submitted::FanOut(fan_out) = collector
                .submit(MonotonicMillis::ZERO, &admitted(1))
                .expect("submitted")
            else {
                panic!("not new work")
            };
            leader
                .on_submission(
                    PeerRole::Frontend,
                    &frame(&fan_out.frame),
                    Origin::Connection(7),
                )
                .expect("driven")
                .expect("admitted");
            for _ in 0..8 {
                leader.flush().expect("flushed");
                leader.finish().expect("handed off");
                while appends.run() {
                    leader.settle().expect("settled");
                }
                if leader.node().executed == 1 {
                    break;
                }
            }
            assert_eq!(leader.node().executed, 1);
            let due = leader.append_due().expect("the execution is held");
            assert!(due >= started + wait);
            assert!(!leader.owes_flush(), "it is owed nothing yet");

            let mut domain = domain(leader, collector);
            assert_eq!(
                domain.next_deadline(),
                Some(due),
                "the loop wakes at the held append's due time"
            );
            while Instant::now() < due {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let leader = voter(&mut domain);
            assert!(leader.owes_flush());
            leader.flush().expect("lent");
            assert!(appends.waiting(), "the flush at the due time lends it");
            assert_eq!(leader.append_due(), None);
        }

        /// A policy allowance for the tests that let it run out: long
        /// enough that a look and the check right after it fall inside
        /// it on a loaded runner (#320 review), and the smallest a
        /// configuration may name (`MIN_POLICY_STALENESS_MILLIS`).
        const ALLOWANCE: Duration = Duration::from_millis(100);

        /// A wait that runs past [`ALLOWANCE`].
        const PAST_IT: Duration = Duration::from_millis(150);

        /// Only a confirmed ask opens a voter's policy (#312, #320). A
        /// lone leader that has proposed answers its own ask once a read
        /// round confirms, and its store is at the position it answers
        /// with; one that has proposed nothing refuses the ask, and stays
        /// closed; a follower holding no link to the voter it follows has
        /// nobody to ask; and the allowance runs out without another.
        #[tokio::test]
        async fn only_a_confirmed_ask_opens_the_policy() {
            let api = transport();
            let hour = Duration::from_secs(3600);
            let (leader, _commits) = proposed_leader();
            let mut leading = domain(leader, collector());
            assert!(
                !leading.policy_fresh(),
                "nothing confirmed since it started"
            );
            assert!(
                turn_until_fresh(&mut leading, &api, 8).await,
                "it leads, a majority of one, and its store is at what it confirmed"
            );

            let (idle, _idle_commits) = held_leader(hour);
            let mut idle = domain(idle, collector());
            assert!(
                !turn_until_fresh(&mut idle, &api, 4).await,
                "a leader that has proposed nothing refuses the ask"
            );

            let voters: std::collections::BTreeSet<ReplicaId> =
                (1..=3u8).map(|n| ReplicaId([n; 16])).collect();
            let (follower, _its_commits) = held_voter(ReplicaId([2; 16]), hour, voters);
            let mut following = domain(follower, collector());
            assert!(
                !turn_until_fresh(&mut following, &api, 4).await,
                "no link to the voter it follows"
            );

            let (leader, _lapsing_commits) = proposed_leader();
            let mut lapsing = domain(leader, collector()).policy_staleness(ALLOWANCE);
            assert!(turn_until_fresh(&mut lapsing, &api, 8).await);
            tokio::time::sleep(PAST_IT).await;
            assert!(!lapsing.policy_fresh(), "the allowance ran out");
            assert!(!lapsing.policy_open(), "and a look asks nobody");
        }

        /// A leader that has proposed nothing in its ballot refuses every
        /// freshness ask, its own among them (#320). So in a domain where
        /// every voter is stale -- a leader just elected, nobody writing --
        /// nobody would turn fresh until a client wrote. What gets such a
        /// domain fresh is the leader's expiry schedule: it takes lease
        /// authority at its first scan, that epoch is the ballot's first
        /// proposal, and once it has executed and the projection has it,
        /// the leader's own ask is answered and the domain is fresh with
        /// no client write. The control is the same idle leader with no
        /// expiry schedule, driven the same way: it proposes nothing, and
        /// stays closed. This is a leader's first ballot; a leader
        /// elected again after its epoch is installed takes authority
        /// again through `Expiry::renew`, which
        /// `leases::tests::a_renewal_takes_authority_again_although_its_epoch_is_installed`
        /// covers. Both run on [`ALLOWANCE`], so the ask after the first
        /// one's refusal (an eighth of the allowance later) falls inside
        /// the turns they get.
        #[tokio::test]
        async fn an_idle_leader_proposes_so_a_stale_domain_turns_fresh() {
            let api = transport();
            let hour = Duration::from_secs(3600);

            let (idle, handle) = held_leader(hour);
            assert!(idle.leads_with_nothing_proposed());
            let mut control = domain(idle, collector()).policy_staleness(ALLOWANCE);
            assert!(
                !serve_until_fresh(&mut control, &handle, &api, 32).await,
                "with no expiry schedule nothing proposes, and nothing answers its ask"
            );
            assert!(voter(&mut control).leads_with_nothing_proposed());

            let (idle, handle) = held_leader(hour);
            let mut scheduled = domain(idle, collector())
                .policy_staleness(ALLOWANCE)
                .with_expiry(crate::leases::Expiry::new(CLUSTER, DOMAIN));
            assert!(!scheduled.policy_fresh());
            assert!(
                serve_until_fresh(&mut scheduled, &handle, &api, 32).await,
                "a leader with nothing proposed took lease authority, and its ask was answered"
            );
            assert!(!voter(&mut scheduled).leads_with_nothing_proposed());
        }

        /// Serve `domain` as the loop does, at most `turns` times a read
        /// round's spacing apart, until its policy is fresh: a turn, the
        /// flush that makes what it proposed durable, and whatever the
        /// materializer behind `handle` committed. Whether it turned
        /// fresh.
        async fn serve_until_fresh(
            domain: &mut super::super::Domain<Journaled>,
            handle: &ManualHandle<ModelEngine>,
            api: &coord_transport::Transport,
            turns: usize,
        ) -> bool {
            for _ in 0..turns {
                domain.turn(api).await.expect("a turn");
                assert!(
                    !domain.stops_on_flush(api, super::super::Flush::Idle),
                    "journaled"
                );
                if handle.run() {
                    assert!(!domain.stops_on_settle(api), "settled");
                }
                if domain.policy_fresh() {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            false
        }

        /// A quiet voter asks again before its allowance runs out (#320):
        /// the loop wakes for the next ask (`next_deadline`), half an
        /// allowance after the last, so a quiet spell closes nothing
        /// while the leader answers. Past the allowance with no turn, the
        /// policy is closed -- a look takes what the store reached, and
        /// asks nobody -- and the next turn's ask opens it again.
        #[tokio::test]
        async fn a_quiet_voter_asks_again_before_its_allowance_runs_out() {
            let api = transport();
            let (leader, _commits) = proposed_leader();
            let mut quiet = domain(leader, collector()).policy_staleness(ALLOWANCE);
            assert!(turn_until_fresh(&mut quiet, &api, 8).await);
            let asked = quiet.recency.last_ask.expect("asked").0;
            assert_eq!(
                quiet.recency.next_ask_at(),
                Some(asked + ALLOWANCE / 2),
                "the next ask is due half an allowance after the last"
            );
            assert!(
                quiet
                    .next_deadline()
                    .is_some_and(|at| at <= asked + ALLOWANCE / 2),
                "and the loop wakes for it"
            );
            tokio::time::sleep(PAST_IT).await;
            assert!(!quiet.policy_open(), "past the allowance with no ask");
            assert!(
                turn_until_fresh(&mut quiet, &api, 8).await,
                "the next turn asks, and is answered"
            );
        }

        /// An answer that waits only on a projection commit held for a
        /// larger one (task-d86) asks for that commit (#320). A lone
        /// leader whose commits are held for an hour answers its own ask
        /// at a position its journal holds and its committed projection
        /// does not: nothing else would end the hold, so the voter asks
        /// for the commit, the next turn lends it, and once it is back
        /// the policy is fresh.
        #[tokio::test]
        async fn an_answer_asks_for_the_projection_commit_it_waits_on() {
            let api = transport();
            let (mut leader, handle) = held_leader(Duration::from_secs(3600));
            execute(&mut leader, &mut collector());
            assert_eq!(handle.waiting(), 0, "the group's commit is held");
            let mut domain = domain(leader, collector());
            let mut fresh = false;
            for _ in 0..8 {
                domain.turn(&api).await.expect("a turn");
                if handle.run() {
                    voter(&mut domain).settle().expect("settled");
                }
                if domain.policy_open() {
                    fresh = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                fresh,
                "the voter asked for the held commit, and turned fresh"
            );
        }

        /// The fourth read of a voter's policy, a retried request answered
        /// from its retained record (`Domain::retained`), goes through the
        /// staleness cap as the other three do (#320 review): while fresh
        /// the record's result is disclosed; past the allowance with no
        /// confirmed ask, the retry is answered pending, not withheld.
        #[tokio::test]
        async fn a_retained_answer_goes_through_the_staleness_cap() {
            use coord_authn::ClockHealth;
            use coord_session::Ingress;
            use coord_sts::{KeyRing, ServiceClaims, SigningKey};
            use coord_types::logical_v1::{KeyRange, RangeOp};
            use coord_types::wire_v1::{OutcomeV1, decode_stream};

            const NOW: u64 = 1_700_000_000;
            const CONNECTION: u64 = 7;
            let health = ClockHealth::healthy(NOW, 5);
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
            let ring =
                KeyRing::new(SigningKey::from_pkcs8_der("sts-1", &key.serialize_der()).unwrap());
            let credential = ring
                .sign(&ServiceClaims {
                    iss: "https://sts.cluster-1".into(),
                    sub: super::hex(&ALICE.0),
                    aud: "tuplesky://cluster-1".into(),
                    sid: super::hex(&SESSION.0),
                    scope: PolicyAction::FULL_CEILING,
                    rule: super::hex(&SESSION.0),
                    generation: 1,
                    jti: super::hex(&[9u8; 32]),
                    iat: NOW,
                    exp: NOW + 1000,
                })
                .unwrap()
                .into_bytes();
            let bind = frame(&coord_session::bind_frame(&credential).unwrap());
            // A read of `k` the leader executed, and its retry. A put's
            // acknowledgement discloses nothing, so the gate passes it
            // without reading the policy; a read's result is gated.
            let read = admitted_op(
                2,
                CanonicalOperation::Range(RangeOp {
                    range: KeyRange::exact(b"k".to_vec()),
                    revision: None,
                    limit: 0,
                    keys_only: false,
                    count_only: false,
                }),
            );
            let retry = frame(&read.frame);
            let outcome = |answered: Option<Vec<u8>>| -> OutcomeV1 {
                match decode_stream(&answered.expect("the record answers"))
                    .unwrap()
                    .as_slice()
                {
                    [MessageV1::Response(response)] => response.outcome.clone(),
                    other => panic!("{other:?}"),
                }
            };

            let api = transport();
            let (leader, _commits) = proposed_leader_with(std::slice::from_ref(&read));
            let mut domain =
                domain_trusting(leader, collector(), ring.jwks()).policy_staleness(ALLOWANCE);
            assert!(turn_until_fresh(&mut domain, &api, 8).await);
            assert!(matches!(
                domain.admit(&health, MonotonicMillis::new(0), CONNECTION, &bind),
                Ingress::Bound(_)
            ));
            let answered = outcome(domain.retained(&health, CONNECTION, &retry));
            assert!(matches!(answered, OutcomeV1::Ok { .. }), "{answered:?}");

            tokio::time::sleep(PAST_IT).await;
            let f = &domain.frontend.frontend;
            let (denied, deferred) = (f.denied, f.deferred);
            let answered = outcome(domain.retained(&health, CONNECTION, &retry));
            assert!(matches!(answered, OutcomeV1::Pending), "{answered:?}");
            let f = &domain.frontend.frontend;
            assert_eq!(
                (f.denied, f.deferred),
                (denied, deferred + 1),
                "deferred, not denied"
            );
            // Control: the record, read as fresh, answers.
            let answered = outcome(super::super::retained_answer(
                &mut domain.frontend.frontend,
                domain.backing.applier().store(),
                true,
                &health,
                CONNECTION,
                &retry,
            ));
            assert!(matches!(answered, OutcomeV1::Ok { .. }), "{answered:?}");
        }

        /// Every read of a voter's policy that the serving loop makes
        /// goes through the staleness cap (#320 review): a frame's
        /// admission, an answer's gate and a watch's pump, each through
        /// the `Domain` method the loop calls. Two voters over the same
        /// store, with the same caller and grants: a lone leader whose
        /// own freshness ask was confirmed, and a follower of three with
        /// no peer plane, whose ask goes nowhere. The follower binds
        /// nothing; output for a caller bound while it was fresh is held
        /// as pending, not withheld; and that caller's watch closes as
        /// source-lost at the last revision it was given, not as
        /// unauthorized. The leader does each. The fourth read, a
        /// retained answer, is
        /// `a_retained_answer_goes_through_the_staleness_cap`.
        #[tokio::test]
        async fn every_read_of_a_voters_policy_goes_through_the_staleness_cap() {
            use coord_authn::ClockHealth;
            use coord_collector::Action;
            use coord_session::{BindError, Ingress, StorePolicySource};
            use coord_state::Response;
            use coord_state::plan::{KvEvent, KvEventKind, Outcome};
            use coord_state::view::KvEntry;
            use coord_storage::WatchHub;
            use coord_storage::views::ViewBudget;
            use coord_sts::{KeyRing, ServiceClaims, SigningKey};
            use coord_types::ids::KvRevision;
            use coord_types::logical_v1::{KeyRange, RangeOp};
            use coord_types::wire_v1::{
                BoundedBytes, OutcomeV1, ResponseV1, WatchOpenV1, decode_stream,
            };

            const NOW: u64 = 1_700_000_000;
            const CONNECTION: u64 = 7;
            const WATCH: u64 = 9;
            let health = ClockHealth::healthy(NOW, 5);
            let at = MonotonicMillis::new(0);

            // The caller's credential, its read of `k`, the answer to it,
            // and a watch over `k`.
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
            let ring =
                KeyRing::new(SigningKey::from_pkcs8_der("sts-1", &key.serialize_der()).unwrap());
            let credential = ring
                .sign(&ServiceClaims {
                    iss: "https://sts.cluster-1".into(),
                    sub: super::hex(&ALICE.0),
                    aud: "tuplesky://cluster-1".into(),
                    sid: super::hex(&SESSION.0),
                    scope: PolicyAction::FULL_CEILING,
                    rule: super::hex(&SESSION.0),
                    generation: 1,
                    jti: super::hex(&[9u8; 32]),
                    iat: NOW,
                    exp: NOW + 1000,
                })
                .unwrap()
                .into_bytes();
            let bind = frame(&coord_session::bind_frame(&credential).unwrap());
            let mut logical = LogicalRequest::new(
                NS,
                CanonicalOperation::Range(RangeOp {
                    range: KeyRange::exact(b"k".to_vec()),
                    revision: None,
                    limit: 0,
                    keys_only: false,
                    count_only: false,
                }),
            );
            logical.canonicalize();
            let read = frame(
                &MessageV1::Request(RequestV1::new(retry_key(2), &logical, 0, 0).unwrap())
                    .encode()
                    .unwrap(),
            );
            let command = coord_types::CommandId::derive(&retry_key(2), &logical).unwrap();
            let revision = KvRevision::new(1).unwrap();
            let result = postcard::to_allocvec(&Response {
                revision,
                outcome: Outcome::Range {
                    items: vec![],
                    count: 0,
                    more: false,
                },
            })
            .unwrap();
            let answer = || coord_collector::Delivery {
                connection: CONNECTION,
                retry_key: retry_key(2),
                frame: MessageV1::Response(ResponseV1 {
                    command_id: command,
                    outcome: OutcomeV1::Ok {
                        revision: Some(revision),
                        result: BoundedBytes::new(result.clone()).unwrap(),
                    },
                })
                .encode()
                .unwrap(),
            };
            let open = frame(
                &MessageV1::WatchOpen(WatchOpenV1 {
                    watch_id: WATCH,
                    namespace: NS,
                    key: BoundedBytes::new(b"a".to_vec()).unwrap(),
                    range_end: Some(BoundedBytes::new(b"m".to_vec()).unwrap()),
                    start_revision: None,
                    prev_kv: false,
                    progress_notify: false,
                })
                .encode()
                .unwrap(),
            );
            // A put of `k` at the hub's next revision; which one.
            let publish = |hub: &WatchHub| -> u64 {
                let next = KvRevision::new(hub.published().get() + 1).unwrap();
                hub.publish(
                    NS,
                    next,
                    &[KvEvent {
                        kind: KvEventKind::Put,
                        key: b"k".to_vec(),
                        entry: Some(KvEntry {
                            value: b"v".to_vec(),
                            create_revision: next,
                            mod_revision: next,
                            version: 1,
                            lease: None,
                            lease_generation: None,
                        }),
                        prev: None,
                    }],
                )
                .unwrap();
                next.get()
            };
            let kinds = |frames: &[Vec<u8>]| -> Vec<String> {
                frames
                    .iter()
                    .map(|f| match decode_stream(f).unwrap().remove(0) {
                        MessageV1::WatchEvents(e) => format!("events@{}", e.revision.get()),
                        MessageV1::WatchClose(c) => format!(
                            "close:{:?}@{}",
                            c.reason,
                            c.last_complete_revision.map_or(0, KvRevision::get)
                        ),
                        other => format!("{other:?}"),
                    })
                    .collect()
            };

            let hour = Duration::from_secs(3600);
            let api = transport();
            let (leader, _commits) = proposed_leader();
            let mut fresh = domain_trusting(leader, collector(), ring.jwks());
            assert!(turn_until_fresh(&mut fresh, &api, 8).await);
            let voters: std::collections::BTreeSet<ReplicaId> =
                (1..=3u8).map(|n| ReplicaId([n; 16])).collect();
            let (follower, _its_commits) = held_voter(ReplicaId([2; 16]), hour, voters);
            let mut stale = domain_trusting(follower, collector(), ring.jwks());

            // Admission: the stale voter binds nothing; the fresh one binds.
            assert!(matches!(
                stale.admit(&health, at, CONNECTION, &bind),
                Ingress::Rejected(BindError::Stale)
            ));
            assert!(matches!(
                fresh.admit(&health, at, CONNECTION, &bind),
                Ingress::Bound(_)
            ));
            // The same caller bound on the follower while it was fresh:
            // its store read with nothing in the way.
            let stale_hub = stale.backing.applier().hub().clone();
            {
                let store = StorePolicySource {
                    store: stale.backing.applier().store(),
                    budget: ViewBudget::default(),
                };
                assert!(matches!(
                    stale
                        .frontend
                        .frontend
                        .on_frame(&health, at, CONNECTION, &bind, &stale_hub, &store),
                    Ingress::Bound(_)
                ));
            }

            // An answer: the read is admitted on both, a request admission
            // reads no barrier, and its output is gated.
            for domain in [&mut stale, &mut fresh] {
                assert!(matches!(
                    domain.admit(&health, at, CONNECTION, &read),
                    Ingress::Action(_)
                ));
                domain.answer(answer());
            }
            let gated = |domain: &super::super::Domain<Journaled>| {
                let f = &domain.frontend.frontend;
                (f.deferred, f.denied)
            };
            assert_eq!(gated(&stale), (1, 0), "held as pending, not withheld");
            assert_eq!(gated(&fresh), (0, 0), "answered");

            // A watch: opened on both, a revision given to the caller on
            // the follower while it was fresh, then the next one pumped
            // through the loop's own call.
            let mut watching = Vec::new();
            for domain in [&mut stale, &mut fresh] {
                let registration = match domain.admit(&health, at, CONNECTION, &open) {
                    Ingress::Action(Action::WatchOpened { registration, .. }) => registration,
                    other => panic!("{other:?}"),
                };
                let hub = domain.backing.applier().hub().clone();
                hub.replay_complete(registration.id).unwrap();
                watching.push(publish(&hub));
            }
            let given = watching[0];
            {
                let store = StorePolicySource {
                    store: stale.backing.applier().store(),
                    budget: ViewBudget::default(),
                };
                let frames = stale
                    .frontend
                    .frontend
                    .pump_watch(&health, CONNECTION, WATCH, &stale_hub, &store);
                assert_eq!(kinds(&frames), [format!("events@{given}")]);
            }
            publish(&stale_hub);
            let frames = stale.pump_watch(&health, CONNECTION, WATCH, &stale_hub);
            assert_eq!(kinds(&frames), [format!("close:SourceLost@{given}")]);
            assert_eq!(gated(&stale), (1, 0), "a source lost is not a denial");
            let fresh_hub = fresh.backing.applier().hub().clone();
            let frames = fresh.pump_watch(&health, CONNECTION, WATCH, &fresh_hub);
            assert_eq!(kinds(&frames), [format!("events@{}", watching[1])]);
        }

        /// A half-established entry's record is found within one commit
        /// (task-d86): the collector holds the leader's release and not
        /// the votes, and this node's record of the command is journaled
        /// and held for an hour. Looking for it asks for the commit, so
        /// the next hand-off lends it, and once that commit is back the
        /// next look finds the record and settles the entry.
        #[tokio::test]
        async fn a_half_established_entrys_record_is_found_within_one_commit() {
            let (mut leader, handle) = held_leader(Duration::from_secs(3600));
            let mut collector = collector();
            let frames = execute(&mut leader, &mut collector);
            let provenance = leader.provenance();
            let mut released = 0;
            for bytes in &frames {
                let f = frame(bytes);
                if f.kind == coord_collector::KIND_RELEASE {
                    released += 1;
                    let progress = collector
                        .on_release(provenance, coord_collector::decode_release(&f).unwrap())
                        .expect("taken");
                    assert!(matches!(progress, Progress::Held(_)), "{progress:?}");
                }
            }
            assert_eq!(released, 1, "the leader released the command");
            assert_eq!(collector.half_established().len(), 1, "half established");
            assert_eq!(handle.waiting(), 0, "the group's commit is held");
            let mut domain = domain(leader, collector);

            assert!(domain.settle_from_records().is_none());
            assert_eq!(domain.frontend.counts.settled_from_record, 0, "not yet");
            voter(&mut domain).settle().expect("settled");
            assert_eq!(
                handle.waiting(),
                1,
                "the look asked for the commit, and the next hand-off lends it"
            );
            assert!(handle.run());
            voter(&mut domain).settle().expect("settled");
            assert!(domain.settle_from_records().is_none());
            assert_eq!(domain.frontend.counts.settled_from_record, 1);
            assert!(
                domain
                    .frontend
                    .frontend
                    .dispatcher()
                    .half_established()
                    .is_empty()
            );
        }

        /// A current read of `k` a collector sends on its link (task-d50).
        fn current_read(sequence: u64) -> Vec<u8> {
            let mut logical = LogicalRequest::new(
                NS,
                CanonicalOperation::Range(coord_types::logical_v1::RangeOp {
                    range: coord_types::logical_v1::KeyRange {
                        key: b"k".to_vec(),
                        range_end: None,
                    },
                    revision: None,
                    limit: 1,
                    keys_only: false,
                    count_only: false,
                }),
            );
            logical.canonicalize();
            coord_collector::wire::read_frame(&coord_collector::wire::ReadV1 {
                ballot: ballot(),
                request: RequestV1::new(retry_key(sequence), &logical, 0, 0).unwrap(),
            })
            .expect("a read")
        }

        /// A collector's submission, as its link carries it.
        fn submission(collector: &mut Collector, sequence: u64) -> Vec<u8> {
            let Submitted::FanOut(fan_out) = collector
                .submit(MonotonicMillis::ZERO, &admitted(sequence))
                .expect("submitted")
            else {
                panic!("not new work")
            };
            fan_out.frame.to_vec()
        }

        /// The loop never waits holding a frame (task-d115, lever 8; #256
        /// review), the rule lever 8's safety rests on: a frame held when
        /// the loop waits goes on its next pass, and with nothing arriving
        /// that pass waits on the loop's timers. With the idle hand-off
        /// taken out, every other test still passed, only slower.
        ///
        /// A collector in another process submits a command on its link.
        /// The loop takes it, its lone leader executes it, and the
        /// collector hears the release. The loop is polled by hand, and
        /// each time it waits, nothing is held.
        #[tokio::test(flavor = "multi_thread")]
        async fn the_loop_never_waits_holding_a_frame() {
            let (mut api, mut far, _, link) = collector_link().await;
            let (leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut domain = domain(leader, collector());
            // Sent before this thread holds anything back.
            far.send(
                coord_transport::Destination::Connection(link),
                DOMAIN,
                submission(&mut collector(), 1),
            )
            .expect("the collector's submission");
            let hold = coord_transport::WakeHold::new();
            let released = |heard: &[coord_types::wire_v1::Frame]| {
                heard
                    .iter()
                    .any(|f| coord_collector::wire::decode_release(f).is_ok())
            };
            let (_, waits) =
                serve_until(&mut domain, &mut api, &hold, hear_until(&mut far, released)).await;
            assert!(waits > 0, "the loop waited");
            assert!(domain.frontend.counts.returned > 0);
            assert!(domain.hand_offs.total() > 0, "{:?}", domain.hand_offs);
        }

        /// What the loop holds goes once its oldest has waited the bound,
        /// at the next pass's start, whatever else is waiting (task-d115,
        /// lever 8; #256 review): on a loop that never runs out of events
        /// it is the only release. With it taken out, every test still
        /// passed.
        ///
        /// A round's frames for a collector in another process are held
        /// past the bound before the loop's first pass starts. That pass
        /// hands them off as the bound's, and the collector hears them.
        #[tokio::test(flavor = "multi_thread")]
        async fn what_the_loop_holds_goes_at_its_bound() {
            let (mut api, mut far, accepted, _) = collector_link().await;
            let (mut leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut collector = collector();
            let frames = execute_from(
                &mut leader,
                &mut collector,
                1,
                Origin::Connection(accepted.0),
            );
            let provenance = leader.provenance();
            let mut domain = domain(leader, collector);
            let hold = coord_transport::WakeHold::new();
            domain.carry(
                &api,
                coord_daemon::Outbound {
                    frontend: frames.clone(),
                    ..Default::default()
                },
                provenance,
            );
            assert_eq!(domain.frontend.counts.returned, frames.len() as u64);
            let held = hold.held_since().expect("the round's frames are held");
            tokio::time::sleep(2 * super::super::HAND_OFF_WITHIN).await;
            assert_eq!(hold.held_since(), Some(held), "nothing let them go");
            let (mut heard, _) = serve_until(
                &mut domain,
                &mut api,
                &hold,
                hear_until(&mut far, |heard| heard.len() >= frames.len()),
            )
            .await;
            assert_eq!(domain.hand_offs.bound, 1, "{:?}", domain.hand_offs);
            let key = |f: &coord_types::wire_v1::Frame| (f.kind, f.version, f.payload.clone());
            let mut sent: Vec<_> = frames.iter().map(|bytes| frame(bytes)).collect();
            heard.sort_by_key(key);
            sent.sort_by_key(key);
            assert_eq!(heard, sent);
        }

        /// What the loop holds goes at its bound on a loop that never runs
        /// out of events (#265 review). There the idle hand-off never
        /// fires, and the bound is the only release. The test above holds
        /// the bound's count: with the bound taken out, that pass's idle
        /// hand-off still delivers. Here nothing else would until the loop
        /// ran dry.
        ///
        /// Fifteen collectors in other processes queue reads on their
        /// links, far more than the loop takes within the bound. A round's
        /// frames for another collector are held past the bound, and the
        /// loop runs. The collector
        /// hears every frame while reads are still waiting, and the loop
        /// never once ran out of events.
        #[tokio::test(flavor = "multi_thread")]
        async fn what_the_loop_holds_goes_at_its_bound_while_events_keep_arriving() {
            // A collector link keeps at most 64 requests in flight (its
            // lane's streams), so the reads come from fifteen collectors:
            // 960 in all, under the api plane's event queue (1,024 a lane),
            // so every one waits there before the loop starts.
            const SENDERS: u8 = 15;
            const READS: u64 = 64;
            let (mut api, mut links) = collector_links(1 + SENDERS).await;
            let (mut far, accepted, _) = links.remove(0);
            let (mut leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut collector = collector();
            let frames = execute_from(
                &mut leader,
                &mut collector,
                1,
                Origin::Connection(accepted.0),
            );
            let provenance = leader.provenance();
            let mut domain = domain(leader, collector);
            // Sent before this thread holds anything back.
            for (n, (sender, _, link)) in links.iter().enumerate() {
                for sequence in 0..READS {
                    sender
                        .send(
                            coord_transport::Destination::Connection(*link),
                            DOMAIN,
                            current_read(1_000 * (n as u64 + 1) + sequence),
                        )
                        .expect("a collector's read");
                }
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while !api.has_event() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the reads arrive");
            tokio::time::sleep(Duration::from_millis(300)).await;
            let hold = coord_transport::WakeHold::new();
            domain.carry(
                &api,
                coord_daemon::Outbound {
                    frontend: frames.clone(),
                    ..Default::default()
                },
                provenance,
            );
            let held = hold.held_since().expect("the round's frames are held");
            tokio::time::sleep(2 * super::super::HAND_OFF_WITHIN).await;
            assert_eq!(hold.held_since(), Some(held), "nothing let them go");
            let sent: Vec<_> = frames.iter().map(|bytes| frame(bytes)).collect();
            let clock = || {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs())
            };
            // The loop's future is not checked at each pending here: a loop
            // that never runs out of events yields only to tokio's budget,
            // and may hold work then, for at most the bound.
            let heard = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::select! {
                    biased;
                    heard = hear_until(&mut far, |heard| sent.iter().all(|f| heard.contains(f))) => heard,
                    () = domain.serve(&mut api, clock, &hold) => panic!("the loop stopped"),
                }
            })
            .await
            .expect("heard in time");
            assert!(
                api.has_event(),
                "the collector heard the frames only once the reads ran out"
            );
            assert_eq!(domain.hand_offs.idle, 0, "{:?}", domain.hand_offs);
            assert!(domain.hand_offs.bound > 0, "{:?}", domain.hand_offs);
            assert!(sent.iter().all(|f| heard.contains(f)));
        }

        /// Evidence routed out of the parked set reaches the collector it
        /// belongs to (#262 review). A voter holds evidence for a command
        /// whose submitter it does not know yet, and routes it once a
        /// submission names one, back on that collector's link with the
        /// rest of a round. Dropped there, or never handed off, it failed
        /// no test: a collector's re-offer is answered again.
        ///
        /// A command's frames, made for a collector in another process,
        /// are parked as if the voter had made them before its submission
        /// arrived. The loop's turn routes them, and the collector hears
        /// every one.
        #[tokio::test(flavor = "multi_thread")]
        async fn evidence_routed_out_of_the_parked_set_reaches_its_collector() {
            let (mut api, mut far, accepted, _) = collector_link().await;
            let (mut leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut collector = collector();
            let frames = execute_from(
                &mut leader,
                &mut collector,
                1,
                Origin::Connection(accepted.0),
            );
            let provenance = leader.provenance();
            let mut domain = domain(leader, collector);
            for bytes in &frames {
                let command = super::super::command_of_frame(&frame(bytes)).expect("a command's");
                domain.park(command, provenance, bytes);
            }
            assert_eq!(domain.frontend.counts.parked, frames.len() as u64);
            let hold = coord_transport::WakeHold::new();
            let (mut heard, _) = serve_until(
                &mut domain,
                &mut api,
                &hold,
                hear_until(&mut far, |heard| heard.len() >= frames.len()),
            )
            .await;
            assert!(domain.parked.is_empty());
            assert_eq!(domain.frontend.counts.returned, frames.len() as u64);
            let key = |f: &coord_types::wire_v1::Frame| (f.kind, f.version, f.payload.clone());
            let mut parked: Vec<_> = frames.iter().map(|bytes| frame(bytes)).collect();
            heard.sort_by_key(key);
            parked.sort_by_key(key);
            assert_eq!(heard, parked);
        }

        /// A current read a collector in another process sends this voter
        /// is answered on that collector's link (task-d50; #262 review).
        /// Dropped, it failed no test: a collector whose read goes
        /// unanswered sends it the ordered way.
        ///
        /// The leader has proposed nothing in its ballot, so it refuses
        /// the read at once. A refusal is an answer like any other: it
        /// takes the same way back as a served read, and the collector
        /// that hears it orders the read instead.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_collectors_read_is_answered_on_its_link() {
            let (mut api, mut far, _, link) = collector_link().await;
            let (leader, _handle) = held_leader(Duration::from_secs(3600));
            let mut domain = domain(leader, collector());
            far.send(
                coord_transport::Destination::Connection(link),
                DOMAIN,
                current_read(1),
            )
            .expect("the collector's read");
            let hold = coord_transport::WakeHold::new();
            let (heard, _) = serve_until(
                &mut domain,
                &mut api,
                &hold,
                hear_until(&mut far, |heard| !heard.is_empty()),
            )
            .await;
            let answer = coord_collector::wire::decode_read_answer(&heard[0]).expect("an answer");
            assert_eq!(answer.retry_key, retry_key(1));
            assert_eq!(
                answer.outcome,
                coord_collector::ReadOutcomeV1::Refused {
                    reason: coord_collector::wire::ReadRefusal::NothingProposed,
                }
            );
        }
    }
}
