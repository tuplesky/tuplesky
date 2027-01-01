//! The endpoint: TLS lifecycle, accept and connect, negotiation, lanes,
//! links with fair queues and budgets, stream readers and owned dispatch.

use std::cell::RefCell;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use coord_core::event::PeerProvenance;
use coord_types::ids::{ClusterId, DomainId, ReplicaId, ReplicaIncarnation};
use coord_types::wire_v1::{
    BoundedBytes, BoundedVec, CAPABILITY_FRESHNESS_PROGRESS, COLLECTOR_FRESHNESS_PROGRESS_VERSION,
    COLLECTOR_FRESHNESS_VERSION, COLLECTOR_READ_VERSION, COLLECTOR_SUBMIT_VERSIONS, CloseV1, Frame,
    HelloAckV1, HelloV1, KIND_COLLECTOR_FRESHNESS, KIND_COLLECTOR_READ, KIND_COLLECTOR_SUBMIT,
    KIND_SESSION_BIND, KIND_SESSION_BIND_ACK, KindRange, MAX_REASON_BYTES, MessageKind, MessageV1,
    PeerRole, SESSION_BIND_MAX_FRAME, SESSION_BIND_VERSION, decode,
};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{RecvStream, SendStream, VarInt};
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::{timeout, timeout_at};

use crate::arrive::{Arrivals, Windows};
use crate::budget::{Budget, BudgetError, BytesPermit, Opens, Resident};
use crate::config::{ALPN_API, ALPN_PEER, Class, Limits, LocalIdentity, TlsProfile};
use crate::frames::{
    Admit, CAPABILITY_FRAMES_PER_STREAM, ControlStream, FrameError, FrameStream,
    KIND_PEER_EVIDENCE, MAX_FRAMES_PER_STREAM, PEER_EVIDENCE_VERSION, read_admitted,
};
use crate::gate::{
    AddressPlace, AddressPlaces, BIND_REFUSED, BIND_UNAVAILABLE, BindCheck, BindGate,
};
use crate::identity::{BoundIdentity, IdentityBinder, role_class};
use crate::lane::{self, Lane, LaneLimits, lane_of_hello, role_lanes};
use crate::sched::{Datagrams, FairQueue, LaneStats, PeerTraffic, QueueError, Queued};

/// Identity of one connection at this endpoint (never reused).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnectionId(pub u64);

/// Close codes carried in `Close` frames and QUIC close reasons.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum CloseCode {
    /// Orderly close.
    Orderly = 0,
    /// The peer violated the framing or negotiation protocol.
    Protocol = 1,
    /// Negotiation rejected (origin, role, lane, version, identity).
    Rejected = 2,
    /// A deadline passed.
    Timeout = 3,
    /// This endpoint is shutting down.
    Shutdown = 4,
    /// The credential this connection was authenticated under reached
    /// its end, or the connection reached its age cap (task-58).
    Expired = 5,
}

/// Why a connection ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CloseReason {
    /// A frame or stream violated the protocol (redacted description).
    Malformed(String),
    /// Negotiation was rejected (redacted description).
    Rejected(String),
    /// A handshake or frame deadline passed.
    Timeout,
    /// The peer closed with a code.
    PeerClosed {
        /// Code the peer sent.
        code: u16,
    },
    /// This endpoint shut down.
    Shutdown,
    /// A newer connection took this lane's single slot.
    Replaced,
    /// The credential this connection was authenticated under reached
    /// its end, or the connection reached its age cap (task-58).
    ///
    /// Not a failure and not a refusal: the peer reconnects under
    /// whatever it holds now, and is admitted or not on that. What is
    /// deliberately impossible is carrying on without being asked
    /// again.
    Expired,
    /// The QUIC connection failed (redacted description).
    Transport(String),
}

impl CloseReason {
    const fn code(&self) -> CloseCode {
        match self {
            CloseReason::Malformed(_) => CloseCode::Protocol,
            CloseReason::Rejected(_) => CloseCode::Rejected,
            CloseReason::Timeout => CloseCode::Timeout,
            CloseReason::PeerClosed { .. } => CloseCode::Orderly,
            CloseReason::Shutdown => CloseCode::Shutdown,
            CloseReason::Replaced => CloseCode::Orderly,
            CloseReason::Expired => CloseCode::Expired,
            CloseReason::Transport(_) => CloseCode::Orderly,
        }
    }
}

/// What the runtime receives. There is deliberately no variant for
/// durability, learning or establishment: transport completion is never
/// any of them.
#[derive(Debug)]
pub enum TransportEvent {
    /// A connection completed negotiation.
    Connected {
        /// Connection.
        connection: ConnectionId,
        /// Class.
        class: Class,
        /// Lane.
        lane: Lane,
        /// Bound identity of the peer.
        identity: BoundIdentity,
        /// Remote address (diagnostic).
        remote: SocketAddr,
    },
    /// A complete peer frame arrived on a peer-class connection.
    PeerFrame {
        /// Connection.
        connection: ConnectionId,
        /// Lane it arrived on.
        lane: Lane,
        /// Provenance bound at negotiation.
        provenance: PeerProvenance,
        /// Frame kind.
        kind: u16,
        /// Schema version.
        version: u16,
        /// Payload.
        payload: Vec<u8>,
    },
    /// A unary request arrived on an API-class connection.
    ApiRequest {
        /// Connection.
        connection: ConnectionId,
        /// Lane it arrived on.
        lane: Lane,
        /// Bound identity of the requester.
        identity: BoundIdentity,
        /// The request frame.
        frame: Frame,
        /// Where the response goes.
        responder: Responder,
    },
    /// A frame the peer delivered on an API connection this side dialed
    /// (output addressed to this node, never a request to serve).
    ApiDelivery {
        /// Connection.
        connection: ConnectionId,
        /// Lane it arrived on.
        lane: Lane,
        /// Bound identity of the peer.
        identity: BoundIdentity,
        /// Provenance bound at negotiation, when the peer is a replica.
        ///
        /// A delivery is output addressed to this node, and when the
        /// node that addressed it is a voter, that is evidence: it is
        /// counted by voter identity, and a runtime given only the bytes
        /// would have no way to say whose they are. `None` for a peer
        /// that holds no replica identity -- a client's, which a caller
        /// of this kind never has.
        provenance: Option<PeerProvenance>,
        /// The delivered frame.
        frame: Frame,
    },
    /// A connection ended (after `Connected`, or instead of it).
    Closed {
        /// Connection.
        connection: ConnectionId,
        /// Lane, when negotiation had reached one.
        lane: Option<Lane>,
        /// Why.
        reason: CloseReason,
    },
}

impl TransportEvent {
    /// The lane whose queue delivers the event.
    const fn lane(&self) -> Lane {
        match self {
            TransportEvent::Connected { lane, .. }
            | TransportEvent::PeerFrame { lane, .. }
            | TransportEvent::ApiRequest { lane, .. }
            | TransportEvent::ApiDelivery { lane, .. } => *lane,
            TransportEvent::Closed { lane, .. } => match lane {
                Some(l) => *l,
                None => Lane::Control,
            },
        }
    }
}

/// The response half of a unary request stream.
pub struct Responder {
    send: SendStream,
    lane: Lane,
    link: Arc<Link>,
    node: Arc<Budget>,
    deadline: Duration,
    received: Instant,
    /// The connection this answers a first `Bind` for, while it has not
    /// bound (task-d122): a `BindAck` written here raises it to its lane.
    binding: BindHold,
}

/// A `BindAck` being written (task-d122; #334 review).
///
/// Until the acknowledgement is written whole, dropping this closes the
/// connection as [`Peer::close_unacknowledged`] does, whichever way
/// [`Responder::respond`] ends: an error returned, or its future dropped
/// while it waits for room or for the write.
struct Acknowledging {
    peer: Option<Arc<Peer>>,
}

impl Acknowledging {
    /// Raise the connection to its lane's limits, as the acknowledgement
    /// is about to be written.
    fn raise(&self) {
        if let Some(peer) = &self.peer {
            peer.mark_bound();
        }
    }

    /// The acknowledgement was written whole: the connection stays.
    fn written(mut self) {
        self.peer = None;
    }
}

impl Drop for Acknowledging {
    fn drop(&mut self) {
        if let Some(peer) = self.peer.take() {
            peer.close_unacknowledged();
        }
    }
}

/// A connection's first `Bind`, with the runtime (task-d122).
///
/// The runtime ends a bind one of three ways: a `BindAck`, which raises
/// the connection; a close, which frees its place; or by letting go of
/// the stream (an establishment that failed, an answer that is not an
/// acknowledgement). In the last case nothing else would ever free the
/// place, so this closes the connection as [`BIND_REFUSED`] unless it
/// closes first within `grace`: the runtime closes a refused binding
/// right after letting go of its stream, with the reason it chose.
struct BindHold {
    peer: Option<Arc<Peer>>,
    grace: Duration,
}

impl BindHold {
    const NONE: Self = Self {
        peer: None,
        grace: Duration::ZERO,
    };
}

impl Drop for BindHold {
    fn drop(&mut self) {
        let Some(peer) = self.peer.take() else {
            return;
        };
        if !peer.is_unbound() {
            return;
        }
        let grace = self.grace;
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            peer.refuse_unbound(CloseCode::Rejected, BIND_REFUSED);
            return;
        };
        handle.spawn(async move {
            tokio::select! {
                _ = peer.conn.closed() => {}
                () = tokio::time::sleep(grace) => {
                    if peer.is_unbound() {
                        peer.refuse_unbound(CloseCode::Rejected, BIND_REFUSED);
                    }
                }
            }
        });
    }
}

impl core::fmt::Debug for Responder {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Responder")
            .field("lane", &self.lane)
            .finish()
    }
}

impl Responder {
    /// When the request this answers was read off the stream whole: the
    /// start of the server's part of a caller's wait (task-d97).
    pub const fn received(&self) -> Instant {
        self.received
    }

    /// Write the complete response frame and finish the stream.
    ///
    /// A reply is traffic like any other: it is admitted under the
    /// destination and node budgets first, and the bytes stay counted
    /// against both until the peer acknowledges them, within the answer's
    /// one deadline. Writing straight to the stream would let concurrent
    /// unary requests, or many API connections, hand window after window
    /// to QUIC outside the caps this lane exists to enforce.
    ///
    /// The returned future owns the connection's first-bind obligations
    /// from the moment it is made, not from its first poll: an
    /// acknowledgement whose future is dropped before it ever runs closes
    /// the connection as unavailable, as one dropped while it waits does
    /// (#334 review).
    pub fn respond(
        mut self,
        frame: Vec<u8>,
    ) -> impl core::future::Future<Output = Result<(), SendError>> {
        // The runtime acknowledges a binding only once it holds one, so
        // the connection is bound once its acknowledgement is admitted
        // (task-d122). It is raised before the acknowledgement is written:
        // the caller opens its next stream once it reads it, and that
        // stream must find the lane's limits. It is raised only after the
        // budgets admit it, and one deadline covers the admission, the
        // write and the finish, so an acknowledgement waiting for room
        // ends within the frame deadline as any write does (#334 review).
        //
        // An acknowledgement that is not written whole (its admission, the
        // write or the finish fails, the deadline passes, the caller
        // stopped the stream, or this future is dropped while it waits)
        // closes the connection: the caller never read it, and the lane's
        // limits must not outlive it (#334 review; see [`Acknowledging`]).
        //
        // Any other answer to a first bind leaves the connection unbound,
        // and it is closed once the answer is written (see [`BindHold`]).
        //
        // The guard is chosen here, before the future exists, so that it
        // is in charge even if the future is never polled.
        let (acknowledging, unacknowledged) = match self.binding.peer.take() {
            Some(peer) if frame.get(4..6) == Some(&KIND_SESSION_BIND_ACK.to_be_bytes()[..]) => {
                (Some(Acknowledging { peer: Some(peer) }), None)
            }
            peer => (
                None,
                Some(BindHold {
                    peer,
                    grace: self.binding.grace,
                }),
            ),
        };
        self.write_response(frame, acknowledging, unacknowledged)
    }

    /// [`respond`]'s write, with the first-bind guard already chosen.
    ///
    /// One deadline covers the whole answer (#312 finding 2): waiting
    /// for room under the budgets, the write, the finish and the peer's
    /// acknowledgement of the bytes. Admission used to wait outside it,
    /// for as long as the budgets stayed full, so an answer's wait had no
    /// bound at all. A stream the peer stops, or a connection that
    /// closes, ends the wait for room at once.
    ///
    /// [`respond`]: Responder::respond
    async fn write_response(
        mut self,
        frame: Vec<u8>,
        acknowledging: Option<Acknowledging>,
        _unacknowledged: Option<BindHold>,
    ) -> Result<(), SendError> {
        let bytes = frame.len();
        let until = tokio::time::Instant::now() + self.deadline;
        let (dest, node) = self.cut_short(self.admit_by(bytes, until).await)?;
        if let Some(acknowledging) = &acknowledging {
            acknowledging.raise();
        }
        let written = timeout_at(until, async {
            self.send
                .write_all(&frame)
                .await
                .map_err(|e| SendError::Stream(e.to_string()))?;
            self.send
                .finish()
                .map_err(|e| SendError::Stream(e.to_string()))
        })
        .await
        .map_err(|_| SendError::Timeout)
        .and_then(|written| written);
        // Reset before the budgets are given back, so that QUIC stops
        // sending the part already written.
        self.cut_short(written)?;
        if let Some(acknowledging) = acknowledging {
            acknowledging.written();
        }
        // The bytes stay counted until the peer acknowledges them, and
        // no later than the deadline: an answer still unacknowledged
        // then is reset, so QUIC stops sending it and it is no longer in
        // flight. A caller that leaves its answers unacknowledged holds
        // the budgets for one deadline, not for as long as its connection
        // lasts.
        let mut send = self.send;
        let stopped = send.stopped();
        tokio::spawn(async move {
            if timeout_at(until, stopped).await.is_err() {
                let _ = send.reset(VarInt::from_u32(0));
            }
            drop((dest, node));
        });
        Ok(())
    }

    /// Write one frame and leave the stream open.
    ///
    /// A watch is not a request with a long answer: the caller opens one
    /// stream and the frontend writes events, progress and finally a
    /// close onto it over the life of the subscription. [`respond`] ends
    /// the stream, so it can serve only the unary shape; this is the same
    /// admission for a stream that continues.
    ///
    /// The difference is what the admitted bytes are held against. A
    /// unary reply keeps its budget until the peer acknowledges it, which
    /// bounds what one process can have in flight. A watch stream is
    /// alive for as long as the subscription, so holding each frame's
    /// budget until the stream ends would let one slow consumer consume
    /// the lane's whole allowance and never return it. Here the budget is
    /// held until the write completes, which is itself bounded: the write
    /// does not complete until QUIC's flow control has room, so a
    /// consumer that stops reading blocks this frame rather than
    /// accumulating more.
    ///
    /// [`respond`]: Responder::respond
    pub async fn push(&mut self, frame: &[u8]) -> Result<(), SendError> {
        // One deadline for the frame's admission and its write (#312
        // finding 2): a frame waiting for room under budgets other
        // streams hold is waiting as surely as one waiting on the
        // consumer's flow control, and it is bounded the same way.
        let until = tokio::time::Instant::now() + self.deadline;
        let held = self.cut_short(self.admit_by(frame.len(), until).await)?;
        let written = timeout_at(until, self.send.write_all(frame))
            .await
            .map_err(|_| SendError::Timeout)
            .and_then(|written| written.map_err(|e| SendError::Stream(e.to_string())));
        // Reset before the budget is given back, so that QUIC stops
        // sending the part already written.
        let written = self.cut_short(written);
        drop(held);
        written
    }

    /// `result`, having reset the stream if it failed (#401 review).
    ///
    /// A frame that failed was not written whole, or not at all, and
    /// nothing more goes on its stream. quinn finishes a send stream that
    /// is dropped without a reset, so a stream left as it is would end
    /// cleanly after whatever part of the frame QUIC already took: the
    /// peer would read a truncated frame and a normal end, and QUIC would
    /// go on sending that part after the budgets were given back. A reset
    /// stops it, and the peer reads a failure.
    fn cut_short<T>(&mut self, result: Result<T, SendError>) -> Result<T, SendError> {
        if result.is_err() {
            let _ = self.send.reset(VarInt::from_u32(0));
        }
        result
    }

    /// End the stream, having written what there was to write.
    ///
    /// A stream whose frame failed is reset, which a peer reads as a
    /// failure rather than the orderly end of a subscription. One that is
    /// dropped with neither is finished by quinn.
    pub fn finish(mut self) -> Result<(), SendError> {
        self.send
            .finish()
            .map_err(|e| SendError::Stream(e.to_string()))
    }

    /// Ends when the peer stops the stream: nobody reads what would be
    /// written on it from then on. A subscription that has nothing to
    /// write learns of that only here. The connection closing doesn't end
    /// it, since [`TransportEvent::Closed`] says that for all its streams.
    pub async fn stopped(&self) {
        if self.send.stopped().await.is_err() {
            std::future::pending().await
        }
    }

    /// [`Responder::admit`] by `until`, or not at all (#312 finding 2).
    ///
    /// The deadline passing ends the wait for room, and so does the peer
    /// stopping the stream or the connection closing: nothing written
    /// after either would be read, so waiting on would only hold a place
    /// in the budgets' queues that another stream could use.
    async fn admit_by(
        &self,
        bytes: usize,
        until: tokio::time::Instant,
    ) -> Result<(crate::budget::BytesPermit, crate::budget::BytesPermit), SendError> {
        let stopped = self.send.stopped();
        tokio::select! {
            biased;
            admitted = timeout_at(until, self.admit(bytes)) => {
                admitted.map_err(|_| SendError::Timeout)?
            }
            _ = stopped => Err(SendError::Stream(
                "stopped by the peer, or its connection closed, while it waited for room".into(),
            )),
        }
    }

    /// Admit `bytes` under the destination and node budgets.
    async fn admit(
        &self,
        bytes: usize,
    ) -> Result<(crate::budget::BytesPermit, crate::budget::BytesPermit), SendError> {
        for budget in [&self.link.budget, self.node.as_ref()] {
            if let Err(BudgetError::TooLarge { bytes, limit }) = budget.check(self.lane, bytes) {
                return Err(SendError::TooLarge { bytes, limit });
            }
        }
        let dest = self
            .link
            .budget
            .acquire(self.lane, bytes)
            .await
            .map_err(|_| SendError::NotConnected)?;
        let node = self
            .node
            .acquire(self.lane, bytes)
            .await
            .map_err(|_| SendError::NotConnected)?;
        Ok((dest, node))
    }
}

/// Where a frame goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Destination {
    /// A replica's lane (peer roles bound with replica and incarnation).
    Replica {
        /// Replica.
        replica: ReplicaId,
        /// Incarnation.
        incarnation: ReplicaIncarnation,
        /// Lane.
        lane: Lane,
    },
    /// A specific negotiated connection (API-class peers).
    Connection(ConnectionId),
}

/// Why a caller did not get an answer.
///
/// None of these says a command did not happen. The invocation keeps
/// its identity and stays resolvable by it; what failed is this
/// attempt to hear about it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestError {
    /// No such connection.
    NotConnected,
    /// The connection is not one a question may be asked on: a peer
    /// link, or one this side accepted rather than dialed.
    NotAQuestionToAsk,
    /// The request itself was not admitted.
    Send(SendError),
    /// No answer within the deadline, which bounds the request from
    /// admission to answer. The outcome is unknown, not failed. (A
    /// request the deadline caught before it was admitted was never
    /// written, and is `Send(SendError::Timeout)` instead.)
    Timeout,
    /// The answer is not one well-formed frame within its class limit.
    Malformed(String),
    /// The stream failed.
    Stream(String),
}

/// What a question holds of its destination's and the node's budgets, and
/// of its destination's opens, until it is dropped.
struct Admitted {
    _dest: crate::budget::BytesPermit,
    _node: crate::budget::BytesPermit,
    _open: tokio::sync::OwnedSemaphorePermit,
}

/// The error of a question whose answer could not be read.
fn answer_error(e: FrameError) -> RequestError {
    match e {
        FrameError::Timeout => RequestError::Timeout,
        FrameError::Wire(e) => RequestError::Malformed(format!("{e:?}")),
        e => RequestError::Stream(format!("{e:?}")),
    }
}

/// The frames that answer one question for as long as the node has any
/// ([`Transport::subscribe`]).
pub struct Subscription {
    frames: tokio::sync::mpsc::Receiver<Result<Frame, FrameError>>,
    reader: tokio::task::AbortHandle,
}

impl Subscription {
    /// The next frame, or `None` once the node has ended the stream.
    ///
    /// [`RequestError::Timeout`] says only that no whole frame came within
    /// `wait`, and nothing is lost by it. After any other error the stream
    /// is over.
    pub async fn next(&mut self, wait: Duration) -> Result<Option<Frame>, RequestError> {
        timeout(wait, self.frames.recv())
            .await
            .map_err(|_| RequestError::Timeout)?
            .transpose()
            .map_err(answer_error)
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

/// Read a subscription's stream to its end, frame by frame, into `frames`.
///
/// It reads on its own, whether or not the caller asks for the next frame:
/// bytes left unread would fill the window that the connection's other
/// answers arrive on (task-d171). So each frame takes its turn as it
/// arrives, under the frame deadline, and no receive budget, as an answer
/// does. A caller that is behind holds one whole frame in the channel and
/// one here, and the window is widened for what its stream holds beyond.
async fn read_subscription(
    peer: Arc<Peer>,
    recv: RecvStream,
    frame_timeout: Duration,
    frames: tokio::sync::mpsc::Sender<Result<Frame, FrameError>>,
) {
    let mut stream = FrameStream::new(recv, &peer.arrivals, None);
    loop {
        let read = async {
            // The next frame may be long in coming.
            if !stream.begun().await? {
                return Ok(None);
            }
            stream.next_frame(frame_timeout).await
        };
        let (next, last) = match read.await {
            Ok(Some((frame, _))) => (Ok(frame), false),
            Ok(None) => return,
            // To the caller a timeout would say that more can come.
            Err(FrameError::Timeout) => (
                Err(FrameError::Stream("a frame did not arrive in time".into())),
                true,
            ),
            Err(e) => (Err(e), true),
        };
        let sent = match frames.try_send(next) {
            Ok(()) => true,
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => false,
            Err(tokio::sync::mpsc::error::TrySendError::Full(next)) => {
                match peer.arrivals.wait(usize::MAX) {
                    Ok(_waits) => frames.send(next).await.is_ok(),
                    Err(crate::arrive::NoRoom) => {
                        let _ = frames.send(Err(FrameError::NoRoom)).await;
                        false
                    }
                }
            }
        };
        if last || !sent {
            return;
        }
    }
}

impl core::fmt::Display for RequestError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            RequestError::NotConnected => f.write_str("no such connection"),
            RequestError::NotAQuestionToAsk => {
                f.write_str("this connection is not one a question may be asked on")
            }
            RequestError::Send(e) => write!(f, "the request was not admitted: {e:?}"),
            RequestError::Timeout => f.write_str("no answer within the deadline"),
            RequestError::Malformed(e) => write!(f, "the answer is not a frame: {e}"),
            RequestError::Stream(e) => write!(f, "the stream failed: {e}"),
        }
    }
}

impl core::error::Error for RequestError {}

/// Why a frame was not admitted to the transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendError {
    /// No negotiated connection for that destination.
    NotConnected,
    /// The frame can never fit the lane's share of the destination budget.
    TooLarge {
        /// Frame bytes.
        bytes: usize,
        /// Bytes the lane may hold at most.
        limit: usize,
    },
    /// The destination's queue for this group and lane is at its depth,
    /// or the bytes queued for the destination or the node are at their
    /// budget ([`crate::BudgetLimits::queued_bytes`]).
    QueueFull {
        /// Lane.
        lane: Lane,
    },
    /// Too many groups have frames queued on this lane.
    TooManyGroups {
        /// Lane.
        lane: Lane,
    },
    /// The stream could not be opened within the deadline.
    Timeout,
    /// The stream failed (redacted description).
    Stream(String),
}

impl SendError {
    /// Whether the same frame may be admitted later as it stands: the
    /// lane's queue was full, which drains. A frame with no connection
    /// or too large for the lane never will be.
    pub const fn passes(&self) -> bool {
        matches!(self, Self::QueueFull { .. } | Self::TooManyGroups { .. })
    }
}

/// A frame [`Transport::offer_many`] did not admit, handed back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused {
    /// Why it was not admitted.
    pub error: SendError,
    /// The frame, as it was offered.
    pub frame: Vec<u8>,
}

/// Why the endpoint could not be built or a connection could not be made.
#[derive(Debug)]
pub enum TransportError {
    /// TLS configuration failed (redacted description).
    Tls(String),
    /// Socket failure.
    Io(std::io::Error),
    /// Connection failed (redacted description).
    Connect(String),
    /// Negotiation with the remote failed.
    Rejected(CloseReason),
    /// The dialing role may not open that lane.
    LaneNotAdmitted(Lane),
    /// The receive windows allowed
    /// ([`BudgetLimits::window_bytes`](crate::BudgetLimits::window_bytes))
    /// do not give every connection allowed
    /// ([`Limits::max_connections`]) its least one of 64 KiB (task-d171).
    WindowsTooSmall {
        /// What is allowed.
        bytes: u64,
        /// For how many connections.
        connections: usize,
    },
    /// The credential this endpoint would present has reached its end.
    /// Nothing is dialled under it: a handshake under an expired leaf is
    /// one the far end should refuse, and one it did not would be
    /// serving on a credential nobody vouches for any more.
    CredentialExpired,
    /// The address serves the other plane: its listener negotiated none
    /// of the application protocols this dial offered (TLS alert
    /// `no_application_protocol`). A node lists both of its listeners'
    /// addresses without saying which is which, so this is how a dial
    /// learns an address is not the one it wants, and says nothing about
    /// whether the node can be reached (task-d16).
    WrongPlane,
}

/// The TLS alert a listener sends when it serves none of the offered
/// application protocols (RFC 7301).
const NO_APPLICATION_PROTOCOL: u8 = 120;

impl From<std::io::Error> for TransportError {
    fn from(e: std::io::Error) -> Self {
        TransportError::Io(e)
    }
}

struct Peer {
    id: ConnectionId,
    conn: quinn::Connection,
    class: Class,
    lane: Lane,
    identity: BoundIdentity,
    close_reason: Mutex<Option<CloseReason>>,
    /// Whether this side accepted the connection. An accepted API
    /// connection carries client requests inward; a dialed one carries
    /// this node's output outward and receives the peer's replies.
    accepted: bool,
    /// Frames held between the stream and the lane's event queue. When
    /// the consumer stalls, the readers hold their permits and no further
    /// stream is accepted: QUIC flow control then backs the sender up
    /// instead of this side buffering without limit.
    readers: Arc<Semaphore>,
    /// The turns of the frames arriving here, and the connection's window
    /// (task-d171).
    arrivals: Arrivals,
    /// Whether a stream on this connection may carry several peer
    /// frames: a peer-plane connection whose two ends granted
    /// [`CAPABILITY_FRAMES_PER_STREAM`] (task-d61). Both ends read it
    /// from the same negotiated set, so the sender batches exactly where
    /// the receiver reads a batch.
    batched: bool,
    /// While an API connection without a client certificate has not bound
    /// (task-d122): its place under [`Limits::max_unbound`], and the
    /// limits of the lane its `BindAck` raises it to.
    unbound: Mutex<Option<Unbound>>,
    /// Woken when the connection binds.
    bound: Notify,
}

/// An event waiting for the runtime, with the receive budget its frame
/// holds until the runtime takes it (#312 finding 5): a frame read whole
/// is still resident while it waits in a lane's queue, so the budget, and
/// not only the queue's depth, bounds what the queues hold.
struct Emitted {
    event: TransportEvent,
    _held: Option<BytesPermit>,
}

/// What an API connection without a certificate holds until it binds.
struct Unbound {
    _place: Place,
    lane: LaneLimits,
}

/// A place under [`Limits::max_unbound`], and one of its address's under
/// [`Limits::max_unbound_per_address`] (task-d122, #390).
struct Place {
    _cap: OwnedSemaphorePermit,
    _address: AddressPlace,
}

impl Peer {
    fn new(
        id: ConnectionId,
        conn: quinn::Connection,
        class: Class,
        lane: Lane,
        identity: BoundIdentity,
        accepted: bool,
        shared: &Shared,
    ) -> Arc<Peer> {
        let limits = &shared.limits.lanes[lane.index()];
        // What the handshake gave the connection: a dialed one its
        // lane's windows, an accepted one the least it may have.
        let at_first = if accepted {
            accepted_limits(&shared.limits)
        } else {
            *limits
        };
        let arrivals = Arrivals::new(
            id.0,
            conn.clone(),
            at_first.receive_window,
            at_first.stream_receive_window,
            shared.windows.clone(),
        );
        let readers = match class {
            Class::Peer => limits.max_uni_streams,
            Class::Api => limits.max_bidi_streams,
        };
        Arc::new(Peer {
            id,
            conn,
            class,
            lane,
            close_reason: Mutex::new(None),
            accepted,
            readers: Arc::new(Semaphore::new(readers.max(1) as usize)),
            arrivals,
            batched: class == Class::Peer
                && identity
                    .capabilities
                    .contains(&CAPABILITY_FRAMES_PER_STREAM),
            identity,
            unbound: Mutex::new(None),
            bound: Notify::new(),
        })
    }

    /// Hold a connection without a certificate unbound (task-d122): at
    /// its `place` under the unbound cap, and at the floor until its
    /// `BindAck` raises it to `lane`.
    fn hold_unbound(&self, place: Place, lane: LaneLimits) {
        *self.unbound.lock().unwrap() = Some(Unbound {
            _place: place,
            lane,
        });
    }

    fn is_unbound(&self) -> bool {
        self.unbound.lock().unwrap().is_some()
    }

    /// Raise a connection that has just bound to its lane's limits, and
    /// free its place under the unbound cap (task-d122).
    fn mark_bound(&self) {
        let Some(unbound) = self.unbound.lock().unwrap().take() else {
            return;
        };
        lane::apply_to_connection(&self.conn, &unbound.lane);
        if self.lane != Lane::Watch {
            self.arrivals.promote(unbound.lane.receive_window);
        }
        drop(unbound);
        self.bound.notify_one();
    }

    /// Close a connection whose `BindAck` was not written whole
    /// (task-d122; #334 review). Once admitted, it was raised to its lane
    /// before the write, so that the caller's next stream finds the lane's
    /// limits. The caller never read the acknowledgement, so the connection
    /// must not stay open at those limits; one that ended before it was
    /// raised still holds its place under the unbound cap, which this
    /// frees. Its token passed, so the reason is the one a client keeps its
    /// token under and binds again.
    fn close_unacknowledged(&self) {
        self.refuse_unbound(CloseCode::Rejected, BIND_UNAVAILABLE);
    }

    /// Close a connection that has not bound, freeing its place at once
    /// (task-d122). `reason` crosses the wire and is one of the fixed
    /// strings, or empty.
    fn refuse_unbound(&self, code: CloseCode, reason: &str) {
        self.unbound.lock().unwrap().take();
        self.conn
            .close(VarInt::from_u32(code as u32), reason.as_bytes());
    }
}

/// Link key: a replica for peer roles, the connection otherwise.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum LinkKey {
    Replica(ReplicaId, ReplicaIncarnation),
    Connection(ConnectionId),
}

struct LaneState {
    peer: Option<Arc<Peer>>,
    queue: FairQueue,
    stats: LaneStats,
}

/// [`PeerTraffic`]'s counters, kept beside the links rather than in each
/// lane's [`LaneStats`] so that a total over the node does not take every
/// link's lock (task-d62).
#[derive(Default)]
struct Traffic {
    sent_frames: AtomicU64,
    sent_bytes: AtomicU64,
    sent_streams: AtomicU64,
    sent_lost: AtomicU64,
    sent_lost_streams: AtomicU64,
    received_frames: AtomicU64,
    received_bytes: AtomicU64,
    received_streams: AtomicU64,
    refused_voter_names: AtomicU64,
    retries: AtomicU64,
    refused_per_address: AtomicU64,
    refused_no_room: AtomicU64,
    /// QUIC's own counts of the connections already closed (task-d61,
    /// task-d70); those still open are read from the connections
    /// themselves.
    ///
    /// Taken before the connection table, by a reading and by a
    /// connection leaving it alike, so a connection is counted once: as
    /// open or as closed, never both and never neither.
    closed: Mutex<Closed>,
}

/// [`Quic`] counts of closed connections, per class.
#[derive(Clone, Copy, Debug, Default)]
struct Closed {
    peer: Quic,
    api: Quic,
}

/// What QUIC itself sent and received on one class of connections:
/// datagrams, the system calls that sent them, and ACK frames.
#[derive(Clone, Copy, Debug, Default)]
struct Quic {
    datagrams_sent: u64,
    datagrams_received: u64,
    send_calls: u64,
    acks_sent: u64,
    acks_received: u64,
}

impl From<Quic> for Datagrams {
    fn from(quic: Quic) -> Self {
        Datagrams {
            datagrams_sent: quic.datagrams_sent,
            datagrams_received: quic.datagrams_received,
            send_calls: quic.send_calls,
            acks_sent: quic.acks_sent,
            acks_received: quic.acks_received,
        }
    }
}

impl Quic {
    fn add(&mut self, conn: &quinn::Connection) {
        let stats = conn.stats();
        self.datagrams_sent += stats.udp_tx.datagrams;
        self.datagrams_received += stats.udp_rx.datagrams;
        self.send_calls += stats.udp_tx.ios;
        self.acks_sent += stats.frame_tx.acks;
        self.acks_received += stats.frame_rx.acks;
    }
}

impl Traffic {
    fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    fn read(&self, peers: &Mutex<HashMap<ConnectionId, Arc<Peer>>>) -> PeerTraffic {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let closed = self.closed.lock().unwrap();
        let (mut quic, mut api) = (closed.peer, closed.api);
        for peer in peers.lock().unwrap().values() {
            match peer.class {
                Class::Peer => quic.add(&peer.conn),
                Class::Api => api.add(&peer.conn),
            }
        }
        drop(closed);
        PeerTraffic {
            api: api.into(),
            datagrams_sent: quic.datagrams_sent,
            datagrams_received: quic.datagrams_received,
            send_calls: quic.send_calls,
            acks_sent: quic.acks_sent,
            acks_received: quic.acks_received,
            sent_frames: load(&self.sent_frames),
            sent_bytes: load(&self.sent_bytes),
            sent_streams: load(&self.sent_streams),
            sent_lost: load(&self.sent_lost),
            sent_lost_streams: load(&self.sent_lost_streams),
            received_frames: load(&self.received_frames),
            received_bytes: load(&self.received_bytes),
            received_streams: load(&self.received_streams),
            refused_voter_names: load(&self.refused_voter_names),
            retries: load(&self.retries),
            refused_per_address: load(&self.refused_per_address),
            refused_no_room: load(&self.refused_no_room),
        }
    }
}

/// What a [`Transport`] carried, read apart from it
/// ([`Transport::traffic_reader`]).
#[derive(Clone)]
pub struct TrafficReader {
    shared: Arc<Shared>,
}

impl TrafficReader {
    /// The same as [`Transport::peer_traffic`].
    pub fn read(&self) -> PeerTraffic {
        self.shared.read_traffic()
    }

    /// The same as [`Transport::path_readings`].
    pub fn path_readings(&self) -> Vec<PathReading> {
        self.shared.path_readings()
    }
}

/// One open connection's path as QUIC estimates it (the lead's item 2 on
/// #185, after the +loss1 reading): whether a link is held back by its
/// congestion window, and by how much loss.
///
/// Read for every connection to a voter, an observer or a learner, on
/// either plane, and for every api connection of a collector
/// ([`PeerRole::may_submit_for_clients`]); not for a client's, which are
/// as many as the callers. Each lane is a connection of its own, so a
/// link reads as one of these a lane. The counts are cumulative over the
/// connection's life and start again with a new connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathReading {
    /// The plane the connection is on.
    pub class: Class,
    /// Its lane.
    pub lane: Lane,
    /// The role bound to the other end.
    pub role: PeerRole,
    /// The replica at the other end, where the binding names one: a peer
    /// role on either plane, or a voter this side dialed on the api
    /// plane. A collector's connection this side accepted names none.
    pub replica: Option<ReplicaId>,
    /// The connection, for the reading that names no replica.
    pub connection: ConnectionId,
    /// Whether this side accepted it.
    pub accepted: bool,
    /// The smoothed round trip.
    pub rtt: Duration,
    /// The least raw round-trip sample over the connection's life, the
    /// peer's ACK delay not taken out (quinn's `RttEstimator::min`). It
    /// never expires: a sample from before a path's delay changed stays.
    pub min_rtt: Duration,
    /// The congestion window, in bytes.
    pub cwnd: u64,
    /// Congestion events: each a cut of the window.
    pub congestion_events: u64,
    /// Packets this side sent and judged lost.
    pub lost_packets: u64,
    /// Their bytes.
    pub lost_bytes: u64,
    /// Packets this side sent.
    pub sent_packets: u64,
}

impl PathReading {
    fn of(peer: &Peer) -> Self {
        let path = peer.conn.stats().path;
        PathReading {
            class: peer.class,
            lane: peer.lane,
            role: peer.identity.role,
            replica: peer.identity.replica,
            connection: peer.id,
            accepted: peer.accepted,
            rtt: path.rtt,
            min_rtt: path.min_rtt,
            cwnd: path.cwnd,
            congestion_events: path.congestion_events,
            lost_packets: path.lost_packets,
            lost_bytes: path.lost_bytes,
            sent_packets: path.sent_packets,
        }
    }

    /// Whether a connection is read: not a client's.
    fn reads(peer: &Peer) -> bool {
        peer.identity.replica.is_some() || peer.identity.role.may_submit_for_clients()
    }
}

/// Everything shared by the lanes to one destination.
struct Link {
    budget: Budget,
    /// Bytes of frames queued for this destination and not yet in flight
    /// (#312 finding 5; [`BudgetLimits::queued_bytes`]).
    ///
    /// [`BudgetLimits::queued_bytes`]: crate::BudgetLimits::queued_bytes
    queued: Budget,
    opens: Opens,
    lanes: [Mutex<LaneState>; 4],
    notify: [Notify; 4],
}

impl Link {
    fn new(limits: &Limits) -> Self {
        let lane_state = |l: &LaneLimits| {
            Mutex::new(LaneState {
                peer: None,
                queue: FairQueue::new(l.queue_depth, l.max_groups),
                stats: LaneStats::default(),
            })
        };
        Link {
            budget: Budget::new(
                limits.budget.destination_bytes,
                limits.budget.control_reserve,
            ),
            queued: Budget::new(limits.budget.queued_bytes, limits.budget.control_reserve),
            opens: Opens::new(limits.budget.max_opens),
            lanes: [
                lane_state(&limits.lanes[0]),
                lane_state(&limits.lanes[1]),
                lane_state(&limits.lanes[2]),
                lane_state(&limits.lanes[3]),
            ],
            notify: [Notify::new(), Notify::new(), Notify::new(), Notify::new()],
        }
    }
}

/// The lane senders' wake-ups a thread is holding back, and since when
/// (see [`WakeHold`]).
struct Held {
    /// How many [`WakeHold`]s this thread has open: it holds while any is.
    holds: u32,
    /// When the first wake-up held since the last release was held.
    since: Option<Instant>,
    /// Each lane whose sender is owed a wake-up, once however many frames
    /// were queued for it.
    lanes: Vec<(Arc<Link>, usize)>,
}

thread_local! {
    static HELD: RefCell<Held> = const {
        RefCell::new(Held {
            holds: 0,
            since: None,
            lanes: Vec::new(),
        })
    };
}

/// Holds back, on the thread that made it, the wake-ups of the lane
/// senders its sends queue frames for, until [`WakeHold::release`]
/// (task-d115, lever 8).
///
/// A domain loop queues frames all through a turn, and every send woke
/// its lane's sender at once. On a runtime with one worker, each was a
/// wake-up of that worker whenever it had parked between two sends: the
/// audit counted ten a turn at a leader, where one would carry the
/// turn's frames. Under a hold a send is what it was -- the frame is
/// admitted, queued or refused, and its result returned at once -- and
/// only the wake-up waits for the thread to say its batch is done. A
/// sender already awake finds the frames anyway: it drains its queue.
///
/// The thread releases at the points it chooses, and dropping the hold
/// releases what it still holds. Other threads are untouched: a hold is
/// the thread's own, and is neither `Send` nor `Sync`.
pub struct WakeHold {
    _thread: PhantomData<*const ()>,
}

impl WakeHold {
    /// Start holding this thread's lane wake-ups back. Holds nest: the
    /// thread holds until the last is dropped.
    #[must_use]
    pub fn new() -> Self {
        HELD.with(|held| held.borrow_mut().holds += 1);
        WakeHold {
            _thread: PhantomData,
        }
    }

    /// When the oldest wake-up held since the last release was held, or
    /// `None` when nothing is held.
    pub fn held_since(&self) -> Option<Instant> {
        HELD.with(|held| held.borrow().since)
    }

    /// Wake each lane sender held since the last release, once, and go on
    /// holding. Returns how many were woken.
    pub fn release(&self) -> usize {
        release_held()
    }

    /// [`WakeHold::release`] for code that has no hold at hand. A hold is
    /// the thread's, not the value's, so this releases what the calling
    /// thread holds, and is a no-op on a thread that holds nothing.
    pub fn release_this_thread() -> usize {
        release_held()
    }
}

impl Default for WakeHold {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for WakeHold {
    fn drop(&mut self) {
        release_held();
        HELD.with(|held| held.borrow_mut().holds -= 1);
    }
}

fn release_held() -> usize {
    let lanes = HELD.with(|held| {
        let mut held = held.borrow_mut();
        held.since = None;
        std::mem::take(&mut held.lanes)
    });
    for (link, lane) in &lanes {
        link.notify[*lane].notify_one();
    }
    lanes.len()
}

/// Wake `lane`'s sender on `link`, or owe it the wake-up where this
/// thread holds them back (see [`WakeHold`]).
fn wake(link: &Arc<Link>, lane: usize) {
    let held = HELD.with(|held| {
        let mut held = held.borrow_mut();
        if held.holds == 0 {
            return false;
        }
        if !held
            .lanes
            .iter()
            .any(|(l, i)| *i == lane && Arc::ptr_eq(l, link))
        {
            held.lanes.push((link.clone(), lane));
        }
        held.since.get_or_insert_with(Instant::now);
        true
    });
    if !held {
        link.notify[lane].notify_one();
    }
}

struct Shared {
    cluster: ClusterId,
    domain: DomainId,
    /// This node's own replica identity, where it has one. Used for one
    /// decision only: see [`Shared::survivor`].
    replica: Option<ReplicaId>,
    capabilities: Vec<u16>,
    limits: Limits,
    binder: Arc<dyn IdentityBinder>,
    events: [mpsc::Sender<Emitted>; 4],
    peers: Mutex<HashMap<ConnectionId, Arc<Peer>>>,
    links: Mutex<HashMap<LinkKey, Arc<Link>>>,
    node_budget: Arc<Budget>,
    /// The connections' shares of the node's receive windows (task-d171;
    /// [`crate::BudgetLimits::window_bytes`]).
    windows: Arc<Windows>,
    /// Bytes of requests and peer frames that arrived whole (task-d171),
    /// held until the runtime takes the event that carries the frame
    /// (task-d26, #312 finding 5).
    receive_budget: Budget,
    /// Bytes of frames queued across every destination and not yet in
    /// flight (#312 finding 5).
    node_queued: Budget,
    next: AtomicU64,
    /// What went between this node and its peers (task-d62).
    traffic: Traffic,
    accept_permits: Arc<Semaphore>,
    /// Places for API connections without a certificate that have not
    /// bound (task-d122; [`Limits::max_unbound`]).
    unbound: Arc<Semaphore>,
    /// The places under `unbound` each address holds (#390;
    /// [`Limits::max_unbound_per_address`]).
    address_places: AddressPlaces,
    /// The check a first bind passes before the runtime sees it
    /// (task-d122; [`Transport::set_bind_gate`]).
    gate: std::sync::RwLock<Option<Arc<dyn BindGate>>>,
    /// Until when this node takes binds, in milliseconds after `epoch`:
    /// `u64::MAX` before the runtime says, 0 when it takes none
    /// ([`Transport::publish_fresh_until`]).
    fresh_until: AtomicU64,
    epoch: Instant,
    /// What this endpoint presents, and what it needs in order to present
    /// another leaf later (task-d02; see [`Transport::set_identity`]).
    tls: Mutex<Tls>,
}

/// The TLS material an endpoint builds its configurations from.
///
/// Kept so a renewed leaf can be put into service without rebuilding the
/// endpoint. The roots and the plane this endpoint serves do not change
/// with a renewal; the client configurations do, and they are read here
/// at every dial rather than copied into each [`Dialer`], so a dialer
/// taken before a renewal presents the renewed leaf on its next dial.
struct Tls {
    provider: Arc<rustls::crypto::CryptoProvider>,
    roots: Arc<rustls::RootCertStore>,
    serves: Option<Class>,
    /// The client configurations, `[api, peer]`.
    client: [Arc<QuicClientConfig>; 2],
    /// The api-class client configuration of a separate collector
    /// credential, where the process has one. A renewal of the node's
    /// leaf does not touch it: it is another principal's credential.
    collector: Option<Arc<QuicClientConfig>>,
    /// When the node's own leaf ends, in unix seconds, as the binder
    /// reads it; `u64::MAX` where the binder does not answer. Every
    /// handshake this endpoint accepts presents that leaf, and so does
    /// every dial except an api-class one under the collector's.
    node_until: u64,
    /// The same for the collector credential, where there is one.
    collector_until: u64,
}

impl Shared {
    fn read_traffic(&self) -> PeerTraffic {
        self.traffic.read(&self.peers)
    }

    fn path_readings(&self) -> Vec<PathReading> {
        let mut readings: Vec<PathReading> = self
            .peers
            .lock()
            .unwrap()
            .values()
            .filter(|peer| PathReading::reads(peer))
            .map(|peer| PathReading::of(peer))
            .collect();
        readings.sort_by_key(|r| (r.class == Class::Api, r.replica, r.connection, r.lane));
        readings
    }

    /// The client configuration a dial of `class` presents now, and when
    /// the credential in it ends.
    fn client_tls(&self, class: Class) -> (Arc<QuicClientConfig>, u64) {
        let tls = self.tls.lock().unwrap();
        match class {
            Class::Api if tls.collector.is_some() => (tls.client[0].clone(), tls.collector_until),
            Class::Api => (tls.client[0].clone(), tls.node_until),
            Class::Peer => (tls.client[1].clone(), tls.node_until),
        }
    }

    /// When the leaf an accepted handshake presents ends.
    fn serving_until(&self) -> u64 {
        self.tls.lock().unwrap().node_until
    }

    /// When a credential this endpoint presents ends, as the binder reads
    /// it -- the same answer it gives for a peer's (design Section 10.4).
    fn until(binder: &dyn IdentityBinder, chain: &[CertificateDer<'_>]) -> u64 {
        binder.expires_at(chain).unwrap_or(u64::MAX)
    }

    fn next_id(&self) -> ConnectionId {
        ConnectionId(self.next.fetch_add(1, Ordering::SeqCst))
    }

    /// Whether this node takes binds now, as the runtime last said
    /// (task-d122). Read in whole milliseconds, rounded down on both
    /// sides, so it never says yes past the instant published.
    fn binds_fresh(&self) -> bool {
        let until = self.fresh_until.load(Ordering::Acquire);
        if until == u64::MAX {
            return true;
        }
        let now = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        now < until
    }

    /// Send an event without waiting for room (task-d122): a close from
    /// before negotiation, which an unauthenticated party can cause at
    /// will, is dropped rather than wait on the runtime with its accept
    /// permit held.
    fn try_emit(&self, event: TransportEvent) {
        let _ = self.events[event.lane().index()].try_send(Emitted { event, _held: None });
    }

    async fn emit(&self, event: TransportEvent) {
        self.emit_held(event, None).await;
    }

    /// [`Self::emit`], with the receive budget the event's frame was read
    /// under: it stays held while the event waits for the runtime, and
    /// while this waits for room in the queue (#312 finding 5).
    async fn emit_held(&self, event: TransportEvent, held: Option<BytesPermit>) {
        // A closed receiver means the runtime is gone; dropping is fine.
        let _ = self.events[event.lane().index()]
            .send(Emitted { event, _held: held })
            .await;
    }

    /// Which link a connection belongs to.
    ///
    /// Only a voter's connection is keyed by its replica. The replica's
    /// link is the one frames to that voter go out on and the one whose
    /// lane slot `register` lets a newcomer from the same identity take.
    /// An observer's or learner's certificate naming the same replica
    /// would otherwise displace the voter's connection from it. So any
    /// other role gets a link of its own, keyed by its connection, which
    /// nothing sends to by replica and nothing else contends for.
    fn link_key(peer: &Peer) -> LinkKey {
        match (
            peer.identity.role,
            peer.identity.replica,
            peer.identity.incarnation,
        ) {
            (PeerRole::Voter, Some(r), Some(i)) => LinkKey::Replica(r, i),
            _ => LinkKey::Connection(peer.id),
        }
    }

    /// How long this connection may live: the age cap, or the credential
    /// it was authenticated under, whichever ends first (task-58;
    /// design Section 10.4).
    ///
    /// A connection is a decision that was made once. Left alone it
    /// would outlive the credential that made it, and a peer whose
    /// certificate has been rotated away from -- or replaced after a
    /// compromise -- would keep the link it already had. So the
    /// credential's end is the connection's end, and the cap bounds
    /// even a credential that outlives it.
    fn credential_life(&self, conn: &quinn::Connection) -> Duration {
        let cap = self.limits.max_connection_age;
        let Ok(certs) = peer_certs(conn) else {
            return cap;
        };
        let Some(expires_at) = self.binder.expires_at(&certs) else {
            return cap;
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        Duration::from_secs(expires_at.saturating_sub(now)).min(cap)
    }

    fn link(&self, key: LinkKey) -> Arc<Link> {
        self.links
            .lock()
            .unwrap()
            .entry(key)
            .or_insert_with(|| Arc::new(Link::new(&self.limits)))
            .clone()
    }

    /// Register a negotiated connection on its link's lane and start the
    /// lane's sender.
    fn register(self: &Arc<Self>, peer: Arc<Peer>) {
        // Its share of the node's windows (task-d171), given back when it
        // is deregistered. A client's is held to what is left. What a
        // client sends on a watch lane is opens and closes, so there it
        // keeps the least. One that has not bound keeps it too, until its
        // `BindAck` (`Peer::mark_bound`): the runtime may yet refuse it.
        let lane = self.limits.lanes[peer.lane.index()].receive_window;
        let client = peer.accepted && peer.identity.role == PeerRole::Client;
        let window = if client && (peer.lane == Lane::Watch || peer.is_unbound()) {
            accepted_limits(&self.limits).receive_window.min(lane)
        } else {
            lane
        };
        peer.arrivals
            .raise(self.windows.join(peer.id.0, window, !client));
        self.peers.lock().unwrap().insert(peer.id, peer.clone());
        let link = self.link(Self::link_key(&peer));
        // One connection per lane. A second one for the same lane either
        // takes the slot, closing the connection it displaces, or is
        // itself closed -- and which of the two happens is decided by
        // `survivor`, never by arrival order alone. Leaving both open
        // would keep two receive loops, two sets of streams and two
        // windows alive, so repeated dials would multiply exactly the
        // capacity the lane bounds; and two sender loops would drain one
        // queue between them.
        let displaced = {
            let mut state = link.lanes[peer.lane.index()].lock().unwrap();
            match state.peer.as_ref() {
                Some(held) if held.id != peer.id && !self.survivor(held, &peer) => {
                    drop(state);
                    close_losing(&peer);
                    return;
                }
                _ => state.peer.replace(peer.clone()),
            }
        };
        if let Some(old) = displaced
            && old.id != peer.id
        {
            close_losing(&old);
        }
        tokio::spawn(sender_loop(self.clone(), link, peer));
    }

    /// Whether `newcomer` takes the lane slot `held` currently has.
    ///
    /// Both ends of a peer pair dial, so a link is routinely offered two
    /// connections: the one this node opened and the one the peer
    /// opened. One lane holds one connection, so one of the two has to
    /// go -- and both ends have to choose the *same* one. "The newer
    /// wins" looks symmetric and is not: each end then closes the
    /// connection the other kept, and the pair goes dead while both
    /// sides believe they are connected.
    ///
    /// So the committed identities decide. The surviving connection is
    /// the one whose *dialler* has the lower replica identity, which
    /// both ends compute from the same two identities and therefore
    /// agree on without asking each other.
    ///
    /// Two connections dialled by the *same* identity are not a
    /// collision but a redial, and there the newcomer takes the slot: a
    /// peer whose path has gone black-holed has to be able to replace
    /// its own connection, and a rule that refused would leave the link
    /// held by a connection that no longer carries anything. That is
    /// also what happens where either identity is absent -- an endpoint
    /// with no replica of its own, or an API-class or non-voter peer,
    /// whose links are per-connection and never collide.
    fn survivor(&self, held: &Peer, newcomer: &Peer) -> bool {
        let dialler = |peer: &Peer| {
            if peer.accepted {
                peer.identity.replica
            } else {
                self.replica
            }
        };
        match (dialler(held), dialler(newcomer)) {
            (Some(held), Some(newcomer)) => newcomer <= held,
            _ => true,
        }
    }

    fn deregister(&self, peer: &Peer) {
        // The counts lock before the table's, as a reading takes them
        // (`Traffic::closed`).
        let mut closed = self.traffic.closed.lock().unwrap();
        let removed = self.peers.lock().unwrap().remove(&peer.id);
        if removed.is_some() {
            match peer.class {
                Class::Peer => closed.peer.add(&peer.conn),
                Class::Api => closed.api.add(&peer.conn),
            }
        }
        drop(closed);
        for (id, window) in self.windows.leave(peer.id.0) {
            let raised = self.peers.lock().unwrap().get(&ConnectionId(id)).cloned();
            if let Some(raised) = raised {
                raised.arrivals.raise(window);
            }
        }
        let key = Self::link_key(peer);
        let link = self.links.lock().unwrap().get(&key).cloned();
        if let Some(link) = link {
            let mut state = link.lanes[peer.lane.index()].lock().unwrap();
            if state.peer.as_ref().is_some_and(|p| p.id == peer.id) {
                state.peer = None;
                // Frames queued for a lane whose connection is gone are
                // transport losses: dropped and counted, never buffered.
                while state.queue.pop().is_some() {
                    state.stats.refused += 1;
                }
                state.stats.queued = 0;
            }
            drop(state);
            link.notify[peer.lane.index()].notify_one();
            // A link whose every lane is idle holds only empty queues,
            // semaphores and counters. Ordinary connect/disconnect churn
            // creates a new key per API connection and per replica
            // incarnation, so keeping them would grow without bound over
            // the process lifetime. The map is locked first, so a
            // registration racing this cannot insert into an entry that
            // is about to be removed.
            let mut links = self.links.lock().unwrap();
            let idle = link.lanes.iter().all(|l| {
                let state = l.lock().unwrap();
                state.peer.is_none() && state.queue.is_empty()
            });
            if idle && links.get(&key).is_some_and(|held| Arc::ptr_eq(held, &link)) {
                links.remove(&key);
            }
        }
    }
}

/// The transport endpoint of one process.
pub struct Transport {
    endpoint: quinn::Endpoint,
    shared: Arc<Shared>,
    events: [mpsc::Receiver<Emitted>; 4],
    lane_transport: [Arc<quinn::TransportConfig>; 4],
    socket_buffers: crate::udp::SocketBuffers,
}

/// What opening a connection needs of a [`Transport`], and nothing else:
/// no event queue, so it can be cloned into a task of its own.
///
/// A dial is almost entirely waiting -- a voter that is not there costs a
/// whole handshake timeout -- and a runtime that dials from its serving
/// loop cannot afford to wait inside that loop. A `Dialer` lets it dial
/// from a spawned task instead; the connection it opens is registered on
/// the same endpoint and announced on the same event queue as one opened
/// through [`Transport::connect`], because it is the same code.
#[derive(Clone)]
pub struct Dialer {
    endpoint: quinn::Endpoint,
    shared: Arc<Shared>,
    lane_transport: [Arc<quinn::TransportConfig>; 4],
}

impl Dialer {
    /// Open a `lane` connection to `addr` as `local_role`, expecting the
    /// remote to be `expected` (its certificate is bound to that identity
    /// before anything is sent). Registered on `HelloAck`.
    pub async fn connect(
        &self,
        addr: SocketAddr,
        server_name: &str,
        local_role: PeerRole,
        local_incarnation: Option<ReplicaIncarnation>,
        lane: Lane,
        expected: BoundIdentity,
    ) -> Result<ConnectionId, TransportError> {
        if !role_lanes(local_role).contains(&lane) {
            return Err(TransportError::LaneNotAdmitted(lane));
        }
        let class = role_class(local_role);
        // Read at the dial, not when the dialer was taken: a renewed
        // leaf (task-d02) is what the next dial presents.
        let (tls, until) = self.shared.client_tls(class);
        if unix_millis() >= until.saturating_mul(1000) {
            return Err(TransportError::CredentialExpired);
        }
        let mut config = quinn::ClientConfig::new(tls);
        config.transport_config(self.lane_transport[lane.index()].clone());
        let connecting = self
            .endpoint
            .connect_with(config, addr, server_name)
            .map_err(|e| TransportError::Connect(e.to_string()))?;
        let limits = self.shared.limits;
        let conn = match timeout(limits.handshake_timeout, connecting).await {
            Ok(Ok(c)) => c,
            Ok(Err(quinn::ConnectionError::ConnectionClosed(close)))
                if close.error_code
                    == quinn::TransportErrorCode::crypto(NO_APPLICATION_PROTOCOL) =>
            {
                return Err(TransportError::WrongPlane);
            }
            Ok(Err(e)) => return Err(TransportError::Connect(e.to_string())),
            Err(_) => return Err(TransportError::Rejected(CloseReason::Timeout)),
        };
        let id = self.shared.next_id();
        match self
            .negotiate_outgoing(&conn, local_role, local_incarnation, lane, &expected)
            .await
        {
            Ok((identity, control_recv)) => {
                let peer = Peer::new(
                    id,
                    conn.clone(),
                    class,
                    lane,
                    identity.clone(),
                    false,
                    &self.shared,
                );
                spawn_expiry(&self.shared, &peer, until);
                self.shared.register(peer.clone());
                self.shared
                    .emit(TransportEvent::Connected {
                        connection: id,
                        class,
                        lane,
                        identity,
                        remote: conn.remote_address(),
                    })
                    .await;
                tokio::spawn(watch_control(peer.clone(), control_recv));
                tokio::spawn(serve(self.shared.clone(), peer));
                Ok(id)
            }
            Err(reason) => {
                close_connection(&conn, None, &reason).await;
                Err(TransportError::Rejected(reason))
            }
        }
    }

    async fn negotiate_outgoing(
        &self,
        conn: &quinn::Connection,
        local_role: PeerRole,
        local_incarnation: Option<ReplicaIncarnation>,
        lane: Lane,
        expected: &BoundIdentity,
    ) -> Result<(BoundIdentity, ControlStream), CloseReason> {
        let shared = &self.shared;
        let certs = peer_certs(conn)?;
        // Bind the server's certificate to the identity we expect before
        // sending anything: a valid certificate for the wrong node is a
        // rejection, not a peer.
        let claim = HelloV1 {
            role: expected.role,
            cluster_id: shared.cluster,
            domain_id: shared.domain,
            incarnation: expected.incarnation,
            capabilities: BoundedVec::new(Vec::new())
                .map_err(|_| CloseReason::Rejected("caps".into()))?,
        };
        let bound = shared
            .binder
            .bind(&certs, &claim)
            .map_err(|e| CloseReason::Rejected(format!("{e:?}")))?;
        if bound.replica != expected.replica || bound.incarnation != expected.incarnation {
            return Err(CloseReason::Rejected("identity".into()));
        }
        let (mut send, recv) = timeout(shared.limits.handshake_timeout, conn.open_bi())
            .await
            .map_err(|_| CloseReason::Timeout)?
            .map_err(|e| CloseReason::Transport(e.to_string()))?;
        // Exactly one lane, and it is this connection's.
        //
        // The endpoint's own capabilities say which lanes it grants --
        // a voter grants control and bulk, a collector grants three --
        // but a `Hello` declares the lane *being opened*, and a peer
        // that saw two would have no way to tell which stream is which.
        // So the endpoint's other lanes are filtered out here rather
        // than announced alongside.
        let mut capabilities: Vec<u16> = shared
            .capabilities
            .iter()
            .copied()
            .filter(|c| Lane::of_capability(*c).is_none())
            .collect();
        capabilities.push(lane.capability());
        // Several frames a stream, on the peer plane only, unless this
        // end is set to send one (task-d61).
        if role_class(local_role) == Class::Peer && shared.limits.stream_frames > 1 {
            capabilities.push(CAPABILITY_FRAMES_PER_STREAM);
        }
        // Progress reports beside freshness asks, on the API plane
        // (task-d172): offered by every build that reads them.
        if role_class(local_role) == Class::Api {
            capabilities.push(CAPABILITY_FRESHNESS_PROGRESS);
        }
        capabilities.sort_unstable();
        capabilities.dedup();
        let hello = MessageV1::Hello(HelloV1 {
            role: local_role,
            cluster_id: shared.cluster,
            domain_id: shared.domain,
            incarnation: local_incarnation,
            capabilities: BoundedVec::new(capabilities)
                .map_err(|_| CloseReason::Rejected("caps".into()))?,
        })
        .encode()
        .map_err(|e| CloseReason::Malformed(format!("{e:?}")))?;
        send.write_all(&hello)
            .await
            .map_err(|e| CloseReason::Transport(e.to_string()))?;
        let mut control = ControlStream::new(recv);
        let frame = control
            .next_frame(shared.limits.handshake_timeout)
            .await
            .map_err(frame_reason)?;
        match decode(&frame) {
            Ok(MessageV1::HelloAck(ack)) => {
                tokio::spawn(park_control(send, conn.clone()));
                Ok((
                    BoundIdentity {
                        role: bound.role,
                        replica: bound.replica,
                        incarnation: bound.incarnation,
                        collector_of: bound.collector_of,
                        capabilities: ack.capabilities.as_slice().to_vec(),
                    },
                    control,
                ))
            }
            Ok(MessageV1::Close(c)) => Err(CloseReason::PeerClosed { code: c.code }),
            Ok(_) => Err(CloseReason::Malformed("expected hello ack".into())),
            Err(e) => Err(CloseReason::Malformed(format!("{e:?}"))),
        }
    }
}

/// Wall-clock milliseconds: a credential's end is a wall-clock instant.
fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn tls_err(e: impl std::fmt::Display) -> TransportError {
    TransportError::Tls(e.to_string())
}

/// The server configuration an endpoint presents `chain` and `key` with.
///
/// One function for the endpoint's first identity and for every renewed
/// one, so a renewal cannot quietly serve under a different profile.
/// What an accepted connection starts with, before its `Hello` names its
/// lane: the floor of every lane's limits, and the least receive window
/// ([`crate::BudgetLimits::window_bytes`]).
fn accepted_limits(limits: &Limits) -> LaneLimits {
    let mut floor = LaneLimits::floor(&limits.lanes);
    let least = Windows::floor(limits.budget.window_bytes, limits.max_connections);
    floor.receive_window = floor.receive_window.min(least);
    floor
}

fn server_config(
    provider: &Arc<rustls::crypto::CryptoProvider>,
    roots: &Arc<rustls::RootCertStore>,
    serves: Option<Class>,
    chain: &[CertificateDer<'static>],
    key: &PrivateKeyDer<'static>,
    limits: &Limits,
) -> Result<quinn::ServerConfig, TransportError> {
    // One endpoint serves both ALPNs, and rustls decides client
    // authentication before the negotiated ALPN is visible to the
    // verifier, so presence is relaxed here and the plane's contract
    // is enforced in `negotiate_incoming`: a peer-class connection,
    // and every API role that acts for others, is rejected without a
    // certificate. `allow_unauthenticated` relaxes presence only: a
    // certificate that is presented is still chained to `roots` by the
    // same verifier, so peer authentication is unchanged.
    let verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
        .allow_unauthenticated()
        .build()
        .map_err(tls_err)?;
    let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_err)?
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain.to_vec(), key.clone_key())
        .map_err(tls_err)?;
    server.alpn_protocols = match serves {
        Some(Class::Api) => vec![ALPN_API.to_vec()],
        Some(Class::Peer) => vec![ALPN_PEER.to_vec()],
        None => vec![ALPN_API.to_vec(), ALPN_PEER.to_vec()],
    };
    server.max_early_data_size = TlsProfile::FIXED.max_early_data_size;
    let quic_server = QuicServerConfig::try_from(server).map_err(tls_err)?;
    // Accepted connections start with the floor of every lane's
    // limits (credit can only be raised once advertised); the lane
    // declared in `Hello` raises them to its own.
    let floor =
        lane::transport_config(&accepted_limits(limits), limits, 0).map_err(TransportError::Tls)?;
    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(quic_server));
    server_config
        .transport_config(floor)
        .migration(TlsProfile::FIXED.server_migration)
        .max_incoming(limits.max_connections);
    Ok(server_config)
}

/// An endpoint whose connection IDs are eight random bytes.
///
/// Five of the eight bytes of quinn's default are a hash of the other
/// three, so that it can tell a foreign packet at once. Only 24 bits are
/// then random, and a Retry names the ID an attempt comes back under
/// without looking whether a connection holds it (`retry` in quinn-proto
/// 0.11.19). An attempt that came back under a held ID was handed to that
/// connection, which can't read it, so nobody answered it and it failed at
/// its handshake timeout. With a few hundred connections open, that was
/// one attempt in several thousand.
fn endpoint_config() -> quinn::EndpointConfig {
    let mut config = quinn::EndpointConfig::default();
    config.cid_generator(|| Box::new(quinn_proto::RandomConnectionIdGenerator::new(8)));
    config
}

/// A client configuration offering `alpn` and presenting `chain`.
fn client_config(
    provider: &Arc<rustls::crypto::CryptoProvider>,
    roots: &Arc<rustls::RootCertStore>,
    alpn: &[u8],
    chain: &[CertificateDer<'static>],
    key: &PrivateKeyDer<'static>,
) -> Result<Arc<QuicClientConfig>, TransportError> {
    let mut client = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_err)?
        .with_root_certificates(roots.clone())
        .with_client_auth_cert(chain.to_vec(), key.clone_key())
        .map_err(tls_err)?;
    client.alpn_protocols = vec![alpn.to_vec()];
    client.enable_early_data = TlsProfile::FIXED.client_early_data;
    Ok(Arc::new(
        QuicClientConfig::try_from(client).map_err(tls_err)?,
    ))
}

/// The node's `[api, peer]` client configurations: both present the
/// node's own leaf, except that an api-class dial presents the separate
/// collector credential where the process has one.
fn node_client_configs(
    provider: &Arc<rustls::crypto::CryptoProvider>,
    roots: &Arc<rustls::RootCertStore>,
    chain: &[CertificateDer<'static>],
    key: &PrivateKeyDer<'static>,
    collector: &Option<Arc<QuicClientConfig>>,
) -> Result<[Arc<QuicClientConfig>; 2], TransportError> {
    let api = match collector {
        Some(config) => config.clone(),
        None => client_config(provider, roots, ALPN_API, chain, key)?,
    };
    Ok([api, client_config(provider, roots, ALPN_PEER, chain, key)?])
}

impl Transport {
    /// Bind a server and client endpoint on `addr` with the fixed TLS
    /// profile ([`TlsProfile::FIXED`]) and start accepting.
    pub fn bind(
        addr: SocketAddr,
        local: LocalIdentity,
        binder: Arc<dyn IdentityBinder>,
        limits: Limits,
    ) -> Result<Transport, TransportError> {
        Transport::with_socket(std::net::UdpSocket::bind(addr)?, local, binder, limits)
    }

    /// Serve on a socket the caller already bound.
    ///
    /// A process decides whether it can serve at all by binding its
    /// listeners, and that decision must be made once: binding here as
    /// well would either fail with the caller's own socket still open, or
    /// leave a window in which the port was free for someone else to
    /// take. The daemon binds every listener up front (its `Live` phase
    /// is defined by that) and hands the socket over here, so the address
    /// the process reported is the address it serves on.
    pub fn with_socket(
        socket: std::net::UdpSocket,
        local: LocalIdentity,
        binder: Arc<dyn IdentityBinder>,
        limits: Limits,
    ) -> Result<Transport, TransportError> {
        let (bytes, connections) = (limits.budget.window_bytes, limits.max_connections);
        if !Windows::suffices(bytes, connections) {
            return Err(TransportError::WindowsTooSmall { bytes, connections });
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server_config = server_config(
            &provider,
            &local.roots,
            local.serves,
            &local.chain,
            &local.key,
            &limits,
        )?;
        // Whoever this endpoint dials serves: it is no client.
        let lane_config = |i: usize| {
            let floor = lane::window_floor(Lane::ALL[i], PeerRole::Voter, &limits);
            lane::transport_config(&limits.lanes[i], &limits, floor).map_err(TransportError::Tls)
        };
        let lane_transport: [Arc<quinn::TransportConfig>; 4] = [
            lane_config(0)?,
            lane_config(1)?,
            lane_config(2)?,
            lane_config(3)?,
        ];

        // Which principal this endpoint dials as. The peer plane is
        // always the node itself; an API-class dial may be somebody
        // else, because a certificate binds one role and a process that
        // runs a voter *and* that domain's collector is two principals.
        // What it serves as is unaffected: a caller validating this
        // node's server certificate still sees the node.
        let collector = match &local.api_client {
            Some(other) => Some(client_config(
                &provider,
                &local.roots,
                ALPN_API,
                &other.chain,
                &other.key,
            )?),
            None => None,
        };
        let node_until = Shared::until(binder.as_ref(), &local.chain);
        let collector_until = local.api_client.as_ref().map_or(u64::MAX, |other| {
            Shared::until(binder.as_ref(), &other.chain)
        });
        let client_tls = node_client_configs(
            &provider,
            &local.roots,
            &local.chain,
            &local.key,
            &collector,
        )?;

        // Before quinn takes the socket: what it reads into is this
        // buffer, sized once.
        let socket_buffers =
            crate::udp::size(&socket, limits.udp_receive_buffer, limits.udp_send_buffer);
        let runtime = quinn::default_runtime()
            .ok_or_else(|| TransportError::Tls("no async runtime for the endpoint".into()))?;
        let mut endpoint =
            quinn::Endpoint::new(endpoint_config(), Some(server_config), socket, runtime)?;
        // A fallback only: every dial here names its configuration
        // (`Dialer::connect`), so a renewal need not replace this one.
        let mut default_client = quinn::ClientConfig::new(client_tls[1].clone());
        default_client.transport_config(lane_transport[Lane::Control.index()].clone());
        endpoint.set_default_client_config(default_client);

        let depth = limits.event_queue.max(1);
        let (tx0, rx0) = mpsc::channel(depth);
        let (tx1, rx1) = mpsc::channel(depth);
        let (tx2, rx2) = mpsc::channel(depth);
        let (tx3, rx3) = mpsc::channel(depth);
        let shared = Arc::new(Shared {
            cluster: local.cluster,
            domain: local.domain,
            replica: local.replica,
            capabilities: local.capabilities,
            limits,
            binder,
            events: [tx0, tx1, tx2, tx3],
            peers: Mutex::new(HashMap::new()),
            links: Mutex::new(HashMap::new()),
            node_budget: Arc::new(Budget::new(
                limits.budget.node_bytes,
                limits.budget.control_reserve,
            )),
            windows: Arc::new(Windows::new(
                limits.budget.window_bytes,
                limits.max_connections,
            )),
            receive_budget: Budget::new(limits.budget.receive_bytes, limits.budget.control_reserve),
            node_queued: Budget::new(
                limits.budget.node_queued_bytes,
                limits.budget.control_reserve,
            ),
            next: AtomicU64::new(1),
            traffic: Traffic::default(),
            accept_permits: Arc::new(Semaphore::new(limits.max_connections.max(1))),
            unbound: Arc::new(Semaphore::new(limits.max_unbound)),
            address_places: AddressPlaces::new(limits.max_unbound_per_address),
            gate: std::sync::RwLock::new(None),
            fresh_until: AtomicU64::new(u64::MAX),
            epoch: Instant::now(),
            tls: Mutex::new(Tls {
                provider,
                roots: local.roots,
                serves: local.serves,
                client: client_tls,
                collector,
                node_until,
                collector_until,
            }),
        });
        tokio::spawn(accept_loop(endpoint.clone(), shared.clone()));
        Ok(Transport {
            endpoint,
            shared,
            events: [rx0, rx1, rx2, rx3],
            lane_transport,
            socket_buffers,
        })
    }

    /// What the kernel gave this endpoint's UDP socket when it was
    /// built, against what [`Limits::udp_receive_buffer`] and
    /// [`Limits::udp_send_buffer`] asked for: for the runtime to log at
    /// startup.
    pub fn socket_buffers(&self) -> &crate::udp::SocketBuffers {
        &self.socket_buffers
    }

    /// Present `chain` and `key` from now on, in both directions, without
    /// touching a connection that is already open (task-d02).
    ///
    /// A renewed leaf is put into service here. Handshakes that begin
    /// after this call present it: incoming ones through the endpoint's
    /// server configuration, outgoing ones through the client
    /// configuration every [`Dialer`] reads at its next dial, including
    /// a dialer taken before this call. A connection already open was
    /// authenticated under the leaf it presented then and keeps it, and
    /// ends where it always would: at the end of that leaf, at the
    /// credential deadline its peer holds for it, or at the age cap. A
    /// node renews long before its leaf ends, so those connections are
    /// re-dialled under the new leaf in the meantime rather than all at
    /// once here: closing them at the swap would turn every renewal into
    /// an outage of every link the node holds, which is exactly what
    /// renewing early exists to avoid.
    ///
    /// Everything is built before anything is replaced, so a chain or
    /// key the TLS stack refuses leaves the endpoint presenting what it
    /// presented before. A separate collector credential
    /// ([`LocalIdentity::api_client`]) is another principal's and is left
    /// as it is.
    pub fn set_identity(
        &self,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<(), TransportError> {
        let mut tls = self.shared.tls.lock().unwrap();
        let server = server_config(
            &tls.provider,
            &tls.roots,
            tls.serves,
            &chain,
            &key,
            &self.shared.limits,
        )?;
        let client = node_client_configs(&tls.provider, &tls.roots, &chain, &key, &tls.collector)?;
        let until = Shared::until(self.shared.binder.as_ref(), &chain);
        // New handshakes only: quinn hands an existing connection's
        // state nothing from here.
        self.endpoint.set_server_config(Some(server));
        tls.client = client;
        tls.node_until = until;
        Ok(())
    }

    /// Present `chain` and `key` from now on when dialling an API-class
    /// peer, in place of the separate credential this endpoint was built
    /// with ([`LocalIdentity::api_client`]; task-d02).
    ///
    /// The collector's leaf renewed, as [`Transport::set_identity`] is
    /// the node's: dials that begin after this call present it, a
    /// [`Dialer`] taken before included, and nothing already open is
    /// touched -- a connection dialled under the old leaf ends at that
    /// leaf's end, or at its peer's deadline or the age cap, and is
    /// dialled again under this one. The node's own leaf, which every
    /// handshake this endpoint accepts presents, is not changed.
    ///
    /// Refused, with nothing replaced, on an endpoint built without a
    /// separate credential: there the node's own leaf is what an
    /// API-class dial presents, and a second principal is not something
    /// a renewal adds.
    pub fn set_api_client(
        &self,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<(), TransportError> {
        let mut tls = self.shared.tls.lock().unwrap();
        if tls.collector.is_none() {
            return Err(TransportError::Tls(
                "this endpoint dials as the node itself and holds no separate credential".into(),
            ));
        }
        let config = client_config(&tls.provider, &tls.roots, ALPN_API, &chain, &key)?;
        let until = Shared::until(self.shared.binder.as_ref(), &chain);
        tls.client[0] = config.clone();
        tls.collector = Some(config);
        tls.collector_until = until;
        Ok(())
    }

    /// Check the first bind of every API connection without a client
    /// certificate with `gate` from now on, before the runtime sees it
    /// (task-d122). Until a gate is installed such a bind goes to the
    /// runtime unchecked, still alone on its connection and bounded by
    /// its header.
    pub fn set_bind_gate(&self, gate: Arc<dyn BindGate>) {
        *self.shared.gate.write().unwrap() = Some(gate);
    }

    /// Say until when this node takes binds (task-d122): a first bind
    /// from a connection without a certificate that arrives later is
    /// closed as [`BIND_UNAVAILABLE`] before its token is checked, and
    /// the caller keeps its token and retries. `None` says it takes none
    /// until the next call; before the first call it takes every one.
    ///
    /// The runtime publishes the instant its own check would refuse
    /// from, or an earlier one: an instant published early only makes a
    /// caller retry, but one published late would spend a token check
    /// the runtime then refuses anyway.
    ///
    /// [`BIND_UNAVAILABLE`]: crate::BIND_UNAVAILABLE
    pub fn publish_fresh_until(&self, until: Option<Instant>) {
        let millis = until.map_or(0, |at| {
            u64::try_from(at.saturating_duration_since(self.shared.epoch).as_millis())
                .unwrap_or(u64::MAX - 1)
                .min(u64::MAX - 1)
        });
        self.shared.fresh_until.store(millis, Ordering::Release);
    }

    /// The fixed TLS profile.
    pub const fn tls_profile() -> TlsProfile {
        TlsProfile::FIXED
    }

    /// Bound address.
    pub fn local_addr(&self) -> Result<SocketAddr, TransportError> {
        Ok(self.endpoint.local_addr()?)
    }

    /// Negotiated connections currently open.
    pub fn connections(&self) -> usize {
        self.shared.peers.lock().unwrap().len()
    }

    /// Close `connection` with `code`, because the runtime above decided
    /// it may not continue.
    ///
    /// The transport refuses what it can judge by itself -- framing,
    /// negotiation, lane -- but whether a bound session may still send is
    /// not one of those things, and a connection whose binding was
    /// refused or has expired must stop being served rather than have its
    /// frames quietly ignored. `reason` is a short fixed string; it
    /// crosses the wire, so nothing derived from a caller's data belongs
    /// in it.
    ///
    /// Returns whether a connection by that identifier was open.
    pub fn disconnect(&self, connection: ConnectionId, code: CloseCode, reason: &str) -> bool {
        let peer = self.shared.peers.lock().unwrap().get(&connection).cloned();
        let Some(peer) = peer else {
            return false;
        };
        // The recorded reason is this endpoint's own: it is what the
        // `Closed` event will carry, so a close taken here is
        // distinguishable afterwards from one the peer took.
        *peer.close_reason.lock().unwrap() = Some(match code {
            CloseCode::Rejected => CloseReason::Rejected(reason.to_owned()),
            CloseCode::Timeout => CloseReason::Timeout,
            CloseCode::Shutdown => CloseReason::Shutdown,
            _ => CloseReason::Malformed(reason.to_owned()),
        });
        peer.conn
            .close(VarInt::from_u32(code as u32), reason.as_bytes());
        true
    }

    /// The next owned event, lanes in priority order (control first);
    /// `None` once the endpoint is gone.
    pub async fn next_event(&mut self) -> Option<TransportEvent> {
        let [c, u, w, b] = &mut self.events;
        let emitted = tokio::select! {
            biased;
            e = c.recv() => e,
            e = u.recv() => e,
            e = w.recv() => e,
            e = b.recv() => e,
        };
        emitted.map(|e| e.event)
    }

    /// Whether an event is waiting to be taken (task-d115, lever 8). A
    /// loop holding work for the runtime hands it off once none is,
    /// rather than taking another pass to find out.
    pub fn has_event(&self) -> bool {
        self.events.iter().any(|events| !events.is_empty())
    }

    /// The next event of one lane only; other lanes are left untouched.
    pub async fn next_event_in(&mut self, lane: Lane) -> Option<TransportEvent> {
        self.events[lane.index()].recv().await.map(|e| e.event)
    }

    /// Open a `lane` connection to `addr` as `local_role`, expecting the
    /// remote to be `expected` (its certificate is bound to that identity
    /// before anything is sent). Registered on `HelloAck`.
    pub async fn connect(
        &self,
        addr: SocketAddr,
        server_name: &str,
        local_role: PeerRole,
        local_incarnation: Option<ReplicaIncarnation>,
        lane: Lane,
        expected: BoundIdentity,
    ) -> Result<ConnectionId, TransportError> {
        self.dialer()
            .connect(
                addr,
                server_name,
                local_role,
                local_incarnation,
                lane,
                expected,
            )
            .await
    }

    /// A handle that opens connections on this endpoint from anywhere,
    /// a spawned task included (see [`Dialer`]).
    pub fn dialer(&self) -> Dialer {
        Dialer {
            endpoint: self.endpoint.clone(),
            shared: self.shared.clone(),
            lane_transport: self.lane_transport.clone(),
        }
    }

    /// Queue one complete frame for `to` in `group`. Success means the
    /// frame was admitted to the lane's fair queue under the destination
    /// and node budgets; it is handed to QUIC by the lane's sender and
    /// that is all a success ever means.
    pub fn send(&self, to: Destination, group: DomainId, frame: Vec<u8>) -> Result<(), SendError> {
        self.send_many(to, group, vec![frame])
            .pop()
            .unwrap_or(Err(SendError::NotConnected))
    }

    /// Queue `frames` for `to` in `group`, in order, as one turn's
    /// (task-d61). Each frame is admitted on its own, exactly as
    /// [`Self::send`] admits one, and has its own result; the lane's
    /// sender is woken once, after the last, so a link that carries
    /// several frames a stream takes what this turn queued together.
    /// Where the calling thread holds a [`WakeHold`], that wake-up waits
    /// for the hold's release.
    pub fn send_many(
        &self,
        to: Destination,
        group: DomainId,
        frames: Vec<Vec<u8>>,
    ) -> Vec<Result<(), SendError>> {
        self.offer_many(to, group, frames)
            .into_iter()
            .map(|result| result.map_err(|refused| refused.error))
            .collect()
    }

    /// [`Self::send_many`], handing each frame it did not admit back
    /// with why, so a caller that means to offer it again keeps it
    /// without having copied it first.
    pub fn offer_many(
        &self,
        to: Destination,
        group: DomainId,
        frames: Vec<Vec<u8>>,
    ) -> Vec<Result<(), Refused>> {
        let refused = |frames: Vec<Vec<u8>>, error: SendError| {
            frames
                .into_iter()
                .map(|frame| {
                    Err(Refused {
                        error: error.clone(),
                        frame,
                    })
                })
                .collect()
        };
        let (key, lane) = match to {
            Destination::Replica {
                replica,
                incarnation,
                lane,
            } => (LinkKey::Replica(replica, incarnation), lane),
            Destination::Connection(id) => {
                let peer = self.shared.peers.lock().unwrap().get(&id).cloned();
                let Some(peer) = peer else {
                    return refused(frames, SendError::NotConnected);
                };
                (Shared::link_key(&peer), peer.lane)
            }
        };
        let link = self.shared.links.lock().unwrap().get(&key).cloned();
        let Some(link) = link else {
            return refused(frames, SendError::NotConnected);
        };
        let mut state = link.lanes[lane.index()].lock().unwrap();
        if state.peer.is_none() {
            drop(state);
            return refused(frames, SendError::NotConnected);
        }
        let now = Instant::now();
        let mut queued = false;
        let results = frames
            .into_iter()
            .map(|frame| {
                let bytes = frame.len();
                for budget in [&link.budget, self.shared.node_budget.as_ref()] {
                    if let Err(BudgetError::TooLarge { bytes, limit }) = budget.check(lane, bytes) {
                        return Err(Refused {
                            error: SendError::TooLarge { bytes, limit },
                            frame,
                        });
                    }
                }
                // Its bytes are held from here until they are admitted
                // in flight (#312 finding 5): a queue at its bytes is
                // full, whatever its count.
                let Some(resident) =
                    Resident::try_new(&link.queued, &self.shared.node_queued, lane, bytes)
                else {
                    state.stats.refused += 1;
                    return Err(Refused {
                        error: SendError::QueueFull { lane },
                        frame,
                    });
                };
                let result = state.queue.push_or_return(Queued {
                    group,
                    frame,
                    enqueued: now,
                    resident: Some(resident),
                });
                match result {
                    Ok(()) => {
                        queued = true;
                        Ok(())
                    }
                    Err((error, back)) => {
                        state.stats.refused += 1;
                        let error = match error {
                            QueueError::GroupFull => SendError::QueueFull { lane },
                            QueueError::TooManyGroups => SendError::TooManyGroups { lane },
                        };
                        Err(Refused {
                            error,
                            frame: back.frame,
                        })
                    }
                }
            })
            .collect();
        state.stats.queued = state.queue.len();
        drop(state);
        if queued {
            wake(&link, lane.index());
        }
        results
    }

    /// Queue the same frame for several replicas on one lane. Each
    /// destination is admitted independently under its own budget and
    /// queue; one saturated destination never blocks the others.
    pub fn fan_out(
        &self,
        replicas: &[(ReplicaId, ReplicaIncarnation)],
        lane: Lane,
        group: DomainId,
        frame: &[u8],
    ) -> Vec<Result<(), SendError>> {
        replicas
            .iter()
            .map(|(replica, incarnation)| {
                self.send(
                    Destination::Replica {
                        replica: *replica,
                        incarnation: *incarnation,
                        lane,
                    },
                    group,
                    frame.to_vec(),
                )
            })
            .collect()
    }

    /// What this node's transport carried between voters (task-d62), and
    /// the datagrams of its api connections (task-d70).
    pub fn peer_traffic(&self) -> PeerTraffic {
        self.shared.read_traffic()
    }

    /// A reader of [`Transport::peer_traffic`] that can be kept apart from
    /// the transport, by a runtime that is handed the transport only to
    /// serve on it.
    pub fn traffic_reader(&self) -> TrafficReader {
        TrafficReader {
            shared: self.shared.clone(),
        }
    }

    /// Each open connection's path, as QUIC estimates it, for every
    /// connection but a client's ([`PathReading`]), in plane, replica,
    /// connection and lane order.
    pub fn path_readings(&self) -> Vec<PathReading> {
        self.shared.path_readings()
    }

    /// Accounting of one lane of a replica link, with the path RTT.
    pub fn stats(
        &self,
        replica: ReplicaId,
        incarnation: ReplicaIncarnation,
        lane: Lane,
    ) -> Option<LaneStats> {
        let link = self
            .shared
            .links
            .lock()
            .unwrap()
            .get(&LinkKey::Replica(replica, incarnation))
            .cloned()?;
        let state = link.lanes[lane.index()].lock().unwrap();
        let mut stats = state.stats;
        stats.queued = state.queue.len();
        stats.rtt = state.peer.as_ref().map_or(Duration::ZERO, |p| p.conn.rtt());
        Some(stats)
    }

    /// Ask one question on `connection` and read its answer.
    ///
    /// The caller's shape, and the only one that reads a node's reply:
    /// one bidirectional stream, the request written and finished on it,
    /// the answer read back on the same stream. [`Transport::send`] is
    /// the other shape and keeps its meaning -- output addressed *to* a
    /// node, on a stream whose receiving half nobody reads -- and
    /// [`TransportEvent::ApiDelivery`] is what that looks like at the
    /// far end. This is beside them, not in place of either.
    ///
    /// The request is admitted under the destination and node budgets
    /// before a stream is opened, exactly as a reply is: a caller with
    /// many questions in flight must not be able to hand window after
    /// window to QUIC outside the caps the lane exists to enforce. The
    /// answer is read by the same bounded frame reader the rest of the
    /// transport uses, so a response above its kind's class limit is
    /// refused as a bound rather than truncated.
    ///
    /// `deadline` bounds the whole request, from waiting for admission to
    /// reading the last byte of the answer, and not each phase on its
    /// own: a caller with a short deadline must not wait behind another
    /// request's budget for longer than it asked to wait, and then be
    /// given the full deadline again for every phase after it. A request
    /// still waiting for admission when the deadline passes was never
    /// written, so it is refused as [`SendError::Timeout`]; after that
    /// point the outcome is unknown and it is [`RequestError::Timeout`].
    ///
    /// # What an error means
    ///
    /// Only that this caller did not get an answer *here*. A timeout or
    /// a dropped future says nothing about whether the node acted: the
    /// invocation keeps its identity and is resolvable by it, which is
    /// what `ResolveRequest` is for. Nothing in this method asserts that
    /// a command was undone, and dropping the future releases this
    /// caller's stream and budget and no more than that.
    ///
    /// A stream that failed because the far end closed the connection is
    /// [`RequestError::Stream`] with the reason it gave, by which a caller
    /// tells [`BIND_REFUSED`] from [`BIND_UNAVAILABLE`].
    ///
    /// There is no group to name. A group is what the lane's fair queue
    /// shares capacity between, and a question owns the stream it is
    /// asked on: it is admitted under the destination and node budgets
    /// and then written, never queued behind another group's frames.
    pub async fn request(
        &self,
        connection: ConnectionId,
        frame: Vec<u8>,
        deadline: Duration,
    ) -> Result<Frame, RequestError> {
        // One instant for the whole request. Every phase below is bounded
        // by what is left of it, so the phases together take no longer
        // than the caller asked to wait.
        let until = tokio::time::Instant::now() + deadline;
        // Taken before the question, because a connection that closes is
        // forgotten at once.
        let conn = self
            .shared
            .peers
            .lock()
            .unwrap()
            .get(&connection)
            .map(|peer| peer.conn.clone());
        let why = |e| match (e, conn.as_ref().and_then(|c| c.close_reason())) {
            (RequestError::Stream(_), Some(quinn::ConnectionError::ApplicationClosed(closed))) => {
                RequestError::Stream(closed.to_string())
            }
            (e, _) => e,
        };
        // Admission is held until the answer is in: the question and its
        // stream are this caller's until then.
        let (peer, recv, _admitted) = self
            .question(connection, &frame, until)
            .await
            .map_err(why)?;
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        // The answer takes its turn among the frames arriving on its
        // connection, and no receive budget (#406 review): that is held by
        // frames waiting for the runtime, which may be this caller, and
        // takes no event while it waits here.
        FrameStream::new(recv, &peer.arrivals, None)
            .only_frame(left)
            .await
            .map(|(answer, _)| answer)
            .map_err(|e| why(answer_error(e)))
    }

    /// Ask for a stream of frames on `connection`: a watch's open, whose
    /// events, progress and close come back on the stream it was written
    /// on ([`Responder::push`] is the other end).
    ///
    /// [`Transport::request`]'s shape and bounds as far as the question
    /// goes, which `deadline` covers. The answer has no end of its own:
    /// [`Subscription::next`] waits for each of its frames. Dropping the subscription stops the stream, which
    /// the node writing to it sees.
    pub async fn subscribe(
        &self,
        connection: ConnectionId,
        frame: Vec<u8>,
        deadline: Duration,
    ) -> Result<Subscription, RequestError> {
        let until = tokio::time::Instant::now() + deadline;
        // The question's admission ends with its write. A subscription
        // lives as long as its caller likes, and holding its open for that
        // long would let a few of them keep every other question out.
        let (peer, recv, _) = self.question(connection, &frame, until).await?;
        let (frames, next) = tokio::sync::mpsc::channel(1);
        let frame_timeout = self.shared.limits.frame_timeout;
        let reader = tokio::spawn(read_subscription(peer, recv, frame_timeout, frames));
        Ok(Subscription {
            frames: next,
            reader: reader.abort_handle(),
        })
    }

    /// Write one question on a stream of its own by `until`, and hand back
    /// the half its answer comes on, with what the question was admitted
    /// under.
    async fn question(
        &self,
        connection: ConnectionId,
        frame: &[u8],
        until: tokio::time::Instant,
    ) -> Result<(Arc<Peer>, RecvStream, Admitted), RequestError> {
        let peer = self
            .shared
            .peers
            .lock()
            .unwrap()
            .get(&connection)
            .cloned()
            .ok_or(RequestError::NotConnected)?;
        // A question is asked of a node this side dialed. On an accepted
        // connection the streams this side opens are output, which is
        // `send`'s shape and is read as a delivery at the far end; a
        // request written there would be answered by nobody.
        if peer.class != Class::Api || peer.accepted {
            return Err(RequestError::NotAQuestionToAsk);
        }
        let link = self.shared.link(Shared::link_key(&peer));
        let lane = peer.lane;
        let bytes = frame.len();
        for budget in [&link.budget, self.shared.node_budget.as_ref()] {
            if let Err(BudgetError::TooLarge { bytes, limit }) = budget.check(lane, bytes) {
                return Err(RequestError::Send(SendError::TooLarge { bytes, limit }));
            }
        }
        let not_admitted = |_| RequestError::Send(SendError::Timeout);
        let dest = timeout_at(until, link.budget.acquire(lane, bytes))
            .await
            .map_err(not_admitted)?
            .map_err(|_| RequestError::Send(SendError::NotConnected))?;
        let node = timeout_at(until, self.shared.node_budget.acquire(lane, bytes))
            .await
            .map_err(not_admitted)?
            .map_err(|_| RequestError::Send(SendError::NotConnected))?;
        let open = timeout_at(until, link.opens.acquire())
            .await
            .map_err(not_admitted)?;
        let (mut send, recv) = timeout_at(until, peer.conn.open_bi())
            .await
            .map_err(|_| RequestError::Timeout)?
            .map_err(|e| RequestError::Stream(e.to_string()))?;
        // A node with no room for the question refuses its stream
        // (task-d171). A write that waits for credit when that comes is
        // not always woken by it, so it is watched for.
        let refused = send.stopped();
        timeout_at(until, async {
            tokio::select! {
                biased;
                written = send.write_all(frame) => written,
                _ = refused => Err(quinn::WriteError::Stopped(VarInt::from_u32(0))),
            }
            .map_err(|e| RequestError::Stream(e.to_string()))?;
            send.finish()
                .map_err(|e| RequestError::Stream(e.to_string()))
        })
        .await
        .map_err(|_| RequestError::Timeout)??;
        let admitted = Admitted {
            _dest: dest,
            _node: node,
            _open: open,
        };
        Ok((peer, recv, admitted))
    }

    /// Whether the connection holding `lane` of the link to `replica` at
    /// `incarnation` was granted `capability` in its `HelloAck`: false
    /// where no connection holds the lane. A frame that needs the
    /// capability goes only where this is true (task-d172).
    pub fn grants(
        &self,
        replica: ReplicaId,
        incarnation: ReplicaIncarnation,
        lane: Lane,
        capability: u16,
    ) -> bool {
        let link = self
            .shared
            .links
            .lock()
            .unwrap()
            .get(&LinkKey::Replica(replica, incarnation))
            .cloned();
        link.is_some_and(|link| {
            link.lanes[lane.index()]
                .lock()
                .unwrap()
                .peer
                .as_ref()
                .is_some_and(|peer| peer.identity.capabilities.contains(&capability))
        })
    }

    /// Whether a connection currently holds `lane` of the link to
    /// `replica` at `incarnation`.
    ///
    /// This is what "reachable" means to a sender: the link exists *and*
    /// a connection is holding the lane. Who dialled it is not part of
    /// the answer -- both ends of a peer pair dial, exactly one of the
    /// two connections survives, and either one makes the voter
    /// reachable from here.
    pub fn linked(&self, replica: ReplicaId, incarnation: ReplicaIncarnation, lane: Lane) -> bool {
        let link = self
            .shared
            .links
            .lock()
            .unwrap()
            .get(&LinkKey::Replica(replica, incarnation))
            .cloned();
        link.is_some_and(|link| link.lanes[lane.index()].lock().unwrap().peer.is_some())
    }

    /// Bytes in flight to a replica now, and the most ever.
    pub fn budget_of(
        &self,
        replica: ReplicaId,
        incarnation: ReplicaIncarnation,
    ) -> Option<(usize, usize)> {
        let link = self
            .shared
            .links
            .lock()
            .unwrap()
            .get(&LinkKey::Replica(replica, incarnation))
            .cloned()?;
        Some((link.budget.in_flight(), link.budget.peak()))
    }

    /// Bytes queued for a replica and not yet in flight now, and the most
    /// ever (#312 finding 5).
    pub fn queued_of(
        &self,
        replica: ReplicaId,
        incarnation: ReplicaIncarnation,
    ) -> Option<(usize, usize)> {
        let link = self
            .shared
            .links
            .lock()
            .unwrap()
            .get(&LinkKey::Replica(replica, incarnation))
            .cloned()?;
        Some((link.queued.in_flight(), link.queued.peak()))
    }

    /// Bytes queued across every destination and not yet in flight now,
    /// and the most ever (#312 finding 5).
    pub fn node_queued(&self) -> (usize, usize) {
        (
            self.shared.node_queued.in_flight(),
            self.shared.node_queued.peak(),
        )
    }

    /// Destination links currently held (one per replica link or API
    /// connection with an active lane). Diagnostic: an idle link is
    /// removed, so this does not grow with connection churn.
    pub fn links(&self) -> usize {
        self.shared.links.lock().unwrap().len()
    }

    /// Bytes of requests and peer frames that arrived whole and wait for
    /// the runtime now, and the most ever (task-d26, #312 finding 5).
    pub fn receive_budget(&self) -> (usize, usize) {
        (
            self.shared.receive_budget.in_flight(),
            self.shared.receive_budget.peak(),
        )
    }

    /// The sum of the connections' receive windows now, with what they are
    /// widened by for frames that wait (task-d171;
    /// [`crate::BudgetLimits::window_bytes`]).
    pub fn receive_windows(&self) -> u64 {
        self.shared.windows.held()
    }

    /// Bytes in flight across every destination now, and the most ever.
    pub fn node_budget(&self) -> (usize, usize) {
        (
            self.shared.node_budget.in_flight(),
            self.shared.node_budget.peak(),
        )
    }

    /// Close every connection and wait at most `deadline` for the
    /// endpoint to drain. Returns whether it drained in time.
    pub async fn shutdown(self, deadline: Duration) -> bool {
        self.endpoint
            .close(VarInt::from_u32(CloseCode::Shutdown as u32), b"shutdown");
        timeout(deadline, self.endpoint.wait_idle()).await.is_ok()
    }
}

/// A peer stream kept open across turns (task-d129), with what it holds:
/// the bytes of every batch written on it, counted against both budgets
/// until the peer acknowledges the stream whole, and its open slot.
struct OpenStream {
    send: SendStream,
    frames: usize,
    bytes: usize,
    permits: Vec<(BytesPermit, BytesPermit)>,
    open: OwnedSemaphorePermit,
}

impl OpenStream {
    /// Finish the stream. Its bytes stay counted against both budgets,
    /// and its slot taken, until the peer acknowledges every byte on it
    /// or the stream ends otherwise, as each stream's did before.
    fn finish(self) {
        self.end(false)
    }

    /// Reset the stream: a write on it failed or missed its deadline, so
    /// it may end inside a frame (#406 flake). quinn finishes a stream
    /// that is only dropped, and a finished stream ending inside a frame
    /// is one the peer reads as truncated, a violation it closes the whole
    /// connection for, answers in flight on it included. A reset is a
    /// lost stream to the peer, and nothing more. Frames of earlier turns
    /// on the stream that QUIC has not yet delivered are lost with it, as
    /// they would be with the connection. The bytes stay counted and the
    /// slot taken until the stream ends, as with [`OpenStream::finish`].
    fn reset(self) {
        self.end(true)
    }

    fn end(self, reset: bool) {
        let OpenStream {
            mut send,
            permits,
            open,
            ..
        } = self;
        if !reset {
            let _ = send.finish();
            let stopped = send.stopped();
            tokio::spawn(async move {
                let _permits = permits;
                let _open = open;
                let _ = stopped.await;
            });
            return;
        }
        let _ = send.reset(VarInt::from_u32(0));
        tokio::spawn(async move {
            let _permits = permits;
            let _open = open;
            // quinn forgets a reset stream once the peer acknowledges the
            // reset, and wakes no one waiting on it (#419 review): a
            // waiter that began before the acknowledgement would wait for
            // the connection. Each fresh look sees the stream gone, so
            // look again, backing off, until it is gone, stopped or its
            // connection lost.
            let mut every = RESET_RECHECK_FIRST;
            while timeout(every, send.stopped()).await.is_err() {
                every = (every * 2).min(RESET_RECHECK_MOST);
            }
        });
    }
}

/// How soon a reset stream is first looked at again, and the longest
/// between looks after (see [`OpenStream::reset`]).
const RESET_RECHECK_FIRST: Duration = Duration::from_millis(20);
const RESET_RECHECK_MOST: Duration = Duration::from_secs(1);

/// Wait for `bytes` of `budget`, finishing `open` first if they are not
/// free now: the open stream's bytes are only given back once it is
/// finished and acknowledged, so a sender that waited holding them could
/// wait on itself (task-d129).
async fn acquire_finishing(
    budget: &Budget,
    lane: Lane,
    bytes: usize,
    open: &mut Option<OpenStream>,
) -> Result<BytesPermit, BudgetError> {
    if let Some(permit) = budget.try_acquire(lane, bytes) {
        return Ok(permit);
    }
    if let Some(stream) = open.take() {
        stream.finish();
    }
    budget.acquire(lane, bytes).await
}

/// One lane's sender: fair across groups, bounded by the destination and
/// node budgets and the open limit, measuring queue and credit waits.
///
/// On a peer link that grants several frames a stream (task-d61), one
/// stream carries the frames of consecutive turns (task-d129): a turn's
/// batch is written on the stream the last one left open, while it has
/// room within [`Limits::stream_frames`] and [`Limits::stream_bytes`],
/// and the stream is finished once it is full, or once nothing more is
/// queued within [`Limits::stream_linger`]. The receiver reads it as it
/// reads any stream of several frames: frames in order until it ends,
/// at most [`MAX_FRAMES_PER_STREAM`], each within its frame timeout. So
/// the wire is unchanged and a peer on an earlier build reads it too.
///
/// A write that fails or times out loses its own batch, counted as
/// lost, and finishes the stream: the batches written on it before are
/// already QUIC's, delivered as a finished stream's are, or lost with
/// the connection as they were before, and their bytes stay counted
/// until the stream stops. A stream that ends inside a frame closes the
/// connection, as it always did.
async fn sender_loop(shared: Arc<Shared>, link: Arc<Link>, peer: Arc<Peer>) {
    let lane = peer.lane;
    let idx = lane.index();
    // How much one stream carries (task-d61): what is queued, up to the
    // configured frames and bytes, where the link grants it; one frame
    // elsewhere. The bytes never exceed what either budget can hold, so
    // a batch is never refused as too large when its frames were not.
    let (most_frames, most_bytes) = if peer.batched {
        (
            shared.limits.stream_frames.clamp(1, MAX_FRAMES_PER_STREAM),
            shared
                .limits
                .stream_bytes
                .min(link.budget.limit(lane))
                .min(shared.node_budget.limit(lane)),
        )
    } else {
        (1, 0)
    };
    // How long a stream stays open with nothing to send (task-d129):
    // only a peer stream of several frames, and well within the frame
    // timeout a receiver holds a stream to.
    let linger = if peer.batched && peer.class == Class::Peer && most_frames > 1 {
        shared
            .limits
            .stream_linger
            .min(shared.limits.frame_timeout / 2)
    } else {
        Duration::ZERO
    };
    let mut open: Option<OpenStream> = None;
    loop {
        // The room left on the open stream; a whole stream's otherwise.
        let (room_frames, room_bytes) = match &open {
            Some(o) => (
                most_frames.saturating_sub(o.frames),
                most_bytes.saturating_sub(o.bytes),
            ),
            None => (most_frames, most_bytes),
        };
        let (mut batch, rotate) = {
            let mut state = link.lanes[idx].lock().unwrap();
            if state.peer.as_ref().is_none_or(|p| p.id != peer.id) {
                return;
            }
            let mut batch: Vec<Queued> = Vec::new();
            let mut bytes = 0;
            let mut rotate = false;
            while batch.len() < room_frames {
                // The first frame goes whatever its size on a stream of
                // its own; on the open stream, and after the first, only
                // if the stream still has room for it.
                match state.queue.next_len() {
                    Some(len)
                        if (batch.is_empty() && open.is_none()) || bytes + len <= room_bytes => {}
                    Some(_) if batch.is_empty() => {
                        rotate = true;
                        break;
                    }
                    _ => break,
                }
                let Some(q) = state.queue.pop() else { break };
                state.stats.queue_wait.record(q.enqueued.elapsed());
                bytes += q.frame.len();
                batch.push(q);
            }
            if batch.is_empty() && room_frames == 0 && state.queue.next_len().is_some() {
                rotate = true;
            }
            state.stats.queued = state.queue.len();
            (batch, rotate)
        };
        if rotate {
            // The next frame does not fit the open stream: the next
            // stream takes it.
            if let Some(stream) = open.take() {
                stream.finish();
            }
            continue;
        }
        if batch.is_empty() {
            match open.take() {
                None => link.notify[idx].notified().await,
                Some(stream) => {
                    if timeout(linger, link.notify[idx].notified()).await.is_ok() {
                        open = Some(stream);
                    } else {
                        // Nothing more within the linger: finish it, and
                        // wait to be woken as before. What a held wake-up
                        // queued meanwhile waits for its release
                        // (task-d115, lever 8).
                        stream.finish();
                        link.notify[idx].notified().await;
                    }
                }
            }
            continue;
        }
        let picked = Instant::now();
        let frames = batch.len() as u64;
        let bytes: usize = batch.iter().map(|q| q.frame.len()).sum();
        let Ok(dest_permit) = acquire_finishing(&link.budget, lane, bytes, &mut open).await else {
            continue;
        };
        let Ok(node_permit) = acquire_finishing(&shared.node_budget, lane, bytes, &mut open).await
        else {
            continue;
        };
        // In flight now: the batch's queued bytes are counted there from
        // here (#312 finding 5).
        for q in &mut batch {
            q.resident = None;
        }
        // A batch is lost whole: a refused stream loses every frame in
        // it, and they are counted as frames lost, so a saturated peer
        // does not read as a quiet one.
        let lost = || {
            let mut state = link.lanes[idx].lock().unwrap();
            state.stats.refused += frames;
            if peer.class == Class::Peer {
                Traffic::add(&shared.traffic.sent_lost, frames);
                Traffic::add(&shared.traffic.sent_lost_streams, 1);
            }
        };
        let mut stream = match open.take() {
            Some(stream) => stream,
            None => {
                let open_permit = link.opens.acquire().await;
                // An API lane advertises no unidirectional streams and its
                // peer consumes bidirectional ones, so opening a uni
                // stream there would wait for credit that never comes and
                // lose the frame. Each class opens what its lane carries.
                let opened = timeout(shared.limits.frame_timeout, async {
                    match peer.class {
                        Class::Peer => peer.conn.open_uni().await,
                        Class::Api => peer.conn.open_bi().await.map(|(send, _recv)| send),
                    }
                })
                .await;
                let send = match opened {
                    Ok(Ok(s)) => s,
                    _ => {
                        // The connection is gone or credit never came: a
                        // transport loss, counted, never buffered.
                        lost();
                        continue;
                    }
                };
                if peer.class == Class::Peer {
                    Traffic::add(&shared.traffic.sent_streams, 1);
                }
                OpenStream {
                    send,
                    frames: 0,
                    bytes: 0,
                    permits: Vec::new(),
                    open: open_permit,
                }
            }
        };
        {
            let mut state = link.lanes[idx].lock().unwrap();
            state.stats.credit_wait.record(picked.elapsed());
            state.stats.frames += frames;
            state.stats.bytes += bytes as u64;
        }
        if peer.class == Class::Peer {
            Traffic::add(&shared.traffic.sent_frames, frames);
            Traffic::add(&shared.traffic.sent_bytes, bytes as u64);
        }
        // The deadline covers the write. A peer that completes the open
        // and then grants no more flow-control credit would otherwise
        // leave the write pending forever and stall this lane's sender
        // behind it. One write for the batch: the frames go to QUIC as
        // they are, without being copied together.
        let mut chunks: Vec<bytes::Bytes> = batch
            .into_iter()
            .map(|q| bytes::Bytes::from(q.frame))
            .collect();
        let written = timeout(
            shared.limits.frame_timeout,
            stream.send.write_all_chunks(&mut chunks),
        )
        .await;
        if !matches!(written, Ok(Ok(()))) {
            // The batch is lost, and the stream is reset with it: QUIC may
            // have taken a prefix of this batch, and a stream finished
            // there would end inside a frame (#406 flake). The stream
            // keeps its slot and every batch's bytes, this one's included,
            // counted until it ends, as a stream finished whole does
            // (#410 review).
            lost();
            stream.permits.push((dest_permit, node_permit));
            stream.reset();
            continue;
        }
        stream.frames += frames as usize;
        stream.bytes += bytes;
        // The bytes stay counted against both budgets until the peer
        // acknowledges them or the stream ends otherwise.
        stream.permits.push((dest_permit, node_permit));
        if linger.is_zero() || stream.frames >= most_frames || stream.bytes >= most_bytes {
            stream.finish();
        } else {
            open = Some(stream);
        }
    }
}

fn frame_reason(e: FrameError) -> CloseReason {
    match e {
        FrameError::Timeout => CloseReason::Timeout,
        FrameError::Stream(s) => CloseReason::Transport(s),
        other => CloseReason::Malformed(format!("{other:?}")),
    }
}

fn peer_certs(conn: &quinn::Connection) -> Result<Vec<CertificateDer<'static>>, CloseReason> {
    conn.peer_identity()
        .and_then(|id| id.downcast::<Vec<CertificateDer<'static>>>().ok())
        .map(|v| *v)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| CloseReason::Rejected("no certificate".into()))
}

fn negotiated_class(conn: &quinn::Connection) -> Result<Class, CloseReason> {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|d| d.protocol)
        .and_then(|p| Class::of_alpn(&p))
        .ok_or_else(|| CloseReason::Rejected("alpn".into()))
}

async fn close_connection(
    conn: &quinn::Connection,
    control: Option<&mut SendStream>,
    reason: &CloseReason,
) {
    let code = reason.code();
    if let Some(send) = control
        && let Ok(reason_bytes) = BoundedBytes::new(b"closed".to_vec())
        && let Ok(frame) = MessageV1::Close(CloseV1 {
            code: code as u16,
            reason: reason_bytes,
        })
        .encode()
    {
        let _ = timeout(Duration::from_millis(200), send.write_all(&frame)).await;
    }
    conn.close(VarInt::from_u32(code as u32), b"");
}

async fn accept_loop(endpoint: quinn::Endpoint, shared: Arc<Shared>) {
    while let Some(incoming) = endpoint.accept().await {
        // An attempt proves its address before it is given anything
        // (#390; [`Limits::retry`]): a Retry holds no state here, so an
        // attempt from an address its sender does not hold ends at it.
        // One that comes back with the Retry's token is validated.
        if shared.limits.retry && !incoming.remote_address_validated() {
            match incoming.retry() {
                Ok(()) => Traffic::add(&shared.traffic.retries, 1),
                // Not a state a Retry may answer: refused, as one is
                // when the endpoint is full.
                Err(e) => e.into_incoming().refuse(),
            }
            continue;
        }
        let Ok(permit) = shared.accept_permits.clone().try_acquire_owned() else {
            incoming.refuse();
            continue;
        };
        let shared = shared.clone();
        tokio::spawn(async move {
            let _permit = permit;
            serve_incoming(shared, incoming).await;
        });
    }
}

async fn serve_incoming(shared: Arc<Shared>, incoming: quinn::Incoming) {
    let id = shared.next_id();
    // Read before the handshake: a renewal only ever moves it later, so
    // a leaf swapped in while this handshake runs can only make the
    // bound early, never late.
    let until = shared.serving_until();
    if unix_millis() >= until.saturating_mul(1000) {
        // This endpoint's own leaf has ended: nothing is accepted under
        // it, whoever is asking.
        incoming.refuse();
        shared.try_emit(TransportEvent::Closed {
            connection: id,
            lane: None,
            reason: CloseReason::Expired,
        });
        return;
    }
    // Closes before negotiation are not waited for (task-d122): an
    // unauthenticated party can cause them at will, and waiting on the
    // runtime here would hold the accept permit while it does.
    let conn = match timeout(shared.limits.handshake_timeout, incoming).await {
        Ok(Ok(c)) => c,
        Ok(Err(e)) => {
            shared.try_emit(TransportEvent::Closed {
                connection: id,
                lane: None,
                reason: CloseReason::Transport(e.to_string()),
            });
            return;
        }
        Err(_) => {
            shared.try_emit(TransportEvent::Closed {
                connection: id,
                lane: None,
                reason: CloseReason::Timeout,
            });
            return;
        }
    };
    match negotiate_incoming(&shared, &conn).await {
        Ok(Negotiated {
            class,
            lane,
            identity,
            control,
            unbound: None,
        }) => {
            let peer = Peer::new(
                id,
                conn.clone(),
                class,
                lane,
                identity.clone(),
                true,
                &shared,
            );
            spawn_expiry(&shared, &peer, until);
            shared.register(peer.clone());
            shared
                .emit(TransportEvent::Connected {
                    connection: id,
                    class,
                    lane,
                    identity,
                    remote: conn.remote_address(),
                })
                .await;
            tokio::spawn(watch_control(peer.clone(), control));
            serve(shared, peer).await;
        }
        // No certificate: nothing reaches the runtime until a bind passes
        // the gate (task-d122).
        Ok(Negotiated {
            class,
            lane,
            identity,
            control,
            unbound: Some((place, deadline)),
        }) => {
            let peer = Peer::new(id, conn.clone(), class, lane, identity, true, &shared);
            peer.hold_unbound(place, shared.limits.lanes[lane.index()]);
            tokio::spawn(watch_control(peer.clone(), control));
            if admit_bind(&shared, &peer, until, deadline).await {
                serve(shared, peer).await;
            }
        }
        Err((reason, control)) => {
            let mut control = control;
            close_connection(&conn, control.as_mut(), &reason).await;
            shared.try_emit(TransportEvent::Closed {
                connection: id,
                lane: None,
                reason,
            });
        }
    }
}

/// A connection negotiated: its class, lane and identity, its control
/// stream, and, for an API connection without a certificate, its place
/// under the unbound cap and when its bind deadline falls (task-d122).
struct Negotiated {
    class: Class,
    lane: Lane,
    identity: BoundIdentity,
    control: ControlStream,
    unbound: Option<(Place, Instant)>,
}

/// The longest `Close` frame, length field included: the header, the
/// code, the reason's length prefix and the longest reason, with room to
/// spare. Nothing longer may sit on a control stream after `Hello`
/// (task-d122).
const MAX_CLOSE_FRAME: usize = 8 + 16 + MAX_REASON_BYTES;

/// Take the first and only stream an API connection without a client
/// certificate may open before it binds, and pass its `Bind` to the
/// runtime only if the gate does (task-d122; see [`crate::gate`]).
///
/// A connection refused here is closed, and its place freed, without the
/// runtime hearing of it. One that passes is registered and announced,
/// its bind emitted as a request whose responder raises it to its lane
/// when the runtime acknowledges the binding; true then.
async fn admit_bind(shared: &Arc<Shared>, peer: &Arc<Peer>, until: u64, deadline: Instant) -> bool {
    let left = || deadline.saturating_duration_since(Instant::now());
    let (send, mut recv) = match timeout(left(), peer.conn.accept_bi()).await {
        Ok(Ok(streams)) => streams,
        Ok(Err(_)) => {
            peer.unbound.lock().unwrap().take();
            return false;
        }
        Err(_) => {
            peer.refuse_unbound(CloseCode::Timeout, "");
            return false;
        }
    };
    let admit = Admit {
        kind: Some(KIND_SESSION_BIND),
        max_len: SESSION_BIND_MAX_FRAME,
    };
    let frame = match read_admitted(&mut recv, left(), admit).await {
        Ok(frame) if frame.version == SESSION_BIND_VERSION => frame,
        Err(FrameError::Timeout) => {
            peer.refuse_unbound(CloseCode::Timeout, "");
            return false;
        }
        Ok(_) | Err(_) => {
            peer.refuse_unbound(CloseCode::Protocol, "");
            return false;
        }
    };
    // A node that does not take binds now says so before it reads the
    // credential, so it answers every token alike and spends nothing on
    // one (#323's order).
    if !shared.binds_fresh() {
        peer.refuse_unbound(CloseCode::Rejected, BIND_UNAVAILABLE);
        return false;
    }
    let gate = shared.gate.read().unwrap().clone();
    match gate.map_or(BindCheck::Pass, |gate| gate.check(&frame)) {
        BindCheck::Pass => {}
        BindCheck::Refused => {
            peer.refuse_unbound(CloseCode::Rejected, BIND_REFUSED);
            return false;
        }
        BindCheck::Unavailable => {
            peer.refuse_unbound(CloseCode::Rejected, BIND_UNAVAILABLE);
            return false;
        }
    }
    spawn_expiry(shared, peer, until);
    shared.register(peer.clone());
    shared
        .emit(TransportEvent::Connected {
            connection: peer.id,
            class: peer.class,
            lane: peer.lane,
            identity: peer.identity.clone(),
            remote: peer.conn.remote_address(),
        })
        .await;
    shared
        .emit(TransportEvent::ApiRequest {
            connection: peer.id,
            lane: peer.lane,
            identity: peer.identity.clone(),
            frame,
            responder: Responder {
                send,
                lane: peer.lane,
                link: shared.link(Shared::link_key(peer)),
                node: shared.node_budget.clone(),
                deadline: shared.limits.frame_timeout,
                received: Instant::now(),
                binding: BindHold {
                    peer: Some(peer.clone()),
                    grace: shared.limits.bind_deadline,
                },
            },
        })
        .await;
    true
}

async fn negotiate_incoming(
    shared: &Shared,
    conn: &quinn::Connection,
) -> Result<Negotiated, (CloseReason, Option<SendStream>)> {
    let class = negotiated_class(conn).map_err(|r| (r, None))?;
    // The peer plane is mutually authenticated. The native API plane
    // authenticates this server and authorizes work by the session
    // binding a client presents above this layer, so a client
    // certificate is optional there; which roles that covers is decided
    // once `Hello` declares one.
    let certs = match peer_certs(conn) {
        Ok(certs) => Some(certs),
        Err(reason) => match class {
            Class::Api => None,
            Class::Peer => return Err((reason, None)),
        },
    };
    // Without a certificate the caller is nobody yet (task-d122): it
    // takes a place under the unbound cap, and one of its address's
    // (#390), or is closed now, and one deadline, from here, covers its
    // `Hello` and its bind.
    let unbound = match certs {
        Some(_) => None,
        None => {
            let Some(address) = shared.address_places.take(conn.remote_address().ip()) else {
                Traffic::add(&shared.traffic.refused_per_address, 1);
                return Err((CloseReason::Rejected("unbound per address".into()), None));
            };
            match shared.unbound.clone().try_acquire_owned() {
                Ok(cap) => Some((
                    Place {
                        _cap: cap,
                        _address: address,
                    },
                    Instant::now() + shared.limits.bind_deadline,
                )),
                Err(_) => return Err((CloseReason::Rejected("unbound".into()), None)),
            }
        }
    };
    let wait = || {
        unbound
            .as_ref()
            .map_or(shared.limits.handshake_timeout, |(_, deadline)| {
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(shared.limits.handshake_timeout)
            })
    };
    let (mut send, recv) = match timeout(wait(), conn.accept_bi()).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return Err((CloseReason::Transport(e.to_string()), None)),
        Err(_) => return Err((CloseReason::Timeout, None)),
    };
    let mut control = ControlStream::new(recv);
    // The first frame is `Hello`, and no longer than its class allows,
    // known from its header before anything past it is read (task-d122).
    let hello_only = Admit {
        kind: Some(MessageKind::Hello as u16),
        max_len: 4 + KindRange::Negotiation.max_frame_length() as usize,
    };
    let frame = match control.next_admitted(wait(), hello_only).await {
        Ok(f) => f,
        Err(e) => return Err((frame_reason(e), Some(send))),
    };
    let hello = match decode(&frame) {
        Ok(MessageV1::Hello(h)) => h,
        Ok(_) => {
            return Err((
                CloseReason::Malformed("first frame not hello".into()),
                Some(send),
            ));
        }
        Err(e) => return Err((CloseReason::Malformed(format!("{e:?}")), Some(send))),
    };
    if hello.cluster_id != shared.cluster {
        return Err((CloseReason::Rejected("cluster".into()), Some(send)));
    }
    if hello.domain_id != shared.domain {
        return Err((CloseReason::Rejected("domain".into()), Some(send)));
    }
    if role_class(hello.role) != class {
        return Err((CloseReason::Rejected("role class".into()), Some(send)));
    }
    if class == Class::Peer && hello.incarnation.is_none() {
        return Err((CloseReason::Rejected("incarnation".into()), Some(send)));
    }
    let lane = match lane_of_hello(&hello) {
        Ok(l) => l,
        Err(e) => return Err((CloseReason::Rejected(format!("lane {e:?}")), Some(send))),
    };
    let bound = match &certs {
        Some(certs) => match shared.binder.bind(certs, &hello) {
            Ok(b) => b,
            Err(e) => {
                // Counted here, on the node that refused it: the peer
                // learns only the refusal, and until a prepared transition
                // names a staged learner (task-d39) this one means an
                // issuer signed what it never should.
                if e == crate::BindError::NonVoterNamesVoter {
                    Traffic::add(&shared.traffic.refused_voter_names, 1);
                }
                return Err((CloseReason::Rejected(format!("{e:?}")), Some(send)));
            }
        },
        // Without a certificate only `Client` is admissible: a frontend
        // or Kine collector acts for other principals and must prove
        // that with mutual TLS. An anonymous client is bound to nothing
        // but its connection; every request it makes is refused until a
        // session binding authorizes it, and no replica identity or
        // provenance is ever derived from it.
        None if hello.role == PeerRole::Client => BoundIdentity {
            role: PeerRole::Client,
            replica: None,
            incarnation: None,
            collector_of: None,
            capabilities: Vec::new(),
        },
        None => {
            return Err((
                CloseReason::Rejected("client certificate".into()),
                Some(send),
            ));
        }
    };
    let mut granted: Vec<u16> = hello
        .capabilities
        .as_slice()
        .iter()
        .copied()
        .filter(|c| {
            shared.capabilities.contains(c)
                || (*c == CAPABILITY_FRAMES_PER_STREAM
                    && class == Class::Peer
                    && shared.limits.stream_frames > 1)
                || (*c == CAPABILITY_FRESHNESS_PROGRESS && class == Class::Api)
        })
        .collect();
    granted.push(lane.capability());
    granted.sort_unstable();
    granted.dedup();
    let ack = match BoundedVec::new(granted.clone()).map(|capabilities| {
        MessageV1::HelloAck(HelloAckV1 {
            capabilities,
            max_inflight: shared.limits.max_inflight,
        })
        .encode()
    }) {
        Ok(Ok(bytes)) => bytes,
        _ => return Err((CloseReason::Malformed("hello ack".into()), Some(send))),
    };
    // The lane's stream limits and send window apply from here on, and its
    // receive window once the connection is registered (task-d171);
    // for a connection without a certificate, from its `BindAck`
    // (task-d122). The per-stream receive window stays the handshake's
    // (#312 finding 4).
    if unbound.is_none() {
        lane::apply_to_connection(conn, &shared.limits.lanes[lane.index()]);
        let floor = lane::window_floor(lane, bound.role, &shared.limits);
        lane::set_window_floor(conn.congestion_state(), floor);
    }
    // The `HelloAck` is written within the same wait: a caller that grants
    // the control stream no credit would otherwise hold its place past the
    // bind deadline, and an unbound place is what anonymous callers share
    // (#334 review).
    match timeout(wait(), send.write_all(&ack)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err((CloseReason::Transport(e.to_string()), None)),
        Err(_) => return Err((CloseReason::Timeout, None)),
    }
    // The control stream stays open: `Close` travels on it. The send half
    // is parked with the connection (dropping it would finish the stream).
    tokio::spawn(park_control(send, conn.clone()));
    Ok(Negotiated {
        class,
        lane,
        identity: BoundIdentity {
            role: bound.role,
            replica: bound.replica,
            incarnation: bound.incarnation,
            collector_of: bound.collector_of,
            capabilities: granted,
        },
        control,
        unbound,
    })
}

/// Keep the control send half alive until the connection closes.
async fn park_control(send: SendStream, conn: quinn::Connection) {
    let _send = send;
    conn.closed().await;
}

/// Serve a negotiated connection until it closes.
async fn serve(shared: Arc<Shared>, peer: Arc<Peer>) {
    let reason = loop {
        // A connection whose bind is with the runtime opens nothing else
        // until it is acknowledged (task-d122): another stream closes it.
        if peer.is_unbound() {
            tokio::select! {
                biased;
                () = peer.bound.notified() => continue,
                accepted = peer.conn.accept_bi() => match accepted {
                    Ok(_) => {
                        *peer.close_reason.lock().unwrap() =
                            Some(CloseReason::Malformed("stream before bind".into()));
                        peer.refuse_unbound(CloseCode::Protocol, "");
                        continue;
                    }
                    Err(e) => break e,
                },
            }
        }
        // This side dialed: streams the peer opens carry its output to
        // us, never requests of ours to serve. Each waits for its reader
        // once its header says how much of the window it may fill.
        if peer.class == Class::Api && !peer.accepted {
            match peer.conn.accept_bi().await {
                Ok((_send, recv)) => {
                    tokio::spawn(read_delivery(shared.clone(), peer.clone(), recv));
                }
                Err(e) => break e,
            }
            continue;
        }
        // A reader permit is taken before the stream is accepted, so a
        // stalled consumer stops acceptance rather than growing a backlog.
        let permit = peer
            .readers
            .clone()
            .acquire_owned()
            .await
            .expect("reader semaphore never closes");
        match peer.class {
            Class::Peer => match peer.conn.accept_uni().await {
                Ok(recv) => {
                    Traffic::add(&shared.traffic.received_streams, 1);
                    tokio::spawn(read_uni(shared.clone(), peer.clone(), recv, permit));
                }
                Err(e) => break e,
            },
            Class::Api => match peer.conn.accept_bi().await {
                Ok((send, recv)) => {
                    tokio::spawn(read_request(
                        shared.clone(),
                        peer.clone(),
                        send,
                        recv,
                        permit,
                    ));
                }
                Err(e) => break e,
            },
        }
    };
    let recorded = peer.close_reason.lock().unwrap().take();
    let reason = recorded.unwrap_or_else(|| match reason {
        quinn::ConnectionError::LocallyClosed => CloseReason::Shutdown,
        quinn::ConnectionError::ApplicationClosed(a) => CloseReason::PeerClosed {
            code: u16::try_from(a.error_code.into_inner()).unwrap_or(u16::MAX),
        },
        other => CloseReason::Transport(other.to_string()),
    });
    shared.deregister(&peer);
    shared
        .emit(TransportEvent::Closed {
            connection: peer.id,
            lane: Some(peer.lane),
            reason,
        })
        .await;
}

/// Watch the control stream for an orderly `Close`.
async fn watch_control(peer: Arc<Peer>, mut control: ControlStream) {
    // After `Hello` only a `Close` travels here, so nothing longer is read
    // (task-d122): a partial frame left on the stream holds no more.
    let close_only = Admit {
        kind: Some(MessageKind::Close as u16),
        max_len: MAX_CLOSE_FRAME,
    };
    loop {
        match control
            .next_admitted(Duration::from_secs(3600), close_only)
            .await
        {
            Ok(frame) => match decode(&frame) {
                Ok(MessageV1::Close(c)) => {
                    *peer.close_reason.lock().unwrap() =
                        Some(CloseReason::PeerClosed { code: c.code });
                    peer.conn
                        .close(VarInt::from_u32(CloseCode::Orderly as u32), b"");
                    return;
                }
                _ => {
                    *peer.close_reason.lock().unwrap() =
                        Some(CloseReason::Malformed("control frame".into()));
                    peer.conn
                        .close(VarInt::from_u32(CloseCode::Protocol as u32), b"");
                    return;
                }
            },
            Err(FrameError::Timeout) => continue,
            Err(FrameError::Stream(_)) | Err(FrameError::Truncated) => return,
            Err(e) => {
                *peer.close_reason.lock().unwrap() = Some(CloseReason::Malformed(format!("{e:?}")));
                peer.conn
                    .close(VarInt::from_u32(CloseCode::Protocol as u32), b"");
                return;
            }
        }
    }
}

async fn read_uni(
    shared: Arc<Shared>,
    peer: Arc<Peer>,
    recv: RecvStream,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    let _held = permit;
    let mut stream = FrameStream::new(
        recv,
        &peer.arrivals,
        Some((&shared.receive_budget, peer.lane)),
    );
    // A link that granted several frames a stream reads them until the
    // stream ends (task-d61); any other reads exactly one, and a byte
    // after it is a violation, as it always was.
    if !peer.batched {
        match stream.only_frame(shared.limits.frame_timeout).await {
            Ok((frame, held)) => {
                let _ = deliver_peer_frame(&shared, &peer, frame, held).await;
            }
            Err(FrameError::Stream(_)) => {}
            Err(e) => close_on(&peer, frame_reason(e)),
        }
        return;
    }
    let mut read = 0usize;
    loop {
        match stream.next_frame(shared.limits.frame_timeout).await {
            Ok(Some((frame, held))) => {
                read += 1;
                if read > MAX_FRAMES_PER_STREAM {
                    close_on(
                        &peer,
                        CloseReason::Malformed(format!(
                            "more than {MAX_FRAMES_PER_STREAM} frames on a peer stream"
                        )),
                    );
                    return;
                }
                if !deliver_peer_frame(&shared, &peer, frame, held).await {
                    return;
                }
            }
            // An empty stream carried no frame at all: as truncated as
            // one that ended inside its frame.
            Ok(None) if read == 0 => {
                close_on(&peer, frame_reason(FrameError::Truncated));
                return;
            }
            Ok(None) | Err(FrameError::Stream(_)) => return,
            Err(e) => {
                close_on(&peer, frame_reason(e));
                return;
            }
        }
    }
}

/// Hand one frame read from a peer stream inward, or close the
/// connection if it is not peer evidence this build reads. Whether to
/// read on.
async fn deliver_peer_frame(
    shared: &Shared,
    peer: &Peer,
    frame: coord_types::wire_v1::Frame,
    held: Option<BytesPermit>,
) -> bool {
    // The frame reader checks lengths and class limits, not what the
    // frame is. A peer stream carries peer evidence of a version this
    // build understands and nothing else; anything else is a protocol
    // violation and closes the connection rather than reaching
    // consensus as authenticated input.
    if frame.kind != KIND_PEER_EVIDENCE || frame.version != PEER_EVIDENCE_VERSION {
        close_on(
            peer,
            CloseReason::Malformed(format!(
                "peer frame kind {:#06x} version {}",
                frame.kind, frame.version
            )),
        );
        return false;
    }
    Traffic::add(&shared.traffic.received_frames, 1);
    Traffic::add(
        &shared.traffic.received_bytes,
        (coord_types::wire_v1::HEADER_LEN + frame.payload.len()) as u64,
    );
    let (Some(replica), Some(incarnation)) = (peer.identity.replica, peer.identity.incarnation)
    else {
        return false;
    };
    shared
        .emit_held(
            TransportEvent::PeerFrame {
                connection: peer.id,
                lane: peer.lane,
                provenance: PeerProvenance::from_transport(
                    replica,
                    incarnation,
                    peer.identity.role,
                    peer.id.0,
                ),
                kind: frame.kind,
                version: frame.version,
                payload: frame.payload,
            },
            held,
        )
        .await;
    true
}

/// Record why `peer` is being closed and close it.
fn close_on(peer: &Peer, reason: CloseReason) {
    let code = reason.code();
    *peer.close_reason.lock().unwrap() = Some(reason);
    peer.conn.close(VarInt::from_u32(code as u32), b"");
}

/// Close `peer` when its credential ends, when the credential this end
/// presented on it ends (`local_until`, unix seconds), or at its age cap,
/// whichever comes first (task-58, task-d02; design Sections 10.4, 20.4).
///
/// Both ends were authenticated once, at the handshake, and each by a
/// credential with an end. A connection that outlived this end's leaf
/// would go on carrying frames from a node whose credential nobody
/// vouches for any more -- the peer's own bound says the same thing
/// from the other side, but only where the peer enforces one. A node
/// that renews has put a newer leaf into service long before the old one
/// ends, so what closes here is a connection the peer then re-dials
/// under the new one; a node that does not renew stops serving at its
/// leaf's end rather than half-serving past it.
///
/// Racing the connection's own close keeps the task's life the
/// connection's life: a cap measured in hours would otherwise leave one
/// sleeping task per connection ever made.
fn spawn_expiry(shared: &Arc<Shared>, peer: &Arc<Peer>, local_until: u64) {
    let local = Duration::from_millis(
        local_until
            .saturating_mul(1000)
            .saturating_sub(unix_millis()),
    );
    let life = shared.credential_life(&peer.conn).min(local);
    let peer = peer.clone();
    tokio::spawn(async move {
        tokio::select! {
            () = tokio::time::sleep(life) => {}
            _ = peer.conn.closed() => return,
        }
        // Never over a reason already recorded: a connection that was
        // closed for a protocol violation is reported as that, and the
        // deadline merely arrived afterwards.
        let mut recorded = peer.close_reason.lock().unwrap();
        if recorded.is_none() {
            *recorded = Some(CloseReason::Expired);
        }
        drop(recorded);
        peer.conn
            .close(VarInt::from_u32(CloseCode::Expired as u32), b"credential");
    });
}

/// Close a connection that lost its lane slot.
///
/// It is reported as `Replaced` whichever way it lost: from the far
/// end's point of view a connection that lost the slot and a connection
/// that was displaced are the same event, and a peer that dialled again
/// finds the link held by the connection both ends agreed on.
fn close_losing(peer: &Peer) {
    *peer.close_reason.lock().unwrap() = Some(CloseReason::Replaced);
    peer.conn
        .close(VarInt::from_u32(CloseCode::Orderly as u32), b"replaced");
}

/// Whether a client may open a request stream with this message. Replies
/// and handshake messages never originate at a client.
const fn client_request(message: &MessageV1) -> bool {
    matches!(
        message,
        MessageV1::Request(_)
            | MessageV1::ResolveRequest(_)
            | MessageV1::WatchOpen(_)
            | MessageV1::WatchClose(_)
    )
}

/// Read one frame the peer delivered on an API connection this side
/// dialed, and hand it to the runtime as it arrived.
async fn read_delivery(shared: Arc<Shared>, peer: Arc<Peer>, recv: RecvStream) {
    // A delivery takes no receive budget, as a request or a peer frame
    // does (#406 review). It arrives on a connection this side dialed, so
    // the runtime waiting on it is the caller, which may be awaiting an
    // answer on the same connection and taking no events meanwhile:
    // deliveries that kept their turn for a budget only the runtime frees
    // would hold the answer back. Deliveries stay bounded as before, by
    // the lane's event queue and its readers, and come only from a node
    // this side chose to dial.
    let mut stream = FrameStream::new(recv, &peer.arrivals, None);
    // With every reader waiting for that queue, one more delivery stays
    // unread past its header. The window is widened for it, as for a frame
    // that waits for its turn, so that it does not hold an answer back
    // either (#470 review). It waits as long as the caller does, outside
    // the frame deadline. The streams the node may have open bound how
    // many wait so.
    let read = async {
        let unread = stream.header(shared.limits.frame_timeout).await?;
        let reader = match peer.readers.try_acquire() {
            Ok(reader) => reader,
            Err(_) => {
                let _waits = peer
                    .arrivals
                    .wait(unread)
                    .map_err(|crate::arrive::NoRoom| FrameError::NoRoom)?;
                tokio::select! {
                    reader = peer.readers.acquire() => {
                        reader.expect("reader semaphore never closes")
                    }
                    () = peer.arrivals.closed() => {
                        return Err(FrameError::Stream("connection closed".into()));
                    }
                }
            }
        };
        let (frame, _) = stream.only_frame(shared.limits.frame_timeout).await?;
        Ok((frame, reader))
    };
    match read.await {
        Ok((frame, _reader)) => {
            shared
                .emit(TransportEvent::ApiDelivery {
                    connection: peer.id,
                    lane: peer.lane,
                    // The same binding the connection was admitted
                    // under, not anything the frame says.
                    provenance: peer.identity.replica.and_then(|replica| {
                        peer.identity.incarnation.map(|incarnation| {
                            PeerProvenance::from_transport(
                                replica,
                                incarnation,
                                peer.identity.role,
                                peer.id.0,
                            )
                        })
                    }),
                    identity: peer.identity.clone(),
                    frame,
                })
                .await;
        }
        Err(FrameError::Stream(_)) => {}
        Err(e) => {
            let reason = frame_reason(e);
            *peer.close_reason.lock().unwrap() = Some(reason.clone());
            peer.conn.close(VarInt::from_u32(reason.code() as u32), b"");
        }
    }
}

async fn read_request(
    shared: Arc<Shared>,
    peer: Arc<Peer>,
    mut send: SendStream,
    recv: RecvStream,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    let _reader = permit;
    let budget = Some((&shared.receive_budget, peer.lane));
    match FrameStream::new(recv, &peer.arrivals, budget)
        .only_frame(shared.limits.frame_timeout)
        .await
    {
        Ok((frame, held)) => {
            let received = Instant::now();
            // Decode here, at the boundary, and accept only what a client
            // may open a request stream with. Emitting an undecodable
            // frame, a server-origin message or a handshake message as an
            // API request would make the malformed-frame contract the duty
            // of every consumer downstream.
            //
            // The session binding is the one exception, and an enumerated
            // one: it is a raw kind whose payload belongs to
            // `coord-session`, so this crate cannot decode it and checks
            // the kind and version instead. Admitting it here is what lets
            // a connection bind at all; everything else still has to
            // decode to a client request.
            let reason = if frame.kind == KIND_SESSION_BIND {
                (frame.version != SESSION_BIND_VERSION).then(|| {
                    CloseReason::Malformed(format!("bind frame version {}", frame.version))
                })
            } else if frame.kind == KIND_COLLECTOR_READ {
                // A collector's read for the leader it follows (task-d50):
                // the third enumerated raw kind, admitted on the same
                // terms as a submission, since it carries a request made
                // under somebody else's session.
                if !peer.identity.role.may_submit_for_clients() {
                    Some(CloseReason::Rejected("read".into()))
                } else if frame.version != COLLECTOR_READ_VERSION {
                    Some(CloseReason::Malformed(format!(
                        "read frame version {}",
                        frame.version
                    )))
                } else {
                    None
                }
            } else if frame.kind == KIND_COLLECTOR_FRESHNESS {
                // A voter's freshness ask for the leader it follows
                // (#320): the fourth enumerated raw kind, admitted on the
                // read's terms. Its answer says how far that leader had
                // executed, which only a frontend with a voter beside it
                // has a use for.
                if !peer.identity.role.may_submit_for_clients() {
                    Some(CloseReason::Rejected("freshness".into()))
                } else if frame.version != COLLECTOR_FRESHNESS_VERSION
                    && frame.version != COLLECTOR_FRESHNESS_PROGRESS_VERSION
                {
                    Some(CloseReason::Malformed(format!(
                        "freshness frame version {}",
                        frame.version
                    )))
                } else {
                    None
                }
            } else if frame.kind == KIND_COLLECTOR_SUBMIT {
                // A trusted collector's submission: the second
                // enumerated raw kind, and the only one whose admission
                // depends on who is asking. Its payload carries
                // admission claims minted for somebody else's session,
                // so a peer that may not speak for other principals may
                // not open the stream at all -- and the role that
                // decides is the bound one from the peer's certificate,
                // never anything the frame says. The claims are still
                // checked, and the receipt still minted, at the
                // collector boundary; this only keeps the stream itself
                // out of reach of a client.
                if !peer.identity.role.may_submit_for_clients() {
                    Some(CloseReason::Rejected("submit".into()))
                } else if !COLLECTOR_SUBMIT_VERSIONS.contains(&frame.version) {
                    Some(CloseReason::Malformed(format!(
                        "submit frame version {}",
                        frame.version
                    )))
                } else {
                    None
                }
            } else {
                match decode(&frame) {
                    Ok(m) if client_request(&m) => None,
                    Ok(m) => Some(CloseReason::Malformed(format!(
                        "api frame {:?} is not a request",
                        m.kind()
                    ))),
                    Err(e) => Some(CloseReason::Malformed(format!("{e:?}"))),
                }
            };
            if let Some(reason) = reason {
                *peer.close_reason.lock().unwrap() = Some(reason.clone());
                peer.conn.close(VarInt::from_u32(reason.code() as u32), b"");
                return;
            }
            shared
                .emit_held(
                    TransportEvent::ApiRequest {
                        connection: peer.id,
                        lane: peer.lane,
                        identity: peer.identity.clone(),
                        frame,
                        responder: Responder {
                            send,
                            lane: peer.lane,
                            link: shared.link(Shared::link_key(&peer)),
                            node: shared.node_budget.clone(),
                            deadline: shared.limits.frame_timeout,
                            received,
                            binding: BindHold::NONE,
                        },
                    },
                    held,
                )
                .await;
        }
        Err(FrameError::Stream(_)) => {}
        // Refused for now, not for what it is (task-d171): its stream
        // ends, and the connection goes on.
        Err(FrameError::NoRoom) => {
            Traffic::add(&shared.traffic.refused_no_room, 1);
            let _ = send.reset(VarInt::from_u32(0));
        }
        Err(e) => {
            let reason = frame_reason(e);
            *peer.close_reason.lock().unwrap() = Some(reason.clone());
            peer.conn.close(VarInt::from_u32(reason.code() as u32), b"");
        }
    }
}
