//! Static configuration: ALPN classes, bounds and the local TLS identity.

use std::sync::Arc;
use std::time::Duration;

use coord_types::ids::{ClusterId, DomainId, ReplicaId};
use coord_types::wire_v1::PeerRole;
use rustls::RootCertStore;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

use crate::budget::BudgetLimits;
use crate::lane::{Lane, LaneLimits};

/// ALPN of the native API plane (clients, trusted frontends, Kine
/// collectors). Not a registered standard.
pub const ALPN_API: &[u8] = b"coord-api/1";
/// ALPN of the internal peer plane (voters, observers, learners).
pub const ALPN_PEER: &[u8] = b"coord-peer/1";

/// Connection class, decided by the negotiated ALPN.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Class {
    /// Native API.
    Api,
    /// Internal peer plane.
    Peer,
}

impl Class {
    /// The ALPN of the class.
    pub const fn alpn(self) -> &'static [u8] {
        match self {
            Class::Api => ALPN_API,
            Class::Peer => ALPN_PEER,
        }
    }

    /// Classify a negotiated ALPN.
    pub fn of_alpn(alpn: &[u8]) -> Option<Class> {
        if alpn == ALPN_API {
            Some(Class::Api)
        } else if alpn == ALPN_PEER {
            Some(Class::Peer)
        } else {
            None
        }
    }
}

/// Explicit bounds. Every queue, stream count and wait has one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Connections accepted concurrently (further arrivals are refused).
    pub max_connections: usize,
    /// Concurrent unidirectional streams a peer may open on one connection.
    pub max_uni_streams: u32,
    /// Concurrent bidirectional streams a peer may open on one connection.
    pub max_bidi_streams: u32,
    /// TLS handshake plus `Hello` negotiation deadline.
    pub handshake_timeout: Duration,
    /// Deadline for one complete frame on a stream.
    pub frame_timeout: Duration,
    /// QUIC idle timeout.
    pub idle_timeout: Duration,
    /// The longest an authenticated connection may live, whatever its
    /// credential's expiry (task-58; design Section 10.4).
    ///
    /// A cap and not the only bound: a connection also ends when the
    /// credential it was bound under does, where the binder says so.
    /// Whichever comes first ends it, because a warm connection is
    /// authentication that has already happened and a long-lived one is
    /// a decision nobody re-made.
    pub max_connection_age: Duration,
    /// Keep-alive interval (liveness only; never a lease or membership).
    pub keep_alive: Duration,
    /// API connections without a client certificate that may be open and
    /// not yet bound at once (task-d122). They count under
    /// `max_connections` as well, so it leaves at least
    /// `max_connections - max_unbound` places to callers that hold a
    /// certificate or have bound; one beyond it is closed as soon as its
    /// TLS handshake shows it has no certificate.
    pub max_unbound: usize,
    /// How long a connection without a client certificate has, from the
    /// end of its TLS handshake, to send `Hello` and a `Bind` whose token
    /// verifies (task-d122). One deadline for all of it, in place of the
    /// separate handshake waits; at it the connection is closed with
    /// [`CloseCode::Timeout`] and its place under `max_unbound` freed.
    ///
    /// [`CloseCode::Timeout`]: crate::CloseCode::Timeout
    pub bind_deadline: Duration,
    /// Places under `max_unbound` that callers from one address may hold
    /// at once (#390). An address is an IPv4 address or an IPv6 /64, the
    /// block one host is usually given; an IPv4 address carried in IPv6
    /// counts as itself. One beyond it is closed as `max_unbound`'s are,
    /// so a flood from one address holds at most this many places, and
    /// holding all of them takes `max_unbound / max_unbound_per_address`
    /// addresses that each answer packets sent to them (see `retry`).
    pub max_unbound_per_address: usize,
    /// Whether a connection attempt must prove its address before the
    /// endpoint spends anything on it (#390). With it, an attempt whose
    /// address is not yet validated is answered with a QUIC Retry, which
    /// costs the endpoint no state and the caller one round trip; only
    /// an attempt that comes back with the Retry's token takes a place
    /// under `max_connections`, gets a TLS handshake and, without a
    /// certificate, a place under `max_unbound`. A party that sends from
    /// addresses it does not hold gets no further than the Retry.
    pub retry: bool,
    /// Depth of each lane's owned event queue; that lane's readers wait
    /// when it is full while the other lanes keep flowing.
    pub event_queue: usize,
    /// Unary requests a peer may keep in flight (`HelloAck.max_inflight`).
    pub max_inflight: u32,
    /// The same for a node that asks on behalf of many callers, a frontend
    /// or a collector: the streams it may have open on its one connection
    /// to the leader, and the leader to it.
    ///
    /// A request holds its stream until it is answered, a round trip and
    /// the domain's own, and what the leader sends back holds one for a
    /// round trip. So this over that time is the most a region can write:
    /// at the 64 a client has, some 300 a second from 100 ms away. The end
    /// that sends has no more open than [`BudgetLimits::max_opens`], and no
    /// more bytes in them than its budget for the destination.
    pub forwarded_requests: u32,
    /// Per-lane stream limits, windows and queues (task-31).
    pub lanes: [LaneLimits; 4],
    /// Shared destination and node byte budgets (task-31).
    pub budget: BudgetLimits,
    /// The most frames a peer lane's sender puts on one stream, where the
    /// link grants [`crate::CAPABILITY_FRAMES_PER_STREAM`] (task-d61).
    /// One, and the endpoint does not offer the capability: each frame
    /// has a stream of its own. Above [`crate::MAX_FRAMES_PER_STREAM`]
    /// it is that.
    pub stream_frames: usize,
    /// The most bytes of frames a peer lane's sender puts on one stream.
    /// A frame larger than this still goes, alone.
    pub stream_bytes: usize,
    /// How long a peer lane's sender keeps a stream open with nothing to
    /// send, where the link grants [`crate::CAPABILITY_FRAMES_PER_STREAM`]
    /// (task-d129). A stream then carries the frames of every turn that
    /// comes within this of the last, up to [`Limits::stream_frames`] and
    /// [`Limits::stream_bytes`], and is finished after; the next turn
    /// opens the next. Zero finishes each stream with the turn that
    /// opened it, as before task-d129. At most half of
    /// [`Limits::frame_timeout`] is used: a receiver closes a connection
    /// whose stream goes a frame timeout without a frame, so this must
    /// stay well under every peer's frame timeout.
    pub stream_linger: Duration,
    /// How often this endpoint asks the other end of each connection to
    /// acknowledge (task-d70). [`AckFrequency::DEFAULT`] by default.
    /// `None` asks nothing, and QUIC's own cadence holds: an ACK every
    /// second ack-eliciting packet, within 25 ms.
    pub ack_frequency: Option<AckFrequency>,
    /// How far out of order this endpoint's packets may arrive before its
    /// loss detection calls the ones overtaken lost. QUIC's own,
    /// [`Reordering::QUIC`], by default.
    pub reordering: Reordering,
    /// The congestion controller every connection of this endpoint runs
    /// for what it sends. [`Congestion::Cubic`] by default.
    pub congestion: Congestion,
    /// What a loss never cuts the congestion window below, in bytes, for
    /// what this endpoint sends to another node of its domain on a lane that
    /// carries the protocol ([`crate::lane::window_floor`]). 0, the default,
    /// leaves it to the controller. A node has [`WINDOW_FLOOR`]
    /// ([`Limits::node`]). A round trip of more than 40 ms raises it, to twice as
    /// much at 92 ms and at most to four times.
    pub window_floor: u64,
    /// The round trip a connection assumes until it has measured one.
    /// `None` keeps quinn's 333 ms (RFC 9002, Section 6.2.2).
    pub initial_rtt: Option<Duration>,
    /// The UDP receive buffer this endpoint's socket asks the kernel for,
    /// in bytes (`SO_RCVBUF`), clamped to the host's cap
    /// (`net.core.rmem_max` on Linux), and not asked where the socket
    /// already reports what the request would give (Linux reports twice
    /// what it is given); `None` leaves the socket's own. What was granted is
    /// [`crate::Transport::socket_buffers`] ([`crate::udp`]).
    pub udp_receive_buffer: Option<usize>,
    /// The UDP send buffer, as [`Limits::udp_receive_buffer`]
    /// (`SO_SNDBUF`, `net.core.wmem_max`).
    pub udp_send_buffer: Option<usize>,
}

/// The acknowledgement cadence an endpoint asks of its peers, through
/// QUIC's acknowledgement-frequency extension (task-d70). A peer that
/// does not support the extension ignores it.
///
/// With about one data datagram per peer per command, an acknowledgement
/// sent after every second packet often has nothing to ride on and
/// travels as a datagram of its own; a higher threshold lets it wait for
/// the reply that follows. The delay is best left to the peer: QUIC's own
/// is 25 ms, so a shorter one sends an acknowledgement sooner, alone, on a
/// connection with little traffic. At threshold 8 and QUIC's delay the
/// runner's five voters sent about a sixth fewer datagrams per command and
/// half the api plane's ACKs, for 4% less CPU per operation (#98). Loss is
/// learned after as many packets more, within the same 25 ms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AckFrequency {
    /// Ack-eliciting packets the peer may receive before it must
    /// acknowledge: zero acknowledges every packet, one every second.
    pub threshold: u32,
    /// The longest the peer may hold an acknowledgement below the
    /// threshold. `None` keeps the peer's own `max_ack_delay`, QUIC's
    /// 25 ms unless it says otherwise. QUIC clamps a delay to at least the
    /// peer's `min_ack_delay` and at most the greater of the path's RTT
    /// and 25 ms.
    pub max_delay: Option<Duration>,
}

impl AckFrequency {
    /// The cadence asked by default: an ACK after eight ack-eliciting
    /// packets, within the peer's own delay (task-d70).
    pub const DEFAULT: AckFrequency = AckFrequency {
        threshold: 8,
        max_delay: None,
    };
}

/// How far out of order a packet may arrive before loss detection calls
/// it lost (#98's +jitter10 cell).
///
/// A sender calls a packet lost once a packet sent after it is
/// acknowledged and either `packets` were sent after it, or it was sent
/// more than `time_eighths / 8` of the round trip earlier (RFC 9002,
/// Section 6.1). Each call is a retransmission and, at most once a round
/// trip, a cut of the congestion window (CUBIC's to 0.7); quinn does not
/// undo a cut it later finds spurious.
///
/// QUIC's thresholds, [`Reordering::QUIC`], are three packets and 9/8.
/// They suit neither a path whose delay jitters nor this transport's
/// acknowledgement cadence:
/// - Jitter reorders: packets sent milliseconds apart swap places, and
///   at a packet or more a millisecond far more than three are overtaken.
/// - [`AckFrequency::DEFAULT`] lets the peer hold an acknowledgement up
///   to its `max_ack_delay` (25 ms), longer than the eighth of a round
///   trip QUIC's time threshold leaves.
///
/// In the packet simulator, a link of 35 ms each way whose delay jitters
/// with a standard deviation of a tenth of it (29 to 41 ms), and which
/// loses nothing, had about 450 of 2,200 packets called lost with CUBIC
/// at QUIC's thresholds, the window cut about 300 times, and 2 s of
/// frames take 46 to 52 s to move. At [`Reordering::BY_TIME`] 6 seeds of
/// 10 called none lost and moved them in 2.0 s; the other 4 called one
/// to seven early, in slow start, and took 4.9 to 6.5 s.
///
/// [`Reordering::BY_TIME`] calls loss by time alone: no count of packets
/// is reached, so a send rate that reorders more packets in the same
/// milliseconds does not change it. RACK (RFC 8985) also calls loss by
/// time once it has seen reordering, but its window is not fixed: it
/// starts at a quarter of the minimum round trip and widens, as
/// retransmissions prove spurious, up to one smoothed round trip, so a
/// packet is called lost between 5/4 and 2 round trips after it was
/// sent. 7/4 sits in that range, fixed. Linux also undoes a window cut
/// that a spurious retransmission caused, and quinn does not, which is
/// why a wide window suits here.
///
/// A real loss is found 7/4 of a round trip after the packet was sent,
/// where QUIC's thresholds find it about one round trip after, once
/// three later packets are acknowledged. So it helps where the path
/// reorders, and costs a little where it only loses. In the same
/// simulator at 1% loss: on a link that keeps order CUBIC moved the
/// frames about as soon either way (medians 6.4 against 7.9 s at a 70 ms
/// round trip, 12.0 against 15.0 s at 140, with a wide spread across
/// seeds), and BBR a little later (2.12 against 2.07 s, 2.32 against
/// 2.18 s); on a link that also jitters, CUBIC 4.9 and 3.8 times sooner
/// (10.1 against 49.7 s, 20.2 against 77.3 s).
///
/// QUIC's stay the default until testing's WAN cells confirm another
/// (#185); a node picks one per run from `COORDD_REORDERING`.
///
/// The thresholds are the sender's, but the receiver decides when an
/// acknowledgement goes: with [`AckFrequency`] set, the peer is asked to
/// acknowledge out of order arrivals at once only when the gap could call
/// a packet lost, `packets - 1` (quinn's advice), and at
/// [`Reordering::BY_TIME`] never ([`Reordering::peer_threshold`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reordering {
    /// Packets sent after a packet, and acknowledged before it, that call
    /// it lost. At least three (RFC 9002).
    pub packets: u32,
    /// The time threshold in eighths of the round trip: a packet is
    /// called lost once this long has passed since it was sent and a
    /// packet sent after it has been acknowledged. Nine is QUIC's 9/8; at
    /// least nine, and from `COORDD_REORDERING` at most
    /// [`Reordering::MAX_TIME_EIGHTHS`].
    pub time_eighths: u32,
}

impl Reordering {
    /// QUIC's own thresholds (RFC 9002, and quinn's defaults): three
    /// packets and 9/8 of the round trip. The default.
    pub const QUIC: Reordering = Reordering {
        packets: 3,
        time_eighths: 9,
    };

    /// Loss by time alone, at 7/4 of the round trip: the thresholds
    /// proposed for a path whose delay jitters.
    pub const BY_TIME: Reordering = Reordering {
        packets: u32::MAX,
        time_eighths: 14,
    };

    /// The widest time threshold a node takes from `COORDD_REORDERING`:
    /// four round trips. Wider, a loss would wait for the probe timeout.
    pub const MAX_TIME_EIGHTHS: u32 = 32;

    /// The time threshold as quinn takes it, a multiple of the round
    /// trip.
    pub fn time_threshold(self) -> f32 {
        self.time_eighths as f32 / 8.0
    }

    /// The reordering threshold asked of the peer with an acknowledgement
    /// cadence: the gap at which an out of order arrival is acknowledged
    /// at once, `packets - 1`, the gap that could call a packet lost
    /// (quinn's advice). With no count of packets ([`Reordering::BY_TIME`])
    /// it is 0, which asks the peer to take no special action for an out
    /// of order arrival.
    pub fn peer_threshold(self) -> u32 {
        if self.packets == u32::MAX {
            0
        } else {
            self.packets.saturating_sub(1)
        }
    }
}

/// The congestion controller a connection runs for what it sends.
///
/// Each end runs its own for its own packets. An accepted connection
/// runs the one its endpoint was configured with, chosen before the
/// peer's `Hello` names the lane, so a node's choice holds for every lane
/// of a plane at both ends only when both ends make it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Congestion {
    /// CUBIC (RFC 9438), quinn's default and this transport's until now:
    /// a loss cuts the window to 0.7, at most once a round trip.
    Cubic,
    /// BBR, quinn's port of quiche's BBRv1, which quinn's documentation
    /// marks experimental. It sizes the window from the bandwidth and the
    /// shortest round trip it has measured, and a loss does not cut it:
    /// while recovering it holds the window to what is in flight. quinn's
    /// pacer spreads the window over the round trip and does not use the
    /// pacing rate BBR computes.
    Bbr,
    /// NewReno (RFC 9002, Section 7): a loss halves the window, at most
    /// once a round trip.
    NewReno,
}

/// The floor under the congestion window of a link between a domain's nodes:
/// 64 KiB (TIP-0003 F6).
///
/// **Why a floor.** Such a link sends less than its window lets it, most of the
/// time. A controller does not widen a window that is not filled, but cuts it for
/// every loss, to 0.7 with CUBIC. So a few losses on a path that is not full
/// leave a window of a few packets, and the next frames wait a round trip for
/// each windowful. With a log that is decided by frame, a voter's callers all
/// wait for its one link to the leader. At 40 ms and 0.1% loss those windows
/// were 5 to 33 KB, and a put's p99 was 162 ms. With the floor it is 85.
///
/// **Why this much.** A path of 10 Mbit/s and 40 ms has 50 KB under way, and a
/// short queue takes the rest of the floor. Offered more than it carries, such a
/// path loses 0.2 to 1.8% of its packets with this floor, 0.1 to 2.8% without
/// one, 11 to 46% with 128 KiB and about half or more with 256 KiB (in the
/// packet simulator, with queues of 20 and 64 KiB). A node takes another floor
/// from `COORDD_WINDOW_FLOOR`.
///
/// **On a longer path** there is more under way at the same rate, and 64 KiB are
/// less of it: 820 KB/s at 80 ms, 470 at 140. So past 40 ms the floor grows with
/// the least round trip seen, by what 10 Mbit/s have under way in the rest of it:
/// 115 KB at 80 ms, 190 KB at 140 and 256 KiB at most.
///
/// **Where it ends.** A path that loses everything for three probe timeouts has
/// no floor until a packet gets through again.
pub const WINDOW_FLOOR: u64 = 64 * 1024;

/// The UDP buffer an endpoint asks for each way by default: 4 MiB,
/// twenty times the 208 KiB Linux gives a socket by default, at which a
/// Jepsen run saw each node drop about 200 to 350 datagrams
/// ([`crate::udp`]). The host's cap still applies.
pub const UDP_BUFFER: usize = 4 << 20;

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_connections: 256,
            max_uni_streams: 256,
            max_bidi_streams: 64,
            handshake_timeout: Duration::from_secs(5),
            frame_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(30),
            max_connection_age: Duration::from_secs(12 * 3600),
            keep_alive: Duration::from_secs(5),
            max_unbound: 64,
            bind_deadline: Duration::from_secs(5),
            max_unbound_per_address: 8,
            retry: true,
            event_queue: 1024,
            max_inflight: 64,
            forwarded_requests: 512,
            lanes: LaneLimits::DEFAULTS,
            budget: BudgetLimits::default(),
            stream_frames: 64,
            stream_bytes: 256 * 1024,
            stream_linger: Duration::from_millis(25),
            ack_frequency: Some(AckFrequency::DEFAULT),
            reordering: Reordering::QUIC,
            congestion: Congestion::Cubic,
            window_floor: 0,
            initial_rtt: None,
            udp_receive_buffer: Some(UDP_BUFFER),
            udp_send_buffer: Some(UDP_BUFFER),
        }
    }
}

impl Limits {
    /// The limits of `lane` for a connection that a `dialer` opened, at
    /// either end: the lane's, with the streams of a node that asks for
    /// many callers ([`Limits::forwarded_requests`]).
    pub fn lane(&self, lane: Lane, dialer: PeerRole) -> LaneLimits {
        let mut limits = self.lanes[lane.index()];
        if lane == Lane::Unary && dialer.may_submit_for_clients() {
            limits.max_bidi_streams = limits.max_bidi_streams.max(self.forwarded_requests);
        }
        limits
    }

    /// The unary requests a `role` is told it may keep in flight.
    pub fn inflight(&self, role: PeerRole) -> u32 {
        if role.may_submit_for_clients() {
            self.max_inflight.max(self.forwarded_requests)
        } else {
            self.max_inflight
        }
    }

    /// The limits a domain node's endpoints run under, on both planes
    /// (task-d82).
    ///
    /// A killed process closes nothing, so a link to it ends only at the
    /// idle timeout, and what the link decides waits that long:
    /// - **The peer plane:** a follower counts itself led while it holds a
    ///   link to the leader it promised. And a voter restarted under its
    ///   incarnation is locked out until then, since its peers keep their
    ///   own connections to the dead process and those win the lane.
    /// - **The api plane:** a frontend's submission link to a voter is an
    ///   api connection, and a submission it sends on one to a dead voter
    ///   waits out the timeout before the link is dialled again.
    ///
    /// So a node runs seconds, with a keep-alive that four losses in a row
    /// do not close. QUIC takes the smaller of the two ends' idle
    /// timeouts, so a link to a peer of an older build, or a caller on
    /// the defaults, runs at this one's.
    ///
    /// And its links to the domain's other nodes keep a window of
    /// [`WINDOW_FLOOR`] through losses.
    pub fn node() -> Self {
        Limits {
            idle_timeout: Duration::from_secs(5),
            keep_alive: Duration::from_secs(1),
            window_floor: WINDOW_FLOOR,
            ..Limits::default()
        }
    }
}

/// A certificate chain and key presented in one direction.
///
/// Separate from [`LocalIdentity`] because a process may be more than
/// one principal: the node it serves as is not necessarily the
/// principal it acts as when it dials somebody else.
pub struct ClientIdentity {
    /// Certificate chain.
    pub chain: Vec<CertificateDer<'static>>,
    /// Private key of the leaf.
    pub key: PrivateKeyDer<'static>,
}

/// The local identity: cluster and domain scope, the certificate chain
/// and key this endpoint presents, the trust anchors it validates peers
/// against, and its capabilities.
pub struct LocalIdentity {
    /// Cluster.
    pub cluster: ClusterId,
    /// Domain.
    pub domain: DomainId,
    /// Certificate chain presented to peers.
    pub chain: Vec<CertificateDer<'static>>,
    /// Private key of the leaf.
    pub key: PrivateKeyDer<'static>,
    /// Trust anchors for peer certificates (server and client roles).
    pub roots: Arc<RootCertStore>,
    /// Capabilities this endpoint grants (frozen numeric identifiers).
    pub capabilities: Vec<u16>,
    /// The credential to present when *dialling* an API-class peer,
    /// where that is a different principal from the node itself.
    ///
    /// A node certificate binds exactly one role, because the binder
    /// refuses a `Hello` that declares any other. A process that runs
    /// both a voter and that domain's collector is therefore two
    /// principals, and it must present the collector's credential when
    /// it submits to another voter -- otherwise it would either be
    /// refused, or, worse, be admitted as a voter submitting on a
    /// client's behalf, which is a second and weaker way into the
    /// protocol.
    ///
    /// `None` means the node presents its own certificate in both
    /// directions, which is what a single-role process wants.
    pub api_client: Option<ClientIdentity>,
    /// The one connection class this endpoint accepts, where it accepts
    /// only one.
    ///
    /// The ALPN is what separates the two planes, and it separates them
    /// only if each listener offers its own. A listener that offered
    /// both would accept a caller's unary traffic on the peer plane and
    /// a voter's protocol traffic on the api plane -- and since a
    /// runtime reads the two planes' events in different places, what
    /// arrived on the wrong one would simply never be served.
    ///
    /// `None` accepts both, which is what an endpoint that *is* both
    /// planes wants: a test fixture, or a single-socket deployment.
    pub serves: Option<Class>,
    /// This node's own replica identity, where it has one.
    ///
    /// Not an authority over anything -- what a peer may act as is its
    /// certificate's and the binder's answer, and this endpoint's own
    /// identity is its certificate's. It is here for one decision: when
    /// both ends of a peer pair dial each other, a lane is offered two
    /// connections and exactly one must survive at *both* ends. Ordering
    /// the two replica identities is how each end reaches the same
    /// answer without asking the other.
    ///
    /// `None` for an endpoint that holds no replica identity, and for
    /// one whose links are per-connection anyway.
    pub replica: Option<ReplicaId>,
}

/// The TLS profile the adapter always builds (reported for tests and
/// diagnostics; it is not configurable).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TlsProfile {
    /// Only TLS 1.3.
    pub tls13_only: bool,
    /// The explicit AWS-LC provider.
    pub aws_lc_provider: bool,
    /// Server early data size (always zero: no application 0-RTT).
    pub max_early_data_size: u32,
    /// Client early data (always off).
    pub client_early_data: bool,
    /// Mutual TLS required of peer-plane connections (`ALPN_PEER`).
    pub peer_mutual_tls: bool,
    /// Mutual TLS required of API-plane connections that act for others
    /// (`Frontend`, `KineCollector`). A `Client` is not one of them: it
    /// speaks only for itself and its authority is the session binding it
    /// presents above this layer, so the API plane authenticates the
    /// server and leaves the client certificate optional. A certificate a
    /// client does present is always validated against the same roots.
    pub api_mutual_tls_for_trusted_roles: bool,
    /// Active migration accepted by the server (always off).
    pub server_migration: bool,
}

impl TlsProfile {
    /// The fixed profile.
    pub const FIXED: TlsProfile = TlsProfile {
        tls13_only: true,
        aws_lc_provider: true,
        max_early_data_size: 0,
        client_early_data: false,
        peer_mutual_tls: true,
        api_mutual_tls_for_trusted_roles: true,
        server_migration: false,
    };
}
