//! Traffic lanes (task-31; design Sections 3.3, 11.3, 19.2): control and
//! consensus evidence, unary requests, watches and bulk transfers use
//! separate connections with their own stream limits, windows and
//! queues, so a stalled watch or snapshot never shares a queue or stream
//! credit with a vote. A lane is declared in `Hello` through a frozen
//! capability identifier and admitted only for roles that may use it.

use std::sync::Arc;

use coord_types::wire_v1::{HelloV1, PeerRole};
use quinn::VarInt;

use crate::config::{Class, Limits};
use crate::floor;

/// One traffic lane of a peer link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Lane {
    /// Control, negotiation, consensus evidence, recovery pages.
    Control = 0,
    /// Native unary requests and responses.
    Unary = 1,
    /// Long-lived watch streams.
    Watch = 2,
    /// Snapshots, replication and other bulk transfers.
    Bulk = 3,
}

impl Lane {
    /// Every lane, in priority order.
    pub const ALL: [Lane; 4] = [Lane::Control, Lane::Unary, Lane::Watch, Lane::Bulk];

    /// Index into per-lane tables.
    pub const fn index(self) -> usize {
        self as usize
    }

    /// The frozen capability identifier that declares this lane in
    /// `Hello` (registered in `spec/wire-v1.md`).
    pub const fn capability(self) -> u16 {
        0x0010 + self as u16
    }

    /// The lane a capability identifier declares, if any.
    pub const fn of_capability(capability: u16) -> Option<Lane> {
        match capability {
            0x0010 => Some(Lane::Control),
            0x0011 => Some(Lane::Unary),
            0x0012 => Some(Lane::Watch),
            0x0013 => Some(Lane::Bulk),
            _ => None,
        }
    }
}

/// The lanes a dialing role may open.
pub const fn role_lanes(role: PeerRole) -> &'static [Lane] {
    match role {
        PeerRole::Voter => &[Lane::Control, Lane::Bulk],
        PeerRole::Observer | PeerRole::Learner => &[Lane::Control, Lane::Bulk],
        PeerRole::Frontend | PeerRole::KineCollector => &[Lane::Control, Lane::Unary, Lane::Watch],
        PeerRole::Client => &[Lane::Unary, Lane::Watch],
    }
}

/// Why a `Hello` did not declare an admissible lane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LaneError {
    /// No lane capability, or more than one.
    NotExactlyOne,
    /// The role may not open the lane.
    NotAdmitted(Lane),
}

/// The lane a `Hello` declares (exactly one lane capability), checked
/// against its role.
pub fn lane_of_hello(hello: &HelloV1) -> Result<Lane, LaneError> {
    let mut found = None;
    for c in hello.capabilities.as_slice() {
        if let Some(lane) = Lane::of_capability(*c) {
            if found.is_some() {
                return Err(LaneError::NotExactlyOne);
            }
            found = Some(lane);
        }
    }
    let lane = found.ok_or(LaneError::NotExactlyOne)?;
    if role_lanes(hello.role).contains(&lane) {
        Ok(lane)
    } else {
        Err(LaneError::NotAdmitted(lane))
    }
}

/// The most one stream of a connection a client may have dialed holds
/// unread. A client's frame that waits for its turn is given room for as
/// much ([`crate::BudgetLimits::window_bytes`]), out of what all clients
/// share, so a wider one would let fewer of them wait.
pub const CLIENT_STREAM_WINDOW: u64 = 256 * 1024;

/// The order a peer lane's streams are sent in: the priority of each, one
/// below the last one's, so QUIC sends what is left of an earlier stream
/// first.
///
/// What a voter sends another is a log, in order, and the receiver has no
/// use for a frame that overtook the one before it: it drops it, says where
/// it is, and is sent the frames again. quinn takes streams of one priority
/// in turn, so behind one long frame every short one did that, and with
/// 16 KiB values at 100 a second from each of three regions the leader sent
/// its followers two and a half times the log.
///
/// Not [`quinn::TransportConfig::send_fairness`]: without it streams go out
/// whole too, but what was lost of one is sent after all that is queued, and
/// the log waits behind it that long.
#[derive(Debug)]
pub struct SendOrder(i32);

impl SendOrder {
    /// The priority of the first stream: below the control stream's, which
    /// has quinn's default of zero.
    const FIRST: i32 = -1;

    /// For a new connection.
    pub const fn new() -> Self {
        SendOrder(Self::FIRST)
    }

    /// The priority of the next stream opened. It starts again at the top
    /// after two thousand million streams, where the next one overtakes
    /// those still being sent, once.
    pub fn priority(&mut self) -> i32 {
        let this = self.0;
        self.0 = this.checked_sub(1).unwrap_or(Self::FIRST);
        this
    }
}

impl Default for SendOrder {
    fn default() -> Self {
        Self::new()
    }
}

/// What a loss may not cut the congestion window of a link below
/// ([`Limits::window_floor`]): a lane that carries the protocol has the floor, at
/// both ends. A watch or a bulk transfer sends as much as the path takes, so a
/// floor could hold more in a full queue than the path can carry. And a link that a
/// client dialled is not between a domain's nodes, which both ends know from
/// `dialler`, the role it was dialled as.
pub fn window_floor(lane: Lane, dialler: PeerRole, limits: &Limits) -> u64 {
    match (lane, dialler) {
        (_, PeerRole::Client) | (Lane::Watch | Lane::Bulk, _) => 0,
        (Lane::Control | Lane::Unary, _) => limits.window_floor,
    }
}

/// The transport configurations of what an endpoint dials, by lane and by the
/// role it dials as ([`Limits::lane`], [`window_floor`]).
#[derive(Clone)]
pub struct DialConfigs {
    forwarder: [Arc<quinn::TransportConfig>; 4],
    node: [Arc<quinn::TransportConfig>; 4],
    client: [Arc<quinn::TransportConfig>; 4],
}

impl DialConfigs {
    /// Those under `limits`, or what QUIC can't take of them.
    pub fn new(limits: &Limits) -> Result<Self, String> {
        let dialled_as = |role| -> Result<[Arc<quinn::TransportConfig>; 4], String> {
            let of = |lane: Lane| {
                let floor = window_floor(lane, role, limits);
                transport_config(&limits.lane(lane, role), limits, floor)
            };
            let [control, unary, watch, bulk] = Lane::ALL.map(of);
            Ok([control?, unary?, watch?, bulk?])
        };
        Ok(DialConfigs {
            forwarder: dialled_as(PeerRole::Frontend)?,
            node: dialled_as(PeerRole::Voter)?,
            client: dialled_as(PeerRole::Client)?,
        })
    }

    /// The one for a `lane` connection dialled as `dialler`.
    pub fn get(&self, lane: Lane, dialler: PeerRole) -> Arc<quinn::TransportConfig> {
        let configs = match dialler {
            PeerRole::Client => &self.client,
            role if role.may_submit_for_clients() => &self.forwarder,
            _ => &self.node,
        };
        configs[lane.index()].clone()
    }
}

/// Bounds of one lane: stream counts, windows and the fair queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneLimits {
    /// Concurrent unidirectional streams the peer may open.
    pub max_uni_streams: u32,
    /// Concurrent bidirectional streams the peer may open.
    pub max_bidi_streams: u32,
    /// Receive window per stream.
    pub stream_receive_window: u64,
    /// Receive window per connection.
    pub receive_window: u64,
    /// Send window per connection (bytes handed to QUIC unacknowledged).
    pub send_window: u64,
    /// Frames queued per group before the sender is refused.
    pub queue_depth: usize,
    /// Groups (domains) with queued frames before the sender is refused.
    pub max_groups: usize,
}

impl LaneLimits {
    /// Control: many short streams, and a queue deep enough.
    ///
    /// A stream's window holds the longest log frame whole: 1 MiB of
    /// commands, or one command longer than that. A lane writes one frame
    /// at a time, and a frame longer than the window takes a round trip
    /// for each window of it, with everything behind it waiting. At 256 KiB
    /// a leader 80 ms from its followers sent them no more than about
    /// 3 MiB/s once its frames had grown past that, which they do as soon
    /// as it falls behind.
    pub const CONTROL: LaneLimits = LaneLimits {
        max_uni_streams: 256,
        max_bidi_streams: 32,
        stream_receive_window: 3 * 1024 * 1024 + 64 * 1024,
        receive_window: 4 * 1024 * 1024,
        send_window: 4 * 1024 * 1024,
        queue_depth: 256,
        max_groups: 64,
    };
    /// Unary: bounded bidirectional streams. A node that forwards many
    /// callers' requests on one connection is allowed more
    /// ([`Limits::forwarded_requests`]).
    pub const UNARY: LaneLimits = LaneLimits {
        max_uni_streams: 0,
        max_bidi_streams: 64,
        stream_receive_window: 3 * 1024 * 1024 + 64 * 1024,
        receive_window: 8 * 1024 * 1024,
        send_window: 8 * 1024 * 1024,
        queue_depth: 64,
        max_groups: 64,
    };
    /// Watch: long streams, one revision batch at a time.
    ///
    /// Every watch holds one stream of the connection for as long as it
    /// lasts, and a cancel takes one more for its moment. A Kubernetes API
    /// server watches each resource type, custom resources included, and
    /// its storage edge carries all of them on one watch connection: k3s
    /// alone opens about seventy. Sixteen left a server that came up with
    /// thirteen of them served and the rest waiting for stream credit that
    /// never came (kubernetes-certification run 49162094924). A stream
    /// costs the frontend only its state until its watch sends; what the
    /// watch queues is bounded per watch by the hub, not by this count.
    pub const WATCH: LaneLimits = LaneLimits {
        max_uni_streams: 0,
        max_bidi_streams: 1024,
        stream_receive_window: 8 * 1024 * 1024 + 64 * 1024,
        receive_window: 16 * 1024 * 1024,
        send_window: 16 * 1024 * 1024,
        queue_depth: 16,
        max_groups: 64,
    };
    /// Bulk: few streams, large windows, a queue deep enough for a
    /// replica catching up.
    ///
    /// The depth was eight while the only bulk traffic was a checkpoint
    /// image, which is one transfer at a time. It also carries payload
    /// transfer now -- a replica fetching the content of commands it
    /// missed, a bounded batch at a time -- and a queue as deep as one
    /// batch drops part of every batch, so the replica re-asks and
    /// catches up at a fraction of the rate it could. What it must stay
    /// far from is the control lane's depth, because the point of the
    /// separation is that catch-up traffic cannot crowd out the frames
    /// the protocol needs to make progress.
    pub const BULK: LaneLimits = LaneLimits {
        max_uni_streams: 4,
        max_bidi_streams: 4,
        stream_receive_window: 8 * 1024 * 1024 + 64 * 1024,
        receive_window: 16 * 1024 * 1024,
        send_window: 16 * 1024 * 1024,
        queue_depth: 64,
        max_groups: 16,
    };

    /// The most restrictive limits across lanes: what an accepted
    /// connection starts with before `Hello` names its lane. QUIC stream
    /// and window credit can only be raised once advertised, so the
    /// acceptor advertises the floor and raises to the lane afterwards:
    /// stream counts here, and the connection's receive window to its share
    /// of the node's ([`crate::BudgetLimits::window_bytes`]). The per-stream receive
    /// window stays the floor's (#312 finding 4; see
    /// [`apply_to_connection`]), so there it is the least of the lanes that
    /// can be opened at the endpoint: one that `serves` the peer plane alone
    /// gives a voter's frames their whole window. Any other may be dialed by
    /// clients, and gives a stream [`CLIENT_STREAM_WINDOW`] at most.
    pub fn floor(lanes: &[LaneLimits; 4], serves: Option<Class>) -> LaneLimits {
        let mut out = lanes[0];
        for l in &lanes[1..] {
            out.max_uni_streams = out.max_uni_streams.min(l.max_uni_streams);
            out.max_bidi_streams = out.max_bidi_streams.min(l.max_bidi_streams);
            out.receive_window = out.receive_window.min(l.receive_window);
            out.send_window = out.send_window.min(l.send_window);
        }
        out.stream_receive_window = match serves {
            Some(Class::Peer) => role_lanes(PeerRole::Voter)
                .iter()
                .map(|lane| lanes[lane.index()].stream_receive_window)
                .min()
                .unwrap_or(CLIENT_STREAM_WINDOW),
            _ => lanes
                .iter()
                .map(|lane| lane.stream_receive_window)
                .fold(CLIENT_STREAM_WINDOW, u64::min),
        };
        // The control stream needs one bidirectional stream, and a
        // connection without a certificate stays at the floor until its
        // `BindAck`, so its bind stream needs another (task-d122, #334
        // review): a lane configured with fewer must not leave anonymous
        // callers unable to bind.
        out.max_bidi_streams = out.max_bidi_streams.max(2);
        out
    }

    /// The defaults per lane.
    pub const DEFAULTS: [LaneLimits; 4] = [
        LaneLimits::CONTROL,
        LaneLimits::UNARY,
        LaneLimits::WATCH,
        LaneLimits::BULK,
    ];
}

/// The QUIC transport configuration of a lane: the lane's stream limits
/// and windows, and the endpoint's keep-alive and idle timeout, loss
/// thresholds, congestion controller over a window of `window_floor` bytes at
/// least, initial round trip, and the acknowledgement cadence asked of the peer,
/// if any (task-d70).
pub fn transport_config(
    lane: &LaneLimits,
    limits: &Limits,
    window_floor: u64,
) -> Result<Arc<quinn::TransportConfig>, String> {
    let reordering = limits.reordering;
    let congestion = floor::factory(limits.congestion, window_floor);
    let mut transport = quinn::TransportConfig::default();
    transport
        .max_concurrent_uni_streams(VarInt::from_u32(lane.max_uni_streams))
        .max_concurrent_bidi_streams(VarInt::from_u32(lane.max_bidi_streams))
        .stream_receive_window(varint(lane.stream_receive_window)?)
        .receive_window(varint(lane.receive_window)?)
        .send_window(lane.send_window)
        .max_idle_timeout(Some(
            quinn::IdleTimeout::try_from(limits.idle_timeout).map_err(|e| e.to_string())?,
        ))
        .keep_alive_interval(Some(limits.keep_alive))
        .congestion_controller_factory(congestion)
        .packet_threshold(reordering.packets)
        .time_threshold(reordering.time_threshold());
    if let Some(rtt) = limits.initial_rtt {
        transport.initial_rtt(rtt);
    }
    if let Some(ack) = limits.ack_frequency {
        let mut config = quinn::AckFrequencyConfig::default();
        config
            .ack_eliciting_threshold(VarInt::from_u32(ack.threshold))
            .max_ack_delay(ack.max_delay)
            .reordering_threshold(VarInt::from_u32(reordering.peer_threshold()));
        transport.ack_frequency_config(Some(config));
    }
    Ok(Arc::new(transport))
}

fn varint(v: u64) -> Result<VarInt, String> {
    VarInt::from_u64(v).map_err(|e| e.to_string())
}

/// Gives an accepted connection its [`window_floor`], once its lane and role are
/// known. `controller` is a copy of the connection's own.
pub fn set_window_floor(controller: Box<dyn quinn::congestion::Controller>, floor: u64) {
    floor::set(controller, floor);
}

/// Apply a lane's limits to an accepted connection (the acceptor learns
/// the lane from `Hello`, after the handshake).
///
/// The connection's receive window is raised apart, once the connection is
/// registered, to its share of the node's (task-d171;
/// [`crate::BudgetLimits::window_bytes`]).
///
/// The send window is raised too (#312 finding 4): an accepted
/// connection starts at the handshake floor's, the least of every
/// lane's, and without this a watch or bulk connection's sends stayed
/// capped at the control lane's 4 MiB in flight for its life.
/// The per-stream receive window is a transport parameter sent in the
/// handshake, before the lane is known, so it stays the floor's
/// ([`LaneLimits::floor`]); quinn has no way to raise it afterwards.
pub fn apply_to_connection(conn: &quinn::Connection, limits: &LaneLimits) {
    conn.set_max_concurrent_uni_streams(VarInt::from_u32(limits.max_uni_streams));
    conn.set_max_concurrent_bi_streams(VarInt::from_u32(limits.max_bidi_streams));
    conn.set_send_window(limits.send_window);
}
