//! How frames arrive on a connection (task-d171): which of them may be
//! read past their headers, what the connection's flow-control window
//! allows meanwhile, and how the node's connections share the windows.
//!
//! **The wait this rules out (#419).** A frame under way ends only if the
//! rest of its bytes can arrive, and they arrive on its connection's
//! flow-control window, which holds every byte the connection received and
//! nobody read. So a frame that holds something others wait for must never
//! need window that the bytes of those others fill. Two rules see to that:
//!
//! - **Turns.** Of the frames of one connection that are read past their
//!   headers, the small ones, of at most [`SMALL`] bytes, come to no more
//!   than a quarter of its window, and the large ones to no more than the
//!   rest, or are one frame longer than that. A frame waits for its turn, in order, with nothing
//!   but its header read. One with a turn is read to its end as its bytes
//!   arrive, and takes the node's receive budget only once it is whole, so
//!   no budget is held for bytes still to come. It keeps its turn until it
//!   has that budget, so a whole frame is always counted by one or the
//!   other.
//! - **Room for what waits.** The bytes of frames waiting for a turn sit
//!   unread in the window. Before they could fill more than about half of
//!   it, the window is widened for them, so the frames with a turn always
//!   have the other half.
//!
//! Stopping at the window alone would not do: with many large frames sent
//! side by side, every one would be begun and none whole.
//!
//! The small ones have their quarter to themselves, so a small request does
//! not wait behind large ones, however long those are. In one line, or under one sum, it would wait for as many
//! as came before it, and could meet its deadline there.
//!
//! **What a connection holds.** Read parts of at most its window, or of
//! one long frame and a quarter of the window in small ones, and unread
//! bytes of at most its window as widened. [`Windows`]
//! bounds the sum of those. A client's frame that would need more room
//! than is left is refused at its header, and its stream reset.
//!
//! **Credit is not taken back.** What QUIC told a sender it may send, it
//! may send, whatever the window is set to afterwards. A narrower window
//! only keeps back what later reads would have told of. So a widened window
//! narrows as its bytes are read, by no more than was read, and until then
//! it is kept, counted, and used again by the next frames that wait. A read
//! and its account are one step ([`Arrivals::read`]).

use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::{Poll, ready};

use quinn::{ReadError, RecvStream, VarInt};
use tokio::sync::oneshot;

/// The longest frame that takes its turn among the small ones: one read's
/// worth.
pub(crate) const SMALL: usize = 16 * 1024;

/// The least window a connection starts with and keeps, whatever
/// [`BudgetLimits::window_bytes`](crate::BudgetLimits::window_bytes) and
/// the connections allowed come to.
const LEAST_WINDOW: u64 = 64 * 1024;

/// The window a connection of its own `window` needs while frames that
/// wait for a turn may hold `waiting` bytes unread.
///
/// Half of its own is for the frames with a turn. A quarter of what waits
/// comes on top, because QUIC tells the sender of new credit only once an
/// eighth of the whole window has been read: in a window much wider than
/// the part the frames with a turn have of it, it would never tell.
fn needed(window: u64, waiting: u64) -> u64 {
    window.max(window / 2 + waiting + waiting / 4)
}

/// The turns of a connection's small frames, or of its large ones.
#[derive(Default)]
struct Line {
    /// Bytes of the frames that have a turn.
    in_turn: u64,
    /// The frames that wait for one, first come first.
    waiting: VecDeque<InLine>,
}

struct InLine {
    ticket: u64,
    len: u64,
    /// What it may hold unread meanwhile.
    unread: u64,
    turn: oneshot::Sender<()>,
}

impl Line {
    /// Whether a frame of `len` may have a turn beside those that have
    /// one, within `room`. Longer than that, it goes alone.
    fn fits(&self, len: u64, room: u64) -> bool {
        self.in_turn == 0 || self.in_turn + len <= room
    }
}

struct State {
    /// The connection's window, without any widening.
    window: u64,
    /// What frames that wait may hold unread.
    waiting: u64,
    /// The window QUIC has: what the frames that wait need, or more where
    /// it was widened for ones since gone and not read back yet.
    told: u64,
    /// Credit the sender may still have beyond `told`: what the last read
    /// narrowed the window by, which the next one makes good.
    owed: u64,
    /// The turns: small frames have a quarter of the window, large ones
    /// the rest.
    lines: [Line; 2],
    /// The next ticket in a line.
    ticket: u64,
}

/// The arriving frames of one connection.
pub(crate) struct Arrivals {
    id: u64,
    conn: quinn::Connection,
    /// The most one stream holds unread: its flow-control window.
    stream_window: u64,
    windows: Arc<Windows>,
    state: Mutex<State>,
}

/// The node has no window left for a client's frame to wait in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NoRoom;

impl Arrivals {
    /// For connection `id`, whose QUIC windows are `window`, and
    /// `stream_window` per stream, as set in its handshake.
    pub(crate) fn new(
        id: u64,
        conn: quinn::Connection,
        window: u64,
        stream_window: u64,
        windows: Arc<Windows>,
    ) -> Self {
        Arrivals {
            id,
            conn,
            stream_window,
            windows,
            state: Mutex::new(State {
                window,
                waiting: 0,
                told: window,
                owed: 0,
                lines: Default::default(),
                ticket: 0,
            }),
        }
    }

    /// Raise the connection's window to `window`. Its own is never
    /// lowered.
    pub(crate) fn raise(&self, window: u64) {
        let mut state = self.state.lock().unwrap();
        if window > state.window {
            state.window = window;
            self.admit(&mut state);
            // What it had been widened by counts for its own now.
            let due = needed(window, state.waiting).max(state.told);
            self.windows.set(self.id, due + state.owed - window);
            self.tell(&mut state, due);
        }
    }

    /// Give the connection, held at the least until now, its share of
    /// `lane`, the window of its lane.
    pub(crate) fn promote(&self, lane: u64) {
        if let Some(window) = self.windows.promote(self.id, lane) {
            self.raise(window);
        }
    }

    /// Wait for a turn to read a frame of `len` bytes past its header.
    /// `unread` is the most of its stream that can wait unread meanwhile,
    /// but for the stream's own window.
    pub(crate) async fn turn(&self, len: usize, unread: usize) -> Result<Turn<'_>, NoRoom> {
        let line = usize::from(len > SMALL);
        let len = len as u64;
        let mut waits = {
            let mut state = self.state.lock().unwrap();
            let room = room(state.window, line);
            let turns = &mut state.lines[line];
            if turns.waiting.is_empty() && turns.fits(len, room) {
                turns.in_turn += len;
                return Ok(Turn {
                    arrivals: self,
                    line,
                    len,
                });
            }
            let unread = (unread as u64).min(self.stream_window);
            self.widen(&mut state, unread)?;
            let ticket = state.ticket;
            state.ticket += 1;
            let (turn, given) = oneshot::channel();
            state.lines[line].waiting.push_back(InLine {
                ticket,
                len,
                unread,
                turn,
            });
            WaitsInLine {
                arrivals: self,
                line,
                ticket,
                len,
                given,
                taken: false,
            }
        };
        (&mut waits.given)
            .await
            .expect("a frame in line is given its turn");
        waits.taken = true;
        Ok(Turn {
            arrivals: self,
            line,
            len,
        })
    }

    /// Make room for a frame that waits for something other than a turn
    /// with up to `unread` bytes unread, for as long as the guard is kept.
    pub(crate) fn wait(&self, unread: usize) -> Result<Waits<'_>, NoRoom> {
        let unread = (unread as u64).min(self.stream_window);
        self.widen(&mut self.state.lock().unwrap(), unread)?;
        Ok(Waits {
            arrivals: self,
            unread,
        })
    }

    /// Read from `recv` into `buf`: how many bytes, none at the stream's
    /// end.
    ///
    /// They make good what the window was last narrowed by, and one wider
    /// than it need be is narrowed by them: QUIC then keeps the credit of
    /// as many of the next ones. QUIC counts them as they are read, so that
    /// happens under the state's lock: two reads done before either was
    /// accounted for would both be taken to make good what only the second
    /// narrowed the window by (#470 review).
    ///
    /// Bytes dropped with a stream that ended early are not known here, so
    /// a window widened for them stays wide until as many were read. That
    /// counts too much, never too little.
    pub(crate) async fn read(
        &self,
        recv: &mut RecvStream,
        buf: &mut [u8],
    ) -> Result<usize, ReadError> {
        poll_fn(|cx| {
            let mut state = self.state.lock().unwrap();
            let n = ready!(recv.poll_read(cx, buf))?;
            self.account(&mut state, n as u64);
            Poll::Ready(Ok(n))
        })
        .await
    }

    /// Account for `n` bytes just read.
    fn account(&self, state: &mut State, n: u64) {
        let spare = state.told - needed(state.window, state.waiting);
        if state.owed == 0 && spare == 0 {
            return;
        }
        state.owed = state.owed.saturating_sub(n);
        let by = spare.min(n);
        state.owed += by;
        let due = state.told - by;
        self.tell(state, due);
        self.windows
            .set(self.id, state.told + state.owed - state.window);
    }

    /// Ends when the connection has.
    pub(crate) async fn closed(&self) {
        self.conn.closed().await;
    }

    /// Count `unread` bytes more as waiting, in a window wide enough.
    fn widen(&self, state: &mut State, unread: u64) -> Result<(), NoRoom> {
        let due = needed(state.window, state.waiting + unread);
        if due > state.told {
            let by = due + state.owed - state.window;
            if !self.windows.widen(self.id, by) {
                return Err(NoRoom);
            }
            self.tell(state, due);
        }
        state.waiting += unread;
        Ok(())
    }

    /// Give a turn to each frame first in its line that fits.
    fn admit(&self, state: &mut State) {
        for line in 0..state.lines.len() {
            let room = room(state.window, line);
            let turns = &mut state.lines[line];
            while let Some(first) = turns.waiting.front()
                && turns.fits(first.len, room)
                && let Some(first) = turns.waiting.pop_front()
            {
                turns.in_turn += first.len;
                state.waiting -= first.unread;
                // It gives a turn back that it did not get to take.
                let _ = first.turn.send(());
            }
        }
    }

    fn give_back(&self, line: usize, len: u64) {
        let mut state = self.state.lock().unwrap();
        state.lines[line].in_turn -= len;
        self.admit(&mut state);
    }

    /// Tell QUIC the window, under the state's lock, so two changes reach
    /// it in the order they were made.
    fn tell(&self, state: &mut State, due: u64) {
        if due != state.told
            && let Ok(window) = VarInt::from_u64(due)
        {
            self.conn.set_receive_window(window);
            state.told = due;
        }
    }
}

/// What the frames of `line` with a turn may come to together, of a
/// connection's `window`.
fn room(window: u64, line: usize) -> u64 {
    let small = window / 4;
    if line == 0 { small } else { window - small }
}

/// A frame's turn: held while it is read, and until it has its receive
/// budget where it takes one.
pub(crate) struct Turn<'a> {
    arrivals: &'a Arrivals,
    line: usize,
    len: u64,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.arrivals.give_back(self.line, self.len);
    }
}

/// A frame waiting in line for its turn.
struct WaitsInLine<'a> {
    arrivals: &'a Arrivals,
    line: usize,
    ticket: u64,
    len: u64,
    given: oneshot::Receiver<()>,
    taken: bool,
}

impl Drop for WaitsInLine<'_> {
    fn drop(&mut self) {
        if self.taken {
            return;
        }
        let mut state = self.arrivals.state.lock().unwrap();
        let waiting = &mut state.lines[self.line].waiting;
        match waiting.iter().position(|w| w.ticket == self.ticket) {
            Some(at) => {
                if let Some(gone) = waiting.remove(at) {
                    state.waiting -= gone.unread;
                }
            }
            // Given its turn, and gone before it took it.
            None => state.lines[self.line].in_turn -= self.len,
        }
        self.arrivals.admit(&mut state);
    }
}

/// A frame that waits, and what its stream may hold unread.
pub(crate) struct Waits<'a> {
    arrivals: &'a Arrivals,
    unread: u64,
}

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        self.arrivals.state.lock().unwrap().waiting -= self.unread;
    }
}

/// What one connection has of the node's windows.
struct Share {
    /// Its lane's window.
    lane: u64,
    /// The window it has.
    window: u64,
    /// What it is widened by for frames that wait.
    widened: u64,
    /// Not a client's: never held to what is left.
    whole: bool,
}

/// The windows of an endpoint's connections, whose sum is bounded
/// ([`BudgetLimits::window_bytes`](crate::BudgetLimits::window_bytes)).
///
/// - **A quarter** gives every connection the endpoint may hold the window
///   it starts with ([`Self::floor`]).
/// - **At most half** is for windows above that. A connection of a node, a
///   frontend or a collector has its lane's window at once. Each client's
///   takes up to its lane's from what is left of the half, but no more
///   than a quarter of that: the first dozen have it whole, and later ones
///   less and less. What a closed connection had goes to those that have
///   less than their lane's.
/// - **The rest**, a quarter or more where the least windows fit in the
///   first, and before what nodes take past the half, widens windows while frames wait for
///   a turn ([`Arrivals::turn`]).
///
/// Only the connections of other nodes, frontends and collectors can take
/// the sum past its bound: there are few, and they are always given what
/// they need.
pub(crate) struct Windows {
    bytes: u64,
    floor: u64,
    connections: u64,
    shares: Mutex<BTreeMap<u64, Share>>,
}

impl Windows {
    pub(crate) fn new(bytes: u64, connections: usize) -> Self {
        Windows {
            bytes,
            floor: Self::floor(bytes, connections),
            connections: connections.max(1) as u64,
            shares: Mutex::new(BTreeMap::new()),
        }
    }

    /// Whether the least windows of `connections` fit in `bytes`.
    pub(crate) fn suffices(bytes: u64, connections: usize) -> bool {
        Self::floor(bytes, connections).saturating_mul(connections.max(1) as u64) <= bytes
    }

    /// The window an accepted connection starts with, and the least one it
    /// keeps: 256 KiB on the defaults, what one of its streams may hold.
    pub(crate) fn floor(bytes: u64, connections: usize) -> u64 {
        (bytes / 4 / (connections.max(1) as u64)).max(LEAST_WINDOW)
    }

    /// Give connection `id` its window: its lane's if `whole`, else its
    /// share of what is left.
    pub(crate) fn join(&self, id: u64, lane: u64, whole: bool) -> u64 {
        let mut shares = self.shares.lock().unwrap();
        let floor = self.floor.min(lane);
        let window = if whole {
            lane
        } else {
            floor + (lane - floor).min(self.left_above_floor(&shares) / 4)
        };
        shares.insert(
            id,
            Share {
                lane,
                window,
                widened: 0,
                whole,
            },
        );
        window
    }

    /// Take back connection `id`'s window, and give what is left to those
    /// short of their lane's, oldest first: each one raised, with its
    /// window.
    pub(crate) fn leave(&self, id: u64) -> Vec<(u64, u64)> {
        let mut shares = self.shares.lock().unwrap();
        if shares.remove(&id).is_none() {
            return Vec::new();
        }
        let mut left = self.left_above_floor(&shares);
        let mut raised = Vec::new();
        for (id, share) in shares.iter_mut() {
            let more = (share.lane - share.window).min(left / 4);
            // Not worth a frame to the peer for less, but for the last of
            // what it is short of.
            if more == 0 || (more < self.floor && share.window + more < share.lane) {
                continue;
            }
            share.window += more;
            left -= more;
            raised.push((*id, share.window));
        }
        raised
    }

    /// Give connection `id`, which joined with the least, its share of
    /// `lane`: its window, unless it has left.
    fn promote(&self, id: u64, lane: u64) -> Option<u64> {
        let mut shares = self.shares.lock().unwrap();
        let left = self.left_above_floor(&shares);
        let share = shares.get_mut(&id)?;
        share.lane = share.lane.max(lane);
        share.window += (share.lane - share.window).min(left / 4);
        Some(share.window)
    }

    /// Widen connection `id`'s window by `by` in all, if there is room for
    /// it or it is not a client's. One already gone has nothing to widen.
    fn widen(&self, id: u64, by: u64) -> bool {
        let mut shares = self.shares.lock().unwrap();
        let Some(share) = shares.get(&id) else {
            return true;
        };
        let more = by.saturating_sub(share.widened);
        if more > 0 && !share.whole && more > self.left(&shares) {
            return false;
        }
        if let Some(share) = shares.get_mut(&id) {
            share.widened = by;
        }
        true
    }

    /// Connection `id`'s window is wider than its own by `by` now.
    fn set(&self, id: u64, by: u64) {
        if let Some(share) = self.shares.lock().unwrap().get_mut(&id) {
            share.widened = by;
        }
    }

    /// The sum of the windows held, as widened.
    pub(crate) fn held(&self) -> u64 {
        self.shares
            .lock()
            .unwrap()
            .values()
            .map(|s| s.window + s.widened)
            .sum()
    }

    /// What is left beside every connection's floor.
    fn left(&self, shares: &BTreeMap<u64, Share>) -> u64 {
        let taken: u64 = shares
            .values()
            .map(|s| s.window.saturating_sub(self.floor) + s.widened)
            .sum();
        self.bytes
            .saturating_sub(self.floor * self.connections)
            .saturating_sub(taken)
    }

    /// What is left for windows above the floor.
    fn left_above_floor(&self, shares: &BTreeMap<u64, Share>) -> u64 {
        let above: u64 = shares
            .values()
            .map(|s| s.window.saturating_sub(self.floor))
            .sum();
        (self.bytes / 2)
            .saturating_sub(above)
            .min(self.left(shares))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use coord_transport_testkit::TestCa;
    use coord_types::ids::{ReplicaId, ReplicaIncarnation};
    use coord_types::wire_v1::PeerRole;
    use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
    use tokio::task::JoinSet;
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::budget::Budget;
    use crate::frames::{FrameStream, evidence_frame};
    use crate::lane::Lane;

    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const LANE: u64 = 8 * MIB;
    const BYTES: u64 = 256 * MIB;

    #[test]
    fn frames_with_a_turn_keep_half_the_window_and_quic_tells_of_it() {
        for window in [64 * KIB, 256 * KIB, LANE, 16 * MIB] {
            for waiting in [0, 1, 100 * KIB, 256 * KIB, MIB, 16 * MIB, 192 * MIB] {
                let needed = needed(window, waiting);
                let left = needed - waiting;
                assert!(needed >= window && left >= window / 2);
                assert!(left > needed / 8, "{window} with {waiting} waiting");
            }
        }
    }

    #[test]
    fn the_sum_of_windows_stays_within_its_bound_however_many_connect() {
        let windows = Windows::new(BYTES, 256);
        assert_eq!(windows.floor, 256 * KIB);
        // The four links of a five-voter domain's frontends.
        for id in 0..4 {
            assert_eq!(windows.join(id, LANE, true), LANE);
        }
        let clients: Vec<u64> = (4..256).map(|id| windows.join(id, LANE, false)).collect();
        let whole = clients.iter().filter(|w| **w == LANE).count();
        assert!(whole >= 8, "{whole} clients had a whole window");
        assert!(clients.windows(2).all(|w| w[0] >= w[1]));
        assert!(*clients.last().unwrap() < windows.floor + KIB);
        assert!(windows.held() <= 192 * MIB, "{} held", windows.held());
    }

    #[test]
    fn a_closed_connections_window_goes_to_those_short_of_theirs() {
        let windows = Windows::new(BYTES, 256);
        for id in 0..256 {
            windows.join(id, LANE, false);
        }
        let mut now = BTreeMap::new();
        for id in 0..250 {
            for (id, window) in windows.leave(id) {
                assert!(now.insert(id, window).is_none_or(|was| was < window));
                assert!(windows.held() <= 192 * MIB);
            }
        }
        for id in 250..256 {
            assert_eq!(now[&id], LANE, "connection {id} was left short");
        }
        assert!(windows.leave(0).is_empty(), "it had left already");
    }

    #[test]
    fn clients_alone_stay_within_the_least_bound_that_suffices() {
        assert!(!Windows::suffices(MIB, 256));
        assert!(!Windows::suffices(16 * MIB - 1, 256));
        assert!(Windows::suffices(16 * MIB, 256));
        assert!(Windows::suffices(BYTES, 256));
        let windows = Windows::new(16 * MIB, 256);
        for id in 0..256 {
            assert_eq!(windows.join(id, LANE, false), 64 * KIB);
        }
        assert!(!windows.widen(0, 1));
        assert_eq!(windows.held(), 16 * MIB);
    }

    #[test]
    fn a_window_smaller_than_the_floor_is_kept() {
        let windows = Windows::new(BYTES, 256);
        assert_eq!(windows.join(1, 4096, false), 4096);
        assert_eq!(windows.join(2, 4096, true), 4096);
        // A node's window is given though nothing is left for it.
        let windows = Windows::new(MIB, 1);
        assert_eq!(windows.join(1, LANE, true), LANE);
        assert_eq!(windows.join(2, LANE, false), windows.floor);
        assert_eq!(windows.leave(2), []);
    }

    #[test]
    fn a_client_is_widened_only_within_the_bound_and_a_node_always() {
        let windows = Windows::new(BYTES, 256);
        for id in 0..256 {
            windows.join(id, LANE, id == 0);
        }
        let mut widened = 0;
        while windows.widen(1 + widened, 20 * MIB) {
            widened += 1;
            assert!(windows.held() <= BYTES);
        }
        assert!(widened >= 3, "{widened} clients had room");
        // As much as it has already is not more, and less gives room back.
        assert!(windows.widen(1, 20 * MIB));
        windows.set(1, 0);
        assert!(windows.widen(200, 20 * MIB));
        assert!(!windows.widen(201, 20 * MIB));
        assert!(windows.widen(0, 20 * MIB), "a node's was held to the rest");
        // One already gone.
        windows.leave(200);
        assert!(windows.widen(200, 20 * MIB));
        windows.set(200, MIB);
    }

    #[test]
    fn a_connection_held_at_the_least_takes_its_share_when_promoted() {
        let windows = Windows::new(BYTES, 256);
        assert_eq!(windows.join(1, windows.floor, false), windows.floor);
        // What others leave is not for it yet.
        windows.join(2, LANE, false);
        assert_eq!(windows.leave(2), []);
        assert_eq!(windows.promote(1, LANE), Some(LANE));
        assert_eq!(windows.promote(3, LANE), None);
        assert_eq!(windows.held(), LANE);
    }

    /// A sender and the connection it sends on, with its arrivals.
    struct Pair {
        sender: quinn::Connection,
        node: quinn::Connection,
        arrivals: Arc<Arrivals>,
        windows: Arc<Windows>,
        _endpoints: [quinn::Endpoint; 2],
    }

    async fn pair(window: u64) -> Pair {
        const STREAM: u32 = 16 * 1024 * 1024;
        let ca = TestCa::new();
        let incarnation = ReplicaIncarnation::new(1).unwrap();
        let id = ca.issue("node", ReplicaId([1; 16]), incarnation, PeerRole::Voter);
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let tls = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(id.chain, id.key)
            .unwrap();
        let mut config =
            quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls).unwrap()));
        let mut transport = quinn::TransportConfig::default();
        transport
            .receive_window(VarInt::from_u64(window).unwrap())
            .stream_receive_window(STREAM.into());
        config.transport_config(Arc::new(transport));
        let any = "127.0.0.1:0".parse().unwrap();
        let server = quinn::Endpoint::server(config, any).unwrap();
        let tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(ca.roots())
            .with_no_client_auth();
        let mut client = quinn::Endpoint::client(any).unwrap();
        client.set_default_client_config(quinn::ClientConfig::new(Arc::new(
            QuicClientConfig::try_from(tls).unwrap(),
        )));
        let dial = client
            .connect(server.local_addr().unwrap(), "node")
            .unwrap();
        let (sender, node) = tokio::join!(dial, async { server.accept().await.unwrap().await });
        let (sender, node) = (sender.unwrap(), node.unwrap());
        let windows = Arc::new(Windows::new(BYTES, 256));
        assert_eq!(windows.join(1, window, false), window);
        let arrivals = Arc::new(Arrivals::new(
            1,
            node.clone(),
            window,
            u64::from(STREAM),
            windows.clone(),
        ));
        Pair {
            sender,
            node,
            arrivals,
            windows,
            _endpoints: [client, server],
        }
    }

    impl Pair {
        /// How much the sender can send on a stream that nobody reads.
        async fn credit(&self) -> (quinn::SendStream, u64) {
            let mut probe = self.sender.open_uni().await.unwrap();
            let mut sent = 0;
            while let Ok(n) = timeout(Duration::from_millis(300), probe.write(&[0; 4096])).await {
                sent += n.unwrap() as u64;
            }
            (probe, sent)
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_windows_credit_is_counted_until_it_is_used_and_is_used_again() {
        // What a sender may send is no more than what is counted for its
        // connection, also after a window was widened for frames that
        // waited, narrowed, and widened again (#470 review).
        const WINDOW: u64 = 256 * KIB;
        let pair = pair(WINDOW).await;
        let frame = evidence_frame(&[7; 200 * 1024]).unwrap();
        let mut widest = 0;
        for wave in 0..3 {
            let mut first = pair.sender.open_uni().await.unwrap();
            first.write_all(&frame[..1000]).await.unwrap();
            let mut frames = JoinSet::new();
            for _ in 0..11 {
                let (sender, frame) = (pair.sender.clone(), frame.clone());
                if !frames.is_empty() {
                    tokio::spawn(async move {
                        let mut send = sender.open_uni().await.unwrap();
                        send.write_all(&frame).await.unwrap();
                        send.finish().unwrap();
                        let _ = send.stopped().await;
                    });
                }
                let recv = pair.node.accept_uni().await.unwrap();
                let arrivals = pair.arrivals.clone();
                frames.spawn(async move {
                    FrameStream::new(recv, &arrivals, None)
                        .only_frame(Duration::from_secs(10))
                        .await
                        .map(|_| ())
                        .unwrap();
                });
            }
            sleep(Duration::from_millis(200)).await;
            let wide = pair.windows.held();
            assert!(wide > 8 * WINDOW, "widened to {wide} only");
            if wave == 0 {
                widest = wide;
            }
            assert!(wide <= widest + SMALL as u64, "{widest}, then {wide}");
            first.write_all(&frame[1000..]).await.unwrap();
            first.finish().unwrap();
            while let Some(read) = frames.join_next().await {
                read.unwrap();
            }

            let (mut probe, credit) = pair.credit().await;
            let held = pair.windows.held();
            assert!(credit >= WINDOW * 3 / 4, "{credit} is no window");
            assert!(credit <= held, "wave {wave}: {credit} sent, {held} counted");
            // Read, it makes good what the wave left.
            probe.finish().unwrap();
            let mut recv = pair.node.accept_uni().await.unwrap();
            let mut buf = vec![0; SMALL];
            while pair.arrivals.read(&mut recv, &mut buf).await.unwrap() > 0 {}
        }
        assert!(pair.windows.held() <= WINDOW + SMALL as u64);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn streams_read_at_the_same_time_do_not_make_good_the_same_credit() {
        // Eight streams are read at once while their connection's window
        // narrows. Then it is widened again as far, and the sender still
        // has no more than what is counted (#470 review).
        const WINDOW: u64 = 256 * KIB;
        const READERS: usize = 8;
        const LEN: usize = 256 * 1024;
        let pair = pair(WINDOW).await;
        for round in 0..6 {
            let waits = pair.arrivals.wait(2 * READERS * LEN).unwrap();
            let mut streams = Vec::new();
            for _ in 0..READERS {
                let mut send = pair.sender.open_uni().await.unwrap();
                send.write_all(&vec![7; LEN]).await.unwrap();
                send.finish().unwrap();
                streams.push(pair.node.accept_uni().await.unwrap());
            }
            drop(waits);
            let start = Arc::new(tokio::sync::Barrier::new(READERS));
            let mut readers = JoinSet::new();
            for mut recv in streams {
                let (arrivals, start) = (pair.arrivals.clone(), start.clone());
                readers.spawn(async move {
                    let mut buf = vec![0; SMALL];
                    start.wait().await;
                    while arrivals.read(&mut recv, &mut buf).await.unwrap() > 0 {}
                });
            }
            while let Some(read) = readers.join_next().await {
                read.unwrap();
            }
            let _waits = pair.arrivals.wait(2 * READERS * LEN).unwrap();
            let (mut probe, credit) = pair.credit().await;
            let held = pair.windows.held();
            assert!(
                credit <= held,
                "round {round}: {credit} sent, {held} counted"
            );
            probe.finish().unwrap();
            let mut recv = pair.node.accept_uni().await.unwrap();
            let mut buf = vec![0; SMALL];
            while pair.arrivals.read(&mut recv, &mut buf).await.unwrap() > 0 {}
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn small_frames_beside_a_long_one_have_a_quarter_of_the_window() {
        // A long frame has the large ones' turns alone. Small ones go on
        // beside it, and take no more than their quarter (#470 review).
        let pair = pair(256 * KIB).await;
        let arrivals = &pair.arrivals;
        let soon = Duration::from_millis(20);
        for long in [240 * 1024, 900 * 1024] {
            let first = arrivals.turn(long, long).await.unwrap();
            assert!(timeout(soon, arrivals.turn(20_000, 0)).await.is_err());
            let mut small = Vec::new();
            while let Ok(turn) = timeout(soon, arrivals.turn(12 * 1024, 0)).await {
                small.push(turn.unwrap());
            }
            assert_eq!(small.len(), 5);
            let state = arrivals.state.lock().unwrap();
            assert_eq!(state.lines[1].in_turn, long as u64);
            assert!(state.lines[0].in_turn <= 64 * KIB);
            drop(state);
            drop((first, small));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn frames_in_line_take_turns_within_a_window_raised_meanwhile() {
        // Six frames of 900 KiB wait behind a window of 320 KiB when a
        // closed connection's share raises it to 2,352 KiB. Two of them
        // fit, not as many as the narrow window took them for
        // (#470 review).
        const LEN: usize = 900 * 1024;
        let pair = pair(320 * KIB).await;
        let turns = |pair: &Pair| pair.arrivals.state.lock().unwrap().lines[1].in_turn;
        let first = pair.arrivals.turn(LEN, LEN).await.unwrap();
        let mut others = JoinSet::new();
        for _ in 0..5 {
            let arrivals = pair.arrivals.clone();
            others.spawn(async move {
                let turn = arrivals.turn(LEN, LEN).await.unwrap();
                sleep(Duration::from_millis(50)).await;
                drop(turn);
            });
        }
        sleep(Duration::from_millis(100)).await;
        assert_eq!(turns(&pair), LEN as u64);
        for window in [2352 * KIB, 4 * MIB] {
            pair.arrivals.raise(window);
            let in_turn = turns(&pair);
            assert!(in_turn <= window, "{in_turn} in a window of {window}");
        }
        assert_eq!(turns(&pair), 3 * LEN as u64);
        drop(first);
        while let Some(done) = others.join_next().await {
            done.unwrap();
            assert!(turns(&pair) <= 4 * MIB);
        }
        let state = pair.arrivals.state.lock().unwrap();
        assert_eq!((state.waiting, state.lines[1].in_turn), (0, 0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_frame_that_leaves_the_line_gives_its_place_to_the_next() {
        let pair = pair(256 * KIB).await;
        let arrivals = pair.arrivals.clone();
        let len = 200 * 1024;
        let first = arrivals.turn(len, len).await.unwrap();
        let mut second = Box::pin(arrivals.turn(len, len));
        let mut third = Box::pin(arrivals.turn(len, len));
        let soon = Duration::from_millis(20);
        assert!(timeout(soon, &mut second).await.is_err());
        assert!(timeout(soon, &mut third).await.is_err());
        // A small one waits for neither.
        drop(arrivals.turn(1000, 1000).await.unwrap());
        // One gives up in line; another had its turn and never took it.
        drop(first);
        drop(second);
        let third = timeout(soon, third).await.expect("the third's turn");
        let mut fourth = Box::pin(arrivals.turn(len, len));
        assert!(timeout(soon, &mut fourth).await.is_err());
        drop(fourth);
        drop(third);
        let state = arrivals.state.lock().unwrap();
        assert_eq!((state.waiting, state.lines[1].in_turn), (0, 0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn small_frames_waiting_for_budget_stay_within_the_window_too() {
        // Whole frames that wait for the receive budget are held by
        // nothing but their turns. Forty of 12 KiB are nearly twice the
        // window (#470 review).
        const WINDOW: u64 = 256 * KIB;
        const FRAMES: u64 = 40;
        let pair = pair(WINDOW).await;
        let budget = Arc::new(Budget::new(64 * 1024, 0));
        // The runtime takes nothing.
        let stalled = budget.acquire(Lane::Unary, 64 * 1024).await.unwrap();
        let frame = evidence_frame(&[7; 12 * 1024]).unwrap();
        let mut frames = JoinSet::new();
        for _ in 0..FRAMES {
            let mut send = pair.sender.open_uni().await.unwrap();
            send.write_all(&frame).await.unwrap();
            send.finish().unwrap();
            let recv = pair.node.accept_uni().await.unwrap();
            let (arrivals, budget) = (pair.arrivals.clone(), budget.clone());
            frames.spawn(async move {
                FrameStream::new(recv, &arrivals, Some((&budget, Lane::Unary)))
                    .only_frame(Duration::from_secs(10))
                    .await
                    .map(|_| ())
                    .unwrap();
            });
        }
        sleep(Duration::from_millis(200)).await;
        let (_probe, credit) = pair.credit().await;
        let unread = pair.windows.held().saturating_sub(credit);
        let read = (FRAMES * frame.len() as u64).saturating_sub(unread);
        assert!(read <= WINDOW, "{read} bytes read, and none of the budget");
        drop(stalled);
        while let Some(arrived) = frames.join_next().await {
            arrived.unwrap();
        }
        assert_eq!(budget.in_flight(), 0);
    }
}
