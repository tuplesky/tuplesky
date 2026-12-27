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
//! - **Turns.** The frames of one connection that are read past their
//!   headers are, together, no longer than its window, or are one frame
//!   longer than that. A frame waits for its turn, in order, with nothing
//!   but its header read. One with a turn is read to its end as its bytes
//!   arrive, and takes the node's receive budget only once it is whole, so
//!   no budget is held for bytes still to come.
//! - **Room for what waits.** The bytes of frames waiting for a turn sit
//!   unread in the window. Before they could fill more than about half of
//!   it, the window is widened for them, so the frames with a turn always
//!   have the other half.
//!
//! Stopping at the window alone would not do: with many large frames sent
//! side by side, every one would be begun and none whole.
//!
//! A frame of at most [`TURN_FREE`] bytes needs no turn: it is one read,
//! and the streams a connection may open bound how many there are.
//!
//! **What a connection holds.** Read parts of at most its window (or one
//! frame), and unread bytes of at most its window as widened. [`Windows`]
//! bounds the sum of those. A client's frame that would need more room
//! than is left is refused at its header, and its stream reset.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use quinn::VarInt;
use tokio::sync::{Semaphore, SemaphorePermit};

/// The longest frame that is read without a turn: one read's worth.
pub(crate) const TURN_FREE: usize = 16 * 1024;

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
/// the part the frames with a turn have of it, it would never tell. That
/// also covers a window narrowed again, all at once or by steps: the
/// sender has credit left when it is, and the next read tells it of more
/// by the narrower window's eighth.
fn needed(window: u64, waiting: u64) -> u64 {
    window.max(window / 2 + waiting + waiting / 4)
}

struct State {
    /// The connection's window, without any widening.
    window: u64,
    /// What frames waiting for a turn may hold unread.
    waiting: u64,
    /// The window QUIC was last told.
    told: u64,
}

/// The arriving frames of one connection.
pub(crate) struct Arrivals {
    id: u64,
    conn: quinn::Connection,
    /// Bytes of the frames that have a turn, up to the window.
    turns: Semaphore,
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
            turns: Semaphore::new(permits(window)),
            stream_window,
            windows,
            state: Mutex::new(State {
                window,
                waiting: 0,
                told: window,
            }),
        }
    }

    /// Raise the connection's window to `window`. It is never lowered:
    /// QUIC cannot take back what it has told the sender.
    pub(crate) fn raise(&self, window: u64) {
        let mut state = self.state.lock().unwrap();
        if window > state.window {
            self.turns
                .add_permits(permits(window) - permits(state.window));
            state.window = window;
            self.settle(&mut state);
        }
    }

    /// Wait for a turn to read a frame of `len` bytes past its header.
    /// `unread` is the most of its stream that can wait unread meanwhile,
    /// but for the stream's own window.
    pub(crate) async fn turn(&self, len: usize, unread: usize) -> Result<Turn<'_>, NoRoom> {
        if len <= TURN_FREE {
            return Ok(Turn { _bytes: None });
        }
        // Longer than the window, a frame takes all of it, and goes alone.
        let n = len.min(permits(self.state.lock().unwrap().window)) as u32;
        let bytes = match self.turns.try_acquire_many(n) {
            Ok(bytes) => bytes,
            Err(_) => {
                let _waits = self.wait((unread as u64).min(self.stream_window))?;
                self.turns
                    .acquire_many(n)
                    .await
                    .expect("turns semaphore never closes")
            }
        };
        Ok(Turn {
            _bytes: Some(bytes),
        })
    }

    /// Ends when the connection has.
    pub(crate) async fn closed(&self) {
        self.conn.closed().await;
    }

    /// Make room for `unread` bytes more to wait in the window.
    fn wait(&self, unread: u64) -> Result<Waits<'_>, NoRoom> {
        let mut state = self.state.lock().unwrap();
        let needed = needed(state.window, state.waiting + unread);
        if !self.windows.widen(self.id, needed - state.window) {
            return Err(NoRoom);
        }
        state.waiting += unread;
        self.tell(&mut state, needed);
        Ok(Waits {
            arrivals: self,
            unread,
        })
    }

    /// Bring the window in step with less waiting, or with a wider window.
    fn settle(&self, state: &mut State) {
        let needed = needed(state.window, state.waiting);
        self.windows.narrow(self.id, needed - state.window);
        self.tell(state, needed);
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

/// Permits for `window` bytes; a turn is taken as a `u32` of them.
fn permits(window: u64) -> usize {
    window.min(u64::from(u32::MAX >> 3)) as usize
}

/// A frame's turn: held while it is read, and until it has its receive
/// budget where it takes one.
pub(crate) struct Turn<'a> {
    _bytes: Option<SemaphorePermit<'a>>,
}

/// A frame waiting for its turn, and what its stream may hold unread.
struct Waits<'a> {
    arrivals: &'a Arrivals,
    unread: u64,
}

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        let mut state = self.arrivals.state.lock().unwrap();
        state.waiting -= self.unread;
        self.arrivals.settle(&mut state);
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
/// - **The rest**, a quarter or more, widens windows while frames wait for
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

    /// Connection `id`'s window needs widening by only `by` now.
    fn narrow(&self, id: u64, by: u64) {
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
    use super::*;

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
        windows.narrow(1, 0);
        assert!(windows.widen(200, 20 * MIB));
        assert!(!windows.widen(201, 20 * MIB));
        assert!(windows.widen(0, 20 * MIB), "a node's was held to the rest");
        // One already gone.
        windows.leave(200);
        assert!(windows.widen(200, 20 * MIB));
        windows.narrow(200, MIB);
    }
}
