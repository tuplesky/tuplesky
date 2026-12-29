//! Shared destination and node budgets (task-31; design Sections 3.3,
//! 11.3): bytes handed to QUIC and unacknowledged, plus stream opens in
//! flight, are bounded per destination across every lane and connection
//! to it, and per node across every destination, so more connections
//! never multiply the allowed window. A reserve of each budget is usable
//! only by the control lane: a saturated bulk or watch lane cannot take
//! the bytes recovery and votes need.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::lane::Lane;

/// Budget configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetLimits {
    /// Bytes in flight per destination (all lanes and connections).
    pub destination_bytes: usize,
    /// Bytes in flight across every destination.
    pub node_bytes: usize,
    /// Part of each budget only the control lane may use.
    pub control_reserve: usize,
    /// Stream opens in flight per destination.
    pub max_opens: usize,
    /// Bytes of requests and peer frames that arrived whole and wait for
    /// the runtime, across every stream and connection (task-d26, #312
    /// finding 5). A frame takes its length once all of it is here
    /// (task-d171), and keeps it until the runtime takes the event that
    /// carries it. Until it has it, it counts under its connection's
    /// window ([`BudgetLimits::window_bytes`]), as does whatever else is
    /// still arriving. The control reserve applies.
    ///
    /// A delivery or an answer on a connection this side dialed takes none
    /// of it: the runtime may be the caller, waiting for that answer and
    /// taking no events meanwhile (#406 review).
    pub receive_bytes: usize,
    /// Bytes of frames queued for one destination and not yet admitted
    /// in flight (#312 finding 5). A frame takes its length from this
    /// budget when it is queued, or is refused as
    /// [`crate::SendError::QueueFull`], and keeps it until the destination
    /// and node budgets admit it in flight, so the queue's frame counts
    /// are no longer its only bound. The control reserve applies here too.
    pub queued_bytes: usize,
    /// Bytes of frames queued across every destination, as
    /// `queued_bytes` (#312 finding 5).
    pub node_queued_bytes: usize,
    /// The sum of the connections' receive windows (task-d171): what the
    /// endpoint's connections may hold in QUIC, received and unread. The
    /// parts read of frames still arriving are bounded by the same windows
    /// once more, or, on a connection where a frame is longer than three
    /// quarters of its window, by that frame and a quarter of the window.
    ///
    /// A connection of another node, a frontend or a collector has its
    /// lane's whole window ([`crate::LaneLimits::receive_window`]). A
    /// client's has it while few are open, and less the more there are:
    /// 256 KiB at the least on the defaults, a quarter of this over
    /// [`crate::Limits::max_connections`], and never under 64 KiB: an
    /// endpoint for which that comes to more than this is not bound
    /// ([`crate::TransportError::WindowsTooSmall`]). The first kinds always
    /// get what they need, and alone can take the sum past this. A
    /// quarter or more, at the default limits and before what the first
    /// kinds take, is kept for widening the windows of connections
    /// whose frames wait for one another, and a client's frame that finds
    /// none of it left is refused, its stream reset. A widened window
    /// counts until its bytes were read, since a sender keeps the credit it
    /// was told of.
    pub window_bytes: u64,
}

impl Default for BudgetLimits {
    fn default() -> Self {
        BudgetLimits {
            destination_bytes: 16 * 1024 * 1024,
            node_bytes: 64 * 1024 * 1024,
            control_reserve: 2 * 1024 * 1024,
            max_opens: 512,
            receive_bytes: 64 * 1024 * 1024,
            queued_bytes: 64 * 1024 * 1024,
            node_queued_bytes: 512 * 1024 * 1024,
            window_bytes: 256 * 1024 * 1024,
        }
    }
}

/// Why a frame cannot be admitted at all (it would never fit).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BudgetError {
    /// Larger than what the lane may ever hold in flight.
    TooLarge {
        /// Requested bytes.
        bytes: usize,
        /// Bytes the lane may hold at most.
        limit: usize,
    },
}

#[derive(Debug, Default)]
struct Counters {
    in_flight: AtomicUsize,
    peak: AtomicUsize,
}

/// A byte budget with a control-only reserve.
#[derive(Debug)]
pub struct Budget {
    /// Every byte in flight (capacity).
    all: Arc<Semaphore>,
    /// Bytes non-control lanes may hold (capacity minus the reserve).
    shared: Arc<Semaphore>,
    capacity: usize,
    reserve: usize,
    counters: Arc<Counters>,
}

impl Budget {
    /// A budget of `capacity` bytes with `reserve` for control.
    pub fn new(capacity: usize, reserve: usize) -> Self {
        let capacity = capacity.max(1);
        let reserve = reserve.min(capacity);
        Budget {
            all: Arc::new(Semaphore::new(capacity)),
            shared: Arc::new(Semaphore::new(capacity - reserve)),
            capacity,
            reserve,
            counters: Arc::new(Counters::default()),
        }
    }

    /// Most bytes a lane may hold in flight at once.
    pub const fn limit(&self, lane: Lane) -> usize {
        match lane {
            Lane::Control => self.capacity,
            _ => self.capacity - self.reserve,
        }
    }

    /// Bytes in flight now.
    pub fn in_flight(&self) -> usize {
        self.counters.in_flight.load(Ordering::SeqCst)
    }

    /// Most bytes ever in flight.
    pub fn peak(&self) -> usize {
        self.counters.peak.load(Ordering::SeqCst)
    }

    /// Reject up front what could never be admitted.
    pub fn check(&self, lane: Lane, bytes: usize) -> Result<(), BudgetError> {
        let limit = self.limit(lane);
        if bytes > limit || u32::try_from(bytes).is_err() {
            return Err(BudgetError::TooLarge { bytes, limit });
        }
        Ok(())
    }

    /// `bytes` of budget for `lane` if there is room now, without
    /// waiting; `None` if there is not or the lane could never hold them.
    pub fn try_acquire(&self, lane: Lane, bytes: usize) -> Option<BytesPermit> {
        self.check(lane, bytes).ok()?;
        let n = bytes as u32;
        let shared = match lane {
            Lane::Control => None,
            _ => Some(self.shared.clone().try_acquire_many_owned(n).ok()?),
        };
        let all = self.all.clone().try_acquire_many_owned(n).ok()?;
        Some(self.permit(all, shared, bytes))
    }

    fn permit(
        &self,
        all: OwnedSemaphorePermit,
        shared: Option<OwnedSemaphorePermit>,
        bytes: usize,
    ) -> BytesPermit {
        let now = self.counters.in_flight.fetch_add(bytes, Ordering::SeqCst) + bytes;
        self.counters.peak.fetch_max(now, Ordering::SeqCst);
        BytesPermit {
            _all: all,
            _shared: shared,
            bytes,
            counters: self.counters.clone(),
        }
    }

    /// Wait for `bytes` of budget for `lane`.
    pub async fn acquire(&self, lane: Lane, bytes: usize) -> Result<BytesPermit, BudgetError> {
        self.check(lane, bytes)?;
        let n = bytes as u32;
        let shared = match lane {
            Lane::Control => None,
            _ => Some(
                self.shared
                    .clone()
                    .acquire_many_owned(n)
                    .await
                    .expect("budget semaphore never closes"),
            ),
        };
        let all = self
            .all
            .clone()
            .acquire_many_owned(n)
            .await
            .expect("budget semaphore never closes");
        Ok(self.permit(all, shared, bytes))
    }
}

/// A queued frame's hold on its destination's and the node's queued
/// budgets ([`BudgetLimits::queued_bytes`]): taken when the frame is
/// queued, it goes with the frame until the frame is admitted in flight.
#[derive(Debug)]
pub struct Resident {
    _destination: BytesPermit,
    _node: BytesPermit,
}

impl Resident {
    /// `bytes` of both budgets for `lane` if both have room now.
    pub fn try_new(destination: &Budget, node: &Budget, lane: Lane, bytes: usize) -> Option<Self> {
        let destination = destination.try_acquire(lane, bytes)?;
        let node = node.try_acquire(lane, bytes)?;
        Some(Resident {
            _destination: destination,
            _node: node,
        })
    }
}

/// Bytes held against a [`Budget`]; released when dropped.
#[derive(Debug)]
pub struct BytesPermit {
    _all: OwnedSemaphorePermit,
    _shared: Option<OwnedSemaphorePermit>,
    bytes: usize,
    counters: Arc<Counters>,
}

impl Drop for BytesPermit {
    fn drop(&mut self) {
        self.counters
            .in_flight
            .fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// Stream opens in flight per destination.
#[derive(Debug)]
pub struct Opens {
    permits: Arc<Semaphore>,
}

impl Opens {
    /// Up to `max` opens.
    pub fn new(max: usize) -> Self {
        Opens {
            permits: Arc::new(Semaphore::new(max.max(1))),
        }
    }

    /// Wait for an open slot.
    pub async fn acquire(&self) -> OwnedSemaphorePermit {
        self.permits
            .clone()
            .acquire_owned()
            .await
            .expect("opens semaphore never closes")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_acquire_takes_what_fits_now_and_keeps_the_reserve() {
        let budget = Budget::new(100, 20);
        let a = budget.try_acquire(Lane::Unary, 60).unwrap();
        // 20 left of the shared 80: the reserve is not the bulk lane's.
        assert!(budget.try_acquire(Lane::Bulk, 30).is_none());
        let b = budget.try_acquire(Lane::Bulk, 20).unwrap();
        // Control may still take the reserve.
        let c = budget.try_acquire(Lane::Control, 20).unwrap();
        assert!(budget.try_acquire(Lane::Control, 1).is_none());
        assert_eq!(budget.in_flight(), 100);
        drop((a, b, c));
        assert_eq!(budget.in_flight(), 0);
        assert_eq!(budget.peak(), 100);
        // Never more than the lane may hold, room or not.
        assert!(budget.try_acquire(Lane::Unary, 81).is_none());
    }

    #[test]
    fn a_resident_frame_holds_both_budgets_or_neither() {
        let destination = Budget::new(100, 0);
        let node = Budget::new(50, 0);
        let a = Resident::try_new(&destination, &node, Lane::Unary, 40).unwrap();
        assert_eq!((destination.in_flight(), node.in_flight()), (40, 40));
        // The node has 10 left: refused, and the destination's share is
        // given back at once.
        assert!(Resident::try_new(&destination, &node, Lane::Unary, 20).is_none());
        assert_eq!((destination.in_flight(), node.in_flight()), (40, 40));
        drop(a);
        assert_eq!((destination.in_flight(), node.in_flight()), (0, 0));
    }
}
