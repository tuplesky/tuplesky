//! A floor under the congestion window of a link between a domain's nodes
//! ([`Limits::window_floor`]), which is higher on a longer path ([`on_a_path`]).
//!
//! The floor is off after persistent congestion, when everything sent for three
//! probe timeouts was lost: such a path starts over from the controller's own
//! least window (RFC 9002, Section 7.6). It is back once a packet sent since has
//! arrived.
//!
//! An accepted connection names its lane and its role only after the
//! handshake, so a connection's floor can be set while it runs ([`set`]).
//!
//! [`Limits::window_floor`]: crate::Limits::window_floor

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use quinn::congestion::{
    BbrConfig, Controller, ControllerFactory, ControllerMetrics, CubicConfig, NewRenoConfig,
};
use quinn_proto::RttEstimator;

use crate::config::Congestion;

type Factory = Arc<dyn ControllerFactory + Send + Sync>;

/// Makes the controller of each connection, with a window of `floor` bytes at
/// least. 0 leaves it all to the controller.
pub(crate) fn factory(congestion: Congestion, floor: u64) -> Factory {
    let inner: Factory = match congestion {
        Congestion::Cubic => Arc::new(CubicConfig::default()),
        Congestion::Bbr => Arc::new(BbrConfig::default()),
        Congestion::NewReno => Arc::new(NewRenoConfig::default()),
    };
    Arc::new(FlooredConfig { inner, floor })
}

/// Sets the floor of the connection whose controller this is, or is a copy of.
pub(crate) fn set(controller: Box<dyn Controller>, floor: u64) {
    if let Ok(floored) = controller.into_any().downcast::<Floored>() {
        floored.floor.store(floor, Ordering::Relaxed);
    }
}

/// The round trip up to which the floor is the one that was set.
const NEAR: Duration = Duration::from_millis(40);

/// How much longer a round trip adds that floor once more.
const ONCE_MORE: Duration = Duration::from_millis(52);

/// The floor of a path with that round trip, where `floor` is the one that was set.
///
/// A window lets through so much a round trip, so one floor is a lower rate the longer
/// the path. This one adds what 10 Mbit/s have under way in the time past [`NEAR`], at
/// the default of 64 KiB. So the floor is never more than such a path holds with a
/// queue of 14 KiB, whatever its length. It ends at four times what was set.
pub(crate) fn on_a_path(floor: u64, round_trip: Duration) -> u64 {
    let past = round_trip.saturating_sub(NEAR).min(3 * ONCE_MORE);
    let more = u128::from(floor) * past.as_micros() / ONCE_MORE.as_micros();
    floor.saturating_add(u64::try_from(more).unwrap_or(u64::MAX))
}

struct FlooredConfig {
    inner: Factory,
    floor: u64,
}

impl ControllerFactory for FlooredConfig {
    fn build(self: Arc<Self>, now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(Floored {
            inner: self.inner.clone().build(now, current_mtu),
            floor: Arc::new(AtomicU64::new(self.floor)),
            round_trip: Duration::ZERO,
            collapsed: None,
        })
    }
}

/// A controller that `inner` decides for, except that the window is never below
/// the floor. What `inner` holds is not touched, so above the floor the window is
/// what it would be without one.
struct Floored {
    inner: Box<dyn Controller>,
    /// Shared with every copy: quinn copies a connection's controller for a new
    /// path, and to show it.
    floor: Arc<AtomicU64>,
    /// The least that a packet took to be acknowledged, or nothing before one was. A
    /// full queue makes the others longer, and is no reason to put more into it.
    round_trip: Duration,
    /// When persistent congestion was found, until a packet sent later than that
    /// arrived.
    collapsed: Option<Instant>,
}

impl Floored {
    fn floor(&self) -> u64 {
        match self.collapsed {
            Some(_) => 0,
            None => on_a_path(self.floor.load(Ordering::Relaxed), self.round_trip),
        }
    }
}

impl Controller for Floored {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {
        self.inner.on_sent(now, bytes, last_packet_number);
    }

    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        rtt: &RttEstimator,
    ) {
        if self.collapsed.is_some_and(|at| sent > at) {
            self.collapsed = None;
        }
        let took = now.saturating_duration_since(sent);
        if self.round_trip.is_zero() || took < self.round_trip {
            self.round_trip = took;
        }
        self.inner.on_ack(now, sent, bytes, app_limited, rtt);
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        self.inner
            .on_end_acks(now, in_flight, app_limited, largest_packet_num_acked);
    }

    fn on_congestion_event(
        &mut self,
        now: Instant,
        sent: Instant,
        is_persistent_congestion: bool,
        lost_bytes: u64,
    ) {
        if is_persistent_congestion {
            self.collapsed = Some(now);
        }
        self.inner
            .on_congestion_event(now, sent, is_persistent_congestion, lost_bytes);
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.inner.on_mtu_update(new_mtu);
    }

    fn window(&self) -> u64 {
        self.inner.window().max(self.floor())
    }

    fn metrics(&self) -> ControllerMetrics {
        let mut metrics = self.inner.metrics();
        metrics.congestion_window = self.window();
        metrics
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(Floored {
            inner: self.inner.clone_box(),
            floor: self.floor.clone(),
            round_trip: self.round_trip,
            collapsed: self.collapsed,
        })
    }

    fn initial_window(&self) -> u64 {
        self.inner.initial_window().max(self.floor())
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}
