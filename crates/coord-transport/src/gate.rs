//! The pre-bind gate (task-d122; design Section 11.2): what a connection
//! without a client certificate may do before it binds a session.
//!
//! The native API plane does not require a client certificate. A caller
//! without one is authorized by the session binding it presents above
//! this layer, so until it binds it is an unauthenticated party, and the
//! owner's rule is that an unauthenticated party gets no influence on
//! resources or availability. So such a connection, until its
//! `BindAck`, holds:
//! - one place under [`Limits::max_unbound`], apart from the connection
//!   cap every certificate holder shares, for at most
//!   [`Limits::bind_deadline`] from the end of its TLS handshake;
//! - the stream limits and windows every accepted connection starts at
//!   (QUIC credit cannot be taken back once advertised), never its
//!   lane's;
//! - one stream, carrying one `Bind` frame of at most
//!   [`SESSION_BIND_MAX_FRAME`] bytes, refused from its header otherwise
//!   and read under no shared budget.
//!
//! The bind is then checked here, before the runtime sees anything: first
//! whether the node takes binds at all ([`Transport::publish_fresh_until`]),
//! then the token, by the [`BindGate`] the runtime installs. A refusal
//! closes the connection with [`CloseCode::Rejected`] and one of two fixed
//! reasons, [`BIND_REFUSED`] or [`BIND_UNAVAILABLE`], which clients match
//! exactly. A second stream before the `BindAck` closes the connection.
//! Nothing of a connection refused after its `Hello` reaches the
//! runtime: no `Connected`, no request and no `Closed`. One refused
//! before then, at the cap, the handshake or its `Hello`, is reported as
//! every refused handshake is, by a `Closed` with no lane, sent without
//! waiting for room in the event queue.
//!
//! The runtime still decides the binding: the gate only keeps what an
//! unauthenticated party can make this node do to the cost of one
//! handshake and one token check.
//!
//! Before any of that, the caller proves its address (#390): an attempt
//! whose address is not validated is answered with a QUIC Retry
//! ([`Limits::retry`]), so the handshake and the place go only to a
//! party that receives what is sent to the address it claims. And one
//! address holds at most [`Limits::max_unbound_per_address`] of the
//! places ([`AddressPlaces`]), so a flood needs that many addresses, each
//! answering, for every place it takes beyond them.
//!
//! [`Limits::max_unbound`]: crate::Limits::max_unbound
//! [`Limits::bind_deadline`]: crate::Limits::bind_deadline
//! [`Limits::retry`]: crate::Limits::retry
//! [`Limits::max_unbound_per_address`]: crate::Limits::max_unbound_per_address
//! [`SESSION_BIND_MAX_FRAME`]: coord_types::wire_v1::SESSION_BIND_MAX_FRAME
//! [`Transport::publish_fresh_until`]: crate::Transport::publish_fresh_until
//! [`CloseCode::Rejected`]: crate::CloseCode::Rejected

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex};

use coord_types::wire_v1::Frame;

/// The close reason of a bind refused for its credential: the caller's
/// token will not do here, now or later.
pub const BIND_REFUSED: &str = "bind refused";

/// The close reason of a bind refused because this node cannot decide
/// binds now: the caller keeps its token and retries, here or at another
/// node.
pub const BIND_UNAVAILABLE: &str = "bind unavailable";

/// What the gate says of a bind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindCheck {
    /// The token verifies: the bind goes to the runtime, which decides it.
    Pass,
    /// Refused for its credential ([`BIND_REFUSED`]).
    Refused,
    /// This node cannot check it now ([`BIND_UNAVAILABLE`]).
    Unavailable,
}

/// Checks the bind of a connection without a client certificate before
/// the runtime sees it (task-d122), the way an [`IdentityBinder`] checks
/// a certificate: the runtime supplies it, and this crate learns nothing
/// about sessions or tokens.
///
/// It runs on the connection's task, once per connection at most. It
/// must decide from what it holds, without waiting on the runtime.
///
/// [`IdentityBinder`]: crate::IdentityBinder
pub trait BindGate: Send + Sync {
    /// Check `frame`, a `Bind` of the version this build reads.
    fn check(&self, frame: &Frame) -> BindCheck;
}

/// The places under [`Limits::max_unbound`] each address holds (#390):
/// at most [`Limits::max_unbound_per_address`] at once.
///
/// [`Limits::max_unbound`]: crate::Limits::max_unbound
/// [`Limits::max_unbound_per_address`]: crate::Limits::max_unbound_per_address
#[derive(Debug)]
pub(crate) struct AddressPlaces {
    limit: usize,
    held: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl AddressPlaces {
    pub(crate) fn new(limit: usize) -> Self {
        AddressPlaces {
            limit,
            held: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// One of `ip`'s places, or none where its address holds them all.
    /// The place is given back when the result is dropped.
    pub(crate) fn take(&self, ip: IpAddr) -> Option<AddressPlace> {
        let address = address_of(ip);
        let mut held = self.held.lock().unwrap();
        let count = held.entry(address).or_insert(0);
        if *count >= self.limit {
            if *count == 0 {
                held.remove(&address);
            }
            return None;
        }
        *count += 1;
        Some(AddressPlace {
            address,
            held: self.held.clone(),
        })
    }

    /// The places `ip`'s address holds now.
    #[cfg(test)]
    fn held(&self, ip: IpAddr) -> usize {
        let held = self.held.lock().unwrap();
        held.get(&address_of(ip)).copied().unwrap_or(0)
    }
}

/// One place an address holds ([`AddressPlaces::take`]), given back on
/// drop.
#[derive(Debug)]
pub(crate) struct AddressPlace {
    address: IpAddr,
    held: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl Drop for AddressPlace {
    fn drop(&mut self) {
        let mut held = self.held.lock().unwrap();
        if let Some(count) = held.get_mut(&self.address) {
            *count -= 1;
            if *count == 0 {
                held.remove(&self.address);
            }
        }
    }
}

/// The address a caller at `ip` is counted under: an IPv4 address as it
/// is, the same one carried in IPv6 as itself, and any other IPv6
/// address by its /64, the block one host is usually given, since a
/// host holding a /64 can send from any address in it.
pub(crate) fn address_of(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => {
                let prefix = u128::from(v6) & !((1u128 << 64) - 1);
                IpAddr::V6(Ipv6Addr::from(prefix))
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn an_address_holds_at_most_its_limit_and_gets_them_back() {
        let places = AddressPlaces::new(2);
        let a = places.take(ip("192.0.2.1")).unwrap();
        let _b = places.take(ip("192.0.2.1")).unwrap();
        assert!(places.take(ip("192.0.2.1")).is_none());
        // Another address is counted apart.
        let other = places.take(ip("192.0.2.2")).unwrap();
        drop(a);
        let _c = places.take(ip("192.0.2.1")).unwrap();
        assert!(places.take(ip("192.0.2.1")).is_none());
        drop(other);
        assert_eq!(places.held(ip("192.0.2.2")), 0);
        assert!(places.held.lock().unwrap().get(&ip("192.0.2.2")).is_none());
    }

    #[test]
    fn a_zero_limit_takes_nothing_and_keeps_no_entry() {
        let places = AddressPlaces::new(0);
        assert!(places.take(ip("192.0.2.1")).is_none());
        assert!(places.held.lock().unwrap().is_empty());
    }

    #[test]
    fn an_ipv6_host_is_counted_by_its_slash_64() {
        let places = AddressPlaces::new(1);
        let _a = places.take(ip("2001:db8:1:2::1")).unwrap();
        assert!(places.take(ip("2001:db8:1:2:ffff::9")).is_none());
        assert!(places.take(ip("2001:db8:1:3::1")).is_some());
    }

    #[test]
    fn an_ipv4_address_carried_in_ipv6_counts_as_itself() {
        let places = AddressPlaces::new(1);
        let _a = places.take(ip("192.0.2.7")).unwrap();
        assert!(places.take(ip("::ffff:192.0.2.7")).is_none());
        assert_eq!(address_of(ip("::ffff:192.0.2.7")), ip("192.0.2.7"));
    }
}
