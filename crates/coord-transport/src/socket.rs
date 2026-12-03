//! The kernel buffers of an endpoint's UDP socket.
//!
//! A socket gets the kernel's default receive buffer unless it asks for
//! more, and on many Linux hosts that is 208 KiB (`net.core.rmem_default`
//! 212992). The lanes' flow-control windows (4 to 16 MiB,
//! [`crate::LaneLimits`]) let a peer send far more than that in one
//! burst, and the kernel drops a datagram that arrives at a full buffer
//! silently: QUIC sees it as loss and backs off. The Jepsen runs saw it
//! (UDP `RcvbufErrors` on four of five voters on a runner with the 208 KiB
//! default, none on runners with 1 MiB).
//!
//! So a node's sockets ask for [`SOCKET_BUFFER_BYTES`] each way before
//! QUIC takes them. The kernel caps what it grants at its limit
//! (`net.core.rmem_max` and `net.core.wmem_max` on Linux), which an
//! operator raises (docs/operations/udp-buffers.md); what it granted is
//! read back and reported, so a host that caps it shows.

use std::io;
use std::net::UdpSocket;

use quinn::udp::UdpSocketState;

/// What a node's UDP socket asks for, each way: 4 MiB, the control
/// lane's window, which a burst on one connection can fill.
pub const SOCKET_BUFFER_BYTES: usize = 4 * 1024 * 1024;

/// A socket's buffer sizes as the kernel reports them after the ask.
///
/// Linux reports twice what it was asked for (it counts its own
/// bookkeeping), up to twice its limit; other systems report the size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SocketBuffers {
    /// What was asked for, each way.
    pub asked: usize,
    /// The receive buffer (`SO_RCVBUF`) the kernel reports.
    pub recv: usize,
    /// The send buffer (`SO_SNDBUF`) the kernel reports.
    pub send: usize,
}

impl SocketBuffers {
    /// Whether the kernel reports less than was asked for either way: a
    /// limit below the ask, which the host's operator raises.
    pub fn short(&self) -> bool {
        self.recv < self.asked || self.send < self.asked
    }
}

/// Ask the kernel for `bytes` of receive and send buffer on `socket`, and
/// read back what it granted.
///
/// Asking is best effort: Linux grants up to its limit without an error,
/// and a system that refuses a size above its limit leaves the default,
/// which the reading shows. Only failing to read the sizes back is an
/// error.
pub fn size_buffers(socket: &UdpSocket, bytes: usize) -> io::Result<SocketBuffers> {
    let state = UdpSocketState::new(socket.into())?;
    let _ = state.set_recv_buffer_size(socket.into(), bytes);
    let _ = state.set_send_buffer_size(socket.into(), bytes);
    Ok(SocketBuffers {
        asked: bytes,
        recv: state.recv_buffer_size(socket.into())?,
        send: state.send_buffer_size(socket.into())?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_socket_reports_what_it_was_granted() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let small = size_buffers(&socket, 64 * 1024).unwrap();
        assert_eq!(small.asked, 64 * 1024);
        // Far under any limit, so granted in full (Linux reports double).
        assert!(
            small.recv >= small.asked && small.send >= small.asked,
            "{small:?}"
        );
        assert!(!small.short());

        // Asking again for more never reports less than before, whatever
        // the host's limit.
        let large = size_buffers(&socket, SOCKET_BUFFER_BYTES).unwrap();
        assert_eq!(large.asked, SOCKET_BUFFER_BYTES);
        assert!(
            large.recv >= small.recv && large.send >= small.send,
            "{large:?}"
        );
    }

    #[test]
    fn short_is_less_than_asked_either_way() {
        let full = SocketBuffers {
            asked: 8,
            recv: 16,
            send: 8,
        };
        assert!(!full.short());
        assert!(SocketBuffers { recv: 4, ..full }.short());
        assert!(SocketBuffers { send: 7, ..full }.short());
    }
}
