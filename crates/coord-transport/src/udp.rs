//! The size of an endpoint's UDP socket buffers.
//!
//! A QUIC endpoint is one UDP socket for every connection it holds, and
//! what arrives while the endpoint's task isn't reading waits in the
//! socket's receive buffer. When the buffer is full the kernel drops the
//! datagram, and QUIC finds out a round trip later, as a loss. Linux gives
//! a socket `net.core.rmem_default`, 208 KiB on most hosts. A Jepsen run
//! of the carry saw each node drop about 200 to 350 datagrams at that
//! size. So an endpoint asks for more ([`Limits::udp_receive_buffer`],
//! [`Limits::udp_send_buffer`]).
//!
//! Without privilege, Linux caps what a socket is given at
//! `net.core.rmem_max` (`wmem_max` for sending), whatever it asks for. So
//! the request is clamped to the cap it reads, and what the kernel then
//! reports is kept ([`SocketBuffers`]) for the daemon to log at startup:
//! a host whose cap is still the default gets little more than before,
//! and the log says so. A request no larger than what the socket has is
//! not made, so a host with larger defaults isn't shrunk. A size the
//! kernel refuses is reported, not fatal: the socket still serves.
//!
//! [`Limits::udp_receive_buffer`]: crate::Limits::udp_receive_buffer
//! [`Limits::udp_send_buffer`]: crate::Limits::udp_send_buffer

use core::fmt;
use std::io;

/// One direction's buffer: what was asked for and what the kernel says
/// the socket has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BufferGrant {
    /// What the endpoint wanted, in bytes; `None` where it asked for
    /// nothing ([`crate::Limits`]).
    pub wanted: Option<usize>,
    /// The system's cap, where it could be read: `net.core.rmem_max` or
    /// `wmem_max` on Linux.
    pub cap: Option<usize>,
    /// What was asked of the kernel: `wanted` clamped to `cap`. `None`
    /// where nothing was asked, including when the socket already had at
    /// least that much.
    pub asked: Option<usize>,
    /// The size the socket reports after the request, in bytes. Linux
    /// reports twice what it was given, the other half being its own
    /// bookkeeping (`socket(7)`).
    pub granted: Option<usize>,
    /// Why the kernel refused the request, or the size couldn't be read.
    pub error: Option<String>,
}

/// What an endpoint's UDP socket was given, both ways
/// ([`crate::Transport::socket_buffers`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SocketBuffers {
    /// The receive buffer (`SO_RCVBUF`).
    pub receive: BufferGrant,
    /// The send buffer (`SO_SNDBUF`).
    pub send: BufferGrant,
}

/// What to ask the kernel for: `wanted`, clamped to `cap`, unless the
/// socket already has at least that (`current`). `None` asks nothing.
fn request(wanted: Option<usize>, cap: Option<usize>, current: Option<usize>) -> Option<usize> {
    let asked = match cap {
        Some(cap) => wanted?.min(cap),
        None => wanted?,
    };
    match current {
        Some(current) if current >= asked => None,
        _ => Some(asked),
    }
}

/// A cap as `/proc/sys/net/core/rmem_max` holds it: a decimal number of
/// bytes and a newline.
fn parse_cap(text: &str) -> Option<usize> {
    text.trim().parse().ok()
}

/// The receive and send caps on this host: Linux's `rmem_max` and
/// `wmem_max`, and none elsewhere.
fn caps() -> (Option<usize>, Option<usize>) {
    if cfg!(target_os = "linux") {
        let read = |name: &str| {
            std::fs::read_to_string(format!("/proc/sys/net/core/{name}"))
                .ok()
                .as_deref()
                .and_then(parse_cap)
        };
        (read("rmem_max"), read("wmem_max"))
    } else {
        (None, None)
    }
}

/// Ask for `receive` and `send` bytes on `socket`, before the endpoint
/// takes it, and say what it was given.
pub(crate) fn size(
    socket: &std::net::UdpSocket,
    receive: Option<usize>,
    send: Option<usize>,
) -> SocketBuffers {
    let (receive_cap, send_cap) = caps();
    let state = match quinn::udp::UdpSocketState::new(socket.into()) {
        Ok(state) => state,
        Err(e) => {
            let failed = |wanted, cap| BufferGrant {
                wanted,
                cap,
                asked: None,
                granted: None,
                error: Some(e.to_string()),
            };
            return SocketBuffers {
                receive: failed(receive, receive_cap),
                send: failed(send, send_cap),
            };
        }
    };
    SocketBuffers {
        receive: grant(
            receive,
            receive_cap,
            || state.recv_buffer_size(socket.into()),
            |bytes| state.set_recv_buffer_size(socket.into(), bytes),
        ),
        send: grant(
            send,
            send_cap,
            || state.send_buffer_size(socket.into()),
            |bytes| state.set_send_buffer_size(socket.into(), bytes),
        ),
    }
}

/// One direction of [`size`].
fn grant(
    wanted: Option<usize>,
    cap: Option<usize>,
    read: impl Fn() -> io::Result<usize>,
    set: impl FnOnce(usize) -> io::Result<()>,
) -> BufferGrant {
    let mut error = None;
    let current = read().map_err(|e| error = Some(e.to_string())).ok();
    let asked = request(wanted, cap, current);
    if let Some(bytes) = asked
        && let Err(e) = set(bytes)
    {
        error = Some(e.to_string());
    }
    let granted = read().map_err(|e| error = Some(e.to_string())).ok();
    BufferGrant {
        wanted,
        cap,
        asked,
        granted,
        error,
    }
}

impl fmt::Display for BufferGrant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.granted {
            Some(granted) => write!(f, "{granted} bytes")?,
            None => f.write_str("size unknown")?,
        }
        match (self.wanted, self.asked) {
            (None, _) => f.write_str(" (nothing asked)")?,
            (Some(_), None) if self.error.is_none() => {
                f.write_str(" (already at least what was wanted)")?;
            }
            (Some(wanted), asked) => {
                write!(f, " (wanted {wanted}")?;
                if let Some(cap) = self.cap {
                    write!(f, ", cap {cap}")?;
                }
                if let Some(asked) = asked {
                    write!(f, ", asked {asked}")?;
                }
                f.write_str(")")?;
            }
        }
        if let Some(error) = &self.error {
            write!(f, ", refused: {error}")?;
        }
        Ok(())
    }
}

impl fmt::Display for SocketBuffers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "udp receive buffer {}; send buffer {}",
            self.receive, self.send
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_is_clamped_to_the_cap_and_never_shrinks_the_socket() {
        // Clamped to the cap.
        assert_eq!(request(Some(4 << 20), Some(212_992), None), Some(212_992));
        assert_eq!(request(Some(4 << 20), Some(8 << 20), None), Some(4 << 20));
        // No cap read: asked as wanted.
        assert_eq!(request(Some(4 << 20), None, None), Some(4 << 20));
        // Nothing wanted, nothing asked.
        assert_eq!(request(None, Some(212_992), Some(212_992)), None);
        // The socket already has at least that much: not asked.
        assert_eq!(request(Some(4 << 20), Some(212_992), Some(212_992)), None);
        assert_eq!(request(Some(1 << 20), None, Some(2 << 20)), None);
        // It has less: asked.
        assert_eq!(
            request(Some(4 << 20), Some(8 << 20), Some(212_992)),
            Some(4 << 20)
        );
    }

    #[test]
    fn a_cap_parses_as_proc_holds_it() {
        assert_eq!(parse_cap("212992\n"), Some(212_992));
        assert_eq!(parse_cap(" 7500000 "), Some(7_500_000));
        assert_eq!(parse_cap(""), None);
        assert_eq!(parse_cap("-1\n"), None);
        assert_eq!(parse_cap("lots"), None);
    }

    #[test]
    fn a_grant_reports_what_the_kernel_said() {
        let size = std::cell::Cell::new(212_992);
        let g = grant(
            Some(4 << 20),
            Some(1 << 20),
            || Ok(size.get()),
            |bytes| {
                size.set(2 * bytes);
                Ok(())
            },
        );
        assert_eq!(g.asked, Some(1 << 20));
        assert_eq!(g.granted, Some(2 << 20));
        assert_eq!(g.error, None);
        assert_eq!(
            g.to_string(),
            "2097152 bytes (wanted 4194304, cap 1048576, asked 1048576)"
        );

        let g = grant(
            Some(4 << 20),
            None,
            || Ok(212_992),
            |_| Err(io::Error::from(io::ErrorKind::PermissionDenied)),
        );
        assert_eq!(g.asked, Some(4 << 20));
        assert_eq!(g.granted, Some(212_992));
        assert!(g.error.is_some());
        assert!(
            g.to_string()
                .starts_with("212992 bytes (wanted 4194304, asked 4194304), refused: ")
        );

        let mut set = false;
        let g = grant(
            Some(1 << 20),
            None,
            || Ok(2 << 20),
            |_| {
                set = true;
                Ok(())
            },
        );
        assert!(!set);
        assert_eq!(g.asked, None);
        assert_eq!(
            g.to_string(),
            "2097152 bytes (already at least what was wanted)"
        );

        let g = grant(None, Some(212_992), || Ok(212_992), |_| unreachable!());
        assert_eq!(g.to_string(), "212992 bytes (nothing asked)");
    }

    #[test]
    fn a_bound_socket_gets_at_least_what_it_asked_within_the_cap() {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let buffers = size(&socket, Some(1 << 20), Some(1 << 20));
        for b in [&buffers.receive, &buffers.send] {
            assert_eq!(b.error, None, "{buffers}");
            let granted = b.granted.expect("the size reads back");
            // Asked or not, the socket now has the request as clamped, or
            // more (Linux reports twice what it gives).
            let floor = request(b.wanted, b.cap, None).unwrap();
            assert!(granted >= floor, "{buffers}");
        }
    }
}
