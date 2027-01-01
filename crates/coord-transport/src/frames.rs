//! Exact frames on streams: the `wire_v1` reader over bounded stream
//! reads, never socket chunks as messages.

use std::time::Duration;

use crate::arrive::{Arrivals, NoRoom, Turn};
use crate::budget::{Budget, BytesPermit};
use crate::lane::Lane;
use coord_types::wire_v1::{Frame, FrameReader, HEADER_LEN, WireError, encode_frame};
use quinn::RecvStream;
use tokio::time::timeout;

/// Kind of a peer-evidence frame: an opaque consensus message (the
/// `coord-consensus` protocol encoding) in the protocol-evidence class.
pub const KIND_PEER_EVIDENCE: u16 = 0x0300;

/// The only peer-evidence frame version this build understands. A frame
/// of any other version is refused at the boundary, not passed inward.
pub const PEER_EVIDENCE_VERSION: u16 = 1;

/// The capability a peer-plane `Hello` offers, and its `HelloAck`
/// grants, when a peer stream may carry several peer-evidence frames one
/// after another rather than exactly one (task-d61; registered in
/// `spec/wire-v1.md`). Each frame is unchanged; only how many share a
/// stream is. A link where either end does not offer it carries one
/// frame a stream, as before it existed.
pub const CAPABILITY_FRAMES_PER_STREAM: u16 = 0x0020;

/// The most frames one peer stream may carry where
/// [`CAPABILITY_FRAMES_PER_STREAM`] is granted. A stream with more is a
/// protocol violation: the bound is the protocol's, not either end's
/// configuration, so a sender configured for more still sends no more.
pub const MAX_FRAMES_PER_STREAM: usize = 256;

/// Why a frame could not be read.
#[derive(Debug)]
pub enum FrameError {
    /// The frame violates the wire schema (length, class limit, kind).
    Wire(WireError),
    /// The stream ended before the frame was complete.
    Truncated,
    /// Bytes followed the frame on a one-frame stream.
    Trailing,
    /// The frame did not arrive within the deadline.
    Timeout,
    /// The stream failed.
    Stream(String),
    /// The frame is larger than the receive budget could ever hold.
    Budget(crate::budget::BudgetError),
    /// A client's frame had to wait for its turn, and the node had no
    /// window left for it to wait in (task-d171). Nothing past its header
    /// was read.
    NoRoom,
    /// The header named a kind, or a length, the read does not admit
    /// (task-d122). Nothing past the header was read.
    Refused {
        /// The kind the header named.
        kind: u16,
        /// The whole length it named, length field included.
        len: usize,
    },
}

/// What a frame's header must say before anything past it is read
/// (task-d122): its kind, where only one is admitted, and its whole
/// length, length field included, at most `max_len`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Admit {
    /// The one kind admitted, or any kind.
    pub kind: Option<u16>,
    /// The longest whole frame admitted.
    pub max_len: usize,
}

impl Admit {
    /// Check a complete header in `reader`, if there is one: `Ok(true)`
    /// once it is admitted, `Ok(false)` while it is incomplete.
    fn check(self, reader: &FrameReader) -> Result<bool, FrameError> {
        let Some(len) = reader.pending_frame_len() else {
            return Ok(false);
        };
        let len = len.map_err(FrameError::Wire)?;
        let kind = reader.pending_kind().unwrap_or(0);
        if self.kind.is_some_and(|k| k != kind) || len > self.max_len {
            return Err(FrameError::Refused { kind, len });
        }
        Ok(true)
    }
}

const CHUNK: usize = crate::arrive::SMALL;

/// Read exactly one frame from `recv`, within `deadline`, and nothing past
/// its header until the header is one `admit` takes (task-d122). The
/// stream must end right after the frame. It takes no turn and no receive
/// budget: what a connection that has not bound may send is small and one
/// to a connection, so it is bounded by `admit` and by the cap on such
/// connections rather than by what every bound reader shares.
pub async fn read_admitted(
    recv: &mut RecvStream,
    deadline: Duration,
    admit: Admit,
) -> Result<Frame, FrameError> {
    let read = async {
        let mut reader = FrameReader::new();
        let mut buf = vec![0u8; CHUNK];
        let mut admitted = false;
        loop {
            if !admitted {
                admitted = admit.check(&reader)?;
            }
            if let Some(frame) = reader.next_frame().map_err(FrameError::Wire)? {
                reader.finish().map_err(|_| FrameError::Trailing)?;
                ended(recv).await?;
                return Ok(frame);
            }
            let want = if admitted {
                CHUNK
            } else {
                HEADER_LEN.saturating_sub(reader.pending()).max(1)
            };
            match recv.read(&mut buf[..want]).await {
                Ok(Some(n)) => reader.push(&buf[..n]).map_err(FrameError::Wire)?,
                Ok(None) => return Err(FrameError::Truncated),
                Err(e) => return Err(FrameError::Stream(e.to_string())),
            }
        }
    };
    timeout(deadline, read)
        .await
        .map_err(|_| FrameError::Timeout)?
}

/// Check that `recv` ends here: nothing may follow a one-frame stream's
/// frame.
async fn ended(recv: &mut RecvStream) -> Result<(), FrameError> {
    match recv.read(&mut [0u8; 1]).await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(FrameError::Trailing),
        Err(e) => Err(FrameError::Stream(e.to_string())),
    }
}

/// Frames read from one stream: one after another from a peer stream
/// until it ends (task-d61), or the only one of a one-frame stream.
///
/// Bytes read past a frame belong to the next one, so the reader lives
/// with the stream. It never reads past the frame it has a turn for: the
/// next frame's header is read only once the current frame is complete,
/// and its payload only once it has its own turn, so a waiting stream
/// holds no bytes that nothing counts.
///
/// Its frames are read under their connection's turns and window
/// (task-d171), and take the receive budget once whole, if there is one,
/// for the lane they arrive on.
pub(crate) struct FrameStream<'a> {
    recv: RecvStream,
    reader: FrameReader,
    /// What one read is taken into: as long as the longest so far asked
    /// for. Most frames are a few hundred bytes, on a stream of their own.
    buf: Vec<u8>,
    arrivals: &'a Arrivals,
    budget: Option<(&'a Budget, Lane)>,
}

impl<'a> FrameStream<'a> {
    /// Read frames from `recv`.
    pub(crate) fn new(
        recv: RecvStream,
        arrivals: &'a Arrivals,
        budget: Option<(&'a Budget, Lane)>,
    ) -> Self {
        FrameStream {
            recv,
            reader: FrameReader::new(),
            buf: Vec::new(),
            arrivals,
            budget,
        }
    }

    /// Read the first frame's header, within `deadline`: how much of the
    /// frame is still to come.
    pub(crate) async fn header(&mut self, deadline: Duration) -> Result<usize, FrameError> {
        timeout(deadline, async {
            loop {
                let len = self
                    .reader
                    .pending_frame_len()
                    .transpose()
                    .map_err(FrameError::Wire)?;
                if let Some(len) = len {
                    return Ok(len - self.reader.pending());
                }
                if !self.fill(HEADER_LEN).await? {
                    return Err(FrameError::Truncated);
                }
            }
        })
        .await
        .map_err(|_| FrameError::Timeout)?
    }

    /// Wait for the next frame to begin, however long that takes: false
    /// once the stream has ended instead.
    pub(crate) async fn begun(&mut self) -> Result<bool, FrameError> {
        Ok(self.reader.pending() > 0 || self.fill(HEADER_LEN).await?)
    }

    /// The next frame, whole within `deadline`, with its hold on the
    /// receive budget, so the bytes stay counted for as
    /// long as the frame is kept (#312 finding 5); `None` once the stream
    /// ends between frames. A stream that ends inside a frame is
    /// truncated. The wait for a turn counts against the deadline, and the
    /// wait for budget does not.
    pub(crate) async fn next_frame(
        &mut self,
        deadline: Duration,
    ) -> Result<Option<(Frame, Option<BytesPermit>)>, FrameError> {
        let arrived = timeout(deadline, self.arrive(false))
            .await
            .map_err(|_| FrameError::Timeout)??;
        let Some((frame, len, turn)) = arrived else {
            return Ok(None);
        };
        let held = self.hold(len, turn).await?;
        Ok(Some((frame, held)))
    }

    /// The one frame of a one-frame stream, as [`Self::next_frame`]: the
    /// stream must end right after it.
    pub(crate) async fn only_frame(
        mut self,
        deadline: Duration,
    ) -> Result<(Frame, Option<BytesPermit>), FrameError> {
        let (frame, len, turn) = timeout(deadline, async {
            let arrived = self.arrive(true).await?.ok_or(FrameError::Truncated)?;
            ended(&mut self.recv).await?;
            Ok(arrived)
        })
        .await
        .map_err(|_| FrameError::Timeout)??;
        let held = self.hold(len, turn).await?;
        Ok((frame, held))
    }

    /// The next frame, its length and its turn, once it is whole. `only`:
    /// nothing follows it on its stream.
    async fn arrive(&mut self, only: bool) -> Result<Option<(Frame, usize, Turn<'a>)>, FrameError> {
        let mut turn = None;
        loop {
            let len = self
                .reader
                .pending_frame_len()
                .transpose()
                .map_err(FrameError::Wire)?;
            if let (None, Some(len)) = (&turn, len) {
                // One the budget could never hold is not read at all.
                if let Some((budget, lane)) = self.budget {
                    budget.check(lane, len).map_err(FrameError::Budget)?;
                }
                // What can wait unread: the rest of the frame, or
                // whatever a stream holds where more frames follow.
                let unread = if only {
                    len - self.reader.pending()
                } else {
                    usize::MAX
                };
                turn = Some(
                    self.arrivals
                        .turn(len, unread)
                        .await
                        .map_err(|NoRoom| FrameError::NoRoom)?,
                );
            }
            if let Some(frame) = self.reader.next_frame().map_err(FrameError::Wire)? {
                let (Some(len), Some(turn)) = (len, turn) else {
                    unreachable!("a whole frame has its header");
                };
                return Ok(Some((frame, len, turn)));
            }
            // The rest of this frame's header, then the rest of this
            // frame: never into the next one.
            if !self.fill(len.unwrap_or(HEADER_LEN)).await? {
                return match self.reader.finish() {
                    Ok(()) => Ok(None),
                    Err(_) => Err(FrameError::Truncated),
                };
            }
        }
    }

    /// Read more of the stream, up to `len` bytes of the current frame;
    /// false at the stream's end.
    async fn fill(&mut self, len: usize) -> Result<bool, FrameError> {
        let want = (len - self.reader.pending()).clamp(1, CHUNK);
        if self.buf.len() < want {
            self.buf.resize(want, 0);
        }
        let buf = &mut self.buf[..want];
        match self.arrivals.read(&mut self.recv, buf).await {
            Ok(0) => Ok(false),
            Ok(n) => {
                self.reader.push(&self.buf[..n]).map_err(FrameError::Wire)?;
                Ok(true)
            }
            Err(e) => Err(FrameError::Stream(e.to_string())),
        }
    }

    /// Take the budget for a frame of `len` bytes that has arrived whole,
    /// then give up its turn. The frame's deadline is over by then: what
    /// is waited for is this node's loop, not the peer. A connection that
    /// ends meanwhile takes its frame with it, as it takes those not yet
    /// read, so frames that wait are never more than the open connections
    /// may hold.
    async fn hold(&self, len: usize, turn: Turn<'_>) -> Result<Option<BytesPermit>, FrameError> {
        let _turn = turn;
        let Some((budget, lane)) = self.budget else {
            return Ok(None);
        };
        tokio::select! {
            biased;
            held = budget.acquire(lane, len) => held.map(Some).map_err(FrameError::Budget),
            () = self.arrivals.closed() => Err(FrameError::Stream("connection closed".into())),
        }
    }
}

/// Encode an opaque consensus message as a peer-evidence frame.
pub fn evidence_frame(message: &[u8]) -> Result<Vec<u8>, WireError> {
    encode_frame(KIND_PEER_EVIDENCE, PEER_EVIDENCE_VERSION, message)
}

/// A long-lived control stream read frame by frame. One QUIC read can
/// carry the current frame and the beginning of the next, so the reader
/// that holds those bytes lives with the stream: reading a `Hello` and a
/// `Close` that arrived in one datagram must not lose the close.
pub struct ControlStream {
    recv: RecvStream,
    reader: FrameReader,
    buf: Vec<u8>,
}

impl ControlStream {
    /// Wrap a freshly accepted or opened control stream.
    pub fn new(recv: RecvStream) -> Self {
        ControlStream {
            recv,
            reader: FrameReader::new(),
            buf: vec![0u8; CHUNK],
        }
    }

    /// Read the next control frame, within `deadline`. Bytes read past it
    /// stay buffered for the following call.
    pub async fn next_frame(&mut self, deadline: Duration) -> Result<Frame, FrameError> {
        timeout(
            deadline,
            Self::inner(&mut self.recv, &mut self.reader, &mut self.buf, None),
        )
        .await
        .map_err(|_| FrameError::Timeout)?
    }

    /// [`Self::next_frame`], admitting only a frame whose header `admit`
    /// takes (task-d122). Nothing past a frame's header is read before
    /// it is admitted, and nothing past the frame after: a peer can keep
    /// no more than the admitted length buffered here, however long it
    /// leaves the stream half written.
    pub async fn next_admitted(
        &mut self,
        deadline: Duration,
        admit: Admit,
    ) -> Result<Frame, FrameError> {
        timeout(
            deadline,
            Self::inner(&mut self.recv, &mut self.reader, &mut self.buf, Some(admit)),
        )
        .await
        .map_err(|_| FrameError::Timeout)?
    }

    async fn inner(
        recv: &mut RecvStream,
        reader: &mut FrameReader,
        buf: &mut [u8],
        admit: Option<Admit>,
    ) -> Result<Frame, FrameError> {
        loop {
            let mut want = buf.len();
            if let Some(admit) = admit {
                // Read the header alone, then no further than the frame.
                want = match reader.pending_frame_len() {
                    None => HEADER_LEN.saturating_sub(reader.pending()).max(1),
                    Some(_) => {
                        admit.check(reader)?;
                        let len = reader.pending_frame_len().and_then(Result::ok).unwrap_or(0);
                        len.saturating_sub(reader.pending()).clamp(1, buf.len())
                    }
                };
            }
            if let Some(frame) = reader.next_frame().map_err(FrameError::Wire)? {
                return Ok(frame);
            }
            match recv.read(&mut buf[..want]).await {
                Ok(Some(n)) => reader.push(&buf[..n]).map_err(FrameError::Wire)?,
                Ok(None) => return Err(FrameError::Truncated),
                Err(e) => return Err(FrameError::Stream(e.to_string())),
            }
        }
    }
}
