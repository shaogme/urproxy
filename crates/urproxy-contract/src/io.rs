use std::{
    io,
    net::{IpAddr, SocketAddr},
    num::NonZeroU32,
    time::Duration,
};

use crate::{BufferLease, ConnId, Deadline, OpId, Tick};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Shot {
    Single,
    Multiple,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
    More,
    Final,
}

/// Bounded reasons for failures. The positive OS errno comes from the
/// completion itself (a negative ring result), never a previous thread errno.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Busy,
    Unbound,
    Invalid,
    Exhausted,
    Unsupported,
    TimedOut,
    Cancelled,
    Os(NonZeroU32),
}

#[derive(Debug)]
pub enum Action {
    Accept(Shot),
    Connect(SocketAddr),
    Receive(BufferLease),
    ReceiveSelected(Shot),
    Send(BufferLease),
    Cancel(OpId),
    Timeout(Deadline),
    Wake,
}

/// The owning controller key is echoed even if the slot is retired before
/// consumption of the completion. For stream I/O this also selects the bound FD.
#[derive(Debug)]
pub struct Request {
    pub owner: ConnId,
    pub action: Action,
}

/// Accepted transfers ownership, not a guarantee of successful kernel I/O.
/// Neither backpressure nor synchronous rejection may consume the request.
#[must_use]
#[derive(Debug)]
pub enum Submit {
    Accepted(OpId),
    WouldBlock(Request),
    Failed(Request, Fault),
}

#[derive(Debug)]
pub enum Outcome<S> {
    Accepted(S),
    Connected(S),
    /// Readable bytes are exactly this receive; empty means EOF.
    Received(BufferLease),
    /// A selected receive reached EOF without the kernel consuming a buffer ID.
    SelectedEof,
    /// The returned span has already advanced by written bytes.
    Sent {
        buffer: BufferLease,
        written: usize,
    },
    CancelAcknowledged,
    Elapsed,
    Woken,
    /// Any application-supplied buffer comes back even for failed/cancelled I/O.
    Failed {
        reason: Fault,
        buffer: Option<BufferLease>,
    },
}

#[must_use]
#[derive(Debug)]
pub struct Completion<S> {
    pub ticket: OpId,
    pub owner: ConnId,
    pub status: Status,
    pub outcome: Outcome<S>,
}

/// Single-worker interface. A real driver keeps ownership of a bound socket
/// until detach succeeds, including while cancellation is in flight. A newly
/// accepted or connected socket is owned by its completion, even if stale.
pub trait Driver {
    type Socket;

    /// Reject aliasing/replacing a live slot, returning the offered socket.
    fn attach(&mut self, id: ConnId, socket: Self::Socket) -> Result<(), Self::Socket>;

    /// A bound socket may be detached only once its operations are terminal.
    fn detach(&mut self, id: ConnId) -> Result<Self::Socket, Fault>;

    fn submit(&mut self, request: Request) -> Submit;

    /// Non-blocking. None means no result available, not driver shutdown.
    fn poll_completion(&mut self) -> Option<Completion<Self::Socket>>;
}

impl Fault {
    /// Convert a negative CQE result without reading or changing ambient errno.
    pub fn from_negative_result(result: i32) -> Option<Self> {
        if result >= 0 {
            return None;
        }
        NonZeroU32::new(result.unsigned_abs()).map(Self::Os)
    }
}

/// Extra capabilities used by a serving worker, independent of Linux handles and HTTP.
pub trait WorkerDriver: Driver {
    /// Return a bounded one-shot receive or None when no credit is available.
    fn receive_action(&mut self) -> Option<Action>;

    fn credits(&self) -> usize;

    /// Completed operations waiting in the user-space delivery queue (not kernel CQ occupancy).
    fn ready_completions(&self) -> usize;

    fn timebase(&self) -> Tick;

    fn put_buffer(&mut self, buffer: BufferLease) -> Result<(), BufferLease>;

    /// A pool checkout can discard a socket with pending unsolicited bytes, EOF, or error.
    fn idle_clean(socket: &Self::Socket) -> bool;

    fn peer(socket: Self::Socket) -> io::Result<(Self::Socket, IpAddr)>;

    fn poll(&mut self) -> io::Result<Option<Completion<Self::Socket>>>;

    fn wait_for_io(&mut self, max: Duration) -> io::Result<()>;
}
