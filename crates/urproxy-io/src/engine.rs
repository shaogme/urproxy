use crate::{
    BufferPath, BufferPool, OperatingMode, RingFacts, StartupError, WakeHandle, book::Book,
    epoll::Epoll, ring::Ring, system::Sys,
};
use libc::EIO;
use std::{
    io::{self, ErrorKind},
    net::{IpAddr, TcpStream},
    os::fd::OwnedFd,
    process::abort,
    time::Duration,
};
use urproxy_contract::{
    Action, BufferLease, Clock, Completion, ConnId, Driver, Fault, MonotonicClock, Request, Shot,
    Submit, Tick, WorkerDriver,
};

/// Maximum readiness/CQ records serviced during a worker turn.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum EventBatch {
    B32,
    B64,
}

impl EventBatch {
    pub const fn entries(self) -> usize {
        match self {
            Self::B32 => 32,
            Self::B64 => 64,
        }
    }
}

/// Budgets are per worker. At least two data tickets and one reserved control
/// ticket are required. Returned but unread completions still occupy capacity.
#[derive(Debug, Clone, Copy)]
pub struct EngineLimits {
    connections: usize,
    operations: usize,
    reserve: usize,
    blocks: u16,
    block_bytes: usize,
    batch: EventBatch,
}

impl EngineLimits {
    pub fn new(
        connections: usize,
        operations: usize,
        reserve: usize,
        blocks: u16,
        block_bytes: usize,
    ) -> io::Result<Self> {
        if !(1..=65536).contains(&connections)
            || !(3..=32768).contains(&operations)
            || reserve == 0
            || reserve > operations - 2
            || blocks == 0
            || block_bytes == 0
            || block_bytes > i32::MAX as usize
            || usize::from(blocks)
                .checked_mul(block_bytes)
                .is_none_or(|v| v > 1 << 30)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            connections,
            operations,
            reserve,
            blocks,
            block_bytes,
            batch: EventBatch::B32,
        })
    }

    pub const fn with_batch(mut self, batch: EventBatch) -> Self {
        self.batch = batch;
        self
    }

    pub const fn batch(self) -> EventBatch {
        self.batch
    }

    pub const fn connections(self) -> usize {
        self.connections
    }

    pub const fn operations(self) -> usize {
        self.operations
    }

    pub const fn reserve(self) -> usize {
        self.reserve
    }

    pub const fn blocks(self) -> u16 {
        self.blocks
    }

    pub const fn block_bytes(self) -> usize {
        self.block_bytes
    }
}

enum Backend {
    Epoll(Epoll),
    Ring(Box<Ring>),
}

/// One owning worker; sockets and op arguments are never shared with another driver.
/// poll_completion is nonblocking; use wait for an idle worker rather than spinning.
pub struct LinuxDriver {
    downgrades: Vec<StartupError>,
    backend: Backend,
    book: Book,
    pool: Option<BufferPool>,
    wake: WakeHandle,
    clock: MonotonicClock,
}

impl LinuxDriver {
    pub(crate) fn record_downgrades(&mut self, reasons: Vec<StartupError>) {
        self.downgrades = reasons;
    }

    pub fn downgrades(&self) -> &[StartupError] {
        &self.downgrades
    }

    pub(crate) fn open(mode: OperatingMode, l: EngineLimits) -> io::Result<Self> {
        let wake = WakeHandle::new()?;
        let backend = match mode {
            OperatingMode::Epoll => Backend::Epoll(Epoll::new(l)?),
            OperatingMode::Ring(path) => {
                let mut r = Ring::new(l)?;
                if path == BufferPath::Provided {
                    r.enable_provided(l)?
                }
                Backend::Ring(Box::new(r))
            }
        };
        let pool = if mode == OperatingMode::Ring(BufferPath::Provided) {
            None
        } else {
            Some(BufferPool::new(l.blocks(), l.block_bytes())?)
        };
        Ok(Self {
            downgrades: Vec::new(),
            backend,
            book: Book::new(l),
            pool,
            wake,
            clock: MonotonicClock::default(),
        })
    }

    pub fn mode(&self) -> OperatingMode {
        match &self.backend {
            Backend::Epoll(_) => OperatingMode::Epoll,
            Backend::Ring(r) => OperatingMode::Ring(if r.selected() {
                BufferPath::Provided
            } else {
                BufferPath::Pool
            }),
        }
    }

    pub fn ring_facts(&self) -> Option<RingFacts> {
        match &self.backend {
            Backend::Ring(r) => Some(r.facts()),
            Backend::Epoll(_) => None,
        }
    }

    pub fn now(&self) -> Tick {
        self.clock.now()
    }

    pub fn wake_handle(&self) -> io::Result<WakeHandle> {
        self.wake.try_clone()
    }

    /// Exact worker credits, excluding buffers promised to an outstanding selected receive.
    pub fn available_receive_buffers(&self) -> usize {
        if let Some(p) = &self.pool {
            p.available()
        } else if let Backend::Ring(r) = &self.backend {
            r.credits()
        } else {
            0
        }
    }

    pub fn checkout(&mut self) -> Option<BufferLease> {
        self.pool.as_mut()?.checkout()
    }

    /// A selected read leases precisely one published BID. In both modes the
    /// controller must clear the lease after consuming it and explicitly recycle it.
    pub fn recycle(&mut self, b: BufferLease) -> Result<(), BufferLease> {
        if let Some(p) = &mut self.pool {
            return p.recycle(b);
        }
        if let Backend::Ring(r) = &mut self.backend {
            return r.recycle(b);
        }
        Err(b)
    }

    pub fn wait(&mut self, limit: Duration) -> io::Result<()> {
        match &mut self.backend {
            Backend::Epoll(e) => e.wait(&mut self.book, &self.clock, &self.wake, limit),
            Backend::Ring(r) => r.wait(&mut self.book, &self.wake, limit),
        }
    }

    /// Fallible pump for startup/embedding. A broken worker must stop instead of ignoring errors.
    pub fn try_poll_completion(&mut self) -> io::Result<Option<Completion<OwnedFd>>> {
        if let Some(c) = self.book.pop() {
            return Ok(Some(c));
        }
        self.wait(Duration::ZERO)?;
        Ok(self.book.pop())
    }

    pub fn inflight(&self) -> usize {
        self.book.active()
    }
}

impl Driver for LinuxDriver {
    type Socket = OwnedFd;

    fn attach(&mut self, id: ConnId, fd: OwnedFd) -> Result<(), OwnedFd> {
        self.book.bind(id, fd)
    }

    fn detach(&mut self, id: ConnId) -> Result<OwnedFd, Fault> {
        self.book.detach(id)
    }

    fn submit(&mut self, request: Request) -> Submit {
        let now = self.clock.now();
        let selected = matches!(&self.backend,Backend::Ring(r) if r.selected());
        let idx = match self.book.push(request, selected, self.wake.raw()) {
            Ok(idx) => idx,
            Err(r) => return r,
        };
        let ticket = self.book.get(idx).ticket;
        match &mut self.backend {
            Backend::Epoll(e) => e.submit(idx, &mut self.book, now, &self.wake),
            Backend::Ring(r) => match r.queue(idx, &mut self.book, now) {
                Ok(true) => {}
                Ok(false) => return Submit::WouldBlock(self.book.abort_submit(idx)),
                Err(e) => {
                    return Submit::Failed(
                        self.book.abort_submit(idx),
                        Book::reason(-e.raw_os_error().unwrap_or(EIO)),
                    );
                }
            },
        }
        Submit::Accepted(ticket)
    }

    fn poll_completion(&mut self) -> Option<Completion<OwnedFd>> {
        self.try_poll_completion().unwrap_or_else(|_| abort())
    }
}

impl Drop for LinuxDriver {
    fn drop(&mut self) {
        if let Backend::Ring(r) = &mut self.backend
            && r.shutdown(&mut self.book, &self.wake).is_err()
        {
            // No proof of the last kernel access: do not run destructors, replace storage, or reuse FDs.
            abort();
        }
    }
}

impl WorkerDriver for LinuxDriver {
    fn receive_action(&mut self) -> Option<Action> {
        if self.available_receive_buffers() == 0 {
            return None;
        }
        if self.mode() == OperatingMode::Ring(BufferPath::Provided) {
            Some(Action::ReceiveSelected(Shot::Single))
        } else {
            self.checkout().map(Action::Receive)
        }
    }

    fn timebase(&self) -> Tick {
        self.now()
    }

    fn ready_completions(&self) -> usize {
        self.book.ready_count()
    }

    fn credits(&self) -> usize {
        self.available_receive_buffers()
    }

    fn put_buffer(&mut self, buffer: BufferLease) -> Result<(), BufferLease> {
        self.recycle(buffer)
    }

    fn idle_clean(socket: &OwnedFd) -> bool {
        Sys::idle_clean(socket)
    }

    fn peer(socket: OwnedFd) -> io::Result<(OwnedFd, IpAddr)> {
        let stream = TcpStream::from(socket);
        let addr = stream.peer_addr()?.ip();
        Ok((stream.into(), addr))
    }

    fn poll(&mut self) -> io::Result<Option<Completion<OwnedFd>>> {
        self.try_poll_completion()
    }

    fn wait_for_io(&mut self, max: Duration) -> io::Result<()> {
        self.wait(max)
    }
}
