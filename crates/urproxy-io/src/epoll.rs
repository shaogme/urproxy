use crate::{
    EngineLimits,
    book::{Book, Pending},
    system::{Address, Sys, WakeHandle},
};
use libc::{
    ECANCELED, EINPROGRESS, EIO, ENOENT, EPOLL_CLOEXEC, EPOLL_CTL_ADD, EPOLL_CTL_DEL,
    EPOLL_CTL_MOD, EPOLLERR, EPOLLHUP, EPOLLIN, EPOLLOUT, EPOLLRDHUP, ETIME, epoll_create1,
    epoll_ctl, epoll_event, epoll_wait,
};
use std::{
    collections::HashMap,
    io::{self, Error, ErrorKind},
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    process::abort,
    time::Duration,
};
use urproxy_contract::{Action, Clock, Deadline, MonotonicClock, OpId, Tick};

#[derive(Clone, Copy, Default)]
struct Watch {
    read: Option<OpId>,
    write: Option<OpId>,
}

impl Watch {
    fn mask(self) -> u32 {
        let read = if self.read.is_some() {
            EPOLLIN | EPOLLRDHUP
        } else {
            0
        };
        let write = if self.write.is_some() { EPOLLOUT } else { 0 };
        (read | write) as u32
    }

    fn entry(&mut self, write: bool) -> &mut Option<OpId> {
        if write {
            &mut self.write
        } else {
            &mut self.read
        }
    }
}

pub(crate) struct Epoll {
    batch: usize,
    ep: OwnedFd,
    watches: HashMap<RawFd, Watch>,
    timers: HashMap<OpId, Deadline>,
}

impl Epoll {
    pub(crate) fn new(l: EngineLimits) -> io::Result<Self> {
        let n = l.operations();
        // SAFETY: valid create flags return one new close-on-exec FD.
        let ep = unsafe { OwnedFd::from_raw_fd(Sys::cvt(epoll_create1(EPOLL_CLOEXEC))?) };
        Ok(Self {
            batch: l.batch().entries(),
            ep,
            watches: HashMap::with_capacity(2 * n),
            timers: HashMap::with_capacity(2 * n),
        })
    }

    fn watch(&mut self, fd: RawFd, write: bool, t: Option<OpId>) -> io::Result<()> {
        let old = self.watches.get(&fd).copied().unwrap_or_default();
        let mut new = old;
        *new.entry(write) = t;
        if old.mask() == new.mask() {
            return Ok(());
        }
        let cmd = if new.mask() == 0 {
            EPOLL_CTL_DEL
        } else if old.mask() == 0 {
            EPOLL_CTL_ADD
        } else {
            EPOLL_CTL_MOD
        };
        let mut event = epoll_event {
            events: new.mask(),
            u64: fd as u64,
        };
        // SAFETY: event is initialized, this worker owns epoll and all watched descriptors.
        Sys::cvt(unsafe { epoll_ctl(self.ep.as_raw_fd(), cmd, fd, &mut event) })?;
        if cmd == EPOLL_CTL_DEL {
            self.watches.remove(&fd);
        } else {
            self.watches.insert(fd, new);
        }
        Ok(())
    }

    fn is_write(op: &Pending) -> bool {
        matches!(op.request.action, Action::Send(_) | Action::Connect(_))
    }

    fn clear_interest(&mut self, op: &Pending) {
        if matches!(op.request.action, Action::Timeout(_)) {
            self.timers.remove(&op.ticket);
            return;
        }
        let write = Self::is_write(op);
        if self
            .watches
            .get(&op.fd)
            .copied()
            .is_some_and(|mut w| *w.entry(write) == Some(op.ticket))
            && self.watch(op.fd, write, None).is_err()
        {
            abort()
        }
    }

    fn attempt(op: &mut Pending, wake: &WakeHandle, started: bool) -> io::Result<i32> {
        let fd = op.fd;
        loop {
            let result = match &mut op.request.action {
                Action::Accept(_) => Sys::try_accept(fd),
                Action::Connect(a) if !started => Sys::try_connect(fd, &Address::new(*a)),
                Action::Connect(_) => Sys::connect_result(fd),
                Action::Receive(b) => {
                    Sys::try_recv(fd, b.receive_space().expect("verified empty receive span"))
                }
                Action::Send(b) => Sys::try_send(fd, b.readable()),
                Action::Wake => wake.drain().map(|()| 0),
                _ => Err(Error::from_raw_os_error(EIO)),
            };
            match result {
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    fn progress(&mut self, idx: usize, book: &mut Book, wake: &WakeHandle, started: bool) {
        let result = Self::attempt(book.get_mut(idx), wake, started);
        let op = book.get(idx);
        let rc = match result {
            Ok(n) => n,
            Err(e)
                if e.kind() == ErrorKind::WouldBlock || e.raw_os_error() == Some(EINPROGRESS) =>
            {
                if started {
                    return;
                }
                match self.watch(op.fd, Self::is_write(op), Some(op.ticket)) {
                    Ok(()) => return,
                    Err(e) => -e.raw_os_error().unwrap_or(EIO),
                }
            }
            Err(e) => -e.raw_os_error().unwrap_or(EIO),
        };
        self.clear_interest(book.get(idx));
        book.finish(idx, rc, None);
    }

    pub(crate) fn submit(&mut self, idx: usize, book: &mut Book, now: Tick, wake: &WakeHandle) {
        match book.get(idx).request.action {
            Action::Timeout(d) => {
                if d.is_due(now) {
                    book.finish(idx, -ETIME, None)
                } else {
                    self.timers.insert(book.get(idx).ticket, d);
                }
            }
            Action::Cancel(t) => {
                let rc = if let Some(v) = book.index(t).filter(|v| *v != idx) {
                    self.clear_interest(book.get(v));
                    book.finish(v, -ECANCELED, None);
                    0
                } else {
                    -ENOENT
                };
                book.finish(idx, rc, None);
            }
            _ => self.progress(idx, book, wake, false),
        }
    }

    fn expire(&mut self, book: &mut Book, now: Tick) {
        self.timers.retain(|t, d| {
            if d.is_due(now) {
                book.finish(book.index(*t).expect("timer is active"), -ETIME, None);
                false
            } else {
                true
            }
        });
    }

    pub(crate) fn wait(
        &mut self,
        book: &mut Book,
        clock: &MonotonicClock,
        wake: &WakeHandle,
        limit: Duration,
    ) -> io::Result<()> {
        let now = clock.now();
        self.expire(book, now);
        if book.has_ready() {
            return Ok(());
        }
        let wait = self
            .timers
            .values()
            .map(|d| Duration::from_micros(d.tick().micros().saturating_sub(now.micros())))
            .min()
            .unwrap_or(limit)
            .min(limit);
        let mut events = [epoll_event { events: 0, u64: 0 }; 64];
        // SAFETY: the initialized batch has exactly events.len() writable entries.
        let count = unsafe {
            epoll_wait(
                self.ep.as_raw_fd(),
                events.as_mut_ptr(),
                self.batch as i32,
                Sys::millis(wait),
            )
        };
        if count < 0 {
            let e = Error::last_os_error();
            if e.kind() == ErrorKind::Interrupted {
                return Ok(());
            }
            return Err(e);
        }
        // Nothing leaves this driver during the batch: no user can recycle an FD between two readiness events.
        for event in &events[..count as usize] {
            let fd = event.u64 as RawFd;
            let mask = event.events as i32;
            if let Some(w) = self.watches.get(&fd).copied() {
                for (ticket, bits) in [(w.read, EPOLLIN | EPOLLRDHUP), (w.write, EPOLLOUT)] {
                    if mask & (bits | EPOLLERR | EPOLLHUP) != 0
                        && let Some(idx) = ticket.and_then(|t| book.index(t))
                    {
                        self.progress(idx, book, wake, true);
                    }
                }
            }
        }
        self.expire(book, clock.now());
        Ok(())
    }
}
