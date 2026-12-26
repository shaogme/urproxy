use libc::{ECANCELED, EIO, ETIME};
use std::{
    collections::{HashMap, VecDeque},
    num::NonZeroU32,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    process::abort,
};
use urproxy_contract::{
    Action, BufferLease, Completion, ConnId, Fault, OpId, Outcome, Request, Shot, Status, Submit,
    TicketSource,
};

use crate::{EngineLimits, system::Sys};

#[derive(Clone, Copy, Eq, PartialEq, Hash)]
enum Lane {
    Read,
    Write,
    Connect,
    Wake,
}

pub(crate) struct Pending {
    pub(crate) ticket: OpId,
    pub(crate) request: Request,
    pub(crate) fd: RawFd,
    connecting: Option<OwnedFd>,
}

pub(crate) struct Book {
    bindings: HashMap<u32, (ConnId, OwnedFd)>,
    tickets: TicketSource,
    active: HashMap<OpId, usize>,
    lanes: HashMap<(ConnId, Lane), OpId>,
    wake: bool,
    ops: Box<[Option<Pending>]>,
    free: Vec<usize>,
    ready: VecDeque<Completion<OwnedFd>>,
    limits: EngineLimits,
}

fn lane(a: &Action) -> Option<Lane> {
    match a {
        Action::Accept(_) | Action::Receive(_) | Action::ReceiveSelected(_) => Some(Lane::Read),
        Action::Send(_) => Some(Lane::Write),
        Action::Connect(_) => Some(Lane::Connect),
        Action::Wake => Some(Lane::Wake),
        _ => None,
    }
}

impl Book {
    pub(crate) fn reason(rc: i32) -> Fault {
        if rc == -ECANCELED {
            Fault::Cancelled
        } else {
            Fault::Os(NonZeroU32::new(rc.unsigned_abs()).expect("nonzero error"))
        }
    }

    pub(crate) fn new(limits: EngineLimits) -> Self {
        let n = limits.operations();
        // Half-full directories leave room for in-place tombstone cleanup on long-running workers.
        Self {
            bindings: HashMap::with_capacity(2 * limits.connections()),
            tickets: TicketSource::default(),
            active: HashMap::with_capacity(2 * n),
            lanes: HashMap::with_capacity(2 * n),
            wake: false,
            ops: (0..n).map(|_| None).collect(),
            free: (0..n).rev().collect(),
            ready: VecDeque::with_capacity(n),
            limits,
        }
    }

    pub(crate) fn bind(&mut self, id: ConnId, fd: OwnedFd) -> Result<(), OwnedFd> {
        if self.bindings.len() >= self.limits.connections()
            || self.bindings.contains_key(&id.index())
        {
            return Err(fd);
        }
        if Sys::set_nonblock(fd.as_raw_fd()).is_err() {
            return Err(fd);
        }
        self.bindings.insert(id.index(), (id, fd));
        Ok(())
    }

    pub(crate) fn detach(&mut self, id: ConnId) -> Result<OwnedFd, Fault> {
        if self.bound(id).is_none() {
            return Err(Fault::Unbound);
        }
        if self
            .active
            .values()
            .any(|i| self.get(*i).request.owner == id)
        {
            return Err(Fault::Busy);
        }
        Ok(self.bindings.remove(&id.index()).expect("verified slot").1)
    }

    fn bound(&self, id: ConnId) -> Option<RawFd> {
        self.bindings
            .get(&id.index())
            .filter(|(owner, _)| *owner == id)
            .map(|(_, fd)| fd.as_raw_fd())
    }

    pub(crate) fn push(
        &mut self,
        request: Request,
        selected: bool,
        wake_fd: RawFd,
    ) -> Result<usize, Submit> {
        let control = matches!(
            request.action,
            Action::Cancel(_) | Action::Timeout(_) | Action::Wake
        );
        let cap = self.limits.operations() - if control { 0 } else { self.limits.reserve() };
        if self.active.len() + self.ready.len() >= cap {
            return Err(Submit::WouldBlock(request));
        }
        if matches!(
            request.action,
            Action::Accept(Shot::Multiple) | Action::ReceiveSelected(Shot::Multiple)
        ) || matches!(request.action, Action::ReceiveSelected(_)) && !selected
        {
            return Err(Submit::Failed(request, Fault::Unsupported));
        }
        if match &request.action {
            Action::Receive(b) => !b.readable().is_empty() || b.capacity() > i32::MAX as usize,
            Action::Send(b) => b.readable().is_empty() || b.readable().len() > i32::MAX as usize,
            _ => false,
        } {
            return Err(Submit::Failed(request, Fault::Invalid));
        }
        let dir = lane(&request.action);
        if dir.is_some_and(|d| self.lanes.contains_key(&(request.owner, d)))
            || matches!(request.action, Action::Wake) && self.wake
        {
            return Err(Submit::WouldBlock(request));
        }
        let mut connecting = None;
        let fd = match &request.action {
            Action::Connect(addr) => match Sys::new_socket(*addr) {
                Ok(s) => {
                    let fd = s.as_raw_fd();
                    connecting = Some(s);
                    fd
                }
                Err(e) => {
                    return Err(Submit::Failed(
                        request,
                        Self::reason(-e.raw_os_error().unwrap_or(EIO)),
                    ));
                }
            },
            Action::Wake => wake_fd,
            _ if control => -1,
            _ => match self.bound(request.owner) {
                Some(fd) => fd,
                None => return Err(Submit::Failed(request, Fault::Unbound)),
            },
        };
        let Ok(ticket) = self.tickets.issue() else {
            return Err(Submit::Failed(request, Fault::Exhausted));
        };
        let idx = self.free.pop().expect("bounded active table");
        if let Some(d) = dir {
            self.lanes.insert((request.owner, d), ticket);
        }
        self.wake |= matches!(request.action, Action::Wake);
        self.ops[idx] = Some(Pending {
            request,
            ticket,
            connecting,
            fd,
        });
        self.active.insert(ticket, idx);
        Ok(idx)
    }

    pub(crate) fn get(&self, idx: usize) -> &Pending {
        self.ops[idx].as_ref().expect("active slot")
    }

    pub(crate) fn get_mut(&mut self, idx: usize) -> &mut Pending {
        self.ops[idx].as_mut().expect("active slot")
    }

    pub(crate) fn index(&self, t: OpId) -> Option<usize> {
        self.active.get(&t).copied()
    }

    pub(crate) fn active(&self) -> usize {
        self.active.len()
    }

    pub(crate) fn pop(&mut self) -> Option<Completion<OwnedFd>> {
        self.ready.pop_front()
    }

    pub(crate) fn ready_count(&self) -> usize {
        self.ready.len()
    }

    pub(crate) fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    pub(crate) fn abort_submit(&mut self, idx: usize) -> Request {
        self.take(idx).request
    }

    fn take(&mut self, idx: usize) -> Pending {
        let op = self.ops[idx].take().expect("active slot");
        self.active.remove(&op.ticket);
        if let Some(d) = lane(&op.request.action) {
            self.lanes.remove(&(op.request.owner, d));
        }
        if matches!(op.request.action, Action::Wake) {
            self.wake = false
        }
        self.free.push(idx);
        op
    }

    pub(crate) fn finish(&mut self, idx: usize, rc: i32, selected: Option<BufferLease>) {
        let op = self.take(idx);
        let outcome = if matches!(op.request.action, Action::Timeout(_)) && rc == -ETIME {
            Outcome::Elapsed
        } else if rc < 0 {
            let buffer = match op.request.action {
                Action::Receive(b) | Action::Send(b) => Some(b),
                _ => selected,
            };
            Outcome::Failed {
                reason: Self::reason(rc),
                buffer,
            }
        } else {
            match op.request.action {
                // SAFETY: both accept backends yield one fresh descriptor per nonnegative terminal.
                Action::Accept(_) => Outcome::Accepted(unsafe { OwnedFd::from_raw_fd(rc) }),
                Action::Connect(_) => {
                    Outcome::Connected(op.connecting.expect("connect owns its socket"))
                }
                Action::Receive(mut b) => {
                    b.set_received(rc as usize)
                        .expect("kernel read within submitted span");
                    Outcome::Received(b)
                }
                Action::ReceiveSelected(_) => match selected {
                    Some(b) => Outcome::Received(b),
                    None if rc == 0 => Outcome::SelectedEof,
                    None => abort(),
                },
                Action::Send(b) if rc == 0 => Outcome::Failed {
                    reason: Self::reason(-EIO),
                    buffer: Some(b),
                },
                Action::Send(mut b) => {
                    b.consume_sent(rc as usize)
                        .expect("kernel sent within submitted span");
                    Outcome::Sent {
                        buffer: b,
                        written: rc as usize,
                    }
                }
                Action::Wake => Outcome::Woken,
                Action::Cancel(_) => Outcome::CancelAcknowledged,
                Action::Timeout(_) => Outcome::Elapsed,
            }
        };
        self.ready.push_back(Completion {
            ticket: op.ticket,
            owner: op.request.owner,
            status: Status::Final,
            outcome,
        });
    }
}
