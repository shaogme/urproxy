use std::{collections::VecDeque, num::NonZeroUsize};

use crate::{
    Action, BufferLease, Clock, Completion, ConnId, Driver, Fault, ManualClock, OpId, Outcome,
    Request, Shot, Status, Submit, TicketSource, TimeError,
};

/// Test input, never a kernel notification. The script may choose completion
/// order, but it cannot surrender someone else's in-flight resource.
#[derive(Debug)]
pub enum Signal<S> {
    Accepted(S),
    Connected(S),
    Bytes(Vec<u8>),
    Selected(BufferLease),
    SelectedEof,
    Written(usize),
    CancelAck,
    Timer,
    Wake,
    Failure(Fault),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScriptError {
    BadReserve,
    UnknownTicket,
    QueueFull,
    WrongSignal,
    NotDue,
}

/// A rejected fixture event does not lose its transferred FD or selected lease.
#[derive(Debug)]
pub struct Rejected<S> {
    pub reason: ScriptError,
    pub signal: Signal<S>,
}

#[derive(Debug)]
struct Pending {
    ticket: OpId,
    request: Request,
}

/// Deterministic, bounded test double. It never opens a socket, sleeps, or
/// synthesizes a target completion just because a cancel operation completed.
/// S may be a drop-tracked sentinel. Test-only scans are intentionally simple.
#[derive(Debug)]
pub struct ScriptDriver<S> {
    tickets: TicketSource,
    clock: ManualClock,
    pending: Vec<Pending>,
    bindings: Vec<(ConnId, S)>,
    ready: VecDeque<Completion<S>>,
    limit: usize,
    reserve: usize,
}

impl<S> ScriptDriver<S> {
    pub fn new(limit: NonZeroUsize, control_reserve: usize) -> Result<Self, ScriptError> {
        let limit = limit.get();
        if control_reserve == 0 || control_reserve >= limit {
            return Err(ScriptError::BadReserve);
        }
        Ok(Self {
            tickets: TicketSource::default(),
            clock: ManualClock::default(),
            pending: Vec::with_capacity(limit),
            bindings: Vec::with_capacity(limit),
            ready: VecDeque::with_capacity(limit),
            limit,
            reserve: control_reserve,
        })
    }

    pub fn advance(&mut self, micros: u64) -> Result<(), TimeError> {
        self.clock.advance(micros)
    }

    /// User-space completions not yet delivered.
    pub fn ready_count(&self) -> usize {
        self.ready.len()
    }

    /// Inspect the bounded test script without manufacturing reclaimed buffers.
    pub fn operations(&self) -> impl Iterator<Item = (OpId, &Request)> {
        self.pending.iter().map(|p| (p.ticket, &p.request))
    }

    pub fn inflight(&self) -> usize {
        self.pending.len()
    }

    fn validate_step(
        &self,
        ticket: OpId,
        status: Status,
        signal: &Signal<S>,
    ) -> Result<usize, ScriptError> {
        let position = self
            .pending
            .iter()
            .position(|p| p.ticket == ticket)
            .ok_or(ScriptError::UnknownTicket)?;
        if self.ready.len() == self.limit {
            return Err(ScriptError::QueueFull);
        }
        let pending = &self.pending[position];
        let action = &pending.request.action;
        if status == Status::More
            && !matches!(
                action,
                Action::Accept(Shot::Multiple) | Action::ReceiveSelected(Shot::Multiple)
            )
        {
            return Err(ScriptError::WrongSignal);
        }
        match (action, signal) {
            (Action::Accept(_), Signal::Accepted(_))
            | (Action::Connect(_), Signal::Connected(_))
            | (Action::ReceiveSelected(_), Signal::Selected(_))
            | (Action::Cancel(_), Signal::CancelAck)
            | (Action::Wake, Signal::Wake)
            | (_, Signal::Failure(_)) => {}
            (Action::ReceiveSelected(_), Signal::SelectedEof) if status == Status::Final => {}
            (Action::Timeout(deadline), Signal::Timer) => {
                if !deadline.is_due(self.clock.now()) {
                    return Err(ScriptError::NotDue);
                }
            }
            (Action::Receive(buffer), Signal::Bytes(bytes)) if bytes.len() <= buffer.capacity() => {
            }
            (Action::Send(buffer), Signal::Written(count))
                if *count > 0 && *count <= buffer.readable().len() => {}
            _ => return Err(ScriptError::WrongSignal),
        }
        Ok(position)
    }

    pub fn step(
        &mut self,
        ticket: OpId,
        status: Status,
        signal: Signal<S>,
    ) -> Result<(), Rejected<S>> {
        let position = match self.validate_step(ticket, status, &signal) {
            Ok(index) => index,
            Err(reason) => return Err(Rejected { reason, signal }),
        };
        let owner = self.pending[position].request.owner;
        let terminal =
            (status == Status::Final).then(|| self.pending.swap_remove(position).request.action);
        let outcome = match signal {
            Signal::Accepted(socket) => Outcome::Accepted(socket),
            Signal::Connected(socket) => Outcome::Connected(socket),
            Signal::Selected(buffer) => Outcome::Received(buffer),
            Signal::SelectedEof => Outcome::SelectedEof,
            Signal::Bytes(bytes) => {
                let Some(Action::Receive(mut buffer)) = terminal else {
                    unreachable!()
                };
                buffer.receive_space().expect("submit validated empty span")[..bytes.len()]
                    .copy_from_slice(&bytes);
                buffer
                    .set_received(bytes.len())
                    .expect("validated read length");
                Outcome::Received(buffer)
            }
            Signal::Written(written) => {
                let Some(Action::Send(mut buffer)) = terminal else {
                    unreachable!()
                };
                buffer
                    .consume_sent(written)
                    .expect("validated write length");
                Outcome::Sent { buffer, written }
            }
            Signal::CancelAck => Outcome::CancelAcknowledged,
            Signal::Timer => Outcome::Elapsed,
            Signal::Wake => Outcome::Woken,
            Signal::Failure(reason) => {
                let buffer = match terminal {
                    Some(Action::Receive(b) | Action::Send(b)) => Some(b),
                    _ => None,
                };
                Outcome::Failed { reason, buffer }
            }
        };
        self.ready.push_back(Completion {
            ticket,
            owner,
            status,
            outcome,
        });
        Ok(())
    }
}

impl<S> Driver for ScriptDriver<S> {
    type Socket = S;

    fn attach(&mut self, id: ConnId, socket: S) -> Result<(), S> {
        if self.bindings.len() == self.limit
            || self
                .bindings
                .iter()
                .any(|(bound, _)| bound.index() == id.index())
        {
            return Err(socket);
        }
        self.bindings.push((id, socket));
        Ok(())
    }

    fn detach(&mut self, id: ConnId) -> Result<S, Fault> {
        let position = self
            .bindings
            .iter()
            .position(|(bound, _)| *bound == id)
            .ok_or(Fault::Unbound)?;
        if self
            .pending
            .iter()
            .any(|pending| pending.request.owner == id)
        {
            return Err(Fault::Busy);
        }
        Ok(self.bindings.swap_remove(position).1)
    }

    fn submit(&mut self, request: Request) -> Submit {
        let control = matches!(
            request.action,
            Action::Cancel(_) | Action::Timeout(_) | Action::Wake
        );
        let limit = if control {
            self.limit
        } else {
            self.limit - self.reserve
        };
        if self.pending.len() >= limit {
            return Submit::WouldBlock(request);
        }
        if !control
            && !matches!(request.action, Action::Connect(_))
            && !self.bindings.iter().any(|(id, _)| *id == request.owner)
        {
            return Submit::Failed(request, Fault::Unbound);
        }
        if self.pending.iter().any(|op| {
            op.request.owner == request.owner
                && matches!(
                    (&op.request.action, &request.action),
                    (Action::Send(_), Action::Send(_))
                        | (
                            Action::Receive(_) | Action::ReceiveSelected(_),
                            Action::Receive(_) | Action::ReceiveSelected(_)
                        )
                )
        }) {
            return Submit::WouldBlock(request);
        }
        match &request.action {
            Action::Send(buffer) if buffer.readable().is_empty() => {
                return Submit::Failed(request, Fault::Invalid);
            }
            Action::Receive(buffer) if !buffer.readable().is_empty() => {
                return Submit::Failed(request, Fault::Invalid);
            }
            _ => {}
        }
        let Ok(ticket) = self.tickets.issue() else {
            return Submit::Failed(request, Fault::Exhausted);
        };
        self.pending.push(Pending { ticket, request });
        Submit::Accepted(ticket)
    }

    fn poll_completion(&mut self) -> Option<Completion<Self::Socket>> {
        self.ready.pop_front()
    }
}
