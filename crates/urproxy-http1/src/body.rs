use crate::{Body, HttpProblem, Peer};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BodyError {
    Limit,
    PrematureEof,
    InvalidFraming,
}

#[derive(Debug)]
pub struct BodyReader {
    framing: Body,
    credit: u64,
    failed: Option<BodyError>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureReply {
    RespondAndClose(u16),
    CloseOnly,
}

/// Facts at retirement, *after* processing final read and send completions.
/// In-flight sockets are never pool candidates.
#[derive(Clone, Copy, Debug)]
pub struct ExchangeEnd {
    pub request_read: bool,
    pub request_sent: bool,
    pub response_read: bool,
    pub response_sent: bool,
    pub early_final: bool,
    pub unexpected_upstream_bytes: bool,
    pub aborted: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reuse {
    client: bool,
    upstream: bool,
}

impl BodyReader {
    pub fn new(framing: Body, ceiling: u64, source: Peer) -> Result<Self, BodyError> {
        if matches!(framing, Body::Fixed(n) if n > ceiling) {
            return Err(BodyError::Limit);
        }
        if source == Peer::Client && framing == Body::UntilClose {
            return Err(BodyError::InvalidFraming);
        }
        Ok(Self {
            framing,
            credit: ceiling,
            failed: None,
        })
    }

    pub const fn finished(&self) -> bool {
        self.failed.is_none() && matches!(self.framing, Body::None | Body::Fixed(0))
    }

    /// Return a prefix borrowed from the original lease, never an aggregate.
    /// A fixed-body suffix stays with the caller. An empty input is not EOF.
    pub fn take<'a>(&mut self, input: &'a [u8]) -> Result<&'a [u8], BodyError> {
        if let Some(e) = self.failed {
            return Err(e);
        }
        let bytes = match self.framing {
            Body::None => 0,
            Body::Fixed(n) => input.len().min(usize::try_from(n).unwrap_or(usize::MAX)),
            Body::UntilClose => input.len(),
        };
        let Some(credit) = self.credit.checked_sub(bytes as u64) else {
            self.failed = Some(BodyError::Limit);
            return Err(BodyError::Limit);
        };
        self.credit = credit;
        if let Body::Fixed(n) = &mut self.framing {
            *n -= bytes as u64;
        }
        Ok(&input[..bytes])
    }

    pub fn eof(&mut self) -> Result<(), BodyError> {
        if let Some(e) = self.failed {
            return Err(e);
        }
        if matches!(self.framing, Body::Fixed(n) if n != 0) {
            self.failed = Some(BodyError::PrematureEof);
            return Err(BodyError::PrematureEof);
        }
        self.framing = Body::None;
        Ok(())
    }
}

impl FailureReply {
    pub const fn for_problem(cause: HttpProblem, downstream_committed: bool) -> Self {
        if downstream_committed {
            Self::CloseOnly
        } else {
            Self::RespondAndClose(cause.status())
        }
    }
}

impl Reuse {
    /// The client and upstream close decisions are independent. In
    /// particular a clean fixed response with Connection: close from upstream
    /// does not by itself require closing a healthy downstream socket.
    pub fn decide(
        request_close: bool,
        response_close: bool,
        response_body: Body,
        end: ExchangeEnd,
    ) -> Self {
        let delivered = !end.aborted && end.response_read && end.response_sent;
        Self {
            client: delivered
                && !request_close
                && end.request_read
                && response_body != Body::UntilClose,
            upstream: delivered
                && !response_close
                && response_body != Body::UntilClose
                && end.request_read
                && end.request_sent
                && !end.early_final
                && !end.unexpected_upstream_bytes,
        }
    }

    pub const fn client(&self) -> bool {
        self.client
    }

    pub const fn upstream(&self) -> bool {
        self.upstream
    }
}
