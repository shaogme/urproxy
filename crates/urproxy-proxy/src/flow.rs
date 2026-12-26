use std::{collections::VecDeque, io::Write};

use urproxy_contract::BufferLease;
use urproxy_http1::{
    Body, BodyReader, EMPTY_HEADER, HeadBudget, HeadScanner, HttpProblem, Method, Peer, Start,
    WireHead,
};

pub(crate) const HEADER_BLOCK: u16 = u16::MAX;

#[derive(Clone, Copy)]
pub(crate) struct Metadata {
    pub(crate) method: Option<Method>,
    pub(crate) body: Body,
    pub(crate) close: bool,
}

/// Input header and output header share one stable allocation per direction.
/// A worker lends a single rewrite scratch buffer only during synchronous validation.
pub(crate) struct Flow {
    peer: Peer,
    head: Option<BufferLease>,
    scan: HeadScanner,
    used: usize,
    parsed: Option<Metadata>,
    body: Option<BodyReader>,
    queue: VecDeque<BufferLease>,
    blocks: usize,
    paused: bool,
    suffix: Option<BufferLease>,
    extra: bool,
}

impl Flow {
    pub(crate) fn new(peer: Peer, bytes: usize, high: usize) -> Self {
        Self {
            peer,
            head: Some(
                BufferLease::new(HEADER_BLOCK, vec![0; bytes].into_boxed_slice())
                    .expect("validated head limit"),
            ),
            scan: HeadScanner::default(),
            used: 0,
            parsed: None,
            body: None,
            queue: VecDeque::with_capacity(high + 1),
            blocks: 0,
            paused: false,
            suffix: None,
            extra: false,
        }
    }

    pub(crate) const fn metadata(&self) -> Option<Metadata> {
        self.parsed
    }

    pub(crate) const fn extra(&self) -> bool {
        self.extra
    }

    pub(crate) fn take_suffix(&mut self) -> Option<BufferLease> {
        self.suffix.take()
    }

    pub(crate) fn reset(&mut self) {
        debug_assert!(self.head.is_some() && self.queue.is_empty() && self.blocks == 0);
        self.parsed = None;
        self.body = None;
        self.used = 0;
        self.scan = HeadScanner::default();
        self.extra = false;
        self.paused = false;
    }

    pub(crate) fn read_done(&self) -> bool {
        self.body.as_ref().is_some_and(BodyReader::finished)
    }

    pub(crate) fn has_output(&self) -> bool {
        !self.queue.is_empty()
    }

    pub(crate) fn queued(&self) -> usize {
        self.queue.len()
    }

    pub(crate) fn may_receive(&mut self, in_send: bool, low: usize, high: usize) -> bool {
        let count = self.blocks + usize::from(in_send);
        if count >= high {
            self.paused = true;
        }
        if count < low {
            self.paused = false;
        }
        !self.paused && count < high
    }

    pub(crate) fn shift(&mut self) -> Option<BufferLease> {
        let b = self.queue.pop_front()?;
        self.blocks -= usize::from(b.id() != HEADER_BLOCK);
        Some(b)
    }

    pub(crate) fn unshift(&mut self, lease: BufferLease) {
        debug_assert!(self.queue.len() < self.queue.capacity());
        self.blocks += usize::from(lease.id() != HEADER_BLOCK);
        self.queue.push_front(lease);
    }

    pub(crate) fn store_head(&mut self, mut lease: BufferLease) {
        lease.clear();
        debug_assert!(self.head.is_none() && lease.id() == HEADER_BLOCK);
        self.head = Some(lease);
    }

    fn problem(&self) -> HttpProblem {
        if self.peer == Peer::Client {
            HttpProblem::BadRequest
        } else {
            HttpProblem::BadUpstream
        }
    }

    pub(crate) fn eof(&mut self) -> Result<(), HttpProblem> {
        let problem = self.problem();
        self.body
            .as_mut()
            .ok_or(problem)?
            .eof()
            .map_err(|_| problem)
    }

    pub(crate) fn head_fragment(
        &mut self,
        block: &mut BufferLease,
        policy: HeadBudget,
        out: &mut [u8],
        downstream: Option<(Method, bool)>,
    ) -> Result<bool, HttpProblem> {
        if self.parsed.is_some() {
            return Ok(false);
        }
        let part = self.scan.scan(block.readable(), policy, self.peer)?;
        let head = self
            .head
            .as_mut()
            .expect("header not submitted before parsing");
        let buf = head.receive_space().expect("scratch empty span");
        buf[self.used..self.used + part.consumed]
            .copy_from_slice(&block.readable()[..part.consumed]);
        self.used += part.consumed;
        block
            .consume_sent(part.consumed)
            .expect("validated fragment");
        if !part.complete {
            return Ok(false);
        }
        let mut fields = [EMPTY_HEADER; 256];
        let fields = &mut fields[..policy.fields];
        let input = &buf[..self.used];
        let wire = if let Some((method, _)) = downstream {
            WireHead::response(method, input, fields, policy)?
        } else {
            WireHead::request(input, fields, policy)?
        }
        .expect("scanner found a complete head");
        let meta = Metadata {
            method: match wire.start() {
                Start::Request { method, .. } => Some(method),
                Start::Response { .. } => None,
            },
            body: wire.framing().body,
            close: wire.framing().close_after_body,
        };
        let rewritten = wire
            .write_forward(out, downstream.is_some_and(|(_, close)| close))
            .map_err(|_| {
                if self.peer == Peer::Client {
                    HttpProblem::HeadTooLarge
                } else {
                    HttpProblem::BadUpstream
                }
            })?;
        buf[..rewritten.len()].copy_from_slice(rewritten);
        head.set_received(rewritten.len()).expect("bounded rewrite");
        self.body = Some(
            BodyReader::new(meta.body, policy.body_bytes, self.peer).map_err(|_| self.problem())?,
        );
        self.parsed = Some(meta);
        self.queue
            .push_back(self.head.take().expect("rewritten head"));
        Ok(true)
    }

    /// The caller retains the original lease on parser failure. A complete body
    /// cannot reveal coalesced bytes from the next request to this upstream.
    pub(crate) fn body_fragment(&mut self, block: &mut BufferLease) -> Result<usize, HttpProblem> {
        if block.readable().is_empty() {
            return Ok(0);
        }
        let problem = self.problem();
        let bytes = block.readable();
        let n = self
            .body
            .as_mut()
            .ok_or(problem)?
            .take(bytes)
            .map_err(|_| problem)?
            .len();
        if n < bytes.len() {
            self.extra = true;
            block.limit_send(n).expect("bounded prefix");
        }
        Ok(n)
    }

    pub(crate) fn queue_body(&mut self, b: BufferLease) {
        debug_assert!(self.queue.len() < self.queue.capacity() && b.id() != HEADER_BLOCK);
        self.blocks += 1;
        self.queue.push_back(b);
    }

    pub(crate) fn after_prefix(&mut self, mut b: BufferLease) -> Option<BufferLease> {
        if b.id() == HEADER_BLOCK {
            self.store_head(b);
            return None;
        }
        b.restore_suffix().expect("complete write prefix");
        if self.peer == Peer::Client && !b.readable().is_empty() {
            debug_assert!(self.suffix.is_none());
            self.suffix = Some(b);
            None
        } else {
            Some(b)
        }
    }

    pub(crate) fn synthesize(&mut self, status: u16) {
        let mut b = self.head.take().expect("no committed downstream header");
        b.clear();
        let space = b.receive_space().expect("header scratch");
        let capacity = space.len();
        let mut dst = &mut space[..];
        write!(
            dst,
            "HTTP/1.1 {status} \r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
        )
        .expect("minimum head size");
        let n = capacity - dst.len();
        b.set_received(n).expect("bounded error reply");
        self.queue.push_back(b);
    }
}
