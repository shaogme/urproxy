mod idle;
mod station;
mod transfer;
mod worker;

pub use worker::{Worker, WorkerSetup};

use std::net::IpAddr;

use urproxy_contract::{ConnId, ConnSlot, OpId, Tick};
use urproxy_http1::{Body, ExchangeEnd, HeadBudget, HttpProblem, Peer, Reuse};
use urproxy_metrics::OutcomeClass;
use urproxy_route::{RouteLease, Verdict};

use crate::{ExchangeId, flow::Flow};

#[derive(Clone, Copy)]
pub struct TimeLimits {
    pub connect_us: u64,
    pub header_us: u64,
    pub progress_us: u64,
    pub total_us: u64,
}

#[derive(Clone, Copy)]
pub struct PoolLimits {
    pub idle_per_node: usize,
    pub idle_us: u64,
    pub lifetime_us: u64,
    pub requests: u64,
}

#[derive(Clone, Copy)]
pub struct WorkerLimits {
    pub clients: usize,
    pub operation_credits: usize,
    pub upstreams: usize,
    pub reserved_blocks: usize,
    pub high: usize,
    pub low: usize,
    pub batch: usize,
    pub header: HeadBudget,
    pub time: TimeLimits,
    pub pool: PoolLimits,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Lane {
    ClientRead,
    UpWrite,
    UpRead,
    ClientWrite,
    Connect,
}

#[derive(Default, Clone, Copy)]
pub(super) struct Flight {
    ticket: Option<OpId>,
    cancelling: bool,
    issued: Tick,
    payload: bool,
}

pub(super) struct Session {
    client: ConnSlot,
    upstream: ConnSlot,
    exchange: Option<ExchangeId>,
    ip: IpAddr,
    upload: Flow,
    download: Flow,
    lease: Option<RouteLease>,
    connected: bool,
    reserved: bool,
    born: Tick,
    served: u64,
    start: Option<Tick>,
    last: Tick,
    header_since: Tick,
    response_since: Option<Tick>,
    last_send: Option<Tick>,
    connecting_since: Tick,
    committed: bool,
    early: bool,
    dead: bool,
    reply_done: bool,
    error: Option<HttpProblem>,
    retried: bool,
    up_verdict: Verdict,
    credit_wait: bool,
    ops: [Flight; 5],
}

impl Session {
    fn vacant(index: u32, head: usize, high: usize) -> Self {
        Self {
            client: ConnSlot::new(index * 2 + 2),
            upstream: ConnSlot::new(index * 2 + 3),
            exchange: None,
            ip: IpAddr::from([0, 0, 0, 0]),
            upload: Flow::new(Peer::Client, head, high),
            download: Flow::new(Peer::Upstream, head, high),
            lease: None,
            connected: false,
            reserved: false,
            born: Tick::default(),
            served: 0,
            start: None,
            last: Tick::default(),
            header_since: Tick::default(),
            response_since: None,
            last_send: None,
            connecting_since: Tick::default(),
            committed: false,
            early: false,
            dead: false,
            reply_done: false,
            error: None,
            retried: false,
            up_verdict: Verdict::Unusable,
            credit_wait: false,
            ops: [Flight::default(); 5],
        }
    }

    fn admit(&mut self, ip: IpAddr, at: Tick) -> ConnId {
        let id = self.client.activate().expect("client generation exhausted");
        self.upstream
            .activate()
            .expect("upstream generation exhausted");
        self.ip = ip;
        self.exchange = Some(ExchangeId::first(id));
        self.reset(at);
        id
    }

    fn reset(&mut self, at: Tick) {
        self.upload.reset();
        self.download.reset();
        self.lease = None;
        self.connected = false;
        self.reserved = false;
        self.start = None;
        self.last = at;
        self.header_since = at;
        self.response_since = None;
        self.last_send = None;
        self.connecting_since = at;
        self.committed = false;
        self.early = false;
        self.dead = false;
        self.reply_done = false;
        self.error = None;
        self.retried = false;
        self.up_verdict = Verdict::Unusable;
        self.credit_wait = false;
        debug_assert!(self.ops.iter().all(|op| op.ticket.is_none()));
    }

    fn close(&mut self) {
        self.client.retire(self.id(false));
        self.upstream.retire(self.id(true));
        self.exchange = None;
    }

    fn id(&self, up: bool) -> ConnId {
        if up {
            self.upstream.current()
        } else {
            self.client.current()
        }
        .expect("active connection id")
    }

    fn busy(&self, l: Lane) -> bool {
        self.ops[l as usize].ticket.is_some()
    }

    fn uploading_done(&self) -> bool {
        self.upload.read_done() && !self.upload.has_output() && !self.busy(Lane::UpWrite)
    }

    fn reuse(&self) -> Reuse {
        let req = self.upload.metadata();
        let resp = self.download.metadata();
        Reuse::decide(
            req.is_none_or(|m| m.close),
            resp.is_none_or(|m| m.close),
            resp.map_or(Body::None, |m| m.body),
            ExchangeEnd {
                request_read: self.upload.read_done(),
                request_sent: self.uploading_done(),
                response_read: self.download.read_done(),
                response_sent: self.reply_done,
                early_final: self.early,
                unexpected_upstream_bytes: self.download.extra(),
                aborted: self.dead || self.error.is_some(),
            },
        )
    }

    fn timeout(&self, now: Tick, t: TimeLimits) -> Option<HttpProblem> {
        let elapsed = |when: Tick| now.micros().saturating_sub(when.micros());
        if self.upload.metadata().is_none() && elapsed(self.header_since) >= t.header_us {
            return Some(HttpProblem::RequestTimeout);
        }
        if self.lease.is_some() && !self.connected && elapsed(self.connecting_since) >= t.connect_us
        {
            return Some(HttpProblem::UpstreamTimeout);
        }
        if self.connected
            && self.download.metadata().is_none()
            && self
                .response_since
                .is_some_and(|at| elapsed(at) >= t.header_us)
        {
            return Some(HttpProblem::UpstreamTimeout);
        }
        for (lane, problem) in [
            (Lane::ClientRead, HttpProblem::RequestTimeout),
            (Lane::UpWrite, HttpProblem::UpstreamTimeout),
            (Lane::UpRead, HttpProblem::UpstreamTimeout),
            (Lane::ClientWrite, HttpProblem::RequestTimeout),
        ] {
            let op = self.ops[lane as usize];
            if lane == Lane::UpRead && !self.uploading_done() && self.response_since.is_none() {
                continue;
            }
            let began = if lane == Lane::UpRead && self.download.metadata().is_none() {
                self.response_since.unwrap_or(op.issued).max(op.issued)
            } else {
                op.issued
            };
            if !op.cancelling && op.ticket.is_some() && elapsed(began) >= t.progress_us {
                return Some(problem);
            }
        }
        if self.start.is_some_and(|s| elapsed(s) >= t.total_us)
            || elapsed(self.last) >= t.progress_us
        {
            return Some(
                if self.upload.metadata().is_none() || (!self.upload.read_done() && !self.early) {
                    HttpProblem::RequestTimeout
                } else {
                    HttpProblem::UpstreamTimeout
                },
            );
        }
        None
    }

    fn outcome(&self) -> OutcomeClass {
        match self.error {
            Some(_) if self.committed && self.dead => OutcomeClass::Truncated,
            Some(HttpProblem::RequestTimeout | HttpProblem::UpstreamTimeout) => {
                OutcomeClass::Timeout
            }
            Some(HttpProblem::NoUpstream) => OutcomeClass::Unavailable,
            Some(HttpProblem::BadUpstream) => OutcomeClass::UpstreamError,
            Some(_) => OutcomeClass::ClientError,
            None if self.dead && self.committed => OutcomeClass::Truncated,
            None if self.dead => OutcomeClass::Cancelled,
            None => OutcomeClass::Success,
        }
    }
}
