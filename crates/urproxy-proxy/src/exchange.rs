use std::num::NonZeroU64;

use urproxy_contract::{Clock, ConnId, Driver, ProgressWindow, Tick, TimeError};
use urproxy_http1::{HeadBudget, HeadDecoder, Method};
use urproxy_metrics::Observation;
use urproxy_route::RoutePolicy;

/// A connection can serve several sequential messages without changing its
/// generation. Per-exchange results also carry a non-repeating ordinal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeId {
    owner: ConnId,
    ordinal: NonZeroU64,
}

#[derive(Clone, Copy, Debug)]
pub struct ExchangeLimits {
    headers: HeadBudget,
    progress_us: u64,
    total_us: u64,
}

pub trait WorkerPorts {
    type Transport: Driver;
    type Protocol: HeadDecoder;
    type Routes: RoutePolicy;
    type Metrics: Observation;
    type Time: Clock;

    fn transport(&mut self) -> &mut Self::Transport;

    fn protocol(&mut self) -> &mut Self::Protocol;

    fn routes(&mut self) -> &mut Self::Routes;

    fn metrics(&mut self) -> &mut Self::Metrics;

    fn clock(&self) -> &Self::Time;
}

impl ExchangeId {
    pub const fn first(owner: ConnId) -> Self {
        Self {
            owner,
            ordinal: NonZeroU64::MIN,
        }
    }

    pub fn successor(self) -> Option<Self> {
        Some(Self {
            owner: self.owner,
            ordinal: self.ordinal.checked_add(1)?,
        })
    }

    pub const fn owner(self) -> ConnId {
        self.owner
    }

    pub const fn ordinal(self) -> NonZeroU64 {
        self.ordinal
    }

    pub const fn profile() -> &'static str {
        "HTTP/1.1-fixed-v1"
    }

    pub const fn methods() -> [Method; 3] {
        [Method::Get, Method::Head, Method::Post]
    }
}

impl ExchangeLimits {
    pub const fn new(headers: HeadBudget, progress_us: u64, total_us: u64) -> Self {
        Self {
            headers,
            progress_us,
            total_us,
        }
    }

    pub const fn total_deadline_us(self) -> u64 {
        self.total_us
    }

    pub const fn headers(self) -> HeadBudget {
        self.headers
    }

    pub fn window(self, now: Tick) -> Result<ProgressWindow, TimeError> {
        ProgressWindow::new(now, self.progress_us, self.total_us)
    }
}
