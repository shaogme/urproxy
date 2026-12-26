use std::{net::IpAddr, num::NonZeroU64};

use urproxy_contract::{ConnId, Tick};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct EndpointId(u16);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HealthEpoch(NonZeroU64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Selection {
    RoundRobin,
    LeastConnections,
    ConsistentHash,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureClass {
    NoHealthyNode,
    AtCapacity,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
    Reusable,
    Unusable,
    /// A clean application response that cannot be pooled (e.g. Connection: close).
    HealthyClosed,
    ConnectFailed,
    TimedOut,
    BadUpstream,
    ClientAborted,
}

/// A lease is a single-use reservation bound to the selected node and epoch.
/// Implementations must not accept the same permit twice. An idle socket does
/// not contribute to the least-connections count.
pub trait RoutePolicy {
    type Lease;

    fn acquire(
        &mut self,
        owner: ConnId,
        affinity: IpAddr,
        now: Tick,
    ) -> Result<Self::Lease, FailureClass>;

    fn identity(&self, lease: &Self::Lease) -> (EndpointId, HealthEpoch);

    fn finish(&mut self, lease: Self::Lease, verdict: Verdict, now: Tick);
}

impl Selection {
    pub const fn name(self) -> &'static str {
        match self {
            Self::RoundRobin => "round-robin",
            Self::LeastConnections => "least-connections",
            Self::ConsistentHash => "consistent-hash",
        }
    }
}

impl EndpointId {
    pub const fn from_index(index: u16) -> Self {
        Self(index)
    }

    pub const fn index(self) -> u16 {
        self.0
    }
}

impl HealthEpoch {
    pub(crate) const fn from_value(value: NonZeroU64) -> Self {
        Self(value)
    }

    pub const fn initial() -> Self {
        Self(NonZeroU64::MIN)
    }

    pub fn successor(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }

    pub const fn value(self) -> NonZeroU64 {
        self.0
    }
}

impl Verdict {
    /// Only an upstream failure contributes to its circuit breaker.
    pub const fn upstream_fault(self) -> bool {
        matches!(
            self,
            Self::ConnectFailed | Self::TimedOut | Self::BadUpstream
        )
    }
}
