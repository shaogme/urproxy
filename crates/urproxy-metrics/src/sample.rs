use urproxy_contract::Tick;

/// Non-cumulative sample buckets; the future exporter will accumulate them
/// for Prometheus and append +Inf. The boundaries are integer microseconds.
pub const LATENCY_BUCKETS_US: &[u64] = &[
    50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000,
    1_000_000, 2_500_000, 5_000_000,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutcomeClass {
    Success,
    ClientError,
    Unavailable,
    UpstreamError,
    Timeout,
    Truncated,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WaitCause {
    Credit,
    KernelEnobufs,
}

#[derive(Clone, Copy, Debug)]
pub struct ExchangeSample {
    outcome: OutcomeClass,
    elapsed_us: u64,
}

pub trait Observation {
    fn finished(&mut self, sample: ExchangeSample);

    fn client_opened(&mut self);

    fn client_closed(&mut self);

    fn pool_hit(&mut self);

    fn upstream_connect_started(&mut self);

    fn submitted(&mut self, operations: usize);

    fn short_write(&mut self);

    fn buffer_starved(&mut self, cause: WaitCause);

    fn active_upstreams(&mut self, active: usize);

    fn readiness(&mut self, ready: bool);

    fn queue_depth(&mut self, resident: usize);
}

impl OutcomeClass {
    /// Denominator for successful-response latency; interrupted transfers are separate.
    pub const fn is_success(self) -> bool {
        matches!(self, Self::Success)
    }

    pub const fn all() -> [Self; 7] {
        [
            Self::Success,
            Self::ClientError,
            Self::Unavailable,
            Self::UpstreamError,
            Self::Timeout,
            Self::Truncated,
            Self::Cancelled,
        ]
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::ClientError => "client_error",
            Self::Unavailable => "unavailable",
            Self::UpstreamError => "upstream_error",
            Self::Timeout => "timeout",
            Self::Truncated => "truncated",
            Self::Cancelled => "cancelled",
        }
    }
}

impl ExchangeSample {
    /// Ticks must be from the same origin. Reject reversed timestamps rather
    /// than silently putting a broken sample in the fastest bucket.
    pub fn finish(outcome: OutcomeClass, start: Tick, end: Tick) -> Option<Self> {
        Some(Self {
            outcome,
            elapsed_us: end.micros().checked_sub(start.micros())?,
        })
    }

    pub const fn outcome(self) -> OutcomeClass {
        self.outcome
    }

    pub const fn elapsed_us(self) -> u64 {
        self.elapsed_us
    }

    pub fn bucket(self) -> usize {
        LATENCY_BUCKETS_US.partition_point(|upper| *upper < self.elapsed_us)
    }
}
