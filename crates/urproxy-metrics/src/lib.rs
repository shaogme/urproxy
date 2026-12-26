//! Single-writer worker observations and bounded-cardinality Prometheus exposition.
#![forbid(unsafe_code)]

mod counters;
mod sample;

pub use counters::{Metrics, WorkerMetrics};
pub use sample::{ExchangeSample, LATENCY_BUCKETS_US, Observation, OutcomeClass, WaitCause};
