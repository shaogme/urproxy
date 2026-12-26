//! Data-plane observation contract. There is no HTTP exporter in phase zero.
#![forbid(unsafe_code)]

mod sample;

pub use sample::{ExchangeSample, LATENCY_BUCKETS_US, Observation, OutcomeClass, WaitCause};
