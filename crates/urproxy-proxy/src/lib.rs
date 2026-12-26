//! Exchange-controller boundary. This phase defines ports, not an HTTP serving loop.
#![forbid(unsafe_code)]

mod exchange;

pub use exchange::{ExchangeId, ExchangeLimits, WorkerPorts};
