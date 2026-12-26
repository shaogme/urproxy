//! Bounded, completion-driven HTTP/1.1 forwarding. Transport dependencies point inward.
#![forbid(unsafe_code)]

mod exchange;
mod flow;
mod session;

pub use exchange::{ExchangeId, ExchangeLimits, WorkerPorts};
pub use session::{PoolLimits, TimeLimits, Worker, WorkerLimits, WorkerSetup};

pub use urproxy_http1::HeadBudget;
