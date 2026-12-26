//! Routing and health vocabulary; no scheduler, probes, or connection pool yet.
#![forbid(unsafe_code)]

mod lease;

pub use lease::{EndpointId, FailureClass, HealthEpoch, RoutePolicy, Selection, Verdict};
