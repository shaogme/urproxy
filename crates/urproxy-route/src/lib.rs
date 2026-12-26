//! Worker-local selection, shared node capacity and independently budgeted health probes.
#![forbid(unsafe_code)]

mod health;
mod lease;
mod node;
mod probe;
mod ring;
mod schedule;

pub use health::{CircuitState, HealthSettings, HealthSnapshot};
pub use lease::{EndpointId, FailureClass, HealthEpoch, RoutePolicy, Selection, Verdict};
pub use node::{EndpointSnapshot, EndpointSpec, RouteLease};
pub use probe::{Probe, ProbeCoordinator, ProbeResult};
pub use ring::AffinityV1;
pub use schedule::{ConfigError, Routes, ScheduleOptions, WorkerRoutes};
