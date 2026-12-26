//! Bounded single-worker Linux completion drivers for the UrProxy transport contract.

mod book;
mod engine;
mod epoll;
mod pool;
mod probe;
mod requirements;
mod ring;
mod startup;
mod system;

pub use engine::{EngineLimits, EventBatch, LinuxDriver};
pub use pool::BufferPool;
pub use requirements::{
    BackendFactory, BufferPath, Capabilities, EngineChoice, OperatingMode, RingOp, StartupFile,
};
pub use ring::RingFacts;
pub use startup::{BufferChoice, LinuxFactory, StartupError};
pub use system::{WakeHandle, WorkerListener};
