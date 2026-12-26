//! Worker-local identities, resource transfer, and monotonic time shared by both drivers.
#![forbid(unsafe_code)]

mod buffer;
mod clock;
mod id;
mod io;
#[cfg(feature = "test-support")]
mod script;

pub use buffer::{BufferError, BufferLease};
pub use clock::{Clock, Deadline, ManualClock, MonotonicClock, ProgressWindow, Tick, TimeError};
pub use id::{ConnId, ConnSlot, IdError, OpId, TicketSource};
pub use io::{
    Action, Completion, Driver, Fault, Outcome, Request, Shot, Status, Submit, WorkerDriver,
};

#[cfg(feature = "test-support")]
pub use script::{Rejected, ScriptDriver, ScriptError, Signal};
