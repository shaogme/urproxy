//! Build-time backend requirements. Reporting an opcode does not probe or open a ring.

mod requirements;

pub use requirements::{
    BackendFactory, BufferPath, Capabilities, EngineChoice, OperatingMode, RingOp, StartupFile,
};
