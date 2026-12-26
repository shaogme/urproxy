use std::{
    fs::{File, OpenOptions},
    io,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

use io_uring::opcode::{Accept, AsyncCancel, Connect, PollAdd, Recv, Send, Timeout};
use libc::{O_NONBLOCK, POLLIN};
use urproxy_contract::Driver;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EngineChoice {
    Auto,
    Uring,
    Epoll,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BufferPath {
    Pool,
    Provided,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperatingMode {
    Epoll,
    Ring(BufferPath),
}

#[derive(Clone, Copy, Debug)]
pub struct RingOp {
    pub name: &'static str,
    pub opcode: u8,
}

/// Build-time catalog only. LinuxFactory separately requires probe and local completion evidence;
/// an opcode constant here is not an operating-system capability.
pub struct Capabilities;

impl Capabilities {
    pub const fn required_operations() -> &'static [RingOp] {
        &[
            RingOp {
                name: "accept",
                opcode: Accept::CODE,
            },
            RingOp {
                name: "connect",
                opcode: Connect::CODE,
            },
            RingOp {
                name: "recv",
                opcode: Recv::CODE,
            },
            RingOp {
                name: "send",
                opcode: Send::CODE,
            },
            RingOp {
                name: "async_cancel",
                opcode: AsyncCancel::CODE,
            },
            RingOp {
                name: "timeout",
                opcode: Timeout::CODE,
            },
            RingOp {
                name: "poll_add",
                opcode: PollAdd::CODE,
            },
        ]
    }

    pub const fn control_event_mask() -> i16 {
        POLLIN
    }
}

impl EngineChoice {
    /// This only checks selection policy. The caller supplies an operating
    /// mode already proven by a real capability probe; None is never usable.
    pub const fn permits(self, actual: Option<OperatingMode>) -> bool {
        matches!(
            (self, actual),
            (Self::Auto, Some(_))
                | (Self::Epoll, Some(OperatingMode::Epoll))
                | (Self::Uring, Some(OperatingMode::Ring(_)))
        )
    }
}

/// Runtime acquisition must either return an evidenced mode and its matching
/// concrete driver, or fail without exposing a partially initialized driver.
pub trait BackendFactory {
    type Backend: Driver;
    type Error;

    fn open(&self, choice: EngineChoice) -> Result<(OperatingMode, Self::Backend), Self::Error>;
}

pub struct StartupFile;

impl StartupFile {
    /// A replacing path or FIFO cannot block an offline check waiting for a writer.
    /// Inspect the resulting file descriptor, not a prior path metadata snapshot.
    pub fn open(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(O_NONBLOCK)
            .open(path)
    }
}
