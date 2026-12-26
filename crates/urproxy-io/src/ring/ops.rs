use std::{
    io::{self, Error},
    ptr,
    time::Duration,
};

use super::provided::GROUP;
use crate::{book::Pending, system::Address};
use io_uring::{
    opcode::{Accept, AsyncCancel, Connect, PollAdd, Recv, Send, Timeout},
    squeue::{Entry, Flags},
    types::{Fd, TimeoutFlags, Timespec},
};
use libc::{
    CLOCK_MONOTONIC, MSG_NOSIGNAL, POLLIN, SOCK_CLOEXEC, SOCK_NONBLOCK, clock_gettime, timespec,
};
use urproxy_contract::{Action, Tick};

/// Every slot has its own pinned-by-allocation argument storage. Do not reuse
/// this slot on a cancellation acknowledgement; only the original terminal releases it.
pub(super) enum Args {
    Idle,
    Connect(Address),
    Timer(Timespec),
}

impl Args {
    fn timeout(us: u64) -> io::Result<Timespec> {
        let mut ts = timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: Linux writes one timespec, from the same clock used by IORING_TIMEOUT_ABS.
        if unsafe { clock_gettime(CLOCK_MONOTONIC, &mut ts) } < 0 {
            return Err(Error::last_os_error());
        }
        let deadline = Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
            .saturating_add(Duration::from_micros(us));
        Ok(Timespec::from(deadline))
    }

    pub(super) fn prepare(
        &mut self,
        op: &mut Pending,
        now: Tick,
        selected_size: u32,
    ) -> io::Result<Entry> {
        let fd = Fd(op.fd);
        let e = match &mut op.request.action {
            Action::Accept(_) => Accept::new(fd, ptr::null_mut(), ptr::null_mut())
                .flags(SOCK_NONBLOCK | SOCK_CLOEXEC)
                .build(),
            Action::Connect(addr) => {
                *self = Self::Connect(Address::new(*addr));
                let Self::Connect(a) = self else {
                    unreachable!()
                };
                let (p, n) = a.parts();
                Connect::new(fd, p, n).build()
            }
            Action::Receive(b) => {
                let bytes = b.receive_space().expect("checked empty buffer");
                Recv::new(fd, bytes.as_mut_ptr(), bytes.len() as u32).build()
            }
            Action::ReceiveSelected(_) => Recv::new(fd, ptr::null_mut(), selected_size)
                .buf_group(GROUP)
                .build()
                .flags(Flags::BUFFER_SELECT),
            Action::Send(b) => {
                let bytes = b.readable();
                Send::new(fd, bytes.as_ptr(), bytes.len() as u32)
                    .flags(MSG_NOSIGNAL)
                    .build()
            }
            Action::Wake => PollAdd::new(fd, POLLIN as u32).build(),
            Action::Cancel(target) => AsyncCancel::new(target.raw()).build(),
            Action::Timeout(d) => {
                *self = Self::Timer(Self::timeout(
                    d.tick().micros().saturating_sub(now.micros()),
                )?);
                let Self::Timer(ts) = self else {
                    unreachable!()
                };
                Timeout::new(ts).flags(TimeoutFlags::ABS).build()
            }
        };
        Ok(e.user_data(op.ticket.raw()))
    }
}
