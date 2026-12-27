mod ops;
mod provided;

use std::{
    io::{self, Error, ErrorKind},
    process::abort,
    time::{Duration, Instant},
};

use crate::{Capabilities, EngineLimits, book::Book, system::WakeHandle};
use io_uring::{
    IoUring, Probe,
    cqueue::{buffer_more, buffer_select, more, notif},
    opcode::Nop,
    types::{CancelBuilder, SubmitArgs, Timespec},
};
use libc::{EAGAIN, EBUSY, EINTR, EINVAL, ENOENT, EOPNOTSUPP, ETIME};
use urproxy_contract::{Action, BufferLease, OpId, Tick};

use ops::Args;
use provided::{GROUP, Provided};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RingFacts {
    pub submission_entries: u32,
    pub completion_entries: u32,
    pub no_drop: bool,
    pub fast_poll: bool,
    pub extended_wait: bool,
}

pub(crate) struct Ring {
    ring: IoUring,
    args: Box<[Args]>,
    provided: Option<Provided>,
    facts: RingFacts,
    batch: usize,
    #[cfg(feature = "bench-counters")]
    audit: RingAudit,
}

// Independent attribution build only. Startup NOP is deliberately outside all totals.
#[cfg(feature = "bench-counters")]
#[derive(Default)]
struct RingAudit {
    pushed: u64,
    reaped: u64,
    nonempty_reaps: u64,
    largest_reap: usize,
}

impl Ring {
    pub(crate) fn new(l: EngineLimits) -> io::Result<Self> {
        let mut ring: IoUring = IoUring::builder()
            .dontfork()
            .build(l.operations().next_power_of_two() as u32)?;
        let p = ring.params();
        let facts = RingFacts {
            submission_entries: p.sq_entries(),
            completion_entries: p.cq_entries(),
            no_drop: p.is_feature_nodrop(),
            fast_poll: p.is_feature_fast_poll(),
            extended_wait: p.is_feature_ext_arg(),
        };
        if !facts.extended_wait {
            return Err(Error::from_raw_os_error(EOPNOTSUPP));
        }
        if facts.submission_entries < l.operations() as u32
            || facts.completion_entries < l.operations() as u32
        {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "insufficient SQ/CQ capacity",
            ));
        }
        // Drop requires a provable synchronous cancellation barrier. Probe it on an
        // empty ring *before* publishing any addresses; old/restricted kernels may reject it.
        let wait = Timespec::from(Duration::from_millis(100));
        match ring
            .submitter()
            .register_sync_cancel(Some(wait), CancelBuilder::any())
        {
            Ok(()) => {}
            Err(e) if e.raw_os_error() == Some(ENOENT) => {}
            Err(e) if e.raw_os_error() == Some(EINVAL) => {
                return Err(Error::from_raw_os_error(EOPNOTSUPP));
            }
            Err(e) => return Err(e),
        }
        let mut probe = Probe::new();
        ring.submitter().register_probe(&mut probe)?;
        if Capabilities::required_operations()
            .iter()
            .any(|op| !probe.is_supported(op.opcode))
        {
            return Err(Error::from_raw_os_error(EOPNOTSUPP));
        }
        // io_uring_setup and register_probe can be allowed while io_uring_enter is
        // restricted. Before publishing a pointer, complete a pointer-free startup SQE.
        let nop = Nop::new().build();
        // SAFETY: NOP references neither memory nor an FD, including on any error below.
        unsafe { ring.submission().push(&nop) }
            .map_err(|_| Error::new(ErrorKind::InvalidData, "empty SQ full"))?;
        let timeout = Timespec::from(Duration::from_secs(1));
        ring.submitter()
            .submit_with_args(1, &SubmitArgs::new().timespec(&timeout))?;
        let cqe = ring
            .completion()
            .next()
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "missing startup CQE"))?;
        if cqe.result() < 0 {
            return Err(Error::from_raw_os_error(-cqe.result()));
        }
        if cqe.result() != 0 || cqe.flags() != 0 || cqe.user_data() != 0 {
            return Err(Error::new(ErrorKind::InvalidData, "invalid startup CQE"));
        }
        Ok(Self {
            ring,
            args: (0..l.operations()).map(|_| Args::Idle).collect(),
            provided: None,
            facts,
            batch: l.batch().entries(),
            #[cfg(feature = "bench-counters")]
            audit: RingAudit::default(),
        })
    }

    pub(crate) fn enable_provided(&mut self, l: EngineLimits) -> io::Result<()> {
        self.provided = Some(Provided::register(&self.ring, l.blocks(), l.block_bytes())?);
        Ok(())
    }

    pub(crate) fn facts(&self) -> RingFacts {
        self.facts
    }

    pub(crate) fn credits(&self) -> usize {
        self.provided.as_ref().map_or(0, Provided::credits)
    }

    pub(crate) fn selected(&self) -> bool {
        self.provided.is_some()
    }

    pub(crate) fn recycle(&mut self, b: BufferLease) -> Result<(), BufferLease> {
        match self.provided.as_mut() {
            Some(p) => p.recycle(b),
            None => Err(b),
        }
    }

    pub(crate) fn queue(&mut self, idx: usize, book: &mut Book, now: Tick) -> io::Result<bool> {
        let selected = matches!(book.get(idx).request.action, Action::ReceiveSelected(_));
        if selected && self.credits() == 0 {
            return Ok(false);
        }
        let bytes = self.provided.as_ref().map_or(0, Provided::bytes);
        let entry = self.args[idx].prepare(book.get_mut(idx), now, bytes)?;
        // SAFETY: op table retains the FD/lease and this fixed argument slot until its own final CQE.
        // SQPOLL and multishot are disabled; no entry uses skip-success or SEND_ZC.
        let added = unsafe { self.ring.submission().push(&entry) }.is_ok();
        #[cfg(feature = "bench-counters")]
        if added {
            self.audit.pushed = self.audit.pushed.saturating_add(1);
        }
        if selected && added {
            self.provided
                .as_mut()
                .expect("selected only on provided mode")
                .reserve()
        }
        Ok(added)
    }

    fn flush(&self) -> io::Result<()> {
        match self.ring.submit() {
            Ok(_) => Ok(()),
            Err(e) if matches!(e.raw_os_error(), Some(EAGAIN | EINTR | EBUSY)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn reap(&mut self, book: &mut Book, wake: &WakeHandle, limit: usize) -> usize {
        let mut count = 0;
        let mut cq = self.ring.completion();
        if cq.overflow() != 0 {
            abort()
        }
        for cqe in (&mut cq).take(limit) {
            count += 1;
            let Some(idx) = OpId::from_raw(cqe.user_data()).and_then(|t| book.index(t)) else {
                abort()
            };
            let flags = cqe.flags();
            let rc = cqe.result();
            if matches!(book.get(idx).request.action, Action::ReceiveSelected(_)) {
                self.provided
                    .as_mut()
                    .expect("selected only on provided mode")
                    .terminal();
            }
            if more(flags) || buffer_more(flags) || notif(flags) {
                abort()
            }
            let selected = buffer_select(flags).map(|bid| {
                if !matches!(book.get(idx).request.action, Action::ReceiveSelected(_)) {
                    abort()
                }
                self.provided
                    .as_mut()
                    .expect("selected requires registered group")
                    .finish(bid, rc)
            });
            if matches!(book.get(idx).request.action, Action::Wake)
                && rc >= 0
                && wake.drain().is_err()
            {
                abort()
            }
            self.args[idx] = Args::Idle;
            book.finish(idx, rc, selected);
        }
        #[cfg(feature = "bench-counters")]
        if count != 0 {
            self.audit.reaped = self.audit.reaped.saturating_add(count as u64);
            self.audit.nonempty_reaps = self.audit.nonempty_reaps.saturating_add(1);
            self.audit.largest_reap = self.audit.largest_reap.max(count);
        }
        count
    }

    pub(crate) fn wait(
        &mut self,
        book: &mut Book,
        wake: &WakeHandle,
        limit: Duration,
    ) -> io::Result<()> {
        let processed = self.reap(book, wake, self.batch);
        self.flush()?;
        if !book.has_ready() && !limit.is_zero() {
            let timeout = Timespec::from(limit);
            let args = SubmitArgs::new().timespec(&timeout);
            match self.ring.submitter().submit_with_args(1, &args) {
                Ok(_) => {}
                Err(e) if matches!(e.raw_os_error(), Some(ETIME | EINTR | EAGAIN | EBUSY)) => {}
                Err(e) => return Err(e),
            }
        }
        self.reap(book, wake, self.batch - processed);
        Ok(())
    }

    pub(crate) fn shutdown(&mut self, book: &mut Book, wake: &WakeHandle) -> io::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(3);
        while !self.ring.submission().is_empty() {
            self.flush()?;
            if Instant::now() >= deadline {
                return Err(ErrorKind::TimedOut.into());
            }
        }
        if book.active() != 0 {
            let wait = Timespec::from(Duration::from_secs(2));
            match self
                .ring
                .submitter()
                .register_sync_cancel(Some(wait), CancelBuilder::any())
            {
                Ok(()) => {}
                Err(e) if e.raw_os_error() == Some(ENOENT) => {}
                Err(e) => return Err(e),
            }
            while book.active() != 0 {
                self.reap(book, wake, self.batch);
                if book.active() != 0 {
                    if Instant::now() >= deadline {
                        return Err(ErrorKind::TimedOut.into());
                    }
                    let timeout = Timespec::from(Duration::from_millis(10));
                    let args = SubmitArgs::new().timespec(&timeout);
                    if let Err(e) = self.ring.submitter().submit_with_args(1, &args)
                        && !matches!(e.raw_os_error(), Some(ETIME | EINTR))
                    {
                        return Err(e);
                    }
                }
            }
        }
        if self.provided.is_some() {
            self.ring.submitter().unregister_buf_ring(GROUP)?;
            self.provided = None;
        }
        #[cfg(feature = "bench-counters")]
        eprintln!(
            "ring_evidence pushed_sqe={} reaped_cqe={} nonempty_reaps={} largest_reap={}",
            self.audit.pushed,
            self.audit.reaped,
            self.audit.nonempty_reaps,
            self.audit.largest_reap
        );
        Ok(())
    }
}
