use libc::{EACCES, EINVAL, ENOSYS, EOPNOTSUPP, EPERM, pthread_self};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    env,
    io::{Read, Write},
    os::{fd::OwnedFd, unix::net::UnixStream},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};
use urproxy_contract::{
    Action, Completion, ConnSlot, Driver, Outcome, Request, Shot, Status, Submit,
};
use urproxy_io::{
    BufferChoice, BufferPath, EngineChoice, EngineLimits, LinuxDriver, LinuxFactory, OperatingMode,
};

static TRACKED: AtomicUsize = AtomicUsize::new(0);
static EVENTS: AtomicUsize = AtomicUsize::new(0);

struct Meter;

impl Meter {
    fn current() -> usize {
        // SAFETY: Linux pthread_self reads the current thread's token and requires no registration.
        unsafe { pthread_self() as usize }
    }

    fn count() {
        let tracked = TRACKED.load(Ordering::Relaxed);
        if tracked != 0 && tracked == Self::current() {
            EVENTS.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn start() {
        let id = Self::current();
        assert_ne!(id, 0);
        EVENTS.store(0, Ordering::Relaxed);
        TRACKED.store(id, Ordering::Relaxed);
    }

    fn stop() -> usize {
        TRACKED.store(0, Ordering::Relaxed);
        EVENTS.load(Ordering::Relaxed)
    }
}

#[global_allocator]
static ALLOCATOR: Meter = Meter;

// SAFETY: identical pointers, alignment and exact layout are forwarded to System;
// measurement uses only static atomics and the Linux thread token, not the allocator.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        Self::count();
        unsafe { System.alloc(l) }
    }

    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }

    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        Self::count();
        unsafe { System.realloc(p, l, n) }
    }
}

fn receive(d: &mut LinuxDriver) -> Completion<OwnedFd> {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if let Some(c) = d.try_poll_completion().unwrap() {
            assert_eq!(c.status, Status::Final);
            return c;
        }
        d.wait(deadline.checked_duration_since(Instant::now()).unwrap())
            .unwrap()
    }
}

fn loop_traffic(d: &mut LinuxDriver) {
    let id = ConnSlot::new(6).activate().unwrap();
    let (s, mut peer) = UnixStream::pair().unwrap();
    d.attach(id, s.into()).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let selected = d.mode() == OperatingMode::Ring(BufferPath::Provided);
    for i in 0..513 {
        if i == 1 {
            Meter::start()
        }
        let act = if selected {
            Action::ReceiveSelected(Shot::Single)
        } else {
            Action::Receive(d.checkout().unwrap())
        };
        let Submit::Accepted(t) = d.submit(Request {
            owner: id,
            action: act,
        }) else {
            panic!("receive")
        };
        peer.write_all(b"r").unwrap();
        let c = receive(d);
        assert_eq!(c.ticket, t);
        let Outcome::Received(b) = c.outcome else {
            panic!("receive outcome")
        };
        assert_eq!(b.readable(), b"r");
        let Submit::Accepted(t) = d.submit(Request {
            owner: id,
            action: Action::Send(b),
        }) else {
            panic!("send")
        };
        let c = receive(d);
        assert_eq!(c.ticket, t);
        let Outcome::Sent {
            mut buffer,
            written: 1,
        } = c.outcome
        else {
            panic!("send outcome")
        };
        let mut echo = [0; 1];
        peer.read_exact(&mut echo).unwrap();
        assert_eq!(&echo, b"r");
        buffer.clear();
        d.recycle(buffer).unwrap();
    }
    let n = Meter::stop();
    assert_eq!(n, 0, "steady receive/send/recycle on {:?}", d.mode());
}

#[test]
fn no_worker_heap_activity_in_warmed_receive_send_recycle_loop() {
    let limits = EngineLimits::new(8, 16, 2, 4, 128).unwrap();
    for (mode, buffer) in [
        (EngineChoice::Epoll, BufferChoice::Pool),
        (EngineChoice::Uring, BufferChoice::Pool),
        (EngineChoice::Uring, BufferChoice::Provided),
    ] {
        match LinuxFactory::new(limits, buffer).open_driver(mode) {
            Ok(mut o) => {
                loop_traffic(&mut o);
                eprintln!("512 cycles, 0 worker allocations: {:?}", o.mode())
            }
            Err(e)
                if mode == EngineChoice::Uring
                    && env::var_os("URPROXY_REQUIRE_RING").is_none()
                    && (matches!(
                        e.cause().raw_os_error(),
                        Some(EPERM | EACCES | ENOSYS | EOPNOTSUPP)
                    ) || buffer == BufferChoice::Provided
                        && e.cause().raw_os_error() == Some(EINVAL)) =>
            {
                eprintln!("NOT EXECUTED: {e}")
            }
            Err(e) => panic!("{e}"),
        }
    }
}
