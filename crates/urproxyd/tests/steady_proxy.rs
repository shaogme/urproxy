//! Counts only the worker thread between two completed, warmed keep-alive exchanges.
use libc::pthread_self;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    env,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    num::NonZeroUsize,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};
use urproxy_contract::{Clock, MonotonicClock, Tick};
use urproxy_io::{
    BufferChoice, EngineChoice, EngineLimits, LinuxDriver, LinuxFactory, WorkerListener,
};
use urproxy_metrics::Metrics;
use urproxy_proxy::{HeadBudget, PoolLimits, TimeLimits, Worker, WorkerLimits, WorkerSetup};
use urproxy_route::{EndpointSpec, HealthSettings, Routes, ScheduleOptions, Selection};

static MEASURED: AtomicUsize = AtomicUsize::new(0);
static EVENTS: AtomicUsize = AtomicUsize::new(0);

struct Meter;

impl Meter {
    fn tid() -> usize {
        // SAFETY: pthread_self yields the caller's Linux thread token without allocating.
        unsafe { pthread_self() as usize }
    }

    fn count() {
        let wanted = MEASURED.load(Ordering::Relaxed);
        if wanted != 0 && wanted == Self::tid() {
            EVENTS.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn start() {
        let id = Self::tid();
        assert_ne!(id, 0);
        EVENTS.store(0, Ordering::Relaxed);
        MEASURED.store(id, Ordering::Relaxed);
    }

    fn stop() -> usize {
        MEASURED.store(0, Ordering::Relaxed);
        EVENTS.load(Ordering::Relaxed)
    }
}

#[global_allocator]
static METER: Meter = Meter;

// SAFETY: Forward the exact allocation and layout unchanged. The counter is
// thread-specific (pthread_self plus static atomics) and does not allocate.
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

fn setup(address: SocketAddr) -> WorkerSetup {
    let options = ScheduleOptions {
        algorithm: Selection::RoundRobin,
        virtual_nodes: 1,
        health: HealthSettings {
            interval_us: 100_000,
            timeout_us: 30_000,
            cooldown_us: 200_000,
            failures_to_open: 2,
            successes_to_close: 1,
            probe_slots: 1,
        },
    };
    let (routes, _) = Routes::new(
        vec![EndpointSpec {
            name: "local".into(),
            address,
            active_limit: 1,
        }],
        options,
        Tick::default(),
    )
    .unwrap();
    WorkerSetup {
        routes,
        ordinal: 0,
        limits: WorkerLimits {
            clients: 2,
            operation_credits: 28,
            upstreams: 2,
            reserved_blocks: 2,
            high: 2,
            low: 1,
            batch: 32,
            header: HeadBudget {
                bytes: 512,
                line_bytes: 256,
                fields: 16,
                body_bytes: 64,
            },
            time: TimeLimits {
                header_us: 3_000_000,
                connect_us: 1_000_000,
                progress_us: 3_000_000,
                total_us: 4_000_000,
            },
            pool: PoolLimits {
                idle_per_node: 1,
                idle_us: 4_000_000,
                lifetime_us: 10_000_000,
                requests: 1000,
            },
        },
    }
}

fn headers(read: &mut BufReader<TcpStream>) {
    let mut line = Vec::new();
    loop {
        line.clear();
        assert_ne!(
            read.read_until(b'\n', &mut line).unwrap(),
            0,
            "premature EOF"
        );
        if line == b"\r\n" {
            return;
        }
    }
}

fn timed(socket: TcpStream) -> BufReader<TcpStream> {
    socket
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    socket.set_nodelay(true).unwrap();
    BufReader::new(socket)
}

fn check(driver: LinuxDriver) {
    let mode = driver.mode();
    let clock = MonotonicClock::default();
    let origin = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    origin.set_nonblocking(true).unwrap();
    let conf = setup(origin.local_addr().unwrap());
    let listener = WorkerListener::bind("127.0.0.1:0".parse().unwrap(), 8).unwrap();
    let address = listener.local_addr().unwrap();
    let (metrics, mut m) = Metrics::new(NonZeroUsize::MIN);
    let mut w = Worker::new(driver, listener.into(), conf, m.pop().unwrap()).unwrap();
    let progress = AtomicUsize::new(0);
    let measuring = AtomicBool::new(false);
    let deadline = Instant::now() + Duration::from_secs(25);
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            let s = loop {
                if let Ok((s, _)) = origin.accept() {
                    break s;
                }
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(1));
            };
            let mut conn = timed(s);
            for _ in 0..65 {
                headers(&mut conn);
                conn.get_mut()
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\ny")
                    .unwrap();
            }
        });
        let client = scope.spawn(|| {
            let mut conn = timed(TcpStream::connect(address).unwrap());
            for n in 1..=65 {
                conn.get_mut()
                    .write_all(b"GET / HTTP/1.1\r\nHost: example\r\n\r\n")
                    .unwrap();
                headers(&mut conn);
                let mut byte = [0];
                conn.read_exact(&mut byte).unwrap();
                assert_eq!(byte, *b"y");
                progress.store(n, Ordering::Release);
                if n == 1 {
                    while !measuring.load(Ordering::Acquire) {
                        assert!(Instant::now() < deadline);
                        thread::sleep(Duration::from_millis(1));
                    }
                }
            }
        });
        let mut proof = String::with_capacity(8192);
        loop {
            assert!(Instant::now() < deadline);
            w.turn(clock.now(), false).unwrap();
            let n = progress.load(Ordering::Acquire);
            if (n == 1 && !measuring.load(Ordering::Relaxed)) || n == 65 {
                // Peer receipt alone does not prove delivery of the last send CQE.
                // Only open/close the interval after the worker has retired the exchange.
                proof.clear();
                metrics.write_prometheus(false, &mut proof).unwrap();
                if n == 65 && proof.contains("urproxy_requests_total{outcome=\"success\"} 65\n") {
                    break;
                }
                if n == 1 && proof.contains("urproxy_requests_total{outcome=\"success\"} 1\n") {
                    Meter::start();
                    measuring.store(true, Ordering::Release);
                }
            }
            w.wait(Duration::from_millis(2)).unwrap();
        }
        let count = Meter::stop();
        assert_eq!(count, 0, "64 warmed full GET exchanges on {mode:?}");
        while !w.drained() {
            assert!(Instant::now() < deadline);
            w.turn(clock.now(), true).unwrap();
            if !w.drained() {
                w.wait(Duration::from_millis(2)).unwrap();
            }
        }
        assert_eq!(w.available_credits(), 16);
        server.join().unwrap();
        client.join().unwrap();
        let mut text = String::new();
        metrics.write_prometheus(false, &mut text).unwrap();
        assert!(text.contains("urproxy_pool_hits_total 64"), "{text}");
        eprintln!(
            "full worker {mode:?}: 64 warmed keepalive GET, 0 heap allocations/reallocations, 16/16 blocks recovered"
        );
    });
}

#[test]
fn warmed_full_worker_gets_reuse_the_origin_without_allocating() {
    for (choice, buffers) in [
        (EngineChoice::Epoll, BufferChoice::Pool),
        (EngineChoice::Uring, BufferChoice::Pool),
        (EngineChoice::Uring, BufferChoice::Provided),
    ] {
        let limits = EngineLimits::new(8, 32, 4, 16, 256).unwrap();
        match LinuxFactory::new(limits, buffers).open_driver(choice) {
            Ok(d) => check(d),
            Err(e)
                if choice == EngineChoice::Uring
                    && env::var_os("URPROXY_REQUIRE_RING").is_none()
                    && (matches!(e.cause().raw_os_error(), Some(1 | 13 | 38 | 95))
                        || buffers == BufferChoice::Provided
                            && e.cause().raw_os_error() == Some(22)) =>
            {
                eprintln!("SKIP {choice:?}/{buffers:?}: {e}")
            }
            Err(e) => panic!("{e}"),
        }
    }
}
