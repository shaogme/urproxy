use std::{io, net::IpAddr, num::NonZeroUsize, time::Duration};

use urproxy_contract::{
    Action, BufferLease, Completion, ConnId, Driver, Fault, OpId, Request, ScriptDriver, Signal,
    Status, Submit, Tick, WorkerDriver,
};
use urproxy_metrics::Metrics;
use urproxy_proxy::{HeadBudget, PoolLimits, TimeLimits, Worker, WorkerLimits, WorkerSetup};
use urproxy_route::{EndpointSpec, HealthSettings, Routes, ScheduleOptions, Selection};

struct Fake {
    script: ScriptDriver<u32>,
    pool: Vec<BufferLease>,
}

impl Driver for Fake {
    type Socket = u32;

    fn attach(&mut self, id: ConnId, s: u32) -> Result<(), u32> {
        self.script.attach(id, s)
    }

    fn detach(&mut self, id: ConnId) -> Result<u32, Fault> {
        self.script.detach(id)
    }

    fn submit(&mut self, r: Request) -> Submit {
        self.script.submit(r)
    }

    fn poll_completion(&mut self) -> Option<Completion<u32>> {
        self.script.poll_completion()
    }
}

impl WorkerDriver for Fake {
    fn receive_action(&mut self) -> Option<Action> {
        self.pool.pop().map(Action::Receive)
    }

    fn ready_completions(&self) -> usize {
        self.script.ready_count()
    }

    fn credits(&self) -> usize {
        self.pool.len()
    }

    fn timebase(&self) -> Tick {
        Tick::default()
    }

    fn put_buffer(&mut self, b: BufferLease) -> Result<(), BufferLease> {
        assert!(
            b.id() < 12 && b.readable().is_empty() && self.pool.iter().all(|p| p.id() != b.id())
        );
        self.pool.push(b);
        Ok(())
    }

    fn idle_clean(_: &u32) -> bool {
        true
    }

    fn peer(s: u32) -> io::Result<(u32, IpAddr)> {
        Ok((s, IpAddr::from([127, 0, 0, 1])))
    }

    fn poll(&mut self) -> io::Result<Option<Completion<u32>>> {
        Ok(self.poll_completion())
    }

    fn wait_for_io(&mut self, _: Duration) -> io::Result<()> {
        Ok(())
    }
}

struct Harness {
    worker: Worker<Fake>,
    metrics: Metrics,
    now: u64,
}

impl Harness {
    fn new() -> Self {
        let fake = Fake {
            script: ScriptDriver::new(NonZeroUsize::new(32).unwrap(), 4).unwrap(),
            pool: (0..12)
                .map(|i| BufferLease::new(i, vec![0; 1024].into_boxed_slice()).unwrap())
                .collect(),
        };
        let (routes, _) = Routes::new(
            vec![EndpointSpec {
                name: "one".into(),
                address: "127.0.0.1:4100".parse().unwrap(),
                active_limit: 2,
            }],
            ScheduleOptions {
                algorithm: Selection::RoundRobin,
                virtual_nodes: 1,
                health: HealthSettings {
                    interval_us: 100000,
                    timeout_us: 1000,
                    cooldown_us: 10000,
                    failures_to_open: 2,
                    successes_to_close: 1,
                    probe_slots: 1,
                },
            },
            Tick::default(),
        )
        .unwrap();
        let (metrics, mut writers) = Metrics::new(NonZeroUsize::MIN);
        let limits = WorkerLimits {
            clients: 3,
            upstreams: 2,
            operation_credits: 28,
            reserved_blocks: 2,
            high: 2,
            low: 1,
            batch: 32,
            header: HeadBudget {
                bytes: 1024,
                fields: 20,
                line_bytes: 512,
                body_bytes: 4000,
            },
            time: TimeLimits {
                connect_us: 500,
                header_us: 500,
                progress_us: 500,
                total_us: 2000,
            },
            pool: PoolLimits {
                idle_per_node: 1,
                idle_us: 1000,
                lifetime_us: 2000,
                requests: 8,
            },
        };
        let worker = Worker::new(
            fake,
            4,
            WorkerSetup {
                routes,
                ordinal: 0,
                limits,
            },
            writers.pop().unwrap(),
        )
        .unwrap();
        Self {
            worker,
            metrics,
            now: 0,
        }
    }

    fn turn(&mut self, stop: bool) {
        self.now += 1;
        self.worker.turn(Tick::from_micros(self.now), stop).unwrap()
    }

    fn lookup(&mut self, owner: u32, kind: &str) -> OpId {
        self.worker
            .driver_mut()
            .script
            .operations()
            .find_map(|(t, r)| {
                if r.owner.index() != owner {
                    return None;
                }
                let k = match r.action {
                    Action::Accept(_) => "accept",
                    Action::Receive(_) => "read",
                    Action::Send(_) => "write",
                    Action::Connect(_) => "connect",
                    _ => "control",
                };
                (k == kind).then_some(t)
            })
            .expect("expected pending operation")
    }

    fn inject(&mut self, owner: u32, kind: &str, signal: Signal<u32>) {
        let t = self.lookup(owner, kind);
        self.worker
            .driver_mut()
            .script
            .step(t, Status::Final, signal)
            .unwrap();
        self.turn(false);
    }

    fn send(&mut self, owner: u32, prefix: usize) -> Vec<u8> {
        let t = self.lookup(owner, "write");
        let bytes = self
            .worker
            .driver_mut()
            .script
            .operations()
            .find_map(|(id, r)| match &r.action {
                Action::Send(b) if id == t => Some(b.readable().to_vec()),
                _ => None,
            })
            .unwrap();
        let n = bytes.len().min(prefix);
        self.inject(owner, "write", Signal::Written(n));
        bytes[..n].to_vec()
    }

    fn open(&mut self) {
        self.turn(false);
        self.inject(0, "accept", Signal::Accepted(7));
    }

    fn drain(&mut self) {
        self.turn(true);
        let mut targets = vec![];
        for _ in 0..12 {
            let cancellations: Vec<_> = self
                .worker
                .driver_mut()
                .script
                .operations()
                .filter_map(|(t, r)| match r.action {
                    Action::Cancel(target) => Some((t, target)),
                    _ => None,
                })
                .collect();
            for (ack, target) in cancellations {
                self.worker
                    .driver_mut()
                    .script
                    .step(ack, Status::Final, Signal::CancelAck)
                    .unwrap();
                targets.push(target);
            }
            self.turn(true);
            if !targets.is_empty() {
                assert!(!self.worker.drained());
            }
            while let Some(t) = targets.pop() {
                self.worker
                    .driver_mut()
                    .script
                    .step(t, Status::Final, Signal::Failure(Fault::Cancelled))
                    .unwrap();
            }
            self.turn(true);
            if self.worker.drained() {
                assert_eq!(self.worker.available_credits(), 12);
                return;
            }
        }
        panic!("worker failed to drain original completions")
    }
}

#[test]
fn fragmented_post_partial_writes_saved_suffix_and_idle_reuse() {
    let mut h = Harness::new();
    h.open();
    h.inject(
        2,
        "read",
        Signal::Bytes(b"POST /first HTTP/1.1\r\nHo".to_vec()),
    );
    h.inject(
        2,
        "read",
        Signal::Bytes(
            b"st: a\r\nContent-Length: 4\r\n\r\ndataGET /next HTTP/1.1\r\nHost: a\r\n\r\n".to_vec(),
        ),
    );
    h.inject(3, "connect", Signal::Connected(8));
    let mut head = h.send(3, 7);
    head.extend(h.send(3, usize::MAX));
    assert!(head.starts_with(b"POST /first HTTP/1.1\r\n"));
    assert!(head.ends_with(b"\r\n\r\n"));
    assert_eq!(h.send(3, 2), b"da");
    assert_eq!(h.send(3, 9), b"ta");
    h.inject(
        3,
        "read",
        Signal::Bytes(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\none".to_vec()),
    );
    assert!(h.send(2, usize::MAX).starts_with(b"HTTP/1.1 200 "));
    assert_eq!(h.send(2, 9), b"one");
    assert!(h.send(3, usize::MAX).starts_with(b"GET /next "));
    h.inject(
        3,
        "read",
        Signal::Bytes(b"HTTP/1.1 204 OK\r\n\r\n".to_vec()),
    );
    assert!(h.send(2, usize::MAX).starts_with(b"HTTP/1.1 204 "));
    h.drain();
    let mut metrics = String::new();
    h.metrics.write_prometheus(false, &mut metrics).unwrap();
    for wanted in [
        "urproxy_requests_total{outcome=\"success\"} 2",
        "urproxy_pool_hits_total 1",
        "urproxy_upstream_connects_total 1",
        "urproxy_active_connections 0",
    ] {
        assert!(metrics.contains(wanted), "{wanted}");
    }
}

#[test]
fn early_response_cancels_original_upload_before_retiring_and_does_not_replay() {
    let mut h = Harness::new();
    h.open();
    h.inject(
        2,
        "read",
        Signal::Bytes(b"POST /x HTTP/1.1\r\nHost: a\r\nContent-Length: 99\r\n\r\n".to_vec()),
    );
    h.inject(3, "connect", Signal::Connected(8));
    h.send(3, usize::MAX);
    let pending = h.lookup(2, "read");
    h.inject(
        3,
        "read",
        Signal::Bytes(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n".to_vec()),
    );
    let ack = h
        .worker
        .driver_mut()
        .script
        .operations()
        .find_map(|(a, r)| matches!(r.action,Action::Cancel(t) if t==pending).then_some(a))
        .unwrap();
    h.worker
        .driver_mut()
        .script
        .step(ack, Status::Final, Signal::CancelAck)
        .unwrap();
    h.turn(false);
    assert!(
        String::from_utf8(h.send(2, usize::MAX))
            .unwrap()
            .contains("Connection: close")
    );
    // Target wins the race and returns data after the cancel ack. Discard the
    // data without parsing another request or touching a new generation.
    h.worker
        .driver_mut()
        .script
        .step(pending, Status::Final, Signal::Bytes(b"late".to_vec()))
        .unwrap();
    h.turn(false);
    h.drain();
}

#[test]
fn late_upstream_eof_after_committed_response_never_splices_a_second_status() {
    let mut h = Harness::new();
    h.open();
    h.inject(
        2,
        "read",
        Signal::Bytes(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n".to_vec()),
    );
    h.inject(3, "connect", Signal::Connected(8));
    h.send(3, usize::MAX);
    h.inject(
        3,
        "read",
        Signal::Bytes(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\na".to_vec()),
    );
    assert!(h.send(2, usize::MAX).starts_with(b"HTTP/1.1 200 "));
    assert_eq!(h.send(2, 9), b"a");
    h.inject(3, "read", Signal::Bytes(vec![]));
    h.drain();
    let mut m = String::new();
    h.metrics.write_prometheus(false, &mut m).unwrap();
    assert!(m.contains("outcome=\"truncated\"} 1"));
    assert!(m.contains("urproxy_request_duration_seconds_count 0"));
}

#[test]
fn downstream_window_counts_inflight_payload_and_resumes_below_low() {
    let mut h = Harness::new();
    h.open();
    h.inject(
        2,
        "read",
        Signal::Bytes(b"GET / HTTP/1.1\r\nHost: a\r\n\r\n".to_vec()),
    );
    h.inject(3, "connect", Signal::Connected(8));
    h.send(3, usize::MAX);
    h.inject(
        3,
        "read",
        Signal::Bytes(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nab".to_vec()),
    );
    h.inject(3, "read", Signal::Bytes(b"cd".to_vec()));
    let pending_read = |h: &mut Harness| {
        h.worker
            .driver_mut()
            .script
            .operations()
            .any(|(_, r)| r.owner.index() == 3 && matches!(r.action, Action::Receive(_)))
    };
    assert!(!pending_read(&mut h)); // H=2, even though a header rather than a body is being sent.
    h.send(2, usize::MAX);
    assert_eq!(h.send(2, 1), b"a");
    assert!(!pending_read(&mut h)); // Short write returns the same block to the front.
    assert_eq!(h.send(2, 9), b"b");
    assert!(!pending_read(&mut h)); // One body block still in flight; L=1 is not crossed.
    assert_eq!(h.send(2, 9), b"cd");
    assert!(pending_read(&mut h));
    h.inject(3, "read", Signal::Bytes(b"ef".to_vec()));
    assert_eq!(h.send(2, 9), b"ef");
    h.drain();
}

#[test]
fn a_progressing_upload_does_not_spend_the_upstream_response_header_deadline() {
    let mut h = Harness::new();
    h.open();
    h.inject(
        2,
        "read",
        Signal::Bytes(b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\n\r\n".to_vec()),
    );
    h.inject(3, "connect", Signal::Connected(8));
    h.send(3, usize::MAX);
    // Each leg stays below 500us, but the origin waits >500us for a complete request.
    for part in [b"ab", b"cd"] {
        h.now += 300;
        h.inject(2, "read", Signal::Bytes(part.to_vec()));
        assert_eq!(h.send(3, usize::MAX), part);
    }
    h.now += 300;
    h.inject(
        3,
        "read",
        Signal::Bytes(b"HTTP/1.1 204 Done\r\n\r\n".to_vec()),
    );
    assert!(h.send(2, usize::MAX).starts_with(b"HTTP/1.1 204 "));
    h.drain();
}
