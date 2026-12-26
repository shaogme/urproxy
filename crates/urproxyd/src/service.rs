use std::{
    io::{self, Error, ErrorKind},
    net::TcpStream,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{SyncSender, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};

use urproxy_contract::{Clock, MonotonicClock, Tick};
use urproxy_io::{
    BufferChoice, EngineChoice, EngineLimits, EventBatch, LinuxFactory, ShutdownSignal, WakeHandle,
    WorkerListener,
};
use urproxy_metrics::{Metrics, WorkerMetrics};
use urproxy_proxy::{HeadBudget, PoolLimits, TimeLimits, Worker, WorkerLimits, WorkerSetup};
use urproxy_route::{
    EndpointSpec, HealthSettings, ProbeCoordinator, ProbeResult, Routes, ScheduleOptions, Selection,
};

use crate::{
    admin::AdminServer,
    schema::{Algorithm, BufferMode, EngineMode, FileConfig},
};

pub(crate) struct Service {
    config: FileConfig,
    clock: Arc<MonotonicClock>,
    stop: Arc<AtomicBool>,
}

struct WorkerConfig {
    factory: LinuxFactory,
    choice: EngineChoice,
    setup: WorkerSetup,
}

impl Service {
    pub(crate) fn new(config: FileConfig) -> Self {
        Self {
            config,
            clock: Arc::new(MonotonicClock::default()),
            stop: Arc::new(AtomicBool::new(false)),
        }
    }

    fn routes(&self) -> io::Result<(Routes, ProbeCoordinator)> {
        let c = &self.config;
        let specs = c
            .upstreams
            .iter()
            .map(|n| EndpointSpec {
                name: n.id.clone(),
                address: n.address,
                active_limit: c.limits.active_per_node,
            })
            .collect();
        let h = &c.health;
        let opt = ScheduleOptions {
            algorithm: match c.balancing.algorithm {
                Algorithm::RoundRobin => Selection::RoundRobin,
                Algorithm::LeastConnections => Selection::LeastConnections,
                Algorithm::ConsistentHash => Selection::ConsistentHash,
            },
            virtual_nodes: c.balancing.virtual_nodes as u32,
            health: HealthSettings {
                interval_us: h.interval_ms * 1000,
                timeout_us: h.probe_timeout_ms * 1000,
                cooldown_us: h.cooldown_ms * 1000,
                failures_to_open: h.failures_to_open,
                successes_to_close: h.successes_to_close,
                probe_slots: 1,
            },
        };
        Routes::new(specs, opt, self.clock.now())
            .map_err(|e| Error::other(format!("invalid routes: {e:?}")))
    }

    fn worker_config(&self, routes: Routes, ordinal: usize) -> io::Result<WorkerConfig> {
        let c = &self.config;
        let l = &c.limits;
        let t = &l.deadlines;
        let limits = WorkerLimits {
            clients: l.clients_per_worker,
            operation_credits: l.op_slots - l.control_slots,
            upstreams: l.upstreams_per_worker,
            reserved_blocks: l.reserve_blocks,
            high: l.high_blocks,
            low: l.low_blocks,
            batch: c.engine.batch,
            header: HeadBudget {
                bytes: l.head_bytes,
                line_bytes: l.line_bytes,
                fields: l.head_fields,
                body_bytes: l.body_bytes,
            },
            pool: PoolLimits {
                idle_per_node: l.idle_per_node_per_worker,
                idle_us: t.idle_pool_ms * 1000,
                lifetime_us: t.pool_lifetime_ms * 1000,
                requests: t.pool_requests,
            },
            time: TimeLimits {
                connect_us: t.connect_ms * 1000,
                header_us: t.header_ms * 1000,
                progress_us: t.progress_ms * 1000,
                total_us: t.exchange_ms * 1000,
            },
        };
        let engine = EngineLimits::new(
            l.clients_per_worker + l.upstreams_per_worker + 1,
            l.op_slots,
            l.control_slots,
            l.blocks as u16,
            l.block_bytes,
        )?
        .with_batch(if c.engine.batch == 64 {
            EventBatch::B64
        } else {
            EventBatch::B32
        });
        let buffers = match c.engine.buffers {
            BufferMode::Auto => BufferChoice::Auto,
            BufferMode::Pool => BufferChoice::Pool,
            BufferMode::Provided => BufferChoice::Provided,
        };
        let choice = match c.engine.mode {
            EngineMode::Auto => EngineChoice::Auto,
            EngineMode::Epoll => EngineChoice::Epoll,
            EngineMode::Uring => EngineChoice::Uring,
        };
        Ok(WorkerConfig {
            factory: LinuxFactory::new(engine, buffers),
            choice,
            setup: WorkerSetup {
                routes,
                ordinal,
                limits,
            },
        })
    }

    fn worker(
        &self,
        c: WorkerConfig,
        m: WorkerMetrics,
        wake: SyncSender<WakeHandle>,
    ) -> io::Result<()> {
        let driver = c.factory.open_driver(c.choice).map_err(Error::other)?;
        for reason in driver.downgrades() {
            eprintln!("worker={} downgrade={reason}", c.setup.ordinal)
        }
        let ordinal = c.setup.ordinal;
        let listener = WorkerListener::bind(self.config.listener.address, 1024)?;
        eprintln!(
            "worker={ordinal} actual={:?} listen={} capabilities={:?}",
            driver.mode(),
            listener.local_addr()?,
            driver.ring_facts()
        );
        wake.send(driver.wake_handle()?)
            .map_err(|_| Error::other("supervisor disconnected"))?;
        let mut w = Worker::new(driver, listener.into(), c.setup, m)?;
        let mut draining = None;
        loop {
            let stopping = self.stop.load(Ordering::Acquire);
            if stopping
                && draining.get_or_insert_with(Instant::now).elapsed() > Duration::from_secs(3)
            {
                return Err(Error::new(
                    ErrorKind::TimedOut,
                    "worker failed to drain within three seconds",
                ));
            }
            w.turn(self.clock.now(), stopping)?;
            if w.drained() {
                eprintln!(
                    "worker={ordinal} drained=1 available_credits={}",
                    w.available_credits()
                );
                return Ok(());
            }
            w.wait(Duration::from_millis(25))?;
        }
    }

    fn probe(&self, mut coord: ProbeCoordinator) -> io::Result<()> {
        while !self.stop.load(Ordering::Acquire) {
            let now = self.clock.now();
            coord.expire_due(now);
            if let Some(probe) = coord.next_due(now) {
                let duration = Duration::from_micros(
                    probe
                        .deadline()
                        .micros()
                        .saturating_sub(now.micros())
                        .max(1),
                );
                let result = match TcpStream::connect_timeout(&probe.address(), duration) {
                    Ok(_) => ProbeResult::Healthy,
                    Err(e)
                        if matches!(
                            e.kind(),
                            ErrorKind::ConnectionRefused
                                | ErrorKind::TimedOut
                                | ErrorKind::HostUnreachable
                                | ErrorKind::NetworkUnreachable
                                | ErrorKind::ConnectionReset
                        ) =>
                    {
                        ProbeResult::Unhealthy
                    }
                    Err(_) => ProbeResult::LocalAbort,
                };
                if coord.finish(probe, result, self.clock.now()).is_err() {
                    self.stop.store(true, Ordering::Release);
                    return Err(Error::other("probe coordinator rejected its own evidence"));
                }
            } else {
                let next = coord.next_wakeup().unwrap_or(Tick::from_micros(u64::MAX));
                thread::sleep(Duration::from_micros(
                    next.micros()
                        .saturating_sub(now.micros())
                        .clamp(1000, 25_000),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn run(&self) -> io::Result<()> {
        let signals = ShutdownSignal::listen()?;
        let admin = AdminServer::bind(self.config.admin.address)?;
        let (routes, coordinator) = self.routes()?;
        let (metrics, writers) = Metrics::new(
            NonZeroUsize::new(self.config.listener.workers).expect("validated workers"),
        );
        let configs = writers
            .into_iter()
            .enumerate()
            .map(|(i, m)| self.worker_config(routes.clone(), i).map(|c| (c, m)))
            .collect::<io::Result<Vec<_>>>()?;
        thread::scope(|scope| {
            let (wake_tx, wake_rx) = sync_channel(configs.len());
            let mut joins = Vec::new();
            for (c, m) in configs {
                let wake = wake_tx.clone();
                let j = thread::Builder::new()
                    .name(format!("urproxy-{}", c.setup.ordinal))
                    .spawn_scoped(scope, move || self.worker(c, m, wake));
                match j {
                    Ok(j) => joins.push(j),
                    Err(e) => {
                        self.stop.store(true, Ordering::Release);
                        return Err(e);
                    }
                }
            }
            let health = thread::Builder::new()
                .name("urproxy-health".into())
                .spawn_scoped(scope, || self.probe(coordinator));
            let result = match health {
                Err(ref e) => Err(Error::other(e.to_string())),
                Ok(ref probe) => admin.serve(&metrics, &routes, || {
                    Ok(signals.requested()?
                        || self.stop.load(Ordering::Acquire)
                        || probe.is_finished()
                        || joins.iter().any(|j| j.is_finished()))
                }),
            };
            self.stop.store(true, Ordering::Release);
            drop(wake_tx);
            for w in wake_rx.try_iter() {
                w.notify()?;
            }
            for j in joins {
                j.join().map_err(|_| Error::other("worker panicked"))??;
            }
            if let Ok(probe) = health {
                probe
                    .join()
                    .map_err(|_| Error::other("health coordinator panicked"))??;
            }
            result
        })
    }
}
