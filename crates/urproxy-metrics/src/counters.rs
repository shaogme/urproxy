use std::{
    fmt::{self, Write},
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::{ExchangeSample, LATENCY_BUCKETS_US, Observation, OutcomeClass, WaitCause};

const BUCKETS: usize = LATENCY_BUCKETS_US.len() + 1;
const OUTCOMES: usize = OutcomeClass::all().len();

#[derive(Clone, Copy)]
enum Counter {
    Clients,
    Upstreams,
    Queue,
    Ready,
    PoolHits,
    Connects,
    Batches,
    Operations,
    ShortWrites,
    CreditWaits,
    KernelWaits,
    SumUs,
}

const SLOTS: usize = Counter::SumUs as usize + 1;

/// Only one recorder can write each shard. Scrapers never mutate it.
#[repr(align(64))]
#[derive(Default)]
struct Shard {
    counts: [AtomicU64; SLOTS],
    outcomes: [AtomicU64; OUTCOMES],
    bins: [AtomicU64; BUCKETS],
}

/// Single-writer capability: do not clone or reconstruct by worker ID.
pub struct WorkerMetrics {
    shards: Arc<[Shard]>,
    index: usize,
}

/// Read-only handle. Scraping reads each exclusive bucket once.
#[derive(Clone)]
pub struct Metrics {
    shards: Arc<[Shard]>,
}

struct Family {
    name: &'static str,
    kind: &'static str,
    help: &'static str,
    key: Counter,
}

#[derive(Default)]
struct Snapshot {
    counts: [u128; SLOTS],
    outcomes: [u128; OUTCOMES],
    bins: [u128; BUCKETS],
}

// Numeric observations only. Relaxed operations do not publish resources or authorize I/O.
fn add(cell: &AtomicU64, amount: u64) {
    cell.store(
        cell.load(Ordering::Relaxed).saturating_add(amount),
        Ordering::Relaxed,
    );
}

fn merge<const N: usize>(out: &mut [u128; N], input: &[AtomicU64; N]) {
    for (total, value) in out.iter_mut().zip(input) {
        *total += u128::from(value.load(Ordering::Relaxed));
    }
}

impl Metrics {
    /// Allocate a fixed set at startup; one move-only recorder per worker.
    pub fn new(workers: NonZeroUsize) -> (Self, Vec<WorkerMetrics>) {
        let shards: Arc<[Shard]> = (0..workers.get()).map(|_| Shard::default()).collect();
        let writers = (0..workers.get())
            .map(|index| WorkerMetrics {
                shards: shards.clone(),
                index,
            })
            .collect();
        (Self { shards }, writers)
    }

    /// Management-plane reading only: false until all configured workers report ready.
    pub fn ready(&self, admitting: bool) -> bool {
        admitting
            && self
                .shards
                .iter()
                .all(|s| s.counts[Counter::Ready as usize].load(Ordering::Relaxed) != 0)
    }

    /// `admitting` comes from the supervisor's real admission state, not the counters.
    /// This is an observation, not an admission-control synchronization primitive.
    pub fn write_prometheus(&self, admitting: bool, out: &mut impl Write) -> fmt::Result {
        let mut snapshot = Snapshot::default();
        for shard in self.shards.iter() {
            merge(&mut snapshot.counts, &shard.counts);
            merge(&mut snapshot.outcomes, &shard.outcomes);
            merge(&mut snapshot.bins, &shard.bins);
        }
        let ready =
            admitting && snapshot.counts[Counter::Ready as usize] == self.shards.len() as u128;
        snapshot.write(ready, out)
    }
}

impl WorkerMetrics {
    fn shard(&self) -> &Shard {
        &self.shards[self.index]
    }

    fn cell(&self, key: Counter) -> &AtomicU64 {
        &self.shard().counts[key as usize]
    }
}

impl Drop for WorkerMetrics {
    fn drop(&mut self) {
        self.readiness(false);
    }
}

impl Observation for WorkerMetrics {
    fn finished(&mut self, sample: ExchangeSample) {
        add(&self.shard().outcomes[sample.outcome() as usize], 1);
        if sample.outcome().is_success() {
            add(&self.shard().bins[sample.bucket()], 1);
            add(self.cell(Counter::SumUs), sample.elapsed_us());
        }
    }

    fn client_opened(&mut self) {
        add(self.cell(Counter::Clients), 1);
    }

    fn client_closed(&mut self) {
        let clients = self.cell(Counter::Clients);
        clients.store(
            clients.load(Ordering::Relaxed).saturating_sub(1),
            Ordering::Relaxed,
        );
    }

    fn pool_hit(&mut self) {
        add(self.cell(Counter::PoolHits), 1);
    }

    fn upstream_connect_started(&mut self) {
        add(self.cell(Counter::Connects), 1);
    }

    fn submitted(&mut self, operations: usize) {
        if operations != 0 {
            add(self.cell(Counter::Batches), 1);
            add(self.cell(Counter::Operations), operations as u64);
        }
    }

    fn short_write(&mut self) {
        add(self.cell(Counter::ShortWrites), 1);
    }

    fn buffer_starved(&mut self, cause: WaitCause) {
        let key = match cause {
            WaitCause::Credit => Counter::CreditWaits,
            WaitCause::KernelEnobufs => Counter::KernelWaits,
        };
        add(self.cell(key), 1);
    }

    fn active_upstreams(&mut self, active: usize) {
        self.cell(Counter::Upstreams)
            .store(active as u64, Ordering::Relaxed);
    }

    fn readiness(&mut self, ready: bool) {
        self.cell(Counter::Ready)
            .store(u64::from(ready), Ordering::Relaxed);
    }

    fn queue_depth(&mut self, resident: usize) {
        self.cell(Counter::Queue)
            .store(resident as u64, Ordering::Relaxed);
    }
}

impl Snapshot {
    fn write(&self, ready: bool, out: &mut impl Write) -> fmt::Result {
        Self::family(
            out,
            "requests_total",
            "counter",
            "Completed exchanges by final outcome.",
        )?;
        for outcome in OutcomeClass::all() {
            writeln!(
                out,
                "urproxy_requests_total{{outcome=\"{}\"}} {}",
                outcome.label(),
                self.outcomes[outcome as usize]
            )?;
        }
        for Family {
            name,
            kind,
            help,
            key,
        } in [
            Family {
                name: "active_connections",
                kind: "gauge",
                help: "Admitted client connections still open.",
                key: Counter::Clients,
            },
            Family {
                name: "active_upstreams",
                kind: "gauge",
                help: "Connecting and serving upstream connections, excluding idle.",
                key: Counter::Upstreams,
            },
            Family {
                name: "queue_depth",
                kind: "gauge",
                help: "Unconsumed actions and completions.",
                key: Counter::Queue,
            },
            Family {
                name: "pool_hits_total",
                kind: "counter",
                help: "Reusable idle upstream connections acquired.",
                key: Counter::PoolHits,
            },
            Family {
                name: "upstream_connects_total",
                kind: "counter",
                help: "Upstream connection attempts excluding health probes.",
                key: Counter::Connects,
            },
            Family {
                name: "submission_batches_total",
                kind: "counter",
                help: "Nonempty successful submission batches.",
                key: Counter::Batches,
            },
            Family {
                name: "operations_submitted_total",
                kind: "counter",
                help: "Accepted operations across batches.",
                key: Counter::Operations,
            },
            Family {
                name: "short_writes_total",
                kind: "counter",
                help: "Positive writes shorter than the supplied data.",
                key: Counter::ShortWrites,
            },
        ] {
            Self::family(out, name, kind, help)?;
            writeln!(out, "urproxy_{name} {}", self.counts[key as usize])?;
        }
        Self::family(
            out,
            "backend_readiness",
            "gauge",
            "Admitting and every worker ready.",
        )?;
        writeln!(out, "urproxy_backend_readiness {}", u8::from(ready))?;
        Self::family(
            out,
            "buffer_waits_total",
            "counter",
            "Wait entries by buffer shortage cause.",
        )?;
        for (cause, slot) in [
            ("credit", Counter::CreditWaits),
            ("kernel_enobufs", Counter::KernelWaits),
        ] {
            writeln!(
                out,
                "urproxy_buffer_waits_total{{cause=\"{cause}\"}} {}",
                self.counts[slot as usize]
            )?;
        }
        self.histogram(out)
    }

    fn family(out: &mut impl Write, name: &str, kind: &str, help: &str) -> fmt::Result {
        writeln!(
            out,
            "# HELP urproxy_{name} {help}\n# TYPE urproxy_{name} {kind}"
        )
    }

    fn histogram(&self, out: &mut impl Write) -> fmt::Result {
        Self::family(
            out,
            "request_duration_seconds",
            "histogram",
            "First message byte parsed to final successful downstream send completion in seconds.",
        )?;
        let mut cumulative = 0;
        for (bound, count) in LATENCY_BUCKETS_US.iter().zip(self.bins) {
            cumulative += count;
            writeln!(
                out,
                "urproxy_request_duration_seconds_bucket{{le=\"{}.{:06}\"}} {cumulative}",
                bound / 1_000_000,
                bound % 1_000_000
            )?;
        }
        cumulative += self.bins[BUCKETS - 1];
        let sum = self.counts[Counter::SumUs as usize];
        writeln!(
            out,
            "urproxy_request_duration_seconds_bucket{{le=\"+Inf\"}} {cumulative}\nurproxy_request_duration_seconds_count {cumulative}\nurproxy_request_duration_seconds_sum {}.{:06}",
            sum / 1_000_000,
            sum % 1_000_000
        )
    }
}
