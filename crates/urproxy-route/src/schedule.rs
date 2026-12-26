use std::{collections::HashSet, net::IpAddr, sync::Arc};

use urproxy_contract::{ConnId, Tick};

use crate::{
    AffinityV1, EndpointId, EndpointSnapshot, EndpointSpec, FailureClass, HealthEpoch,
    HealthSettings, ProbeCoordinator, RouteLease, RoutePolicy, Selection, Verdict, node::Node,
    ring::Ring,
};

const MAX_NODES: usize = 1024;
const MAX_POINTS: usize = 1 << 20;

#[derive(Clone, Copy, Debug)]
pub struct ScheduleOptions {
    pub algorithm: Selection,
    pub virtual_nodes: u32,
    pub health: HealthSettings,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigError {
    NodeCount,
    InvalidEndpoint,
    DuplicateEndpoint,
    RingSize,
    Health,
}

#[derive(Clone)]
pub struct Routes {
    nodes: Arc<[Arc<Node>]>,
    ring: Option<Arc<Ring>>,
    algorithm: Selection,
}

pub struct WorkerRoutes {
    routes: Routes,
    cursor: usize,
    ranked: Vec<(usize, usize)>,
}

impl Routes {
    /// A topology is immutable. The returned unique coordinator owns the probe
    /// budget. All workers must pass ticks from the SAME monotonic clock origin.
    pub fn new(
        nodes: Vec<EndpointSpec>,
        options: ScheduleOptions,
        now: Tick,
    ) -> Result<(Self, ProbeCoordinator), ConfigError> {
        let count = nodes.len();
        if !(1..=MAX_NODES).contains(&count) {
            return Err(ConfigError::NodeCount);
        }
        if options.virtual_nodes == 0 || options.virtual_nodes as usize > MAX_POINTS / count {
            return Err(ConfigError::RingSize);
        }
        let h = options.health;
        if h.interval_us == 0
            || h.timeout_us == 0
            || h.timeout_us > h.interval_us
            || h.cooldown_us == 0
            || h.failures_to_open == 0
            || h.successes_to_close == 0
            || h.probe_slots == 0
        {
            return Err(ConfigError::Health);
        }
        let mut names = HashSet::new();
        let mut addresses = HashSet::new();
        for spec in &nodes {
            let name = spec.name.as_str();
            if name.is_empty()
                || name.len() > 64
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                || spec.active_limit == 0
                || spec.address.port() == 0
                || spec.address.ip().is_multicast()
                || spec.address.ip().is_unspecified()
            {
                return Err(ConfigError::InvalidEndpoint);
            }
            if !names.insert(name) || !addresses.insert(spec.address) {
                return Err(ConfigError::DuplicateEndpoint);
            }
        }
        let ring = (options.algorithm == Selection::ConsistentHash).then(|| {
            let names: Vec<_> = nodes.iter().map(|n| n.name.clone()).collect();
            Arc::new(Ring::new(&names, options.virtual_nodes))
        });
        let nodes: Arc<[_]> = nodes
            .into_iter()
            .enumerate()
            .map(|(idx, spec)| {
                let seed = AffinityV1::client(spec.address.ip())
                    .wrapping_add(u64::from(spec.address.port()).wrapping_mul(0x9e3779b97f4a7c15));
                Arc::new(Node::new(
                    EndpointId::from_index(idx as u16),
                    spec,
                    h,
                    now,
                    seed,
                ))
            })
            .collect();
        let probes = ProbeCoordinator::new(Arc::clone(&nodes), h);
        Ok((
            Self {
                nodes,
                ring,
                algorithm: options.algorithm,
            },
            probes,
        ))
    }

    pub fn endpoint_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn worker(&self, ordinal: usize) -> WorkerRoutes {
        WorkerRoutes {
            cursor: ordinal % self.nodes.len(),
            ranked: Vec::with_capacity(if self.algorithm == Selection::LeastConnections {
                self.nodes.len()
            } else {
                0
            }),
            routes: self.clone(),
        }
    }

    pub fn endpoint(&self, id: EndpointId) -> Option<EndpointSnapshot> {
        self.nodes
            .get(usize::from(id.index()))
            .map(|n| n.snapshot())
    }

    /// Health, independent of whether healthy nodes momentarily lack credits.
    pub fn any_healthy(&self) -> bool {
        self.nodes.iter().any(|n| n.open_epoch().is_some())
    }

    /// An observation for readiness/telemetry, not an admission guarantee.
    pub fn any_available(&self) -> bool {
        self.nodes.iter().any(|n| n.available())
    }

    pub fn permits_epoch(&self, id: EndpointId, epoch: HealthEpoch) -> bool {
        self.nodes
            .get(usize::from(id.index()))
            .and_then(|n| n.open_epoch())
            == Some(epoch)
    }
}

impl WorkerRoutes {
    /// For proven pre-send failure only. Excludes the previous node and does
    /// not itself replay any bytes or inspect application idempotence.
    pub fn acquire_alternate(
        &mut self,
        owner: ConnId,
        affinity: IpAddr,
        previous: EndpointId,
    ) -> Result<RouteLease, FailureClass> {
        self.choose(owner, affinity, Some(previous))
    }

    fn choose(
        &mut self,
        owner: ConnId,
        affinity: IpAddr,
        excluded: Option<EndpointId>,
    ) -> Result<RouteLease, FailureClass> {
        let count = self.routes.nodes.len();
        let start = self.cursor;
        let mut failure = FailureClass::NoHealthyNode;
        let nodes = &self.routes.nodes;
        let mut take = |idx: usize| {
            if excluded.is_some_and(|id| usize::from(id.index()) == idx) {
                return None;
            }
            match nodes[idx].take(owner) {
                Ok(lease) => Some((idx, lease)),
                Err(e) => {
                    if e == FailureClass::AtCapacity {
                        failure = e;
                    }
                    None
                }
            }
        };
        let choice = match self.routes.algorithm {
            Selection::RoundRobin => (0..count).map(|n| (n + start) % count).find_map(&mut take),
            Selection::LeastConnections => {
                self.ranked.clear();
                for offset in 0..count {
                    let idx = (offset + start) % count;
                    self.ranked.push((nodes[idx].load(), offset));
                }
                // Common case: one linear selection. Sort the already-allocated
                // snapshots only if this first candidate can't claim a credit.
                let &(_, best) = self
                    .ranked
                    .iter()
                    .min()
                    .expect("validated nonempty topology");
                take((best + start) % count).or_else(|| {
                    self.ranked.sort_unstable();
                    self.ranked
                        .iter()
                        .filter(|(_, o)| *o != best)
                        .find_map(|(_, o)| take((o + start) % count))
                })
            }
            Selection::ConsistentHash => self
                .routes
                .ring
                .as_ref()
                .expect("validated ring")
                .successors(affinity)
                .take(count)
                .find_map(|id| take(usize::from(id.index()))),
        };
        if let Some((idx, lease)) = choice {
            self.cursor = (idx + 1) % count;
            Ok(lease)
        } else {
            Err(failure)
        }
    }
}

impl RoutePolicy for WorkerRoutes {
    type Lease = RouteLease;

    fn acquire(
        &mut self,
        owner: ConnId,
        affinity: IpAddr,
        _now: Tick,
    ) -> Result<Self::Lease, FailureClass> {
        self.choose(owner, affinity, None)
    }

    fn identity(&self, lease: &RouteLease) -> (EndpointId, HealthEpoch) {
        lease.identity()
    }

    fn finish(&mut self, lease: RouteLease, verdict: Verdict, now: Tick) {
        // Charge the origin even if a worker from another topology returns it.
        lease.finish(verdict, now);
    }
}
