use std::{
    net::SocketAddr,
    num::NonZeroU64,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use urproxy_contract::{ConnId, Tick};

use crate::{
    EndpointId, FailureClass, HealthEpoch, HealthSettings, HealthSnapshot, Verdict, health::Circuit,
};

pub struct EndpointSpec {
    pub name: String,
    pub address: SocketAddr,
    pub active_limit: usize,
}

pub(crate) struct Node {
    id: EndpointId,
    spec: EndpointSpec,
    active: AtomicUsize,
    gate: AtomicU64,
    passive_dirty: AtomicBool,
    health: Mutex<Circuit>,
}

#[derive(Clone, Copy, Debug)]
pub struct EndpointSnapshot {
    pub active: usize,
    pub limit: usize,
    pub health: HealthSnapshot,
}

/// Holds one cross-worker capacity credit, including while connecting. Dropping
/// an abandoned request releases the credit without inventing a health verdict.
#[must_use]
pub struct RouteLease {
    node: Arc<Node>,
    epoch: HealthEpoch,
    owner: ConnId,
}

impl Node {
    pub(crate) fn new(
        id: EndpointId,
        spec: EndpointSpec,
        settings: HealthSettings,
        now: Tick,
        seed: u64,
    ) -> Self {
        Self {
            id,
            spec,
            active: AtomicUsize::new(0),
            passive_dirty: AtomicBool::new(false),
            gate: AtomicU64::new(HealthEpoch::initial().value().get()),
            health: Mutex::new(Circuit::new(settings, now, seed)),
        }
    }

    pub(crate) fn open_epoch(&self) -> Option<HealthEpoch> {
        NonZeroU64::new(self.gate.load(Ordering::Acquire)).map(HealthEpoch::from_value)
    }

    pub(crate) fn load(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub(crate) fn due(&self) -> Option<Tick> {
        self.health
            .lock()
            .expect("circuit state poisoned")
            .next_due()
    }

    pub(crate) fn available(&self) -> bool {
        self.open_epoch().is_some() && self.load() < self.spec.active_limit
    }

    pub(crate) fn snapshot(&self) -> EndpointSnapshot {
        EndpointSnapshot {
            active: self.load(),
            limit: self.spec.active_limit,
            health: self
                .health
                .lock()
                .expect("circuit state poisoned")
                .snapshot(),
        }
    }

    pub(crate) fn take(self: &Arc<Self>, owner: ConnId) -> Result<RouteLease, FailureClass> {
        let epoch = self.open_epoch().ok_or(FailureClass::NoHealthyNode)?;
        self.active
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                if n < self.spec.active_limit {
                    Some(n + 1)
                } else {
                    None
                }
            })
            .map_err(|_| FailureClass::AtCapacity)?;
        let lease = RouteLease {
            node: Arc::clone(self),
            epoch,
            owner,
        };
        if self.open_epoch() == Some(epoch) {
            Ok(lease)
        } else {
            Err(FailureClass::NoHealthyNode)
        }
    }

    pub(crate) const fn address(&self) -> SocketAddr {
        self.spec.address
    }

    pub(crate) fn mutate<R>(&self, action: impl FnOnce(&mut Circuit) -> R) -> R {
        let mut state = self.health.lock().expect("circuit state poisoned");
        let previous = state.gate();
        let dirty = state.has_passive_failures();
        let result = action(&mut state);
        if dirty != state.has_passive_failures() {
            self.passive_dirty
                .store(state.has_passive_failures(), Ordering::Release);
        }
        if state.gate() != previous {
            self.gate.store(state.gate(), Ordering::Release);
        }
        result
    }
}

impl RouteLease {
    pub const fn owner(&self) -> ConnId {
        self.owner
    }

    pub fn identity(&self) -> (EndpointId, HealthEpoch) {
        (self.node.id, self.epoch)
    }

    pub fn address(&self) -> SocketAddr {
        self.node.address()
    }

    pub fn finish(self, verdict: Verdict, now: Tick) {
        let evidence = match verdict {
            Verdict::Reusable | Verdict::HealthyClosed => {
                self.node.passive_dirty.load(Ordering::Acquire)
            }
            other => other.upstream_fault(),
        };
        if evidence && self.node.open_epoch() == Some(self.epoch) {
            self.node.mutate(|s| s.passive(self.epoch, verdict, now));
        }
    }
}

impl Drop for RouteLease {
    fn drop(&mut self) {
        self.node.active.fetch_sub(1, Ordering::Relaxed);
    }
}
