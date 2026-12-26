use std::{net::SocketAddr, sync::Arc};

use urproxy_contract::Tick;

use crate::{EndpointId, HealthEpoch, HealthSettings, node::Node};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProbeResult {
    Healthy,
    Unhealthy,
    LocalAbort,
}

/// Caller owns the terminal completion, not merely the request to cancel.
#[must_use]
pub struct Probe {
    origin: Arc<Node>,
    endpoint: EndpointId,
    epoch: HealthEpoch,
    deadline: Tick,
}

struct Flight {
    epoch: HealthEpoch,
    deadline: Tick,
    expired: bool,
}

/// One coordinator for the topology, with separate credits for probes; never
/// submit an active probe using a user lease or release an FD on timeout alone.
pub struct ProbeCoordinator {
    nodes: Arc<[Arc<Node>]>,
    flights: Vec<Option<Flight>>,
    settings: HealthSettings,
    active: usize,
    cursor: usize,
}

impl Probe {
    pub const fn endpoint(&self) -> EndpointId {
        self.endpoint
    }

    pub const fn epoch(&self) -> HealthEpoch {
        self.epoch
    }

    pub const fn deadline(&self) -> Tick {
        self.deadline
    }

    pub fn address(&self) -> SocketAddr {
        self.origin.address()
    }
}

impl ProbeCoordinator {
    pub(crate) fn new(nodes: Arc<[Arc<Node>]>, settings: HealthSettings) -> Self {
        Self {
            flights: (0..nodes.len()).map(|_| None).collect(),
            nodes,
            settings,
            active: 0,
            cursor: 0,
        }
    }

    pub const fn active(&self) -> usize {
        self.active
    }

    /// Earliest known timer; still process terminal I/O independently. A passive
    /// trip can change a node's due time, so resample on a health notification
    /// or at a bounded periodic tick (not on every data-plane request).
    pub fn next_wakeup(&self) -> Option<Tick> {
        self.flights
            .iter()
            .zip(self.nodes.iter())
            .filter_map(|(flight, node)| match flight {
                Some(f) if !f.expired => Some(f.deadline),
                None if self.active < self.settings.probe_slots => node.due(),
                _ => None,
            })
            .min()
    }

    /// A missed deadline counts once; the control credit remains charged until
    /// its terminal completion. The engine can cancel using the issued deadline.
    pub fn expire_due(&mut self, now: Tick) -> usize {
        let mut expired = 0;
        for (slot, node) in self.flights.iter_mut().zip(self.nodes.iter()) {
            if let Some(flight) = slot
                && !flight.expired
                && now >= flight.deadline
            {
                node.mutate(|s| s.probed(flight.epoch, Some(false), now));
                flight.expired = true;
                expired += 1;
            }
        }
        expired
    }

    /// Call after processing timer expirations. Issuing a permit commits one
    /// control credit; failure to submit must be returned as LocalAbort.
    pub fn next_due(&mut self, now: Tick) -> Option<Probe> {
        if self.active >= self.settings.probe_slots {
            return None;
        }
        let deadline = now.after(self.settings.timeout_us).ok()?.tick();
        let count = self.nodes.len();
        for offset in 0..count {
            let idx = (self.cursor + offset) % count;
            if self.flights[idx].is_some() {
                continue;
            }
            let node = &self.nodes[idx];
            if let Some(epoch) = node.mutate(|s| s.probe_due(now)) {
                self.flights[idx] = Some(Flight {
                    deadline,
                    epoch,
                    expired: false,
                });
                self.active += 1;
                self.cursor = (idx + 1) % count;
                return Some(Probe {
                    origin: Arc::clone(node),
                    endpoint: EndpointId::from_index(idx as u16),
                    epoch,
                    deadline,
                });
            }
        }
        None
    }

    /// Foreign tokens are returned unchanged. A late success cannot remove an
    /// isolation, including when the timeout tick hasn't run yet.
    pub fn finish(&mut self, probe: Probe, result: ProbeResult, now: Tick) -> Result<(), Probe> {
        let index = usize::from(probe.endpoint.index());
        if self
            .nodes
            .get(index)
            .is_none_or(|node| !Arc::ptr_eq(node, &probe.origin))
        {
            return Err(probe);
        }
        let flight = self.flights[index]
            .take()
            .expect("one non-cloneable token per flight");
        self.active -= 1;
        if !flight.expired {
            let healthy = match result {
                ProbeResult::LocalAbort => None,
                ProbeResult::Healthy => Some(now < flight.deadline),
                ProbeResult::Unhealthy => Some(false),
            };
            probe
                .origin
                .mutate(|s| s.probed(flight.epoch, healthy, now));
        }
        Ok(())
    }
}
