use urproxy_contract::Tick;
use urproxy_route::{EndpointId, HealthEpoch, Routes};

use super::PoolLimits;

pub(super) struct Idle<S> {
    pub(super) socket: S,
    pub(super) endpoint: EndpointId,
    pub(super) epoch: HealthEpoch,
    pub(super) born: Tick,
    pub(super) since: Tick,
    pub(super) served: u64,
}

struct Link<S> {
    idle: Idle<S>,
    prev: Option<usize>,
    next: Option<usize>,
    dense: usize,
}

#[derive(Clone, Copy, Default)]
struct Bucket {
    head: Option<usize>,
    len: usize,
}

/// O(U+N) preallocated metadata. An endpoint pop never scans unrelated endpoints.
/// Live positions are private book-keeping; they are not reused as connection IDs.
pub(super) struct IdleBank<S> {
    rows: Vec<Option<Link<S>>>,
    free: Vec<usize>,
    live: Vec<usize>,
    bins: Vec<Bucket>,
    hand: usize,
}

impl<S> IdleBank<S> {
    pub(super) fn new(upstream_slots: usize, nodes: usize) -> Self {
        Self {
            rows: (0..upstream_slots).map(|_| None).collect(),
            free: (0..upstream_slots).rev().collect(),
            live: Vec::with_capacity(upstream_slots),
            bins: vec![Bucket::default(); nodes],
            hand: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.live.len()
    }

    pub(super) fn count(&self, endpoint: EndpointId) -> usize {
        self.bins[usize::from(endpoint.index())].len
    }

    pub(super) fn fresh(idle: &Idle<S>, now: Tick, limits: PoolLimits, routes: &Routes) -> bool {
        now.micros().saturating_sub(idle.since.micros()) < limits.idle_us
            && now.micros().saturating_sub(idle.born.micros()) < limits.lifetime_us
            && routes.permits_epoch(idle.endpoint, idle.epoch)
    }

    pub(super) fn push(&mut self, idle: Idle<S>) {
        let id = self.free.pop().expect("active plus idle FD cap");
        let bin = &mut self.bins[usize::from(idle.endpoint.index())];
        let next = bin.head;
        if let Some(old) = next {
            self.rows[old].as_mut().expect("existing bucket head").prev = Some(id);
        }
        bin.head = Some(id);
        bin.len += 1;
        self.rows[id] = Some(Link {
            idle,
            prev: None,
            next,
            dense: self.live.len(),
        });
        self.live.push(id);
    }

    fn unlink(&mut self, id: usize) -> Idle<S> {
        let row = self.rows[id].take().expect("occupied idle slot");
        let bin = &mut self.bins[usize::from(row.idle.endpoint.index())];
        if let Some(left) = row.prev {
            self.rows[left].as_mut().expect("left neighbor").next = row.next;
        } else {
            bin.head = row.next;
        }
        if let Some(right) = row.next {
            self.rows[right].as_mut().expect("right neighbor").prev = row.prev;
        }
        bin.len -= 1;
        self.live.swap_remove(row.dense);
        if let Some(&moved) = self.live.get(row.dense) {
            self.rows[moved]
                .as_mut()
                .expect("remaining idle slot")
                .dense = row.dense;
        }
        self.free.push(id);
        row.idle
    }

    pub(super) fn pop(&mut self, endpoint: EndpointId) -> Option<Idle<S>> {
        let head = self.bins[usize::from(endpoint.index())].head?;
        Some(self.unlink(head))
    }

    pub(super) fn evict_one(&mut self) {
        if let Some(&id) = self.live.last() {
            drop(self.unlink(id));
        }
    }

    pub(super) fn clear(&mut self) {
        while !self.live.is_empty() {
            self.evict_one();
        }
    }

    pub(super) fn sweep(&mut self, now: Tick, limits: PoolLimits, routes: &Routes) {
        let budget = self.live.len().min(8);
        for _ in 0..budget {
            if self.live.is_empty() {
                break;
            }
            self.hand %= self.live.len();
            let id = self.live[self.hand];
            let held = &self.rows[id].as_ref().expect("live index").idle;
            if Self::fresh(held, now, limits, routes) {
                self.hand += 1;
            } else {
                drop(self.unlink(id));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Idle, IdleBank};
    use urproxy_contract::Tick;
    use urproxy_route::{EndpointId, HealthEpoch};

    #[test]
    fn interleaved_buckets_evict_and_reuse_slots_without_changing_other_heads() {
        let a = EndpointId::from_index(0);
        let b = EndpointId::from_index(1);
        let mut pool = IdleBank::new(3, 2);
        let entry = |socket, endpoint| Idle {
            socket,
            endpoint,
            epoch: HealthEpoch::initial(),
            born: Tick::default(),
            since: Tick::default(),
            served: 0,
        };
        pool.push(entry(5, a));
        pool.push(entry(7, b));
        pool.push(entry(6, a));
        assert_eq!(pool.count(a), 2);
        assert_eq!(pool.pop(b).unwrap().socket, 7);
        pool.push(entry(8, b));
        pool.evict_one();
        assert_eq!(pool.count(b), 0);
        assert_eq!(pool.pop(a).unwrap().socket, 6);
        assert_eq!(pool.pop(a).unwrap().socket, 5);
        assert_eq!(pool.len(), 0);
    }
}
