use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Barrier,
    thread,
};

use urproxy_contract::{Clock, ConnId, ConnSlot, ManualClock, Tick};
use urproxy_route::{
    AffinityV1, CircuitState, ConfigError, EndpointId, EndpointSpec, FailureClass, HealthSettings,
    ProbeCoordinator, ProbeResult, RoutePolicy, Routes, ScheduleOptions, Selection, Verdict,
};

fn options(algorithm: Selection) -> ScheduleOptions {
    ScheduleOptions {
        algorithm,
        virtual_nodes: 128,
        health: HealthSettings {
            interval_us: 16,
            timeout_us: 5,
            cooldown_us: 7,
            failures_to_open: 1,
            successes_to_close: 2,
            probe_slots: 1,
        },
    }
}

fn specs(names: &[&str], limit: usize) -> Vec<EndpointSpec> {
    names
        .iter()
        .enumerate()
        .map(|(idx, name)| EndpointSpec {
            name: (*name).to_owned(),
            address: SocketAddr::from(([127, 0, 0, 1], 9000 + idx as u16)),
            active_limit: limit,
        })
        .collect()
}

fn topology(algorithm: Selection, names: &[&str], limit: usize) -> (Routes, ProbeCoordinator) {
    Routes::new(specs(names, limit), options(algorithm), Tick::default()).unwrap()
}

fn client() -> (ConnId, IpAddr) {
    (
        ConnSlot::new(0).activate().unwrap(),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
    )
}

#[test]
fn rotation_starts_are_worker_local_and_idle_is_not_active() {
    let (routes, _) = topology(Selection::RoundRobin, &["east", "west", "north"], 3);
    let (mut a, mut b) = (routes.worker(0), routes.worker(1));
    let (client, ip) = client();
    for idx in 0..15 {
        let x = a.acquire(client, ip, Tick::default()).unwrap();
        let y = b.acquire(client, ip, Tick::default()).unwrap();
        assert_eq!(x.owner(), client);
        assert_eq!(x.identity().0.index(), idx % 3);
        assert_eq!(y.identity().0.index(), (idx + 1) % 3);
        let (id, epoch) = x.identity();
        let address = x.address();
        assert_eq!(address.port(), 9000 + id.index());
        a.finish(x, Verdict::Reusable, Tick::default());
        assert!(routes.permits_epoch(id, epoch));
        assert_eq!(routes.endpoint(id).unwrap().active, 0);
    }
}

#[test]
fn least_connections_observes_other_workers_and_rotates_ties() {
    let (routes, _) = topology(Selection::LeastConnections, &["a", "b", "c"], 3);
    let (mut a, mut b) = (routes.worker(0), routes.worker(0));
    let (owner, ip) = client();
    let x = a.acquire(owner, ip, Tick::default()).unwrap();
    let y = b.acquire(owner, ip, Tick::default()).unwrap();
    let z = b.acquire(owner, ip, Tick::default()).unwrap();
    assert_eq!(
        [
            x.identity().0.index(),
            y.identity().0.index(),
            z.identity().0.index()
        ],
        [0, 1, 2]
    );
    drop(y);
    let replacement = a.acquire(owner, ip, Tick::default()).unwrap();
    assert_eq!(replacement.identity().0.index(), 1);
    for n in [x, z, replacement] {
        a.finish(n, Verdict::ClientAborted, Tick::default());
    }
    assert_eq!(
        routes.endpoint(EndpointId::from_index(1)).unwrap().active,
        0
    );
}

#[test]
fn quota_is_instance_wide_and_returns_once_even_on_abandonment() {
    let (routes, _) = topology(Selection::LeastConnections, &["one"], 3);
    let meet = Barrier::new(17);
    let release = Barrier::new(17);
    thread::scope(|scope| {
        for i in 0..16 {
            let mut worker = routes.worker(i);
            let (meet, release) = (&meet, &release);
            scope.spawn(move || {
                let (owner, ip) = client();
                let result = worker.acquire(owner, ip, Tick::default());
                if let Err(e) = &result {
                    assert_eq!(*e, FailureClass::AtCapacity);
                }
                meet.wait();
                release.wait();
                drop(result);
            });
        }
        meet.wait();
        assert_eq!(
            routes.endpoint(EndpointId::from_index(0)).unwrap().active,
            3
        );
        release.wait();
    });
    assert_eq!(
        routes.endpoint(EndpointId::from_index(0)).unwrap().active,
        0
    );
}

#[test]
fn probes_do_not_borrow_user_credits_and_stale_success_cannot_reopen() {
    let mut time = ManualClock::default();
    let (routes, mut prober) = topology(Selection::RoundRobin, &["one"], 2);
    let mut worker = routes.worker(0);
    let (owner, ip) = client();
    time.advance(20).unwrap();
    let old = worker.acquire(owner, ip, time.now()).unwrap();
    let fault = worker.acquire(owner, ip, time.now()).unwrap();
    let (id, initial_epoch) = old.identity();
    let outstanding = prober.next_due(time.now()).unwrap();
    assert_eq!(outstanding.address(), old.address());
    assert_eq!(outstanding.epoch(), initial_epoch);
    assert!(prober.next_due(time.now()).is_none());
    assert_eq!(prober.active(), 1);
    fault.finish(Verdict::ConnectFailed, time.now());
    assert!(!routes.any_healthy());
    assert_eq!(
        worker.acquire(owner, ip, time.now()).err(),
        Some(FailureClass::NoHealthyNode)
    );
    assert!(!routes.permits_epoch(id, initial_epoch));
    assert!(
        prober
            .finish(outstanding, ProbeResult::Healthy, time.now())
            .is_ok()
    );
    assert_eq!(prober.active(), 0);
    time.advance(6).unwrap();
    assert!(prober.next_due(time.now()).is_none());
    time.advance(1).unwrap();
    let trial1 = prober.next_due(time.now()).unwrap();
    assert_eq!(
        routes.endpoint(id).unwrap().health.state,
        CircuitState::HalfOpen
    );
    assert!(prober.next_due(time.now()).is_none());
    assert!(
        prober
            .finish(trial1, ProbeResult::Healthy, time.now())
            .is_ok()
    );
    assert!(!routes.any_healthy());
    time.advance(20).unwrap();
    let trial2 = prober.next_due(time.now()).unwrap();
    assert!(
        prober
            .finish(trial2, ProbeResult::Healthy, time.now())
            .is_ok()
    );
    assert!(routes.any_healthy());
    assert!(!routes.permits_epoch(id, initial_epoch));
    old.finish(Verdict::TimedOut, time.now());
    let snapshot = routes.endpoint(id).unwrap();
    assert_eq!(snapshot.health.state, CircuitState::Closed);
    assert_eq!(snapshot.health.opened, 1);
    assert_eq!(snapshot.health.recovered, 1);
    assert_eq!(snapshot.health.half_open_probes, 2);
    assert_eq!(snapshot.health.last_recovery_us, Some(27));
    assert_eq!(snapshot.active, 0);
}

#[test]
fn probe_timeout_consumes_result_not_fd_and_rejects_foreign_coordinator() {
    let (routes, mut x) = topology(Selection::RoundRobin, &["a", "b"], 1);
    let (_, mut y) = topology(Selection::RoundRobin, &["a", "b"], 1);
    let mut time = ManualClock::default();
    time.advance(50).unwrap();
    let probe = x.next_due(time.now()).unwrap();
    let id = probe.endpoint();
    assert_eq!(probe.deadline().micros(), 55);
    let probe = y
        .finish(probe, ProbeResult::Healthy, time.now())
        .unwrap_err();
    assert_eq!(y.active(), 0);
    time.advance(5).unwrap();
    assert_eq!(x.expire_due(time.now()), 1);
    assert_eq!(x.expire_due(time.now()), 0);
    assert_eq!(x.active(), 1);
    assert!(x.next_due(time.now()).is_none());
    assert_eq!(
        routes.endpoint(id).unwrap().health.state,
        CircuitState::Open
    );
    assert!(x.finish(probe, ProbeResult::Healthy, time.now()).is_ok());
    let other = x.next_due(time.now()).unwrap();
    let other_id = other.endpoint();
    assert_ne!(other_id, id);
    time.advance(5).unwrap();
    assert!(x.finish(other, ProbeResult::Healthy, time.now()).is_ok());
    assert_eq!(
        routes.endpoint(other_id).unwrap().health.state,
        CircuitState::Open
    );
    assert!(!routes.any_healthy());
}

#[test]
fn qualifying_passive_failures_are_consecutive_and_neutral_events_stay_neutral() {
    let mut config = options(Selection::RoundRobin);
    config.health.failures_to_open = 2;
    let (routes, _) = Routes::new(specs(&["a"], 1), config, Tick::default()).unwrap();
    let mut worker = routes.worker(0);
    let (owner, ip) = client();
    for verdict in [
        Verdict::BadUpstream,
        Verdict::HealthyClosed,
        Verdict::ConnectFailed,
        Verdict::ClientAborted,
        Verdict::Unusable,
    ] {
        worker
            .acquire(owner, ip, Tick::default())
            .unwrap()
            .finish(verdict, Tick::default());
        assert!(routes.any_healthy());
    }
    worker
        .acquire(owner, ip, Tick::default())
        .unwrap()
        .finish(Verdict::TimedOut, Tick::default());
    assert!(!routes.any_healthy());
}

#[test]
fn capacity_and_pre_send_reselection_are_bounded_for_all_algorithms() {
    let (owner, ip) = client();
    for mode in [
        Selection::RoundRobin,
        Selection::LeastConnections,
        Selection::ConsistentHash,
    ] {
        let (routes, _) = topology(mode, &["a", "b"], 1);
        let mut worker = routes.worker(0);
        let first = worker.acquire(owner, ip, Tick::default()).unwrap();
        let id = first.identity().0;
        let second = worker.acquire(owner, ip, Tick::default()).unwrap();
        assert_ne!(id, second.identity().0);
        assert_eq!(
            worker.acquire(owner, ip, Tick::default()).err(),
            Some(FailureClass::AtCapacity)
        );
        drop(first);
        assert_eq!(
            worker.acquire_alternate(owner, ip, id).err(),
            Some(FailureClass::AtCapacity)
        );
        drop(second);
        assert_ne!(
            worker
                .acquire_alternate(owner, ip, id)
                .unwrap()
                .identity()
                .0,
            id
        );
    }
}

#[test]
fn v1_hash_golden_vectors_and_canonical_ip() {
    assert_eq!(
        AffinityV1::client("192.0.2.7".parse().unwrap()),
        0x4afb286195998bca
    );
    assert_eq!(
        AffinityV1::client("::ffff:192.0.2.7".parse().unwrap()),
        0x4afb286195998bca
    );
    assert_eq!(
        AffinityV1::client("2001:db8::1".parse().unwrap()),
        0xd789d7939fbb9b0c
    );
    let (routes, _) = topology(
        Selection::ConsistentHash,
        &["east", "west", "south", "north"],
        1,
    );
    let mut worker = routes.worker(0);
    let (owner, _) = client();
    for (key, expected) in [("192.0.2.7", 3), ("2001:db8::1", 1), ("203.0.113.11", 2)] {
        let lease = worker
            .acquire(owner, key.parse().unwrap(), Tick::default())
            .unwrap();
        assert_eq!(lease.identity().0.index(), expected);
    }
}

#[test]
fn ring_reconfiguration_moves_only_new_or_removed_owners() {
    let original = ["a", "b", "c", "d"];
    let added = ["d", "c", "e", "a", "b"];
    let reduced = ["c", "d", "b"];
    let (a, _) = topology(Selection::ConsistentHash, &original, 1);
    let (b, _) = topology(Selection::ConsistentHash, &added, 1);
    let (c, _) = topology(Selection::ConsistentHash, &reduced, 1);
    let (mut a, mut b) = (a.worker(0), b.worker(0));
    let mut c = c.worker(0);
    let (owner, _) = client();
    let mut loads = [0; 4];
    let mut moved = 0;
    let mut rng = 0x4213a791u32;
    for _ in 0..8192 {
        rng = rng.wrapping_mul(1664525).wrapping_add(1013904223);
        let key = IpAddr::V4(Ipv4Addr::from(rng));
        let before = a.acquire(owner, key, Tick::default()).unwrap().identity().0;
        loads[usize::from(before.index())] += 1;
        let before = original[usize::from(before.index())];
        let after = added[usize::from(
            b.acquire(owner, key, Tick::default())
                .unwrap()
                .identity()
                .0
                .index(),
        )];
        let fewer = reduced[usize::from(
            c.acquire(owner, key, Tick::default())
                .unwrap()
                .identity()
                .0
                .index(),
        )];
        if before != after {
            assert_eq!(after, "e");
            moved += 1;
        }
        if before != fewer {
            assert_eq!(before, "a");
        }
    }
    assert!((1000..2300).contains(&moved), "moved {moved}");
    for n in loads {
        assert!((1400..2600).contains(&n), "load {n}");
    }
}

#[test]
fn rejects_invalid_or_unbounded_topology_before_allocating_a_ring() {
    let mut config = options(Selection::ConsistentHash);
    assert!(matches!(
        Routes::new(vec![], config, Tick::default()),
        Err(ConfigError::NodeCount)
    ));
    assert!(matches!(
        Routes::new(specs(&["a", "a"], 1), config, Tick::default()),
        Err(ConfigError::DuplicateEndpoint)
    ));
    config.virtual_nodes = u32::MAX;
    assert!(matches!(
        Routes::new(specs(&["a", "b"], 1), config, Tick::default()),
        Err(ConfigError::RingSize)
    ));
    config = options(Selection::ConsistentHash);
    config.health.probe_slots = 0;
    assert!(matches!(
        Routes::new(specs(&["a"], 1), config, Tick::default()),
        Err(ConfigError::Health)
    ));
}

#[test]
fn active_and_passive_evidence_cannot_mask_each_other() {
    let (owner, ip) = client();
    for use_active in [true, false] {
        let mut config = options(Selection::LeastConnections);
        config.health.failures_to_open = 2;
        let (routes, mut coordinator) =
            Routes::new(specs(&["a"], 1), config, Tick::default()).unwrap();
        let mut worker = routes.worker(0);
        let mut time = ManualClock::default();
        for i in 0..2 {
            time.advance(20).unwrap();
            let probe = coordinator.next_due(time.now()).unwrap();
            if use_active {
                let normal = worker.acquire(owner, ip, time.now()).unwrap();
                assert!(!routes.any_available());
                assert!(routes.any_healthy());
                normal.finish(Verdict::Reusable, time.now());
                assert!(
                    coordinator
                        .finish(probe, ProbeResult::Unhealthy, time.now())
                        .is_ok()
                );
            } else {
                assert!(
                    coordinator
                        .finish(probe, ProbeResult::Healthy, time.now())
                        .is_ok()
                );
                worker
                    .acquire(owner, ip, time.now())
                    .unwrap()
                    .finish(Verdict::BadUpstream, time.now());
            }
            assert_eq!(routes.any_healthy(), i == 0);
        }
    }
}

#[test]
fn half_open_failure_restarts_cooldown_without_spending_user_capacity() {
    let mut time = ManualClock::default();
    let (routes, mut coordinator) = topology(Selection::ConsistentHash, &["a"], 1);
    let (owner, ip) = client();
    routes
        .worker(0)
        .acquire(owner, ip, time.now())
        .unwrap()
        .finish(Verdict::TimedOut, time.now());
    time.advance(7).unwrap();
    let probe = coordinator.next_due(time.now()).unwrap();
    let id = probe.endpoint();
    assert!(
        coordinator
            .finish(probe, ProbeResult::Unhealthy, time.now())
            .is_ok()
    );
    assert_eq!(
        routes.endpoint(id).unwrap().health.state,
        CircuitState::Open
    );
    assert!(coordinator.next_due(time.now()).is_none());
    time.advance(7).unwrap();
    let next = coordinator.next_due(time.now()).unwrap();
    assert_eq!(
        routes.endpoint(id).unwrap().health.state,
        CircuitState::HalfOpen
    );
    assert_eq!(routes.endpoint(id).unwrap().active, 0);
    assert!(
        coordinator
            .finish(next, ProbeResult::LocalAbort, time.now())
            .is_ok()
    );
    assert!(!routes.any_healthy());
}

#[test]
fn a_hot_key_falls_back_without_editing_ring_geometry() {
    let (routes, mut coordinator) = topology(Selection::ConsistentHash, &["a", "b", "c"], 1);
    let (owner, ip) = client();
    let mut worker = routes.worker(0);
    let primary = worker.acquire(owner, ip, Tick::default()).unwrap();
    let id = primary.identity().0;
    for _ in 0..100 {
        assert_ne!(
            worker
                .acquire(owner, ip, Tick::default())
                .unwrap()
                .identity()
                .0,
            id
        );
    }
    primary.finish(Verdict::TimedOut, Tick::default());
    for _ in 0..100 {
        assert_ne!(
            worker
                .acquire(owner, ip, Tick::default())
                .unwrap()
                .identity()
                .0,
            id
        );
    }
    for us in [20, 40, 60, 80] {
        let now = Tick::from_micros(us);
        while let Some(probe) = coordinator.next_due(now) {
            assert!(coordinator.finish(probe, ProbeResult::Healthy, now).is_ok());
        }
    }
    assert_eq!(
        worker
            .acquire(owner, ip, Tick::from_micros(80))
            .unwrap()
            .identity()
            .0,
        id
    );
}

#[test]
fn timer_advice_does_not_spin_on_exhausted_control_budget() {
    let (_, mut probes) = topology(Selection::RoundRobin, &["a", "b"], 1);
    let mut time = ManualClock::default();
    time.advance(20).unwrap();
    assert!(probes.next_wakeup().unwrap() <= time.now());
    let probe = probes.next_due(time.now()).unwrap();
    assert_eq!(probes.next_wakeup(), Some(probe.deadline()));
    time.advance(5).unwrap();
    probes.expire_due(time.now());
    assert!(probes.next_wakeup().is_none());
    assert!(
        probes
            .finish(probe, ProbeResult::Unhealthy, time.now())
            .is_ok()
    );
    assert!(probes.next_wakeup().unwrap() <= time.now());
}

#[test]
fn a_local_submission_failure_is_not_an_upstream_timeout() {
    let (routes, mut probes) = topology(Selection::RoundRobin, &["a"], 1);
    let probe = probes.next_due(Tick::from_micros(20)).unwrap();
    assert!(
        probes
            .finish(probe, ProbeResult::LocalAbort, Tick::from_micros(30))
            .is_ok()
    );
    assert!(routes.any_healthy());
}
