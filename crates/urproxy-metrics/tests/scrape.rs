use std::{num::NonZeroUsize, thread};

use urproxy_contract::Tick;
use urproxy_metrics::{ExchangeSample, Metrics, Observation, OutcomeClass, WaitCause};

fn scrape(metrics: &Metrics, admitting: bool) -> String {
    let mut out = String::new();
    metrics.write_prometheus(admitting, &mut out).unwrap();
    out
}

fn sample(outcome: OutcomeClass, us: u64) -> ExchangeSample {
    ExchangeSample::finish(outcome, Tick::default(), Tick::from_micros(us)).unwrap()
}

#[test]
fn exact_dictionary_and_all_worker_rollup() {
    let (metrics, mut workers) = Metrics::new(NonZeroUsize::new(2).unwrap());
    assert!(!metrics.ready(true));
    for worker in &mut workers {
        worker.finished(sample(OutcomeClass::Success, 50));
        worker.finished(sample(OutcomeClass::Success, 5_000_001));
        worker.finished(sample(OutcomeClass::Truncated, 123));
        worker.client_opened();
        worker.pool_hit();
        worker.short_write();
        worker.submitted(0);
        worker.submitted(3);
        worker.buffer_starved(WaitCause::Credit);
        worker.buffer_starved(WaitCause::KernelEnobufs);
        worker.upstream_connect_started();
        worker.active_upstreams(2);
        worker.queue_depth(3);
        worker.readiness(true);
    }
    assert!(metrics.ready(true));
    let out = scrape(&metrics, true);
    let families: Vec<_> = out
        .lines()
        .filter_map(|line| line.strip_prefix("# TYPE "))
        .map(|line| line.split_once(' ').unwrap().0)
        .collect();
    let contract = include_str!("../../../contracts/metrics.toml");
    let names: Vec<_> = contract
        .lines()
        .filter_map(|s| s.strip_prefix("name = \""))
        .map(|s| s.trim_end_matches('"'))
        .collect();
    assert_eq!(names.len(), families.len());
    assert!(names.iter().all(|name| families.contains(name)));
    for expected in [
        "urproxy_requests_total{outcome=\"success\"} 4",
        "urproxy_requests_total{outcome=\"truncated\"} 2",
        "urproxy_request_duration_seconds_count 4",
        "urproxy_request_duration_seconds_sum 10.000102",
        "urproxy_request_duration_seconds_bucket{le=\"0.000050\"} 2",
        "urproxy_request_duration_seconds_bucket{le=\"+Inf\"} 4",
        "urproxy_active_connections 2",
        "urproxy_active_upstreams 4",
        "urproxy_pool_hits_total 2",
        "urproxy_submission_batches_total 2",
        "urproxy_operations_submitted_total 6",
        "urproxy_short_writes_total 2",
        "urproxy_upstream_connects_total 2",
        "urproxy_queue_depth 6",
        "urproxy_backend_readiness 1",
        "urproxy_buffer_waits_total{cause=\"credit\"} 2",
        "urproxy_buffer_waits_total{cause=\"kernel_enobufs\"} 2",
    ] {
        assert!(
            out.lines().any(|line| line == expected),
            "missing {expected}"
        );
    }
    for worker in &mut workers {
        worker.client_closed();
    }
    assert!(scrape(&metrics, false).contains("urproxy_backend_readiness 0\n"));
    drop(workers.pop());
    assert!(!metrics.ready(true));
    assert!(scrape(&metrics, true).contains("urproxy_backend_readiness 0\n"));
    assert!(scrape(&metrics, true).contains("urproxy_active_connections 0\n"));
}

#[test]
fn changing_counters_do_not_split_histogram_count_from_inf() {
    let (metrics, writers) = Metrics::new(NonZeroUsize::new(2).unwrap());
    thread::scope(|scope| {
        for mut writer in writers {
            scope.spawn(move || {
                for i in 0..20_000 {
                    writer.finished(sample(OutcomeClass::Success, i * 600));
                }
            });
        }
        for _ in 0..100 {
            let out = scrape(&metrics, true);
            let mut histogram = out
                .lines()
                .filter(|s| s.starts_with("urproxy_request_duration_seconds_bucket"))
                .map(|s| s.rsplit_once(' ').unwrap().1.parse::<u64>().unwrap());
            let last = histogram.next().unwrap();
            let total = histogram.fold(last, |previous, this| {
                assert!(this >= previous);
                this
            });
            assert!(out.contains(&format!("urproxy_request_duration_seconds_count {total}\n")));
        }
    });
    assert!(scrape(&metrics, true).contains("urproxy_request_duration_seconds_count 40000\n"));
}
