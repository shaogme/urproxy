use urproxy_contract::Tick;
use urproxy_metrics::{ExchangeSample, LATENCY_BUCKETS_US, OutcomeClass};

#[test]
fn exactly_one_bucket_including_edges_and_overflow() {
    let start = Tick::from_micros(15);
    for (i, &edge) in LATENCY_BUCKETS_US.iter().enumerate() {
        let at = Tick::from_micros(15 + edge);
        let beyond = Tick::from_micros(16 + edge);
        let sample = ExchangeSample::finish(OutcomeClass::Success, start, at).unwrap();
        assert!(sample.outcome().is_success());
        assert_eq!(sample.elapsed_us(), edge);
        assert_eq!(sample.bucket(), i);
        assert_eq!(
            ExchangeSample::finish(OutcomeClass::Success, start, beyond)
                .unwrap()
                .bucket(),
            i + 1
        );
    }
    assert!(ExchangeSample::finish(OutcomeClass::Cancelled, start, Tick::default()).is_none());
    assert!(!OutcomeClass::Truncated.is_success());
}
