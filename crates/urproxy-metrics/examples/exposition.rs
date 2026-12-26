use std::num::NonZeroUsize;

use urproxy_contract::Tick;
use urproxy_metrics::{ExchangeSample, Metrics, Observation, OutcomeClass};

fn main() {
    let (metrics, mut workers) = Metrics::new(NonZeroUsize::MIN);
    let sample = ExchangeSample::finish(
        OutcomeClass::Success,
        Tick::default(),
        Tick::from_micros(123),
    )
    .unwrap();
    workers[0].finished(sample);
    workers[0].readiness(true);
    let mut output = String::new();
    metrics.write_prometheus(true, &mut output).unwrap();
    print!("{output}");
}
