use urproxy_route::{HealthEpoch, Verdict};

#[test]
fn a_client_disconnect_is_not_evidence_that_an_upstream_is_bad() {
    assert!(!Verdict::ClientAborted.upstream_fault());
    assert!(!Verdict::Unusable.upstream_fault());
    assert!(!Verdict::Reusable.upstream_fault());
    assert!(Verdict::BadUpstream.upstream_fault());
    assert!(Verdict::ConnectFailed.upstream_fault());
    assert!(Verdict::TimedOut.upstream_fault());
    let first = HealthEpoch::initial();
    assert!(first.successor().unwrap().value() > first.value());
}
