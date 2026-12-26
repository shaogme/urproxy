use urproxy_http1::{HttpProblem, Method};

#[test]
fn client_upstream_and_unavailable_errors_are_not_interchangeable() {
    assert_eq!(
        [Method::Get, Method::Head, Method::Post].map(Method::wire_name),
        ["GET", "HEAD", "POST"]
    );
    for (cause, status) in [
        (HttpProblem::BadRequest, 400),
        (HttpProblem::RequestTimeout, 408),
        (HttpProblem::BodyTooLarge, 413),
        (HttpProblem::ExpectationFailed, 417),
        (HttpProblem::HeadTooLarge, 431),
        (HttpProblem::Unsupported, 501),
        (HttpProblem::BadUpstream, 502),
        (HttpProblem::NoUpstream, 503),
        (HttpProblem::UpstreamTimeout, 504),
    ] {
        assert_eq!(cause.status(), status);
    }
}
