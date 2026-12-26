use urproxy_contract::BufferLease;
use urproxy_http1::{
    Body, BodyError, BodyReader, Decode, EMPTY_HEADER, ExchangeEnd, FailureReply, HeadBudget,
    HeadDecoder, Http1, HttpProblem, Method, Peer, Reuse, WireHead,
};

const LIMITS: HeadBudget = HeadBudget {
    bytes: 256,
    line_bytes: 100,
    fields: 12,
    body_bytes: 128,
};

fn delivered() -> ExchangeEnd {
    ExchangeEnd {
        request_read: true,
        request_sent: true,
        response_read: true,
        response_sent: true,
        early_final: false,
        unexpected_upstream_bytes: false,
        aborted: false,
    }
}

#[test]
fn fixed_requests_are_sequential_and_partial_sends_keep_original_resource() {
    let message = b"POST /one HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhelloGET /two HTTP/1.1\r\nHost: h\r\n\r\n";
    let mut fields = [EMPTY_HEADER; 12];
    let first = WireHead::request(message, &mut fields, LIMITS)
        .unwrap()
        .unwrap();
    let offset = first.framing().consumed;
    let mut upload =
        BodyReader::new(first.framing().body, LIMITS.body_bytes, Peer::Client).unwrap();
    assert!(!upload.finished());
    let prefix = upload.take(&message[offset..]).unwrap();
    assert_eq!(prefix, b"hello");
    assert_eq!(prefix.as_ptr(), message[offset..].as_ptr());
    assert!(upload.finished());
    let deferred = &message[offset + prefix.len()..];
    // The lease remains owned until the last successful send; a short write
    // is not a second read or permission to advance the exchange ordinal.
    let mut lease = BufferLease::new(3, prefix.to_vec().into_boxed_slice()).unwrap();
    lease.set_received(prefix.len()).unwrap();
    assert_eq!(Http1.body_prefix(Body::Fixed(3), &lease), 3);
    lease.consume_sent(2).unwrap();
    assert_eq!(lease.readable(), b"llo");
    assert!(
        !Reuse::decide(
            false,
            false,
            Body::Fixed(1),
            ExchangeEnd {
                response_sent: false,
                ..delivered()
            }
        )
        .client()
    );
    lease.consume_sent(3).unwrap();
    let mut replies = Vec::new();
    for (index, line) in b"12".iter().copied().enumerate() {
        if index == 1 {
            let Decode::Complete((Method::Get, head)) =
                Http1.request(deferred, &mut fields, LIMITS)
            else {
                panic!()
            };
            assert_eq!(head.body, Body::None);
            assert_eq!(head.consumed, deferred.len());
        }
        let mut response = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n".to_vec();
        response.push(line);
        let Decode::Complete(head) =
            Http1.response(Method::Get, &response, &mut [EMPTY_HEADER; 12], LIMITS)
        else {
            panic!()
        };
        let mut payload = BodyReader::new(head.body, LIMITS.body_bytes, Peer::Upstream).unwrap();
        replies.extend_from_slice(payload.take(&response[head.consumed..]).unwrap());
        assert!(payload.finished());
        assert!(Reuse::decide(false, false, head.body, delivered()).upstream());
    }
    assert_eq!(replies, b"12");
}

#[test]
fn body_truncation_close_delimiting_and_over_limit_are_terminal() {
    let mut fixed = BodyReader::new(Body::Fixed(5), 5, Peer::Upstream).unwrap();
    assert_eq!(fixed.take(b"abc").unwrap(), b"abc");
    assert!(fixed.take(b"").unwrap().is_empty());
    assert_eq!(fixed.eof(), Err(BodyError::PrematureEof));
    assert_eq!(fixed.take(b"de"), Err(BodyError::PrematureEof));
    assert!(!fixed.finished());

    let mut open = BodyReader::new(Body::UntilClose, 5, Peer::Upstream).unwrap();
    for chunk in [b"ab".as_slice(), b"cde"] {
        assert_eq!(open.take(chunk).unwrap(), chunk);
    }
    assert!(!open.finished());
    assert_eq!(open.take(b"f"), Err(BodyError::Limit));
    assert_eq!(open.eof(), Err(BodyError::Limit));

    let mut open = BodyReader::new(Body::UntilClose, 5, Peer::Upstream).unwrap();
    assert_eq!(open.take(b"12345").unwrap(), b"12345");
    assert!(open.eof().is_ok());
    assert!(open.finished());
    assert!(BodyReader::new(Body::UntilClose, 5, Peer::Client).is_err());
    assert!(BodyReader::new(Body::Fixed(6), 5, Peer::Upstream).is_err());
    assert_eq!(
        FailureReply::for_problem(HttpProblem::BadUpstream, true),
        FailureReply::CloseOnly
    );
    assert_eq!(
        FailureReply::for_problem(HttpProblem::BadUpstream, false),
        FailureReply::RespondAndClose(502)
    );
}

#[test]
fn independent_keep_alive_requires_clean_message_and_final_writes() {
    let framed = Body::Fixed(3);
    let one = Reuse::decide(true, false, framed, delivered());
    assert!(!one.client() && one.upstream());
    let one = Reuse::decide(false, true, framed, delivered());
    assert!(one.client() && !one.upstream());
    let one = Reuse::decide(
        false,
        false,
        framed,
        ExchangeEnd {
            unexpected_upstream_bytes: true,
            ..delivered()
        },
    );
    assert!(one.client() && !one.upstream());
    let early = ExchangeEnd {
        early_final: true,
        request_sent: false,
        ..delivered()
    };
    let one = Reuse::decide(false, false, framed, early);
    assert!(one.client() && !one.upstream());
    let both = Reuse::decide(
        false,
        false,
        framed,
        ExchangeEnd {
            request_read: false,
            ..early
        },
    );
    assert!(!both.client() && !both.upstream());
    for both in [
        Reuse::decide(false, false, Body::UntilClose, delivered()),
        Reuse::decide(
            false,
            false,
            framed,
            ExchangeEnd {
                aborted: true,
                ..delivered()
            },
        ),
        Reuse::decide(
            false,
            false,
            framed,
            ExchangeEnd {
                response_read: false,
                ..delivered()
            },
        ),
    ] {
        assert!(!both.client() && !both.upstream());
    }
}

#[test]
fn nominations_apply_across_repeated_fields_and_are_bounded() {
    let extra = "Connection: X-Hide\r\nConnection: y-HIDE, close\r\nY-Hide: 2\r\nX-Hide: 1\r\nKeep-Alive: 5\r\nTE: trailers\r\nTrailer: X\r\nForwarded: for=test\r\n";
    let input = format!("GET / HTTP/1.1\r\nHost: example\r\n{extra}\r\n");
    let mut fields = [EMPTY_HEADER; 12];
    let head = WireHead::request(input.as_bytes(), &mut fields, LIMITS)
        .unwrap()
        .unwrap();
    assert_eq!(
        head.write_forward(&mut [0; 128], true).unwrap(),
        b"GET / HTTP/1.1\r\nHost: example\r\nVia: 1.1 urproxy\r\nConnection: close\r\n\r\n"
    );
    let more = format!(
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: {}x\r\n\r\n",
        "x,".repeat(16)
    );
    assert_eq!(
        WireHead::request(more.as_bytes(), &mut fields, LIMITS).unwrap_err(),
        HttpProblem::HeadTooLarge
    );
}
