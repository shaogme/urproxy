use urproxy_http1::{
    Body, Decode, EMPTY_HEADER, HeadBudget, HeadBuffer, HeadDecoder, Http1, HttpProblem, Method,
    Peer, RewriteError, Start, WireHead,
};

const LIMITS: HeadBudget = HeadBudget {
    bytes: 1024,
    line_bytes: 200,
    fields: 32,
    body_bytes: 10,
};

fn reject_request(bytes: &[u8], budget: HeadBudget) -> HttpProblem {
    WireHead::request(bytes, &mut [EMPTY_HEADER; 32], budget).unwrap_err()
}

#[test]
fn every_head_split_produces_the_same_path_and_forwarding_bytes_but_never_copies_body() {
    let head = b"POST /a%2Fb?a=b+c HTTP/1.1\r\nX-Old: before\r\nHost: [2001:db8::1]:8080\r\nContent-Length: 0005\r\nconnection: close, x-old\r\nX-Forwarded-For: 10.0.0.1\r\nProxy-Authorization: secret\r\nVia: 1.0 edge\r\nX-Keep: ok\r\n\r\n";
    let message = [head.as_slice(), b"helloNEXT"].concat();
    let expected = b"POST /a%2Fb?a=b+c HTTP/1.1\r\nHost: [2001:db8::1]:8080\r\nContent-Length: 5\r\nVia: 1.0 edge\r\nX-Keep: ok\r\nVia: 1.1 urproxy\r\n\r\n";
    for split in 0..=message.len() {
        let mut storage = [0u8; 512];
        let mut fragments = HeadBuffer::new(&mut storage, LIMITS, Peer::Client);
        let a = fragments.push(&message[..split]).unwrap();
        assert_eq!(a.complete, split >= head.len());
        let b = fragments.push(&message[split..]).unwrap();
        assert!(b.complete);
        assert_eq!(a.consumed + b.consumed, head.len());
        let head_bytes = fragments.complete_head().unwrap();
        assert_eq!(head_bytes, head);
        let mut fields = [EMPTY_HEADER; 32];
        let parsed = WireHead::request(head_bytes, &mut fields, LIMITS)
            .unwrap()
            .unwrap();
        assert_eq!(
            parsed.start(),
            Start::Request {
                method: Method::Post,
                target: "/a%2Fb?a=b+c"
            }
        );
        assert_eq!(parsed.framing().body, Body::Fixed(5));
        assert!(parsed.framing().close_after_body);
        let mut output = [0; 512];
        assert_eq!(parsed.write_forward(&mut output, false).unwrap(), expected);
        assert_eq!(
            parsed.write_forward(&mut output[..expected.len() - 1], false),
            Err(RewriteError::InsufficientSpace)
        );
    }
}

#[test]
fn bytewise_fragmented_response_and_exact_boundary_respect_limits_and_leave_payload() {
    let head = b"HTTP/1.1 200 OK\r\nX: 1\r\n\r\n";
    let budget = HeadBudget {
        bytes: head.len(),
        line_bytes: 15,
        fields: 1,
        ..LIMITS
    };
    let mut storage = [0; 25];
    let mut collector = HeadBuffer::new(&mut storage, budget, Peer::Upstream);
    for (i, b) in head.iter().enumerate() {
        let step = collector.push(&[*b]).unwrap();
        assert_eq!(step.consumed, 1);
        assert_eq!(step.complete, i + 1 == head.len());
    }
    assert_eq!(collector.push(b"untouched").unwrap().consumed, 0);
    let mut fields = [EMPTY_HEADER; 1];
    let decoded = WireHead::response(
        Method::Get,
        collector.complete_head().unwrap(),
        &mut fields,
        budget,
    )
    .unwrap()
    .unwrap();
    assert_eq!(decoded.start(), Start::Response { status: 200 });
    assert_eq!(decoded.framing().body, Body::UntilClose);
    assert_eq!(
        decoded.write_forward(&mut [0; 128], false).unwrap(),
        b"HTTP/1.1 200 \r\nX: 1\r\nVia: 1.1 urproxy\r\nConnection: close\r\n\r\n"
    );
    for small in [
        HeadBudget {
            bytes: head.len() - 1,
            ..budget
        },
        HeadBudget {
            line_bytes: 14,
            ..budget
        },
        HeadBudget {
            fields: 0,
            ..budget
        },
    ] {
        assert_eq!(
            WireHead::response(Method::Get, head, &mut fields, small).unwrap_err(),
            HttpProblem::BadUpstream
        );
    }
}

#[test]
fn request_limits_count_head_only_and_failure_is_sticky() {
    let head = b"GET / HTTP/1.1\r\nHost: h\r\n\r\n";
    let budget = HeadBudget {
        bytes: head.len(),
        fields: 1,
        line_bytes: 14,
        ..LIMITS
    };
    let bytes = [head.as_slice(), &[0u8; 4096]].concat();
    let mut fields = [EMPTY_HEADER; 1];
    let Decode::Complete((method, parsed)) = Http1.request(&bytes, &mut fields, budget) else {
        panic!()
    };
    assert_eq!(method, Method::Get);
    assert_eq!(parsed.consumed, head.len());
    assert_eq!(parsed.fields_used, 1);
    for small in [
        HeadBudget {
            bytes: head.len() - 1,
            ..budget
        },
        HeadBudget {
            line_bytes: 13,
            ..budget
        },
        HeadBudget {
            fields: 0,
            ..budget
        },
    ] {
        assert_eq!(reject_request(head, small), HttpProblem::HeadTooLarge);
    }
    assert!(matches!(
        Http1.request(head, &mut [], budget),
        Decode::Rejected(HttpProblem::HeadTooLarge)
    ));
    let mut scratch = [0; 4];
    let mut buffer = HeadBuffer::new(&mut scratch, budget, Peer::Client);
    assert_eq!(buffer.push(head), Err(HttpProblem::HeadTooLarge));
    assert_eq!(buffer.push(b"\r\n"), Err(HttpProblem::HeadTooLarge));
    assert!(buffer.complete_head().is_none());
    assert!(matches!(
        Http1.request(&head[..head.len() - 1], &mut fields, budget),
        Decode::Incomplete
    ));
}

#[test]
fn strict_request_semantics_and_status_dictionary() {
    for (headers, expected) in [
        ("Host: a\r\n", 200),
        ("Host: [::1]:443\r\n", 200),
        ("Host: a.example.:80\r\n", 200),
        ("", 400),
        ("Host:\r\n", 400),
        ("Host: a\r\nHost: a\r\n", 400),
        ("Host: a,b\r\n", 400),
        ("Host: [::g]\r\n", 400),
        ("Host: a@b\r\n", 400),
        ("Host: a:65536\r\n", 400),
        ("Host: host\r\n Folding: x\r\n", 400),
        ("Host: a\r\nX : y\r\n", 400),
        ("Host: a\r\nContent-Length: +3\r\n", 400),
        ("Host: a\r\nContent-Length: 1, 1\r\n", 400),
        ("Host: a\r\nContent-Length: 0\r\ncontent-length: 0\r\n", 400),
        ("Host: a\r\nContent-Length: 18446744073709551616\r\n", 400),
        ("Host: a\r\nContent-Length: 11\r\n", 413),
        ("Host: a\r\nTransfer-Encoding: chunked\r\n", 501),
        ("Host: a\r\nTransfer-Encoding: chunked,\r\n", 400),
        (
            "Host: a\r\nTransfer-Encoding: custom; name=\"a,b\", chunked\r\n",
            501,
        ),
        (
            "Host: a\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: gzip\r\n",
            400,
        ),
        (
            "Host: a\r\nTransfer-Encoding: chunked\r\nContent-Length: 0\r\n",
            400,
        ),
        ("Host: a\r\nConnection: keep-alive, Host\r\n", 400),
        ("Host: a\r\nConnection: content-length\r\n", 400),
        ("Host: a\r\nConnection: bad option\r\n", 400),
        ("Host: a\r\nConnection: bad,\r\n", 400),
        ("Host: a\r\nConnection: Upgrade\r\nUpgrade: test\r\n", 501),
        ("Host: a\r\nExpect: 100-continue\r\n", 417),
    ] {
        let bytes = format!("GET / HTTP/1.1\r\n{headers}\r\n");
        let mut fields = [EMPTY_HEADER; 32];
        let res = WireHead::request(bytes.as_bytes(), &mut fields, LIMITS);
        assert_eq!(
            res.map_or_else(
                |e| e.status(),
                |r| {
                    assert!(r.is_some());
                    200
                }
            ),
            expected,
            "{headers:?}"
        );
    }
    for (line, code) in [
        ("GET / HTTP/1.0", 400),
        ("POST http://example/a HTTP/1.1", 400),
        ("GET /bad% HTTP/1.1", 400),
        ("GET /path#frag HTTP/1.1", 400),
        ("GET /a\\b HTTP/1.1", 400),
        ("OPTIONS * HTTP/1.1", 501),
        ("CONNECT h:443 HTTP/1.1", 501),
    ] {
        let message = format!("{line}\r\nHost: test\r\n\r\n");
        assert_eq!(reject_request(message.as_bytes(), LIMITS).status(), code);
    }
    for input in [
        &b"GET / HTTP/1.1\nHost: a\n\n"[..],
        b"\r\nGET / HTTP/1.1\r\nHost: a\r\n\r\n",
        b"GET / HTTP/1.1\rX",
        b"GET / HTTP/1.1\r\nHost: h\x00\r\n\r\n",
    ] {
        assert_eq!(reject_request(input, LIMITS).status(), 400);
    }
}

struct ResponseCase {
    method: Method,
    status: u16,
    headers: &'static str,
    framing: Option<Body>,
}

fn response_case(
    method: Method,
    status: u16,
    headers: &'static str,
    framing: Option<Body>,
) -> ResponseCase {
    ResponseCase {
        method,
        status,
        headers,
        framing,
    }
}

#[test]
fn response_framing_precedes_reading_and_never_trusts_unsupported_encoding() {
    for ResponseCase {
        method,
        status,
        headers,
        framing,
    } in [
        response_case(
            Method::Head,
            200,
            "Content-Length: 100000\r\n",
            Some(Body::None),
        ),
        response_case(
            Method::Get,
            304,
            "Content-Length: 100000\r\n",
            Some(Body::None),
        ),
        response_case(Method::Get, 204, "", Some(Body::None)),
        response_case(Method::Get, 204, "Content-Length: 0\r\n", None),
        response_case(
            Method::Get,
            200,
            "Content-Length: 0\r\n",
            Some(Body::Fixed(0)),
        ),
        response_case(
            Method::Get,
            200,
            "Content-Length: 3\r\n",
            Some(Body::Fixed(3)),
        ),
        response_case(Method::Get, 200, "", Some(Body::UntilClose)),
        response_case(
            Method::Get,
            205,
            "Content-Length: 0\r\n",
            Some(Body::Fixed(0)),
        ),
        response_case(Method::Head, 200, "Transfer-Encoding: chunked\r\n", None),
        response_case(Method::Get, 200, "Content-Length: 11\r\n", None),
        response_case(
            Method::Get,
            200,
            "Content-Length: 0\r\nContent-Length: 0\r\n",
            None,
        ),
        response_case(Method::Get, 200, "Connection: Content-Length\r\n", None),
        response_case(Method::Get, 100, "", None),
        response_case(Method::Get, 101, "", None),
        response_case(Method::Get, 600, "", None),
    ] {
        let bytes = format!("HTTP/1.1 {status} test\r\n{headers}\r\ntail");
        let mut fields = [EMPTY_HEADER; 32];
        match (
            Http1.response(method, bytes.as_bytes(), &mut fields, LIMITS),
            framing,
        ) {
            (Decode::Complete(h), Some(body)) => {
                assert_eq!(h.body, body);
                assert_eq!(&bytes.as_bytes()[h.consumed..], b"tail");
            }
            (Decode::Rejected(e), None) => assert_eq!(e, HttpProblem::BadUpstream),
            (obs, expected) => panic!("{obs:?}, expected {expected:?}"),
        }
    }
}
