use std::io::{self, Write};

use httparse::{Error, Header, Request, Response, Result as ParseResult, Status};
use urproxy_contract::BufferLease;

use crate::{
    Body, Decode, HeadBudget, HeadDecoder, HttpProblem, Method, ParsedHead, Peer, fields::Rules,
    head::HeadScanner,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Start<'a> {
    Request { method: Method, target: &'a str },
    Response { status: u16 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RewriteError {
    InsufficientSpace,
}

/// A validated view. Only the fields actually parsed by httparse are exposed
/// to the writer; spare descriptors in the caller's storage are not fields.
#[derive(Debug)]
pub struct WireHead<'a, 'h> {
    start: Start<'a>,
    rules: Rules<'a>,
    fields: &'h [Header<'a>],
    framing: ParsedHead,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Http1;

fn target_valid(target: &str) -> bool {
    let mut bytes = target.bytes();
    if bytes.next() != Some(b'/') {
        return false;
    }
    while let Some(b) = bytes.next() {
        if b == b'%' {
            if !bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
                || !bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
            {
                return false;
            }
        } else if !b.is_ascii_alphanumeric() && !b"-._~!$&'()*+,;=:@/?".contains(&b) {
            return false;
        }
    }
    true
}

fn boundary(input: &[u8], budget: HeadBudget, peer: Peer) -> Result<Option<&[u8]>, HttpProblem> {
    let scan = HeadScanner::default().scan(input, budget, peer)?;
    Ok(scan.complete.then(|| &input[..scan.consumed]))
}

fn exact_parse(result: ParseResult<usize>, len: usize, peer: Peer) -> Result<(), HttpProblem> {
    match result {
        Ok(Status::Complete(n)) if n == len => Ok(()),
        Err(Error::TooManyHeaders) => Err(peer.head_limit()),
        _ => Err(peer.invalid()),
    }
}

impl<'a, 'h> WireHead<'a, 'h> {
    pub fn request(
        input: &'a [u8],
        fields: &'h mut [Header<'a>],
        budget: HeadBudget,
    ) -> Result<Option<Self>, HttpProblem> {
        let Some(head) = boundary(input, budget, Peer::Client)? else {
            return Ok(None);
        };
        let mut request = Request::new(fields);
        exact_parse(request.parse(head), head.len(), Peer::Client)?;
        let target = request.path.ok_or(HttpProblem::BadRequest)?;
        if request.version != Some(1) {
            return Err(HttpProblem::BadRequest);
        }
        let rules = Rules::check(request.headers, Peer::Client)?;
        let method = match request.method {
            Some("GET") => Method::Get,
            Some("HEAD") => Method::Head,
            Some("POST") => Method::Post,
            _ => return Err(HttpProblem::Unsupported),
        };
        if !target_valid(target) {
            return Err(HttpProblem::BadRequest);
        }
        if rules.length().is_some_and(|n| n > budget.body_bytes) {
            return Err(HttpProblem::BodyTooLarge);
        }
        let framing = ParsedHead {
            consumed: head.len(),
            fields_used: request.headers.len(),
            body: rules.length().map_or(Body::None, Body::Fixed),
            close_after_body: rules.close(),
        };
        Ok(Some(Self {
            start: Start::Request { method, target },
            rules,
            fields: request.headers,
            framing,
        }))
    }

    pub fn response(
        method: Method,
        input: &'a [u8],
        fields: &'h mut [Header<'a>],
        budget: HeadBudget,
    ) -> Result<Option<Self>, HttpProblem> {
        let Some(head) = boundary(input, budget, Peer::Upstream)? else {
            return Ok(None);
        };
        let mut response = Response::new(fields);
        exact_parse(response.parse(head), head.len(), Peer::Upstream)?;
        let status = response.code.ok_or(HttpProblem::BadUpstream)?;
        // Require the SP preceding even an empty reason-phrase.
        if response.version != Some(1)
            || !(200..=599).contains(&status)
            || head.get(12) != Some(&b' ')
        {
            return Err(HttpProblem::BadUpstream);
        }
        let rules = Rules::check(response.headers, Peer::Upstream)?;
        if status == 204 && rules.length().is_some() {
            return Err(HttpProblem::BadUpstream);
        }
        let body = if method == Method::Head || matches!(status, 204 | 304) {
            Body::None
        } else if let Some(n) = rules.length() {
            if n > budget.body_bytes || (status == 205 && n != 0) {
                return Err(HttpProblem::BadUpstream);
            }
            Body::Fixed(n)
        } else if status == 205 {
            // Strict subset: do not start a potentially nonempty stream for 205.
            return Err(HttpProblem::BadUpstream);
        } else {
            Body::UntilClose
        };
        let framing = ParsedHead {
            consumed: head.len(),
            fields_used: response.headers.len(),
            body,
            close_after_body: rules.close() || body == Body::UntilClose,
        };
        Ok(Some(Self {
            start: Start::Response { status },
            rules,
            fields: response.headers,
            framing,
        }))
    }

    pub const fn start(&self) -> Start<'a> {
        self.start
    }

    pub const fn framing(&self) -> &ParsedHead {
        &self.framing
    }

    /// Write only to staging storage. An error may modify the scratch but does
    /// not produce any sendable slice. Close on the *outbound* hop is independent
    /// of Connection on the inbound hop, except for close-delimited forwarding.
    pub fn write_forward<'o>(
        &self,
        output: &'o mut [u8],
        close_outbound: bool,
    ) -> Result<&'o [u8], RewriteError> {
        let total = output.len();
        let mut dst = &mut output[..];
        self.emit(&mut dst, close_outbound)
            .map_err(|_| RewriteError::InsufficientSpace)?;
        let used = total - dst.len();
        Ok(&output[..used])
    }

    fn emit(&self, dst: &mut &mut [u8], close: bool) -> io::Result<()> {
        match self.start {
            Start::Request { method, target } => {
                write!(dst, "{} {} HTTP/1.1\r\n", method.wire_name(), target)?
            }
            Start::Response { status } => write!(dst, "HTTP/1.1 {status} \r\n")?,
        }
        if let Some(host) = self.rules.host() {
            dst.write_all(b"Host: ")?;
            dst.write_all(host)?;
            dst.write_all(b"\r\n")?;
        }
        if let Some(n) = self.rules.length() {
            write!(dst, "Content-Length: {n}\r\n")?;
        }
        for header in self.fields {
            if self.rules.strip(header.name.as_bytes()) {
                continue;
            }
            dst.write_all(header.name.as_bytes())?;
            dst.write_all(b": ")?;
            dst.write_all(header.value)?;
            dst.write_all(b"\r\n")?;
        }
        dst.write_all(b"Via: 1.1 urproxy\r\n")?;
        if close || self.framing.body == Body::UntilClose {
            dst.write_all(b"Connection: close\r\n")?;
        }
        dst.write_all(b"\r\n")
    }
}

impl HeadDecoder for Http1 {
    fn request<'a>(
        &mut self,
        input: &'a [u8],
        fields: &mut [Header<'a>],
        budget: HeadBudget,
    ) -> Decode<(Method, ParsedHead)> {
        match WireHead::request(input, fields, budget) {
            Ok(Some(head)) => match head.start {
                Start::Request { method, .. } => Decode::Complete((method, head.framing)),
                Start::Response { .. } => Decode::Rejected(HttpProblem::BadRequest),
            },
            Ok(None) => Decode::Incomplete,
            Err(e) => Decode::Rejected(e),
        }
    }

    fn response<'a>(
        &mut self,
        method: Method,
        input: &'a [u8],
        fields: &mut [Header<'a>],
        budget: HeadBudget,
    ) -> Decode<ParsedHead> {
        match WireHead::response(method, input, fields, budget) {
            Ok(Some(head)) => Decode::Complete(head.framing),
            Ok(None) => Decode::Incomplete,
            Err(e) => Decode::Rejected(e),
        }
    }

    fn body_prefix(&self, remaining: Body, received: &BufferLease) -> usize {
        let available = received.readable().len();
        match remaining {
            Body::None => 0,
            Body::Fixed(n) => available.min(usize::try_from(n).unwrap_or(usize::MAX)),
            Body::UntilClose => available,
        }
    }
}
