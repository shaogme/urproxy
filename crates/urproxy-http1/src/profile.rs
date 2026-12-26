use httparse::Header;
use urproxy_contract::BufferLease;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Method {
    Get,
    Head,
    Post,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Body {
    None,
    Fixed(u64),
    UntilClose,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpProblem {
    BadRequest,
    RequestTimeout,
    BodyTooLarge,
    ExpectationFailed,
    HeadTooLarge,
    Unsupported,
    NoUpstream,
    BadUpstream,
    UpstreamTimeout,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeadBudget {
    pub bytes: usize,
    pub line_bytes: usize,
    pub fields: usize,
    pub body_bytes: u64,
}

#[derive(Debug)]
pub struct ParsedHead {
    pub consumed: usize,
    pub fields_used: usize,
    pub body: Body,
    pub close_after_body: bool,
}

#[derive(Debug)]
pub enum Decode<T> {
    Incomplete,
    Complete(T),
    Rejected(HttpProblem),
}

/// The caller supplies bounded contiguous head storage and field descriptors.
/// No reference into those spans survives the call. A body lease can be
/// forwarded directly; it is never implicitly taken by a partial head parse.
pub trait HeadDecoder {
    fn request<'a>(
        &mut self,
        input: &'a [u8],
        fields: &mut [Header<'a>],
        budget: HeadBudget,
    ) -> Decode<(Method, ParsedHead)>;

    fn response<'a>(
        &mut self,
        method: Method,
        input: &'a [u8],
        fields: &mut [Header<'a>],
        budget: HeadBudget,
    ) -> Decode<ParsedHead>;

    /// Return the prefix of this lease that belongs to the current body.
    /// Any remainder stays with the caller rather than becoming the next message.
    fn body_prefix(&self, remaining: Body, received: &BufferLease) -> usize;
}

impl Method {
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Post => "POST",
        }
    }
}

impl HttpProblem {
    /// Only applicable before a response has been committed downstream.
    pub const fn status(self) -> u16 {
        match self {
            Self::BadRequest => 400,
            Self::RequestTimeout => 408,
            Self::BodyTooLarge => 413,
            Self::ExpectationFailed => 417,
            Self::HeadTooLarge => 431,
            Self::Unsupported => 501,
            Self::NoUpstream => 503,
            Self::BadUpstream => 502,
            Self::UpstreamTimeout => 504,
        }
    }
}
