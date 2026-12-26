//! Bounded, fail-closed HTTP/1.1 framing for one sequential exchange at a time.
#![forbid(unsafe_code)]

mod body;
mod codec;
mod fields;
mod head;
mod profile;

pub use body::{BodyError, BodyReader, ExchangeEnd, FailureReply, Reuse};
pub use codec::{Http1, RewriteError, Start, WireHead};
pub use head::{Fragment, HeadBuffer, HeadScanner, Peer};
pub use httparse::{EMPTY_HEADER, Header};
pub use profile::{Body, Decode, HeadBudget, HeadDecoder, HttpProblem, Method, ParsedHead};
