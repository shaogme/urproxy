//! Grammar boundary only. No wire parser or forwarding code is implemented in phase zero.
#![forbid(unsafe_code)]

mod profile;

pub use profile::{Body, Decode, HeadBudget, HeadDecoder, HttpProblem, Method, ParsedHead};
