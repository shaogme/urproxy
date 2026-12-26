//! Incremental wire-boundary scan, independent of HTTP grammar parsing.

use crate::{HeadBudget, HttpProblem};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Peer {
    Client,
    Upstream,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fragment {
    /// Only these bytes of this fragment belong to the head.
    pub consumed: usize,
    pub complete: bool,
}

#[derive(Debug, Default)]
pub struct HeadScanner {
    seen: usize,
    line: usize,
    start_done: bool,
    fields: usize,
    cr: bool,
    complete: bool,
}

/// Feed only *new* bytes. Neither the body nor bytes for another exchange
/// are copied. A rejected head is terminal. Drop and reborrow the scratch
/// only when the owner has finished with the preceding exchange.
#[derive(Debug)]
pub struct HeadBuffer<'a> {
    storage: &'a mut [u8],
    budget: HeadBudget,
    source: Peer,
    lines: HeadScanner,
    failed: Option<HttpProblem>,
}

impl Peer {
    pub(crate) const fn invalid(self) -> HttpProblem {
        match self {
            Self::Client => HttpProblem::BadRequest,
            Self::Upstream => HttpProblem::BadUpstream,
        }
    }

    pub(crate) const fn head_limit(self) -> HttpProblem {
        match self {
            Self::Client => HttpProblem::HeadTooLarge,
            Self::Upstream => HttpProblem::BadUpstream,
        }
    }
}

impl HeadScanner {
    pub fn scan(
        &mut self,
        input: &[u8],
        budget: HeadBudget,
        source: Peer,
    ) -> Result<Fragment, HttpProblem> {
        if self.complete {
            return Ok(Fragment {
                consumed: 0,
                complete: true,
            });
        }
        for (i, &b) in input.iter().enumerate() {
            if self.seen == budget.bytes {
                return Err(source.head_limit());
            }
            self.seen += 1;
            if self.cr {
                self.cr = false;
                if b != b'\n' {
                    return Err(source.invalid());
                }
                if self.line == 0 {
                    if !self.start_done {
                        return Err(source.invalid());
                    }
                    self.complete = true;
                    return Ok(Fragment {
                        consumed: i + 1,
                        complete: true,
                    });
                }
                self.start_done = true;
                self.line = 0;
                continue;
            }
            if b == b'\r' {
                self.cr = true;
                continue;
            }
            if (b < b' ' && b != b'\t') || b == 127 || (self.line == 0 && matches!(b, b' ' | b'\t'))
            {
                return Err(source.invalid());
            }
            if self.start_done && self.line == 0 {
                if self.fields == budget.fields {
                    return Err(source.head_limit());
                }
                self.fields += 1;
            }
            if self.line == budget.line_bytes {
                return Err(source.head_limit());
            }
            self.line += 1;
        }
        if self.seen == budget.bytes {
            return Err(source.head_limit());
        }
        Ok(Fragment {
            consumed: input.len(),
            complete: false,
        })
    }
}

impl<'a> HeadBuffer<'a> {
    pub fn new(storage: &'a mut [u8], budget: HeadBudget, source: Peer) -> Self {
        let budget = HeadBudget {
            bytes: budget.bytes.min(storage.len()),
            ..budget
        };
        Self {
            storage,
            budget,
            source,
            lines: HeadScanner::default(),
            failed: None,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Fragment, HttpProblem> {
        if let Some(reason) = self.failed {
            return Err(reason);
        }
        let before = self.lines.seen;
        match self.lines.scan(bytes, self.budget, self.source) {
            Err(reason) => {
                self.failed = Some(reason);
                Err(reason)
            }
            Ok(progress) => {
                self.storage[before..before + progress.consumed]
                    .copy_from_slice(&bytes[..progress.consumed]);
                Ok(progress)
            }
        }
    }

    pub fn complete_head(&self) -> Option<&[u8]> {
        (self.failed.is_none() && self.lines.complete).then(|| &self.storage[..self.lines.seen])
    }
}
