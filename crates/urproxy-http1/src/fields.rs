//! Checked framing and hop semantics shared by the two message directions.

use std::{net::Ipv6Addr, str};

use httparse::Header;

use crate::{HttpProblem, Peer};

const MAX_OPTIONS: usize = 16;

#[derive(Debug, Default)]
pub(crate) struct Rules<'a> {
    host: Option<&'a [u8]>,
    length: Option<u64>,
    options: [Option<&'a [u8]>; MAX_OPTIONS],
    count: usize,
    close: bool,
}

fn is_token(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

fn trim_ows(input: &[u8]) -> &[u8] {
    let end = input
        .iter()
        .position(|b| !matches!(b, b' ' | b'\t'))
        .unwrap_or(input.len());
    &input[end..]
}

fn pop_token(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let n = input
        .iter()
        .position(|&b| !is_token(b))
        .unwrap_or(input.len());
    (n != 0).then(|| input.split_at(n))
}

fn parameter_value(input: &[u8]) -> Option<&[u8]> {
    let Some(mut tail) = input.strip_prefix(b"\"") else {
        return pop_token(input).map(|(_, tail)| tail);
    };
    while let Some((&b, next)) = tail.split_first() {
        match b {
            b'"' => return Some(next),
            b'\\' => {
                tail = next.get(1..)?;
            }
            _ => tail = next,
        }
    }
    None
}

// We do not decode transfer codings. Still distinguish syntactically valid
// but unsupported codings from malformed client framing, before forwarding.
fn transfer_codings(mut input: &[u8], final_chunked: &mut bool) -> Option<()> {
    loop {
        if *final_chunked {
            return None;
        }
        let (name, tail) = pop_token(trim_ows(input))?;
        *final_chunked = name.eq_ignore_ascii_case(b"chunked");
        input = trim_ows(tail);
        while let Some(tail) = input.strip_prefix(b";") {
            if *final_chunked {
                return None;
            }
            let (_, tail) = pop_token(trim_ows(tail))?;
            let tail = trim_ows(tail).strip_prefix(b"=")?;
            input = trim_ows(parameter_value(trim_ows(tail))?);
        }
        if input.is_empty() {
            return Some(());
        }
        input = input.strip_prefix(b",")?;
    }
}

fn authority(raw: &[u8]) -> bool {
    let Ok(value) = str::from_utf8(raw) else {
        return false;
    };
    let suffix = if let Some(rest) = value.strip_prefix('[') {
        let Some((addr, suffix)) = rest.split_once(']') else {
            return false;
        };
        if addr.parse::<Ipv6Addr>().is_err() {
            return false;
        }
        suffix
    } else {
        let at = value.find(':').unwrap_or(value.len());
        let name = value[..at].strip_suffix('.').unwrap_or(&value[..at]);
        if name.len() > 253
            || !name.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return false;
        }
        &value[at..]
    };
    suffix.is_empty()
        || suffix.strip_prefix(':').is_some_and(|p| {
            !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok()
        })
}

fn decimal(value: &[u8]) -> Option<u64> {
    if value.is_empty() {
        return None;
    }
    value.iter().try_fold(0u64, |n, &b| {
        if !b.is_ascii_digit() {
            return None;
        }
        n.checked_mul(10)?.checked_add(u64::from(b - b'0'))
    })
}

fn key(field: &[u8], choices: &[&[u8]]) -> bool {
    choices
        .iter()
        .any(|other| field.eq_ignore_ascii_case(other))
}

impl<'a> Rules<'a> {
    pub(crate) fn check(fields: &[Header<'a>], peer: Peer) -> Result<Self, HttpProblem> {
        let mut rule = Self::default();
        let mut te = false;
        let mut final_chunked = false;
        let mut expect = false;
        for h in fields {
            let name = h.name.as_bytes();
            if name.eq_ignore_ascii_case(b"Content-Length") {
                if rule.length.is_some() {
                    return Err(peer.invalid());
                }
                rule.length = Some(decimal(h.value).ok_or(peer.invalid())?);
            } else if name.eq_ignore_ascii_case(b"Transfer-Encoding") {
                transfer_codings(h.value, &mut final_chunked).ok_or(peer.invalid())?;
                te = true;
            } else if name.eq_ignore_ascii_case(b"Connection") {
                rule.add_options(h.value, peer)?;
            } else if peer == Peer::Client && name.eq_ignore_ascii_case(b"Host") {
                if rule.host.replace(h.value).is_some() || !authority(h.value) {
                    return Err(peer.invalid());
                }
            } else if peer == Peer::Client && name.eq_ignore_ascii_case(b"Expect") {
                expect = true;
            }
        }
        if (te && rule.length.is_some()) || (peer == Peer::Client && rule.host.is_none()) {
            return Err(peer.invalid());
        }
        if te || (peer == Peer::Client && rule.nominates(b"upgrade")) {
            return Err(match peer {
                Peer::Client => HttpProblem::Unsupported,
                Peer::Upstream => HttpProblem::BadUpstream,
            });
        }
        if expect {
            return Err(HttpProblem::ExpectationFailed);
        }
        Ok(rule)
    }

    fn add_options(&mut self, raw: &'a [u8], peer: Peer) -> Result<(), HttpProblem> {
        for part in raw.split(|&b| b == b',') {
            // The line scanner rejects all controls except HTAB, so trimming
            // ASCII whitespace can only remove valid OWS here.
            let token = part.trim_ascii();
            if token.is_empty()
                || !token.iter().copied().all(is_token)
                || key(token, &[b"Host", b"Content-Length", b"Transfer-Encoding"])
            {
                return Err(peer.invalid());
            }
            let slot = self.options.get_mut(self.count).ok_or(peer.head_limit())?;
            *slot = Some(token);
            self.count += 1;
            self.close |= token.eq_ignore_ascii_case(b"close");
        }
        Ok(())
    }

    fn nominates(&self, name: &[u8]) -> bool {
        self.options[..self.count]
            .iter()
            .flatten()
            .any(|opt| name.eq_ignore_ascii_case(opt))
    }

    pub(crate) fn strip(&self, name: &[u8]) -> bool {
        key(
            name,
            &[
                b"Host",
                b"Content-Length",
                b"Connection",
                b"Keep-Alive",
                b"Proxy-Connection",
                b"Proxy-Authenticate",
                b"Proxy-Authorization",
                b"TE",
                b"Trailer",
                b"Transfer-Encoding",
                b"Upgrade",
                b"Forwarded",
                b"X-Real-IP",
            ],
        ) || name
            .get(..12)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"X-Forwarded-"))
            || self.nominates(name)
    }

    pub(crate) const fn host(&self) -> Option<&'a [u8]> {
        self.host
    }

    pub(crate) const fn length(&self) -> Option<u64> {
        self.length
    }

    pub(crate) const fn close(&self) -> bool {
        self.close
    }
}
