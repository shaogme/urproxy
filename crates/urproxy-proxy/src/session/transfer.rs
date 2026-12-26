use std::io::{self, Error};

use urproxy_contract::{BufferLease, Fault, Outcome, Tick, WorkerDriver};
use urproxy_http1::{HttpProblem, Method};
use urproxy_metrics::{Observation, WaitCause};
use urproxy_route::Verdict;

use super::{Lane, Session, station::Station};
use crate::flow::Flow;

pub(crate) struct Transfer;

impl Transfer {
    pub(crate) fn ingest<D: WorkerDriver>(
        env: &mut Station<D>,
        s: &mut Session,
        mut b: BufferLease,
        up: bool,
        now: Tick,
    ) -> io::Result<()> {
        if b.readable().is_empty() {
            env.recycle(b)?;
            return Self::eof(env, s, up);
        }
        if !up && s.start.is_none() {
            s.start = Some(now)
        }
        s.last = now;
        if up {
            s.response_since.get_or_insert(now);
        }
        let writing_done = s.uploading_done();
        let down_hint = up.then(|| {
            let m = s
                .upload
                .metadata()
                .expect("connected only after complete request");
            (
                m.method.unwrap_or(Method::Get),
                m.close || !s.upload.read_done(),
            )
        });
        let f = if up { &mut s.download } else { &mut s.upload };
        let head = f.head_fragment(&mut b, env.limits().header, env.scratch(), down_hint);
        let result = head.and_then(|fresh| f.body_fragment(&mut b).map(|n| (fresh, n)));
        match result {
            Ok((fresh, n)) => {
                if n > 0 {
                    f.queue_body(b)
                } else if let Some(empty) = f.after_prefix(b) {
                    env.recycle(empty)?
                }
                if up && fresh && !writing_done {
                    s.early = true;
                }
                if !up && fresh {
                    env.lease(s, now, None)?;
                }
            }
            Err(problem) => {
                env.recycle(b)?;
                env.fail(
                    s,
                    problem,
                    if up {
                        Verdict::BadUpstream
                    } else {
                        Verdict::ClientAborted
                    },
                )?;
            }
        }
        Ok(())
    }

    fn eof<D: WorkerDriver>(env: &mut Station<D>, s: &mut Session, up: bool) -> io::Result<()> {
        if !up && s.start.is_none() {
            s.dead = true;
            return Ok(());
        }
        let f = if up { &mut s.download } else { &mut s.upload };
        if let Err(problem) = f.eof() {
            env.fail(
                s,
                problem,
                if up {
                    Verdict::BadUpstream
                } else {
                    Verdict::ClientAborted
                },
            )?;
        }
        Ok(())
    }

    fn restore<D: WorkerDriver>(
        env: &mut Station<D>,
        s: &mut Session,
        l: Lane,
        mut b: BufferLease,
    ) -> io::Result<()> {
        if l == Lane::UpWrite && s.early && !s.dead && s.error.is_none() {
            b.consume_sent(b.readable().len())
                .expect("discarded remaining prefix");
            if let Some(b) = s.upload.after_prefix(b) {
                env.recycle(b)?
            }
            return Ok(());
        }
        if matches!(l, Lane::UpWrite | Lane::ClientWrite) {
            env.discard(
                if l == Lane::UpWrite {
                    &mut s.upload
                } else {
                    &mut s.download
                },
                b,
            )
        } else {
            env.recycle(b)
        }
    }

    pub(crate) fn discard<D: WorkerDriver>(
        env: &mut Station<D>,
        s: &mut Session,
        l: Lane,
        o: Outcome<D::Socket>,
    ) -> io::Result<()> {
        match o {
            Outcome::Received(b)
            | Outcome::Sent { buffer: b, .. }
            | Outcome::Failed {
                buffer: Some(b), ..
            } => Self::restore(env, s, l, b)?,
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn finish<D: WorkerDriver>(
        env: &mut Station<D>,
        s: &mut Session,
        l: Lane,
        o: Outcome<D::Socket>,
        now: Tick,
    ) -> io::Result<()> {
        let ignore = s.dead
            || s.reply_done
            || (s.error.is_some() && l != Lane::ClientWrite)
            || (s.early && matches!(l, Lane::UpWrite | Lane::ClientRead));
        if ignore {
            return Self::discard(env, s, l, o);
        }
        match (l, o) {
            (Lane::Connect, Outcome::Connected(socket)) => {
                env.driver()
                    .attach(s.id(true), socket)
                    .map_err(|_| Error::other("connected fd attach failed"))?;
                s.connected = true;
                s.connecting_since = now;
                s.last = now;
            }
            (Lane::ClientRead | Lane::UpRead, Outcome::Received(b)) => {
                Self::ingest(env, s, b, l == Lane::UpRead, now)?
            }
            (Lane::UpRead | Lane::ClientRead, Outcome::SelectedEof) => {
                Self::eof(env, s, l == Lane::UpRead)?
            }
            (Lane::UpWrite | Lane::ClientWrite, Outcome::Sent { buffer: b, written }) => {
                if written == 0 {
                    return Err(Error::other("zero-byte send completion"));
                }
                s.last = now;
                if l == Lane::ClientWrite {
                    s.last_send = Some(now);
                }
                let f: &mut Flow = if l == Lane::UpWrite {
                    &mut s.upload
                } else {
                    &mut s.download
                };
                if !b.readable().is_empty() {
                    env.metrics().short_write();
                    f.unshift(b)
                } else if let Some(b) = f.after_prefix(b) {
                    env.recycle(b)?
                }
                if l == Lane::ClientWrite && !f.has_output() && (f.read_done() || s.error.is_some())
                {
                    s.reply_done = true
                }
                if l == Lane::UpWrite && s.uploading_done() {
                    s.response_since.get_or_insert(now);
                }
            }
            (l, Outcome::Failed { reason, buffer }) => {
                if let Some(b) = buffer {
                    Self::restore(env, s, l, b)?
                }
                if matches!(l, Lane::ClientRead | Lane::UpRead)
                    && matches!(reason,Fault::Os(n) if n.get()==105)
                {
                    env.metrics().buffer_starved(WaitCause::KernelEnobufs);
                    return Ok(());
                }
                if l == Lane::Connect {
                    env.connected_failure(s, now, true)?;
                } else if matches!(l, Lane::ClientRead | Lane::ClientWrite) {
                    s.dead = true;
                    s.up_verdict = Verdict::ClientAborted
                } else {
                    env.fail(s, HttpProblem::BadUpstream, Verdict::BadUpstream)?
                }
            }
            _ => {
                return Err(Error::other(
                    "completion does not match submitted operation",
                ));
            }
        }
        Ok(())
    }
}
