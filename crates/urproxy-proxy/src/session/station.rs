use std::io::{self, Error};

use urproxy_contract::{
    Action, BufferLease, ConnId, Fault, OpId, Request, Submit, Tick, WorkerDriver,
};
use urproxy_http1::HttpProblem;
use urproxy_metrics::{Observation, WaitCause, WorkerMetrics};
use urproxy_route::{EndpointId, RoutePolicy, Routes, Verdict, WorkerRoutes};

use super::idle::{Idle, IdleBank};
use crate::{
    flow::{Flow, HEADER_BLOCK},
    session::{Lane, Session, WorkerLimits},
};

pub(crate) struct Station<D: WorkerDriver> {
    io: D,
    routes: Routes,
    metrics: WorkerMetrics,
    limits: WorkerLimits,
    scratch: Box<[u8]>,
    submitted: usize,
    active: usize,
    policy: WorkerRoutes,
    idle: IdleBank<D::Socket>,
}

impl<D: WorkerDriver> Station<D> {
    pub(crate) fn new(
        io: D,
        routes: Routes,
        m: WorkerMetrics,
        limits: WorkerLimits,
        ordinal: usize,
    ) -> Self {
        let policy = routes.worker(ordinal);
        let idle = IdleBank::new(limits.upstreams, routes.endpoint_count());
        Self {
            io,
            routes,
            metrics: m,
            limits,
            scratch: vec![0; limits.header.bytes].into_boxed_slice(),
            submitted: 0,
            active: 0,
            policy,
            idle,
        }
    }

    pub(super) fn driver(&mut self) -> &mut D {
        &mut self.io
    }

    pub(super) fn metrics(&mut self) -> &mut WorkerMetrics {
        &mut self.metrics
    }

    pub(super) const fn limits(&self) -> WorkerLimits {
        self.limits
    }

    pub(super) fn scratch(&mut self) -> &mut [u8] {
        &mut self.scratch
    }

    pub(super) fn submitted_one(&mut self) {
        self.submitted += 1
    }

    pub(super) fn close_batch(&mut self, stopped: bool, queued: usize) {
        self.metrics.submitted(self.submitted);
        self.submitted = 0;
        self.metrics
            .queue_depth(queued + self.io.ready_completions());
        self.metrics
            .readiness(!stopped && self.routes.any_healthy());
    }

    pub(super) fn retire_pool(&mut self) -> io::Result<()> {
        if self.active != 0 {
            return Err(Error::other("still reserved upstream slots"));
        }
        self.idle.clear();
        Ok(())
    }

    pub(crate) fn recycle(&mut self, mut b: BufferLease) -> io::Result<()> {
        b.clear();
        self.io
            .put_buffer(b)
            .map_err(|_| Error::other("lease returned to wrong pool"))
    }

    pub(crate) fn discard(&mut self, f: &mut Flow, b: BufferLease) -> io::Result<()> {
        if b.id() == HEADER_BLOCK {
            f.store_head(b);
            Ok(())
        } else {
            self.recycle(b)
        }
    }

    pub(crate) fn empty(&mut self, f: &mut Flow, keep_suffix: bool) -> io::Result<()> {
        while let Some(mut b) = f.shift() {
            if keep_suffix {
                b.consume_sent(b.readable().len())
                    .expect("discarded prefix");
                if let Some(b) = f.after_prefix(b) {
                    self.recycle(b)?
                }
            } else {
                self.discard(f, b)?
            }
        }
        if !keep_suffix && let Some(b) = f.take_suffix() {
            self.recycle(b)?
        }
        Ok(())
    }

    pub(crate) fn fail(
        &mut self,
        s: &mut Session,
        problem: HttpProblem,
        verdict: Verdict,
    ) -> io::Result<()> {
        if s.error.is_some() || s.dead {
            return Ok(());
        }
        s.error = Some(problem);
        s.up_verdict = verdict;
        self.empty(&mut s.upload, false)?;
        self.empty(&mut s.download, false)?;
        if s.committed {
            s.dead = true
        } else {
            s.download.synthesize(problem.status())
        }
        Ok(())
    }

    pub(crate) fn sweep(&mut self, now: Tick) {
        self.idle.sweep(now, self.limits.pool, &self.routes);
    }

    pub(crate) fn lease(
        &mut self,
        s: &mut Session,
        now: Tick,
        except: Option<EndpointId>,
    ) -> io::Result<()> {
        let result = match except {
            Some(prev) => self.policy.acquire_alternate(s.id(false), s.ip, prev),
            None => self.policy.acquire(s.id(false), s.ip, now),
        };
        let Ok(lease) = result else {
            return self.fail(
                s,
                if except.is_some() {
                    HttpProblem::BadUpstream
                } else {
                    HttpProblem::NoUpstream
                },
                Verdict::Unusable,
            );
        };
        let (eid, epoch) = lease.identity();
        if self.active >= self.limits.upstreams {
            drop(lease);
            return self.fail(s, HttpProblem::NoUpstream, Verdict::Unusable);
        }
        s.lease = Some(lease);
        s.connecting_since = now;
        self.active += 1;
        s.reserved = true;
        self.metrics.active_upstreams(self.active);
        while let Some(old) = self.idle.pop(eid) {
            if old.epoch != epoch
                || !IdleBank::fresh(&old, now, self.limits.pool, &self.routes)
                || !D::idle_clean(&old.socket)
            {
                continue;
            }
            self.io
                .attach(s.id(true), old.socket)
                .map_err(|_| Error::other("idle socket attach failed"))?;
            self.metrics.pool_hit();
            s.connected = true;
            s.born = old.born;
            s.served = old.served;
            return Ok(());
        }
        {
            if self.active + self.idle.len() > self.limits.upstreams {
                self.idle.evict_one();
            }
            s.born = now;
            s.served = 0;
        }
        Ok(())
    }

    pub(crate) fn release(&mut self, s: &mut Session, now: Tick, reuse: bool) -> io::Result<()> {
        let socket = if s.connected {
            Some(
                self.io
                    .detach(s.id(true))
                    .map_err(|_| Error::other("upstream socket still borrowed"))?,
            )
        } else {
            None
        };
        s.connected = false;
        if s.reserved {
            self.active -= 1;
            s.reserved = false;
            self.metrics.active_upstreams(self.active)
        }
        if let Some(l) = s.lease.take() {
            let (eid, epoch) = l.identity();
            if let Some(fd) = socket
                && reuse
                && self.routes.permits_epoch(eid, epoch)
                && s.served.saturating_add(1) < self.limits.pool.requests
                && now.micros().saturating_sub(s.born.micros()) < self.limits.pool.lifetime_us
                && self.idle.count(eid) < self.limits.pool.idle_per_node
            {
                self.idle.push(Idle {
                    socket: fd,
                    endpoint: eid,
                    epoch,
                    born: s.born,
                    since: now,
                    served: s.served + 1,
                });
            }
            self.policy.finish(l, s.up_verdict, now);
        }
        Ok(())
    }

    pub(crate) fn connected_failure(
        &mut self,
        s: &mut Session,
        now: Tick,
        upstream: bool,
    ) -> io::Result<()> {
        let prior = s.lease.as_ref().map(|l| l.identity().0);
        s.up_verdict = if upstream {
            Verdict::ConnectFailed
        } else {
            Verdict::Unusable
        };
        self.release(s, now, false)?;
        if upstream && !s.retried && prior.is_some() {
            s.retried = true;
            self.lease(s, now, prior)
        } else {
            self.fail(
                s,
                if upstream {
                    HttpProblem::BadUpstream
                } else {
                    HttpProblem::NoUpstream
                },
                Verdict::Unusable,
            )
        }
    }

    pub(crate) fn cancel(
        &mut self,
        s: &mut Session,
        l: Lane,
        control: ConnId,
    ) -> io::Result<Option<OpId>> {
        let op = &mut s.ops[l as usize];
        if let Some(t) = op.ticket
            && !op.cancelling
        {
            match self.io.submit(Request {
                owner: control,
                action: Action::Cancel(t),
            }) {
                Submit::Accepted(id) => {
                    op.cancelling = true;
                    self.submitted += 1;
                    return Ok(Some(id));
                }
                Submit::WouldBlock(_) => {}
                Submit::Failed(_, _) => return Err(Error::other("cannot cancel operation")),
            }
        }
        Ok(None)
    }

    pub(crate) fn submit(
        &mut self,
        s: &mut Session,
        l: Lane,
        a: Action,
        now: Tick,
    ) -> io::Result<()> {
        let payload = matches!(&a,Action::Send(b) if b.id()!=HEADER_BLOCK);
        let req = Request {
            owner: s.id(matches!(l, Lane::UpRead | Lane::UpWrite | Lane::Connect)),
            action: a,
        };
        match self.io.submit(req) {
            Submit::Accepted(t) => {
                s.ops[l as usize].ticket = Some(t);
                s.ops[l as usize].issued = now;
                s.ops[l as usize].payload = payload;
                self.submitted += 1;
                if l == Lane::ClientWrite {
                    s.committed = true
                }
                if l == Lane::Connect {
                    self.metrics.upstream_connect_started()
                }
            }
            Submit::WouldBlock(r) => match r.action {
                Action::Receive(b) => self.recycle(b)?,
                Action::Send(b) => {
                    let flow = if l == Lane::UpWrite {
                        &mut s.upload
                    } else {
                        &mut s.download
                    };
                    flow.unshift(b);
                }
                _ => {}
            },
            Submit::Failed(r, fault) => {
                match r.action {
                    Action::Receive(b) => self.recycle(b)?,
                    Action::Send(b) => self.discard(
                        if l == Lane::UpWrite {
                            &mut s.upload
                        } else {
                            &mut s.download
                        },
                        b,
                    )?,
                    _ => {}
                }
                if l == Lane::Connect && matches!(fault, Fault::Os(_)) {
                    self.connected_failure(s, now, false)?
                } else {
                    return Err(Error::other(format!(
                        "synchronous I/O rejection: {fault:?}"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn recv(&mut self, s: &mut Session, l: Lane, now: Tick) -> io::Result<()> {
        if self.io.credits()
            <= if l == Lane::ClientRead {
                self.limits.reserved_blocks
            } else {
                0
            }
        {
            if !s.credit_wait {
                self.metrics.buffer_starved(WaitCause::Credit);
                s.credit_wait = true
            }
            return Ok(());
        }
        if let Some(a) = self.io.receive_action() {
            s.credit_wait = false;
            self.submit(s, l, a, now)?
        }
        Ok(())
    }
}
