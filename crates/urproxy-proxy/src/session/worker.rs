use std::{
    collections::HashSet,
    io::{self, Error, ErrorKind},
    time::Duration,
};

use urproxy_contract::{
    Action, Completion, ConnId, ConnSlot, Fault, OpId, Outcome, Request, Shot, Status, Submit,
    Tick, WorkerDriver,
};
use urproxy_http1::HttpProblem;
use urproxy_metrics::{ExchangeSample, Observation, WorkerMetrics};
use urproxy_route::{Routes, Verdict};

use super::{Flight, Lane, Session, WorkerLimits, station::Station, transfer::Transfer};

pub struct WorkerSetup {
    pub routes: Routes,
    pub ordinal: usize,
    pub limits: WorkerLimits,
}

pub struct Worker<D: WorkerDriver> {
    env: Station<D>,
    rows: Vec<Session>,
    free: Vec<usize>,
    live: Vec<usize>,
    hand: usize,
    listener: ConnId,
    control: ConnId,
    accept: Flight,
    wake: Flight,
    timer: Flight,
    cancels: HashSet<OpId>,
    cancel_limit: usize,
    retry_accept: Tick,
    capacity: usize,
    credits: usize,
    stopped: bool,
    retired: bool,
}

impl<D: WorkerDriver> Worker<D> {
    pub fn new(
        mut driver: D,
        socket: D::Socket,
        setup: WorkerSetup,
        metrics: WorkerMetrics,
    ) -> io::Result<Self> {
        let limits = setup.limits;
        let n = limits.clients;
        let credits = driver.credits();
        if n == 0
            || n > 32767
            || limits.upstreams == 0
            || limits.reserved_blocks >= credits
            || limits.low == 0
            || limits.high <= limits.low
            || limits.high > (credits - limits.reserved_blocks) / 2
            || limits.batch == 0
            || limits.header.bytes < 128
            || !(1..=256).contains(&limits.header.fields)
            || limits.operation_credits < 5
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let capacity = n
            .min((credits - limits.reserved_blocks) / (2 * limits.high))
            .min((limits.operation_credits - 1) / 4);
        if capacity == 0 {
            return Err(Error::other("budgets cannot admit one two-way exchange"));
        }
        let listener = ConnSlot::new(0).activate().expect("fresh listener");
        let control = ConnSlot::new(1).activate().expect("fresh control");
        driver
            .attach(listener, socket)
            .map_err(|_| Error::other("listener attachment failed"))?;
        let env = Station::new(driver, setup.routes, metrics, limits, setup.ordinal);
        Ok(Self {
            env,
            rows: (0..capacity)
                .map(|i| Session::vacant(i as u32, limits.header.bytes, limits.high))
                .collect(),
            free: (0..capacity).rev().collect(),
            live: Vec::with_capacity(capacity),
            hand: 0,
            listener,
            control,
            accept: Flight::default(),
            wake: Flight::default(),
            timer: Flight::default(),
            cancels: HashSet::with_capacity(capacity * 4 + 3),
            cancel_limit: capacity * 4 + 3,
            retry_accept: Tick::default(),
            capacity,
            credits,
            stopped: false,
            retired: false,
        })
    }

    pub fn driver_mut(&mut self) -> &mut D {
        self.env.driver()
    }

    pub fn wait(&mut self, limit: Duration) -> io::Result<()> {
        self.env.driver().wait_for_io(limit)
    }

    pub fn drained(&self) -> bool {
        self.stopped
            && self.live.is_empty()
            && self.accept.ticket.is_none()
            && self.timer.ticket.is_none()
            && self.wake.ticket.is_none()
            && self.cancels.is_empty()
    }

    pub fn available_credits(&mut self) -> usize {
        self.env.driver().credits()
    }

    fn housekeeping(&mut self, now: Tick) -> io::Result<()> {
        for slot in [&mut self.accept, &mut self.timer, &mut self.wake] {
            if self.stopped
                && self.cancels.len() < self.cancel_limit
                && !slot.cancelling
                && let Some(t) = slot.ticket
            {
                match self.env.driver().submit(Request {
                    owner: self.control,
                    action: Action::Cancel(t),
                }) {
                    Submit::Accepted(id) => {
                        slot.cancelling = true;
                        self.cancels.insert(id);
                        self.env.submitted_one();
                    }
                    Submit::WouldBlock(_) => {}
                    Submit::Failed(_, _) => {
                        return Err(Error::other("control cancellation rejected"));
                    }
                }
            }
        }
        if self.stopped {
            return Ok(());
        }
        let timeout = self
            .env
            .driver()
            .timebase()
            .after(25_000)
            .map_err(|_| Error::other("timer overflow"))?;
        if self.live.len() < self.capacity && now >= self.retry_accept {
            Self::control_submit(
                &mut self.env,
                &mut self.accept,
                self.listener,
                Action::Accept(Shot::Single),
            )?;
        }
        Self::control_submit(&mut self.env, &mut self.wake, self.control, Action::Wake)?;
        Self::control_submit(
            &mut self.env,
            &mut self.timer,
            self.control,
            Action::Timeout(timeout),
        )?;
        Ok(())
    }

    fn control_submit(
        env: &mut Station<D>,
        slot: &mut Flight,
        owner: ConnId,
        action: Action,
    ) -> io::Result<()> {
        if slot.ticket.is_none() {
            match env.driver().submit(Request { owner, action }) {
                Submit::Accepted(id) => {
                    slot.ticket = Some(id);
                    env.submitted_one();
                }
                Submit::WouldBlock(_) => {}
                Submit::Failed(_, _) => {
                    return Err(Error::other("listener/control submission failed"));
                }
            }
        }
        Ok(())
    }

    fn complete(&mut self, c: Completion<D::Socket>, now: Tick) -> io::Result<()> {
        if c.status != Status::Final {
            return Err(Error::other("worker issued only single-shot operations"));
        }
        if c.owner == self.control {
            if self.timer.ticket == Some(c.ticket) {
                self.timer = Flight::default()
            } else if self.wake.ticket == Some(c.ticket) {
                self.wake = Flight::default()
            } else {
                if !self.cancels.remove(&c.ticket)
                    || !matches!(
                        c.outcome,
                        Outcome::CancelAcknowledged | Outcome::Failed { buffer: None, .. }
                    )
                {
                    return Err(Error::other("unmatched cancel acknowledgement"));
                }
                return Ok(());
            }
            return match c.outcome {
                Outcome::Woken | Outcome::Elapsed => Ok(()),
                Outcome::Failed {
                    reason: Fault::Cancelled,
                    ..
                } if self.stopped => Ok(()),
                _ => Err(Error::other("control operation failed")),
            };
        }
        if c.owner == self.listener {
            if self.accept.ticket != Some(c.ticket) {
                return Err(Error::other("unmatched accept"));
            }
            self.accept = Flight::default();
            if self.stopped {
                return Ok(());
            }
            match c.outcome {
                Outcome::Accepted(socket) => {
                    let Ok((socket, ip)) = D::peer(socket) else {
                        return Ok(());
                    };
                    let i = self
                        .free
                        .pop()
                        .ok_or_else(|| Error::other("accept without admission credit"))?;
                    let id = self.rows[i].admit(ip, now);
                    self.env
                        .driver()
                        .attach(id, socket)
                        .map_err(|_| Error::other("client attach failed"))?;
                    self.live.push(i);
                    self.env.metrics().client_opened();
                }
                Outcome::Failed { .. } => {
                    self.retry_accept = now
                        .after(25_000)
                        .map_err(|_| Error::other("clock overflow"))?
                        .tick();
                }
                _ => return Err(Error::other("invalid accept completion")),
            }
            return Ok(());
        }
        let idx = (c
            .owner
            .index()
            .checked_sub(2)
            .ok_or_else(|| Error::other("retired control generation"))?
            / 2) as usize;
        let s = self
            .rows
            .get_mut(idx)
            .ok_or_else(|| Error::other("unknown owner"))?;
        // A row is never admitted to another generation before both original
        // streams have delivered all final completions. Control ACKs use another owner.
        if s.exchange.is_none() || s.id(c.owner.index() % 2 == 1) != c.owner {
            return Err(Error::other("generation mismatch"));
        }
        for l in [
            Lane::ClientRead,
            Lane::UpRead,
            Lane::UpWrite,
            Lane::ClientWrite,
            Lane::Connect,
        ] {
            if s.ops[l as usize].ticket == Some(c.ticket) {
                s.ops[l as usize] = Flight::default();
                return Transfer::finish(&mut self.env, s, l, c.outcome, now);
            }
        }
        Err(Error::other("unmatched data operation"))
    }

    fn drive_row(&mut self, i: usize, now: Tick) -> io::Result<bool> {
        let s = &mut self.rows[i];
        let e = &mut self.env;
        if self.stopped {
            s.dead = true;
            s.up_verdict = Verdict::Unusable
        }
        if s.error.is_some()
            && now.micros().saturating_sub(s.last.micros()) >= e.limits().time.progress_us
            && s.committed
        {
            s.dead = true
        }
        if !s.dead
            && !s.reply_done
            && s.error.is_none()
            && let Some(problem) = s.timeout(now, e.limits().time)
        {
            let verdict = if problem == HttpProblem::UpstreamTimeout && !s.busy(Lane::ClientWrite) {
                Verdict::TimedOut
            } else {
                Verdict::Unusable
            };
            s.last = now;
            e.fail(s, problem, verdict)?;
        }
        if s.start.is_none()
            && s.error.is_none()
            && !s.dead
            && let Some(b) = s.upload.take_suffix()
        {
            Transfer::ingest(e, s, b, false, now)?
        }
        let finished = s.download.read_done()
            && !s.download.has_output()
            && !s.busy(Lane::ClientWrite)
            && s.committed;
        if finished {
            s.reply_done = true;
        }
        for l in [
            Lane::ClientRead,
            Lane::UpWrite,
            Lane::UpRead,
            Lane::Connect,
            Lane::ClientWrite,
        ] {
            let stop = s.dead
                || s.reply_done
                || (s.error.is_some() && l != Lane::ClientWrite)
                || (s.early && matches!(l, Lane::ClientRead | Lane::UpWrite));
            if stop
                && self.cancels.len() < self.cancel_limit
                && let Some(id) = e.cancel(s, l, self.control)?
            {
                self.cancels.insert(id);
            }
        }
        if s.dead || s.reply_done {
            if s.ops.iter().any(|o| o.ticket.is_some()) {
                return Ok(false);
            }
            let finished_at = if s.error.is_none() && !s.dead {
                s.last_send.unwrap_or(now)
            } else {
                now
            };
            let reuse = s.reuse();
            let keep = reuse.client() && !self.stopped;
            if s.error.is_none() && !s.dead {
                s.up_verdict = if reuse.upstream() {
                    Verdict::Reusable
                } else {
                    Verdict::HealthyClosed
                }
            }
            e.release(s, now, reuse.upstream())?;
            e.empty(&mut s.upload, keep)?;
            e.empty(&mut s.download, false)?;
            if let Some(sample) = s
                .start
                .or_else(|| s.error.map(|_| s.header_since))
                .and_then(|start| ExchangeSample::finish(s.outcome(), start, finished_at))
            {
                e.metrics().finished(sample);
            }
            if keep && let Some(next) = s.exchange.and_then(|x| x.successor()) {
                s.reset(now);
                s.exchange = Some(next);
                if let Some(b) = s.upload.take_suffix() {
                    Transfer::ingest(e, s, b, false, now)?
                }
            } else {
                drop(e.driver().detach(s.id(false)).map_err(|_| {
                    Error::other("client retirement while kernel still holds an operation")
                })?);
                s.close();
                e.metrics().client_closed();
                self.free.push(i);
                return Ok(true);
            }
        }

        if !s.busy(Lane::ClientWrite)
            && let Some(b) = s.download.shift()
        {
            e.submit(s, Lane::ClientWrite, Action::Send(b), now)?
        }
        if s.error.is_some() || s.dead || s.reply_done {
            return Ok(false);
        }
        if !s.connected
            && !s.busy(Lane::Connect)
            && let Some(l) = s.lease.as_ref()
        {
            let address = l.address();
            e.submit(s, Lane::Connect, Action::Connect(address), now)?;
        }
        if s.connected {
            if s.uploading_done() {
                s.response_since.get_or_insert(now);
            }
            if !s.early
                && !s.busy(Lane::UpWrite)
                && let Some(b) = s.upload.shift()
            {
                e.submit(s, Lane::UpWrite, Action::Send(b), now)?
            }
            if !s.busy(Lane::UpRead)
                && s.download.may_receive(
                    s.ops[Lane::ClientWrite as usize].payload,
                    e.limits().low,
                    e.limits().high,
                )
                && !s.download.read_done()
            {
                e.recv(s, Lane::UpRead, now)?
            }
        }
        if !s.early
            && !s.busy(Lane::ClientRead)
            && s.upload.may_receive(
                s.ops[Lane::UpWrite as usize].payload,
                e.limits().low,
                e.limits().high,
            )
            && !s.upload.read_done()
        {
            e.recv(s, Lane::ClientRead, now)?
        }
        Ok(false)
    }

    /// One bounded CQ batch, then one fair pass over admitted sessions. The
    /// supervisor supplies the common monotonic tick used for route evidence.
    pub fn turn(&mut self, now: Tick, stop: bool) -> io::Result<()> {
        self.stopped |= stop;
        for _ in 0..self.env.limits().batch {
            let Some(c) = self.env.driver().poll()? else {
                break;
            };
            self.complete(c, now)?;
        }
        self.env.sweep(now);
        let mut left = self.live.len();
        while left != 0 && !self.live.is_empty() {
            self.hand %= self.live.len();
            if self.drive_row(self.live[self.hand], now)? {
                self.live.swap_remove(self.hand);
            } else {
                self.hand += 1;
            }
            left -= 1;
        }
        self.hand = self.hand.wrapping_add(1);
        self.housekeeping(now)?;
        let queued = self
            .live
            .iter()
            .map(|i| {
                let s = &self.rows[*i];
                s.upload.queued() + s.download.queued()
            })
            .sum();
        self.env.close_batch(self.stopped, queued);
        if self.drained() {
            if self.env.driver().credits() != self.credits {
                return Err(Error::other("worker lost a buffer"));
            }
            self.env.retire_pool()?;
            if !self.retired {
                drop(
                    self.env
                        .driver()
                        .detach(self.listener)
                        .map_err(|_| Error::other("listener still has an outstanding accept"))?,
                );
                self.retired = true;
            }
        }
        Ok(())
    }
}
