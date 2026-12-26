use std::time::Instant;

/// All times use microseconds since a particular worker's monotonic origin.
/// Values from different clock origins are never compared.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct Tick(u64);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Deadline(Tick);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TimeError {
    Overflow,
    ZeroInterval,
    Expired,
    Reversed,
}

pub trait Clock {
    fn now(&self) -> Tick;
}

#[derive(Debug)]
pub struct MonotonicClock {
    origin: Instant,
}

#[derive(Debug, Default)]
pub struct ManualClock {
    now: Tick,
}

/// Progress can postpone the idle deadline, never the total deadline.
#[derive(Debug)]
pub struct ProgressWindow {
    idle_us: u64,
    last: Tick,
    hard: Deadline,
    next: Deadline,
}

impl Tick {
    pub const fn from_micros(value: u64) -> Self {
        Self(value)
    }

    pub const fn micros(self) -> u64 {
        self.0
    }

    pub fn after(self, micros: u64) -> Result<Deadline, TimeError> {
        self.0
            .checked_add(micros)
            .map(Tick)
            .map(Deadline)
            .ok_or(TimeError::Overflow)
    }
}

impl Deadline {
    pub fn is_due(self, now: Tick) -> bool {
        now >= self.0
    }

    pub const fn tick(self) -> Tick {
        self.0
    }
}

impl Default for MonotonicClock {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Clock for MonotonicClock {
    fn now(&self) -> Tick {
        Tick(u64::try_from(self.origin.elapsed().as_micros()).unwrap_or(u64::MAX))
    }
}

impl ManualClock {
    pub fn advance(&mut self, micros: u64) -> Result<(), TimeError> {
        self.now = self.now.after(micros)?.tick();
        Ok(())
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Tick {
        self.now
    }
}

impl ProgressWindow {
    pub fn new(now: Tick, idle_us: u64, total_us: u64) -> Result<Self, TimeError> {
        if idle_us == 0 || total_us == 0 {
            return Err(TimeError::ZeroInterval);
        }
        let hard = now.after(total_us)?;
        let next = now.after(idle_us.min(total_us))?;
        Ok(Self {
            idle_us,
            last: now,
            hard,
            next,
        })
    }

    pub const fn next_deadline(&self) -> Deadline {
        self.next
    }

    pub fn progressed(&mut self, now: Tick) -> Result<(), TimeError> {
        if now < self.last {
            return Err(TimeError::Reversed);
        }
        if self.next.is_due(now) {
            return Err(TimeError::Expired);
        }
        let remaining = self.hard.tick().micros() - now.micros();
        self.next = now.after(self.idle_us.min(remaining))?;
        self.last = now;
        Ok(())
    }
}
