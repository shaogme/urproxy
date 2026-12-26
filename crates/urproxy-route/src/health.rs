use urproxy_contract::Tick;

use crate::{HealthEpoch, Verdict};

#[derive(Clone, Copy, Debug)]
pub struct HealthSettings {
    pub interval_us: u64,
    pub timeout_us: u64,
    pub cooldown_us: u64,
    pub failures_to_open: u32,
    pub successes_to_close: u32,
    pub probe_slots: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
    Sealed,
}

#[derive(Clone, Copy, Debug)]
pub struct HealthSnapshot {
    pub state: CircuitState,
    pub epoch: HealthEpoch,
    pub opened: u64,
    pub recovered: u64,
    pub half_open_probes: u64,
    pub last_recovery_us: Option<u64>,
}

pub(crate) struct Circuit {
    snapshot: HealthSnapshot,
    settings: HealthSettings,
    passive_failures: u32,
    probe_failures: u32,
    successes: u32,
    opened_at: Tick,
    due: Tick,
    latest: Tick,
    jitter: u64,
}

impl Circuit {
    pub(crate) fn new(settings: HealthSettings, now: Tick, seed: u64) -> Self {
        Self {
            snapshot: HealthSnapshot {
                state: CircuitState::Closed,
                epoch: HealthEpoch::initial(),
                opened: 0,
                recovered: 0,
                half_open_probes: 0,
                last_recovery_us: None,
            },
            settings,
            passive_failures: 0,
            probe_failures: 0,
            successes: 0,
            opened_at: now,
            due: Tick::from_micros(now.micros().saturating_add(seed % settings.interval_us)),
            latest: now,
            jitter: seed,
        }
    }

    pub(crate) const fn snapshot(&self) -> HealthSnapshot {
        self.snapshot
    }

    pub(crate) const fn gate(&self) -> u64 {
        if matches!(self.snapshot.state, CircuitState::Closed) {
            self.snapshot.epoch.value().get()
        } else {
            0
        }
    }

    fn transition(&mut self, target: CircuitState) {
        match self.snapshot.epoch.successor() {
            Some(epoch) => {
                self.snapshot.epoch = epoch;
                self.snapshot.state = target;
            }
            None => self.snapshot.state = CircuitState::Sealed,
        }
    }

    fn open(&mut self, now: Tick) {
        if self.snapshot.state == CircuitState::Closed {
            self.opened_at = now;
            self.snapshot.opened = self.snapshot.opened.saturating_add(1);
        }
        self.transition(CircuitState::Open);
        self.successes = 0;
        self.passive_failures = 0;
        self.probe_failures = 0;
        self.due = Tick::from_micros(now.micros().saturating_add(self.settings.cooldown_us));
    }

    fn next_interval(&mut self, now: Tick) {
        self.jitter = self
            .jitter
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let span = self.settings.interval_us / 8;
        let delay = (self.settings.interval_us - span).saturating_add(self.jitter % (2 * span + 1));
        self.due = Tick::from_micros(now.micros().saturating_add(delay));
    }

    pub(crate) fn next_due(&self) -> Option<Tick> {
        (self.snapshot.state != CircuitState::Sealed).then_some(self.due)
    }

    pub(crate) fn probe_due(&mut self, now: Tick) -> Option<HealthEpoch> {
        if now < self.latest || now < self.due || self.snapshot.state == CircuitState::Sealed {
            return None;
        }
        self.latest = now;
        if self.snapshot.state == CircuitState::Open {
            self.transition(CircuitState::HalfOpen);
        }
        if self.snapshot.state == CircuitState::Sealed {
            return None;
        }
        if self.snapshot.state == CircuitState::HalfOpen {
            self.snapshot.half_open_probes = self.snapshot.half_open_probes.saturating_add(1);
        }
        self.next_interval(now);
        Some(self.snapshot.epoch)
    }

    pub(crate) const fn has_passive_failures(&self) -> bool {
        self.passive_failures != 0
    }

    pub(crate) fn passive(&mut self, epoch: HealthEpoch, verdict: Verdict, now: Tick) {
        if self.snapshot.epoch != epoch || self.snapshot.state != CircuitState::Closed {
            return;
        }
        self.latest = self.latest.max(now);
        if verdict.upstream_fault() {
            self.passive_failures = self.passive_failures.saturating_add(1);
            if self.passive_failures >= self.settings.failures_to_open {
                self.open(self.latest);
            }
        } else if matches!(verdict, Verdict::Reusable | Verdict::HealthyClosed) {
            self.passive_failures = 0;
        }
    }

    pub(crate) fn probed(&mut self, epoch: HealthEpoch, healthy: Option<bool>, now: Tick) {
        if self.snapshot.epoch != epoch {
            return;
        }
        self.latest = self.latest.max(now);
        let now = self.latest;
        match self.snapshot.state {
            CircuitState::Closed => match healthy {
                Some(true) => self.probe_failures = 0,
                Some(false) => {
                    self.probe_failures = self.probe_failures.saturating_add(1);
                    if self.probe_failures >= self.settings.failures_to_open {
                        self.open(now);
                    }
                }
                None => {}
            },
            CircuitState::HalfOpen => match healthy {
                Some(false) => self.open(now),
                Some(true) => {
                    self.successes += 1;
                    if self.successes == self.settings.successes_to_close {
                        self.transition(CircuitState::Closed);
                        if self.snapshot.state == CircuitState::Closed {
                            self.snapshot.recovered = self.snapshot.recovered.saturating_add(1);
                            self.snapshot.last_recovery_us =
                                Some(now.micros() - self.opened_at.micros());
                        }
                    } else {
                        self.transition(CircuitState::HalfOpen);
                    }
                }
                None => self.transition(CircuitState::HalfOpen),
            },
            CircuitState::Open | CircuitState::Sealed => {}
        }
    }
}
