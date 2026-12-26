use std::num::NonZeroU64;

/// Worker-local routing key, not an OS file descriptor or capability.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ConnId {
    index: u32,
    generation: NonZeroU64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdError {
    Busy,
    Exhausted,
}

/// A worker creates one issuer per table index and keeps it across disconnects.
#[derive(Debug)]
pub struct ConnSlot {
    index: u32,
    live: Option<ConnId>,
    next: Option<NonZeroU64>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct OpId(NonZeroU64);

/// Unique within one driver incarnation, including cancel and timeout requests.
#[derive(Debug)]
pub struct TicketSource {
    next: Option<NonZeroU64>,
}

impl ConnId {
    pub const fn index(self) -> u32 {
        self.index
    }

    pub const fn generation(self) -> NonZeroU64 {
        self.generation
    }
}

impl ConnSlot {
    pub const fn new(index: u32) -> Self {
        Self {
            index,
            live: None,
            next: Some(NonZeroU64::MIN),
        }
    }

    pub fn activate(&mut self) -> Result<ConnId, IdError> {
        if self.live.is_some() {
            return Err(IdError::Busy);
        }
        let generation = self.next.ok_or(IdError::Exhausted)?;
        let id = ConnId {
            index: self.index,
            generation,
        };
        self.live = Some(id);
        self.next = generation.checked_add(1);
        Ok(id)
    }

    pub fn current(&self) -> Option<ConnId> {
        self.live
    }

    /// A delayed event for an earlier occupant cannot retire the current one.
    pub fn retire(&mut self, id: ConnId) -> bool {
        if self.live != Some(id) {
            return false;
        }
        self.live = None;
        true
    }
}

impl OpId {
    /// Decode CQ user_data. Zero is reserved; decoding alone proves no ownership.
    pub const fn from_raw(raw: u64) -> Option<Self> {
        match NonZeroU64::new(raw) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    pub const fn raw(self) -> u64 {
        self.0.get()
    }
}

impl Default for TicketSource {
    fn default() -> Self {
        Self::starting_at(NonZeroU64::MIN)
    }
}

impl TicketSource {
    /// The driver owns exactly one source. Never reset it on a live ring.
    pub const fn starting_at(next: NonZeroU64) -> Self {
        Self { next: Some(next) }
    }

    pub fn issue(&mut self) -> Result<OpId, IdError> {
        let value = self.next.ok_or(IdError::Exhausted)?;
        self.next = value.checked_add(1);
        Ok(OpId(value))
    }
}

#[cfg(test)]
mod tests {
    use super::{ConnSlot, IdError, NonZeroU64};

    #[test]
    fn last_generation_seals_the_slot_after_retirement() {
        let mut slot = ConnSlot {
            index: 7,
            live: None,
            next: Some(NonZeroU64::MAX),
        };
        let last = slot.activate().unwrap();
        assert_eq!(last.generation(), NonZeroU64::MAX);
        assert!(slot.retire(last));
        assert_eq!(slot.activate(), Err(IdError::Exhausted));
        assert!(slot.current().is_none());
    }
}
