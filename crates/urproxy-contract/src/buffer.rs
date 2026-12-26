use std::fmt::{self, Debug, Formatter};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BufferError {
    EmptyStorage,
    AlreadyFilled,
    OutOfBounds,
}

/// One allocation at pool setup, never at submission. There is deliberately no
/// Clone. Moving a lease moves the box handle, not the memory behind it.
pub struct BufferLease {
    id: u16,
    bytes: Box<[u8]>,
    start: usize,
    end: usize,
    saved_end: usize,
}

impl BufferLease {
    pub fn new(id: u16, storage: Box<[u8]>) -> Result<Self, BufferError> {
        if storage.is_empty() {
            return Err(BufferError::EmptyStorage);
        }
        Ok(Self {
            id,
            bytes: storage,
            start: 0,
            end: 0,
            saved_end: 0,
        })
    }

    pub const fn id(&self) -> u16 {
        self.id
    }

    pub fn capacity(&self) -> usize {
        self.bytes.len()
    }

    pub fn readable(&self) -> &[u8] {
        &self.bytes[self.start..self.end]
    }

    /// Only a caller holding the unique lease for an empty span can prepare a read.
    pub fn receive_space(&mut self) -> Result<&mut [u8], BufferError> {
        if self.start != self.saved_end {
            return Err(BufferError::AlreadyFilled);
        }
        Ok(&mut self.bytes)
    }

    pub fn set_received(&mut self, count: usize) -> Result<(), BufferError> {
        if self.start != self.saved_end {
            return Err(BufferError::AlreadyFilled);
        }
        if count > self.bytes.len() {
            return Err(BufferError::OutOfBounds);
        }
        self.start = 0;
        self.end = count;
        self.saved_end = count;
        Ok(())
    }

    /// Partial writes advance the same allocation. A failed advancement changes nothing.
    pub fn consume_sent(&mut self, count: usize) -> Result<(), BufferError> {
        if count > self.end - self.start {
            return Err(BufferError::OutOfBounds);
        }
        self.start += count;
        Ok(())
    }

    /// Withhold the suffix of an initialized span while the prefix goes to the socket.
    /// Its storage never moves. A short send cannot expose the next message.
    pub fn limit_send(&mut self, count: usize) -> Result<(), BufferError> {
        if count > self.end - self.start || self.saved_end != self.end {
            return Err(BufferError::OutOfBounds);
        }
        self.end = self.start + count;
        Ok(())
    }

    pub fn restore_suffix(&mut self) -> Result<(), BufferError> {
        if self.start != self.end {
            return Err(BufferError::AlreadyFilled);
        }
        self.end = self.saved_end;
        Ok(())
    }

    /// The owner may abandon unread bytes (e.g. closing a failed exchange)
    /// only after the lease has actually returned from the driver.
    pub fn clear(&mut self) {
        self.start = 0;
        self.end = 0;
        self.saved_end = 0;
    }
}

impl Debug for BufferLease {
    fn fmt(&self, out: &mut Formatter<'_>) -> fmt::Result {
        out.debug_struct("BufferLease")
            .field("id", &self.id)
            .field("capacity", &self.capacity())
            .field("start", &self.start)
            .field("end", &self.end)
            .finish_non_exhaustive()
    }
}
