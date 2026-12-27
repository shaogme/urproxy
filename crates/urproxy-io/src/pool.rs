use std::io::{self, Error, ErrorKind};
use urproxy_contract::BufferLease;

struct Block {
    address: usize,
    resident: Option<BufferLease>,
}

/// Startup-allocated, fixed-size storage. Return a cleared lease to its original
/// pool. An integer BID on its own never establishes ownership or provenance.
pub struct BufferPool {
    blocks: Box<[Block]>,
    available: Vec<u16>,
    size: usize,
    #[cfg(feature = "bench-counters")]
    audit: LeaseAudit,
}

#[cfg(feature = "bench-counters")]
#[derive(Default)]
struct LeaseAudit {
    current: usize,
    high_water: usize,
    provided: bool,
}

impl BufferPool {
    pub fn new(count: u16, size: usize) -> io::Result<Self> {
        if count == 0
            || size == 0
            || size > i32::MAX as usize
            || usize::from(count)
                .checked_mul(size)
                .is_none_or(|v| v > 1 << 30)
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid buffer geometry (max 1 GiB)",
            ));
        }
        let mut blocks = Vec::with_capacity(usize::from(count));
        for bid in 0..count {
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(size).map_err(Error::other)?;
            bytes.resize(size, 0u8);
            let mut lease = BufferLease::new(bid, bytes.into_boxed_slice()).expect("nonzero block");
            let address = lease.receive_space().expect("new lease").as_ptr().addr();
            blocks.push(Block {
                address,
                resident: Some(lease),
            });
        }
        Ok(Self {
            blocks: blocks.into_boxed_slice(),
            available: (0..count).rev().collect(),
            size,
            #[cfg(feature = "bench-counters")]
            audit: LeaseAudit::default(),
        })
    }

    pub fn checkout(&mut self) -> Option<BufferLease> {
        let bid = self.available.pop()?;
        self.take_bid(bid)
    }

    pub fn available(&self) -> usize {
        self.available.len()
    }

    pub fn block_bytes(&self) -> usize {
        self.size
    }

    pub fn recycle(&mut self, b: BufferLease) -> Result<(), BufferLease> {
        let bid = b.id();
        self.restore(b)?;
        self.available.push(bid);
        Ok(())
    }

    pub(crate) fn start_provided(&mut self) {
        #[cfg(feature = "bench-counters")]
        {
            self.audit.provided = true;
        }
        self.available.clear()
    }

    pub(crate) fn take_bid(&mut self, bid: u16) -> Option<BufferLease> {
        let lease = self.blocks.get_mut(usize::from(bid))?.resident.take()?;
        #[cfg(feature = "bench-counters")]
        {
            self.audit.current += 1;
            self.audit.high_water = self.audit.high_water.max(self.audit.current);
        }
        Some(lease)
    }

    pub(crate) fn writable(&mut self, bid: u16) -> *mut u8 {
        self.blocks[usize::from(bid)]
            .resident
            .as_mut()
            .expect("BID not checked out")
            .receive_space()
            .expect("pool only accepts empty leases")
            .as_mut_ptr()
    }

    pub(crate) fn restore(&mut self, mut b: BufferLease) -> Result<(), BufferLease> {
        let Some(block) = self.blocks.get_mut(usize::from(b.id())) else {
            return Err(b);
        };
        if b.capacity() != self.size
            || block.resident.is_some()
            || !b
                .receive_space()
                .is_ok_and(|s| s.as_ptr().addr() == block.address)
        {
            return Err(b);
        }
        block.resident = Some(b);
        #[cfg(feature = "bench-counters")]
        {
            self.audit.current -= 1;
        }
        Ok(())
    }
}

// For ordinary buffers the lease leaves the pool before submission. For a provided
// group it leaves on the selected CQE; kernel-held reservations are not app leases.
#[cfg(feature = "bench-counters")]
impl Drop for BufferPool {
    fn drop(&mut self) {
        eprintln!(
            "lease_evidence blocks={} bytes_each={} provided={} high_water={} live_at_drop={}",
            self.blocks.len(),
            self.size,
            self.audit.provided,
            self.audit.high_water,
            self.audit.current
        );
    }
}
