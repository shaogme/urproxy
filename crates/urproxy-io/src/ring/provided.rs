use io_uring::{IoUring, types::BufRingEntry};
use libc::{_SC_PAGESIZE, sysconf};
use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    io::{self, Error, ErrorKind},
    process::abort,
    ptr::{self, NonNull},
};
use urproxy_contract::BufferLease;

use crate::pool::BufferPool;

pub(super) const GROUP: u16 = 1;

/// Linux uapi io_uring_buf, with the shared tail overlay only on descriptor 0.
/// Use separate raw stores: never create an exclusive reference to the tail
/// while Linux may be reading it, including when the producer wraps to slot 0.
#[repr(C)]
struct Descriptor {
    addr: u64,
    len: u32,
    bid: u16,
    reserved: u16,
}

const _: () =
    assert!(size_of::<Descriptor>() == size_of::<BufRingEntry>() && size_of::<Descriptor>() == 16);

pub(super) struct Provided {
    memory: NonNull<Descriptor>,
    layout: Layout,
    count: u16,
    tail: u16,
    published: usize,
    reserved: usize,
    pool: BufferPool,
}

impl Provided {
    pub(super) fn register(ring: &IoUring, count: u16, size: usize) -> io::Result<Self> {
        if !count.is_power_of_two() || count > 32768 {
            return Err(Error::new(ErrorKind::InvalidInput, "buffer ring geometry"));
        }
        // SAFETY: sysconf is a read-only system query.
        let page = usize::try_from(unsafe { sysconf(_SC_PAGESIZE) }).map_err(Error::other)?;
        let layout = Layout::from_size_align(usize::from(count) * size_of::<Descriptor>(), page)
            .map_err(Error::other)?;
        let mut pool = BufferPool::new(count, size)?;
        pool.start_provided();
        // SAFETY: page-aligned zero-initialized descriptors; deallocated with exactly this layout.
        let memory = NonNull::new(unsafe { alloc_zeroed(layout) }.cast())
            .ok_or_else(|| Error::from(ErrorKind::OutOfMemory))?;
        let mut group = Self {
            memory,
            layout,
            count,
            tail: 0,
            published: 0,
            reserved: 0,
            pool,
        };
        // SAFETY: this stable mapping outlives all SQEs and remains until explicit unregister.
        unsafe {
            ring.submitter().register_buf_ring_with_flags(
                memory.as_ptr().expose_provenance() as u64,
                count,
                GROUP,
                0,
            )
        }?;
        for bid in 0..count {
            group.publish(bid)
        }
        Ok(group)
    }

    pub(super) fn credits(&self) -> usize {
        self.published - self.reserved
    }

    pub(super) fn reserve(&mut self) {
        self.reserved += 1;
    }

    pub(super) fn terminal(&mut self) {
        self.reserved = self.reserved.checked_sub(1).unwrap_or_else(|| abort());
    }

    fn publish(&mut self, bid: u16) {
        self.published += 1;
        let address = self.pool.writable(bid).expose_provenance() as u64;
        let slot = usize::from(self.tail & (self.count - 1));
        // SAFETY: initial slots, or one consumed descriptor per returned BID; at most count live
        // descriptors. CQ acquisition precedes reading returned bytes. Release tail hands these
        // fields and unique write permission to Linux. No kernel-visible payload is subsequently
        // touched until its terminal CQE names this BID.
        unsafe {
            let d = self.memory.as_ptr().add(slot);
            ptr::addr_of_mut!((*d).addr).write(address);
            ptr::addr_of_mut!((*d).len).write(self.pool.block_bytes() as u32);
            ptr::addr_of_mut!((*d).bid).write(bid);
            self.tail = self.tail.wrapping_add(1);
            BufRingEntry::publish_tail(self.memory.as_ptr().cast(), self.tail);
        }
    }

    pub(super) fn finish(&mut self, bid: u16, n: i32) -> BufferLease {
        self.published = self.published.checked_sub(1).unwrap_or_else(|| abort());
        let Some(mut lease) = self.pool.take_bid(bid) else {
            abort()
        };
        if lease.set_received(n.max(0) as usize).is_err() {
            abort()
        }
        lease
    }

    pub(super) fn bytes(&self) -> u32 {
        self.pool.block_bytes() as u32
    }

    pub(super) fn recycle(&mut self, b: BufferLease) -> Result<(), BufferLease> {
        let bid = b.id();
        self.pool.restore(b)?;
        self.publish(bid);
        Ok(())
    }
}

impl Drop for Provided {
    fn drop(&mut self) {
        // SAFETY: registration failed or the enclosing Ring explicitly unregistered this
        // group after draining every terminal; registration never owns the userspace allocation.
        unsafe { dealloc(self.memory.as_ptr().cast(), self.layout) }
    }
}
