use std::num::NonZeroU64;

use urproxy_contract::{
    BufferError, BufferLease, Clock, ConnSlot, Fault, IdError, ManualClock, OpId, ProgressWindow,
    Tick, TicketSource, TimeError,
};

#[test]
fn generation_rejects_late_retire() {
    let mut slot = ConnSlot::new(17);
    let old = slot.activate().unwrap();
    assert_eq!(slot.activate(), Err(IdError::Busy));
    assert!(slot.retire(old));
    let new = slot.activate().unwrap();
    assert_eq!(old.index(), new.index());
    assert_ne!(old.generation(), new.generation());
    assert!(!slot.retire(old));
    assert_eq!(slot.current(), Some(new));
}

#[test]
fn kernel_tickets_stop_before_aliasing() {
    let mut src = TicketSource::starting_at(NonZeroU64::MAX);
    let last = src.issue().unwrap();
    assert_eq!(last.raw(), u64::MAX);
    assert_eq!(OpId::from_raw(last.raw()), Some(last));
    assert!(OpId::from_raw(0).is_none());
    assert_eq!(src.issue(), Err(IdError::Exhausted));
    assert_eq!(src.issue(), Err(IdError::Exhausted));
}

#[test]
fn time_overflow_does_not_advance_or_rearm() {
    let mut clock = ManualClock::default();
    clock.advance(u64::MAX).unwrap();
    assert_eq!(clock.advance(1), Err(TimeError::Overflow));
    assert_eq!(clock.now().micros(), u64::MAX);
    assert!(matches!(
        ProgressWindow::new(clock.now(), 1, 1),
        Err(TimeError::Overflow)
    ));
    assert!(matches!(
        ProgressWindow::new(Tick::default(), 0, 1),
        Err(TimeError::ZeroInterval)
    ));
}

#[test]
fn progress_cannot_revive_or_extend_the_total_deadline() {
    let mut clock = ManualClock::default();
    let mut window = ProgressWindow::new(clock.now(), 6, 10).unwrap();
    clock.advance(5).unwrap();
    window.progressed(clock.now()).unwrap();
    assert_eq!(window.next_deadline().tick().micros(), 10);
    clock.advance(5).unwrap();
    assert_eq!(window.progressed(clock.now()), Err(TimeError::Expired));
    assert_eq!(window.next_deadline().tick().micros(), 10);
}

#[test]
fn buffer_bounds_and_allocation_survive_round_trip() {
    let allocation = vec![0; 4].into_boxed_slice();
    let addr = allocation.as_ptr();
    let mut b = BufferLease::new(2, allocation).unwrap();
    b.receive_space().unwrap().copy_from_slice(b"test");
    assert_eq!(b.set_received(5), Err(BufferError::OutOfBounds));
    b.set_received(4).unwrap();
    assert_eq!(b.set_received(0), Err(BufferError::AlreadyFilled));
    assert_eq!(b.consume_sent(5), Err(BufferError::OutOfBounds));
    assert_eq!(b.readable(), b"test");
    b.consume_sent(2).unwrap();
    assert_eq!(b.readable(), b"st");
    b.clear();
    assert_eq!(b.receive_space().unwrap().as_ptr(), addr);
    assert!(BufferLease::new(9, Vec::new().into_boxed_slice()).is_err());
}

#[test]
fn errors_and_clock_reversal_are_unambiguous() {
    assert_eq!(
        Fault::from_negative_result(-5),
        Some(Fault::Os(5_u32.try_into().unwrap()))
    );
    assert_eq!(Fault::from_negative_result(0), None);
    assert_eq!(Fault::from_negative_result(12), None);
    let mut w = ProgressWindow::new(Tick::from_micros(10), 4, 100).unwrap();
    assert_eq!(w.progressed(Tick::from_micros(9)), Err(TimeError::Reversed));
    assert_eq!(w.next_deadline().tick().micros(), 14);
}
