use std::{
    num::{NonZeroU32, NonZeroUsize},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use urproxy_contract::{
    Action, BufferLease, ConnId, ConnSlot, Driver, Fault, OpId, Outcome, Request, ScriptDriver,
    ScriptError, Shot, Signal, Status, Submit, Tick,
};

#[derive(Debug)]
struct Socket(Arc<AtomicUsize>);

impl Drop for Socket {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn driver<S>(limit: usize) -> ScriptDriver<S> {
    ScriptDriver::new(NonZeroUsize::new(limit).unwrap(), 1).unwrap()
}

fn buffer(id: u16) -> BufferLease {
    BufferLease::new(id, vec![0; 8].into_boxed_slice()).unwrap()
}

fn accept<S>(drv: &mut ScriptDriver<S>, owner: ConnId, action: Action) -> OpId {
    match drv.submit(Request { owner, action }) {
        Submit::Accepted(ticket) => ticket,
        _ => panic!("script refused valid operation"),
    }
}

#[test]
fn backpressure_and_rejection_return_original_resource() {
    let mut drv = driver(2);
    let id = ConnSlot::new(9).activate().unwrap();
    let b = buffer(17);
    let address = b.readable().as_ptr();
    let Submit::Failed(req, Fault::Unbound) = drv.submit(Request {
        owner: id,
        action: Action::Receive(b),
    }) else {
        panic!()
    };
    drv.attach(id, 0).unwrap();
    let first = accept(&mut drv, id, Action::Receive(buffer(1)));
    let Submit::WouldBlock(req) = drv.submit(req) else {
        panic!()
    };
    let Action::Receive(b) = req.action else {
        panic!()
    };
    assert_eq!(b.id(), 17);
    assert_eq!(b.readable().as_ptr(), address);
    assert_eq!(drv.inflight(), 1);
    let cancel = accept(&mut drv, id, Action::Cancel(first));
    assert_ne!(first, cancel);
}

#[test]
fn short_reads_and_writes_keep_only_the_remaining_span() {
    let mut drv = driver(4);
    let mut slot = ConnSlot::new(0);
    let id = slot.activate().unwrap();
    drv.attach(id, 0).unwrap();
    let ticket = accept(&mut drv, id, Action::Receive(buffer(7)));
    assert_eq!(
        drv.step(ticket, Status::More, Signal::Bytes(vec![0]))
            .unwrap_err()
            .reason,
        ScriptError::WrongSignal
    );
    assert_eq!(
        drv.step(ticket, Status::Final, Signal::Bytes(vec![0; 9]))
            .unwrap_err()
            .reason,
        ScriptError::WrongSignal
    );
    assert_eq!(drv.inflight(), 1);
    drv.step(ticket, Status::Final, Signal::Bytes(b"abcd".to_vec()))
        .unwrap();
    let Outcome::Received(b) = drv.poll_completion().unwrap().outcome else {
        panic!()
    };
    assert_eq!(b.readable(), b"abcd");
    let send = accept(&mut drv, id, Action::Send(b));
    assert_eq!(
        drv.step(send, Status::Final, Signal::Written(5))
            .unwrap_err()
            .reason,
        ScriptError::WrongSignal
    );
    drv.step(send, Status::Final, Signal::Written(1)).unwrap();
    let Outcome::Sent { buffer: b, written } = drv.poll_completion().unwrap().outcome else {
        panic!()
    };
    assert_eq!(written, 1);
    assert_eq!(b.readable(), b"bcd");
    let send = accept(&mut drv, id, Action::Send(b));
    drv.step(send, Status::Final, Signal::Written(3)).unwrap();
    let Outcome::Sent { mut buffer, .. } = drv.poll_completion().unwrap().outcome else {
        panic!()
    };
    assert_eq!(buffer.id(), 7);
    assert!(buffer.receive_space().is_ok());
    assert_eq!(drv.detach(id), Ok(0));
}

#[test]
fn cancellation_ack_never_releases_target_early_in_either_order() {
    for ack_first in [true, false] {
        let mut drv = driver(3);
        let id = ConnSlot::new(1).activate().unwrap();
        drv.attach(id, 12).unwrap();
        let read = accept(&mut drv, id, Action::Receive(buffer(3)));
        let cancel = accept(&mut drv, id, Action::Cancel(read));
        if ack_first {
            drv.step(cancel, Status::Final, Signal::CancelAck).unwrap();
            assert_eq!(drv.inflight(), 1);
            assert_eq!(drv.detach(id), Err(Fault::Busy));
        }
        drv.step(read, Status::Final, Signal::Failure(Fault::Cancelled))
            .unwrap();
        if !ack_first {
            drv.step(
                cancel,
                Status::Final,
                Signal::Failure(Fault::Os(NonZeroU32::new(2).unwrap())),
            )
            .unwrap();
        }
        let mut got_buffer = 0;
        while let Some(c) = drv.poll_completion() {
            if let Outcome::Failed {
                buffer: Some(b),
                reason,
            } = c.outcome
            {
                assert_eq!(c.ticket, read);
                assert_eq!(reason, Fault::Cancelled);
                assert_eq!(b.id(), 3);
                got_buffer += 1;
            }
        }
        assert_eq!(got_buffer, 1);
        assert_eq!(drv.inflight(), 0);
        assert_eq!(
            drv.step(read, Status::Final, Signal::CancelAck)
                .unwrap_err()
                .reason,
            ScriptError::UnknownTicket
        );
    }
}

#[test]
fn more_owns_each_accepted_socket_and_terminal_may_be_stale() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut drv = driver(4);
    let mut slot = ConnSlot::new(0);
    let old = slot.activate().unwrap();
    drv.attach(old, Socket(drops.clone())).unwrap();
    let id = accept(&mut drv, old, Action::Accept(Shot::Multiple));
    drv.step(id, Status::More, Signal::Accepted(Socket(drops.clone())))
        .unwrap();
    assert_eq!(drv.inflight(), 1);
    assert!(matches!(drv.detach(old), Err(Fault::Busy)));
    drv.step(id, Status::Final, Signal::Accepted(Socket(drops.clone())))
        .unwrap();
    drop(drv.detach(old).unwrap());
    assert!(slot.retire(old));
    let new = slot.activate().unwrap();
    drv.attach(new, Socket(drops.clone())).unwrap();
    for expected in [Status::More, Status::Final] {
        let c = drv.poll_completion().unwrap();
        assert_eq!(c.owner, old);
        assert_eq!(c.status, expected);
        assert_ne!(Some(c.owner), slot.current());
        assert!(matches!(c.outcome, Outcome::Accepted(_)));
        drop(c);
    }
    assert_eq!(drops.load(Ordering::SeqCst), 3);
    assert!(drv.poll_completion().is_none());
}

#[test]
fn provided_receive_has_one_lease_per_selected_buffer_not_per_ticket() {
    let mut drv = driver(4);
    let id = ConnSlot::new(0).activate().unwrap();
    drv.attach(id, ()).unwrap();
    let op = accept(&mut drv, id, Action::ReceiveSelected(Shot::Multiple));
    drv.step(op, Status::More, Signal::Selected(buffer(5)))
        .unwrap();
    drv.step(op, Status::Final, Signal::Failure(Fault::Cancelled))
        .unwrap();
    let Outcome::Received(b) = drv.poll_completion().unwrap().outcome else {
        panic!()
    };
    assert_eq!(b.id(), 5);
    let Outcome::Failed { buffer: None, .. } = drv.poll_completion().unwrap().outcome else {
        panic!()
    };
    assert_eq!(drv.inflight(), 0);
}

#[test]
fn ready_queue_is_bounded_and_timeout_waits_for_virtual_clock() {
    let mut drv = driver::<()>(2);
    let id = ConnSlot::new(0).activate().unwrap();
    let deadline = Tick::default().after(100).unwrap();
    let timer = accept(&mut drv, id, Action::Timeout(deadline));
    assert_eq!(
        drv.step(timer, Status::Final, Signal::Timer)
            .unwrap_err()
            .reason,
        ScriptError::NotDue
    );
    drv.advance(100).unwrap();
    drv.step(timer, Status::Final, Signal::Timer).unwrap();
    let wake = accept(&mut drv, id, Action::Wake);
    drv.step(wake, Status::Final, Signal::Wake).unwrap();
    let last = accept(&mut drv, id, Action::Wake);
    assert_eq!(
        drv.step(last, Status::Final, Signal::Wake)
            .unwrap_err()
            .reason,
        ScriptError::QueueFull
    );
    assert_eq!(drv.inflight(), 1);
    assert_eq!(drv.poll_completion().unwrap().ticket, timer);
    drv.step(last, Status::Final, Signal::Wake).unwrap();
    assert_eq!(drv.poll_completion().unwrap().ticket, wake);
    assert_eq!(drv.poll_completion().unwrap().ticket, last);
}

#[test]
fn independent_operations_complete_in_explicit_not_submission_order() {
    let mut drv = driver(5);
    let a = ConnSlot::new(0).activate().unwrap();
    let b = ConnSlot::new(1).activate().unwrap();
    let endpoint = "127.0.0.1:80".parse().unwrap();
    let first = accept(&mut drv, a, Action::Connect(endpoint));
    let second = accept(&mut drv, b, Action::Connect(endpoint));
    drv.step(second, Status::Final, Signal::Connected(2))
        .unwrap();
    drv.step(first, Status::Final, Signal::Connected(1))
        .unwrap();
    let c = drv.poll_completion().unwrap();
    assert_eq!((c.owner, c.ticket), (b, second));
    assert!(matches!(c.outcome, Outcome::Connected(2)));
    let c = drv.poll_completion().unwrap();
    assert_eq!((c.owner, c.ticket), (a, first));
}

#[test]
fn refused_event_keeps_the_socket_for_retry() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut d = driver(2);
    let id = ConnSlot::new(0).activate().unwrap();
    d.attach(id, Socket(drops.clone())).unwrap();
    let op = accept(&mut d, id, Action::Accept(Shot::Multiple));
    for _ in 0..2 {
        d.step(op, Status::More, Signal::Accepted(Socket(drops.clone())))
            .unwrap();
    }
    let rejected = d
        .step(op, Status::Final, Signal::Accepted(Socket(drops.clone())))
        .unwrap_err();
    assert_eq!(rejected.reason, ScriptError::QueueFull);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(d.poll_completion());
    d.step(op, Status::Final, rejected.signal).unwrap();
    drop(d);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
}

#[test]
fn one_read_and_one_write_can_coexist_without_a_second_read_or_write() {
    let mut d = driver(8);
    let id = ConnSlot::new(0).activate().unwrap();
    d.attach(id, ()).unwrap();
    accept(&mut d, id, Action::Receive(buffer(1)));
    assert!(matches!(
        d.submit(Request {
            owner: id,
            action: Action::ReceiveSelected(Shot::Single)
        }),
        Submit::WouldBlock(_)
    ));
    let mut a = buffer(2);
    a.set_received(1).unwrap();
    accept(&mut d, id, Action::Send(a));
    let mut b = buffer(3);
    b.set_received(1).unwrap();
    assert!(matches!(
        d.submit(Request {
            owner: id,
            action: Action::Send(b)
        }),
        Submit::WouldBlock(_)
    ));
    assert_eq!(d.inflight(), 2);
}

#[test]
fn selected_eof_without_a_bid_returns_no_fictitious_lease() {
    let mut s = ScriptDriver::<u8>::new(NonZeroUsize::new(4).unwrap(), 1).unwrap();
    let id = ConnSlot::new(0).activate().unwrap();
    s.attach(id, 7).unwrap();
    let Submit::Accepted(t) = s.submit(Request {
        owner: id,
        action: Action::ReceiveSelected(Shot::Single),
    }) else {
        panic!("admission")
    };
    assert!(s.step(t, Status::More, Signal::SelectedEof).is_err());
    s.step(t, Status::Final, Signal::SelectedEof).unwrap();
    assert!(matches!(
        s.poll_completion().unwrap().outcome,
        Outcome::SelectedEof
    ));
    assert_eq!(s.detach(id), Ok(7));
}
