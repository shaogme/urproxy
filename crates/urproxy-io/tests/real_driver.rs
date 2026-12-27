use libc::{
    EACCES, ECONNREFUSED, EINVAL, ENOSYS, EOPNOTSUPP, EPERM, SO_SNDBUF, SOL_SOCKET, setsockopt,
    socklen_t,
};
use std::{
    env,
    io::{ErrorKind, Read, Write},
    net::{Ipv4Addr, Shutdown, TcpListener, TcpStream},
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::net::UnixStream,
    },
    ptr,
    time::{Duration, Instant},
};
use urproxy_contract::{
    Action, BufferLease, Completion, ConnId, ConnSlot, Driver, Fault, OpId, Outcome, Request, Shot,
    Status, Submit,
};
use urproxy_io::{
    BufferChoice, BufferPath, BufferPool, EngineChoice, EngineLimits, LinuxDriver, LinuxFactory,
    OperatingMode, WorkerListener,
};

fn limits() -> EngineLimits {
    EngineLimits::new(8, 16, 2, 4, 65_536).unwrap()
}

fn driver(choice: EngineChoice, buffers: BufferChoice) -> Option<LinuxDriver> {
    match LinuxFactory::new(limits(), buffers).open_driver(choice) {
        Ok(o) => {
            eprintln!(
                "EXECUTED {:?}; ring facts={:?}; downgrades={:?}",
                o.mode(),
                o.ring_facts(),
                o.downgrades()
            );
            Some(o)
        }
        Err(e)
            if choice == EngineChoice::Uring
                && env::var_os("URPROXY_REQUIRE_RING").is_none()
                && (matches!(
                    e.cause().raw_os_error(),
                    Some(EPERM | EACCES | ENOSYS | EOPNOTSUPP)
                ) || buffers == BufferChoice::Provided
                    && e.cause().raw_os_error() == Some(EINVAL)) =>
        {
            eprintln!("NOT EXECUTED (runtime capability): {e}");
            None
        }
        Err(e) => panic!("required driver failed startup: {e}"),
    }
}

fn accept(d: &mut LinuxDriver, owner: ConnId, act: Action) -> OpId {
    match d.submit(Request { owner, action: act }) {
        Submit::Accepted(t) => t,
        r => panic!("submit: {r:?}"),
    }
}

fn next(d: &mut LinuxDriver) -> Completion<OwnedFd> {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(c) = d.poll_completion() {
            assert_eq!(c.status, Status::Final);
            return c;
        }
        d.wait(
            end.checked_duration_since(Instant::now())
                .expect("completion deadline"),
        )
        .unwrap();
    }
}

fn got(d: &mut LinuxDriver, t: OpId) -> Outcome<OwnedFd> {
    let c = next(d);
    assert_eq!(c.ticket, t);
    c.outcome
}

fn owner(i: u32) -> ConnId {
    ConnSlot::new(i).activate().unwrap()
}

fn traffic(d: &mut LinuxDriver) {
    let l = WorkerListener::bind((Ipv4Addr::LOCALHOST, 0).into(), 16).unwrap();
    let addr = l.local_addr().unwrap();
    let id = owner(5);
    d.attach(id, l.into()).unwrap();
    let a = accept(d, id, Action::Accept(Shot::Single));
    assert!(matches!(d.detach(id), Err(Fault::Busy)));
    let t = accept(d, owner(6), Action::Connect(addr));
    let c1 = next(d);
    let c2 = next(d);
    let (a_res, c_res) = if c1.ticket == a { (c1, c2) } else { (c2, c1) };
    assert_eq!(a_res.ticket, a);
    assert_eq!(c_res.ticket, t);
    let Outcome::Accepted(s) = a_res.outcome else {
        panic!("{:?}", a_res.outcome)
    };
    let Outcome::Connected(c) = c_res.outcome else {
        panic!("{:?}", c_res.outcome)
    };
    let mut peer = TcpStream::from(s);
    let upstream = TcpStream::from(c);
    assert!(
        peer.nodelay().unwrap(),
        "accepted TCP socket coalesces short writes"
    );
    assert!(
        upstream.nodelay().unwrap(),
        "connected TCP socket coalesces short writes"
    );
    peer.set_nonblocking(false).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    drop(d.detach(id).unwrap());
    d.attach(id, upstream.into()).unwrap();
    let selected = d.mode() == OperatingMode::Ring(BufferPath::Provided);
    // More revolutions than the provided descriptor count, forcing BID recycling and ring wrap.
    for byte in 1..12 {
        let recv = if selected {
            Action::ReceiveSelected(Shot::Single)
        } else {
            Action::Receive(d.checkout().unwrap())
        };
        let t = accept(d, id, recv);
        assert!(matches!(
            d.submit(Request {
                owner: id,
                action: Action::Receive(BufferLease::new(17, Box::new([0; 4])).unwrap())
            }),
            Submit::WouldBlock(_)
        ));
        peer.write_all(&[byte]).unwrap();
        let Outcome::Received(b) = got(d, t) else {
            panic!("read completion")
        };
        assert_eq!(b.readable(), &[byte]);
        let t = accept(d, id, Action::Send(b));
        let Outcome::Sent {
            mut buffer,
            written,
        } = got(d, t)
        else {
            panic!("send")
        };
        assert_eq!(written, 1);
        let mut reply = [0u8; 1];
        peer.read_exact(&mut reply).unwrap();
        assert_eq!(reply, [byte]);
        buffer.clear();
        d.recycle(buffer).unwrap();
    }
    peer.shutdown(Shutdown::Write).unwrap();
    let action = if selected {
        Action::ReceiveSelected(Shot::Single)
    } else {
        Action::Receive(d.checkout().unwrap())
    };
    let t = accept(d, id, action);
    match got(d, t) {
        Outcome::SelectedEof if selected => {}
        Outcome::Received(b) => {
            assert!(b.readable().is_empty());
            d.recycle(b).unwrap();
        }
        other => panic!("EOF: {other:?}"),
    }
    drop(d.detach(id).unwrap());
}

fn controls(d: &mut LinuxDriver) {
    let mut slot = ConnSlot::new(2);
    let old = slot.activate().unwrap();
    let (a, _peer) = UnixStream::pair().unwrap();
    d.attach(old, a.into()).unwrap();
    let b = BufferLease::new(42, Box::new([0; 8])).unwrap();
    let recv = accept(d, old, Action::Receive(b));
    d.wait(Duration::ZERO).unwrap();
    let cancel = accept(d, old, Action::Cancel(recv));
    let mut seen = [false; 2];
    for _ in 0..2 {
        let c = next(d);
        assert_eq!(c.owner, old);
        match c.outcome {
            Outcome::CancelAcknowledged => {
                assert_eq!(c.ticket, cancel);
                seen[0] = true
            }
            Outcome::Failed {
                reason: Fault::Cancelled,
                buffer: Some(b),
            } => {
                assert_eq!(c.ticket, recv);
                assert_eq!(b.id(), 42);
                seen[1] = true
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(seen, [true; 2]);
    // Reuse the same slot; acknowledgements for old tickets cannot affect the replacement.
    drop(d.detach(old).unwrap());
    assert!(slot.retire(old));
    let new = slot.activate().unwrap();
    let (s, _p) = UnixStream::pair().unwrap();
    d.attach(new, s.into()).unwrap();
    let c = accept(d, old, Action::Cancel(recv));
    assert!(matches!(
        got(d, c),
        Outcome::Failed {
            reason: Fault::Os(_),
            buffer: None
        }
    ));
    assert!(matches!(d.detach(old), Err(Fault::Unbound)));
    let t = accept(d, new, Action::Wake);
    d.wake_handle().unwrap().notify().unwrap();
    assert!(matches!(got(d, t), Outcome::Woken));
    let deadline = d.now().after(500).unwrap();
    let t = accept(d, new, Action::Timeout(deadline));
    assert!(matches!(got(d, t), Outcome::Elapsed));
    assert!(deadline.is_due(d.now()));
}

#[test]
fn real_epoll_contract() {
    let mut d = driver(EngineChoice::Epoll, BufferChoice::Pool).unwrap();
    traffic(&mut d);
    controls(&mut d);
}

#[test]
fn real_ring_pool_contract() {
    if let Some(mut d) = driver(EngineChoice::Uring, BufferChoice::Pool) {
        traffic(&mut d);
        controls(&mut d)
    }
}

#[test]
fn real_ring_provided_contract() {
    if let Some(mut d) = driver(EngineChoice::Uring, BufferChoice::Provided) {
        traffic(&mut d);
        controls(&mut d)
    }
}

#[test]
fn bounded_pool_rejects_foreign_storage_and_returns_exact_lease() {
    let mut a = BufferPool::new(1, 8).unwrap();
    let mut b = BufferPool::new(1, 8).unwrap();
    let ours = a.checkout().unwrap();
    let theirs = b.checkout().unwrap();
    assert!(a.checkout().is_none());
    b.recycle(a.recycle(theirs).unwrap_err()).unwrap();
    a.recycle(ours).unwrap();
    assert_eq!(a.available(), 1);
    assert_eq!(b.available(), 1);
}

#[test]
fn explicit_mode_never_masks_invalid_configuration() {
    assert!(EngineLimits::new(0, 4, 1, 2, 1).is_err());
    let f = LinuxFactory::new(
        EngineLimits::new(1, 4, 1, 3, 80).unwrap(),
        BufferChoice::Provided,
    );
    assert!(f.open_driver(EngineChoice::Auto).is_err());
    assert!(f.open_driver(EngineChoice::Epoll).is_err());
    let d = driver(EngineChoice::Auto, BufferChoice::Auto).unwrap();
    assert!(EngineChoice::Auto.permits(Some(d.mode())));
}

#[test]
fn short_write_preserves_tail_and_negative_connect_is_not_success() {
    let mut d = driver(EngineChoice::Epoll, BufferChoice::Pool).unwrap();
    let (s, _p) = UnixStream::pair().unwrap();
    let small = 1024i32;
    // SAFETY: setsockopt copies a single integer from small before returning.
    assert_eq!(
        unsafe {
            setsockopt(
                s.as_raw_fd(),
                SOL_SOCKET,
                SO_SNDBUF,
                ptr::from_ref(&small).cast(),
                size_of::<i32>() as socklen_t,
            )
        },
        0
    );
    let id = owner(1);
    d.attach(id, s.into()).unwrap();
    let mut b = d.checkout().unwrap();
    let len = b.capacity();
    b.receive_space().unwrap().fill(0xfe);
    b.set_received(len).unwrap();
    let t = accept(&mut d, id, Action::Send(b));
    let Outcome::Sent { buffer, written } = got(&mut d, t) else {
        panic!("send")
    };
    assert!((1..len).contains(&written));
    assert_eq!(buffer.readable().len(), len - written);
    assert!(buffer.readable().iter().all(|v| *v == 0xfe));
    let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    let t = accept(&mut d, owner(2), Action::Connect(addr));
    assert!(
        matches!(got(&mut d,t),Outcome::Failed{reason:Fault::Os(n),..} if n.get()==ECONNREFUSED as u32)
    );
}

#[test]
fn selected_credit_is_reserved_before_the_kernel_selects_a_bid() {
    let Some(mut d) = driver(EngineChoice::Uring, BufferChoice::Provided) else {
        return;
    };
    let mut peers = Vec::new();
    let mut targets = Vec::new();
    for i in 0..5 {
        let (s, p) = UnixStream::pair().unwrap();
        peers.push(p);
        d.attach(owner(i), s.into()).unwrap();
        if i < 4 {
            targets.push(accept(
                &mut d,
                owner(i),
                Action::ReceiveSelected(Shot::Single),
            ))
        }
    }
    assert_eq!(d.available_receive_buffers(), 0);
    assert!(matches!(
        d.submit(Request {
            owner: owner(4),
            action: Action::ReceiveSelected(Shot::Single)
        }),
        Submit::WouldBlock(_)
    ));
    d.wait(Duration::ZERO).unwrap();
    let cancel = accept(&mut d, owner(0), Action::Cancel(targets[0]));
    let mut retired = false;
    for _ in 0..2 {
        let c = next(&mut d);
        if c.ticket == cancel {
            assert!(matches!(c.outcome, Outcome::CancelAcknowledged))
        } else {
            assert_eq!(c.ticket, targets[0]);
            let Outcome::Failed {
                reason: Fault::Cancelled,
                buffer,
            } = c.outcome
            else {
                panic!("cancelled target")
            };
            if let Some(mut b) = buffer {
                b.clear();
                d.recycle(b).unwrap()
            }
            retired = true
        }
    }
    assert!(retired);
    assert_eq!(d.available_receive_buffers(), 1);
    // Dropping with three kernel reads still pending cancels, drains every original, then unregisters.
    drop(d);
    for mut peer in peers {
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        assert_eq!(peer.read(&mut [0; 1]).unwrap(), 0)
    }
}

#[test]
fn capacity_includes_ready_work_and_retains_control_headroom() {
    let f = LinuxFactory::new(
        EngineLimits::new(4, 3, 1, 2, 8).unwrap(),
        BufferChoice::Pool,
    );
    let mut d = f.open_driver(EngineChoice::Epoll).unwrap();
    for i in 0..2 {
        let (s, mut p) = UnixStream::pair().unwrap();
        d.attach(owner(i), s.into()).unwrap();
        p.write_all(&[1]).unwrap();
        let lease = d.checkout().unwrap();
        accept(&mut d, owner(i), Action::Receive(lease));
    }
    let extra = BufferLease::new(61, Box::new([0; 5])).unwrap();
    let Submit::WouldBlock(Request {
        action: Action::Receive(back),
        ..
    }) = d.submit(Request {
        owner: owner(0),
        action: Action::Receive(extra),
    })
    else {
        panic!("data consumed control capacity")
    };
    assert_eq!(back.id(), 61);
    assert_eq!(back.capacity(), 5);
    let t = accept(&mut d, owner(0), Action::Wake);
    d.wake_handle().unwrap().notify().unwrap();
    assert!(matches!(
        d.submit(Request {
            owner: owner(0),
            action: Action::Cancel(t)
        }),
        Submit::WouldBlock(_)
    ));
    for _ in 0..2 {
        assert!(matches!(next(&mut d).outcome, Outcome::Received(_)))
    }
    assert!(matches!(got(&mut d, t), Outcome::Woken));
}

#[test]
fn dropping_a_driver_with_queued_and_submitted_pool_buffers_closes_only_owned_fds() {
    for choice in [EngineChoice::Epoll, EngineChoice::Uring] {
        let Some(mut d) = driver(choice, BufferChoice::Pool) else {
            continue;
        };
        let mut peers = Vec::new();
        for i in 0..2 {
            let (a, b) = UnixStream::pair().unwrap();
            d.attach(owner(i), a.into()).unwrap();
            peers.push(b);
            let block = d.checkout().unwrap();
            accept(&mut d, owner(i), Action::Receive(block));
            if i == 0 {
                d.wait(Duration::ZERO).unwrap()
            }
        }
        drop(d);
        for mut p in peers {
            p.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            assert_eq!(p.read(&mut [0; 1]).unwrap(), 0)
        }
    }
}

#[test]
fn already_queued_old_receive_is_not_routed_to_the_replacement() {
    for choice in [EngineChoice::Epoll, EngineChoice::Uring] {
        let Some(mut d) = driver(choice, BufferChoice::Pool) else {
            continue;
        };
        let mut slot = ConnSlot::new(2);
        let old = slot.activate().unwrap();
        let (s, mut p) = UnixStream::pair().unwrap();
        d.attach(old, s.into()).unwrap();
        let block = d.checkout().unwrap();
        let t = accept(&mut d, old, Action::Receive(block));
        p.write_all(b"old").unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while d.inflight() > 0 {
            d.wait(deadline.checked_duration_since(Instant::now()).unwrap())
                .unwrap()
        }
        drop(d.detach(old).unwrap());
        assert!(slot.retire(old));
        let new = slot.activate().unwrap();
        let (s, _p) = UnixStream::pair().unwrap();
        d.attach(new, s.into()).unwrap();
        let c = next(&mut d);
        assert_eq!(c.ticket, t);
        assert_eq!(c.owner, old);
        assert_ne!(c.owner, new);
        let Outcome::Received(mut b) = c.outcome else {
            panic!("old data")
        };
        assert_eq!(b.readable(), b"old");
        b.clear();
        d.recycle(b).unwrap();
        assert!(d.detach(new).is_ok());
    }
}

#[test]
fn reuseport_binds_two_worker_owned_listeners_without_changing_host_settings() {
    let addr = (Ipv4Addr::LOCALHOST, 0).into();
    let a = WorkerListener::bind(addr, 16).unwrap();
    let addr = a.local_addr().unwrap();
    let b = WorkerListener::bind(addr, 16).unwrap();
    assert_eq!(b.local_addr().unwrap(), addr);
    assert!(WorkerListener::bind(addr, 0).is_err());
    assert_eq!(a.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

#[test]
fn an_unwritable_socket_still_progresses_its_independent_read_lane() {
    for choice in [EngineChoice::Epoll, EngineChoice::Uring] {
        let Some(mut d) = driver(choice, BufferChoice::Pool) else {
            continue;
        };
        let (mut local, mut peer) = UnixStream::pair().unwrap();
        local.set_nonblocking(true).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let fill = [0x87u8; 8192];
        let mut backlog = 0;
        loop {
            match local.write(&fill) {
                Ok(n) => {
                    assert!(n > 0);
                    backlog += n
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            }
        }
        assert!(backlog > 0);
        let id = owner(1);
        d.attach(id, local.into()).unwrap();
        let mut outgoing = d.checkout().unwrap();
        outgoing.receive_space().unwrap()[0] = 0x55;
        outgoing.set_received(1).unwrap();
        let send = accept(&mut d, id, Action::Send(outgoing));
        let incoming = d.checkout().unwrap();
        let recv = accept(&mut d, id, Action::Receive(incoming));
        d.wait(Duration::ZERO).unwrap();
        peer.write_all(&[0xab]).unwrap();
        let outcome = got(&mut d, recv);
        assert!(matches!(outcome,Outcome::Received(ref b) if b.readable()==[0xab]));
        let mut scratch = [0u8; 8192];
        while backlog > 0 {
            let n = backlog.min(scratch.len());
            peer.read_exact(&mut scratch[..n]).unwrap();
            assert!(scratch[..n].iter().all(|v| *v == 0x87));
            backlog -= n;
        }
        assert!(matches!(
            got(&mut d, send),
            Outcome::Sent { written: 1, .. }
        ));
        peer.read_exact(&mut scratch[..1]).unwrap();
        assert_eq!(scratch[0], 0x55);
    }
}
