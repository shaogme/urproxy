use crate::{BufferPath, LinuxDriver, OperatingMode};
use std::{
    io::{self, Error, ErrorKind, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    os::fd::OwnedFd,
    time::{Duration, Instant},
};
use urproxy_contract::{
    Action, BufferLease, Completion, ConnId, ConnSlot, Driver, Fault, OpId, Outcome, Request, Shot,
    Status, Submit,
};

fn mismatch() -> Error {
    Error::new(
        ErrorKind::InvalidData,
        "unexpected local completion during ring qualification",
    )
}

fn submit(d: &mut LinuxDriver, owner: ConnId, action: Action) -> io::Result<OpId> {
    match d.submit(Request { owner, action }) {
        Submit::Accepted(t) => Ok(t),
        _ => Err(mismatch()),
    }
}

fn next(d: &mut LinuxDriver) -> io::Result<Completion<OwnedFd>> {
    let end = Instant::now() + Duration::from_secs(2);
    loop {
        if let Some(c) = d.try_poll_completion()? {
            return Ok(c);
        }
        let Some(left) = end.checked_duration_since(Instant::now()) else {
            return Err(ErrorKind::TimedOut.into());
        };
        d.wait(left)?;
    }
}

fn expect(d: &mut LinuxDriver, owner: ConnId, action: Action) -> io::Result<Outcome<OwnedFd>> {
    let t = submit(d, owner, action)?;
    let c = next(d)?;
    if c.ticket != t || c.owner != owner || c.status != Status::Final {
        return Err(mismatch());
    }
    match c.outcome {
        Outcome::Failed {
            reason: Fault::Os(n),
            ..
        } => Err(Error::from_raw_os_error(n.get() as i32)),
        other => Ok(other),
    }
}

fn receive_probe(
    d: &mut LinuxDriver,
    id: ConnId,
    peer: &mut TcpStream,
    selected: bool,
) -> io::Result<()> {
    peer.write_all(b"R")?;
    let recv = if selected {
        Action::ReceiveSelected(Shot::Single)
    } else {
        Action::Receive(BufferLease::new(0, Box::new([0u8; 1])).expect("probe block"))
    };
    let Outcome::Received(mut b) = expect(d, id, recv)? else {
        return Err(mismatch());
    };
    if b.readable() != b"R" {
        return Err(mismatch());
    }
    let Outcome::Sent { buffer, written: 1 } = expect(d, id, Action::Send(b))? else {
        return Err(mismatch());
    };
    b = buffer;
    let mut reply = [0; 1];
    peer.read_exact(&mut reply)?;
    if reply != *b"R" {
        return Err(mismatch());
    }
    if selected {
        b.clear();
        d.recycle(b).map_err(|_| mismatch())?
    }
    Ok(())
}

fn control_probe(d: &mut LinuxDriver, id: ConnId) -> io::Result<()> {
    let target = submit(d, id, Action::Wake)?;
    d.wait(Duration::ZERO)?;
    let cancel = submit(d, id, Action::Cancel(target))?;
    let mut seen = [false; 2];
    for _ in 0..2 {
        let c = next(d)?;
        if c.owner != id || c.status != Status::Final {
            return Err(mismatch());
        }
        match c.outcome {
            Outcome::CancelAcknowledged if c.ticket == cancel => seen[0] = true,
            Outcome::Failed {
                reason: Fault::Cancelled,
                buffer: None,
            } if c.ticket == target => seen[1] = true,
            Outcome::Failed {
                reason: Fault::Os(n),
                ..
            } => return Err(Error::from_raw_os_error(n.get() as i32)),
            _ => return Err(mismatch()),
        }
    }
    if seen != [true; 2] {
        return Err(mismatch());
    }
    d.wake_handle()?.notify()?;
    if !matches!(expect(d, id, Action::Wake)?, Outcome::Woken) {
        return Err(mismatch());
    }
    let end = d.now().after(300).map_err(|_| mismatch())?;
    if !matches!(expect(d, id, Action::Timeout(end))?, Outcome::Elapsed) || !end.is_due(d.now()) {
        return Err(mismatch());
    }
    Ok(())
}

/// No public origin or configured application port participates. The finite
/// transfer checks actual completion flags/lengths and syscall combinations
/// rather than trusting kernel release numbers or a successful register_probe.
pub(crate) struct Qualification;

impl Qualification {
    pub(crate) fn qualify(d: &mut LinuxDriver) -> io::Result<()> {
        let id = ConnSlot::new(0).activate().expect("first generation");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let addr = listener.local_addr()?;
        d.attach(id, listener.into()).map_err(|_| mismatch())?;
        let Outcome::Connected(client) = expect(d, id, Action::Connect(addr))? else {
            return Err(mismatch());
        };
        let Outcome::Accepted(peer) = expect(d, id, Action::Accept(Shot::Single))? else {
            return Err(mismatch());
        };
        drop(d.detach(id).map_err(|_| mismatch())?);
        d.attach(id, client).map_err(|_| mismatch())?;
        let mut peer = TcpStream::from(peer);
        peer.set_nonblocking(false)?;
        peer.set_read_timeout(Some(Duration::from_secs(2)))?;
        peer.set_write_timeout(Some(Duration::from_secs(2)))?;
        receive_probe(d, id, &mut peer, false)?;
        if d.mode() == OperatingMode::Ring(BufferPath::Provided) {
            receive_probe(d, id, &mut peer, true)?
        }
        control_probe(d, id)?;
        drop(d.detach(id).map_err(|_| mismatch())?);
        Ok(())
    }
}
