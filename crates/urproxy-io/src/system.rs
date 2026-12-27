use std::{
    io::{self, Error, ErrorKind},
    mem::{size_of, size_of_val},
    net::{SocketAddr, TcpListener, TcpStream},
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    ptr,
    time::Duration,
};

use libc::{
    AF_INET, AF_INET6, EFD_CLOEXEC, EFD_NONBLOCK, F_GETFL, F_SETFL, MSG_DONTWAIT, MSG_NOSIGNAL,
    MSG_PEEK, O_NONBLOCK, SO_ERROR, SO_REUSEADDR, SO_REUSEPORT, SOCK_CLOEXEC, SOCK_NONBLOCK,
    SOCK_STREAM, SOL_SOCKET, accept4, bind, connect, eventfd, fcntl, getsockopt, in_addr, in6_addr,
    listen, read, recv, send, setsockopt, sockaddr, sockaddr_in, sockaddr_in6, socket, socklen_t,
    write,
};

pub(crate) enum Address {
    V4(sockaddr_in),
    V6(sockaddr_in6),
}

impl Address {
    pub(crate) fn new(addr: SocketAddr) -> Self {
        match addr {
            SocketAddr::V4(a) => Self::V4(sockaddr_in {
                sin_family: AF_INET as _,
                sin_port: a.port().to_be(),
                sin_addr: in_addr {
                    s_addr: u32::from_ne_bytes(a.ip().octets()),
                },
                sin_zero: [0; 8],
            }),
            SocketAddr::V6(a) => Self::V6(sockaddr_in6 {
                sin6_family: AF_INET6 as _,
                sin6_port: a.port().to_be(),
                sin6_flowinfo: a.flowinfo().to_be(),
                sin6_addr: in6_addr {
                    s6_addr: a.ip().octets(),
                },
                sin6_scope_id: a.scope_id(),
            }),
        }
    }

    pub(crate) fn parts(&self) -> (*const sockaddr, socklen_t) {
        match self {
            Self::V4(v) => (ptr::from_ref(v).cast(), size_of_val(v) as _),
            Self::V6(v) => (ptr::from_ref(v).cast(), size_of_val(v) as _),
        }
    }
}

pub(crate) struct Sys;

impl Sys {
    pub(crate) fn idle_clean(socket: &OwnedFd) -> bool {
        let mut byte = 0u8;
        // SAFETY: a live owned socket and a writable single byte; peek never consumes input.
        let n = unsafe {
            recv(
                socket.as_raw_fd(),
                ptr::from_mut(&mut byte).cast(),
                1,
                MSG_PEEK | MSG_DONTWAIT,
            )
        };
        n < 0 && Error::last_os_error().kind() == ErrorKind::WouldBlock
    }

    pub(crate) fn cvt(n: i32) -> io::Result<i32> {
        if n == -1 {
            Err(Error::last_os_error())
        } else {
            Ok(n)
        }
    }

    pub(crate) fn new_socket(addr: SocketAddr) -> io::Result<OwnedFd> {
        let family = if addr.is_ipv4() { AF_INET } else { AF_INET6 };
        // SAFETY: socket creates an exclusively owned descriptor; negative results are not adopted.
        let sock = unsafe {
            Sys::cvt(socket(
                family,
                SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK,
                0,
            ))
            .map(|fd| OwnedFd::from_raw_fd(fd))?
        };
        // HTTP heads and leased body spans are separate sends. Set TCP_NODELAY before
        // connect, or before listen so Linux passes it to every accepted TCP socket.
        // Never change non-TCP or externally supplied descriptors in Book::bind.
        let tcp = TcpStream::from(sock);
        tcp.set_nodelay(true)?;
        Ok(tcp.into())
    }

    pub(crate) fn set_nonblock(fd: RawFd) -> io::Result<()> {
        // SAFETY: neither command takes a pointer. Preserve unrelated status flags.
        unsafe {
            let flags = Sys::cvt(fcntl(fd, F_GETFL))?;
            Sys::cvt(fcntl(fd, F_SETFL, flags | O_NONBLOCK)).map(drop)
        }
    }

    pub(crate) fn try_accept(fd: RawFd) -> io::Result<i32> {
        // SAFETY: null address pair requests no peer-address copy.
        unsafe {
            Sys::cvt(accept4(
                fd,
                ptr::null_mut(),
                ptr::null_mut(),
                SOCK_CLOEXEC | SOCK_NONBLOCK,
            ))
        }
    }

    pub(crate) fn try_connect(fd: RawFd, a: &Address) -> io::Result<i32> {
        let (ptr, len) = a.parts();
        // SAFETY: family selects the matching initialized sockaddr representation for this call.
        unsafe { Sys::cvt(connect(fd, ptr, len)) }
    }

    pub(crate) fn connect_result(fd: RawFd) -> io::Result<i32> {
        let mut err = 0i32;
        let mut len = size_of::<i32>() as socklen_t;
        // SAFETY: both pointers remain valid throughout getsockopt and the integer has full length.
        unsafe {
            Sys::cvt(getsockopt(
                fd,
                SOL_SOCKET,
                SO_ERROR,
                ptr::from_mut(&mut err).cast(),
                &mut len,
            ))?
        };
        if err == 0 {
            Ok(0)
        } else {
            Err(Error::from_raw_os_error(err))
        }
    }

    pub(crate) fn try_recv(fd: RawFd, buf: &mut [u8]) -> io::Result<i32> {
        // SAFETY: syscall only writes within this unique slice, and returns before the borrow ends.
        Sys::cvt(unsafe { recv(fd, buf.as_mut_ptr().cast(), buf.len(), 0) } as i32)
    }

    pub(crate) fn try_send(fd: RawFd, buf: &[u8]) -> io::Result<i32> {
        // SAFETY: readable slice outlives the call; MSG_NOSIGNAL prevents a peer from killing the process.
        Sys::cvt(unsafe { send(fd, buf.as_ptr().cast(), buf.len(), MSG_NOSIGNAL) } as i32)
    }
}

/// Single-worker eventfd. A clone can wake the worker from a control thread.
#[derive(Debug)]
pub struct WakeHandle(OwnedFd);

impl WakeHandle {
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: successful eventfd returns a fresh descriptor.
        unsafe {
            Sys::cvt(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK))
                .map(|fd| Self(OwnedFd::from_raw_fd(fd)))
        }
    }

    pub fn try_clone(&self) -> io::Result<Self> {
        self.0.try_clone().map(Self)
    }

    pub fn notify(&self) -> io::Result<()> {
        self.word(true)
    }

    pub(crate) fn drain(&self) -> io::Result<()> {
        self.word(false)
    }

    pub(crate) fn raw(&self) -> RawFd {
        self.0.as_raw_fd()
    }

    fn word(&self, posting: bool) -> io::Result<()> {
        let mut val = 1u64;
        loop {
            // SAFETY: eventfd always transfers a single native-endian u64.
            let n = unsafe {
                if posting {
                    write(self.raw(), ptr::from_ref(&val).cast(), 8)
                } else {
                    read(self.raw(), ptr::from_mut(&mut val).cast(), 8)
                }
            };
            if n == 8 {
                return Ok(());
            }
            let e = Error::last_os_error();
            if e.kind() == ErrorKind::Interrupted {
                continue;
            }
            if e.kind() == ErrorKind::WouldBlock && posting {
                return Ok(());
            }
            return Err(e);
        }
    }
}

impl Sys {
    pub(crate) fn millis(wait: Duration) -> i32 {
        i32::try_from(wait.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX)
    }
}

/// Prepare one nonblocking, close-on-exec listener per worker. SO_REUSEPORT
/// is set *before* bind; port zero is useful for bounded local self-tests.
pub struct WorkerListener;

impl WorkerListener {
    pub fn bind(address: SocketAddr, backlog: u32) -> io::Result<TcpListener> {
        let backlog = i32::try_from(backlog)
            .ok()
            .filter(|v| *v > 0)
            .ok_or(ErrorKind::InvalidInput)?;
        let sock = Sys::new_socket(address)?;
        let fd = sock.as_raw_fd();
        let enable = 1i32;
        let address = Address::new(address);
        let (ptr, len) = address.parts();
        // SAFETY: option values and sockaddr live throughout the respective synchronous syscalls.
        // No FD escapes on failure; only the owned socket returned by Sys::new_socket is affected.
        unsafe {
            for option in [SO_REUSEPORT, SO_REUSEADDR] {
                Sys::cvt(setsockopt(
                    fd,
                    SOL_SOCKET,
                    option,
                    ptr::from_ref(&enable).cast(),
                    size_of::<i32>() as socklen_t,
                ))?;
            }
            Sys::cvt(bind(fd, ptr, len))?;
            Sys::cvt(listen(fd, backlog))?;
        }
        Ok(TcpListener::from(sock))
    }
}
