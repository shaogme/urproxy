use libc::{
    SFD_CLOEXEC, SFD_NONBLOCK, SIG_BLOCK, SIG_SETMASK, SIGINT, SIGTERM, pthread_sigmask, sigaddset,
    sigemptyset, signalfd, signalfd_siginfo, sigset_t,
};
use std::{
    fs::File,
    io::{self, Error, ErrorKind, Read},
    marker::PhantomData,
    mem::{MaybeUninit, size_of},
    os::fd::FromRawFd,
    ptr,
    rc::Rc,
};

/// The daemon calls this on its sole initial thread before starting any workers.
/// All children inherit its blocked mask; only the supervisor reads the FD.
/// This guard cannot be moved to a different OS thread to restore the mask.
pub struct ShutdownSignal {
    fd: File,
    old: sigset_t,
    owner: PhantomData<Rc<()>>,
}

impl ShutdownSignal {
    pub fn listen() -> io::Result<Self> {
        let mut mask = MaybeUninit::<sigset_t>::zeroed();
        let mut old = MaybeUninit::<sigset_t>::zeroed();
        // SAFETY: Zero initialization covers any bytes that the libc wrapper does not write.
        // sigemptyset initializes the signal set; every later call receives an
        // initialized signal set and a valid output pointer for the prior mask.
        unsafe {
            if sigemptyset(mask.as_mut_ptr()) != 0 {
                return Err(Error::last_os_error());
            }
            let mut mask = mask.assume_init();
            if sigaddset(&mut mask, SIGINT) != 0 || sigaddset(&mut mask, SIGTERM) != 0 {
                return Err(Error::last_os_error());
            }
            let rc = pthread_sigmask(SIG_BLOCK, &mask, old.as_mut_ptr());
            if rc != 0 {
                return Err(Error::from_raw_os_error(rc));
            }
            let old = old.assume_init();
            let raw = signalfd(-1, &mask, SFD_CLOEXEC | SFD_NONBLOCK);
            if raw < 0 {
                let e = Error::last_os_error();
                pthread_sigmask(SIG_SETMASK, &old, ptr::null_mut());
                return Err(e);
            }
            Ok(Self {
                fd: File::from_raw_fd(raw),
                old,
                owner: PhantomData,
            })
        }
    }

    pub fn requested(&self) -> io::Result<bool> {
        let mut record = [0u8; size_of::<signalfd_siginfo>()];
        loop {
            match (&self.fd).read(&mut record) {
                Ok(n) if n == record.len() => {
                    let signal =
                        u32::from_ne_bytes(record[..4].try_into().expect("signalfd record prefix"));
                    if signal == SIGTERM as u32 || signal == SIGINT as u32 {
                        return Ok(true);
                    }
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        "unexpected signalfd signal",
                    ));
                }
                Ok(_) => return Err(ErrorKind::UnexpectedEof.into()),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }
}

impl Drop for ShutdownSignal {
    fn drop(&mut self) {
        // SAFETY: the original mask was returned by pthread_sigmask on this
        // same thread and is valid until this call returns.
        unsafe {
            pthread_sigmask(SIG_SETMASK, &self.old, ptr::null_mut());
        }
    }
}
