use crate::{
    BackendFactory, BufferPath, EngineChoice, EngineLimits, LinuxDriver, OperatingMode,
    probe::Qualification,
};
use libc::{EACCES, EINVAL, ENOSYS, EOPNOTSUPP, EPERM};
use std::{
    error::Error as StdError,
    fmt::{self, Display, Formatter},
    io::{Error, ErrorKind},
};

/// Auto tries provided single-shot, ordinary ring, then epoll. Explicit Provided
/// is a requirement: benchmarks cannot accidentally mislabel a fallback result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BufferChoice {
    Auto,
    Pool,
    Provided,
}

#[derive(Debug)]
pub struct StartupError {
    mode: OperatingMode,
    source: Error,
}

impl StartupError {
    pub fn mode(&self) -> OperatingMode {
        self.mode
    }

    pub fn cause(&self) -> &Error {
        &self.source
    }

    fn unavailable(&self) -> bool {
        matches!(
            self.source.raw_os_error(),
            Some(EPERM | EACCES | ENOSYS | EOPNOTSUPP)
        ) || self.mode == OperatingMode::Ring(BufferPath::Provided)
            && self.source.raw_os_error() == Some(EINVAL)
    }
}

impl Display for StartupError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} startup: {}", self.mode, self.source)
    }
}

impl StdError for StartupError {}

#[derive(Clone, Copy)]
pub struct LinuxFactory {
    limits: EngineLimits,
    buffers: BufferChoice,
}

impl LinuxFactory {
    pub const fn new(limits: EngineLimits, buffers: BufferChoice) -> Self {
        Self { limits, buffers }
    }

    fn attempt(self, mode: OperatingMode) -> Result<LinuxDriver, StartupError> {
        let mut driver =
            LinuxDriver::open(mode, self.limits).map_err(|source| StartupError { mode, source })?;
        if matches!(mode, OperatingMode::Ring(_)) {
            Qualification::qualify(&mut driver).map_err(|source| StartupError { mode, source })?
        }
        Ok(driver)
    }

    pub fn open_driver(self, choice: EngineChoice) -> Result<LinuxDriver, StartupError> {
        self.select(choice, |m| self.attempt(m))
            .map(|(mut driver, downgrades)| {
                driver.record_downgrades(downgrades);
                driver
            })
    }

    fn select<T>(
        self,
        choice: EngineChoice,
        mut attempt: impl FnMut(OperatingMode) -> Result<T, StartupError>,
    ) -> Result<(T, Vec<StartupError>), StartupError> {
        let mut downgrades = Vec::new();
        let provided = OperatingMode::Ring(BufferPath::Provided);
        if choice == EngineChoice::Epoll && self.buffers == BufferChoice::Provided {
            return Err(StartupError {
                mode: OperatingMode::Epoll,
                source: Error::new(ErrorKind::InvalidInput, "epoll has no provided buffer ring"),
            });
        }
        let geometry_ok = self.limits.blocks().is_power_of_two() && self.limits.blocks() <= 32768;
        if self.buffers == BufferChoice::Provided && !geometry_ok {
            return Err(StartupError {
                mode: provided,
                source: Error::new(
                    ErrorKind::InvalidInput,
                    "provided blocks must be power of two <=32768",
                ),
            });
        }
        if choice != EngineChoice::Epoll && self.buffers != BufferChoice::Pool && geometry_ok {
            match attempt(provided) {
                Ok(driver) => return Ok((driver, downgrades)),
                Err(e) if self.buffers == BufferChoice::Auto && e.unavailable() => {
                    downgrades.push(e)
                }
                Err(e) => return Err(e),
            }
        } else if choice != EngineChoice::Epoll
            && self.buffers == BufferChoice::Auto
            && !geometry_ok
        {
            downgrades.push(StartupError {
                mode: provided,
                source: Error::new(
                    ErrorKind::Unsupported,
                    "pool geometry is incompatible with a provided ring",
                ),
            });
        }
        if choice != EngineChoice::Epoll {
            match attempt(OperatingMode::Ring(BufferPath::Pool)) {
                Ok(driver) => return Ok((driver, downgrades)),
                Err(e) if choice == EngineChoice::Auto && e.unavailable() => downgrades.push(e),
                Err(e) => return Err(e),
            }
        }
        attempt(OperatingMode::Epoll).map(|driver| (driver, downgrades))
    }
}

impl BackendFactory for LinuxFactory {
    type Backend = LinuxDriver;
    type Error = StartupError;

    fn open(&self, choice: EngineChoice) -> Result<(OperatingMode, LinuxDriver), StartupError> {
        self.open_driver(choice)
            .map(|driver| (driver.mode(), driver))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BufferChoice, BufferPath, EngineChoice, EngineLimits, Error, LinuxFactory, OperatingMode,
        StartupError,
    };
    use libc::{EINVAL, ENOMEM, EPERM};

    fn pretend(
        choice: EngineChoice,
        provided: i32,
        pool: i32,
    ) -> (Vec<OperatingMode>, Result<OperatingMode, StartupError>) {
        let f = LinuxFactory::new(
            EngineLimits::new(2, 4, 1, 2, 64).unwrap(),
            BufferChoice::Auto,
        );
        let mut tried = Vec::new();
        let result = f.select(choice, |mode| {
            tried.push(mode);
            let errno = match mode {
                OperatingMode::Ring(BufferPath::Provided) => provided,
                OperatingMode::Ring(BufferPath::Pool) => pool,
                OperatingMode::Epoll => 0,
            };
            if errno == 0 {
                Ok(mode)
            } else {
                Err(StartupError {
                    mode,
                    source: Error::from_raw_os_error(errno),
                })
            }
        });
        (
            tried,
            result.map(|(mode, failures)| {
                assert!(failures.len() < 3);
                mode
            }),
        )
    }

    #[test]
    fn fallback_is_ordered_limited_to_unavailable_and_strict_ring_never_becomes_epoll() {
        let provided = OperatingMode::Ring(BufferPath::Provided);
        let pool = OperatingMode::Ring(BufferPath::Pool);
        let (tried, result) = pretend(EngineChoice::Auto, EINVAL, 0);
        assert_eq!(tried, [provided, pool]);
        assert_eq!(result.unwrap(), pool);
        let (tried, result) = pretend(EngineChoice::Auto, EPERM, EPERM);
        assert_eq!(tried, [provided, pool, OperatingMode::Epoll]);
        assert_eq!(result.unwrap(), OperatingMode::Epoll);
        let (tried, result) = pretend(EngineChoice::Uring, EPERM, EPERM);
        assert_eq!(tried, [provided, pool]);
        assert!(result.is_err());
        let (tried, result) = pretend(EngineChoice::Auto, ENOMEM, 0);
        assert_eq!(tried, [provided]);
        assert_eq!(result.unwrap_err().cause().raw_os_error(), Some(ENOMEM));
    }
}
