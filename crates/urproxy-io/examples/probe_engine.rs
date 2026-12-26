//! Exercise runtime qualification on this process's permissions, without starting a proxy.
use std::{
    env,
    error::Error,
    io::{Error as IoError, ErrorKind},
    process::ExitCode,
};
use urproxy_io::{BufferChoice, EngineChoice, EngineLimits, LinuxFactory};

fn probe(engine: &str, buffers: &str) -> Result<(), Box<dyn Error>> {
    let choice = match engine {
        "auto" => EngineChoice::Auto,
        "epoll" => EngineChoice::Epoll,
        "uring" => EngineChoice::Uring,
        _ => {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "engine must be auto, epoll, or uring",
            )
            .into());
        }
    };
    let buffers = match buffers {
        "auto" => BufferChoice::Auto,
        "pool" => BufferChoice::Pool,
        "provided" => BufferChoice::Provided,
        _ => {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "buffers must be auto, pool, or provided",
            )
            .into());
        }
    };
    let factory = LinuxFactory::new(EngineLimits::new(64, 64, 8, 16, 16384)?, buffers);
    let opened = factory.open_driver(choice)?;
    for reason in opened.downgrades() {
        eprintln!("downgrade: {reason}")
    }
    println!(
        "actual={:?} receive_credits={}",
        opened.mode(),
        opened.available_receive_buffers()
    );
    if let Some(info) = opened.ring_facts() {
        println!("ring={info:?}")
    }
    Ok(())
}

fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    let engine = args.next().unwrap_or_else(|| "auto".into());
    let buffers = args.next().unwrap_or_else(|| "auto".into());
    if args.next().is_some() {
        eprintln!("usage: probe_engine [auto|uring|epoll] [auto|pool|provided]");
        return ExitCode::FAILURE;
    }
    match probe(&engine, &buffers) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("not qualified: {e}");
            ExitCode::FAILURE
        }
    }
}
