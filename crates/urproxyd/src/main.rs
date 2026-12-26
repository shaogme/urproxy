//! Phase-zero entry point: validate a configuration without opening any sockets.
#![forbid(unsafe_code)]

mod cli;
mod config;
mod schema;

use std::{env, process::ExitCode};

use cli::Command;

fn main() -> ExitCode {
    Command::run(env::args_os().skip(1))
}
