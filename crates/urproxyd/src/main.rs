//! User-facing entry point for offline validation, capability probing and serving.
#![forbid(unsafe_code)]

mod admin;
mod cli;
mod config;
mod schema;
mod service;

use std::{env, process::ExitCode};

use cli::Command;

fn main() -> ExitCode {
    Command::run(env::args_os().skip(1))
}
