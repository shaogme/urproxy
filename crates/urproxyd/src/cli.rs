use std::{ffi::OsString, path::PathBuf, process::ExitCode};

use crate::{config::Config, service::Service};
use urproxy_io::{BufferChoice, Capabilities, EngineChoice, EngineLimits, LinuxFactory};
use urproxy_metrics::{LATENCY_BUCKETS_US, OutcomeClass};
use urproxy_proxy::ExchangeId;

const HELP: &str = "Usage: urproxyd --serve FILE | --check-config FILE | --print-capabilities | --help\nOffline --check-config opens no sockets.";

pub enum Command {
    Help,
    Capabilities,
    Check(PathBuf),
    Serve(PathBuf),
}

impl Command {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self, &'static str> {
        let Some(option) = args.next() else {
            return Err("no command supplied");
        };
        let cmd = if option == "--check-config" {
            let path = args.next().ok_or("--check-config needs a file")?;
            Self::Check(PathBuf::from(path))
        } else if option == "--serve" {
            Self::Serve(PathBuf::from(args.next().ok_or("--serve needs a file")?))
        } else if option == "--print-capabilities" {
            Self::Capabilities
        } else if option == "--help" || option == "-h" {
            Self::Help
        } else {
            return Err("unknown option");
        };
        if args.next().is_some() {
            return Err("unexpected extra arguments");
        }
        Ok(cmd)
    }

    fn execute(self) -> Result<String, String> {
        match self {
            Self::Help => Ok(HELP.to_owned()),
            Self::Capabilities => Self::build_contract(),
            Self::Serve(path) => Service::new(Config::load(&path)?.into_inner())
                .run()
                .map(|()| "stopped".into())
                .map_err(|e| e.to_string()),
            Self::Check(path) => Config::load(&path).map(|cfg| cfg.summary()),
        }
    }

    fn build_contract() -> Result<String, String> {
        let limits = EngineLimits::new(64, 64, 8, 16, 4096).map_err(|e| e.to_string())?;
        let driver = LinuxFactory::new(limits, BufferChoice::Auto)
            .open_driver(EngineChoice::Auto)
            .map_err(|e| e.to_string())?;
        let mode = driver.mode();
        let downgraded = driver.downgrades();
        let methods = ExchangeId::methods()
            .map(|method| method.wire_name())
            .join(",");
        let expected_ops = Capabilities::required_operations()
            .iter()
            .map(|op| format!("{}:{}", op.name, op.opcode))
            .collect::<Vec<_>>()
            .join(",");
        let outcomes = OutcomeClass::all().map(OutcomeClass::label).join(",");
        let buckets = LATENCY_BUCKETS_US
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        Ok(format!(
            "phase=2 kernel_probe=completed actual={mode:?} downgrades={downgraded:?}\nprofile={}\nmethods={methods}\nrequired_opcodes={expected_ops}\ncontrol_poll_mask={}\nlatency_buckets_us={buckets}\noutcomes={outcomes}",
            ExchangeId::profile(),
            Capabilities::control_event_mask()
        ))
    }

    pub fn run(args: impl Iterator<Item = OsString>) -> ExitCode {
        let cmd = match Self::parse(args) {
            Ok(cmd) => cmd,
            Err(message) => {
                eprintln!("{message}\n{HELP}");
                return ExitCode::from(2);
            }
        };
        match cmd.execute() {
            Ok(text) => {
                println!("{text}");
                ExitCode::SUCCESS
            }
            Err(message) => {
                eprintln!("{message}");
                ExitCode::FAILURE
            }
        }
    }
}
