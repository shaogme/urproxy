use std::{
    env::{temp_dir, var_os},
    fs::{OpenOptions, remove_file},
    io::{ErrorKind, Write},
    net::{SocketAddr, TcpListener},
    path::PathBuf,
    process::{Command, Output, id},
    sync::atomic::{AtomicU64, Ordering},
};

const EXAMPLE: &str = include_str!("../../../examples/urproxy.toml");

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct Input(PathBuf);

fn cli() -> Command {
    Command::new(
        var_os("CARGO_BIN_EXE_urproxyd")
            .expect("Cargo must supply the built urproxyd for integration tests"),
    )
}

impl Input {
    fn new(bytes: &[u8]) -> Self {
        loop {
            let n = SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let path = temp_dir().join(format!("urproxy-config-{}-{n}", id()));
            match OpenOptions::new().create_new(true).write(true).open(&path) {
                Ok(mut file) => {
                    file.write_all(bytes).unwrap();
                    return Self(path);
                }
                Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("{err}"),
            }
        }
    }

    fn check(&self) -> Output {
        cli().arg("--check-config").arg(&self.0).output().unwrap()
    }
}

impl Drop for Input {
    fn drop(&mut self) {
        remove_file(&self.0).unwrap();
    }
}

fn assert_rejected(bytes: &[u8], reason: &str) {
    let result = Input::new(bytes).check();
    assert_eq!(result.status.code(), Some(1));
    let msg = String::from_utf8(result.stderr).unwrap();
    assert!(msg.contains(reason), "expected {reason} in {msg}");
}

#[test]
fn sample_is_valid_and_reports_userspace_payload_not_rss() {
    let result = Input::new(EXAMPLE.as_bytes()).check();
    assert!(result.status.success());
    let text = String::from_utf8(result.stdout).unwrap();
    assert!(text.contains("workers=1 upstreams=2 balancing=round-robin"));
    assert!(text.contains("reserved_payload_bytes=33554432 (not total RSS)"));
}

#[test]
fn configuration_checks_limits_and_does_not_guess() {
    for [old, new, error] in [
        ["schema_version = 1", "schema_version = 2", "schema_version"],
        ["workers = 1", "workers = 257", "workers"],
        ["origin-b", "origin-a", "duplicate"],
        ["127.0.0.1:8082", "127.0.0.1:8081", "duplicate"],
        ["127.0.0.1:8082", "example.invalid:80", "invalid config"],
        ["127.0.0.1:8082", "0.0.0.0:8082", "unicast"],
        ["127.0.0.1:9900", "0.0.0.0:9900", "loopback"],
        ["127.0.0.1:9900", "127.0.0.1:8080", "overlap"],
        [
            "algorithm = \"round-robin\"",
            "algorithm = \"random\"",
            "invalid config",
        ],
        ["workers = 1", "workers = 1\nworkerz = 1", "unknown field"],
        ["workers = 1", "workers = 2", "payload budget"],
        ["blocks = 1024", "blocks = 1023", "block"],
        ["low_blocks = 1", "low_blocks = 4", "reserve"],
        ["op_slots = 4096", "op_slots = 32", "credits"],
        ["body_bytes = 16777216", "body_bytes = 0", "header limits"],
        [
            "virtual_nodes = 32",
            "virtual_nodes = 99999999",
            "ring limit",
        ],
        [
            "probe_timeout_ms = 500",
            "probe_timeout_ms = 3000",
            "health limits",
        ],
        [
            "exchange_ms = 30000",
            "exchange_ms = 9223372036854775807",
            "microseconds",
        ],
        [
            "mode = \"auto\"\nbuffers = \"auto\"",
            "mode = \"epoll\"\nbuffers = \"provided\"",
            "ring",
        ],
    ] {
        assert!(EXAMPLE.contains(old), "{old}");
        assert_rejected(EXAMPLE.replace(old, new).as_bytes(), error);
    }
}

#[test]
fn unsupported_bytes_and_oversized_file_are_rejected() {
    assert_rejected(&[0xff], "UTF-8");
    assert_rejected(&vec![b' '; 65537], "65536");
    assert_rejected(b"not = [valid", "invalid config");
    assert_rejected(
        format!("extra = false\n{EXAMPLE}").as_bytes(),
        "unknown field",
    );
}

#[test]
fn check_is_offline_even_when_all_addresses_are_in_use() {
    let bound: Vec<_> = (0..4)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ids: Vec<SocketAddr> = bound.iter().map(|s| s.local_addr().unwrap()).collect();
    let mut text = EXAMPLE.to_owned();
    for (from, to) in ["8080", "8081", "8082", "9900"].into_iter().zip(ids) {
        text = text.replace(&format!("127.0.0.1:{from}\""), &format!("{to}\""));
    }
    assert!(Input::new(text.as_bytes()).check().status.success());
    for listener in bound {
        listener.set_nonblocking(true).unwrap();
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }
}

#[test]
fn help_capability_dump_and_unsupported_commands_have_distinct_status() {
    let help = cli().arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(
        String::from_utf8(help.stdout)
            .unwrap()
            .contains("no sockets")
    );
    let caps = cli().arg("--print-capabilities").output().unwrap();
    assert!(caps.status.success());
    assert!(
        String::from_utf8(caps.stdout)
            .unwrap()
            .contains("kernel_probe=completed")
    );
    for args in [
        vec![],
        vec!["--serve"],
        vec!["--check-config"],
        vec!["--help", "extra"],
    ] {
        assert_eq!(cli().args(args).output().unwrap().status.code(), Some(2));
    }
}
