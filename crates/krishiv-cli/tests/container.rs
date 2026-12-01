// SPDX-License-Identifier: Apache-2.0
//! The commands the container image runs: `container-entrypoint` and `health`.
#![cfg(all(feature = "server", unix))]
#![expect(
    clippy::expect_used,
    reason = "test helpers outside #[test] functions fail the test"
)]

use std::net::{Ipv4Addr, TcpListener};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

fn krishiv(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_krishiv"));
    command.args(args).env_remove("KRISHIV_AUTH_TOKEN");
    command
}

fn output(command: &mut Command) -> Output {
    command.output().expect("krishiv runs")
}

/// A port nothing listens on at the moment.
fn free_port() -> u16 {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .expect("a loopback port")
        .local_addr()
        .expect("its address")
        .port()
}

/// Kills the server when the test ends, however it ends.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn the_entry_point_passes_other_commands_through() {
    let out = output(&mut krishiv(&["container-entrypoint", "--version"]));
    assert!(out.status.success(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stdout).starts_with("krishiv "));
}

#[test]
fn the_entry_point_names_what_it_cannot_read_and_exits_1() {
    let out = output(
        krishiv(&["container-entrypoint", "server"])
            .env("KRISHIV_AUTH_TOKEN_FILE", "/nonexistent/token"),
    );
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.starts_with("krishiv-image: the token file /nonexistent/token"),
        "{err}"
    );
}

#[test]
fn health_follows_a_server_started_by_the_entry_point() {
    let dir = tempfile::tempdir().expect("a directory");
    let port = free_port();
    let port_arg = port.to_string();
    let health = || output(&mut krishiv(&["health", "--port", &port_arg]));
    assert_eq!(health().status.code(), Some(1));

    // A generated token and certificate: the server must accept both, and serve TLS.
    let mut server = Server(
        krishiv(&[
            "container-entrypoint",
            "server",
            "--host",
            "127.0.0.1",
            "--allow-root",
            "--port",
            &port_arg,
            "--connect-port",
            "0",
        ])
        .env("KRISHIV_TLS_DIR", dir.path().join("tls"))
        .env("KRISHIV_ALLOWED_ROOTS", dir.path())
        .stdout(Stdio::null())
        .spawn()
        .expect("the server starts"),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let out = health();
        if out.status.success() {
            break;
        }
        let exited = server.0.try_wait().expect("the server's state");
        assert!(
            exited.is_none() && Instant::now() < deadline,
            "never healthy (exit {exited:?}): {out:?}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}
