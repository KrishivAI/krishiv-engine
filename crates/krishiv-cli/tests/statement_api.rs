// SPDX-License-Identifier: Apache-2.0
//! `krishiv server` serves the SQL statement API on its Spark Connect port (ADR 0067, HQ-E7):
//! over HTTP/1.1, results kept in `statement-results-<port>` inside the spill directory and removed
//! at stop, and nothing of it with `krishiv.statement.enabled=false`.
#![cfg(feature = "server")]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A loopback server without authentication; killed on drop.
struct Running {
    child: Child,
    connect: String,
    statements: bool,
    _stdout: std::io::Lines<BufReader<std::process::ChildStdout>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start(spill: &Path, conf: &[&str]) -> Running {
    let mut child = Command::new(env!("CARGO_BIN_EXE_krishiv"))
        .env_remove("KRISHIV_LOG")
        .args([
            "server",
            "--allow-root",
            "--port",
            "0",
            "--connect-port",
            "0",
        ])
        .arg("--conf")
        .arg(format!("krishiv.spill.dir={}", spill.display()))
        .args(conf.iter().flat_map(|c| ["--conf", c]))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn krishiv server");
    let mut lines = BufReader::new(child.stdout.take().expect("stdout")).lines();
    let (mut connect, mut statements, mut admin) = (None, false, false);
    while connect.is_none() || !admin {
        let line = lines.next().expect("server output").expect("utf-8");
        if let Some(a) = line.strip_prefix("krishiv server: Spark Connect on sc://") {
            connect = Some(a.to_owned());
        }
        statements |=
            line == "krishiv server: the SQL statement API on the same port under /api/sql/v1/";
        admin |= line.starts_with("krishiv server: admin on ");
    }
    Running {
        child,
        connect: connect.expect("connect"),
        statements,
        _stdout: lines,
    }
}

/// `POST path` with a JSON body over HTTP/1.1 to the Connect port; the whole response.
fn post(server: &Running, path: &str, body: &str) -> String {
    let mut s = TcpStream::connect(&server.connect).expect("connect");
    s.set_read_timeout(Some(Duration::from_secs(30)))
        .expect("timeout");
    write!(
        s,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("write");
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    out
}

fn results_dir(spill: &Path, server: &Running) -> PathBuf {
    let port = server.connect.rsplit(':').next().expect("port");
    spill.join(format!("statement-results-{port}"))
}

/// The statement directories (32 hex digits) under `dir`.
fn kept(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.len() == 32 && n.bytes().all(|b| b.is_ascii_hexdigit()))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(unix)]
#[test]
fn a_statement_runs_over_http1_and_its_kept_result_goes_at_stop() {
    let spill = tempfile::tempdir().expect("tempdir");
    let mut server = start(spill.path(), &[]);
    assert!(server.statements, "the statement API line was not printed");
    let answer = post(
        &server,
        "/api/sql/v1/statements",
        r#"{"statement": "SELECT id FROM range(3)", "format": "json"}"#,
    );
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.contains(r#""state":"succeeded""#), "{answer}");
    assert!(answer.contains(r#""total_rows":3"#), "{answer}");
    let dir = results_dir(spill.path(), &server);
    assert_eq!(kept(&dir).len(), 1, "one kept result in {}", dir.display());

    let status = Command::new("kill")
        .args(["-TERM", &server.child.id().to_string()])
        .status()
        .expect("kill");
    assert!(status.success());
    let start = Instant::now();
    let exit = loop {
        if let Some(exit) = server.child.try_wait().expect("wait") {
            break exit;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "no exit");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(exit.code(), Some(0), "clean exit");
    assert!(kept(&dir).is_empty(), "results left: {:?}", kept(&dir));
}

#[test]
fn a_disabled_statement_api_is_not_served() {
    let spill = tempfile::tempdir().expect("tempdir");
    let server = start(spill.path(), &["krishiv.statement.enabled=false"]);
    assert!(!server.statements);
    let answer = post(
        &server,
        "/api/sql/v1/statements",
        r#"{"statement": "SELECT 1"}"#,
    );
    // HTTP/2 only again: an HTTP/1.1 request gets no HTTP/1.1 answer.
    assert!(!answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(!answer.contains("statement_id"), "{answer}");
    assert!(!results_dir(spill.path(), &server).exists());
}

/// HQ-E3 on the served routes: a preflight from an origin in the file is answered without a token,
/// one from any other origin gets no `Access-Control-*` header.
#[test]
fn a_listed_origin_may_call_the_statement_routes() {
    let spill = tempfile::tempdir().expect("tempdir");
    let origins = spill.path().join("origins");
    std::fs::write(&origins, "https://console.example.com\n").expect("write origins");
    let conf = format!("krishiv.statement.allowedOriginsFile={}", origins.display());
    let server = start(spill.path(), &[&conf]);
    let preflight = |origin: &str| {
        let mut s = TcpStream::connect(&server.connect).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(30)))
            .expect("timeout");
        write!(
            s,
            "OPTIONS /api/sql/v1/statements HTTP/1.1\r\nHost: localhost\r\nOrigin: {origin}\r\n\
             Access-Control-Request-Method: POST\r\nConnection: close\r\n\r\n"
        )
        .expect("write");
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        out.to_ascii_lowercase()
    };
    let listed = preflight("https://console.example.com");
    assert!(listed.starts_with("http/1.1 204"), "{listed}");
    assert!(
        listed.contains("access-control-allow-origin: https://console.example.com"),
        "{listed}"
    );
    let other = preflight("https://other.example.com");
    assert!(!other.contains("access-control-"), "{other}");
}
