// SPDX-License-Identifier: Apache-2.0
//! `krishiv auth mcp-token` and `mcp-revoke` against a server, through the built binary.
#![cfg(feature = "mcp-http")]
#![expect(
    clippy::expect_used,
    reason = "helpers outside #[test] functions; a failed one fails the test"
)]

use std::io::{Read as _, Write as _};
use std::process::{Command, Output};
use std::thread::JoinHandle;

use serde_json::Value;

/// Answers one request with `body`; gives its address, and the request's head and JSON body.
fn answer_one(body: &'static str) -> (String, JoinHandle<(String, Value)>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = format!("http://{}", listener.local_addr().expect("an address"));
    let served = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("a request");
        let (mut read, mut buffer) = (Vec::new(), [0; 1024]);
        loop {
            let n = stream.read(&mut buffer).expect("the request");
            assert!(n > 0, "the request ended early");
            read.extend_from_slice(&buffer[..n]);
            let text = String::from_utf8_lossy(&read);
            if let Some((head, sent)) = text.split_once("\r\n\r\n")
                && let Ok(sent) = serde_json::from_str(sent)
            {
                let length = body.len();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
                )
                .expect("the answer");
                return (head.to_owned(), sent);
            }
        }
    });
    (address, served)
}

fn auth(arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_krishiv"))
        .arg("auth")
        .args(arguments)
        .output()
        .expect("the binary runs")
}

#[test]
fn mcp_token_prints_only_the_token() {
    let dir = tempfile::tempdir().expect("a folder");
    let file = dir.path().join("admin");
    std::fs::write(&file, "admin-secret\n").expect("the token file");
    let (address, served) = answer_one(r#"{"token":"t","jti":"j","role":"operator"}"#);
    let out = auth(&[
        "mcp-token",
        "--server",
        &address,
        "--admin-token-file",
        file.to_str().expect("a UTF-8 path"),
        "--principal",
        "ana",
        "--role",
        "operator",
    ]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), "t\n");
    assert!(!stderr.contains("admin-secret"), "{stderr}");
    let (head, sent) = served.join().expect("one request");
    assert!(head.contains("Bearer admin-secret"), "{head}");
    assert_eq!(sent["principal"], "ana");
    assert_eq!(sent["role"], "operator");
}

#[test]
fn arguments_that_do_not_fit_together_are_refused() {
    let server = ["--server", "http://127.0.0.1:9"];
    let both = ["mcp-revoke", "--jti", "x", "--principal", "y"];
    let certificate = ["mcp-revoke", "--jti", "x", "--cert-file", "client.pem"];
    for (arguments, named) in [(&both, "cannot be used with"), (&certificate, "--key-file")] {
        let out = auth(&[&arguments[..], &server].concat());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{stderr}");
        assert!(stderr.contains(named), "{stderr}");
    }
}
