// SPDX-License-Identifier: Apache-2.0
//! A fake platformd for the platform commands' tests: a loopback HTTP/1.1 server answering a
//! scripted list of replies in order, one per connection, and recording every request. The wire
//! shapes are those of research/perf-4/2026-12-09-cli-device-api-contract.md.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

/// One scripted answer.
#[derive(Debug, Clone)]
pub(crate) struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Reply {
    /// A JSON answer.
    pub(crate) fn json(status: u16, body: &serde_json::Value) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: body.to_string(),
        }
    }

    /// An answer with no body.
    pub(crate) fn empty(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: String::new(),
        }
    }

    /// Adds a header.
    pub(crate) fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

/// A request the fake received.
#[derive(Debug, Clone)]
pub(crate) struct Request {
    /// The method.
    pub(crate) method: String,
    /// The path.
    pub(crate) path: String,
    /// The Bearer token, if any.
    pub(crate) bearer: Option<String>,
    /// The body as text.
    pub(crate) body: String,
}

impl Request {
    /// `METHOD /path`.
    pub(crate) fn line(&self) -> String {
        format!("{} {}", self.method, self.path)
    }
}

/// The running fake; its thread ends after the last reply.
#[derive(Debug)]
pub(crate) struct Fake {
    port: u16,
    requests: Arc<Mutex<Vec<Request>>>,
}

impl Fake {
    /// Starts serving `replies` on a loopback port.
    pub(crate) fn start(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        thread::spawn(move || {
            for reply in replies {
                let Ok((mut s, _)) = listener.accept() else {
                    return;
                };
                let req = read_request(&mut s);
                seen.lock().unwrap().push(req);
                let mut head = format!("HTTP/1.1 {} X\r\n", reply.status);
                for (n, v) in &reply.headers {
                    head.push_str(&format!("{n}: {v}\r\n"));
                }
                head.push_str(&format!(
                    "Content-Length: {}\r\nConnection: close\r\n\r\n",
                    reply.body.len()
                ));
                let _ = s.write_all(head.as_bytes());
                let _ = s.write_all(reply.body.as_bytes());
            }
        });
        Self { port, requests }
    }

    /// `http://127.0.0.1:<port>`.
    pub(crate) fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// The requests so far.
    pub(crate) fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}

fn read_request(s: &mut impl Read) -> Request {
    let mut got = Vec::new();
    let mut b = [0_u8; 4096];
    let end = loop {
        let n = s.read(&mut b).unwrap_or(0);
        got.extend_from_slice(&b[..n]);
        if let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            break end;
        }
        assert!(n != 0, "the request ended before its headers");
    };
    let head = String::from_utf8_lossy(&got[..end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap_or_default().split(' ');
    let method = first.next().unwrap_or_default().to_owned();
    let path = first.next().unwrap_or_default().to_owned();
    let mut len = 0;
    let mut bearer = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        match name.trim().to_ascii_lowercase().as_str() {
            "content-length" => len = value.trim().parse().unwrap(),
            "authorization" => {
                bearer = value.trim().strip_prefix("Bearer ").map(str::to_owned);
            }
            _ => {}
        }
    }
    while got.len() < end + 4 + len {
        let n = s.read(&mut b).unwrap();
        assert!(n != 0, "the request ended before its body");
        got.extend_from_slice(&b[..n]);
    }
    Request {
        method,
        path,
        bearer,
        body: String::from_utf8_lossy(&got[end + 4..end + 4 + len]).into_owned(),
    }
}
