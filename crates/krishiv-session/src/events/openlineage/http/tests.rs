// SPDX-License-Identifier: Apache-2.0
//! The HTTP transport against receivers that answer, refuse, redirect, fail and hang.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

use serde_json::json;

use super::*;

/// A receiver that answers the n-th request with the n-th status, the last one for good; status 0 never
/// answers. It keeps what it was sent.
struct Receiver {
    url: String,
    seen: Arc<Mutex<Vec<String>>>,
}

impl Receiver {
    fn new(statuses: &'static [u16]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/api/v1/lineage", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let location = url.clone();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let request = read_request(&mut stream);
                let n = {
                    let mut log = log.lock().unwrap();
                    log.push(request);
                    log.len()
                };
                let status = statuses[(n - 1).min(statuses.len() - 1)];
                if status == 0 {
                    held.push(stream);
                    continue;
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
            }
        });
        Self { url, seen }
    }

    fn http(&self) -> Http {
        Http::new(self.url.clone(), None).with_timeout(Duration::from_millis(500))
    }

    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

fn read_request(stream: &mut std::net::TcpStream) -> String {
    let mut request = Vec::new();
    let mut byte = [0u8];
    while !request.ends_with(b"\r\n\r\n") && stream.read(&mut byte).unwrap() == 1 {
        request.push(byte[0]);
    }
    let head = String::from_utf8(request).unwrap();
    let length = head
        .lines()
        .find_map(|l| {
            let (name, value) = l.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().unwrap())
        })
        .unwrap_or(0);
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    head + &String::from_utf8(body).unwrap()
}

fn events() -> [Value; 2] {
    [
        json!({"eventType": "START"}),
        json!({"eventType": "COMPLETE"}),
    ]
}

#[test]
fn a_run_is_posted_in_order_with_the_current_token() {
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "Bearer one\n").unwrap();
    let receiver = Receiver::new(&[201]);
    let http = Http::new(receiver.url.clone(), Some(token.clone()));
    assert!(http.send(&events()));
    std::fs::write(&token, "Bearer two\n").unwrap();
    assert!(http.send(&events()));
    let seen = receiver.seen();
    assert_eq!(seen.len(), 4);
    assert!(seen[0].starts_with("POST /api/v1/lineage HTTP/1.1\r\n"));
    assert!(seen[0].contains("application/json"));
    assert!(seen[0].ends_with(r#"{"eventType":"START"}"#));
    assert!(seen[1].ends_with(r#"{"eventType":"COMPLETE"}"#));
    assert!(seen[1].contains("Bearer one"));
    assert!(seen[2].contains("Bearer two"));
}

#[test]
fn a_failing_receiver_is_tried_three_times_then_once_until_it_answers() {
    let receiver = Receiver::new(&[500, 503, 429, 500, 200]);
    let http = receiver.http();
    // The START is given up after three tries, and its end is not sent.
    assert!(!http.send(&events()));
    assert_eq!(receiver.seen().len(), 3);
    assert!(!http.send(&events()));
    assert_eq!(receiver.seen().len(), 4);
    assert!(http.send(&events()));
    assert_eq!(receiver.seen().len(), 6);
}

#[test]
fn a_refusal_and_a_redirect_are_final() {
    for statuses in [&[400], &[401], &[302], &[307]] as [&'static [u16]; 4] {
        let receiver = Receiver::new(statuses);
        assert!(!receiver.http().send(&events()));
        assert_eq!(receiver.seen().len(), 1, "{statuses:?}");
    }
}

#[test]
fn a_receiver_that_hangs_or_is_not_there_is_given_up() {
    let receiver = Receiver::new(&[0]);
    let http = receiver.http();
    assert!(!http.send(&events()));
    assert_eq!(receiver.seen().len(), 3);
    let nobody = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}/", listener.local_addr().unwrap())
    };
    assert!(!Http::new(nobody, None).send(&events()));
}
