// SPDX-License-Identifier: Apache-2.0
//! A small Azure queue service in memory, behind a local HTTP server, for the tests.

use std::collections::{HashSet, VecDeque};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use url::Url;

#[derive(Default)]
struct State {
    /// Message id and text; received ones too, until they are removed.
    messages: Vec<(String, String)>,
    received: HashSet<String>,
    /// Ids that cannot be removed.
    kept: HashSet<String>,
    /// Status and error code for the next requests, before any other answer.
    failures: VecDeque<(u16, String)>,
    requests: Vec<String>,
    /// The path of the queue's messages.
    path: String,
}

/// The service, with one queue of the account `acct`.
pub(crate) struct Fake {
    state: Arc<Mutex<State>>,
    port: u16,
}

impl Fake {
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(State {
            path: format!("/acct/events-{port}/messages"),
            ..State::default()
        }));
        let shared = Arc::clone(&state);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, Arc::clone(&shared)));
            }
        });
        Self { state, port }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    pub(crate) fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}/acct", self.port)
    }

    /// The queue's name, its own as queues are told apart without their endpoint.
    pub(crate) fn queue(&self) -> String {
        format!("events-{}", self.port)
    }

    pub(crate) fn send(&self, text: &str) {
        let mut state = self.state();
        let id = format!("id-{}", state.messages.len());
        state.messages.push((id, text.to_owned()));
    }

    /// The messages that were not removed.
    pub(crate) fn left(&self) -> usize {
        self.state().messages.len()
    }

    pub(crate) fn keep(&self, id: &str) {
        self.state().kept.insert(id.to_owned());
    }

    /// Answers the next requests with these statuses and error codes.
    pub(crate) fn refuse(&self, failures: &[(u16, &str)]) {
        self.state()
            .failures
            .extend(failures.iter().map(|(s, c)| (*s, (*c).to_owned())));
    }

    /// The heads of all requests so far.
    pub(crate) fn requests(&self) -> Vec<String> {
        self.state().requests.clone()
    }
}

async fn serve(mut socket: TcpStream, state: Arc<Mutex<State>>) {
    let mut head = Vec::new();
    let mut part = [0; 1024];
    while !head.ends_with(b"\r\n\r\n") {
        match socket.read(&mut part).await {
            Ok(n) if n > 0 => head.extend_from_slice(&part[..n]),
            _ => return,
        }
    }
    let (status, body) = answer(&mut state.lock().unwrap(), String::from_utf8(head).unwrap());
    let text = format!(
        "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    // The client may have hung up, as it does when a request beside this one failed.
    let _ = socket.write_all(text.as_bytes()).await;
}

fn error(code: &str) -> String {
    format!(
        "<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>secret text</Message></Error>"
    )
}

fn answer(state: &mut State, head: String) -> (u16, String) {
    let mut words = head.split(' ');
    let (method, target) = (words.next().unwrap(), words.next().unwrap());
    let url = Url::parse("http://h").unwrap().join(target).unwrap();
    let parameter = |name: &str| {
        let found = url.query_pairs().find(|(n, _)| n == name);
        found.map(|(_, value)| value.into_owned()).unwrap()
    };
    let result = if let Some((status, code)) = state.failures.pop_front() {
        (status, error(&code))
    } else if method == "GET" {
        assert_eq!(url.path(), state.path);
        let max: usize = parameter("numofmessages").parse().unwrap();
        assert!((1..=32).contains(&max), "{max}");
        let mut list = String::new();
        let State {
            messages, received, ..
        } = state;
        let new = messages
            .iter()
            .filter(|(id, _)| !received.contains(id))
            .take(max);
        let mut given = Vec::new();
        for (id, text) in new {
            let text = text.replace('&', "&amp;").replace('<', "&lt;");
            write!(
                list,
                "<QueueMessage><MessageId>{id}</MessageId><PopReceipt>AgAA+/ {id}==</PopReceipt>\
                 <MessageText>{text}</MessageText></QueueMessage>"
            )
            .unwrap();
            given.push(id.clone());
        }
        received.extend(given);
        let xml = format!(
            "\u{feff}<?xml version=\"1.0\" encoding=\"utf-8\"?><QueueMessagesList>{list}</QueueMessagesList>"
        );
        (200, xml)
    } else {
        assert_eq!(method, "DELETE");
        let id = url.path().strip_prefix(&state.path).unwrap();
        let id = id.strip_prefix('/').unwrap();
        assert_eq!(parameter("popreceipt"), format!("AgAA+/ {id}=="));
        if state.kept.contains(id) {
            (400, error("PopReceiptMismatch"))
        } else if state.messages.iter().any(|(i, _)| i == id) {
            state.messages.retain(|(i, _)| i != id);
            (204, String::new())
        } else {
            (404, error("MessageNotFound"))
        }
    };
    state.requests.push(head);
    result
}
