// SPDX-License-Identifier: Apache-2.0
//! A small SQS in memory, behind a local HTTP server, for the tests.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use krishiv_common::secret::SecretString;
use krishiv_store::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};
use krishiv_store::{PolicyConnector, Redirects};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::client::Credentials;

pub(crate) fn keys(id: &str) -> Credentials {
    Credentials {
        access_key_id: id.to_owned(),
        secret_access_key: SecretString::new("hunter2"),
        session_token: Some(SecretString::new("token-1")),
    }
}

pub(crate) fn connector() -> PolicyConnector {
    let policy = EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    PolicyConnector::new(policy.scope(Vec::<String>::new()), Redirects::None, None)
        .without_provider_literals()
}

/// The S3 event of a new object in the bucket `in`; `key` is encoded already.
pub(crate) fn event(key: &str) -> String {
    json!({"Records": [{
        "eventName": "ObjectCreated:Put",
        "s3": {"bucket": {"name": "in"}, "object": {"key": key}},
    }]})
    .to_string()
}

#[derive(Default)]
struct State {
    /// Receipt and body; received ones too, until they are removed.
    messages: Vec<(String, String)>,
    received: HashSet<String>,
    /// Receipts that cannot be removed.
    kept: HashSet<String>,
    /// Status and head lines for the next requests, before any other answer.
    failures: VecDeque<(String, Value)>,
    requests: Vec<(String, Value)>,
}

/// The service, with one queue.
pub(crate) struct Fake {
    state: Arc<Mutex<State>>,
    port: u16,
}

impl Fake {
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(State::default()));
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
        format!("http://127.0.0.1:{}", self.port)
    }

    /// Its queue's name is its own, as queues are told apart without their endpoint.
    pub(crate) fn queue_url(&self) -> String {
        format!("{}/000000000000/files-{}", self.endpoint(), self.port)
    }

    pub(crate) fn send(&self, body: &str) {
        let mut state = self.state();
        let receipt = format!("receipt-{}", state.messages.len());
        state.messages.push((receipt, body.to_owned()));
    }

    /// The messages that were not removed.
    pub(crate) fn left(&self) -> usize {
        self.state().messages.len()
    }

    pub(crate) fn keep(&self, receipt: &str) {
        self.state().kept.insert(receipt.to_owned());
    }

    /// Answers the next requests with these statuses and error types.
    pub(crate) fn refuse(&self, failures: &[(u16, &str)]) {
        self.state()
            .failures
            .extend(failures.iter().map(|(status, code)| {
                let body = json!({"__type": code, "message": "secret text"});
                (status.to_string(), body)
            }));
    }

    pub(crate) fn redirect(&self) {
        let head = format!("307 X\r\nlocation: {}/other", self.endpoint());
        self.state().failures.push_back((head, Value::Null));
    }

    /// The heads, in lower case, and bodies of all requests so far.
    pub(crate) fn requests(&self) -> Vec<(String, Value)> {
        self.state().requests.clone()
    }
}

async fn serve(mut socket: TcpStream, state: Arc<Mutex<State>>) {
    let Some((head, body)) = request(&mut socket).await else {
        return;
    };
    let (status, answer) = answer(&mut state.lock().unwrap(), head, &body);
    let answer = answer.to_string();
    let text = format!(
        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
        answer.len()
    );
    // The client may have hung up, as it does when a request beside this one failed.
    let _ = socket.write_all(text.as_bytes()).await;
}

fn answer(state: &mut State, head: String, body: &Value) -> (String, Value) {
    let receive = head.contains("x-amz-target: amazonsqs.receivemessage\r\n");
    state.requests.push((head, body.clone()));
    if let Some(failure) = state.failures.pop_front() {
        return failure;
    }
    let answer = if receive {
        let max = usize::try_from(body["MaxNumberOfMessages"].as_u64().unwrap()).unwrap();
        assert!((1..=10).contains(&max), "{max}");
        let State {
            messages, received, ..
        } = state;
        let found: Vec<_> = messages
            .iter()
            .filter(|(receipt, _)| !received.contains(receipt))
            .take(max)
            .map(
                |(receipt, body)| json!({"MessageId": "m", "ReceiptHandle": receipt, "Body": body}),
            )
            .collect();
        for message in &found {
            received.insert(message["ReceiptHandle"].as_str().unwrap().to_owned());
        }
        if found.is_empty() {
            json!({})
        } else {
            json!({ "Messages": found })
        }
    } else {
        let entries = body["Entries"].as_array().unwrap();
        assert!((1..=10).contains(&entries.len()));
        let (mut successful, mut failed) = (Vec::new(), Vec::new());
        for entry in entries {
            let receipt = entry["ReceiptHandle"].as_str().unwrap();
            if state.kept.contains(receipt) {
                failed.push(
                    json!({"Id": entry["Id"], "Code": "InternalError", "SenderFault": false}),
                );
            } else {
                state.messages.retain(|(r, _)| r != receipt);
                successful.push(json!({"Id": entry["Id"]}));
            }
        }
        json!({"Successful": successful, "Failed": failed})
    };
    ("200 OK".to_owned(), answer)
}

/// One request: the head in lower case, and the body. None when the client hung up.
async fn request(socket: &mut TcpStream) -> Option<(String, Value)> {
    let mut bytes = Vec::new();
    loop {
        if !matches!(socket.read_buf(&mut bytes).await, Ok(1..)) {
            return None;
        }
        let text = String::from_utf8_lossy(&bytes).into_owned();
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let head = format!("{}\r\n", head.to_lowercase());
        let length = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length: "))
            .unwrap();
        if body.len() == length.parse::<usize>().unwrap() {
            return Some((head, serde_json::from_str(body).unwrap()));
        }
    }
}
