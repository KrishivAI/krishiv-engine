// SPDX-License-Identifier: Apache-2.0
//! A NATS server with one JetStream stream, in the test process: the part of the protocol that the crate uses.
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};

/// The stream that the server has.
pub(crate) const STREAM: &str = "ORDERS";

/// 2026-01-01 in seconds since 1970: when the stream was made. Message `n` is stored `n` seconds later.
pub(crate) const DAY: i64 = 1_767_225_600;

/// What the server does with one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Answers it.
    Normal,
    /// Answers with this JetStream error: status, code and text.
    Error(u32, u32, &'static str),
    /// Closes the connection instead.
    Close,
    /// Does it, and closes the connection instead of answering.
    LoseReply,
    /// Says that nobody serves the subject.
    NoResponders,
    /// Forgets every consumer first.
    ForgetConsumers,
    /// Loses the second message of a page on the way.
    LoseMessage,
}

/// A message in the stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Stored {
    pub(crate) subject: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) payload: Vec<u8>,
}

impl Stored {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        let mut named = self.headers.iter().filter(|(key, _)| key == name);
        named.next().map(|(_, value)| value.as_str())
    }
}

struct Consumer {
    /// The next sequence of the stream it looks at.
    next: u64,
    /// How many messages it has delivered.
    delivered: u64,
    filters: Vec<String>,
}

struct State {
    messages: BTreeMap<u64, Stored>,
    first: u64,
    last: u64,
    /// Seconds after `DAY`.
    created: u64,
    retention: &'static str,
    max_payload: usize,
    refuse_login: bool,
    consumers: HashMap<String, Consumer>,
    ids: HashSet<String>,
    script: HashMap<&'static str, VecDeque<Step>>,
    requests: HashMap<&'static str, usize>,
    logins: Vec<Value>,
}

impl State {
    fn store(&mut self, message: Stored) -> u64 {
        self.last += 1;
        self.first = self.first.max(1);
        self.messages.insert(self.last, message);
        self.last
    }

    /// The first message from `from` on that a filter matches.
    fn next_match(&self, from: u64, filters: &[String]) -> Option<(u64, &Stored)> {
        let wanted =
            |m: &Stored| filters.is_empty() || filters.iter().any(|f| matches(f, &m.subject));
        let mut found = self.messages.range(from..).filter(|(_, m)| wanted(m));
        found.next().map(|(sequence, message)| (*sequence, message))
    }

    fn pending(&self, from: u64, filters: &[String]) -> usize {
        let wanted =
            |m: &Stored| filters.is_empty() || filters.iter().any(|f| matches(f, &m.subject));
        self.messages
            .range(from..)
            .filter(|(_, m)| wanted(m))
            .count()
    }
}

/// The server; it stops when this is dropped.
pub(crate) struct FakeNats {
    port: u16,
    state: Arc<Mutex<State>>,
    task: JoinHandle<()>,
}

impl Drop for FakeNats {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl FakeNats {
    pub(crate) async fn start() -> Self {
        let state = Arc::new(Mutex::new(State {
            messages: BTreeMap::new(),
            first: 0,
            last: 0,
            created: 0,
            retention: "limits",
            max_payload: 1 << 20,
            refuse_login: false,
            consumers: HashMap::new(),
            ids: HashSet::new(),
            script: HashMap::new(),
            requests: HashMap::new(),
            logins: Vec::new(),
        }));
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::clone(&state);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            while let Ok((socket, _)) = listener.accept().await {
                connections.spawn(serve(socket, Arc::clone(&shared)));
            }
        });
        Self { port, state, task }
    }

    /// The options that reach this server, and `more`.
    pub(crate) fn options(&self, more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let server = format!("127.0.0.1:{}", self.port);
        [
            ("servers", server.as_str()),
            ("stream", STREAM),
            ("tls", "false"),
        ]
        .iter()
        .chain(more)
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
    }

    /// Stores a message and returns its sequence.
    pub(crate) fn add(&self, subject: &str, payload: &str, headers: &[(&str, &str)]) -> u64 {
        let headers = headers
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
        lock(&self.state).store(Stored {
            subject: subject.to_owned(),
            headers: headers.collect(),
            payload: payload.as_bytes().to_vec(),
        })
    }

    /// Deletes the messages before `first`, as a limit of the stream does.
    pub(crate) fn trim(&self, first: u64) {
        let mut state = lock(&self.state);
        state.messages = state.messages.split_off(&first);
        state.first = first;
    }

    /// Deletes one message.
    pub(crate) fn delete(&self, sequence: u64) {
        lock(&self.state).messages.remove(&sequence);
    }

    /// Deletes the stream and makes an empty one of the same name.
    pub(crate) fn recreate(&self) {
        let mut state = lock(&self.state);
        state.messages.clear();
        (state.first, state.last) = (0, 0);
        state.created += 1;
        state.consumers.clear();
    }

    /// What the next requests of the kind `info`, `get`, `create`, `next` or `publish` meet.
    pub(crate) fn script(&self, kind: &'static str, steps: impl IntoIterator<Item = Step>) {
        lock(&self.state)
            .script
            .entry(kind)
            .or_default()
            .extend(steps);
    }

    pub(crate) fn requests(&self, kind: &'static str) -> usize {
        lock(&self.state).requests.get(kind).copied().unwrap_or(0)
    }

    pub(crate) fn retention(&self, retention: &'static str) {
        lock(&self.state).retention = retention;
    }

    pub(crate) fn max_payload(&self, bytes: usize) {
        lock(&self.state).max_payload = bytes;
    }

    pub(crate) fn refuse_login(&self) {
        lock(&self.state).refuse_login = true;
    }

    /// What clients sent to log in.
    pub(crate) fn logins(&self) -> Vec<Value> {
        lock(&self.state).logins.clone()
    }

    pub(crate) fn stored(&self) -> Vec<Stored> {
        lock(&self.state).messages.values().cloned().collect()
    }
}

/// A scope that lets every address pass.
pub(crate) fn open_scope() -> EgressScope {
    let providers = ProviderEndpoints::default();
    let policy = EgressPolicy::new(PrivateAddresses::Allow, Vec::new(), providers);
    Arc::new(policy).scope(Vec::<String>::new())
}

/// Whether `subject` is one of those that `filter` stands for.
fn matches(filter: &str, subject: &str) -> bool {
    let mut parts = subject.split('.');
    for wanted in filter.split('.') {
        match (wanted, parts.next()) {
            (">", Some(_)) => return true,
            ("*", Some(_)) => {}
            (wanted, Some(part)) if wanted == part => {}
            _ => return false,
        }
    }
    parts.next().is_none()
}

/// The time `seconds` after `DAY`, on that day.
fn time(seconds: u64) -> String {
    let (hours, minutes) = (seconds / 3600, seconds / 60 % 60);
    format!("2026-01-01T{hours:02}:{minutes:02}:{:02}Z", seconds % 60)
}

/// One client's connection.
struct Connection {
    /// The number and the subject of each subscription.
    subscriptions: Vec<(String, String)>,
    out: Vec<u8>,
}

impl Connection {
    /// Sends a message to whoever listens to `to`. It says it was sent to `subject`.
    fn send(&mut self, to: &str, subject: &str, reply: &str, head: &str, body: &[u8]) {
        let Some((sid, _)) = self.subscriptions.iter().find(|(_, s)| matches(s, to)) else {
            return;
        };
        let reply = if reply.is_empty() {
            String::new()
        } else {
            format!(" {reply}")
        };
        let line = if head.is_empty() {
            format!("MSG {subject} {sid}{reply} {}\r\n", body.len())
        } else {
            let total = head.len() + body.len();
            format!("HMSG {subject} {sid}{reply} {} {total}\r\n", head.len())
        };
        for part in [line.as_bytes(), head.as_bytes(), body, b"\r\n"] {
            self.out.extend_from_slice(part);
        }
    }

    fn answer(&mut self, to: &str, body: &Value) {
        self.send(to, to, "", "", body.to_string().as_bytes());
    }

    fn status(&mut self, to: &str, status: &str) {
        self.send(to, to, "", &format!("NATS/1.0 {status}\r\n\r\n"), b"");
    }
}

async fn serve(socket: TcpStream, state: Arc<Mutex<State>>) {
    let (read, mut write) = socket.into_split();
    let mut read = BufReader::new(read);
    let mut connection = Connection {
        subscriptions: Vec::new(),
        out: Vec::new(),
    };
    let info = json!({
        "server_id": "fake", "server_name": "fake", "version": "2.12.0", "go": "", "host": "127.0.0.1", "port": 4222,
        "proto": 1, "headers": true, "jetstream": true, "max_payload": lock(&state).max_payload, "client_id": 1,
        // Nothing listens there: a client that follows it fails.
        "connect_urls": ["127.0.0.1:1"],
    });
    connection.out = format!("INFO {info}\r\n").into_bytes();
    loop {
        if write.write_all(&connection.out).await.is_err() {
            return;
        }
        connection.out.clear();
        let mut line = String::new();
        if read.read_line(&mut line).await.unwrap_or(0) == 0 {
            return;
        }
        let line = line.trim_end();
        let (command, rest) = line.split_once(' ').unwrap_or((line, ""));
        let words: Vec<&str> = rest.split_whitespace().collect();
        match (command, words.as_slice()) {
            ("PING", _) => connection.out.extend_from_slice(b"PONG\r\n"),
            ("CONNECT", _) => {
                let refused = {
                    let mut state = lock(&state);
                    state.logins.push(serde_json::from_str(rest).unwrap());
                    state.refuse_login
                };
                if refused {
                    let _ = write.write_all(b"-ERR 'Authorization Violation'\r\n").await;
                    return;
                }
            }
            ("SUB", [subject, .., sid]) => {
                let subscription = ((*sid).to_owned(), (*subject).to_owned());
                connection.subscriptions.push(subscription);
            }
            ("UNSUB", [sid]) => connection.subscriptions.retain(|(s, _)| s != sid),
            ("PUB" | "HPUB", [subject, middle @ .., total]) => {
                let (reply, head) = match (command, middle) {
                    ("PUB", []) => ("", 0),
                    ("PUB", [reply, ..]) => (*reply, 0),
                    (_, [head]) => ("", head.parse().unwrap()),
                    (_, [reply, head, ..]) => (*reply, head.parse().unwrap()),
                    (_, []) => return,
                };
                let mut body = vec![0; total.parse::<usize>().unwrap() + 2];
                if read.read_exact(&mut body).await.is_err() {
                    return;
                }
                body.truncate(body.len() - 2);
                let payload = body.split_off(head);
                let head = String::from_utf8(body).unwrap();
                if !request(&state, &mut connection, subject, reply, &head, payload) {
                    return;
                }
            }
            _ => {}
        }
    }
}

/// Serves what a client published to `subject`; `false` when the connection is to be closed.
fn request(
    state: &Mutex<State>,
    connection: &mut Connection,
    subject: &str,
    reply: &str,
    head: &str,
    payload: Vec<u8>,
) -> bool {
    let api = subject.strip_prefix("$JS.API.");
    let kind = match api {
        None => "publish",
        Some(api) if api.starts_with("STREAM.INFO.") => "info",
        Some(api) if api.starts_with("STREAM.MSG.GET.") => "get",
        Some(api) if api.starts_with("CONSUMER.CREATE.") => "create",
        Some(api) if api.starts_with("CONSUMER.MSG.NEXT.") => "next",
        Some(_) => "other",
    };
    let mut state = lock(state);
    *state.requests.entry(kind).or_default() += 1;
    let step = state.script.get_mut(kind).and_then(VecDeque::pop_front);
    let step = step.unwrap_or(Step::Normal);
    match &step {
        Step::Close => return false,
        Step::NoResponders => {
            connection.status(reply, "503");
            return true;
        }
        Step::Error(code, err_code, description) => {
            let error = json!({"code": code, "err_code": err_code, "description": description});
            connection.answer(reply, &json!({ "error": error }));
            return true;
        }
        Step::ForgetConsumers => state.consumers.clear(),
        Step::Normal | Step::LoseReply | Step::LoseMessage => {}
    }
    let name = subject.rsplit('.').next().unwrap_or_default();
    let body = || serde_json::from_slice::<Value>(&payload).unwrap_or(Value::Null);
    match kind {
        "info" if name == STREAM => connection.answer(reply, &stream_info(&state)),
        "info" => connection.answer(
            reply,
            &json!({"error": {"code": 404, "err_code": 10059, "description": "stream not found"}}),
        ),
        "get" => connection.answer(reply, &message_get(&state, &body())),
        "create" => connection.answer(reply, &create(&mut state, &body())),
        "next" => page(&mut state, connection, name, reply, &body(), &step),
        "publish" => connection.answer(reply, &publish(&mut state, subject, head, payload)),
        _ => connection.answer(reply, &json!({"success": true})),
    }
    step != Step::LoseReply
}

fn stream_info(state: &State) -> Value {
    json!({
        "config": {
            "name": STREAM, "subjects": [">"], "retention": state.retention, "discard": "old", "storage": "file",
            "num_replicas": 1,
        },
        "created": time(state.created),
        "state": {
            "messages": state.messages.len(), "bytes": 0, "consumer_count": state.consumers.len(),
            "first_seq": state.first, "first_ts": time(state.first),
            "last_seq": state.last, "last_ts": time(state.last),
        },
    })
}

fn message_get(state: &State, request: &Value) -> Value {
    let from = request["seq"].as_u64().unwrap_or(0);
    let filter = request["next_by_subj"].as_str().unwrap_or(">").to_owned();
    match state.next_match(from, &[filter]) {
        Some((sequence, message)) => json!({"message": {
            "subject": message.subject, "seq": sequence, "data": "", "time": time(sequence),
        }}),
        None => {
            json!({"error": {"code": 404, "err_code": 10037, "description": "no message found"}})
        }
    }
}

fn create(state: &mut State, request: &Value) -> Value {
    let config = &request["config"];
    let mut filters = Vec::new();
    filters.extend(config["filter_subject"].as_str().filter(|f| !f.is_empty()));
    let several = config["filter_subjects"].as_array().into_iter().flatten();
    filters.extend(several.filter_map(Value::as_str));
    let filters: Vec<String> = filters.into_iter().map(str::to_owned).collect();
    let next = config["opt_start_seq"].as_u64().unwrap_or(1);
    let name = config["name"].as_str().filter(|n| !n.is_empty());
    let name = name.map_or_else(|| format!("c{}", state.requests["create"]), str::to_owned);
    let pending = state.pending(next, &filters);
    let consumer = Consumer {
        next,
        delivered: 0,
        filters,
    };
    state.consumers.insert(name.clone(), consumer);
    let none = json!({"consumer_seq": 0, "stream_seq": 0});
    json!({
        "stream_name": STREAM, "name": name, "created": time(0), "config": config, "delivered": none,
        "ack_floor": none, "num_ack_pending": 0, "num_redelivered": 0, "num_waiting": 0, "num_pending": pending,
    })
}

/// Sends the consumer's next messages.
fn page(
    state: &mut State,
    connection: &mut Connection,
    name: &str,
    reply: &str,
    request: &Value,
    step: &Step,
) {
    let Some(mut consumer) = state.consumers.remove(name) else {
        connection.status(reply, "503");
        return;
    };
    let count = request["batch"].as_u64().unwrap_or(1);
    let mut room = request["max_bytes"]
        .as_u64()
        .filter(|b| *b > 0)
        .unwrap_or(u64::MAX);
    let mut end = None;
    for n in 0..count {
        let Some((sequence, message)) = state.next_match(consumer.next, &consumer.filters) else {
            end = Some("404 No Messages");
            break;
        };
        let size = u64::try_from(message.payload.len()).unwrap();
        if size > room {
            end = Some("409 Message Size Exceeds MaxBytes");
            break;
        }
        room -= size;
        consumer.next = sequence + 1;
        consumer.delivered += 1;
        if *step == Step::LoseMessage && n == 1 {
            end = Some("408 Request Timeout");
            continue;
        }
        let nanos = (DAY + i64::try_from(sequence).unwrap()) * 1_000_000_000;
        let pending = state.pending(consumer.next, &consumer.filters);
        let delivered = consumer.delivered;
        let ack = format!("$JS.ACK.{STREAM}.{name}.1.{sequence}.{delivered}.{nanos}.{pending}");
        let mut head = String::new();
        if !message.headers.is_empty() {
            head.push_str("NATS/1.0\r\n");
            for (key, value) in &message.headers {
                head.push_str(&format!("{key}: {value}\r\n"));
            }
            head.push_str("\r\n");
        }
        connection.send(reply, &message.subject, &ack, &head, &message.payload);
    }
    if let Some(status) = end {
        connection.status(reply, status);
    }
    state.consumers.insert(name.to_owned(), consumer);
}

/// Stores a published message, unless one with its id is there.
fn publish(state: &mut State, subject: &str, head: &str, payload: Vec<u8>) -> Value {
    let lines = head.split("\r\n").filter_map(|line| line.split_once(':'));
    let headers = lines.map(|(key, value)| (key.to_owned(), value.trim().to_owned()));
    let message = Stored {
        subject: subject.to_owned(),
        headers: headers.collect(),
        payload,
    };
    let id = message.header("Nats-Msg-Id").map(str::to_owned);
    if id.is_some_and(|id| !state.ids.insert(id)) {
        return json!({"stream": STREAM, "seq": state.last, "duplicate": true});
    }
    let sequence = state.store(message);
    json!({"stream": STREAM, "seq": sequence, "duplicate": false})
}
