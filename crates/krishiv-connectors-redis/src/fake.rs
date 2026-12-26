// SPDX-License-Identifier: Apache-2.0
//! A small Redis server for the unit tests: streams in memory, spoken to over a real socket, with a script of faults.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// What the server does with the next data command (`XINFO`, `XRANGE`, `XADD`).
#[derive(Clone, Debug)]
pub(crate) enum Step {
    /// Answers as usual.
    Normal,
    /// Answers with this error and does nothing.
    Error(String),
    /// Closes the connection and does nothing.
    Close,
    /// Does what was asked, and closes the connection in place of an answer.
    LoseReply,
}

type Id = (u64, u64);
type Fields = Vec<(Vec<u8>, Vec<u8>)>;

#[derive(Clone, Debug, Default)]
struct FakeStream {
    entries: Vec<(Id, Fields)>,
    added: u64,
    max_deleted: Id,
    last: Id,
}

#[derive(Debug, Default)]
struct State {
    streams: BTreeMap<String, FakeStream>,
    commands: Vec<Vec<String>>,
    script: VecDeque<Step>,
    password: Option<String>,
    connections: usize,
    old: bool,
    master: Option<(String, u16)>,
}

/// A running fake server; it stops when the value is dropped.
#[derive(Debug)]
pub(crate) struct FakeRedis {
    port: u16,
    state: Arc<Mutex<State>>,
    task: JoinHandle<()>,
}

impl Drop for FakeRedis {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A scope that lets the tests reach the loopback address.
pub(crate) fn open_scope() -> EgressScope {
    let policy = Arc::new(EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    ));
    policy.scope(Vec::<String>::new())
}

impl FakeRedis {
    /// Starts a server without any key.
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(State::default()));
        let shared = Arc::clone(&state);
        let task = tokio::spawn(async move {
            let mut open = tokio::task::JoinSet::new();
            while let Ok((socket, _)) = listener.accept().await {
                lock(&shared).connections += 1;
                open.spawn(serve(socket, Arc::clone(&shared)));
            }
        });
        Self { port, state, task }
    }

    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    /// The options of a source or sink of `key` on this server, with `more` added.
    pub(crate) fn options(&self, key: &str, more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let mut options = BTreeMap::from([
            ("servers".to_owned(), format!("127.0.0.1:{}", self.port)),
            ("streamKey".to_owned(), key.to_owned()),
            ("tls".to_owned(), "false".to_owned()),
        ]);
        options.extend(
            more.iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned())),
        );
        options
    }

    /// Adds an entry with the ID `ms-0`.
    pub(crate) fn add(&self, key: &str, ms: u64, fields: &[(&str, &str)]) {
        let fields = fields
            .iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect();
        lock(&self.state)
            .streams
            .entry(key.to_owned())
            .or_default()
            .add((ms, 0), fields);
    }

    /// Drops the oldest entries until `keep` are left, as `XTRIM MAXLEN` does.
    pub(crate) fn trim(&self, key: &str, keep: usize) {
        let mut state = lock(&self.state);
        let stream = state.streams.get_mut(key).unwrap();
        let excess = stream.entries.len().saturating_sub(keep);
        stream.entries.drain(..excess);
    }

    /// Deletes the entry `ms-0`, as `XDEL` does.
    pub(crate) fn delete(&self, key: &str, ms: u64) {
        let mut state = lock(&self.state);
        let stream = state.streams.get_mut(key).unwrap();
        stream.entries.retain(|(id, _)| *id != (ms, 0));
        stream.max_deleted = stream.max_deleted.max((ms, 0));
    }

    /// Deletes the whole key.
    pub(crate) fn remove(&self, key: &str) {
        lock(&self.state).streams.remove(key);
    }

    /// Answers as a server older than Redis 7.0.
    pub(crate) fn make_old(&self) {
        lock(&self.state).old = true;
    }

    pub(crate) fn require_password(&self, password: &str) {
        lock(&self.state).password = Some(password.to_owned());
    }

    /// Makes this server a sentinel that names `port` as the master.
    pub(crate) fn name_master(&self, name: &str, port: u16) {
        lock(&self.state).master = Some((name.to_owned(), port));
    }

    /// Sets what happens to the next data commands, one step each.
    pub(crate) fn script(&self, steps: impl IntoIterator<Item = Step>) {
        lock(&self.state).script.extend(steps);
    }

    pub(crate) fn connections(&self) -> usize {
        lock(&self.state).connections
    }

    /// The commands received so far whose name is `name`.
    pub(crate) fn commands(&self, name: &str) -> Vec<Vec<String>> {
        let state = lock(&self.state);
        state
            .commands
            .iter()
            .filter(|c| c.first().is_some_and(|n| n == name))
            .cloned()
            .collect()
    }

    /// The fields of every entry of `key`, in order.
    pub(crate) fn entries(&self, key: &str) -> Vec<Vec<(String, String)>> {
        let state = lock(&self.state);
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        state.streams.get(key).map_or_else(Vec::new, |stream| {
            let fields = stream.entries.iter().map(|(_, fields)| fields);
            fields
                .map(|fields| fields.iter().map(|(k, v)| (text(k), text(v))).collect())
                .collect()
        })
    }
}

impl FakeStream {
    fn add(&mut self, id: Id, fields: Fields) {
        assert!(id > self.last, "the test adds entries in order");
        self.entries.push((id, fields));
        self.added += 1;
        self.last = id;
    }
}

/// Reads one command: an array of bulk strings. `None` when the client has gone.
async fn command(input: &mut BufReader<TcpStream>) -> Option<Vec<Vec<u8>>> {
    let count = header(input, '*').await?;
    let mut parts = Vec::with_capacity(count);
    for _ in 0..count {
        let length = header(input, '$').await?;
        let mut part = vec![0; length + 2];
        input.read_exact(&mut part).await.ok()?;
        part.truncate(length);
        parts.push(part);
    }
    Some(parts)
}

async fn header(input: &mut BufReader<TcpStream>, mark: char) -> Option<usize> {
    let mut line = String::new();
    input.read_line(&mut line).await.ok()?;
    line.trim_end().strip_prefix(mark)?.parse().ok()
}

async fn serve(socket: TcpStream, state: Arc<Mutex<State>>) {
    let mut input = BufReader::new(socket);
    let mut known = false;
    let mut queued: Option<Vec<Vec<Vec<u8>>>> = None;
    while let Some(parts) = command(&mut input).await {
        let reply = transaction(&state, parts, &mut known, &mut queued);
        let Some(reply) = reply else { return };
        if input.get_mut().write_all(&reply).await.is_err() {
            return;
        }
    }
}

/// Holds the commands after MULTI and answers them all at EXEC under one lock, as a server does.
fn transaction(
    state: &Mutex<State>,
    parts: Vec<Vec<u8>>,
    known: &mut bool,
    queued: &mut Option<Vec<Vec<Vec<u8>>>>,
) -> Option<Vec<u8>> {
    let name = parts.first()?.to_ascii_uppercase();
    if name == b"MULTI" {
        *queued = Some(Vec::new());
        return Some(b"+OK\r\n".to_vec());
    }
    if name == b"EXEC" {
        let commands = queued.take()?;
        let mut state = lock(state);
        let mut out = Vec::new();
        array(&mut out, commands.len());
        for command in commands {
            out.extend(answer(&mut state, &command, known)?);
        }
        return Some(out);
    }
    if let Some(commands) = queued {
        commands.push(parts);
        return Some(b"+QUEUED\r\n".to_vec());
    }
    answer(&mut lock(state), &parts, known)
}

fn error(text: &str) -> Vec<u8> {
    format!("-{text}\r\n").into_bytes()
}

fn bulk(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend(format!("${}\r\n", bytes.len()).into_bytes());
    out.extend(bytes);
    out.extend(b"\r\n");
}

fn array(out: &mut Vec<u8>, length: usize) {
    out.extend(format!("*{length}\r\n").into_bytes());
}

fn show(id: Id) -> String {
    format!("{}-{}", id.0, id.1)
}

/// The answer to one command; `None` closes the connection.
fn answer(state: &mut State, parts: &[Vec<u8>], known: &mut bool) -> Option<Vec<u8>> {
    let mut words: Vec<String> = parts
        .iter()
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect();
    words.first_mut()?.make_ascii_uppercase();
    state.commands.push(words.clone());
    let name = words.first()?.as_str();
    if name == "AUTH" {
        *known = words.last() == state.password.as_ref();
        let refused = "WRONGPASS invalid username-password pair or user is disabled.";
        return Some(if *known {
            b"+OK\r\n".to_vec()
        } else {
            error(refused)
        });
    }
    if state.password.is_some() && !*known {
        return Some(error("NOAUTH Authentication required."));
    }
    if !matches!(name, "XINFO" | "XRANGE" | "XADD") {
        return Some(match name {
            "SELECT" | "CLIENT" | "ASKING" => b"+OK\r\n".to_vec(),
            "PING" => b"+PONG\r\n".to_vec(),
            "SENTINEL" => match &state.master {
                Some((master, port)) if words.get(2) == Some(master) => {
                    let mut out = Vec::new();
                    array(&mut out, 2);
                    bulk(&mut out, b"127.0.0.1");
                    bulk(&mut out, port.to_string().as_bytes());
                    out
                }
                _ => b"*-1\r\n".to_vec(),
            },
            _ => error("ERR unknown command"),
        });
    }
    let step = state.script.pop_front().unwrap_or(Step::Normal);
    match step {
        Step::Error(text) => return Some(error(&text)),
        Step::Close => return None,
        Step::Normal | Step::LoseReply => {}
    }
    let reply = match name {
        "XINFO" => info(state, words.get(2)?),
        "XRANGE" => range(state, &words),
        _ => append(state, &words, parts),
    };
    (!matches!(step, Step::LoseReply)).then_some(reply)
}

fn info(state: &State, key: &str) -> Vec<u8> {
    let Some(stream) = state.streams.get(key) else {
        return error("ERR no such key");
    };
    let mut out = Vec::new();
    array(&mut out, if state.old { 4 } else { 8 });
    bulk(&mut out, b"length");
    out.extend(format!(":{}\r\n", stream.entries.len()).into_bytes());
    bulk(&mut out, b"last-generated-id");
    bulk(&mut out, show(stream.last).as_bytes());
    if !state.old {
        bulk(&mut out, b"max-deleted-entry-id");
        bulk(&mut out, show(stream.max_deleted).as_bytes());
        bulk(&mut out, b"entries-added");
        out.extend(format!(":{}\r\n", stream.added).into_bytes());
    }
    out
}

/// A bound of `XRANGE`; a missing sequence is `missing`.
fn bound(text: &str, missing: u64) -> Id {
    match text {
        "-" => (0, 0),
        "+" => (u64::MAX, u64::MAX),
        _ => match text.split_once('-') {
            Some((ms, seq)) => (ms.parse().unwrap(), seq.parse().unwrap()),
            None => (text.parse().unwrap(), missing),
        },
    }
}

fn range(state: &State, words: &[String]) -> Vec<u8> {
    let (start, end) = (&words[2], &words[3]);
    let limit = words.get(5).map_or(usize::MAX, |n| n.parse().unwrap());
    let after = start.strip_prefix('(').map(|id| bound(id, 0));
    let from = if after.is_some() {
        (0, 0)
    } else {
        bound(start, 0)
    };
    let to = bound(end, u64::MAX);
    let found: Vec<_> = state
        .streams
        .get(&words[1])
        .map_or_else(Vec::new, |stream| {
            let inside = |id: Id| id >= from && after.is_none_or(|after| id > after) && id <= to;
            stream
                .entries
                .iter()
                .filter(|(id, _)| inside(*id))
                .take(limit)
                .collect()
        });
    let mut out = Vec::new();
    array(&mut out, found.len());
    for (id, fields) in found {
        array(&mut out, 2);
        bulk(&mut out, show(*id).as_bytes());
        array(&mut out, fields.len() * 2);
        for (name, value) in fields {
            bulk(&mut out, name);
            bulk(&mut out, value);
        }
    }
    out
}

fn append(state: &mut State, words: &[String], parts: &[Vec<u8>]) -> Vec<u8> {
    let at = words
        .iter()
        .position(|w| w == "*")
        .expect("the sink lets the server choose the ID");
    let fields: Fields = parts[at + 1..]
        .chunks(2)
        .map(|pair| (pair[0].clone(), pair[1].clone()))
        .collect();
    if fields.is_empty() {
        return error("ERR wrong number of arguments for 'xadd' command");
    }
    let stream = state.streams.entry(words[1].clone()).or_default();
    let id = (stream.last.0 + 1, 0);
    stream.add(id, fields);
    let mut out = Vec::new();
    bulk(&mut out, show(id).as_bytes());
    out
}
