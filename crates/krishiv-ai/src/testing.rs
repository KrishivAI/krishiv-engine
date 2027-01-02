// SPDX-License-Identifier: Apache-2.0
//! A fake model server for tests: OpenAI-compatible HTTP/1.1 on a loopback port, so no test needs the network.
//!
//! [`FakeModelServer`] serves every connection on its own thread, so it sees how many requests a client has open at
//! once. It records each request and answers it by a script, which chooses a [`Reply`]: the right answer, an error
//! status, a malformed or oversized body, or silence.

use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

/// The dimension of the vectors in a [`Reply::Answer`].
pub const DIMENSION: usize = 4;

/// The largest request body the server reads.
const MAX_REQUEST_BYTES: usize = 64 << 20;

/// How long the server waits for the bytes of a request.
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// The most connections served at once: far above any test, so a client that opens connections without end fails
/// with an answer that says so and does not use up the machine's threads.
const MAX_CONNECTIONS: usize = 1024;

/// One request as the server saw it. Its `Debug` text has no header value and no body: a failed assertion must not
/// print a credential or a prompt.
#[derive(Clone)]
pub struct ModelRequest {
    /// The HTTP method.
    pub method: String,
    /// Path and query, as sent.
    pub target: String,
    /// Header names in lower case, with their values.
    pub headers: Vec<(String, String)>,
    /// The body.
    pub body: String,
}

impl fmt::Debug for ModelRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let headers: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("ModelRequest")
            .field("method", &self.method)
            .field("target", &self.target)
            .field("headers", &headers)
            .field("body_bytes", &self.body.len())
            .finish()
    }
}

impl ModelRequest {
    /// The value of a header; `name` is in lower case.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// The body as JSON, `Null` if it is not JSON.
    #[must_use]
    pub fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or(Value::Null)
    }

    /// The input texts: the user messages of a completion, or the inputs of an embedding.
    #[must_use]
    pub fn texts(&self) -> Vec<String> {
        let body = self.json();
        if let Some(messages) = body["messages"].as_array() {
            return messages
                .iter()
                .filter(|m| m["role"] == "user")
                .filter_map(|m| m["content"].as_str().map(str::to_owned))
                .collect();
        }
        match &body["input"] {
            Value::String(text) => vec![text.clone()],
            Value::Array(texts) => texts
                .iter()
                .filter_map(|t| t.as_str().map(str::to_owned))
                .collect(),
            _ => Vec::new(),
        }
    }
}

/// What the server does with a request.
#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    /// The right answer for the endpoint: `echo: <prompt>` for a completion, [`vector`] of each text for an embedding,
    /// 404 for any other path.
    Answer,
    /// A completion with this text, whatever the prompt was.
    Text(String),
    /// One vector per input, each written as this JSON text: a wrong dimension, or a number that is not finite
    /// (`[1e999]`).
    Vectors(String),
    /// This status with a JSON body.
    Json(u16, String),
    /// An error status with a `Retry-After` header of whole seconds.
    RetryAfter(u16, u64),
    /// 401 with the request's `Authorization` value in the message, as some servers do.
    EchoCredential,
    /// 200 with a body of this many bytes. The length is in the head if `declared`, else the body ends with the
    /// connection.
    Oversized {
        /// Bytes in the body.
        bytes: usize,
        /// Whether the head has a `Content-Length`.
        declared: bool,
    },
    /// 200 with this body, one byte at a time with this pause between bytes.
    Trickle(String, Duration),
    /// No answer: the connection stays open this long, then closes.
    Stall(Duration),
    /// Another reply after a pause.
    After(Duration, Box<Reply>),
}

impl Reply {
    /// This reply after a pause.
    #[must_use]
    pub fn after(self, wait: Duration) -> Self {
        Self::After(wait, Box::new(self))
    }
}

/// The vector [`Reply::Answer`] gives a text. Equal texts have equal vectors, and every value is finite.
#[must_use]
pub fn vector(text: &str) -> [f32; DIMENSION] {
    let mut out = [1.0; DIMENSION];
    for (i, byte) in text.bytes().enumerate() {
        out[i % DIMENSION] += f32::from(byte) / 256.0;
    }
    out
}

/// What the server's threads share.
#[derive(Default)]
struct State {
    seen: Vec<ModelRequest>,
    in_flight: usize,
    max_in_flight: usize,
    connections: usize,
    /// The test's own limit on open connections, in place of [`MAX_CONNECTIONS`].
    max_connections: Option<usize>,
    stopped: bool,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    stop: Condvar,
}

impl Shared {
    /// A panic in a script must not hide the requests seen before it.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits this long, or until the server stops.
    fn pause(&self, wait: Duration) {
        drop(
            self.stop
                .wait_timeout_while(self.lock(), wait, |s| !s.stopped)
                .unwrap_or_else(PoisonError::into_inner),
        );
    }
}

/// Counts a request as open until it is dropped.
struct Open<'a>(&'a Shared);

impl<'a> Open<'a> {
    /// Records the request; also returns its position in the order of arrival.
    fn new(shared: &'a Shared, request: &ModelRequest) -> (Self, usize) {
        let mut state = shared.lock();
        state.seen.push(request.clone());
        state.in_flight += 1;
        state.max_in_flight = state.max_in_flight.max(state.in_flight);
        let position = state.seen.len() - 1;
        drop(state);
        (Self(shared), position)
    }
}

impl Drop for Open<'_> {
    fn drop(&mut self) {
        self.0.lock().in_flight -= 1;
    }
}

/// The server. It stops when it is dropped, which also ends every pause of a [`Reply`].
pub struct FakeModelServer {
    address: SocketAddr,
    shared: Arc<Shared>,
}

impl fmt::Debug for FakeModelServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeModelServer")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl FakeModelServer {
    /// Starts a server that gives every request the right answer.
    ///
    /// # Errors
    /// If no loopback port can be opened.
    pub fn start() -> io::Result<Self> {
        Self::with_script(|_, _| Reply::Answer)
    }

    /// Starts a server that asks `script` for each reply. The script gets the request's position in the order of
    /// arrival, from 0, and the request. It runs on the connection's thread, so it may block.
    ///
    /// # Errors
    /// If no loopback port can be opened.
    pub fn with_script(
        script: impl Fn(usize, &ModelRequest) -> Reply + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let shared = Arc::new(Shared::default());
        let script = Arc::new(script);
        let threads = Arc::clone(&shared);
        thread::spawn(move || {
            for stream in listener.incoming() {
                if threads.lock().stopped {
                    break;
                }
                let Ok(stream) = stream else { continue };
                let Some(connection) = Connection::new(&threads) else {
                    // The client may be gone already.
                    let max = threads.lock().max_connections.unwrap_or(MAX_CONNECTIONS);
                    drop(refuse(stream, max));
                    continue;
                };
                let script = Arc::clone(&script);
                // A client that hangs up early is part of the tests, so the result does not matter.
                thread::spawn(move || drop(serve(stream, &connection.0, &*script)));
            }
        });
        Ok(Self { address, shared })
    }

    /// Serves at most `max` connections at once from now on and answers each one above that with a 503, so a test can
    /// see that its client opens no more than it should.
    pub fn limit_connections(&self, max: usize) {
        self.shared.lock().max_connections = Some(max);
    }

    /// The base address of the API, `http://127.0.0.1:<port>/v1`.
    #[must_use]
    pub fn url(&self) -> String {
        format!("http://{}/v1", self.address)
    }

    /// Every request so far, in the order of arrival.
    #[must_use]
    pub fn requests(&self) -> Vec<ModelRequest> {
        self.shared.lock().seen.clone()
    }

    /// How many requests arrived.
    #[must_use]
    pub fn request_count(&self) -> usize {
        self.shared.lock().seen.len()
    }

    /// The most requests that were open at the same time. A request counts until its last byte is about to be sent, so
    /// a client that waits for each answer never counts as two.
    #[must_use]
    pub fn max_in_flight(&self) -> usize {
        self.shared.lock().max_in_flight
    }
}

impl Drop for FakeModelServer {
    fn drop(&mut self) {
        self.shared.lock().stopped = true;
        self.shared.stop.notify_all();
        // Wakes the accept loop, which then sees the flag. A failure leaves one idle thread until the test ends.
        drop(TcpStream::connect(self.address));
    }
}

/// One open connection of at most the server's limit; it stops counting when it is dropped, a panic included.
struct Connection(Arc<Shared>);

impl Connection {
    fn new(shared: &Arc<Shared>) -> Option<Self> {
        let mut state = shared.lock();
        if state.connections >= state.max_connections.unwrap_or(MAX_CONNECTIONS) {
            return None;
        }
        state.connections += 1;
        drop(state);
        Some(Self(Arc::clone(shared)))
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.lock().connections -= 1;
    }
}

/// Answers a connection above the limit without reading its request.
fn refuse(mut stream: TcpStream, max: usize) -> io::Result<()> {
    let body = error_body(&format!(
        "the fake model server serves at most {max} connections at once"
    ));
    let head = head(503, &format!("Content-Length: {}\r\n", body.len()));
    stream.write_all(format!("{head}{body}").as_bytes())
}

/// Sends `bytes` and stops counting the request as open just before the last one.
fn finish(mut stream: &TcpStream, bytes: &[u8], open: Open<'_>) -> io::Result<()> {
    let (last, rest) = match bytes.split_last() {
        Some((last, rest)) => (std::slice::from_ref(last), rest),
        None => (bytes, bytes),
    };
    stream.write_all(rest)?;
    drop(open);
    stream.write_all(last)
}

fn serve(
    mut stream: TcpStream,
    shared: &Shared,
    script: &(impl Fn(usize, &ModelRequest) -> Reply + ?Sized),
) -> io::Result<()> {
    stream.set_read_timeout(Some(READ_TIMEOUT))?;
    let request = read_request(&stream)?;
    let (open, position) = Open::new(shared, &request);
    let mut reply = script(position, &request);
    while let Reply::After(wait, next) = reply {
        shared.pause(wait);
        reply = *next;
    }
    let (status, extra, body) = match reply {
        Reply::Answer => {
            let (status, body) = answer(&request);
            (status, String::new(), body)
        }
        Reply::Text(text) => (200, String::new(), completion(&request, &text)),
        Reply::Vectors(values) => {
            let values = vec![values; request.texts().len()];
            (200, String::new(), embeddings(&request, &values))
        }
        Reply::Json(status, body) => (status, String::new(), body),
        Reply::RetryAfter(status, seconds) => (
            status,
            format!("Retry-After: {seconds}\r\n"),
            error_body("try again later"),
        ),
        Reply::EchoCredential => {
            let sent = request.header("authorization").unwrap_or("nothing");
            let message = format!("Incorrect API key provided: {sent}");
            (401, String::new(), error_body(&message))
        }
        Reply::Oversized { bytes, declared } => {
            let head = if declared {
                head(200, &format!("Content-Length: {bytes}\r\n"))
            } else {
                head(200, "")
            };
            if bytes == 0 {
                return finish(&stream, head.as_bytes(), open);
            }
            stream.write_all(head.as_bytes())?;
            io::copy(&mut io::repeat(b' ').take(bytes as u64 - 1), &mut stream)?;
            return finish(&stream, b" ", open);
        }
        Reply::Trickle(body, pause) => {
            let length = format!("Content-Length: {}\r\n", body.len());
            stream.write_all(head(200, &length).as_bytes())?;
            let mut open = Some(open);
            for (i, byte) in body.bytes().enumerate() {
                shared.pause(pause);
                if i + 1 == body.len() {
                    open = None;
                }
                stream.write_all(&[byte])?;
            }
            drop(open);
            return Ok(());
        }
        Reply::Stall(wait) => {
            shared.pause(wait);
            return Ok(());
        }
        // The loop above has taken every pause.
        Reply::After(..) => return Ok(()),
    };
    let head = head(
        status,
        &format!("{extra}Content-Length: {}\r\n", body.len()),
    );
    finish(&stream, format!("{head}{body}").as_bytes(), open)
}

/// The status line and headers, with the blank line that ends them.
fn head(status: u16, extra: &str) -> String {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    };
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\n{extra}Connection: close\r\n\r\n"
    )
}

fn error_body(message: &str) -> String {
    json!({ "error": { "message": message } }).to_string()
}

/// Tokens as this server counts them: words.
fn tokens(text: &str) -> usize {
    text.split_whitespace().count()
}

fn completion(request: &ModelRequest, text: &str) -> String {
    let input: usize = request.texts().iter().map(|t| tokens(t)).sum();
    let output = tokens(text);
    json!({
        "id": "fake",
        "object": "chat.completion",
        "model": request.json()["model"],
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": text },
            "finish_reason": "stop",
        }],
        "usage": {
            "prompt_tokens": input,
            "completion_tokens": output,
            "total_tokens": input + output,
        },
    })
    .to_string()
}

/// An embeddings answer. The vectors are JSON text, so that a test can send numbers `serde_json` would not write.
fn embeddings(request: &ModelRequest, vectors: &[String]) -> String {
    let input: usize = request.texts().iter().map(|t| tokens(t)).sum();
    let data: Vec<String> = vectors
        .iter()
        .enumerate()
        .map(|(i, v)| format!(r#"{{"object":"embedding","index":{i},"embedding":{v}}}"#))
        .collect();
    format!(
        r#"{{"object":"list","model":{},"data":[{}],"usage":{{"prompt_tokens":{input},"total_tokens":{input}}}}}"#,
        request.json()["model"],
        data.join(",")
    )
}

/// The right answer for the request's path.
fn answer(request: &ModelRequest) -> (u16, String) {
    match (request.method.as_str(), request.target.as_str()) {
        ("POST", "/v1/chat/completions") => {
            let text = format!("echo: {}", request.texts().join("\n"));
            (200, completion(request, &text))
        }
        ("POST", "/v1/embeddings") => {
            let vectors: Vec<String> = request
                .texts()
                .iter()
                .map(|t| json!(vector(t)).to_string())
                .collect();
            (200, embeddings(request, &vectors))
        }
        _ => (404, error_body("no such endpoint")),
    }
}

fn bad(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Reads one request. The body must have a `Content-Length`.
fn read_request(stream: &TcpStream) -> io::Result<ModelRequest> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let mut parts = line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return Err(bad("no request line"));
    };
    let (method, target) = (method.to_owned(), target.to_owned());
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').ok_or_else(|| bad("bad header"))?;
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
    }
    let length = match headers.iter().find(|(name, _)| name == "content-length") {
        Some((_, value)) => value.parse().map_err(|_| bad("bad length"))?,
        None => 0,
    };
    if length > MAX_REQUEST_BYTES {
        return Err(bad("request too large"));
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    Ok(ModelRequest {
        method,
        target,
        headers,
        body: String::from_utf8(body).map_err(|_| bad("body is not UTF-8"))?,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::time::Instant;

    use super::*;

    /// Sends one POST and returns everything the server wrote.
    fn post(server: &FakeModelServer, path: &str, body: &Value) -> String {
        let body = body.to_string();
        let mut stream = TcpStream::connect(server.address).unwrap();
        write!(
            stream,
            "POST {path} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer k-123\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut out = String::new();
        stream.read_to_string(&mut out).unwrap();
        out
    }

    fn chat(server: &FakeModelServer, prompt: &str) -> String {
        let body = json!({"model": "m", "messages": [
            {"role": "system", "content": "be brief"},
            {"role": "user", "content": prompt},
        ]});
        post(server, "/v1/chat/completions", &body)
    }

    fn embed(server: &FakeModelServer, input: &Value) -> String {
        post(
            server,
            "/v1/embeddings",
            &json!({"model": "m", "input": input}),
        )
    }

    fn body(response: &str) -> Value {
        serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
    }

    fn scripted(reply: Reply) -> FakeModelServer {
        FakeModelServer::with_script(move |_, _| reply.clone()).unwrap()
    }

    #[test]
    fn answers_and_records_both_endpoints() {
        let server = FakeModelServer::start().unwrap();
        let answer = body(&chat(&server, "two words"));
        assert_eq!(
            answer["choices"][0]["message"]["content"],
            "echo: two words"
        );
        assert_eq!(answer["model"], "m");
        assert_eq!(answer["usage"]["prompt_tokens"], 2);
        assert_eq!(answer["usage"]["completion_tokens"], 3);

        let answer = body(&embed(&server, &json!(["a", "b", "a"])));
        let data = answer["data"].as_array().unwrap();
        assert_eq!(data.len(), 3);
        assert_eq!(data[0]["embedding"], data[2]["embedding"]);
        assert_ne!(data[0]["embedding"], data[1]["embedding"]);
        assert_eq!(data[1]["index"], 1);
        assert_eq!(data[0]["embedding"].as_array().unwrap().len(), DIMENSION);
        assert_eq!(
            body(&embed(&server, &json!("a")))["data"][0]["embedding"],
            data[0]["embedding"]
        );

        let seen = server.requests();
        assert_eq!(server.request_count(), 3);
        assert_eq!(seen[0].texts(), ["two words"]);
        assert_eq!(seen[0].header("authorization"), Some("Bearer k-123"));
        assert_eq!(seen[1].texts(), ["a", "b", "a"]);
        assert_eq!(server.max_in_flight(), 1);
    }

    #[test]
    fn an_unknown_path_is_not_found() {
        let server = FakeModelServer::start().unwrap();
        assert!(post(&server, "/v1/other", &json!({})).starts_with("HTTP/1.1 404 "));
    }

    #[test]
    fn the_script_sees_the_order_of_arrival() {
        let server = FakeModelServer::with_script(|n, _| match n {
            0 => Reply::RetryAfter(429, 7),
            1 => Reply::Json(400, "not json".to_owned()),
            _ => Reply::Text("done".to_owned()),
        })
        .unwrap();
        let first = chat(&server, "x");
        assert!(first.starts_with("HTTP/1.1 429 "));
        assert!(first.contains("\r\nRetry-After: 7\r\n"));
        let second = chat(&server, "x");
        assert!(second.starts_with("HTTP/1.1 400 "));
        assert!(second.ends_with("\r\n\r\nnot json"));
        assert_eq!(
            body(&chat(&server, "x"))["choices"][0]["message"]["content"],
            "done"
        );
    }

    #[test]
    fn wrong_vectors_are_sent_as_written() {
        let answer = embed(
            &scripted(Reply::Vectors("[1e999]".to_owned())),
            &json!(["a", "b"]),
        );
        assert_eq!(answer.matches(r#""embedding":[1e999]"#).count(), 2);
    }

    #[test]
    fn a_refused_credential_comes_back_in_the_message() {
        let answer = chat(&scripted(Reply::EchoCredential), "x");
        assert!(answer.starts_with("HTTP/1.1 401 "));
        assert!(answer.contains("Bearer k-123"));
    }

    #[test]
    fn an_oversized_body_has_the_asked_size() {
        for declared in [true, false] {
            let answer = chat(
                &scripted(Reply::Oversized {
                    bytes: 100_000,
                    declared,
                }),
                "x",
            );
            let (head, body) = answer.split_once("\r\n\r\n").unwrap();
            assert_eq!(body.len(), 100_000);
            assert_eq!(head.contains("Content-Length: 100000"), declared);
        }
    }

    #[test]
    fn pauses_delay_the_answer() {
        let wait = Duration::from_millis(30);
        let started = Instant::now();
        let slow = scripted(Reply::Text("late".to_owned()).after(wait));
        assert!(chat(&slow, "x").contains("late"));
        assert!(started.elapsed() >= wait);

        let trickle = scripted(Reply::Trickle("{}".to_owned(), Duration::from_millis(1)));
        assert_eq!(body(&chat(&trickle, "x")), json!({}));
        assert_eq!(chat(&scripted(Reply::Stall(wait)), "x"), "");
    }

    #[test]
    fn requests_open_together_are_counted_together() {
        // The barrier lets no request be answered before all three have arrived.
        let all = Barrier::new(3);
        let server = FakeModelServer::with_script(move |_, _| {
            all.wait();
            Reply::Answer
        })
        .unwrap();
        thread::scope(|s| {
            for _ in 0..3 {
                s.spawn(|| chat(&server, "x"));
            }
        });
        assert_eq!(server.max_in_flight(), 3);
    }

    #[test]
    fn a_connection_above_the_limit_is_refused() {
        let shared = Arc::new(Shared::default());
        shared.lock().connections = MAX_CONNECTIONS - 1;
        let last = Connection::new(&shared).unwrap();
        assert!(Connection::new(&shared).is_none());
        drop(last);
        assert!(Connection::new(&shared).is_some());
        assert_eq!(shared.lock().connections, MAX_CONNECTIONS - 1);
    }

    #[test]
    fn a_lower_connection_limit_can_be_set() {
        let shared = Arc::new(Shared::default());
        shared.lock().max_connections = Some(1);
        let held = Connection::new(&shared);
        assert!(held.is_some());
        assert!(Connection::new(&shared).is_none());
    }

    #[test]
    fn a_request_does_not_print_its_credential_or_its_prompt() {
        let request = ModelRequest {
            method: "POST".to_owned(),
            target: "/v1/chat/completions".to_owned(),
            headers: vec![("authorization".to_owned(), "Bearer hidden-key".to_owned())],
            body: "hidden prompt".to_owned(),
        };
        let text = format!("{request:?}");
        assert!(!text.contains("hidden"), "{text}");
        assert!(
            text.contains("authorization") && text.contains("13"),
            "{text}"
        );
    }

    #[test]
    fn dropping_the_server_ends_a_stall() {
        let server = scripted(Reply::Stall(Duration::from_secs(3600)));
        let mut stream = TcpStream::connect(server.address).unwrap();
        stream
            .write_all(b"POST /v1/embeddings HTTP/1.1\r\n\r\n")
            .unwrap();
        while server.request_count() == 0 {
            thread::yield_now();
        }
        drop(server);
        let mut out = Vec::new();
        stream.read_to_end(&mut out).unwrap();
        assert!(out.is_empty());
    }
}
